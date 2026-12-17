// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "connector/hive/scanner/odps/odps_native_scanner.h"

#include <arrow/api.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>
#include <arrow/util/byte_size.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <barrier>
#include <latch>
#include <limits>
#include <new>
#include <stop_token>
#include <thread>
#include <utility>

#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/map_column.h"
#include "common/memory/column_allocator.h"
#include "connector/hive/scanner/odps/odps_scanner_test_context.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"

namespace starrocks {

TEST(OdpsNativeScannerTest, RejectsMissingOrNonAliyunCloudConfiguration) {
    const std::map<std::string, std::string> split{{"split_policy", "size"}, {"split_index", "0"}};
    EXPECT_TRUE(OdpsNativeScanner::create(split, nullptr, {}).status().is_invalid_argument());
    TCloudConfiguration cloud;
    EXPECT_TRUE(OdpsNativeScanner::create(split, &cloud, {}).status().is_invalid_argument());
    cloud.__set_cloud_type(TCloudType::AWS);
    EXPECT_TRUE(OdpsNativeScanner::create(split, &cloud, {}).status().is_invalid_argument());
}

TEST(OdpsNativeScannerTest, RejectsMixedFeSplitParametersEvenWhenZeroOrEmpty) {
    const auto cloud = OdpsScannerTestContext::cloud_configuration();
    std::map<std::string, std::string> size{{"split_policy", "size"}, {"split_index", "0"}};
    EXPECT_TRUE(OdpsNativeScanner::create(size, &cloud, {}).ok());
    for (const auto* key : {"start_index", "num_record"}) {
        size[key] = "0";
        EXPECT_TRUE(OdpsNativeScanner::create(size, &cloud, {}).status().is_invalid_argument());
        size.erase(key);
    }
    std::map<std::string, std::string> range{{"split_policy", "row_offset"}, {"start_index", "0"}, {"num_record", "1"}};
    EXPECT_TRUE(OdpsNativeScanner::create(range, &cloud, {}).ok());
    range["split_index"] = "";
    EXPECT_TRUE(OdpsNativeScanner::create(range, &cloud, {}).status().is_invalid_argument());
}

TEST(OdpsNativeScannerTest, PreservesTunnelErrorsWithoutHdfsReinterpretation) {
    const auto cloud = OdpsScannerTestContext::cloud_configuration();
    auto scanner = OdpsNativeScanner::create({{"split_policy", "size"}, {"split_index", "0"}}, &cloud, {});
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    for (auto message : {"HTTP 404, request ID: test", "HTTP 500, request ID: abc404def", "HTTP 403"}) {
        auto status = Status::IOError(message);
        auto result = (*scanner)->reinterpret_status(status);
        EXPECT_TRUE(result.is_io_error());
        EXPECT_EQ(status.to_string(), result.to_string());
    }
}

class OdpsNativeScannerInMemoryTest : public testing::Test {
protected:
    using Batch = std::shared_ptr<arrow::RecordBatch>;

    static StatusOr<std::unique_ptr<OdpsNativeScanner>> make_scanner(int split,
                                                                     const std::vector<SlotDescriptor*>& slots,
                                                                     std::stop_token stop = {}, Batch buffered = {},
                                                                     const OdpsTableDescriptor* table = nullptr) {
        const auto cloud = OdpsScannerTestContext::cloud_configuration();
        ASSIGN_OR_RETURN(auto scanner,
                         OdpsNativeScanner::create({{"split_policy", "size"}, {"split_index", std::to_string(split)}},
                                                   &cloud, std::move(stop)));
        scanner->_converter = std::make_unique<OdpsArrowConverter>(slots, table);
        scanner->_batch = std::move(buffered);
        return scanner;
    }

    static Status read(OdpsNativeScanner& scanner, int64_t chunk_size, const std::function<bool()>& cancelled,
                       const OdpsNativeScanner::NextBatch& next, Chunk* chunk) {
        return scanner.read_chunk(chunk_size, cancelled, next, chunk);
    }

    static arrow::Result<Batch> make_batch(int64_t first, int64_t rows, arrow::MemoryPool* pool, bool reordered) {
        arrow::Int64Builder ids(pool);
        arrow::StringBuilder strings(pool);
        ARROW_RETURN_NOT_OK(ids.Reserve(rows));
        for (int64_t i = first; i < first + rows; ++i) {
            ids.UnsafeAppend(i);
            if (i % 11 == 0) {
                ARROW_RETURN_NOT_OK(strings.AppendNull());
            } else if (i % 13 == 0) {
                ARROW_RETURN_NOT_OK(strings.Append(""));
            } else {
                ARROW_RETURN_NOT_OK(strings.Append(std::to_string(i)));
            }
        }
        ARROW_ASSIGN_OR_RAISE(auto id_array, ids.Finish());
        ARROW_ASSIGN_OR_RAISE(auto text_array, strings.Finish());
        const auto id = arrow::field("id", arrow::int64());
        const auto text = arrow::field("text", arrow::utf8());
        if (reordered) {
            return arrow::RecordBatch::Make(arrow::schema({text, id}), rows, {text_array, id_array});
        }
        return arrow::RecordBatch::Make(arrow::schema({id, text}), rows, {id_array, text_array});
    }

    static void init_chunk(Chunk& chunk, const std::vector<SlotDescriptor*>& slots) {
        for (const auto* slot : slots) {
            chunk.append_column(ColumnHelper::create_column(slot->type(), slot->is_nullable()), slot->id());
        }
    }

    static void verify_rows(const Chunk& chunk, int64_t first) {
        const auto& ids = chunk.get_column_by_slot_id(0);
        const auto& texts = chunk.get_column_by_slot_id(1);
        ASSERT_EQ(ids->size(), texts->size());
        for (size_t i = 0; i < ids->size(); ++i) {
            const int64_t expected = first + i;
            ASSERT_EQ(expected, ids->get(i).get_int64());
            ASSERT_EQ(expected % 11 == 0, texts->is_null(i));
            if (!texts->is_null(i)) {
                ASSERT_EQ(expected % 13 == 0 ? "" : std::to_string(expected), texts->get(i).get_slice().to_string());
            }
        }
    }

    static StatusOr<Batch> from_ipc(arrow::Result<Batch> result) {
        if (!result.ok()) {
            return Status::InternalError(result.status().ToString());
        }
        return std::move(result).ValueUnsafe();
    }
};

TEST_F(OdpsNativeScannerInMemoryTest, CountsSharedBuffersOncePerBatchAcrossChunkSlices) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    const std::vector<SlotDescriptor*> slots{&id};
    auto scanner = make_scanner(0, slots);
    ASSERT_TRUE(scanner.ok()) << scanner.status();

    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.Append("abcd").ok());
    ASSERT_TRUE(strings.AppendNull().ok());
    ASSERT_TRUE(strings.Append("abcd").ok());
    auto words = strings.Finish();
    ASSERT_TRUE(words.ok());
    auto items = std::make_shared<arrow::Int32Builder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), items);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(items->Append(7).ok());
    ASSERT_TRUE(items->AppendNull().ok());
    ASSERT_TRUE(lists.AppendNull().ok());
    ASSERT_TRUE(lists.Append().ok());
    auto arrays = lists.Finish();
    ASSERT_TRUE(arrays.ok());
    auto nested = arrow::StructArray::Make({*arrays}, std::vector<std::string>{"items"});
    ASSERT_TRUE(nested.ok());
    auto base = make_batch(0, 3, arrow::default_memory_pool(), false);
    ASSERT_TRUE(base.ok());
    auto schema = arrow::schema({arrow::field("id", arrow::int64()), arrow::field("text", arrow::utf8()),
                                 arrow::field("words", (*words)->type()), arrow::field("s", (*nested)->type()),
                                 arrow::field("id_alias", arrow::int64())});
    auto batch = arrow::RecordBatch::Make(
            schema, 3, {(*base)->column(0), (*base)->column(1), *words, *nested, (*base)->column(0)});
    // Only id is projected. Count all buffers, but id_alias shares id's storage.
    const int64_t batch_bytes = arrow::util::TotalBufferSize(**base) + arrow::util::TotalBufferSize(**words) +
                                arrow::util::TotalBufferSize(**nested);
    int calls = 0;
    auto next = [&]() -> StatusOr<Batch> { return ++calls <= 2 ? batch : nullptr; };
    for (int i = 0; i < 5; ++i) {
        Chunk chunk;
        init_chunk(chunk, slots);
        auto status = read(
                **scanner, 2, [] { return false; }, next, &chunk);
        if (i == 4) {
            EXPECT_TRUE(status.is_end_of_file());
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(i % 2 == 0 ? 2 : 1, chunk.num_rows());
        }
        EXPECT_EQ(i < 2 ? batch_bytes : 2 * batch_bytes, (*scanner)->num_bytes_read());
    }
}

TEST_F(OdpsNativeScannerInMemoryTest, ReleasesBatchAsSoonAsLastChunkIsMaterialized) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    SlotDescriptor text(TSlotDescriptorBuilder().id(1).column_name("text").string_type(32).nullable(true).build());
    const std::vector<SlotDescriptor*> slots{&id, &text};
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto scanner = make_scanner(0, slots);
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    int calls = 0;
    const auto next = [&] {
        ++calls;
        return from_ipc(make_batch(1, 3, &pool, false));
    };
    Chunk first;
    Chunk last;
    init_chunk(first, slots);
    init_chunk(last, slots);
    auto status = read(
            **scanner, 2, [] { return false; }, next, &first);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(2, first.num_rows());
    ASSERT_GT(pool.bytes_allocated(), 0);

    status = read(
            **scanner, 2, [] { return false; }, next, &last);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(1, last.num_rows());
    ASSERT_EQ(1, calls);
    // Both chunks must own their values before any further read or close.
    EXPECT_EQ(0, pool.bytes_allocated());
    ASSERT_NO_FATAL_FAILURE(verify_rows(first, 1));
    ASSERT_NO_FATAL_FAILURE(verify_rows(last, 3));
}

TEST_F(OdpsNativeScannerInMemoryTest, SlicesLargeIpcBatchesAndReleasesArrowBuffers) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    SlotDescriptor text(TSlotDescriptorBuilder().id(1).column_name("text").string_type(32).nullable(true).build());
    const std::vector<SlotDescriptor*> slots{&id, &text};
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto scanner = make_scanner(0, slots);
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    constexpr int64_t expected = 65538;
    {
        auto sink = arrow::io::BufferOutputStream::Create(4096, &pool);
        ASSERT_TRUE(sink.ok()) << sink.status();
        auto schema = arrow::schema({arrow::field("id", arrow::int64()), arrow::field("text", arrow::utf8())});
        auto writer = arrow::ipc::MakeStreamWriter(*sink, schema);
        ASSERT_TRUE(writer.ok()) << writer.status();
        int64_t first = 0;
        for (int64_t count : {0, 1, 65536, 0, 1, 0}) {
            auto batch = make_batch(first, count, &pool, false);
            ASSERT_TRUE(batch.ok()) << batch.status();
            ASSERT_TRUE((*writer)->WriteRecordBatch(**batch).ok());
            first += count;
        }
        ASSERT_TRUE((*writer)->Close().ok());
        auto bytes = (*sink)->Finish();
        ASSERT_TRUE(bytes.ok()) << bytes.status();
        auto options = arrow::ipc::IpcReadOptions::Defaults();
        options.memory_pool = &pool;
        auto ipc =
                arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(*bytes), options);
        ASSERT_TRUE(ipc.ok()) << ipc.status();
        const auto next = [&] { return from_ipc((*ipc)->Next()); };
        int64_t rows = 0;
        for (;;) {
            Chunk chunk;
            init_chunk(chunk, slots);
            auto status = read(
                    **scanner, 4093, [] { return false; }, next, &chunk);
            if (status.is_end_of_file()) {
                EXPECT_EQ(0, chunk.num_rows());
                break;
            }
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_GT(chunk.num_rows(), 0);
            ASSERT_LE(chunk.num_rows(), 4093);
            ASSERT_NO_FATAL_FAILURE(verify_rows(chunk, rows));
            rows += chunk.num_rows();
        }
        EXPECT_EQ(expected, rows);
        EXPECT_GT(pool.max_memory(), 0);
    }
    (*scanner)->do_close(nullptr);
    EXPECT_EQ(0, pool.bytes_allocated());
}

TEST_F(OdpsNativeScannerInMemoryTest, KeepsConcurrentSplitOffsetsAndSchemaBindingsIndependent) {
    constexpr int splits = 12;
    constexpr int64_t rows_per_split = 32770;
    std::barrier start(splits);
    std::vector<std::jthread> workers;
    for (int split = 0; split < splits; ++split) {
        workers.emplace_back([&, split] {
            start.arrive_and_wait();
            SlotDescriptor id(
                    TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
            SlotDescriptor text(
                    TSlotDescriptorBuilder().id(1).column_name("text").string_type(32).nullable(true).build());
            const std::vector<SlotDescriptor*> slots{&id, &text};
            arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
            auto scanner = make_scanner(split, slots);
            ASSERT_TRUE(scanner.ok()) << scanner.status();
            const auto chunk_size = std::array<int64_t, 4>{127, 1023, 4096, 8193}[split % 4];
            const int64_t first = split * rows_per_split;
            int fetched = 0;
            const auto next = [&]() -> StatusOr<Batch> {
                switch (fetched++) {
                case 0:
                    return from_ipc(make_batch(first, 32769, &pool, split % 2 == 0));
                case 1:
                    return from_ipc(make_batch(first + 32769, 0, &pool, false));
                case 2:
                    return from_ipc(make_batch(first + 32769, 1, &pool, split % 2 != 0));
                default:
                    return Batch{};
                }
            };
            int64_t rows = 0;
            for (;;) {
                Chunk chunk;
                init_chunk(chunk, slots);
                auto status = read(
                        **scanner, chunk_size, [] { return false; }, next, &chunk);
                if (status.is_end_of_file()) {
                    break;
                }
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_GT(chunk.num_rows(), 0);
                ASSERT_LE(chunk.num_rows(), chunk_size);
                ASSERT_NO_FATAL_FAILURE(verify_rows(chunk, first + rows));
                rows += chunk.num_rows();
            }
            ASSERT_EQ(rows_per_split, rows);
            EXPECT_EQ(4, fetched);
            (*scanner)->do_close(nullptr);
            EXPECT_EQ(0, pool.bytes_allocated());
        });
    }
}

TEST_F(OdpsNativeScannerInMemoryTest, ReportsAllocationFailureWhileFetchingBatch) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    auto scanner = make_scanner(0, {&slot});
    ASSERT_TRUE(scanner.ok());
    Chunk chunk;
    init_chunk(chunk, {&slot});
    const auto next = []() -> StatusOr<Batch> { throw std::bad_alloc(); };
    auto status = read(
            **scanner, 1, [] { return false; }, next, &chunk);
    EXPECT_TRUE(status.is_mem_limit_exceeded()) << status;
    EXPECT_EQ(0, chunk.num_rows());
    EXPECT_EQ(0, (*scanner)->raw_rows_read());
}

TEST_F(OdpsNativeScannerInMemoryTest, RollsBackPartialChunkOnColumnAllocationFailure) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    SlotDescriptor text(TSlotDescriptorBuilder().id(1).column_name("text").string_type(32).nullable(true).build());
    const std::vector<SlotDescriptor*> slots{&id, &text};
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto scanner = make_scanner(0, slots);
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    constexpr int64_t rows = 4096;
    int fetched = 0;
    const auto next = [&] {
        ++fetched;
        return from_ipc(make_batch(0, rows + 1, &pool, true));
    };
    Chunk chunk;
    init_chunk(chunk, slots);
    // Reserve the IDs, NULL flags and offsets. Only the string payload still needs to grow.
    chunk.reserve(rows);
    struct FailStringAllocation final : MemHookAllocator {
        explicit FailStringAllocation(const Chunk& chunk) : chunk(chunk) {}
        void* checked_alloc(size_t) override {
            rows_written = chunk.num_rows();
            throw std::bad_alloc();
        }
        const Chunk& chunk;
        size_t rows_written = 0;
    } allocator(chunk);
    auto status = [&] {
        ThreadLocalColumnAllocatorSetter scope(&allocator);
        return read(
                **scanner, rows, [] { return false; }, next, &chunk);
    }();
    ASSERT_TRUE(status.is_mem_limit_exceeded()) << status;
    ASSERT_EQ(rows, allocator.rows_written);
    EXPECT_EQ(0, chunk.num_rows());
    const auto* strings = chunk.get_column_by_slot_id(text.id()).get();
    EXPECT_EQ(0, ColumnHelper::get_null_column(strings)->size());
    EXPECT_EQ(0, ColumnHelper::get_data_column(strings)->size());
    EXPECT_EQ(0, (*scanner)->raw_rows_read());
    ASSERT_GT(pool.bytes_allocated(), 0);

    // The buffered slice and the reset chunk must still be usable without refetching the batch.
    status = read(
            **scanner, rows, [] { return false; }, next, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows, chunk.num_rows());
    EXPECT_EQ(rows, (*scanner)->raw_rows_read());
    EXPECT_EQ(1, fetched);
    (*scanner)->do_close(nullptr);
    EXPECT_EQ(0, pool.bytes_allocated());
    ASSERT_NO_FATAL_FAILURE(verify_rows(chunk, 0));
}

TEST_F(OdpsNativeScannerInMemoryTest, RollsBackPrunedMapAtEachColumnAllocation) {
    auto type = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC);
    TColumn field;
    field.__set_column_name("m");
    field.__set_type_desc(type.to_thrift());
    THdfsTable hdfs;
    hdfs.__set_columns({field});
    TTableDescriptor desc;
    desc.__set_hdfsTable(hdfs);
    ObjectPool pool;
    OdpsTableDescriptor table(desc, &pool);
    type.children[0] = TypeDescriptor{TYPE_UNKNOWN};
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(type).nullable(true).build());

    auto keys = std::make_shared<arrow::StringBuilder>();
    auto values = std::make_shared<arrow::StringBuilder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    ASSERT_TRUE(maps.Append().ok());
    const std::string key(8192, 'k');
    ASSERT_TRUE(keys->AppendValues({key, "a", "b", "c", key}).ok());
    ASSERT_TRUE(values->AppendValues({"old", "1", "2", "3", "new"}).ok());
    auto entries = maps.Finish().ValueOrDie();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", entries->type())}), 1, {entries});
    // Walk the actual allocation sequence, including temporary keys and the selected value column.
    struct FailNth final : MemHookAllocator {
        void* checked_alloc(size_t bytes) override {
            if (remaining-- == 0) throw std::bad_alloc();
            return MemHookAllocator::checked_alloc(bytes);
        }
        int remaining;
    } allocator;
    for (int n = 0; n < 100; ++n) {
        SCOPED_TRACE(n);
        auto scanner = make_scanner(0, {&slot}, {}, batch, &table);
        ASSERT_TRUE(scanner.ok());
        Chunk chunk;
        init_chunk(chunk, {&slot});
        allocator.remaining = n;
        auto status = [&] {
            ThreadLocalColumnAllocatorSetter scope(&allocator);
            return read(
                    **scanner, 1, [] { return false; }, {}, &chunk);
        }();
        if (status.ok()) {
            EXPECT_GT(n, 0);
            return;
        }
        ASSERT_TRUE(status.is_mem_limit_exceeded()) << status;
        ASSERT_EQ(0, chunk.num_rows());
        EXPECT_EQ(0, (*scanner)->raw_rows_read());
        ASSERT_TRUE(read(
                            **scanner, 1, [] { return false; }, {}, &chunk)
                            .ok());
        const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0)));
        ASSERT_EQ(4, map.values().size());
        EXPECT_EQ("new", map.values().get(0).get_slice().to_string());
    }
    FAIL() << "Could not exhaust the MAP allocation sequence";
}

TEST_F(OdpsNativeScannerInMemoryTest, RejectsAChunkCancelledDuringMaterializationAndReleasesTheBatch) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    SlotDescriptor text(TSlotDescriptorBuilder().id(1).column_name("text").string_type(32).nullable(true).build());
    const std::vector<SlotDescriptor*> slots{&id, &text};
    for (int round = 0; round < 20; ++round) {
        arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
        auto scanner = make_scanner(round, slots);
        ASSERT_TRUE(scanner.ok()) << scanner.status();
        int fetched = 0;
        const auto next = [&] {
            ++fetched;
            return from_ipc(make_batch(0, 16385, &pool, false));
        };
        Chunk before;
        init_chunk(before, slots);
        auto first = read(
                **scanner, 4096, [] { return false; }, next, &before);
        ASSERT_TRUE(first.ok()) << first;
        ASSERT_EQ(4096, before.num_rows());
        ASSERT_NO_FATAL_FAILURE(verify_rows(before, 0));

        Chunk interrupted;
        init_chunk(interrupted, slots);
        // Trigger cancellation only once the buffered slice has actually been materialized.
        size_t materialized = 0;
        auto cancelled = [&] {
            materialized = interrupted.num_rows();
            return materialized != 0;
        };
        auto second = read(**scanner, 4096, cancelled, next, &interrupted);
        EXPECT_TRUE(second.is_cancelled()) << second;
        EXPECT_EQ(4096, materialized);
        EXPECT_EQ(0, interrupted.num_rows());
        EXPECT_EQ(0, interrupted.get_column_by_slot_id(text.id())->size());
        EXPECT_EQ(4096, (*scanner)->raw_rows_read());
        EXPECT_EQ(1, fetched);
        ASSERT_GT(pool.bytes_allocated(), 0);
        (*scanner)->do_close(nullptr);
        EXPECT_EQ(0, pool.bytes_allocated());
    }
}

TEST_F(OdpsNativeScannerInMemoryTest, CountsOnlyDeliveredRowsWhenStoppedAfterConsumingLastSlice) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    for (bool cancel_query : {false, true}) {
        SCOPED_TRACE(cancel_query);
        RuntimeState state;
        state.init_instance_mem_tracker();
        state.set_chunk_size(2);
        std::stop_source stop;
        auto data = make_batch(0, 3, arrow::default_memory_pool(), false);
        ASSERT_TRUE(data.ok()) << data.status();
        // The last slice releases the scanner's batch after the conversion check,
        // before do_get_next returns to HdfsScanner. Stop in that window without racing a timer.
        Batch buffered((*data).get(), [&](arrow::RecordBatch*) {
            if (cancel_query) {
                state.set_is_cancelled(true);
            } else {
                stop.request_stop();
            }
        });
        auto scanner = make_scanner(0, {&id}, stop.get_token(), std::move(buffered));
        ASSERT_TRUE(scanner.ok()) << scanner.status();
        OdpsScannerTestContext params;
        ASSERT_TRUE((*scanner)->init(&state, &params).ok());
        auto chunk = std::make_shared<Chunk>();
        init_chunk(*chunk, {&id});
        ASSERT_TRUE((*scanner)->get_next(&state, &chunk).ok());
        ASSERT_EQ(2, chunk->num_rows());
        EXPECT_EQ(2, (*scanner)->num_rows_read());
        EXPECT_EQ(2, (*scanner)->raw_rows_read());

        chunk->reset();
        auto status = (*scanner)->get_next(&state, &chunk);
        EXPECT_EQ(cancel_query, status.is_cancelled()) << status;
        EXPECT_EQ(!cancel_query, status.is_end_of_file()) << status;
        EXPECT_EQ(0, chunk->num_rows());
        EXPECT_EQ(2, (*scanner)->num_rows_read());
        EXPECT_EQ(3, (*scanner)->raw_rows_read());
        (*scanner)->close();
    }
}

TEST_F(OdpsNativeScannerInMemoryTest, CancelsWhileAnInMemorySourceHasTheNextBatchInFlight) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    SlotDescriptor text(TSlotDescriptorBuilder().id(1).column_name("text").string_type(32).nullable(true).build());
    const std::vector<SlotDescriptor*> slots{&id, &text};
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto scanner = make_scanner(0, slots);
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    Chunk chunk;
    init_chunk(chunk, slots);
    std::latch fetched(1);
    std::latch continue_read(1);
    std::atomic<bool> cancelled = false;
    std::jthread worker([&] {
        const auto next = [&] {
            auto batch = make_batch(0, 32769, &pool, false);
            fetched.count_down();
            continue_read.wait();
            return from_ipc(std::move(batch));
        };
        auto result = read(
                **scanner, 4096, [&] { return cancelled.load(); }, next, &chunk);
        EXPECT_TRUE(result.is_cancelled()) << result;
    });
    fetched.wait();
    cancelled.store(true);
    continue_read.count_down();
    worker.join();
    EXPECT_EQ(0, chunk.num_rows());
    (*scanner)->do_close(nullptr);
    EXPECT_EQ(0, pool.bytes_allocated());
}

} // namespace starrocks
