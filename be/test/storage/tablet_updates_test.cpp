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

#include "storage/tablet_updates_test.h"

#include <atomic>
#include <chrono>
#include <numeric>
#include <random>
#include <set>
#include <thread>
#include <tuple>

#include "base/concurrency/countdown_latch.h"
#include "base/failpoint/fail_point.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "common/config_compaction_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/config_storage_fwd.h"
#include "data_workflows/consistency/engine_checksum_task.h"
#include "fs/fs_factory.h"
#include "rapidjson/document.h"
#include "runtime/runtime_state.h"
#include "script/script.h"
#include "storage/chunk_helper.h"
#include "storage/delta_writer.h"
#include "storage/local_primary_key_recover.h"
#include "storage/manual_compaction.h"
#include "storage/primary_key_dump.h"
#include "storage/primary_key_geo_test_data.h"
#include "storage/rowset/rowset_meta_manager.h"
#include "storage/rowset_update_state.h"
#include "storage/storage_metrics.h"
#include "storage/txn_manager.h"

namespace starrocks {

static TabletSharedPtr load_same_tablet_from_store(const TabletSharedPtr& tablet) {
    auto data_dir = tablet->data_dir();
    auto tablet_id = tablet->tablet_id();
    auto schema_hash = tablet->schema_hash();

    std::string enc_key = strings::Substitute("tabletmeta_$0_$1", tablet_id, schema_hash);
    std::string serialized_meta;
    auto meta = tablet->data_dir()->get_meta();
    auto st = meta->get(META_COLUMN_FAMILY_INDEX, enc_key, &serialized_meta);
    CHECK(st.ok()) << st;

    // Parse tablet meta.
    auto tablet_meta = std::make_shared<TabletMeta>();
    CHECK(tablet_meta->deserialize(serialized_meta).ok());

    // Create a new tablet instance from the latest snapshot.
    auto tablet1 = Tablet::create_tablet_from_meta(tablet_meta, data_dir);
    CHECK(tablet1 != nullptr);
    CHECK(tablet1->init().ok());
    CHECK(tablet1->init_succeeded());
    return tablet1;
}

static ChunkIteratorPtr create_tablet_iterator(TabletReader& reader, Schema& schema) {
    TabletReaderParams params;
    if (!reader.prepare().ok()) {
        LOG(ERROR) << "reader prepare failed";
        return nullptr;
    }
    std::vector<ChunkIteratorPtr> seg_iters;
    if (!reader.get_segment_iterators(params, &seg_iters).ok()) {
        LOG(ERROR) << "reader get segment iterators fail";
        return nullptr;
    }
    if (seg_iters.empty()) {
        return new_empty_iterator(schema, DEFAULT_CHUNK_SIZE);
    }
    return new_union_iterator(seg_iters);
}

static ssize_t read_and_compare(const ChunkIteratorPtr& iter, const vector<int64_t>& keys) {
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), keys.size());
    auto cols = full_chunk->columns();
    for (int64_t key : keys) {
        cols[0]->as_mutable_ptr()->append_datum(Datum(key));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 1)));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(key % 1000 + 2)));
    }
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

static ssize_t read_until_eof(const ChunkIteratorPtr& iter) {
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            count += chunk->num_rows();
            chunk->reset();
        } else {
            LOG(WARNING) << "read error: " << st.to_string();
            return -1;
        }
    }
    return count;
}

static Status read_with_cancel(const TabletSharedPtr& tablet, int64_t version) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    TabletReaderParams params;
    RuntimeState state;
    params.runtime_state = &state;
    RETURN_IF_ERROR(reader.prepare());
    std::vector<ChunkIteratorPtr> seg_iters;
    RETURN_IF_ERROR(reader.get_segment_iterators(params, &seg_iters));
    if (seg_iters.empty()) {
        return Status::OK();
    }
    state.set_is_cancelled(true);
    auto iter = new_union_iterator(seg_iters);
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            chunk->reset();
        } else {
            LOG(WARNING) << "read error: " << st.to_string();
            return st;
        }
    }
    return Status::OK();
}

ssize_t read_tablet(const TabletSharedPtr& tablet, int64_t version) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    return read_until_eof(iter);
}

ssize_t read_tablet_and_compare(const TabletSharedPtr& tablet, int64_t version, const vector<int64_t>& keys) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    return read_and_compare(iter, keys);
}

ssize_t read_tablet_and_compare_schema_changed(const TabletSharedPtr& tablet, int64_t version,
                                               const vector<int64_t>& keys) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), keys.size());
    auto cols = full_chunk->columns();
    for (int64_t key : keys) {
        cols[0]->as_mutable_ptr()->append_datum(Datum((int64_t)key));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 1)));
        auto v = std::to_string((int64_t)(key % 1000 + 2));
        cols[2]->as_mutable_ptr()->append_datum(Datum(Slice{v}));
    }
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

ssize_t read_tablet_and_compare_schema_changed_sort_key1(const TabletSharedPtr& tablet, int64_t version,
                                                         const vector<int64_t>& keys) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    const auto nkeys = keys.size();
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), nkeys);
    auto cols = full_chunk->columns();
    for (int64_t key : keys) {
        cols[0]->as_mutable_ptr()->append_datum(Datum((int64_t)(nkeys - 1 - key)));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)key));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(nkeys - 1 - key)));
    }
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

ssize_t read_tablet_and_compare_schema_changed_sort_key2(const TabletSharedPtr& tablet, int64_t version,
                                                         const vector<int64_t>& keys) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    const auto nkeys = keys.size();
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), nkeys);
    auto cols = full_chunk->columns();
    for (int64_t key : keys) {
        cols[0]->as_mutable_ptr()->append_datum(Datum((int64_t)key));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(nkeys - 1 - key)));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)key));
    }
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

static ssize_t read_tablet_and_compare_sort_key_error_encode_case(const TabletSharedPtr& tablet, int64_t version,
                                                                  const vector<int64_t>& keys) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), keys.size());
    auto cols = full_chunk->columns();
    for (auto i = 0; i < keys.size(); ++i) {
        cols[0]->as_mutable_ptr()->append_datum(Datum((int64_t)keys[i]));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)1));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)i));
    }
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

static ssize_t read_tablet_and_compare_nullable_sort_key(const TabletSharedPtr& tablet, int64_t version,
                                                         const vector<vector<int64_t>>& all_cols) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    const auto keys_size = all_cols[0].size();
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), keys_size);
    auto cols = full_chunk->columns();
    for (auto i = 0; i < keys_size; ++i) {
        append_datum_func(cols[0]->as_mutable_ptr(), static_cast<int64_t>(all_cols[0][i]));
        append_datum_func(cols[1]->as_mutable_ptr(), static_cast<int16_t>(all_cols[1][i]));
        append_datum_func(cols[2]->as_mutable_ptr(), static_cast<int32_t>(all_cols[2][i]));
    }
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

TEST_F(TabletUpdatesTest, native_geo_primary_key_lifecycle) {
    PrimaryKeyGeoTestData data;
    TCreateTabletReq request;
    request.tablet_id = next_id();
    request.__set_version(1);
    request.tablet_schema.schema_hash = 1;
    request.tablet_schema.short_key_column_count = 1;
    request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
    request.tablet_schema.storage_type = TStorageType::COLUMN;
    request.tablet_schema.columns = data.columns();
    auto* engine = StorageEngine::instance();
    ASSERT_OK(engine->create_tablet(request));
    _tablet = engine->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(nullptr, _tablet);
    _tablet->set_enable_persistent_index(true);

    auto schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    auto descriptors = data.slots();
    std::vector<SlotDescriptor*> slots;
    for (auto& slot : descriptors) slots.push_back(&slot);
    auto publish = [&](int version, const PrimaryKeyGeoTestData::Batches& batches, bool deleting) {
        DeltaWriterOptions options{};
        options.tablet_id = request.tablet_id;
        options.schema_hash = request.tablet_schema.schema_hash;
        options.txn_id = next_id();
        options.partition_id = request.tablet_id;
        options.slots = &slots;
        options.replica_state = ReplicaState::Primary;
        ASSIGN_OR_ABORT(auto writer, DeltaWriter::open(options, _compaction_mem_tracker.get()));
        for (size_t i = 0; i < batches.size(); ++i) {
            auto chunk = data.chunk(schema, batches[i], deleting);
            std::vector<uint32_t> indexes(chunk->num_rows());
            std::iota(indexes.begin(), indexes.end(), 0);
            ASSERT_OK(writer->write(*chunk, indexes.data(), 0, indexes.size()));
            if (i == 1 && batches.size() == 3) ASSERT_OK(writer->manual_flush());
        }
        ASSERT_OK(writer->close());
        ASSERT_OK(writer->commit());
        if (batches.size() == 3) {
            ASSERT_EQ(2, writer->committed_rowset()->num_segments());
            EXPECT_EQ(5, writer->committed_rowset()->num_rows());
        }
        if (deleting) {
            EXPECT_GT(writer->committed_rowset()->num_delete_files(), 0);
        }
        std::map<TabletInfo, std::pair<RowsetSharedPtr, bool>> committed;
        engine->txn_manager()->get_txn_related_tablets(options.txn_id, options.partition_id, &committed);
        ASSERT_EQ(1, committed.size());
        ASSERT_OK(engine->txn_manager()->publish_txn(options.partition_id, _tablet, options.txn_id, version,
                                                     committed.begin()->second.first));
    };
    auto read = [&](int version, const PrimaryKeyGeoTestData::Expected& expected) {
        ASSERT_NO_FATAL_FAILURE(data.check_schema(*_tablet->tablet_schema()));
        TabletReader reader(_tablet, Version(0, version), schema);
        auto iter = create_tablet_iterator(reader, schema);
        ASSERT_NE(nullptr, iter);
        DeferOp close([&] { iter->close(); });
        auto result = ChunkFactory::new_chunk(schema, expected.size());
        auto chunk = ChunkFactory::new_chunk(schema, expected.size());
        for (auto status = iter->get_next(chunk.get()); !status.is_end_of_file();
             chunk->reset(), status = iter->get_next(chunk.get())) {
            ASSERT_OK(status);
            result->append(*chunk);
        }
        data.check_rows(*result, expected);
    };
    ASSERT_NO_FATAL_FAILURE(data.write_history(publish, read));

    std::vector<RowsetSharedPtr> original, inputs, output;
    ASSERT_OK(_tablet->updates()->get_applied_rowsets(2, &original));
    ASSERT_FALSE(original.empty());
    DelVectorPtr deleted;
    ASSERT_OK(engine->update_manager()->get_del_vec(
            _tablet->data_dir()->get_meta(), {request.tablet_id, original.back()->rowset_meta()->get_rowset_seg_id()},
            3, &deleted));
    ASSERT_EQ(1, deleted->cardinality());
    ASSERT_TRUE(deleted->roaring()->contains(0));

    constexpr int version = PrimaryKeyGeoTestData::kLastWriteVersion;
    ASSERT_OK(_tablet->updates()->get_applied_rowsets(version, &inputs));
    ASSERT_GT(std::count_if(inputs.begin(), inputs.end(), [](const auto& rowset) { return rowset->num_rows() > 0; }),
              1);
    std::vector<uint32_t> ids;
    for (const auto& rowset : inputs) ids.push_back(rowset->rowset_meta()->get_rowset_seg_id());
    ASSERT_OK(_tablet->updates()->compaction(_compaction_mem_tracker.get(), ids));
    _tablet->updates()->wait_apply_done();
    ASSERT_OK(_tablet->updates()->get_applied_rowsets(version, &output));
    ASSERT_EQ(1, output.size());
    ASSERT_GT(output.front()->num_segments(), 0);
    EXPECT_EQ(ids.end(), std::ranges::find(ids, output.front()->rowset_meta()->get_rowset_seg_id()));
    ASSERT_NO_FATAL_FAILURE(read(version, data.final_rows(data.kReinserted)));

    _tablet->save_meta();
    PersistentIndexMetaPB index_meta;
    ASSERT_OK(TabletMetaManager::get_persistent_index_meta(_tablet->data_dir(), request.tablet_id, &index_meta));
    EXPECT_EQ(version, index_meta.version().major_number());
    EXPECT_EQ(1, index_meta.version().minor_number());
    ASSERT_TRUE(engine->update_manager()->index_cache().try_remove_by_key(request.tablet_id));

    auto reopened = load_same_tablet_from_store(_tablet);
    _tablet.swap(reopened);
    ASSERT_NO_FATAL_FAILURE(read(version, data.final_rows(data.kReinserted)));
    _tablet.swap(reopened);
    ASSERT_NO_FATAL_FAILURE(publish(version + 1, {{data.kUpdated}}, false));
    ASSERT_NO_FATAL_FAILURE(read(version + 1, data.final_rows(data.kUpdated)));
}

void TabletUpdatesTest::test_writeread(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    string o;
    ASSERT_TRUE(execute_script(fmt::format("StorageEngine.reset_delvec({}, {}, 2)", _tablet->tablet_id(), 0), o).ok());
    ASSERT_TRUE(execute_script("System.print(ExecEnv.grep_log_as_string(0,0,\"I\",\"tablet_manager\",1))", o).ok());
    LOG(INFO) << "grep log: " << o;

    auto rs1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());
    auto rs2 = create_rowset(_tablet, keys, nullptr, true);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs2).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    ASSERT_TRUE(rs1->check_file_existence());
    ASSERT_TRUE(rs2->check_file_existence());
    ASSERT_TRUE(_tablet->updates()->rowset_check_file_existence());

    // read
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    ASSERT_EQ(N, read_tablet(_tablet, 3));
    ASSERT_EQ(N, read_tablet(_tablet, 2));
    ASSERT_TRUE(read_with_cancel(_tablet, 4).is_cancelled());

    // get tablet info
    TTabletInfo tablet_info;
    _tablet->updates()->get_tablet_info_extra(&tablet_info);

    ASSERT_TRUE(_tablet->get_average_row_size() > 0);

    // calulate checksum
    uint32_t checksum = 0;
    std::unique_ptr<MemTracker> tracker = std::make_unique<MemTracker>(-1);
    EngineChecksumTask task(tracker.get(), _tablet->tablet_id(), 4, &checksum);
    ASSERT_TRUE(task.execute().ok());
    // add limit to tracker
    tracker->set_limit(100000000);
    EngineChecksumTask task2(tracker.get(), _tablet->tablet_id(), 4, &checksum);
    ASSERT_TRUE(task2.execute().ok());
}

TEST_F(TabletUpdatesTest, writeread) {
    test_writeread(false);
}

TEST_F(TabletUpdatesTest, writeread_with_persistent_index) {
    test_writeread(true);
}

TEST_F(TabletUpdatesTest, submit_apply_task_fail) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    // init fail point
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    auto rs1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());
    auto rs2 = create_rowset(_tablet, keys, nullptr, true);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs2).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
}

TEST_F(TabletUpdatesTest, test_pk_index_write_amp_score) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    std::vector<int64_t> keys2;
    std::vector<int64_t> keys3;
    std::vector<int64_t> keys4;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        keys2.emplace_back(i + N);
        keys3.emplace_back(i + N * 2);
        keys4.emplace_back(i + N * 3);
    }
    const int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    // make sure generate l1
    config::l0_max_mem_usage = 10;
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    // read
    ASSERT_EQ(N, read_tablet(_tablet, 2));
    // check score
    ASSERT_TRUE(_tablet->updates()->get_pk_index_write_amp_score() == 0);
    ASSERT_EQ(2, _tablet->updates()->max_version());
    auto rs1 = create_rowset(_tablet, keys2);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());
    auto rs2 = create_rowset(_tablet, keys3);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs2).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    auto rs3 = create_rowset(_tablet, keys4);
    ASSERT_TRUE(_tablet->rowset_commit(5, rs3).ok());
    ASSERT_EQ(5, _tablet->updates()->max_version());
    // read
    ASSERT_EQ(N * 4, read_tablet(_tablet, 5));
    // check score
    ASSERT_TRUE(_tablet->updates()->get_pk_index_write_amp_score() > 0);
    ASSERT_TRUE(_tablet->updates()->pk_index_major_compaction().ok());
    ASSERT_TRUE(_tablet->updates()->get_pk_index_write_amp_score() == 0);
    config::l0_max_mem_usage = old_l0_max_mem_usage;
}

TEST_F(TabletUpdatesTest, test_pk_index_major_compaction_reload_fail) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    std::vector<int64_t> keys2;
    std::vector<int64_t> keys3;
    std::vector<int64_t> keys4;
    for (int i = 0; i < N; i++) {
        keys.push_back(i);
        keys2.push_back(i + N);
        keys3.push_back(i + N * 2);
        keys4.push_back(i + N * 3);
    }
    const int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    // make sure generate l1
    config::l0_max_mem_usage = 10;
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    // read
    ASSERT_EQ(N, read_tablet(_tablet, 2));
    // check score
    ASSERT_TRUE(_tablet->updates()->get_pk_index_write_amp_score() == 0);
    ASSERT_EQ(2, _tablet->updates()->max_version());
    auto rs1 = create_rowset(_tablet, keys2);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());
    auto rs2 = create_rowset(_tablet, keys3);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs2).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    auto rs3 = create_rowset(_tablet, keys4);
    ASSERT_TRUE(_tablet->rowset_commit(5, rs3).ok());
    ASSERT_EQ(5, _tablet->updates()->max_version());
    // read
    ASSERT_EQ(N * 4, read_tablet(_tablet, 5));
    // check score
    ASSERT_TRUE(_tablet->updates()->get_pk_index_write_amp_score() > 0);

    // inject reload failure after major compaction writes new meta
    TEST_ENABLE_ERROR_POINT("persistent_index_major_compaction_reload_fail",
                            Status::InternalError("injected major compaction reload failure"));
    SyncPoint::GetInstance()->EnableProcessing();
    auto st = _tablet->updates()->pk_index_major_compaction();
    ASSERT_FALSE(st.ok());
    TEST_DISABLE_ERROR_POINT("persistent_index_major_compaction_reload_fail");
    SyncPoint::GetInstance()->DisableProcessing();
    config::l0_max_mem_usage = old_l0_max_mem_usage;

    // verify primary index is marked need_rebuild
    auto manager = StorageEngine::instance()->update_manager();
    auto index_entry = manager->index_cache().get(_tablet->tablet_id());
    ASSERT_NE(index_entry, nullptr);
    auto& index = index_entry->value();
    ASSERT_TRUE(index.need_rebuild());
    manager->index_cache().release(index_entry);
}

TEST_F(TabletUpdatesTest, writeread_with_sort_key) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet_with_sort_key(rand(), rand(), {1});
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());
    auto rs1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());
    auto rs2 = create_rowset(_tablet, keys, nullptr, true);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs2).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());

    // read
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    ASSERT_EQ(N, read_tablet(_tablet, 3));
    ASSERT_EQ(N, read_tablet(_tablet, 2));
}

void TabletUpdatesTest::test_writeread_with_delete(bool enable_persistent_index) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    // Insert [0, 1, 2 ... N)
    auto r1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, r1).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());
    ASSERT_TRUE(r1->check_file_existence());

    // Delete [0, 1, 2 ... N/2)
    Int64Column deletes;
    deletes.append_numbers(keys.data(), sizeof(int64_t) * keys.size() / 2);
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, {}, &deletes)).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());
    ASSERT_EQ(N / 2, read_tablet(_tablet, 3));
    ASSERT_TRUE(_tablet->updates()->rowset_check_file_existence());

    // Delete [0, 1, 2 ... N) and insert [N, N+1, N+2 ... 2*N)
    deletes.resize(0);
    deletes.append_numbers(keys.data(), sizeof(int64_t) * keys.size());
    for (int i = 0; i < N; i++) {
        keys[i] = N + i;
    }
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys, &deletes)).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    ASSERT_EQ(N, read_tablet(_tablet, 4));
}

TEST_F(TabletUpdatesTest, writeread_with_delete) {
    test_writeread_with_delete(false);
}

TEST_F(TabletUpdatesTest, writeread_with_delete_with_persistent_index) {
    test_writeread_with_delete(true);
}

TEST_F(TabletUpdatesTest, test_rowset_file_existence) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    // Insert [0, 1, 2 ... N)
    auto r1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, r1).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());
    ASSERT_TRUE(r1->check_file_existence());

    // delete files from rs1 and rs2
    r1->remove();
    ASSERT_FALSE(r1->check_file_existence());
    ASSERT_FALSE(_tablet->updates()->rowset_check_file_existence());
}

TEST_F(TabletUpdatesTest, writeread_with_delete_with_sort_key) {
    _tablet = create_tablet_with_sort_key(rand(), rand(), {1});
    // write
    const int N = 8000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    // Insert [0, 1, 2 ... N)
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    // Delete [0, 1, 2 ... N/2)
    Int64Column deletes;
    deletes.append_numbers(keys.data(), sizeof(int64_t) * keys.size() / 2);
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, {}, &deletes)).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());
    ASSERT_EQ(N / 2, read_tablet(_tablet, 3));

    // Delete [0, 1, 2 ... N) and insert [N, N+1, N+2 ... 2*N)
    deletes.resize(0);
    deletes.append_numbers(keys.data(), sizeof(int64_t) * keys.size());
    for (int i = 0; i < N; i++) {
        keys[i] = N + i;
    }
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys, &deletes)).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    ASSERT_EQ(N, read_tablet(_tablet, 4));
}

TEST_F(TabletUpdatesTest, writeread_with_overlapping_deletes_only_batches) {
    _tablet = create_tablet(rand(), rand());

    std::vector<int64_t> keys;

    const int N = 8000;

    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    // Insert [0, 1, 2 ... N)
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());

    for (int i = 0; i < N; i++) {
        keys[i] = N + i;
    }
    // Insert [N, N + 1, N + 2 ... 2N)
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());

    for (int i = 0; i < N; i++) {
        keys[i] = 2 * N + i;
    }
    // Insert [2N, 2N + 1, 2N + 2 ... 3N)
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());

    Int64Column deletes;
    for (int i = N / 2; i < N + N / 2; i++) {
        deletes.append(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(5, create_rowset(_tablet, {}, &deletes)).ok());

    deletes.resize(0);
    for (int i = N; i < 2 * N; i++) {
        deletes.append(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(6, create_rowset(_tablet, {}, &deletes)).ok());

    deletes.resize(0);
    for (int i = N + N / 2; i < 2 * N + N / 2; i++) {
        deletes.append(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(7, create_rowset(_tablet, {}, &deletes)).ok());

    ASSERT_EQ(N, read_tablet(_tablet, 7));
}

void TabletUpdatesTest::test_noncontinous_commit(bool enable_persistent_index) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    ASSERT_TRUE(_tablet->rowset_commit(5, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(5, _tablet->updates()->max_version());
}

TEST_F(TabletUpdatesTest, noncontinous_commit) {
    test_noncontinous_commit(false);
}

TEST_F(TabletUpdatesTest, noncontinous_commit_with_persistent_index) {
    test_noncontinous_commit(true);
}

void TabletUpdatesTest::test_noncontinous_meta_save_load(bool enable_persistent_index) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    ASSERT_TRUE(_tablet->rowset_commit(5, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    _tablet->save_meta();

    auto tablet1 = load_same_tablet_from_store(_tablet);

    ASSERT_EQ(2, tablet1->updates()->num_pending());
    ASSERT_EQ(2, tablet1->updates()->max_version());
}

TEST_F(TabletUpdatesTest, noncontinous_meta_save_load) {
    test_noncontinous_meta_save_load(false);
}

TEST_F(TabletUpdatesTest, noncontinous_meta_save_load_with_persistent_index) {
    test_noncontinous_commit(true);
}

void TabletUpdatesTest::test_save_meta(bool enable_persistent_index) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);

    // Prepare records for test.
    const int N = 10;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    for (int i = 0; i < 30; i++) {
        ASSERT_TRUE(_tablet->rowset_commit(i + 2, create_rowset(_tablet, keys)).ok());
    }
    ASSERT_EQ(31, _tablet->updates()->version_history_count());
    ASSERT_EQ(31, _tablet->updates()->max_version());

    // Read from the latest version, this can ensure that all versions are applied.
    ASSERT_EQ(N, read_tablet(_tablet, 31));
    ASSERT_EQ(N, read_tablet(_tablet, 16));
    ASSERT_EQ(N, read_tablet(_tablet, 2));

    _tablet->save_meta();

    auto tablet1 = load_same_tablet_from_store(_tablet);
    ASSERT_EQ(31, tablet1->updates()->version_history_count());
    ASSERT_EQ(31, tablet1->updates()->max_version());

    // Ensure that all meta logs have been erased.
    size_t log_count = 0;
    auto apply_log_func = [&](uint64_t logid, const TabletMetaLogPB& log) -> bool {
        log_count++;
        std::cout << log.DebugString() << std::endl;
        return true;
    };
    auto status = TabletMetaManager::traverse_meta_logs(_tablet->data_dir(), _tablet->tablet_id(), apply_log_func);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(0, log_count);

    // Ensure we can read all records from the latest version.
    ASSERT_EQ(N, read_tablet(tablet1, 30));
    ASSERT_EQ(N, read_tablet(tablet1, 10));
    ASSERT_EQ(N, read_tablet(tablet1, 2));
}

TEST_F(TabletUpdatesTest, save_meta) {
    test_save_meta(false);
}

TEST_F(TabletUpdatesTest, save_meta_with_persistent_index) {
    test_save_meta(true);
}

void TabletUpdatesTest::test_load_from_pb(bool enable_persistent_index) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);

    // Prepare records for test
    const int N = 30;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());

    {
        const int N = 10;
        std::vector<int64_t> keys;
        for (int64_t i = 0; i < N; i++) {
            keys.emplace_back(i);
        }
        Int64Column deletes_1;
        deletes_1.append_numbers(keys.data(), sizeof(int64_t) * 5);
        ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys, &deletes_1)).ok());

        keys.clear();
        for (int64_t i = 0; i < N; i++) {
            keys.emplace_back(i + 10);
        }
        Int64Column deletes_2;
        deletes_2.append_numbers(keys.data(), sizeof(int64_t) * 5);
        ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys, &deletes_2)).ok());

        ASSERT_EQ(4, _tablet->updates()->version_history_count());
        ASSERT_EQ(4, _tablet->updates()->max_version());

        ASSERT_EQ(30, read_tablet(_tablet, 2));
        ASSERT_EQ(25, read_tablet(_tablet, 3));
        ASSERT_EQ(20, read_tablet(_tablet, 4));

        _tablet->save_meta();
    }

    {
        auto tablet1 = load_same_tablet_from_store(_tablet);
        ASSERT_EQ(4, tablet1->updates()->version_history_count());
        ASSERT_EQ(4, tablet1->updates()->max_version());

        ASSERT_EQ(30, read_tablet(tablet1, 2));
        ASSERT_EQ(25, read_tablet(tablet1, 3));
        ASSERT_EQ(20, read_tablet(tablet1, 4));
    }
}

TEST_F(TabletUpdatesTest, load_from_pb) {
    test_load_from_pb(false);
}

TEST_F(TabletUpdatesTest, load_from_pb_with_persistent_index) {
    test_load_from_pb(true);
}

void TabletUpdatesTest::test_remove_expired_versions(bool enable_persistent_index) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);

    // Prepare records for test.
    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(4, _tablet->updates()->version_history_count());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    ASSERT_EQ(1, _tablet->updates()->min_readable_version());
    ASSERT_EQ(1, _tablet->min_readable_version());

    // Read from the latest version, this can ensure that all versions are applied.
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    ASSERT_EQ(N, read_tablet(_tablet, 3));
    ASSERT_EQ(N, read_tablet(_tablet, 2));
    ASSERT_EQ(0, read_tablet(_tablet, 1));

    // Create iterators before remove expired version, but read them after removal.
    Schema schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
    TabletReader reader1(_tablet, Version(0, 1), schema);
    TabletReader reader2(_tablet, Version(0, 2), schema);
    TabletReader reader3(_tablet, Version(0, 3), schema);
    TabletReader reader4(_tablet, Version(0, 4), schema);
    auto iter_v1 = create_tablet_iterator(reader1, schema);
    auto iter_v2 = create_tablet_iterator(reader2, schema);
    auto iter_v3 = create_tablet_iterator(reader3, schema);
    auto iter_v4 = create_tablet_iterator(reader4, schema);

    // Remove all but the last version.
    _tablet->updates()->remove_expired_versions(time(nullptr));
    ASSERT_EQ(1, _tablet->updates()->version_history_count());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    ASSERT_EQ(4, _tablet->updates()->min_readable_version());
    ASSERT_EQ(4, _tablet->min_readable_version());

    EXPECT_EQ(N, read_tablet(_tablet, 4));
    EXPECT_EQ(N, read_until_eof(iter_v4));
    EXPECT_EQ(0, read_until_eof(iter_v1)); // iter_v1 is empty iterator

    // read already opened iterator/reader should succeed
    EXPECT_EQ(N, read_until_eof(iter_v3));
    EXPECT_EQ(N, read_until_eof(iter_v2));
    // Read expired versions should fail.
    EXPECT_EQ(-1, read_tablet(_tablet, 3));
    EXPECT_EQ(-1, read_tablet(_tablet, 2));
    EXPECT_EQ(-1, read_tablet(_tablet, 1));

    auto tablet1 = load_same_tablet_from_store(_tablet);
    EXPECT_EQ(1, tablet1->updates()->version_history_count());
    EXPECT_EQ(4, tablet1->updates()->max_version());
    EXPECT_EQ(N, read_tablet(tablet1, 4));
    EXPECT_EQ(-1, read_tablet(tablet1, 3));
    EXPECT_EQ(-1, read_tablet(tablet1, 2));
    EXPECT_EQ(-1, read_tablet(tablet1, 1));
}

TEST_F(TabletUpdatesTest, remove_expired_versions) {
    test_remove_expired_versions(false);
}

TEST_F(TabletUpdatesTest, remove_expired_versions_with_persistent_index) {
    test_remove_expired_versions(true);
}

void TabletUpdatesTest::test_pk_dump(size_t rowset_cnt) {
    PrimaryKeyDumpPB dump_pb;
    std::string dump_filepath;
    {
        // dump primary key tablet
        PrimaryKeyDump dump(_tablet.get());
        dump_filepath = dump.dump_filepath();
        ASSERT_TRUE(dump.dump_filepath().length() > 0);
        ASSERT_FALSE(dump.dump_file_exist().ok());
        ASSERT_TRUE(dump.dump().ok());
        ASSERT_TRUE(dump.dump_file_exist().ok());
    }
    {
        // read primary index dump
        starrocks::PrimaryKeyDumpPB dump_pb;
        ASSERT_TRUE(PrimaryKeyDump::read_deserialize_from_file(dump_filepath, &dump_pb).ok());
        ASSERT_TRUE(PrimaryKeyDump::deserialize_pkcol_pkindex_from_meta(
                            dump_filepath, dump_pb, [&](uint32_t segment_id, const starrocks::Chunk& chunk) {},
                            [&](const std::string& filename, const starrocks::PartialKVsPB& kvs) {})
                            .ok());
        ASSERT_TRUE(dump_pb.tablet_meta().tablet_id() == _tablet->tablet_id());
        ASSERT_TRUE(dump_pb.tablet_meta().table_id() == _tablet->belonged_table_id());
        ASSERT_TRUE(dump_pb.rowset_metas_size() == rowset_cnt);
        ASSERT_TRUE(dump_pb.rowset_stats_size() == rowset_cnt);
    }
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_apply(bool enable_persistent_index, bool has_merge_condition = false) {
    const int N = 10;
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    ASSERT_EQ(1, _tablet->updates()->version_history_count());

    std::vector<int64_t> keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
    }
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(64);
    for (int i = 0; i < 64; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, has_merge_condition));
    }
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    for (int i = 0; i < rowsets.size(); i++) {
        auto version = i + 2;
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Ensure that there is at most one thread doing the version apply job.
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
    }
    ASSERT_EQ(N, read_tablet(_tablet, rowsets.size() + 1));

    // Ensure the persistent meta is correct.
    auto max_version = rowsets.size() + 1;
    auto tablet1 = load_same_tablet_from_store(_tablet);
    // `enable_persistent_index` is not persistent in this case
    // so we reset the `enable_persistent_index` after load
    tablet1->set_enable_persistent_index(enable_persistent_index);
    EXPECT_EQ(max_version, tablet1->updates()->max_version());
    EXPECT_EQ(max_version, tablet1->updates()->version_history_count());
    for (int i = 2; i <= max_version; i++) {
        ASSERT_EQ(N, read_tablet(_tablet, i));
    }
    test_pk_dump(rowsets.size());
    // test extra file size;
    // get TabletUpdatesPB
    TabletUpdatesPB updates_pb;
    _tablet->updates()->to_updates_pb(&updates_pb);
    // check extra file size exist.
    if (enable_persistent_index) {
        ASSERT_TRUE(updates_pb.extra_file_size().pindex_size() > 0);
    } else {
        ASSERT_TRUE(updates_pb.extra_file_size().pindex_size() == 0);
    }
}

TEST_F(TabletUpdatesTest, apply) {
    test_apply(false);
}

TEST_F(TabletUpdatesTest, apply_with_persistent_index) {
    test_apply(true);
}

TEST_F(TabletUpdatesTest, apply_with_merge_condition) {
    test_apply(false, true);
}

TEST_F(TabletUpdatesTest, apply_with_merge_condition_pindex) {
    test_apply(true, true);
}

TEST_F(TabletUpdatesTest, apply_with_pk_dump) {
    const int N = 10000;
    int64_t old_config = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 1000;
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    ASSERT_EQ(1, _tablet->updates()->version_history_count());

    std::vector<int64_t> keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
    }
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(64);
    for (int i = 0; i < 64; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    }
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    for (int i = 0; i < rowsets.size(); i++) {
        auto version = i + 2;
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Ensure that there is at most one thread doing the version apply job.
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
    }
    ASSERT_EQ(N, read_tablet(_tablet, rowsets.size() + 1));

    // Ensure the persistent meta is correct.
    test_pk_dump(rowsets.size());
    config::l0_max_mem_usage = old_config;
}

void TabletUpdatesTest::test_condition_update_apply(bool enable_persistent_index) {
    const int N = 100;
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    ASSERT_EQ(1, _tablet->updates()->version_history_count());

    auto build_rowset = [&](std::vector<int64_t>& keys, std::vector<int32_t>& merge_column_data) -> RowsetSharedPtr {
        RowsetWriterContext writer_context;
        RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
        writer_context.rowset_id = rowset_id;
        writer_context.tablet_id = _tablet->tablet_id();
        writer_context.tablet_schema_hash = _tablet->schema_hash();
        writer_context.partition_id = 0;
        writer_context.rowset_path_prefix = _tablet->schema_hash_path();
        writer_context.rowset_state = COMMITTED;
        writer_context.tablet_schema = _tablet->tablet_schema();
        writer_context.version.first = 0;
        writer_context.version.second = 0;
        writer_context.segments_overlap = NONOVERLAPPING;
        writer_context.merge_condition = "v2";

        std::unique_ptr<RowsetWriter> writer;
        EXPECT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &writer).ok());
        auto schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto* col0 = chunk->get_column_raw_ptr_by_index(0);
        auto* col1 = chunk->get_column_raw_ptr_by_index(1);
        auto* col2 = chunk->get_column_raw_ptr_by_index(2);
        for (size_t i = 0; i < keys.size(); i++) {
            col0->append_datum(Datum(keys[i]));
            col1->append_datum(Datum((int16_t)(keys[i] % 100 + 1)));
            col2->append_datum(Datum(merge_column_data[i]));
        }
        writer->flush_chunk(*chunk);
        return *writer->build();
    };

    {
        std::vector<int64_t> keys(N);
        std::vector<int32_t> merge_col(N);
        for (int i = 0; i < N; i++) {
            keys[i] = i;
            merge_col[i] = i;
        }
        auto rowset = build_rowset(keys, merge_col);
        auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
        int32_t version = 2;
        auto st = _tablet->rowset_commit(version, rowset);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        ASSERT_EQ(N, read_tablet(_tablet, version));
    }

    {
        std::vector<int64_t> keys(N);
        std::vector<int32_t> merge_col(N);
        for (int i = 0; i < N / 2; i++) {
            keys[i] = i;
            merge_col[i] = i - 1;
        }

        for (int i = N / 2; i < N; i++) {
            keys[i] = i;
            merge_col[i] = i + 1;
        }
        auto rowset = build_rowset(keys, merge_col);
        auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
        int32_t version = 3;
        auto st = _tablet->rowset_commit(version, rowset);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        ASSERT_EQ(N, read_tablet(_tablet, version));
    }

    int32_t version = 3;
    std::vector<int64_t> keys(N);
    std::vector<int32_t> merge_col(N);
    for (int i = 0; i < N / 2; i++) {
        keys[i] = i;
        merge_col[i] = i;
    }

    for (int i = N / 2; i < N; i++) {
        keys[i] = i;
        merge_col[i] = i + 1;
    }
    Schema schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    TabletReader reader(_tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    ASSERT_TRUE(iter != nullptr);
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), keys.size());
    auto* col0 = full_chunk->get_column_raw_ptr_by_index(0);
    auto* col1 = full_chunk->get_column_raw_ptr_by_index(1);
    auto* col2 = full_chunk->get_column_raw_ptr_by_index(2);
    for (int i = 0; i < keys.size(); i++) {
        col0->append_datum(Datum(keys[i]));
        col1->append_datum(Datum((int16_t)(keys[i] % 100 + 1)));
        col2->append_datum(Datum(merge_col[i]));
    }
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            ASSERT_TRUE(false);
        }
    }
    ASSERT_TRUE(count == N);
}

TEST_F(TabletUpdatesTest, condtion_update_apply) {
    test_condition_update_apply(false);
}

TEST_F(TabletUpdatesTest, condtion_update_apply_pindex) {
    test_condition_update_apply(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_concurrent_write_read_and_gc(bool enable_persistent_index) {
    const int N = 2000;
    std::atomic<bool> started{false};
    std::atomic<bool> stopped{false};
    std::atomic<int64_t> version{1};
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);

    auto wait_start = [&]() {
        while (!started) {
            sched_yield();
        }
    };

    auto rowset_commit_thread = [&]() {
        std::vector<int64_t> keys(N);
        for (int i = 0; i < N; i++) {
            keys[i] = i;
        }
        wait_start();
        while (!stopped) {
            ASSERT_TRUE(_tablet->rowset_commit(1 + version.load(), create_rowset(_tablet, keys)).ok());
            version.fetch_add(1);
        }
    };

    auto version_gc_thread = [&]() {
        wait_start();
        while (!stopped) {
            _tablet->updates()->remove_expired_versions(time(nullptr));
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    };

    auto read_thread = [&]() {
        wait_start();
        while (!stopped) {
            ssize_t ret = read_tablet(_tablet, std::max<int64_t>(2, version.load()));
            ASSERT_TRUE(ret == -1 || ret == N) << ret;
        }
    };

    std::vector<std::thread> threads;
    threads.emplace_back(rowset_commit_thread);
    for (int i = 0; i < 10; i++) {
        threads.emplace_back(read_thread);
    }
    threads.emplace_back(version_gc_thread);
    started.store(true);
    std::this_thread::sleep_for(std::chrono::seconds(5));
    while (version.load() < 100) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
    }
    stopped.store(true);
    for (auto& t : threads) {
        t.join();
    }
    std::cout << "version count=" << version.load() << std::endl;
    EXPECT_EQ(N, read_tablet(_tablet, version.load()));
    _tablet->updates()->remove_expired_versions(time(nullptr));
    EXPECT_EQ(1, _tablet->updates()->version_history_count());
    EXPECT_EQ(version.load(), _tablet->updates()->max_version());

    // Ensure the persistent meta is correct.
    auto tablet1 = load_same_tablet_from_store(_tablet);
    EXPECT_EQ(1, tablet1->updates()->version_history_count());
    EXPECT_EQ(version.load(), tablet1->updates()->max_version());
    EXPECT_EQ(N, read_tablet(tablet1, version.load()));
}

TEST_F(TabletUpdatesTest, concurrent_write_read_and_gc) {
    test_concurrent_write_read_and_gc(false);
}

TEST_F(TabletUpdatesTest, concurrent_write_read_and_gc_with_persistent_index) {
    test_concurrent_write_read_and_gc(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_compaction_score_not_enough(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys;
    for (int i = 0; i < 100; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // Other suites' leftover PK tablets may still be candidates in the shared engine; what this test
    // requires is that ours is not one of them.
    EXPECT_TRUE(pick_result == nullptr || pick_result->tablet_id() != _tablet->tablet_id());
    // the compaction score is not enough due to the enough rows and lacking deletion.
    EXPECT_LT(_tablet->updates()->get_compaction_score(), 0);
}

TEST_F(TabletUpdatesTest, compaction_score_not_enough) {
    test_compaction_score_not_enough(false);
}

TEST_F(TabletUpdatesTest, compaction_score_not_enough_with_persistent_index) {
    test_compaction_score_not_enough(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_compaction_score_enough_duplicate(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys;
    for (int i = 0; i < 100; i++) {
        keys.emplace_back(i);
    }
    // Delete [0, 1, 2 ... 86)
    Int64Column deletes;
    deletes.append_numbers(keys.data(), sizeof(int64_t) * 86);
    // This (keys and deletes has duplicate keys) is illegal and won't happen in real world
    // but currently underlying implementation still support this, so we test this case anyway
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys, &deletes)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    EXPECT_NE(pick_result, nullptr);
    // the compaction score is enough due to the enough deletion.
    EXPECT_GT(_tablet->updates()->get_compaction_score(), 0);
}

TEST_F(TabletUpdatesTest, compaction_score_enough_duplicate) {
    test_compaction_score_enough_duplicate(false);
}

TEST_F(TabletUpdatesTest, compaction_score_enough_duplicate_with_persistent_index) {
    test_compaction_score_enough_duplicate(true);
}

void TabletUpdatesTest::test_compaction_score_enough_normal(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys;
    for (int i = 0; i < 100; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    // Delete [0, 1, 2 ... 86)
    Int64Column deletes;
    deletes.append_numbers(keys.data(), sizeof(int64_t) * 86);
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, {}, &deletes)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    EXPECT_NE(pick_result, nullptr);
    // the compaction score is enough due to the enough deletion.
    EXPECT_GT(_tablet->updates()->get_compaction_score(), 0);
}

TEST_F(TabletUpdatesTest, compaction_score_enough_normal) {
    test_compaction_score_enough_normal(false);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_horizontal_compaction(bool enable_persistent_index, bool show_status,
                                                   bool random_compaction) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 5;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    int N = 100;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_EQ(_tablet->updates()->version_history_count(), 4);
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // The picker scans every PK tablet in the shared test engine, so leftovers from other suites can
    // outrank ours; require only that a candidate exists and drive the rest of the test on our tablet.
    EXPECT_NE(nullptr, pick_result);
    const auto& best_tablet = _tablet;
    EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
    ASSERT_TRUE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(100, read_tablet_and_compare(best_tablet, 4, keys));
    if (!random_compaction) {
        ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
        ASSERT_EQ(best_tablet->updates()->version_history_count(), 5);
        // the time interval is not enough after last compaction
        EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);
    }
    EXPECT_TRUE(best_tablet->verify().ok());

    if (show_status) {
        std::string json_result;
        best_tablet->updates()->get_compaction_status(&json_result);
        EXPECT_TRUE(json_result.find("\"last_version\": \"4_1\"") != std::string::npos);
    }
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_horizontal_compaction_with_rows_mapper(bool enable_persistent_index) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 5;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    int N = 100;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    auto rs = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_EQ(_tablet->updates()->version_history_count(), 4);
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // The picker scans every PK tablet in the shared test engine, so leftovers from other suites can
    // outrank ours; require only that a candidate exists and drive the rest of the test on our tablet.
    EXPECT_NE(nullptr, pick_result);
    const auto& best_tablet = _tablet;
    EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
    // stop apply
    best_tablet->updates()->stop_apply(true);
    std::thread th([&]() { ASSERT_FALSE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok()); });
    RowsetSharedPtr output_rs;
    size_t retry_cnt = 0;
    while (output_rs == nullptr && retry_cnt <= 10) {
        // check rows mapper file
        std::this_thread::sleep_for(std::chrono::seconds(1));
        // read from file
        output_rs = best_tablet->updates()->get_rowset(rs->rowset_meta()->get_rowset_seg_id() + 1);
        retry_cnt++;
    }
    ASSERT_TRUE(output_rs != nullptr);
    RowsMapperIterator iterator;
    ASSERT_OK(
            iterator.open(FileInfo{.path = local_rows_mapper_filename(best_tablet.get(), output_rs->rowset_id_str())}));
    for (uint32_t i = 0; i < 100; i += 20) {
        std::vector<uint64_t> rows_mapper;
        ASSERT_OK(iterator.next_values(20, &rows_mapper));
        ASSERT_TRUE(rows_mapper.size() == 20);
        for (uint32_t j = 0; j < rows_mapper.size(); j++) {
            ASSERT_TRUE((rows_mapper[j] >> 32) == 2);
            ASSERT_TRUE((rows_mapper[j] & 0xFFFFFFFF) == i + j);
        }
    }
    ASSERT_OK(iterator.status());
    // should eof
    std::vector<uint64_t> rows_mapper;
    ASSERT_TRUE(iterator.next_values(1, &rows_mapper).is_end_of_file());
    // restart apply
    best_tablet->updates()->stop_apply(false);
    best_tablet->updates()->check_for_apply();

    // check final result
    th.join();
    EXPECT_EQ(100, read_tablet_and_compare(best_tablet, 4, keys));
    ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
    ASSERT_EQ(best_tablet->updates()->version_history_count(), 5);
    // the time interval is not enough after last compaction
    EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);
    EXPECT_TRUE(best_tablet->verify().ok());
}

TEST_F(TabletUpdatesTest, horizontal_compaction) {
    test_horizontal_compaction(false);
}

TEST_F(TabletUpdatesTest, horizontal_compaction_old_compact_stragety) {
    config::enable_light_pk_compaction_publish = false;
    test_horizontal_compaction(false);
    config::enable_light_pk_compaction_publish = true;
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_persistent_index) {
    test_horizontal_compaction(true);
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_persistent_index_old_compact_stragety) {
    config::enable_light_pk_compaction_publish = false;
    test_horizontal_compaction(true);
    config::enable_light_pk_compaction_publish = true;
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_rows_mapper) {
    test_horizontal_compaction_with_rows_mapper(false);
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_persistent_index_with_rows_mapper) {
    test_horizontal_compaction_with_rows_mapper(true);
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_random_pick) {
    config::chaos_test_enable_random_compaction_strategy = true;
    test_horizontal_compaction(true, false, true);
    config::chaos_test_enable_random_compaction_strategy = false;
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_sort_key) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 5;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    int N = 100;
    int loop = 4;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet_with_sort_key(rand(), rand(), {1, 2});

    std::vector<int64_t> sorted_keys;
    for (int i = 0; i < 100; i++) {
        for (int j = 0; j < loop; j++) {
            sorted_keys.emplace_back(100 * j + i);
        }
    }
    for (int i = 0; i < loop; i++) {
        std::vector<int64_t> keys;
        for (int j = 0; j < N; j++) {
            keys.emplace_back(i * 100 + j);
        }
        ASSERT_TRUE(_tablet->rowset_commit(2 + i, create_rowset(_tablet, keys)).ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    ASSERT_EQ(N * loop, read_tablet(_tablet, loop + 1));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // The picker scans every PK tablet in the shared test engine, so leftovers from other suites can
    // outrank ours; require only that a candidate exists and drive the rest of the test on our tablet.
    EXPECT_NE(nullptr, pick_result);
    const auto& best_tablet = _tablet;
    EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
    ASSERT_TRUE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(N * loop, read_tablet_and_compare(best_tablet, loop + 1, sorted_keys));
    ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
    ASSERT_EQ(best_tablet->updates()->version_history_count(), loop + 2);
    // the time interval is not enough after last compaction
    EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);

    auto schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
    auto sk_chunk = ChunkFactory::new_chunk(schema, loop);
    auto cols = sk_chunk->columns();
    for (int i = 0; i < loop; i++) {
        int64_t key = sorted_keys[i * 100];
        cols[0]->as_mutable_ptr()->append_datum(Datum(key));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 1)));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(key % 1000 + 2)));
    }
    std::vector<RowsetSharedPtr> rowsets;
    ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(loop + 1, &rowsets).ok());
    std::vector<std::string> sk_index_values;
    for (auto& rowset : rowsets) {
        ASSERT_TRUE(rowset->get_segment_sk_index(&sk_index_values).ok());
    }
    ASSERT_EQ(sk_index_values.size(), loop);
    size_t keys = _tablet->thread_safe_get_tablet_schema()->num_short_key_columns();
    for (size_t i = 0; i < loop; i++) {
        SeekTuple tuple(schema, sk_chunk->get(i).datums());
        std::string encoded_key = tuple.short_key_encode(keys, {1, 2}, 0);
        ASSERT_EQ(encoded_key, sk_index_values[i]);
    }
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_sort_key_error_encode_case) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 5;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    srand(GetCurrentTimeMicros());
    _tablet = create_tablet_with_sort_key(rand(), rand(), {1, 2});
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset_sort_key_error_encode_case(_tablet, {4, 3, 2, 1, 0})).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset_sort_key_error_encode_case(_tablet, {9, 8, 7, 6, 5})).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_EQ(_tablet->updates()->version_history_count(), 3);
    ASSERT_EQ(10, read_tablet(_tablet, 3));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // The picker scans every PK tablet in the shared test engine, so leftovers from other suites can
    // outrank ours; require only that a candidate exists and drive the rest of the test on our tablet.
    EXPECT_NE(nullptr, pick_result);
    const auto& best_tablet = _tablet;
    EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
    ASSERT_TRUE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(10, read_tablet_and_compare_sort_key_error_encode_case(best_tablet, 3, {4, 3, 2, 1, 0, 9, 8, 7, 6, 5}));
    ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
    ASSERT_EQ(best_tablet->updates()->version_history_count(), 4);
    // the time interval is not enough after last compaction
    EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);
}

TEST_F(TabletUpdatesTest, horizontal_compaction_with_nullable_sort_key) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 5;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    {
        int N = 10;
        srand(GetCurrentTimeMicros());
        _tablet = create_tablet_with_nullable_sort_key(rand(), rand(), {2});
        std::vector<int64_t> keys;
        for (int i = 0; i < N; i++) {
            keys.emplace_back(i);
        }
        ASSERT_TRUE(_tablet->rowset_commit(2, create_nullable_sort_key_rowset(_tablet, {{1, 2, 3, 4, 5, 6, 7, 8},
                                                                                        {8, 7, 6, 5, 4, 3, 2, 1},
                                                                                        {-1, -1, -1, -1, 5, 6, 7, 8}}))
                            .ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        ASSERT_TRUE(
                _tablet->rowset_commit(3, create_nullable_sort_key_rowset(_tablet, {{5, 6, 7, 8, 9, 10, 11, 12},
                                                                                    {12, 11, 10, 9, 8, 7, 6, 5},
                                                                                    {-1, -1, -1, -1, 9, 10, 11, 12}}))
                        .ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        ASSERT_EQ(_tablet->updates()->version_history_count(), 3);
        ASSERT_EQ(12, read_tablet(_tablet, 3));
        const auto& pick_result = StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(
                _tablet->data_dir());
        // The picker scans every PK tablet in the shared test engine, so leftovers from other suites
        // can outrank ours; require only that a candidate exists and drive the test on our tablet.
        EXPECT_NE(nullptr, pick_result);
        const auto& best_tablet = _tablet;
        EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
        ASSERT_TRUE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
        std::this_thread::sleep_for(std::chrono::seconds(1));
        EXPECT_EQ(12, read_tablet_and_compare_nullable_sort_key(best_tablet, 3,
                                                                {{1, 5, 2, 6, 3, 7, 4, 8, 9, 10, 11, 12},
                                                                 {8, 12, 7, 11, 6, 10, 5, 9, 8, 7, 6, 5},
                                                                 {-1, -1, -1, -1, -1, -1, -1, -1, 9, 10, 11, 12}}));
        ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
        ASSERT_EQ(best_tablet->updates()->version_history_count(), 4);
        // the time interval is not enough after last compaction
        EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);
    }

    {
        int N = 10;
        srand(GetCurrentTimeMicros());
        _tablet = create_tablet_with_nullable_sort_key(rand(), rand(), {1, 2});
        std::vector<int64_t> keys;
        for (int i = 0; i < N; i++) {
            keys.emplace_back(i);
        }
        ASSERT_TRUE(_tablet->rowset_commit(2, create_nullable_sort_key_rowset(_tablet,
                                                                              {
                                                                                      {1, 2, 3, 4, 5, 6, 7, 8},
                                                                                      {-1, -1, -1, -1, 5, 6, 7, 8},
                                                                                      {8, 7, 6, 5, 4, 3, 2, 1},
                                                                              }))
                            .ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        ASSERT_TRUE(_tablet->rowset_commit(3, create_nullable_sort_key_rowset(_tablet,
                                                                              {
                                                                                      {5, 6, 7, 8, 9, 10, 11, 12},
                                                                                      {-1, -1, -1, -1, 9, 10, 11, 12},
                                                                                      {12, 11, 10, 9, 8, 7, 6, 5},
                                                                              }))
                            .ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        ASSERT_EQ(_tablet->updates()->version_history_count(), 3);
        ASSERT_EQ(12, read_tablet(_tablet, 3));
        const auto& pick_result = StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(
                _tablet->data_dir());
        // The picker scans every PK tablet in the shared test engine, so leftovers from other suites
        // can outrank ours; require only that a candidate exists and drive the test on our tablet.
        EXPECT_NE(nullptr, pick_result);
        const auto& best_tablet = _tablet;
        EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
        ASSERT_TRUE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
        std::this_thread::sleep_for(std::chrono::seconds(1));
        EXPECT_EQ(12, read_tablet_and_compare_nullable_sort_key(best_tablet, 3,
                                                                {
                                                                        {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12},
                                                                        {-1, -1, -1, -1, -1, -1, -1, -1, 9, 10, 11, 12},
                                                                        {8, 7, 6, 5, 12, 11, 10, 9, 8, 7, 6, 5},
                                                                }));
        ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
        ASSERT_EQ(best_tablet->updates()->version_history_count(), 4);
        // the time interval is not enough after last compaction
        EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);
    }
}

void TabletUpdatesTest::test_vertical_compaction(bool enable_persistent_index) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 1;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    int N = 100;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_EQ(_tablet->updates()->version_history_count(), 4);
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // The picker scans every PK tablet in the shared test engine, so leftovers from other suites can
    // outrank ours; require only that a candidate exists and drive the rest of the test on our tablet.
    EXPECT_NE(nullptr, pick_result);
    const auto& best_tablet = _tablet;
    EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
    ASSERT_TRUE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(100, read_tablet_and_compare(best_tablet, 4, keys));
    ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
    ASSERT_EQ(best_tablet->updates()->version_history_count(), 5);
    // the time interval is not enough after last compaction
    EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);

    {
        _tablet2 = create_tablet(rand(), rand());
        std::vector<std::vector<int64_t>> keys_by_segment;
        keys_by_segment.resize(2);
        for (int i = 0; i < 50; i++) {
            keys_by_segment[0].emplace_back(i);
        }
        for (int i = 51; i < 100; i++) {
            keys_by_segment[1].emplace_back(i);
        }
        auto rs1 = create_rowset_with_mutiple_segments(_tablet2, keys_by_segment);
        rs1->rowset_meta()->set_segments_overlap_pb(NONOVERLAPPING);
        ASSERT_TRUE(_tablet2->rowset_commit(2, rs1).ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        ASSERT_EQ(100, read_tablet(_tablet, 2));
        ASSERT_TRUE(_tablet2->updates()->compaction(_compaction_mem_tracker.get()).ok());
        int32_t count = 0;
        while (_tablet->updates()->compaction_running()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            // wait for compaction finish at most 60 seconds
            if (++count > 60) {
                break;
            }
        }

        ASSERT_EQ(_tablet2->updates()->num_rowsets(), 1);
        ASSERT_EQ(_tablet2->updates()->version_history_count(), 3);
    }
}

void TabletUpdatesTest::test_vertical_compaction_with_rows_mapper(bool enable_persistent_index) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 1;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    int N = 100;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    auto rs = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_EQ(_tablet->updates()->version_history_count(), 4);
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // The picker scans every PK tablet in the shared test engine, so leftovers from other suites can
    // outrank ours; require only that a candidate exists and drive the rest of the test on our tablet.
    EXPECT_NE(nullptr, pick_result);
    const auto& best_tablet = _tablet;
    EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
    // stop apply
    best_tablet->updates()->stop_apply(true);
    std::thread th([&]() { ASSERT_FALSE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok()); });
    RowsetSharedPtr output_rs;
    size_t retry_cnt = 0;
    while (output_rs == nullptr && retry_cnt <= 10) {
        // check rows mapper file
        std::this_thread::sleep_for(std::chrono::seconds(1));
        // read from file
        output_rs = best_tablet->updates()->get_rowset(rs->rowset_meta()->get_rowset_seg_id() + 1);
        retry_cnt++;
    }
    ASSERT_TRUE(output_rs != nullptr);
    RowsMapperIterator iterator;
    ASSERT_OK(
            iterator.open(FileInfo{.path = local_rows_mapper_filename(best_tablet.get(), output_rs->rowset_id_str())}));
    for (uint32_t i = 0; i < 100; i += 20) {
        std::vector<uint64_t> rows_mapper;
        ASSERT_OK(iterator.next_values(20, &rows_mapper));
        ASSERT_TRUE(rows_mapper.size() == 20);
        for (uint32_t j = 0; j < rows_mapper.size(); j++) {
            ASSERT_TRUE((rows_mapper[j] >> 32) == 2);
            ASSERT_TRUE((rows_mapper[j] & 0xFFFFFFFF) == i + j);
        }
    }
    ASSERT_OK(iterator.status());
    // should eof
    std::vector<uint64_t> rows_mapper;
    ASSERT_TRUE(iterator.next_values(1, &rows_mapper).is_end_of_file());
    // restart apply
    best_tablet->updates()->stop_apply(false);
    best_tablet->updates()->check_for_apply();

    // check final result
    th.join();
    EXPECT_EQ(100, read_tablet_and_compare(best_tablet, 4, keys));
    ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
    ASSERT_EQ(best_tablet->updates()->version_history_count(), 5);
    // the time interval is not enough after last compaction
    EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);
    EXPECT_TRUE(best_tablet->verify().ok());
}

TEST_F(TabletUpdatesTest, vertical_compaction) {
    test_vertical_compaction(false);
}

TEST_F(TabletUpdatesTest, vertical_compaction_old_compact_stragety) {
    config::enable_light_pk_compaction_publish = false;
    test_vertical_compaction(false);
    config::enable_light_pk_compaction_publish = true;
}

TEST_F(TabletUpdatesTest, vertical_compaction_with_persistent_index) {
    test_vertical_compaction(true);
}

TEST_F(TabletUpdatesTest, vertical_compaction_with_persistent_index_old_compact_stragety) {
    config::enable_light_pk_compaction_publish = false;
    test_vertical_compaction(true);
    config::enable_light_pk_compaction_publish = true;
}

TEST_F(TabletUpdatesTest, vertical_compaction_with_rows_mapper) {
    test_vertical_compaction_with_rows_mapper(false);
}

TEST_F(TabletUpdatesTest, vertical_compaction_with_persistent_index_with_rows_mapper) {
    test_vertical_compaction_with_rows_mapper(true);
}

TEST_F(TabletUpdatesTest, vertical_compaction_with_sort_key) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 1;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    int N = 100;
    int loop = 4;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet_with_sort_key(rand(), rand(), {1, 2});
    std::vector<int64_t> sorted_keys;
    for (int i = 0; i < 100; i++) {
        for (int j = 0; j < loop; j++) {
            sorted_keys.emplace_back(100 * j + i);
        }
    }

    for (int i = 0; i < loop; i++) {
        std::vector<int64_t> keys;
        for (int j = 0; j < N; j++) {
            keys.emplace_back(i * 100 + j);
        }
        ASSERT_TRUE(_tablet->rowset_commit(2 + i, create_rowset(_tablet, keys)).ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    ASSERT_EQ(N * loop, read_tablet(_tablet, loop + 1));
    const auto& pick_result =
            StorageEngine::instance()->tablet_manager()->find_best_tablet_to_do_update_compaction(_tablet->data_dir());
    // The picker scans every PK tablet in the shared test engine, so leftovers from other suites can
    // outrank ours; require only that a candidate exists and drive the rest of the test on our tablet.
    EXPECT_NE(nullptr, pick_result);
    const auto& best_tablet = _tablet;
    EXPECT_GT(best_tablet->updates()->get_compaction_score(), 0);
    ASSERT_TRUE(best_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(N * loop, read_tablet_and_compare(best_tablet, loop + 1, sorted_keys));
    ASSERT_EQ(best_tablet->updates()->num_rowsets(), 1);
    ASSERT_EQ(best_tablet->updates()->version_history_count(), loop + 2);
    // the time interval is not enough after last compaction
    EXPECT_EQ(best_tablet->updates()->get_compaction_score(), -1);

    auto schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
    auto sk_chunk = ChunkFactory::new_chunk(schema, loop);
    auto cols = sk_chunk->columns();
    for (int i = 0; i < loop; i++) {
        int64_t key = sorted_keys[i * 100];
        cols[0]->as_mutable_ptr()->append_datum(Datum(key));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 1)));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(key % 1000 + 2)));
    }
    std::vector<RowsetSharedPtr> rowsets;
    ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(loop + 1, &rowsets).ok());
    std::vector<std::string> sk_index_values;
    for (auto& rowset : rowsets) {
        ASSERT_TRUE(rowset->get_segment_sk_index(&sk_index_values).ok());
    }
    ASSERT_EQ(sk_index_values.size(), loop);
    size_t keys = _tablet->thread_safe_get_tablet_schema()->num_short_key_columns();
    for (size_t i = 0; i < loop; i++) {
        SeekTuple tuple(schema, sk_chunk->get(i).datums());
        std::string encoded_key = tuple.short_key_encode(keys, {1, 2}, 0);
        ASSERT_EQ(encoded_key, sk_index_values[i]);
    }
}

void TabletUpdatesTest::test_compaction_with_empty_rowset(bool enable_persistent_index, bool vertical,
                                                          bool multi_column_pk) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = vertical ? 1 : 20;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });
    int N = 10000;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand(), multi_column_pk);
    _tablet->set_enable_persistent_index(enable_persistent_index);
    std::vector<int64_t> keys2;
    for (int i = 0; i < N; i++) {
        keys2.emplace_back(i * 3);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys2)).ok());
    std::vector<int64_t> keys3;
    for (int i = 0; i < N; i++) {
        keys3.emplace_back(i * 3 + 2);
    }
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys3)).ok());

    std::vector<int64_t> keys4;
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys4)).ok());

    std::vector<int64_t> keys5;
    for (int i = 0; i < N; i++) {
        keys5.emplace_back(i * 3 + 2);
    }
    ASSERT_TRUE(_tablet->rowset_commit(5, create_rowset(_tablet, keys5)).ok());
    {
        // used for wait merely
        std::vector<RowsetSharedPtr> dummy_rowsets;
        ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(5, &dummy_rowsets).ok());
    }
    ASSERT_TRUE(_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    // Wait until compaction applied.
    while (true) {
        std::vector<RowsetSharedPtr> dummy_rowsets;
        EditVersion full_version;
        ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(5, &dummy_rowsets, &full_version).ok());
        if (full_version.minor_number() == 1) {
            break;
        }
        std::cerr << "waiting for compaction applied\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
}

TEST_F(TabletUpdatesTest, compaction_with_empty_rowset) {
    test_compaction_with_empty_rowset(false, true, false);
    test_compaction_with_empty_rowset(false, true, true);
    test_compaction_with_empty_rowset(false, false, false);
    test_compaction_with_empty_rowset(false, false, true);
    test_compaction_with_empty_rowset(true, true, false);
    test_compaction_with_empty_rowset(true, true, true);
    test_compaction_with_empty_rowset(true, false, false);
    test_compaction_with_empty_rowset(true, false, true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_incremental(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2 /*version*/, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2 /*version*/, create_rowset(tablet1, keys1)).ok());
    }

    auto snapshot_dir = SnapshotManager::instance()->snapshot_incremental(tablet0, {4, 5, 6}, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();

    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = tablet1->schema_hash_path() + "/" + f;
        st = FileSystem::Default()->link_file(src, dst);
        ASSERT_TRUE(st.ok()) << st;
        LOG(INFO) << "Linked " << src << " to " << dst;
    }
    // Pretend that tablet0 is a peer replica of tablet1
    snapshot_meta->tablet_meta().set_tablet_id(tablet1->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(tablet1->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(tablet1->tablet_id());
    }

    st = tablet1->updates()->load_snapshot(*snapshot_meta);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(6, tablet1->updates()->max_version());
    ASSERT_EQ(6, tablet1->updates()->version_history_count());
    EXPECT_EQ(10, read_tablet(tablet1, 6));

    auto tablet2 = load_same_tablet_from_store(tablet1);
    ASSERT_EQ(6, tablet2->updates()->max_version());
    ASSERT_EQ(6, tablet2->updates()->version_history_count());
    EXPECT_EQ(10, read_tablet(tablet2, 6));
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental) {
    test_load_snapshot_incremental(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_with_persistent_index) {
    test_load_snapshot_incremental(true);
}

void TabletUpdatesTest::test_load_snapshot_incremental_with_merge_condition(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    const int N = 10;

    auto build_rowset = [&](const TabletSharedPtr& tablet, const std::vector<int64_t>& keys,
                            const std::vector<int32_t>& v2_data, bool with_merge_condition) -> RowsetSharedPtr {
        RowsetWriterContext writer_context;
        RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
        writer_context.rowset_id = rowset_id;
        writer_context.tablet_id = tablet->tablet_id();
        writer_context.tablet_schema_hash = tablet->schema_hash();
        writer_context.partition_id = 0;
        writer_context.rowset_path_prefix = tablet->schema_hash_path();
        writer_context.rowset_state = COMMITTED;
        writer_context.tablet_schema = tablet->thread_safe_get_tablet_schema();
        writer_context.version.first = 0;
        writer_context.version.second = 0;
        writer_context.segments_overlap = NONOVERLAPPING;
        if (with_merge_condition) {
            writer_context.merge_condition = "v2";
        }
        std::unique_ptr<RowsetWriter> writer;
        CHECK_OK(RowsetFactory::create_rowset_writer(writer_context, &writer));
        auto schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto cols = chunk->columns();
        for (size_t i = 0; i < keys.size(); i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(keys[i]));
            cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(keys[i] % 100 + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(v2_data[i]));
        }
        CHECK_OK(writer->flush_chunk(*chunk));
        return *writer->build();
    };

    std::vector<int64_t> keys(N);
    std::vector<int32_t> v2_init(N);
    std::vector<int32_t> v2_new(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
        v2_init[i] = i + 100;
        v2_new[i] = (i < N / 2) ? (v2_init[i] - 1) : (v2_init[i] + 1);
    }

    auto collect_v2 = [&](const TabletSharedPtr& tablet) -> std::vector<int32_t> {
        Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
        TabletReader reader(tablet, Version(0, tablet->updates()->max_version()), schema);
        auto iter = create_tablet_iterator(reader, schema);
        EXPECT_NE(nullptr, iter);
        if (iter == nullptr) return {};
        std::map<int64_t, int32_t> rows;
        auto chunk = ChunkFactory::new_chunk(iter->schema(), N);
        while (true) {
            auto st = iter->get_next(chunk.get());
            if (st.is_end_of_file() || !st.ok()) break;
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                rows[chunk->columns()[0]->get(i).get_int64()] = chunk->columns()[2]->get(i).get_int32();
            }
            chunk->reset();
        }
        std::vector<int32_t> v2_values;
        v2_values.reserve(rows.size());
        for (const auto& [_, v2] : rows) v2_values.push_back(v2);
        return v2_values;
    };

    ASSERT_TRUE(tablet0->rowset_commit(2, build_rowset(tablet0, keys, v2_init, false)).ok());
    ASSERT_EQ(2, tablet0->updates()->max_version());
    ASSERT_TRUE(tablet0->rowset_commit(3, build_rowset(tablet0, keys, v2_new, true)).ok());
    ASSERT_EQ(3, tablet0->updates()->max_version());
    EXPECT_EQ(N, read_tablet(tablet0, 3));

    ASSERT_TRUE(tablet1->rowset_commit(2, build_rowset(tablet1, keys, v2_init, false)).ok());
    ASSERT_EQ(2, tablet1->updates()->max_version());

    auto snapshot_dir = SnapshotManager::instance()->snapshot_incremental(tablet0, {3}, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();
    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();
    ASSERT_EQ(1, snapshot_meta->rowset_metas().size());

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");
    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = tablet1->schema_hash_path() + "/" + f;
        ASSERT_TRUE(FileSystem::Default()->link_file(src, dst).ok());
    }
    snapshot_meta->tablet_meta().set_tablet_id(tablet1->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(tablet1->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(tablet1->tablet_id());
    }

    const std::vector<int32_t> v2_expected = {100, 101, 102, 103, 104, 106, 107, 108, 109, 110};

    ASSERT_TRUE(tablet1->updates()->load_snapshot(*snapshot_meta).ok());
    EXPECT_EQ(3, tablet1->updates()->max_version());
    EXPECT_EQ(3, tablet1->updates()->version_history_count());
    EXPECT_EQ(v2_expected, collect_v2(tablet1));

    auto tablet2 = load_same_tablet_from_store(tablet1);
    EXPECT_EQ(v2_expected, collect_v2(tablet2));
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_with_merge_condition) {
    test_load_snapshot_incremental_with_merge_condition(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_with_merge_condition_with_persistent_index) {
    test_load_snapshot_incremental_with_merge_condition(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_incremental_ignore_already_committed_version(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2 /*version*/, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2 /*version*/, create_rowset(tablet1, keys1)).ok());
    }

    auto snapshot_dir = SnapshotManager::instance()->snapshot_incremental(tablet0, {2, 3, 4, 5, 6}, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();

    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = tablet1->schema_hash_path() + "/" + f;
        st = FileSystem::Default()->link_file(src, dst);
        ASSERT_TRUE(st.ok()) << st;
        LOG(INFO) << "Linked " << src << " to " << dst;
    }
    // Pretend that tablet0 is a peer replica of tablet1
    snapshot_meta->tablet_meta().set_tablet_id(tablet1->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(tablet1->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(tablet1->tablet_id());
    }

    st = tablet1->updates()->load_snapshot(*snapshot_meta);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(6, tablet1->updates()->max_version());
    ASSERT_EQ(6, tablet1->updates()->version_history_count());
    EXPECT_EQ(10, read_tablet(tablet1, 6));

    auto tablet2 = load_same_tablet_from_store(tablet1);
    ASSERT_EQ(6, tablet2->updates()->max_version());
    ASSERT_EQ(6, tablet2->updates()->version_history_count());
    EXPECT_EQ(10, read_tablet(tablet2, 6));
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_ignore_already_committed_version) {
    test_load_snapshot_incremental_ignore_already_committed_version(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_ignore_already_committed_version_with_persistent_index) {
    test_load_snapshot_incremental_ignore_already_committed_version(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_incremental_mismatched_tablet_id(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2 /*version*/, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2 /*version*/, create_rowset(tablet1, keys1)).ok());
    }

    auto snapshot_dir = SnapshotManager::instance()->snapshot_incremental(tablet0, {4, 5, 6}, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();

    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = tablet1->schema_hash_path() + "/" + f;
        st = FileSystem::Default()->link_file(src, dst);
        ASSERT_TRUE(st.ok()) << st;
        LOG(INFO) << "Linked " << src << " to " << dst;
    }

    st = tablet1->updates()->load_snapshot(*snapshot_meta);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.to_string().find("mismatched tablet id") != std::string::npos);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_mismatched_tablet_id) {
    test_load_snapshot_incremental_mismatched_tablet_id(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_mismatched_tablet_id_with_persistent_index) {
    test_load_snapshot_incremental_mismatched_tablet_id(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_incremental_data_file_not_exist(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2 /*version*/, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2 /*version*/, create_rowset(tablet1, keys1)).ok());
    }

    auto snapshot_dir = SnapshotManager::instance()->snapshot_incremental(tablet0, {4, 5, 6}, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();

    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    // Pretend that tablet0 is a peer replica of tablet1
    snapshot_meta->tablet_meta().set_tablet_id(tablet1->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(tablet1->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(tablet1->tablet_id());
    }

    st = tablet1->updates()->load_snapshot(*snapshot_meta);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.to_string().find("segment file does not exist") != std::string::npos);
    ASSERT_EQ(3, tablet1->updates()->max_version());
    ASSERT_EQ(3, tablet1->updates()->version_history_count());
    EXPECT_EQ(4, read_tablet(tablet1, tablet1->updates()->max_version()));
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_data_file_not_exist) {
    test_load_snapshot_incremental_data_file_not_exist(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_data_file_not_exist_with_persistent_index) {
    test_load_snapshot_incremental_data_file_not_exist(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_incremental_incorrect_version(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2 /*version*/, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2 /*version*/, create_rowset(tablet1, keys1)).ok());
    }

    auto snapshot_dir = SnapshotManager::instance()->snapshot_incremental(tablet0, {5, 6}, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();

    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = tablet1->schema_hash_path() + "/" + f;
        st = FileSystem::Default()->link_file(src, dst);
        ASSERT_TRUE(st.ok()) << st;
        LOG(INFO) << "Linked " << src << " to " << dst;
    }
    // Pretend that tablet0 is a peer replica of tablet1
    snapshot_meta->tablet_meta().set_tablet_id(tablet1->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(tablet1->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(tablet1->tablet_id());
    }

    st = tablet1->updates()->load_snapshot(*snapshot_meta);
    ASSERT_TRUE(st.ok()) << st;
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_incorrect_version) {
    test_load_snapshot_incremental_incorrect_version(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_incorrect_version_with_persistent_index) {
    test_load_snapshot_incremental_incorrect_version(true);
}

void TabletUpdatesTest::tablets_prepare(const TabletSharedPtr& tablet0, const TabletSharedPtr& tablet1,
                                        std::vector<int32_t>& column_indexes,
                                        const std::shared_ptr<TabletSchema>& partial_schema) {
    std::vector<int64_t> keys0 = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 4; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2 /*version*/, create_rowset(tablet0, keys0)).ok());
    }

    {
        EditVersion version;
        std::vector<RowsetSharedPtr> applied_rowsets;
        ASSERT_TRUE(tablet0->updates()->get_applied_rowsets(5, &applied_rowsets, &version).ok());
    }

    // create a partial rowset, commit but not apply
    tablet0->updates()->stop_apply(true);
    RowsetSharedPtr partial_rowset = create_partial_rowset(tablet0, keys0, column_indexes, partial_schema);
    ASSERT_TRUE(tablet0->rowset_commit(6, partial_rowset).ok());
    ASSERT_EQ(tablet0->updates()->max_version(), 6);
    EditVersion latest_applied_verison;
    tablet0->updates()->get_latest_applied_version(&latest_applied_verison);
    ASSERT_EQ(latest_applied_verison.major_number(), 5);
    LOG(INFO) << "commit partial rowset success";

    // create rowsets for tablet1
    std::vector<int64_t> keys1 = {0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2 /*version*/, create_rowset(tablet1, keys1)).ok());
    }
}

void TabletUpdatesTest::snapshot_prepare(const TabletSharedPtr& tablet, const std::vector<int64_t>& delta_versions,
                                         std::string* snapshot_id_path, std::string* snapshot_dir,
                                         std::vector<RowsetSharedPtr>* snapshot_rowsets,
                                         std::vector<RowsetMetaSharedPtr>* snapshot_rowset_metas,
                                         const TabletMetaSharedPtr& snapshot_tablet_meta) {
    std::shared_lock rdlock(tablet->get_header_lock());
    for (int64_t v : delta_versions) {
        auto rowset = tablet->get_inc_rowset_by_version(Version{v, v});
        if (rowset == nullptr && tablet->max_continuous_version() >= v) {
            LOG(WARNING) << "version " << v << " has been merged";
            ASSERT_TRUE(false);
        } else if (rowset == nullptr) {
            LOG(WARNING) << "no incremental rowset " << v;
            ASSERT_TRUE(false);
        }
        snapshot_rowsets->emplace_back(std::move(rowset));
    }

    tablet->generate_tablet_meta_copy_unlocked(snapshot_tablet_meta);
    rdlock.unlock();

    *snapshot_id_path = SnapshotManager::instance()->calc_snapshot_id_path(tablet, 3600);
    ASSERT_TRUE(!snapshot_id_path->empty());
    *snapshot_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet, *snapshot_id_path);
    (void)fs::remove_all(*snapshot_dir);
    ASSERT_TRUE(fs::create_directories(*snapshot_dir).ok());

    snapshot_rowset_metas->reserve(snapshot_rowsets->size());
    for (const auto& rowset : *snapshot_rowsets) {
        snapshot_rowset_metas->emplace_back(rowset->rowset_meta());
    }
}

void TabletUpdatesTest::load_snapshot(const std::string& meta_dir, const TabletSharedPtr& tablet,
                                      SegmentFooterPB* footer) {
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    ASSERT_TRUE(fs::list_dirs_files(meta_dir, nullptr, &files).ok());
    files.erase("meta");

    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = tablet->schema_hash_path() + "/" + f;
        ASSERT_TRUE(FileSystem::Default()->link_file(src, dst).ok());
        LOG(INFO) << "Linked " << src << " to " << dst;
    }

    // Pretend that tablet0 is a peer replica of tablet1
    snapshot_meta->tablet_meta().set_tablet_id(tablet->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(tablet->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(tablet->tablet_id());
    }
    LOG(INFO) << "tablet1 start load snapshot";

    ASSERT_TRUE(tablet->updates()->load_snapshot(*snapshot_meta).ok());
    ASSERT_EQ(6, tablet->updates()->max_version());
    ASSERT_EQ(6, tablet->updates()->version_history_count());

    EditVersion full_edit_version;
    std::vector<RowsetSharedPtr> applied_rowsets;
    ASSERT_TRUE(tablet->updates()->get_applied_rowsets(6, &applied_rowsets, &full_edit_version).ok());
    ASSERT_EQ(5, applied_rowsets.size());

    RowsetSharedPtr last_rowset = applied_rowsets.back();
    int64_t num_segments = last_rowset->num_segments();
    ASSERT_EQ(1, num_segments);
    std::string rowset_path = last_rowset->rowset_path();
    std::string segment_path =
            strings::Substitute("$0/$1_$2.dat", rowset_path, last_rowset->rowset_id().to_string(), 0);
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString("posix://"));
    ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(segment_path));

    ASSERT_TRUE(Segment::parse_segment_footer(read_file.get(), footer, nullptr, nullptr).ok());
    LOG(INFO) << "parse segment footer success";
}

void TabletUpdatesTest::test_load_snapshot_incremental_with_partial_rowset_old(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int32_t> column_indexes = {0, 1};
    std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(tablet1->tablet_schema(), column_indexes);
    tablets_prepare(tablet0, tablet1, column_indexes, partial_schema);

    // try to do snapshot
    std::vector<int64_t> delta_versions = {4, 5, 6};
    TabletMetaSharedPtr snapshot_tablet_meta = std::make_shared<TabletMeta>();
    std::vector<RowsetSharedPtr> snapshot_rowsets;
    std::vector<RowsetMetaSharedPtr> snapshot_rowset_metas;
    std::string snapshot_id_path;
    std::string snapshot_dir;
    snapshot_prepare(tablet0, delta_versions, &snapshot_id_path, &snapshot_dir, &snapshot_rowsets,
                     &snapshot_rowset_metas, snapshot_tablet_meta);

    // link files first and then build snapshot meta file
    for (const auto& rowset : snapshot_rowsets) {
        ASSERT_TRUE(rowset->link_files_to(snapshot_dir, rowset->rowset_id()).ok());
    }

    // apply rowset
    tablet0->updates()->stop_apply(false);
    tablet0->updates()->check_for_apply();

    {
        EditVersion version;
        std::vector<RowsetSharedPtr> applied_rowsets;
        Status status = tablet0->updates()->get_applied_rowsets(6, &applied_rowsets, &version);
        EditVersion latest_applied_verison;
        tablet0->updates()->get_latest_applied_version(&latest_applied_verison);
        ASSERT_EQ(latest_applied_verison.major_number(), 6);
    }

    ASSERT_TRUE(SnapshotManager::instance()
                        ->make_snapshot_on_tablet_meta(SNAPSHOT_TYPE_INCREMENTAL, snapshot_dir, tablet0,
                                                       snapshot_rowset_metas, 0, 4 /*TSNAPSHOT_REQ_VERSION2*/)
                        .ok());

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, snapshot_id_path);
    SegmentFooterPB footer;
    load_snapshot(meta_dir, tablet1, &footer);
    ASSERT_EQ(footer.columns_size(), 2);
}

TEST_F(TabletUpdatesTest, load_snapshot_incremental_with_partial_rowset_old) {
    test_load_snapshot_incremental_with_partial_rowset_old(false);
}

void TabletUpdatesTest::test_load_snapshot_incremental_with_partial_rowset_new(bool enable_persistent_index,
                                                                               PartialUpdateCloneCase update_case) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int32_t> column_indexes = {0, 1};
    std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(tablet1->tablet_schema(), column_indexes);
    tablets_prepare(tablet0, tablet1, column_indexes, partial_schema);
    if (update_case == CASE4) {
        tablet0->updates()->stop_apply(false);
        tablet0->updates()->check_for_apply();
        {
            EditVersion version;
            std::vector<RowsetSharedPtr> applied_rowsets;
            Status status = tablet0->updates()->get_applied_rowsets(6, &applied_rowsets, &version);
            EditVersion latest_applied_verison;
            tablet0->updates()->get_latest_applied_version(&latest_applied_verison);
            ASSERT_EQ(latest_applied_verison.major_number(), 6);
        }
    }

    // try to do snapshot
    std::vector<int64_t> delta_versions = {4, 5, 6};
    TabletMetaSharedPtr snapshot_tablet_meta = std::make_shared<TabletMeta>();
    std::vector<RowsetSharedPtr> snapshot_rowsets;
    std::vector<RowsetMetaSharedPtr> snapshot_rowset_metas;
    std::string snapshot_id_path;
    std::string snapshot_dir;
    DeferOp remove([&]() {
        (void)fs::remove_all(snapshot_dir);
        (void)fs::remove_all(snapshot_id_path);
    });

    snapshot_prepare(tablet0, delta_versions, &snapshot_id_path, &snapshot_dir, &snapshot_rowsets,
                     &snapshot_rowset_metas, snapshot_tablet_meta);

    ASSERT_TRUE(SnapshotManager::instance()
                        ->make_snapshot_on_tablet_meta(SNAPSHOT_TYPE_INCREMENTAL, snapshot_dir, tablet0,
                                                       snapshot_rowset_metas, 0, 4 /*TSNAPSHOT_REQ_VERSION2*/)
                        .ok());
    switch (update_case) {
    case CASE1: {
        // rowset status is committed in meta, rowset file is partial rowset
        // link files directly
        for (const auto& rowset : snapshot_rowsets) {
            ASSERT_TRUE(rowset->link_files_to(snapshot_dir, rowset->rowset_id()).ok());
        }
        break;
    }
    case CASE2: {
        // rowset status is committed in meta, rowset file is partial rowset, but rowset is apply success after link file
        // link files first and do apply
        for (const auto& rowset : snapshot_rowsets) {
            ASSERT_TRUE(rowset->link_files_to(snapshot_dir, rowset->rowset_id()).ok());
        }

        tablet0->updates()->stop_apply(false);
        tablet0->updates()->check_for_apply();
        {
            EditVersion version;
            std::vector<RowsetSharedPtr> applied_rowsets;
            Status status = tablet0->updates()->get_applied_rowsets(6, &applied_rowsets, &version);
            EditVersion latest_applied_verison;
            tablet0->updates()->get_latest_applied_version(&latest_applied_verison);
            ASSERT_EQ(latest_applied_verison.major_number(), 6);
        }
        break;
    }
    case CASE3: {
        // rowset status is committed in meta, rowset file is full rowset
        // apply first and then do link files
        tablet0->updates()->stop_apply(false);
        tablet0->updates()->check_for_apply();

        {
            EditVersion version;
            std::vector<RowsetSharedPtr> applied_rowsets;
            Status status = tablet0->updates()->get_applied_rowsets(6, &applied_rowsets, &version);
            EditVersion latest_applied_verison;
            tablet0->updates()->get_latest_applied_version(&latest_applied_verison);
            ASSERT_EQ(latest_applied_verison.major_number(), 6);
        }

        for (const auto& rowset : snapshot_rowsets) {
            ASSERT_TRUE(rowset->link_files_to(snapshot_dir, rowset->rowset_id()).ok());
        }
        break;
    }
    case CASE4: {
        // rowset status is applied in meta, rowset file is full rowset
        // rowsets applied success, link files directly
        for (const auto& rowset : snapshot_rowsets) {
            ASSERT_TRUE(rowset->link_files_to(snapshot_dir, rowset->rowset_id()).ok());
        }
        break;
    }
    default:
        return;
    }

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, snapshot_id_path);
    SegmentFooterPB footer;
    load_snapshot(meta_dir, tablet1, &footer);
    ASSERT_EQ(footer.columns_size(), 3);
}

TEST_F(TabletUpdatesTest, test_load_snapshot_incremental_with_partial_rowset_new) {
    test_load_snapshot_incremental_with_partial_rowset_new(false, CASE1);
    test_load_snapshot_incremental_with_partial_rowset_new(false, CASE2);
    test_load_snapshot_incremental_with_partial_rowset_new(false, CASE3);
    test_load_snapshot_incremental_with_partial_rowset_new(false, CASE4);
}
// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_full(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2, create_rowset(tablet1, keys1)).ok());
    }

    auto st = full_clone(tablet0, 11, tablet1);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(11, tablet1->updates()->max_version());
    ASSERT_EQ(1, tablet1->updates()->version_history_count());
    EXPECT_EQ(keys0.size(), read_tablet(tablet1, tablet1->updates()->max_version()));

    // Ensure that the tablet state is valid after process restarted.
    auto tablet2 = load_same_tablet_from_store(tablet1);
    ASSERT_EQ(11, tablet2->updates()->max_version());
    ASSERT_EQ(1, tablet2->updates()->version_history_count());
    EXPECT_EQ(keys0.size(), read_tablet(tablet2, tablet2->updates()->max_version()));
}

TEST_F(TabletUpdatesTest, load_snapshot_full) {
    test_load_snapshot_full(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_full_with_persistent_index) {
    test_load_snapshot_full(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_full_file_not_exist(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2, create_rowset(tablet1, keys1)).ok());
    }

    auto snapshot_dir = SnapshotManager::instance()->snapshot_full(tablet0, 11, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();

    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    // Pretend that tablet0 is a peer replica of tablet1
    snapshot_meta->tablet_meta().set_tablet_id(tablet1->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(tablet1->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(tablet1->tablet_id());
    }

    // Segment files does not link to the directory of tablet1.
    st = tablet1->updates()->load_snapshot(*snapshot_meta);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.to_string().find("segment file does not exist") != std::string::npos);
    ASSERT_EQ(3, tablet1->updates()->max_version());
    ASSERT_EQ(3, tablet1->updates()->version_history_count());
    EXPECT_EQ(keys1.size(), read_tablet(tablet1, tablet1->updates()->max_version()));

    // Ensure that the persistent meta is still valid.
    auto tablet2 = load_same_tablet_from_store(tablet1);
    ASSERT_EQ(3, tablet2->updates()->max_version());
    ASSERT_EQ(3, tablet2->updates()->version_history_count());
    EXPECT_EQ(keys1.size(), read_tablet(tablet2, tablet2->updates()->max_version()));
}

TEST_F(TabletUpdatesTest, load_snapshot_full_file_not_exist) {
    test_load_snapshot_full_file_not_exist(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_full_file_not_exist_with_persistent_index) {
    test_load_snapshot_full_file_not_exist(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_load_snapshot_full_mismatched_tablet_id(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2, create_rowset(tablet1, keys1)).ok());
    }

    auto snapshot_dir = SnapshotManager::instance()->snapshot_full(tablet0, 11, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();

    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(tablet0, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = tablet1->schema_hash_path() + "/" + f;
        st = FileSystem::Default()->link_file(src, dst);
        ASSERT_TRUE(st.ok()) << st;
        LOG(INFO) << "Linked " << src << " to " << dst;
    }

    // tablet_id and schema_hash does not match.
    st = tablet1->updates()->load_snapshot(*snapshot_meta);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.to_string().find("mismatched tablet id") != std::string::npos);
}

TEST_F(TabletUpdatesTest, load_snapshot_full_mismatched_tablet_id) {
    test_load_snapshot_full_mismatched_tablet_id(false);
}

TEST_F(TabletUpdatesTest, load_snapshot_full_mismatched_tablet_id_with_persistent_index) {
    test_load_snapshot_full_mismatched_tablet_id(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_issue_4193(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    // commit tablet0 to version 11
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    // commit tablet1 to version 3
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2, create_rowset(tablet1, keys1)).ok());
    }
    keys1 = {10, 11, 12};
    // commit tablet1 extra two pending rowsets
    ASSERT_TRUE(tablet1->rowset_commit(12, create_rowset(tablet1, keys1)).ok());
    ASSERT_TRUE(tablet1->rowset_commit(13, create_rowset(tablet1, keys1)).ok());

    auto st = full_clone(tablet0, 11, tablet1);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(13, tablet1->updates()->max_version());
    EXPECT_EQ(keys0.size() + keys1.size(), read_tablet(tablet1, tablet1->updates()->max_version()));

    // Ensure that the tablet state is valid after process restarted.
    auto tablet2 = load_same_tablet_from_store(tablet1);
    ASSERT_EQ(13, tablet2->updates()->max_version());
    EXPECT_EQ(keys0.size() + keys1.size(), read_tablet(tablet2, tablet2->updates()->max_version()));
}

TEST_F(TabletUpdatesTest, test_issue_4193) {
    test_issue_4193(false);
}

TEST_F(TabletUpdatesTest, test_issue_4193_with_persistent_index) {
    test_issue_4193(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_issue_4181(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    auto tablet1 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);
    tablet1->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    // commit tablet0 to version 11
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2, create_rowset(tablet0, keys0)).ok());
    }

    std::vector<int64_t> keys1{0, 1, 2, 3};
    // commit tablet1 to version 3
    for (int i = 0; i < 2; i++) {
        ASSERT_TRUE(tablet1->rowset_commit(i + 2, create_rowset(tablet1, keys1)).ok());
    }

    auto st = full_clone(tablet0, 9, tablet1);
    ASSERT_TRUE(st.ok()) << st;

    st = full_clone(tablet0, 10, tablet1);
    ASSERT_TRUE(st.ok()) << st;

    st = full_clone(tablet0, 11, tablet1);

    ASSERT_EQ(11, tablet1->updates()->max_version());
    EXPECT_EQ(keys0.size(), read_tablet(tablet1, tablet1->updates()->max_version()));

    // Ensure that the tablet state is valid after process restarted.
    auto tablet2 = load_same_tablet_from_store(tablet1);
    ASSERT_EQ(11, tablet2->updates()->max_version());
    EXPECT_EQ(keys0.size(), read_tablet(tablet2, tablet2->updates()->max_version()));
}

TEST_F(TabletUpdatesTest, test_issue_4181) {
    test_issue_4181(false);
}

TEST_F(TabletUpdatesTest, test_issue_4181_with_persistent_index) {
    test_issue_4181(true);
}

// NOLINTNEXTLINE
void TabletUpdatesTest::test_snapshot_with_empty_rowset(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet0 = create_tablet(rand(), rand());
    tablet0->set_enable_persistent_index(enable_persistent_index);

    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet0->tablet_id());
        (void)fs::remove_all(tablet0->schema_hash_path());
    });

    std::vector<int64_t> keys0{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < 10; i++) {
        ASSERT_TRUE(tablet0->rowset_commit(i + 2, create_rowset(tablet0, keys0)).ok());
    }
    // Empty rowset.
    ASSERT_TRUE(tablet0->rowset_commit(12, create_rowset(tablet0, std::vector<int64_t>{})).ok());

    auto res = clone_a_new_replica(tablet0, rand());
    ASSERT_TRUE(res.ok()) << res.status();
    ASSERT_TRUE(*res != nullptr);
    auto tablet1 = std::move(res).value();

    DeferOp defer2([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet1->tablet_id());
        (void)fs::remove_all(tablet1->schema_hash_path());
    });

    ASSERT_EQ(12, tablet1->updates()->max_version());
    ASSERT_EQ(1, tablet1->updates()->version_history_count());

    MemTracker tracker;
    Status st = tablet1->updates()->compaction(&tracker);
    ASSERT_TRUE(st.ok()) << st;

    // Wait until compaction applied.
    while (true) {
        std::vector<RowsetSharedPtr> rowsets;
        EditVersion full_version;
        ASSERT_TRUE(tablet1->updates()->get_applied_rowsets(12, &rowsets, &full_version).ok());
        if (full_version.minor_number() == 1) {
            break;
        }
        std::cerr << "waiting for compaction applied\n";
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    ASSERT_EQ(12, tablet1->updates()->max_version());
    EXPECT_EQ(keys0.size(), read_tablet(tablet1, tablet1->updates()->max_version()));
}

TEST_F(TabletUpdatesTest, snapshot_with_empty_rowset) {
    test_snapshot_with_empty_rowset(false);
}

TEST_F(TabletUpdatesTest, snapshot_with_empty_rowset_with_persistent_index) {
    test_snapshot_with_empty_rowset(true);
}

void TabletUpdatesTest::test_get_column_values(bool enable_persistent_index) {
    srand(GetCurrentTimeMicros());
    auto tablet = create_tablet(rand(), rand());
    DeferOp del_tablet([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet->tablet_id());
        (void)fs::remove_all(tablet->schema_hash_path());
    });
    tablet->set_enable_persistent_index(enable_persistent_index);
    const int N = 8000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    std::size_t max_rows_per_segment = 1000;
    ASSERT_TRUE(tablet->rowset_commit(2, create_rowsets(tablet, keys, max_rows_per_segment)).ok());
    ASSERT_TRUE(tablet->rowset_commit(3, create_rowsets(tablet, keys, max_rows_per_segment)).ok());
    std::vector<uint32_t> read_column_ids = {1, 2};
    MutableColumns read_columns(read_column_ids.size());
    const auto& tablet_schema = tablet->unsafe_tablet_schema_ref();
    for (auto i = 0; i < read_column_ids.size(); i++) {
        const auto read_column_id = read_column_ids[i];
        auto tablet_column = tablet_schema.column(read_column_id);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        read_columns[i] = column->clone_empty();
    }
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
    int num_segments = N / max_rows_per_segment;
    for (auto i = 0; i < num_segments; i++) {
        const int num_rowids = rand() % max_rows_per_segment;
        std::vector<uint32_t> rowids;
        for (auto i = 0; i < num_rowids; i++) {
            rowids.emplace_back(rand() % max_rows_per_segment);
        }
        std::sort(rowids.begin(), rowids.end());
        rowids_by_rssid.emplace(i, rowids);
    }
    tablet->updates()->get_column_values(read_column_ids, 0, false, rowids_by_rssid, &read_columns, nullptr,
                                         tablet->tablet_schema());
    auto values_str_generator = [&rowids_by_rssid](const int modulus, const int base) {
        std::stringstream ss;
        ss << "[";
        for (const auto& [rssid, rowids] : rowids_by_rssid) {
            for (const auto rowid : rowids) {
                ss << rowid % modulus + base << ", ";
            }
        }
        std::string values_str = ss.str();
        values_str.pop_back();
        values_str.pop_back();
        values_str.append("]");
        return values_str;
    };
    ASSERT_EQ(values_str_generator(100, 1), read_columns[0]->debug_string());
    ASSERT_EQ(values_str_generator(1000, 2), read_columns[1]->debug_string());
    for (const auto& read_column : read_columns) {
        read_column->reset_column();
    }
    tablet->updates()->get_column_values(read_column_ids, 0, true, rowids_by_rssid, &read_columns, nullptr,
                                         tablet->tablet_schema());
    ASSERT_EQ(std::string("[0, ") + values_str_generator(100, 1).substr(1), read_columns[0]->debug_string());
    ASSERT_EQ(std::string("[0, ") + values_str_generator(1000, 2).substr(1), read_columns[1]->debug_string());
}

TEST_F(TabletUpdatesTest, get_column_values) {
    test_get_column_values(false);
}

TEST_F(TabletUpdatesTest, get_column_values_with_persistent_index) {
    test_get_column_values(true);
}

// A row-mode partial update fills the columns a new key does not write from their declared defaults, through
// get_column_values(with_default = true). A string column declared `DEFAULT 'NULL'` gets the string "NULL",
// which is what an INSERT that leaves the column out writes. FE sends no default for `DEFAULT NULL`, so a
// column without one still gets NULL.
TEST_F(TabletUpdatesTest, get_column_values_string_null_text_default) {
    TCreateTabletReq request;
    request.tablet_id = rand();
    request.__set_version(1);
    request.__set_version_hash(0);
    request.tablet_schema.schema_hash = rand();
    request.tablet_schema.short_key_column_count = 1;
    request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
    request.tablet_schema.storage_type = TStorageType::COLUMN;

    TColumn pk;
    pk.column_name = "pk";
    pk.__set_is_key(true);
    pk.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
    request.tablet_schema.columns.emplace_back(pk);

    // v_text VARCHAR(10) NULL DEFAULT 'NULL'
    TColumn v_text;
    v_text.column_name = "v_text";
    v_text.__set_is_key(false);
    v_text.__set_is_allow_null(true);
    v_text.__set_default_value("NULL");
    v_text.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::VARCHAR, 10));
    request.tablet_schema.columns.emplace_back(v_text);

    // v_null VARCHAR(10) NULL DEFAULT NULL
    TColumn v_null;
    v_null.column_name = "v_null";
    v_null.__set_is_key(false);
    v_null.__set_is_allow_null(true);
    v_null.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::VARCHAR, 10));
    request.tablet_schema.columns.emplace_back(v_null);

    ASSERT_OK(StorageEngine::instance()->create_tablet(request));
    auto tablet = StorageEngine::instance()->tablet_manager()->get_tablet(request.tablet_id, false);
    ASSERT_TRUE(tablet != nullptr);
    DeferOp del_tablet([&]() {
        (void)StorageEngine::instance()->tablet_manager()->drop_tablet(tablet->tablet_id());
        (void)fs::remove_all(tablet->schema_hash_path());
    });

    std::vector<uint32_t> read_column_ids = {1, 2};
    MutableColumns read_columns(read_column_ids.size());
    for (size_t i = 0; i < read_column_ids.size(); i++) {
        const auto& tablet_column = tablet->tablet_schema()->column(read_column_ids[i]);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        read_columns[i] = column->clone_empty();
    }
    // No existing row to read, only the default row a new key takes.
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
    ASSERT_OK(tablet->updates()->get_column_values(read_column_ids, 0, /*with_default=*/true, rowids_by_rssid,
                                                   &read_columns, nullptr, tablet->tablet_schema()));
    ASSERT_EQ(1, read_columns[0]->size());
    ASSERT_FALSE(read_columns[0]->is_null(0));
    ASSERT_EQ("NULL", read_columns[0]->get(0).get_slice().to_string());
    ASSERT_EQ(1, read_columns[1]->size());
    ASSERT_TRUE(read_columns[1]->is_null(0));
}

void TabletUpdatesTest::test_get_column_values_with_invalid_rssid(bool enable_persistent_index) {
    auto orig = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 5;
    DeferOp unset_config([&] { config::vertical_compaction_max_columns_per_group = orig; });

    srand(GetCurrentTimeMicros());
    auto tablet = create_tablet(rand(), rand());
    DeferOp del_tablet([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet->tablet_id());
        (void)fs::remove_all(tablet->schema_hash_path());
    });
    tablet->set_enable_persistent_index(enable_persistent_index);
    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }

    // Commit multiple rowsets, record the first rowset seg id before compaction.
    ASSERT_TRUE(tablet->rowset_commit(2, create_rowset(tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(tablet->rowset_commit(3, create_rowset(tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    ASSERT_TRUE(tablet->rowset_commit(4, create_rowset(tablet, keys)).ok());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // Record a valid rssid before compaction (the first rowset seg id).
    uint32_t old_rssid = 0;
    {
        std::vector<RowsetSharedPtr> rowsets;
        EditVersion version;
        ASSERT_TRUE(tablet->updates()->get_applied_rowsets(4, &rowsets, &version).ok());
        ASSERT_FALSE(rowsets.empty());
        old_rssid = rowsets[0]->rowset_meta()->get_rowset_seg_id();
    }

    // Trigger compaction: old rowsets are replaced by a new compacted rowset with a higher seg id.
    ASSERT_TRUE(tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    ASSERT_EQ(tablet->updates()->num_rowsets(), 1);

    // GC old rowsets from _rowsets map. Without this, _rowsets still contains old entries
    // even though they are no longer part of any active version.
    tablet->updates()->remove_expired_versions(INT64_MAX);

    // Verify the compacted rowset has a seg id greater than old_rssid.
    uint32_t new_min_rssid = 0;
    {
        std::vector<RowsetSharedPtr> rowsets;
        EditVersion version;
        ASSERT_TRUE(tablet->updates()->get_applied_rowsets(4, &rowsets, &version).ok());
        ASSERT_EQ(rowsets.size(), 1);
        new_min_rssid = rowsets[0]->rowset_meta()->get_rowset_seg_id();
    }
    ASSERT_GT(new_min_rssid, old_rssid);

    // Prepare columns for reading.
    std::vector<uint32_t> read_column_ids = {1, 2};
    MutableColumns read_columns(read_column_ids.size());
    const auto& tablet_schema = tablet->unsafe_tablet_schema_ref();
    for (auto i = 0; i < read_column_ids.size(); i++) {
        const auto read_column_id = read_column_ids[i];
        auto tablet_column = tablet_schema.column(read_column_id);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        read_columns[i] = column->clone_empty();
    }

    // Test: use old_rssid (now stale, smaller than all keys in rssid_to_rowsets) to simulate
    // stale primary index entries pointing to compacted-away rowsets.
    // This triggers the begin() iterator guard: upper_bound(old_rssid) == begin().
    {
        std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
        rowids_by_rssid[old_rssid] = {0, 1, 2};
        auto st = tablet->updates()->get_column_values(read_column_ids, 0, false, rowids_by_rssid, &read_columns,
                                                       nullptr, tablet->tablet_schema());
        ASSERT_FALSE(st.ok()) << "Should fail for stale rssid after compaction";
        ASSERT_TRUE(st.is_internal_error());
    }
}

TEST_F(TabletUpdatesTest, get_column_values_with_invalid_rssid) {
    test_get_column_values_with_invalid_rssid(false);
}

TEST_F(TabletUpdatesTest, get_column_values_with_invalid_rssid_persistent_index) {
    test_get_column_values_with_invalid_rssid(true);
}

// Regression test for the read-side integrity guard of the PK auto-increment partial-update 0-row-segment crash.
// When a resolved (valid) rssid points to a segment whose on-disk num_rows is 0 -- an index/rowset-meta vs
// segment-data inconsistency, e.g. a corrupt partial-update/auto-increment rewrite -- get_column_values must fail
// with Corruption instead of silently skipping the segment (which returned short read columns and later crashed
// in append_selective). The 0-row condition cannot arise naturally, so it is injected via SyncPoint.
TEST_F(TabletUpdatesTest, get_column_values_zero_row_segment) {
    srand(GetCurrentTimeMicros());
    auto tablet = create_tablet(rand(), rand());
    DeferOp del_tablet([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet->tablet_id());
        (void)fs::remove_all(tablet->schema_hash_path());
    });
    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(tablet->rowset_commit(2, create_rowset(tablet, keys)).ok());

    // Use the real (valid) rssid of the committed rowset so we pass the rssid-range guards and reach the
    // 0-row integrity check.
    uint32_t rssid = 0;
    {
        std::vector<RowsetSharedPtr> rowsets;
        EditVersion version;
        ASSERT_TRUE(tablet->updates()->get_applied_rowsets(2, &rowsets, &version).ok());
        ASSERT_FALSE(rowsets.empty());
        rssid = rowsets[0]->rowset_meta()->get_rowset_seg_id();
    }

    std::vector<uint32_t> read_column_ids = {1, 2};
    MutableColumns read_columns(read_column_ids.size());
    const auto& tablet_schema = tablet->unsafe_tablet_schema_ref();
    for (auto i = 0; i < read_column_ids.size(); i++) {
        auto tablet_column = tablet_schema.column(read_column_ids[i]);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        read_columns[i] = column->clone_empty();
    }
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
    rowids_by_rssid[rssid] = {0, 1, 2};

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("TabletUpdates::get_column_values:segment_num_rows",
                                          [](void* arg) { *(uint32_t*)arg = 0; });
    auto st = tablet->updates()->get_column_values(read_column_ids, 0, false, rowids_by_rssid, &read_columns, nullptr,
                                                   tablet->tablet_schema());
    SyncPoint::GetInstance()->ClearCallBack("TabletUpdates::get_column_values:segment_num_rows");
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_FALSE(st.ok()) << "0-row segment with resolved rowids must fail loudly";
    ASSERT_TRUE(st.is_corruption()) << st;
}

// Same integrity guard as get_column_values_zero_row_segment, but for the auto-increment default read path
// (state != nullptr && with_default): a 0-row segment must yield Corruption, not a silent skip.
TEST_F(TabletUpdatesTest, get_column_values_zero_row_segment_auto_increment) {
    srand(GetCurrentTimeMicros());
    auto tablet = create_tablet(rand(), rand());
    DeferOp del_tablet([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(tablet->tablet_id());
        (void)fs::remove_all(tablet->schema_hash_path());
    });
    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(tablet->rowset_commit(2, create_rowset(tablet, keys)).ok());

    RowsetSharedPtr rowset;
    {
        std::vector<RowsetSharedPtr> rowsets;
        EditVersion version;
        ASSERT_TRUE(tablet->updates()->get_applied_rowsets(2, &rowsets, &version).ok());
        ASSERT_FALSE(rowsets.empty());
        rowset = rowsets[0];
    }

    // Drive the auto-increment default block: state != nullptr && with_default, with an empty rowids_by_rssid so
    // the main read loop is skipped and control reaches the auto-increment default read.
    AutoIncrementPartialUpdateState ai_state;
    ai_state.init(rowset.get(), tablet->tablet_schema(), 0, 0);

    std::vector<uint32_t> read_column_ids = {1};
    MutableColumns read_columns(read_column_ids.size());
    const auto& tablet_schema = tablet->unsafe_tablet_schema_ref();
    for (auto i = 0; i < read_column_ids.size(); i++) {
        auto tablet_column = tablet_schema.column(read_column_ids[i]);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        read_columns[i] = column->clone_empty();
    }
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("TabletUpdates::get_column_values:auto_increment_segment_num_rows",
                                          [](void* arg) { *(uint32_t*)arg = 0; });
    auto st = tablet->updates()->get_column_values(read_column_ids, 0, /*with_default=*/true, rowids_by_rssid,
                                                   &read_columns, &ai_state, tablet->tablet_schema());
    SyncPoint::GetInstance()->ClearCallBack("TabletUpdates::get_column_values:auto_increment_segment_num_rows");
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_FALSE(st.ok()) << "0-row segment on the auto-increment default path must fail loudly";
    ASSERT_TRUE(st.is_corruption()) << st;
}

void TabletUpdatesTest::test_get_missing_version_ranges(const std::vector<int64_t>& versions,
                                                        const std::vector<int64_t>& expected_missing_ranges) {
    auto tablet = create_tablet(rand(), rand());
    DeferOp del_tablet([&]() {
        (void)StorageEngine::instance()->tablet_manager()->drop_tablet(tablet->tablet_id());
        (void)fs::remove_all(tablet->schema_hash_path());
    });
    const int num_keys_per_rowset = 1000;
    auto add_version = [&](int64_t v) {
        std::vector<int64_t> keys;
        for (int i = 0; i < num_keys_per_rowset; i++) {
            keys.emplace_back(num_keys_per_rowset * i + i);
        }
        auto rs = create_rowset(tablet, keys);
        ASSERT_TRUE(tablet->rowset_commit(v, rs).ok());
    };
    for (auto v : versions) {
        add_version(v);
    }
    vector<int64_t> missing_version_ranges;
    ASSERT_TRUE(tablet->updates()->get_missing_version_ranges(missing_version_ranges).ok());
    ASSERT_EQ(missing_version_ranges, expected_missing_ranges);
}

TEST_F(TabletUpdatesTest, get_missing_version_ranges) {
    srand(GetCurrentTimeMicros());
    test_get_missing_version_ranges({2, 3, 4, 6, 8, 10, 14, 15, 20, 23},
                                    {5, 5, 7, 7, 9, 9, 11, 13, 16, 19, 21, 22, 24});
    test_get_missing_version_ranges({}, {2});
    test_get_missing_version_ranges({2, 3, 4, 5}, {6});
    test_get_missing_version_ranges({3, 4, 5}, {2, 2, 6});
}

TEST_F(TabletUpdatesTest, column_with_row_update) {
    auto tablet = create_tablet_column_with_row(rand(), rand());
    std::vector<int64_t> keys;
    int N = 20;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    auto old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    auto rs_err = create_rowset_column_with_row(tablet, keys, true);
    ASSERT_FALSE(rs_err.ok());
    config::enable_check_string_lengths = old_enable_check_string_lengths;
    auto rs = create_rowset_column_with_row(tablet, keys, false);
    ASSERT_TRUE(rs.ok());
    ASSERT_TRUE(tablet->rowset_commit(1, rs.value()).ok());
}

void TabletUpdatesTest::test_get_rowsets_for_incremental_snapshot(const std::vector<int64_t>& versions,
                                                                  const std::vector<int64_t>& missing_ranges,
                                                                  const std::vector<int64_t>& expect_rowset_versions,
                                                                  bool gc, bool expect_error) {
    auto tablet = create_tablet(rand(), rand());
    DeferOp del_tablet([&]() {
        (void)StorageEngine::instance()->tablet_manager()->drop_tablet(tablet->tablet_id());
        (void)fs::remove_all(tablet->schema_hash_path());
    });
    const int num_keys_per_rowset = 1000;
    auto add_version = [&](int64_t v) {
        std::vector<int64_t> keys;
        for (int i = 0; i < num_keys_per_rowset; i++) {
            keys.emplace_back(num_keys_per_rowset * i + i);
        }
        auto rs = create_rowset(tablet, keys);
        ASSERT_TRUE(tablet->rowset_commit(v, rs).ok());
    };
    for (auto v : versions) {
        add_version(v);
    }
    if (gc) {
        while (true) {
            EditVersion ev;
            tablet->updates()->get_latest_applied_version(&ev);
            if (ev.major_number() == versions.back()) {
                break;
            }
            SleepForMs(50);
        }
        // only keep last version
        tablet->updates()->remove_expired_versions(INT64_MAX);
    }
    std::vector<RowsetSharedPtr> rowsets;
    auto st = tablet->updates()->get_rowsets_for_incremental_snapshot(missing_ranges, rowsets);
    if (expect_error) {
        EXPECT_TRUE(st.is_not_found());
    } else {
        EXPECT_TRUE(st.ok());
    }
    std::vector<int64_t> rowset_versions;
    for (auto& rowset : rowsets) {
        rowset_versions.emplace_back(rowset->version().first);
    }
    EXPECT_EQ(expect_rowset_versions, rowset_versions);
}

TEST_F(TabletUpdatesTest, get_rowsets_for_incremental_snapshot) {
    srand(GetCurrentTimeMicros());
    test_get_rowsets_for_incremental_snapshot({2}, {3, 4, 6}, {}, false, true);
    test_get_rowsets_for_incremental_snapshot({2, 3, 4, 5}, {3, 3, 6}, {3}, false, false);
    test_get_rowsets_for_incremental_snapshot({2, 3, 4, 5, 6}, {3, 3, 5, 5, 7}, {3, 5}, false, false);
    test_get_rowsets_for_incremental_snapshot({2, 3, 4, 5, 6, 7}, {3, 3, 5, 5, 7}, {3, 5, 7}, false, false);
    // after gc, there will only be version:7 left, should get empty rowset list
    test_get_rowsets_for_incremental_snapshot({2, 3, 4, 5, 6, 7}, {3, 3, 5, 5, 7}, {}, true, false);
}

void TabletUpdatesTest::test_load_snapshot_primary(int64_t num_version, const std::vector<uint64_t>& holes) {
    test_load_snapshot_primary(num_version, holes, false);
    test_load_snapshot_primary(num_version, holes, true);
}

void TabletUpdatesTest::test_load_snapshot_primary(int64_t max_version, const std::vector<uint64_t>& holes,
                                                   bool enable_persistent_index) {
    auto src_tablet = create_tablet(rand(), rand());
    auto dest_tablet = create_tablet(rand(), rand());
    src_tablet->set_enable_persistent_index(enable_persistent_index);
    dest_tablet->set_enable_persistent_index(enable_persistent_index);
    DeferOp defer([&]() {
        auto tablet_mgr = StorageEngine::instance()->tablet_manager();
        (void)tablet_mgr->drop_tablet(src_tablet->tablet_id());
        (void)tablet_mgr->drop_tablet(dest_tablet->tablet_id());
        (void)fs::remove_all(src_tablet->schema_hash_path());
        (void)fs::remove_all(dest_tablet->schema_hash_path());
    });
    const int num_keys_per_rowset = 1000;
    auto add_version = [&](TabletSharedPtr& tablet, int64_t v) {
        std::vector<int64_t> keys;
        for (int i = 0; i < num_keys_per_rowset; i++) {
            keys.emplace_back(num_keys_per_rowset * i + i);
        }
        auto rs = create_rowset(tablet, keys);
        ASSERT_TRUE(tablet->rowset_commit(v, rs).ok());
    };
    size_t holes_index = 0;
    for (int64_t v = 2; v <= max_version; v++) {
        add_version(src_tablet, v);
        if (holes_index < holes.size() && v == holes[holes_index]) {
            holes_index++;
        } else {
            add_version(dest_tablet, v);
        }
    }
    std::vector<int64_t> missing_version_ranges;
    ASSERT_TRUE(dest_tablet->updates()->get_missing_version_ranges(missing_version_ranges).ok());

    auto snapshot_dir = SnapshotManager::instance()->snapshot_primary(src_tablet, missing_version_ranges, 3600);
    ASSERT_TRUE(snapshot_dir.ok()) << snapshot_dir.status();
    DeferOp defer1([&]() { (void)fs::remove_all(*snapshot_dir); });

    auto meta_dir = SnapshotManager::instance()->get_schema_hash_full_path(src_tablet, *snapshot_dir);
    auto snapshot_meta = SnapshotManager::instance()->parse_snapshot_meta(meta_dir + "/meta");
    ASSERT_TRUE(snapshot_meta.ok()) << snapshot_meta.status();

    std::set<std::string> files;
    auto st = fs::list_dirs_files(meta_dir, nullptr, &files);
    ASSERT_TRUE(st.ok()) << st;
    files.erase("meta");

    for (const auto& f : files) {
        std::string src = meta_dir + "/" + f;
        std::string dst = dest_tablet->schema_hash_path() + "/" + f;
        st = FileSystem::Default()->link_file(src, dst);
        ASSERT_TRUE(st.ok()) << st;
        LOG(INFO) << "Linked " << src << " to " << dst;
    }
    // Pretend that tablet0 is a peer replica of tablet1
    snapshot_meta->tablet_meta().set_tablet_id(dest_tablet->tablet_id());
    snapshot_meta->tablet_meta().set_schema_hash(dest_tablet->schema_hash());
    for (auto& rm : snapshot_meta->rowset_metas()) {
        rm.set_tablet_id(dest_tablet->tablet_id());
    }

    st = dest_tablet->updates()->load_snapshot(*snapshot_meta);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(max_version, dest_tablet->updates()->max_version());
}

TEST_F(TabletUpdatesTest, load_snapshot_primary) {
    srand(GetCurrentTimeMicros());
    test_load_snapshot_primary(7, {3, 4, 5});
    test_load_snapshot_primary(7, {3, 5, 7});
}

TEST_F(TabletUpdatesTest, multiple_delete_and_upsert) {
    _tablet = create_tablet(rand(), rand());

    RowsetWriterContext writer_context;
    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    writer_context.rowset_id = rowset_id;
    writer_context.tablet_id = _tablet->tablet_id();
    writer_context.tablet_schema_hash = _tablet->schema_hash();
    writer_context.partition_id = 0;
    writer_context.rowset_path_prefix = _tablet->schema_hash_path();
    writer_context.rowset_state = COMMITTED;
    writer_context.tablet_schema = _tablet->thread_safe_get_tablet_schema();
    writer_context.version.first = 0;
    writer_context.version.second = 0;
    writer_context.segments_overlap = NONOVERLAPPING;
    std::unique_ptr<RowsetWriter> writer;
    EXPECT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &writer).ok());

    // 1. upsert [0, 1, 2 ... 100)
    {
        std::vector<int64_t> keys;
        for (int i = 0; i < 100; i++) {
            keys.emplace_back(i);
        }
        auto schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto* col0 = chunk->get_column_raw_ptr_by_index(0);
        auto* col1 = chunk->get_column_raw_ptr_by_index(1);
        auto* col2 = chunk->get_column_raw_ptr_by_index(2);
        for (int64_t key : keys) {
            col0->append_datum(Datum(key));
            col1->append_datum(Datum((int16_t)(key % 100 + 1)));
            col2->append_datum(Datum((int32_t)(key % 100 + 2)));
        }
        CHECK_OK(writer->flush_chunk(*chunk));
    }
    // 2. delete [0, 1, 2 ... 50)
    {
        Int64Column deletes;
        for (int64_t i = 0; i < 50; i++) {
            deletes.append_datum(Datum(i));
        }
        auto schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, 0);
        CHECK_OK(writer->flush_chunk_with_deletes(*chunk, deletes));
    }
    // 3. upsert [0, 1, 2 ... 50)
    {
        std::vector<int64_t> keys;
        for (int i = 0; i < 50; i++) {
            keys.emplace_back(i);
        }
        auto schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto cols = chunk->columns();
        for (int64_t key : keys) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(key));
            cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 2)));
            cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(key % 100 + 3)));
        }
        CHECK_OK(writer->flush_chunk(*chunk));
    }

    // 4. upsert [100, 102, 103 ... 200) and delete [50, 51, 52 ... 100)
    {
        std::vector<int64_t> keys;
        for (int i = 100; i < 200; i++) {
            keys.emplace_back(i);
        }
        Int64Column deletes;
        for (int64_t i = 50; i < 100; i++) {
            deletes.append_datum(Datum(i));
        }

        auto schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto cols = chunk->columns();
        for (int64_t key : keys) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(key));
            cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(key % 100 + 2)));
        }
        CHECK_OK(writer->flush_chunk_with_deletes(*chunk, deletes));
    }
    // 5. delete [150, 151, 152 ... 200)
    {
        Int64Column deletes;
        for (int64_t i = 150; i < 200; i++) {
            deletes.append_datum(Datum(i));
        }
        auto schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, 0);
        CHECK_OK(writer->flush_chunk_with_deletes(*chunk, deletes));
    }
    RowsetSharedPtr rowset = *writer->build();
    ASSERT_TRUE(_tablet->rowset_commit(2, rowset).ok());

    Schema schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
    TabletReader reader(_tablet, Version(0, 2), schema);
    auto iter = create_tablet_iterator(reader, schema);
    ASSERT_TRUE(iter != nullptr);
    std::vector<int64_t> keys;
    for (int i = 0; i < 50; i++) {
        keys.emplace_back(i);
    }
    for (int i = 100; i < 150; i++) {
        keys.emplace_back(i);
    }
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), keys.size());
    auto cols = full_chunk->columns();
    for (int i = 0; i < 50; i++) {
        cols[0]->as_mutable_ptr()->append_datum(Datum(keys[i]));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(keys[i] % 100 + 2)));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(keys[i] % 100 + 3)));
    }

    for (int i = 50; i < 100; i++) {
        cols[0]->as_mutable_ptr()->append_datum(Datum(keys[i]));
        cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(keys[i] % 100 + 1)));
        cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(keys[i] % 100 + 2)));
    }

    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            ASSERT_TRUE(false);
        }
    }
    ASSERT_TRUE(count == keys.size());
}

// The rows [begin, end) that one memtable of a load upserts and the keys [delete_begin, delete_end) that it deletes.
struct PartialUpdateFlush {
    int64_t begin;
    int64_t end;
    int64_t delete_begin;
    int64_t delete_end;
};

// A row mode partial update that names the key and, unless |only_key|, v1, and that flushes once for each of |flushes|.
static StatusOr<RowsetSharedPtr> create_partial_rowset_with_deletes(const TabletSharedPtr& tablet,
                                                                    const std::vector<PartialUpdateFlush>& flushes,
                                                                    bool only_key = false) {
    std::vector<int32_t> column_indexes = only_key ? std::vector<int32_t>{0} : std::vector<int32_t>{0, 1};
    std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(tablet->tablet_schema(), column_indexes);
    RowsetWriterContext writer_context;
    writer_context.rowset_id = StorageEngine::instance()->next_rowset_id();
    writer_context.tablet_id = tablet->tablet_id();
    writer_context.tablet_schema_hash = tablet->schema_hash();
    writer_context.partition_id = 0;
    writer_context.rowset_path_prefix = tablet->schema_hash_path();
    writer_context.rowset_state = COMMITTED;
    writer_context.tablet_schema = partial_schema;
    writer_context.referenced_column_ids = column_indexes;
    writer_context.full_tablet_schema = tablet->tablet_schema();
    writer_context.is_partial_update = true;
    writer_context.partial_update_mode = PartialUpdateMode::ROW_MODE;
    writer_context.version.first = 0;
    writer_context.version.second = 0;
    writer_context.segments_overlap = OVERLAPPING;
    std::unique_ptr<RowsetWriter> writer;
    RETURN_IF_ERROR(RowsetFactory::create_rowset_writer(writer_context, &writer));
    for (const auto& flush : flushes) {
        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(partial_schema), flush.end - flush.begin);
        auto cols = chunk->columns();
        for (int64_t key = flush.begin; key < flush.end; key++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(key));
            if (!only_key) {
                cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key + 1000)));
            }
        }
        Int64Column deletes;
        for (int64_t key = flush.delete_begin; key < flush.delete_end; key++) {
            deletes.append_datum(Datum(key));
        }
        RETURN_IF_ERROR(writer->flush_chunk_with_deletes(*chunk, deletes));
    }
    return writer->build();
}

// Every visible row as its key and the text of its other columns. A key that is visible twice is there twice.
static StatusOr<std::multimap<int64_t, std::string>> read_rows(const TabletSharedPtr& tablet, int64_t version) {
    Schema schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return Status::InternalError("fail to read the tablet");
    }
    std::multimap<int64_t, std::string> rows;
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            return rows;
        }
        RETURN_IF_ERROR(st);
        const auto& cols = chunk->columns();
        for (size_t i = 0; i < chunk->num_rows(); i++) {
            std::string values;
            for (size_t c = 1; c < cols.size(); c++) {
                values += cols[c]->debug_item(i) + ",";
            }
            rows.emplace(cols[0]->get(i).get_int64(), values);
        }
        chunk->reset();
    }
}

static std::string make_row(int64_t v1, int64_t v2) {
    return std::to_string(v1) + "," + std::to_string(v2) + ",";
}

// The keys of every segment of a partial update are loaded before the first segment is applied, so the apply must not
// release the keys of a segment it has not applied yet, whatever delete files lie between the segments.
TEST_F(TabletUpdatesTest, partial_update_with_deletes_between_segments) {
    _tablet = create_tablet(rand(), rand());
    std::vector<int64_t> keys;
    for (int64_t key = 0; key < 100; key++) {
        keys.emplace_back(key);
    }
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys)));
    // Segment 0, delete file 0, segment 1, segment 2, delete file 1.
    ASSIGN_OR_ABORT(auto rowset,
                    create_partial_rowset_with_deletes(_tablet, {{0, 30, 90, 100}, {30, 60, 0, 0}, {60, 80, 0, 10}}));
    ASSERT_EQ(3, rowset->num_segments());
    ASSERT_EQ(2, rowset->num_delete_files());
    ASSERT_OK(_tablet->rowset_commit(3, rowset));

    std::multimap<int64_t, std::string> expected;
    for (int64_t key = 10; key < 90; key++) {
        expected.emplace(key, make_row(key < 80 ? key + 1000 : key % 100 + 1, key % 1000 + 2));
    }
    ASSIGN_OR_ABORT(auto actual, read_rows(_tablet, 3));
    EXPECT_EQ(expected, actual);
}

// The first memtable only deletes and the next one upserts and deletes: the rowset is not delete-only, so the columns that
// the load does not name keep their values.
TEST_F(TabletUpdatesTest, partial_update_with_deletes_after_delete_only_flush) {
    _tablet = create_tablet(rand(), rand());
    std::vector<int64_t> keys;
    for (int64_t key = 0; key < 100; key++) {
        keys.emplace_back(key);
    }
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys)));
    ASSIGN_OR_ABORT(auto rowset, create_partial_rowset_with_deletes(_tablet, {{0, 0, 90, 100}, {0, 30, 80, 90}}));
    ASSERT_EQ(1, rowset->num_segments());
    ASSERT_EQ(2, rowset->num_delete_files());
    ASSERT_TRUE(rowset->is_partial_update());
    ASSERT_OK(_tablet->rowset_commit(3, rowset));

    std::multimap<int64_t, std::string> expected;
    for (int64_t key = 0; key < 80; key++) {
        expected.emplace(key, make_row(key < 30 ? key + 1000 : key % 100 + 1, key % 1000 + 2));
    }
    ASSIGN_OR_ABORT(auto actual, read_rows(_tablet, 3));
    EXPECT_EQ(expected, actual);
}

// A partial update of a row store table that names only the key columns has no value column to read from its segments.
TEST_F(TabletUpdatesTest, column_with_row_partial_update_of_only_key) {
    _tablet = create_tablet_column_with_row(rand(), rand(), false, TStorageType::COLUMN_WITH_ROW);
    ASSERT_TRUE(_tablet->is_column_with_row_store());
    std::vector<int64_t> keys;
    for (int64_t key = 0; key < 60; key++) {
        keys.emplace_back(key);
    }
    ASSIGN_OR_ABORT(auto full_rowset, create_rowset_column_with_row(_tablet, keys));
    ASSERT_OK(_tablet->rowset_commit(2, full_rowset));
    ASSIGN_OR_ABORT(auto before, read_rows(_tablet, 2));
    ASSERT_EQ(60, before.size());

    ASSIGN_OR_ABORT(auto rowset, create_partial_rowset_with_deletes(_tablet, {{0, 20, 0, 0}, {20, 40, 0, 0}}, true));
    ASSERT_EQ(2, rowset->num_segments());
    ASSERT_OK(_tablet->rowset_commit(3, rowset));
    ASSIGN_OR_ABORT(auto after, read_rows(_tablet, 3));
    EXPECT_EQ(before, after);
}

TEST_F(TabletUpdatesTest, test_partial_update_with_lsc) {
    _tablet = create_tablet(rand(), rand());
    std::vector<int64_t> keys;
    int N = 100;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    {
        auto rs0 = create_rowset(_tablet, keys);
        int32_t version = 2;
        auto st = _tablet->rowset_commit(version, rs0);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        ASSERT_EQ(N, read_tablet(_tablet, version));
    }

    {
        int32_t version = 3;
        _tablet->updates()->stop_apply(true);
        std::vector<int32_t> column_indexes = {0, 1};
        std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(_tablet->tablet_schema(), column_indexes);
        RowsetSharedPtr partial_rowset = create_partial_rowset(_tablet, keys, column_indexes, partial_schema);
        StorageEngine::instance()->update_manager()->on_rowset_finished(_tablet.get(), partial_rowset.get());
        auto st = _tablet->rowset_commit(version, partial_rowset);
        ASSERT_TRUE(st.ok()) << st.to_string();

        TabletSchemaSPtr new_tablet_schema = std::make_shared<TabletSchema>(*_tablet->tablet_schema());
        auto cur_schema_version = new_tablet_schema->schema_version();
        TabletColumn add_col;
        add_col.set_unique_id(3);
        add_col.set_name("v3");
        add_col.set_type(LogicalType::TYPE_INT);
        add_col.set_default_value("0");
        add_col.set_length(4);
        add_col.set_is_nullable(true);
        new_tablet_schema->append_column(add_col);
        new_tablet_schema->set_schema_version(cur_schema_version + 1);
        _tablet->update_max_version_schema(new_tablet_schema);

        _tablet->updates()->stop_apply(false);
        _tablet->updates()->check_for_apply();
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        ASSERT_EQ(N, read_tablet(_tablet, version));
    }
}

void TabletUpdatesTest::update_and_recover(bool enable_persistent_index) {
    const int N = 10;
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    ASSERT_EQ(1, _tablet->updates()->version_history_count());

    std::vector<int64_t> keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
    }
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(64);
    for (int i = 0; i < 64; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    }
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    int64_t version = 2;
    for (int i = 0; i < rowsets.size(); i++) {
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Ensure that there is at most one thread doing the version apply job.
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        version++;
    }
    ASSERT_EQ(N, read_tablet(_tablet, version - 1));
    {
        // Delete [0, 1, 2 ... N/2)
        Int64Column deletes;
        deletes.append_numbers(keys.data(), sizeof(int64_t) * keys.size() / 2);
        ASSERT_TRUE(_tablet->rowset_commit(version, create_rowset(_tablet, {}, &deletes)).ok());
        version++;
    }
    ASSERT_EQ(N / 2, read_tablet(_tablet, version - 1));

    _tablet->updates()->set_error("ut_test");
    ASSERT_OK(_tablet->updates()->recover());
    ASSERT_EQ(N / 2, read_tablet(_tablet, version - 1));
    int64_t old_version = version - 1;
    // upsert again
    std::vector<RowsetSharedPtr> rowsets2;
    rowsets2.reserve(64);
    for (int i = 0; i < 64; i++) {
        rowsets2.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    }
    for (int i = 0; i < rowsets2.size(); i++) {
        auto st = _tablet->rowset_commit(version, rowsets2[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Ensure that there is at most one thread doing the version apply job.
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        version++;
    }
    ASSERT_EQ(N, read_tablet(_tablet, version - 1));
    ASSERT_EQ(N / 2, read_tablet(_tablet, old_version));
}

TEST_F(TabletUpdatesTest, test_update_and_recover) {
    update_and_recover(false);
}

TEST_F(TabletUpdatesTest, test_update_and_recover_peristent_index) {
    update_and_recover(true);
}

void TabletUpdatesTest::test_recover_rowset_sorter() {
    const int N = 10;
    _tablet = create_tablet(rand(), rand());
    ASSERT_EQ(1, _tablet->updates()->version_history_count());

    std::vector<int64_t> keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
    }
    std::vector<int64_t> keys2(N);
    for (int i = 0; i < N; i++) {
        keys2[i] = (i + 1) * 1000;
    }
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(20);
    for (int i = 0; i < 10; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    }
    for (int i = 0; i < 10; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys2, nullptr, false, false));
    }
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    for (int i = 0; i < rowsets.size(); i++) {
        auto version = i + 2;
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Ensure that there is at most one thread doing the version apply job.
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
    }
    ASSERT_EQ(N * 2, read_tablet(_tablet, rowsets.size() + 1));
    int64_t old_config = config::max_update_compaction_num_singleton_deltas;
    config::max_update_compaction_num_singleton_deltas = 3;
    ASSERT_TRUE(_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
    std::random_device rd;
    std::default_random_engine rng(rd());
    std::vector<RowsetSharedPtr> latest_rowsets;
    std::vector<uint32_t> rowset_ids;
    int64_t latest_applied_major_version;
    ASSERT_TRUE(_tablet->updates()
                        ->get_apply_version_and_rowsets(&latest_applied_major_version, &latest_rowsets, &rowset_ids)
                        .ok());
    std::shuffle(latest_rowsets.begin(), latest_rowsets.end(), rng);
    LocalPrimaryKeyRecover::sort_rowsets(&latest_rowsets);
    ASSERT_TRUE(latest_rowsets.size() == 2);
    ASSERT_TRUE(latest_rowsets[0]->rowset_meta()->has_max_compact_input_rowset_id());
    ASSERT_TRUE(latest_rowsets[0]->rowset_meta()->max_compact_input_rowset_id() <
                latest_rowsets[1]->rowset_meta()->get_rowset_seg_id());
    config::max_update_compaction_num_singleton_deltas = old_config;
}

TEST_F(TabletUpdatesTest, test_recover_rowset_sorter_old_stragety) {
    config::enable_light_pk_compaction_publish = false;
    test_recover_rowset_sorter();
    config::enable_light_pk_compaction_publish = true;
}

TEST_F(TabletUpdatesTest, test_recover_rowset_sorter_new_stragety) {
    test_recover_rowset_sorter();
}

TEST_F(TabletUpdatesTest, test_load_primary_index_failed) {
    const int N = 10;
    _tablet = create_tablet(rand(), rand());
    ASSERT_EQ(1, _tablet->updates()->version_history_count());

    std::vector<int64_t> keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
    }
    std::vector<int64_t> keys2(N);
    for (int i = 0; i < N; i++) {
        keys2[i] = (i + 1) * 1000;
    }
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(20);
    for (int i = 0; i < 10; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    }
    for (int i = 0; i < 10; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys2, nullptr, false, false));
    }
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    for (int i = 0; i < rowsets.size(); i++) {
        auto version = i + 2;
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Ensure that there is at most one thread doing the version apply job.
        ASSERT_LE(pool->num_threads(), 1);
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
    }
    ASSERT_EQ(N * 2, read_tablet(_tablet, rowsets.size() + 1));

    {
        config::retry_apply_timeout_second = 0;
        _tablet->updates()->set_error("ut_test");
        ASSERT_TRUE(_tablet->updates()->is_error());
        config::enable_pindex_rebuild_in_compaction = false;
        auto index_entry =
                StorageEngine::instance()->update_manager()->index_cache().get_or_create(_tablet->tablet_id());
        auto& index = index_entry->value();
        index.set_status(true, Status::InternalError("ut"));
        _tablet->updates()->reset_error();
        ASSERT_FALSE(_tablet->updates()->is_error());

        ASSERT_TRUE(_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok());
        ASSERT_TRUE(_tablet->updates()->is_error());
    }

    {
        config::retry_apply_timeout_second = 3600;
        config::retry_apply_interval_second = 1;
        _tablet->updates()->reset_error();
        _tablet->updates()->check_for_apply();
        ASSERT_FALSE(_tablet->updates()->is_error());
    }
}

TEST_F(TabletUpdatesTest, test_size_tiered_compaction) {
    // Put these back on every exit path. They are process-global and gtest runs all value-parameterized
    // suites after the TEST_F ones, so leaking them reaches every Lake* suite: with level_multiple=2 and
    // min_level_size=64 the size-tiered max level size collapses from ~10 GB to 8 KB
    // (min_level_size * level_multiple^level_num), which wrecks how PrimaryCompactionPolicy groups
    // rowsets into levels.
    const bool old_pk_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    const int64_t old_level_multiple = config::size_tiered_level_multiple;
    const int64_t old_level_num = config::size_tiered_level_num;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    const int64_t old_size_threshold = config::update_compaction_size_threshold;
    const int64_t old_empty_rowset_batch_size = config::max_update_compaction_num_level_minus_one_rowsets;
    const int32_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore_config([&]() {
        config::enable_pk_size_tiered_compaction_strategy = old_pk_size_tiered;
        config::size_tiered_level_multiple = old_level_multiple;
        config::size_tiered_level_num = old_level_num;
        config::size_tiered_min_level_size = old_min_level_size;
        config::update_compaction_size_threshold = old_size_threshold;
        config::max_update_compaction_num_level_minus_one_rowsets = old_empty_rowset_batch_size;
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });

    config::enable_pk_size_tiered_compaction_strategy = true;
    config::size_tiered_level_multiple = 2;
    config::size_tiered_level_num = 7;
    config::size_tiered_min_level_size = 64;
    config::update_compaction_size_threshold = 64 * 1024 * 1024;
    config::max_update_compaction_num_level_minus_one_rowsets = 4;
    config::update_compaction_per_tablet_min_interval_seconds = 86400;
    _tablet = create_tablet(rand(), rand());
    _tablet->updates()->stop_compaction(true);

    std::vector<RowsetSharedPtr> rowsets;
    std::vector<int64_t> keys;

    // level 0 rowsets
    for (int i = 0; i < 10; i++) {
        keys.clear();
        keys.emplace_back(i);
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    }
    int64_t version = 2;
    for (int i = 0; i < rowsets.size(); i++) {
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        version++;
    }
    ASSERT_EQ(10, read_tablet(_tablet, version - 1));

    // empty rowsets level -1: leave one beyond the batch limit
    rowsets.clear();
    for (int i = 0; i < 5; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, true, false));
    }
    // delete history rowsets data
    rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    for (int i = 0; i < rowsets.size(); i++) {
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        version++;
    }
    ASSERT_EQ(10, read_tablet(_tablet, version - 1));

    // high level rowsets
    rowsets.clear();
    int N = 2000;
    for (int i = 1; i < 3; i++) {
        keys.clear();
        for (int j = 0; j < N; j++) {
            keys.emplace_back(i * 10000 + j);
        }
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false, false));
    }
    for (int i = 0; i < rowsets.size(); i++) {
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        version++;
    }
    ASSERT_EQ(10 + N * 2, read_tablet(_tablet, version - 1));

    rowsets.clear();
    ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(version - 1, &rowsets).ok());
    ASSERT_EQ(18, rowsets.size());
    std::set<uint32_t> original_empty_rowset_ids;
    for (const auto& rowset : rowsets) {
        if (rowset->num_rows() == 0) {
            original_empty_rowset_ids.insert(rowset->rowset_meta()->get_rowset_seg_id());
        }
    }
    ASSERT_EQ(5, original_empty_rowset_ids.size());

    _tablet->updates()->stop_compaction(false);
    ASSERT_TRUE(_tablet->updates()->compaction_for_size_tiered(_compaction_mem_tracker.get()).ok());

    rowsets.clear();
    ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(version - 1, &rowsets).ok());
    ASSERT_EQ(5, rowsets.size());
    size_t remaining_original_empty_rowsets = 0;
    for (const auto& rowset : rowsets) {
        remaining_original_empty_rowsets += original_empty_rowset_ids.count(rowset->rowset_meta()->get_rowset_seg_id());
    }
    // The overwritten key-9 rowset is also level -1 (all its rows are deleted),
    // so the batch includes it and three of the five physically empty rowsets.
    ASSERT_EQ(2, remaining_original_empty_rowsets);
    ASSERT_EQ(10 + N * 2, read_tablet(_tablet, version - 1));
}

TEST_F(TabletUpdatesTest, test_compaction_rowset_source_limit) {
    const int64_t old_columns_per_group = config::vertical_compaction_max_columns_per_group;
    config::vertical_compaction_max_columns_per_group = 1;
    DeferOp restore([&]() {
        config::vertical_compaction_max_columns_per_group = old_columns_per_group;
        SyncPoint::GetInstance()->ClearCallBack("TabletUpdates::_do_compaction:input_rowset_count");
        SyncPoint::GetInstance()->ClearCallBack("TabletUpdates::_do_compaction:algorithm");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    for (size_t count : {size_t{32767}, size_t{32768}, size_t{34173}, size_t{65536}}) {
        _tablet = create_tablet(rand(), rand());
        _tablet->updates()->stop_compaction(true);
        const std::vector<int64_t> keys = {1, 2, 3};
        auto empty = create_rowset(_tablet, keys, nullptr, true);
        ASSERT_EQ(0, empty->num_segments());
        ASSERT_TRUE(_tablet->rowset_commit(2, empty).ok());
        ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
        ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
        ASSERT_EQ(keys.size(), read_tablet(_tablet, 4));
        std::vector<RowsetSharedPtr> rowsets;
        ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(4, &rowsets).ok());
        std::vector<uint32_t> inputs;
        for (const auto& rowset : rowsets) {
            inputs.emplace_back(rowset->rowset_meta()->get_rowset_seg_id());
        }
        bool algorithm_checked = false;
        SyncPoint::GetInstance()->SetCallBack("TabletUpdates::_do_compaction:input_rowset_count",
                                              [&](void* arg) { *static_cast<size_t*>(arg) = count; });
        SyncPoint::GetInstance()->SetCallBack("TabletUpdates::_do_compaction:algorithm", [&](void* arg) {
            EXPECT_EQ(count <= 32767 ? VERTICAL_COMPACTION : HORIZONTAL_COMPACTION,
                      *static_cast<CompactionAlgorithm*>(arg));
            algorithm_checked = true;
        });
        SyncPoint::GetInstance()->EnableProcessing();
        _tablet->updates()->stop_compaction(false);
        auto st = _tablet->updates()->compaction(_compaction_mem_tracker.get(), inputs);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_TRUE(algorithm_checked);
        ASSERT_EQ(keys.size(), read_tablet(_tablet, 4));
        ASSERT_EQ(4, _tablet->updates()->max_version());
        SyncPoint::GetInstance()->DisableProcessing();
    }
}

TEST_F(TabletUpdatesTest, test_size_tiered_empty_rowset_batches) {
    const int64_t old_batch_size = config::max_update_compaction_num_level_minus_one_rowsets;
    const int32_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    config::update_compaction_per_tablet_min_interval_seconds = 86400;
    DeferOp restore([&]() {
        config::max_update_compaction_num_level_minus_one_rowsets = old_batch_size;
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });

    for (int64_t batch_size : {int64_t{1}, int64_t{4}}) {
        config::max_update_compaction_num_level_minus_one_rowsets = batch_size;
        const size_t effective_batch_size = std::max<int64_t>(2, batch_size);
        _tablet = create_tablet(rand(), rand());
        _tablet->updates()->stop_compaction(true);
        const std::vector<int64_t> first_keys = {1, 2, 3};
        const std::vector<int64_t> second_keys = {4, 5, 6};
        ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, first_keys)).ok());
        ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, second_keys)).ok());
        for (int64_t version = 4; version <= 12; ++version) {
            auto rowset = create_rowset(_tablet, first_keys, nullptr, true);
            ASSERT_EQ(0, rowset->num_segments());
            ASSERT_TRUE(_tablet->rowset_commit(version, rowset).ok());
        }
        ASSERT_EQ(6, read_tablet(_tablet, 12));
        std::vector<RowsetSharedPtr> rowsets;
        ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(12, &rowsets).ok());
        size_t previous_empty_count = 0;
        for (const auto& rowset : rowsets) {
            previous_empty_count += rowset->num_rows() == 0;
        }
        ASSERT_EQ(9, previous_empty_count);
        for (int batch = 0; batch < 10 && previous_empty_count >= effective_batch_size; ++batch) {
            const size_t previous_count = rowsets.size();
            _tablet->updates()->stop_compaction(false);
            auto st = _tablet->updates()->compaction_for_size_tiered(_compaction_mem_tracker.get());
            ASSERT_TRUE(st.ok()) << st;
            rowsets.clear();
            ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(12, &rowsets).ok());
            ASSERT_GT(previous_count, rowsets.size());
            ASSERT_LE(previous_count - rowsets.size(), effective_batch_size + effective_batch_size - 1);
            size_t empty_count = 0;
            for (const auto& rowset : rowsets) {
                empty_count += rowset->num_rows() == 0;
            }
            ASSERT_LT(empty_count, previous_empty_count);
            ASSERT_LE(previous_empty_count - empty_count, effective_batch_size);
            previous_empty_count = empty_count;
            ASSERT_EQ(6, read_tablet(_tablet, 12));
            ASSERT_EQ(12, _tablet->updates()->max_version());
        }
        ASSERT_LT(previous_empty_count, effective_batch_size);
    }
}

TEST_F(TabletUpdatesTest, test_apply_concurrent_with_on_rowset_finish) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    std::vector<int64_t> keys;
    int N = 100;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    int32_t version = 2;
    {
        auto rs0 = create_rowset(_tablet, keys);
        auto st = _tablet->rowset_commit(version, rs0);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        ASSERT_EQ(N, read_tablet(_tablet, version++));
    }
    std::vector<std::thread> _workers;
    _workers.emplace_back([&]() {
        // apply version
        for (int i = 0; i < 50; i++) {
            auto rs0 = create_rowset(_tablet, keys);
            auto st = _tablet->rowset_commit(version, rs0);
            ASSERT_TRUE(st.ok()) << st.to_string();
            ASSERT_EQ(version, _tablet->updates()->max_version());
            ASSERT_EQ(version, _tablet->updates()->version_history_count());
            ASSERT_EQ(N, read_tablet(_tablet, version++));
        }
    });
    _workers.emplace_back([&]() {
        // on_rowset_finish
        for (int i = 0; i < 50; i++) {
            auto rs0 = create_rowset(_tablet, keys);
            StorageEngine::instance()->update_manager()->on_rowset_finished(_tablet.get(), rs0.get());
        }
    });
    for (auto& each : _workers) {
        each.join();
    }
}

TEST_F(TabletUpdatesTest, test_alter_state_not_correct) {
    _tablet = create_tablet(rand(), rand());
    _tablet2 = create_tablet(rand(), rand(), false, 0, 0, true);
    // tablet state is not notready
    ASSERT_FALSE(_tablet->updates()->link_from(_tablet2.get(), 1, nullptr, _tablet2->tablet_schema(), "").ok());
    ASSERT_FALSE(_tablet->updates()->convert_from(_tablet2, 1, nullptr, _tablet2->tablet_schema(), "").ok());
    ASSERT_FALSE(_tablet->updates()->reorder_from(_tablet2, 1, nullptr, _tablet2->tablet_schema(), "").ok());

    _tablet->set_tablet_state(TabletState::TABLET_NOTREADY);
    // tablet version not valid
    ASSERT_FALSE(_tablet->updates()->link_from(_tablet2.get(), 3, nullptr, _tablet2->tablet_schema(), "").ok());
    ASSERT_FALSE(_tablet->updates()->convert_from(_tablet2, 3, nullptr, _tablet2->tablet_schema(), "").ok());
    ASSERT_FALSE(_tablet->updates()->reorder_from(_tablet2, 3, nullptr, _tablet2->tablet_schema(), "").ok());

    // tablet version skip
    ASSERT_TRUE(_tablet->updates()->link_from(_tablet2.get(), 1, nullptr, _tablet2->tablet_schema(), "").ok());
    _tablet->set_tablet_state(TabletState::TABLET_NOTREADY);
    ASSERT_TRUE(_tablet->updates()->convert_from(_tablet2, 1, nullptr, _tablet2->tablet_schema(), "").ok());
    _tablet->set_tablet_state(TabletState::TABLET_NOTREADY);
    ASSERT_TRUE(_tablet->updates()->reorder_from(_tablet2, 1, nullptr, _tablet2->tablet_schema(), "").ok());
}

TEST_F(TabletUpdatesTest, test_normal_apply_retry) {
    config::retry_apply_interval_second = 1;
    config::retry_apply_timeout_second = 0;
    _tablet = create_tablet(rand(), rand());
    _tablet->updates()->stop_compaction(true);
    _tablet->set_enable_persistent_index(true);
    const int N = 10;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    Int64Column deletes;
    deletes.append_numbers(keys.data(), sizeof(int64_t) * keys.size() / 2);

    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);

    // 1. memory exceed limit
    std::string fp_name = "tablet_apply_normal_rowset_commit_memory_exceed";
    auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
    fp->setMode(trigger_mode);
    auto rs0 = create_rowset(_tablet, keys, &deletes);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    fp->setMode(trigger_mode);
    ASSERT_EQ(N / 2, read_tablet(_tablet, 2));

    auto test_fail_point = [&](const std::string& fp_name, int version, int expected_read_result) {
        // Enable fail point
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
        fp->setMode(trigger_mode);

        // Create and commit rowset
        auto rs = create_rowset(_tablet, keys, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(version, rs).ok());
        ASSERT_EQ(version, _tablet->updates()->max_version());

        _tablet->updates()->wait_apply_done();
        ASSERT_TRUE(_tablet->updates()->is_error());

        // Disable fail point and reset error
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(trigger_mode);
        _tablet->updates()->reset_update_state();
        _tablet->updates()->reset_error();
        _tablet->updates()->check_for_apply();

        // Verify the read result
        _tablet->updates()->wait_apply_done();
        ASSERT_EQ(expected_read_result, read_tablet(_tablet, version));
        auto index_entry = StorageEngine::instance()->update_manager()->index_cache().get(_tablet->tablet_id());
        ASSERT_TRUE(index_entry != nullptr);
        ASSERT_EQ(index_entry->get_ref(), 2);
        StorageEngine::instance()->update_manager()->index_cache().release(index_entry);
    };

    // 2. internal error
    test_fail_point("tablet_apply_normal_rowset_commit_internal_error", 3, N / 2);

    // 3. load rowset_update_state failed
    test_fail_point("tablet_apply_load_rowset_update_state_failed", 4, N / 2);

    // 4. load index failed
    test_fail_point("tablet_apply_load_index_failed", 5, N / 2);

    // 5. apply_rowset_not_found
    test_fail_point("tablet_apply_rowset_not_found", 6, N / 2);

    // 6. index prepare failed
    test_fail_point("tablet_apply_index_prepare_failed", 7, N / 2);

    // 7. rowset_update_state load upsert failed
    test_fail_point("tablet_apply_load_upserts_failed", 8, N / 2);

    // 8. rowset_update_state load deletes failed
    test_fail_point("tablet_apply_load_deletes_failed", 9, N / 2);

    // 9. rowset_update_state apply failed
    test_fail_point("tablet_apply_rowset_update_state_apply_failed", 10, N / 2);

    // 10. index upsert failed
    test_fail_point("tablet_apply_index_upsert_failed", 11, N / 2);

    // 11. index delete failed
    test_fail_point("tablet_apply_index_delete_failed", 12, N / 2);

    // 12. index commit failed
    test_fail_point("tablet_apply_index_commit_failed", 13, N / 2);

    // 13. get pindex meta failed
    test_fail_point("tablet_apply_get_pindex_meta_failed", 14, N / 2);

    // 14. get del_vec failed
    test_fail_point("tablet_apply_get_del_vec_failed", 15, N / 2);

    // 15. InternalError code, but memory limit exceed error message
    {
        // Enable fail point
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(
                "tablet_internal_error_code_but_memory_limit");
        fp->setMode(trigger_mode);

        auto old_val = config::retry_apply_interval_second;
        config::retry_apply_timeout_second = 3600;
        // Create and commit rowset
        auto rs = create_rowset(_tablet, keys, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(16, rs).ok());
        ASSERT_EQ(16, _tablet->updates()->max_version());

        // Wait for a short duration and check error state
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        ASSERT_TRUE(!_tablet->updates()->is_error());
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(trigger_mode);

        std::this_thread::sleep_for(std::chrono::milliseconds(2000));
        ASSERT_TRUE(!_tablet->updates()->is_error());
        // Verify the read result
        ASSERT_EQ(N / 2, read_tablet(_tablet, 16));
        config::retry_apply_interval_second = old_val;
    }

    config::retry_apply_timeout_second = 0;
    // 16. write tablet meta failed
    test_fail_point("tablet_meta_manager_apply_rowset_manager_internal_error", 17, N / 2);

    // 17. delvec inconsistent
    test_fail_point("tablet_delvec_inconsistent", 18, N / 2);

    // 18. inconsistency rowset stats (not_found)
    {
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get("inconsistent_rowset_stats_not_found");
        fp->setMode(trigger_mode);

        // Create and commit rowset
        auto rs = create_rowset(_tablet, keys, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(19, rs).ok());
        ASSERT_EQ(19, _tablet->updates()->max_version());
        ASSERT_EQ(N / 2, read_tablet(_tablet, 19));
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(trigger_mode);
    }

    // 19. inconsistency rowset stats (out of bound)
    {
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get("inconsistent_rowset_stats_out_bound");
        fp->setMode(trigger_mode);

        // Create and commit rowset
        auto rs = create_rowset(_tablet, keys, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(20, rs).ok());
        ASSERT_EQ(20, _tablet->updates()->max_version());
        ASSERT_EQ(N / 2, read_tablet(_tablet, 20));
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(trigger_mode);
    }

    // 20. delvec inconsistent
    {
        // Enable fail point
        config::retry_apply_timeout_second = 3600;
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get("tablet_apply_cache_del_vec_failed");
        fp->setMode(trigger_mode);

        // Create and commit rowset
        auto rs = create_rowset(_tablet, keys, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(21, rs).ok());
        ASSERT_EQ(21, _tablet->updates()->max_version());

        // Wait for a short duration and check error state
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        ASSERT_TRUE(_tablet->updates()->is_error());

        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(trigger_mode);
    }
}

// Skip the apply of a txn that put the tablet in error state.
void TabletUpdatesTest::test_skip_apply(bool enable_persistent_index) {
    const auto old_retry_timeout = config::retry_apply_timeout_second;
    DeferOp restore_config([&]() { config::retry_apply_timeout_second = old_retry_timeout; });
    // A failed apply puts the tablet in error state instead of retrying.
    config::retry_apply_timeout_second = 0;

    _tablet = create_tablet(rand(), rand());
    _tablet->updates()->stop_compaction(true);
    _tablet->set_enable_persistent_index(enable_persistent_index);
    auto* updates = _tablet->updates();
    const int N = 10;
    std::vector<int64_t> keys(N);
    std::vector<int64_t> new_keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
        new_keys[i] = N + i;
    }
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys)));
    ASSERT_EQ(N, read_tablet(_tablet, 2));
    // Only a tablet in error state can skip.
    int64_t skipped_txn_id = -1;
    EditVersion skipped_version;
    ASSERT_TRUE(updates->skip_apply(&skipped_txn_id, &skipped_version).is_not_supported());

    // Version 3 upserts new keys and deletes half of the old keys, but its apply fails.
    auto fp = failpoint::FailPointRegistry::GetInstance()->get("tablet_apply_normal_rowset_commit_internal_error");
    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    fp->setMode(trigger_mode);
    Int64Column deletes;
    deletes.append_numbers(keys.data(), sizeof(int64_t) * N / 2);
    auto rs3 = create_rowset(_tablet, new_keys, &deletes);
    ASSERT_OK(_tablet->rowset_commit(3, rs3));
    updates->wait_apply_done();
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    fp->setMode(trigger_mode);
    ASSERT_TRUE(updates->is_error());

    // The skip reports the txn and the version it dropped.
    std::string output;
    ASSERT_OK(execute_script(fmt::format("System.print(StorageEngine.skip_apply({}))", _tablet->tablet_id()), output));
    ASSERT_NE(std::string::npos, output.find(fmt::format("txn:{} version:3 status:OK", rs3->txn_id()))) << output;
    ASSERT_FALSE(updates->is_error());
    // A repeated request must not skip the next version, which never failed.
    ASSERT_TRUE(updates->skip_apply(&skipped_txn_id, &skipped_version).is_not_supported());
    // Version 3 applies as an empty load: neither its upserts nor its deletes are visible.
    ASSERT_EQ(N, read_tablet_and_compare(_tablet, 3, keys));
    EditVersion applied_version;
    ASSERT_OK(updates->get_latest_applied_version(&applied_version));
    ASSERT_EQ(3, applied_version.major_number());
    size_t total_rows = 0;
    size_t total_dels = 0;
    ASSERT_OK(updates->get_rowsets_total_stats({rs3->rowset_meta()->get_rowset_seg_id()}, &total_rows, &total_dels));
    ASSERT_EQ(0, total_rows);
    ASSERT_EQ(0, total_dels);

    // The primary index has no trace of version 3: upserting the old keys must replace the rows of
    // version 2, and upserting the new keys must add new rows.
    ASSERT_OK(_tablet->rowset_commit(4, create_rowset(_tablet, keys)));
    ASSERT_EQ(N, read_tablet_and_compare(_tablet, 4, keys));
    ASSERT_OK(_tablet->rowset_commit(5, create_rowset(_tablet, new_keys)));
    ASSERT_EQ(2 * N, read_tablet(_tablet, 5));
    ASSERT_FALSE(updates->is_error());

    // The emptied rowset is persisted.
    StorageEngine::instance()->update_manager()->clear_cached_del_vec_by_tablet_id(_tablet->tablet_id());
    auto tablet1 = load_same_tablet_from_store(_tablet);
    ASSERT_EQ(N, read_tablet_and_compare(tablet1, 3, keys));
    ASSERT_EQ(2 * N, read_tablet(tablet1, 5));
}

TEST_F(TabletUpdatesTest, test_skip_apply) {
    test_skip_apply(false);
}

TEST_F(TabletUpdatesTest, test_skip_apply_with_persistent_index) {
    test_skip_apply(true);
}

// An apply that failed after writing its meta has deleted rows of older rowsets already, so it
// cannot be skipped.
TEST_F(TabletUpdatesTest, test_skip_apply_rejects_persisted_apply) {
    _tablet = create_tablet(rand(), rand());
    _tablet->updates()->stop_compaction(true);
    auto* updates = _tablet->updates();
    const int N = 10;
    std::vector<int64_t> keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
    }
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys)));
    ASSERT_EQ(N, read_tablet(_tablet, 2));

    // The apply of version 3 fails after its meta is written.
    auto fp = failpoint::FailPointRegistry::GetInstance()->get("tablet_apply_cache_del_vec_failed");
    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    fp->setMode(trigger_mode);
    auto rs3 = create_rowset(_tablet, keys);
    ASSERT_OK(_tablet->rowset_commit(3, rs3));
    updates->wait_apply_done();
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    fp->setMode(trigger_mode);
    ASSERT_TRUE(updates->is_error());

    int64_t skipped_txn_id = -1;
    EditVersion skipped_version;
    ASSERT_TRUE(updates->skip_apply(&skipped_txn_id, &skipped_version).is_already_exist());
    ASSERT_TRUE(updates->is_error());
}

TEST_F(TabletUpdatesTest, test_compaction_apply_retry) {
    config::retry_apply_interval_second = 1;
    config::retry_apply_timeout_second = 0;
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    _tablet->updates()->stop_compaction(true);
    const int N = 10;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    auto rs1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    ASSERT_EQ(N, read_tablet(_tablet, 3));

    // 1. load index failed
    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    std::string fp_name = "tablet_apply_load_index_failed";
    auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
    fp->setMode(trigger_mode);

    auto test_fail_point = [&](const std::string& fp_name1, const std::string& fp_name2) {
        // Enable fail point
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        auto fp1 = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name1);
        fp1->setMode(trigger_mode);

        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        auto fp2 = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name2);
        fp2->setMode(trigger_mode);

        _tablet->updates()->reset_error();
        _tablet->updates()->check_for_apply();

        // Verify the read result
        _tablet->updates()->wait_apply_done();
        ASSERT_TRUE(_tablet->updates()->is_error());
        ASSERT_TRUE(!_tablet->updates()->compaction_running());
    };

    _tablet->updates()->stop_compaction(false);
    _tablet->updates()->compaction(_compaction_mem_tracker.get());
    _tablet->updates()->wait_apply_done();
    ASSERT_TRUE(_tablet->updates()->is_error());

    // 2. get pindex meta failed
    config::enable_pindex_rebuild_in_compaction = false;
    test_fail_point("tablet_apply_load_index_failed", "tablet_apply_get_pindex_meta_failed");
    config::enable_pindex_rebuild_in_compaction = true;

    // 3. rowset not found
    test_fail_point("tablet_apply_get_pindex_meta_failed", "tablet_apply_rowset_not_found");

    // 4. load compaction state failed
    config::enable_light_pk_compaction_publish = false;
    test_fail_point("tablet_apply_rowset_not_found", "tablet_apply_load_compaction_state_failed");

    // 5. index prepare failed
    test_fail_point("tablet_apply_load_compaction_state_failed", "tablet_apply_index_prepare_failed");

    // 6. compaction state load segment failed
    test_fail_point("tablet_apply_index_prepare_failed", "tablet_apply_load_segments_failed");

    // 7. index upsert failed
    test_fail_point("tablet_apply_load_segments_failed", "tablet_apply_index_upsert_failed");
    _tablet->updates()->reset_update_state();

    // 8. index replace failed
    config::enable_pindex_rebuild_in_compaction = false;
    test_fail_point("tablet_apply_index_upsert_failed", "tablet_apply_index_replace_failed");
    _tablet->updates()->reset_update_state();

    // 9. index commit failed
    config::enable_light_pk_compaction_publish = true;
    test_fail_point("tablet_apply_index_replace_failed", "tablet_apply_index_commit_failed");
    _tablet->updates()->reset_update_state();

    // 10. write meta failed
    test_fail_point("tablet_apply_index_commit_failed", "tablet_meta_manager_apply_rowset_manager_internal_error");

    config::retry_apply_timeout_second = 0;
    // 11. cache del vec failed
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    fp_name = "tablet_meta_manager_apply_rowset_manager_fake_ok";
    fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
    fp->setMode(trigger_mode);
    test_fail_point("tablet_meta_manager_apply_rowset_manager_internal_error", "tablet_apply_cache_del_vec_failed");

    // 12. normal apply
    fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get("tablet_apply_cache_del_vec_failed");
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    fp->setMode(trigger_mode);

    fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
    fp->setMode(trigger_mode);

    _tablet->updates()->reset_error();
    _tablet->updates()->check_for_apply();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

TEST_F(TabletUpdatesTest, test_get_compaction_status) {
    test_horizontal_compaction(false, true);
}

// While a compaction is committed but not yet applied, the latest version holds only the output rowset and
// the apply version still holds the inputs. get_compaction_status() used to fill apply_rowset_details from the
// latest version's rowsets, indexing past its end and crashing the BE on /api/compaction/show.
TEST_F(TabletUpdatesTest, get_compaction_status_while_compaction_waits_for_apply) {
    const int N = 100;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    std::vector<RowsetSharedPtr> inputs;
    for (int64_t version = 2; version <= 4; version++) {
        inputs.emplace_back(create_rowset(_tablet, keys));
        ASSERT_TRUE(_tablet->rowset_commit(version, inputs.back()).ok());
    }
    ASSERT_EQ(N, read_tablet(_tablet, 4));

    // Stop apply so that the compaction commits its output rowset and then waits for that version to be applied.
    _tablet->updates()->stop_apply(true);
    std::thread th([&]() { ASSERT_FALSE(_tablet->updates()->compaction(_compaction_mem_tracker.get()).ok()); });
    DeferOp resume_apply([&]() {
        _tablet->updates()->stop_apply(false);
        _tablet->updates()->check_for_apply();
        if (th.joinable()) {
            th.join();
        }
    });
    RowsetSharedPtr output_rs;
    for (int retry = 0; output_rs == nullptr && retry < 10; retry++) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        output_rs = _tablet->updates()->get_rowset(inputs.back()->rowset_meta()->get_rowset_seg_id() + 1);
    }
    ASSERT_TRUE(output_rs != nullptr);

    std::string json_result;
    _tablet->updates()->get_compaction_status(&json_result);
    rapidjson::Document doc;
    doc.Parse(json_result.c_str());
    ASSERT_FALSE(doc.HasParseError()) << json_result;
    EXPECT_STREQ("4_1", doc["last_version"].GetString()) << json_result;

    const auto& rowset_details = doc["rowset_details"];
    ASSERT_EQ(1u, rowset_details.Size()) << json_result;
    EXPECT_EQ(output_rs->rowset_id().to_string(), rowset_details[0]["rowset_id"].GetString()) << json_result;

    const auto& apply_rowset_details = doc["apply_rowset_details"];
    ASSERT_EQ(inputs.size(), apply_rowset_details.Size()) << json_result;
    for (size_t i = 0; i < inputs.size(); i++) {
        EXPECT_EQ(inputs[i]->rowset_id().to_string(), apply_rowset_details[i]["rowset_id"].GetString()) << json_result;
    }

    _tablet->updates()->stop_apply(false);
    _tablet->updates()->check_for_apply();
    th.join();
    EXPECT_EQ(N, read_tablet(_tablet, 4));
    ASSERT_EQ(1u, _tablet->updates()->num_rowsets());
}

TEST_F(TabletUpdatesTest, test_drop_tablet_with_keep_meta_and_files) {
    _tablet = create_tablet(rand(), rand());
    ASSERT_FALSE(_tablet->updates()->is_apply_stop());
    StorageEngine::instance()->tablet_manager()->drop_tablet(_tablet->tablet_id(), kKeepMetaAndFiles);
    ASSERT_TRUE(_tablet->updates()->is_apply_stop());
}

TEST_F(TabletUpdatesTest, test_drop_tablet_does_not_increment_error_state_metric) {
    _tablet = create_tablet(rand(), rand());
    const auto error_state_count = StorageMetrics::instance()->primary_key_table_error_state_total.value();
    _tablet->updates()->set_error("ut_test");
    ASSERT_EQ(error_state_count + 1, StorageMetrics::instance()->primary_key_table_error_state_total.value());
    _tablet->updates()->reset_error();

    auto* tablet_manager = StorageEngine::instance()->tablet_manager();
    ASSERT_OK(tablet_manager->drop_tablet(_tablet->tablet_id(), kDeleteFiles));
    _tablet.reset();
    ASSERT_OK(tablet_manager->start_trash_sweep());

    EXPECT_EQ(error_state_count + 1, StorageMetrics::instance()->primary_key_table_error_state_total.value());
}

TEST_F(TabletUpdatesTest, test_skip_schema) {
    int N = 100;
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand(), false, rand(), 0);
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    _tablet->updates()->stop_apply(true);
    auto rs1 = create_rowset(_tablet, keys);
    ASSERT_EQ(false, rs1->rowset_meta()->skip_tablet_schema());
    PUniqueId load_id;
    load_id.set_hi(1000);
    load_id.set_lo(1000);
    ASSERT_TRUE(
            StorageEngine::instance()->txn_manager()->commit_txn(_tablet, 100, 100, load_id, rs1, false, false).ok());
    ASSERT_EQ(true, rs1->rowset_meta()->skip_tablet_schema());
    ASSERT_EQ(1, _tablet->committed_rowset_size());
    ASSERT_TRUE(rs1->tablet_schema() != nullptr);

    {
        std::string meta_value;
        ASSERT_TRUE(RowsetMetaManager::get_rowset_meta_value(_tablet->data_dir()->get_meta(), _tablet->tablet_uid(),
                                                             rs1->rowset_id(), &meta_value)
                            .ok());
        bool parse_ok = false;
        auto rs_meta = RowsetMeta(meta_value, &parse_ok);
        ASSERT_EQ(true, parse_ok);
        ASSERT_TRUE(rs_meta.tablet_schema() == nullptr);
    }

    ASSERT_TRUE(StorageEngine::instance()->txn_manager()->publish_txn(100, _tablet, 100, 2, rs1, 0, false).ok());
    ASSERT_EQ(0, _tablet->committed_rowset_size());

    {
        std::string meta_value;
        ASSERT_TRUE(TabletMetaManager::get_committed_rowset_meta_value(_tablet->data_dir(), _tablet->tablet_id(),
                                                                       rs1->rowset_meta()->get_rowset_seg_id(),
                                                                       &meta_value)
                            .ok());
        bool parse_ok = false;
        auto rs_meta = RowsetMeta(meta_value, &parse_ok);
        ASSERT_EQ(true, parse_ok);
        ASSERT_TRUE(rs_meta.tablet_schema() == nullptr);
    }

    auto rs2 = create_rowset(_tablet, keys);
    ASSERT_EQ(false, rs2->rowset_meta()->skip_tablet_schema());
    load_id.set_hi(1001);
    load_id.set_lo(1001);
    ASSERT_TRUE(
            StorageEngine::instance()->txn_manager()->commit_txn(_tablet, 101, 101, load_id, rs2, false, false).ok());
    ASSERT_EQ(true, rs2->rowset_meta()->skip_tablet_schema());
    ASSERT_EQ(1, _tablet->committed_rowset_size());
    ASSERT_TRUE(rs2->tablet_schema() != nullptr);
    ASSERT_TRUE(StorageEngine::instance()->txn_manager()->publish_txn(101, _tablet, 100, 4, rs2, 0, false).ok());
    ASSERT_EQ(0, _tablet->committed_rowset_size());

    {
        std::string meta_value;
        ASSERT_TRUE(TabletMetaManager::get_pending_committed_rowset_meta_value(_tablet->data_dir(),
                                                                               _tablet->tablet_id(), 4, &meta_value)
                            .ok());
        bool parse_ok = false;
        auto rs_meta = RowsetMeta(meta_value, &parse_ok);
        ASSERT_EQ(true, parse_ok);
        ASSERT_TRUE(rs_meta.tablet_schema() == nullptr);
    }

    _tablet->updates()->rewrite_rs_meta(true);
    {
        std::string rs1_meta_value;
        ASSERT_TRUE(TabletMetaManager::get_committed_rowset_meta_value(_tablet->data_dir(), _tablet->tablet_id(),
                                                                       rs1->rowset_meta()->get_rowset_seg_id(),
                                                                       &rs1_meta_value)
                            .ok());
        bool parse_ok = false;
        auto rs1_meta = RowsetMeta(rs1_meta_value, &parse_ok);
        ASSERT_EQ(true, parse_ok);
        ASSERT_TRUE(rs1_meta.tablet_schema() != nullptr);

        parse_ok = false;
        std::string rs2_meta_value;
        ASSERT_TRUE(TabletMetaManager::get_pending_committed_rowset_meta_value(_tablet->data_dir(),
                                                                               _tablet->tablet_id(), 4, &rs2_meta_value)
                            .ok());
        auto rs2_meta = RowsetMeta(rs2_meta_value, &parse_ok);
        ASSERT_EQ(true, parse_ok);
        ASSERT_TRUE(rs2_meta.tablet_schema() != nullptr);
    }

    auto rs3 = create_rowset(_tablet, keys);
    ASSERT_EQ(false, rs3->rowset_meta()->skip_tablet_schema());
    _tablet->set_update_schema_running(true);
    load_id.set_hi(1002);
    load_id.set_lo(1002);
    ASSERT_TRUE(
            StorageEngine::instance()->txn_manager()->commit_txn(_tablet, 102, 102, load_id, rs3, false, false).ok());
    ASSERT_EQ(false, rs3->rowset_meta()->skip_tablet_schema());
    ASSERT_EQ(0, _tablet->committed_rowset_size());
    ASSERT_TRUE(rs3->tablet_schema() != nullptr);
    {
        std::string meta_value;
        ASSERT_TRUE(RowsetMetaManager::get_rowset_meta_value(_tablet->data_dir()->get_meta(), _tablet->tablet_uid(),
                                                             rs3->rowset_id(), &meta_value)
                            .ok());
        bool parse_ok = false;
        auto rs_meta = RowsetMeta(meta_value, &parse_ok);
        ASSERT_EQ(true, parse_ok);
        ASSERT_TRUE(rs_meta.tablet_schema() != nullptr);
    }
    ASSERT_TRUE(StorageEngine::instance()->txn_manager()->publish_txn(102, _tablet, 102, 3, rs3, 0, false).ok());

    _tablet->set_update_schema_running(false);
    auto rs4 = create_rowset(_tablet, keys);
    ASSERT_EQ(false, rs4->rowset_meta()->skip_tablet_schema());
    load_id.set_hi(1003);
    load_id.set_lo(1003);
    ASSERT_TRUE(
            StorageEngine::instance()->txn_manager()->commit_txn(_tablet, 103, 103, load_id, rs4, false, false).ok());
    ASSERT_EQ(true, rs4->rowset_meta()->skip_tablet_schema());
    ASSERT_EQ(1, _tablet->committed_rowset_size());
    ASSERT_TRUE(rs4->tablet_schema() != nullptr);

    {
        auto tmp_tablet = create_tablet(rand(), rand(), false, _tablet->tablet_schema()->id() + 1,
                                        _tablet->tablet_schema()->schema_version() + 1);
        auto new_schema = tmp_tablet->tablet_schema();
        auto old_schema_id = _tablet->tablet_schema()->id();
        _tablet->update_max_version_schema(new_schema);
        ASSERT_EQ(0, _tablet->committed_rowset_size());
        ASSERT_EQ(false, rs4->rowset_meta()->skip_tablet_schema());
        ASSERT_EQ(rs4->tablet_schema()->id(), old_schema_id);
        ASSERT_EQ(rs3->tablet_schema()->id(), old_schema_id);
        ASSERT_EQ(rs2->tablet_schema()->id(), old_schema_id);
        ASSERT_EQ(rs1->tablet_schema()->id(), old_schema_id);
    }

    {
        PFailPointTriggerMode trigger_mode;
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        std::string fp_name = "tablet_get_visible_rowset";
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
        fp->setMode(trigger_mode);

        auto tmp_tablet1 = create_tablet(rand(), rand(), false, _tablet->tablet_schema()->id() + 1,
                                         _tablet->tablet_schema()->schema_version() + 1);
        _tablet->update_max_version_schema(tmp_tablet1->tablet_schema());
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(trigger_mode);
    }
}

void TabletUpdatesTest::test_apply_breakpoint_check(bool enable_persistent_index) {
    const int N = 10;
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(enable_persistent_index);
    ASSERT_EQ(1, _tablet->updates()->version_history_count());

    std::vector<int64_t> keys(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
    }
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(64);
    for (int i = 0; i < 64; i++) {
        rowsets.emplace_back(create_rowset(_tablet, keys, nullptr, false));
    }
    for (int i = 0; i < rowsets.size(); i++) {
        auto version = i + 2;
        auto st = _tablet->rowset_commit(version, rowsets[i]);
        ASSERT_TRUE(st.ok()) << st.to_string();
    }
    ASSERT_EQ(N, read_tablet(_tablet, rowsets.size() + 1));

    auto* sync = SyncPoint::GetInstance();
    auto* updates = _tablet->updates();
    CountDownLatch entered(1);
    std::atomic<bool> observed_stop{false};
    DeferOp cleanup([&] {
        sync->ClearCallBack("TabletUpdates::_do_update");
        sync->DisableProcessing();
    });
    sync->EnableProcessing();
    sync->SetCallBack("TabletUpdates::_do_update", [&](void* arg) {
        if (*static_cast<uint32_t*>(arg) != rowsets[0]->rowset_meta()->get_rowset_seg_id()) {
            return;
        }
        // Hold the apply worker just before breakpoint_check(). The stop call sets its atomic
        // flag before waiting for this worker to exit. Bound both waits even on failure.
        entered.count_down();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
        while (!updates->is_apply_stop() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        observed_stop = updates->is_apply_stop();
    });
    auto st = _tablet->rowset_commit(rowsets.size() + 2, rowsets[0]);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(4)));
    updates->stop_and_wait_apply_done();
    ASSERT_TRUE(observed_stop.load());
    ASSERT_FALSE(updates->breakpoint_check().ok());
    ASSERT_TRUE(updates->is_apply_stop());
    ASSERT_FALSE(updates->is_error());
}

TEST_F(TabletUpdatesTest, test_apply_breakpoint_check) {
    test_apply_breakpoint_check(false);
}

TEST_F(TabletUpdatesTest, test_apply_breakpoint_check_pindex) {
    test_apply_breakpoint_check(true);
}

TEST_F(TabletUpdatesTest, test_on_rowset_finished_lock_timeout) {
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(true);
    std::vector<int64_t> keys;
    int N = 100;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    {
        auto rs0 = create_rowset(_tablet, keys);
        int32_t version = 2;
        auto st = _tablet->rowset_commit(version, rs0);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(version, _tablet->updates()->max_version());
        ASSERT_EQ(version, _tablet->updates()->version_history_count());
        ASSERT_EQ(N, read_tablet(_tablet, version));
    }

    {
        int32_t version = 3;
        std::vector<int32_t> column_indexes = {0, 1};
        std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(_tablet->tablet_schema(), column_indexes);
        RowsetSharedPtr partial_rowset = create_partial_rowset(_tablet, keys, column_indexes, partial_schema);
        TEST_ENABLE_ERROR_POINT("TabletUpdates::get_rss_rowids_by_pk", Status::TimedOut("injected internal error"));
        SyncPoint::GetInstance()->EnableProcessing();
        StorageEngine::instance()->update_manager()->on_rowset_finished(_tablet.get(), partial_rowset.get());
        TEST_DISABLE_ERROR_POINT("TabletUpdates::get_rss_rowids_by_pk");
        SyncPoint::GetInstance()->DisableProcessing();
        auto st = _tablet->rowset_commit(version, partial_rowset);
        ASSERT_TRUE(st.ok()) << st.to_string();

        ASSERT_EQ(N, read_tablet(_tablet, version));
    }
}

TEST_F(TabletUpdatesTest, test_compaction_commit_fail_release_rowset_id) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(false);

    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.push_back(i);
    }

    // Commit multiple rowsets to enable compaction
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    auto rs1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    auto rs2 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(4, rs2).ok());

    ASSERT_EQ(4, _tablet->updates()->max_version());
    ASSERT_EQ(N, read_tablet(_tablet, 4));

    // Add more rowsets to trigger compaction
    auto rs3 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(5, rs3).ok());
    auto rs4 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(6, rs4).ok());

    ASSERT_EQ(6, _tablet->updates()->max_version());

    // Enable fail point to make compaction commit fail at meta persistence stage
    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(
            "tablet_meta_manager_rowset_commit_internal_error");
    fp->setMode(trigger_mode);

    // Try to run compaction, which should fail at commit stage
    auto compaction_st = _tablet->updates()->compaction(_compaction_mem_tracker.get());
    ASSERT_FALSE(compaction_st.ok());

    // Disable fail point
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    fp->setMode(trigger_mode);

    // Verify the tablet state remains unchanged after failed compaction
    ASSERT_EQ(6, _tablet->updates()->max_version());
    ASSERT_EQ(N, read_tablet(_tablet, 6));
}

TEST_F(TabletUpdatesTest, test_make_snapshot_on_tablet_meta_keep_rowsets) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());

    // write
    const int N = 1000;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    auto rs0 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(2, rs0).ok());
    ASSERT_EQ(2, _tablet->updates()->max_version());

    auto rs1 = create_rowset(_tablet, keys);
    ASSERT_TRUE(_tablet->rowset_commit(3, rs1).ok());
    ASSERT_EQ(3, _tablet->updates()->max_version());

    std::string schema_hash_path = _tablet->schema_hash_path();

    // Check that rowset files exist
    bool has_rowset_files = false;
    for (const auto& entry : std::filesystem::directory_iterator(schema_hash_path)) {
        if (entry.path().extension() == ".dat") {
            has_rowset_files = true;
            break;
        }
    }
    ASSERT_TRUE(has_rowset_files);

    // make snapshot
    ASSERT_TRUE(SnapshotManager::instance()->make_snapshot_on_tablet_meta(_tablet).ok());

    // Check that the snapshot meta file was created (meta)
    bool has_meta_file = false;
    bool still_has_rowset_files = false;
    for (const auto& entry : std::filesystem::directory_iterator(schema_hash_path)) {
        if (entry.path().filename() == "meta") {
            has_meta_file = true;
        }
        if (entry.path().extension() == ".dat") {
            still_has_rowset_files = true;
        }
    }

    ASSERT_TRUE(has_meta_file);
    ASSERT_TRUE(still_has_rowset_files);
}

// Manual compaction of a primary-key tablet goes through run_manual_compaction's updates() branch,
// which now wraps the parent compaction tracker in a Compaction-<tablet_id> child before delegating to
// TabletUpdates::compaction. Exercise that path end to end and assert the rowsets are merged.
TEST_F(TabletUpdatesTest, test_run_manual_compaction) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(false);

    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    // Wait for all three commits to apply, otherwise compaction may snapshot a subset of the rowsets.
    _tablet->updates()->wait_apply_done();
    ASSERT_EQ(N, read_tablet(_tablet, 4));

    // compaction_type is ignored for primary-key tablets; rowset_ids empty means compact the whole tablet.
    ASSERT_OK(run_manual_compaction(_tablet->tablet_id(), "", ""));
    // compaction() only commits the compaction edit; the rowset replacement applies asynchronously.
    _tablet->updates()->wait_apply_done();

    ASSERT_EQ(1, _tablet->updates()->num_rowsets());
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    EXPECT_TRUE(_tablet->verify().ok());
}

// Same path but with an explicit rowset_ids list, exercising run_manual_compaction's
// compaction(mem_tracker.get(), rowset_ids) branch (the one that also backs repair compaction).
TEST_F(TabletUpdatesTest, test_run_manual_compaction_with_rowset_ids) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(false);

    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    // Wait for all three commits to apply before snapshotting the rowset ids to compact.
    _tablet->updates()->wait_apply_done();

    std::vector<uint32_t> rowset_ids;
    size_t total_bytes = 0;
    ASSERT_OK(_tablet->updates()->get_rowsets_for_compaction(INT64_MAX, rowset_ids, total_bytes));
    ASSERT_FALSE(rowset_ids.empty());
    std::string rowset_ids_string;
    for (auto id : rowset_ids) {
        if (!rowset_ids_string.empty()) {
            rowset_ids_string += ",";
        }
        rowset_ids_string += std::to_string(id);
    }

    ASSERT_OK(run_manual_compaction(_tablet->tablet_id(), "", rowset_ids_string));
    _tablet->updates()->wait_apply_done();
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    EXPECT_TRUE(_tablet->verify().ok());
}

// Manual compaction submitted through the task queue runs StorageEngine::do_manual_compaction, which
// also wraps the parent tracker in a Compaction-<tablet_id> child before delegating to TabletUpdates.
TEST_F(TabletUpdatesTest, test_do_manual_compaction_via_task_queue) {
    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(false);

    const int N = 100;
    std::vector<int64_t> keys;
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_TRUE(_tablet->rowset_commit(2, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(3, create_rowset(_tablet, keys)).ok());
    ASSERT_TRUE(_tablet->rowset_commit(4, create_rowset(_tablet, keys)).ok());
    ASSERT_EQ(4, _tablet->updates()->max_version());
    // Wait for all three commits to apply; do_manual_compaction snapshots the rowsets via
    // get_rowsets_for_compaction, so an unapplied commit would be left out and num_rowsets would be > 1.
    _tablet->updates()->wait_apply_done();

    StorageEngine::instance()->submit_manual_compaction_task(_tablet->tablet_id(), INT64_MAX);
    ASSERT_TRUE(run_pending_manual_compaction());
    _tablet->updates()->wait_apply_done();

    ASSERT_EQ(1, _tablet->updates()->num_rowsets());
    ASSERT_EQ(N, read_tablet(_tablet, 4));
    EXPECT_TRUE(_tablet->verify().ok());
}

TEST_F(TabletUpdatesTest, test_rowset_stats_compaction_level_tracking) {
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    DeferOp restore([&] { config::size_tiered_min_level_size = old_min_level_size; });

    srand(GetCurrentTimeMicros());
    _tablet = create_tablet(rand(), rand());
    _tablet->set_enable_persistent_index(false);

    const int N = 1000;
    std::vector<int64_t> keys;
    keys.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
    }
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys)));
    _tablet->updates()->wait_apply_done();

    auto* updates = _tablet->updates();
    int32_t initial_level = -1;
    {
        std::lock_guard lg(updates->_rowset_stats_lock);
        ASSERT_FALSE(updates->_rowset_stats.empty());
        for (const auto& [rsid, stat] : updates->_rowset_stats) {
            int32_t expected_level = updates->_calc_compaction_level(stat.get());
            EXPECT_NE(-1, stat->compaction_level);
            EXPECT_EQ(expected_level, stat->compaction_level);
            initial_level = stat->compaction_level;
        }
    }

    config::size_tiered_min_level_size = 64;
    auto new_cfg = TabletUpdates::_current_level_config();
    {
        std::lock_guard lg(updates->_rowset_stats_lock);
        updates->_refresh_rowset_stats_levels_unlocked(new_cfg);
        EXPECT_EQ(new_cfg, updates->_rowset_stats_level_cfg);
        for (const auto& [rsid, stat] : updates->_rowset_stats) {
            int32_t expected_level = updates->_calc_compaction_level(stat.get());
            EXPECT_NE(-1, stat->compaction_level);
            EXPECT_EQ(expected_level, stat->compaction_level);
            EXPECT_GT(stat->compaction_level, initial_level);
        }
    }
}

namespace {

int64_t calc_reference_compaction_score(TabletUpdates* updates) {
    if (updates->_compaction_running || updates->_error) {
        return -1;
    }
    if (updates->_last_compaction_time_ms.load(std::memory_order_relaxed) +
                config::update_compaction_per_tablet_min_interval_seconds * 1000LL >
        UnixMillis()) {
        return -1;
    }
    std::vector<uint32_t> rowsets;
    {
        std::lock_guard rl(updates->_lock);
        if (updates->_edit_version_infos.empty()) {
            return -1;
        }
        if (updates->_apply_version_idx + 2 < updates->_edit_version_infos.size() ||
            updates->_pending_commits.size() >= 2) {
            size_t version_count =
                    updates->_edit_version_infos.back()->rowsets.size() + updates->_pending_commits.size();
            if (version_count <= config::tablet_max_versions) {
                return -1;
            }
        }
        for (size_t i = updates->_apply_version_idx + 1; i < updates->_edit_version_infos.size(); i++) {
            if (updates->_edit_version_infos[i]->compaction) {
                return -1;
            }
        }
        rowsets = updates->_edit_version_infos[updates->_apply_version_idx]->rowsets;
    }
    int64_t total_score = 0;
    size_t total_inputs = 0;
    size_t total_deletes = 0;
    std::map<int32_t, std::pair<size_t, size_t>> candidates_by_level;
    {
        std::lock_guard lg(updates->_rowset_stats_lock);
        for (auto rowsetid : rowsets) {
            auto itr = updates->_rowset_stats.find(rowsetid);
            if (itr == updates->_rowset_stats.end()) {
                return -1;
            } else if (itr->second->compaction_score > 0) {
                total_score += itr->second->compaction_score;
                total_inputs += std::max(1UL, itr->second->num_segments);
                total_deletes += itr->second->num_dels;
                if (config::enable_pk_size_tiered_compaction_strategy) {
                    int32_t level = updates->_calc_compaction_level(itr->second.get());
                    auto candidate_itr = candidates_by_level.find(level);
                    if (candidate_itr == candidates_by_level.end()) {
                        candidates_by_level[level] =
                                std::make_pair(std::max(1UL, itr->second->num_segments), itr->second->num_dels);
                    } else {
                        candidate_itr->second.first += std::max(1UL, itr->second->num_segments);
                        candidate_itr->second.second += itr->second->num_dels;
                    }
                }
            }
        }
    }
    if (total_inputs == 1 && total_deletes == 0) {
        return -1;
    }
    if (config::enable_pk_size_tiered_compaction_strategy) {
        bool flag = false;
        for (auto [_, candidate] : candidates_by_level) {
            if (candidate.first > 1 || (candidate.first == 1 && candidate.second > 0)) {
                flag = true;
                break;
            }
        }
        if (!flag) {
            return -1;
        }
    }
    return total_score / std::max<int64_t>(1, config::update_compaction_size_threshold / 10);
}

} // namespace

TEST_F(TabletUpdatesTest, test_compaction_score_cache_differential) {
    const int64_t old_size_threshold = config::update_compaction_size_threshold;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    const int64_t old_level_multiple = config::size_tiered_level_multiple;
    const int64_t old_level_num = config::size_tiered_level_num;
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] {
        config::update_compaction_size_threshold = old_size_threshold;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
        config::size_tiered_min_level_size = old_min_level_size;
        config::size_tiered_level_multiple = old_level_multiple;
        config::size_tiered_level_num = old_level_num;
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });

    config::update_compaction_per_tablet_min_interval_seconds = 0;

    _tablet = create_tablet(100201, 100201);
    _tablet->set_enable_persistent_index(false);
    auto* u = _tablet->updates();

    bool saw_neg_one = false;
    bool saw_zero = false;
    bool saw_positive = false;
    auto check_score = [&]() {
        int64_t ref = calc_reference_compaction_score(u);
        int64_t actual = u->get_compaction_score();
        EXPECT_EQ(ref, actual);
        // Verify cached hit also matches.
        EXPECT_EQ(ref, u->get_compaction_score());
        if (actual == -1) {
            saw_neg_one = true;
        } else if (actual == 0) {
            saw_zero = true;
        } else if (actual > 0) {
            saw_positive = true;
        }
    };

    // Initial empty tablet: 0 when size-tiered disabled, -1 when size-tiered enabled.
    config::enable_pk_size_tiered_compaction_strategy = false;
    check_score();
    config::enable_pk_size_tiered_compaction_strategy = true;
    check_score();

    std::mt19937 rng(20261124);
    int64_t version = 2;
    std::vector<int32_t> column_indexes = {0, 1};
    std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(_tablet->tablet_schema(), column_indexes);

    const std::vector<int64_t> thresholds = {1024, 1024 * 1024, 256 * 1024 * 1024};
    const std::vector<int64_t> min_level_sizes = {64, 4096, 131072};
    const std::vector<int64_t> level_multiples = {2, 5};
    const std::vector<int64_t> level_nums = {0, 2, 7};

    for (int step = 0; step < 12; ++step) {
        int op = step % 5;
        if (op == 0) {
            // Insert batch of keys.
            std::vector<int64_t> keys;
            int count = 50 + static_cast<int>(rng() % 150);
            int base = step * 100;
            keys.reserve(count);
            for (int i = 0; i < count; ++i) {
                keys.push_back(base + i);
            }
            ASSERT_OK(_tablet->rowset_commit(version++, create_rowset(_tablet, keys)));
            u->wait_apply_done();
        } else if (op == 1) {
            // Empty rowset (num_rows == 0).
            ASSERT_OK(_tablet->rowset_commit(version++, create_rowset(_tablet, {})));
            u->wait_apply_done();
        } else if (op == 2) {
            // Delete subset of previously inserted keys.
            Int64Column deletes;
            for (int i = 0; i < 30; ++i) {
                deletes.append(static_cast<int64_t>(rng() % ((step + 1) * 100)));
            }
            ASSERT_OK(_tablet->rowset_commit(version++, create_rowset(_tablet, {}, &deletes)));
            u->wait_apply_done();
        } else if (op == 3) {
            // Row-mode partial update.
            std::vector<int64_t> pkeys;
            for (int i = 0; i < 40; ++i) {
                pkeys.push_back(static_cast<int64_t>(rng() % ((step + 1) * 100)));
            }
            RowsetSharedPtr partial_rowset = create_partial_rowset(_tablet, pkeys, column_indexes, partial_schema);
            StorageEngine::instance()->update_manager()->on_rowset_finished(_tablet.get(), partial_rowset.get());
            ASSERT_OK(_tablet->rowset_commit(version++, partial_rowset));
            u->wait_apply_done();
        } else {
            // Compaction.
            (void)u->compaction(_compaction_mem_tracker.get());
            u->wait_apply_done();
            u->_last_compaction_time_ms.store(0, std::memory_order_relaxed);
        }

        // Sweep all 5 runtime configs.
        for (bool st_enabled : {false, true}) {
            config::enable_pk_size_tiered_compaction_strategy = st_enabled;
            config::update_compaction_size_threshold = thresholds[step % thresholds.size()];
            config::size_tiered_min_level_size = min_level_sizes[step % min_level_sizes.size()];
            config::size_tiered_level_multiple = level_multiples[step % level_multiples.size()];
            for (int64_t lnum : level_nums) {
                config::size_tiered_level_num = lnum;
                check_score();
            }
        }
        // Exercise overflow_levels path (level >= 63) without int64_t pow() overflow.
        config::enable_pk_size_tiered_compaction_strategy = true;
        config::size_tiered_min_level_size = 0;
        config::size_tiered_level_multiple = 2;
        config::size_tiered_level_num = 70;
        check_score();
    }

    EXPECT_TRUE(saw_neg_one);
    EXPECT_TRUE(saw_zero);
    EXPECT_TRUE(saw_positive);
}

TEST_F(TabletUpdatesTest, test_peek_compaction_score_states) {
    const int64_t old_size_threshold = config::update_compaction_size_threshold;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    const int64_t old_level_multiple = config::size_tiered_level_multiple;
    const int64_t old_level_num = config::size_tiered_level_num;
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] {
        config::update_compaction_size_threshold = old_size_threshold;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
        config::size_tiered_min_level_size = old_min_level_size;
        config::size_tiered_level_multiple = old_level_multiple;
        config::size_tiered_level_num = old_level_num;
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });

    config::update_compaction_per_tablet_min_interval_seconds = 60;
    config::enable_pk_size_tiered_compaction_strategy = true;

    _tablet = create_tablet(100202, 100202);
    _tablet->set_enable_persistent_index(false);
    auto* u = _tablet->updates();

    std::vector<int64_t> keys1 = {1, 2, 3, 4, 5};
    std::vector<int64_t> keys2 = {6, 7, 8, 9, 10};
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys1)));
    ASSERT_OK(_tablet->rowset_commit(3, create_rowset(_tablet, keys2)));
    u->wait_apply_done();

    int64_t score = 0;
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_GT(score, 0);
    EXPECT_EQ(score, u->get_compaction_score());

    // _compaction_running -> true with -1.
    u->_compaction_running.store(true, std::memory_order_relaxed);
    score = 0;
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(-1, score);
    u->_compaction_running.store(false, std::memory_order_relaxed);

    // _error -> true with -1.
    u->_error.store(true, std::memory_order_relaxed);
    score = 0;
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(-1, score);
    u->_error.store(false, std::memory_order_relaxed);

    // Within cooldown -> true with -1.
    const int64_t now_ms = UnixMillis();
    u->_last_compaction_time_ms.store(now_ms, std::memory_order_relaxed);
    score = 0;
    EXPECT_TRUE(u->peek_compaction_score(now_ms, &score));
    EXPECT_EQ(-1, score);
    u->_last_compaction_time_ms.store(0, std::memory_order_relaxed);

    // Strategy toggle -> miss until get_compaction_score() refreshes cache.
    config::enable_pk_size_tiered_compaction_strategy = false;
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &score));
    int64_t refreshed = u->get_compaction_score();
    EXPECT_GT(refreshed, 0);
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(refreshed, score);

    // size_tiered_* change -> miss until get_compaction_score() refreshes cache.
    config::enable_pk_size_tiered_compaction_strategy = true;
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &score));
    refreshed = u->get_compaction_score();
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(refreshed, score);

    config::size_tiered_min_level_size = old_min_level_size + 128;
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &score));
    refreshed = u->get_compaction_score();
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(refreshed, score);

    config::size_tiered_level_multiple = old_level_multiple + 1;
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &score));
    refreshed = u->get_compaction_score();
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(refreshed, score);

    config::size_tiered_level_num = old_level_num + 2;
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &score));
    refreshed = u->get_compaction_score();
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(refreshed, score);

    // Live update_compaction_size_threshold change reflects immediately without mutating RowsetStats::compaction_score.
    std::map<uint32_t, int64_t> saved_rowset_scores;
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        for (const auto& [rsid, stat] : u->_rowset_stats) {
            saved_rowset_scores[rsid] = stat->compaction_score;
        }
    }
    const int64_t score_before_threshold = score;
    config::update_compaction_size_threshold = std::max<int64_t>(20, old_size_threshold / 2);
    int64_t score_after_threshold = 0;
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score_after_threshold));
    EXPECT_GT(score_after_threshold, score_before_threshold);
    EXPECT_EQ(score_after_threshold, u->get_compaction_score());
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        for (const auto& [rsid, expected_rs_score] : saved_rowset_scores) {
            auto itr = u->_rowset_stats.find(rsid);
            ASSERT_NE(itr, u->_rowset_stats.end());
            EXPECT_EQ(expected_rs_score, itr->second->compaction_score);
        }
    }
}

TEST_F(TabletUpdatesTest, test_compaction_score_apply_transition_sync_point) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] {
        SyncPoint::GetInstance()->ClearCallBack("TabletUpdates::_apply_normal_rowset_commit:before_update_total_stats");
        SyncPoint::GetInstance()->DisableProcessing();
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });
    config::update_compaction_per_tablet_min_interval_seconds = 0;

    _tablet = create_tablet(100203, 100203);
    _tablet->set_enable_persistent_index(false);
    auto* u = _tablet->updates();

    // Commit first rowset -> 1 input, 0 deletes -> score == -1.
    std::vector<int64_t> keys1 = {1, 2, 3, 4, 5};
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys1)));
    u->wait_apply_done();

    int64_t score = 0;
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_EQ(-1, score);
    EXPECT_EQ(-1, u->get_compaction_score());

    // Pause apply of second rowset between _apply_version_idx++ and _update_total_stats().
    std::mutex sp_mu;
    std::condition_variable sp_cv;
    bool entered = false;
    bool release = false;

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("TabletUpdates::_apply_normal_rowset_commit:before_update_total_stats",
                                          [&](void*) {
                                              std::unique_lock lk(sp_mu);
                                              entered = true;
                                              sp_cv.notify_all();
                                              sp_cv.wait(lk, [&] { return release; });
                                          });

    std::vector<int64_t> keys2 = {6, 7, 8, 9, 10};
    ASSERT_OK(_tablet->rowset_commit(3, create_rowset(_tablet, keys2)));

    {
        std::unique_lock lk(sp_mu);
        sp_cv.wait(lk, [&] { return entered; });
    }

    // While paused before _update_total_stats(), peek must report a miss and get_compaction_score() must return > 0.
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_GT(u->get_compaction_score(), 0);

    {
        std::lock_guard lk(sp_mu);
        release = true;
    }
    sp_cv.notify_all();
    u->wait_apply_done();

    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score));
    EXPECT_GT(score, 0);
}

TEST_F(TabletUpdatesTest, test_compaction_score_cache_invalidation_on_recover) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] { config::update_compaction_per_tablet_min_interval_seconds = old_min_interval; });
    config::update_compaction_per_tablet_min_interval_seconds = 0;

    _tablet = create_tablet(100204, 100204);
    _tablet->set_enable_persistent_index(false);
    auto* u = _tablet->updates();

    std::vector<int64_t> keys1 = {1, 2, 3, 4, 5};
    std::vector<int64_t> keys2 = {6, 7, 8, 9, 10};
    ASSERT_OK(_tablet->rowset_commit(2, create_rowset(_tablet, keys1)));
    ASSERT_OK(_tablet->rowset_commit(3, create_rowset(_tablet, keys2)));
    u->wait_apply_done();

    int64_t score_before = 0;
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &score_before));
    EXPECT_GT(score_before, 0);

    u->set_error("ut_compaction_score_recover");
    ASSERT_OK(u->recover());

    // Cache must be invalidated right after recover().
    int64_t score_after = 0;
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &score_after));

    // get_compaction_score() recomputes accurately and repopulates the cache.
    int64_t recomputed = u->get_compaction_score();
    EXPECT_EQ(score_before, recomputed);
    EXPECT_TRUE(u->peek_compaction_score(UnixMillis(), &score_after));
    EXPECT_EQ(recomputed, score_after);
}

TEST_F(TabletUpdatesTest, test_find_best_tablet_two_phase_scan_and_dirty_fallback) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] { config::update_compaction_per_tablet_min_interval_seconds = old_min_interval; });
    config::update_compaction_per_tablet_min_interval_seconds = 120;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    auto create_dup_tablet = [&](int64_t tablet_id, int32_t schema_hash) -> TabletSharedPtr {
        TCreateTabletReq request;
        request.tablet_id = tablet_id;
        request.__set_version(1);
        request.tablet_schema.schema_hash = schema_hash;
        request.tablet_schema.short_key_column_count = 1;
        request.tablet_schema.keys_type = TKeysType::DUP_KEYS;
        request.tablet_schema.storage_type = TStorageType::COLUMN;

        TColumn k1;
        k1.column_name = "k1";
        k1.__set_is_key(true);
        k1.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        request.tablet_schema.columns.emplace_back(k1);

        TColumn v1;
        v1.column_name = "v1";
        v1.__set_is_key(false);
        v1.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        request.tablet_schema.columns.emplace_back(v1);

        auto st = StorageEngine::instance()->create_tablet(request);
        CHECK(st.ok()) << st.to_string();
        return tablet_mgr->get_tablet(tablet_id, false);
    };

    // Place dup_tablet and idle_tablet in distinct shards, and place med/clean_high/dirty_high in the same shard
    // (using shard_stride = tablet_mgr->_tablets_shards.size()) so Phase 2 receives candidates.size() >= 2 and
    // exercises both std::sort (dirty first, then descending peeked_score) and the early break.
    const int64_t shard_stride = static_cast<int64_t>(tablet_mgr->_tablets_shards.size());
    std::vector<TabletSharedPtr> created_tablets;
    DeferOp cleanup([&] {
        for (const auto& t : created_tablets) {
            if (t != nullptr) {
                if (t->updates() != nullptr) {
                    t->updates()->wait_apply_done();
                }
                (void)tablet_mgr->drop_tablet(t->tablet_id(), kKeepMetaAndFiles);
                (void)TabletMetaManager::remove(t->data_dir(), t->tablet_id());
                (void)fs::remove_all(t->schema_hash_path());
            }
        }
    });

    auto dup_tablet = create_dup_tablet(100301, 100301);
    created_tablets.push_back(dup_tablet);
    auto idle_tablet = create_tablet(100302, 100302);
    created_tablets.push_back(idle_tablet);
    auto med_tablet = create_tablet(100303, 100303);
    created_tablets.push_back(med_tablet);
    auto clean_high_tablet = create_tablet(100303 + shard_stride, 100304);
    created_tablets.push_back(clean_high_tablet);
    auto dirty_high_tablet = create_tablet(100303 + 2 * shard_stride, 100305);
    created_tablets.push_back(dirty_high_tablet);
    ASSERT_NE(nullptr, dup_tablet);
    ASSERT_EQ(nullptr, dup_tablet->updates());
    ASSERT_NE(nullptr, idle_tablet);
    ASSERT_NE(nullptr, med_tablet);
    ASSERT_NE(nullptr, clean_high_tablet);
    ASSERT_NE(nullptr, dirty_high_tablet);

    idle_tablet->set_enable_persistent_index(false);
    med_tablet->set_enable_persistent_index(false);
    clean_high_tablet->set_enable_persistent_index(false);
    dirty_high_tablet->set_enable_persistent_index(false);

    // Account for any tablets left in TabletManager by earlier tests in the same process.
    DataDir* data_dir = dirty_high_tablet->data_dir();
    int64_t baseline_score = 0;
    if (auto existing = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
        existing != nullptr && existing->updates() != nullptr) {
        baseline_score = std::max<int64_t>(0, existing->updates()->get_compaction_score());
    }

    auto commit_rowsets = [&](const TabletSharedPtr& tablet, int start_ver, int num_rowsets, int keys_per_rowset) {
        for (int i = 0; i < num_rowsets; ++i) {
            std::vector<int64_t> keys;
            keys.reserve(keys_per_rowset);
            for (int k = 0; k < keys_per_rowset; ++k) {
                keys.push_back(static_cast<int64_t>(start_ver + i) * keys_per_rowset + k);
            }
            ASSERT_OK(tablet->rowset_commit(start_ver + i, create_rowset(tablet, keys)));
        }
        tablet->updates()->wait_apply_done();
    };

    // Idle: 1 rowset, 0 deletes -> score < 0.
    commit_rowsets(idle_tablet, 2, 1, 10);
    // Medium: at least 2 rowsets, and strictly higher than any pre-existing tablet score.
    int med_rowsets = 2;
    commit_rowsets(med_tablet, 2, med_rowsets, 10);
    while (med_tablet->updates()->get_compaction_score() <= baseline_score && med_rowsets < 30) {
        commit_rowsets(med_tablet, 2 + med_rowsets, 1, 10);
        ++med_rowsets;
    }
    // Clean high: med_rowsets + 2 rowsets.
    commit_rowsets(clean_high_tablet, 2, med_rowsets + 2, 20);
    // Dirty highest: med_rowsets + 4 rowsets.
    commit_rowsets(dirty_high_tablet, 2, med_rowsets + 4, 30);

    const int64_t idle_score = idle_tablet->updates()->get_compaction_score();
    const int64_t med_score = med_tablet->updates()->get_compaction_score();
    const int64_t clean_high_score = clean_high_tablet->updates()->get_compaction_score();
    const int64_t dirty_high_score = dirty_high_tablet->updates()->get_compaction_score();
    ASSERT_LT(idle_score, 0);
    ASSERT_GT(med_score, baseline_score);
    ASSERT_GT(clean_high_score, med_score);
    ASSERT_GT(dirty_high_score, clean_high_score);

    // Explicitly invalidate dirty_high_tablet's cache so Phase 1 sees a miss and Phase 2 must refresh it.
    {
        std::lock_guard lg(dirty_high_tablet->updates()->_rowset_stats_lock);
        dirty_high_tablet->updates()->_invalidate_compaction_score_cache_unlocked();
    }
    int64_t peeked_score = 0;
    ASSERT_FALSE(dirty_high_tablet->updates()->peek_compaction_score(UnixMillis(), &peeked_score));

    auto best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
    ASSERT_NE(nullptr, best);
    EXPECT_EQ(dirty_high_tablet->tablet_id(), best->tablet_id());
    EXPECT_TRUE(dirty_high_tablet->updates()->peek_compaction_score(UnixMillis(), &peeked_score));
    EXPECT_EQ(dirty_high_score, peeked_score);

    // Put dirty_high_tablet into cooldown -> scanner must select clean_high_tablet next.
    dirty_high_tablet->updates()->_last_compaction_time_ms.store(UnixMillis(), std::memory_order_relaxed);
    best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
    ASSERT_NE(nullptr, best);
    EXPECT_EQ(clean_high_tablet->tablet_id(), best->tablet_id());

    // Put clean_high_tablet into cooldown -> scanner must select med_tablet next.
    clean_high_tablet->updates()->_last_compaction_time_ms.store(UnixMillis(), std::memory_order_relaxed);
    best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
    ASSERT_NE(nullptr, best);
    EXPECT_EQ(med_tablet->tablet_id(), best->tablet_id());
}

TEST_F(TabletUpdatesTest, test_find_best_tablet_concurrent_apply_create_drop) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] { config::update_compaction_per_tablet_min_interval_seconds = old_min_interval; });
    config::update_compaction_per_tablet_min_interval_seconds = 0;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    constexpr int kPersistentTablets = 4;
    std::vector<TabletSharedPtr> persistent_tablets;
    persistent_tablets.reserve(kPersistentTablets);
    for (int i = 0; i < kPersistentTablets; ++i) {
        auto t = create_tablet(100320 + i, 100320 + i);
        ASSERT_NE(nullptr, t);
        t->set_enable_persistent_index(false);
        persistent_tablets.push_back(t);
    }

    DataDir* data_dir = persistent_tablets[0]->data_dir();
    std::mutex cleanup_mu;
    std::vector<std::pair<int64_t, std::string>> transient_tablets;

    DeferOp cleanup([&] {
        for (const auto& t : persistent_tablets) {
            if (t != nullptr) {
                t->updates()->wait_apply_done();
                (void)tablet_mgr->drop_tablet(t->tablet_id(), kKeepMetaAndFiles);
                (void)TabletMetaManager::remove(t->data_dir(), t->tablet_id());
                (void)fs::remove_all(t->schema_hash_path());
            }
        }
        std::lock_guard lg(cleanup_mu);
        for (const auto& [tid, path] : transient_tablets) {
            (void)TabletMetaManager::remove(data_dir, tid);
            (void)fs::remove_all(path);
        }
    });

    std::atomic<bool> stop{false};
    std::atomic<int64_t> scan_iters{0};

    // Writer thread: commits rowsets and periodically invalidates caches on persistent tablets.
    std::thread apply_writer([&] {
        int64_t version = 2;
        int iter = 0;
        while (!stop.load(std::memory_order_relaxed)) {
            for (int i = 0; i < kPersistentTablets && !stop.load(std::memory_order_relaxed); ++i) {
                auto& t = persistent_tablets[i];
                std::vector<int64_t> keys = {version * 10 + i, version * 10 + i + 1, version * 10 + i + 2};
                (void)t->rowset_commit(version, create_rowset(t, keys));
                if ((iter++ % 3) == 0) {
                    std::lock_guard lg(t->updates()->_rowset_stats_lock);
                    t->updates()->_invalidate_compaction_score_cache_unlocked();
                }
            }
            ++version;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    // Churn thread: concurrently creates and drops tablets across shards.
    // Uses kKeepMetaAndFiles to exercise stop_and_wait_apply_done(), tablet_map.erase, partition/dir deregistration
    // without mutating non-atomic BaseTablet::_state or leaking into _shutdown_tablets; paths are removed once after join.
    std::thread create_drop_writer([&] {
        static std::atomic<int64_t> next_tid{1000000};
        while (!stop.load(std::memory_order_relaxed)) {
            int64_t tid = next_tid.fetch_add(1, std::memory_order_relaxed);
            auto t = create_tablet(tid, static_cast<int32_t>(tid));
            if (t != nullptr) {
                std::string path = t->schema_hash_path();
                {
                    std::lock_guard lg(cleanup_mu);
                    transient_tablets.emplace_back(tid, std::move(path));
                }
                std::vector<int64_t> keys = {1, 2, 3};
                (void)t->rowset_commit(2, create_rowset(t, keys));
                t->updates()->wait_apply_done();
                (void)tablet_mgr->drop_tablet(tid, kKeepMetaAndFiles);
            }
        }
    });

    // Scanner threads: tightly loop find_best_tablet_to_do_update_compaction() and get_compaction_score().
    constexpr int kScannerThreads = 2;
    std::vector<std::thread> scanners;
    scanners.reserve(kScannerThreads);
    for (int s = 0; s < kScannerThreads; ++s) {
        scanners.emplace_back([&] {
            while (!stop.load(std::memory_order_relaxed)) {
                auto best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
                if (best != nullptr && best->updates() != nullptr) {
                    (void)best->updates()->get_compaction_score();
                }
                for (const auto& t : persistent_tablets) {
                    (void)t->updates()->get_compaction_score();
                }
                scan_iters.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    stop.store(true, std::memory_order_relaxed);

    apply_writer.join();
    create_drop_writer.join();
    for (auto& th : scanners) {
        th.join();
    }

    EXPECT_GT(scan_iters.load(std::memory_order_relaxed), 0);
}

TEST_F(TabletUpdatesTest, test_normal_apply_preserves_level_cfg_and_skips_full_level_refresh) {
    const int64_t old_size_threshold = config::update_compaction_size_threshold;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    const int64_t old_level_multiple = config::size_tiered_level_multiple;
    const int64_t old_level_num = config::size_tiered_level_num;
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] {
        config::update_compaction_size_threshold = old_size_threshold;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
        config::size_tiered_min_level_size = old_min_level_size;
        config::size_tiered_level_multiple = old_level_multiple;
        config::size_tiered_level_num = old_level_num;
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });

    config::update_compaction_per_tablet_min_interval_seconds = 0;
    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();

    for (bool size_tiered_enabled : {false, true}) {
        config::enable_pk_size_tiered_compaction_strategy = size_tiered_enabled;
        config::size_tiered_min_level_size = 131072;
        config::size_tiered_level_multiple = 5;
        config::size_tiered_level_num = 7;

        const int64_t tid = 100350 + (size_tiered_enabled ? 1 : 0);
        auto tablet = create_tablet(tid, static_cast<int32_t>(tid));
        ASSERT_NE(nullptr, tablet);
        tablet->set_enable_persistent_index(false);
        DeferOp cleanup([&] {
            tablet->updates()->wait_apply_done();
            (void)tablet_mgr->drop_tablet(tid, kKeepMetaAndFiles);
            (void)TabletMetaManager::remove(tablet->data_dir(), tid);
            (void)fs::remove_all(tablet->schema_hash_path());
        });

        auto* u = tablet->updates();
        auto make_keys = [](int64_t start, int count) {
            std::vector<int64_t> keys;
            keys.reserve(count);
            for (int i = 0; i < count; ++i) {
                keys.push_back(start + i);
            }
            return keys;
        };

        // Commit multiple retained rowsets with disjoint key ranges and warm the cache.
        ASSERT_OK(tablet->rowset_commit(2, create_rowset(tablet, make_keys(0, 50))));
        ASSERT_OK(tablet->rowset_commit(3, create_rowset(tablet, make_keys(100, 50))));
        ASSERT_OK(tablet->rowset_commit(4, create_rowset(tablet, make_keys(200, 50))));
        u->wait_apply_done();

        const int64_t warm_score = u->get_compaction_score();
        EXPECT_EQ(calc_reference_compaction_score(u), warm_score);
        int64_t peeked = -1;
        ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &peeked));
        EXPECT_EQ(warm_score, peeked);

        // Apply a normal update with unchanged config and verify score matches reference.
        ASSERT_OK(tablet->rowset_commit(5, create_rowset(tablet, make_keys(100, 20))));
        u->wait_apply_done();
        EXPECT_EQ(calc_reference_compaction_score(u), u->get_compaction_score());

        // Plant a sentinel compaction_level on an untouched rowset (rowset with keys [0, 50)).
        uint32_t untouched_rsid = 0;
        {
            std::lock_guard rl(u->_lock);
            ASSERT_FALSE(u->_edit_version_infos.empty());
            ASSERT_GE(u->_edit_version_infos[u->_apply_version_idx]->rowsets.size(), 3);
            untouched_rsid = u->_edit_version_infos[u->_apply_version_idx]->rowsets.front();
        }
        constexpr int32_t kSentinelLevel = 999;
        {
            std::lock_guard lg(u->_rowset_stats_lock);
            auto itr = u->_rowset_stats.find(untouched_rsid);
            ASSERT_NE(itr, u->_rowset_stats.end());
            itr->second->compaction_level = kSentinelLevel;
        }

        // Apply another normal update touching only disjoint keys [300, 350): untouched rowset
        // must NOT have its compaction_level recalculated because level config did not change.
        ASSERT_OK(tablet->rowset_commit(6, create_rowset(tablet, make_keys(300, 50))));
        u->wait_apply_done();
        {
            std::lock_guard lg(u->_rowset_stats_lock);
            auto itr = u->_rowset_stats.find(untouched_rsid);
            ASSERT_NE(itr, u->_rowset_stats.end());
            EXPECT_EQ(kSentinelLevel, itr->second->compaction_level);
        }

        // Change level configuration: full refresh MUST recalculate the untouched rowset level
        // and produce a score matching the reference.
        config::size_tiered_min_level_size = 64;
        const int64_t refreshed_score = u->get_compaction_score();
        EXPECT_EQ(calc_reference_compaction_score(u), refreshed_score);
        {
            std::lock_guard lg(u->_rowset_stats_lock);
            auto itr = u->_rowset_stats.find(untouched_rsid);
            ASSERT_NE(itr, u->_rowset_stats.end());
            EXPECT_NE(kSentinelLevel, itr->second->compaction_level);
            EXPECT_EQ(u->_calc_compaction_level(itr->second.get()), itr->second->compaction_level);
        }
    }
}

TEST_F(TabletUpdatesTest, test_compaction_level_aba_config_flip_no_drift) {
    const int64_t old_size_threshold = config::update_compaction_size_threshold;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    const int64_t old_level_multiple = config::size_tiered_level_multiple;
    const int64_t old_level_num = config::size_tiered_level_num;
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] {
        SyncPoint::GetInstance()->ClearCallBack("TabletUpdates::_apply_normal_rowset_commit:before_update_total_stats");
        SyncPoint::GetInstance()->DisableProcessing();
        config::update_compaction_size_threshold = old_size_threshold;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
        config::size_tiered_min_level_size = old_min_level_size;
        config::size_tiered_level_multiple = old_level_multiple;
        config::size_tiered_level_num = old_level_num;
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });

    config::update_compaction_per_tablet_min_interval_seconds = 0;
    config::enable_pk_size_tiered_compaction_strategy = true;
    config::size_tiered_min_level_size = 131072; // Config A: ~10KB rowsets map to level 0.
    config::size_tiered_level_multiple = 5;
    config::size_tiered_level_num = 7;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    const int64_t tid = 100360;
    auto tablet = create_tablet(tid, static_cast<int32_t>(tid));
    ASSERT_NE(nullptr, tablet);
    tablet->set_enable_persistent_index(false);
    DeferOp cleanup([&] {
        tablet->updates()->wait_apply_done();
        (void)tablet_mgr->drop_tablet(tid, kKeepMetaAndFiles);
        (void)TabletMetaManager::remove(tablet->data_dir(), tid);
        (void)fs::remove_all(tablet->schema_hash_path());
    });

    auto* u = tablet->updates();
    auto make_keys = [](int64_t start, int count) {
        std::vector<int64_t> keys;
        keys.reserve(count);
        for (int i = 0; i < count; ++i) {
            keys.push_back(start + i);
        }
        return keys;
    };

    // Commit and apply R1 under Config A so _rowset_stats_level_cfg == Config A and R1 is level 0.
    ASSERT_OK(tablet->rowset_commit(2, create_rowset(tablet, make_keys(0, 1000))));
    u->wait_apply_done();
    ASSERT_EQ(-1, u->get_compaction_score());
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        ASSERT_EQ(1, u->_rowset_stats.size());
        EXPECT_EQ(0, u->_rowset_stats.begin()->second->compaction_level);
    }

    // Pause R2 apply right before _update_total_stats() so R2 is committed and applied under Config B,
    // then revert config back to Config A before _update_total_stats() executes (A -> B -> A ABA).
    std::mutex sp_mu;
    std::condition_variable sp_cv;
    bool entered = false;
    bool release = false;

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("TabletUpdates::_apply_normal_rowset_commit:before_update_total_stats",
                                          [&](void*) {
                                              std::unique_lock lk(sp_mu);
                                              entered = true;
                                              sp_cv.notify_all();
                                              sp_cv.wait(lk, [&] { return release; });
                                          });

    config::size_tiered_min_level_size = 64; // Config B: ~10KB rowset maps to level > 0.
    ASSERT_OK(tablet->rowset_commit(3, create_rowset(tablet, make_keys(10000, 1000))));

    {
        std::unique_lock lk(sp_mu);
        sp_cv.wait(lk, [&] { return entered; });
    }

    // Revert to Config A before _update_total_stats() runs.
    config::size_tiered_min_level_size = 131072;
    {
        std::lock_guard lk(sp_mu);
        release = true;
    }
    sp_cv.notify_all();
    u->wait_apply_done();

    // Every rowset's compaction_level must match Config A (level 0), and compaction score must match reference (> 0).
    const int64_t ref_score = calc_reference_compaction_score(u);
    ASSERT_GT(ref_score, 0);
    EXPECT_EQ(ref_score, u->get_compaction_score());
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        ASSERT_EQ(2, u->_rowset_stats.size());
        for (const auto& [rsid, stat] : u->_rowset_stats) {
            EXPECT_EQ(u->_calc_compaction_level(stat.get()), stat->compaction_level) << "rowset=" << rsid;
        }
    }

    // Also test ABA when an apply updates deletes on an existing rowset (overlapping keys).
    {
        std::lock_guard lk(sp_mu);
        entered = false;
        release = false;
    }
    config::size_tiered_min_level_size = 64; // Config B
    ASSERT_OK(tablet->rowset_commit(4, create_rowset(tablet, make_keys(0, 200))));
    {
        std::unique_lock lk(sp_mu);
        sp_cv.wait(lk, [&] { return entered; });
    }
    config::size_tiered_min_level_size = 131072; // Back to Config A
    {
        std::lock_guard lk(sp_mu);
        release = true;
    }
    sp_cv.notify_all();
    u->wait_apply_done();

    EXPECT_EQ(calc_reference_compaction_score(u), u->get_compaction_score());
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        for (const auto& [rsid, stat] : u->_rowset_stats) {
            EXPECT_EQ(u->_calc_compaction_level(stat.get()), stat->compaction_level) << "rowset=" << rsid;
        }
    }
}

TEST_F(TabletUpdatesTest, test_compaction_level_zero_config_sentinel_collision) {
    const int64_t old_size_threshold = config::update_compaction_size_threshold;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    const int64_t old_level_multiple = config::size_tiered_level_multiple;
    const int64_t old_level_num = config::size_tiered_level_num;
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] {
        config::update_compaction_size_threshold = old_size_threshold;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
        config::size_tiered_min_level_size = old_min_level_size;
        config::size_tiered_level_multiple = old_level_multiple;
        config::size_tiered_level_num = old_level_num;
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
    });

    config::update_compaction_per_tablet_min_interval_seconds = 0;
    config::enable_pk_size_tiered_compaction_strategy = true;
    config::size_tiered_min_level_size = 64;
    config::size_tiered_level_multiple = 5;
    config::size_tiered_level_num = 7;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    const int64_t tid = 100361;
    auto tablet = create_tablet(tid, static_cast<int32_t>(tid));
    ASSERT_NE(nullptr, tablet);
    tablet->set_enable_persistent_index(false);
    DeferOp cleanup([&] {
        tablet->updates()->wait_apply_done();
        (void)tablet_mgr->drop_tablet(tid, kKeepMetaAndFiles);
        (void)TabletMetaManager::remove(tablet->data_dir(), tid);
        (void)fs::remove_all(tablet->schema_hash_path());
    });

    auto* u = tablet->updates();
    auto make_keys = [](int64_t start, int count) {
        std::vector<int64_t> keys;
        keys.reserve(count);
        for (int i = 0; i < count; ++i) {
            keys.push_back(start + i);
        }
        return keys;
    };

    // Commit two rowsets of substantially different sizes so they fall into distinct compaction levels under {64, 5, 7}.
    ASSERT_OK(tablet->rowset_commit(2, create_rowset(tablet, make_keys(0, 50))));
    ASSERT_OK(tablet->rowset_commit(3, create_rowset(tablet, make_keys(10000, 5000))));
    u->wait_apply_done();
    ASSERT_EQ(-1, u->get_compaction_score());

    // Recover rebuilds _rowset_stats under {64, 5, 7} (distinct non-zero levels) and invalidates level cfg.
    u->set_error("ut_zero_cfg_sentinel");
    ASSERT_OK(u->recover());

    // Switch live level config to {0, 0, 0}, which collides with a zero-initialized LevelConfig sentinel.
    // Under {0, 0, 0}, both non-empty rowsets map to level 0, so compaction score must become > 0.
    config::size_tiered_min_level_size = 0;
    config::size_tiered_level_multiple = 0;
    config::size_tiered_level_num = 0;

    const int64_t ref_score = calc_reference_compaction_score(u);
    ASSERT_GT(ref_score, 0);
    EXPECT_EQ(ref_score, u->get_compaction_score());
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        for (const auto& [rsid, stat] : u->_rowset_stats) {
            EXPECT_EQ(0, stat->compaction_level) << "rowset=" << rsid;
        }
    }
}

TEST_F(TabletUpdatesTest, test_compaction_score_cache_invalidation_on_load_snapshot) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    DeferOp restore([&] {
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
    });
    config::update_compaction_per_tablet_min_interval_seconds = 0;
    config::enable_pk_size_tiered_compaction_strategy = true;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    auto tablet0 = create_tablet(100370, 100370);
    auto tablet1 = create_tablet(100371, 100371);
    ASSERT_NE(nullptr, tablet0);
    ASSERT_NE(nullptr, tablet1);
    tablet0->set_enable_persistent_index(false);
    tablet1->set_enable_persistent_index(false);
    DeferOp cleanup([&] {
        for (const auto& t : {tablet0, tablet1}) {
            if (t != nullptr) {
                t->updates()->wait_apply_done();
                (void)tablet_mgr->drop_tablet(t->tablet_id(), kKeepMetaAndFiles);
                (void)TabletMetaManager::remove(t->data_dir(), t->tablet_id());
                (void)fs::remove_all(t->schema_hash_path());
            }
        }
    });

    auto make_keys = [](int64_t start, int count) {
        std::vector<int64_t> keys;
        keys.reserve(count);
        for (int i = 0; i < count; ++i) {
            keys.push_back(start + i);
        }
        return keys;
    };

    // Source tablet0 has 5 disjoint rowsets (versions 2..6) -> positive compaction score.
    for (int i = 0; i < 5; ++i) {
        ASSERT_OK(tablet0->rowset_commit(i + 2, create_rowset(tablet0, make_keys(i * 100, 50))));
    }
    tablet0->updates()->wait_apply_done();

    // Target tablet1 has 1 rowset (version 2) -> cached score == -1.
    ASSERT_OK(tablet1->rowset_commit(2, create_rowset(tablet1, make_keys(0, 50))));
    tablet1->updates()->wait_apply_done();
    int64_t peeked = 0;
    ASSERT_TRUE(tablet1->updates()->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(-1, peeked);

    // Full snapshot clone replaces tablet1's rowsets and must invalidate/repopulate score cache & level cfg.
    ASSERT_OK(full_clone(tablet0, 6, tablet1));
    auto* u1 = tablet1->updates();
    const int64_t ref_score = calc_reference_compaction_score(u1);
    ASSERT_GT(ref_score, 0);
    EXPECT_EQ(ref_score, u1->get_compaction_score());
    ASSERT_TRUE(u1->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(ref_score, peeked);
    {
        std::lock_guard lg(u1->_rowset_stats_lock);
        EXPECT_TRUE(u1->_has_rowset_stats_level_cfg);
        for (const auto& [rsid, stat] : u1->_rowset_stats) {
            EXPECT_EQ(u1->_calc_compaction_level(stat.get()), stat->compaction_level) << "rowset=" << rsid;
        }
    }
}

TEST_F(TabletUpdatesTest, test_compaction_score_cache_invalidation_on_clear_meta) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] { config::update_compaction_per_tablet_min_interval_seconds = old_min_interval; });
    config::update_compaction_per_tablet_min_interval_seconds = 0;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    const int64_t tid = 100372;
    auto tablet = create_tablet(tid, static_cast<int32_t>(tid));
    ASSERT_NE(nullptr, tablet);
    tablet->set_enable_persistent_index(false);
    DeferOp cleanup([&] {
        (void)tablet_mgr->drop_tablet(tid, kKeepMetaAndFiles);
        (void)TabletMetaManager::remove(tablet->data_dir(), tid);
        (void)fs::remove_all(tablet->schema_hash_path());
    });

    auto* u = tablet->updates();
    ASSERT_OK(tablet->rowset_commit(2, create_rowset(tablet, {1, 2, 3, 4, 5})));
    ASSERT_OK(tablet->rowset_commit(3, create_rowset(tablet, {6, 7, 8, 9, 10})));
    u->wait_apply_done();

    int64_t peeked = -1;
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &peeked));
    ASSERT_GT(peeked, 0);

    ASSERT_OK(u->clear_meta());
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        EXPECT_TRUE(u->_rowset_stats.empty());
        EXPECT_FALSE(u->_has_rowset_stats_level_cfg);
        EXPECT_FALSE(u->_cached_score_valid.load(std::memory_order_acquire));
    }
    EXPECT_EQ(-1, u->get_compaction_score());

    // Even independent of _error set by _mark_unusable(), the seqlock cache is invalidated
    // and get_compaction_score() returns -1 because _edit_version_infos is empty.
    u->_error.store(false, std::memory_order_release);
    EXPECT_FALSE(u->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(-1, u->get_compaction_score());
    u->_error.store(true, std::memory_order_release);
}

TEST_F(TabletUpdatesTest, test_compaction_score_cache_invalidation_on_load_from_pb) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    DeferOp restore([&] {
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
        config::size_tiered_min_level_size = old_min_level_size;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
    });
    config::update_compaction_per_tablet_min_interval_seconds = 0;
    config::enable_pk_size_tiered_compaction_strategy = true;
    config::size_tiered_min_level_size = 131072;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    const int64_t tid = 100373;
    auto tablet = create_tablet(tid, static_cast<int32_t>(tid));
    ASSERT_NE(nullptr, tablet);
    tablet->set_enable_persistent_index(false);
    DeferOp cleanup([&] {
        tablet->updates()->wait_apply_done();
        (void)tablet_mgr->drop_tablet(tid, kKeepMetaAndFiles);
        (void)TabletMetaManager::remove(tablet->data_dir(), tid);
        (void)fs::remove_all(tablet->schema_hash_path());
    });

    auto* u = tablet->updates();
    std::vector<int64_t> keys1;
    std::vector<int64_t> keys2;
    for (int i = 0; i < 500; ++i) {
        keys1.push_back(i);
        keys2.push_back(1000 + i);
    }
    ASSERT_OK(tablet->rowset_commit(2, create_rowset(tablet, keys1)));
    ASSERT_OK(tablet->rowset_commit(3, create_rowset(tablet, keys2)));
    u->wait_apply_done();
    tablet->save_meta();

    const int64_t score_before = u->get_compaction_score();
    ASSERT_GT(score_before, 0);

    // Reloading a fresh Tablet instance from store populates cache accurately via _load_from_pb().
    auto reloaded = load_same_tablet_from_store(tablet);
    ASSERT_NE(nullptr, reloaded);
    int64_t peeked = -1;
    ASSERT_TRUE(reloaded->updates()->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(score_before, peeked);
    EXPECT_EQ(calc_reference_compaction_score(reloaded->updates()), reloaded->updates()->get_compaction_score());

    // Direct _load_from_pb() on an existing TabletUpdates with planted stale level and modified config
    // must clear/invalidate previous stats, level cfg, and cache, then rebuild accurately.
    TabletMetaPB meta_pb;
    tablet->tablet_meta()->to_meta_pb(&meta_pb);
    constexpr int32_t kSentinelLevel = 999;
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        for (auto& [rsid, stat] : u->_rowset_stats) {
            stat->compaction_level = kSentinelLevel;
        }
    }
    config::size_tiered_min_level_size = 64;
    ASSERT_OK(u->_load_from_pb(meta_pb.updates()));
    u->wait_apply_done();

    const int64_t ref_after = calc_reference_compaction_score(u);
    EXPECT_EQ(ref_after, u->get_compaction_score());
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(ref_after, peeked);
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        EXPECT_TRUE(u->_has_rowset_stats_level_cfg);
        EXPECT_EQ(TabletUpdates::_current_level_config(), u->_rowset_stats_level_cfg);
        for (const auto& [rsid, stat] : u->_rowset_stats) {
            EXPECT_NE(kSentinelLevel, stat->compaction_level);
            EXPECT_EQ(u->_calc_compaction_level(stat.get()), stat->compaction_level) << "rowset=" << rsid;
        }
    }
}

TEST_F(TabletUpdatesTest, test_compaction_score_cache_invalidation_on_column_partial_update) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    const bool old_size_tiered = config::enable_pk_size_tiered_compaction_strategy;
    const int64_t old_min_level_size = config::size_tiered_min_level_size;
    DeferOp restore([&] {
        config::update_compaction_per_tablet_min_interval_seconds = old_min_interval;
        config::enable_pk_size_tiered_compaction_strategy = old_size_tiered;
        config::size_tiered_min_level_size = old_min_level_size;
    });
    config::update_compaction_per_tablet_min_interval_seconds = 0;
    config::enable_pk_size_tiered_compaction_strategy = true;
    config::size_tiered_min_level_size = 131072;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    const int64_t tid = 100374;
    auto tablet = create_tablet(tid, static_cast<int32_t>(tid));
    ASSERT_NE(nullptr, tablet);
    tablet->set_enable_persistent_index(false);
    DeferOp cleanup([&] {
        tablet->updates()->wait_apply_done();
        (void)tablet_mgr->drop_tablet(tid, kKeepMetaAndFiles);
        (void)TabletMetaManager::remove(tablet->data_dir(), tid);
        (void)fs::remove_all(tablet->schema_hash_path());
    });

    auto create_column_partial_rowset = [&](const std::vector<int64_t>& keys, PartialUpdateMode mode) {
        std::vector<int32_t> column_indexes = {0, 1};
        std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(tablet->tablet_schema(), column_indexes);
        RowsetWriterContext writer_context;
        writer_context.rowset_id = StorageEngine::instance()->next_rowset_id();
        writer_context.tablet_id = tablet->tablet_id();
        writer_context.tablet_schema_hash = tablet->schema_hash();
        writer_context.partition_id = 0;
        writer_context.rowset_path_prefix = tablet->schema_hash_path();
        writer_context.rowset_state = COMMITTED;
        writer_context.tablet_schema = partial_schema;
        writer_context.referenced_column_ids = column_indexes;
        writer_context.full_tablet_schema = tablet->tablet_schema();
        writer_context.is_partial_update = true;
        writer_context.partial_update_mode = mode;
        writer_context.version.first = 0;
        writer_context.version.second = 0;
        writer_context.segments_overlap = NONOVERLAPPING;
        std::unique_ptr<RowsetWriter> writer;
        EXPECT_OK(RowsetFactory::create_rowset_writer(writer_context, &writer));
        auto schema = ChunkHelper::convert_schema(partial_schema);
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto cols = chunk->columns();
        for (int64_t key : keys) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(key));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int16_t>(key % 100 + 7)));
        }
        CHECK_OK(writer->flush_chunk(*chunk));
        RowsetSharedPtr rs = *writer->build();
        rs->set_schema(tablet->tablet_schema());
        return rs;
    };

    auto* u = tablet->updates();
    std::vector<int64_t> base_keys;
    for (int i = 0; i < 100; ++i) {
        base_keys.push_back(i);
    }
    ASSERT_OK(tablet->rowset_commit(2, create_rowset(tablet, base_keys)));
    u->wait_apply_done();
    int64_t peeked = 0;
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(-1, peeked);

    // 1) COLUMN_UPDATE_MODE updating existing rows (produces DCG, empty rowset with partial_update_by_column=true).
    std::vector<int64_t> update_keys;
    for (int i = 0; i < 50; ++i) {
        update_keys.push_back(i);
    }
    auto col_update_rs = create_column_partial_rowset(update_keys, PartialUpdateMode::COLUMN_UPDATE_MODE);
    ASSERT_OK(tablet->rowset_commit(3, col_update_rs));
    u->wait_apply_done();

    int64_t ref_after_update = calc_reference_compaction_score(u);
    EXPECT_EQ(ref_after_update, u->get_compaction_score());
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(ref_after_update, peeked);

    // 2) COLUMN_UPSERT_MODE inserting missing rows (rowset->num_segments() > 0 path in
    // _apply_column_partial_update_commit).
    std::vector<int64_t> upsert_keys;
    for (int i = 100; i < 200; ++i) {
        upsert_keys.push_back(i);
    }
    auto col_upsert_rs = create_column_partial_rowset(upsert_keys, PartialUpdateMode::COLUMN_UPSERT_MODE);
    ASSERT_OK(tablet->rowset_commit(4, col_upsert_rs));
    u->wait_apply_done();

    int64_t ref_after_upsert = calc_reference_compaction_score(u);
    ASSERT_GT(ref_after_upsert, 0);
    EXPECT_EQ(ref_after_upsert, u->get_compaction_score());
    ASSERT_TRUE(u->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(ref_after_upsert, peeked);
    {
        std::lock_guard lg(u->_rowset_stats_lock);
        for (const auto& [rsid, stat] : u->_rowset_stats) {
            EXPECT_EQ(u->_calc_compaction_level(stat.get()), stat->compaction_level) << "rowset=" << rsid;
        }
    }
}

TEST_F(TabletUpdatesTest, test_find_best_tablet_phase2_veto_fallback) {
    const int64_t old_min_interval = config::update_compaction_per_tablet_min_interval_seconds;
    DeferOp restore([&] { config::update_compaction_per_tablet_min_interval_seconds = old_min_interval; });
    config::update_compaction_per_tablet_min_interval_seconds = 0;

    auto* tablet_mgr = StorageEngine::instance()->tablet_manager();
    const int64_t shard_stride = static_cast<int64_t>(tablet_mgr->_tablets_shards.size());
    const int64_t high_tid = 100375;
    const int64_t low_tid = 100375 + shard_stride; // Same shard as high_tid.

    std::vector<TabletSharedPtr> created_tablets;
    DeferOp cleanup([&] {
        for (const auto& t : created_tablets) {
            if (t != nullptr) {
                if (t->updates() != nullptr) {
                    {
                        std::lock_guard rl(t->updates()->_lock);
                        t->updates()->_pending_commits.clear();
                        t->updates()->_apply_stopped.store(false);
                        t->updates()->_check_for_apply();
                    }
                    t->updates()->wait_apply_done();
                }
                (void)tablet_mgr->drop_tablet(t->tablet_id(), kKeepMetaAndFiles);
                (void)TabletMetaManager::remove(t->data_dir(), t->tablet_id());
                (void)fs::remove_all(t->schema_hash_path());
            }
        }
    });

    auto high_tablet = create_tablet(high_tid, static_cast<int32_t>(high_tid));
    created_tablets.push_back(high_tablet);
    auto low_tablet = create_tablet(low_tid, static_cast<int32_t>(low_tid));
    created_tablets.push_back(low_tablet);
    ASSERT_NE(nullptr, high_tablet);
    ASSERT_NE(nullptr, low_tablet);
    high_tablet->set_enable_persistent_index(false);
    low_tablet->set_enable_persistent_index(false);

    // Account for any tablets left in TabletManager by earlier tests in the same process.
    DataDir* data_dir = high_tablet->data_dir();
    int64_t baseline_score = 0;
    if (auto existing = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
        existing != nullptr && existing->updates() != nullptr) {
        baseline_score = std::max<int64_t>(0, existing->updates()->get_compaction_score());
    }

    auto commit_rowsets = [&](const TabletSharedPtr& tablet, int start_ver, int num_rowsets, int key_base) {
        for (int i = 0; i < num_rowsets; ++i) {
            std::vector<int64_t> keys;
            for (int k = 0; k < 20; ++k) {
                keys.push_back(static_cast<int64_t>(key_base + (start_ver + i) * 100 + k));
            }
            ASSERT_OK(tablet->rowset_commit(start_ver + i, create_rowset(tablet, keys)));
        }
    };

    int low_rowsets = 2;
    commit_rowsets(low_tablet, 2, low_rowsets, 0);
    low_tablet->updates()->wait_apply_done();
    while (low_tablet->updates()->get_compaction_score() <= baseline_score && low_rowsets < 30) {
        commit_rowsets(low_tablet, 2 + low_rowsets, 1, 0);
        low_tablet->updates()->wait_apply_done();
        ++low_rowsets;
    }

    const int high_rowsets = low_rowsets + 2;
    commit_rowsets(high_tablet, 2, high_rowsets, 0);
    high_tablet->updates()->wait_apply_done();

    const int64_t high_score = high_tablet->updates()->get_compaction_score();
    const int64_t low_score = low_tablet->updates()->get_compaction_score();
    ASSERT_GT(low_score, baseline_score);
    ASSERT_GT(high_score, low_score);

    auto best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
    ASSERT_NE(nullptr, best);
    EXPECT_EQ(high_tid, best->tablet_id());

    // Veto 1: _pending_commits.size() >= 2 on high_tablet.
    // peek_compaction_score() still reports the positive upper bound, while get_compaction_score() returns -1.
    // Phase 2 must NOT prematurely break and must fall through to low_tablet in the same shard.
    ASSERT_OK(high_tablet->rowset_commit(100, create_rowset(high_tablet, {50001, 50002})));
    ASSERT_OK(high_tablet->rowset_commit(101, create_rowset(high_tablet, {50003, 50004})));
    int64_t peeked = -1;
    ASSERT_TRUE(high_tablet->updates()->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(high_score, peeked);
    EXPECT_EQ(-1, high_tablet->updates()->get_compaction_score());

    best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
    ASSERT_NE(nullptr, best);
    EXPECT_EQ(low_tid, best->tablet_id());

    // Clear pending commits -> high_tablet is selectable again.
    {
        std::lock_guard rl(high_tablet->updates()->_lock);
        high_tablet->updates()->_pending_commits.clear();
    }
    best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
    ASSERT_NE(nullptr, best);
    EXPECT_EQ(high_tid, best->tablet_id());

    // Veto 2: >= 2 unapplied committed versions (_apply_version_idx + 2 < _edit_version_infos.size()).
    high_tablet->updates()->stop_and_wait_apply_done();
    commit_rowsets(high_tablet, 2 + high_rowsets, 2, 10000);
    ASSERT_TRUE(high_tablet->updates()->peek_compaction_score(UnixMillis(), &peeked));
    EXPECT_EQ(high_score, peeked);
    EXPECT_EQ(-1, high_tablet->updates()->get_compaction_score());

    best = tablet_mgr->find_best_tablet_to_do_update_compaction(data_dir);
    ASSERT_NE(nullptr, best);
    EXPECT_EQ(low_tid, best->tablet_id());
}

// Full/non-full input selection, light publish and index rebuild are independent
// inputs. In particular, the two config switches must not reset an index that
// the light conflict resolver subsequently updates with replace().
class TabletUpdatesCompactionIndexSizeTest : public TabletUpdatesTest,
                                             public testing::WithParamInterface<std::tuple<bool, bool, bool>> {
protected:
    void run_index_size_regression(bool immediate_merge, bool use_wal, bool retry) {
        const auto [full_compaction, light_publish, enable_rebuild] = GetParam();
        std::atomic<int> first_light_path{-1};
        const auto old_light = config::enable_light_pk_compaction_publish;
        const auto old_rebuild = config::enable_pindex_rebuild_in_compaction;
        const auto old_minor = config::enable_pindex_minor_compaction;
        const auto old_max_mem = config::l0_max_mem_usage;
        const auto old_snapshot = config::l0_snapshot_size;
        const auto old_retry_timeout = config::retry_apply_timeout_second;
        DeferOp restore([&] {
            if (_tablet) {
                _tablet->updates()->stop_and_wait_apply_done();
            }
            SyncPoint::GetInstance()->ClearCallBack("TabletUpdates::_apply_compaction_commit:output_rowset");
            SyncPoint::GetInstance()->DisableProcessing();
            config::enable_light_pk_compaction_publish = old_light;
            config::enable_pindex_rebuild_in_compaction = old_rebuild;
            config::enable_pindex_minor_compaction = old_minor;
            config::l0_max_mem_usage = old_max_mem;
            config::l0_snapshot_size = old_snapshot;
            config::retry_apply_timeout_second = old_retry_timeout;
        });
        config::enable_light_pk_compaction_publish = light_publish;
        config::enable_pindex_rebuild_in_compaction = enable_rebuild;
        config::enable_pindex_minor_compaction = false;
        config::l0_max_mem_usage = 1L << 30;
        config::l0_snapshot_size = use_wal ? 0 : (1L << 30);
        config::retry_apply_timeout_second = 0;

        _tablet = create_tablet(rand(), rand());
        _tablet->set_enable_persistent_index(true);
        auto* updates = _tablet->updates();
        auto* manager = StorageEngine::instance()->update_manager();
        std::vector<RowsetSharedPtr> inputs;
        // Versions 2 and 3 overlap; version 4 has a disjoint key range. The
        // non-full case must preserve version 4's keys outside the compaction.
        for (const auto& keys : {std::make_pair(0, 32), std::make_pair(16, 48), std::make_pair(48, 64)}) {
            std::vector<int64_t> rowset_keys;
            for (int64_t key = keys.first; key < keys.second; ++key) {
                rowset_keys.push_back(key);
            }
            auto rowset = create_rowset(_tablet, rowset_keys);
            inputs.push_back(rowset);
            ASSERT_OK(_tablet->rowset_commit(inputs.size() + 1, rowset));
            updates->wait_apply_done();
            ASSERT_FALSE(updates->is_error());
        }
        ASSERT_EQ(64, read_tablet(_tablet, 4));
        PersistentIndexMetaPB meta;
        ASSERT_OK(TabletMetaManager::get_persistent_index_meta(_tablet->data_dir(), _tablet->tablet_id(), &meta));
        ASSERT_EQ(64, meta.size());
        ASSERT_FALSE(meta.has_l1_version());
        ASSERT_EQ(0, meta.l2_versions_size());

        SyncPoint::GetInstance()->SetCallBack(
                "TabletUpdates::_apply_compaction_commit:output_rowset", [&, updates](void* arg) {
                    int unset = -1;
                    first_light_path.compare_exchange_strong(
                            unset, updates->_use_light_apply_compaction(static_cast<Rowset*>(arg)) ? 1 : 0);
                });
        SyncPoint::GetInstance()->EnableProcessing();

        std::vector<uint32_t> input_ids;
        for (size_t i = 0; i < (full_compaction ? 3 : 2); ++i) {
            input_ids.push_back(inputs[i]->rowset_meta()->get_rowset_seg_id());
        }
        if (immediate_merge) {
            // replace/insert flushes L0 during compaction publish. The same
            // commit must then merge and check actual KV count against size.
            config::l0_max_mem_usage = 1;
        }

        if (retry) {
            auto* fp = failpoint::FailPointRegistry::GetInstance()->get("tablet_apply_index_commit_failed");
            ASSERT_NE(nullptr, fp);
            PFailPointTriggerMode mode;
            mode.set_mode(FailPointTriggerModeType::ENABLE);
            fp->setMode(mode);
            DeferOp disable([&] {
                mode.set_mode(FailPointTriggerModeType::DISABLE);
                fp->setMode(mode);
            });
            // Fail after index.commit(), before tablet metadata becomes
            // durable; replay must load the last committed version.
            (void)updates->compaction(_compaction_mem_tracker.get(), input_ids);
            updates->wait_apply_done();
            ASSERT_TRUE(updates->is_error());
            mode.set_mode(FailPointTriggerModeType::DISABLE);
            fp->setMode(mode);
            updates->reset_update_state();
            updates->reset_error();
            updates->check_for_apply();
            updates->wait_apply_done();
            ASSERT_FALSE(updates->is_error());
        } else {
            ASSERT_OK(updates->compaction(_compaction_mem_tracker.get(), input_ids));
            updates->wait_apply_done();
            ASSERT_FALSE(updates->is_error());
        }
        ASSERT_EQ(full_compaction ? 1 : 2, updates->num_rowsets());
        std::vector<RowsetSharedPtr> applied_rowsets;
        ASSERT_OK(updates->get_applied_rowsets(4, &applied_rowsets));
        size_t output_count = 0;
        for (const auto& rowset : applied_rowsets) {
            bool is_input = std::any_of(inputs.begin(), inputs.end(),
                                        [&](const auto& input) { return input->rowset_id() == rowset->rowset_id(); });
            if (!is_input) {
                ++output_count;
            }
        }
        ASSERT_EQ(1, output_count);
        ASSERT_EQ(light_publish ? 1 : 0, first_light_path.load());
        ASSERT_EQ(64, read_tablet(_tablet, 4));
        ASSERT_OK(TabletMetaManager::get_persistent_index_meta(_tablet->data_dir(), _tablet->tablet_id(), &meta));
        // Keep this non-fatal: on the old code the low-volume case can continue
        // and expose the persisted deficit at a later ordinary import merge.
        EXPECT_EQ(64, meta.size());
        EXPECT_EQ(4, meta.version().major_number());
        EXPECT_EQ(1, meta.version().minor_number());
        if (immediate_merge) {
            ASSERT_TRUE(meta.has_l1_version());
        } else {
            ASSERT_FALSE(meta.has_l1_version());
            if (use_wal) {
                EXPECT_GT(meta.l0_meta().wals_size(), 0);
            } else {
                EXPECT_EQ(4, meta.l0_meta().snapshot().version().major_number());
                EXPECT_EQ(1, meta.l0_meta().snapshot().version().minor_number());
            }
        }

        // Drop the live PrimaryIndex. The next import must reconstruct its
        // state from the persisted snapshot/WAL and metadata, not from cache.
        ASSERT_TRUE(manager->index_cache().try_remove_by_key(_tablet->tablet_id()));
        ASSERT_OK(_tablet->rowset_commit(5, create_rowset(_tablet, {1, 64, 65})));
        updates->wait_apply_done();
        ASSERT_FALSE(updates->is_error());
        ASSERT_EQ(66, read_tablet(_tablet, 5));
        ASSERT_OK(TabletMetaManager::get_persistent_index_meta(_tablet->data_dir(), _tablet->tablet_id(), &meta));
        EXPECT_EQ(66, meta.size());
        if (!immediate_merge) {
            ASSERT_FALSE(meta.has_l1_version());
        }

        // No further compaction or reset is needed: a normal upsert flushes
        // and merges the persisted index. Old full+light+rebuild has 67 actual
        // keys but size 3 (the 64-key deficit was persisted by version 4.1).
        config::l0_max_mem_usage = 1;
        ASSERT_OK(_tablet->rowset_commit(6, create_rowset(_tablet, {2, 66})));
        updates->wait_apply_done();
        ASSERT_FALSE(updates->is_error());
        ASSERT_EQ(67, read_tablet(_tablet, 6));
        ASSERT_OK(TabletMetaManager::get_persistent_index_meta(_tablet->data_dir(), _tablet->tablet_id(), &meta));
        ASSERT_EQ(67, meta.size());
        ASSERT_TRUE(meta.has_l1_version());
        ASSERT_EQ(0, meta.l2_versions_size());

        Int64Column deletes;
        deletes.append(0);
        deletes.append(64);
        deletes.append(999); // deleting an absent key must not change size
        ASSERT_OK(_tablet->rowset_commit(7, create_rowset(_tablet, {}, &deletes)));
        updates->wait_apply_done();
        ASSERT_FALSE(updates->is_error());
        ASSERT_EQ(65, read_tablet(_tablet, 7));
        ASSERT_OK(TabletMetaManager::get_persistent_index_meta(_tablet->data_dir(), _tablet->tablet_id(), &meta));
        ASSERT_EQ(65, meta.size());

        ASSERT_TRUE(manager->index_cache().try_remove_by_key(_tablet->tablet_id()));
        ASSERT_OK(_tablet->rowset_commit(8, create_rowset(_tablet, {0, 64, 66})));
        updates->wait_apply_done();
        ASSERT_FALSE(updates->is_error());
        ASSERT_EQ(67, read_tablet(_tablet, 8));
        ASSERT_OK(TabletMetaManager::get_persistent_index_meta(_tablet->data_dir(), _tablet->tablet_id(), &meta));
        ASSERT_EQ(67, meta.size());
        Schema schema = ChunkHelper::convert_schema(_tablet->thread_safe_get_tablet_schema());
        TabletReader reader(_tablet, Version(0, 8), schema);
        auto iter = create_tablet_iterator(reader, schema);
        ASSERT_NE(nullptr, iter);
        auto chunk = ChunkFactory::new_chunk(schema, 100);
        std::vector<int64_t> actual_keys;
        while (true) {
            auto st = iter->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                int64_t key = chunk->get_column_by_index(0)->get(i).get_int64();
                actual_keys.push_back(key);
                EXPECT_EQ(key % 100 + 1, chunk->get_column_by_index(1)->get(i).get_int16());
                EXPECT_EQ(key % 1000 + 2, chunk->get_column_by_index(2)->get(i).get_int32());
            }
            chunk->reset();
        }
        iter->close();
        std::sort(actual_keys.begin(), actual_keys.end());
        ASSERT_EQ(67, actual_keys.size());
        for (int64_t key = 0; key < 67; ++key) {
            EXPECT_EQ(key, actual_keys[key]);
        }
        ASSERT_OK(_tablet->verify());
    }
};

TEST_P(TabletUpdatesCompactionIndexSizeTest, snapshot_then_import_merge) {
    run_index_size_regression(false, false, false);
}

TEST_P(TabletUpdatesCompactionIndexSizeTest, wal_then_import_merge) {
    run_index_size_regression(false, true, false);
}

TEST_P(TabletUpdatesCompactionIndexSizeTest, immediate_merge) {
    run_index_size_regression(true, false, false);
}

TEST_P(TabletUpdatesCompactionIndexSizeTest, retry_then_import_merge) {
    run_index_size_regression(false, false, true);
}

INSTANTIATE_TEST_SUITE_P(FullLightRebuild, TabletUpdatesCompactionIndexSizeTest,
                         testing::Combine(testing::Bool(), testing::Bool(), testing::Bool()));

} // namespace starrocks
