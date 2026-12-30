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

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <cassert>
#include <cstdlib>
#include <random>
#include <string_view>

#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/logging.h"
#include "fs/fs_util.h"
#include "runtime/descriptors.h"
#include "storage/chunk_helper.h"
#include "storage/lake/compaction_task.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/join_path.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/rowset/segment_iterator.h"
#include "storage/rowset/segment_options.h"
#include "storage/storage_env.h"
#include "storage/tablet_schema.h"
#include "testutil/deterministic_test_utils.h"

namespace starrocks::lake {

enum PICT_OP {
    UPSERT = 0,
    DELETE = 1,
    GET = 2,
    COMPACT = 3,
    RELOAD = 4,
    UPSERT_WITH_BATCH_PUB = 5,
    PARTIAL_UPDATE_ROW = 6,
    PARTIAL_UPDATE_COLUMN = 7,
    CONDITION_UPDATE = 8,
    MIXED_UPSERT_DELETE = 9,
    MAX = 10,
};

static const std::string kTestGroupPath = "./test_lake_primary_key_consistency";
static const int64_t MaxNumber = 1000000;
static const int64_t MaxN = 50000;
static const size_t MaxUpsert = 4;
static const size_t MaxBatchCnt = 5;
static const int64_t io_failure_percent = 3;

class Replayer {
public:
    enum ReplayerOP {
        UPSERT,
        ERASE,
        PARTIAL_UPSERT,
        PARTIAL_UPDATE,
        CONDITION_UPDATE,
    };

    class ReplayEntry {
    public:
        ReplayEntry(ReplayerOP o, ChunkPtr cp, string cc)
                : op(std::move(o)), chunk_ptr(std::move(cp)), condition_col(std::move(cc)) {}
        // Operation type
        ReplayerOP op;
        // Replay data
        ChunkPtr chunk_ptr;
        // for condition update
        string condition_col;
    };

    void upsert(const ChunkPtr& chunk) { _redo_logs.emplace_back(ReplayerOP::UPSERT, chunk, ""); }

    void erase(const ChunkPtr& chunk) { _redo_logs.emplace_back(ReplayerOP::ERASE, chunk, ""); }

    void partial_upsert(const ChunkPtr& chunk) { _redo_logs.emplace_back(ReplayerOP::PARTIAL_UPSERT, chunk, ""); }

    void partial_update(const ChunkPtr& chunk) { _redo_logs.emplace_back(ReplayerOP::PARTIAL_UPDATE, chunk, ""); }

    void condition_update(const ChunkPtr& chunk, const std::string& condition_col) {
        _redo_logs.emplace_back(ReplayerOP::CONDITION_UPDATE, chunk, condition_col);
    }

    bool check(const ChunkPtr& chunk) {
        std::map<std::string, std::pair<int, int>> tmp_chunk;
        for (int i = 0; i < chunk->num_rows(); i++) {
            if (tmp_chunk.count(chunk->columns()[0]->get(i).get_slice().to_string()) > 0) {
                // duplicate pk
                LOG(ERROR) << "duplicate pk: " << chunk->columns()[0]->get(i).get_slice().to_string();
                return false;
            }
            tmp_chunk[chunk->columns()[0]->get(i).get_slice().to_string()] = {chunk->columns()[1]->get(i).get_int32(),
                                                                              chunk->columns()[2]->get(i).get_int32()};
        }
        if (tmp_chunk.size() != _replayer_index.size()) {
            LOG(ERROR) << "inconsistency row number, actual : " << tmp_chunk.size()
                       << " expected : " << _replayer_index.size();
            return false;
        }
        for (const auto& each : _replayer_index) {
            // check vals
            auto iter = tmp_chunk.find(each.first);
            if (iter == tmp_chunk.end()) {
                LOG(ERROR) << "inconsistency result, mismatch key : " << each.first;
                return false;
            }
            if (iter->second.first != each.second.first) {
                LOG(ERROR) << "inconsistency result, mismatch c1 : " << iter->second.first << " : "
                           << each.second.first;
                return false;
            }
            if (iter->second.second != each.second.second) {
                LOG(ERROR) << "inconsistency result, mismatch c2 : " << iter->second.second << " : "
                           << each.second.second;
                return false;
            }
            tmp_chunk.erase(each.first);
        }
        if (!tmp_chunk.empty()) {
            LOG(ERROR) << "inconsistency result.";
            return false;
        }
        return true;
    }

    void commit() {
        for (const auto& log : _redo_logs) {
            auto chunk = log.chunk_ptr;
            if (log.op == ReplayerOP::UPSERT) {
                // Upsert
                for (int i = 0; i < chunk->num_rows(); i++) {
                    _replayer_index[chunk->columns()[0]->get(i).get_slice().to_string()] = {
                            chunk->columns()[1]->get(i).get_int32(), chunk->columns()[2]->get(i).get_int32()};
                }
            } else if (log.op == ReplayerOP::ERASE) {
                // Delete
                for (int i = 0; i < chunk->num_rows(); i++) {
                    _replayer_index.erase(chunk->columns()[0]->get(i).get_slice().to_string());
                }
            } else if (log.op == ReplayerOP::PARTIAL_UPSERT || log.op == ReplayerOP::PARTIAL_UPDATE) {
                // Partial update
                for (int i = 0; i < chunk->num_rows(); i++) {
                    auto iter = _replayer_index.find(chunk->columns()[0]->get(i).get_slice().to_string());
                    if (iter != _replayer_index.end()) {
                        _replayer_index[chunk->columns()[0]->get(i).get_slice().to_string()] = {
                                chunk->columns()[1]->get(i).get_int32(), iter->second.second};
                    } else if (log.op == ReplayerOP::PARTIAL_UPSERT) {
                        // insert new record with default val
                        _replayer_index[chunk->columns()[0]->get(i).get_slice().to_string()] = {
                                chunk->columns()[1]->get(i).get_int32(), 0};
                    } else {
                        // do nothing
                    }
                }
            } else if (log.op == ReplayerOP::CONDITION_UPDATE) {
                // condition update
                auto is_condition_meet_fn = [&](const std::pair<int, int>& current, int index) {
                    if (log.condition_col == "c1") {
                        if (chunk->columns()[1]->get(index).get_int32() >= current.first) {
                            return true;
                        }
                    } else if (log.condition_col == "c2") {
                        if (chunk->columns()[2]->get(index).get_int32() >= current.second) {
                            return true;
                        }
                    } else {
                        // do nothing
                    }
                    return false;
                };
                for (int i = 0; i < chunk->num_rows(); i++) {
                    auto iter = _replayer_index.find(chunk->columns()[0]->get(i).get_slice().to_string());
                    if (iter == _replayer_index.end() || is_condition_meet_fn(iter->second, i)) {
                        // update if condition meet or not found
                        // insert new record
                        _replayer_index[chunk->columns()[0]->get(i).get_slice().to_string()] = {
                                chunk->columns()[1]->get(i).get_int32(), chunk->columns()[2]->get(i).get_int32()};
                    }
                }
            } else {
                // do nothing
            }
        }
    }

    void abort() { _redo_logs.clear(); }

private:
    // logs for replay.
    std::vector<ReplayEntry> _redo_logs;
    // c0 -> <c1, c2>
    std::map<std::string, std::pair<int, int>> _replayer_index;
};

class LakePrimaryKeyConsistencyTest : public TestBase, testing::WithParamInterface<PrimaryKeyParam> {
public:
    LakePrimaryKeyConsistencyTest() : TestBase(kTestGroupPath) {
        const bool separate_sort_key = GetParam().separate_sort_key;
        _tablet_metadata = generate_tablet_metadata(PRIMARY_KEYS, separate_sort_key);
        _tablet_metadata->set_enable_persistent_index(true);
        _tablet_metadata->set_persistent_index_type(GetParam().persistent_index_type);

        _slots.emplace_back(0, "c0", TYPE_VARCHAR_DESC);
        _partial_slots.emplace_back(0, "c0", TYPE_VARCHAR_DESC);
        _slots.emplace_back(1, "c1", TYPE_INT_DESC);
        _partial_slots.emplace_back(1, "c1", TYPE_INT_DESC);
        _slots.emplace_back(2, "c2", TYPE_INT_DESC);
        _slots.emplace_back(3, "__op", TYPE_INT_DESC);
        _slot_pointers.emplace_back(&_slots[0]);
        _slot_pointers.emplace_back(&_slots[1]);
        _partial_slot_pointers.emplace_back(&_partial_slots[0]);
        _partial_slot_pointers.emplace_back(&_partial_slots[1]);
        _slot_pointers.emplace_back(&_slots[2]);
        _slot_pointers.emplace_back(&_slots[3]);

        _slot_cid_map.emplace(0, 0);
        _slot_cid_map.emplace(1, 1);
        _slot_cid_map.emplace(2, 2);
        _slot_cid_map.emplace(3, 3);

        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
        _version = 1;

        const char* stress = std::getenv("STARROCKS_LAKE_PK_STRESS");
        _stress = stress != nullptr && std::string_view(stress) == "1";
    }

    void init_generator() {
        // The test body sets the seed. Construct the generator here so both the fixed seed and the logged
        // random seed actually drive the sequence. Preserve the key-to-batch ratio in the small fixture.
        const bool separate_sort_key = GetParam().separate_sort_key;
        _random_generator =
                std::make_unique<DeterRandomGenerator<int, PICT_OP>>(key_count(), batch_size(), _seed, 0, INT64_MAX);
        std::vector<WeightedItem<PICT_OP>> items;
        items.emplace_back(PICT_OP::UPSERT, 28);
        items.emplace_back(PICT_OP::DELETE, 15);
        items.emplace_back(PICT_OP::GET, 5);
        items.emplace_back(PICT_OP::COMPACT, 10);
        items.emplace_back(PICT_OP::RELOAD, 10);
        items.emplace_back(PICT_OP::UPSERT_WITH_BATCH_PUB, 17);
        if (!separate_sort_key) {
            // Partial updates are not supported on a separate-sort-key table when the partial columns
            // ({c0, c1}) do not cover the sort key (ROW mode) or touch a sort-key column (COLUMN mode),
            // and they never take the load-spill / unsort-SST path under test anyway
            // (should_enable_load_spill disables spilling for partial updates). Skip them for the
            // ORDER BY != PK variant; the remaining ops fully drive the separate-sort-key write path.
            items.emplace_back(PICT_OP::PARTIAL_UPDATE_ROW, 5);
            items.emplace_back(PICT_OP::PARTIAL_UPDATE_COLUMN, 5);
        }
        items.emplace_back(PICT_OP::CONDITION_UPDATE, 5);
        items.emplace_back(PICT_OP::MIXED_UPSERT_DELETE, 17);
        _random_op_selector = std::make_unique<WeightedRandomOpSelector<int, PICT_OP>>(_random_generator.get(), items);
        _io_failure_generator =
                std::make_unique<IOFailureGenerator<int, PICT_OP>>(_random_generator.get(), io_failure_percent);
        _replayer = std::make_unique<Replayer>();
    }

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        StorageEnv::GetInstance()->parallel_compact_mgr()->TEST_set_tablet_mgr(_tablet_mgr.get());
        _old_l0_size = config::l0_max_mem_usage;
        config::l0_max_mem_usage = key_count() * (sizeof(int) + sizeof(uint64_t) * 2) / 10;
        _old_memtable_size = config::write_buffer_size;
        config::write_buffer_size = batch_size() * (sizeof(int) * 2) / MaxUpsert;
        _old_slow_log_ms = config::lake_publish_version_slow_log_ms;
        _old_minor_compaction = config::enable_pindex_minor_compaction;
        config::lake_publish_version_slow_log_ms = 0;
        config::enable_pindex_minor_compaction = false;
        _old_enable_pk_strict_memcheck = config::enable_pk_strict_memcheck;
        config::enable_pk_strict_memcheck = false;
        _old_pk_index_eager_build_threshold_bytes = config::pk_index_eager_build_threshold_bytes;
        config::pk_index_eager_build_threshold_bytes = 1;
        _old_pk_index_parallel_execution_min_rows = config::pk_index_parallel_execution_min_rows;
        config::pk_index_parallel_execution_min_rows = 128;
        _old_pk_index_parallel_compaction_task_split_threshold_bytes =
                config::pk_index_parallel_compaction_task_split_threshold_bytes;
        // Small daily SSTables also need to cross the parallel split threshold.
        config::pk_index_parallel_compaction_task_split_threshold_bytes = _stress ? 4 * 1024 * 1024 : 4 * 1024;
        // Preserve in-transaction upsert/delete order so the Replayer (which replays ops in write order)
        // matches the tablet -- required for the interleaved mixed_upsert_delete_op (delete-then-upsert).
        // Both the serial (non-spill) and op-aware spill merge paths honor it.
        _old_lake_enable_pk_preserve_txn_delete_order = config::lake_enable_pk_preserve_txn_delete_order;
        config::lake_enable_pk_preserve_txn_delete_order = true;
    }

    void TearDown() override {
        config::lake_enable_pk_preserve_txn_delete_order = _old_lake_enable_pk_preserve_txn_delete_order;
        (void)fs::remove_all(kTestGroupPath);
        config::lake_publish_version_slow_log_ms = _old_slow_log_ms;
        config::enable_pindex_minor_compaction = _old_minor_compaction;
        config::l0_max_mem_usage = _old_l0_size;
        config::write_buffer_size = _old_memtable_size;
        config::enable_pk_strict_memcheck = _old_enable_pk_strict_memcheck;
        config::pk_index_eager_build_threshold_bytes = _old_pk_index_eager_build_threshold_bytes;
        config::pk_index_parallel_execution_min_rows = _old_pk_index_parallel_execution_min_rows;
        config::pk_index_parallel_compaction_task_split_threshold_bytes =
                _old_pk_index_parallel_compaction_task_split_threshold_bytes;
    }

    std::shared_ptr<TabletMetadataPB> generate_tablet_metadata(KeysType keys_type, bool separate_sort_key = false) {
        auto metadata = std::make_shared<TabletMetadata>();
        metadata->set_id(next_id());
        metadata->set_version(1);
        metadata->set_cumulative_point(0);
        metadata->set_next_rowset_id(1);
        //
        //  | column | type | KEY | NULL | SORTKEY(when separate) |
        //  +--------+------+-----+------+------------------------+
        //  |   c0   |  STRING | YES |  NO  |          NO          |
        //  |   c1   |  INT | NO  |  NO  |          YES         |
        //  |   c2   |  INT | NO  |  NO  |          YES         |
        auto schema = metadata->mutable_schema();
        schema->set_keys_type(keys_type);
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        {
            c0->set_unique_id(next_id());
            c0->set_name("c0");
            c0->set_type("VARCHAR");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
            c0->set_length(3200);
        }
        auto c1 = schema->add_column();
        {
            c1->set_unique_id(next_id());
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
            c1->set_aggregation(keys_type == DUP_KEYS ? "NONE" : "REPLACE");
        }
        auto c2 = schema->add_column();
        {
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_aggregation(keys_type == DUP_KEYS ? "NONE" : "REPLACE");
        }
        if (separate_sort_key) {
            // ORDER BY (c1, c2) while the primary key is c0, so the sort key differs from the primary
            // key. num_short_key_columns stays 1 (the short key is the c1 prefix of the sort key).
            schema->add_sort_key_idxes(1);
            schema->add_sort_key_idxes(2);
        }
        return metadata;
    }

    std::pair<ChunkPtr, std::vector<uint32_t>> gen_upsert_data(bool is_upsert) {
        const size_t chunk_size = next_chunk_size();
        std::vector<std::vector<int>> cols(3);
        std::vector<std::string> key_col_str;
        std::vector<Slice> key_col;
        std::vector<uint8_t> v3(chunk_size, is_upsert ? TOpType::UPSERT : TOpType::DELETE);
        _random_generator->random_cols(chunk_size, &cols);
        for (size_t i = 0; i < chunk_size; i++) {
            key_col_str.emplace_back(std::to_string(cols[0][i]));
        }
        for (const auto& s : key_col_str) {
            key_col.emplace_back(s);
        }

        auto c0 = BinaryColumn::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        auto c3 = Int8Column::create();
        c0->append_strings(key_col.data(), key_col.size());
        c1->append_numbers(cols[1].data(), cols[1].size() * sizeof(int));
        c2->append_numbers(cols[2].data(), cols[2].size() * sizeof(int));
        c3->append_numbers(v3.data(), v3.size() * sizeof(uint8_t));
        auto indexes = std::vector<uint32_t>(chunk_size);
        for (uint32_t i = 0; i < chunk_size; i++) {
            indexes[i] = i;
        }
        return {std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(c2), std::move(c3)},
                                        _slot_cid_map),
                std::move(indexes)};
    }

    std::pair<ChunkPtr, std::vector<uint32_t>> gen_partial_update_data() {
        const size_t chunk_size = next_chunk_size();
        std::vector<std::vector<int>> cols(2);
        std::vector<std::string> key_col_str;
        std::vector<Slice> key_col;
        std::vector<uint8_t> v3(chunk_size, TOpType::UPSERT);
        _random_generator->random_cols(chunk_size, &cols);
        for (size_t i = 0; i < chunk_size; i++) {
            key_col_str.emplace_back(std::to_string(cols[0][i]));
        }
        for (const auto& s : key_col_str) {
            key_col.emplace_back(s);
        }

        auto c0 = BinaryColumn::create();
        auto c1 = Int32Column::create();
        c0->append_strings(key_col.data(), key_col.size());
        c1->append_numbers(cols[1].data(), cols[1].size() * sizeof(int));
        auto indexes = std::vector<uint32_t>(chunk_size);
        for (uint32_t i = 0; i < chunk_size; i++) {
            indexes[i] = i;
        }
        return {std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1)}, _slot_cid_map), std::move(indexes)};
    }

    // 5% chance to force index memtable flush
    std::unique_ptr<ConfigResetGuard<int64_t>> random_force_index_mem_flush() {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_flush_guard;
        uint32_t r = _random_generator->random() % 100;
        if (r < 5) {
            // 5% chance to force index memtable flush
            force_flush_guard = std::make_unique<ConfigResetGuard<int64_t>>(&config::l0_max_mem_usage, 1);
        }
        return force_flush_guard;
    }

    ChunkPtr read(int64_t tablet_id, int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto ret = ChunkFactory::new_chunk(*_schema, 128);
        while (true) {
            auto tmp = ChunkFactory::new_chunk(*_schema, 128);
            auto st = reader->get_next(tmp.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            ret->append(*tmp);
        }
        return ret;
    }

    Status upsert_op() {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_index_mem_flush_guard = random_force_index_mem_flush();
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_allow_separate_sort_key_spill(_allow_spill)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        RETURN_IF_ERROR(delta_writer->open());
        size_t upsert_size = write_count();
        for (int i = 0; i < upsert_size; i++) {
            auto chunk_index = gen_upsert_data(true);
            RETURN_IF_ERROR(
                    delta_writer->write(*(chunk_index.first), chunk_index.second.data(), chunk_index.second.size()));
            _replayer->upsert(chunk_index.first);
        }
        size_t delete_size = write_count();
        for (int i = 0; i < delete_size; i++) {
            auto chunk_index = gen_upsert_data(false);
            RETURN_IF_ERROR(
                    delta_writer->write(*(chunk_index.first), chunk_index.second.data(), chunk_index.second.size()));
            _replayer->erase(chunk_index.first);
        }
        RETURN_IF_ERROR(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), _version + 1, txn_id));
        _version++;
        return Status::OK();
    }

    // Build a delete chunk that reuses the first `count` keys of `src` (an upsert chunk), so a delete
    // targets keys that were just upserted in the same transaction.
    std::pair<ChunkPtr, std::vector<uint32_t>> gen_delete_from(const ChunkPtr& src, size_t count) {
        count = std::min<size_t>(count, static_cast<size_t>(src->num_rows()));
        std::vector<std::string> key_strs;
        std::vector<Slice> key_col;
        std::vector<int> c1v(count);
        std::vector<int> c2v(count);
        std::vector<uint8_t> ops(count, TOpType::DELETE);
        key_strs.reserve(count);
        for (size_t i = 0; i < count; i++) {
            key_strs.emplace_back(src->columns()[0]->get(i).get_slice().to_string());
            c1v[i] = src->columns()[1]->get(i).get_int32();
            c2v[i] = src->columns()[2]->get(i).get_int32();
        }
        for (const auto& s : key_strs) {
            key_col.emplace_back(s);
        }
        auto c0 = BinaryColumn::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        auto c3 = Int8Column::create();
        c0->append_strings(key_col.data(), key_col.size());
        c1->append_numbers(c1v.data(), c1v.size() * sizeof(int));
        c2->append_numbers(c2v.data(), c2v.size() * sizeof(int));
        c3->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));
        auto indexes = std::vector<uint32_t>(count);
        for (uint32_t i = 0; i < count; i++) {
            indexes[i] = i;
        }
        return {std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(c2), std::move(c3)},
                                        _slot_cid_map),
                std::move(indexes)};
    }

    // Apply a random INTERLEAVED sequence of upserts and deletes over a small pool of key sets within one
    // transaction, so a given key may be upserted, deleted, and re-upserted in any order. This exercises
    // in-transaction order preservation in both directions: a delete followed by a re-upsert of the same
    // key must keep the row, and an upsert followed by a delete must drop it. With
    // lake_enable_pk_preserve_txn_delete_order on (set in SetUp) and load spill on by default, this runs
    // through the op-aware spill merge. The Replayer replays the ops in write order, so any path that
    // resolves them out of order is caught.
    Status mixed_upsert_delete_op() {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_index_mem_flush_guard = random_force_index_mem_flush();
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_allow_separate_sort_key_spill(_allow_spill)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        RETURN_IF_ERROR(delta_writer->open());
        // A pool of fresh key sets to interleave over; reusing them forces upserts and deletes to hit the
        // same keys, so their in-transaction order actually matters.
        size_t pool_size =
                _scripted ? 1 : std::max<size_t>(static_cast<size_t>(_random_generator->random() % MaxUpsert), 1);
        std::vector<ChunkPtr> key_pool;
        for (size_t i = 0; i < pool_size; i++) {
            key_pool.emplace_back(gen_upsert_data(true).first);
        }
        // At least 2 steps so an interleaving actually occurs.
        // Use the same keys for upsert, delete and re-upsert in the scripted transaction.
        size_t steps =
                _scripted ? 3 : std::max<size_t>(static_cast<size_t>(_random_generator->random() % (MaxUpsert * 2)), 2);
        for (size_t s = 0; s < steps; s++) {
            const auto& base = key_pool[_random_generator->random() % key_pool.size()];
            if (base->num_rows() == 0) {
                continue;
            }
            if (_scripted ? s != 1 : (_random_generator->random() % 2) == 0) {
                // Upsert the pool chunk's keys.
                std::vector<uint32_t> indexes(base->num_rows());
                for (uint32_t i = 0; i < base->num_rows(); i++) {
                    indexes[i] = i;
                }
                RETURN_IF_ERROR(delta_writer->write(*base, indexes.data(), indexes.size()));
                _replayer->upsert(base);
            } else {
                // Delete the pool chunk's keys.
                auto chunk_index = gen_delete_from(base, base->num_rows());
                RETURN_IF_ERROR(delta_writer->write(*(chunk_index.first), chunk_index.second.data(),
                                                    chunk_index.second.size()));
                _replayer->erase(chunk_index.first);
            }
        }
        RETURN_IF_ERROR(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), _version + 1, txn_id));
        _version++;
        return Status::OK();
    }

    Status partial_update_op(PartialUpdateMode mode) {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_index_mem_flush_guard = random_force_index_mem_flush();
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_partial_slot_pointers)
                                                   .set_partial_update_mode(mode)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        RETURN_IF_ERROR(delta_writer->open());
        size_t upsert_size = write_count();
        for (int i = 0; i < upsert_size; i++) {
            auto chunk_index = gen_partial_update_data();
            RETURN_IF_ERROR(
                    delta_writer->write(*(chunk_index.first), chunk_index.second.data(), chunk_index.second.size()));
            if (mode == PartialUpdateMode::ROW_MODE) {
                // upsert
                _replayer->partial_upsert(chunk_index.first);
            } else {
                // update
                _replayer->partial_update(chunk_index.first);
            }
        }
        RETURN_IF_ERROR(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), _version + 1, txn_id));
        _version++;
        return Status::OK();
    }

    Status condition_update() {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_index_mem_flush_guard = random_force_index_mem_flush();
        auto txn_id = next_id();
        // c2 as merge_condition
        std::string merge_condition = "c2";
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_allow_separate_sort_key_spill(_allow_spill)
                                                   .set_merge_condition(merge_condition)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        RETURN_IF_ERROR(delta_writer->open());
        size_t upsert_size = write_count();
        for (int i = 0; i < upsert_size; i++) {
            auto chunk_index = gen_upsert_data(true);
            RETURN_IF_ERROR(
                    delta_writer->write(*(chunk_index.first), chunk_index.second.data(), chunk_index.second.size()));
            _replayer->condition_update(chunk_index.first, merge_condition);
        }
        RETURN_IF_ERROR(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), _version + 1, txn_id));
        _version++;
        return Status::OK();
    }

    Status upsert_with_batch_pub_op() {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_index_mem_flush_guard = random_force_index_mem_flush();
        size_t batch_cnt =
                _scripted ? 2 : std::max<size_t>(static_cast<size_t>(_random_generator->random() % MaxBatchCnt), 1);
        std::vector<int64_t> txn_ids;
        for (int i = 0; i < batch_cnt; i++) {
            auto txn_id = next_id();
            txn_ids.emplace_back(txn_id);
            ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                       .set_tablet_manager(_tablet_mgr.get())
                                                       .set_tablet_id(_tablet_metadata->id())
                                                       .set_txn_id(txn_id)
                                                       .set_partition_id(_partition_id)
                                                       .set_mem_tracker(_mem_tracker.get())
                                                       .set_schema_id(_tablet_schema->id())
                                                       .set_slot_descriptors(&_slot_pointers)
                                                       .set_allow_separate_sort_key_spill(_allow_spill)
                                                       .set_profile(&_dummy_runtime_profile)
                                                       .build());
            RETURN_IF_ERROR(delta_writer->open());
            size_t upsert_size = write_count();
            for (int i = 0; i < upsert_size; i++) {
                auto chunk_index = gen_upsert_data(true);
                RETURN_IF_ERROR(delta_writer->write(*(chunk_index.first), chunk_index.second.data(),
                                                    chunk_index.second.size()));
                _replayer->upsert(chunk_index.first);
            }
            size_t delete_size = write_count();
            for (int i = 0; i < delete_size; i++) {
                auto chunk_index = gen_upsert_data(false);
                RETURN_IF_ERROR(delta_writer->write(*(chunk_index.first), chunk_index.second.data(),
                                                    chunk_index.second.size()));
                _replayer->erase(chunk_index.first);
            }
            RETURN_IF_ERROR(delta_writer->finish_with_txnlog());
            delta_writer->close();
        }
        // Batch Publish version
        auto new_version = _version + batch_cnt;
        RETURN_IF_ERROR(batch_publish(_tablet_metadata->id(), _version, new_version, txn_ids).status());
        _version = new_version;
        return Status::OK();
    }

    Status delete_op() {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_index_mem_flush_guard = random_force_index_mem_flush();
        auto chunk_index = gen_upsert_data(false);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_allow_separate_sort_key_spill(_allow_spill)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        RETURN_IF_ERROR(delta_writer->open());
        RETURN_IF_ERROR(
                delta_writer->write(*(chunk_index.first), chunk_index.second.data(), chunk_index.second.size()));
        RETURN_IF_ERROR(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), _version + 1, txn_id));
        _version++;
        _replayer->erase(chunk_index.first);
        return Status::OK();
    }

    Status compact_op() {
        std::unique_ptr<ConfigResetGuard<int64_t>> force_index_mem_flush_guard = random_force_index_mem_flush();
        auto txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, _tablet_metadata->id(), _version, false,
                                                                    false, nullptr);
        ASSIGN_OR_RETURN(auto task, _tablet_mgr->compact(task_context.get()));
        RETURN_IF_ERROR(task->execute(CompactionTask::kNoCancelFn));
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), _version + 1, txn_id));
        _version++;
        return Status::OK();
    }

    Status reload_op() {
        if (!_primary_key_mgr->try_remove_primary_index_cache(_tablet_metadata->id())) {
            return Status::InternalError("try_remove_primary_index_cache");
        }
        if (_scripted) {
            // Smaller workloads can fit entirely in the metadata cache. Force a cold read before the warm GET.
            const auto path = _tablet_mgr->tablet_metadata_location(_tablet_metadata->id(), _version);
            const auto key = MetacacheKey::tablet_metadata(path);
            _tablet_mgr->metacache()->erase(key);
            RETURN_IF_ERROR(get_op());
            auto cached = _tablet_mgr->metacache()->lookup_tablet_metadata(key);
            if (!cached || cached->id() != _tablet_metadata->id() || cached->version() != _version) {
                return Status::InternalError("expected tablet metadata cache refill after reload");
            }
        }
        return Status::OK();
    }

    Status get_op() {
        auto chunk = read(_tablet_metadata->id(), _version);
        if (!_replayer->check(chunk)) {
            LOG(FATAL) << "consistency check fail! seed : " << _seed;
        }
        return Status::OK();
    }

    Status run_random_tests() {
        init_generator();
        // Cover each supported operation even on slow machines. Check both the mixed transaction and
        // the result of compaction and index eviction before starting randomized fault injection.
        std::vector<PICT_OP> sequence{UPSERT, DELETE, UPSERT_WITH_BATCH_PUB, MIXED_UPSERT_DELETE, GET};
        if (!GetParam().separate_sort_key) {
            sequence.push_back(PARTIAL_UPDATE_ROW);
            sequence.push_back(PARTIAL_UPDATE_COLUMN);
        }
        sequence.insert(sequence.end(), {CONDITION_UPDATE, COMPACT, RELOAD, GET});
        constexpr size_t kRandomOps = 12;
        if (!_stress) {
            // A short random tail can miss every 3% injection. Commit one transaction, fail the next
            // write and verify that the committed rows are still readable.
            _scripted = true;
            RETURN_IF_ERROR(upsert_op());
            _replayer->commit();
            RETURN_IF_ERROR(get_op());
            Status failed;
            {
                IOFailureGuard guard;
                failed = upsert_op();
            }
            _replayer->abort();
            if (failed.ok() || failed.to_string().find("injected") == std::string::npos) {
                return Status::InternalError("expected an injected write failure: " + failed.to_string());
            }
            RETURN_IF_ERROR(get_op());
        }
        const auto deadline = time(nullptr) + 50;
        for (size_t i = 0; _stress ? time(nullptr) <= deadline : i < sequence.size() + kRandomOps; ++i) {
            _scripted = !_stress && i < sequence.size();
            auto io_failure_guard = _scripted ? nullptr : _io_failure_generator->generate();
            auto op = _scripted ? sequence[i] : _random_op_selector->select();
            auto st = Status::OK();
            switch (op) {
            case UPSERT:
                st = upsert_op();
                break;
            case DELETE:
                st = delete_op();
                break;
            case GET:
                st = get_op();
                break;
            case COMPACT:
                st = compact_op();
                break;
            case RELOAD:
                st = reload_op();
                break;
            case UPSERT_WITH_BATCH_PUB:
                st = upsert_with_batch_pub_op();
                break;
            case PARTIAL_UPDATE_ROW:
                st = partial_update_op(PartialUpdateMode::ROW_MODE);
                break;
            case PARTIAL_UPDATE_COLUMN:
                st = partial_update_op(PartialUpdateMode::COLUMN_UPDATE_MODE);
                break;
            case CONDITION_UPDATE:
                st = condition_update();
                break;
            case MIXED_UPSERT_DELETE:
                st = mixed_upsert_delete_op();
                break;
            default:
                break;
            }
            if (io_failure_guard != nullptr) {
                // failure inject
                if (st.ok()) {
                    _replayer->commit();
                } else {
                    _replayer->abort();
                }
            } else {
                // No failure inject
                if (st.ok()) {
                    _replayer->commit();
                } else {
                    _replayer->abort();
                    return st;
                }
            }
        }
        // check at last.
        return get_op();
    }

protected:
    constexpr static const char* const kTestGroupPath = "test_lake_primary_key_consistency";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
    const bool _allow_spill = GetParam().allow_separate_sort_key_spill;
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    std::vector<SlotDescriptor> _partial_slots;
    std::vector<SlotDescriptor*> _partial_slot_pointers;
    Chunk::SlotHashMap _slot_cid_map;
    int64_t _version = 0;
    RuntimeProfile _dummy_runtime_profile{"dummy"};

    int64_t _old_slow_log_ms = 0;
    bool _old_minor_compaction = false;
    int _seed = 0;
    // Set STARROCKS_LAKE_PK_STRESS=1 for the full-size, 50-second randomized workload.
    bool _stress = false;
    bool _scripted = false;
    int64_t batch_size() const { return _stress ? MaxN : 512; }
    int64_t key_count() const { return _stress ? MaxNumber : batch_size() * (MaxNumber / MaxN); }
    int64_t next_chunk_size() const { return _scripted ? batch_size() : _random_generator->random_n(); }
    size_t write_count() const { return _scripted ? 2 : _random_generator->random() % MaxUpsert; }
    std::unique_ptr<DeterRandomGenerator<int, PICT_OP>> _random_generator;
    std::unique_ptr<WeightedRandomOpSelector<int, PICT_OP>> _random_op_selector;
    std::unique_ptr<IOFailureGenerator<int, PICT_OP>> _io_failure_generator;
    std::unique_ptr<Replayer> _replayer;

    int64_t _old_l0_size = 0;
    int64_t _old_memtable_size = 0;
    bool _old_enable_pk_strict_memcheck = false;
    int64_t _old_pk_index_eager_build_threshold_bytes = 0;
    int64_t _old_pk_index_parallel_execution_min_rows = 0;
    int64_t _old_pk_index_parallel_compaction_task_split_threshold_bytes = 0;
    bool _old_lake_enable_pk_preserve_txn_delete_order = false;
};

TEST_P(LakePrimaryKeyConsistencyTest, test_local_pk_consistency) {
    _seed = 1719499276; // seed
    LOG(INFO) << "LakePrimaryKeyConsistencyTest begin, seed : " << _seed;
    auto st = run_random_tests();
    if (!st.ok()) {
        LOG(FATAL) << "run_random_tests fail, st : " << st << " seed : " << _seed;
    }
}

TEST_P(LakePrimaryKeyConsistencyTest, test_random_seed_pk_consistency) {
    _seed = time(nullptr); // use current ts as seed
    LOG(INFO) << "LakePrimaryKeyConsistencyTest begin, seed : " << _seed;
    auto st = run_random_tests();
    if (!st.ok()) {
        LOG(FATAL) << "run_random_tests fail, st : " << st << " seed : " << _seed;
    }
}

INSTANTIATE_TEST_SUITE_P(
        LakePrimaryKeyConsistencyTest, LakePrimaryKeyConsistencyTest,
        ::testing::Values(PrimaryKeyParam{.persistent_index_type = PersistentIndexTypePB::CLOUD_NATIVE},
                          // ORDER BY != PK: separate sort key (c1, c2) exercises the
                          // load-spill + unsort-SST-writer + op-aware merge path.
                          PrimaryKeyParam{.persistent_index_type = PersistentIndexTypePB::CLOUD_NATIVE,
                                          .separate_sort_key = true,
                                          .allow_separate_sort_key_spill = true},
                          // ORDER BY != PK, with a segment per flush, as while the nodes run different versions.
                          PrimaryKeyParam{.persistent_index_type = PersistentIndexTypePB::CLOUD_NATIVE,
                                          .separate_sort_key = true}));

} // namespace starrocks::lake
