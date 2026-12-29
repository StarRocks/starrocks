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

#include <gtest/gtest.h>
#include <unistd.h>

#include <ctime>
#include <map>
#include <optional>
#include <random>
#include <set>

#include "column/chunk.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config.h"
#include "common/logging.h"
#include "fs/bundle_file.h"
#include "fs/fs_util.h"
#include "fs/key_cache.h"
#include "storage/chunk_helper.h"
#include "storage/datum_variant.h"
#include "storage/del_vector.h"
#include "storage/lake/compaction_policy.h"
#include "storage/lake/compaction_task.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/join_path.h"
#include "storage/lake/lake_persistent_index.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_reshard.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/lake/transactions.h"
#include "storage/rowset/segment_iterator.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/tablet_schema.h"
#include "storage/types.h"
#include "storage/variant_tuple.h"
#include "testutil/assert.h"
#include "testutil/id_generator.h"
#include "util/defer_op.h"
#include "util/starrocks_metrics.h"
#include "util/trace.h"

namespace starrocks::lake {

class LakePrimaryKeyPublishTest : public TestBase, testing::WithParamInterface<PrimaryKeyParam> {
public:
    LakePrimaryKeyPublishTest() : TestBase(kTestGroupPath) {
        _tablet_metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
        _tablet_metadata->set_enable_persistent_index(GetParam().enable_persistent_index);
        _tablet_metadata->set_persistent_index_type(GetParam().persistent_index_type);

        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(1, "c1", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(2, "__op", TypeDescriptor{LogicalType::TYPE_INT});
        _slot_pointers.emplace_back(&_slots[0]);
        _slot_pointers.emplace_back(&_slots[1]);
        _slot_pointers.emplace_back(&_slots[2]);

        _slot_cid_map.emplace(0, 0);
        _slot_cid_map.emplace(1, 1);
        _slot_cid_map.emplace(2, 2);

        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

        // add encryption keys
        EncryptionKeyPB pb;
        pb.set_id(EncryptionKey::DEFAULT_MASTER_KYE_ID);
        pb.set_type(EncryptionKeyTypePB::NORMAL_KEY);
        pb.set_algorithm(EncryptionAlgorithmPB::AES_128);
        pb.set_plain_key("0000000000000000");
        std::unique_ptr<EncryptionKey> root_encryption_key = EncryptionKey::create_from_pb(pb).value();
        auto val_st = root_encryption_key->generate_key();
        EXPECT_TRUE(val_st.ok());
        std::unique_ptr<EncryptionKey> encryption_key = std::move(val_st.value());
        encryption_key->set_id(2);
        KeyCache::instance().add_key(root_encryption_key);
        KeyCache::instance().add_key(encryption_key);
    }

    void SetUp() override {
        config::enable_transparent_data_encryption = GetParam().enable_transparent_data_encryption;
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        ExecEnv::GetInstance()->parallel_compact_mgr()->TEST_set_tablet_mgr(_tablet_mgr.get());
    }

    void TearDown() override {
        // check primary index cache's ref
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        (void)fs::remove_all(kTestGroupPath);
        config::enable_transparent_data_encryption = false;
    }

    ChunkPtr gen_data(int64_t chunk_size, int shift, bool random_shuffle, bool upsert) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        std::vector<uint8_t> v2(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i + shift * chunk_size;
        }
        if (random_shuffle) {
            auto rng = std::default_random_engine{};
            std::shuffle(v0.begin(), v0.end(), rng);
        }
        for (int i = 0; i < chunk_size; i++) {
            v1[i] = v0[i] * 3;
        }
        for (int i = 0; i < chunk_size; i++) {
            v2[i] = upsert ? TOpType::UPSERT : TOpType::DELETE;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int8Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        c2->append_numbers(v2.data(), v2.size() * sizeof(uint8_t));
        return std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(c2)}, _slot_cid_map);
    }

    std::pair<ChunkPtr, std::vector<uint32_t>> gen_data_and_index(int64_t chunk_size, int shift, bool random_shuffle,
                                                                  bool upsert) {
        auto chunk = gen_data(chunk_size, shift, random_shuffle, upsert);
        auto indexes = std::vector<uint32_t>(chunk->num_rows());
        for (uint32_t i = 0, n = chunk->num_rows(); i < n; i++) {
            indexes[i] = i;
        }
        return {std::move(chunk), std::move(indexes)};
    }

    StatusOr<ChunkPtr> read(int64_t tablet_id, int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto ret = ChunkHelper::new_chunk(*_schema, 128);
        while (true) {
            auto tmp = ChunkHelper::new_chunk(*_schema, 128);
            auto st = reader->get_next(tmp.get());
            if (st.is_end_of_file()) {
                break;
            }
            if (!st.ok()) {
                return st;
            }
            ret->append(*tmp);
        }
        return ret;
    }

    // Put |num| unused indexes of |entry_size| bytes each into the primary index cache, keyed after the tablet
    // under test, oldest first.
    void fill_index_cache(int num, size_t entry_size) {
        auto& index_cache = _update_mgr->index_cache();
        for (int i = 0; i < num; i++) {
            auto* entry = index_cache.get_or_create(_tablet_metadata->id() + 1 + i);
            index_cache.update_object_size(entry, entry_size);
            index_cache.release(entry);
        }
    }

    int64_t read_rows(int64_t tablet_id, int64_t version) {
        auto chunk = read(tablet_id, version);
        return chunk.value()->num_rows();
    }

    int64_t write_single_upsert_txn(int64_t tablet_id, int32_t key, int32_t value) {
        auto keys = Int32Column::create();
        auto values = Int32Column::create();
        auto ops = Int8Column::create();
        keys->append(key);
        values->append(value);
        ops->append(TOpType::UPSERT);
        auto chunk =
                std::make_shared<Chunk>(Columns{std::move(keys), std::move(values), std::move(ops)}, _slot_cid_map);
        std::vector<uint32_t> indexes = {0};
        const int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_mgr.get())
                                             .set_tablet_id(tablet_id)
                                             .set_txn_id(txn_id)
                                             .set_partition_id(_partition_id)
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_schema_id(_tablet_schema->id())
                                             .set_slot_descriptors(&_slot_pointers)
                                             .set_profile(&_dummy_runtime_profile)
                                             .build());
        CHECK_OK(writer->open());
        CHECK_OK(writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(writer->finish_with_txnlog());
        writer->close();
        return txn_id;
    }

    IndexValue prepare_and_point_get(const TabletMetadataPtr& metadata, int64_t version, int32_t key) {
        Tablet tablet(_tablet_mgr.get(), metadata->id());
        auto mutable_metadata = std::make_shared<TabletMetadata>(*metadata);
        MetaFileBuilder builder(tablet, mutable_metadata);
        _update_mgr->lock_shard_pk_index_shard(metadata->id());
        std::unique_ptr<std::lock_guard<std::shared_timed_mutex>> write_guard;
        ASSIGN_OR_ABORT(auto* entry,
                        _update_mgr->prepare_primary_index(metadata, &builder, version, version, write_guard));
        EXPECT_EQ(2, entry->get_ref());
        auto keys = Int32Column::create();
        keys->append(key);
        std::vector<uint64_t> values(keys->size(), NullIndexValue);
        EXPECT_OK(entry->value().get(*keys, &values));
        EXPECT_EQ(1, values.size());
        const IndexValue result(values.empty() ? NullIndexValue : values[0]);
        write_guard.reset();
        _update_mgr->release_primary_index_cache(entry);
        _update_mgr->unlock_shard_pk_index_shard(metadata->id());
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(metadata->id(), 1));
        return result;
    }

    IndexValue cached_point_get(int64_t tablet_id, int32_t key) {
        auto* entry = _update_mgr->index_cache().get(tablet_id);
        CHECK(entry != nullptr);
        CHECK_EQ(2, entry->get_ref());
        auto guard = entry->value().fetch_guard();
        auto keys = Int32Column::create();
        keys->append(key);
        std::vector<uint64_t> values(keys->size(), NullIndexValue);
        CHECK_OK(entry->value().get(*keys, &values));
        CHECK_EQ(1, values.size());
        const IndexValue result(values[0]);
        guard.reset();
        _update_mgr->release_primary_index_cache(entry);
        CHECK(_update_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        return result;
    }

    struct VisibleOracle {
        int64_t row_count = 0;
        int64_t pk_occurrences = 0;
        std::set<int32_t> distinct_keys;
        std::optional<int32_t> target_value;
    };

    VisibleOracle visible_oracle(int64_t tablet_id, int64_t version, int32_t key) {
        ASSIGN_OR_ABORT(auto chunk, read(tablet_id, version));
        VisibleOracle oracle;
        oracle.row_count = chunk->num_rows();
        for (size_t row = 0; row < chunk->num_rows(); ++row) {
            const auto pk = chunk->get(row)[0].get_int32();
            oracle.distinct_keys.insert(pk);
            if (pk == key) {
                ++oracle.pk_occurrences;
                oracle.target_value = chunk->get(row)[1].get_int32();
            }
        }
        return oracle;
    }

    static std::vector<int32_t> key_range(int32_t first, int32_t count) {
        std::vector<int32_t> keys(count);
        std::iota(keys.begin(), keys.end(), first);
        return keys;
    }

    // A load of |keys| in this order, each upserted with value key * 3, or deleted when |upsert| is false.
    ChunkPtr keys_chunk(const std::vector<int32_t>& keys, bool upsert = true) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto ops = Int8Column::create();
        for (int32_t key : keys) {
            c0->append(key);
            c1->append(key * 3);
            ops->append(upsert ? TOpType::UPSERT : TOpType::DELETE);
        }
        return std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(ops)}, _slot_cid_map);
    }

    // Writes |chunk|, of columns c0, c1 and __op, as a load and returns its txn id.
    int64_t write_load(int64_t tablet_id, const ChunkPtr& chunk) {
        std::vector<uint32_t> indexes(chunk->num_rows());
        std::iota(indexes.begin(), indexes.end(), 0);
        const int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_mgr.get())
                                             .set_tablet_id(tablet_id)
                                             .set_txn_id(txn_id)
                                             .set_partition_id(_partition_id)
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_schema_id(_tablet_schema->id())
                                             .set_slot_descriptors(&_slot_pointers)
                                             .set_profile(&_dummy_runtime_profile)
                                             .build());
        CHECK_OK(writer->open());
        CHECK_OK(writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(writer->finish_with_txnlog());
        writer->close();
        return txn_id;
    }

    // Starts a compaction of the tablet at |version|: it reads its inputs now, and the txn returned commits it.
    int64_t start_compaction(int64_t tablet_id, int64_t version) {
        ConfigResetGuard<int64_t> min_input_guard(&config::lake_pk_compaction_min_input_segments, 1);
        const int64_t txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        CHECK_OK(task->execute(CompactionTask::kNoCancelFn));
        return txn_id;
    }

    // Plans a merge of the primary key index sstables at |version|, as CloudNativeIndexCompactionTask does, and
    // stores its txn log without publishing it.
    std::shared_ptr<TxnLogPB> plan_index_compaction(int64_t tablet_id, int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto log = std::make_shared<TxnLogPB>();
        log->set_tablet_id(tablet_id);
        log->set_txn_id(next_id());
        CHECK_OK(LakePersistentIndex::parallel_major_compact(ExecEnv::GetInstance()->parallel_compact_mgr(),
                                                             _tablet_mgr.get(), metadata, log.get()));
        CHECK_GT(log->op_compaction().input_sstables_size(), 0);
        CHECK_OK(_tablet_mgr->put_txn_log(log));
        return log;
    }

    // Plans what the parallel compaction's move path makes of the fileset |fileset_id| at |version|: its sstables,
    // kept as they are under a new fileset id. With |delvec_page|, every moved sstable carries that delete vector page,
    // as a moved sstable keeps its input's.
    std::shared_ptr<TxnLogPB> plan_move(int64_t tablet_id, int64_t version, const UniqueId& fileset_id,
                                        const DelvecPagePB* delvec_page = nullptr) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto log = std::make_shared<TxnLogPB>();
        log->set_tablet_id(tablet_id);
        log->set_txn_id(next_id());
        auto* op = log->mutable_op_compaction();
        const auto new_fileset_id = UniqueId::gen_uid().to_proto();
        for (const auto& sstable : metadata->sstable_meta().sstables()) {
            if (UniqueId(sstable.fileset_id()) != fileset_id) {
                continue;
            }
            CHECK(sstable.has_range());
            auto* input = op->add_input_sstables();
            input->CopyFrom(sstable);
            auto* output = op->add_output_sstables();
            output->CopyFrom(sstable);
            output->mutable_fileset_id()->CopyFrom(new_fileset_id);
            if (delvec_page != nullptr) {
                input->mutable_delvec()->CopyFrom(*delvec_page);
                output->mutable_delvec()->CopyFrom(*delvec_page);
            }
        }
        CHECK_GT(op->input_sstables_size(), 0);
        CHECK_OK(_tablet_mgr->put_txn_log(log));
        return log;
    }

    static std::vector<std::string> input_sstables(const TxnLogPB_OpCompaction& op) {
        std::vector<std::string> inputs;
        for (const auto& sstable : op.input_sstables()) {
            inputs.push_back(sstable.filename());
        }
        return inputs;
    }

    // The output sstables of |op| that are new files: the move path also lists input files as outputs.
    static std::vector<std::string> new_output_sstables(const TxnLogPB_OpCompaction& op) {
        const auto inputs = input_sstables(op);
        std::vector<std::string> outputs;
        for (const auto& sstable : op.output_sstables()) {
            if (std::find(inputs.begin(), inputs.end(), sstable.filename()) == inputs.end()) {
                outputs.push_back(sstable.filename());
            }
        }
        return outputs;
    }

    // Publishes four loads, each flushed to an sstable of a fileset of its own, and returns their keys. The loads go
    // in descending key order: an sstable whose keys all follow those of the last fileset would join it, and the last
    // fileset is never picked for compaction.
    std::vector<int32_t> write_index_filesets(int64_t tablet_id, int64_t* version) {
        ConfigResetGuard<int64_t> mem_guard(&config::l0_max_mem_usage, 1);
        ConfigResetGuard<int32_t> memtable_guard(&config::pk_index_memtable_max_count, 1);
        std::vector<int32_t> keys;
        for (int i = 3; i >= 0; i--) {
            auto load_keys = key_range(i * kChunkSize, kChunkSize);
            CHECK_OK(publish_single_version(tablet_id, *version + 1, write_load(tablet_id, keys_chunk(load_keys)))
                             .status());
            ++*version;
            keys.insert(keys.end(), load_keys.begin(), load_keys.end());
        }
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, *version));
        std::set<std::string> fileset_ids;
        for (const auto& sstable : metadata->sstable_meta().sstables()) {
            CHECK(sstable.has_fileset_id());
            fileset_ids.insert(UniqueId(sstable.fileset_id()).to_string());
        }
        CHECK_GE(fileset_ids.size(), 3);
        return keys;
    }

    // Publishes, as the next version, a full replication from a shared-nothing cluster: it replaces every rowset of
    // the tablet with one that holds |keys|.
    void publish_full_replication(int64_t tablet_id, int64_t* version, const std::vector<int32_t>& keys) {
        const int64_t txn_id = next_id();
        auto txn_log = std::make_shared<TxnLog>();
        txn_log->set_tablet_id(tablet_id);
        txn_log->set_txn_id(txn_id);
        auto* op_replication = txn_log->mutable_op_replication();
        auto* txn_meta = op_replication->mutable_txn_meta();
        txn_meta->set_txn_id(txn_id);
        txn_meta->set_txn_state(ReplicationTxnStatePB::TXN_REPLICATED);
        txn_meta->set_tablet_id(tablet_id);
        txn_meta->set_visible_version(*version);
        txn_meta->set_snapshot_version(*version + 1);
        txn_meta->set_incremental_snapshot(false);
        auto* rowset = op_replication->add_op_writes()->mutable_rowset();
        rowset->set_overlapped(false);
        rowset->set_num_rows(keys.size());
        rowset->set_id(1000); // the source cluster's rowset id
        // c0 and c1 only: a replicated segment has no __op column.
        auto chunk = keys_chunk(keys);
        auto data =
                std::make_shared<Chunk>(Columns{chunk->get_column_by_index(0), chunk->get_column_by_index(1)}, _schema);
        const auto segment_name = gen_segment_filename(txn_id);
        WritableFileOptions fopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wfile,
                        fs::new_writable_file(fopts, _tablet_mgr->segment_location(tablet_id, segment_name)));
        SegmentWriter writer(std::move(wfile), 0, _tablet_schema, SegmentWriterOptions{});
        CHECK_OK(writer.init());
        CHECK_OK(writer.append_chunk(*data));
        uint64_t segment_size = 0, index_size = 0, footer_position = 0;
        CHECK_OK(writer.finalize(&segment_size, &index_size, &footer_position));
        rowset->set_data_size(segment_size);
        auto* segment = rowset->add_segment_metas();
        segment->set_filename(segment_name);
        segment->set_size(segment_size);
        CHECK_OK(_tablet_mgr->put_txn_log(txn_log));
        CHECK_OK(publish_single_version(tablet_id, *version + 1, txn_id).status());
        ++*version;
    }

    static std::map<int32_t, int32_t> rows_of(const std::vector<int32_t>& keys) {
        std::map<int32_t, int32_t> rows;
        for (int32_t key : keys) {
            rows[key] = key * 3; // the value keys_chunk() writes
        }
        return rows;
    }

    // The rows of |version| that no delete vector holds, as key -> value.
    std::map<int32_t, int32_t> key_values(int64_t tablet_id, int64_t version) {
        ASSIGN_OR_ABORT(auto chunk, read(tablet_id, version));
        std::map<int32_t, int32_t> rows;
        for (size_t row = 0; row < chunk->num_rows(); ++row) {
            rows[chunk->get(row)[0].get_int32()] = chunk->get(row)[1].get_int32();
        }
        return rows;
    }

    static const PersistentIndexSstablePB* find_sstable(const TabletMetadataPB& metadata, const std::string& filename) {
        for (const auto& sstable : metadata.sstable_meta().sstables()) {
            if (sstable.filename() == filename) {
                return &sstable;
            }
        }
        return nullptr;
    }

    static const FileMetaPB* find_orphan(const TabletMetadataPB& metadata, const std::string& name) {
        for (const auto& file : metadata.orphan_files()) {
            if (file.name() == name) {
                return &file;
            }
        }
        return nullptr;
    }

    static bool has_orphan(const TabletMetadataPB& metadata, const std::string& name) {
        return find_orphan(metadata, name) != nullptr;
    }

    // Checks that |metadata| lists every file of |names| as an orphan, and none as an sstable of the index.
    static void expect_orphaned(const TabletMetadataPB& metadata, const std::vector<std::string>& names) {
        for (const auto& name : names) {
            EXPECT_EQ(nullptr, find_sstable(metadata, name)) << name;
            EXPECT_TRUE(has_orphan(metadata, name)) << name;
        }
    }

protected:
    // Suffix with PID so concurrent processes (e.g. gtest-parallel) never share this dir.
    inline static const std::string kTestGroupPath = "test_lake_primary_key_" + std::to_string(getpid());
    constexpr static const int kChunkSize = 12;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    Chunk::SlotHashMap _slot_cid_map;
    RuntimeProfile _dummy_runtime_profile{"dummy"};
};

TEST_P(LakePrimaryKeyPublishTest, test_write_read_success) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    std::vector<int> k0{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22};
    std::vector<int> v0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 41, 44};

    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(k0.data(), k0.size() * sizeof(int));
    c1->append_numbers(v0.data(), v0.size() * sizeof(int));

    Chunk chunk0({std::move(c0), std::move(c1)}, _schema);
    auto rowset_txn_meta = std::make_unique<RowsetTxnMetaPB>();

    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    std::shared_ptr<const TabletSchema> const_schema = _tablet_schema;
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    ASSERT_OK(writer->open());

    // write segment #1
    ASSERT_OK(writer->write(chunk0));
    ASSERT_OK(writer->finish());

    // write txnlog
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(_tablet_metadata->id());
    txn_log->set_txn_id(txn_id);
    auto op_write = txn_log->mutable_op_write();
    for (const auto& f : writer->segments()) {
        op_write->mutable_rowset()->add_segment_metas()->set_filename(f.path);
    }
    op_write->mutable_rowset()->set_num_rows(writer->num_rows());
    op_write->mutable_rowset()->set_data_size(writer->data_size());
    op_write->mutable_rowset()->set_overlapped(false);

    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    writer->close();

    ASSERT_OK(publish_single_version(_tablet_metadata->id(), 2, txn_id).status());
    // update memory usage, should large than zero
    EXPECT_TRUE(_update_mgr->mem_tracker()->consumption() > 0);
    EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(_tablet_metadata->id(), txn_id));

    // read at version 2
    ASSIGN_OR_ABORT(auto metadata_v2, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), 2));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata_v2, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkHelper::new_chunk(*_schema, 1024);
    ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
    ASSERT_EQ(k0.size(), read_chunk_ptr->num_rows());

    for (int i = 0, sz = k0.size(); i < sz; i++) {
        EXPECT_EQ(k0[i], read_chunk_ptr->get(i)[0].get_int32());
        EXPECT_EQ(v0[i], read_chunk_ptr->get(i)[1].get_int32());
    }
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
}

// A separate-sort-key spill load leaves duplicate-primary-key loser rows physically in a segment (the
// eager PK-index SST points at the winner) and carries their rowids in op_write.seg_delvecs. Publish must
// fold those rowids into the segment's delete vector so the losers are masked. Here we synthesize a single
// segment plus a seg_delvecs entry masking two of its rows, and assert those rows are gone after publish.
// This exercises the reader/apply path only (no eager-SST write side needed). Without the seg_delvecs
// handling, all rows would remain visible.
TEST_P(LakePrimaryKeyPublishTest, test_publish_applies_seg_delvecs) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    std::vector<int> k0{1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::vector<int> v0{10, 20, 30, 40, 50, 60, 70, 80, 90, 100};
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(k0.data(), k0.size() * sizeof(int));
    c1->append_numbers(v0.data(), v0.size() * sizeof(int));
    Chunk chunk0({std::move(c0), std::move(c1)}, _schema);

    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    ASSERT_OK(writer->open());
    ASSERT_OK(writer->write(chunk0));
    ASSERT_OK(writer->finish());

    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(_tablet_metadata->id());
    txn_log->set_txn_id(txn_id);
    auto op_write = txn_log->mutable_op_write();
    for (const auto& f : writer->segments()) {
        op_write->mutable_rowset()->add_segment_metas()->set_filename(f.path);
    }
    op_write->mutable_rowset()->set_num_rows(writer->num_rows());
    op_write->mutable_rowset()->set_data_size(writer->data_size());
    op_write->mutable_rowset()->set_overlapped(false);

    // Mask the rows at rowid 2 and 6 (keys 3 and 7) via a seg_delvecs entry for local segment 0.
    std::vector<uint32_t> losers{2, 6};
    DelVector dv;
    dv.init(/*version=*/1, losers.data(), losers.size());
    auto* seg_delvec_pb = op_write->add_seg_delvecs();
    seg_delvec_pb->set_version(1);
    seg_delvec_pb->set_data(dv.save());

    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));
    writer->close();

    ASSERT_OK(publish_single_version(_tablet_metadata->id(), 2, txn_id).status());
    // Two of the ten rows are masked by seg_delvecs -> eight visible.
    EXPECT_EQ(k0.size() - losers.size(), read_rows(_tablet_metadata->id(), 2));
}

// Regression: a serialized *empty* DelVector (a seg_delvecs entry for a segment with no dedup losers)
// has non-empty bytes but loads to a null roaring. Publish must treat it as empty (mask nothing) rather
// than dereference the null roaring and crash.
TEST_P(LakePrimaryKeyPublishTest, test_publish_seg_delvecs_empty_entry) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    std::vector<int> k0{1, 2, 3, 4, 5};
    std::vector<int> v0{10, 20, 30, 40, 50};
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(k0.data(), k0.size() * sizeof(int));
    c1->append_numbers(v0.data(), v0.size() * sizeof(int));
    Chunk chunk0({std::move(c0), std::move(c1)}, _schema);

    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    ASSERT_OK(writer->open());
    ASSERT_OK(writer->write(chunk0));
    ASSERT_OK(writer->finish());

    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(_tablet_metadata->id());
    txn_log->set_txn_id(txn_id);
    auto op_write = txn_log->mutable_op_write();
    for (const auto& f : writer->segments()) {
        op_write->mutable_rowset()->add_segment_metas()->set_filename(f.path);
    }
    op_write->mutable_rowset()->set_num_rows(writer->num_rows());
    op_write->mutable_rowset()->set_data_size(writer->data_size());
    op_write->mutable_rowset()->set_overlapped(false);

    // A serialized empty DelVector: save() writes a non-empty payload, load() leaves roaring() null.
    DelVector dv;
    dv.set_empty();
    auto* seg_delvec_pb = op_write->add_seg_delvecs();
    seg_delvec_pb->set_version(1);
    seg_delvec_pb->set_data(dv.save());
    EXPECT_FALSE(seg_delvec_pb->data().empty()); // the payload really is non-empty (the crash precondition)

    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));
    writer->close();

    ASSERT_OK(publish_single_version(_tablet_metadata->id(), 2, txn_id).status());
    // No masking, no crash: all rows visible.
    EXPECT_EQ(k0.size(), read_rows(_tablet_metadata->id(), 2));
}

TEST_P(LakePrimaryKeyPublishTest, test_write_multitime_check_result) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_update_mgr->mem_tracker()->consumption() > 0);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    _tablet_mgr->prune_metacache();
    // fill delvec cache again
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    EXPECT_TRUE(_tablet_mgr->metacache()->memory_usage() > 0);
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_write_fail_retry) {
    std::vector<ChunkPtr> chunks;
    for (int i = 0; i < 5; i++) {
        chunks.emplace_back(gen_data(kChunkSize, i, true, true));
    }
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // write success
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunks[i], indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // write failed
    for (int i = 3; i < 5; i++) {
        TEST_ENABLE_ERROR_POINT("TabletManager::put_tablet_metadata",
                                Status::IOError("injected put tablet metadata error"));

        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::put_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunks[i], indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_ERROR(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
    }
    // write success
    for (int i = 3; i < 5; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunks[i], indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    ASSERT_EQ(kChunkSize * 5, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 5);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(3).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(4).num_dels(), 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_publish_multi_segments) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 5, true, true);
    auto [chunk2, indexes2] = gen_data_and_index(kChunkSize, 7, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const int64_t old_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(*chunk1, indexes1.data(), indexes1.size()));
        ASSERT_OK(delta_writer->write(*chunk2, indexes2.data(), indexes2.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_update_mgr->mem_tracker()->consumption() > 0);
    config::write_buffer_size = old_size;
    ASSERT_EQ(kChunkSize * 3, read_rows(tablet_id, version));
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
}

// Within a single transaction, a key may be deleted and then re-upserted across different memtable
// flushes (segments / del files). The upsert/delete order must be preserved: the trailing upsert
// wins, so all keys remain present with the last value. Before the op_offset interleaving fix, the
// delete file was always applied after all segments, so it wrongly erased the re-upserted rows and
// the read returned 0 rows. Runs across in-memory / LOCAL / CLOUD_NATIVE index types via TEST_P.
TEST_P(LakePrimaryKeyPublishTest, test_interleaved_delete_then_reupsert) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    const int n = kChunkSize;
    // Build a 3-column chunk (c0=key, c1=value, __op) for the given keys/values and op type.
    auto make_chunk = [&](int value_shift, bool upsert) {
        std::vector<int> keys(n), vals(n);
        std::vector<uint8_t> ops(n);
        for (int i = 0; i < n; i++) {
            keys[i] = i;
            vals[i] = i + value_shift;
            ops[i] = upsert ? TOpType::UPSERT : TOpType::DELETE;
        }
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int8Column::create();
        c0->append_numbers(keys.data(), keys.size() * sizeof(int));
        c1->append_numbers(vals.data(), vals.size() * sizeof(int));
        c2->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));
        return std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(c2)}, _slot_cid_map);
    };
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }

    auto upsert_first = make_chunk(/*value_shift=*/0, /*upsert=*/true);
    auto delete_keys = make_chunk(/*value_shift=*/0, /*upsert=*/false);
    auto upsert_last = make_chunk(/*value_shift=*/1000, /*upsert=*/true);

    auto tablet_id = _tablet_metadata->id();
    const int64_t old_size = config::write_buffer_size;
    const bool old_spill = config::enable_load_spill;
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    // Force every write() to flush separately so the upsert/delete/re-upsert land in distinct
    // segments and del files (segment0, del-after-segment0, segment1) within one transaction. Force
    // the serial (non-spill) flush path: the spill/merge path collapses flushes into a single merged
    // segment and orders deletes differently (handled separately), so it would not exercise the
    // per-flush op_offset interleaving this test targets. Enable op_offset persistence (off by
    // default for downgrade safety) so this test exercises the interleaving it targets.
    config::write_buffer_size = 1;
    config::enable_load_spill = false;
    config::lake_enable_pk_preserve_txn_delete_order = true;
    DeferOp reset_cfg([&]() {
        config::write_buffer_size = old_size;
        config::enable_load_spill = old_spill;
        config::lake_enable_pk_preserve_txn_delete_order = old_preserve;
    });
    int64_t txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*upsert_first, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(*delete_keys, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(*upsert_last, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());

    // All keys must survive (the trailing upsert wins) with the last value.
    ASSIGN_OR_ABORT(auto chunk, read(tablet_id, 2));
    ASSERT_EQ(n, chunk->num_rows());
    std::map<int, int> kv;
    for (size_t i = 0; i < chunk->num_rows(); i++) {
        kv[chunk->get(i)[0].get_int32()] = chunk->get(i)[1].get_int32();
    }
    ASSERT_EQ(static_cast<size_t>(n), kv.size());
    for (int i = 0; i < n; i++) {
        ASSERT_TRUE(kv.count(i) > 0) << "key " << i << " missing";
        EXPECT_EQ(i + 1000, kv[i]) << "key " << i << " has stale value";
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_del_tombstone_sstable_requires_cloud_native_index) {
    if (GetParam().enable_transparent_data_encryption) {
        GTEST_SKIP() << "covered by the unencrypted index-type parameterizations";
    }
    ConfigResetGuard<int64_t> eager_threshold(&config::pk_index_eager_build_threshold_bytes, 1);
    ConfigResetGuard<bool> load_spill(&config::enable_load_spill, false);
    const auto tablet_id = _tablet_metadata->id();
    auto [chunk, indexes] = gen_data_and_index(kChunkSize, 0, false, false);
    ASSIGN_OR_ABORT(auto fs, FileSystem::CreateSharedFromString(kTestGroupPath));

    // Keep the index type while toggling its enable flag, including disabled CLOUD_NATIVE metadata.
    for (bool enabled : {false, true}) {
        SCOPED_TRACE(enabled);
        _tablet_metadata->set_enable_persistent_index(enabled);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        const auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_mgr.get())
                                             .set_tablet_id(tablet_id)
                                             .set_txn_id(txn_id)
                                             .set_partition_id(_partition_id)
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_schema_id(_tablet_schema->id())
                                             .set_slot_descriptors(&_slot_pointers)
                                             .set_profile(&_dummy_runtime_profile)
                                             .build());
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(writer->finish_with_txnlog());
        writer->close();

        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        const auto& op_write = txn_log->op_write();
        ASSERT_GT(op_write.dels_meta_size(), 0);
        ASSERT_EQ(op_write.dels_meta_size(), op_write.del_ssts_size());
        const bool expect_sst = enabled && GetParam().persistent_index_type == PersistentIndexTypePB::CLOUD_NATIVE;
        for (int i = 0; i < op_write.dels_meta_size(); ++i) {
            EXPECT_FALSE(op_write.dels_meta(i).name().empty());
            EXPECT_EQ(expect_sst, !op_write.del_ssts(i).name().empty());
        }
        std::vector<std::string> files;
        ASSERT_OK(fs->get_children(join_path(kTestGroupPath, kSegmentDirectoryName), &files));
        EXPECT_EQ(expect_sst ? op_write.del_ssts_size() : 0,
                  std::count_if(files.begin(), files.end(), [](const auto& name) { return is_sst(name); }));
    }
}

// A transaction whose FIRST flush is delete-only (empty upsert chunk) must still produce a real
// (0-row) segment for that flush. That empty segment takes the leading rssid slot so the delete
// (op_offset = its index) is ordered before a later-flush re-upsert of the same key, which then
// wins. This verifies both the behavior AND that the tablet metadata actually records the empty
// segment (if it didn't, the delete would share the re-upsert's rssid and erase it).
TEST_P(LakePrimaryKeyPublishTest, test_delete_only_first_flush_creates_segment) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    const int n = kChunkSize;
    auto tablet_id = _tablet_metadata->id();
    auto make_chunk = [&](int value_shift, bool upsert) {
        std::vector<int> keys(n), vals(n);
        std::vector<uint8_t> ops(n);
        for (int i = 0; i < n; i++) {
            keys[i] = i;
            vals[i] = i + value_shift;
            ops[i] = upsert ? TOpType::UPSERT : TOpType::DELETE;
        }
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int8Column::create();
        c0->append_numbers(keys.data(), keys.size() * sizeof(int));
        c1->append_numbers(vals.data(), vals.size() * sizeof(int));
        c2->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));
        return std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(c2)}, _slot_cid_map);
    };
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto write_one_txn = [&](int64_t new_version, const std::vector<ChunkPtr>& chunks) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        for (const auto& c : chunks) {
            ASSERT_OK(delta_writer->write(*c, indexes.data(), indexes.size()));
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, new_version, txn_id).status());
    };

    // v2: pre-populate keys 0..n-1 with value=key, so the later delete has existing rows to remove.
    write_one_txn(2, {make_chunk(/*value_shift=*/0, /*upsert=*/true)});
    ASSERT_EQ(n, read_rows(tablet_id, 2));

    // v3: one transaction; write_buffer_size=1 forces each write() into its own flush:
    //   flush0 = delete-only -> a 0-row (empty) segment + a del file
    //   flush1 = re-upsert   -> a segment
    // Force the serial (non-spill) flush path: the empty segment for a delete-only flush is produced
    // by the serial writer; the spill/merge path collapses flushes into one merged segment (its
    // ordering is handled separately), so it would not exercise this mechanism.
    const int64_t old_size = config::write_buffer_size;
    const bool old_spill = config::enable_load_spill;
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    config::write_buffer_size = 1;
    config::enable_load_spill = false;
    // Enable op_offset persistence (off by default for downgrade safety) so the delete-only first
    // flush records its op_offset; otherwise the gate leaves it unset and the metadata assertions
    // below (del file op_offset==0) would not hold.
    config::lake_enable_pk_preserve_txn_delete_order = true;
    write_one_txn(3,
                  {make_chunk(/*value_shift=*/0, /*upsert=*/false), make_chunk(/*value_shift=*/1000, /*upsert=*/true)});
    config::write_buffer_size = old_size;
    config::enable_load_spill = old_spill;
    config::lake_enable_pk_preserve_txn_delete_order = old_preserve;

    // Correctness: all keys survive with the re-upserted value (the trailing upsert wins).
    ASSIGN_OR_ABORT(auto chunk, read(tablet_id, 3));
    ASSERT_EQ(n, chunk->num_rows());
    std::map<int, int> kv;
    for (size_t i = 0; i < chunk->num_rows(); i++) {
        kv[chunk->get(i)[0].get_int32()] = chunk->get(i)[1].get_int32();
    }
    for (int i = 0; i < n; i++) {
        ASSERT_TRUE(kv.count(i) > 0) << "key " << i << " missing";
        EXPECT_EQ(i + 1000, kv[i]) << "key " << i << " has stale value";
    }

    // Metadata: the v3 rowset must hold 2 segments (the empty one from the delete-only flush + the
    // re-upsert segment) and 1 del file whose op_offset points at the first (empty) segment.
    ASSIGN_OR_ABORT(auto meta_v3, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    int v3_segments = -1;
    int v3_delfiles = -1;
    uint32_t v3_del_op_offset = 0;
    for (const auto& rs : meta_v3->rowsets()) {
        if (rs.version() == 3) {
            v3_segments = rs.segment_metas_size();
            v3_delfiles = rs.del_files_size();
            if (rs.del_files_size() == 1) {
                v3_del_op_offset = rs.del_files(0).op_offset();
            }
        }
    }
    ASSERT_NE(-1, v3_segments) << "no rowset produced at version 3";
    EXPECT_EQ(2, v3_segments) << "delete-only first flush did not create an empty segment";
    EXPECT_EQ(1, v3_delfiles);
    EXPECT_EQ(0u, v3_del_op_offset);
}

// Build a 3-column chunk (c0=key, c1=value, __op) for keys [0, n). op: true=UPSERT, false=DELETE.
static ChunkPtr make_op_chunk(int n, int value_shift, bool upsert, const Chunk::SlotHashMap& slot_cid_map) {
    std::vector<int> keys(n), vals(n);
    std::vector<uint8_t> ops(n);
    for (int i = 0; i < n; i++) {
        keys[i] = i;
        vals[i] = i + value_shift;
        ops[i] = upsert ? TOpType::UPSERT : TOpType::DELETE;
    }
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    auto c2 = Int8Column::create();
    c0->append_numbers(keys.data(), keys.size() * sizeof(int));
    c1->append_numbers(vals.data(), vals.size() * sizeof(int));
    c2->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));
    return std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(c2)}, slot_cid_map);
}

// A del file's content checksum is stamped by the writer into the txn log's dels_meta and carried
// into the persisted del file metadata at apply time, so both readers (publish and PK index rebuild)
// can verify it.
TEST_P(LakePrimaryKeyPublishTest, test_del_file_crc32c_persisted) {
    const int n = kChunkSize;
    auto tablet_id = _tablet_metadata->id();
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto write_one_txn = [&](const ChunkPtr& chunk) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    };

    // v2: populate keys 0..n-1 so the delete below has rows to remove.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_one_txn(make_op_chunk(n, 0, true, _slot_cid_map))).status());
    ASSERT_EQ(n, read_rows(tablet_id, 2));

    // v3: a delete-only transaction produces del files, each checksummed at write time.
    auto delete_txn = write_one_txn(make_op_chunk(n, 0, /*upsert=*/false, _slot_cid_map));
    ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, delete_txn));
    ASSERT_GE(txn_log->op_write().dels_meta_size(), 1);
    std::vector<uint32_t> written_crc32c;
    for (const auto& del_meta : txn_log->op_write().dels_meta()) {
        ASSERT_TRUE(del_meta.has_crc32c()) << del_meta.name();
        written_crc32c.push_back(del_meta.crc32c());
    }

    ASSERT_OK(publish_single_version(tablet_id, 3, delete_txn).status());
    ASSERT_EQ(0, read_rows(tablet_id, 3));

    // Apply must carry the checksums into the persisted del file metadata unchanged, in order.
    ASSIGN_OR_ABORT(auto meta_v3, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    std::vector<uint32_t> persisted_crc32c;
    for (const auto& rs : meta_v3->rowsets()) {
        for (const auto& del : rs.del_files()) {
            ASSERT_TRUE(del.has_crc32c()) << del.name();
            persisted_crc32c.push_back(del.crc32c());
        }
    }
    EXPECT_EQ(written_crc32c, persisted_crc32c);
}

// A corrupted del file must fail publish rather than erase the wrong primary keys. (The skip rules --
// absent checksum, verification turned off -- are covered by MetaFileTest.test_verify_del_file_crc32c.)
TEST_P(LakePrimaryKeyPublishTest, test_del_file_crc32c_detects_corruption) {
    const int n = kChunkSize;
    auto tablet_id = _tablet_metadata->id();
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto write_one_txn = [&](const ChunkPtr& chunk) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    };

    ASSERT_OK(publish_single_version(tablet_id, 2, write_one_txn(make_op_chunk(n, 0, true, _slot_cid_map))).status());

    auto delete_txn = write_one_txn(make_op_chunk(n, 0, /*upsert=*/false, _slot_cid_map));
    ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, delete_txn));
    ASSERT_GE(txn_log->op_write().dels_meta_size(), 1);
    const std::string del_path = _tablet_mgr->del_location(tablet_id, txn_log->op_write().dels_meta(0).name());

    // Flip one byte in place, keeping the file length: only the checksum can catch this, since a
    // length-preserving single-byte flip still deserializes into a well-formed key column. Read and
    // rewrite the raw bytes (no encryption info), so under transparent encryption this corrupts the
    // ciphertext and the reader decrypts it into different plaintext.
    {
        ASSIGN_OR_ABORT(auto rf, fs::new_random_access_file(del_path));
        ASSIGN_OR_ABORT(auto raw, rf->read_all());
        ASSERT_FALSE(raw.empty());
        raw[raw.size() - 1] = static_cast<char>(raw[raw.size() - 1] ^ 0xff);
        WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(wopts, del_path));
        ASSERT_OK(wf->append(Slice(raw)));
        ASSERT_OK(wf->close());
    }

    auto st = publish_single_version(tablet_id, 3, delete_txn).status();
    // TEST_publish_single_version re-wraps every publish failure as InternalError with the original
    // status stringified into the message, so the Corruption code does not survive to here -- match
    // on the message instead.
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.message().find("del file crc32c mismatch") != std::string::npos) << st;
    // Publish did not commit: no version 3 metadata was produced.
    auto meta_v3 = _tablet_mgr->get_tablet_metadata(tablet_id, 3);
    EXPECT_TRUE(meta_v3.status().is_not_found()) << meta_v3.status();
}

// A checksum mismatch is most plausibly a corrupted block in the local data cache, not in remote
// storage, so the read drops that cache and tries once more. Simulate exactly that: corrupt the del
// file, then have the cache-drop hook restore the original bytes -- standing in for the retry reading
// through to an intact remote object -- and the publish must then succeed instead of failing.
TEST_P(LakePrimaryKeyPublishTest, test_del_file_crc32c_retries_after_dropping_cache) {
    const int n = kChunkSize;
    auto tablet_id = _tablet_metadata->id();
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto write_one_txn = [&](const ChunkPtr& chunk) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    };

    ASSERT_OK(publish_single_version(tablet_id, 2, write_one_txn(make_op_chunk(n, 0, true, _slot_cid_map))).status());
    ASSERT_EQ(n, read_rows(tablet_id, 2));

    auto delete_txn = write_one_txn(make_op_chunk(n, 0, /*upsert=*/false, _slot_cid_map));
    ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, delete_txn));
    ASSERT_GE(txn_log->op_write().dels_meta_size(), 1);
    const std::string del_path = _tablet_mgr->del_location(tablet_id, txn_log->op_write().dels_meta(0).name());

    // Keep the good bytes, then corrupt the file in place (length-preserving, as in the sibling test).
    std::string good_bytes;
    {
        ASSIGN_OR_ABORT(auto rf, fs::new_random_access_file(del_path));
        ASSIGN_OR_ABORT(good_bytes, rf->read_all());
        ASSERT_FALSE(good_bytes.empty());
        auto corrupted = good_bytes;
        corrupted[corrupted.size() - 1] = static_cast<char>(corrupted[corrupted.size() - 1] ^ 0xff);
        WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(wopts, del_path));
        ASSERT_OK(wf->append(Slice(corrupted)));
        ASSERT_OK(wf->close());
    }

    // The drop is a no-op on a non-shared-data build, so force it to report success and, at the same
    // moment, restore the file -- that is what dropping a corrupt cached block achieves in production.
    int drop_calls = 0;
    const std::string sync_point = "lake::drop_corrupted_del_file_cache";
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        ++drop_calls;
        WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(wopts, del_path));
        CHECK_OK(wf->append(Slice(good_bytes)));
        CHECK_OK(wf->close());
        *(Status*)arg = Status::OK();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        SyncPoint::GetInstance()->ClearCallBack(sync_point);
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSERT_OK(publish_single_version(tablet_id, 3, delete_txn).status());
    EXPECT_EQ(1, drop_calls) << "the cache drop should have been attempted exactly once";
    EXPECT_EQ(0, read_rows(tablet_id, 3)) << "the retried del file should have applied";
}

// Spill path: the op-aware parallel merge must preserve in-transaction upsert/delete order. Drive the
// default spill path (enable_load_spill=true) with parallel merge and tiny merge batches so a key that is
// deleted and then re-upserted across flushes resolves across merge batches; the re-upsert (higher global
// segment index, assigned in TabletWriter::merge_other_writer) must win. This exercises
// write_one_merged_chunk (upsert + delete split) and finalize_merged_batch. Asserts data only -- the spill
// segment/del layout is not what this test pins.
TEST_P(LakePrimaryKeyPublishTest, test_spill_interleaved_delete_then_reupsert) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    const int n = kChunkSize;
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto upsert_first = make_op_chunk(n, /*value_shift=*/0, /*upsert=*/true, _slot_cid_map);
    auto delete_keys = make_op_chunk(n, /*value_shift=*/0, /*upsert=*/false, _slot_cid_map);
    auto upsert_last = make_op_chunk(n, /*value_shift=*/1000, /*upsert=*/true, _slot_cid_map);

    auto tablet_id = _tablet_metadata->id();
    const int64_t old_size = config::write_buffer_size;
    const bool old_spill = config::enable_load_spill;
    const bool old_parallel = config::enable_load_spill_parallel_merge;
    const int64_t old_merge_bytes = config::load_spill_max_merge_bytes;
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    // write_buffer_size=1: each write() flushes to its own spilled block. parallel merge + tiny
    // load_spill_max_merge_bytes: each block becomes its own merge batch, so the delete and the re-upsert
    // land in different batches and their global order is decided at consolidation.
    config::write_buffer_size = 1;
    config::enable_load_spill = true;
    config::enable_load_spill_parallel_merge = true;
    config::load_spill_max_merge_bytes = 1;
    config::lake_enable_pk_preserve_txn_delete_order = true;
    DeferOp reset_cfg([&]() {
        config::write_buffer_size = old_size;
        config::enable_load_spill = old_spill;
        config::enable_load_spill_parallel_merge = old_parallel;
        config::load_spill_max_merge_bytes = old_merge_bytes;
        config::lake_enable_pk_preserve_txn_delete_order = old_preserve;
    });
    int64_t txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*upsert_first, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(*delete_keys, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(*upsert_last, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());

    // All keys survive (the trailing upsert wins) with the re-upserted value.
    ASSIGN_OR_ABORT(auto chunk, read(tablet_id, 2));
    ASSERT_EQ(n, chunk->num_rows());
    std::map<int, int> kv;
    for (size_t i = 0; i < chunk->num_rows(); i++) {
        kv[chunk->get(i)[0].get_int32()] = chunk->get(i)[1].get_int32();
    }
    ASSERT_EQ(static_cast<size_t>(n), kv.size());
    for (int i = 0; i < n; i++) {
        ASSERT_TRUE(kv.count(i) > 0) << "key " << i << " missing";
        EXPECT_EQ(i + 1000, kv[i]) << "key " << i << " has stale value";
    }
}

// Spill path: a delete-only transaction (a net-delete-only merge batch) must still erase its keys.
// Exercises finalize_merged_batch's empty-segment anchor + del-file write on the op-aware spill merge.
TEST_P(LakePrimaryKeyPublishTest, test_spill_delete_only_removes_keys) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    const int n = kChunkSize;
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto tablet_id = _tablet_metadata->id();
    const int64_t old_size = config::write_buffer_size;
    const bool old_spill = config::enable_load_spill;
    const bool old_parallel = config::enable_load_spill_parallel_merge;
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    config::write_buffer_size = 1;
    config::enable_load_spill = true;
    config::enable_load_spill_parallel_merge = true;
    config::lake_enable_pk_preserve_txn_delete_order = true;
    DeferOp reset_cfg([&]() {
        config::write_buffer_size = old_size;
        config::enable_load_spill = old_spill;
        config::enable_load_spill_parallel_merge = old_parallel;
        config::lake_enable_pk_preserve_txn_delete_order = old_preserve;
    });
    auto write_one_txn = [&](int64_t version, const ChunkPtr& chunk) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version, txn_id).status());
    };
    // v2: populate n keys; v3: delete them all (net-delete-only) on the spill path.
    write_one_txn(2, make_op_chunk(n, /*value_shift=*/0, /*upsert=*/true, _slot_cid_map));
    ASSERT_EQ(n, read_rows(tablet_id, 2));
    write_one_txn(3, make_op_chunk(n, /*value_shift=*/0, /*upsert=*/false, _slot_cid_map));
    ASSERT_EQ(0, read_rows(tablet_id, 3));
}

// A del file is cross-published verbatim to every SPLIT child, so a child must erase only the keys
// inside its own tablet range. The upsert side is clipped at read time (tablet_range -> short key
// index -> rowid range); the del file has no index and no guaranteed key order, so publish clips it
// explicitly in RowsetUpdateState::load_delete.
//
// Regression for "unexpected segment id: <rssid> tablet id: <child>": erasing a key it does not own
// makes the child look that key up in its own primary index, which still carries the ancestor
// entries inherited via shared sstables, so the lookup can succeed and return a location in a rowset
// the split pruned away -- and MetaFileBuilder::update_num_del_stat then fails the publish forever.
//
// Here the tablet range covers only the lower half of the keys, so a delete of ALL keys must remove
// exactly the in-range half and leave the rest untouched.
TEST_P(LakePrimaryKeyPublishTest, test_publish_clips_deletes_to_tablet_range) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    // Needs a persistent index. The in-memory one cannot hold a range-distribution tablet at all:
    // PrimaryIndex::_set_schema hard-codes PK_ENCODING_TYPE_V1 for both the hash-index key type and the
    // fixed key size ("only use for share nothing mode now"), so with the V2 encoding that a tablet range
    // requires it builds a fixed-width index and is then fed encoded Slice keys, and keys collide. That
    // is orthogonal to this fix and pre-existing; the failure mode fixed here is in any case specific to
    // the sstables a SPLIT child inherits, which only a persistent index has.
    if (!GetParam().enable_persistent_index) {
        return;
    }
    const int n = kChunkSize;
    const int kRangeUpperExclusive = n / 2;

    // Range distribution requires the order-preserving big-endian PK encoding; create_sst_seek_range_from
    // rejects anything else.
    _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    // Tablet owns [0, n/2): a delete of every key may only take effect on that half.
    auto* range_pb = _tablet_metadata->mutable_range();
    {
        DatumVariant upper(get_type_info(LogicalType::TYPE_INT), Datum(kRangeUpperExclusive));
        VariantTuple tuple;
        tuple.append(upper);
        tuple.to_proto(range_pb->mutable_upper_bound());
        range_pb->set_upper_bound_included(false);
    }
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    auto tablet_id = _tablet_metadata->id();
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto write_one_txn = [&](int64_t version, const ChunkPtr& chunk) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version, txn_id).status());
    };

    // v2: all n keys land (a local write is not range-clipped: its segments are not shared and its
    // rowset carries no range, which is what makes this a usable stand-in for the inherited state).
    write_one_txn(2, make_op_chunk(n, /*value_shift=*/0, /*upsert=*/true, _slot_cid_map));
    ASSERT_EQ(n, read_rows(tablet_id, 2));

    // v3: delete every key. Before the fix this erased all n and, on a real SPLIT child, tripped
    // "unexpected segment id" on an ancestor rssid the child no longer has.
    write_one_txn(3, make_op_chunk(n, /*value_shift=*/0, /*upsert=*/false, _slot_cid_map));
    EXPECT_EQ(n - kRangeUpperExclusive, read_rows(tablet_id, 3));
}

// Spill path regression (kevincai review on #75366): when a single op-aware merge task emits more than one
// upsert chunk (merged upsert rows > config::vector_chunk_size), write_one_merged_chunk must not corrupt
// the reused merge chunk's schema. The old clone_empty_with_schema + remove_column_by_index shared then
// shrank the SchemaPtr, so the second chunk cloned a K-column chunk against a now K-1-field schema and
// tripped Schema::remove's bounds (DCHECK in debug, out-of-range erase / UB in release). Load more than
// vector_chunk_size distinct upsert keys through the op-aware spill merge and assert they all read back.
TEST_P(LakePrimaryKeyPublishTest, test_spill_upsert_spanning_multiple_merge_chunks) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    // Exceed the merge get_next chunk size so run() calls write_one_merged_chunk for more than one chunk.
    const int n = config::vector_chunk_size + 128;
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto tablet_id = _tablet_metadata->id();
    const int64_t old_size = config::write_buffer_size;
    const bool old_spill = config::enable_load_spill;
    const bool old_parallel = config::enable_load_spill_parallel_merge;
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    // write_buffer_size=1 forces spilling (blocks flushed before eos, skipping the single-flush shortcut);
    // serial merge then consolidates them in one task whose merged stream exceeds vector_chunk_size.
    config::write_buffer_size = 1;
    config::enable_load_spill = true;
    config::enable_load_spill_parallel_merge = false;
    config::lake_enable_pk_preserve_txn_delete_order = true;
    DeferOp reset_cfg([&]() {
        config::write_buffer_size = old_size;
        config::enable_load_spill = old_spill;
        config::enable_load_spill_parallel_merge = old_parallel;
        config::lake_enable_pk_preserve_txn_delete_order = old_preserve;
    });
    int64_t txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*make_op_chunk(n, /*value_shift=*/0, /*upsert=*/true, _slot_cid_map),
                                      indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());
    ASSERT_EQ(n, read_rows(tablet_id, 2));
}

TEST_P(LakePrimaryKeyPublishTest, test_publish_multi_times) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto txns = std::vector<int64_t>();
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
        txns.push_back(txn_id);
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    // duplicate publish
    ASSERT_OK(publish_single_version(tablet_id, version, txns.back()).status());
    // publish using old version
    ASSERT_OK(publish_single_version(tablet_id, version - 1, txns.back()).status());
    // advince publish should fail, because version + 1 don't exist
    ASSERT_ERROR(publish_single_version(tablet_id, version + 2, txns.back()).status());
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_publish_with_oom) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto txns = std::vector<int64_t>();
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const int64_t old_limit = _update_mgr->mem_tracker()->limit();
    _update_mgr->mem_tracker()->set_limit(1);
    ASSERT_TRUE(_update_mgr->mem_tracker()->any_limit_exceeded_precheck(2));
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version fail because of oom
        ASSERT_ERROR(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
    }
    _update_mgr->mem_tracker()->set_limit(old_limit);
}

TEST_P(LakePrimaryKeyPublishTest, test_evict_cache_to_percent) {
    constexpr size_t kEntrySize = 100 * 1024;
    auto& index_cache = _update_mgr->index_cache();
    index_cache.set_capacity(10 * kEntrySize);
    fill_index_cache(10, kEntrySize);
    ASSERT_EQ(10 * kEntrySize, index_cache.size());

    // At or below the target there is nothing to evict.
    _update_mgr->evict_cache(100);
    EXPECT_EQ(10 * kEntrySize, index_cache.size());

    // The least recently used indexes go first.
    _update_mgr->evict_cache(85);
    EXPECT_EQ(8 * kEntrySize, index_cache.size());
    EXPECT_EQ(nullptr, index_cache.get(_tablet_metadata->id() + 1));
    EXPECT_EQ(nullptr, index_cache.get(_tablet_metadata->id() + 2));

    _update_mgr->evict_cache(50);
    EXPECT_EQ(5 * kEntrySize, index_cache.size());

    // An index in use stays, even when that leaves the cache above the target.
    auto* pinned = index_cache.get(_tablet_metadata->id() + 10);
    ASSERT_NE(nullptr, pinned);
    _update_mgr->evict_cache(0);
    EXPECT_EQ(kEntrySize, index_cache.size());
    index_cache.release(pinned);
    _update_mgr->evict_cache(0);
    EXPECT_EQ(0, index_cache.size());
}

// A publish that fails on the update memory limit shrinks the primary index cache to
// primary_key_index_memory_middle_percent of its capacity, so that the retry has room. A publish that fails
// for any other reason leaves the cache alone.
TEST_P(LakePrimaryKeyPublishTest, test_publish_mem_limit_exceeded_evicts_index_cache) {
    constexpr size_t kEntrySize = 100 * 1024;
    auto& index_cache = _update_mgr->index_cache();
    index_cache.set_capacity(20 * kEntrySize);
    ASSERT_EQ(50, config::primary_key_index_memory_middle_percent);
    const size_t middle_size = 10 * kEntrySize;

    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto tablet_id = _tablet_metadata->id();
    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    // Call publish_version itself: publish_single_version turns every error into InternalError.
    auto publish = [&]() {
        TxnInfoPB txn;
        txn.set_txn_id(txn_id);
        txn.set_commit_time(time(nullptr));
        txn.set_combined_txn_log(false);
        txn.set_txn_type(TXN_NORMAL);
        txn.set_force_publish(false);
        auto txns = std::vector<TxnInfoPB>{txn};
        return publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 2, txns, false).status();
    };
    // Publish with the primary index load failing with |error|.
    auto publish_with_index_load_error = [&](const Status& error) {
        SyncPoint::GetInstance()->SetCallBack("lake_index_load.1", [&](void* arg) { *(Status*)arg = error; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("lake_index_load.1");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        return publish();
    };

    fill_index_cache(16, kEntrySize);
    ASSERT_EQ(16 * kEntrySize, index_cache.size());

    {
        auto st = publish_with_index_load_error(Status::InternalError("ut_test"));
        ASSERT_FALSE(st.ok());
        ASSERT_FALSE(st.is_mem_limit_exceeded()) << st;
    }
    EXPECT_EQ(16 * kEntrySize, index_cache.size());

    // The publish runs past the update memory limit.
    {
        const int64_t old_limit = _update_mgr->mem_tracker()->limit();
        _update_mgr->mem_tracker()->set_limit(1);
        auto st = publish();
        _update_mgr->mem_tracker()->set_limit(old_limit);
        ASSERT_TRUE(st.is_mem_limit_exceeded()) << st;
    }
    EXPECT_EQ(middle_size, index_cache.size());

    // Loading the primary index runs out of memory.
    fill_index_cache(16, kEntrySize);
    ASSERT_EQ(16 * kEntrySize, index_cache.size());
    {
        auto st = publish_with_index_load_error(Status::MemoryLimitExceeded("ut_test"));
        ASSERT_TRUE(st.is_mem_limit_exceeded()) << st;
    }
    EXPECT_EQ(middle_size, index_cache.size());

    ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, 2));
}

// A publish that succeeds trims the primary index cache back to primary_key_index_memory_urgent_percent right
// away, instead of leaving it above that level until the background evict thread runs. Like that thread, it
// does nothing while enable_auto_evict_update_cache is off.
TEST_P(LakePrimaryKeyPublishTest, test_publish_trims_index_cache_to_urgent_percent) {
    constexpr size_t kEntrySize = 100 * 1024;
    auto& index_cache = _update_mgr->index_cache();
    index_cache.set_capacity(20 * kEntrySize);
    const int32_t old_urgent = config::primary_key_index_memory_urgent_percent;
    const bool old_auto_evict = config::enable_auto_evict_update_cache;
    config::primary_key_index_memory_urgent_percent = 50;
    DeferOp restore([&]() {
        config::primary_key_index_memory_urgent_percent = old_urgent;
        config::enable_auto_evict_update_cache = old_auto_evict;
    });

    auto tablet_id = _tablet_metadata->id();
    auto write_txn = [&](int shift) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, shift, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    };
    const int64_t txn1 = write_txn(0);
    const int64_t txn2 = write_txn(1);

    fill_index_cache(16, kEntrySize);
    ASSERT_EQ(16 * kEntrySize, index_cache.size());

    config::enable_auto_evict_update_cache = false;
    ASSERT_OK(publish_single_version(tablet_id, 2, txn1).status());
    EXPECT_GE(index_cache.size(), 16 * kEntrySize);

    config::enable_auto_evict_update_cache = true;
    ASSERT_OK(publish_single_version(tablet_id, 3, txn2).status());
    EXPECT_LE(index_cache.size(), 10 * kEntrySize);
    // The least recently used indexes go first; the one this publish just used stays.
    EXPECT_EQ(nullptr, index_cache.get(_tablet_metadata->id() + 1));
    auto* entry = index_cache.get(tablet_id);
    ASSERT_NE(nullptr, entry);
    index_cache.release(entry);
    ASSERT_EQ(2 * kChunkSize, read_rows(tablet_id, 3));
}

TEST_P(LakePrimaryKeyPublishTest, test_publish_concurrent) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // start to publish using multi thread
        std::vector<std::thread> workers;
        for (int j = 0; j < 5; j++) {
            workers.emplace_back([&]() { (void)publish_single_version(tablet_id, version + 1, txn_id); });
        }
        for (auto& t : workers) {
            t.join();
        }
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_resolve_conflict) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    std::vector<int64_t> txn_ids;
    // concurrent write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        // will preload update state here.
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        txn_ids.push_back(txn_id);
    }
    // publish in order
    for (int64_t txn_id : txn_ids) {
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // check result
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(3).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(4).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(5).num_dels(), 0);
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_write_read_success_multiple_tablet) {
    auto [chunk0, indexes_1] = gen_data_and_index(kChunkSize * 1, 0, false, true);
    auto [chunk1, indexes_2] = gen_data_and_index(kChunkSize * 2, 1, false, true);

    auto tablet_id_1 = _tablet_metadata->id();
    auto tablet_id_2 = next_id();
    auto tablet_metadata_2 = std::make_unique<TabletMetadata>(*_tablet_metadata);
    tablet_metadata_2->set_id(tablet_id_2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*tablet_metadata_2));

    auto version = 1;
    for (int i = 0; i < 2; i++) {
        int64_t txn_id = next_id();
        for (int j = 0; j < 2; j++) {
            auto tablet_id = (j == 0) ? tablet_id_1 : tablet_id_2;
            auto chunk_ptr = (j == 0) ? chunk0 : chunk1;
            auto indexes = (j == 0) ? indexes_1.data() : indexes_2.data();
            auto indexes_size = (j == 0) ? indexes_1.size() : indexes_2.size();
            ASSIGN_OR_ABORT(auto w, DeltaWriterBuilder()
                                            .set_tablet_manager(_tablet_mgr.get())
                                            .set_tablet_id(tablet_id)
                                            .set_txn_id(txn_id)
                                            .set_partition_id(_partition_id)
                                            .set_mem_tracker(_mem_tracker.get())
                                            .set_schema_id(_tablet_schema->id())
                                            .set_profile(&_dummy_runtime_profile)
                                            .build());
            ASSERT_OK(w->open());
            ASSERT_OK(w->write(*chunk_ptr, indexes, indexes_size));
            ASSERT_OK(w->finish_with_txnlog());
            w->close();
            // Publish version
            ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
            EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        }
        version++;
    }
    auto chunk2 = read(tablet_id_1, version);
    auto chunk3 = read(tablet_id_2, version);
    chunk0->remove_column_by_index(2);
    chunk1->remove_column_by_index(2);
    assert_chunk_equals(*chunk0, **chunk2);
    assert_chunk_equals(*chunk1, **chunk3);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id_1, version);
        check_local_persistent_index_meta(tablet_id_2, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_write_largedata) {
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const int N = 100;
    int64_t old_config = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 1024;
    for (int i = 0; i < N; i++) {
        auto [chunk0, indexes] = gen_data_and_index(kChunkSize, i, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    ASSERT_EQ(kChunkSize * N, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), N);
    for (int i = 0; i < N; i++) {
        EXPECT_EQ(new_tablet_metadata->rowsets(i).num_dels(), 0);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
    config::l0_max_mem_usage = old_config;
}

TEST_P(LakePrimaryKeyPublishTest, test_recover) {
    config::enable_primary_key_recover = true;
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    bool ingest_failure = true;
    std::string sync_point = "lake_index_load.1";
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        if (ingest_failure) {
            *(Status*)arg = Status::AlreadyExist("ut_test");
            ingest_failure = false;
        } else {
            ingest_failure = true;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
    }
    SyncPoint::GetInstance()->ClearCallBack(sync_point);
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
    config::enable_primary_key_recover = false;
}

TEST_P(LakePrimaryKeyPublishTest, test_recover_with_multi_reason) {
    config::enable_primary_key_recover = true;
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    auto old_l0_max_mem_usage = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10;
    std::vector<std::string> sync_points = {"lake_index_load.1", "update_num_del_stat", "delvec_inconsistent"};
    for (int i = 0; i < 30; i++) {
        std::string sync_point = sync_points[i % sync_points.size()];
        bool ingest_failure = true;
        SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
            if (ingest_failure) {
                *(Status*)arg = Status::AlreadyExist("ut_test");
                ingest_failure = false;
            } else {
                ingest_failure = true;
            }
        });
        SyncPoint::GetInstance()->EnableProcessing();
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
        SyncPoint::GetInstance()->ClearCallBack(sync_point);
        SyncPoint::GetInstance()->DisableProcessing();
    }
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 30);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
    config::enable_primary_key_recover = false;
}

TEST_P(LakePrimaryKeyPublishTest, test_recover_with_dels) {
    config::enable_primary_key_recover = true;
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 0, true, false);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::string sync_point = "lake_index_load.1";
    bool ingest_failure = true;
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        if (ingest_failure) {
            *(Status*)arg = Status::AlreadyExist("ut_test");
            ingest_failure = false;
        } else {
            ingest_failure = true;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    for (int i = 0; i < 6; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        if (i % 2 == 0) {
            // upsert
            ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        } else {
            // delete
            ASSERT_OK(delta_writer->write(*chunk1, indexes1.data(), indexes1.size()));
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
    }
    SyncPoint::GetInstance()->ClearCallBack(sync_point);
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_EQ(0, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    for (int i = 0; i < 6; i++) {
        EXPECT_EQ(new_tablet_metadata->rowsets(i).del_files_size(), i % 2);
    }
    ASSERT_EQ(0, read_rows(tablet_id, version));
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
    config::enable_primary_key_recover = false;
}

TEST_P(LakePrimaryKeyPublishTest, test_recover_with_dels2) {
    // Asserts the legacy del-file layout (deletes applied after all segments). Pin the feature off so it
    // keeps exercising that path now that lake_enable_pk_preserve_txn_delete_order defaults on.
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    config::lake_enable_pk_preserve_txn_delete_order = false;
    DeferOp reset_preserve([&]() { config::lake_enable_pk_preserve_txn_delete_order = old_preserve; });
    config::enable_primary_key_recover = true;
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 0, true, false);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    bool ingest_failure = true;
    std::string sync_point = "lake_index_load.1";
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        if (ingest_failure) {
            *(Status*)arg = Status::AlreadyExist("ut_test");
            ingest_failure = false;
        } else {
            ingest_failure = true;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    for (int i = 0; i < 6; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        // upsert
        const int64_t old_size = config::write_buffer_size;
        config::write_buffer_size = 1;
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        // delete
        for (int j = 0; j < i; j++) {
            ASSERT_OK(delta_writer->write(*chunk1, indexes1.data(), indexes1.size()));
        }
        if (i == 5) {
            ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        config::write_buffer_size = old_size;
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
    }
    SyncPoint::GetInstance()->ClearCallBack(sync_point);
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_EQ(0, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    for (int i = 0; i < 6; i++) {
        EXPECT_EQ(new_tablet_metadata->rowsets(i).del_files_size(), i);
    }
    ASSERT_EQ(0, read_rows(tablet_id, version));
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
    config::enable_primary_key_recover = false;
}

// Recover rebuilds the delvecs through a temporary in-memory primary index. The fixture's key is a single INT
// column, which V1 keeps as a native integer column but V2 encodes into a binary string, so that index must be
// built for the tablet's encoding. Every publish below fails its index load once and recovers, which replays the
// earlier rowsets: their segments as upserts and their del files as deletes.
TEST_P(LakePrimaryKeyPublishTest, test_recover_with_dels_v2_encoding) {
    // Only the cloud native index takes these V2 keys. The in-memory index of a lake tablet is built for V1 and fails
    // to load on colliding keys, and the local persistent index, which recover deletes, is rebuilt from the segments
    // with V1 keys that the keys of later publishes do not match.
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        GTEST_SKIP() << "requires cloud-native persistent index";
    }
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 0, true, false);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::string sync_point = "lake_index_load.1";
    bool ingest_failure = true;
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        if (ingest_failure) {
            *(Status*)arg = Status::AlreadyExist("ut_test");
            ingest_failure = false;
        } else {
            ingest_failure = true;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([&]() {
        SyncPoint::GetInstance()->ClearCallBack(sync_point);
        SyncPoint::GetInstance()->DisableProcessing();
    });
    for (int i = 0; i < 6; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        if (i % 2 == 0) {
            // upsert
            ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        } else {
            // delete
            ASSERT_OK(delta_writer->write(*chunk1, indexes1.data(), indexes1.size()));
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
    }
    ASSERT_EQ(0, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2, new_tablet_metadata->schema().primary_key_encoding_type());
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    for (int i = 0; i < 6; i++) {
        EXPECT_EQ(new_tablet_metadata->rowsets(i).del_files_size(), i % 2);
    }
}

// A publish that asks for recovery has already written to the cached index: the delete vector check fails
// after the upsert of kKey. Recovery cannot remove the index from the cache while another holder still
// references the entry, so it fails. Neither that holder nor the retry may then see the failed attempt's upsert.
// On top of it, kKey already points at the row this same publish writes, so the retry would delete that row and
// keep the old one.
TEST_P(LakePrimaryKeyPublishTest, test_retry_reloads_index_when_recover_cannot_remove_it) {
    constexpr int32_t kKey = 5;
    constexpr int32_t kOldValue = 50;
    constexpr int32_t kNewValue = 500;
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const auto tablet_id = _tablet_metadata->id();
    ASSERT_OK(publish_single_version(tablet_id, 2, write_single_upsert_txn(tablet_id, kKey, kOldValue)).status());
    const int64_t txn_id = write_single_upsert_txn(tablet_id, kKey, kNewValue);

    bool injected = false;
    SyncPoint::GetInstance()->SetCallBack("delvec_inconsistent", [&](void* arg) {
        if (!injected) {
            *(Status*)arg = Status::InternalError("ut_test");
            injected = true;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("delvec_inconsistent");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    {
        auto* other_holder = _update_mgr->index_cache().get(tablet_id);
        ASSERT_NE(nullptr, other_holder);
        DeferOp release_other_holder([&]() { _update_mgr->release_primary_index_cache(other_holder); });
        ASSERT_FALSE(publish_single_version(tablet_id, 3, txn_id).ok());
        ASSERT_TRUE(injected);
        // What a reader that probes the index before the retry checks, e.g. the auto-increment probe of a load.
        EXPECT_FALSE(other_holder->value().is_load(2));
        // Nor may the cache keep charging for the memory the unload freed.
        EXPECT_EQ(other_holder->value().memory_usage(), other_holder->size());
    }

    ASSERT_OK(publish_single_version(tablet_id, 3, txn_id).status());
    ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(2, published->rowsets_size());
    const IndexValue new_row(uint64_t{published->rowsets(1).id()} << 32);
    auto visible = visible_oracle(tablet_id, 3, kKey);
    EXPECT_EQ(1, visible.row_count);
    EXPECT_EQ(std::optional<int32_t>(kNewValue), visible.target_value);
    EXPECT_EQ(new_row, cached_point_get(tablet_id, kKey));
    _update_mgr->unload_and_remove_primary_index(tablet_id);
    EXPECT_EQ(new_row, prepare_and_point_get(published, 3, kKey));
}

TEST_P(LakePrimaryKeyPublishTest, test_index_load_failure) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    bool ingest_failure = true;
    std::string sync_point = "lake_index_load.1";
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        if (ingest_failure) {
            *(Status*)arg = Status::AlreadyExist("ut_test");
            ingest_failure = false;
        } else {
            ingest_failure = true;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    for (int i = 0; i < 6; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        // upsert
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_FALSE(publish_single_version(tablet_id, version + 1, txn_id).ok());
        ASSERT_TRUE(publish_single_version(tablet_id, version + 1, txn_id).ok());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
    }
    SyncPoint::GetInstance()->ClearCallBack(sync_point);
    SyncPoint::GetInstance()->DisableProcessing();
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_write_rebuild_persistent_index) {
    if (!GetParam().enable_persistent_index) {
        // only test persistent index
        return;
    }
    auto l0_max_mem_usage = config::l0_max_mem_usage;
    if (GetParam().persistent_index_type == PersistentIndexTypePB::CLOUD_NATIVE) {
        config::l0_max_mem_usage = 10;
    }
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
        // clear persistent index path
        EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
        std::string path = strings::Substitute(
                "$0/$1/", StorageEngine::instance()->get_persistent_index_store(tablet_id)->get_persistent_index_path(),
                tablet_id);
        ASSERT_OK(fs::remove_all(path));
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
    config::l0_max_mem_usage = l0_max_mem_usage;
}

TEST_P(LakePrimaryKeyPublishTest, test_batch_publish) {
    auto [chunk0, indexes0] = gen_data_and_index(kChunkSize, 0, true, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 0, false, false);
    auto base_version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::vector<int64_t> txn_ids;
    auto txn_id = next_id();
    txn_ids.emplace_back(txn_id);
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&_slot_pointers)
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk0, indexes0.data(), indexes0.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    txn_id = next_id();
    txn_ids.emplace_back(txn_id);
    ASSIGN_OR_ABORT(delta_writer, DeltaWriterBuilder()
                                          .set_tablet_manager(_tablet_mgr.get())
                                          .set_tablet_id(tablet_id)
                                          .set_txn_id(txn_id)
                                          .set_partition_id(_partition_id)
                                          .set_mem_tracker(_mem_tracker.get())
                                          .set_schema_id(_tablet_schema->id())
                                          .set_slot_descriptors(&_slot_pointers)
                                          .set_profile(&_dummy_runtime_profile)
                                          .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk1, indexes1.data(), indexes1.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    auto new_version = base_version + 2;
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 12);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
    EXPECT_EQ(0, read_rows(tablet_id, new_version));
    _tablet_mgr->prune_metacache();
    _update_mgr->try_remove_primary_index_cache(tablet_id);

    // publish again
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 12);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
    EXPECT_EQ(0, read_rows(tablet_id, new_version));
}

TEST_P(LakePrimaryKeyPublishTest, test_batch_publish_1) {
    // Every version records itself as the garbage link of the next one, so the link below tells which base
    // the retried publish recorded.
    ConfigResetGuard<int64_t> distance_guard(&config::lake_max_garbage_version_distance, 1);
    auto [chunk0, indexes0] = gen_data_and_index(kChunkSize, 0, false, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 0, false, true);
    auto [chunk2, indexes2] = gen_data_and_index(kChunkSize, 0, false, true);
    auto base_version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::vector<int64_t> txn_ids;
    auto txn_id = next_id();
    txn_ids.emplace_back(txn_id);
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&_slot_pointers)
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk0, indexes0.data(), indexes0.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    txn_id = next_id();
    txn_ids.emplace_back(txn_id);
    ASSIGN_OR_ABORT(delta_writer, DeltaWriterBuilder()
                                          .set_tablet_manager(_tablet_mgr.get())
                                          .set_tablet_id(tablet_id)
                                          .set_txn_id(txn_id)
                                          .set_partition_id(_partition_id)
                                          .set_mem_tracker(_mem_tracker.get())
                                          .set_schema_id(_tablet_schema->id())
                                          .set_slot_descriptors(&_slot_pointers)
                                          .set_profile(&_dummy_runtime_profile)
                                          .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk1, indexes1.data(), indexes1.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    auto new_version = base_version + 2;
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);

    txn_id = next_id();
    txn_ids.emplace_back(txn_id);
    ASSIGN_OR_ABORT(delta_writer, DeltaWriterBuilder()
                                          .set_tablet_manager(_tablet_mgr.get())
                                          .set_tablet_id(tablet_id)
                                          .set_txn_id(txn_id)
                                          .set_partition_id(_partition_id)
                                          .set_mem_tracker(_mem_tracker.get())
                                          .set_schema_id(_tablet_schema->id())
                                          .set_slot_descriptors(&_slot_pointers)
                                          .set_profile(&_dummy_runtime_profile)
                                          .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk2, indexes2.data(), indexes2.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    new_version = base_version + 3;
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    // The retry built on the version the first attempt produced (base_version + 2). That attempt wrote the
    // version to object storage, so the garbage chain links it and the garbage it records stays reachable.
    EXPECT_TRUE(FileSystem::Default()
                        ->path_exists(_tablet_mgr->tablet_metadata_location(tablet_id, base_version + 2))
                        .ok());
    EXPECT_EQ(base_version + 2, new_tablet_metadata->prev_garbage_version());
}

TEST_P(LakePrimaryKeyPublishTest, test_bundled_publish_retry_links_fe_base) {
    // Every version records itself as the garbage link of the next one, so the link below tells which base
    // the retried publish recorded.
    ConfigResetGuard<int64_t> distance_guard(&config::lake_max_garbage_version_distance, 1);
    const int64_t base_version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::vector<TxnInfoPB> txns;
    for (int i = 0; i < 2; i++) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, 0, false, true);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        TxnInfoPB txn;
        txn.set_txn_id(txn_id);
        txn.set_commit_time(time(nullptr));
        txn.set_combined_txn_log(false);
        txn.set_txn_type(TXN_NORMAL);
        txn.set_force_publish(false);
        txns.emplace_back(std::move(txn));
    }
    auto metadata_in_storage = [&](int64_t version) {
        auto fs = FileSystem::Default();
        return fs->path_exists(_tablet_mgr->tablet_metadata_location(tablet_id, version)).ok() ||
               fs->path_exists(_tablet_mgr->bundle_tablet_metadata_location(tablet_id, version)).ok();
    };

    // First attempt, with file bundling: the tablet finishes the first txn and hands the metadata back instead
    // of writing it. The caller never writes the bundle, as when another tablet of the partition failed, so
    // version 2 exists in the metacache only while the primary index has already moved on to it.
    ASSERT_OK(publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), base_version, base_version + 1,
                              std::span<const TxnInfoPB>(txns.data(), 1), true)
                      .status());
    ASSERT_FALSE(metadata_in_storage(base_version + 1));
    ASSERT_EQ(base_version + 1, _update_mgr->get_primary_index_data_version(tablet_id));

    // FE retries with one more txn. The publish builds on version 2, but vacuum could never read that
    // version, so the garbage chain links the version FE asked for.
    ASSIGN_OR_ABORT(auto new_tablet_metadata, publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id),
                                                              base_version, base_version + 2, txns, true));
    EXPECT_EQ(base_version + 2, new_tablet_metadata->version());
    EXPECT_EQ(2, new_tablet_metadata->rowsets_size());
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
    EXPECT_EQ(base_version + 2, _update_mgr->get_primary_index_data_version(tablet_id));
    EXPECT_FALSE(metadata_in_storage(base_version + 1));
    EXPECT_EQ(base_version, new_tablet_metadata->prev_garbage_version());
}

TEST_P(LakePrimaryKeyPublishTest, test_transform_batch_to_single) {
    auto [chunk0, indexes0] = gen_data_and_index(kChunkSize, 0, false, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 0, false, true);
    auto base_version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::vector<int64_t> txn_ids;
    auto txn_id1 = next_id();
    txn_ids.emplace_back(txn_id1);
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id1)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&_slot_pointers)
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk0, indexes0.data(), indexes0.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    auto txn_id2 = next_id();
    txn_ids.emplace_back(txn_id2);
    ASSIGN_OR_ABORT(delta_writer, DeltaWriterBuilder()
                                          .set_tablet_manager(_tablet_mgr.get())
                                          .set_tablet_id(tablet_id)
                                          .set_txn_id(txn_id2)
                                          .set_partition_id(_partition_id)
                                          .set_mem_tracker(_mem_tracker.get())
                                          .set_schema_id(_tablet_schema->id())
                                          .set_slot_descriptors(&_slot_pointers)
                                          .set_profile(&_dummy_runtime_profile)
                                          .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(*chunk1, indexes1.data(), indexes1.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    auto new_version = base_version + 2;
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);

    // transform to single publish
    new_version = base_version + 1;
    ASSERT_OK(publish_single_version(tablet_id, new_version, txn_id1).status());
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 0);

    new_version = base_version + 2;
    ASSERT_OK(publish_single_version(tablet_id, new_version, txn_id2).status());
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 12);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
}

TEST_P(LakePrimaryKeyPublishTest, test_mem_tracker) {
    EXPECT_EQ(10 * 1024 * 1024, _mem_tracker->limit());
    EXPECT_EQ(10 * 1024 * 1024 * config::lake_pk_preload_memory_limit_percent / 100,
              _update_mgr->compaction_state_mem_tracker()->limit());
    EXPECT_EQ(10 * 1024 * 1024 * config::lake_pk_preload_memory_limit_percent / 100,
              _update_mgr->update_state_mem_tracker()->limit());
}

TEST_P(LakePrimaryKeyPublishTest, test_write_with_clear_txnlog) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        auto txn_log_st = delta_writer->finish_with_txnlog();
        ASSERT_OK(txn_log_st);
        _tablet_mgr->prune_metacache();
        std::const_pointer_cast<TxnLogPB>(txn_log_st.value())->Clear();
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_write_with_cloud_native_index_rebuild) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    std::vector<ChunkPtr> chunk_vec;
    std::vector<std::vector<uint32_t>> indexes_vec;
    auto [chunk0, indexes0] = gen_data_and_index(kChunkSize * 3, 0, true, true);
    chunk_vec.push_back(chunk0);
    indexes_vec.push_back(indexes0);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize * 3, 1, true, true);
    chunk_vec.push_back(chunk1);
    indexes_vec.push_back(indexes1);
    auto [chunk2, indexes2] = gen_data_and_index(kChunkSize * 3, 2, true, true);
    chunk_vec.push_back(chunk2);
    indexes_vec.push_back(indexes2);
    auto [chunk3, indexes3] = gen_data_and_index(kChunkSize * 3, 3, true, true);
    chunk_vec.push_back(chunk3);
    indexes_vec.push_back(indexes3);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    auto do_load_func = [&]() {
        for (int i = 0; i < 4; i++) {
            int64_t txn_id = next_id();
            ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                       .set_tablet_manager(_tablet_mgr.get())
                                                       .set_tablet_id(tablet_id)
                                                       .set_txn_id(txn_id)
                                                       .set_partition_id(_partition_id)
                                                       .set_mem_tracker(_mem_tracker.get())
                                                       .set_schema_id(_tablet_schema->id())
                                                       .set_profile(&_dummy_runtime_profile)
                                                       .build());
            ASSERT_OK(delta_writer->open());
            ASSERT_OK(delta_writer->write(*chunk_vec[i], indexes_vec[i].data(), indexes_vec[i].size()));
            auto txn_log_st = delta_writer->finish_with_txnlog();
            ASSERT_OK(txn_log_st);
            delta_writer->close();
            // Publish version
            ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
            version++;
        }
    };
    // 1. first time
    const auto old_val = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10;
    do_load_func();
    config::l0_max_mem_usage = old_val;
    ASSERT_EQ(kChunkSize * 3 * 4, read_rows(tablet_id, version));
    // 2. release persistent index and rebuild index
    _update_mgr->unload_and_remove_primary_index(tablet_id);
    // 3. second time
    do_load_func();
    ASSERT_EQ(kChunkSize * 3 * 4, read_rows(tablet_id, version));
}

// RB-2077. A publish that finds the primary index cold rebuilds the rows no sstable in the metadata covers, and
// the rebuild flushes the memtable once it is full. Those flushes run asynchronously, and their sstables used to
// reach the metadata only when a later flush merged them: on a tablet written a few rows at a time no later
// flush came, the index left the cache, and every following publish rebuilt -- and flushed -- the same rows
// again. The publish that rebuilt the index now waits for those flushes, so a reload after it rebuilds nothing.
TEST_P(LakePrimaryKeyPublishTest, test_cold_index_publish_persists_rebuild_flush) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    const int64_t tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    // Upserts keys [shift * n, (shift + 1) * n) and publishes them.
    auto write_and_publish = [&](int n, int shift) -> TabletMetadataPtr {
        auto [chunk, indexes] = gen_data_and_index(n, shift, true, true);
        const int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSIGN_OR_ABORT(auto metadata, publish_single_version(tablet_id, version + 1, txn_id));
        version++;
        return metadata;
    };
    // The rows a load of |metadata| would rebuild from segments. Counts the segment the last sstable reaches into
    // whole, so it is at least that segment's rows. (This branch's publish runs on a pool thread that does not
    // carry the caller's trace, so the rebuild_index_num_rows trace counter is not visible here.)
    auto rebuild_rows = [](const TabletMetadataPtr& metadata) {
        return LakePersistentIndex::need_rebuild_counts(*metadata, metadata->sstable_meta()).second;
    };
    const int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    const int32_t old_files_threshold = config::cloud_native_pk_index_rebuild_files_threshold;
    DeferOp restore_config([&]() {
        config::l0_max_mem_usage = old_l0_max_mem_usage;
        config::cloud_native_pk_index_rebuild_files_threshold = old_files_threshold;
    });

    // 1. A first load whose commit flushes everything: the metadata gets its first sstables.
    config::cloud_native_pk_index_rebuild_files_threshold = 1;
    auto metadata = write_and_publish(kChunkSize, 0);
    ASSERT_GT(metadata->sstable_meta().sstables_size(), 0);
    config::cloud_native_pk_index_rebuild_files_threshold = old_files_threshold;
    // 2. Loads that stay in the memtable, so a reload has to rebuild them.
    write_and_publish(kChunkSize, 1);
    metadata = write_and_publish(kChunkSize, 2);
    ASSERT_GE(rebuild_rows(metadata), 2 * kChunkSize);
    const int sstables_before = metadata->sstable_meta().sstables_size();

    // 3. Evict the index. The next publish rebuilds those rows, flushing as it goes, and persists what it flushed.
    _update_mgr->unload_and_remove_primary_index(tablet_id);
    config::l0_max_mem_usage = 10;
    metadata = write_and_publish(kChunkSize, 3);
    EXPECT_GT(metadata->sstable_meta().sstables_size(), sstables_before);
    // Only this publish's own segment is left for a reload. Before the fix the sstables the rebuild and the publish
    // flushed last were lost, and a reload rebuilt at least the previous publish's rows again.
    EXPECT_LE(rebuild_rows(metadata), kChunkSize);

    // 4. Evict again and reload: the index is still right.
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    _update_mgr->unload_and_remove_primary_index(tablet_id);
    write_and_publish(kChunkSize, 4);
    ASSERT_EQ(kChunkSize * 5, read_rows(tablet_id, version));
    // Overwrite every key once more from a cold index: a wrong index would leave duplicates behind.
    _update_mgr->unload_and_remove_primary_index(tablet_id);
    for (int shift = 0; shift < 5; shift++) {
        write_and_publish(kChunkSize, shift);
    }
    ASSERT_EQ(kChunkSize * 5, read_rows(tablet_id, version));
}

// Once a reload would rebuild too many files, commit flushes the memtable, and that flush reaches the metadata of
// the same publish. It used to be asynchronous, so its sstable waited for the next flush to be merged, and the
// rebuild count it was meant to cut stayed where it was.
TEST_P(LakePrimaryKeyPublishTest, test_too_many_rebuild_files_flush_reaches_metadata) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    const int64_t tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    const int32_t old_files_threshold = config::cloud_native_pk_index_rebuild_files_threshold;
    DeferOp restore_config([&]() { config::cloud_native_pk_index_rebuild_files_threshold = old_files_threshold; });
    config::cloud_native_pk_index_rebuild_files_threshold = 2;
    TabletMetadataPtr metadata;
    for (int i = 0; i < 4; i++) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, i, true, true);
        const int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSIGN_OR_ABORT(metadata, publish_single_version(tablet_id, version + 1, txn_id));
        version++;
        // Never more than threshold - 1 files left to rebuild after a publish.
        auto [file_cnt, row_cnt] = LakePersistentIndex::need_rebuild_counts(*metadata, metadata->sstable_meta());
        EXPECT_LT(file_cnt, 2) << "publish " << i;
    }
    EXPECT_GT(metadata->sstable_meta().sstables_size(), 0);
    _update_mgr->unload_and_remove_primary_index(tablet_id);
    ASSERT_EQ(kChunkSize * 4, read_rows(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_index_rebuild_with_dels) {
    std::vector<std::pair<ChunkPtr, std::vector<uint32_t>>> chunks;
    // upsert + delete
    chunks.push_back(gen_data_and_index(kChunkSize, 0, true, true));
    chunks.push_back(gen_data_and_index(kChunkSize, 0, false, false));
    chunks.push_back(gen_data_and_index(kChunkSize, 1, true, true));
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    auto old_val = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 2;
    // publish upsert and delete on different txn
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[2].first), chunks[2].second.data(), chunks[2].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::l0_max_mem_usage = old_val;
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[1].first), chunks[1].second.data(), chunks[1].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_rows(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).del_files_size(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_rows(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).del_files_size(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_rows(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).del_files_size(), 1);
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, version));
    // clear index, and then rebuild
    EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
    {
        // re write chunk0
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size() / 2));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 4);
    EXPECT_EQ(new_tablet_metadata->rowsets(3).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(3).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(3).num_rows(), kChunkSize / 2);
    EXPECT_EQ(new_tablet_metadata->rowsets(3).del_files_size(), 0);
    EXPECT_EQ(kChunkSize + kChunkSize / 2, read_rows(tablet_id, version));
    // Compaction
    {
        auto old_val = config::lake_pk_compaction_min_input_segments;
        config::lake_pk_compaction_min_input_segments = 1;
        int64_t txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
        EXPECT_EQ(100, task_context->progress.value());
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        config::lake_pk_compaction_min_input_segments = old_val;
    }
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(kChunkSize + kChunkSize / 2, read_rows(tablet_id, version));
    // clear index, and then rebuild
    EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
    {
        // re write chunk0
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(kChunkSize * 2, read_rows(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_index_rebuild_with_dels2) {
    // Asserts the legacy del-file layout (deletes applied after all segments). Pin the feature off so it
    // keeps exercising that path now that lake_enable_pk_preserve_txn_delete_order defaults on.
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    config::lake_enable_pk_preserve_txn_delete_order = false;
    DeferOp reset_preserve([&]() { config::lake_enable_pk_preserve_txn_delete_order = old_preserve; });
    std::vector<std::pair<ChunkPtr, std::vector<uint32_t>>> chunks;
    // upsert + delete
    chunks.push_back(gen_data_and_index(kChunkSize, 0, true, true));
    chunks.push_back(gen_data_and_index(kChunkSize, 0, false, false));
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const int64_t old_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    auto old_val = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 1;
    // publish upsert and delete on one txn
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->write(*(chunks[1].first), chunks[1].second.data(), chunks[1].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::write_buffer_size = old_size;
    config::l0_max_mem_usage = old_val;

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_rows(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).del_files_size(), 1);
    EXPECT_EQ(0, read_rows(tablet_id, version));
    // clear index, and then rebuild
    EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
    {
        // re write chunk0
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_rows(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).del_files_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_rows(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).del_files_size(), 0);
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_index_rebuild_with_dels3) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    std::vector<std::pair<ChunkPtr, std::vector<uint32_t>>> chunks;
    //delete * 2
    chunks.push_back(gen_data_and_index(kChunkSize, 0, false, false));
    chunks.push_back(gen_data_and_index(kChunkSize, 1, true, false));
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // publish two delete on different txn
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[1].first), chunks[1].second.data(), chunks[1].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // compact
    {
        auto old_val = config::lake_pk_compaction_min_input_segments;
        config::lake_pk_compaction_min_input_segments = 1;
        int64_t txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
        EXPECT_EQ(100, task_context->progress.value());
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        config::lake_pk_compaction_min_input_segments = old_val;
    }

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).del_files_size(), 2);
}

TEST_P(LakePrimaryKeyPublishTest, test_index_rebuild_with_dels4) {
    // Asserts the legacy del-file layout (deletes applied after all segments). Pin the feature off so it
    // keeps exercising that path now that lake_enable_pk_preserve_txn_delete_order defaults on.
    const bool old_preserve = config::lake_enable_pk_preserve_txn_delete_order;
    config::lake_enable_pk_preserve_txn_delete_order = false;
    DeferOp reset_preserve([&]() { config::lake_enable_pk_preserve_txn_delete_order = old_preserve; });
    std::vector<std::pair<ChunkPtr, std::vector<uint32_t>>> chunks;
    // upsert + delete
    chunks.push_back(gen_data_and_index(kChunkSize, 0, true, true));
    chunks.push_back(gen_data_and_index(kChunkSize, 0, false, false));
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const int64_t old_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    auto old_val = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 1;
    // publish upsert and delete on one txn
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->write(*(chunks[1].first), chunks[1].second.data(), chunks[1].second.size()));
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::write_buffer_size = old_size;
    config::l0_max_mem_usage = old_val;

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).segment_metas_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).del_files_size(), 1);
    EXPECT_EQ(0, read_rows(tablet_id, version));

    // compact
    {
        auto old_val = config::lake_pk_compaction_min_input_segments;
        config::lake_pk_compaction_min_input_segments = 1;
        int64_t txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
        EXPECT_EQ(100, task_context->progress.value());
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        config::lake_pk_compaction_min_input_segments = old_val;
    }
    // clear index, and then rebuild
    EXPECT_TRUE(_update_mgr->try_remove_primary_index_cache(tablet_id));
    {
        // re write chunk0
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*(chunks[0].first), chunks[0].second.data(), chunks[0].second.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    EXPECT_EQ(kChunkSize, read_rows(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_cloud_native_index_minor_compact_because_files) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        GTEST_SKIP() << "this case only for cloud native index";
    }
    ConfigResetGuard guard(&config::pk_index_memtable_max_count, 1);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i <= config::cloud_native_pk_index_rebuild_files_threshold; i++) {
        auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        if (i == config::cloud_native_pk_index_rebuild_files_threshold - 2) {
            // last one, check need rebuilt file cnt
            ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
            EXPECT_EQ(new_tablet_metadata->sstable_meta().sstables_size(), 0);
            EXPECT_EQ(
                    LakePersistentIndex::need_rebuild_counts(*new_tablet_metadata, new_tablet_metadata->sstable_meta())
                            .first,
                    config::cloud_native_pk_index_rebuild_files_threshold - 1);
        }
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    // make sure generate sst files
    EXPECT_TRUE(new_tablet_metadata->sstable_meta().sstables_size() > 0);
}

TEST_P(LakePrimaryKeyPublishTest, test_cloud_native_index_minor_compact_because_del_files) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        GTEST_SKIP() << "this case only for cloud native index";
    }
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < config::cloud_native_pk_index_rebuild_files_threshold; i++) {
        auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, false);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        // Each publish adds a segment and a del file. The one that would leave threshold files to rebuild flushes.
        if (i == config::cloud_native_pk_index_rebuild_files_threshold / 2 - 2) {
            ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
            EXPECT_EQ(new_tablet_metadata->sstable_meta().sstables_size(), 0);
            EXPECT_EQ(
                    LakePersistentIndex::need_rebuild_counts(*new_tablet_metadata, new_tablet_metadata->sstable_meta())
                            .first,
                    config::cloud_native_pk_index_rebuild_files_threshold - 2);
        } else if (i == config::cloud_native_pk_index_rebuild_files_threshold / 2 - 1) {
            ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
            EXPECT_GT(new_tablet_metadata->sstable_meta().sstables_size(), 0);
            EXPECT_LT(
                    LakePersistentIndex::need_rebuild_counts(*new_tablet_metadata, new_tablet_metadata->sstable_meta())
                            .first,
                    config::cloud_native_pk_index_rebuild_files_threshold);
        }
    }
    ASSERT_EQ(0, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    // make sure generate sst files
    EXPECT_TRUE(new_tablet_metadata->sstable_meta().sstables_size() > 0);
}

TEST_P(LakePrimaryKeyPublishTest, test_cloud_native_index_minor_compact_because_rows) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        GTEST_SKIP() << "this case only for cloud native index";
    }
    // Set row threshold to kChunkSize * 2 rows: the 2nd write would leave that many rows to rebuild,
    // so its commit flushes.
    ConfigResetGuard row_guard(&config::cloud_native_pk_index_rebuild_rows_threshold, (int64_t)kChunkSize * 2);
    ConfigResetGuard memtable_guard(&config::pk_index_memtable_max_count, 1);

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    for (int i = 0; i < 3; i++) {
        auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (i == 0) {
            // One write is below the threshold: no sstable yet.
            EXPECT_EQ(new_tablet_metadata->sstable_meta().sstables_size(), 0);
            EXPECT_EQ(
                    LakePersistentIndex::need_rebuild_counts(*new_tablet_metadata, new_tablet_metadata->sstable_meta())
                            .second,
                    kChunkSize);
        } else if (i == 1) {
            // The 2nd write reaches it, and its own commit flushes.
            EXPECT_GT(new_tablet_metadata->sstable_meta().sstables_size(), 0);
            EXPECT_LT(
                    LakePersistentIndex::need_rebuild_counts(*new_tablet_metadata, new_tablet_metadata->sstable_meta())
                            .second,
                    kChunkSize * 2);
        }
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    // The row threshold must have triggered an early flush.
    EXPECT_TRUE(new_tablet_metadata->sstable_meta().sstables_size() > 0);
}

TEST_P(LakePrimaryKeyPublishTest, test_individual_index_compaction) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        GTEST_SKIP() << "this case only for cloud native index";
    }
    ConfigResetGuard guard(&config::pk_index_memtable_max_count, 1);
    ConfigResetGuard guard2(&config::enable_pk_index_parallel_execution, false);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    {
        // 1. upsert
        auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 0);
    // 2. multiple time delete, try to generate lots of small sst files
    int64_t old_config = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 1;
    for (int i = 0; i < 51; i++) {
        auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 1, true, false);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::l0_max_mem_usage = old_config;
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 52);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->sstable_meta().sstables_size(), 51);
    EXPECT_TRUE(compaction_score(_tablet_mgr.get(), new_tablet_metadata) > 10);
    // 3. compaction without sst
    {
        auto old_val = config::lake_pk_compaction_min_input_segments;
        auto old_val2 = config::lake_pk_index_sst_max_compaction_versions;
        config::lake_pk_compaction_min_input_segments = 1;
        config::lake_pk_index_sst_max_compaction_versions = 1;
        int64_t txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
        EXPECT_EQ(100, task_context->progress.value());
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        config::lake_pk_compaction_min_input_segments = old_val;
        config::lake_pk_index_sst_max_compaction_versions = old_val2;
    }
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 0);
    size_t sst_cnt = new_tablet_metadata->sstable_meta().sstables_size();
    EXPECT_EQ(sst_cnt, 51);
    EXPECT_EQ(compaction_score(_tablet_mgr.get(), new_tablet_metadata), 76.5);
    // 4. compaction with sst
    {
        int64_t txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
        EXPECT_EQ(100, task_context->progress.value());
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(compaction_score(_tablet_mgr.get(), new_tablet_metadata), 3);
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 0);
    EXPECT_EQ(new_tablet_metadata->sstable_meta().sstables_size(), 2);
    EXPECT_TRUE(new_tablet_metadata->orphan_files_size() >= (sst_cnt - 1));
}

TEST_P(LakePrimaryKeyPublishTest, test_publish_with_lazy_load) {
    const size_t N = 40000;
    auto [chunk0, indexes] = gen_data_and_index(N, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    int64_t old_val = config::pk_column_lazy_load_threshold_bytes;
    config::pk_column_lazy_load_threshold_bytes = 1;
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::pk_column_lazy_load_threshold_bytes = old_val;
    ASSERT_EQ(N, read_rows(tablet_id, version));
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_aggregate_publish_version) {
    const size_t N = 100;
    auto [chunk0, indexes] = gen_data_and_index(N, 0, true, true);
    auto version = 1;
    std::vector<int64_t> tablet_ids;
    // tablet 1
    auto tablet_id1 = _tablet_metadata->id();
    tablet_ids.push_back(tablet_id1);
    // tablet 2
    _tablet_metadata->set_id(next_id());
    auto tablet_id2 = _tablet_metadata->id();
    tablet_ids.push_back(tablet_id2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    // tablet 3
    _tablet_metadata->set_id(next_id());
    auto tablet_id3 = _tablet_metadata->id();
    tablet_ids.push_back(tablet_id3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    int64_t txn_id = next_id();
    for (int i = 0; i < tablet_ids.size(); i++) {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_ids[i])
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    {
        ASSERT_OK(aggregate_publish_version(tablet_ids, version + 1, txn_id));
        version++;
    }

    // check result.
    for (int i = 0; i < tablet_ids.size(); i++) {
        ASSERT_EQ(N, read_rows(tablet_ids[i], version));
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_data_file_sharing) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    std::vector<int64_t> tablet_ids;
    auto version = 1;
    // tablet-1
    auto tablet_id1 = _tablet_metadata->id();
    tablet_ids.push_back(tablet_id1);
    // tablet-2
    _tablet_metadata->set_id(next_id());
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    auto tablet_id2 = _tablet_metadata->id();
    tablet_ids.push_back(tablet_id2);
    // tablet-3
    _tablet_metadata->set_id(next_id());
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    auto tablet_id3 = _tablet_metadata->id();
    tablet_ids.push_back(tablet_id3);
    for (int i = 0; i < 3; i++) {
        std::unique_ptr<BundleWritableFileContext> context = std::make_unique<BundleWritableFileContext>();
        int64_t txn_id = next_id();
        std::vector<std::unique_ptr<DeltaWriter>> delta_writers;
        for (int64_t tid : tablet_ids) {
            ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                       .set_tablet_manager(_tablet_mgr.get())
                                                       .set_tablet_id(tid)
                                                       .set_txn_id(txn_id)
                                                       .set_partition_id(_partition_id)
                                                       .set_mem_tracker(_mem_tracker.get())
                                                       .set_schema_id(_tablet_schema->id())
                                                       .set_profile(&_dummy_runtime_profile)
                                                       .set_bundle_writable_file_context(context.get())
                                                       .build());
            ASSERT_OK(delta_writer->open());
            delta_writers.push_back(std::move(delta_writer));
        }
        for (auto& delta_writer : delta_writers) {
            ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
            ASSERT_OK(delta_writer->finish_with_txnlog());
            delta_writer->close();
        }
        // Publish version
        for (int64_t tid : tablet_ids) {
            ASSERT_OK(publish_single_version(tid, version + 1, txn_id).status());
        }
        version++;
    }
    for (int64_t tid : tablet_ids) {
        ASSERT_EQ(kChunkSize, read_rows(tid, version));
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_write_with_delvec_corrupt) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("MetaFileBuilder::_finalize_delvec");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("MetaFileBuilder::_finalize_delvec", [](void* buf) {
        auto* b = static_cast<Buffer<uint8_t>*>(buf);
        if (b != nullptr && b->size() > 1) {
            (*b)[1] = static_cast<uint8_t>('4');
        }
    });
    for (int i = 0; i < 2; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_update_mgr->mem_tracker()->consumption() > 0);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    _tablet_mgr->prune_metacache();
    // read with delvec corrupt
    ASSERT_ERROR(read(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_parallel_upsert_with_multiple_memtables) {
    bool old_enable_pk_index_parallel_execution = config::enable_pk_index_parallel_execution;
    int64_t old_pk_index_parallel_execution_min_rows = config::pk_index_parallel_execution_min_rows;
    int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    int64_t old_pk_index_memtable_max_count = config::pk_index_memtable_max_count;
    config::l0_max_mem_usage = 10;
    config::enable_pk_index_parallel_execution = true;
    config::pk_index_parallel_execution_min_rows = 4096;
    config::pk_index_memtable_max_count = 3;
    const int64_t chunk_size = 3 * 4096;
    auto [chunk0, indexes] = gen_data_and_index(chunk_size, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        EXPECT_TRUE(_update_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_update_mgr->mem_tracker()->consumption() > 0);
    ASSERT_EQ(chunk_size, read_rows(tablet_id, version));
    if (config::enable_pk_index_parallel_execution) {
        ExecEnv::GetInstance()->pk_index_memtable_flush_thread_pool()->wait();
    }
    // reset configs
    config::enable_pk_index_parallel_execution = old_enable_pk_index_parallel_execution;
    config::pk_index_parallel_execution_min_rows = old_pk_index_parallel_execution_min_rows;
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    config::pk_index_memtable_max_count = old_pk_index_memtable_max_count;
}

// Regression for the compaction-publish optimization that skips loading output segment footers:
// on the default path (experimental_lake_ignore_lost_segment=false) execute_without_update_index()
// takes each output segment's row count from the tablet metadata (output_segment_num_rows()) instead
// of Rowset::load_segments(). Verify a cloud-native compaction still processes every output segment
// correctly (preserving all live rows) when no segment footer is loaded.
TEST_P(LakePrimaryKeyPublishTest, test_light_compaction_publish_row_count_from_metadata) {
    // execute_without_update_index (gated on op_compaction.ssts + a cloud-native index) only applies to
    // the cloud-native persistent index; skip the LOCAL / in-memory index parameterizations.
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        GTEST_SKIP() << "requires cloud-native persistent index";
    }
    // Precondition: the fast path (no segment-footer load) is the default.
    ASSERT_FALSE(config::experimental_lake_ignore_lost_segment);

    // Build index SSTs during load (write_buffer_size forces multi-segment rowsets; the 1-byte eager
    // threshold builds an index SST for each) so the compaction carries op_compaction.ssts and
    // light_publish_primary_compaction dispatches to execute_without_update_index (the path under test)
    // rather than resolver->execute(). This is the recipe proven deterministic by pk_tablet_sst_writer_test.
    ConfigResetGuard<int64_t> g_write_buffer(&config::write_buffer_size, 512);
    ConfigResetGuard<int64_t> g_eager_threshold(&config::pk_index_eager_build_threshold_bytes, 1);
    ConfigResetGuard<int64_t> g_min_input_segments(&config::lake_pk_compaction_min_input_segments, 2);

    auto tablet_id = _tablet_metadata->id();
    // The fixture's default single-INT-key schema uses PK encoding V1, for which eager PK index SST build
    // is unsupported (a single non-VARCHAR/CHAR key needs V2 encoding); switch to V2 so the load and
    // compaction build the index SSTs that route publish through execute_without_update_index.
    _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    // 3 chunks of 80 rows each (240 distinct keys, 0..239), re-upserted by every rowset so the compaction
    // has real dedup work and builds an index SST. The resolver must generate a delvec for every output
    // segment, so a wrong per-segment row count (mis-advancing the rows-mapper) would corrupt the result.
    // All chunks are 80 rows, so one index vector serves all writes.
    auto [chunk0, indexes] = gen_data_and_index(80, /*shift=*/0, /*random_shuffle=*/false, /*upsert=*/true);
    auto chunk1 = gen_data(80, /*shift=*/1, /*random_shuffle=*/false, /*upsert=*/true);
    auto chunk2 = gen_data(80, /*shift=*/2, /*random_shuffle=*/false, /*upsert=*/true);

    int64_t version = 1;
    for (int i = 0; i < 4; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .set_slot_descriptors(&_slot_pointers)
                                         .set_profile(&_dummy_runtime_profile)
                                         .build());
        CHECK_OK(dw->open());
        CHECK_OK(dw->write(*chunk0, indexes.data(), indexes.size()));
        CHECK_OK(dw->write(*chunk1, indexes.data(), indexes.size()));
        CHECK_OK(dw->write(*chunk2, indexes.data(), indexes.size()));
        CHECK_OK(dw->finish_with_txnlog());
        dw->close();
        // The load eagerly built an index SST -- the precondition for the compaction below to carry
        // op_compaction.ssts and thus dispatch to execute_without_update_index.
        ASSIGN_OR_ABORT(auto wlog, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_GT(wlog->op_write().ssts_size(), 0);
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    EXPECT_EQ(240, read_rows(tablet_id, version));

    // Compact the rowsets into one; the eager-built index ssts drive
    // light_publish_primary_compaction -> execute_without_update_index.
    int64_t txn_id = next_id();
    auto ctx = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(ctx.get()));
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));

    // Assert the compaction built an index SST so publish takes execute_without_update_index (the path
    // under test), not resolver->execute() -- otherwise this test would silently exercise nothing.
    ASSIGN_OR_ABORT(auto txnlog, _tablet_mgr->get_txn_log(tablet_id, txn_id));
    ASSERT_GT(txnlog->op_compaction().ssts_size(), 0);

    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    version++;

    // The compaction preserves every live row. The publish goes through
    // light_publish_primary_compaction -> execute_without_update_index (the path under test), where a
    // wrong per-segment row count (from output_segment_num_rows()) would mis-advance the rows-mapper and
    // drop or duplicate rows.
    EXPECT_EQ(240, read_rows(tablet_id, version));
}

// Companion covering the experimental_lake_ignore_lost_segment=true branch, where
// execute_without_update_index falls back to loading the output segments (the pre-optimization
// behavior). Verify the compaction still publishes correctly when segments are loaded.
TEST_P(LakePrimaryKeyPublishTest, test_light_compaction_publish_loads_segments_under_ignore_lost_flag) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        GTEST_SKIP() << "requires cloud-native persistent index";
    }
    ConfigResetGuard<bool> g_ignore_lost(&config::experimental_lake_ignore_lost_segment, true);
    // Same index-SST-during-load recipe as the companion test (proven by pk_tablet_sst_writer_test) so
    // the compaction carries op_compaction.ssts and publish dispatches to execute_without_update_index,
    // which -- with the flag on -- loads the output segments instead of reading counts from metadata.
    ConfigResetGuard<int64_t> g_write_buffer(&config::write_buffer_size, 512);
    ConfigResetGuard<int64_t> g_eager_threshold(&config::pk_index_eager_build_threshold_bytes, 1);
    ConfigResetGuard<int64_t> g_min_input_segments(&config::lake_pk_compaction_min_input_segments, 2);

    auto tablet_id = _tablet_metadata->id();
    // Switch to PK encoding V2 (see the companion test) so the load and compaction build index SSTs and
    // publish reaches execute_without_update_index -- here, with the flag on, its load-segments branch.
    _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    // 3 chunks of 80 rows each (240 distinct keys, 0..239), re-upserted by every rowset so the compaction
    // has real dedup work and builds an index SST. All chunks are 80 rows, so one index vector serves all
    // writes.
    auto [chunk0, indexes] = gen_data_and_index(80, /*shift=*/0, /*random_shuffle=*/false, /*upsert=*/true);
    auto chunk1 = gen_data(80, /*shift=*/1, /*random_shuffle=*/false, /*upsert=*/true);
    auto chunk2 = gen_data(80, /*shift=*/2, /*random_shuffle=*/false, /*upsert=*/true);

    int64_t version = 1;
    for (int i = 0; i < 4; i++) {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .set_slot_descriptors(&_slot_pointers)
                                         .set_profile(&_dummy_runtime_profile)
                                         .build());
        CHECK_OK(dw->open());
        CHECK_OK(dw->write(*chunk0, indexes.data(), indexes.size()));
        CHECK_OK(dw->write(*chunk1, indexes.data(), indexes.size()));
        CHECK_OK(dw->write(*chunk2, indexes.data(), indexes.size()));
        CHECK_OK(dw->finish_with_txnlog());
        dw->close();
        ASSIGN_OR_ABORT(auto wlog, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_GT(wlog->op_write().ssts_size(), 0);
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    EXPECT_EQ(240, read_rows(tablet_id, version));

    int64_t txn_id = next_id();
    auto ctx = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(ctx.get()));
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));

    // The compaction eagerly built an index SST, so publish takes execute_without_update_index and --
    // with the flag on -- the load-segments branch. Assert the precondition so the test fails loudly
    // (rather than silently taking resolver->execute()) if that ever stops holding.
    ASSIGN_OR_ABORT(auto txnlog, _tablet_mgr->get_txn_log(tablet_id, txn_id));
    ASSERT_GT(txnlog->op_compaction().ssts_size(), 0);

    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    version++;

    // Segments were loaded (flag on), so every live row survives the compaction.
    EXPECT_EQ(240, read_rows(tablet_id, version));
}

// Verify the publish path emits the trace counters added to attribute a slow lake publish. The test
// harness publishes via lake::publish_version (bypassing the LakeServiceImpl RPC layer), so it covers
// the counters on that path -- finalize (delvec write + metadata put) and the compaction internals --
// but not publish_tablet_total_us, which is emitted in the RPC handler.
TEST_P(LakePrimaryKeyPublishTest, test_publish_emits_trace_counters) {
    auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    for (int i = 0; i < 3; i++) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, /*shift=*/i, /*random_shuffle=*/false,
                                                   /*upsert=*/true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .set_slot_descriptors(&_slot_pointers)
                                         .set_profile(&_dummy_runtime_profile)
                                         .build());
        CHECK_OK(dw->open());
        CHECK_OK(dw->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(dw->finish_with_txnlog());
        dw->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    int64_t txn_id = next_id();
    auto old_min = config::lake_pk_compaction_min_input_segments;
    config::lake_pk_compaction_min_input_segments = 1;
    DeferOp reset_min([&] { config::lake_pk_compaction_min_input_segments = old_min; });
    auto ctx = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(ctx.get()));
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));

    // Publish the compaction txn under an adopted trace; the publish runs synchronously on this thread,
    // so the counters land on `trace`.
    TxnInfoPB txn_info;
    txn_info.set_txn_id(txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(std::time(nullptr));
    txn_info.set_force_publish(false);
    auto txns = std::vector<TxnInfoPB>{std::move(txn_info)};
    scoped_refptr<Trace> trace(new Trace);
    {
        ADOPT_TRACE(trace.get());
        ASSERT_OK(lake::publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), version, version + 1, txns,
                                        false)
                          .status());
    }
    version++;

    const std::string metrics = trace->MetricsAsJSON();
    // finalize() always writes the delvec file and persists the tablet metadata.
    EXPECT_NE(metrics.find("finalize_delvec_write_us"), std::string::npos) << metrics;
    EXPECT_NE(metrics.find("put_tablet_metadata_us"), std::string::npos) << metrics;
    // A compaction publish runs the conflict resolver and applies the compaction to the PK index.
    EXPECT_NE(metrics.find("compaction_conflict_resolve_us"), std::string::npos) << metrics;
    EXPECT_NE(metrics.find("index_apply_opcompaction_us"), std::string::npos) << metrics;
}

INSTANTIATE_TEST_SUITE_P(LakePrimaryKeyPublishTest, LakePrimaryKeyPublishTest,
                         ::testing::Values(PrimaryKeyParam{true}, PrimaryKeyParam{false},
                                           PrimaryKeyParam{true, PersistentIndexTypePB::CLOUD_NATIVE},
                                           PrimaryKeyParam{true, PersistentIndexTypePB::LOCAL,
                                                           PartialUpdateMode::ROW_MODE, true},
                                           PrimaryKeyParam{true, PersistentIndexTypePB::CLOUD_NATIVE,
                                                           PartialUpdateMode::ROW_MODE, true}));

// Test case for verifying full replication clears sstable_meta properly.
// This test simulates the scenario where:
// 1. A PK table with cloud native persistent index has SST files (from previous incremental replication writes)
// 2. Full replication replaces all rowsets with new ones
// 3. Subsequent writes should succeed (not fail with "unexpected segment id" error)
// This is a regression test for the bug where sstable_meta was not cleared during
// full replication, causing primary index to contain stale segment id mappings.
TEST_P(LakePrimaryKeyPublishTest, test_full_replication_clears_sstable_meta) {
    // Skip if not using cloud native persistent index
    if (GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE ||
        !GetParam().enable_persistent_index) {
        GTEST_SKIP() << "This test only applies to cloud native persistent index";
    }

    auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;

    // Step 1: Write some data to generate SST files
    // We need multiple writes to trigger SST file generation
    // Note: In a real scenario, SST files are generated by incremental replication.
    // Here we simulate the scenario by directly writing data to the tablet.
    auto old_config = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 1; // Force SST flush
    for (int i = 0; i < 5; i++) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, i, false, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::l0_max_mem_usage = old_config;

    // Verify that SST files exist
    ASSIGN_OR_ABORT(auto metadata_before_replication, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_TRUE(metadata_before_replication->sstable_meta().sstables_size() > 0)
            << "Expected SST files to exist before full replication";

    // Step 2: Simulate full replication by creating a replication txn log
    {
        int64_t txn_id = next_id();
        auto txn_log = std::make_shared<TxnLog>();
        txn_log->set_tablet_id(tablet_id);
        txn_log->set_txn_id(txn_id);

        auto* op_replication = txn_log->mutable_op_replication();
        auto* txn_meta = op_replication->mutable_txn_meta();
        txn_meta->set_txn_id(txn_id);
        txn_meta->set_txn_state(ReplicationTxnStatePB::TXN_REPLICATED);
        txn_meta->set_tablet_id(tablet_id);
        txn_meta->set_visible_version(version);
        txn_meta->set_snapshot_version(version + 1);
        txn_meta->set_incremental_snapshot(false); // Full replication

        // Create a new rowset with different segment data (simulating source cluster data)
        auto* op_write = op_replication->add_op_writes();
        auto* rowset_meta = op_write->mutable_rowset();
        rowset_meta->set_overlapped(false);
        rowset_meta->set_num_rows(kChunkSize);
        rowset_meta->set_data_size(1024);
        // Use a segment id that would be different from the local ones
        rowset_meta->set_id(1000); // Source cluster's rowset id

        // Write a segment file for this rowset
        {
            auto [chunk, indexes] = gen_data_and_index(kChunkSize, 100, false, true);
            auto tablet = _tablet_mgr->get_tablet(tablet_id);
            ASSERT_OK(tablet.status());
            auto segment_name = gen_segment_filename(txn_id);
            auto segment_path = _tablet_mgr->segment_location(tablet_id, segment_name);

            SegmentWriterOptions opts;
            WritableFileOptions fopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
            ASSIGN_OR_ABORT(auto wfile, fs::new_writable_file(fopts, segment_path));
            SegmentWriter writer(std::move(wfile), 0, _tablet_schema, opts);
            ASSERT_OK(writer.init());

            // Create data columns (without op column)
            auto c0 = chunk->get_column_by_index(0);
            auto c1 = chunk->get_column_by_index(1);
            auto data_chunk = std::make_shared<Chunk>(Columns{c0, c1}, _schema);
            ASSERT_OK(writer.append_chunk(*data_chunk));

            uint64_t seg_size = 0, idx_size = 0, footer_pos = 0;
            ASSERT_OK(writer.finalize(&seg_size, &idx_size, &footer_pos));

            auto* sm = rowset_meta->add_segment_metas();
            sm->set_filename(segment_name);
            sm->set_size(seg_size);
        }

        ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

        // Publish full replication
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 3: Verify sstable_meta is cleared after full replication
    ASSIGN_OR_ABORT(auto metadata_after_replication, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(metadata_after_replication->sstable_meta().sstables_size(), 0)
            << "Expected SST files to be cleared after full replication";

    // Verify old SST files are marked as orphan files for cleanup
    EXPECT_TRUE(metadata_after_replication->orphan_files_size() > 0)
            << "Expected old SST files to be marked as orphan files";

    // Step 4: Write more data - this should NOT fail with "unexpected segment id"
    // Before the fix, this would fail because the primary index would still have
    // old segment id mappings from the stale SST files
    {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, 200, false, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        // This publish should succeed after the fix
        auto result = publish_single_version(tablet_id, version + 1, txn_id);
        ASSERT_OK(result);
        version++;
    }

    // Verify data can be read correctly
    EXPECT_EQ(kChunkSize * 2, read_rows(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_full_replication_clears_delvec_and_dcg_meta) {
    auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;

    // Step 1: Write initial data
    {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, 0, false, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 2: Get current metadata and manually add delvec_meta and dcg_meta for testing
    ASSIGN_OR_ABORT(auto current_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto modified_metadata = std::make_shared<TabletMetadataPB>(*current_metadata);

    // Add mock delvec_meta entry
    auto* delvec_meta = modified_metadata->mutable_delvec_meta();
    auto& delvec_file = (*delvec_meta->mutable_version_to_file())[100];
    delvec_file.set_name("test_delvec_file.delvec");
    delvec_file.set_size(1024);
    delvec_file.set_shared(false);

    // Add mock dcg_meta entry
    auto* dcg_meta = modified_metadata->mutable_dcg_meta();
    auto& dcg_ver = (*dcg_meta->mutable_dcgs())[0];
    dcg_ver.add_column_files("test_dcg_file1.cols");
    dcg_ver.add_column_files("test_dcg_file2.cols");
    dcg_ver.add_shared_files(false);
    dcg_ver.add_shared_files(true);

    // Save modified metadata
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(modified_metadata));

    // Step 3: Simulate full replication
    {
        int64_t txn_id = next_id();
        auto txn_log = std::make_shared<TxnLog>();
        txn_log->set_tablet_id(tablet_id);
        txn_log->set_txn_id(txn_id);

        auto* op_replication = txn_log->mutable_op_replication();
        auto* txn_meta = op_replication->mutable_txn_meta();
        txn_meta->set_txn_id(txn_id);
        txn_meta->set_txn_state(ReplicationTxnStatePB::TXN_REPLICATED);
        txn_meta->set_tablet_id(tablet_id);
        txn_meta->set_visible_version(version);
        txn_meta->set_snapshot_version(version + 1);
        txn_meta->set_incremental_snapshot(false); // Full replication

        // Create a new rowset
        auto* op_write = op_replication->add_op_writes();
        auto* rowset_meta = op_write->mutable_rowset();
        rowset_meta->set_overlapped(false);
        rowset_meta->set_num_rows(kChunkSize);
        rowset_meta->set_data_size(1024);
        rowset_meta->set_id(1000);

        // Write a segment file for this rowset
        {
            auto [chunk, indexes] = gen_data_and_index(kChunkSize, 100, false, true);
            auto segment_name = gen_segment_filename(txn_id);
            auto segment_path = _tablet_mgr->segment_location(tablet_id, segment_name);

            SegmentWriterOptions opts;
            WritableFileOptions fopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
            ASSIGN_OR_ABORT(auto wfile, fs::new_writable_file(fopts, segment_path));
            SegmentWriter writer(std::move(wfile), 0, _tablet_schema, opts);
            ASSERT_OK(writer.init());

            auto c0 = chunk->get_column_by_index(0);
            auto c1 = chunk->get_column_by_index(1);
            auto data_chunk = std::make_shared<Chunk>(Columns{c0, c1}, _schema);
            ASSERT_OK(writer.append_chunk(*data_chunk));

            uint64_t seg_size = 0, idx_size = 0, footer_pos = 0;
            ASSERT_OK(writer.finalize(&seg_size, &idx_size, &footer_pos));

            auto* sm = rowset_meta->add_segment_metas();
            sm->set_filename(segment_name);
            sm->set_size(seg_size);
        }

        ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 4: Verify delvec_meta and dcg_meta are cleared
    ASSIGN_OR_ABORT(auto metadata_after_replication, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(metadata_after_replication->delvec_meta().version_to_file_size(), 0)
            << "Expected delvec_meta to be cleared after full replication";
    EXPECT_EQ(metadata_after_replication->dcg_meta().dcgs_size(), 0)
            << "Expected dcg_meta to be cleared after full replication";

    // Step 5: Verify old delvec and dcg files are marked as orphan files
    bool found_delvec_file = false;
    bool found_dcg_file1 = false;
    bool found_dcg_file2 = false;
    for (int i = 0; i < metadata_after_replication->orphan_files_size(); i++) {
        const auto& orphan_file = metadata_after_replication->orphan_files(i);
        if (orphan_file.name() == "test_delvec_file.delvec") {
            found_delvec_file = true;
            EXPECT_EQ(orphan_file.size(), 1024);
            EXPECT_FALSE(orphan_file.shared());
        }
        if (orphan_file.name() == "test_dcg_file1.cols") {
            found_dcg_file1 = true;
            EXPECT_FALSE(orphan_file.shared());
        }
        if (orphan_file.name() == "test_dcg_file2.cols") {
            found_dcg_file2 = true;
            EXPECT_TRUE(orphan_file.shared());
        }
    }
    EXPECT_TRUE(found_delvec_file) << "Expected delvec file to be in orphan_files";
    EXPECT_TRUE(found_dcg_file1) << "Expected dcg file 1 to be in orphan_files";
    EXPECT_TRUE(found_dcg_file2) << "Expected dcg file 2 to be in orphan_files";
}

// A full replication from a shared-nothing cluster replaces every sstable of the primary key index. An index
// compaction planned before it finds none of its input sstables when it publishes, and can never apply: it is dropped,
// and its output sstables go to vacuum.
TEST_P(LakePrimaryKeyPublishTest, test_index_compaction_after_full_replication) {
    if (GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE ||
        !GetParam().enable_persistent_index) {
        GTEST_SKIP() << "This test only applies to cloud native persistent index";
    }
    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    write_index_filesets(tablet_id, &version);
    auto merge = plan_index_compaction(tablet_id, version);
    ASSERT_TRUE(merge->op_compaction().input_rowsets().empty());
    const auto outputs = new_output_sstables(merge->op_compaction());
    ASSERT_FALSE(outputs.empty());
    // A move whose sstables carry a delete vector page that no delete vector file of the tablet holds, so opening a
    // moved output fails: the drop has to be decided before the outputs are opened. (A real moved sstable keeps its
    // input's page, whose file a full replication drops.)
    DelvecPagePB page;
    page.set_version(version);
    page.set_offset(0);
    page.set_size(8);
    auto move = plan_move(tablet_id, version, UniqueId(merge->op_compaction().input_sstables(0).fileset_id()), &page);
    const auto replicated_keys = key_range(1000, kChunkSize);
    publish_full_replication(tablet_id, &version, replicated_keys);
    auto& dropped = StarRocksMetrics::instance()->lake_pk_index_compaction_dropped_total;
    const int64_t dropped_before = dropped.value();

    ASSERT_OK(publish_single_version(tablet_id, version + 1, merge->txn_id()).status());
    version++;
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    expect_orphaned(*metadata, outputs);
    EXPECT_EQ(version, _update_mgr->get_primary_index_data_version(tablet_id));
    EXPECT_EQ(dropped_before + 1, dropped.value());

    ASSERT_OK(publish_single_version(tablet_id, version + 1, move->txn_id()).status());
    version++;
    EXPECT_EQ(dropped_before + 2, dropped.value());
    ASSIGN_OR_ABORT(metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    // The moved files are input files, which the replication already handed to vacuum.
    for (const auto& name : input_sstables(move->op_compaction())) {
        EXPECT_EQ(nullptr, find_sstable(*metadata, name)) << name;
        EXPECT_FALSE(has_orphan(*metadata, name)) << name;
    }
    EXPECT_EQ(rows_of(replicated_keys), key_values(tablet_id, version));
    // The index maps the replicated keys: upserting them again replaces their rows instead of adding rows.
    ASSERT_OK(publish_single_version(tablet_id, version + 1, write_load(tablet_id, keys_chunk(replicated_keys)))
                      .status());
    version++;
    EXPECT_EQ(static_cast<int64_t>(replicated_keys.size()), read_rows(tablet_id, version));
    EXPECT_EQ(rows_of(replicated_keys), key_values(tablet_id, version));
}

// An index rebuild requested for the publish clears every sstable before the logs apply, so a pending index compaction
// finds none of its input sstables either.
TEST_P(LakePrimaryKeyPublishTest, test_index_compaction_after_index_rebuild) {
    if (GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE ||
        !GetParam().enable_persistent_index) {
        GTEST_SKIP() << "This test only applies to cloud native persistent index";
    }
    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    const auto keys = write_index_filesets(tablet_id, &version);
    auto merge = plan_index_compaction(tablet_id, version);
    const auto outputs = new_output_sstables(merge->op_compaction());
    ASSERT_FALSE(outputs.empty());
    ASSERT_OK(publish_single_version(tablet_id, version + 1, merge->txn_id(), /*rebuild_pindex=*/true).status());
    version++;
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    expect_orphaned(*metadata, outputs);
    for (const auto& name : input_sstables(merge->op_compaction())) {
        EXPECT_EQ(nullptr, find_sstable(*metadata, name)) << name;
    }
    EXPECT_EQ(rows_of(keys), key_values(tablet_id, version));
    // Upserting the keys again replaces their rows: the rebuilt index maps them.
    ASSERT_OK(publish_single_version(tablet_id, version + 1, write_load(tablet_id, keys_chunk(keys))).status());
    version++;
    EXPECT_EQ(static_cast<int64_t>(keys.size()), read_rows(tablet_id, version));
}

// A compaction of rowsets can merge index sstables too. An index rebuild after it was planned replaces those sstables,
// so the compaction is dropped: its input rowsets stay, the files it wrote other than its segments go to vacuum, and a
// new compaction applies.
TEST_P(LakePrimaryKeyPublishTest, test_rowset_compaction_with_index_merge_after_index_rebuild) {
    // Per-segment sstables of the compaction output are built for the V2 key encoding only.
    _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    for (bool rebuild_with_load : {false, true}) {
        for (bool prebuilt_ssts : {false, true}) {
            SCOPED_TRACE(fmt::format("rebuild_with_load={} prebuilt_ssts={}", rebuild_with_load, prebuilt_ssts));
            const auto tablet_id = new_cloud_native_pk_tablet()->id();
            int64_t version = 1;
            auto expected = rows_of(write_index_filesets(tablet_id, &version));
            int64_t txn_id = 0;
            {
                ConfigResetGuard<int64_t> eager_guard(&config::pk_index_eager_build_threshold_bytes,
                                                      prebuilt_ssts ? 1 : std::numeric_limits<int64_t>::max());
                txn_id = start_compaction(tablet_id, version);
            }
            ASSIGN_OR_ABORT(auto log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
            // As a base compaction writes it.
            auto base_log = std::make_shared<TxnLogPB>(*log);
            base_log->mutable_op_compaction()->set_base_compaction_time(1000);
            ASSERT_OK(_tablet_mgr->put_txn_log(base_log));
            const auto& op = base_log->op_compaction();
            ASSERT_GT(op.input_rowsets_size(), 0);
            const auto inputs = input_sstables(op);
            auto outputs = new_output_sstables(op);
            ASSERT_FALSE(inputs.empty());
            ASSERT_FALSE(outputs.empty());
            ASSERT_EQ(prebuilt_ssts, op.ssts_size() > 0);
            for (const auto& sst : op.ssts()) {
                outputs.push_back(sst.name());
            }
            // A version written by an earlier attempt can still need the segments.
            std::vector<std::string> kept;
            for (const auto& segment : op.output_rowset().segment_metas()) {
                kept.push_back(segment.filename());
            }
            outputs.push_back(op.lcrm_file().name());
            if (rebuild_with_load) {
                // Updates a key the compaction read, too.
                const auto load_txn_id = write_single_upsert_txn(tablet_id, 1, 1000);
                ASSERT_OK(
                        publish_single_version(tablet_id, version + 1, load_txn_id, /*rebuild_pindex=*/true).status());
                version++;
                expected[1] = 1000;
            }
            auto& dropped = StorageMetrics::instance()->lake_pk_index_compaction_dropped_total;
            const int64_t dropped_before = dropped.value();
            const int64_t base_version = version;
            ASSIGN_OR_ABORT(auto base, _tablet_mgr->get_tablet_metadata(tablet_id, version));

            ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id, /*rebuild_pindex=*/!rebuild_with_load)
                              .status());
            version++;
            EXPECT_EQ(dropped_before + 1, dropped.value());
            ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
            ASSERT_EQ(base->rowsets_size(), metadata->rowsets_size());
            for (int i = 0; i < base->rowsets_size(); i++) {
                EXPECT_EQ(base->rowsets(i).id(), metadata->rowsets(i).id());
            }
            EXPECT_EQ(0, metadata->compaction_inputs_size());
            expect_orphaned(*metadata, outputs);
            for (const auto& name : outputs) {
                const auto* orphan = find_orphan(*metadata, name);
                ASSERT_NE(nullptr, orphan) << name;
                EXPECT_EQ(base_version, orphan->version()) << name;
            }
            for (const auto& name : kept) {
                EXPECT_FALSE(has_orphan(*metadata, name)) << name;
            }
            EXPECT_EQ(0, metadata->last_base_compaction_time());
            // The rebuild, not the dropped compaction, hands the input sstables to vacuum.
            for (const auto& name : inputs) {
                EXPECT_EQ(nullptr, find_sstable(*metadata, name)) << name;
                EXPECT_EQ(rebuild_with_load ? 0 : 1,
                          std::count_if(metadata->orphan_files().begin(), metadata->orphan_files().end(),
                                        [&](const FileMetaPB& file) { return file.name() == name; }))
                        << name;
            }
            EXPECT_EQ(static_cast<int64_t>(expected.size()), read_rows(tablet_id, version));
            EXPECT_EQ(expected, key_values(tablet_id, version));

            // A new compaction applies, and the index follows its rows: upserting them replaces them.
            ASSERT_OK(publish_single_version(tablet_id, version + 1, start_compaction(tablet_id, version)).status());
            version++;
            EXPECT_EQ(dropped_before + 1, dropped.value());
            ASSIGN_OR_ABORT(metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
            EXPECT_EQ(1, metadata->rowsets_size());
            EXPECT_EQ(expected, key_values(tablet_id, version));
            ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
            for (auto& [key, value] : expected) {
                value = key * 3;
            }
            const auto keys = key_range(0, static_cast<int32_t>(expected.size()));
            ASSERT_OK(publish_single_version(tablet_id, version + 1, write_load(tablet_id, keys_chunk(keys))).status());
            version++;
            EXPECT_EQ(static_cast<int64_t>(keys.size()), read_rows(tablet_id, version));
            EXPECT_EQ(expected, key_values(tablet_id, version));
        }
    }
}

// A parallel base compaction whose only subtask conflicts with a column update published after it started applies
// nothing, so it must not count as a base compaction.
TEST_P(LakePrimaryKeyPublishTest, test_conflicting_parallel_base_compaction_keeps_last_base_compaction_time) {
    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    write_index_filesets(tablet_id, &version);
    ASSIGN_OR_ABORT(auto compaction, _tablet_mgr->get_txn_log(tablet_id, start_compaction(tablet_id, version)));
    auto log = std::make_shared<TxnLogPB>();
    log->set_tablet_id(tablet_id);
    log->set_txn_id(next_id());
    auto* op_parallel = log->mutable_op_parallel_compaction();
    auto* subtask = op_parallel->add_subtask_compactions();
    subtask->CopyFrom(compaction->op_compaction());
    subtask->clear_input_sstables();
    subtask->clear_output_sstable();
    subtask->clear_output_sstables();
    op_parallel->set_base_compaction_time(1000);
    ASSERT_OK(_tablet_mgr->put_txn_log(log));
    ASSERT_OK(publish_single_version(tablet_id, version + 1, write_single_upsert_txn(tablet_id, 1, 1000)).status());
    version++;
    // As a column mode partial update of an input segment at this version leaves it.
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto updated = std::make_shared<TabletMetadataPB>(*metadata);
    const auto& input = *std::find_if(updated->rowsets().begin(), updated->rowsets().end(),
                                      [&](const RowsetMetadataPB& r) { return r.id() == subtask->input_rowsets(0); });
    auto& dcg = (*updated->mutable_dcg_meta()->mutable_dcgs())[get_rssid(input, 0)];
    dcg.add_versions(version);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(updated));
    _tablet_mgr->prune_metacache();

    ASSERT_OK(publish_single_version(tablet_id, version + 1, log->txn_id()).status());
    version++;
    ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(updated->rowsets_size(), published->rowsets_size());
    EXPECT_EQ(0, published->last_base_compaction_time());
}

// Two index compactions on the same inputs in one batch publish. FE does not schedule a second compaction of a
// partition while the first is unpublished, so this is the defensive case: the first consumes the input sstables of
// the second in the index, while the metadata the batch started from still lists them.
TEST_P(LakePrimaryKeyPublishTest, test_index_compactions_on_same_inputs_in_one_batch) {
    if (GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE ||
        !GetParam().enable_persistent_index) {
        GTEST_SKIP() << "This test only applies to cloud native persistent index";
    }
    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    const auto keys = write_index_filesets(tablet_id, &version);
    auto first = plan_index_compaction(tablet_id, version);
    auto second = plan_index_compaction(tablet_id, version);
    ASSERT_EQ(input_sstables(first->op_compaction()), input_sstables(second->op_compaction()));
    const auto first_outputs = new_output_sstables(first->op_compaction());
    const auto second_outputs = new_output_sstables(second->op_compaction());
    ASSERT_FALSE(first_outputs.empty());
    ASSERT_FALSE(second_outputs.empty());
    for (const auto& name : second_outputs) {
        ASSERT_EQ(first_outputs.end(), std::find(first_outputs.begin(), first_outputs.end(), name)) << name;
    }
    std::vector<int64_t> txn_ids{first->txn_id(), second->txn_id()};
    const int64_t base_version = version;
    ASSERT_OK(batch_publish(tablet_id, base_version, base_version + 2, txn_ids).status());
    version += 2;
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    for (const auto& name : first_outputs) {
        EXPECT_NE(nullptr, find_sstable(*metadata, name)) << name;
    }
    // Stamped with the base version of the batch, so that vacuum keeps them while a version from the base version up
    // to, but not including, the new version is retained.
    for (const auto& name : second_outputs) {
        EXPECT_EQ(nullptr, find_sstable(*metadata, name)) << name;
        const auto* orphan = find_orphan(*metadata, name);
        ASSERT_NE(nullptr, orphan) << name;
        EXPECT_EQ(base_version, orphan->version()) << name;
    }
    EXPECT_EQ(rows_of(keys), key_values(tablet_id, version));
}

// The move path keeps the files of a fileset under a new fileset id. A compaction planned before the moves names the
// old ids: none of its inputs is in the index, although its files still are. It is dropped, and the files, live under
// the new ids, stay out of orphan_files, while the new files of a dropped merge go there.
TEST_P(LakePrimaryKeyPublishTest, test_index_compaction_after_move_of_its_inputs) {
    if (GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE ||
        !GetParam().enable_persistent_index) {
        GTEST_SKIP() << "This test only applies to cloud native persistent index";
    }
    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    const auto keys = write_index_filesets(tablet_id, &version);
    auto merge = plan_index_compaction(tablet_id, version);
    const auto merge_outputs = new_output_sstables(merge->op_compaction());
    ASSERT_FALSE(merge_outputs.empty());
    // Moves every input fileset of the merge, each planned on the same version as the merge.
    std::vector<std::shared_ptr<TxnLogPB>> moves;
    std::set<std::string> moved_fileset_ids;
    for (const auto& input : merge->op_compaction().input_sstables()) {
        if (moved_fileset_ids.insert(UniqueId(input.fileset_id()).to_string()).second) {
            moves.push_back(plan_move(tablet_id, version, UniqueId(input.fileset_id())));
        }
    }
    // A second move of the first fileset, planned on that version too.
    auto stale_move = plan_move(tablet_id, version, UniqueId(merge->op_compaction().input_sstables(0).fileset_id()));
    auto& dropped = StarRocksMetrics::instance()->lake_pk_index_compaction_dropped_total;
    const int64_t dropped_before = dropped.value();
    for (const auto& move : moves) {
        ASSERT_OK(publish_single_version(tablet_id, version + 1, move->txn_id()).status());
        version++;
    }
    EXPECT_EQ(dropped_before, dropped.value());
    ASSERT_OK(publish_single_version(tablet_id, version + 1, stale_move->txn_id()).status());
    version++;
    EXPECT_EQ(dropped_before + 1, dropped.value());
    ASSERT_OK(publish_single_version(tablet_id, version + 1, merge->txn_id()).status());
    version++;
    EXPECT_EQ(dropped_before + 2, dropped.value());
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    for (const auto& move : moves) {
        for (const auto& moved : move->op_compaction().output_sstables()) {
            const auto* sstable = find_sstable(*metadata, moved.filename());
            ASSERT_NE(nullptr, sstable) << moved.filename();
            EXPECT_EQ(UniqueId(moved.fileset_id()), UniqueId(sstable->fileset_id())) << moved.filename();
            EXPECT_FALSE(has_orphan(*metadata, moved.filename())) << moved.filename();
        }
    }
    expect_orphaned(*metadata, merge_outputs);
    EXPECT_EQ(rows_of(keys), key_values(tablet_id, version));
}

// The sstable part of a parallel compaction is dropped the same way.
TEST_P(LakePrimaryKeyPublishTest, test_parallel_compaction_sstables_after_full_replication) {
    if (GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE ||
        !GetParam().enable_persistent_index) {
        GTEST_SKIP() << "This test only applies to cloud native persistent index";
    }
    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    write_index_filesets(tablet_id, &version);
    auto planned = plan_index_compaction(tablet_id, version);
    const auto outputs = new_output_sstables(planned->op_compaction());
    ASSERT_FALSE(outputs.empty());
    auto log = std::make_shared<TxnLogPB>();
    log->set_tablet_id(tablet_id);
    log->set_txn_id(next_id());
    auto* op_parallel = log->mutable_op_parallel_compaction();
    op_parallel->mutable_input_sstables()->CopyFrom(planned->op_compaction().input_sstables());
    op_parallel->mutable_output_sstables()->CopyFrom(planned->op_compaction().output_sstables());
    ASSERT_OK(_tablet_mgr->put_txn_log(log));
    const auto replicated_keys = key_range(1000, kChunkSize);
    publish_full_replication(tablet_id, &version, replicated_keys);
    auto& dropped = StarRocksMetrics::instance()->lake_pk_index_compaction_dropped_total;
    const int64_t dropped_before = dropped.value();

    ASSERT_OK(publish_single_version(tablet_id, version + 1, log->txn_id()).status());
    version++;
    EXPECT_EQ(dropped_before + 1, dropped.value());
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    expect_orphaned(*metadata, outputs);
    EXPECT_EQ(rows_of(replicated_keys), key_values(tablet_id, version));
}

// Test that persistent index rebuild skips rows already covered by SSTables.
TEST_P(LakePrimaryKeyPublishTest, test_rebuild_persistent_index_skip_covered_rows) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const auto old_l0_max_mem_usage = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10;

    for (int r = 0; r < 3; r++) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, r, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 3, read_rows(tablet_id, version));

    _update_mgr->unload_and_remove_primary_index(tablet_id);

    auto [chunk_new, indexes_new] = gen_data_and_index(kChunkSize, 3, true, true);
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk_new, indexes_new.data(), indexes_new.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 4, read_rows(tablet_id, version));

    config::l0_max_mem_usage = old_l0_max_mem_usage;
}

// Test rebuild with overlapping upserts to verify correctness when
// rowid range skipping is combined with upsert deduplication.
TEST_P(LakePrimaryKeyPublishTest, test_rebuild_persistent_index_skip_covered_rows_with_upserts) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const auto old_l0_max_mem_usage = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10;

    for (int r = 0; r < 4; r++) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));

    _update_mgr->unload_and_remove_primary_index(tablet_id);

    auto [chunk_new, indexes_new] = gen_data_and_index(kChunkSize, 0, true, true);
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk_new, indexes_new.data(), indexes_new.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));

    config::l0_max_mem_usage = old_l0_max_mem_usage;
}

// Test that persistent index init works correctly when SSTables are opened in parallel.
TEST_P(LakePrimaryKeyPublishTest, test_parallel_sstable_open_on_index_init) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const auto old_l0_max_mem_usage = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10;

    for (int r = 0; r < 5; r++) {
        auto [chunk, indexes] = gen_data_and_index(kChunkSize, r, true, true);
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 5, read_rows(tablet_id, version));

    _update_mgr->unload_and_remove_primary_index(tablet_id);

    auto [chunk_new, indexes_new] = gen_data_and_index(kChunkSize, 5, true, true);
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(*chunk_new, indexes_new.data(), indexes_new.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 6, read_rows(tablet_id, version));

    config::l0_max_mem_usage = old_l0_max_mem_usage;
}

} // namespace starrocks::lake
