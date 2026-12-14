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

#include <atomic>
#include <map>
#include <numeric>
#include <optional>
#include <random>
#include <set>

#include "base/debug/trace.h"
#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/raw_data_visitor.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config_compaction_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/logging.h"
#include "fs/bundle_file.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "fs/remote_read_context.h"
#include "gen_cpp/InternalService_types.h"
#include "platform/key_cache.h"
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
#include "storage/lake/persistent_index_memtable.h"
#include "storage/lake/persistent_index_sstable.h"
#include "storage/lake/rowset.h"
#include "storage/lake/scoped_local_disk_cache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_write_log_manager.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/query/split_scan_morsel.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_iterator.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/storage_env.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema.h"
#include "storage/types.h"
#include "storage/variant_tuple.h"
#include "storage_primitive/primary_key_encoder.h"
#include "testutil/chunk_assert.h"
#include "testutil/column_test_helper.h"

namespace starrocks::lake {

class LakePrimaryKeyPublishTest : public TestBase, testing::WithParamInterface<PrimaryKeyParam> {
public:
    LakePrimaryKeyPublishTest() : TestBase(kTestGroupPath) {
        _tablet_metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
        _tablet_metadata->set_enable_persistent_index(GetParam().enable_persistent_index);
        _tablet_metadata->set_persistent_index_type(GetParam().persistent_index_type);

        _slots.emplace_back(0, "c0", TYPE_INT_DESC);
        _slots.emplace_back(1, "c1", TYPE_INT_DESC);
        _slots.emplace_back(2, "__op", TYPE_INT_DESC);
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
        StorageEnv::GetInstance()->parallel_compact_mgr()->TEST_set_tablet_mgr(_tablet_mgr.get());
    }

    void TearDown() override {
        // check primary index cache's ref
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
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
        auto ret = ChunkFactory::new_chunk(*_schema, 128);
        while (true) {
            auto tmp = ChunkFactory::new_chunk(*_schema, 128);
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

    int64_t read_rows(int64_t tablet_id, int64_t version) {
        auto chunk = read(tablet_id, version);
        return chunk.value()->num_rows();
    }

    MutableTabletMetadataPtr new_cloud_native_pk_tablet() {
        auto metadata = std::make_shared<TabletMetadata>(*_tablet_metadata);
        metadata->set_id(next_id());
        metadata->set_version(1);
        metadata->set_next_rowset_id(1);
        metadata->clear_rowsets();
        metadata->clear_delvec_meta();
        metadata->clear_sstable_meta();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));
        return metadata;
    }

    void append_physical_rowset(TabletMetadata* metadata, int32_t key, int32_t value, uint32_t rowset_id,
                                int64_t version) {
        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(metadata->id()));
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        auto keys = Int32Column::create();
        auto values = Int32Column::create();
        keys->append(key);
        values->append(value);
        Chunk chunk({std::move(keys), std::move(values)}, _schema);
        ASSERT_OK(writer->write(chunk));
        ASSERT_OK(writer->finish());

        auto* rowset = metadata->add_rowsets();
        rowset->set_id(rowset_id);
        rowset->set_version(version);
        rowset->set_overlapped(false);
        rowset->set_num_rows(writer->num_rows());
        rowset->set_data_size(writer->data_size());
        for (uint32_t i = 0; i < writer->segments().size(); ++i) {
            writer->segments()[i].to_proto(i, rowset->add_segment_metas());
        }
        writer->close();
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

    std::string encoded_primary_key(int32_t key) {
        auto chunk = std::make_unique<Chunk>();
        auto column = ColumnTestHelper::build_column<int32_t>({key});
        chunk->append_column(std::move(column), 0);

        std::vector<ColumnId> pk_columns = {0};
        auto pkey_schema = ChunkHelper::convert_schema(_tablet_schema, pk_columns);
        MutableColumnPtr encoded;
        const auto encoding_type = _tablet_metadata->has_range() ? PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2
                                                                 : PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1;
        CHECK_OK(PrimaryKeyEncoder::create_column(pkey_schema, &encoded, encoding_type));
        PrimaryKeyEncoder::encode(pkey_schema, *chunk, 0, 1, encoded.get(), encoding_type);
        if (encoded->is_binary()) {
            return ColumnHelper::get_binary_column(encoded.get())->get_slice(0).to_string();
        }
        RawDataVisitor visitor;
        CHECK_OK(encoded->accept(&visitor));
        return std::string(reinterpret_cast<const char*>(visitor.result()), encoded->type_size());
    }

    TabletMetadataPtr build_non_monotonic_cache_only_history() {
        constexpr int32_t kHighKey = 1000;
        constexpr int32_t kHighValue = 10'000;
        constexpr int32_t kLowKey = 50;
        constexpr int32_t kOldLowValue = 500;
        auto metadata = new_cloud_native_pk_tablet();
        metadata->set_version(2);
        append_physical_rowset(metadata.get(), kHighKey, kHighValue, 100, 2);
        metadata->set_next_rowset_id(50);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

        Tablet tablet(_tablet_mgr.get(), metadata->id());
        MetaFileBuilder builder(tablet, metadata);
        std::unique_ptr<std::lock_guard<std::shared_timed_mutex>> write_guard;
        ASSIGN_OR_ABORT(auto* entry, _primary_key_mgr->prepare_primary_index(metadata, &builder, 2, 2, write_guard));
        CHECK_EQ(2, entry->get_ref());
        CHECK_OK(entry->value().sync_flush_all_memtables(10'000'000));
        CHECK_OK(entry->value().commit(&builder));
        write_guard.reset();
        _primary_key_mgr->release_primary_index_cache(entry);
        CHECK(_primary_key_mgr->TEST_check_primary_index_cache_ref(metadata->id(), 1));
        CHECK_GT(metadata->sstable_meta().sstables_size(), 0);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

        CHECK_OK(publish_single_version(metadata->id(), 3,
                                        write_single_upsert_txn(metadata->id(), kLowKey, kOldLowValue))
                         .status());
        ASSIGN_OR_ABORT(auto version3, _tablet_mgr->get_tablet_metadata(metadata->id(), 3));
        CHECK_EQ(50, version3->rowsets(version3->rowsets_size() - 1).id());
        return version3;
    }

    TabletMetadataPtr build_non_monotonic_complete_checkpoint_history() {
        constexpr int32_t kHighKey = 1000;
        constexpr int32_t kHighValue = 10'000;
        constexpr int32_t kLowKey = 50;
        constexpr int32_t kOldLowValue = 500;
        auto metadata = new_cloud_native_pk_tablet();
        metadata->set_version(3);
        metadata->set_next_rowset_id(101);
        append_physical_rowset(metadata.get(), kHighKey, kHighValue, 100, 2);
        append_physical_rowset(metadata.get(), kLowKey, kOldLowValue, 50, 3);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

        auto index = std::make_unique<LakePersistentIndex>(_tablet_mgr.get(), metadata->id());
        CHECK_OK(index->init(metadata));
        const auto high_key = encoded_primary_key(kHighKey);
        const auto low_key = encoded_primary_key(kLowKey);
        const Slice high_slice(high_key);
        const Slice low_slice(low_key);
        const IndexValue high_value(uint64_t{100} << 32);
        const IndexValue low_value(uint64_t{50} << 32);
        CHECK_OK(index->insert(1, &high_slice, &high_value, 2));
        CHECK_OK(index->sync_flush_all_memtables(10'000'000));
        CHECK_OK(index->insert(1, &low_slice, &low_value, 3));

        Tablet tablet(_tablet_mgr.get(), metadata->id());
        MetaFileBuilder first_builder(tablet, metadata);
        CHECK_OK(index->commit(&first_builder));
        CHECK_EQ(2, metadata->sstable_meta().sstables_size());
        CHECK_EQ(uint64_t{100} << 32, metadata->sstable_meta().sstables(0).max_rss_rowid());
        CHECK_EQ(uint64_t{100} << 32, metadata->sstable_meta().sstables(1).max_rss_rowid());

        metadata->set_version(4);
        append_physical_rowset(metadata.get(), 1010, 10'100, 101, 4);
        const auto key_101 = encoded_primary_key(1010);
        const Slice slice_101(key_101);
        const IndexValue value_101(uint64_t{101} << 32);
        CHECK_OK(index->insert(1, &slice_101, &value_101, 4));
        metadata->set_version(5);
        append_physical_rowset(metadata.get(), 1020, 10'200, 102, 5);
        const auto key_102 = encoded_primary_key(1020);
        const Slice slice_102(key_102);
        const IndexValue value_102(uint64_t{102} << 32);
        CHECK_OK(index->insert(1, &slice_102, &value_102, 5));
        metadata->set_next_rowset_id(103);
        const auto first_sstable_meta = metadata->sstable_meta().SerializeAsString();
        MetaFileBuilder cache_only_builder(tablet, metadata);
        CHECK_OK(index->commit(&cache_only_builder));
        CHECK_EQ(first_sstable_meta, metadata->sstable_meta().SerializeAsString());
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));
        return metadata;
    }

    IndexValue prepare_and_point_get(const TabletMetadataPtr& metadata, int64_t version, int32_t key) {
        Tablet tablet(_tablet_mgr.get(), metadata->id());
        auto mutable_metadata = std::make_shared<TabletMetadata>(*metadata);
        MetaFileBuilder builder(tablet, mutable_metadata);
        std::unique_ptr<std::lock_guard<std::shared_timed_mutex>> write_guard;
        ASSIGN_OR_ABORT(auto* entry,
                        _primary_key_mgr->prepare_primary_index(metadata, &builder, version, version, write_guard));
        EXPECT_EQ(2, entry->get_ref());
        auto keys = Int32Column::create();
        keys->append(key);
        std::vector<uint64_t> values(keys->size(), NullIndexValue);
        EXPECT_OK(entry->value().get(*keys, &values));
        EXPECT_EQ(1, values.size());
        const IndexValue result(values.empty() ? NullIndexValue : values[0]);
        write_guard.reset();
        _primary_key_mgr->release_primary_index_cache(entry);
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(metadata->id(), 1));
        return result;
    }

    // Put |num| unused indexes of |entry_size| bytes each into the primary index cache, keyed after the tablet
    // under test, oldest first.
    void fill_index_cache(int num, size_t entry_size) {
        auto& index_cache = _primary_key_mgr->index_cache();
        for (int i = 0; i < num; i++) {
            auto* entry = index_cache.get_or_create(_tablet_metadata->id() + 1 + i);
            index_cache.update_object_size(entry, entry_size);
            index_cache.release(entry);
        }
    }

    IndexValue cached_point_get(int64_t tablet_id, int32_t key) {
        auto* entry = _primary_key_mgr->index_cache().get(tablet_id);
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
        _primary_key_mgr->release_primary_index_cache(entry);
        CHECK(_primary_key_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        return result;
    }

    int64_t raw_pk_occurrences(const TabletMetadataPtr& metadata, int32_t key) {
        int64_t occurrences = 0;
        ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(_test_dir));
        for (const auto& rowset : metadata->rowsets()) {
            for (int i = 0; i < rowset.segment_metas_size(); ++i) {
                const auto& segment_meta = rowset.segment_metas(i);
                FileInfo file_info{.path = _tablet_mgr->segment_location(metadata->id(), segment_meta.filename())};
                if (segment_meta.has_size()) {
                    file_info.size = segment_meta.size();
                }
                if (segment_meta.has_encryption_meta()) {
                    file_info.encryption_meta = segment_meta.encryption_meta();
                }
                ASSIGN_OR_ABORT(auto segment, Segment::open(fs, std::move(file_info), rowset.id() + i, _tablet_schema));
                OlapReaderStatistics stats;
                SegmentReadOptions options;
                options.fs = fs;
                options.stats = &stats;
                options.tablet_id = metadata->id();
                options.rowset_id = rowset.id();
                options.version = metadata->version();
                options.chunk_size = 64;
                options.tablet_schema = _tablet_schema;
                ASSIGN_OR_ABORT(auto iterator, segment->new_iterator(*_schema, options));
                while (true) {
                    auto chunk = ChunkFactory::new_chunk(*_schema, 64);
                    auto st = iterator->get_next(chunk.get());
                    if (st.is_end_of_file()) {
                        break;
                    }
                    CHECK_OK(st);
                    for (size_t row = 0; row < chunk->num_rows(); ++row) {
                        occurrences += chunk->get(row)[0].get_int32() == key;
                    }
                }
                iterator->close();
            }
        }
        return occurrences;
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
    EXPECT_TRUE(_primary_key_mgr->mem_tracker()->consumption() > 0);
    EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(_tablet_metadata->id(), txn_id));

    // read at version 2
    ASSIGN_OR_ABORT(auto metadata_v2, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), 2));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata_v2, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
    ASSERT_EQ(k0.size(), read_chunk_ptr->num_rows());

    for (int i = 0, sz = k0.size(); i < sz; i++) {
        EXPECT_EQ(k0[i], read_chunk_ptr->get(i)[0].get_int32());
        EXPECT_EQ(v0[i], read_chunk_ptr->get(i)[1].get_int32());
    }
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_primary_key_mgr->mem_tracker()->consumption() > 0);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    _tablet_mgr->prune_metacache();
    // fill delvec cache again
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    EXPECT_TRUE(_tablet_mgr->metacache()->segment_metadata_memory_usage() > 0);
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_primary_key_mgr->mem_tracker()->consumption() > 0);
    config::write_buffer_size = old_size;
    ASSERT_EQ(kChunkSize * 3, read_rows(tablet_id, version));
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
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

// A DELETE statement writes only the key columns, so its del files stay far below
// pk_index_eager_build_threshold_bytes however many rows they hold. pk_index_del_sst_min_rows must then build the
// tombstone sstable on its own, for exactly the del files holding at least that many rows; with the trigger off,
// or for a smaller del file, the delete keeps the memtable erase path. A cloud-native index ingests the sstable
// through bulk_erase; any other index applies the delete through the memtable and hands the sstable to vacuum
// (this fixture runs only cloud-native indexes; MetaFileTest.test_apply_opwrite_records_tombstone_sstable_orphan
// covers the vacuum hand-off). Every path has to remove exactly the deleted keys.
TEST_P(LakePrimaryKeyPublishTest, test_del_sst_min_rows_builds_tombstone_sstable) {
    ConfigResetGuard<int64_t> g_eager_threshold(&config::pk_index_eager_build_threshold_bytes, 1024L * 1024 * 1024);
    const bool cloud_native_index = GetParam().enable_persistent_index &&
                                    GetParam().persistent_index_type == PersistentIndexTypePB::CLOUD_NATIVE;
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

    int64_t version = 1;
    // 1 lets every non-empty del file qualify, however the writer splits the deletes; n and n + 1 sit on either side
    // of a del file that holds all n deletes; 0 turns the trigger off.
    for (const int64_t min_rows : {int64_t{1}, int64_t{n}, int64_t{n + 1}, int64_t{0}}) {
        ConfigResetGuard<int64_t> g_min_rows(&config::pk_index_del_sst_min_rows, min_rows);
        ASSERT_OK(
                publish_single_version(tablet_id, version + 1, write_one_txn(make_op_chunk(n, 0, true, _slot_cid_map)))
                        .status());
        version++;
        ASSERT_EQ(n, read_rows(tablet_id, version));

        auto delete_txn = write_one_txn(make_op_chunk(n, 0, /*upsert=*/false, _slot_cid_map));
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, delete_txn));
        const auto& op_write = txn_log->op_write();
        ASSERT_GE(op_write.dels_meta_size(), 1);
        ASSERT_EQ(op_write.dels_meta_size(), op_write.del_ssts_size());
        ASSERT_EQ(op_write.dels_meta_size(), op_write.del_num_rows_size());
        for (int i = 0; i < op_write.del_ssts_size(); i++) {
            // The byte threshold is out of reach, so the row trigger alone decides.
            const bool expect_sst = min_rows > 0 && op_write.del_num_rows(i) >= min_rows;
            EXPECT_EQ(expect_sst, !op_write.del_ssts(i).name().empty())
                    << "min_rows=" << min_rows << " i=" << i << " rows=" << op_write.del_num_rows(i);
        }

        ASSERT_OK(publish_single_version(tablet_id, version + 1, delete_txn).status());
        version++;
        ASSERT_EQ(0, read_rows(tablet_id, version)) << "min_rows=" << min_rows;

        // Every tombstone sstable joined the index (cloud-native) or went to vacuum (any other index); none is left
        // unreferenced, and none takes the other route.
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        std::set<std::string> ingested;
        for (const auto& sstable : metadata->sstable_meta().sstables()) {
            ingested.insert(sstable.filename());
        }
        std::set<std::string> orphaned;
        for (const auto& file : metadata->orphan_files()) {
            orphaned.insert(file.name());
        }
        for (const auto& del_sst : op_write.del_ssts()) {
            if (!del_sst.name().empty()) {
                EXPECT_EQ(cloud_native_index, ingested.count(del_sst.name()) > 0) << del_sst.name();
                EXPECT_EQ(!cloud_native_index, orphaned.count(del_sst.name()) > 0) << del_sst.name();
            }
        }
    }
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

// Cross publish hands a SPLIT child the parent's whole op_write, its siblings' rows included, and
// SegmentPKChunkRef::owned marks which of them are this child's. Both things the child feeds the
// primary index -- the upsert, and the lookup that turns into its delvec -- have to be restricted to
// those rows.
//
// The lookup side is what corrupts data: the parent view ORs the children's delvecs, so a row some
// sibling looked up and marked deleted here vanishes from the parent view even though its owner kept
// it. The upsert side leaves the child claiming keys outside its range, which later reads clip away
// but which still shadow the real owner's entries in an inherited sstable.
//
// A real SPLIT is out of reach here, so the two things create_if_needed keys on are staged directly:
// a tablet range covering the lower half of the keys, and an op_write whose segments are marked
// shared. Both publishes are cross publishes of the same key set, which makes the second one's delete
// count a direct read-out of what the first one actually indexed.
TEST_P(LakePrimaryKeyPublishTest, test_cross_publish_indexes_only_the_rows_this_child_owns) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    const int n = kChunkSize;
    // Tablet owns (-inf, n/2); the upper half belongs to a sibling.
    const int kOwnedRows = n / 2;

    // Range distribution requires the order-preserving big-endian PK encoding; create_sst_seek_range_from
    // rejects anything else, and the selector declines to build without it.
    _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    auto* range_pb = _tablet_metadata->mutable_range();
    {
        DatumVariant upper(get_type_info(LogicalType::TYPE_INT), Datum(kOwnedRows));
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

    auto cross_publish_all_keys = [&](int64_t version) {
        auto chunk = make_op_chunk(n, /*value_shift=*/0, /*upsert=*/true, _slot_cid_map);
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
        // What convert_txn_log_for_splitting leaves behind: the segments stay the parent's and every
        // child publishes the same ones, so each has to select its own rows out of them.
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segment_metas_size(), 0);
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(shared_log));
        ASSERT_OK(publish_single_version(tablet_id, version, txn_id).status());
    };

    // Both publishes run parallel_upsert; the second one's delete count reads out what the first
    // actually indexed.
    cross_publish_all_keys(2);
    cross_publish_all_keys(3);

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(2, metadata->rowsets_size());
    // v3 overwrites exactly the keys v2 put in the index. Unselected, v2 indexes all n and v3 finds
    // all n, so this would be n.
    EXPECT_EQ(kOwnedRows, metadata->rowsets(0).num_dels());
    EXPECT_EQ(kOwnedRows, read_rows(tablet_id, 3));
}

// Build a 3-column chunk (c0=key, c1=value_of(key), __op=UPSERT) for keys [0, n). Unlike
// make_op_chunk's uniform shift, the value is chosen per key, so one chunk can carry rows that win
// their condition comparison next to rows that lose it.
static ChunkPtr make_upsert_chunk(int n, int (*value_of)(int), const Chunk::SlotHashMap& slot_cid_map) {
    std::vector<int> keys(n), vals(n);
    std::vector<uint8_t> ops(n);
    for (int i = 0; i < n; i++) {
        keys[i] = i;
        vals[i] = value_of(i);
        ops[i] = TOpType::UPSERT;
    }
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    auto c2 = Int8Column::create();
    c0->append_numbers(keys.data(), keys.size() * sizeof(int));
    c1->append_numbers(vals.data(), vals.size() * sizeof(int));
    c2->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));
    return std::make_shared<Chunk>(Columns{std::move(c0), std::move(c1), std::move(c2)}, slot_cid_map);
}

// Stage the two things CrossPublishRowSelector::create_if_needed keys on that live in tablet metadata:
// the order-preserving big-endian PK encoding range distribution requires (create_sst_seek_range_from
// rejects anything else, and the selector declines to build without it), and the range itself. The
// bound inclusivity is not a choice -- TabletRangeHelper::validate_tablet_range accepts [lower, upper)
// and nothing else.
static void set_int_tablet_range(TabletMetadata* metadata, int lower_inclusive, int upper_exclusive) {
    metadata->mutable_schema()->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    auto append_int_bound = [](auto* bound, int value) {
        DatumVariant variant(get_type_info(LogicalType::TYPE_INT), Datum(value));
        VariantTuple tuple;
        tuple.append(variant);
        tuple.to_proto(bound);
    };
    auto* range_pb = metadata->mutable_range();
    append_int_bound(range_pb->mutable_lower_bound(), lower_inclusive);
    range_pb->set_lower_bound_included(true);
    append_int_bound(range_pb->mutable_upper_bound(), upper_exclusive);
    range_pb->set_upper_bound_included(false);
}

// A condition update decides each row from an index lookup, so a cross published SPLIT child has to
// restrict that lookup the way #78045 restricted the plain upsert. A sibling's key still resolves --
// against the sstables this child inherited from the parent -- so the comparison "succeeds" and its
// winner displaces the old row from the ancestor rowset, while the new row that replaces it sits
// outside this child's range and is invisible to its reads. The key is then gone from this child
// altogether, which is what the row count below measures.
//
// Staged like test_cross_publish_indexes_only_the_rows_this_child_owns, with one deliberate
// difference: the baseline write is LOCAL (not shared, so neither selected at publish nor clipped at
// read), which is what puts the SIBLINGS' keys in this child's index. Without them every sibling
// lookup would simply miss and there would be nothing left to get wrong.
//
// The range covers the MIDDLE of the key space on purpose: a sibling's row sits on either side of the
// owned block, so the verdict walk has to close a winner run at both edges, and every rowid it records
// -- the winners' index entries, the losers' delvec -- has to stay the row's position in the SEGMENT
// rather than its position among the rows this child kept. A child owning a prefix would pass either
// way.
TEST_P(LakePrimaryKeyPublishTest, test_cross_publish_condition_update_compares_only_owned_rows) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    // The chunk is far below pk_index_parallel_execution_min_rows, so the compare produces a single
    // winner range per segment: index.upsert() over each winner range of the unfiltered chunk.

    const int n = kChunkSize;
    const int kOwnedLower = n / 4;
    const int kOwnedUpper = n - n / 4;
    const int kOwnedRows = kOwnedUpper - kOwnedLower;
    set_int_tablet_range(_tablet_metadata.get(), kOwnedLower, kOwnedUpper);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    auto tablet_id = _tablet_metadata->id();
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto write_txn = [&](const ChunkPtr& chunk, const std::string& merge_condition) {
        int64_t txn_id = next_id();
        DeltaWriterBuilder builder;
        builder.set_tablet_manager(_tablet_mgr.get())
                .set_tablet_id(tablet_id)
                .set_txn_id(txn_id)
                .set_partition_id(_partition_id)
                .set_mem_tracker(_mem_tracker.get())
                .set_schema_id(_tablet_schema->id())
                .set_slot_descriptors(&_slot_pointers)
                .set_profile(&_dummy_runtime_profile);
        if (!merge_condition.empty()) {
            builder.set_merge_condition(merge_condition);
        }
        ASSIGN_OR_ABORT(auto delta_writer, builder.build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    };
    // What convert_txn_log_for_splitting leaves behind: the segments stay the parent's and every child
    // publishes the same ones, so each has to select its own rows out of them.
    //
    // Deliberately NOT the rowset range it also stamps. Without one the publish-time Rowset has no
    // range at all (it is built from the txn log, so its _tablet_metadata is null and the tablet range
    // cannot be reached), the iterator is never narrowed, and the selector's verdict is what decides --
    // which is the code under test. A tablet whose ORDER BY differs from its PK reaches the same state
    // for real, because Rowset::set_segment_tablet_range withholds the range there, but no path can
    // build one yet.
    auto make_txn_log_cross_published = [&](int64_t txn_id) {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segment_metas_size(), 0);
        // The non-SST condition merge is the path under test; prebuilt ssts would route the publish
        // into _do_update_with_condition_parallel instead.
        ASSERT_EQ(0, shared_log->op_write().ssts_size());
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(shared_log));
    };
    // Rows arrive from several rowsets in no particular order, and a key appearing twice is itself a
    // failure mode (a delvec entry landing on the wrong row leaves both copies alive), so collect
    // rather than stream-compare.
    auto read_key_to_value = [&](int64_t version) {
        ASSIGN_OR_ABORT(auto chunk, read(tablet_id, version));
        std::map<int, int> key_to_value;
        for (size_t i = 0; i < chunk->num_rows(); i++) {
            auto row = chunk->get(i);
            EXPECT_TRUE(key_to_value.emplace(row[0].get_int32(), row[1].get_int32()).second)
                    << "key " << row[0].get_int32() << " read twice";
        }
        return key_to_value;
    };

    // v2: a local write puts every key -- this child's and its siblings' -- in the index.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_txn(make_op_chunk(n, 0, true, _slot_cid_map), "")).status());
    ASSERT_EQ(n, read_rows(tablet_id, 2));

    // v3: cross publish a condition update whose every new value beats the old one (c1 = key + 100
    // against key), so every row this child compares wins and displaces its old row.
    auto condition_txn = write_txn(make_op_chunk(n, /*value_shift=*/100, true, _slot_cid_map), "c1");
    make_txn_log_cross_published(condition_txn);
    ASSERT_OK(publish_single_version(tablet_id, 3, condition_txn).status());

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(2, metadata->rowsets_size());
    // Only the owned keys' old rows may be displaced. Comparing every row displaces all n instead,
    // and the winners that replace the siblings' keys are unreadable from here -- those keys vanish.
    EXPECT_EQ(kOwnedRows, metadata->rowsets(0).num_dels());
    EXPECT_EQ(n, read_rows(tablet_id, 3));
    auto after_condition = read_key_to_value(3);
    EXPECT_EQ(static_cast<size_t>(n), after_condition.size());
    for (int key = 0; key < n; key++) {
        const bool owned = key >= kOwnedLower && key < kOwnedUpper;
        auto it = after_condition.find(key);
        ASSERT_NE(after_condition.end(), it) << "key " << key << " lost";
        EXPECT_EQ(owned ? key + 100 : key, it->second) << "key " << key;
    }

    // v4 pins the rowids the winners were indexed AT: a delete of every key is clipped to this child's
    // range, so it erases exactly the owned keys -- which the index must have placed at their real
    // positions in v3's segment. A rowid taken from the row's position among the owned rows instead
    // erases other rows and leaves some of the owned ones alive.
    ASSERT_OK(publish_single_version(tablet_id, 4, write_txn(make_op_chunk(n, 0, false, _slot_cid_map), "")).status());
    auto after_delete = read_key_to_value(4);
    EXPECT_EQ(static_cast<size_t>(n - kOwnedRows), after_delete.size());
    for (int key = 0; key < n; key++) {
        const bool owned = key >= kOwnedLower && key < kOwnedUpper;
        EXPECT_EQ(owned ? 0u : 1u, after_delete.count(key)) << "key " << key;
    }
}

// The other half of the same mapping: a row that LOSES its comparison is appended to this child's
// delvec, and the parent view ORs the children's delvecs, so a verdict reached for a sibling's row
// erases a row its owner had just decided to keep. The verdict alternates by key here, which also
// pins the delvec entries to the losers' real rowids -- an entry that names the row's position among
// the owned rows instead deletes an unrelated row and leaves the loser visible next to the old row
// that beat it.
//
// Runs the parallel compare + parallel upsert branch (the serial one is covered above).
TEST_P(LakePrimaryKeyPublishTest, test_cross_publish_condition_update_delvecs_losers_at_real_rowids) {
    if (GetParam().enable_transparent_data_encryption) {
        return;
    }
    // The token is created only once the rowset has at least pk_index_parallel_execution_min_rows
    // rows, so lower the bar to reach that path with a chunk this small.
    ConfigResetGuard<int64_t> min_rows(&config::pk_index_parallel_execution_min_rows, 1);

    const int n = kChunkSize;
    const int kOwnedLower = n / 4;
    const int kOwnedUpper = n - n / 4;
    set_int_tablet_range(_tablet_metadata.get(), kOwnedLower, kOwnedUpper);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    auto tablet_id = _tablet_metadata->id();
    std::vector<uint32_t> indexes(n);
    for (uint32_t i = 0; i < static_cast<uint32_t>(n); i++) {
        indexes[i] = i;
    }
    auto write_txn = [&](const ChunkPtr& chunk, const std::string& merge_condition) {
        int64_t txn_id = next_id();
        DeltaWriterBuilder builder;
        builder.set_tablet_manager(_tablet_mgr.get())
                .set_tablet_id(tablet_id)
                .set_txn_id(txn_id)
                .set_partition_id(_partition_id)
                .set_mem_tracker(_mem_tracker.get())
                .set_schema_id(_tablet_schema->id())
                .set_slot_descriptors(&_slot_pointers)
                .set_profile(&_dummy_runtime_profile);
        if (!merge_condition.empty()) {
            builder.set_merge_condition(merge_condition);
        }
        ASSIGN_OR_ABORT(auto delta_writer, builder.build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(*chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    };

    // v2: local write of every key at c1 = key, siblings included.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_txn(make_op_chunk(n, 0, true, _slot_cid_map), "")).status());
    ASSERT_EQ(n, read_rows(tablet_id, 2));

    // v3: cross publish a condition update where the verdict alternates -- an even key's new value
    // beats the old one, an odd key's loses to it.
    auto value_of = [](int key) { return key % 2 == 0 ? key + 100 : key - 100; };
    auto condition_txn = write_txn(make_upsert_chunk(n, value_of, _slot_cid_map), "c1");
    {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, condition_txn));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segment_metas_size(), 0);
        ASSERT_EQ(0, shared_log->op_write().ssts_size());
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(shared_log));
    }
    ASSERT_OK(publish_single_version(tablet_id, 3, condition_txn).status());

    int expected_dels = 0;
    for (int key = kOwnedLower; key < kOwnedUpper; key++) {
        if (key % 2 == 0) {
            expected_dels++;
        }
    }
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(2, metadata->rowsets_size());
    // Only an owned winner may displace an old row. Comparing every row makes every even key a
    // winner, and the ones outside the range take their old row with them into invisibility.
    EXPECT_EQ(expected_dels, metadata->rowsets(0).num_dels());
    EXPECT_EQ(n, read_rows(tablet_id, 3));

    ASSIGN_OR_ABORT(auto chunk, read(tablet_id, 3));
    std::map<int, int> key_to_value;
    for (size_t i = 0; i < chunk->num_rows(); i++) {
        auto row = chunk->get(i);
        EXPECT_TRUE(key_to_value.emplace(row[0].get_int32(), row[1].get_int32()).second)
                << "key " << row[0].get_int32() << " read twice";
    }
    EXPECT_EQ(static_cast<size_t>(n), key_to_value.size());
    for (int key = 0; key < n; key++) {
        const bool owned = key >= kOwnedLower && key < kOwnedUpper;
        // An owned winner shows its new value; an owned loser and every sibling keep the old row.
        const int expected = (owned && key % 2 == 0) ? value_of(key) : key;
        auto it = key_to_value.find(key);
        ASSERT_NE(key_to_value.end(), it) << "key " << key << " lost";
        EXPECT_EQ(expected, it->second) << "key " << key;
    }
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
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
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
}

TEST_P(LakePrimaryKeyPublishTest, test_publish_with_oom) {
    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto txns = std::vector<int64_t>();
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    const int64_t old_limit = _primary_key_mgr->mem_tracker()->limit();
    _primary_key_mgr->mem_tracker()->set_limit(1);
    ASSERT_TRUE(_primary_key_mgr->mem_tracker()->any_limit_exceeded_precheck(2));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
    }
    _primary_key_mgr->mem_tracker()->set_limit(old_limit);
}

TEST_P(LakePrimaryKeyPublishTest, test_evict_cache_to_percent) {
    constexpr size_t kEntrySize = 100 * 1024;
    auto& index_cache = _primary_key_mgr->index_cache();
    index_cache.set_capacity(10 * kEntrySize);
    fill_index_cache(10, kEntrySize);
    ASSERT_EQ(10 * kEntrySize, index_cache.size());

    // At or below the target there is nothing to evict.
    _primary_key_mgr->evict_cache(100);
    EXPECT_EQ(10 * kEntrySize, index_cache.size());

    // The least recently used indexes go first.
    _primary_key_mgr->evict_cache(85);
    EXPECT_EQ(8 * kEntrySize, index_cache.size());
    EXPECT_EQ(nullptr, index_cache.get(_tablet_metadata->id() + 1));
    EXPECT_EQ(nullptr, index_cache.get(_tablet_metadata->id() + 2));

    _primary_key_mgr->evict_cache(50);
    EXPECT_EQ(5 * kEntrySize, index_cache.size());

    // An index in use stays, even when that leaves the cache above the target.
    auto* pinned = index_cache.get(_tablet_metadata->id() + 10);
    ASSERT_NE(nullptr, pinned);
    _primary_key_mgr->evict_cache(0);
    EXPECT_EQ(kEntrySize, index_cache.size());
    index_cache.release(pinned);
    _primary_key_mgr->evict_cache(0);
    EXPECT_EQ(0, index_cache.size());
}

// A publish that fails on the update memory limit shrinks the primary index cache to
// primary_key_index_memory_middle_percent of its capacity, so that the retry has room. A publish that fails
// for any other reason leaves the cache alone.
TEST_P(LakePrimaryKeyPublishTest, test_publish_mem_limit_exceeded_evicts_index_cache) {
    constexpr size_t kEntrySize = 100 * 1024;
    auto& index_cache = _primary_key_mgr->index_cache();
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
        auto txns = std::vector<TxnInfoPB>{TEST_txn_info(txn_id, time(nullptr))};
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
        const int64_t old_limit = _primary_key_mgr->mem_tracker()->limit();
        _primary_key_mgr->mem_tracker()->set_limit(1);
        auto st = publish();
        _primary_key_mgr->mem_tracker()->set_limit(old_limit);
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
    auto& index_cache = _primary_key_mgr->index_cache();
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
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
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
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
            EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        }
        version++;
    }
    auto chunk2 = read(tablet_id_1, version);
    auto chunk3 = read(tablet_id_2, version);
    chunk0->remove_column_by_index(2);
    chunk1->remove_column_by_index(2);
    assert_chunk_equals(*chunk0, **chunk2);
    assert_chunk_equals(*chunk1, **chunk3);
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    ASSERT_EQ(kChunkSize * N, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), N);
    for (int i = 0; i < N; i++) {
        EXPECT_EQ(new_tablet_metadata->rowsets(i).num_dels(), 0);
    }
    config::l0_max_mem_usage = old_config;
}

// The table's enable_tablet_write_log property, carried by the publish request, makes a publish that flushes primary
// key index sstables record them in be_tablet_write_log while config::enable_tablet_write_log is off. A publish
// without it records nothing.
TEST_P(LakePrimaryKeyPublishTest, test_publish_tablet_write_log_enabled_by_request) {
    ConfigResetGuard<bool> write_log_guard(&config::enable_tablet_write_log, false);
    // Every publish fills the index memtable, and flushes it at once rather than on the flush thread pool, so that the
    // sstable is counted by the time the publish records it.
    ConfigResetGuard<int64_t> mem_usage_guard(&config::l0_max_mem_usage, 10);
    ConfigResetGuard<int32_t> max_count_guard(&config::pk_index_memtable_max_count, 1);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (bool enable : {false, true}) {
        auto [chunk0, indexes] = gen_data_and_index(kChunkSize, version, true, true);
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

        auto txns = std::vector<TxnInfoPB>{TEST_txn_info(txn_id, time(nullptr), false)};
        ASSERT_OK(publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), version, version + 1, txns, false, 0,
                                  InitialMetadataOrder::kPerTabletFirst, /*is_retry_publish=*/false,
                                  /*enable_tablet_write_log=*/enable)
                          .status());
        version++;

        std::vector<TabletWriteLogEntry> records;
        const auto publish_type = static_cast<int64_t>(LogType::PUBLISH);
        auto publish_logs = TabletWriteLogManager::instance()->get_logs(-1, -1, tablet_id, publish_type);
        for (auto& entry : publish_logs) {
            if (entry.txn_id == txn_id) {
                records.push_back(std::move(entry));
            }
        }
        if (!enable) {
            EXPECT_TRUE(records.empty());
            continue;
        }
        ASSERT_EQ(1, records.size());
        EXPECT_EQ(_partition_id, records[0].partition_id);
        EXPECT_GT(records[0].sst_output_files, 0);
        EXPECT_GT(records[0].sst_output_bytes, 0);
    }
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
    }
    SyncPoint::GetInstance()->ClearCallBack(sync_point);
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
        SyncPoint::GetInstance()->ClearCallBack(sync_point);
        SyncPoint::GetInstance()->DisableProcessing();
    }
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 30);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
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
    config::enable_primary_key_recover = false;
}

// Recover rebuilds the delvecs through a temporary in-memory primary index. The fixture's key is a single INT
// column, which V1 keeps as a native integer column but V2 encodes into a binary string, so that index must be
// built for the tablet's encoding. Every publish below fails its index load once and recovers, which replays the
// earlier rowsets: their segments as upserts and their del files as deletes.
TEST_P(LakePrimaryKeyPublishTest, test_recover_with_dels_v2_encoding) {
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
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
        auto* other_holder = _primary_key_mgr->index_cache().get(tablet_id);
        ASSERT_NE(nullptr, other_holder);
        DeferOp release_other_holder([&]() { _primary_key_mgr->release_primary_index_cache(other_holder); });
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
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(tablet_id, 1));
        EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
        version++;
    }
    SyncPoint::GetInstance()->ClearCallBack(sync_point);
    SyncPoint::GetInstance()->DisableProcessing();
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
        // Reload the cloud-native index on the next publish.
        EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), kChunkSize);
    EXPECT_EQ(new_tablet_metadata->rowsets(2).num_dels(), 0);
    config::l0_max_mem_usage = l0_max_mem_usage;
}

// A publish that finds the tablet's index in the cache counts a hit; one that has to build it counts a load. The
// memory gauges follow the cache entry: they rise by exactly what the entry is charged, follow it through a reshard
// flush and an unload, and fall back once the entry leaves the cache.
TEST_P(LakePrimaryKeyPublishTest, test_index_cache_metrics) {
    auto* metrics = StorageMetrics::instance();
    auto charged_gauges = [&]() {
        return metrics->lake_pk_index_cache_memtable_bytes.value() +
               metrics->lake_pk_index_cache_index_block_bytes.value() +
               metrics->lake_pk_index_cache_filter_bytes.value();
    };
    const int64_t hits_before = metrics->lake_pk_index_cache_hit_total.value();
    const int64_t loads_before = metrics->lake_pk_index_load_total.value();
    const int64_t load_us_before = metrics->lake_pk_index_load_duration_us.value();
    const int64_t charged_before = charged_gauges();

    auto [chunk0, indexes] = gen_data_and_index(kChunkSize, 0, true, true);
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    auto write_and_publish = [&, &chunk0 = chunk0, &indexes = indexes]() {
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
    };

    // The first publish builds the index, the second finds it.
    ASSERT_NO_FATAL_FAILURE(write_and_publish());
    EXPECT_EQ(loads_before + 1, metrics->lake_pk_index_load_total.value());
    EXPECT_EQ(hits_before, metrics->lake_pk_index_cache_hit_total.value());
    EXPECT_GT(metrics->lake_pk_index_load_duration_us.value(), load_us_before);
    ASSERT_NO_FATAL_FAILURE(write_and_publish());
    EXPECT_EQ(loads_before + 1, metrics->lake_pk_index_load_total.value());
    EXPECT_EQ(hits_before + 1, metrics->lake_pk_index_cache_hit_total.value());

    const int64_t charged = _primary_key_mgr->get_index_memory_size(tablet_id);
    EXPECT_GT(charged, 0);
    EXPECT_EQ(charged_before + charged, charged_gauges());

    // A reshard flush moves the memtable into sstables; the entry is recharged at what the index holds now.
    // Preparing the already loaded index for the flush counts as a hit.
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_OK(_primary_key_mgr->flush_pk_memtable(metadata, version).status());
    EXPECT_EQ(hits_before + 2, metrics->lake_pk_index_cache_hit_total.value());
    auto* entry = _primary_key_mgr->index_cache().get(tablet_id);
    ASSERT_NE(nullptr, entry);
    const int64_t flushed_usage = entry->value().memory_usage();
    _primary_key_mgr->index_cache().release(entry);
    EXPECT_EQ(flushed_usage, _primary_key_mgr->get_index_memory_size(tablet_id));
    EXPECT_EQ(charged_before + flushed_usage, charged_gauges());

    // Unloading keeps the entry but frees the index, so neither the entry nor the gauges charge for it.
    _primary_key_mgr->unload_primary_index(tablet_id);
    EXPECT_EQ(0, _primary_key_mgr->get_index_memory_size(tablet_id));
    EXPECT_EQ(charged_before, charged_gauges());
    ASSERT_NO_FATAL_FAILURE(write_and_publish());
    EXPECT_EQ(loads_before + 2, metrics->lake_pk_index_load_total.value());

    // Evicting the entry takes its bytes back out, and the next publish has to load the index again.
    EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    EXPECT_EQ(0, _primary_key_mgr->get_index_memory_size(tablet_id));
    EXPECT_EQ(charged_before, charged_gauges());
    ASSERT_NO_FATAL_FAILURE(write_and_publish());
    EXPECT_EQ(loads_before + 3, metrics->lake_pk_index_load_total.value());
    EXPECT_EQ(hits_before + 2, metrics->lake_pk_index_cache_hit_total.value());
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
    _primary_key_mgr->try_remove_primary_index_cache(tablet_id);

    // publish again
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 2);
    EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 0);
    EXPECT_EQ(new_tablet_metadata->rowsets(0).num_dels(), 12);
    EXPECT_EQ(new_tablet_metadata->rowsets(1).num_dels(), 0);
    EXPECT_EQ(0, read_rows(tablet_id, new_version));
}

// A retry whose metadata and primary index were both evicted reads the already written new version instead of
// re-applying the batch. Without is_retry_publish it re-applies, which reloads the index.
TEST_P(LakePrimaryKeyPublishTest, test_retry_publish_reads_written_new_version) {
    auto [chunk0, indexes0] = gen_data_and_index(kChunkSize, 0, true, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 1, true, true);
    auto base_version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::vector<int64_t> txn_ids;
    auto write_txn = [&](const Chunk& chunk, const std::vector<uint32_t>& indexes) {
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
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    };
    write_txn(*chunk0, indexes0);
    write_txn(*chunk1, indexes1);

    auto new_version = base_version + 2;
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());

    auto evict_caches = [&]() {
        _tablet_mgr->prune_metacache();
        _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
        ASSERT_EQ(0, _primary_key_mgr->get_primary_index_data_version(tablet_id));
    };

    // A retry answers from the written new version: the index stays unloaded.
    evict_caches();
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids, /*is_retry_publish=*/true).status());
    EXPECT_EQ(0, _primary_key_mgr->get_primary_index_data_version(tablet_id));

    // A first attempt does not look: it re-applies the batch and loads the index on the way.
    evict_caches();
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());
    EXPECT_GT(_primary_key_mgr->get_primary_index_data_version(tablet_id), 0);

    // A newer vector index watermark from FE is not covered by the written metadata, so the retry re-applies
    // to persist it.
    evict_caches();
    auto txns = std::vector<TxnInfoPB>();
    auto commit_time = time(nullptr);
    for (auto id : txn_ids) {
        txns.emplace_back(TEST_txn_info(id, commit_time));
    }
    constexpr int64_t kBuiltVersion = 7;
    auto new_metadata_path = _tablet_mgr->tablet_metadata_location(tablet_id, new_version);
    // If that re-apply fails, the rejected metadata must not be left in the metacache for the next retry to take.
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::put_tablet_metadata",
                                Status::IOError("injected put tablet metadata error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::put_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        ASSERT_ERROR(publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), base_version, new_version, txns,
                                     /*skip_write_tablet_metadata=*/false, kBuiltVersion,
                                     InitialMetadataOrder::kPerTabletFirst, /*is_retry_publish=*/true));
    }
    EXPECT_EQ(nullptr,
              _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(new_metadata_path)));
    evict_caches();
    ASSIGN_OR_ABORT(auto republished,
                    publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), base_version, new_version, txns,
                                    /*skip_write_tablet_metadata=*/false, kBuiltVersion,
                                    InitialMetadataOrder::kPerTabletFirst, /*is_retry_publish=*/true));
    EXPECT_EQ(kBuiltVersion, republished->vector_index_built_version());

    EXPECT_EQ(2 * kChunkSize, read_rows(tablet_id, new_version));
}

#ifdef WITH_STARCACHE
// Under file bundling a version's metadata is written only inside its bundle, so a tablet that finished in an
// earlier attempt keeps its result in a partial_meta in the local disk cache. A retry reads it back instead of
// applying again; with lake_enable_publish_partial_meta off it applies.
TEST_P(LakePrimaryKeyPublishTest, test_retry_publish_reads_partial_meta) {
    ScopedLocalDiskCache local_disk_cache(lake::join_path(kTestGroupPath, "partial_meta_cache"));
    auto [chunk0, indexes0] = gen_data_and_index(kChunkSize, 0, true, true);
    auto [chunk1, indexes1] = gen_data_and_index(kChunkSize, 1, true, true);
    auto base_version = 1;
    auto tablet_id = _tablet_metadata->id();
    std::vector<int64_t> txn_ids;
    auto write_txn = [&](const Chunk& chunk, const std::vector<uint32_t>& indexes) {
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
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    };
    write_txn(*chunk0, indexes0);
    write_txn(*chunk1, indexes1);
    auto txns = std::vector<TxnInfoPB>();
    auto commit_time = time(nullptr);
    for (auto id : txn_ids) {
        txns.emplace_back(TEST_txn_info(id, commit_time));
    }
    auto new_version = base_version + 2;
    auto publish = [&](bool is_retry_publish) {
        return publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), base_version, new_version, txns,
                               /*skip_write_tablet_metadata=*/true, /*fe_built_version=*/0,
                               InitialMetadataOrder::kPerTabletFirst, is_retry_publish);
    };
    auto evict_caches = [&]() {
        _tablet_mgr->prune_metacache();
        _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
        ASSERT_EQ(0, _primary_key_mgr->get_primary_index_data_version(tablet_id));
    };

    ASSIGN_OR_ABORT(auto metadata, publish(/*is_retry_publish=*/false));
    ASSERT_OK(_tablet_mgr->put_partial_tablet_metadata(metadata));

    auto old_enable = config::lake_enable_publish_partial_meta;
    DeferOp restore([&]() { config::lake_enable_publish_partial_meta = old_enable; });
    config::lake_enable_publish_partial_meta = true;
    evict_caches();
    // Answered from the partial_meta: the index stays unloaded.
    ASSIGN_OR_ABORT(auto from_partial, publish(/*is_retry_publish=*/true));
    EXPECT_EQ(new_version, from_partial->version());
    EXPECT_EQ(metadata->rowsets_size(), from_partial->rowsets_size());
    EXPECT_EQ(0, _primary_key_mgr->get_primary_index_data_version(tablet_id));

    // A first attempt never reads it: it applies again and loads the index on the way.
    evict_caches();
    ASSERT_OK(publish(/*is_retry_publish=*/false).status());
    EXPECT_GT(_primary_key_mgr->get_primary_index_data_version(tablet_id), 0);

    config::lake_enable_publish_partial_meta = false;
    evict_caches();
    ASSERT_OK(publish(/*is_retry_publish=*/true).status());
    EXPECT_GT(_primary_key_mgr->get_primary_index_data_version(tablet_id), 0);
}
#endif

TEST_P(LakePrimaryKeyPublishTest, test_batch_publish_1) {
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
              _primary_key_mgr->update_state_mem_tracker()->limit());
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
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
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
    // 3. second time
    do_load_func();
    ASSERT_EQ(kChunkSize * 3 * 4, read_rows(tablet_id, version));
}

// A publish that finds the primary index cold rebuilds it, and every rebuilt segment reads its delete
// vector at the publish's base version. The publish has already read that version for itself, so the
// rebuild takes it from the publish instead of reading it back from storage -- before RB-792 it did so
// once per rebuilt segment, and on a tablet with tens of thousands of segments every retry of such a
// publish timed out. With a metacache that keeps nothing, a publish that rebuilds the index reads its
// base version exactly as often as one whose index is already loaded.
TEST_P(LakePrimaryKeyPublishTest, test_cold_index_publish_reuses_base_metadata) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    const int64_t tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    // Upserts keys [shift * n, (shift + 1) * n) and returns the txn id.
    auto write = [&](int n, int shift) {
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
        return txn_id;
    };
    auto write_and_publish = [&](int n, int shift) {
        ASSERT_OK(publish_single_version(tablet_id, version + 1, write(n, shift)).status());
        version++;
    };
    write_and_publish(kChunkSize, 0);
    // Overwrites half of the first load, so the base version carries a delete vector.
    write_and_publish(kChunkSize / 2, 0);
    write_and_publish(kChunkSize, 1);

    // A metacache that keeps nothing once it is released, like a shard the base metadata outgrew: every
    // read of the base version goes to storage.
    const size_t metacache_capacity = _tablet_mgr->metacache()->tablet_metadata_capacity();
    _tablet_mgr->metacache()->update_tablet_metadata_capacity(1);
    DeferOp restore_metacache([&]() { _tablet_mgr->metacache()->update_tablet_metadata_capacity(metacache_capacity); });
    ASSERT_EQ(1, _tablet_mgr->metacache()->tablet_metadata_capacity());
    _tablet_mgr->metacache()->prune();

    // While one publish runs, count its reads of the version it publishes on, and its index rebuilds. The
    // callbacks fire for the whole process, so this relies on nothing else reading this tablet's metadata
    // or loading a primary index meanwhile, which holds here: the test runs nothing in the background.
    const std::string warm_base_file = tablet_metadata_filename(tablet_id, version);
    const std::string cold_base_file = tablet_metadata_filename(tablet_id, version + 1);
    std::atomic<const std::string*> counted_file = nullptr;
    std::atomic<int> base_metadata_reads = 0;
    std::atomic<int> rebuilds = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void* arg) {
        const std::string* file = counted_file.load();
        if (file != nullptr && std::string_view(*static_cast<std::string*>(arg)).ends_with(*file)) {
            ++base_metadata_reads;
        }
    });
    auto count_rebuild = [&](void*) {
        if (counted_file.load() != nullptr) {
            ++rebuilds;
        }
    };
    SyncPoint::GetInstance()->SetCallBack("LakePersistentIndex::load_from_lake_tablet:parallel", count_rebuild);
    SyncPoint::GetInstance()->SetCallBack("LakePersistentIndex::load_from_lake_tablet:serial", count_rebuild);
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_callbacks([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->ClearCallBack("LakePersistentIndex::load_from_lake_tablet:parallel");
        SyncPoint::GetInstance()->ClearCallBack("LakePersistentIndex::load_from_lake_tablet:serial");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto publish_counting = [&](const std::string* base_file, int64_t txn_id) {
        base_metadata_reads = 0;
        rebuilds = 0;
        counted_file = base_file;
        auto metadata_or = publish_single_version(tablet_id, version + 1, txn_id);
        counted_file = nullptr;
        version++;
        return metadata_or;
    };

    // The index is loaded: the publish reads its base version for itself only.
    ASSIGN_OR_ABORT(auto warm_published, publish_counting(&warm_base_file, write(kChunkSize, 2)));
    EXPECT_EQ(0, rebuilds.load());
    const int warm_reads = base_metadata_reads.load();
    ASSERT_GE(warm_reads, 1) << "the publish should have read its base version from storage";
    // Nothing is in the index's sstables yet, so a rebuild covers all four rowsets, and one of them has
    // rows deleted.
    ASSERT_EQ(0, warm_published->sstable_meta().sstables_size());
    ASSERT_EQ(4, warm_published->rowsets_size());
    ASSERT_GT(warm_published->delvec_meta().delvecs_size(), 0);

    // Evict the index: the next publish rebuilds it, reading every rebuilt segment's delete vector at its
    // base version.
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
    ASSERT_OK(publish_counting(&cold_base_file, write(kChunkSize, 3)).status());
    EXPECT_EQ(1, rebuilds.load());
    // Nothing beyond the publish's own reads. Before the rebuild took the publish's copy it read the
    // base version once more, and before RB-792 once more for each rebuilt segment.
    EXPECT_EQ(warm_reads, base_metadata_reads.load());

    // Keys [0, 4 * kChunkSize), each once.
    ASSERT_EQ(kChunkSize * 4, read_rows(tablet_id, version));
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
    // Upserts keys [shift * n, (shift + 1) * n) and publishes them; |rebuilt_rows|, when given, gets the rows the
    // publish rebuilt its primary index from.
    auto write_and_publish = [&](int n, int shift, int64_t* rebuilt_rows = nullptr) -> TabletMetadataPtr {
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
        scoped_refptr<Trace> trace(new Trace);
        TabletMetadataPtr metadata;
        {
            ADOPT_TRACE(trace.get());
            ASSIGN_OR_ABORT(metadata, publish_single_version(tablet_id, version + 1, txn_id));
        }
        version++;
        if (rebuilt_rows != nullptr) {
            *rebuilt_rows = 0;
            for (const auto& [name, value] : trace->metrics()->Get()) {
                if (std::string_view(name) == "rebuild_index_num_rows") {
                    *rebuilt_rows = value;
                }
            }
        }
        return metadata;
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
    const int sstables_before = metadata->sstable_meta().sstables_size();

    // 3. Evict the index. The next publish rebuilds those rows, flushing as it goes, and persists what it flushed.
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
    config::l0_max_mem_usage = 10;
    int64_t rebuilt_rows = 0;
    metadata = write_and_publish(kChunkSize, 3, &rebuilt_rows);
    EXPECT_GE(rebuilt_rows, 2 * kChunkSize);
    EXPECT_GT(metadata->sstable_meta().sstables_size(), sstables_before);

    // 4. Evict again: the reload finds every row in the sstables. Before the fix the sstables the rebuild and the
    // publish flushed last were lost, and it rebuilt at least the previous publish's rows again.
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
    write_and_publish(kChunkSize, 4, &rebuilt_rows);
    EXPECT_LT(rebuilt_rows, kChunkSize);
    ASSERT_EQ(kChunkSize * 5, read_rows(tablet_id, version));
    // Overwrite every key once more from a cold index: a wrong index would leave duplicates behind.
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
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
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
    ASSERT_EQ(kChunkSize * 4, read_rows(tablet_id, version));
}

// A publish that overwrites rows of old segments adds its deletes to each of those segments' delete vector
// at the publish's base version. The publish has already read that version for itself, so the lookups take
// it from the publish instead of reading it back from storage -- before RB-792 each old segment read it once
// more, a full metadata read whenever the metacache did not keep it. With a metacache that keeps nothing, a
// publish that deletes rows from many old segments reads its base version exactly as often as one that
// deletes from none.
TEST_P(LakePrimaryKeyPublishTest, test_publish_deleting_from_old_segments_reuses_base_metadata) {
    const int64_t tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    // Upserts keys [shift * n, (shift + 1) * n) and returns the txn id.
    auto write = [&](int n, int shift) {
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
        return txn_id;
    };
    // kOldLoads loads of kChunkSize keys each, one segment per load: keys [0, kOldLoads * kChunkSize).
    constexpr int kOldLoads = 4;
    for (int i = 0; i < kOldLoads; i++) {
        ASSERT_OK(publish_single_version(tablet_id, version + 1, write(kChunkSize, i)).status());
        version++;
    }
    // Overwrites half of the first load, so one old segment already carries a delete vector at the base
    // version, which the publish below has to extend rather than replace.
    ASSERT_OK(publish_single_version(tablet_id, version + 1, write(kChunkSize / 2, 0)).status());
    version++;

    // A metacache that keeps nothing once it is released, like a shard the base metadata outgrew: every
    // read of the base version goes to storage.
    const size_t metacache_capacity = _tablet_mgr->metacache()->tablet_metadata_capacity();
    _tablet_mgr->metacache()->update_tablet_metadata_capacity(1);
    DeferOp restore_metacache([&]() { _tablet_mgr->metacache()->update_tablet_metadata_capacity(metacache_capacity); });
    ASSERT_EQ(1, _tablet_mgr->metacache()->tablet_metadata_capacity());
    _tablet_mgr->metacache()->prune();

    // While one publish runs, count its reads of the version it publishes on. The callback fires for the
    // whole process, so this relies on nothing else reading this tablet's metadata meanwhile, which holds
    // here: the test runs nothing in the background.
    std::atomic<const std::string*> counted_file = nullptr;
    std::atomic<int> base_metadata_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void* arg) {
        const std::string* file = counted_file.load();
        if (file != nullptr && std::string_view(*static_cast<std::string*>(arg)).ends_with(*file)) {
            ++base_metadata_reads;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_callbacks([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto publish_counting = [&](int64_t txn_id) {
        const std::string base_file = tablet_metadata_filename(tablet_id, version);
        base_metadata_reads = 0;
        counted_file = &base_file;
        auto metadata_or = publish_single_version(tablet_id, version + 1, txn_id);
        counted_file = nullptr;
        version++;
        return metadata_or;
    };

    // New keys only: the publish deletes rows from no old segment and reads its base version for itself.
    ASSIGN_OR_ABORT(auto inserted, publish_counting(write(kChunkSize, kOldLoads)));
    const int own_reads = base_metadata_reads.load();
    ASSERT_GE(own_reads, 1) << "the publish should have read its base version from storage";
    ASSERT_GT(inserted->delvec_meta().delvecs_size(), 0);

    // Every key of the old loads: the publish deletes rows from all kOldLoads + 1 old segments.
    ASSERT_OK(publish_counting(write(kChunkSize * kOldLoads, 0)).status());
    // Nothing beyond the publish's own reads. Before RB-792 it read the base version once more for each of
    // the old segments.
    EXPECT_EQ(own_reads, base_metadata_reads.load());

    // Keys [0, (kOldLoads + 1) * kChunkSize), each once: a delete vector read wrong would have brought back
    // a row it deleted.
    ASSERT_EQ(kChunkSize * (kOldLoads + 1), read_rows(tablet_id, version));
}

// The shadow tablet of a schema change publishes the conversion and the loads that ran during it in one go:
// its schema change log saves the converted rowsets as the alter version, and the loads, replayed from their
// version logs, apply on that version. That makes it their base version, so the index rebuild and every
// converted segment a replayed load deletes rows from read their delete vectors at it -- from the metadata the
// schema change log has just saved, not by reading that version back from storage, which they did before
// the publish moved its base metadata along with its base version: once for the rebuild, and once for each of
// those segments. With a metacache that keeps nothing, the publish does not read the alter version at all.
TEST_P(LakePrimaryKeyPublishTest, test_schema_change_replay_reuses_saved_base_metadata) {
    if (!GetParam().enable_persistent_index ||
        GetParam().persistent_index_type != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    const int64_t tablet_id = _tablet_metadata->id();
    // Writes keys [shift * n, (shift + 1) * n) as a load that is never published, and returns its txn log.
    auto write = [&](int n, int shift) {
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
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        return txn_log;
    };

    // The conversion's output: kConvertedRowsets rowsets of kChunkSize keys each, keys
    // [0, kConvertedRowsets * kChunkSize), numbered the way the conversion numbers them.
    constexpr int kConvertedRowsets = 4;
    constexpr int64_t kAlterVersion = 2;
    auto schema_change_log = std::make_shared<TxnLog>();
    schema_change_log->set_tablet_id(tablet_id);
    schema_change_log->set_txn_id(next_id());
    auto* op_schema_change = schema_change_log->mutable_op_schema_change();
    op_schema_change->set_alter_version(kAlterVersion);
    uint32_t next_rowset_id = 1;
    for (int i = 0; i < kConvertedRowsets; i++) {
        auto* rowset = op_schema_change->add_rowsets();
        rowset->CopyFrom(write(kChunkSize, i)->op_write().rowset());
        rowset->set_id(next_rowset_id);
        next_rowset_id += get_rowset_id_step(*rowset);
    }
    ASSERT_OK(_tablet_mgr->put_txn_log(schema_change_log));
    // The loads that ran during the conversion, one version log for each version after the alter version: each
    // overwrites two of the converted rowsets, so between them they delete rows from every converted segment.
    constexpr int64_t kNewVersion = kAlterVersion + 3;
    for (int64_t v = kAlterVersion + 1; v < kNewVersion; v++) {
        ASSERT_OK(_tablet_mgr->put_txn_vlog(write(2 * kChunkSize, static_cast<int>(v - kAlterVersion - 1)), v));
    }
    // The shadow tablet has no index loaded: the first replayed load rebuilds it over the converted rowsets.
    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);

    // A metacache that keeps nothing once it is released, like a shard the metadata outgrew: every read of the
    // alter version goes to storage.
    const size_t metacache_capacity = _tablet_mgr->metacache()->tablet_metadata_capacity();
    _tablet_mgr->metacache()->update_tablet_metadata_capacity(1);
    DeferOp restore_metacache([&]() { _tablet_mgr->metacache()->update_tablet_metadata_capacity(metacache_capacity); });
    ASSERT_EQ(1, _tablet_mgr->metacache()->tablet_metadata_capacity());
    _tablet_mgr->metacache()->prune();

    // While the publish runs, count its reads of the alter version and its index rebuilds. The callbacks fire for
    // the whole process, so this relies on nothing else reading this tablet's metadata or loading a primary index
    // meanwhile, which holds here: the test runs nothing in the background.
    const std::string alter_version_file = tablet_metadata_filename(tablet_id, kAlterVersion);
    std::atomic<bool> counting = false;
    std::atomic<int> alter_version_reads = 0;
    std::atomic<int> rebuilds = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void* arg) {
        if (counting.load() && std::string_view(*static_cast<std::string*>(arg)).ends_with(alter_version_file)) {
            ++alter_version_reads;
        }
    });
    auto count_rebuild = [&](void*) {
        if (counting.load()) {
            ++rebuilds;
        }
    };
    SyncPoint::GetInstance()->SetCallBack("LakePersistentIndex::load_from_lake_tablet:parallel", count_rebuild);
    SyncPoint::GetInstance()->SetCallBack("LakePersistentIndex::load_from_lake_tablet:serial", count_rebuild);
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_callbacks([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->ClearCallBack("LakePersistentIndex::load_from_lake_tablet:parallel");
        SyncPoint::GetInstance()->ClearCallBack("LakePersistentIndex::load_from_lake_tablet:serial");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // One publish from the shadow tablet's first version: the schema change log, then the version logs.
    const auto txns = std::vector<TxnInfoPB>{TEST_txn_info(schema_change_log->txn_id(), time(nullptr))};
    counting = true;
    auto published = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), /*base_version=*/1, kNewVersion,
                                     txns, false);
    counting = false;
    ASSERT_OK(published.status());
    EXPECT_EQ(kNewVersion, published.value()->version());
    EXPECT_EQ(1, rebuilds.load());
    // Neither the rebuild nor the deletes from the converted segments read the alter version back. Before, the
    // rebuild read it once and each of the kConvertedRowsets segments once more.
    EXPECT_EQ(0, alter_version_reads.load());

    // The schema change log saved the converted rowsets as the alter version.
    ASSIGN_OR_ABORT(auto saved, _tablet_mgr->get_tablet_metadata(tablet_id, kAlterVersion));
    EXPECT_EQ(kConvertedRowsets, saved->rowsets_size());
    // Keys [0, kConvertedRowsets * kChunkSize), each once: a delete vector read wrong would have brought back a
    // row a replayed load deleted.
    ASSERT_EQ(kChunkSize * kConvertedRowsets, read_rows(tablet_id, kNewVersion));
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
    EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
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
    EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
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
    EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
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
    EXPECT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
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
    // 52 SSTs across 51 filesets: the version-2 upsert is sealed into its own SST rather than riding
    // along with the first low-threshold delete, then 51 deletes each add one. This is the count the
    // parallel PK index path produces, which is the only path there is (and, since
    // enable_pk_index_parallel_execution defaulted to true, the only one production ever ran); the
    // former 51 was reachable only by forcing the removed serial path. Fileset count, and therefore
    // the compaction score below, are unchanged either way.
    EXPECT_EQ(new_tablet_metadata->sstable_meta().sstables_size(), 52);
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
    EXPECT_EQ(sst_cnt, 52);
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_primary_key_mgr->mem_tracker()->consumption() > 0);
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));
    _tablet_mgr->prune_metacache();
    // read with delvec corrupt
    ASSERT_ERROR(read(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_parallel_upsert_with_multiple_memtables) {
    int64_t old_pk_index_parallel_execution_min_rows = config::pk_index_parallel_execution_min_rows;
    int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    int64_t old_pk_index_memtable_max_count = config::pk_index_memtable_max_count;
    config::l0_max_mem_usage = 10;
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_update_state_cache_absent(tablet_id, txn_id));
        version++;
    }
    // update memory usage, should large than zero
    EXPECT_TRUE(_primary_key_mgr->mem_tracker()->consumption() > 0);
    ASSERT_EQ(chunk_size, read_rows(tablet_id, version));
    ExecEnv::GetInstance()->lake_services().pk_index_memtable_flush_thread_pool->wait();
    // reset configs
    config::pk_index_parallel_execution_min_rows = old_pk_index_parallel_execution_min_rows;
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    config::pk_index_memtable_max_count = old_pk_index_memtable_max_count;
}

// parallel_upsert over a segment that splits into more than one chunk.
//
// Every other publish test writes kChunkSize (12) rows, which SegmentPKIterator emits as a single
// chunk, so the loop body only ever runs once and nothing covers what happens to a chunk's scratch
// once the next one starts. Each chunk owns a slot that is released as soon as its lookup completes;
// if anything still referenced it the encoded-key Slices would dangle, which shows up here as a wrong
// delete map (a row count other than kRows) or, under ASAN, as a use-after-free.
//
// The segment iterator reads DEFAULT_CHUNK_SIZE (4096) rows per get_next and breaks out of its
// accumulate loop as soon as it has pk_index_parallel_execution_min_rows, so 4096 below makes each
// chunk exactly 4096 rows and kRows makes three of them. Republishing the SAME keys three times means
// every row of the previous version must be found and marked deleted.
TEST_P(LakePrimaryKeyPublishTest, test_multi_chunk_upsert) {
    ConfigResetGuard<int64_t> min_rows(&config::pk_index_parallel_execution_min_rows, 4096);
    constexpr int64_t kRows = 3 * 4096;

    auto tablet_id = _tablet_metadata->id();
    auto [chunk0, indexes] = gen_data_and_index(kRows, 0, true, true);
    int64_t version = 1;
    for (int i = 0; i < 3; i++) {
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
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    EXPECT_EQ(kRows, read_rows(tablet_id, version));
    // Each republish shadows the whole previous rowset, so every rowset but the last is fully deleted.
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(3, metadata->rowsets_size());
    EXPECT_EQ(kRows, metadata->rowsets(0).num_dels());
    EXPECT_EQ(kRows, metadata->rowsets(1).num_dels());
    EXPECT_EQ(0, metadata->rowsets(2).num_dels());
}

// experimental_lake_ignore_lost_segment: a PK compaction whose output segment file is lost before the
// compaction txn is published must not crash and must not fail the publish. This covers both
// publish shapes with an error-injected (physically deleted) lost output segment:
//   1. NO loss    -> normal SST ingest + conflict resolver
//   2. lost seg   -> conflict-resolver lost branch + SST-ingest skip
// and runs under both LOCAL (resolver execute()) and CLOUD_NATIVE (resolver execute_without_update_index
// + SST ingest) persistent index via the param list.
TEST_P(LakePrimaryKeyPublishTest, test_compaction_publish_tolerates_lost_output_segment) {
    auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    int shift = 0;

    auto write_rowsets = [&](int n) {
        for (int i = 0; i < n; i++) {
            auto [chunk, indexes] = gen_data_and_index(kChunkSize, shift++, false, true);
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
            CHECK_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
            version++;
        }
    };

    // Compact, optionally delete an output segment (error injection), then publish.
    auto compact_and_publish = [&](bool lose_output_segment) -> Status {
        int64_t txn_id = next_id();
        auto old_min = config::lake_pk_compaction_min_input_segments;
        config::lake_pk_compaction_min_input_segments = 1;
        DeferOp reset_min([&] { config::lake_pk_compaction_min_input_segments = old_min; });
        auto ctx = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(ctx.get()));
        RETURN_IF_ERROR(task->execute(CompactionTask::kNoCancelFn));
        if (lose_output_segment) {
            ASSIGN_OR_ABORT(auto txnlog, _tablet_mgr->get_txn_log(tablet_id, txn_id));
            const auto& out = txnlog->op_compaction().output_rowset();
            if (out.segment_metas_size() > 0) {
                _tablet_mgr->metacache()->prune();
                RETURN_IF_ERROR(FileSystem::Default()->delete_file(
                        _tablet_mgr->segment_location(tablet_id, out.segment_metas(0).filename())));
            }
        }
        auto st = publish_single_version(tablet_id, version + 1, txn_id).status();
        version++;
        return st;
    };

    // 1. No loss: normal ingest path.
    write_rowsets(3);
    ASSERT_OK(compact_and_publish(/*lose_output_segment=*/false));

    // 2. Lost output segment: resolver lost branch + SST-ingest skip.
    config::experimental_lake_ignore_lost_segment = true;
    DeferOp reset_flag([] { config::experimental_lake_ignore_lost_segment = false; });
    write_rowsets(3);
    ASSERT_OK(compact_and_publish(/*lose_output_segment=*/true));

    // The tablet stays readable afterwards (a lost segment's rows are simply gone).
    ASSIGN_OR_ABORT(auto chunk, read(tablet_id, version));
    (void)chunk;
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
    scoped_refptr<Trace> trace(new Trace);
    {
        ADOPT_TRACE(trace.get());
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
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

// Regression for the compaction-publish optimization that skips loading output segment footers:
// on the default path (experimental_lake_ignore_lost_segment=false) execute_without_update_index()
// takes each output segment's row count from the tablet metadata (output_segment_num_rows()) instead
// of Rowset::load_segments(). Verify a cloud-native compaction still processes every output segment
// correctly (preserving all live rows) when no segment footer is loaded.
TEST_P(LakePrimaryKeyPublishTest, test_light_compaction_publish_row_count_from_metadata) {
    // Precondition: the fast path (no segment-footer load) is the default.
    ASSERT_FALSE(config::experimental_lake_ignore_lost_segment);

    // Build index SSTs during load (write_buffer_size forces multi-segment rowsets; the 1-byte eager
    // threshold builds an index SST for each) so the compaction carries op_compaction.ssts and
    // publish_primary_compaction dispatches to execute_without_update_index (the path under test)
    // rather than resolver->execute(). This is the recipe proven deterministic by pk_tablet_sst_writer_test.
    ConfigResetGuard<int64_t> g_write_buffer(&config::write_buffer_size, 512);
    ConfigResetGuard<int64_t> g_eager_threshold(&config::pk_index_eager_build_threshold_bytes, 1);
    ConfigResetGuard<int64_t> g_min_input_segments(&config::lake_pk_compaction_min_input_segments, 2);

    auto tablet_id = _tablet_metadata->id();
    // The fixture's default single-INT-key schema uses PK encoding V1, for which eager PK index SST build
    // is unsupported (pk_index_eager_build_supported); switch to V2 so the load and compaction build the
    // index SSTs that route publish through execute_without_update_index (the path under test).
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
    // publish_primary_compaction -> execute_without_update_index.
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
    // publish_primary_compaction -> execute_without_update_index (the path under test), where a
    // wrong per-segment row count (from output_segment_num_rows()) would mis-advance the rows-mapper and
    // drop or duplicate rows.
    EXPECT_EQ(240, read_rows(tablet_id, version));
}

// Companion to the test above covering the experimental_lake_ignore_lost_segment=true branch, where
// execute_without_update_index DOES load the output segments (so a physically-lost one can be detected
// via a null slot). No segment is lost here, so the compaction must still publish correctly.
TEST_P(LakePrimaryKeyPublishTest, test_light_compaction_publish_loads_segments_under_ignore_lost_flag) {
    ConfigResetGuard<bool> g_ignore_lost(&config::experimental_lake_ignore_lost_segment, true);
    // Same index-SST-during-load recipe as the companion test (proven by pk_tablet_sst_writer_test) so
    // the compaction carries op_compaction.ssts and publish dispatches to execute_without_update_index,
    // which -- with the flag on -- loads the output segments.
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

    // Segments were loaded (flag on) and none was lost, so every row survives the compaction.
    EXPECT_EQ(240, read_rows(tablet_id, version));
}

TEST_P(LakePrimaryKeyPublishTest, test_non_monotonic_partial_checkpoint_publish_delvec_and_visibility) {
    constexpr int32_t kLowKey = 50;
    constexpr int32_t kNewLowValue = 501;
    constexpr uint32_t kOldRssid = 50;
    constexpr uint32_t kNewRssid = 103;
    constexpr uint32_t kOldRowid = 0;
    constexpr uint32_t kNewRowid = 0;
    constexpr int64_t kBaseVersion = 5;
    constexpr int64_t kPublishVersion = 6;
    const IndexValue expected_old_value((uint64_t{kOldRssid} << 32) | kOldRowid);
    const IndexValue expected_new_rss_rowid((uint64_t{kNewRssid} << 32) | kNewRowid);

    ConfigResetGuard<int64_t> l0_guard(&config::l0_max_mem_usage, std::numeric_limits<int64_t>::max());
    for (bool parallel : {false, true}) {
        SCOPED_TRACE(parallel ? "parallel" : "serial");
        // The serial leg drives the cold rebuild onto its single-pass fallback; the parallel leg
        // opens the memory gate so it cannot be taken by surprise.
        std::optional<RebuildMemPressureGuard> serial_guard;
        std::optional<ConfigResetGuard<int32_t>> ratio_guard;
        if (parallel) {
            ratio_guard.emplace(&config::pk_index_parallel_rebuild_mem_ratio, 100);
            ASSERT_FALSE(RuntimeEnv::GetInstance()->update_mem_tracker()->limit_exceeded_by_ratio(
                    config::pk_index_parallel_rebuild_mem_ratio));
        } else {
            serial_guard.emplace();
        }
        auto metadata = build_non_monotonic_complete_checkpoint_history();
        const auto tablet_id = metadata->id();
        ASSERT_EQ(kBaseVersion, metadata->version());
        ASSERT_GT(metadata->next_rowset_id(), 102);
        _primary_key_mgr->unload_and_remove_primary_index(tablet_id);

        std::atomic<int> parallel_callbacks = 0;
        std::atomic<int> serial_callbacks = 0;
        SyncPoint::GetInstance()->SetCallBack("LakePersistentIndex::load_from_lake_tablet:parallel",
                                              [&](void*) { ++parallel_callbacks; });
        SyncPoint::GetInstance()->SetCallBack("LakePersistentIndex::load_from_lake_tablet:serial",
                                              [&](void*) { ++serial_callbacks; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp clear_callbacks([&]() {
            SyncPoint::GetInstance()->ClearCallBack("LakePersistentIndex::load_from_lake_tablet:parallel");
            SyncPoint::GetInstance()->ClearCallBack("LakePersistentIndex::load_from_lake_tablet:serial");
            SyncPoint::GetInstance()->DisableProcessing();
            _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
        });

        const auto old_value = prepare_and_point_get(metadata, kBaseVersion, kLowKey);
        EXPECT_EQ(expected_old_value, old_value);
        EXPECT_EQ(parallel ? 1 : 0, parallel_callbacks.load());
        EXPECT_EQ(parallel ? 0 : 1, serial_callbacks.load());

        ASSERT_OK(publish_single_version(tablet_id, kPublishVersion,
                                         write_single_upsert_txn(tablet_id, kLowKey, kNewLowValue))
                          .status());
        ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, kPublishVersion));
        ASSERT_EQ(kNewRssid, published->rowsets(published->rowsets_size() - 1).id());

        DelVector dv;
        ASSERT_OK(_primary_key_mgr->get_del_vec_in_meta(TabletSegmentId{tablet_id, kOldRssid}, kPublishVersion, true,
                                                        &dv));
        EXPECT_EQ(1, dv.cardinality());
        EXPECT_NE(nullptr, dv.roaring());
        EXPECT_TRUE(dv.roaring() != nullptr && dv.roaring()->contains(kOldRowid));

        const auto raw_occurrences = raw_pk_occurrences(published, kLowKey);
        EXPECT_EQ(2, raw_occurrences);
        auto visible = visible_oracle(tablet_id, kPublishVersion, kLowKey);
        EXPECT_EQ(1, visible.pk_occurrences);
        EXPECT_EQ(visible.row_count, visible.distinct_keys.size());
        EXPECT_EQ(std::optional<int32_t>(kNewLowValue), visible.target_value);
        EXPECT_EQ(expected_new_rss_rowid, cached_point_get(tablet_id, kLowKey));

        _primary_key_mgr->unload_and_remove_primary_index(tablet_id);
        ASSIGN_OR_ABORT(auto latest, _tablet_mgr->get_tablet_metadata(tablet_id, kPublishVersion));
        const auto cold_point_value = prepare_and_point_get(latest, kPublishVersion, kLowKey);
        EXPECT_EQ(expected_new_rss_rowid, cold_point_value);
        EXPECT_EQ(parallel ? 2 : 0, parallel_callbacks.load());
        EXPECT_EQ(parallel ? 0 : 2, serial_callbacks.load());
        auto restarted_visible = visible_oracle(tablet_id, kPublishVersion, kLowKey);
        EXPECT_EQ(1, restarted_visible.pk_occurrences);
        EXPECT_EQ(restarted_visible.row_count, restarted_visible.distinct_keys.size());
        EXPECT_EQ(std::optional<int32_t>(kNewLowValue), restarted_visible.target_value);
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_same_cache_second_upsert_preserves_old_row_delvec_and_visibility) {
    constexpr int32_t kLowKey = 50;
    constexpr int32_t kNewLowValue = 501;
    constexpr uint32_t kOldRssid = 50;
    constexpr uint32_t kNewRssid = 51;
    constexpr uint32_t kOldRowid = 0;
    constexpr int64_t kBaseVersion = 3;
    constexpr int64_t kPublishVersion = 4;
    const IndexValue expected_old_value((uint64_t{kOldRssid} << 32) | kOldRowid);
    const IndexValue expected_new_value(uint64_t{kNewRssid} << 32);

    ConfigResetGuard<int64_t> l0_guard(&config::l0_max_mem_usage, std::numeric_limits<int64_t>::max());
    auto metadata = build_non_monotonic_cache_only_history();
    const auto tablet_id = metadata->id();
    DeferOp cleanup([&]() { _primary_key_mgr->unload_and_remove_primary_index(tablet_id); });
    ASSERT_EQ(expected_old_value, prepare_and_point_get(metadata, kBaseVersion, kLowKey));

    ASSERT_OK(publish_single_version(tablet_id, kPublishVersion,
                                     write_single_upsert_txn(tablet_id, kLowKey, kNewLowValue))
                      .status());
    ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, kPublishVersion));
    ASSERT_EQ(kNewRssid, published->rowsets(published->rowsets_size() - 1).id());
    DelVector dv;
    ASSERT_OK(_primary_key_mgr->get_del_vec_in_meta(TabletSegmentId{tablet_id, kOldRssid}, kPublishVersion, true, &dv));
    EXPECT_EQ(1, dv.cardinality());
    ASSERT_NE(nullptr, dv.roaring());
    EXPECT_TRUE(dv.roaring()->contains(kOldRowid));
    EXPECT_EQ(2, raw_pk_occurrences(published, kLowKey));
    auto visible = visible_oracle(tablet_id, kPublishVersion, kLowKey);
    EXPECT_EQ(1, visible.pk_occurrences);
    EXPECT_EQ(visible.row_count, visible.distinct_keys.size());
    EXPECT_EQ(std::optional<int32_t>(kNewLowValue), visible.target_value);
    EXPECT_EQ(expected_new_value, cached_point_get(tablet_id, kLowKey));
}

<<<<<<< HEAD
=======
// A position delete deletes its live candidate rows, and a key upserted after the read version keeps its new value. Its
// candidate set gives the candidate rows 1, 3, 5 and 7 of segment 1 the mask ids 0 to 3; key 5 was upserted after the
// read version, so its candidate row is stale, and the mask page of the set holds its mask id 2. The sstable is mounted
// with that page, the appended rowset is marked as a position delete's and holds the del file whose row mask points at
// it, and an index loaded cold from the published metadata answers the same. Publishing the same log on the same base
// again gives the same tablet.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();
    auto log = pick_then_upsert(tablet_id, txn_id);
    const auto& candidate_set = log->op_write().position_delete().candidate_sets(0);
    scoped_refptr<Trace> trace;
    auto published = publish_traced(tablet_id, 4, txn_id, &trace);

    EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 4));
    const auto deleted_in_1 = deleted_rowids(tablet_id, 4, 1);
    const auto deleted_in_2 = deleted_rowids(tablet_id, 4, 2);
    EXPECT_EQ((std::vector<uint32_t>{1, 3, 5, 7}), deleted_in_1);
    expect_counts(trace.get(), 4, 3, 1, 0);
    // The appended rowset takes the next id and holds nothing but the del file, at the rowset's own position.
    ASSERT_EQ(3, published->rowsets_size());
    const auto& appended = published->rowsets(2);
    EXPECT_EQ(3, appended.id());
    EXPECT_EQ(4, appended.version());
    EXPECT_EQ(0, appended.segment_metas_size());
    EXPECT_EQ(0, appended.num_rows());
    // num_dels counts deleted rows of a rowset's own segments: the appended rowset has none, and the three rows this
    // delete removed count on rowset 1, next to the row of key 5 that the upsert replaced.
    EXPECT_FALSE(appended.has_num_dels());
    EXPECT_EQ(4, published->rowsets(0).num_dels());
    EXPECT_TRUE(tablet_reshard_helper::has_valid_uid(appended));
    EXPECT_TRUE(appended.position_delete());
    ASSERT_EQ(1, appended.del_files_size());
    const auto& del = appended.del_files(0);
    EXPECT_EQ(candidate_set.del_files(0).name(), del.name());
    EXPECT_EQ(3, del.origin_rowset_id());
    EXPECT_EQ(0, del.op_offset());
    EXPECT_EQ(4, del.version());
    ASSERT_TRUE(del.has_row_mask());
    EXPECT_EQ(4, del.row_mask().total_rows());
    EXPECT_EQ(1, del.row_mask().num_masked_rows());
    EXPECT_EQ(4, del.num_rows());
    EXPECT_FALSE(del.shared());
    EXPECT_EQ(4, published->next_rowset_id());
    // The page is in this publish's own delete vector file, where no segment's slot records it.
    const auto& page = del.row_mask().mask_page();
    EXPECT_EQ(4, page.version());
    EXPECT_EQ(4, page.crc32c_gen_version());
    EXPECT_EQ((std::vector<uint32_t>{2}), mask_ids_in_page(*published, page));
    for (const auto& [rssid, slot] : published->delvec_meta().delvecs()) {
        EXPECT_FALSE(slot.version() == page.version() && slot.offset() == page.offset()) << rssid;
    }
    const auto* mounted = find_sstable(*published, candidate_set.tombstone_sstables(0).file().name());
    ASSERT_NE(nullptr, mounted);
    EXPECT_EQ(3, mounted->shared_rssid());
    EXPECT_EQ(4, mounted->shared_version());
    EXPECT_EQ(page.ShortDebugString(), mounted->delvec().ShortDebugString());
    // Version 3's file held nothing but segment 1's delete vector of version 3, which this publish replaced.
    ASSIGN_OR_ABORT(auto base, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    const std::string file_of_3 = base->delvec_meta().version_to_file().at(3).name();
    EXPECT_EQ(0, published->delvec_meta().version_to_file().count(3));
    EXPECT_TRUE(has_orphan(*published, file_of_3));
    EXPECT_TRUE(has_orphan(*published, candidate_set.candidate_rowid_file().name()));
    expect_index_after_position_delete(published);

    // The same log once more on the same base, its del file now carrying a row mask of the writer's, which the
    // publish overwrites. Only what the publish names or numbers afresh differs: the delete vector file,
    // the sstables flushed from memory and the rowset uid. The first publish deletes the txn log in the background,
    // so that has to finish before the log is put back.
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    ASSERT_OK(_tablet_mgr->delete_tablet_metadata(tablet_id, 4));
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    auto rewritten_log = std::make_shared<TxnLogPB>(*log);
    auto* rewritten_set = rewritten_log->mutable_op_write()->mutable_position_delete()->mutable_candidate_sets(0);
    auto* writer_del = rewritten_set->mutable_del_files(0);
    writer_del->mutable_row_mask()->set_total_rows(77);
    writer_del->mutable_row_mask()->set_num_masked_rows(77);
    writer_del->mutable_row_mask()->mutable_mask_page()->set_offset(77);
    ASSERT_OK(_tablet_mgr->put_txn_log(rewritten_log));
    ASSIGN_OR_ABORT(auto republished, publish_single_version(tablet_id, 4, txn_id));
    ASSERT_EQ(published->rowsets_size(), republished->rowsets_size());
    for (int i = 0; i < published->rowsets_size(); ++i) {
        RowsetMetadataPB first = published->rowsets(i);
        RowsetMetadataPB second = republished->rowsets(i);
        first.clear_uid();
        second.clear_uid();
        EXPECT_EQ(first.ShortDebugString(), second.ShortDebugString());
    }
    EXPECT_EQ(published->next_rowset_id(), republished->next_rowset_id());
    EXPECT_EQ(deleted_in_1, deleted_rowids(tablet_id, 4, 1));
    EXPECT_EQ(deleted_in_2, deleted_rowids(tablet_id, 4, 2));
    EXPECT_EQ(published->sstable_meta().sstables_size(), republished->sstable_meta().sstables_size());
    const auto* remounted = find_sstable(*republished, candidate_set.tombstone_sstables(0).file().name());
    ASSERT_NE(nullptr, remounted);
    EXPECT_EQ(mounted->shared_rssid(), remounted->shared_rssid());
    EXPECT_EQ(mounted->shared_version(), remounted->shared_version());
    EXPECT_EQ(mounted->max_rss_rowid(), remounted->max_rss_rowid());
    EXPECT_EQ(mounted->delvec().ShortDebugString(), remounted->delvec().ShortDebugString());
    EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 4));
    expect_index_after_position_delete(republished);

    // A load upserting key 2 replaces segment 1's delete vector again, which leaves the page the only thing of
    // version 4's file in use. Once an index compaction merges the sstable away, the del file's row mask still refers
    // to the page, and the file stays. The compaction leaves the last fileset alone, so the load, within the
    // sstable's key range, is flushed at once into a fileset after the sstable's.
    {
        ConfigResetGuard<int64_t> flush_guard(&config::l0_max_mem_usage, 1);
        ConfigResetGuard<int32_t> sync_flush_guard(&config::pk_index_memtable_max_count, 1);
        ASSERT_OK(publish_single_version(tablet_id, 5, write_single_upsert_txn(tablet_id, 2, 200)).status());
    }
    ASSERT_NO_FATAL_FAILURE(compact_primary_index(tablet_id, 5));
    ASSIGN_OR_ABORT(auto compacted, _tablet_mgr->get_tablet_metadata(tablet_id, 6));
    EXPECT_EQ(nullptr, find_sstable(*compacted, candidate_set.tombstone_sstables(0).file().name()));
    EXPECT_EQ(5, compacted->delvec_meta().delvecs().at(1).version());
    EXPECT_EQ(1, compacted->delvec_meta().version_to_file().count(4));
    EXPECT_EQ((std::vector<uint32_t>{2}),
              mask_ids_in_page(*compacted, compacted->rowsets(2).del_files(0).row_mask().mask_page()));
    auto expected = rows_left_by_position_delete();
    expected[2] = 200;
    EXPECT_EQ(expected, key_values(tablet_id, 6));
    expect_index_after_position_delete(compacted);
}

// Stale rows across candidate segments, bitmap containers and run containers get the segment's first mask id plus
// their per-row getIndex() result. The first segment has a stale row too.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_stale_rows_across_segments_and_containers) {
    const int64_t tablet_id = _tablet_metadata->id();
    constexpr int32_t kSecondSegmentKeyBase = 100000;
    constexpr int32_t kSecondSegmentRows = 140000;
    // Versions 2 and 3 load segments 1 and 2. In segment 2, key kSecondSegmentKeyBase + rowid is at that rowid.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 4)))).status());
    ASSERT_OK(publish_single_version(
                      tablet_id, 3,
                      write_load(tablet_id, keys_chunk(key_range(kSecondSegmentKeyBase, kSecondSegmentRows))))
                      .status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    // Segment 1 has two candidate rows. Segment 2 has a bitmap container and two later run containers.
    const CandidateRows first_segment_rows = {{1, 1}, {3, 3}};
    std::vector<int32_t> candidates;
    for (int32_t rowid = 0; rowid < 20000; rowid += 2) {
        candidates.push_back(rowid);
    }
    for (int32_t rowid = 70000; rowid < 72000; ++rowid) {
        candidates.push_back(rowid);
    }
    for (int32_t rowid = 133000; rowid < 135000; ++rowid) {
        candidates.push_back(rowid);
    }
    CandidateRows second_segment_rows;
    for (int32_t rowid : candidates) {
        second_segment_rows.emplace_back(kSecondSegmentKeyBase + rowid, static_cast<uint32_t>(rowid));
    }
    const int64_t txn_id = next_id();
    ASSERT_OK(write_position_delete_sets(_tablet_mgr.get(), txn_id, snapshot,
                                         {CandidateSet{{1, first_segment_rows}, {2, second_segment_rows}}})
                      .status());
    // Version 4 upserts one candidate key of segment 1 and candidate keys in each container of segment 2.
    std::vector<int32_t> stale_second_segment_rowids;
    for (int32_t rowid = 100; rowid < 300; rowid += 2) {
        stale_second_segment_rowids.push_back(rowid);
    }
    for (int32_t rowid = 71000; rowid < 71500; ++rowid) {
        stale_second_segment_rowids.push_back(rowid);
    }
    for (int32_t rowid = 134900; rowid < 135000; ++rowid) {
        stale_second_segment_rowids.push_back(rowid);
    }
    std::vector<int32_t> upserted_keys = {1};
    for (int32_t rowid : stale_second_segment_rowids) {
        upserted_keys.push_back(kSecondSegmentKeyBase + rowid);
    }
    ASSERT_OK(publish_single_version(tablet_id, 4, write_load(tablet_id, keys_chunk(upserted_keys))).status());
    scoped_refptr<Trace> trace;
    auto published = publish_traced(tablet_id, 5, txn_id, &trace);

    const auto num_candidates = static_cast<int64_t>(first_segment_rows.size() + candidates.size());
    const auto num_stale = static_cast<int64_t>(upserted_keys.size());
    expect_counts(trace.get(), num_candidates, num_candidates - num_stale, num_stale, 0);
    roaring::Roaring first_segment_rowids;
    for (const auto& row : first_segment_rows) {
        first_segment_rowids.add(row.second);
    }
    roaring::Roaring candidate_rowids;
    for (int32_t rowid : candidates) {
        candidate_rowids.add(static_cast<uint32_t>(rowid));
    }
    candidate_rowids.runOptimize();
    std::vector<uint32_t> stale_mask_ids = {static_cast<uint32_t>(first_segment_rowids.getIndex(1))};
    const auto second_segment_first_mask_id = static_cast<uint32_t>(first_segment_rowids.cardinality());
    for (int32_t rowid : stale_second_segment_rowids) {
        stale_mask_ids.push_back(second_segment_first_mask_id +
                                 static_cast<uint32_t>(candidate_rowids.getIndex(static_cast<uint32_t>(rowid))));
    }
    const auto& appended = published->rowsets(published->rowsets_size() - 1);
    ASSERT_TRUE(appended.position_delete());
    ASSERT_EQ(1, appended.del_files_size());
    EXPECT_EQ(num_stale, appended.del_files(0).row_mask().num_masked_rows());
    EXPECT_EQ(stale_mask_ids, mask_ids_in_page(*published, appended.del_files(0).row_mask().mask_page()));
    EXPECT_EQ((std::vector<uint32_t>{1, 3}), deleted_rowids(tablet_id, 5, 1));
    EXPECT_EQ(std::vector<uint32_t>(candidates.begin(), candidates.end()), deleted_rowids(tablet_id, 5, 2));
    auto left = key_values(tablet_id, 5);
    EXPECT_EQ(4 + kSecondSegmentRows - num_candidates + num_stale, static_cast<int64_t>(left.size()));
    for (int32_t key : upserted_keys) {
        EXPECT_TRUE(left.contains(key)) << key;
    }
}

// More than one rank batch of stale rows in multi-run containers get exactly the per-row getIndex() mask ids.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_stale_rows_in_runs_over_a_batch) {
    const int64_t tablet_id = _tablet_metadata->id();
    // The primary key index of the table, about 14 MB, takes more than the memory the test gives a publish.
    const int64_t limit = _mem_tracker->limit();
    _mem_tracker->set_limit(-1);
    DeferOp restore([&] { _mem_tracker->set_limit(limit); });
    // Version 2 loads keys 0..196607 into segment 1, key k at rowid k: three containers of rowids.
    constexpr int32_t kRows = 3 * 65536;
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, kRows)))).status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    // The candidate rows: rowids in runs of 100, 100 apart, which run-optimize into run containers of over 300 runs.
    std::vector<int32_t> candidates;
    for (int32_t key = 0; key < kRows; ++key) {
        if ((key / 100) % 2 == 0) {
            candidates.push_back(key);
        }
    }
    roaring::Roaring candidate_rowids;
    for (int32_t key : candidates) {
        candidate_rowids.add(static_cast<uint32_t>(key));
    }
    candidate_rowids.runOptimize();
    roaring::api::roaring_statistics_t stats;
    roaring::api::roaring_bitmap_statistics(&candidate_rowids.roaring, &stats);
    ASSERT_EQ(3, stats.n_run_containers);
    CandidateRows rows;
    for (int32_t key : candidates) {
        rows.emplace_back(key, static_cast<uint32_t>(key));
    }
    const int64_t txn_id = next_id();
    ASSERT_OK(write_position_delete_sets(_tablet_mgr.get(), txn_id, snapshot, {CandidateSet{{1, rows}}}).status());
    // Version 3 upserts the candidate keys of the first two containers and some of the third: over 65536 stale rows.
    std::vector<int32_t> upserted;
    for (int32_t key : candidates) {
        if (key < 2 * 65536 + 10000) {
            upserted.push_back(key);
        }
    }
    ASSERT_GT(upserted.size(), 65536);
    ASSERT_OK(publish_single_version(tablet_id, 3, write_load(tablet_id, keys_chunk(upserted))).status());
    scoped_refptr<Trace> trace;
    auto published = publish_traced(tablet_id, 4, txn_id, &trace);

    const auto num_candidates = static_cast<int64_t>(candidates.size());
    const auto num_stale = static_cast<int64_t>(upserted.size());
    expect_counts(trace.get(), num_candidates, num_candidates - num_stale, num_stale, 0);
    std::vector<uint32_t> stale_mask_ids;
    for (int32_t key : upserted) {
        stale_mask_ids.push_back(static_cast<uint32_t>(candidate_rowids.getIndex(static_cast<uint32_t>(key))));
    }
    const auto& appended = published->rowsets(published->rowsets_size() - 1);
    ASSERT_TRUE(appended.position_delete());
    ASSERT_EQ(1, appended.del_files_size());
    EXPECT_EQ(num_stale, appended.del_files(0).row_mask().num_masked_rows());
    EXPECT_EQ(stale_mask_ids, mask_ids_in_page(*published, appended.del_files(0).row_mask().mask_page()));
    auto left = key_values(tablet_id, 4);
    EXPECT_EQ(kRows - num_candidates + num_stale, static_cast<int64_t>(left.size()));
}

// A position delete with three candidate sets. Each set numbers its candidate rows from mask id 0. A set with stale
// candidate rows gets a mask page of its own. Set 1 has no stale candidate row and gets no page. Set 0 has rows of
// segments 1 and 2, and segment 1 has rows in sets 0 and 1. The writer cuts each set into sstables and del files of
// at most two keys. All sstables of a set are mounted with the page of the set. The row mask of each del file of the
// set refers to that page. Primary key recovery replays each del file without its masked entries.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_candidate_sets) {
    const int64_t tablet_id = _tablet_metadata->id();
    // Segment 1 holds keys 0..11 at rowids 0..11, segment 2 keys 100..111.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 12)))).status());
    ASSERT_OK(publish_single_version(tablet_id, 3, write_load(tablet_id, keys_chunk(key_range(100, 12)))).status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    const int64_t txn_id = next_id();
    // Set 0: rows 1 and 3 of segment 1 get mask ids 0 and 1, and rows 0 and 4 of segment 2 get mask ids 2 and 3.
    // Set 1: rows 5 and 7 of segment 1 get mask ids 0 and 1.
    // Set 2: rows 8, 9 and 10 of segment 2 get mask ids 0, 1 and 2.
    // Each sstable and each del file holds at most two keys.
    ASSIGN_OR_ABORT(auto log, write_position_delete_sets(
                                      _tablet_mgr.get(), txn_id, snapshot,
                                      {{{1, {{1, 1}, {3, 3}}}, {2, {{100, 0}, {104, 4}}}},
                                       {{1, {{5, 5}, {7, 7}}}},
                                       {{2, {{108, 8}, {109, 9}, {110, 10}}}}},
                                      PositionDeleteWriteOptions{.max_sstable_keys = 2, .max_del_file_rows = 2}));
    // Versions 4 and 5 upsert keys 3 and 109, after the read version. Key 3 is mask id 1 of set 0, and key 109 is
    // mask id 1 of set 2.
    ASSERT_OK(publish_single_version(tablet_id, 4, write_single_upsert_txn(tablet_id, 3, 300)).status());
    ASSERT_OK(publish_single_version(tablet_id, 5, write_single_upsert_txn(tablet_id, 109, 1090)).status());
    scoped_refptr<Trace> trace;
    auto published = publish_traced(tablet_id, 6, txn_id, &trace);

    auto expected = key_values(tablet_id, 5);
    for (int32_t key : {1, 100, 104, 5, 7, 108, 110}) {
        ASSERT_TRUE(expected.erase(key)) << key;
    }
    EXPECT_EQ(expected, key_values(tablet_id, 6));
    EXPECT_EQ((std::vector<uint32_t>{1, 3, 5, 7}), deleted_rowids(tablet_id, 6, 1));
    EXPECT_EQ((std::vector<uint32_t>{0, 4, 8, 9, 10}), deleted_rowids(tablet_id, 6, 2));
    expect_counts(trace.get(), 9, 7, 2, 0);

    const auto& sets = log->op_write().position_delete().candidate_sets();
    ASSERT_EQ(2, sets.Get(0).tombstone_sstables_size());
    ASSERT_EQ(1, sets.Get(1).tombstone_sstables_size());
    ASSERT_EQ(2, sets.Get(2).tombstone_sstables_size());
    ASSERT_EQ(2, sets.Get(0).del_files_size());
    ASSERT_EQ(1, sets.Get(1).del_files_size());
    ASSERT_EQ(2, sets.Get(2).del_files_size());
    // Each candidate set has its own candidate rowid file. The publish puts each of them into the orphan files.
    EXPECT_NE(sets.Get(0).candidate_rowid_file().name(), sets.Get(1).candidate_rowid_file().name());
    for (const auto& set : sets) {
        EXPECT_TRUE(has_orphan(*published, set.candidate_rowid_file().name()));
    }
    // The appended rowset holds the del files of set 0, then of set 1, then of set 2.
    // The mask page of set 0 holds mask id 1, the stale candidate row of key 3.
    // Set 1 has no stale candidate row, so it has no mask page.
    // The mask page of set 2 holds mask id 1, the stale candidate row of key 109.
    const auto& appended = published->rowsets(published->rowsets_size() - 1);
    EXPECT_TRUE(appended.position_delete());
    ASSERT_EQ(5, appended.del_files_size());
    const std::vector<std::vector<uint32_t>> stale_mask_ids{{1}, {}, {1}};
    const std::vector<int64_t> total_rows{4, 2, 3};
    std::vector<DelvecPagePB> pages;
    int del_index = 0;
    for (int s = 0; s < 3; ++s) {
        const auto& page = appended.del_files(del_index).row_mask().mask_page();
        pages.push_back(page);
        EXPECT_EQ(!stale_mask_ids[s].empty(), appended.del_files(del_index).row_mask().has_mask_page()) << s;
        if (!stale_mask_ids[s].empty()) {
            EXPECT_EQ(stale_mask_ids[s], mask_ids_in_page(*published, page)) << s;
        }
        for (const auto& written : sets.Get(s).del_files()) {
            const auto& del = appended.del_files(del_index++);
            EXPECT_EQ(written.name(), del.name()) << s;
            EXPECT_EQ(total_rows[s], del.row_mask().total_rows()) << s;
            EXPECT_EQ(stale_mask_ids[s].size(), del.row_mask().num_masked_rows()) << s;
            EXPECT_EQ(page.ShortDebugString(), del.row_mask().mask_page().ShortDebugString()) << s;
        }
        for (const auto& sstable : sets.Get(s).tombstone_sstables()) {
            const auto* mounted = find_sstable(*published, sstable.file().name());
            ASSERT_NE(nullptr, mounted) << s;
            EXPECT_EQ(page.ShortDebugString(), mounted->delvec().ShortDebugString()) << s;
        }
    }
    EXPECT_NE(pages[0].offset(), pages[2].offset());
    // The two sstables of set 2 share a fileset id.
    const auto* first = find_sstable(*published, sets.Get(2).tombstone_sstables(0).file().name());
    const auto* second = find_sstable(*published, sets.Get(2).tombstone_sstables(1).file().name());
    EXPECT_EQ(first->fileset_id().ShortDebugString(), second->fileset_id().ShortDebugString());

    // An index loaded from the published metadata, not from the cache, gives the same lookups.
    auto expect_index = [&](const TabletMetadataPtr& metadata) {
        expect_cold_index(metadata, {1, 100, 104, 5, 7, 108, 110}, {{3, uint64_t{3} << 32}, {109, uint64_t{4} << 32}});
    };
    expect_index(published);

    // The next publish runs primary key recovery. Recovery replays each del file without its masked entries.
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, 1000, 3000);
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    ASSIGN_OR_ABORT(auto recovered,
                    publish_with_injected("lake_index_load.1", Status::AlreadyExist("forced primary key recovery"), 1,
                                          [&] { return publish_single_version(tablet_id, 7, upsert_txn_id); }));
    expected[1000] = 3000;
    EXPECT_EQ(expected, key_values(tablet_id, 7));
    EXPECT_EQ((std::vector<uint32_t>{1, 3, 5, 7}), deleted_rowids(tablet_id, 7, 1));
    EXPECT_EQ((std::vector<uint32_t>{0, 4, 8, 9, 10}), deleted_rowids(tablet_id, 7, 2));
    expect_index(recovered);
}

// Row (1, 2) is a candidate row of both candidate sets: a key may be in several sets, as a writer cuts each set on its
// own. Set 0 also has row (1, 6), and set 1 row (1, 7). Version 3 upserts key 6 after the read version, so row (1, 6)
// is stale, and the mask page of set 0 holds its mask id 1. The publish deletes rows (1, 2) and (1, 7), each once. The
// index, an index compaction and primary key recovery give the same result.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_row_in_two_sets) {
    const int64_t tablet_id = _tablet_metadata->id();
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 12)))).status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    const int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto log, write_position_delete_sets(_tablet_mgr.get(), txn_id, snapshot,
                                                         {{{1, {{2, 2}, {6, 6}}}}, {{1, {{2, 2}, {7, 7}}}}}));
    // Key 6 moves to rowid 0 of segment 2.
    ASSERT_OK(publish_single_version(tablet_id, 3, write_single_upsert_txn(tablet_id, 6, 600)).status());
    scoped_refptr<Trace> trace;
    auto published = publish_traced(tablet_id, 4, txn_id, &trace);

    auto expected = key_values(tablet_id, 3);
    expected.erase(2);
    expected.erase(7);
    EXPECT_EQ(expected, key_values(tablet_id, 4));
    // Rowid 6 is the row that the upsert of version 3 replaced.
    EXPECT_EQ((std::vector<uint32_t>{2, 6, 7}), deleted_rowids(tablet_id, 4, 1));
    // Each set counts its own candidate rows, so row (1, 2) counts as live twice.
    expect_counts(trace.get(), 4, 3, 1, 0);
    const auto& appended = published->rowsets(published->rowsets_size() - 1);
    ASSERT_EQ(2, appended.del_files_size());
    EXPECT_EQ((std::vector<uint32_t>{1}), mask_ids_in_page(*published, appended.del_files(0).row_mask().mask_page()));
    EXPECT_FALSE(appended.del_files(1).row_mask().has_mask_page());
    expect_cold_index(published, {2, 7}, {{6, uint64_t{2} << 32}});

    // An index compaction merges the sstable of set 0. It leaves the last fileset, the sstable of set 1, as it is.
    const auto& sets = log->op_write().position_delete().candidate_sets();
    ASSERT_NO_FATAL_FAILURE(compact_primary_index(tablet_id, 4));
    ASSIGN_OR_ABORT(auto compacted, _tablet_mgr->get_tablet_metadata(tablet_id, 5));
    EXPECT_EQ(nullptr, find_sstable(*compacted, sets.Get(0).tombstone_sstables(0).file().name()));
    EXPECT_EQ(expected, key_values(tablet_id, 5));
    expect_cold_index(compacted, {2, 7}, {{6, uint64_t{2} << 32}});

    // The next publish runs primary key recovery. Recovery replays the del files of both sets. It reads the mask page of
    // set 0 from the delete vector file of version 4.
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, 100, 300);
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    ASSIGN_OR_ABORT(auto recovered,
                    publish_with_injected("lake_index_load.1", Status::AlreadyExist("forced primary key recovery"), 1,
                                          [&] { return publish_single_version(tablet_id, 6, upsert_txn_id); }));
    expected[100] = 300;
    EXPECT_EQ(expected, key_values(tablet_id, 6));
    EXPECT_EQ((std::vector<uint32_t>{2, 6, 7}), deleted_rowids(tablet_id, 6, 1));
    expect_cold_index(recovered, {2, 7}, {{6, uint64_t{2} << 32}});
}

// A segment compacted away since the read version is a stale segment: its candidate rows are stale, while the live
// candidate rows of the other segments are still deleted. A candidate row deleted since the read version is stale too,
// though its segment is no stale segment. A candidate set without live candidate rows leaves its files to vacuum, each
// with its size.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_stale_segments) {
    const int64_t tablet_id = _tablet_metadata->id();
    // Segments 1 and 2, read by a compaction that commits only after the candidate rows are read.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 12)))).status());
    ASSERT_OK(publish_single_version(tablet_id, 3, write_load(tablet_id, keys_chunk(key_range(100, 12)))).status());
    const int64_t compaction_txn_id = start_compaction(tablet_id, 3);
    ASSIGN_OR_ABORT(auto compaction_log, _tablet_mgr->get_txn_log(tablet_id, compaction_txn_id));
    ASSERT_EQ(2, compaction_log->op_compaction().input_rowsets_size());
    // Segments 3 and 4.
    ASSERT_OK(publish_single_version(tablet_id, 4, write_load(tablet_id, keys_chunk(key_range(12, 12)))).status());
    ASSERT_OK(publish_single_version(tablet_id, 5, write_load(tablet_id, keys_chunk(key_range(24, 12)))).status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 5));
    int64_t txn_id = next_id();
    // Set 0 has candidate rows in segments 1, 3 and 4, set 1 only one in segment 1.
    ASSIGN_OR_ABORT(auto log,
                    write_position_delete_sets(
                            _tablet_mgr.get(), txn_id, snapshot,
                            {{{1, {{0, 0}, {1, 1}}}, {3, {{12, 0}, {13, 1}}}, {4, {{24, 0}}}}, {{1, {{2, 2}}}}}));
    ASSERT_OK(publish_single_version(tablet_id, 6, compaction_txn_id).status());

    scoped_refptr<Trace> trace;
    auto published = publish_traced(tablet_id, 7, txn_id, &trace);
    const auto& sets = log->op_write().position_delete().candidate_sets();
    const auto rows = key_values(tablet_id, 7);
    EXPECT_EQ(45, rows.size());
    for (int32_t key : {0, 1, 2}) {
        EXPECT_TRUE(rows.contains(key)) << key;
    }
    for (int32_t key : {12, 13, 24}) {
        EXPECT_FALSE(rows.contains(key)) << key;
    }
    EXPECT_EQ((std::vector<uint32_t>{0, 1}), deleted_rowids(tablet_id, 7, 3));
    EXPECT_EQ((std::vector<uint32_t>{0}), deleted_rowids(tablet_id, 7, 4));
    expect_counts(trace.get(), 6, 3, 3, 1);
    // The mask page of set 0 holds the mask ids of its stale candidate rows, those in segment 1. Set 1 has no live
    // candidate row, so its files go to vacuum.
    const auto& appended = published->rowsets(published->rowsets_size() - 1);
    ASSERT_EQ(1, appended.del_files_size());
    EXPECT_EQ(sets.Get(0).del_files(0).name(), appended.del_files(0).name());
    EXPECT_EQ((std::vector<uint32_t>{0, 1}),
              mask_ids_in_page(*published, appended.del_files(0).row_mask().mask_page()));
    EXPECT_NE(nullptr, find_sstable(*published, sets.Get(0).tombstone_sstables(0).file().name()));
    EXPECT_EQ(nullptr, find_sstable(*published, sets.Get(1).tombstone_sstables(0).file().name()));
    EXPECT_TRUE(has_orphan(*published, sets.Get(1).tombstone_sstables(0).file().name()));
    // Vacuum adds the size of each entry to the bytes it frees.
    const auto* orphan_del_file = find_orphan(*published, sets.Get(1).del_files(0).name());
    ASSERT_NE(nullptr, orphan_del_file);
    EXPECT_GT(orphan_del_file->size(), 0);
    EXPECT_EQ(sets.Get(1).del_files(0).size(), orphan_del_file->size());

    // Read at the same version again, the candidate row of segment 4 is deleted by now, and so stale, though segment 4
    // is no stale segment. With no live candidate row, no rowset is appended, but the version advances.
    txn_id = next_id();
    ASSIGN_OR_ABORT(auto again, write_position_delete(_tablet_mgr.get(), txn_id, snapshot, {{4, {{24, 0}}}}));
    scoped_refptr<Trace> again_trace;
    auto unchanged = publish_traced(tablet_id, 8, txn_id, &again_trace);
    EXPECT_EQ(published->rowsets_size(), unchanged->rowsets_size());
    EXPECT_EQ(published->next_rowset_id(), unchanged->next_rowset_id());
    const auto& again_set = again->op_write().position_delete().candidate_sets(0);
    EXPECT_EQ(nullptr, find_sstable(*unchanged, again_set.tombstone_sstables(0).file().name()));
    EXPECT_TRUE(has_orphan(*unchanged, again_set.tombstone_sstables(0).file().name()));
    EXPECT_TRUE(has_orphan(*unchanged, again_set.del_files(0).name()));
    EXPECT_TRUE(has_orphan(*unchanged, again_set.candidate_rowid_file().name()));
    expect_counts(again_trace.get(), 1, 0, 1, 0);
    EXPECT_EQ(rows, key_values(tablet_id, 8));

    // Recovery keeps what the publishes did. In particular it does not delete keys 0 and 1, whose candidate rows'
    // segment was compacted away: their rows are in the compaction output now, which recovery replays before the
    // rowset of the position delete.
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, 1000, 3000);
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    ASSERT_OK(publish_with_injected("lake_index_load.1", Status::AlreadyExist("forced primary key recovery"), 1, [&] {
                  return publish_single_version(tablet_id, 9, upsert_txn_id);
              }).status());
    auto after = rows;
    after[1000] = 3000;
    EXPECT_EQ(after, key_values(tablet_id, 9));
}

// A candidate rowid page that cannot be read back fails the publish, which goes through once the page reads back: a
// page whose checksum does not match, and one that holds other than num_candidate_rows rowids, which the mask ids of
// the set's candidate rows rest on. A checksum mismatch that a corrupted block in the local data cache causes goes
// away: the read drops that cache and reads the page once more, from the remote object.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_unreadable_candidate_rowid_page) {
    const int64_t tablet_id = _tablet_metadata->id();
    // Segment 1 holds keys 0..11 at rowids 0..11.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 12)))).status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    const int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto log, write_position_delete(_tablet_mgr.get(), txn_id, snapshot, {{1, {{1, 1}, {3, 3}}}}));
    auto expect_refused = [&](const std::function<void(PositionDeletePB::CandidateSegmentPB*)>& tamper,
                              const std::string& reason) {
        auto tampered = std::make_shared<TxnLogPB>(*log);
        tamper(tampered->mutable_op_write()
                       ->mutable_position_delete()
                       ->mutable_candidate_sets(0)
                       ->mutable_candidate_segments(0));
        ASSERT_OK(_tablet_mgr->put_txn_log(tampered));
        auto st = publish_single_version(tablet_id, 3, txn_id).status();
        EXPECT_NE(std::string::npos, st.message().find("Corruption")) << reason << ": " << st;
        EXPECT_NE(std::string::npos, st.message().find(reason)) << reason << ": " << st;
        EXPECT_TRUE(_tablet_mgr->get_tablet_metadata(tablet_id, 3).status().is_not_found()) << reason;
    };
    expect_refused(
            [](auto* segment) {
                auto* page = segment->mutable_candidate_rowid_page();
                page->set_crc32c(page->crc32c() + 1);
            },
            "candidate rowid page checksum mismatch");
    expect_refused([](auto* segment) { segment->set_num_candidate_rows(3); },
                   "holds 2 rowids, but num_candidate_rows is 3");

    // The candidate rowid file is corrupted in place, and the cache drop puts the good bytes back, which is what
    // dropping a corrupted cached block achieves in production. The page reads back after the drop.
    ASSERT_OK(_tablet_mgr->put_txn_log(log));
    const auto& set = log->op_write().position_delete().candidate_sets(0);
    const std::string path = _tablet_mgr->delvec_location(tablet_id, set.candidate_rowid_file().name());
    std::string good_bytes;
    {
        ASSIGN_OR_ABORT(auto rf, fs::new_random_access_file(path));
        ASSIGN_OR_ABORT(good_bytes, rf->read_all());
        auto corrupted = good_bytes;
        const auto& page = set.candidate_segments(0).candidate_rowid_page();
        const size_t last = page.offset() + page.size() - 1;
        corrupted[last] = static_cast<char>(corrupted[last] ^ 0xff);
        WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(wopts, path));
        ASSERT_OK(wf->append(Slice(corrupted)));
        ASSERT_OK(wf->close());
    }
    int drop_calls = 0;
    const std::string sync_point = "lake::drop_corrupted_delvec_file_cache";
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        ++drop_calls;
        WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(wopts, path));
        CHECK_OK(wf->append(Slice(good_bytes)));
        CHECK_OK(wf->close());
        *static_cast<Status*>(arg) = Status::OK();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([&] {
        SyncPoint::GetInstance()->ClearCallBack(sync_point);
        SyncPoint::GetInstance()->DisableProcessing();
    });
    ASSERT_OK(publish_single_version(tablet_id, 3, txn_id).status());
    EXPECT_EQ(1, drop_calls);
    auto expected = key_values(tablet_id, 2);
    expected.erase(1);
    expected.erase(3);
    EXPECT_EQ(expected, key_values(tablet_id, 3));
}

// lake_delvec_page_corrupt_from_local_cache also flips a byte of a candidate rowid page, on the first read
// only. Heal off (the cache drop fails): the publish fails with the checksum mismatch. Heal on, with the drop
// hook standing in for a successful drop: the cache is dropped once, the page is read again without the
// flip, and the publish deletes the rows.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_candidate_rowid_page_corrupt_failpoint) {
    const int64_t tablet_id = _tablet_metadata->id();
    // Segment 1 holds keys 0..11 at rowids 0..11.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 12)))).status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    const int64_t txn_id = next_id();
    ASSERT_OK(write_position_delete(_tablet_mgr.get(), txn_id, snapshot, {{1, {{1, 1}, {3, 3}}}}).status());

    bool heal = false;
    int drop_calls = 0;
    const std::string sync_point = "lake::drop_corrupted_delvec_file_cache";
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void* arg) {
        ++drop_calls;
        *static_cast<Status*>(arg) = heal ? Status::OK() : Status::NotSupported("heal off");
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([&] {
        SyncPoint::GetInstance()->ClearCallBack(sync_point);
        SyncPoint::GetInstance()->DisableProcessing();
    });
    {
        ScopedFailPointArm arm("lake_delvec_page_corrupt_from_local_cache");
        auto st = publish_single_version(tablet_id, 3, txn_id).status();
        EXPECT_NE(std::string::npos, st.message().find("candidate rowid page checksum mismatch")) << st;
        EXPECT_TRUE(_tablet_mgr->get_tablet_metadata(tablet_id, 3).status().is_not_found());

        heal = true;
        drop_calls = 0;
        ASSERT_OK(publish_single_version(tablet_id, 3, txn_id).status());
        EXPECT_EQ(1, drop_calls);
    }
    auto expected = key_values(tablet_id, 2);
    expected.erase(1);
    expected.erase(3);
    EXPECT_EQ(expected, key_values(tablet_id, 3));
}

// With io_coalesce_read_max_buffer_size 1 and io_coalesce_read_max_distance_size 0, the publish reads each candidate
// rowid page with a read of its own. It deletes the same rows as when it reads all the pages of a set in one read.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_reads_candidate_rowid_pages_in_pieces) {
    ConfigResetGuard<int32_t> buffer_guard(&config::io_coalesce_read_max_buffer_size, 1);
    ConfigResetGuard<int32_t> distance_guard(&config::io_coalesce_read_max_distance_size, 0);
    const int64_t tablet_id = _tablet_metadata->id();
    // Segments 1, 2 and 3 hold keys 0..11, 100..111 and 200..211, key k at rowid k % 100.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 12)))).status());
    ASSERT_OK(publish_single_version(tablet_id, 3, write_load(tablet_id, keys_chunk(key_range(100, 12)))).status());
    ASSERT_OK(publish_single_version(tablet_id, 4, write_load(tablet_id, keys_chunk(key_range(200, 12)))).status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 4));
    const int64_t txn_id = next_id();
    ASSERT_OK(write_position_delete(_tablet_mgr.get(), txn_id, snapshot,
                                    {{1, {{1, 1}, {3, 3}}}, {2, {{100, 0}, {105, 5}}}, {3, {{211, 11}}}})
                      .status());
    ASSERT_OK(publish_single_version(tablet_id, 5, txn_id).status());
    auto expected = key_values(tablet_id, 4);
    for (int32_t key : {1, 3, 100, 105, 211}) {
        ASSERT_TRUE(expected.erase(key)) << key;
    }
    EXPECT_EQ(expected, key_values(tablet_id, 5));
    EXPECT_EQ((std::vector<uint32_t>{1, 3}), deleted_rowids(tablet_id, 5, 1));
    EXPECT_EQ((std::vector<uint32_t>{0, 5}), deleted_rowids(tablet_id, 5, 2));
    EXPECT_EQ((std::vector<uint32_t>{11}), deleted_rowids(tablet_id, 5, 3));
}

// A candidate set without tombstone sstables goes into the index through its memtable. An index rebuild that starts
// before it replays its del file without the entry of the stale candidate row, also after a compaction carried the del
// file to its output, until primary key recovery drops the carried del file, as it drops every del file a compaction
// carried. Such a set also goes in next to a set with tombstone sstables, before or after it in the position delete.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_without_tombstone_sstables) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();
    // Version 2 flushes the index into an sstable, so that a rebuild that starts after it has to replay the position
    // delete's del file to erase the keys the position delete reads.
    {
        ConfigResetGuard<int64_t> flush_guard(&config::l0_max_mem_usage, 1);
        ConfigResetGuard<int32_t> sync_flush_guard(&config::pk_index_memtable_max_count, 1);
        pick(tablet_id, txn_id, PositionDeleteWriteOptions{.sets_without_tombstone_sstables = {0}});
    }
    ASSIGN_OR_ABORT(auto version2, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    ASSERT_GT(version2->sstable_meta().sstables_size(), 0);
    ASSERT_OK(publish_single_version(tablet_id, 3, write_single_upsert_txn(tablet_id, 5, 500)).status());
    scoped_refptr<Trace> trace;
    auto published = publish_traced(tablet_id, 4, txn_id, &trace);
    EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 4));
    EXPECT_EQ(3, trace_counter(trace.get(), "position_delete_memtable_keys"));
    ASSERT_EQ(3, published->rowsets_size());
    const auto& appended = published->rowsets(2);
    ASSERT_TRUE(appended.position_delete());
    ASSERT_EQ(1, appended.del_files_size());
    const auto del = appended.del_files(0);
    EXPECT_EQ((std::vector<uint32_t>{2}), mask_ids_in_page(*published, del.row_mask().mask_page()));
    // No sstable holds the tombstones: an index rebuild starts before the position delete.
    EXPECT_LT(published->sstable_meta().sstables().rbegin()->max_rss_rowid() >> 32, appended.id());
    // The tombstones are in the memtable of the index in the cache, and an index loaded cold replays the del file.
    for (int32_t key : {1, 3, 7}) {
        EXPECT_EQ(NullIndexValue, prepare_and_point_get(published, 4, key).get_value()) << key;
    }
    EXPECT_NE(NullIndexValue, prepare_and_point_get(published, 4, 5).get_value());
    expect_index_after_position_delete(published);

    // Above the rebuild point, a compaction carries the del file to its output, row mask and all.
    ASSIGN_OR_ABORT(auto compacted, publish_single_version(tablet_id, 5, start_compaction(tablet_id, 4)));
    ASSERT_EQ(1, compacted->rowsets_size());
    const auto& output = compacted->rowsets(0);
    ASSERT_EQ(1, output.del_files_size());
    EXPECT_EQ(del.name(), output.del_files(0).name());
    EXPECT_EQ(appended.id(), output.del_files(0).origin_rowset_id());
    EXPECT_EQ((std::vector<uint32_t>{2}), mask_ids_in_page(*compacted, output.del_files(0).row_mask().mask_page()));
    EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 5));
    expect_index_after_position_delete(compacted);

    // Recovery drops the carried del file, row mask and all, and leaves it to vacuum. The compaction read the segments
    // after the position delete, so its output holds none of the rows the position delete deleted.
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, 100, 300);
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    ASSIGN_OR_ABORT(auto recovered,
                    publish_with_injected("lake_index_load.1", Status::AlreadyExist("forced primary key recovery"), 1,
                                          [&] { return publish_single_version(tablet_id, 6, upsert_txn_id); }));
    auto expected = rows_left_by_position_delete();
    expected[100] = 300;
    EXPECT_EQ(expected, key_values(tablet_id, 6));
    EXPECT_EQ(0, recovered->rowsets(0).del_files_size());
    EXPECT_TRUE(has_orphan(*recovered, del.name()));
    expect_index_after_position_delete(recovered);

    // Keys 1 and 3 in a candidate set without tombstone sstables, keys 5 and 7 in a set with them, in either order.
    // Mounting the sstables flushes the memtable that holds the tombstones of the other set.
    for (const size_t memtable_set : {size_t{0}, size_t{1}}) {
        const int64_t mixed_tablet_id = new_cloud_native_pk_tablet()->id();
        const int64_t mixed_txn_id = next_id();
        ASSERT_OK(publish_single_version(mixed_tablet_id, 2, write_load(mixed_tablet_id, keys_chunk(key_range(0, 12))))
                          .status());
        ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(mixed_tablet_id, 2));
        std::vector<CandidateSet> sets{CandidateSet{{1, {{5, 5}, {7, 7}}}}};
        sets.insert(sets.begin() + memtable_set, CandidateSet{{1, {{1, 1}, {3, 3}}}});
        ASSERT_OK(write_position_delete_sets(
                          _tablet_mgr.get(), mixed_txn_id, snapshot, sets,
                          PositionDeleteWriteOptions{.sets_without_tombstone_sstables = {memtable_set}})
                          .status());
        ASSERT_OK(
                publish_single_version(mixed_tablet_id, 3, write_single_upsert_txn(mixed_tablet_id, 5, 500)).status());
        scoped_refptr<Trace> mixed_trace;
        auto mixed = publish_traced(mixed_tablet_id, 4, mixed_txn_id, &mixed_trace);
        EXPECT_EQ(rows_left_by_position_delete(), key_values(mixed_tablet_id, 4)) << memtable_set;
        EXPECT_EQ(2, trace_counter(mixed_trace.get(), "position_delete_memtable_keys")) << memtable_set;
        const auto& mixed_appended = mixed->rowsets(mixed->rowsets_size() - 1);
        ASSERT_TRUE(mixed_appended.position_delete()) << memtable_set;
        ASSERT_EQ(2, mixed_appended.del_files_size()) << memtable_set;
        for (int32_t key : {1, 3, 7}) {
            EXPECT_EQ(NullIndexValue, prepare_and_point_get(mixed, 4, key).get_value()) << memtable_set << " " << key;
        }
        EXPECT_NE(NullIndexValue, prepare_and_point_get(mixed, 4, 5).get_value()) << memtable_set;
        expect_index_after_position_delete(mixed);
    }
}

// Primary key recovery keeps what a position delete did: when a later publish asks for it, again and again; and when
// the position delete's own publish does -- before writing anything, which publishes it again, or after appending its
// rowset, which does not and finds the page only in the builder; and when a later transaction of the same batch does.
// The rows come out right each time, the rowset is appended once, and the row mask of its del file points at the page
// as recovery wrote it anew into the delete vector file of the recovering publish.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_recover) {
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const Status duplicate_key = Status::AlreadyExist("forced primary key recovery");
    const Status num_del_failed = Status::InternalError("forced primary key recovery");
    // The appended rowset of |metadata|, at |position|, still holds the del file of |log|, whose row mask refers to a
    // page in the delete vector file of |metadata|'s version that holds the mask id of key 5's stale candidate row.
    auto expect_appended = [&](const TabletMetadataPtr& metadata, int position, const TxnLogPtr& log) {
        ASSERT_LT(position, metadata->rowsets_size());
        EXPECT_TRUE(metadata->rowsets(position).position_delete());
        ASSERT_EQ(1, metadata->rowsets(position).del_files_size());
        const auto& del = metadata->rowsets(position).del_files(0);
        EXPECT_EQ(log->op_write().position_delete().candidate_sets(0).del_files(0).name(), del.name());
        EXPECT_EQ(metadata->version(), del.row_mask().mask_page().version());
        EXPECT_EQ((std::vector<uint32_t>{2}), mask_ids_in_page(*metadata, del.row_mask().mask_page()));
    };

    // A later publish recovers, reading the page from version 4's file, and the next one again, from the file of the
    // version the first recovery wrote.
    {
        const int64_t tablet_id = _tablet_metadata->id();
        const int64_t txn_id = next_id();
        auto log = pick_then_upsert(tablet_id, txn_id);
        ASSERT_OK(publish_single_version(tablet_id, 4, txn_id).status());
        auto expected = rows_left_by_position_delete();
        for (int64_t version : {5, 6}) {
            const auto key = static_cast<int32_t>(100 + version);
            const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, key, 300);
            ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
            ASSIGN_OR_ABORT(auto recovered, publish_with_injected("lake_index_load.1", duplicate_key, 1, [&] {
                                return publish_single_version(tablet_id, version, upsert_txn_id);
                            }));
            expected[key] = 300;
            EXPECT_EQ(expected, key_values(tablet_id, version)) << version;
            expect_appended(recovered, 2, log);
            expect_index_after_position_delete(recovered);
        }
    }
    // The position delete's own publish recovers while preparing the index, then publishes again; and after it
    // appended its rowset, while counting the deleted rows, and is not published again.
    for (const auto& [sync_point, injected] : std::vector<std::pair<std::string, Status>>{
                 {"lake_index_load.1", duplicate_key}, {"update_num_del_stat", num_del_failed}}) {
        const int64_t tablet_id = new_cloud_native_pk_tablet()->id();
        const int64_t txn_id = next_id();
        auto log = pick_then_upsert(tablet_id, txn_id);
        ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
        ASSIGN_OR_ABORT(auto recovered, publish_with_injected(sync_point, injected, 1, [&] {
                            return publish_single_version(tablet_id, 4, txn_id);
                        }));
        EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 4)) << sync_point;
        EXPECT_EQ((std::vector<uint32_t>{1, 3, 5, 7}), deleted_rowids(tablet_id, 4, 1)) << sync_point;
        ASSERT_EQ(3, recovered->rowsets_size()) << sync_point;
        expect_appended(recovered, 2, log);
        EXPECT_EQ(4, recovered->next_rowset_id()) << sync_point;
        expect_index_after_position_delete(recovered);
    }
    // In a batch, the load after the position delete fails counting its deleted rows: recovery runs after the
    // position delete appended its rowset, with the page only in the builder.
    {
        const int64_t tablet_id = new_cloud_native_pk_tablet()->id();
        const int64_t txn_id = next_id();
        auto log = pick_then_upsert(tablet_id, txn_id);
        std::vector<int64_t> txn_ids{txn_id, write_single_upsert_txn(tablet_id, 100, 300)};
        ASSIGN_OR_ABORT(auto recovered, publish_with_injected("update_num_del_stat", num_del_failed, 2, [&] {
                            return TEST_batch_publish(_tablet_mgr.get(), tablet_id, 3, 5, txn_ids);
                        }));
        auto expected = rows_left_by_position_delete();
        expected[100] = 300;
        EXPECT_EQ(expected, key_values(tablet_id, 5));
        expect_appended(recovered, 2, log);
        expect_index_after_position_delete(recovered);
    }
    // A recovery that cannot read a page fails, and the publish that asked for it is retried. That publish upserted
    // key 5 into the index in the cache before the delete vector it worked out asked for recovery, and unloads the
    // index before it recovers: a retry that took the index as loaded would find key 5 at the row of the retry's own
    // first attempt, delete that row, and leave the old one.
    {
        const int64_t tablet_id = new_cloud_native_pk_tablet()->id();
        const int64_t txn_id = next_id();
        pick_then_upsert(tablet_id, txn_id);
        ASSIGN_OR_ABORT(auto published, publish_single_version(tablet_id, 4, txn_id));
        // The position delete's page is in the delete vector file of version 4, out of reach for the first attempt.
        // Key 5's row is in segment 2, which has no delete vector, so the publish itself reads nothing from that file.
        const std::string path =
                _tablet_mgr->delvec_location(tablet_id, published->delvec_meta().version_to_file().at(4).name());
        ASSERT_OK(FileSystem::Default()->rename_file(path, path + ".away"));
        const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, 5, 5000);
        auto failed = publish_with_injected("delvec_inconsistent", Status::InternalError("forced primary key recovery"),
                                            1, [&] { return publish_single_version(tablet_id, 5, upsert_txn_id); });
        ASSERT_FALSE(failed.ok());
        ASSERT_OK(FileSystem::Default()->rename_file(path + ".away", path));
        ASSIGN_OR_ABORT(auto retried, publish_single_version(tablet_id, 5, upsert_txn_id));
        auto expected = rows_left_by_position_delete();
        expected[5] = 5000;
        EXPECT_EQ(expected, key_values(tablet_id, 5));
        const uint32_t upsert_rowset_id = retried->rowsets(retried->rowsets_size() - 1).id();
        expect_cold_index(retried, {1, 3, 7}, {{5, uint64_t{upsert_rowset_id} << 32}});
    }
}

TEST_P(LakePrimaryKeyPublishTest, test_position_delete_recover_from_delvec_failpoint) {
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t delete_txn_id = next_id();
    pick_then_upsert(tablet_id, delete_txn_id);
    ASSERT_OK(publish_single_version(tablet_id, 4, delete_txn_id).status());

    const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, 0, 1000);
    auto* fp = failpoint::FailPointRegistry::GetInstance()->get("lake_pk_apply_delvec_inconsistent");
    ASSERT_NE(nullptr, fp);
    PFailPointTriggerMode mode;
    mode.set_mode(FailPointTriggerModeType::ENABLE_N_TIMES);
    mode.set_n_times(1);
    fp->setMode(mode);
    DeferOp disarm([&] {
        mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(mode);
    });
    const auto trigger_count = fp->to_pb().trigger_count();
    ASSIGN_OR_ABORT(auto recovered, publish_single_version(tablet_id, 5, upsert_txn_id));
    EXPECT_EQ(trigger_count + 1, fp->to_pb().trigger_count());

    auto expected = rows_left_by_position_delete();
    expected[0] = 1000;
    EXPECT_EQ(expected, key_values(tablet_id, 5));
    expect_index_after_position_delete(recovered);
}

// Primary key recovery refuses a position delete's del file whose row mask does not check out, a del file whose format
// and row mask disagree, or a rowset marked position_delete that holds a del file of keys alone, rather than delete by
// keys whose rows the publish never deleted, or bring back rows it did delete.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_recover_corruption) {
    ConfigResetGuard<bool> recover_guard(&config::enable_primary_key_recover, true);
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();
    pick_then_upsert(tablet_id, txn_id);
    ASSIGN_OR_ABORT(auto published, publish_single_version(tablet_id, 4, txn_id));
    auto expect_refused = [&](const std::function<void(RowsetMetadataPB*)>& corrupt, const std::string& reason) {
        auto tampered = std::make_shared<TabletMetadataPB>(*published);
        corrupt(tampered->mutable_rowsets(2));
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(tampered));
        const int64_t upsert_txn_id = write_single_upsert_txn(tablet_id, 100, 300);
        ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
        auto st =
                publish_with_injected("lake_index_load.1", Status::AlreadyExist("forced primary key recovery"), 1, [&] {
                    return publish_single_version(tablet_id, 5, upsert_txn_id);
                }).status();
        EXPECT_NE(std::string::npos, st.message().find("Corruption")) << reason << ": " << st;
        EXPECT_NE(std::string::npos, st.message().find(reason)) << reason << ": " << st;
        EXPECT_TRUE(_tablet_mgr->get_tablet_metadata(tablet_id, 5).status().is_not_found()) << reason;
    };
    auto row_mask = [](RowsetMetadataPB* rowset) { return rowset->mutable_del_files(0)->mutable_row_mask(); };
    expect_refused([&](auto* rowset) { row_mask(rowset)->set_num_masked_rows(2); },
                   "masks 2 rows but its page holds 1");
    expect_refused([&](auto* rowset) { row_mask(rowset)->clear_mask_page(); }, "masks 1 rows but refers to no page");
    expect_refused([&](auto* rowset) { row_mask(rowset)->set_num_masked_rows(0); },
                   "masks no row but refers to a page");
    expect_refused([&](auto* rowset) { row_mask(rowset)->set_num_masked_rows(5); }, "masks 5 of 4 rows");
    expect_refused([&](auto* rowset) { row_mask(rowset)->mutable_mask_page()->set_version(3); },
                   "mask page of version 3 at offset");
    expect_refused(
            [&](auto* rowset) {
                auto* page = row_mask(rowset)->mutable_mask_page();
                page->set_crc32c(page->crc32c() + 1);
            },
            "crc32c mismatch");
    // Key 7's row has mask id 3, past a row mask over 3 rows.
    expect_refused([&](auto* rowset) { row_mask(rowset)->set_total_rows(3); },
                   "has a row with mask id 3, but its row mask covers 3 rows");
    // A rowset marked position_delete holds del files with mask ids, and a del file's format and row mask have to agree.
    expect_refused([](auto* rowset) { rowset->mutable_del_files(0)->clear_format(); },
                   "holds keys alone, though its rowset is a position delete's");
    expect_refused([](auto* rowset) { rowset->mutable_del_files(0)->clear_row_mask(); },
                   "holds mask ids but has no row mask");
    expect_refused(
            [](auto* rowset) {
                rowset->clear_position_delete();
                rowset->mutable_del_files(0)->clear_format();
            },
            "has a row mask but holds keys alone");

    // Two candidate sets whose mask pages mask one row each. A row mask that names the place of the other set's page,
    // with the size and checksum of its own, is refused: recovery does not take the page it read at that place for it.
    const int64_t two_sets_tablet_id = new_cloud_native_pk_tablet()->id();
    ASSERT_OK(
            publish_single_version(two_sets_tablet_id, 2, write_load(two_sets_tablet_id, keys_chunk(key_range(0, 12))))
                    .status());
    ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(two_sets_tablet_id, 2));
    const int64_t two_sets_txn_id = next_id();
    ASSERT_OK(write_position_delete_sets(_tablet_mgr.get(), two_sets_txn_id, snapshot,
                                         {CandidateSet{{1, {{1, 1}, {3, 3}}}}, CandidateSet{{1, {{5, 5}, {7, 7}}}}})
                      .status());
    // Keys 3 and 5 are upserted after the read: mask id 1 of the first set and mask id 0 of the second are stale.
    ASSERT_OK(publish_single_version(two_sets_tablet_id, 3, write_single_upsert_txn(two_sets_tablet_id, 3, 300))
                      .status());
    ASSERT_OK(publish_single_version(two_sets_tablet_id, 4, write_single_upsert_txn(two_sets_tablet_id, 5, 500))
                      .status());
    ASSIGN_OR_ABORT(auto two_sets, publish_single_version(two_sets_tablet_id, 5, two_sets_txn_id));
    auto tampered = std::make_shared<TabletMetadataPB>(*two_sets);
    auto* appended = tampered->mutable_rowsets(tampered->rowsets_size() - 1);
    ASSERT_EQ(2, appended->del_files_size());
    const uint64_t first_offset = appended->del_files(0).row_mask().mask_page().offset();
    auto* second_page = appended->mutable_del_files(1)->mutable_row_mask()->mutable_mask_page();
    ASSERT_NE(first_offset, second_page->offset());
    second_page->set_offset(first_offset);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(tampered));
    const int64_t two_sets_upsert_txn_id = write_single_upsert_txn(two_sets_tablet_id, 100, 300);
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(two_sets_tablet_id));
    auto st = publish_with_injected("lake_index_load.1", Status::AlreadyExist("forced primary key recovery"), 1, [&] {
                  return publish_single_version(two_sets_tablet_id, 6, two_sets_upsert_txn_id);
              }).status();
    EXPECT_NE(std::string::npos, st.message().find("Corruption")) << st;
    EXPECT_NE(std::string::npos, st.message().find("which another row mask names with size")) << st;
    EXPECT_TRUE(_tablet_mgr->get_tablet_metadata(two_sets_tablet_id, 6).status().is_not_found());
}

// A position delete published in one batch with another transaction, in three cases:
// - A load before the position delete upserts key 5.
// - A load after the position delete upserts key 5.
// - A compaction is committed after the position delete.
// In both load cases, key 5 keeps the value of the load, also after an index compaction.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_batch_publish) {
    // The load first. Its upsert of key 5 adds rowid 5 to the delete vector of segment 1. That delete vector is only
    // in the builder of the batch. The position delete reads it there, so its candidate row of key 5 is stale. The
    // mask page holds mask id 2 and goes into the delete vector file of the batch, version 4.
    {
        const int64_t tablet_id = new_cloud_native_pk_tablet()->id();
        const int64_t pd_txn_id = next_id();
        auto log = pick(tablet_id, pd_txn_id);
        std::vector<int64_t> txn_ids{write_single_upsert_txn(tablet_id, 5, 500), pd_txn_id};
        ASSIGN_OR_ABORT(auto published, TEST_batch_publish(_tablet_mgr.get(), tablet_id, 2, 4, txn_ids));
        EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 4));
        EXPECT_EQ((std::vector<uint32_t>{1, 3, 5, 7}), deleted_rowids(tablet_id, 4, 1));
        ASSERT_EQ(3, published->rowsets_size());
        const auto& page = published->rowsets(2).del_files(0).row_mask().mask_page();
        EXPECT_EQ(4, page.version());
        EXPECT_EQ(4, page.crc32c_gen_version());
        EXPECT_EQ((std::vector<uint32_t>{2}), mask_ids_in_page(*published, page));
        const auto* mounted = find_sstable(
                *published, log->op_write().position_delete().candidate_sets(0).tombstone_sstables(0).file().name());
        ASSERT_NE(nullptr, mounted);
        EXPECT_EQ(page.ShortDebugString(), mounted->delvec().ShortDebugString());
        expect_index_after_position_delete(published);
    }
    // The position delete first. All its candidate rows are live, the row of key 5 among them. The load then writes
    // key 5 into segment 3, after the appended rowset 2. The tombstone of key 5 and its new record both have the
    // version of the batch. An index compaction keeps the later entry, the record.
    {
        const int64_t tablet_id = new_cloud_native_pk_tablet()->id();
        const int64_t pd_txn_id = next_id();
        pick(tablet_id, pd_txn_id);
        std::vector<int64_t> txn_ids{pd_txn_id, write_single_upsert_txn(tablet_id, 5, 500)};
        ASSIGN_OR_ABORT(auto published, TEST_batch_publish(_tablet_mgr.get(), tablet_id, 2, 4, txn_ids));
        EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 4));
        EXPECT_EQ((std::vector<uint32_t>{1, 3, 5, 7}), deleted_rowids(tablet_id, 4, 1));
        ASSERT_EQ(3, published->rowsets_size());
        EXPECT_EQ(0, published->rowsets(1).del_files(0).row_mask().num_masked_rows());
        EXPECT_FALSE(published->rowsets(1).del_files(0).row_mask().has_mask_page());
        expect_cold_index(published, {}, {{5, uint64_t{3} << 32}});
        ASSERT_NO_FATAL_FAILURE(compact_primary_index(tablet_id, 4));
        ASSIGN_OR_ABORT(auto compacted, _tablet_mgr->get_tablet_metadata(tablet_id, 5));
        EXPECT_EQ(rows_left_by_position_delete(), key_values(tablet_id, 5));
        expect_cold_index(compacted, {1, 3, 7}, {{5, uint64_t{3} << 32}});
    }
    // A compaction reads segments 1 and 2 at version 3. A position delete of keys 1 and 3 reads version 3 too. Version
    // 4 upserts key 3. One batch then publishes the position delete and, after it, the compaction. The candidate row
    // of key 3 is stale, so the mask page holds its mask id 1. The compaction must keep that page in the delete vector
    // file of the batch, version 6.
    {
        const int64_t tablet_id = new_cloud_native_pk_tablet()->id();
        ASSERT_OK(publish_single_version(tablet_id, 2, write_load(tablet_id, keys_chunk(key_range(0, 12)))).status());
        ASSERT_OK(publish_single_version(tablet_id, 3, write_load(tablet_id, keys_chunk(key_range(12, 12)))).status());
        const int64_t compaction_txn_id = start_compaction(tablet_id, 3);
        ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
        const int64_t pd_txn_id = next_id();
        ASSIGN_OR_ABORT(auto log,
                        write_position_delete(_tablet_mgr.get(), pd_txn_id, snapshot, {{1, {{1, 1}, {3, 3}}}}));
        ASSERT_OK(publish_single_version(tablet_id, 4, write_single_upsert_txn(tablet_id, 3, 300)).status());
        std::vector<int64_t> txn_ids{pd_txn_id, compaction_txn_id};
        ASSIGN_OR_ABORT(auto published, TEST_batch_publish(_tablet_mgr.get(), tablet_id, 4, 6, txn_ids));
        const auto* mounted = find_sstable(
                *published, log->op_write().position_delete().candidate_sets(0).tombstone_sstables(0).file().name());
        ASSERT_NE(nullptr, mounted);
        EXPECT_EQ(6, mounted->delvec().version());
        EXPECT_EQ((std::vector<uint32_t>{1}), mask_ids_in_page(*published, mounted->delvec()));
        auto expected = key_values(tablet_id, 4);
        expected.erase(1);
        EXPECT_EQ(expected, key_values(tablet_id, 6));
        expect_cold_index(published, {1}, {{3, uint64_t{3} << 32}});
    }
}

// A position delete whose candidate sets mount enough filesets starts an early compaction of them, as a load does, when
// no set has a mask page. When one has, it starts none: the compaction would read the page back from the delete vector
// file of this publish, which is written only when the publish finishes.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_early_sst_compaction) {
    ConfigResetGuard<int32_t> threshold_guard(&config::pk_index_early_sst_compaction_threshold, 2);
    const int64_t tablet_id = _tablet_metadata->id();
    // Segment s + 1 holds keys s, s + 4, s + 8, ..., key s + 4j at rowid j, so the sstables of candidate sets of
    // different segments overlap and each makes a fileset of its own.
    for (int32_t s = 0; s < 4; ++s) {
        std::vector<int32_t> keys;
        for (int32_t j = 0; j < 12; ++j) {
            keys.push_back(s + 4 * j);
        }
        ASSERT_OK(publish_single_version(tablet_id, s + 2, write_load(tablet_id, keys_chunk(keys))).status());
    }
    // Picks rows |first| and |first| + 1 of every segment on the tablet at |version|, a candidate set per segment, as
    // txn |txn_id|.
    auto pick_two_rows_per_segment = [&](int64_t version, int32_t first, int64_t txn_id) {
        ASSIGN_OR_ABORT(auto snapshot, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        std::vector<CandidateSet> sets;
        for (int32_t s = 0; s < 4; ++s) {
            CandidateRows rows{{s + 4 * first, first}, {s + 4 * (first + 1), first + 1}};
            sets.push_back({{s + 1, std::move(rows)}});
        }
        ASSIGN_OR_ABORT(auto log, write_position_delete_sets(_tablet_mgr.get(), txn_id, snapshot, sets));
        return log;
    };
    // How many of the sstables of |log| are still in the tablet at |version|; the others went into a compaction.
    auto mounted_count = [&](const TxnLogPtr& log, int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        int count = 0;
        for (const auto& set : log->op_write().position_delete().candidate_sets()) {
            for (const auto& sstable : set.tombstone_sstables()) {
                count += find_sstable(*metadata, sstable.file().name()) != nullptr;
            }
        }
        return count;
    };

    // Keys 0..7, all of them deleted by this publish.
    int64_t txn_id = next_id();
    auto first_log = pick_two_rows_per_segment(5, 0, txn_id);
    scoped_refptr<Trace> trace;
    publish_traced(tablet_id, 6, txn_id, &trace);
    EXPECT_GT(trace_counter(trace.get(), "early_sst_compact_times"), 0);
    EXPECT_LT(mounted_count(first_log, 6), 4);
    auto rows = key_values(tablet_id, 6);
    EXPECT_EQ(40, rows.size());
    ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, 6));
    const auto& appended = published->rowsets(published->rowsets_size() - 1);
    ASSERT_EQ(4, appended.del_files_size());
    for (const auto& del : appended.del_files()) {
        EXPECT_EQ(0, del.row_mask().num_masked_rows()) << del.name();
        EXPECT_FALSE(del.row_mask().has_mask_page()) << del.name();
    }
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    for (int32_t key = 0; key < 8; ++key) {
        EXPECT_FALSE(rows.contains(key)) << key;
        EXPECT_EQ(NullIndexValue, prepare_and_point_get(published, 6, key).get_value()) << key;
    }

    // Keys 8..15, key 8 upserted by version 7 after the read version: its candidate row is stale, and the mask page of
    // the candidate set of segment 1 holds its mask id.
    txn_id = next_id();
    auto second_log = pick_two_rows_per_segment(6, 2, txn_id);
    ASSERT_OK(publish_single_version(tablet_id, 7, write_single_upsert_txn(tablet_id, 8, 800)).status());
    scoped_refptr<Trace> second_trace;
    publish_traced(tablet_id, 8, txn_id, &second_trace);
    EXPECT_EQ(0, trace_counter(second_trace.get(), "early_sst_compact_times"));
    EXPECT_EQ(4, mounted_count(second_log, 8));
    rows = key_values(tablet_id, 8);
    EXPECT_EQ(33, rows.size());
    EXPECT_EQ(800, rows[8]);
    published = _tablet_mgr->get_tablet_metadata(tablet_id, 8).value();
    ASSERT_TRUE(_primary_key_mgr->try_remove_primary_index_cache(tablet_id));
    EXPECT_NE(NullIndexValue, prepare_and_point_get(published, 8, 8).get_value());
    for (int32_t key = 9; key < 16; ++key) {
        EXPECT_FALSE(rows.contains(key)) << key;
        EXPECT_EQ(NullIndexValue, prepare_and_point_get(published, 8, key).get_value()) << key;
    }
}

// With change data capture on, the changes from version 3 to 4 are the rows that the position delete deleted: rowids
// 1, 3 and 7 of segment 1. Rowid 5 is not among them, as the upsert of version 3 deleted it. The appended rowset adds
// no change.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_cdc) {
    _tablet_metadata->mutable_cdc_metadata()->set_enable_cdc(true);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();
    pick_then_upsert(tablet_id, txn_id);
    ASSIGN_OR_ABORT(auto published, publish_single_version(tablet_id, 4, txn_id));
    ASSERT_TRUE(published->cdc_metadata().enable_cdc());
    EXPECT_EQ(0, published->cdc_metadata().capture_status().status_code());

    ASSIGN_OR_ABORT(auto before, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    connector::ChangesReadPlanner planner(_tablet_mgr.get(), /*is_primary_keys=*/true, LakeIOOptions{});
    ASSIGN_OR_ABORT(auto plan, planner.plan_version_diff(before, published));
    EXPECT_TRUE(plan.insert_changes.empty());
    ASSERT_EQ(1, plan.delete_changes.size());
    const auto& deleted = plan.delete_changes[0];
    ASSERT_TRUE(deleted.from_before_meta);
    EXPECT_EQ(1, before->rowsets(deleted.rowset_pos).id());
    EXPECT_EQ(0, deleted.segment_pos);
    ASSERT_TRUE(deleted.rowids.has_value());
    std::vector<uint32_t> rowids(deleted.rowids->cardinality());
    deleted.rowids->toUint32Array(rowids.data());
    EXPECT_EQ((std::vector<uint32_t>{1, 3, 7}), rowids);
}

// Aborting the txn of a position delete deletes its log and every file it brought.
TEST_P(LakePrimaryKeyPublishTest, test_position_delete_abort) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();
    auto log = pick_then_upsert(tablet_id, txn_id);
    const auto paths =
            collect_files_in_position_delete(_tablet_mgr.get(), tablet_id, log->op_write().position_delete());
    // The candidate rowid file, the sstable and the del file of its one candidate set.
    ASSERT_EQ(3, paths.size());
    for (const auto& path : paths) {
        ASSERT_TRUE(fs::path_exist(path)) << path;
    }
    const auto txn_info = TEST_txn_info(txn_id, time(nullptr));
    abort_txn(_tablet_mgr.get(), tablet_id, std::span<const TxnInfoPB>(&txn_info, 1));
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    for (const auto& path : paths) {
        EXPECT_FALSE(fs::path_exist(path)) << path;
    }
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(tablet_id, txn_id)));
}

>>>>>>> b973aac9361... [UT][RB-588] Add a failpoint for lake primary key recovery (#73559)
INSTANTIATE_TEST_SUITE_P(LakePrimaryKeyPublishTest, LakePrimaryKeyPublishTest,
                         ::testing::Values(PrimaryKeyParam{true, PersistentIndexTypePB::CLOUD_NATIVE},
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

    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);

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

    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);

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

    _primary_key_mgr->unload_and_remove_primary_index(tablet_id);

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

// Under the remote I/O scheduler a non-split query scan whose segments are all opened in the cache builds its
// iterators inline. A primary-key iterator loads its delete vector and delta column groups when it is constructed,
// so a primary-key tablet does so only when that needs no read: no delta column group, every delete vector cached.
// Every path returns the same rows, including those an upsert or a delete has masked through the delete vectors.
TEST_P(LakePrimaryKeyPublishTest, test_cached_pk_rowsets_build_iterators_inline) {
    constexpr int32_t kRows = 64;
    const int64_t tablet_id = _tablet_metadata->id();
    auto write = [&](int32_t begin, int32_t end, int32_t multiplier, bool upsert, int64_t version) {
        auto keys = Int32Column::create();
        auto values = Int32Column::create();
        auto ops = Int8Column::create();
        for (int32_t k = begin; k < end; ++k) {
            keys->append(k);
            values->append(k * multiplier);
            ops->append(upsert ? TOpType::UPSERT : TOpType::DELETE);
        }
        auto chunk =
                std::make_shared<Chunk>(Columns{std::move(keys), std::move(values), std::move(ops)}, _slot_cid_map);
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
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(writer->finish_with_txnlog());
        writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version, txn_id).status());
    };
    // v2 writes [0, 64); v3 overwrites [32, 96) with new values; v4 deletes [0, 16).
    ASSERT_NO_FATAL_FAILURE(write(0, kRows, 3, true, 2));
    ASSERT_NO_FATAL_FAILURE(write(kRows / 2, kRows / 2 + kRows, 7, true, 3));
    ASSERT_NO_FATAL_FAILURE(write(0, kRows / 4, 3, false, 4));
    std::vector<std::pair<int32_t, int32_t>> expected;
    for (int32_t k = kRows / 4; k < kRows / 2 + kRows; ++k) {
        expected.emplace_back(k, k < kRows / 2 ? k * 3 : k * 7);
    }
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 4));
    ASSERT_GE(metadata->rowsets_size(), 2);
    ASSERT_GT(metadata->delvec_meta().delvecs_size(), 0);

    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, true);
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::atomic<int> rowset_tasks{0};
    sync->SetCallBack("TabletReader::get_segment_iterators::submit", [&](void*) { ++rowset_tasks; });
    // Returns the number of rowsets built inline; expects the others to have been submitted as tasks.
    auto read = [&](const TabletMetadataPtr& meta) -> int64_t {
        rowset_tasks = 0;
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), meta, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        std::vector<std::pair<int32_t, int32_t>> rows;
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                rows.emplace_back(chunk->get_column_by_index(0)->get(i).get_int32(),
                                  chunk->get_column_by_index(1)->get(i).get_int32());
            }
        }
        std::sort(rows.begin(), rows.end());
        EXPECT_EQ(expected, rows);
        const int64_t inline_rowsets = reader->stats().lake_prepared_tablet_inline_rowsets;
        EXPECT_EQ(meta->rowsets_size(), inline_rowsets + rowset_tasks.load());
        reader->close();
        return inline_rowsets;
    };
    const int rowsets = metadata->rowsets_size();
    // The same through CLASSIC splits, which read the segments their shared state opened: returns the rowsets the
    // splits built inline, expecting the other rowsets the splits read to have been submitted as tasks.
    auto read_classic = [&](const TabletMetadataPtr& meta) -> int64_t {
        rowset_tasks = 0;
        TInternalScanRange internal;
        internal.__set_tablet_id(meta->id());
        internal.__set_version(std::to_string(meta->version()));
        TScanRange scan;
        scan.__set_internal_scan_range(internal);
        TabletReaderParams params;
        params.splitted_scan_rows = 16;
        params.scan_dop = 4;
        params.plan_node_id = 1;
        params.scan_range = &scan;
        auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), meta, *_schema, /*need_split=*/true,
                                                      /*could_split_physically=*/true);
        CHECK_OK(planner->prepare());
        CHECK_OK(planner->open(params));
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        planner->get_split_tasks(&tasks);
        EXPECT_FALSE(tasks.empty());
        planner->close();
        std::vector<std::pair<int32_t, int32_t>> rows;
        int64_t inline_rowsets = 0;
        int64_t rowsets_read = 0;
        for (const auto& task : tasks) {
            const auto* ctx = down_cast<const pipeline::LakeSplitContext*>(task.get());
            EXPECT_NE(nullptr, ctx->classic_tablet_read_state);
            auto child_params = params;
            child_params.rowid_range_option = ctx->rowid_range;
            child_params.classic_tablet_read_state = ctx->classic_tablet_read_state;
            auto child = std::make_shared<TabletReader>(_tablet_mgr.get(), meta, *_schema);
            CHECK_OK(child->prepare());
            CHECK_OK(child->open(child_params));
            auto chunk = ChunkFactory::new_chunk(*_schema, 128);
            while (true) {
                chunk->reset();
                auto st = child->get_next(chunk.get());
                if (st.is_end_of_file()) break;
                CHECK_OK(st);
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    rows.emplace_back(chunk->get_column_by_index(0)->get(i).get_int32(),
                                      chunk->get_column_by_index(1)->get(i).get_int32());
                }
            }
            inline_rowsets += child->stats().lake_prepared_tablet_inline_rowsets;
            rowsets_read += child->stats().rowsets_read_count;
            child->close();
        }
        std::sort(rows.begin(), rows.end());
        EXPECT_EQ(expected, rows);
        EXPECT_GT(rowsets_read, 0);
        EXPECT_EQ(rowsets_read, inline_rowsets + rowset_tasks.load());
        // All or none: the splits share one state, which tells whether every rowset was cached.
        EXPECT_TRUE(inline_rowsets == 0 || inline_rowsets == rowsets_read) << inline_rowsets << "/" << rowsets_read;
        return inline_rowsets;
    };

    // CLASSIC splits: nothing cached, parallel; then segments and delete vectors cached, inline; a tablet with delta
    // column groups stays parallel.
    _tablet_mgr->prune_metacache();
    EXPECT_EQ(0, read_classic(metadata));
    EXPECT_GT(read_classic(metadata), 0);
    {
        auto with_dcg = std::make_shared<TabletMetadata>(*metadata);
        (*with_dcg->mutable_dcg_meta()->mutable_dcgs())[1U << 30] = DeltaColumnGroupVerPB();
        EXPECT_EQ(0, read_classic(with_dcg));
    }

    // Nothing cached: parallel.
    _tablet_mgr->prune_metacache();
    EXPECT_EQ(0, read(metadata));
    // Segments and delete vectors cached by the read above, no delta column group: inline.
    EXPECT_EQ(rowsets, read(metadata));

    // Segments cached but the delete vectors not: parallel.
    _tablet_mgr->prune_metacache();
    for (const auto& rowset : Rowset::get_rowsets(_tablet_mgr.get(), metadata)) {
        ASSERT_OK(rowset->segments(true).status());
    }
    EXPECT_EQ(0, read(metadata));
    EXPECT_EQ(rowsets, read(metadata));

    // One segment not cached: parallel.
    auto cached = Rowset::get_rowsets(_tablet_mgr.get(), metadata)[0]->lookup_opened_segment_at(0, {});
    ASSERT_NE(nullptr, cached);
    _tablet_mgr->metacache()->erase(MetacacheKey::segment(cached->file_info()));
    EXPECT_EQ(0, read(metadata));

    // A tablet with delta column groups stays parallel even when everything is cached. The entry names no segment
    // of this tablet, so the rows read are unchanged.
    EXPECT_EQ(rowsets, read(metadata));
    auto with_dcg = std::make_shared<TabletMetadata>(*metadata);
    (*with_dcg->mutable_dcg_meta()->mutable_dcgs())[1U << 30] = DeltaColumnGroupVerPB();
    EXPECT_EQ(0, read(with_dcg));
}

} // namespace starrocks::lake
