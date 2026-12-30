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

#include "storage/tablet_meta_manager.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <thread>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "common/config_storage_fwd.h"
#include "common/system/cpu_info.h"
#include "storage/del_vector.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_meta_manager.h"
#include "storage/tablet.h"
#include "storage/txn_manager.h"

namespace starrocks {

namespace sfs = std::filesystem;

class TabletMetaManagerTest : public ::testing::Test {
protected:
    void SetUp() override {
        sfs::path tmp = sfs::temp_directory_path();
        sfs::path dir = tmp / "tablet_meta_manager_test";
        sfs::remove_all(dir);
        CHECK(sfs::create_directory(dir));
        _data_dir = std::make_unique<DataDir>(dir.string());
        Status st = _data_dir->init();
        CHECK(st.ok()) << st.to_string();
    }

    void TearDown() override {
        _data_dir.reset();
        sfs::path tmp = sfs::temp_directory_path();
        sfs::path dir = tmp / "tablet_meta_manager_test";
        sfs::remove_all(dir);
    }

    std::unique_ptr<DataDir> _data_dir;
};

namespace {

TabletMetaPB geo_tablet_meta() {
    TabletMetaPB meta;
    meta.set_table_id(10);
    meta.set_tablet_id(20);
    meta.set_partition_id(30);
    meta.set_schema_hash(40);
    meta.set_shard_id(0);
    meta.set_tablet_state(PB_RUNNING);
    meta.mutable_tablet_uid()->set_hi(123);
    meta.mutable_tablet_uid()->set_lo(456);
    auto* schema = meta.mutable_schema();
    schema->set_id(50731);
    schema->set_schema_version(3);
    schema->set_keys_type(DUP_KEYS);
    schema->set_num_short_key_columns(1);
    schema->set_next_column_unique_id(3);
    auto* key = schema->add_column();
    key->set_unique_id(1);
    key->set_name("key");
    key->set_type("INT");
    key->set_is_key(true);
    auto* value = schema->add_column();
    value->set_unique_id(2);
    value->set_name("shape");
    value->set_type("GEOMETRY");
    *value->mutable_geo() =
            GeoTypeDescriptor{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857}.to_protobuf();
    return meta;
}

} // namespace

TEST_F(TabletMetaManagerTest, checkpoint_preserves_geo_in_historical_schema_versions) {
    const auto old_skip_schema = config::skip_schema_in_rowset_meta;
    const auto old_interval = config::tablet_meta_checkpoint_min_interval_secs;
    DeferOp restore_config([&] {
        config::skip_schema_in_rowset_meta = old_skip_schema;
        config::tablet_meta_checkpoint_min_interval_secs = old_interval;
    });
    config::skip_schema_in_rowset_meta = true;
    config::tablet_meta_checkpoint_min_interval_secs = 0;

    auto pb = geo_tablet_meta();
    const auto parent_descriptor = GeoTypeDescriptor::from_protobuf(pb.schema().column(1).geo());
    auto tablet_meta = TabletMeta::create();
    tablet_meta->init_from_pb(&pb);
    auto tablet = Tablet::create_tablet_from_meta(tablet_meta, _data_dir.get());
    TxnManager txn_manager(4, 4, 1);
    const GeoTypeDescriptor descriptors[] = {
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", std::nullopt},
            parent_descriptor,
    };
    const int64_t schema_ids[] = {50729, 50730, pb.schema().id()};
    for (int i = 0; i < std::size(descriptors); ++i) {
        SCOPED_TRACE(i);
        RowsetId rowset_id;
        rowset_id.init(2, 20 + i, 0, 0);
        RowsetMetaPB rowset_pb;
        rowset_pb.set_deprecated_rowset_id(0);
        rowset_pb.set_rowset_id(rowset_id.to_string());
        rowset_pb.set_tablet_id(tablet->tablet_id());
        rowset_pb.set_rowset_state(COMMITTED);
        rowset_pb.set_start_version(i + 1);
        rowset_pb.set_end_version(i + 1);
        *rowset_pb.mutable_tablet_schema() = pb.schema();
        rowset_pb.mutable_tablet_schema()->set_id(schema_ids[i]);
        rowset_pb.mutable_tablet_schema()->set_schema_version(i + 1);
        *rowset_pb.mutable_tablet_schema()->mutable_column(1)->mutable_geo() = descriptors[i].to_protobuf();
        auto rowset_meta = std::make_shared<RowsetMeta>(rowset_pb);
        auto rowset = Rowset::create(rowset_meta->tablet_schema(), "", rowset_meta, _data_dir->get_meta());
        ASSERT_OK(txn_manager.commit_txn(tablet, tablet->partition_id(), 100 + i, PUniqueId{}, rowset, false, false));

        std::string bytes;
        ASSERT_OK(RowsetMetaManager::get_rowset_meta_value(_data_dir->get_meta(), tablet->tablet_uid(), rowset_id,
                                                           &bytes));
        RowsetMetaPB committed;
        ASSERT_TRUE(committed.ParseFromString(bytes));
        const bool embeds_schema = schema_ids[i] != pb.schema().id();
        ASSERT_EQ(embeds_schema, committed.has_tablet_schema());
        if (embeds_schema) {
            EXPECT_EQ(schema_ids[i], committed.tablet_schema().id());
            EXPECT_EQ(i + 1, committed.tablet_schema().schema_version());
            ASSERT_TRUE(committed.tablet_schema().column(1).has_geo());
            EXPECT_EQ(descriptors[i], GeoTypeDescriptor::from_protobuf(committed.tablet_schema().column(1).geo()));
        }

        rowset_meta->set_rowset_state(VISIBLE);
        ASSERT_OK(tablet->add_rowset(rowset, false));
        tablet_meta->add_inc_rs_meta(rowset_meta);
    }

    tablet->do_tablet_meta_checkpoint();
    TabletMetaPB checkpoint;
    ASSERT_OK(TabletMetaManager::walk(_data_dir->get_meta(), [&](long id, long, std::string_view bytes) {
        if (id == tablet->tablet_id()) {
            EXPECT_TRUE(checkpoint.ParseFromArray(bytes.data(), bytes.size()));
            return false;
        }
        return true;
    }));
    ASSERT_EQ(std::size(descriptors), checkpoint.rs_metas_size());
    ASSERT_EQ(std::size(descriptors), checkpoint.inc_rs_metas_size());
    TabletMeta reloaded;
    ASSERT_OK(
            TabletMetaManager::get_tablet_meta(_data_dir.get(), tablet->tablet_id(), tablet->schema_hash(), &reloaded));
    ASSERT_NE(nullptr, reloaded.tablet_schema().column(1).geo_descriptor());
    EXPECT_EQ(parent_descriptor, *reloaded.tablet_schema().column(1).geo_descriptor());
    for (int i = 0; i < std::size(descriptors); ++i) {
        SCOPED_TRACE(i);
        const bool embeds_schema = schema_ids[i] != pb.schema().id();
        EXPECT_EQ(embeds_schema, checkpoint.rs_metas(i).has_tablet_schema());
        EXPECT_EQ(embeds_schema, checkpoint.inc_rs_metas(i).has_tablet_schema());
        for (const auto* rowsets : {&reloaded.all_rs_metas(), &reloaded.all_inc_rs_metas()}) {
            ASSERT_EQ(std::size(descriptors), rowsets->size());
            const auto& schema = *(*rowsets)[i]->tablet_schema();
            EXPECT_EQ(schema_ids[i], schema.id());
            EXPECT_EQ(i + 1, schema.schema_version());
            const auto* geo = schema.column(1).geo_descriptor();
            ASSERT_NE(nullptr, geo);
            EXPECT_EQ(descriptors[i], *geo);
        }
    }
}

TEST_F(TabletMetaManagerTest, geo_metadata_round_trips_through_file_memory_and_bytes) {
    auto pb = geo_tablet_meta();
    pb.mutable_schema()->set_next_column_unique_id(4);
    auto tablet_meta = TabletMeta::create();
    auto schema = TabletSchema::create(pb.schema());
    const GeoTypeDescriptor geography{GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84",
                                      std::nullopt};
    TabletColumn column(STORAGE_AGGREGATE_NONE, TYPE_GEOGRAPHY, true, 3, 0);
    column.set_name("location");
    column.set_geo_descriptor(geography);
    schema->append_column(std::move(column));
    tablet_meta->set_tablet_schema(schema);
    auto path = _data_dir->path() + "/test.hdr";
    ASSERT_OK(tablet_meta->save(path));
    std::ifstream file(path, std::ios::binary);
    ASSERT_TRUE(file);
    std::string framed(std::istreambuf_iterator<char>{file}, {});
    std::string raw;
    ASSERT_OK(tablet_meta->serialize(&raw));
    TabletMeta from_file, from_memory, from_bytes;
    ASSERT_OK(from_file.create_from_file(path));
    ASSERT_OK(from_memory.create_from_memory(framed));
    ASSERT_OK(from_bytes.deserialize(raw));
    TabletMeta repeated;
    ASSERT_OK(repeated.create_from_file(path));
    EXPECT_EQ(from_file.tablet_schema_ptr().get(), repeated.tablet_schema_ptr().get());
    for (const auto* loaded : {&from_file, &from_memory, &from_bytes}) {
        const auto& schema = loaded->tablet_schema();
        ASSERT_EQ(3, schema.num_columns());
        EXPECT_EQ(4, schema.next_column_unique_id());
        EXPECT_EQ(TYPE_INT, schema.column(0).type());
        EXPECT_EQ(nullptr, schema.column(0).geo_descriptor());
        EXPECT_EQ(1, schema.column(0).unique_id());
        EXPECT_FALSE(schema.column(0).is_nullable());
        EXPECT_EQ(2, schema.column(1).unique_id());
        EXPECT_FALSE(schema.column(1).is_nullable());
        EXPECT_EQ(3, schema.column(2).unique_id());
        EXPECT_TRUE(schema.column(2).is_nullable());
        ASSERT_EQ(TYPE_GEOGRAPHY, schema.column(2).type());
        ASSERT_EQ(TYPE_GEOMETRY, schema.column(1).type());
        ASSERT_NE(nullptr, schema.column(2).geo_descriptor());
        ASSERT_NE(nullptr, schema.column(1).geo_descriptor());
        EXPECT_EQ(geography, *schema.column(2).geo_descriptor());
        EXPECT_EQ(GeoTypeDescriptor::from_protobuf(pb.schema().column(1).geo()), *schema.column(1).geo_descriptor());
    }
}

TEST_F(TabletMetaManagerTest, geo_header_reopen_preserves_distinct_crs_with_same_srid) {
    auto meta_pb = geo_tablet_meta();
    meta_pb.mutable_schema()->set_id(50732);
    meta_pb.mutable_schema()->mutable_column(1)->set_is_nullable(true);
    const auto resident_path = _data_dir->path() + "/resident.hdr";
    ASSERT_OK(TabletMeta::save(resident_path, meta_pb));
    TabletMeta resident;
    ASSERT_OK(resident.create_from_file(resident_path));

    const GeoTypeDescriptor incoming_desc{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857};
    *meta_pb.mutable_schema()->mutable_column(1)->mutable_geo() = incoming_desc.to_protobuf();
    TabletMeta incoming;
    incoming.init_from_pb(&meta_pb, false);
    const auto incoming_path = _data_dir->path() + "/incoming.hdr";
    ASSERT_OK(incoming.save(incoming_path));

    std::ifstream file(incoming_path, std::ios::binary);
    ASSERT_TRUE(file);
    std::string framed(std::istreambuf_iterator<char>{file}, {});
    TabletMeta from_memory;
    ASSERT_OK(from_memory.create_from_memory(framed));
    ASSERT_NE(nullptr, from_memory.tablet_schema().column(1).geo_descriptor());
    EXPECT_EQ(incoming_desc, *from_memory.tablet_schema().column(1).geo_descriptor());

    TabletMeta reopened;
    ASSERT_OK(reopened.create_from_file(incoming_path));
    EXPECT_NE(resident.tablet_schema_ptr().get(), reopened.tablet_schema_ptr().get());
    const auto* descriptor = reopened.tablet_schema().column(1).geo_descriptor();
    ASSERT_NE(nullptr, descriptor);
    EXPECT_EQ(incoming_desc.crs, descriptor->crs) << "descriptor after header reopen";
    EXPECT_EQ(incoming_desc, *descriptor);
    const GeoTypeDescriptor resident_desc{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857};
    ASSERT_NE(nullptr, resident.tablet_schema().column(1).geo_descriptor());
    EXPECT_EQ(resident_desc, *resident.tablet_schema().column(1).geo_descriptor());

    const auto resaved_path = _data_dir->path() + "/resaved.hdr";
    ASSERT_OK(reopened.save(resaved_path));
    std::ifstream resaved_file(resaved_path, std::ios::binary);
    ASSERT_TRUE(resaved_file);
    std::string resaved_bytes(std::istreambuf_iterator<char>{resaved_file}, {});
    TabletMeta resaved;
    ASSERT_OK(resaved.create_from_memory(resaved_bytes));
    const auto* resaved_desc = resaved.tablet_schema().column(1).geo_descriptor();
    ASSERT_NE(nullptr, resaved_desc);
    EXPECT_EQ(incoming_desc.crs, resaved_desc->crs) << "descriptor in independently read resaved header";
    EXPECT_EQ(incoming_desc, *resaved_desc);

    std::ifstream original_file(incoming_path, std::ios::binary);
    ASSERT_TRUE(original_file);
    std::string original_bytes(std::istreambuf_iterator<char>{original_file}, {});
    EXPECT_EQ(framed, original_bytes) << "original header bytes after reopen and resave";
}

TEST_F(TabletMetaManagerTest, reads_legacy_non_geo_schema_without_geo_field) {
    // Serialized by the pre-GEO tablet metadata writer on f2a01dd621.
    std::ifstream file("./be/test/storage/test_data/geo_metadata/non-geo-nested.schema.pb", std::ios::binary);
    ASSERT_TRUE(file);
    TabletSchemaPB legacy;
    ASSERT_TRUE(legacy.ParseFromIstream(&file));
    TabletMetaPB raw = geo_tablet_meta();
    *raw.mutable_schema() = legacy;
    TabletMeta meta;
    ASSERT_OK(meta.deserialize(raw.SerializeAsString()));
    ASSERT_EQ(legacy.column_size(), meta.tablet_schema().num_columns());
    TabletSchemaPB rewritten;
    meta.tablet_schema().to_schema_pb(&rewritten);
    for (int i = 0; i < legacy.column_size(); ++i) {
        EXPECT_EQ(legacy.column(i).type(), rewritten.column(i).type());
        EXPECT_EQ(legacy.column(i).unique_id(), rewritten.column(i).unique_id());
        EXPECT_EQ(legacy.column(i).default_value(), rewritten.column(i).default_value());
        EXPECT_EQ(legacy.column(i).children_columns_size(), rewritten.column(i).children_columns_size());
        EXPECT_FALSE(rewritten.column(i).has_geo());
        EXPECT_EQ(nullptr, meta.tablet_schema().column(i).geo_descriptor());
    }
}

// NOLINTNEXTLINE
TEST_F(TabletMetaManagerTest, test_save_load_tablet_meta) {
    TabletMetaPB meta_pb;
    meta_pb.set_table_id(1);
    meta_pb.set_tablet_id(2);
    meta_pb.set_schema_hash(3);
    meta_pb.set_shard_id(4);
    meta_pb.set_creation_time(65432);
    meta_pb.mutable_tablet_uid()->set_lo(10);
    meta_pb.mutable_tablet_uid()->set_hi(20);
    meta_pb.set_tablet_type(TabletTypePB::TABLET_TYPE_DISK);
    meta_pb.set_tablet_state(PB_RUNNING);
    meta_pb.mutable_schema()->set_keys_type(DUP_KEYS);
    auto c0 = meta_pb.mutable_schema()->add_column();
    c0->set_name("c0");
    c0->set_is_key(true);
    c0->set_type("INT");
    c0->set_index_length(4);

    auto meta = std::make_shared<TabletMeta>();
    meta->init_from_pb(&meta_pb);
    // generate necessary field
    TabletMetaPB new_meta_pb;
    meta->to_meta_pb(&new_meta_pb);

    ASSERT_TRUE(TabletMetaManager::save(_data_dir.get(), new_meta_pb).ok());
    auto load_meta = std::make_shared<TabletMeta>();
    ASSERT_TRUE(
            TabletMetaManager::get_tablet_meta(_data_dir.get(), meta->tablet_id(), meta->schema_hash(), load_meta.get())
                    .ok());
    ASSERT_EQ(1, load_meta->table_id());
    ASSERT_EQ(2, load_meta->tablet_id());
    ASSERT_EQ(3, load_meta->schema_hash());
    ASSERT_EQ(4, load_meta->shard_id());
    ASSERT_EQ(65432, load_meta->creation_time());
    ASSERT_EQ(10, load_meta->tablet_uid().lo);
    ASSERT_EQ(20, load_meta->tablet_uid().hi);
    ASSERT_EQ(TabletTypePB::TABLET_TYPE_DISK, load_meta->tablet_type());
    ASSERT_EQ(DUP_KEYS, load_meta->tablet_schema().keys_type());
    ASSERT_EQ("c0", load_meta->tablet_schema().column(0).name());
    ASSERT_EQ(true, load_meta->tablet_schema().column(0).is_key());
    ASSERT_EQ(TYPE_INT, load_meta->tablet_schema().column(0).type());

    load_meta.reset(new TabletMeta());
    auto visit_func = [&](long tablet_id, long schema_hash, std::string_view meta) -> bool {
        CHECK(load_meta->deserialize(meta).ok());
        return true;
    };
    ASSERT_TRUE(TabletMetaManager::walk(_data_dir->get_meta(), visit_func).ok());
    ASSERT_EQ(1, load_meta->table_id());
    ASSERT_EQ(2, load_meta->tablet_id());
    ASSERT_EQ(3, load_meta->schema_hash());
    ASSERT_EQ(4, load_meta->shard_id());
    ASSERT_EQ(65432, load_meta->creation_time());
    ASSERT_EQ(10, load_meta->tablet_uid().lo);
    ASSERT_EQ(20, load_meta->tablet_uid().hi);
    ASSERT_EQ(TabletTypePB::TABLET_TYPE_DISK, load_meta->tablet_type());
    ASSERT_EQ(DUP_KEYS, load_meta->tablet_schema().keys_type());
    ASSERT_EQ("c0", load_meta->tablet_schema().column(0).name());
    ASSERT_EQ(true, load_meta->tablet_schema().column(0).is_key());
    ASSERT_EQ(TYPE_INT, load_meta->tablet_schema().column(0).type());
}

// NOLINTNEXTLINE
TEST_F(TabletMetaManagerTest, delete_vector_operations) {
    const TTabletId kTabletId = 10086;
    const uint32_t kSegmentId = 10;
    auto meta = _data_dir->get_meta();

    struct TestGetDelVecCase {
        uint32_t segment_id;
        int64_t version;
        bool success;
        int64_t latest_version;
        int64_t return_version;
        int64_t cardinality;
    };

    struct TestListDelVecCase {
        int64_t version;
        bool success;
        std::vector<std::pair<uint32_t, int64_t>> result;
    };

    auto test_get_del_vec = [&](const TestGetDelVecCase& test) {
        DelVector tmp;
        int64_t latest_version;
        auto st = TabletMetaManager::get_del_vector(meta, kTabletId, test.segment_id, test.version, &tmp,
                                                    &latest_version);
        if (test.success) {
            ASSERT_TRUE(st.ok()) << st.to_string();
            EXPECT_EQ(test.latest_version, latest_version);
            EXPECT_EQ(test.return_version, tmp.version());
            EXPECT_EQ(test.cardinality, tmp.cardinality());
        } else {
            ASSERT_FALSE(st.ok());
        }
    };

    auto test_list_del_vec = [&](const TestListDelVecCase& test) {
        auto res = TabletMetaManager::list_del_vector(meta, kTabletId, test.version);
        if (test.success) {
            ASSERT_TRUE(res.ok()) << res.status().to_string();
            ASSERT_EQ(test.result, res.value());
        } else {
            ASSERT_FALSE(res.ok());
        }
    };

    auto set_del_vector = [&](TTabletId tablet_id, uint32_t segment_id, const DelVector& delvec) {
        std::cout << "set delete vector. tablet_id=" << tablet_id << " segment_id=" << segment_id
                  << " delete vector version=" << delvec.version() << std::endl;
        auto st = TabletMetaManager::set_del_vector(meta, tablet_id, segment_id, delvec);
        ASSERT_TRUE(st.ok()) << st.to_string();
    };

    auto delete_del_vector_range = [&](TTabletId tablet_id, uint32_t segment_id, int64_t begin, int64_t end) {
        std::cout << "delete delete-vector range. tablet_id=" << tablet_id << " segment_id=" << segment_id
                  << " begin=" << begin << " end=" << end << std::endl;
        return TabletMetaManager::delete_del_vector_range(meta, tablet_id, segment_id, begin, end);
    };

    // no delete vector.
    {
        test_get_del_vec({kSegmentId, 0, false, 0, 0, 0});
        test_get_del_vec({kSegmentId, 1, false, 0, 0, 0});
        test_list_del_vec({0, true, {}});
        test_list_del_vec({1, true, {}});
    }
    // Delete Vectors:
    // +--------+------------+---------+---------+
    // | tablet | segment_id | version | content |
    // +--------+------------+---------+---------+
    // |  10086 |    10      | 1       |  { }    |
    // +--------+------------+---------+---------+
    DelVectorPtr delvec_v0 = std::make_shared<DelVector>();
    delvec_v0->init(1, nullptr, 0);
    set_del_vector(kTabletId, kSegmentId, *delvec_v0);
    {
        test_get_del_vec({kSegmentId, 1, true, 1, 1, 0});
        test_get_del_vec({kSegmentId, 2, true, 1, 1, 0});
        test_list_del_vec({1, true, {}});
        test_list_del_vec({2, true, {{kSegmentId, 1}}});
    }
    // Delete Vectors:
    // +--------+------------+---------+-----------------+
    // | tablet | segment_id | version | content         |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 1       |  { }            |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 2       |  {1,2,3}        |
    // +--------+------------+---------+-----------------+
    DelVectorPtr delvec_v1;
    delvec_v0->add_dels_as_new_version({1, 2, 3}, 2, &delvec_v1);
    set_del_vector(kTabletId, kSegmentId, *delvec_v1);
    {
        test_get_del_vec({kSegmentId, 1, true, 2, 1, 0});
        test_get_del_vec({kSegmentId, 2, true, 2, 2, 3});
        test_get_del_vec({kSegmentId, 3, true, 2, 2, 3});
        test_list_del_vec({1, true, {}});
        test_list_del_vec({2, true, {{kSegmentId, 1}}});
        test_list_del_vec({3, true, {{kSegmentId, 2}}});
    }
    // Delete Vectors:
    // +--------+------------+---------+-----------------+
    // | tablet | segment_id | version | content         |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 1       |  { }            |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 2       |  {1,2,3}        |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 3       |  {1,2,3,7,8,9}  |
    // +--------+------------+---------+-----------------+
    DelVectorPtr delvec_v2;
    delvec_v1->add_dels_as_new_version({7, 8, 9}, 3, &delvec_v2);
    set_del_vector(kTabletId, kSegmentId, *delvec_v2);
    {
        test_get_del_vec({kSegmentId, 1, true, 3, 1, 0});
        test_get_del_vec({kSegmentId, 2, true, 3, 2, 3});
        test_get_del_vec({kSegmentId, 3, true, 3, 3, 6});
        test_list_del_vec({1, true, {}});
        test_list_del_vec({2, true, {{kSegmentId, 1}}});
        test_list_del_vec({3, true, {{kSegmentId, 2}}});
        test_list_del_vec({4, true, {{kSegmentId, 3}}});
    }
    // Delete Vectors:
    // +--------+------------+---------+-----------------+
    // | tablet | segment_id | version | content         |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 1       |  { }            |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 2       |  {1,2,3}        |
    // +--------+------------+---------+-----------------+
    // |  10086 |    10      | 3       |  {1,2,3,7,8,9}  |
    // +--------+------------+---------+-----------------+
    // |  10086 |    11      | 2       |  {1,2,3}        |
    // +--------+------------+---------+-----------------+
    // |  10086 |    12      | 3       |  {1,2,3,7,8,9}  |
    // +--------+------------+---------+-----------------+
    set_del_vector(kTabletId, kSegmentId + 1, *delvec_v1);
    set_del_vector(kTabletId, kSegmentId + 2, *delvec_v2);
    {
        test_get_del_vec({kSegmentId, 1, true, 3, 1, 0});
        test_get_del_vec({kSegmentId, 2, true, 3, 2, 3});
        test_get_del_vec({kSegmentId, 3, true, 3, 3, 6});
        test_get_del_vec({kSegmentId, 4, true, 3, 3, 6});
        test_get_del_vec({kSegmentId + 1, 4, true, 2, 2, 3});
        test_get_del_vec({kSegmentId + 2, 4, true, 3, 3, 6});

        test_list_del_vec({1, true, {}});
        test_list_del_vec({2, true, {{kSegmentId, 1}}});
        test_list_del_vec({3, true, {{kSegmentId, 2}, {kSegmentId + 1, 2}}});
        test_list_del_vec({4, true, {{kSegmentId, 3}, {kSegmentId + 1, 2}, {kSegmentId + 2, 3}}});
    }

    auto st = delete_del_vector_range(kTabletId, kSegmentId, 2, 1);
    ASSERT_FALSE(st.ok());
    st = delete_del_vector_range(kTabletId, kSegmentId, 1, 1);
    ASSERT_TRUE(st.ok()) << st.to_string();
    {
        test_get_del_vec({kSegmentId, 1, true, 3, 1, 0});
        test_get_del_vec({kSegmentId, 2, true, 3, 2, 3});
        test_get_del_vec({kSegmentId, 3, true, 3, 3, 6});
        test_get_del_vec({kSegmentId, 4, true, 3, 3, 6});
        test_get_del_vec({kSegmentId + 1, 4, true, 2, 2, 3});
        test_get_del_vec({kSegmentId + 2, 4, true, 3, 3, 6});

        test_list_del_vec({1, true, {}});
        test_list_del_vec({2, true, {{kSegmentId, 1}}});
        test_list_del_vec({3, true, {{kSegmentId, 2}, {kSegmentId + 1, 2}}});
        test_list_del_vec({4, true, {{kSegmentId, 3}, {kSegmentId + 1, 2}, {kSegmentId + 2, 3}}});
    }
    st = delete_del_vector_range(kTabletId, kSegmentId, 1, 2);
    ASSERT_TRUE(st.ok()) << st.to_string();
    {
        test_get_del_vec({kSegmentId, 1, false, 0, 0, 0});
        test_get_del_vec({kSegmentId, 2, true, 3, 2, 3});
        test_get_del_vec({kSegmentId, 3, true, 3, 3, 6});
        test_get_del_vec({kSegmentId, 4, true, 3, 3, 6});
        test_get_del_vec({kSegmentId + 1, 4, true, 2, 2, 3});
        test_get_del_vec({kSegmentId + 2, 4, true, 3, 3, 6});

        test_list_del_vec({1, true, {}});
        test_list_del_vec({2, true, {}});
        test_list_del_vec({3, true, {{kSegmentId, 2}, {kSegmentId + 1, 2}}});
        test_list_del_vec({4, true, {{kSegmentId, 3}, {kSegmentId + 1, 2}, {kSegmentId + 2, 3}}});
    }
    st = delete_del_vector_range(kTabletId, kSegmentId, 1, 11);
    ASSERT_TRUE(st.ok()) << st.to_string();
    {
        test_get_del_vec({kSegmentId, 1, false, 0, 0, 0});
        test_get_del_vec({kSegmentId, 2, false, 0, 0, 0});
        test_get_del_vec({kSegmentId, 3, false, 0, 0, 0});
        test_get_del_vec({kSegmentId, 4, false, 0, 0, 0});
        test_get_del_vec({kSegmentId + 1, 4, true, 2, 2, 3});
        test_get_del_vec({kSegmentId + 2, 4, true, 3, 3, 6});

        test_list_del_vec({1, true, {}});
        test_list_del_vec({2, true, {}});
        test_list_del_vec({3, true, {{kSegmentId + 1, 2}}});
        test_list_del_vec({4, true, {{kSegmentId + 1, 2}, {kSegmentId + 2, 3}}});
    }
}

class TabletMetaManagerPerformanceTest : public ::testing::Test {
protected:
    static constexpr int64_t kMinTabletId = 0;
    static constexpr int64_t kMaxTabletId = 100;
    static constexpr int64_t kMaxRowset = 1000;

    static void SetUpTestCase() {
        sfs::path cwd = sfs::current_path();
        sfs::path dir = cwd / "tablet_meta_manager_performance_test";
        CHECK(sfs::create_directory(dir));
        _s_data_dir = std::make_unique<DataDir>(dir.string());
        Status st = _s_data_dir->init();
        CHECK(st.ok()) << st.to_string();

        std::atomic<TTabletId> next_tablet_id{kMinTabletId};

        auto rowset_commit_thread = [&]() {
            TTabletId tablet_id;
            while ((tablet_id = next_tablet_id.fetch_add(1)) < kMaxTabletId) {
                LOG(INFO) << "Committing rowset for tablet " << tablet_id;
                auto t0 = std::chrono::steady_clock::now();
                for (int i = 0; i < kMaxRowset; i++) {
                    RowsetMetaPB rowset_meta_pb;
                    rowset_meta_pb.set_creation_time(time(nullptr));
                    rowset_meta_pb.set_start_version(i);
                    rowset_meta_pb.set_end_version(i);
                    rowset_meta_pb.set_num_rows(10000);
                    rowset_meta_pb.set_num_segments(1);
                    rowset_meta_pb.set_data_disk_size(1024 * 1024);
                    rowset_meta_pb.set_empty(false);
                    rowset_meta_pb.set_deprecated_rowset_id(0);
                    rowset_meta_pb.set_rowset_seg_id(i);
                    RowsetId id;
                    id.init(2, i, 0, 0);
                    rowset_meta_pb.set_rowset_id(id.to_string());

                    EditVersionMetaPB edit;
                    auto v = edit.mutable_version();
                    v->set_major_number(i + 1);
                    v->set_minor_number(0);
                    edit.set_creation_time(time(nullptr));
                    edit.add_rowsets_add(rowset_meta_pb.rowset_seg_id());
                    edit.add_deltas(rowset_meta_pb.rowset_seg_id());
                    edit.set_rowsetid_add(1);
                    auto logid = i;
                    auto st = TabletMetaManager::rowset_commit(_s_data_dir.get(), tablet_id, logid, &edit,
                                                               rowset_meta_pb, string());
                    CHECK(st.ok());
                }
                auto t1 = std::chrono::steady_clock::now();
                auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();
                LOG(INFO) << "Committed " << kMaxRowset << " rowsets of tablet " << tablet_id << " in " << cost << "ms";
            }
        };

        auto t0 = std::chrono::steady_clock::now();
        std::vector<std::thread> threads(CpuInfo::num_cores());
        for (int i = 0; i < CpuInfo::num_cores(); i++) {
            threads[i] = std::thread(rowset_commit_thread);
        }
        for (auto& t : threads) {
            t.join();
        }
        auto t1 = std::chrono::steady_clock::now();
        auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
        LOG(INFO) << "Finish set up test case. cost=" << cost.count() << "ms";
    }

    static void TearDownTestCase() {
        LOG(INFO) << "Tear down test case";
        _s_data_dir.reset();
        sfs::path cwd = sfs::current_path();
        sfs::path dir = cwd / "tablet_meta_manager_performance_test";
        sfs::remove_all(dir);
    }

    inline static std::unique_ptr<DataDir> _s_data_dir;
};

TEST_F(TabletMetaManagerTest, delta_column_group_operations) {
    // insert 20 delta_column_group with 20 version
    auto meta = _data_dir->get_meta();
    const int64_t tablet_id = 1001;
    for (int segid = 1; segid <= 20; segid++) {
        DeltaColumnGroupList dcgs;
        for (int v = 1; v <= 20; v++) {
            auto dcg = std::make_shared<DeltaColumnGroup>();
            dcg->init(v, {{1, 10, 100}}, {"1110.cols"});
            dcgs.push_back(std::move(dcg));
        }
        WriteBatch wb;
        CHECK(TabletMetaManager::put_delta_column_group(_data_dir.get(), &wb, tablet_id, segid, dcgs).ok());
        CHECK(meta->write_batch(&wb).ok());
    }
    // get delta column group
    for (int i = 1; i <= 10; i++) {
        DeltaColumnGroupList dcgs;
        int segid = (rand() % 20) + 1;
        CHECK(TabletMetaManager::get_delta_column_group(meta, tablet_id, segid, i, &dcgs).ok());
        ASSERT_EQ(dcgs.size(), i);
        ASSERT_EQ(dcgs[0]->column_files("111").front(), "111/1110.cols");
        ASSERT_EQ(dcgs[0]->column_file_by_idx("111", 0).value(), "111/1110.cols");
        ASSERT_EQ(dcgs[0]->get_column_idx(10).first, 0);
        ASSERT_EQ(dcgs[0]->get_column_idx(10).second, 1);
        ASSERT_EQ(dcgs[0]->get_column_idx(11).first, -1);
        ASSERT_EQ(dcgs[0]->get_column_idx(11).second, -1);
        ASSERT_EQ(dcgs[0]->version(), i);
    }
    // scan delta column group
    for (int i = 1; i <= 5; i++) {
        DeltaColumnGroupList dcgs;
        int len = (rand() % 5) + 1;
        int segid = (rand() % 20) + 1;
        CHECK(TabletMetaManager::scan_delta_column_group(meta, tablet_id, segid, i, i + len, &dcgs).ok());
        ASSERT_EQ(dcgs.size(), len);
        ASSERT_EQ(dcgs[0]->column_file_by_idx("111", 0).value(), "111/1110.cols");
        ASSERT_EQ(dcgs[0]->get_column_idx(10).first, 0);
        ASSERT_EQ(dcgs[0]->get_column_idx(10).second, 1);
        ASSERT_EQ(dcgs[0]->get_column_idx(11).first, -1);
        ASSERT_EQ(dcgs[0]->get_column_idx(11).second, -1);
        ASSERT_EQ(dcgs[0]->version(), i + len);
    }
    // delete delta column group
    for (int segid = 1; segid < 10; segid++) {
        CHECK(TabletMetaManager::delete_delta_column_group(meta, tablet_id, 1, 20).ok());
    }
    // check empty
    for (int segid = 1; segid <= 20; segid++) {
        DeltaColumnGroupList dcgs;
        CHECK(TabletMetaManager::scan_delta_column_group(meta, tablet_id, segid, 1, 20, &dcgs).ok());
        ASSERT_EQ(dcgs.size(), 0);
    }
}

/*
// NOLINTNEXTLINE
TEST_F(TabletMetaManagerPerformanceTest, rowset_iterate) {
    auto t0 = std::chrono::steady_clock::now();
    auto rowset_cnt = 0;
    for (TTabletId tablet_id = kMinTabletId; tablet_id < kMaxTabletId; tablet_id++) {
        auto st = TabletMetaManager::rowset_iterate(_s_data_dir.get(), tablet_id,
                                                    [&](auto rowset_meta) {
                                                        rowset_cnt++;
                                                        return true;
                                                    });
        CHECK(st.ok()) << st.to_string();
    }
    auto t1 = std::chrono::steady_clock::now();
    auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();
    LOG(INFO) << "Loaded " << rowset_cnt << " rowsets in " << cost << "ms";
}
*/

class DeleteVectorPerformanceTest : public ::testing::Test {
protected:
    static constexpr const char* const kCaseName = "delete_vector_performance_test";
    static constexpr TTabletId kTabletId = 12345;
    static constexpr int64_t kMaxSegmentId = 1000;
    static constexpr int64_t kDeleteVectorsPerSegment = 10;
    static constexpr int64_t kDeleteVectorSize = 10000;

    static void SetUpTestCase() {
        sfs::path tmp = sfs::temp_directory_path();
        sfs::path dir = tmp / kCaseName;
        CHECK(sfs::create_directory(dir));
        _s_data_dir = std::make_unique<DataDir>(dir.string());
        Status st = _s_data_dir->init();
        CHECK(st.ok()) << st.to_string();

        std::vector<uint32_t> dels;
        dels.resize(kDeleteVectorSize);
        for (int i = 0; i < kDeleteVectorSize; i++) {
            dels[i] = i;
        }
        DelVector empty_delvec;

        auto t0 = std::chrono::steady_clock::now();
        for (int i = 0; i < kMaxSegmentId; i++) {
            for (int j = 0; j < kDeleteVectorsPerSegment; j++) {
                DelVectorPtr delvec;
                empty_delvec.add_dels_as_new_version(dels, j + 1, &delvec);
                st = TabletMetaManager::set_del_vector(_s_data_dir->get_meta(), kTabletId, i, *delvec);
                CHECK(st.ok()) << st.to_string();
            }
        }
        auto t1 = std::chrono::steady_clock::now();
        auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
        LOG(INFO) << "Finish set up test case. cost=" << cost.count() << "ms";
    }

    static void TearDownTestCase() {
        LOG(INFO) << "Tear down test case";
        _s_data_dir.reset();
        sfs::path tmp = sfs::temp_directory_path();
        sfs::path dir = tmp / kCaseName;
        sfs::remove_all(dir);
    }

    inline static std::unique_ptr<DataDir> _s_data_dir;
};

/*
// NOLINTNEXTLINE
TEST_F(DeleteVectorPerformanceTest, list_del_vector) {
    auto num_delvec = 0;
    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < kDeleteVectorsPerSegment; i++) {
        auto res = TabletMetaManager::list_del_vector(_s_data_dir->get_meta(), kTabletId, i + 1);
        CHECK(res.ok()) << res.status().to_string();
        num_delvec += res->size();
    }
    auto t1 = std::chrono::steady_clock::now();
    auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
    LOG(INFO) << "Listed " << num_delvec << " delete vectors in " << cost.count() << "ms";
}

// NOLINTNEXTLINE
TEST_F(DeleteVectorPerformanceTest, get_del_vector) {
    auto num_delvec = 0;
    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < kMaxSegmentId; i++) {
        for (int j = 0; j < kDeleteVectorsPerSegment; j++) {
            DelVector delvec;
            int64_t latest_version;
            auto st = TabletMetaManager::get_del_vector(_s_data_dir->get_tablet_meta(), kTabletId, i,
                                                        j + 1, &delvec, &latest_version);
            CHECK(st.ok()) << st.to_string();
            num_delvec++;
        }
    }
    auto t1 = std::chrono::steady_clock::now();
    auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
    LOG(INFO) << "Fetched " << num_delvec << " delete vectors in " << cost.count() << "ms "
              << "avg=" << (double)cost.count() / num_delvec << "ms";
}
*/

/*
TEST(DeleteVectorTest, delete_del_vector) {
    sfs::path dir = sfs::temp_directory_path() / "delete_del_vector";
    sfs::remove_all(dir);
    CHECK(sfs::create_directory(dir));
    auto data_dir = std::make_unique<DataDir>(dir.string());
    Status st = data_dir->init();
    CHECK(st.ok()) << st.to_string();

    bool use_del_range = false;
    size_t tablet_size = 200;
    size_t rssid_size = 10;
    size_t delvec_size = 10000;
    std::vector<uint32_t> dels;
    dels.resize(delvec_size);
    for (int i = 0; i < delvec_size; i++) {
        dels[i] = (i == 0 ? 0 : dels[i - 1]) + rand() % 10 + 1;
    }
    {
        DelVector empty_delvec;
        auto t0 = std::chrono::steady_clock::now();
        for (int tablet_id = 1; tablet_id <= tablet_size; tablet_id++) {
            for (int rssid = 0; rssid < rssid_size; rssid++) {
                DelVectorPtr delvec;
                empty_delvec.add_dels_as_new_version(dels, 50, &delvec);
                st = TabletMetaManager::set_del_vector(data_dir->get_meta(), tablet_id, rssid, *delvec);
                CHECK(st.ok()) << st.to_string();
                DelVectorPtr delvec2;
                delvec->add_dels_as_new_version({dels.back() + 3}, 60, &delvec2);
                st = TabletMetaManager::set_del_vector(data_dir->get_meta(), tablet_id, rssid, *delvec2);
                CHECK(st.ok()) << st.to_string();
            }
        }
        auto t1 = std::chrono::steady_clock::now();
        auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
        data_dir->get_meta()->flush();
        LOG(INFO) << "creating " << rssid_size * tablet_size << " delvecs " << cost.count() << "ms";
    }
    {
        size_t n_del_range = 0;
        auto t0 = std::chrono::steady_clock::now();
        for (int j = 0; j < 10; j++) {
            for (int tablet_id = 1; tablet_id <= tablet_size; tablet_id++) {
                if (use_del_range) {
                    for (int rssid = 0; rssid < rssid_size; rssid++) {
                        TabletMetaManager::delete_del_vector_range(data_dir->get_meta(), tablet_id, rssid, 0, 59);
                        n_del_range++;
                    }
                } else {
                    auto st = TabletMetaManager::delete_del_vector_before_version(data_dir->get_meta(), tablet_id, 60);
                    CHECK(st.ok());
                    n_del_range += st.value();
                }
            }
        }
        auto t1 = std::chrono::steady_clock::now();
        auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
        data_dir->get_meta()->flush();
        LOG(INFO) << "perform " << n_del_range << " del_ranges " << cost.count() << "ms";
    }
    {
        auto t0 = std::chrono::steady_clock::now();
        for (int tablet_id = 1; tablet_id <= tablet_size; tablet_id++) {
            for (int rssid = 0; rssid < rssid_size; rssid++) {
                DelVector delvec;
                int64_t latest_version;
                TabletMetaManager::get_del_vector(data_dir->get_meta(), tablet_id, rssid, 99, &delvec, &latest_version);
            }
        }
        auto t1 = std::chrono::steady_clock::now();
        auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0);
        LOG(INFO) << "perform " << rssid_size * tablet_size << " get_del_vector " << cost.count() << "ms";
    }
    sfs::remove_all(dir);
}
*/

} // namespace starrocks
