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

#include "storage/tablet_schema_map.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"

namespace starrocks {

class TabletSchemaMapTest : public testing::Test {
public:
    TabletSchemaMapTest() = default;

protected:
    TabletSchemaPB _gen_schema_pb(TabletSchemaMap::SchemaId schema_id, size_t num_cols);
    TabletSchemaSPtr _gen_schema(TabletSchemaMap* schema_map, TabletSchemaMap::SchemaId schema_id, size_t num_cols);
};

TabletSchemaSPtr TabletSchemaMapTest::_gen_schema(TabletSchemaMap* schema_map, TabletSchemaMap::SchemaId schema_id,
                                                  size_t num_cols) {
    auto schema_pb = _gen_schema_pb(schema_id, num_cols);
    return TabletSchema::create(schema_pb, schema_map);
}

TabletSchemaPB TabletSchemaMapTest::_gen_schema_pb(TabletSchemaMap::SchemaId schema_id, size_t num_cols) {
    TabletSchemaPB schema_pb;

    schema_pb.set_keys_type(UNIQUE_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_id(schema_id);

    for (size_t i = 0; i < num_cols; i++) {
        auto c0 = schema_pb.add_column();
        c0->set_unique_id(i);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(true);
        c0->set_index_length(4);
    }

    return schema_pb;
}

TEST_F(TabletSchemaMapTest, preserves_geo_identity_in_both_emplace_overloads) {
    auto pb = _gen_schema_pb(50231, 2);
    auto* array = pb.mutable_column(1);
    array->set_type("ARRAY");
    array->set_is_key(false);
    auto* leaf = array->add_children_columns();
    leaf->set_unique_id(20);
    leaf->set_type("GEOMETRY");
    const GeoTypeDescriptor descriptor{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857};
    *leaf->mutable_geo() = descriptor.to_protobuf();
    auto different = pb;
    different.mutable_column(1)->mutable_children_columns(0)->mutable_geo()->clear_srid();
    const auto changed = GeoTypeDescriptor::from_protobuf(different.column(1).children_columns(0).geo());

    for (bool use_pb : {false, true}) {
        SCOPED_TRACE(use_pb);
        TabletSchemaMap map;
        auto typed = [&](const TabletSchemaPB& schema) { return TabletSchema::create(schema, &map); };
        auto original = use_pb ? map.emplace(pb).first : map.emplace(typed(pb)).first;
        auto lookup = [&](const TabletSchemaPB& schema) {
            return use_pb ? map.emplace(schema).first : map.emplace(TabletSchema::create(schema)).first;
        };
        EXPECT_EQ(original, lookup(pb));
        auto result = lookup(different);
        ASSERT_NE(original, result);
        ASSERT_NE(nullptr, result->column(1).subcolumn(0).geo_descriptor());
        EXPECT_EQ(changed, *result->column(1).subcolumn(0).geo_descriptor());
        EXPECT_EQ(original, lookup(pb));

        auto other_parent = pb;
        other_parent.mutable_column(1)->set_type("STRUCT");
        EXPECT_NE(original, lookup(other_parent));
        auto other_uid = pb;
        other_uid.mutable_column(1)->mutable_children_columns(0)->set_unique_id(21);
        EXPECT_NE(original, lookup(other_uid));
        auto ordinary = pb;
        ordinary.mutable_column(1)->mutable_children_columns(0)->clear_geo();
        ordinary.mutable_column(1)->mutable_children_columns(0)->set_type("INT");
        EXPECT_NE(original, lookup(ordinary));
    }

    for (const auto& schema : {pb, different}) {
        auto source = TabletSchema::create(schema);
        auto copy = TabletSchema::copy(*source);
        ASSERT_NE(nullptr, copy->column(1).subcolumn(0).geo_descriptor());
        EXPECT_EQ(GeoTypeDescriptor::from_protobuf(schema.column(1).children_columns(0).geo()),
                  *copy->column(1).subcolumn(0).geo_descriptor());
    }
}

TEST_F(TabletSchemaMapTest, checked_and_direct_hits_keep_distinct_nested_geo_schemas) {
    using Presence = TabletSchema::GeoColumnPresence;
    auto geo = _gen_schema_pb(50232, 2);
    auto* array = geo.mutable_column(1);
    array->set_type("ARRAY");
    array->set_is_key(false);
    auto* leaf = array->add_children_columns();
    leaf->set_unique_id(20);
    leaf->set_type("geOmetRy");
    *leaf->mutable_geo() =
            GeoTypeDescriptor{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857}.to_protobuf();
    auto ordinary = geo;
    ordinary.mutable_column(1)->mutable_children_columns(0)->set_type("INT");
    ordinary.mutable_column(1)->mutable_children_columns(0)->clear_geo();
    auto different_crs = geo;
    different_crs.mutable_column(1)->mutable_children_columns(0)->mutable_geo()->set_crs("EPSG:03857");
    auto without_srid = geo;
    without_srid.mutable_column(1)->mutable_children_columns(0)->mutable_geo()->clear_srid();

    const TabletSchemaPB* geo_pb = &geo;
    for (bool validate : {false, true}) {
        for (const auto* other : {&ordinary, &different_crs, &without_srid}) {
            for (const auto* first : {geo_pb, other}) {
                const auto* second = first == geo_pb ? other : geo_pb;
                TabletSchemaMap map;
                auto lookup = [&](const TabletSchemaPB& pb) {
                    Presence presence = Presence::Unknown;
                    if (validate) {
                        EXPECT_OK(TabletSchema::validate_geo_columns(pb, &presence));
                        EXPECT_EQ(&pb == &ordinary ? Presence::Absent : Presence::Present, presence);
                    }
                    return map.emplace(pb, presence);
                };
                const auto [cached, inserted] = lookup(*first);
                ASSERT_TRUE(inserted);
                const auto [distinct, reused_id] = lookup(*second);
                EXPECT_FALSE(reused_id);
                ASSERT_NE(cached, distinct);
                const auto& requested = second->column(1).children_columns(0);
                const auto& actual = distinct->column(1).subcolumn(0);
                if (requested.has_geo()) {
                    ASSERT_NE(nullptr, actual.geo_descriptor());
                    EXPECT_EQ(GeoTypeDescriptor::from_protobuf(requested.geo()), *actual.geo_descriptor());
                } else {
                    EXPECT_EQ(TYPE_INT, actual.type());
                    EXPECT_EQ(nullptr, actual.geo_descriptor());
                }
                EXPECT_EQ(cached, lookup(*first).first);
            }
        }
    }

    auto missing = geo;
    missing.mutable_column(1)->mutable_children_columns(0)->clear_geo();
    Presence presence = Presence::Unknown;
    EXPECT_TRUE(TabletSchema::validate_geo_columns(missing, &presence).is_corruption());
    EXPECT_EQ(Presence::Unknown, presence);
    for (const auto* first : {&ordinary, &missing}) {
        TabletSchemaMap map;
        const auto cached = map.emplace(*first).first;
        const auto distinct = map.emplace(first == &ordinary ? missing : ordinary).first;
        EXPECT_NE(cached, distinct);
        const auto& unresolved_geo = (first == &ordinary ? distinct : cached)->column(1).subcolumn(0);
        EXPECT_EQ(TYPE_GEOMETRY, unresolved_geo.type());
        EXPECT_EQ(nullptr, unresolved_geo.geo_descriptor());
    }
}

// NOLINTNEXTLINE
TEST_F(TabletSchemaMapTest, test_emplace_schema_pb_change_unique_id) {
    TabletSchemaMap schema_map;
    auto schema_pb_1 = _gen_schema_pb(1, 1);
    auto schema_pb_2 = _gen_schema_pb(1, 2);
    int64_t mem_usage_1;

    // add col1
    auto [dst_schema_1, inserted_1] = schema_map.emplace(schema_pb_1);
    const auto& stats1 = schema_map.stats();
    mem_usage_1 = dst_schema_1->mem_usage();

    ASSERT_TRUE(inserted_1);
    ASSERT_EQ(schema_pb_1.id(), dst_schema_1->id());
    ASSERT_EQ(schema_pb_1.column_size(), dst_schema_1->num_columns());
    ASSERT_EQ(1, stats1.num_items);
    ASSERT_EQ(mem_usage_1, stats1.memory_usage);

    // replace col1
    auto [dst_schema_2, inserted_2] = schema_map.emplace(schema_pb_2);
    const auto& stats2 = schema_map.stats();

    ASSERT_FALSE(inserted_2);
    ASSERT_EQ(schema_pb_2.id(), dst_schema_2->id());
    ASSERT_EQ(schema_pb_2.column_size(), dst_schema_2->num_columns());
    ASSERT_EQ(1, stats2.num_items);
    ASSERT_EQ(mem_usage_1, stats2.memory_usage);
}

// NOLINTNEXTLINE
TEST_F(TabletSchemaMapTest, test_emplace_schema_change_unique_id) {
    TabletSchemaMap schema_map;
    auto src_schema_1 = _gen_schema(&schema_map, 1, 1);
    auto src_schema_2 = _gen_schema(&schema_map, 1, 2);
    int64_t mem_usage_1 = src_schema_1->mem_usage();

    // add col1
    auto [dst_schema_1, inserted_1] = schema_map.emplace(src_schema_1);
    const auto& stats1 = schema_map.stats();

    ASSERT_TRUE(inserted_1);
    ASSERT_EQ(src_schema_1->id(), dst_schema_1->id());
    ASSERT_EQ(src_schema_1->num_columns(), dst_schema_1->num_columns());
    ASSERT_EQ(1, stats1.num_items);
    ASSERT_EQ(mem_usage_1, stats1.memory_usage);

    // modify col1
    auto [dst_schema_2, inserted2] = schema_map.emplace(src_schema_2);
    const auto& stats2 = schema_map.stats();

    ASSERT_FALSE(inserted2);
    ASSERT_EQ(src_schema_2->id(), dst_schema_2->id());
    ASSERT_EQ(src_schema_2->num_columns(), dst_schema_2->num_columns());
    ASSERT_EQ(1, stats2.num_items);
    ASSERT_EQ(mem_usage_1, stats2.memory_usage);
}

// NOLINTNEXTLINE
TEST_F(TabletSchemaMapTest, test_emplace_schema_pb) {
    TabletSchemaMap schema_map;
    auto src_schema_1 = _gen_schema_pb(1, 1);
    auto src_schema_2 = _gen_schema_pb(2, 1);
    int64_t mem_usage_1;
    int64_t mem_usage_2;

    const auto& stats0 = schema_map.stats();
    ASSERT_EQ(0, stats0.num_items);
    ASSERT_FALSE(schema_map.contains(1));

    // add col1
    auto [dst_schema_1, inserted_1] = schema_map.emplace(src_schema_1);
    const auto& stats1 = schema_map.stats();
    mem_usage_1 = dst_schema_1->mem_usage();

    ASSERT_TRUE(inserted_1);
    ASSERT_EQ(src_schema_1.id(), dst_schema_1->id());
    ASSERT_EQ(src_schema_1.column_size(), dst_schema_1->num_columns());
    ASSERT_EQ(1, stats1.num_items);
    ASSERT_EQ(mem_usage_1, stats1.memory_usage);

    // add col1
    auto [dst_schema_1_dup, inserted_1_dup] = schema_map.emplace(src_schema_1);
    const auto& stats1_dup = schema_map.stats();

    ASSERT_FALSE(inserted_1_dup);
    ASSERT_EQ(dst_schema_1.get(), dst_schema_1_dup.get());
    ASSERT_EQ(1, stats1_dup.num_items);
    ASSERT_EQ(mem_usage_1, stats1_dup.memory_usage);

    // add col 2
    auto [dst_schema_2, inserted_2] = schema_map.emplace(src_schema_2);
    const auto& stats2 = schema_map.stats();
    mem_usage_2 = dst_schema_2->mem_usage();

    ASSERT_TRUE(inserted_2);
    ASSERT_EQ(dst_schema_2->id(), 2);
    ASSERT_EQ(2, stats2.num_items);
    ASSERT_EQ(mem_usage_1 + mem_usage_2, stats2.memory_usage);

    // reset col 2
    dst_schema_2.reset();
    const auto& stats4 = schema_map.stats();
    ASSERT_EQ(1, stats4.num_items);
    ASSERT_EQ(mem_usage_1, stats4.memory_usage);

    // reset col 1
    dst_schema_1.reset();
    const auto& stats5 = schema_map.stats();
    ASSERT_EQ(1, stats5.num_items);
    ASSERT_EQ(mem_usage_1, stats5.memory_usage);

    // erase col 1
    dst_schema_1_dup.reset();
    const auto& stats6 = schema_map.stats();
    ASSERT_EQ(0, stats6.num_items);
    ASSERT_EQ(0, stats6.memory_usage);
}

// NOLINTNEXTLINE
TEST_F(TabletSchemaMapTest, test_emplace_schema) {
    TabletSchemaMap schema_map;
    auto src_schema_1 = _gen_schema(&schema_map, 1, 1);
    auto src_schema_2 = _gen_schema(&schema_map, 2, 1);
    int64_t mem_usage_1 = src_schema_1->mem_usage();
    int64_t mem_usage_2 = src_schema_2->mem_usage();

    const auto& stats0 = schema_map.stats();
    ASSERT_EQ(0, stats0.num_items);
    ASSERT_FALSE(schema_map.contains(1));

    // add col1
    auto [dest_schema_1, inserted_1] = schema_map.emplace(src_schema_1);
    const auto& stats1 = schema_map.stats();

    ASSERT_TRUE(inserted_1);
    ASSERT_EQ(src_schema_1->id(), dest_schema_1->id());
    ASSERT_EQ(src_schema_1.get(), dest_schema_1.get());
    ASSERT_EQ(1, stats1.num_items);
    ASSERT_EQ(mem_usage_1, stats1.memory_usage);

    // add col1
    auto [dst_schema_1_dup, inserted_1_dup] = schema_map.emplace(src_schema_1);
    const auto& stats2 = schema_map.stats();

    ASSERT_FALSE(inserted_1_dup);
    ASSERT_EQ(src_schema_1.get(), dst_schema_1_dup.get());
    ASSERT_EQ(1, stats2.num_items);
    ASSERT_EQ(mem_usage_1, stats2.memory_usage);

    // add col 2
    auto [dest_schema_2, inserted3] = schema_map.emplace(src_schema_2);
    const auto& stats3 = schema_map.stats();

    ASSERT_TRUE(inserted3);
    ASSERT_EQ(dest_schema_2->id(), 2);
    ASSERT_EQ(2, stats3.num_items);
    ASSERT_EQ(mem_usage_1 + mem_usage_2, stats3.memory_usage);

    // reset col 2
    dest_schema_2.reset();
    const auto& stats4 = schema_map.stats();
    ASSERT_EQ(2, stats4.num_items);
    ASSERT_EQ(mem_usage_1 + mem_usage_2, stats4.memory_usage);

    src_schema_2.reset();
    const auto& stats5 = schema_map.stats();
    ASSERT_EQ(1, stats5.num_items);
    ASSERT_EQ(mem_usage_1, stats5.memory_usage);

    // reset col 1
    dest_schema_1.reset();
    const auto& stats6 = schema_map.stats();
    ASSERT_EQ(1, stats6.num_items);
    ASSERT_EQ(mem_usage_1, stats5.memory_usage);

    dst_schema_1_dup.reset();
    const auto& stats7 = schema_map.stats();
    ASSERT_EQ(1, stats7.num_items);
    ASSERT_EQ(mem_usage_1, stats7.memory_usage);

    src_schema_1.reset();
    const auto& stats8 = schema_map.stats();
    ASSERT_EQ(0, stats8.num_items);
    ASSERT_EQ(0, stats8.memory_usage);
}

TEST_F(TabletSchemaMapTest, test_get_erase) {
    TabletSchemaMap schema_map;
    auto src_schema_1 = _gen_schema(&schema_map, 1, 1);
    auto src_schema_2 = _gen_schema(&schema_map, 2, 1);

    auto get_schema_1 = schema_map.get(1);
    ASSERT_TRUE(get_schema_1 == nullptr);

    schema_map.emplace(src_schema_1);
    get_schema_1 = schema_map.get(1);
    ASSERT_TRUE(get_schema_1 != nullptr);
    ASSERT_TRUE(get_schema_1->id() == 1);

    auto get_schema_2 = schema_map.get(2);
    ASSERT_TRUE(get_schema_2 == nullptr);

    schema_map.erase(1);
    auto get_schema_3 = schema_map.get(1);
    ASSERT_TRUE(get_schema_3 == nullptr);
}

// emplace() checks the column unique ids of a cached schema after releasing the shard lock. The check reads every
// column, and all tablets of a table share one shard, so under the lock it made concurrent scans of a wide table
// queue up behind each other. contains() takes the same shard lock: call it from another thread while the check runs.
TEST_F(TabletSchemaMapTest, test_emplace_checks_unique_id_outside_lock) {
    TabletSchemaMap schema_map;
    auto schema_pb = _gen_schema_pb(1, 8);
    auto other_pb = _gen_schema_pb(1, 8);
    other_pb.mutable_column(0)->set_unique_id(100);
    auto [cached, inserted] = schema_map.emplace(schema_pb);
    ASSERT_TRUE(inserted);

    std::vector<std::future<bool>> probes;
    SyncPoint::GetInstance()->SetCallBack("TabletSchemaMap::emplace:check_unique_id", [&](void* arg) {
        if (arg != &schema_map) {
            return;
        }
        probes.emplace_back(std::async(std::launch::async, [&schema_map]() { return schema_map.contains(1); }));
        // Times out if the check runs under the shard lock.
        EXPECT_EQ(std::future_status::ready, probes.back().wait_for(std::chrono::seconds(30)));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletSchemaMap::emplace:check_unique_id");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // Passes the check: returns the cached schema.
    auto [same, same_inserted] = schema_map.emplace(schema_pb);
    EXPECT_FALSE(same_inserted);
    EXPECT_EQ(cached.get(), same.get());

    // Fails the check: returns a new schema built from |other_pb|.
    auto [other, other_inserted] = schema_map.emplace(other_pb);
    EXPECT_FALSE(other_inserted);
    EXPECT_NE(cached.get(), other.get());
    EXPECT_EQ(100, other->column(0).unique_id());

    // The TabletSchemaPtr overload, failing the check: returns its argument.
    TabletSchemaMap::TabletSchemaPtr other_schema = TabletSchema::create(other_pb);
    auto [by_ptr, by_ptr_inserted] = schema_map.emplace(other_schema);
    EXPECT_FALSE(by_ptr_inserted);
    EXPECT_EQ(other_schema.get(), by_ptr.get());

    ASSERT_EQ(3, probes.size());
    for (auto& probe : probes) {
        EXPECT_TRUE(probe.get());
    }
}

// Concurrent emplace() calls, half of which fail the unique-id check. When the check fails, emplace() may hold the
// last reference to the cached schema it looked up; dropping it runs the schema's destructor, which erases the map
// entry under the shard lock, so emplace() must drop it after unlocking or it deadlocks.
TEST_F(TabletSchemaMapTest, test_emplace_concurrent) {
    TabletSchemaMap schema_map;
    const auto schema_pb = _gen_schema_pb(1, 16);
    auto other_pb = _gen_schema_pb(1, 16);
    other_pb.mutable_column(0)->set_unique_id(1000);

    std::atomic<int> wrong{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < 2000; ++i) {
                const auto& pb = (t + i) % 2 == 0 ? schema_pb : other_pb;
                auto schema = schema_map.emplace(pb).first;
                if (schema == nullptr || schema->column(0).unique_id() != pb.column(0).unique_id()) {
                    wrong.fetch_add(1);
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(0, wrong.load());
    // Every schema is gone, and with it every map entry.
    EXPECT_EQ(0, schema_map.stats().num_items);
    EXPECT_EQ(0, schema_map.stats().memory_usage);
}

} // namespace starrocks
