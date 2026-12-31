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

#include "storage/lake_meta_reader.h"

#include <gtest/gtest.h>
#include <velocypack/Slice.h>

#include <initializer_list>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_viewer.h"
#include "column/fixed_length_column.h"
#include "column/runtime_type_traits.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/logging.h"
#include "common/object_pool.h"
#include "exprs/cast_expr.h"
#include "exprs/column_ref.h"
#include "fs/fs.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "storage/chunk_helper.h"
#include "storage/extends_column_utils.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/metacache.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/tablet_schema.h"
#include "test_util.h"
#include "types/json_value.h"
#include "types/logical_type.h"

namespace starrocks::lake {

using namespace starrocks;

class LakeMetaReaderTest : public TestBase {
public:
    LakeMetaReaderTest() : TestBase(kTestDirectory) {}

    void SetUp() override { clear_and_init_test_dir(); }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_meta_reader";

    // Create a simple tablet with given keys type and write some data
    StatusOr<int64_t> create_tablet_with_data(KeysType keys_type, int num_rowsets = 1, int segments_per_rowset = 1) {
        auto tablet_metadata = generate_simple_tablet_metadata(keys_type);
        int64_t tablet_id = tablet_metadata->id();
        auto tablet_schema = TabletSchema::create(tablet_metadata->schema());
        auto schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));

        RETURN_IF_ERROR(_tablet_mgr->put_tablet_metadata(*tablet_metadata));

        ASSIGN_OR_RETURN(auto tablet, _tablet_mgr->get_tablet(tablet_id));

        // Write data
        for (int r = 0; r < num_rowsets; r++) {
            int64_t txn_id = next_id();
            ASSIGN_OR_RETURN(auto writer, tablet.new_writer(kHorizontal, txn_id));
            RETURN_IF_ERROR(writer->open());

            for (int s = 0; s < segments_per_rowset; s++) {
                // Create simple chunk
                std::vector<int> k0{1 + s * 10, 2 + s * 10, 3 + s * 10, 4 + s * 10, 5 + s * 10};
                std::vector<int> v0{2 + s * 10, 4 + s * 10, 6 + s * 10, 8 + s * 10, 10 + s * 10};

                auto c0 = Int32Column::create();
                auto c1 = Int32Column::create();
                c0->append_numbers(k0.data(), k0.size() * sizeof(int));
                c1->append_numbers(v0.data(), v0.size() * sizeof(int));

                Chunk chunk({std::move(c0), std::move(c1)}, schema);
                RETURN_IF_ERROR(writer->write(chunk));
                RETURN_IF_ERROR(writer->finish());
            }

            auto files = writer->segments();
            writer->close();

            // Publish version
            auto txn_log = std::make_shared<TxnLog>();
            txn_log->set_tablet_id(tablet_id);
            txn_log->set_txn_id(txn_id);
            auto op_write = txn_log->mutable_op_write();
            for (auto& file : files) {
                op_write->mutable_rowset()->add_segment_metas()->set_filename(file.path);
            }
            op_write->mutable_rowset()->set_num_rows(5 * segments_per_rowset);
            op_write->mutable_rowset()->set_data_size(100);
            op_write->mutable_rowset()->set_overlapped(true);

            RETURN_IF_ERROR(_tablet_mgr->put_txn_log(txn_log));

            int64_t version = r + 2;
            ASSIGN_OR_RETURN(auto new_metadata,
                             TEST_publish_single_version(_tablet_mgr.get(), tablet_id, version, txn_id));
        }

        return tablet_id;
    }

    static TabletRangePB make_range(std::initializer_list<int> lower, std::initializer_list<int> upper) {
        auto fill = [](TuplePB* bound, std::initializer_list<int> values) {
            for (int value : values) {
                auto* v = bound->add_values();
                *v->mutable_type() = TYPE_INT_DESC.to_protobuf();
                v->set_value(std::to_string(value));
            }
        };
        TabletRangePB range;
        if (lower.size() > 0) {
            fill(range.mutable_lower_bound(), lower);
            range.set_lower_bound_included(true);
        }
        if (upper.size() > 0) {
            fill(range.mutable_upper_bound(), upper);
            range.set_upper_bound_included(false);
        }
        return range;
    }

    // The value of "rows" for each segment of the tablet.
    StatusOr<std::vector<int64_t>> count_segment_rows(const TabletMetadataPB& metadata) {
        auto state = create_runtime_state();
        std::map<int32_t, std::string> id_to_names{{0, "rows_c0"}};
        LakeMetaReaderParams params;
        params.tablet_manager = _tablet_mgr.get();
        params.tablet_id = metadata.id();
        params.version = Version(0, metadata.version());
        params.id_to_names = &id_to_names;
        params.runtime_state = state.get();
        params.desc_tbl = create_table_desc(state.get(), {TYPE_INT_DESC});
        LakeMetaReader reader;
        RETURN_IF_ERROR(reader.init(params));
        RETURN_IF_ERROR(reader.open());
        ChunkPtr chunk;
        RETURN_IF_ERROR(reader.do_get_next(&chunk));
        std::vector<int64_t> rows;
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            rows.push_back(chunk->get_column_by_index(0)->get(i).get_int64());
        }
        return rows;
    }

    // The number of rows an ordinary scan of the tablet returns.
    StatusOr<int64_t> scan_rows(const TabletMetadataPB& metadata) {
        ASSIGN_OR_RETURN(auto tablet, _tablet_mgr->get_tablet(metadata.id(), metadata.version()));
        OlapReaderStatistics stats;
        RowsetReadOptions options;
        options.tablet_schema = tablet.get_schema();
        options.stats = &stats;
        options.version = tablet.version();
        auto schema = ChunkHelper::convert_schema(options.tablet_schema, std::vector<ColumnId>{0});
        int64_t rows = 0;
        for (const auto& rowset : tablet.get_rowsets()) {
            ASSIGN_OR_RETURN(auto iters, rowset->read(schema, options));
            for (const auto& iter : iters) {
                RETURN_IF_ERROR(iter->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
                RETURN_IF_ERROR(iter->init_output_schema({}));
                auto chunk = ChunkFactory::new_chunk(iter->schema(), 1024);
                while (true) {
                    chunk->reset();
                    auto st = iter->get_next(chunk.get());
                    if (st.is_end_of_file()) break;
                    RETURN_IF_ERROR(st);
                    rows += chunk->num_rows();
                }
                iter->close();
            }
        }
        return rows;
    }

    StatusOr<std::string> write_empty_segment(const TabletMetadataPB& metadata) {
        auto name = gen_segment_filename(next_id());
        ASSIGN_OR_RETURN(auto file,
                         FileSystem::Default()->new_writable_file(_tablet_mgr->segment_location(metadata.id(), name)));
        SegmentWriter writer(std::move(file), 0, TabletSchema::create(metadata.schema()), SegmentWriterOptions());
        RETURN_IF_ERROR(writer.init());
        uint64_t file_size, index_size, footer_position;
        RETURN_IF_ERROR(writer.finalize(&file_size, &index_size, &footer_position));
        return name;
    }
};

// Test _get_segments with primary key table
TEST_F(LakeMetaReaderTest, test_get_segments_with_primary_key_table) {
    // Create a primary key tablet with 1 rowset containing 2 segments
    ASSIGN_OR_ABORT(auto tablet_id, create_tablet_with_data(PRIMARY_KEYS, 1, 2));

    // Get the tablet
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id, 2));

    // Call TEST_get_segments
    LakeMetaReader reader;
    std::vector<SegmentSharedPtr> segments;
    std::vector<SegmentMetaCollectOptions> options_list;

    ASSERT_OK(reader.TEST_get_segments(tablet, &segments, &options_list));

    // Verify we got 2 segments
    ASSERT_EQ(2, segments.size());
    ASSERT_EQ(2, options_list.size());

    // Verify options for primary key table
    for (int i = 0; i < options_list.size(); i++) {
        auto& options = options_list[i];
        EXPECT_TRUE(options.is_primary_keys) << "Expected is_primary_keys to be true for PK table";
        EXPECT_EQ(tablet_id, options.tablet_id) << "Expected tablet_id to match";
        EXPECT_EQ(2, options.version) << "Expected version to be 2";
        EXPECT_EQ(i, options.segment_id) << "Expected segment_id to be " << i;
        EXPECT_NE(nullptr, options.dcg_loader) << "Expected dcg_loader to be set for PK table";
    }
}

// Test _get_segments with non-primary key table (DUP_KEYS)
TEST_F(LakeMetaReaderTest, test_get_segments_with_dup_keys_table) {
    // Create a duplicate keys tablet with 1 rowset containing 2 segments
    ASSIGN_OR_ABORT(auto tablet_id, create_tablet_with_data(DUP_KEYS, 1, 2));

    // Get the tablet
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id, 2));

    // Call TEST_get_segments
    LakeMetaReader reader;
    std::vector<SegmentSharedPtr> segments;
    std::vector<SegmentMetaCollectOptions> options_list;

    ASSERT_OK(reader.TEST_get_segments(tablet, &segments, &options_list));

    // Verify we got 2 segments
    ASSERT_EQ(2, segments.size());
    // Verify options for non-primary key table
    ASSERT_EQ(2, options_list.size()) << "Expected 2 options for non-PK table";
}

// Test _get_segments with multiple rowsets
TEST_F(LakeMetaReaderTest, test_get_segments_with_multiple_rowsets) {
    // Create a primary key tablet with 3 rowsets, each containing 2 segments
    ASSIGN_OR_ABORT(auto tablet_id, create_tablet_with_data(PRIMARY_KEYS, 3, 2));

    // Get the tablet
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id, 4));

    // Call TEST_get_segments
    LakeMetaReader reader;
    std::vector<SegmentSharedPtr> segments;
    std::vector<SegmentMetaCollectOptions> options_list;

    ASSERT_OK(reader.TEST_get_segments(tablet, &segments, &options_list));

    // Verify we got 6 segments (3 rowsets * 2 segments each)
    ASSERT_EQ(6, segments.size());
    ASSERT_EQ(6, options_list.size());

    // Verify all options have correct primary key settings
    for (const auto& options : options_list) {
        EXPECT_TRUE(options.is_primary_keys);
        EXPECT_EQ(tablet_id, options.tablet_id);
        EXPECT_EQ(4, options.version);
        EXPECT_NE(nullptr, options.dcg_loader);
    }

    // Verify segment_ids are correctly set (should be 0, 1 for each rowset)
    int expected_seg_id = 0;
    int rowset_count = 0;
    for (const auto& options : options_list) {
        EXPECT_EQ(expected_seg_id, options.segment_id)
                << "Expected segment_id " << expected_seg_id << " at position " << rowset_count;
        expected_seg_id++;
        if (expected_seg_id >= 2) {
            expected_seg_id = 0;
            rowset_count++;
        }
    }
}

// Test _get_segments returns correct rowset ids for primary key table
TEST_F(LakeMetaReaderTest, test_get_segments_rowset_ids) {
    // Create a primary key tablet with 2 rowsets
    ASSIGN_OR_ABORT(auto tablet_id, create_tablet_with_data(PRIMARY_KEYS, 2, 1));

    // Get the tablet
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id, 3));

    // Call TEST_get_segments
    LakeMetaReader reader;
    std::vector<SegmentSharedPtr> segments;
    std::vector<SegmentMetaCollectOptions> options_list;

    ASSERT_OK(reader.TEST_get_segments(tablet, &segments, &options_list));

    // Verify we got 2 segments (2 rowsets * 1 segment each)
    ASSERT_EQ(2, segments.size());
    ASSERT_EQ(2, options_list.size());

    // Verify rowset ids are different for different rowsets
    EXPECT_NE(options_list[0].pk_rowsetid, options_list[1].pk_rowsetid)
            << "Expected different rowset ids for different rowsets";
}

// experimental_lake_ignore_lost_segment: _init_seg_meta_collecters must skip a lost segment (the
// nullptr placeholder from load_segments) instead of building a SegmentMetaCollecter for it, so a
// metadata scan over a tablet with a physically-missing segment file does not crash.
TEST_F(LakeMetaReaderTest, test_init_seg_meta_collecters_ignore_lost_segment) {
    ASSIGN_OR_ABORT(auto tablet_id, create_tablet_with_data(PRIMARY_KEYS, 1, 1));

    ASSIGN_OR_ABORT(auto meta, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    ASSERT_GT(meta->rowsets_size(), 0);
    ASSERT_GT(meta->rowsets(0).segment_metas_size(), 0);
    auto seg_name = meta->rowsets(0).segment_metas(0).filename();
    _tablet_mgr->metacache()->prune();
    ASSERT_OK(FileSystem::Default()->delete_file(_tablet_mgr->segment_location(tablet_id, seg_name)));

    config::experimental_lake_ignore_lost_segment = true;
    DeferOp reset([] { config::experimental_lake_ignore_lost_segment = false; });

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id, 2));
    LakeMetaReader reader;
    LakeMetaReaderParams params;
    // The sole segment is lost, so the collector loop must skip the null slot without crashing.
    ASSERT_OK(reader.TEST_init_seg_meta_collecters(tablet, params));
}

// Builds the access path the FE emits for get_json_string(j, '$.f2'): a ROOT node named after the
// JSON column carrying `extended`, with one FIELD child per subfield.
static ColumnAccessPathPtr make_extended_json_path(const std::string& root_column, const std::string& field,
                                                   const TypeDescriptor& value_type) {
    TColumnAccessPath tleaf;
    tleaf.__set_type(TAccessPathType::FIELD);
    tleaf.__set_from_predicate(false);
    tleaf.__set_extended(false);
    tleaf.__set_type_desc(value_type.to_thrift());

    TColumnAccessPath troot;
    troot.__set_type(TAccessPathType::ROOT);
    troot.__set_from_predicate(false);
    troot.__set_extended(true);
    troot.__set_type_desc(value_type.to_thrift());
    troot.__set_children({tleaf});

    std::vector<std::string> resolved = {root_column, field};
    size_t resolve_index = 0;
    auto resolver = [&](const TColumnAccessPath&) -> StatusOr<std::string> {
        CHECK_LT(resolve_index, resolved.size());
        return resolved[resolve_index++];
    };
    auto res = ColumnAccessPath::create(troot, resolver);
    CHECK(res.ok()) << res.status();
    return std::move(res).value();
}

// A tablet whose only value column is a JSON column, optionally carrying a default value.
static std::shared_ptr<TabletMetadataPB> generate_json_tablet_metadata(const std::string& json_default) {
    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_cumulative_point(0);
    metadata->set_next_rowset_id(1);
    auto schema = metadata->mutable_schema();
    schema->set_keys_type(DUP_KEYS);
    schema->set_id(next_id());
    schema->set_num_short_key_columns(1);
    schema->set_num_rows_per_row_block(65535);

    auto c0 = schema->add_column();
    c0->set_unique_id(next_id());
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    auto c1 = schema->add_column();
    c1->set_unique_id(next_id());
    c1->set_name("j");
    c1->set_type("JSON");
    c1->set_is_key(false);
    c1->set_is_nullable(true);
    c1->set_aggregation("NONE");
    if (!json_default.empty()) {
        c1->set_default_value(json_default);
    }
    return metadata;
}

// A [_META_] scan appends a synthetic column for every extended JSON subfield path, exactly like the
// data scan does (extend_schema_by_access_paths / LakeDataSource::_extend_schema_by_access_paths).
// The synthetic column owns no storage, so in a segment written before `ADD COLUMN j JSON DEFAULT
// ...` it is served by a DefaultValueColumnIterator. Unless it inherits the root JSON column's
// default, that iterator reports only_nulls() and SegmentMetaCollecter::_collect_dict_for_column
// silently skips the segment, so the global dictionary the frontend caches is missing the default
// value -- and every row holding it then decodes to a bogus code 0: wrong sort/group order, or a
// "Dict Decode failed" error. Keep the meta path in step with the scan path.
TEST_F(LakeMetaReaderTest, test_extended_json_subfield_inherits_root_default_value) {
    auto metadata = generate_json_tablet_metadata(R"({"f2":"hello"})");
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    std::vector<ColumnAccessPathPtr> paths;
    paths.emplace_back(make_extended_json_path("j", "f2", TypeDescriptor::create_varchar_type(65533)));
    ASSERT_EQ("j.f2", paths[0]->linear_path());
    ASSERT_TRUE(paths[0]->is_extended());

    std::map<int32_t, std::string> id_to_names;
    LakeMetaReaderParams params;
    params.tablet_manager = _tablet_mgr.get();
    params.tablet_id = metadata->id();
    params.version = Version(0, 1);
    params.id_to_names = &id_to_names;
    params.column_access_paths = &paths;
    // Same seed as next_uniq_id(): above every real column id, so the synthetic id cannot collide.
    params.next_uniq_id = std::numeric_limits<int32_t>::max() - 1000000;

    LakeMetaReader reader;
    ASSERT_OK(reader.init(params));

    const auto& schema = reader.TEST_tablet_schema();
    int32_t cid = schema->field_index("j.f2");
    ASSERT_GE(cid, 0);
    const auto& subfield = schema->column(static_cast<size_t>(cid));
    ASSERT_TRUE(subfield.is_extended());
    EXPECT_TRUE(subfield.has_default_value()) << "the subfield must inherit the root JSON column's default";
    EXPECT_EQ("hello", subfield.default_value());
}

// Control: a JSON column with no default must not hand the subfield one, otherwise the meta scan
// would invent a value the data scan never returns.
TEST_F(LakeMetaReaderTest, test_extended_json_subfield_without_root_default_value) {
    auto metadata = generate_json_tablet_metadata("");
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    std::vector<ColumnAccessPathPtr> paths;
    paths.emplace_back(make_extended_json_path("j", "f2", TypeDescriptor::create_varchar_type(65533)));

    std::map<int32_t, std::string> id_to_names;
    LakeMetaReaderParams params;
    params.tablet_manager = _tablet_mgr.get();
    params.tablet_id = metadata->id();
    params.version = Version(0, 1);
    params.id_to_names = &id_to_names;
    params.column_access_paths = &paths;
    params.next_uniq_id = std::numeric_limits<int32_t>::max() - 1000000;

    LakeMetaReader reader;
    ASSERT_OK(reader.init(params));

    const auto& schema = reader.TEST_tablet_schema();
    int32_t cid = schema->field_index("j.f2");
    ASSERT_GE(cid, 0);
    EXPECT_FALSE(schema->column(static_cast<size_t>(cid)).has_default_value());
}

// The subfield default inherited from the root JSON column for each subfield type. A value that casting a
// stored JSON value to the subfield's type turns into NULL, such as the string "NULL" as BIGINT or DATE, gets no
// default, so the subfield reads NULL as it does on rows that store the same JSON; DefaultValueColumnIterator
// would otherwise read "NULL" as 0 or 1400-01-01. A string subfield keeps the string "NULL" as its default, and a
// value the subfield's type can hold is still inherited. A number under a DATE or DATETIME subfield is a date
// literal, as it is in a numeric flat JSON sub-column, and the default holds the date written out. A boolean is no
// date.
TEST_F(LakeMetaReaderTest, test_extended_json_subfield_string_default_by_subfield_type) {
    struct Case {
        std::string json_default;
        TypeDescriptor subfield_type;
        std::optional<std::string> expected_default;
    };
    const std::vector<Case> cases = {
            {R"({"f2":"NULL"})", TypeDescriptor::create_varchar_type(65533), "NULL"},
            {R"({"f2":"NULL"})", TypeDescriptor(TYPE_BIGINT), std::nullopt},
            {R"({"f2":"abc"})", TypeDescriptor(TYPE_BIGINT), std::nullopt},
            {R"({"f2":"42"})", TypeDescriptor(TYPE_BIGINT), "42"},
            {R"({"f2":1e30})", TypeDescriptor(TYPE_BIGINT), std::nullopt},
            {R"({"f2":"NULL"})", TypeDescriptor(TYPE_DOUBLE), std::nullopt},
            {R"({"f2":"NULL"})", TypeDescriptor(TYPE_DATE), std::nullopt},
            {R"({"f2":"2024-01-02"})", TypeDescriptor(TYPE_DATE), "2024-01-02"},
            {R"({"f2":20240102})", TypeDescriptor(TYPE_DATE), "2024-01-02"},
            {R"({"f2":20241302})", TypeDescriptor(TYPE_DATE), std::nullopt},
            {R"({"f2":true})", TypeDescriptor(TYPE_DATE), std::nullopt},
            {R"({"f2":20240102030405})", TypeDescriptor(TYPE_DATETIME), "2024-01-02 03:04:05"},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.json_default + " as " + c.subfield_type.debug_string());
        auto metadata = generate_json_tablet_metadata(c.json_default);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));

        std::vector<ColumnAccessPathPtr> paths;
        paths.emplace_back(make_extended_json_path("j", "f2", c.subfield_type));

        std::map<int32_t, std::string> id_to_names;
        LakeMetaReaderParams params;
        params.tablet_manager = _tablet_mgr.get();
        params.tablet_id = metadata->id();
        params.version = Version(0, 1);
        params.id_to_names = &id_to_names;
        params.column_access_paths = &paths;
        params.next_uniq_id = std::numeric_limits<int32_t>::max() - 1000000;

        LakeMetaReader reader;
        ASSERT_OK(reader.init(params));

        const auto& schema = reader.TEST_tablet_schema();
        int32_t cid = schema->field_index("j.f2");
        ASSERT_GE(cid, 0);
        const auto& subfield = schema->column(static_cast<size_t>(cid));
        ASSERT_EQ(c.expected_default.has_value(), subfield.has_default_value());
        if (c.expected_default.has_value()) {
            EXPECT_EQ(*c.expected_default, subfield.default_value());
        }
    }
}

// For every subfield type it covers, json_value_casts_to_null() gives the answer casting a stored JSON value to that
// type gives: NULL for a value the type cannot hold, which then gets no inherited default.
TEST(JsonValueCastsToNullTest, test_by_subfield_type) {
    auto casts_to_null = [](const JsonValue& value, LogicalType type) {
        return json_value_casts_to_null(value.to_vslice(), type);
    };
    const JsonValue null_text = JsonValue::from_string(Slice("NULL"));
    EXPECT_TRUE(casts_to_null(JsonValue::from_string(Slice("abc")), TYPE_BOOLEAN));
    EXPECT_FALSE(casts_to_null(JsonValue::from_bool(true), TYPE_BOOLEAN));
    EXPECT_TRUE(casts_to_null(JsonValue::from_int(300), TYPE_TINYINT));
    EXPECT_FALSE(casts_to_null(JsonValue::from_int(12), TYPE_TINYINT));
    EXPECT_TRUE(casts_to_null(JsonValue::from_int(70000), TYPE_SMALLINT));
    EXPECT_FALSE(casts_to_null(JsonValue::from_int(-7), TYPE_SMALLINT));
    EXPECT_TRUE(casts_to_null(null_text, TYPE_INT));
    EXPECT_FALSE(casts_to_null(JsonValue::from_string(Slice("42")), TYPE_INT));
    EXPECT_TRUE(casts_to_null(null_text, TYPE_BIGINT));
    EXPECT_TRUE(casts_to_null(JsonValue::from_double(1e30), TYPE_BIGINT));
    EXPECT_FALSE(casts_to_null(JsonValue::from_int(42), TYPE_BIGINT));
    EXPECT_TRUE(casts_to_null(null_text, TYPE_LARGEINT));
    EXPECT_FALSE(casts_to_null(JsonValue::from_string(Slice("123")), TYPE_LARGEINT));
    EXPECT_TRUE(casts_to_null(null_text, TYPE_FLOAT));
    EXPECT_FALSE(casts_to_null(JsonValue::from_double(1.5), TYPE_FLOAT));
    EXPECT_TRUE(casts_to_null(null_text, TYPE_DOUBLE));
    EXPECT_FALSE(casts_to_null(JsonValue::from_string(Slice("1.5")), TYPE_DOUBLE));
    EXPECT_TRUE(casts_to_null(null_text, TYPE_DATE));
    EXPECT_FALSE(casts_to_null(JsonValue::from_string(Slice("2024-01-02")), TYPE_DATE));
    // A number reads as a date literal, as from a numeric flat JSON sub-column: 20240102 is a date, a month of 13 is
    // none. A boolean is no date.
    EXPECT_FALSE(casts_to_null(JsonValue::from_int(20240102), TYPE_DATE));
    EXPECT_TRUE(casts_to_null(JsonValue::from_int(20241302), TYPE_DATE));
    EXPECT_TRUE(casts_to_null(null_text, TYPE_DATETIME));
    EXPECT_FALSE(casts_to_null(JsonValue::from_string(Slice("2024-01-02 03:04:05")), TYPE_DATETIME));
    EXPECT_FALSE(casts_to_null(JsonValue::from_int(20240102030405), TYPE_DATETIME));
    EXPECT_TRUE(casts_to_null(JsonValue::from_double(-1.5), TYPE_DATETIME));
    EXPECT_TRUE(casts_to_null(JsonValue::from_bool(true), TYPE_DATETIME));
    // A type that cast does not cover keeps its default text, which the caller checks by parsing it.
    EXPECT_FALSE(casts_to_null(null_text, TYPE_DECIMAL64));
}

// Flat JSON keeps the numbers tested here in a BIGINT or DOUBLE sub-column, and a DATE or DATETIME extended column
// reads them through the cast of that sub-column to its type. In a segment written before the JSON column was added,
// the default inherited for the same number must read the same: the date that cast gives, or no default where it gives
// NULL. Booleans are left out: flat JSON keeps them in a JSON sub-column, which has no cast to a date.
template <LogicalType StoredType, LogicalType SubfieldType>
static void expect_default_matches_flat_sub_column(const std::string& json_value,
                                                   RunTimeCppType<StoredType> stored_value) {
    SCOPED_TRACE(json_value + " stored as " + logical_type_to_string(StoredType) + ", read as " +
                 logical_type_to_string(SubfieldType));
    ObjectPool pool;
    SlotId slot_id = 0;
    SlotDescriptor slot(slot_id, "", TypeDescriptor(StoredType));
    auto* column_ref = pool.add(new ColumnRef(&slot));
    Expr* cast = VectorizedCastExprFactory::from_type(TypeDescriptor(StoredType), TypeDescriptor(SubfieldType),
                                                      column_ref, &pool);
    ASSERT_NE(nullptr, cast);
    auto sub_column = RunTimeColumnType<StoredType>::create();
    sub_column->append(stored_value);
    Chunk chunk;
    chunk.append_column(std::move(sub_column), slot_id);
    ASSIGN_OR_ABORT(ColumnPtr read, cast->evaluate_checked(nullptr, &chunk));
    ColumnViewer<SubfieldType> viewer(read);

    TabletColumn root;
    root.set_name("j");
    root.set_type(TYPE_JSON);
    root.set_is_nullable(true);
    root.set_default_value(R"({"f2":)" + json_value + "}");
    TabletColumn subfield;
    subfield.set_name("j.f2");
    subfield.set_type(SubfieldType);
    subfield.set_is_nullable(true);
    auto path = make_extended_json_path("j", "f2", TypeDescriptor(SubfieldType));
    inherit_default_value_from_json(&subfield, root, path.get());

    ASSERT_EQ(!viewer.is_null(0), subfield.has_default_value());
    if (subfield.has_default_value()) {
        EXPECT_EQ(viewer.value(0).to_string(), subfield.default_value());
    }
}

TEST(JsonValueCastsToNullTest, test_date_default_matches_flat_sub_column) {
    expect_default_matches_flat_sub_column<TYPE_BIGINT, TYPE_DATE>("20240102", 20240102);
    expect_default_matches_flat_sub_column<TYPE_BIGINT, TYPE_DATE>("240102", 240102);
    expect_default_matches_flat_sub_column<TYPE_BIGINT, TYPE_DATE>("20241302", 20241302);
    expect_default_matches_flat_sub_column<TYPE_BIGINT, TYPE_DATE>("-5", -5);
    expect_default_matches_flat_sub_column<TYPE_DOUBLE, TYPE_DATE>("20240102.7", 20240102.7);
    expect_default_matches_flat_sub_column<TYPE_BIGINT, TYPE_DATETIME>("20240102030405", 20240102030405);
    expect_default_matches_flat_sub_column<TYPE_BIGINT, TYPE_DATETIME>("20240102", 20240102);
    expect_default_matches_flat_sub_column<TYPE_DOUBLE, TYPE_DATETIME>("-1.5", -1.5);
}

// After a split, tablets share a segment and each one owns only a key range of it.
TEST_F(LakeMetaReaderTest, test_count_rows_owned_by_tablet) {
    // One segment with keys 1 to 5.
    ASSIGN_OR_ABORT(auto tablet_id, create_tablet_with_data(DUP_KEYS));
    ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    auto metadata = *published;
    metadata.set_version(3);
    // Applies to a shared segment whose rowset has no range.
    *metadata.mutable_range() = make_range({2}, {});
    const auto rowset = metadata.rowsets(0);
    metadata.clear_rowsets();
    auto add_rowset = [&](bool shared, const TabletRangePB* range) {
        auto* added = metadata.add_rowsets();
        *added = rowset;
        added->set_id(rowset.id() + metadata.rowsets_size());
        added->mutable_segment_metas(0)->set_shared(shared);
        if (range != nullptr) {
            *added->mutable_range() = *range;
        }
        return added;
    };
    const auto left = make_range({}, {3});
    const auto right = make_range({3}, {});
    const auto disjoint = make_range({8}, {});
    add_rowset(true, &left);
    add_rowset(true, &right);
    add_rowset(true, nullptr);
    add_rowset(false, nullptr); // written by the tablet itself, for example by compaction
    add_rowset(true, &disjoint);
    ASSIGN_OR_ABORT(auto empty_segment, write_empty_segment(metadata));
    add_rowset(true, &left)->mutable_segment_metas(0)->set_filename(empty_segment);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));

    ASSIGN_OR_ABORT(auto rows, count_segment_rows(metadata));
    EXPECT_EQ((std::vector<int64_t>{2, 3, 4, 5, 0, 0}), rows);
    ASSIGN_OR_ABORT(auto scanned, scan_rows(metadata));
    EXPECT_EQ(14, scanned);
}

// The range has more sort key columns than the segment, which was written before the last one was added.
TEST_F(LakeMetaReaderTest, test_count_rows_owned_by_tablet_with_added_sort_key) {
    ASSIGN_OR_ABORT(auto tablet_id, create_tablet_with_data(DUP_KEYS));
    ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    auto metadata = *published;
    metadata.set_version(3);
    auto* rowset = metadata.mutable_rowsets(0);
    rowset->mutable_segment_metas(0)->set_shared(true);
    *rowset->mutable_range() = make_range({2, 5}, {4, -5});
    auto* schema = metadata.mutable_schema();
    (*metadata.mutable_historical_schemas())[schema->id()] = *schema;
    (*metadata.mutable_rowset_to_schema())[rowset->id()] = schema->id();
    schema->set_id(next_id());
    auto* added = schema->add_column();
    added->set_unique_id(next_id());
    added->set_name("added");
    added->set_type("INT");
    added->set_is_key(true);
    added->set_is_nullable(false);
    added->set_default_value("0");
    schema->mutable_column()->SwapElements(1, 2);
    schema->clear_sort_key_idxes();
    schema->add_sort_key_idxes(0);
    schema->add_sort_key_idxes(1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));

    // Old rows read 0 for the added column, so only (3, 0) is in [(2, 5), (4, -5)).
    ASSIGN_OR_ABORT(auto rows, count_segment_rows(metadata));
    EXPECT_EQ((std::vector<int64_t>{1}), rows);
    ASSIGN_OR_ABORT(auto scanned, scan_rows(metadata));
    EXPECT_EQ(1, scanned);
}

} // namespace starrocks::lake
