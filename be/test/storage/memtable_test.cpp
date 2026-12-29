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

#include "storage/memtable.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <iterator>
#include <memory>
#include <numeric>
#include <random>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/datum_tuple.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "common/config_exec_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/flexible_partial_update.h"
#include "fs/fs_util.h"
#include "gen_cpp/Types_types.h"
#include "gutil/strings/split.h"
#include "runtime/chunk_helper.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/flexible_row_merger.h"
#include "storage/memtable_rowset_writer_sink.h"
#include "storage/memtable_sink.h"
#include "storage/olap_common.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset/segment.h"
#include "storage/storage_metrics.h"

namespace starrocks {

using namespace std;

static shared_ptr<TabletSchema> create_tablet_schema(const string& desc, int nkey, KeysType key_type,
                                                     const std::vector<ColumnId>& sort_key_idxes = {},
                                                     const string& value_aggregation = "replace") {
    TabletSchemaPB tspb;
    std::vector<std::string> cs = strings::Split(desc, ",", strings::SkipWhitespace());
    uint32_t cid = 0;
    for (std::string& c : cs) {
        ColumnPB* cpb = tspb.add_column();
        std::vector<std::string> fs = strings::Split(c, " ", strings::SkipWhitespace());
        if (fs.size() < 2) {
            CHECK(false) << "create_tablet_schema bad schema desc";
        }
        cpb->set_is_key(cid < nkey);
        if (cid < nkey) {
            cpb->set_aggregation("none");
        } else {
            cpb->set_aggregation(value_aggregation);
        }
        cpb->set_unique_id(cid++);
        cpb->set_name(fs[0]);
        cpb->set_type(fs[1]);
        if (fs[1] == "varchar") {
            cpb->set_length(65535);
        }
        if (fs.size() == 3 && fs[2] == "null") {
            cpb->set_is_nullable(true);
        }
    }
    tspb.set_keys_type(key_type);
    tspb.set_next_column_unique_id(cid);
    tspb.set_num_short_key_columns(nkey);
    for (const auto sort_key_idx : sort_key_idxes) {
        tspb.add_sort_key_idxes(sort_key_idx);
    }
    return std::make_shared<TabletSchema>(tspb);
}

static unique_ptr<Schema> create_schema(const string& desc, int nkey) {
    unique_ptr<Schema> ret;
    Fields fields;
    std::vector<std::string> cs = strings::Split(desc, ",", strings::SkipWhitespace());
    for (int i = 0; i < cs.size(); i++) {
        auto& c = cs[i];
        std::vector<std::string> fs = strings::Split(c, " ", strings::SkipWhitespace());
        if (fs.size() < 2) {
            CHECK(false) << "create_schema bad schema desc";
        }
        ColumnId cid = i;
        string name = fs[0];
        LogicalType type = TYPE_UNKNOWN;
        if (fs[1] == "boolean") {
            type = TYPE_BOOLEAN;
        } else if (fs[1] == "tinyint") {
            type = TYPE_TINYINT;
        } else if (fs[1] == "smallint") {
            type = TYPE_SMALLINT;
        } else if (fs[1] == "int") {
            type = TYPE_INT;
        } else if (fs[1] == "bigint") {
            type = TYPE_BIGINT;
        } else if (fs[1] == "float") {
            type = TYPE_FLOAT;
        } else if (fs[1] == "double") {
            type = TYPE_DOUBLE;
        } else if (fs[1] == "varchar") {
            type = TYPE_VARCHAR;
        } else {
            CHECK(false) << "create_tuple_desc_slots type not support";
        }
        bool nullable = false;
        if (fs.size() == 3 && fs[2] == "null") {
            nullable = true;
        }
        auto fd = new Field(cid, name, type, nullable);
        fd->set_is_key(i < nkey);
        fd->set_aggregate_method(i < nkey ? STORAGE_AGGREGATE_NONE : STORAGE_AGGREGATE_REPLACE);
        fd->set_uid(cid);
        fields.emplace_back(fd);
    }
    ret = std::make_unique<Schema>(std::move(fields));
    return ret;
}

static const std::vector<SlotDescriptor*>* create_tuple_desc_slots(RuntimeState* state, const string& desc,
                                                                   ObjectPool& pool) {
    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;
    std::vector<std::string> cs = strings::Split(desc, ",", strings::SkipWhitespace());
    for (auto& c : cs) {
        std::vector<std::string> fs = strings::Split(c, " ", strings::SkipWhitespace());
        if (fs.size() < 2) {
            CHECK(false) << "create_tuple_desc_slots bad desc";
        }
        LogicalType type = TYPE_UNKNOWN;
        if (fs[1] == "boolean") {
            type = TYPE_BOOLEAN;
        } else if (fs[1] == "tinyint") {
            type = TYPE_TINYINT;
        } else if (fs[1] == "smallint") {
            type = TYPE_SMALLINT;
        } else if (fs[1] == "int") {
            type = TYPE_INT;
        } else if (fs[1] == "bigint") {
            type = TYPE_BIGINT;
        } else if (fs[1] == "float") {
            type = TYPE_FLOAT;
        } else if (fs[1] == "double") {
            type = TYPE_DOUBLE;
        } else if (fs[1] == "varchar") {
            type = TYPE_VARCHAR;
        } else {
            CHECK(false) << "create_tuple_desc_slots type not support";
        }
        bool nullable = false;
        if (fs.size() == 3 && fs[2] == "null") {
            nullable = true;
        }
        tuple_builder.add_slot(TSlotDescriptorBuilder().column_name(fs[0]).type(type).nullable(nullable).build());
    }
    tuple_builder.build(&dtb);
    TDescriptorTable tdesc_tbl = dtb.desc_tbl();
    DescriptorTbl* desc_tbl = nullptr;
    CHECK(DescriptorTbl::create(state, &pool, tdesc_tbl, &desc_tbl, config::vector_chunk_size).ok());
    return &(desc_tbl->get_tuple_descriptor(0)->slots());
}

static shared_ptr<Chunk> gen_chunk(const std::vector<SlotDescriptor*>& slots, size_t size) {
    shared_ptr<Chunk> ret = RuntimeChunkHelper::new_chunk(slots, size);
    auto cols = ret->columns();
    for (int ci = 0; ci < cols.size(); ci++) {
        MutableColumnPtr c = cols[ci]->as_mutable_ptr();
        Datum v;
        string strv;
        for (size_t i = 0; i < size; i++) {
            auto type = slots[ci]->type().type;
            if (type == TYPE_BOOLEAN) {
                v.set_uint8(i % 2);
            } else if (type == TYPE_TINYINT) {
                v.set_int8((i + 1) % 128);
            } else if (type == TYPE_SMALLINT) {
                v.set_int16((i + 2) % 65535);
            } else if (type == TYPE_INT) {
                v.set_int32(i + 3);
            } else if (type == TYPE_BIGINT) {
                v.set_int64(i * 3);
            } else if (type == TYPE_FLOAT) {
                v.set_float(i * 4);
            } else if (type == TYPE_DOUBLE) {
                v.set_double(i * 5);
            } else if (type == TYPE_VARCHAR) {
                strv = StringPrintf("str%d", ci);
                v.set_slice(strv);
            } else {
                CHECK(false) << "gen_chunk type not supported";
            }
            c->append_datum(v);
        }
    }
    return ret;
}

class MemTableTest : public ::testing::Test {
public:
    void MySetUp(const shared_ptr<TabletSchema>& schema, const string& slot_desc, const string& root) {
        MySetUp(schema, create_tuple_desc_slots(&_runtime_state, slot_desc, _obj_pool), root);
    }

    void MySetUp(const shared_ptr<TabletSchema>& schema, const std::vector<SlotDescriptor*>* slots,
                 const string& root) {
        _root_path = root;
        fs::remove_all(_root_path);
        fs::create_directories(_root_path);
        _mem_tracker = std::make_unique<MemTracker>(-1, "root");
        _schema = schema;
        _slots = slots;
        RowsetWriterContext writer_context;
        RowsetId rowset_id;
        rowset_id.init(rand() % 1000000000);
        writer_context.rowset_id = rowset_id;
        writer_context.tablet_id = rand() % 1000000;
        writer_context.tablet_schema_hash = 1111;
        writer_context.partition_id = 10;
        writer_context.rowset_path_prefix = _root_path;
        writer_context.rowset_state = VISIBLE;
        writer_context.tablet_schema = _schema;
        writer_context.version.first = 10;
        writer_context.version.second = 10;
        ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &_writer).ok());
        _mem_table_sink = std::make_unique<MemTableRowsetWriterSink>(_writer.get());
        _vectorized_schema = MemTable::convert_schema(_schema, _slots);
        _mem_table =
                std::make_unique<MemTable>(1, &_vectorized_schema, _slots, _mem_table_sink.get(), _mem_tracker.get());
        ASSERT_TRUE(_mem_table->prepare(PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1).ok());
    }

    void TearDown() override {
        LOG(INFO) << "remove dir " << _root_path;
        fs::remove_all(_root_path);
    }

    std::string _root_path;
    RuntimeState _runtime_state;
    ObjectPool _obj_pool;
    unique_ptr<MemTracker> _mem_tracker;
    shared_ptr<TabletSchema> _schema;
    const std::vector<SlotDescriptor*>* _slots = nullptr;
    unique_ptr<RowsetWriter> _writer;
    unique_ptr<MemTable> _mem_table;
    Schema _vectorized_schema;
    unique_ptr<MemTableRowsetWriterSink> _mem_table_sink;
};

TEST_F(MemTableTest, native_geo_insert_flush_read) {
    const GeoTypeDescriptor geography{GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326};
    const GeoTypeDescriptor geometry{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857};
    const auto geog_type = TypeDescriptor::create_geo_type(TYPE_GEOGRAPHY, geography);
    const auto geom_type = TypeDescriptor::create_geo_type(TYPE_GEOMETRY, geometry);
    auto tablet = std::make_shared<TabletSchema>();
    TabletColumn key(STORAGE_AGGREGATE_NONE, TYPE_INT, false, 0, sizeof(int32_t));
    key.set_name("id");
    key.set_is_key(true);
    tablet->append_column(key);
    tablet->set_sort_key_idxes({0});
    tablet->set_num_short_key_columns(1);

    TDescriptorTableBuilder table_builder;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(TSlotDescriptorBuilder().column_name("id").type(TYPE_INT).build());
    const char* names[] = {"location", "shape"};
    const TypeDescriptor types[] = {geog_type, geom_type};
    for (int i = 0; i < 2; ++i) {
        TabletColumn value(STORAGE_AGGREGATE_NONE, types[i].type, true, i + 1, 0);
        value.set_name(names[i]);
        value.set_geo_descriptor(*types[i].geo_type);
        tablet->append_column(value);
        tuple_builder.add_slot(TSlotDescriptorBuilder().column_name(names[i]).type(types[i]).nullable(true).build());
    }
    tuple_builder.build(&table_builder);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_OK(DescriptorTbl::create(&_runtime_state, &_obj_pool, table_builder.desc_tbl(), &descriptors,
                                    config::vector_chunk_size));
    ASSERT_NO_FATAL_FAILURE(MySetUp(tablet, &descriptors->get_tuple_descriptor(0)->slots(), "./MemTableTestGeo"));

    constexpr size_t rows = 3;
    std::string point(21, '\0'); // Big-endian POINT (1 0).
    point[4] = 1;
    point[5] = 0x3f;
    point[6] = static_cast<char>(0xf0);
    const std::string empty_line("\x01\x02\0\0\0\0\0\0\0", 9); // Little-endian LINESTRING EMPTY.
    auto input = RuntimeChunkHelper::new_chunk(*_slots, rows);
    for (int32_t id : {1, 2, 3}) {
        input->get_column_raw_ptr_by_index(0)->append_datum(Datum(id));
    }
    auto* geog = input->get_column_raw_ptr_by_index(1);
    geog->append_datum(Datum(Slice(point)));
    ASSERT_TRUE(geog->append_nulls(1));
    geog->append_datum(Datum(Slice(empty_line)));
    auto constant_value = ColumnHelper::create_column(geom_type, true);
    constant_value->append_datum(Datum(Slice(empty_line)));
    input->update_column(
            ColumnHelper::move_column(geom_type, true, ConstColumn::create(std::move(constant_value), rows), rows),
            (*_slots)[2]->id());

    const uint32_t indexes[] = {2, 0, 1};
    ASSERT_OK(_mem_table->insert(*input, indexes, 0, rows));
    ASSERT_OK(_mem_table->finalize());
    ASSERT_OK(_mem_table->flush());
    ASSIGN_OR_ABORT(auto rowset, _writer->build());
    ASSERT_EQ(1, rowset->num_segments());
    ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(
                                       Rowset::segment_file_path(_root_path, rowset->rowset_id(), 0)));
    SegmentFooterPB footer;
    ASSERT_OK(Segment::parse_segment_footer(file.get(), &footer, nullptr, nullptr));
    for (int i = 0; i < 2; ++i) {
        EXPECT_EQ(PLAIN_ENCODING, footer.columns(i + 1).encoding());
    }

    OlapReaderStatistics stats;
    RowsetReadOptions options;
    options.stats = &stats;
    options.use_page_cache = false;
    options.chunk_size = 2;
    options.tablet_schema = rowset->rowset_meta()->tablet_schema();
    ASSERT_NE(nullptr, options.tablet_schema);
    const auto schema = ChunkHelper::convert_schema(options.tablet_schema);
    ASSIGN_OR_ABORT(auto scan, rowset->new_iterator(schema, options));
    auto result = ChunkFactory::new_chunk(schema, options.chunk_size);
    size_t rows_read = 0;
    while (true) {
        const Status st = scan->get_next(result.get());
        if (st.is_end_of_file()) {
            EXPECT_EQ(0, result->num_rows());
            break;
        }
        ASSERT_OK(st);
        const size_t chunk_rows = result->num_rows();
        ASSERT_GT(chunk_rows, 0);
        ASSERT_LE(chunk_rows, options.chunk_size);
        ASSERT_LE(chunk_rows, rows - rows_read);
        const auto* keys = result->get_column_raw_ptr_by_index(0);
        for (size_t row = 0; row < chunk_rows; ++row) {
            EXPECT_EQ(static_cast<int32_t>(rows_read + row + 1), keys->get(row).get_int32());
        }
        for (int i = 0; i < 2; ++i) {
            const auto* column = result->get_column_raw_ptr_by_index(i + 1);
            ASSERT_TRUE(column->is_nullable());
            const auto* nullable = down_cast<const NullableColumn*>(column);
            const auto* geo = down_cast<const GeoColumn*>(nullable->data_column_raw_ptr());
            EXPECT_EQ(*types[i].geo_type, geo->descriptor().type);
            for (size_t row = 0; row < chunk_rows; ++row) {
                const size_t ordinal = rows_read + row;
                const bool is_null = i == 0 && ordinal == 1;
                EXPECT_EQ(is_null, nullable->is_null(row));
                if (!is_null) {
                    EXPECT_EQ(Slice(i == 0 && ordinal == 0 ? point : empty_line), geo->get_wkb(row));
                }
            }
        }
        rows_read += chunk_rows;
        result->reset();
    }
    ASSERT_EQ(rows, rows_read);
}

TEST_F(MemTableTest, native_geo_aggregate_flush_read) {
    const GeoTypeDescriptor geography{GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326};
    const GeoTypeDescriptor geometry{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857};
    const GeoTypeDescriptor local_geometry{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY",
                                           std::nullopt};
    const GeoTypeDescriptor descriptors[] = {geography, geography, geometry, local_geometry};
    const StorageAggregateType methods[] = {STORAGE_AGGREGATE_REPLACE, STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL,
                                            STORAGE_AGGREGATE_REPLACE, STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL};
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(AGG_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.add_sort_key_idxes(0);
    schema_pb.set_next_column_unique_id(std::size(descriptors) + 1);
    TabletColumn key(STORAGE_AGGREGATE_NONE, TYPE_INT, false, 0, sizeof(int32_t));
    key.set_name("id");
    key.set_is_key(true);
    key.to_schema_pb(schema_pb.add_column());
    for (size_t i = 0; i < std::size(descriptors); ++i) {
        TabletColumn value(methods[i], i < 2 ? TYPE_GEOGRAPHY : TYPE_GEOMETRY, true, i + 1, 0);
        value.set_name("geo" + std::to_string(i));
        value.set_geo_descriptor(descriptors[i]);
        value.to_schema_pb(schema_pb.add_column());
    }
    auto tablet = std::make_shared<TabletSchema>(schema_pb);
    ASSERT_NO_FATAL_FAILURE(MySetUp(tablet, nullptr, "./MemTableTestGeoAggregate"));

    using namespace std::literals;
    constexpr auto a = "\x01\x01\0\0\0\0\0\0\0\0\0\xf0\x3f\0\0\0\0\0\0\0\x40"sv; // LE POINT (1 2).
    constexpr auto b = "\0\0\0\0\x01\x40\0\0\0\0\0\0\0\x3f\xf0\0\0\0\0\0\0"sv;   // BE POINT (2 1).
    constexpr auto empty = "\0\0\0\0\x02\0\0\0\0"sv;                             // BE LINESTRING EMPTY.
    constexpr std::string_view null;
    const int32_t keys[] = {2, 1, 3, 1, 2, 1, 4, 4};
    const std::string_view values[] = {empty, a, null, b, null, null, null, empty};
    auto input = ChunkFactory::new_chunk(_vectorized_schema, std::size(keys));
    for (size_t row = 0; row < std::size(keys); ++row) {
        input->get_column_raw_ptr_by_index(0)->append_datum(Datum(keys[row]));
        for (size_t i = 1; i < input->num_columns(); ++i) {
            const auto wkb = values[row];
            input->get_column_raw_ptr_by_index(i)->append_datum(wkb.empty() ? Datum() : Datum(Slice(wkb)));
        }
    }
    const uint32_t indexes[] = {0, 1, 2, 3, 4, 5, 6, 7};
    ASSERT_OK(_mem_table->insert(*input, indexes, 0, 4));
    ASSERT_OK(_mem_table->insert(*input, indexes, 4, 4));
    ASSERT_OK(_mem_table->finalize());
    ASSERT_OK(_mem_table->flush());

    ASSIGN_OR_ABORT(auto rowset, _writer->build());
    ASSERT_EQ(4, rowset->num_rows());
    ASSERT_EQ(1, rowset->num_segments());
    OlapReaderStatistics stats;
    RowsetReadOptions options;
    options.stats = &stats;
    options.use_page_cache = false;
    options.tablet_schema = rowset->rowset_meta()->tablet_schema();
    ASSERT_NE(nullptr, options.tablet_schema);
    ASSERT_EQ(AGG_KEYS, options.tablet_schema->keys_type());
    const auto schema = ChunkHelper::convert_schema(options.tablet_schema);
    ASSIGN_OR_ABORT(auto scan, rowset->new_iterator(schema, options));
    DeferOp close([&] { scan->close(); });
    auto result = ChunkFactory::new_chunk(schema, scan->chunk_size());

    ASSERT_OK(scan->get_next(result.get()));
    const std::string_view expected[][2] = {{null, b}, {null, empty}, {null, null}, {empty, empty}};
    ASSERT_EQ(std::size(expected), result->num_rows());
    ASSERT_EQ(std::size(descriptors) + 1, result->num_columns());
    for (size_t i = 0; i < std::size(descriptors); ++i) {
        SCOPED_TRACE(i);
        EXPECT_EQ(methods[i], schema.field(i + 1)->aggregate_method());
        const auto* column = dynamic_cast<const NullableColumn*>(result->get_column_raw_ptr_by_index(i + 1));
        ASSERT_NE(nullptr, column);
        const auto* geo = dynamic_cast<const GeoColumn*>(column->data_column_raw_ptr());
        ASSERT_NE(nullptr, geo);
        EXPECT_EQ(descriptors[i], geo->descriptor().type);
        for (size_t row = 0; row < result->num_rows(); ++row) {
            SCOPED_TRACE(row);
            const auto wkb = expected[row][methods[i] == STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL];
            EXPECT_EQ(wkb.empty(), column->is_null(row));
            if (!wkb.empty()) {
                EXPECT_EQ(wkb, static_cast<std::string_view>(geo->get_wkb(row)));
            }
        }
    }
    for (size_t row = 0; row < result->num_rows(); ++row) {
        EXPECT_EQ(static_cast<int32_t>(row + 1), result->get_column_raw_ptr_by_index(0)->get(row).get_int32());
    }
    result->reset();
    EXPECT_TRUE(scan->get_next(result.get()).is_end_of_file());
    EXPECT_EQ(0, result->num_rows());
}

TEST_F(MemTableTest, testDupKeysInsertFlushRead) {
    const string path = "./MemTableTest_testDupKeysInsertFlushRead";
    MySetUp(create_tablet_schema("pk int,name varchar,pv int", 1, KeysType::DUP_KEYS), "pk int,name varchar,pv int",
            path);
    const size_t n = 3000;
    auto pchunk = gen_chunk(*_slots, n);
    vector<uint32_t> indexes;
    indexes.reserve(n);
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    std::shuffle(indexes.begin(), indexes.end(), std::mt19937(std::random_device()()));
    auto res = _mem_table->insert(*pchunk, indexes.data(), 0, indexes.size());
    ASSERT_TRUE(res.ok());
    ASSERT_TRUE(_mem_table->finalize().ok());
    ASSERT_OK(_mem_table->flush());
    RowsetSharedPtr rowset = *_writer->build();
    unique_ptr<Schema> read_schema = create_schema("pk int", 1);
    OlapReaderStatistics stats;
    RowsetReadOptions rs_opts;
    rs_opts.sorted = false;
    rs_opts.use_page_cache = false;
    rs_opts.stats = &stats;
    auto itr = rowset->new_iterator(*read_schema, rs_opts);
    ASSERT_TRUE(itr.ok()) << itr.status().to_string();
    ChunkPtr chunk = ChunkFactory::new_chunk(*read_schema, 4096);
    size_t pkey_read = 0;
    while (true) {
        Status st = (*itr)->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        auto column = chunk->get_column_by_name("pk");
        int last_value = 0;
        for (size_t i = 0; i < column->size(); i++) {
            int new_value = column->get(i).get_int32();
            ASSERT_LE(last_value, new_value);
            last_value = new_value;
        }
        pkey_read += chunk->num_rows();
        chunk->reset();
    }
    ASSERT_EQ(n, pkey_read);
}

TEST_F(MemTableTest, testUniqKeysInsertFlushRead) {
    const string path = "./MemTableTest_testUniqKeysInsertFlushRead";
    MySetUp(create_tablet_schema("pk int,name varchar,pv int", 1, KeysType::UNIQUE_KEYS), "pk int,name varchar,pv int",
            path);
    const size_t n = 1000;
    auto pchunk = gen_chunk(*_slots, n);
    vector<uint32_t> indexes;
    indexes.reserve(2 * n);
    // double input data, then test uniq key's deduplicate effect
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    std::shuffle(indexes.begin(), indexes.end(), std::mt19937(std::random_device()()));
    auto res = _mem_table->insert(*pchunk, indexes.data(), 0, indexes.size());
    ASSERT_TRUE(res.ok());
    ASSERT_TRUE(_mem_table->finalize().ok());
    ASSERT_OK(_mem_table->flush());
    RowsetSharedPtr rowset = *_writer->build();
    unique_ptr<Schema> read_schema = create_schema("pk int", 1);
    OlapReaderStatistics stats;
    RowsetReadOptions rs_opts;
    rs_opts.sorted = false;
    rs_opts.use_page_cache = false;
    rs_opts.stats = &stats;
    auto itr = rowset->new_iterator(*read_schema, rs_opts);
    ChunkPtr chunk = ChunkFactory::new_chunk(*read_schema, 4096);
    size_t pkey_read = 0;
    while (true) {
        Status st = (*itr)->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        auto column = chunk->get_column_by_name("pk");
        int last_value = 0;
        for (size_t i = 0; i < column->size(); i++) {
            int new_value = column->get(i).get_int32();
            ASSERT_LE(last_value, new_value);
            last_value = new_value;
        }
        pkey_read += chunk->num_rows();
        chunk->reset();
    }
    ASSERT_EQ(n, pkey_read);
}

TEST_F(MemTableTest, testPrimaryKeysWithDeletes) {
    const string path = "./MemTableTest_testPrimaryKeysWithDeletes";
    MySetUp(create_tablet_schema("pk bigint,v1 int", 1, KeysType::PRIMARY_KEYS), "pk bigint,v1 int,__op tinyint", path);
    const size_t n = 1000;
    shared_ptr<Chunk> chunk = RuntimeChunkHelper::new_chunk(*_slots, n);
    for (int i = 0; i < n; i++) {
        Datum v;
        v.set_int64(i);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(v);
        v.set_int32(i * 3);
        chunk->get_column_raw_ptr_by_index(1)->append_datum(v);
        v.set_int8(i % 5 == 0 ? TOpType::DELETE : TOpType::UPSERT);
        chunk->get_column_raw_ptr_by_index(2)->append_datum(v);
    }
    vector<uint32_t> indexes;
    indexes.reserve(n);
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    std::shuffle(indexes.begin(), indexes.end(), std::mt19937(std::random_device()()));
    auto res = _mem_table->insert(*chunk, indexes.data(), 0, indexes.size());
    ASSERT_TRUE(res.ok());
    ASSERT_TRUE(_mem_table->finalize().ok());
    ASSERT_OK(_mem_table->flush());
    RowsetSharedPtr rowset = *_writer->build();
    EXPECT_EQ(1, rowset->rowset_meta()->get_num_delete_files());
}

TEST_F(MemTableTest, testPrimaryKeysNullableSortKey) {
    const string path = "./MemTableTest_testPrimaryKeysNullableSortKey";
    auto tablet_schema = create_tablet_schema("pk bigint,v1 int, v2 tinyint null", 1, KeysType::PRIMARY_KEYS, {2});
    MySetUp(tablet_schema, "pk bigint,v1 int, v2 tinyint null", path);
    const size_t n = 10;
    shared_ptr<Chunk> chunk = RuntimeChunkHelper::new_chunk(*_slots, n);
    for (int i = 0; i < n; i++) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(static_cast<int64_t>(i)));
        chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(n - 1 - i)));
        if (i % 2) {
            chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(static_cast<int8_t>(i)));
        } else {
            chunk->get_column_raw_ptr_by_index(2)->append_nulls(1);
        }
    }
    vector<uint32_t> indexes;
    indexes.reserve(n);
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    std::shuffle(indexes.begin(), indexes.end(), std::mt19937(std::random_device()()));
    auto res = _mem_table->insert(*chunk, indexes.data(), 0, indexes.size());
    ASSERT_TRUE(res.ok());
    ASSERT_TRUE(_mem_table->finalize().ok());
    ASSERT_OK(_mem_table->flush());
    RowsetSharedPtr rowset = *_writer->build();

    shared_ptr<Chunk> expected_chunk = RuntimeChunkHelper::new_chunk(*_slots, n);
    for (int i = 0; i < n / 2; i++) {
        expected_chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(static_cast<int64_t>(2 * i)));
        expected_chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(n - 1 - 2 * i)));
        expected_chunk->get_column_raw_ptr_by_index(2)->append_nulls(1);
    }

    for (int i = 0; i < n / 2; i++) {
        expected_chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(static_cast<int64_t>(2 * i + 1)));
        expected_chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(n - 2 - 2 * i)));
        expected_chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(static_cast<int8_t>(2 * i + 1)));
    }

    Schema read_schema = ChunkHelper::convert_schema(tablet_schema);
    OlapReaderStatistics stats;
    RowsetReadOptions rs_opts;
    rs_opts.sorted = false;
    rs_opts.use_page_cache = false;
    rs_opts.stats = &stats;
    auto itr = rowset->new_iterator(read_schema, rs_opts);
    ChunkPtr read_chunk = ChunkFactory::new_chunk(read_schema, 4096);
    size_t pkey_read = 0;
    while (true) {
        Status st = (*itr)->get_next(read_chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        for (auto i = 0; i < read_chunk->num_rows(); ++i) {
            EXPECT_EQ(expected_chunk->get(pkey_read + i).compare((*itr)->schema(), read_chunk->get(i)), 0);
        }
        pkey_read += read_chunk->num_rows();
        read_chunk->reset();
    }
    ASSERT_EQ(n, pkey_read);
}

TEST_F(MemTableTest, testPrimaryKeysSizeLimitSinglePK) {
    const string path = "./MemTableTest_testPrimaryKeysSizeLimitSinglePK";
    MySetUp(create_tablet_schema("pk varchar,v1 int", 1, KeysType::PRIMARY_KEYS), "pk varchar,v1 int,__op tinyint",
            path);
    const size_t n = 1000;
    shared_ptr<Chunk> chunk = RuntimeChunkHelper::new_chunk(*_slots, n);
    string tmpstr(128, 's');
    tmpstr[tmpstr.size() - 1] = '\0';
    for (int i = 0; i < n; i++) {
        Datum v;
        v.set_slice(tmpstr);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(v);
        v.set_int32(i * 3);
        chunk->get_column_raw_ptr_by_index(1)->append_datum(v);
        v.set_int8(i % 5 == 0 ? TOpType::DELETE : TOpType::UPSERT);
        chunk->get_column_raw_ptr_by_index(2)->append_datum(v);
    }
    vector<uint32_t> indexes;
    indexes.reserve(n);
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    std::shuffle(indexes.begin(), indexes.end(), std::mt19937(std::random_device()()));
    auto res = _mem_table->insert(*chunk, indexes.data(), 0, indexes.size());
    ASSERT_TRUE(res.ok());
    ASSERT_TRUE(_mem_table->finalize().ok());
}

TEST_F(MemTableTest, testPrimaryKeysSizeLimitCompositePK) {
    const string path = "./MemTableTest_testPrimaryKeysSizeLimitCompositePK";
    MySetUp(create_tablet_schema("pk int, pk varchar, pk smallint, pk boolean,v1 int", 4, KeysType::PRIMARY_KEYS),
            "pk int, pk varchar, pk smallint, pk boolean ,v1 int,__op tinyint", path);
    const size_t n = 1000;
    shared_ptr<Chunk> chunk = RuntimeChunkHelper::new_chunk(*_slots, n);
    string tmpstr(121, 's');
    tmpstr[tmpstr.size() - 1] = '\0';
    for (int i = 0; i < n; i++) {
        Datum v;
        v.set_int32(42);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(v);
        v.set_slice(tmpstr);
        chunk->get_column_raw_ptr_by_index(1)->append_datum(v);
        v.set_int16(42);
        chunk->get_column_raw_ptr_by_index(2)->append_datum(v);
        v.set_uint8(1);
        chunk->get_column_raw_ptr_by_index(3)->append_datum(v);
        v.set_int32(i * 3);
        chunk->get_column_raw_ptr_by_index(4)->append_datum(v);
        v.set_int8(i % 5 == 0 ? TOpType::DELETE : TOpType::UPSERT);
        chunk->get_column_raw_ptr_by_index(5)->append_datum(v);
    }
    vector<uint32_t> indexes;
    indexes.reserve(n);
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    std::shuffle(indexes.begin(), indexes.end(), std::mt19937(std::random_device()()));
    auto res = _mem_table->insert(*chunk, indexes.data(), 0, indexes.size());
    ASSERT_TRUE(res.ok());
    ASSERT_FALSE(_mem_table->finalize().ok());
}

TEST_F(MemTableTest, testWriteBufferRowLimit) {
    const string path = "./MemTableTest_testWriteBufferRowLimit";
    MySetUp(create_tablet_schema("pk int,name varchar,pv int", 1, KeysType::PRIMARY_KEYS), "pk int,name varchar,pv int",
            path);
    // A load passes the same chunk to every tablet it covers and picks each tablet's rows with a window
    // of `indexes`. Lay the indexes out that way for 4 tablets and feed all 4 windows to one memtable, so
    // it holds every row exactly once and the row count it reports can be checked exactly.
    const uint32_t n = 1000;
    const uint32_t num_windows = 4;
    const uint32_t window_rows = n / num_windows;
    auto pchunk = gen_chunk(*_slots, n);
    vector<uint32_t> indexes;
    indexes.reserve(n);
    for (uint32_t w = 0; w < num_windows; w++) {
        for (uint32_t i = w; i < n; i += num_windows) {
            indexes.emplace_back(i);
        }
    }
    _mem_table->set_write_buffer_row(n);
    struct Expected {
        size_t buffered_rows;
        bool full;
    };
    const Expected expected[num_windows] = {{250, false}, {500, false}, {750, false}, {1000, true}};
    for (uint32_t w = 0; w < num_windows; w++) {
        auto res = _mem_table->insert(*pchunk, indexes.data(), w * window_rows, window_rows);
        ASSERT_TRUE(res.ok()) << res.status();
        ASSERT_EQ(expected[w].buffered_rows, _mem_table->write_buffer_rows()) << "window " << w;
        ASSERT_EQ(expected[w].full, res.value()) << "window " << w;
    }
}

// A load whose slots were planned against one version of the table schema and whose write schema against the
// next, a fast ADD COLUMN having committed in between: the write schema has a column no slot fills. insert()
// would leave that column empty while the others fill up, and the sort at flush would read rows it does not
// have (SIGSEGV). prepare() must refuse such a load and accept a consistent one.
TEST_F(MemTableTest, testPrepareRejectsSlotsThatMissAWriteSchemaColumn) {
    MemTracker mem_tracker(-1, "root");
    const std::vector<SlotDescriptor*>* slots =
            create_tuple_desc_slots(&_runtime_state, "pk int,name varchar,pv int", _obj_pool);
    for (KeysType keys_type : {KeysType::DUP_KEYS, KeysType::AGG_KEYS, KeysType::UNIQUE_KEYS}) {
        auto added_column = create_tablet_schema("pk int,name varchar,pv int,extra int", 1, keys_type);
        Schema added_column_schema = MemTable::convert_schema(added_column, slots);
        MemTable mismatched(1, &added_column_schema, slots, nullptr, &mem_tracker);
        Status st = mismatched.prepare(PrimaryKeyEncodingType::PK_ENCODING_TYPE_NONE);
        ASSERT_TRUE(st.is_internal_error()) << static_cast<int>(keys_type) << ": " << st;
        ASSERT_NE(std::string::npos, st.message().find("the load carries 3 columns but its write schema has 4")) << st;

        auto same_columns = create_tablet_schema("pk int,name varchar,pv int", 1, keys_type);
        Schema same_columns_schema = MemTable::convert_schema(same_columns, slots);
        MemTable consistent(1, &same_columns_schema, slots, nullptr, &mem_tracker);
        ASSERT_OK(consistent.prepare(PrimaryKeyEncodingType::PK_ENCODING_TYPE_NONE));
    }

    // The "__op" slot of a primary key load has a memtable column of its own.
    const std::vector<SlotDescriptor*>* slots_with_op =
            create_tuple_desc_slots(&_runtime_state, "pk int,name varchar,pv int,__op tinyint", _obj_pool);
    auto primary_key = create_tablet_schema("pk int,name varchar,pv int", 1, KeysType::PRIMARY_KEYS);
    Schema primary_key_schema = MemTable::convert_schema(primary_key, slots_with_op);
    MemTable with_op(1, &primary_key_schema, slots_with_op, nullptr, &mem_tracker);
    ASSERT_OK(with_op.prepare(PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
}

// Records what a memtable flushes.
class RecordingMemTableSink : public MemTableSink {
public:
    Status flush_chunk(const Chunk& chunk, SegmentPB* seg_info, bool eos, int64_t* flush_data_size,
                       int64_t slot_idx) override {
        ++num_flushes;
        flushed_rows = chunk.num_rows();
        flushed_columns = chunk.num_columns();
        return Status::OK();
    }
    Status flush_chunk_with_deletes(const Chunk& upserts, const Column& deletes, SegmentPB* seg_info, bool eos,
                                    int64_t* flush_data_size, int64_t slot_idx) override {
        return flush_chunk(upserts, seg_info, eos, flush_data_size, slot_idx);
    }
    Status set_segment_schema(std::shared_ptr<const TabletSchema> schema) override {
        segment_schema = std::move(schema);
        return Status::OK();
    }
    int64_t txn_id() override { return 0; }
    int64_t tablet_id() override { return 1; }

    int num_flushes = 0;
    size_t flushed_rows = 0;
    size_t flushed_columns = 0;
    std::shared_ptr<const TabletSchema> segment_schema;
};

// Flexible partial update: a memtable owns the columns it holds, and its writer keeps only those of its latest
// memtable. widen() frees the columns the memtable held, and the memtable keeps the columns it holds through its
// flush, when nothing else holds them, until it is destroyed.
TEST_F(MemTableTest, testFlexibleMemTableOwnsItsColumns) {
    constexpr int64_t kTxnId = 7340001;
    MemTracker mem_tracker(-1, "root");
    // The write schema of a flexible load ends with "__cset__", and the memtable schema adds "__op".
    auto tablet_schema =
            create_tablet_schema("pk int,v1 int null,v2 int null,__cset__ smallint", 1, KeysType::PRIMARY_KEYS);
    const std::vector<SlotDescriptor*>* slots = create_tuple_desc_slots(
            &_runtime_state, "pk int,v1 int null,v2 int null,__cset__ smallint,__op tinyint", _obj_pool);
    Schema memtable_schema = MemTable::convert_schema(tablet_schema, slots);
    ASSERT_EQ(5, memtable_schema.num_fields());
    auto dict = FlexiblePartialUpdateRegistry::instance()->retain(kTxnId);
    DeferOp release([&]() { FlexiblePartialUpdateRegistry::instance()->release(kTxnId); });
    FlexibleRowMerger merger(kTxnId, memtable_schema, 3, 4);

    // The columns for `fields` of the memtable schema, as the writer makes them.
    auto make_columns = [&](const std::vector<uint32_t>& fields) {
        auto columns = std::make_shared<MemTable::FlexibleColumns>();
        columns->fields = fields;
        columns->schema = std::make_unique<Schema>(&memtable_schema, fields);
        std::vector<int32_t> segment_columns;
        for (uint32_t f : fields) {
            columns->slots.push_back((*slots)[f]);
            if (f < tablet_schema->num_columns()) {
                segment_columns.push_back(static_cast<int32_t>(f));
            }
        }
        columns->segment_schema = TabletSchema::create(tablet_schema, segment_columns);
        return columns;
    };
    // A load chunk with every slot: a row per key, which declares v1 or no value column.
    auto load_chunk = [&](const std::vector<int32_t>& keys, bool declares_v1) {
        std::vector<std::string> names{"pk"};
        if (declares_v1) {
            names.emplace_back("v1");
        }
        const auto set_id = static_cast<int16_t>(dict->intern(names));
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*slots, keys.size());
        for (int32_t key : keys) {
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(key));
            if (declares_v1) {
                chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(key * 10));
            } else {
                chunk->get_column_raw_ptr_by_index(1)->append_nulls(1);
            }
            chunk->get_column_raw_ptr_by_index(2)->append_nulls(1);
            chunk->get_column_raw_ptr_by_index(3)->append_datum(Datum(set_id));
            chunk->get_column_raw_ptr_by_index(4)->append_datum(Datum(static_cast<int8_t>(TOpType::UPSERT)));
        }
        return chunk;
    };
    const std::vector<uint32_t> indexes{0, 1};

    // pk, "__cset__" and "__op".
    auto narrow = make_columns({0, 3, 4});
    std::weak_ptr<const MemTable::FlexibleColumns> narrow_alive = narrow;
    RecordingMemTableSink sink;
    auto mem_table = std::make_unique<MemTable>(1, narrow->schema.get(), &narrow->slots, &sink, &mem_tracker);
    mem_table->set_flexible_row_merger(&merger, std::move(narrow));
    ASSERT_OK(mem_table->prepare(PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
    ASSERT_OK(mem_table->insert(*load_chunk({1, 2}, false), indexes.data(), 0, 2).status());
    EXPECT_FALSE(narrow_alive.expired());

    // A row declares v1: the memtable widens, and the columns it held go.
    auto wider = make_columns({0, 1, 3, 4});
    std::weak_ptr<const MemTable::FlexibleColumns> wider_alive = wider;
    ASSERT_OK(mem_table->widen(std::move(wider)));
    EXPECT_TRUE(narrow_alive.expired());
    ASSERT_OK(mem_table->insert(*load_chunk({2, 3}, true), indexes.data(), 0, 2).status());

    // Only the memtable holds its columns, as when its writer has moved on to wider ones.
    ASSERT_OK(mem_table->finalize());
    ASSERT_OK(mem_table->flush());
    EXPECT_FALSE(wider_alive.expired());
    // Keys 1, 2 and 3, with pk, v1 and "__cset__".
    EXPECT_EQ(1, sink.num_flushes);
    EXPECT_EQ(3, sink.flushed_rows);
    EXPECT_EQ(3, sink.flushed_columns);
    ASSERT_NE(nullptr, sink.segment_schema);
    EXPECT_EQ(3, sink.segment_schema->num_columns());
    mem_table.reset();
    EXPECT_TRUE(wider_alive.expired());
}

// Keeps a copy of what a memtable flushes.
class CapturingMemTableSink : public MemTableSink {
public:
    Status flush_chunk(const Chunk& chunk, SegmentPB* seg_info, bool eos, int64_t* flush_data_size,
                       int64_t slot_idx) override {
        flushed = chunk.clone_unique();
        return Status::OK();
    }
    Status flush_chunk_with_deletes(const Chunk& upserts, const Column& deletes, SegmentPB* seg_info, bool eos,
                                    int64_t* flush_data_size, int64_t slot_idx) override {
        num_deletes = deletes.size();
        return flush_chunk(upserts, seg_info, eos, flush_data_size, slot_idx);
    }
    int64_t txn_id() override { return 0; }
    int64_t tablet_id() override { return 1; }

    ChunkPtr flushed;
    size_t num_deletes = 0;
};

// Primary key, unique and aggregate memtables skip the aggregation when no two rows share a key: the flushed rows
// are the inserted ones, sorted, with every value as inserted. When keys repeat, they aggregate as before.
class MemTableUniqueKeysTest : public ::testing::Test {
protected:
    // Inserts the rows of `chunk` in the order of `indexes`, then finalizes and flushes the memtable.
    Status insert_and_flush(const shared_ptr<TabletSchema>& tablet_schema, const std::vector<SlotDescriptor*>* slots,
                            const Chunk& chunk, const vector<uint32_t>& indexes, const string& merge_condition = "") {
        _mem_table.reset();
        _schema = MemTable::convert_schema(tablet_schema, slots);
        _mem_table = std::make_unique<MemTable>(1, &_schema, slots, &_sink, merge_condition, &_mem_tracker);
        RETURN_IF_ERROR(_mem_table->prepare(PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
        RETURN_IF_ERROR(_mem_table->insert(chunk, indexes.data(), 0, indexes.size()).status());
        RETURN_IF_ERROR(_mem_table->finalize());
        return _mem_table->flush();
    }

    static vector<uint32_t> shuffled(size_t n) {
        vector<uint32_t> indexes(n);
        std::iota(indexes.begin(), indexes.end(), 0);
        std::shuffle(indexes.begin(), indexes.end(), std::mt19937(42));
        return indexes;
    }

    RuntimeState _runtime_state;
    ObjectPool _obj_pool;
    MemTracker _mem_tracker{-1, "root"};
    CapturingMemTableSink _sink;
    Schema _schema;
    unique_ptr<MemTable> _mem_table;
};

TEST_F(MemTableUniqueKeysTest, primary_keys_without_duplicates_skip_aggregation) {
    auto tablet_schema = create_tablet_schema("pk bigint,v1 int null,v2 varchar", 1, KeysType::PRIMARY_KEYS);
    auto slots = create_tuple_desc_slots(&_runtime_state, "pk bigint,v1 int null,v2 varchar,__op tinyint", _obj_pool);
    const size_t n = 1000;
    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*slots, n);
    for (int64_t i = 0; i < n; i++) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
        if (i % 7 == 0) {
            chunk->get_column_raw_ptr_by_index(1)->append_nulls(1);
        } else {
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(i * 3)));
        }
        std::string v2 = "v" + std::to_string(i);
        Datum v2_datum;
        v2_datum.set_slice(v2);
        chunk->get_column_raw_ptr_by_index(2)->append_datum(v2_datum);
        chunk->get_column_raw_ptr_by_index(3)->append_datum(
                Datum(static_cast<int8_t>(i % 5 == 0 ? TOpType::DELETE : TOpType::UPSERT)));
    }
    ASSERT_OK(insert_and_flush(tablet_schema, slots, *chunk, shuffled(n)));

    EXPECT_EQ(0, _mem_table->get_stat().agg_count.load());
    EXPECT_EQ(n, _mem_table->write_buffer_rows());
    EXPECT_EQ(n / 5, _sink.num_deletes);
    ASSERT_NE(nullptr, _sink.flushed);
    ASSERT_EQ(3, _sink.flushed->num_columns());
    ASSERT_EQ(n - n / 5, _sink.flushed->num_rows());
    int64_t last = -1;
    for (size_t r = 0; r < _sink.flushed->num_rows(); r++) {
        int64_t pk = _sink.flushed->get_column_by_index(0)->get(r).get_int64();
        EXPECT_LT(last, pk);
        EXPECT_NE(0, pk % 5);
        last = pk;
        Datum v1 = _sink.flushed->get_column_by_index(1)->get(r);
        if (pk % 7 == 0) {
            EXPECT_TRUE(v1.is_null());
        } else {
            EXPECT_EQ(pk * 3, v1.get_int32());
        }
        EXPECT_EQ("v" + std::to_string(pk), _sink.flushed->get_column_by_index(2)->get(r).get_slice().to_string());
    }
}

TEST_F(MemTableUniqueKeysTest, primary_keys_with_duplicates_keep_the_last_row) {
    auto tablet_schema = create_tablet_schema("pk bigint,v1 int null", 1, KeysType::PRIMARY_KEYS);
    auto slots = create_tuple_desc_slots(&_runtime_state, "pk bigint,v1 int null,__op tinyint", _obj_pool);
    const size_t n = 1000;
    // Rows [0, n) have keys [0, n); row n is a second row of key 500, inserted after the first.
    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*slots, n + 1);
    for (int64_t i = 0; i <= n; i++) {
        int64_t pk = i < n ? i : 500;
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(pk));
        chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(i)));
        chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(static_cast<int8_t>(TOpType::UPSERT)));
    }
    auto indexes = shuffled(n);
    indexes.push_back(n);
    ASSERT_OK(insert_and_flush(tablet_schema, slots, *chunk, indexes));

    EXPECT_EQ(1, _mem_table->get_stat().agg_count.load());
    EXPECT_EQ(n, _mem_table->write_buffer_rows());
    ASSERT_EQ(n, _sink.flushed->num_rows());
    for (size_t r = 0; r < n; r++) {
        int64_t pk = _sink.flushed->get_column_by_index(0)->get(r).get_int64();
        EXPECT_EQ(static_cast<int64_t>(r), pk);
        EXPECT_EQ(pk == 500 ? static_cast<int32_t>(n) : static_cast<int32_t>(pk),
                  _sink.flushed->get_column_by_index(1)->get(r).get_int32());
    }
}

TEST_F(MemTableUniqueKeysTest, primary_keys_with_merge_condition) {
    auto tablet_schema = create_tablet_schema("pk bigint,v1 int", 1, KeysType::PRIMARY_KEYS);
    auto slots = create_tuple_desc_slots(&_runtime_state, "pk bigint,v1 int,__op tinyint", _obj_pool);
    const size_t n = 100;
    auto make_chunk = [&](size_t rows, int8_t op) {
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*slots, rows);
        for (int64_t i = 0; i < rows; i++) {
            // Two rows per key when rows > n: the first one has the larger v1.
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i % static_cast<int64_t>(n)));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(rows - i)));
            chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(op));
        }
        return chunk;
    };

    // Unique keys: every row is flushed as it is.
    ASSERT_OK(insert_and_flush(tablet_schema, slots, *make_chunk(n, TOpType::UPSERT), shuffled(n), "v1"));
    EXPECT_EQ(0, _mem_table->get_stat().agg_count.load());
    ASSERT_EQ(n, _sink.flushed->num_rows());
    for (size_t r = 0; r < n; r++) {
        EXPECT_EQ(static_cast<int64_t>(r), _sink.flushed->get_column_by_index(0)->get(r).get_int64());
        EXPECT_EQ(static_cast<int32_t>(n - r), _sink.flushed->get_column_by_index(1)->get(r).get_int32());
    }

    // Repeated keys: the row with the larger v1 wins, though it was inserted first.
    vector<uint32_t> indexes(2 * n);
    std::iota(indexes.begin(), indexes.end(), 0);
    ASSERT_OK(insert_and_flush(tablet_schema, slots, *make_chunk(2 * n, TOpType::UPSERT), indexes, "v1"));
    EXPECT_EQ(1, _mem_table->get_stat().agg_count.load());
    ASSERT_EQ(n, _sink.flushed->num_rows());
    for (size_t r = 0; r < n; r++) {
        EXPECT_EQ(static_cast<int64_t>(r), _sink.flushed->get_column_by_index(0)->get(r).get_int64());
        EXPECT_EQ(static_cast<int32_t>(2 * n - r), _sink.flushed->get_column_by_index(1)->get(r).get_int32());
    }

    // A delete with a merge condition is still rejected when keys are unique.
    auto st = insert_and_flush(tablet_schema, slots, *make_chunk(n, TOpType::DELETE), shuffled(n), "v1");
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.message().find("delete with condition column")) << st;
}

// Without parallel finalize, a full memtable merges while inserting, and finalize() sorts and aggregates the merged
// rows again. That last pass also skips the aggregation when no key repeats across the merges.
TEST_F(MemTableUniqueKeysTest, primary_keys_merged_while_inserting) {
    const bool parallel_finalize = config::enable_parallel_memtable_finalize;
    config::enable_parallel_memtable_finalize = false;
    DeferOp restore([&]() { config::enable_parallel_memtable_finalize = parallel_finalize; });
    auto tablet_schema = create_tablet_schema("pk bigint,v1 int", 1, KeysType::PRIMARY_KEYS);
    auto slots = create_tuple_desc_slots(&_runtime_state, "pk bigint,v1 int,__op tinyint", _obj_pool);
    const size_t n = 300;
    // Three batches of n rows. `repeat`: every batch has keys [0, n), and v1 tells the batches apart; otherwise
    // batch b has keys [b * n, (b + 1) * n).
    auto insert_batches = [&](bool repeat) -> Status {
        _mem_table.reset();
        _schema = MemTable::convert_schema(tablet_schema, slots);
        _mem_table = std::make_unique<MemTable>(1, &_schema, slots, &_sink, &_mem_tracker);
        RETURN_IF_ERROR(_mem_table->prepare(PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
        // Full after every batch, so each insert merges.
        _mem_table->set_write_buffer_row(n);
        for (int64_t b = 0; b < 3; b++) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*slots, n);
            for (int64_t i = 0; i < n; i++) {
                chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(repeat ? i : b * n + i));
                chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(b * 1000 + i)));
                chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(static_cast<int8_t>(TOpType::UPSERT)));
            }
            auto indexes = shuffled(n);
            RETURN_IF_ERROR(_mem_table->insert(*chunk, indexes.data(), 0, n).status());
        }
        RETURN_IF_ERROR(_mem_table->finalize());
        return _mem_table->flush();
    };

    // Unique keys: three merges while inserting, and the final pass keeps the sorted rows.
    ASSERT_OK(insert_batches(false));
    EXPECT_EQ(3, _mem_table->get_stat().agg_count.load());
    ASSERT_EQ(3 * n, _sink.flushed->num_rows());
    for (size_t r = 0; r < 3 * n; r++) {
        EXPECT_EQ(static_cast<int64_t>(r), _sink.flushed->get_column_by_index(0)->get(r).get_int64());
        EXPECT_EQ(static_cast<int32_t>(r / n * 1000 + r % n),
                  _sink.flushed->get_column_by_index(1)->get(r).get_int32());
    }

    // Repeated keys: the final pass aggregates, and the row of the last batch wins.
    ASSERT_OK(insert_batches(true));
    EXPECT_EQ(4, _mem_table->get_stat().agg_count.load());
    ASSERT_EQ(n, _sink.flushed->num_rows());
    for (size_t r = 0; r < n; r++) {
        EXPECT_EQ(static_cast<int64_t>(r), _sink.flushed->get_column_by_index(0)->get(r).get_int64());
        EXPECT_EQ(static_cast<int32_t>(2000 + r), _sink.flushed->get_column_by_index(1)->get(r).get_int32());
    }
}

TEST_F(MemTableUniqueKeysTest, aggregate_keys) {
    auto tablet_schema = create_tablet_schema("k int,v bigint null", 1, KeysType::AGG_KEYS, {}, "sum");
    auto slots = create_tuple_desc_slots(&_runtime_state, "k int,v bigint null", _obj_pool);
    const size_t n = 1000;
    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*slots, n);
    for (int32_t i = 0; i < n; i++) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
        if (i % 3 == 0) {
            chunk->get_column_raw_ptr_by_index(1)->append_nulls(1);
        } else {
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int64_t>(i)));
        }
    }

    // Unique keys: every value is flushed as it is, NULL included.
    ASSERT_OK(insert_and_flush(tablet_schema, slots, *chunk, shuffled(n)));
    EXPECT_EQ(0, _mem_table->get_stat().agg_count.load());
    ASSERT_EQ(n, _sink.flushed->num_rows());
    for (int32_t r = 0; r < n; r++) {
        EXPECT_EQ(r, _sink.flushed->get_column_by_index(0)->get(r).get_int32());
        Datum v = _sink.flushed->get_column_by_index(1)->get(r);
        if (r % 3 == 0) {
            EXPECT_TRUE(v.is_null());
        } else {
            EXPECT_EQ(r, v.get_int64());
        }
    }

    // Every row twice: the values of a key add up.
    vector<uint32_t> indexes = shuffled(n);
    auto again = shuffled(n);
    indexes.insert(indexes.end(), again.begin(), again.end());
    ASSERT_OK(insert_and_flush(tablet_schema, slots, *chunk, indexes));
    EXPECT_EQ(1, _mem_table->get_stat().agg_count.load());
    ASSERT_EQ(n, _sink.flushed->num_rows());
    for (int32_t r = 0; r < n; r++) {
        EXPECT_EQ(r, _sink.flushed->get_column_by_index(0)->get(r).get_int32());
        Datum v = _sink.flushed->get_column_by_index(1)->get(r);
        if (r % 3 == 0) {
            EXPECT_TRUE(v.is_null());
        } else {
            EXPECT_EQ(2 * r, v.get_int64());
        }
    }
}

TEST_F(MemTableTest, test_metrics) {
    const string path = "./MemTableTest_test_metrics";
    MySetUp(create_tablet_schema("pk int,name varchar,pv int", 1, KeysType::DUP_KEYS), "pk int,name varchar,pv int",
            path);
    const size_t n = 1000;
    auto pchunk = gen_chunk(*_slots, n);
    vector<uint32_t> indexes;
    indexes.reserve(n);
    for (int i = 0; i < n; i++) {
        indexes.emplace_back(i);
    }
    std::shuffle(indexes.begin(), indexes.end(), std::mt19937(std::random_device()()));
    auto res = _mem_table->insert(*pchunk, indexes.data(), 0, indexes.size());
    ASSERT_TRUE(res.ok());
    ASSERT_TRUE(_mem_table->finalize().ok());
    ASSERT_OK(_mem_table->flush());
    // just verify the metrics have value, rather than verify it accurately
    // because other test cases may also update the metrics concurrently if
    // run tests in parallel, and it's hard to get the accurate value
    ASSERT_TRUE(StorageMetrics::instance()->memtable_flush_total.value() > 0);
    ASSERT_TRUE(StorageMetrics::instance()->memtable_flush_memory_bytes_total.value() > 0);
    ASSERT_TRUE(StorageMetrics::instance()->memtable_flush_disk_bytes_total.value() > 0);
}

} // namespace starrocks
