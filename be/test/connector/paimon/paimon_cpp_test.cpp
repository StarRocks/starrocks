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

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/testing/gtest_util.h>
#include <arrow/util/key_value_metadata.h>
#include <dlfcn.h>
#include <gtest/gtest.h>
#include <paimon/catalog/catalog.h>
#include <paimon/catalog/identifier.h>
#include <paimon/commit_context.h>
#include <paimon/data/decimal.h>
#include <paimon/defs.h>
#include <paimon/file_store_commit.h>
#include <paimon/file_store_write.h>
#include <paimon/predicate/literal.h>
#include <paimon/predicate/predicate_builder.h>
#include <paimon/read_context.h>
#include <paimon/reader/batch_reader.h>
#include <paimon/record_batch.h>
#include <paimon/scan_context.h>
#include <paimon/table/source/table_read.h>
#include <paimon/table/source/table_scan.h>
#include <paimon/write_context.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <datasketches/hll.hpp>
#include <datasketches/theta_sketch.hpp>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "column/arrow/arrow_to_starrocks_converter.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "common/object_pool.h"
#include "common/statusor.h"
#include "exprs/expr_context.h"
#include "formats/arrow/arrow_column_converter.h"
#include "runtime/descriptors.h"
#include "types/timestamp_value.h"

namespace starrocks {
namespace {

void ensure_paimon_plugins() {
    for (const char* lib : {"libpaimon_local_file_system.so", "libpaimon_parquet_file_format.so",
                            "libpaimon_orc_file_format.so", "libpaimon_avro_file_format.so"}) {
        ASSERT_NE(nullptr, dlopen(lib, RTLD_NOW | RTLD_LOCAL)) << lib << ": " << dlerror();
    }
}

class ScopedWarehouseDir {
public:
    explicit ScopedWarehouseDir(const std::string& prefix)
            : _path(std::filesystem::temp_directory_path() / (prefix + "_" + std::to_string(getpid()))) {
        std::filesystem::remove_all(_path);
        std::filesystem::create_directories(_path);
    }

    ~ScopedWarehouseDir() {
        std::error_code ec;
        std::filesystem::remove_all(_path, ec);
    }

    std::string warehouse() const { return _path.string(); }
    std::string table_path(const std::string& db, const std::string& tbl) const {
        return (_path / (db + ".db") / tbl).string();
    }

private:
    std::filesystem::path _path;
};

void create_table(const std::string& warehouse, const std::string& db, const std::string& tbl,
                  const std::shared_ptr<arrow::Schema>& schema, const std::vector<std::string>& primary_keys,
                  const std::map<std::string, std::string>& options) {
    auto catalog_res = paimon::Catalog::Create(warehouse, {{"file.system", "local"}});
    ASSERT_TRUE(catalog_res.ok()) << catalog_res.status().ToString();
    auto& catalog = catalog_res.value();
    auto db_status = catalog->CreateDatabase(db, {}, /*ignore_if_exists=*/true);
    ASSERT_TRUE(db_status.ok()) << db_status.ToString();

    ArrowSchema c_schema{};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    auto table_status = catalog->CreateTable(paimon::Identifier(db, tbl), &c_schema,
                                             /*partition_keys=*/{}, primary_keys, options, /*ignore_if_exists=*/false);
    if (c_schema.release != nullptr) {
        c_schema.release(&c_schema);
    }
    ASSERT_TRUE(table_status.ok()) << table_status.ToString();
}

void write_and_commit_batch(const std::string& table_path, const std::shared_ptr<arrow::Array>& struct_array,
                            const std::map<std::string, std::string>& options, int64_t commit_id, int32_t bucket = -1) {
    const std::string temp_dir = table_path + "/.tmp";
    std::filesystem::create_directories(temp_dir);
    auto write_ctx_res = paimon::WriteContextBuilder(table_path, "starrocks-ut")
                                 .SetOptions(options)
                                 .WithStreamingMode(true)
                                 .WithTempDirectory(temp_dir)
                                 .Finish();
    ASSERT_TRUE(write_ctx_res.ok()) << write_ctx_res.status().ToString();
    auto writer_res = paimon::FileStoreWrite::Create(std::move(write_ctx_res).value());
    ASSERT_TRUE(writer_res.ok()) << writer_res.status().ToString();
    auto& writer = writer_res.value();

    ArrowArray c_array{};
    ASSERT_TRUE(arrow::ExportArray(*struct_array, &c_array).ok());
    paimon::RecordBatchBuilder batch_builder(&c_array);
    if (bucket >= 0) {
        batch_builder.SetBucket(bucket);
    }
    auto batch_res = batch_builder.Finish();
    if (c_array.release != nullptr) {
        c_array.release(&c_array);
    }
    ASSERT_TRUE(batch_res.ok()) << batch_res.status().ToString();

    auto write_status = writer->Write(std::move(batch_res).value());
    ASSERT_TRUE(write_status.ok()) << write_status.ToString();
    auto messages_res = writer->PrepareCommit(/*wait_compaction=*/true, commit_id);
    ASSERT_TRUE(messages_res.ok()) << messages_res.status().ToString();
    ASSERT_TRUE(writer->Close().ok());

    auto commit_ctx_res = paimon::CommitContextBuilder(table_path, "starrocks-ut").SetOptions(options).Finish();
    ASSERT_TRUE(commit_ctx_res.ok()) << commit_ctx_res.status().ToString();
    auto committer_res = paimon::FileStoreCommit::Create(std::move(commit_ctx_res).value());
    ASSERT_TRUE(committer_res.ok()) << committer_res.status().ToString();
    auto commit_status = committer_res.value()->Commit(messages_res.value());
    ASSERT_TRUE(commit_status.ok()) << commit_status.ToString();
}

std::vector<std::shared_ptr<arrow::RecordBatch>> scan_and_read(
        const std::string& table_path, const std::vector<std::string>& read_fields,
        const std::map<std::string, std::string>& options,
        const std::shared_ptr<paimon::Predicate>& predicate = nullptr) {
    auto scan_ctx_builder = paimon::ScanContextBuilder(table_path);
    scan_ctx_builder.SetOptions(options);
    if (predicate != nullptr) {
        scan_ctx_builder.SetPredicate(predicate);
    }
    auto scan_ctx_res = scan_ctx_builder.Finish();
    if (!scan_ctx_res.ok()) {
        ADD_FAILURE() << scan_ctx_res.status().ToString();
        return {};
    }
    auto scan_res = paimon::TableScan::Create(std::move(scan_ctx_res).value());
    if (!scan_res.ok()) {
        ADD_FAILURE() << scan_res.status().ToString();
        return {};
    }
    auto plan_res = scan_res.value()->CreatePlan();
    if (!plan_res.ok()) {
        ADD_FAILURE() << plan_res.status().ToString();
        return {};
    }

    auto read_ctx_builder = paimon::ReadContextBuilder(table_path);
    read_ctx_builder.SetOptions(options).SetReadFieldNames(read_fields);
    if (predicate != nullptr) {
        read_ctx_builder.SetPredicate(predicate);
    }
    auto read_ctx_res = read_ctx_builder.Finish();
    if (!read_ctx_res.ok()) {
        ADD_FAILURE() << read_ctx_res.status().ToString();
        return {};
    }
    auto table_read_res = paimon::TableRead::Create(std::move(read_ctx_res).value());
    if (!table_read_res.ok()) {
        ADD_FAILURE() << table_read_res.status().ToString();
        return {};
    }

    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    for (const auto& split : plan_res.value()->Splits()) {
        auto reader_res = table_read_res.value()->CreateReader(split);
        if (!reader_res.ok()) {
            ADD_FAILURE() << reader_res.status().ToString();
            return {};
        }
        auto& reader = reader_res.value();
        while (true) {
            auto batch_res = reader->NextBatch();
            if (!batch_res.ok()) {
                ADD_FAILURE() << batch_res.status().ToString();
                reader->Close();
                return {};
            }
            auto& batch = batch_res.value();
            if (paimon::BatchReader::IsEofBatch(batch)) {
                break;
            }
            auto imported = arrow::ImportRecordBatch(batch.first.get(), batch.second.get());
            if (!imported.ok()) {
                ADD_FAILURE() << imported.status().ToString();
                reader->Close();
                return {};
            }
            batches.emplace_back(std::move(imported).ValueOrDie());
        }
        reader->Close();
    }
    return batches;
}

std::vector<std::string> convert_timestamp_column_to_strings(const std::shared_ptr<arrow::Array>& array,
                                                             const std::string& timezone) {
    SlotDescriptor slot(1, "ts", TYPE_DATETIME_DESC);
    MutableColumnPtr column;
    ConvertFuncTree conv_func;
    Expr* cast_expr = nullptr;
    ObjectPool pool;
    auto create_st = create_arrow_column(array->type().get(), &slot, &column, &conv_func, &cast_expr, pool,
                                         /*strict_mode=*/true);
    EXPECT_TRUE(create_st.ok()) << create_st.to_string();
    ArrowConvertContext ctx;
    ctx.timezone = timezone;
    Filter filter(array->length(), 1);
    auto conv_st =
            convert_arrow_array_to_column(&conv_func, array->length(), array.get(), column.get(), 0, 0, &filter, &ctx);
    EXPECT_TRUE(conv_st.ok()) << conv_st.to_string();
    std::vector<std::string> out;
    out.reserve(array->length());
    for (int64_t i = 0; i < array->length(); ++i) {
        if (column->is_null(i)) {
            out.emplace_back("NULL");
        } else {
            const auto* ts_col = down_cast<const TimestampColumn*>(ColumnHelper::get_data_column(column.get()));
            out.emplace_back(ts_col->get_data()[i].to_string(false));
        }
    }
    return out;
}

} // namespace

TEST(PaimonCppTest, test_status_basic) {
    ASSERT_TRUE(paimon::Status::OK().ok());
    paimon::Status invalid = paimon::Status::Invalid("invalid for ut");
    ASSERT_FALSE(invalid.ok());
    ASSERT_NE(invalid.ToString().find("invalid for ut"), std::string::npos);
}

TEST(PaimonCppTest, ReadsTimestampsPrecision036AndLtzAcrossFormats) {
    ASSERT_NO_FATAL_FAILURE(ensure_paimon_plugins());
    ScopedWarehouseDir dir("paimon_cpp_ts_036");

    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), /*nullable=*/false),
            arrow::field("ts0", arrow::timestamp(arrow::TimeUnit::SECOND)),
            arrow::field("ts3", arrow::timestamp(arrow::TimeUnit::MILLI)),
            arrow::field("ts6", arrow::timestamp(arrow::TimeUnit::MICRO)),
            arrow::field("ltz0", arrow::timestamp(arrow::TimeUnit::SECOND, "UTC")),
            arrow::field("ltz3", arrow::timestamp(arrow::TimeUnit::MILLI, "UTC")),
            arrow::field("ltz6", arrow::timestamp(arrow::TimeUnit::MICRO, "UTC")),
    });
    // Pre-1970 negative fractional test row: secs=-2 (-1877ms / -1876544us = 1969-12-31 23:59:58.123456).
    // Apache ORC v1 (TimestampColumnWriter/Reader, ORC-421/ORC-763) shifts (secs < 0 && nanos > 999999) by +1,
    // colliding 1969-12-31 23:59:59.001..999999 with 1970-01-01 00:00:00.xxx (same behavior as Java ORC/JNI).
    auto array_common = arrow::ArrayFromJSON(arrow::struct_(schema->fields()),
                                             R"([
                [1, -2, -1877, -1876544, -2, -1877, -1876544],
                [2, 1709210096, 1709210096123, 1709210096123456, 1709210096, 1709210096123, 1709210096123456],
                [3, null, null, null, null, null, null]
            ])");
    ASSERT_NE(nullptr, array_common);
    auto array_sec_neg1 = arrow::ArrayFromJSON(arrow::struct_(schema->fields()),
                                               R"([
                [1, -1, -877, -876544, -1, -877, -876544],
                [2, 1709210096, 1709210096123, 1709210096123456, 1709210096, 1709210096123, 1709210096123456],
                [3, null, null, null, null, null, null]
            ])");
    ASSERT_NE(nullptr, array_sec_neg1);

    for (const char* format_cstr : {"parquet", "orc", "avro"}) {
        std::string format(format_cstr);
        SCOPED_TRACE(format);
        std::map<std::string, std::string> options = {
                {"bucket", "-1"}, {"file.format", format}, {"file.system", "local"}};
        if (format == "orc") {
            options["orc.timestamp-ltz.legacy.type"] = "false";
        }
        const std::string tbl = "ts_" + format;
        ASSERT_NO_FATAL_FAILURE(create_table(dir.warehouse(), "test_db", tbl, schema, {}, options));
        const std::string table_path = dir.table_path("test_db", tbl);
        ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(table_path, array_common, options, /*commit_id=*/0));

        auto batches = scan_and_read(table_path, {"id", "ts0", "ts3", "ts6", "ltz0", "ltz3", "ltz6"}, options);
        ASSERT_EQ(1, batches.size());
        const auto& batch = batches[0];
        ASSERT_EQ(3, batch->num_rows());

        EXPECT_EQ((std::vector<std::string>{"1969-12-31 23:59:58", "2024-02-29 12:34:56", "NULL"}),
                  convert_timestamp_column_to_strings(batch->GetColumnByName("ts0"), "Asia/Shanghai"));
        EXPECT_EQ((std::vector<std::string>{"1969-12-31 23:59:58.123000", "2024-02-29 12:34:56.123000", "NULL"}),
                  convert_timestamp_column_to_strings(batch->GetColumnByName("ts3"), "Asia/Shanghai"));
        EXPECT_EQ((std::vector<std::string>{"1969-12-31 23:59:58.123456", "2024-02-29 12:34:56.123456", "NULL"}),
                  convert_timestamp_column_to_strings(batch->GetColumnByName("ts6"), "Asia/Shanghai"));

        // Avro stores TIMESTAMP(0) using TIMESTAMP_MILLIS (epoch ms); Arrow adapter divides by 1000 cleanly.
        EXPECT_EQ((std::vector<std::string>{"1970-01-01 07:59:58", "2024-02-29 20:34:56", "NULL"}),
                  convert_timestamp_column_to_strings(batch->GetColumnByName("ltz0"), "Asia/Shanghai"));
        EXPECT_EQ((std::vector<std::string>{"1970-01-01 07:59:58.123000", "2024-02-29 20:34:56.123000", "NULL"}),
                  convert_timestamp_column_to_strings(batch->GetColumnByName("ltz3"), "Asia/Shanghai"));
        EXPECT_EQ((std::vector<std::string>{"1970-01-01 07:59:58.123456", "2024-02-29 20:34:56.123456", "NULL"}),
                  convert_timestamp_column_to_strings(batch->GetColumnByName("ltz6"), "Asia/Shanghai"));

        if (format != "orc") {
            const std::string tbl_neg1 = "ts_" + format + "_neg1";
            ASSERT_NO_FATAL_FAILURE(create_table(dir.warehouse(), "test_db", tbl_neg1, schema, {}, options));
            const std::string path_neg1 = dir.table_path("test_db", tbl_neg1);
            ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(path_neg1, array_sec_neg1, options, /*commit_id=*/0));
            auto batches_neg1 = scan_and_read(path_neg1, {"id", "ts0", "ts3", "ts6", "ltz0", "ltz3", "ltz6"}, options);
            ASSERT_EQ(1, batches_neg1.size());
            EXPECT_EQ((std::vector<std::string>{"1969-12-31 23:59:59.123456", "2024-02-29 12:34:56.123456", "NULL"}),
                      convert_timestamp_column_to_strings(batches_neg1[0]->GetColumnByName("ts6"), "Asia/Shanghai"));
            EXPECT_EQ((std::vector<std::string>{"1970-01-01 07:59:59.123456", "2024-02-29 20:34:56.123456", "NULL"}),
                      convert_timestamp_column_to_strings(batches_neg1[0]->GetColumnByName("ltz6"), "Asia/Shanghai"));
        }
    }
}

TEST(PaimonCppTest, ReadsBitmap64DeletionVectors) {
    ASSERT_NO_FATAL_FAILURE(ensure_paimon_plugins());
    ScopedWarehouseDir dir("paimon_cpp_bitmap64_dv");

    auto schema =
            arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false), arrow::field("v", arrow::int32())});
    std::map<std::string, std::string> options = {
            {"bucket", "1"},
            {"file.format", "parquet"},
            {"file.system", "local"},
            {"deletion-vectors.enabled", "true"},
            {"deletion-vectors.bitmap64", "true"},
    };
    ASSERT_NO_FATAL_FAILURE(create_table(dir.warehouse(), "test_db", "dv_tbl", schema, {"id"}, options));
    const std::string table_path = dir.table_path("test_db", "dv_tbl");

    // Make batch1 substantially larger than batch2 so lookup compaction keeps batch1 at max level
    // and emits a bitmap64 deletion vector instead of swallowing both files into a full compaction.
    arrow::Int32Builder id_builder;
    arrow::Int32Builder v_builder;
    for (int32_t i = 0; i < 2000; ++i) {
        ASSERT_TRUE(id_builder.Append(i).ok());
        ASSERT_TRUE(v_builder.Append(i * 10).ok());
    }
    std::shared_ptr<arrow::Array> id_arr;
    std::shared_ptr<arrow::Array> v_arr;
    ASSERT_TRUE(id_builder.Finish(&id_arr).ok());
    ASSERT_TRUE(v_builder.Finish(&v_arr).ok());
    auto batch1 = arrow::StructArray::Make({id_arr, v_arr}, schema->fields()).ValueOrDie();
    ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(table_path, batch1, options, 0, /*bucket=*/0));

    auto batch2 = arrow::ArrayFromJSON(arrow::struct_(schema->fields()), R"([[1, 100], [2000, 30]])");
    ASSERT_NE(nullptr, batch2);
    ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(table_path, batch2, options, 1, /*bucket=*/0));

    // Verify a bitmap64 deletion-vector index file was actually emitted before scanning.
    size_t dv_index_files = 0;
    const std::filesystem::path index_dir = std::filesystem::path(table_path) / "index";
    if (std::filesystem::exists(index_dir)) {
        for (const auto& entry : std::filesystem::directory_iterator(index_dir)) {
            if (entry.path().filename().string().rfind("index-", 0) == 0) {
                ++dv_index_files;
            }
        }
    }
    ASSERT_GT(dv_index_files, 0u);

    auto batches = scan_and_read(table_path, {"id", "v"}, options);
    std::map<int32_t, int32_t> rows;
    for (const auto& batch : batches) {
        auto ids = std::static_pointer_cast<arrow::Int32Array>(batch->GetColumnByName("id"));
        auto vals = std::static_pointer_cast<arrow::Int32Array>(batch->GetColumnByName("v"));
        for (int64_t i = 0; i < batch->num_rows(); ++i) {
            rows[ids->Value(i)] = vals->Value(i);
        }
    }
    EXPECT_EQ(2001u, rows.size());
    EXPECT_EQ(0, rows[0]);
    EXPECT_EQ(100, rows[1]);
    EXPECT_EQ(20, rows[2]);
    EXPECT_EQ(19990, rows[1999]);
    EXPECT_EQ(30, rows[2000]);
}

TEST(PaimonCppTest, ReadsNewAggregationMergeFunctions) {
    ASSERT_NO_FATAL_FAILURE(ensure_paimon_plugins());
    ScopedWarehouseDir dir("paimon_cpp_new_aggs");

    auto nested_row_field = arrow::struct_({arrow::field("k", arrow::int32()), arrow::field("val", arrow::utf8())});
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), /*nullable=*/false),
            arrow::field("p_int", arrow::int32()),
            arrow::field("p_dec", arrow::decimal128(10, 2)),
            arrow::field("c_arr", arrow::list(arrow::int32())),
            arrow::field("m_map", arrow::map(arrow::utf8(), arrow::int32())),
            arrow::field("n_arr", arrow::list(nested_row_field)),
            arrow::field("hll", arrow::binary()),
            arrow::field("theta", arrow::binary()),
    });
    std::map<std::string, std::string> options = {
            {"bucket", "1"},
            {"file.format", "parquet"},
            {"file.system", "local"},
            {"merge-engine", "aggregation"},
            {"fields.p_int.aggregate-function", "product"},
            {"fields.p_dec.aggregate-function", "product"},
            {"fields.c_arr.aggregate-function", "collect"},
            {"fields.m_map.aggregate-function", "merge_map"},
            {"fields.n_arr.aggregate-function", "nested_update"},
            {"fields.n_arr.nested-key", "k"},
            {"fields.hll.aggregate-function", "hll_sketch"},
            {"fields.theta.aggregate-function", "theta_sketch"},
    };
    ASSERT_NO_FATAL_FAILURE(create_table(dir.warehouse(), "test_db", "agg_tbl", schema, {"id"}, options));
    const std::string table_path = dir.table_path("test_db", "agg_tbl");

    auto make_hll = [](std::initializer_list<int32_t> vals) {
        datasketches::hll_sketch sketch(12, datasketches::HLL_4);
        for (int32_t v : vals) sketch.update(v);
        auto bytes = sketch.serialize_compact();
        return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    };
    auto make_theta = [](std::initializer_list<int32_t> vals) {
        datasketches::update_theta_sketch sketch = datasketches::update_theta_sketch::builder().build();
        for (int32_t v : vals) sketch.update(v);
        auto bytes = sketch.compact(/*ordered=*/true).serialize();
        return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    };

    auto make_batch = [&](int32_t p_int, const std::string& p_dec_json, const std::string& c_arr_json,
                          const std::string& m_map_json, const std::string& n_arr_json, const std::string& hll_bytes,
                          const std::string& theta_bytes) {
        auto id_arr = arrow::ArrayFromJSON(arrow::int32(), "[1]");
        auto pint_arr = arrow::ArrayFromJSON(arrow::int32(), "[" + std::to_string(p_int) + "]");
        auto pdec_arr = arrow::ArrayFromJSON(arrow::decimal128(10, 2), "[\"" + p_dec_json + "\"]");
        auto carr_arr = arrow::ArrayFromJSON(arrow::list(arrow::int32()), c_arr_json);
        auto mmap_arr = arrow::ArrayFromJSON(arrow::map(arrow::utf8(), arrow::int32()), m_map_json);
        auto narr_arr = arrow::ArrayFromJSON(arrow::list(nested_row_field), n_arr_json);
        arrow::BinaryBuilder hll_builder;
        EXPECT_TRUE(hll_builder.Append(hll_bytes).ok());
        std::shared_ptr<arrow::Array> hll_arr;
        EXPECT_TRUE(hll_builder.Finish(&hll_arr).ok());
        arrow::BinaryBuilder theta_builder;
        EXPECT_TRUE(theta_builder.Append(theta_bytes).ok());
        std::shared_ptr<arrow::Array> theta_arr;
        EXPECT_TRUE(theta_builder.Finish(&theta_arr).ok());
        return arrow::StructArray::Make({id_arr, pint_arr, pdec_arr, carr_arr, mmap_arr, narr_arr, hll_arr, theta_arr},
                                        schema->fields())
                .ValueOrDie();
    };

    ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(table_path,
                                                   make_batch(2, "1.50", "[[1, 2]]", R"([[ ["a", 1], ["b", 2] ]])",
                                                              R"([[{"k": 1, "val": "old"}, {"k": 2, "val": "two"}]])",
                                                              make_hll({1, 2, 3}), make_theta({1, 2, 3})),
                                                   options, 0, /*bucket=*/0));
    ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(
            table_path,
            make_batch(3, "2.00", "[[3]]", R"([[ ["b", 20], ["c", 3] ]])", R"([[{"k": 1, "val": "new"}]])",
                       make_hll({3, 4, 5}), make_theta({3, 4, 5})),
            options, 1, /*bucket=*/0));

    auto batches =
            scan_and_read(table_path, {"id", "p_int", "p_dec", "c_arr", "m_map", "n_arr", "hll", "theta"}, options);
    ASSERT_EQ(1, batches.size());
    const auto& batch = batches[0];
    ASSERT_EQ(1, batch->num_rows());
    EXPECT_EQ(6, std::static_pointer_cast<arrow::Int32Array>(batch->GetColumnByName("p_int"))->Value(0));
    EXPECT_EQ("3.00",
              std::static_pointer_cast<arrow::Decimal128Array>(batch->GetColumnByName("p_dec"))->FormatValue(0));

    auto c_arr = std::static_pointer_cast<arrow::ListArray>(batch->GetColumnByName("c_arr"));
    auto c_vals = std::static_pointer_cast<arrow::Int32Array>(c_arr->value_slice(0));
    EXPECT_EQ(3, c_vals->length());

    auto m_map = std::static_pointer_cast<arrow::MapArray>(batch->GetColumnByName("m_map"));
    EXPECT_EQ(3, m_map->value_length(0));

    auto n_arr = std::static_pointer_cast<arrow::ListArray>(batch->GetColumnByName("n_arr"));
    auto n_elems = std::static_pointer_cast<arrow::StructArray>(n_arr->value_slice(0));
    EXPECT_EQ(2, n_elems->length());

    auto hll_col = std::static_pointer_cast<arrow::BinaryArray>(batch->GetColumnByName("hll"));
    auto hll_view = hll_col->GetView(0);
    EXPECT_NEAR(5.0, datasketches::hll_sketch::deserialize(hll_view.data(), hll_view.size()).get_estimate(), 0.2);

    auto theta_col = std::static_pointer_cast<arrow::BinaryArray>(batch->GetColumnByName("theta"));
    auto theta_view = theta_col->GetView(0);
    EXPECT_DOUBLE_EQ(
            5.0, datasketches::compact_theta_sketch::deserialize(theta_view.data(), theta_view.size()).get_estimate());
}

TEST(PaimonCppTest, ProjectsAwayTimeAndVectorColumnsInParquetAndOrc) {
    ASSERT_NO_FATAL_FAILURE(ensure_paimon_plugins());
    ScopedWarehouseDir dir("paimon_cpp_time_vector");

    auto id_arr = arrow::ArrayFromJSON(arrow::int32(), "[10, 20]");

    // paimon-cpp 0.4.0 supports writing VECTOR (Arrow FixedSizeList) physically in Parquet,
    // while ParquetStatsExtractor rejects time32[ms] ("invalid type time32[ms]"); write
    // physical VECTOR in Parquet schema-0 and evolve TIME(3) in schema-1.
    {
        auto vec_type = arrow::fixed_size_list(arrow::field("item", arrow::float32(), /*nullable=*/false), 3);
        auto parquet_schema0 = arrow::schema({
                arrow::field("id", arrow::int32(), /*nullable=*/false),
                arrow::field("vec", vec_type),
        });
        std::map<std::string, std::string> opts = {
                {"bucket", "-1"}, {"file.format", "parquet"}, {"file.system", "local"}};
        ASSERT_NO_FATAL_FAILURE(create_table(dir.warehouse(), "test_db", "parquet_tv", parquet_schema0, {}, opts));
        const std::string table_path = dir.table_path("test_db", "parquet_tv");
        auto vec_arr = arrow::ArrayFromJSON(vec_type, "[[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]]");
        auto batch_arr = arrow::StructArray::Make({id_arr, vec_arr}, parquet_schema0->fields()).ValueOrDie();
        ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(table_path, batch_arr, opts, 0));

        std::ofstream schema1(table_path + "/schema/schema-1");
        schema1 << R"json({"version":3,"id":1,"fields":[{"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"vec","type":{"type":"VECTOR","element":"FLOAT NOT NULL","length":3}},{"id":2,"name":"t","type":"TIME(3)"}],"highestFieldId":2,"partitionKeys":[],"primaryKeys":[],"options":{"bucket":"-1","file.format":"parquet","file.system":"local"},"timeMillis":1})json";
        schema1.close();
        ASSERT_TRUE(schema1.good());

        auto batches = scan_and_read(table_path, {"id"}, opts);
        ASSERT_EQ(1, batches.size());
        auto ids = std::static_pointer_cast<arrow::Int32Array>(batches[0]->GetColumnByName("id"));
        ASSERT_EQ(2, ids->length());
        EXPECT_EQ(10, ids->Value(0));
        EXPECT_EQ(20, ids->Value(1));
    }

    // paimon-cpp 0.4.0 ORC writer does not support time32[ms] or FIXED_SIZE_LIST; write
    // schema-0 (id INT) and evolve TIME(3) + VECTOR(3, FLOAT) in schema-1.
    {
        auto orc_schema0 = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false)});
        std::map<std::string, std::string> opts = {{"bucket", "-1"}, {"file.format", "orc"}, {"file.system", "local"}};
        ASSERT_NO_FATAL_FAILURE(create_table(dir.warehouse(), "test_db", "orc_tv", orc_schema0, {}, opts));
        const std::string table_path = dir.table_path("test_db", "orc_tv");
        auto batch_arr = arrow::StructArray::Make({id_arr}, orc_schema0->fields()).ValueOrDie();
        ASSERT_NO_FATAL_FAILURE(write_and_commit_batch(table_path, batch_arr, opts, 0));

        std::ofstream schema1(table_path + "/schema/schema-1");
        schema1 << R"json({"version":3,"id":1,"fields":[{"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"t","type":"TIME(3)"},{"id":2,"name":"vec","type":{"type":"VECTOR","element":"FLOAT NOT NULL","length":3}}],"highestFieldId":2,"partitionKeys":[],"primaryKeys":[],"options":{"bucket":"-1","file.format":"orc","file.system":"local"},"timeMillis":1})json";
        schema1.close();
        ASSERT_TRUE(schema1.good());

        auto batches = scan_and_read(table_path, {"id"}, opts);
        ASSERT_EQ(1, batches.size());
        auto ids = std::static_pointer_cast<arrow::Int32Array>(batches[0]->GetColumnByName("id"));
        ASSERT_EQ(2, ids->length());
        EXPECT_EQ(10, ids->Value(0));
        EXPECT_EQ(20, ids->Value(1));
    }
}

TEST(PaimonCppTest, PushesDecimal9And18PredicatesThroughParquetPageStats) {
    ASSERT_NO_FATAL_FAILURE(ensure_paimon_plugins());
    ScopedWarehouseDir dir("paimon_cpp_decimal_pushdown");

    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), /*nullable=*/false),
            arrow::field("d9", arrow::decimal128(9, 2)),
            arrow::field("d18", arrow::decimal128(18, 2)),
    });
    std::map<std::string, std::string> options = {
            {"bucket", "-1"},
            {"file.format", "parquet"},
            {"file.system", "local"},
            {"parquet.write.decimal.as-int32-or-int64", "false"},
            {"parquet.write.max-row-group-length", "1"},
            {"parquet.enable.dictionary", "false"},
            {"parquet.write.enable-page-index", "true"},
            {"parquet.read.enable-page-index-filter", "true"},
    };
    ASSERT_NO_FATAL_FAILURE(create_table(dir.warehouse(), "test_db", "dec_tbl", schema, {}, options));
    const std::string table_path = dir.table_path("test_db", "dec_tbl");

    auto arr1 = arrow::ArrayFromJSON(arrow::struct_(schema->fields()), R"([[1, "1.23", "100.00"]])");
    auto arr2 = arrow::ArrayFromJSON(arrow::struct_(schema->fields()), R"([[2, "9.99", "9999999999999.99"]])");
    ASSERT_NE(nullptr, arr1);
    ASSERT_NE(nullptr, arr2);

    const std::string temp_dir = table_path + "/.tmp";
    std::filesystem::create_directories(temp_dir);
    auto write_ctx_res = paimon::WriteContextBuilder(table_path, "starrocks-ut")
                                 .SetOptions(options)
                                 .WithStreamingMode(true)
                                 .WithTempDirectory(temp_dir)
                                 .Finish();
    ASSERT_TRUE(write_ctx_res.ok()) << write_ctx_res.status().ToString();
    auto writer_res = paimon::FileStoreWrite::Create(std::move(write_ctx_res).value());
    ASSERT_TRUE(writer_res.ok()) << writer_res.status().ToString();
    auto& writer = writer_res.value();

    for (const auto& arr : {arr1, arr2}) {
        ArrowArray c_array{};
        ASSERT_TRUE(arrow::ExportArray(*arr, &c_array).ok());
        paimon::RecordBatchBuilder batch_builder(&c_array);
        auto batch_res = batch_builder.Finish();
        if (c_array.release != nullptr) {
            c_array.release(&c_array);
        }
        ASSERT_TRUE(batch_res.ok()) << batch_res.status().ToString();
        auto write_status = writer->Write(std::move(batch_res).value());
        ASSERT_TRUE(write_status.ok()) << write_status.ToString();
    }
    auto messages_res = writer->PrepareCommit(/*wait_compaction=*/true, 0);
    ASSERT_TRUE(messages_res.ok()) << messages_res.status().ToString();
    ASSERT_TRUE(writer->Close().ok());
    auto commit_ctx_res = paimon::CommitContextBuilder(table_path, "starrocks-ut").SetOptions(options).Finish();
    ASSERT_TRUE(commit_ctx_res.ok()) << commit_ctx_res.status().ToString();
    auto committer_res = paimon::FileStoreCommit::Create(std::move(commit_ctx_res).value());
    ASSERT_TRUE(committer_res.ok()) << committer_res.status().ToString();
    auto commit_status = committer_res.value()->Commit(messages_res.value());
    ASSERT_TRUE(commit_status.ok()) << commit_status.ToString();

    auto d9_pred = paimon::PredicateBuilder::GreaterOrEqual(1, "d9", paimon::FieldType::DECIMAL,
                                                            paimon::Literal(paimon::Decimal(9, 2, 500)));
    ASSERT_NE(nullptr, d9_pred);
    auto d18_pred = paimon::PredicateBuilder::GreaterOrEqual(2, "d18", paimon::FieldType::DECIMAL,
                                                             paimon::Literal(paimon::Decimal(18, 2, 50000)));
    ASSERT_NE(nullptr, d18_pred);
    auto combined = paimon::PredicateBuilder::And({d9_pred, d18_pred});
    ASSERT_TRUE(combined.ok()) << combined.status().ToString();

    auto batches = scan_and_read(table_path, {"id", "d9", "d18"}, options, combined.value());
    ASSERT_EQ(1, batches.size());
    auto ids = std::static_pointer_cast<arrow::Int32Array>(batches[0]->GetColumnByName("id"));
    ASSERT_EQ(1, ids->length());
    EXPECT_EQ(2, ids->Value(0));
}

} // namespace starrocks
