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

#include "connector/hive/scanner/jni_scanner.h"

#include <bthread/bthread.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <string>

#include "base/bthreads/util.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_exec_fwd.h"
#include "common/system/cpu_info.h"
#include "common/util/debug_util.h"
#include "common/util/thrift_util.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors_ext.h"
#include "runtime/java/java_env.h"
#include "runtime/java/jni_env.h"
#include "runtime/java/jvm_helper.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_env_test_util.h"
#include "runtime/runtime_state.h"

namespace starrocks {

namespace {
struct SlotDesc {
    string name;
    TypeDescriptor type;
};
} // namespace

class JniScannerTest : public ::testing::Test {
public:
    void SetUp() override { create_runtime_state(""); }

    std::string read_from_file(const std::string& path) {
        std::ifstream inputFile(path);
        std::stringstream buffer;
        buffer << inputFile.rdbuf();
        return buffer.str();
    }

    void thrift_read_from_file(::apache::thrift::TBase* base, const std::string& path) {
        std::string data = read_from_file(path);
        thrift_from_json_string(base, data);
    }

    void init_fs_options(FSOptions* options) {
        TCloudConfiguration* cloud_configuration = _pool.add(new TCloudConfiguration());
        options->cloud_configuration = cloud_configuration;
        std::map<std::string, std::string> kvs = {
                {"xxx", "xxx0"},
                {"yyy", "yyy0"},
                {"zzz", "zzz0"},
        };
        cloud_configuration->__set_cloud_properties(kvs);
    }

    void init_hdfs_scanner_context(HdfsScannerContext* ctx, TupleDescriptor* tuple_desc) {
        ctx->format_scan_context.materialized_columns.clear();
        const auto& slots = tuple_desc->slots();
        for (int i = 0; i < slots.size(); i++) {
            SlotDescriptor* slot = slots[i];
            FormatColumnInfo info;
            info.idx_in_chunk = i;
            info.slot_desc = slot;
            ctx->format_scan_context.materialized_columns.push_back(info);
        }
    }

    TupleDescriptor* create_tuple_desc(SlotDesc* descs) {
        TDescriptorTableBuilder table_desc_builder;
        TSlotDescriptorBuilder slot_desc_builder;
        TTupleDescriptorBuilder tuple_desc_builder;
        int slot_id = 0;
        while (descs->name != "") {
            slot_desc_builder.column_name(descs->name).type(descs->type).id(slot_id).nullable(true);
            tuple_desc_builder.add_slot(slot_desc_builder.build());
            descs += 1;
            slot_id += 1;
        }
        tuple_desc_builder.build(&table_desc_builder);
        std::vector<TTupleId> row_tuples = std::vector<TTupleId>{0};
        DescriptorTbl* tbl = nullptr;
        CHECK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size)
                      .ok());
        auto* tuple_desc = tbl->get_tuple_descriptor(row_tuples[0]);
        return tuple_desc;
    }

    TupleDescriptor* create_default_tuple_desc() {
        SlotDesc c0{"c0", TYPE_INT_DESC};
        SlotDesc c1{"c1", TypeDescriptor::from_logical_type(LogicalType::TYPE_STRUCT)};
        c1.type.children.push_back(TYPE_VARCHAR_DESC);
        c1.type.field_names.emplace_back("Cc1");

        SlotDesc slot_descs[] = {c0, c1, {""}};
        return create_tuple_desc(slot_descs);
    }

    void create_runtime_state(const std::string& timezone) {
        TUniqueId fragment_id;
        TQueryOptions query_options;
        TQueryGlobals query_globals;
        if (timezone != "") {
            query_globals.__set_time_zone(timezone);
        }
        _runtime_state =
                _pool.add(new RuntimeState(fragment_id, query_options, query_globals, static_cast<ExecEnv*>(nullptr)));
        _runtime_state->init_instance_mem_tracker();
    }

    ObjectPool _pool;
    RuntimeState* _runtime_state;
    HdfsScannerContext _scanner_ctx;
};

static void print_jni_scanner_params(const std::map<std::string, std::string>& params) {
    std::cout << "-------- params --------\n";
    for (const auto& kv : params) {
        std::cout << "{\"" << kv.first << "\", \"" << kv.second.substr(0, std::min<int>(kv.second.size(), 128))
                  << "\"},\n";
    }
}

static void check_jni_scanner_params(const std::map<std::string, std::string>& params,
                                     const std::map<std::string, std::string>& expected) {
    ASSERT_EQ(params.size(), expected.size());
    for (const auto& kv : params) {
        std::string act = kv.second.substr(0, std::min<int>(kv.second.size(), 128));
        const std::string exp = expected.at(kv.first);
        ASSERT_EQ(act, exp);
    }
}

static TTableDescriptor create_fluss_table_desc() {
    TFlussTable fluss_table;
    fluss_table.__set_runtime_conf(
            "bootstrap.servers=localhost:9123;table.datalake.paimon.warehouse=file:///tmp/fluss");
    fluss_table.__set_time_zone("Asia/Shanghai");
    fluss_table.__set_catalog_name("fluss0");

    TTableDescriptor table_desc;
    table_desc.__set_id(100000041);
    table_desc.__set_tableType(TTableType::FLUSS_TABLE);
    table_desc.__set_numCols(2);
    table_desc.__set_numClusteringCols(0);
    table_desc.__set_tableName("orders");
    table_desc.__set_dbName("fluss_db");
    table_desc.__set_flussTable(fluss_table);
    return table_desc;
}

static THdfsScanRange create_fluss_scan_range() {
    THdfsScanRange scan_range;
    scan_range.__set_length(128);
    scan_range.__set_file_length(128);
    scan_range.__set_use_fluss_jni_reader(true);
    scan_range.__set_jni_predicate_info("fluss-predicate-info");
    scan_range.__set_fluss_split_info("fluss-split-info");
    return scan_range;
}

TEST_F(JniScannerTest, test_create_paimon_jni_scanner) {
    // create jni scanner
    JniScanner::CreateOptions options;

    TTableDescriptor t_table_desc;
    thrift_read_from_file(&t_table_desc, "./be/test/exec/test_data/jni_scanner/test_create_scanner/paimon.table.json");
    PaimonTableDescriptor paimonTable(t_table_desc, &_pool);
    options.hive_table = &paimonTable;

    THdfsScanRange t_hdfs_scan_range;
    thrift_read_from_file(&t_hdfs_scan_range,
                          "./be/test/exec/test_data/jni_scanner/test_create_scanner/paimon.scan.json");
    options.scan_range = &t_hdfs_scan_range;

    FSOptions fs_options;
    init_fs_options(&fs_options);
    options.fs_options = &fs_options;

    auto scanner = create_paimon_jni_scanner(options);

    // update columns.
    TupleDescriptor* tuple_desc = create_default_tuple_desc();
    scanner->_scanner_ctx = &_scanner_ctx;
    init_hdfs_scanner_context(&_scanner_ctx, tuple_desc);
    scanner->update_jni_scanner_params();

    // check parameters.
    print_jni_scanner_params(scanner->_jni_scanner_params);

    std::map<std::string, std::string> expected = {
            {"native_table",
             "rO0ABXNyADBvcmcuYXBhY2hlLnBhaW1vbi50YWJsZS5BcHBlbmRPbmx5RmlsZVN0b3JlVGFibGUAAAAAAAAAAQIAAHhyAC5vcmcuYXBhY"
             "2hlLnBhaW1vbi50YWJsZS5B"},
            {"nested_fields", "c1.Cc1"},
            {"predicate_info", "rO0ABXNyABNqYXZhLnV0aWwuQXJyYXlMaXN0eIHSHZnHYZ0DAAFJAARzaXpleHAAAAAAdwQAAAAAeA"},
            {"required_fields", "c0,c1"},
            {"split_info",
             "rO0ABXNyAChvcmcuYXBhY2hlLnBhaW1vbi50YWJsZS5zb3VyY2UuRGF0YVNwbGl0AAAAAAAAAAUDAAdJAAZidWNrZXRaAAtpc1N0cmVhb"
             "WluZ0oACnNuYXBzaG90SWRM"},
            {"time_zone", "Asia/Shanghai"},
    };
    check_jni_scanner_params(scanner->_jni_scanner_params, expected);
}

TEST_F(JniScannerTest, test_create_fluss_jni_scanner) {
    // create jni scanner
    JniScanner::CreateOptions options;

    TTableDescriptor t_table_desc = create_fluss_table_desc();
    FlussTableDescriptor flussTable(t_table_desc, &_pool);
    options.hive_table = &flussTable;

    THdfsScanRange t_hdfs_scan_range = create_fluss_scan_range();
    options.scan_range = &t_hdfs_scan_range;

    auto scanner = create_fluss_jni_scanner(options);

    // update columns.
    TupleDescriptor* tuple_desc = create_default_tuple_desc();
    scanner->_scanner_ctx = &_scanner_ctx;
    init_hdfs_scanner_context(&_scanner_ctx, tuple_desc);
    scanner->update_jni_scanner_params();

    // check parameters.
    print_jni_scanner_params(scanner->_jni_scanner_params);

    std::map<std::string, std::string> expected = {
            {"catalog_name", "fluss0"},
            {"db_name", "fluss_db"},
            {"nested_fields", "c1.Cc1"},
            {"predicate_info", "fluss-predicate-info"},
            {"required_fields", "c0,c1"},
            {"runtime_conf", "bootstrap.servers=localhost:9123;table.datalake.paimon.warehouse=file:///tmp/fluss"},
            {"split_info", "fluss-split-info"},
            {"table_name", "orders"},
            {"time_zone", "Asia/Shanghai"},
    };
    check_jni_scanner_params(scanner->_jni_scanner_params, expected);
    ASSERT_EQ(1, scanner->_skipped_log_jni_scanner_params.count("runtime_conf"));
}

TEST_F(JniScannerTest, test_create_hudi_jni_scanner) {
    // create jni scanner
    JniScanner::CreateOptions options;

    TTableDescriptor t_table_desc;
    thrift_read_from_file(&t_table_desc, "./be/test/exec/test_data/jni_scanner/test_create_scanner/hudi.table.json");
    HudiTableDescriptor hudiTable(t_table_desc, &_pool);
    options.hive_table = &hudiTable;

    THdfsScanRange t_hdfs_scan_range;
    thrift_read_from_file(&t_hdfs_scan_range,
                          "./be/test/exec/test_data/jni_scanner/test_create_scanner/hudi.scan.json");
    options.scan_range = &t_hdfs_scan_range;

    FSOptions fs_options;
    init_fs_options(&fs_options);
    options.fs_options = &fs_options;

    auto scanner = create_hudi_jni_scanner(options);

    // update columns.
    TupleDescriptor* tuple_desc = create_default_tuple_desc();
    scanner->_scanner_ctx = &_scanner_ctx;
    init_hdfs_scanner_context(&_scanner_ctx, tuple_desc);
    scanner->update_jni_scanner_params();

    // check parameters.
    print_jni_scanner_params(scanner->_jni_scanner_params);

    std::map<std::string, std::string> expected = {
            {"base_path",
             "hdfs://emr-header-1.cluster-49091:9000/user/hive/warehouse/hudi_db.db/hudi_mor_parquet_snappy"},
            {"data_file_length", "440794"},
            {"data_file_path",
             "hdfs://emr-header-1.cluster-49091:9000/user/hive/warehouse/hudi_db.db/hudi_mor_parquet_snappy/"
             "cdbd9f89-236c-457f-95e1-6acf2dfccf"},
            {"delta_file_paths", ""},
            {"fs_options_props", "xxx\x1xxx0\x2yyy\x1yyy0\x2zzz\x1zzz0"},
            {"hive_column_names",
             "_hoodie_commit_time,_hoodie_commit_seqno,_hoodie_record_key,_hoodie_partition_path,_hoodie_file_name,"
             "uuid,col_boolean,col_int,co"},
            {"hive_column_types",
             "string#string#string#string#string#int#boolean#int#bigint#float#double#decimal(38,18)#date#timestamp-"
             "micros#string#string#array<"},
            {"input_format", "org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat"},
            {"instant_time", "20230810190954595"},
            {"nested_fields", "c1.Cc1"},
            {"required_fields", "c0,c1"},
            {"serde", "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
            {"time_zone", "Asia/Shanghai"},
    };
    check_jni_scanner_params(scanner->_jni_scanner_params, expected);
    // the storage options carry the access key and the secret key: never logged
    ASSERT_EQ(1, scanner->_skipped_log_jni_scanner_params.count("fs_options_props"));
}

TEST_F(JniScannerTest, test_create_hive_jni_scanner) {
    // create jni scanner
    JniScanner::CreateOptions options;

    TTableDescriptor t_table_desc;
    thrift_read_from_file(&t_table_desc, "./be/test/exec/test_data/jni_scanner/test_create_scanner/hive.table.json");
    HdfsTableDescriptor hdfsTable(t_table_desc, &_pool);
    options.hive_table = &hdfsTable;

    THdfsScanRange t_hdfs_scan_range;
    thrift_read_from_file(&t_hdfs_scan_range,
                          "./be/test/exec/test_data/jni_scanner/test_create_scanner/hive.scan.json");
    options.scan_range = &t_hdfs_scan_range;

    {
        FSOptions fs_options;
        init_fs_options(&fs_options);
        options.fs_options = &fs_options;

        auto scanner = create_hive_jni_scanner(options);
        // update columns.
        TupleDescriptor* tuple_desc = create_default_tuple_desc();
        scanner->_scanner_ctx = &_scanner_ctx;
        init_hdfs_scanner_context(&_scanner_ctx, tuple_desc);
        scanner->update_jni_scanner_params();

        // check parameters.
        print_jni_scanner_params(scanner->_jni_scanner_params);

        std::map<std::string, std::string> expected = {
                {"SerDe.serialization.format", "1"},
                {"block_length", "713"},
                {"block_offset", "0"},
                {"data_file_path",
                 "hdfs://emr-header-1.cluster-49091:9000/user/hive/warehouse/hive_extbl_test.db/"
                 "hive_hdfs_rcfile_snappy/part-00001-29762f87-098a-4"},
                {"fs_options_props", "xxx\x1xxx0\x2yyy\x1yyy0\x2zzz\x1zzz0"},
                {"hive_column_names",
                 "col_tinyint,col_smallint,col_int,col_integer,col_bigint,col_float,col_double,col_double_precision,"
                 "col_decimal,col_timestamp,col_"},
                {"hive_column_types",
                 "tinyint#smallint#int#int#bigint#float#double#double#decimal(10,2)#timestamp#date#string#varchar(100)#"
                 "binary#char(100)#boolean#ar"},
                {"input_format", "org.apache.hadoop.hive.ql.io.RCFileInputFormat"},
                {"nested_fields", "c1.Cc1"},
                {"required_fields", "c0,c1"},
                {"serde", "org.apache.hadoop.hive.serde2.columnar.LazyBinaryColumnarSerDe"},
                {"time_zone", "Asia/Shanghai"},
        };
        check_jni_scanner_params(scanner->_jni_scanner_params, expected);
    }

    {
        FSOptions fs_options;
        init_fs_options(&fs_options);
        options.fs_options = &fs_options;

        auto scanner = create_hive_jni_scanner(options);

        // update columns.
        TupleDescriptor* tuple_desc = create_default_tuple_desc();
        scanner->_scanner_ctx = &_scanner_ctx;
        init_hdfs_scanner_context(&_scanner_ctx, tuple_desc);
        scanner->update_jni_scanner_params();

        // check parameters.
        print_jni_scanner_params(scanner->_jni_scanner_params);
        std::map<std::string, std::string> expected = {
                {"SerDe.serialization.format", "1"},
                {"block_length", "713"},
                {"block_offset", "0"},
                {"data_file_path",
                 "hdfs://emr-header-1.cluster-49091:9000/user/hive/warehouse/hive_extbl_test.db/"
                 "hive_hdfs_rcfile_snappy/part-00001-29762f87-098a-4"},
                {"fs_options_props", "xxx\x1xxx0\x2yyy\x1yyy0\x2zzz\x1zzz0"},
                {"hive_column_names",
                 "col_tinyint,col_smallint,col_int,col_integer,col_bigint,col_float,col_double,col_double_precision,"
                 "col_decimal,col_timestamp,col_"},
                {"hive_column_types",
                 "tinyint#smallint#int#int#bigint#float#double#double#decimal(10,2)#timestamp#date#string#varchar(100)#"
                 "binary#char(100)#boolean#ar"},
                {"input_format", "org.apache.hadoop.hive.ql.io.RCFileInputFormat"},
                {"nested_fields", "c1.Cc1"},
                {"required_fields", "c0,c1"},
                {"serde", "org.apache.hadoop.hive.serde2.columnar.LazyBinaryColumnarSerDe"},
                {"time_zone", "Asia/Shanghai"},
        };
        check_jni_scanner_params(scanner->_jni_scanner_params, expected);
    }
}

TEST_F(JniScannerTest, test_create_hive_jni_scanner2) {
    // create jni scanner
    JniScanner::CreateOptions options;

    TTableDescriptor t_table_desc;
    thrift_read_from_file(&t_table_desc, "./be/test/exec/test_data/jni_scanner/test_create_scanner/hive.table.json");
    FileTableDescriptor fileTable(t_table_desc, &_pool);
    options.hive_table = &fileTable;

    THdfsScanRange t_hdfs_scan_range;
    thrift_read_from_file(&t_hdfs_scan_range,
                          "./be/test/exec/test_data/jni_scanner/test_create_scanner/hive.scan.json");
    options.scan_range = &t_hdfs_scan_range;

    {
        FSOptions fs_options;
        init_fs_options(&fs_options);
        options.fs_options = &fs_options;

        auto scanner = create_hive_jni_scanner(options);
        // update columns.
        TupleDescriptor* tuple_desc = create_default_tuple_desc();
        scanner->_scanner_ctx = &_scanner_ctx;
        init_hdfs_scanner_context(&_scanner_ctx, tuple_desc);
        scanner->update_jni_scanner_params();

        // check parameters.
        print_jni_scanner_params(scanner->_jni_scanner_params);

        std::map<std::string, std::string> expected = {
                {"block_length", "713"},
                {"block_offset", "0"},
                {"data_file_path", ""},
                {"fs_options_props", "xxx\x1xxx0\x2yyy\x1yyy0\x2zzz\x1zzz0"},
                {"hive_column_names", ""},
                {"hive_column_types", ""},
                {"input_format", ""},
                {"nested_fields", "c1.Cc1"},
                {"required_fields", "c0,c1"},
                {"serde", ""},
                {"time_zone", ""},
        };
        check_jni_scanner_params(scanner->_jni_scanner_params, expected);
    }
}

TEST_F(JniScannerTest, test_create_odps_jni_scanner) {
    // create jni scanner
    JniScanner::CreateOptions options;

    TTableDescriptor t_table_desc;
    thrift_read_from_file(&t_table_desc, "./be/test/exec/test_data/jni_scanner/test_create_scanner/odps.table.json");
    OdpsTableDescriptor odpsTable(t_table_desc, &_pool);
    options.hive_table = &odpsTable;

    THdfsScanRange t_hdfs_scan_range;
    thrift_read_from_file(&t_hdfs_scan_range,
                          "./be/test/exec/test_data/jni_scanner/test_create_scanner/odps.scan.json");
    options.scan_range = &t_hdfs_scan_range;

    FSOptions fs_options;
    init_fs_options(&fs_options);
    TCloudConfiguration* cloud_conf = const_cast<TCloudConfiguration*>(fs_options.cloud_configuration);
    cloud_conf->__set_cloud_type(TCloudType::ALIYUN);
    options.fs_options = &fs_options;

    auto scanner = create_odps_jni_scanner(options);
    // update columns.
    TupleDescriptor* tuple_desc = create_default_tuple_desc();
    scanner->_scanner_ctx = &_scanner_ctx;
    init_hdfs_scanner_context(&_scanner_ctx, tuple_desc);
    scanner->update_jni_scanner_params();

    // check parameters.
    print_jni_scanner_params(scanner->_jni_scanner_params);

    std::map<std::string, std::string> expected = {
            {"access_id", ""},
            {"access_key", ""},
            {"endpoint", ""},
            {"nested_fields", "c1.Cc1"},
            {"project_name", "hive_extbl_test"},
            {"required_fields", "c0,c1"},
            {"table_name", "hive_hdfs_rcfile_snappy"},
            {"time_zone", "Asia/Shanghai"},
    };
    check_jni_scanner_params(scanner->_jni_scanner_params, expected);
}

static TTableDescriptor create_iceberg_metadata_table_desc() {
    THdfsTable hdfs_table;
    hdfs_table.__set_hive_column_names("file_path,record_count");
    hdfs_table.__set_hive_column_types("string#bigint");
    hdfs_table.__set_time_zone("Asia/Shanghai");

    TTableDescriptor table_desc;
    table_desc.__set_id(100000042);
    table_desc.__set_tableType(TTableType::ICEBERG_FILES_TABLE);
    table_desc.__set_numCols(2);
    table_desc.__set_numClusteringCols(0);
    table_desc.__set_tableName("t$files");
    table_desc.__set_dbName("db");
    table_desc.__set_hdfsTable(hdfs_table);
    return table_desc;
}

TEST_F(JniScannerTest, test_create_iceberg_metadata_jni_scanner) {
    TTableDescriptor t_table_desc = create_iceberg_metadata_table_desc();
    IcebergMetadataTableDescriptor table(t_table_desc, &_pool);
    THdfsScanRange scan_range;
    scan_range.__set_serialized_split("split");

    for (bool with_json : {false, true}) {
        THdfsScanNode scan_node;
        scan_node.__set_serialized_table("java-table");
        scan_node.__set_serialized_predicate("java-predicate");
        scan_node.__set_metadata_table_type("FILES");
        if (with_json) {
            scan_node.__set_iceberg_metadata_payload("{\"format\":1}");
            scan_node.__set_iceberg_predicate_json("true");
        }

        JniScanner::CreateOptions options;
        options.hive_table = &table;
        options.scan_range = &scan_range;
        options.scan_node = &scan_node;
        auto scanner = create_iceberg_metadata_jni_scanner(options);
        const auto& params = scanner->_jni_scanner_params;

        ASSERT_EQ("java-table", params.at("serialized_table"));
        ASSERT_EQ("java-predicate", params.at("serialized_predicate"));
        ASSERT_EQ("split", params.at("split_info"));
        ASSERT_EQ("Asia/Shanghai", params.at("time_zone"));
        if (with_json) {
            ASSERT_EQ("{\"format\":1}", params.at("iceberg_metadata_payload"));
            ASSERT_EQ("true", params.at("iceberg_predicate_json"));
            ASSERT_EQ(get_short_version(), params.at("reader_build"));
        } else {
            ASSERT_EQ(0, params.count("iceberg_metadata_payload"));
            ASSERT_EQ(0, params.count("iceberg_predicate_json"));
            ASSERT_EQ(0, params.count("reader_build"));
        }
        // the table forms carry storage credentials (in clear text in the JSON one): never logged
        for (const char* key : {"serialized_table", "serialized_predicate", "iceberg_metadata_payload"}) {
            ASSERT_EQ(1, scanner->_skipped_log_jni_scanner_params.count(key)) << key;
        }
    }
}

// Test that scanner can be safely closed even when JNI initialization fails
TEST_F(JniScannerTest, test_close_without_jni_init) {
    // Create a simple JniScanner without initializing JNI
    std::map<std::string, std::string> params = {{"test_key", "test_value"}};
    auto scanner = std::make_unique<JniScanner>("com/test/TestFactory", params);

    // This should not crash even if JNI is not initialized
    // The do_close() method should check for nullptr JNIEnv and return early
    scanner->do_close(_runtime_state);

    // If we reach here, the test passed (no crash occurred)
    ASSERT_TRUE(true);
}

// close() of the Java scanner may throw. do_close() must clear that exception so it does not stay
// pending on the scan thread, and must release the scanner global ref.
TEST_F(JniScannerTest, test_close_clears_pending_java_exception) {
    if (std::getenv("JAVA_HOME") == nullptr) {
        GTEST_SKIP() << "JAVA_HOME is not set";
    }
    JNIEnv* env = getJNIEnv();
    if (env == nullptr) {
        GTEST_SKIP() << "JVM is unavailable";
    }

    // The iterator of an empty ArrayList has a `remove()V` that throws IllegalStateException, which
    // matches the `()V` signature JniScanner uses for the scanner's close() method.
    jclass list_cls = env->FindClass("java/util/ArrayList");
    ASSERT_NE(list_cls, nullptr);
    LOCAL_REF_GUARD_ENV(env, list_cls);
    jmethodID list_constructor = env->GetMethodID(list_cls, "<init>", "()V");
    ASSERT_NE(list_constructor, nullptr);
    jobject list = env->NewObject(list_cls, list_constructor);
    ASSERT_NE(list, nullptr);
    LOCAL_REF_GUARD_ENV(env, list);
    jmethodID iterator_method = env->GetMethodID(list_cls, "iterator", "()Ljava/util/Iterator;");
    ASSERT_NE(iterator_method, nullptr);
    jobject iterator = env->CallObjectMethod(list, iterator_method);
    ASSERT_NE(iterator, nullptr);
    LOCAL_REF_GUARD_ENV(env, iterator);
    jclass iterator_cls = env->GetObjectClass(iterator);
    ASSERT_NE(iterator_cls, nullptr);
    LOCAL_REF_GUARD_ENV(env, iterator_cls);
    jmethodID remove_method = env->GetMethodID(iterator_cls, "remove", "()V");
    ASSERT_NE(remove_method, nullptr);
    ASSERT_FALSE(env->ExceptionCheck());

    std::map<std::string, std::string> params = {{"test_key", "test_value"}};
    auto scanner = std::make_unique<JniScanner>("com/test/TestFactory", params);
    scanner->_jni_scanner_obj = env->NewGlobalRef(iterator);
    scanner->_jni_scanner_cls = (jclass)env->NewGlobalRef(iterator_cls);
    scanner->_jni_scanner_close = remove_method;

    scanner->do_close(_runtime_state);

    ASSERT_FALSE(env->ExceptionCheck()) << "do_close() left a pending Java exception";
    ASSERT_EQ(scanner->_jni_scanner_obj, nullptr);
    ASSERT_EQ(scanner->_jni_scanner_cls, nullptr);
}

// The last QueryContext reference can be dropped in a brpc callback, so do_close() may run on a bthread,
// which cannot attach to the JVM. do_close() must move its JNI calls to a pthread and still release the
// scanner refs.
TEST_F(JniScannerTest, test_close_from_bthread_runs_jni_on_pthread) {
    if (std::getenv("JAVA_HOME") == nullptr) {
        GTEST_SKIP() << "JAVA_HOME is not set";
    }
    JNIEnv* env = getJNIEnv();
    if (env == nullptr) {
        GTEST_SKIP() << "JVM is unavailable";
    }

    CpuInfo::init();
    runtime_env_test::set_small_thread_pool_configs();
    auto* java_env = RuntimeEnv::GetInstance()->java_env();
    java_env->destroy();
    DeferOp cleanup_java_env([java_env]() {
        java_env->shutdown();
        java_env->destroy();
    });
    ASSERT_OK(java_env->init());
    ASSERT_NE(java_env->jvm_call_pool(), nullptr);

    std::atomic<int> jni_close_calls = 0;
    std::atomic<bool> jni_close_on_bthread = false;
    SyncPoint::GetInstance()->SetCallBack("JniScanner::_close_jni_scanner", [&](void*) {
        jni_close_calls.fetch_add(1, std::memory_order_relaxed);
        if (bthread_self() != 0) {
            jni_close_on_bthread.store(true, std::memory_order_relaxed);
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup_sync_point([]() {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("JniScanner::_close_jni_scanner");
    });

    jclass list_cls = env->FindClass("java/util/ArrayList");
    ASSERT_NE(list_cls, nullptr);
    LOCAL_REF_GUARD_ENV(env, list_cls);
    jmethodID list_constructor = env->GetMethodID(list_cls, "<init>", "()V");
    ASSERT_NE(list_constructor, nullptr);
    jobject list = env->NewObject(list_cls, list_constructor);
    ASSERT_NE(list, nullptr);
    LOCAL_REF_GUARD_ENV(env, list);
    // ArrayList.clear() matches the `()V` signature JniScanner uses for the scanner's close().
    jmethodID clear_method = env->GetMethodID(list_cls, "clear", "()V");
    ASSERT_NE(clear_method, nullptr);

    std::map<std::string, std::string> params = {{"test_key", "test_value"}};
    auto scanner = std::make_unique<JniScanner>("com/test/TestFactory", params);
    scanner->_jni_scanner_obj = env->NewGlobalRef(list);
    scanner->_jni_scanner_cls = (jclass)env->NewGlobalRef(list_cls);
    scanner->_jni_scanner_close = clear_method;

    std::atomic<bool> closed_on_bthread = false;
    ASSERT_OK(bthreads::start_bthread_and_join([&]() {
        closed_on_bthread.store(bthread_self() != 0, std::memory_order_relaxed);
        scanner->do_close(_runtime_state);
    }));

    ASSERT_TRUE(closed_on_bthread.load(std::memory_order_relaxed));
    ASSERT_EQ(jni_close_calls.load(std::memory_order_relaxed), 1);
    ASSERT_FALSE(jni_close_on_bthread.load(std::memory_order_relaxed)) << "JNI close ran on a bthread";
    ASSERT_EQ(scanner->_jni_scanner_obj, nullptr);
    ASSERT_EQ(scanner->_jni_scanner_cls, nullptr);
}

} // namespace starrocks
