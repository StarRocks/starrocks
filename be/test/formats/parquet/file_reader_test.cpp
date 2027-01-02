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

#include "formats/parquet/file_reader.h"

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <gtest/gtest.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

#include <algorithm>
#include <filesystem>
#include <functional>
#include <limits>
#include <map>
#include <numeric>
#include <random>
#include <set>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "cache/datacache.h"
#include "cache/disk_cache/block_cache.h"
#include "cache/disk_cache/starcache_engine.h"
#include "cache/disk_cache/test_cache_utils.h"
#include "cache/mem_cache/lrucache_engine.h"
#include "cache/mem_cache/page_cache.h"
#include "cache/scan/shared_buffered_input_stream.h"
#include "column/array_column.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "column/variant_column.h"
#include "common/config_exec_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/logging.h"
#include "common/util/thrift_util.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/runtime_range_pruner.hpp"
#include "connector/hive/scanner/hdfs_scanner.h"
#include "exec_primitive/runtime_filter/runtime_filter_helper.h"
#include "exprs/binary_predicate.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "exprs/in_const_predicate.hpp"
#include "exprs/variant_path_reader.h"
#include "formats/parquet/column_chunk_reader.h"
#include "formats/parquet/column_materializer.h"
#include "formats/parquet/metadata.h"
#include "formats/parquet/page_reader.h"
#include "formats/parquet/parquet_block_split_bloom_filter.h"
#include "formats/parquet/parquet_test_util/util.h"
#include "formats/parquet/parquet_ut_base.h"
#include "fs/fs.h"
#include "runtime/descriptor_helper.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_filter.h"
#include "runtime/runtime_state.h"
#include "storage_primitive/predicate_parser.h"
#include "testutil/column_test_helper.h"
#include "testutil/exprs_test_helper.h"
#include "testutil/type_test_helper.h"
#include "types/type_descriptor.h"
#include "types/variant.h"

namespace starrocks::parquet {

static FormatScannerStats g_hdfs_stats;
using starrocks::HdfsScannerContext;

static const ColumnPtr& get_struct_field_column(const ColumnPtr& column, const std::string& field_name) {
    const auto* struct_column = down_cast<const StructColumn*>(ColumnHelper::get_data_column(column.get()));
    auto field_column = struct_column->field_column(field_name);
    CHECK(field_column.ok()) << field_column.status();
    return field_column.value();
}

static void expect_string_data_column(const ColumnPtr& column) {
    const Column* data_column = ColumnHelper::get_data_column(column.get());
    EXPECT_TRUE(data_column->is_binary() || data_column->is_binary_view());
}

class FileReaderTest : public testing::Test {
public:
    void SetUp() override {
        _fragment_dict_state = std::make_unique<FragmentDictState>();
        _runtime_state_owner = std::make_unique<RuntimeState>(TQueryGlobals());
        _runtime_state = _runtime_state_owner.get();
        _runtime_state->set_fragment_dict_state(_fragment_dict_state.get());
        _rf_probe_collector = _pool.add(new RuntimeFilterProbeCollector());
    }
    void TearDown() override {
        // Destroy scanner contexts (and their ColumnExprPredicates / ScanConjunctsManagers) first
        // while _pool, _runtime_state->obj_pool(), and _runtime_state are all still alive.
        _scanner_ctx.predicates.conjuncts_manager.reset();
        _scanner_ctx.predicates.predicate_free_pool.clear();
        _scan_ctx_pool.clear();
        // Clear _runtime_state->obj_pool() before _pool so ScanConjunctsManager-allocated
        // ExprContexts and derived Exprs close while referenced Expr nodes in _pool and
        // _runtime_state itself are still alive.
        if (_runtime_state != nullptr) {
            _runtime_state->obj_pool()->clear();
        }
        _pool.clear();
    }

protected:
    using Int32RF = ComposedRuntimeBloomFilter<TYPE_INT>;

    StatusOr<RuntimeFilterProbeDescriptor*> gen_runtime_filter_desc(SlotId slot_id);
    StatusOr<RuntimeFilterProbeDescriptor*> gen_runtime_filter_desc(SlotId slot_id, int32_t filter_id);

    // Wires runtime filter predicates the way HdfsScanner::_build_scanner_context does.
    // No ScanConjunctsManager is needed: a predicate only needs its descriptor and the
    // probe slot id, since ConnectorPredicateParser::column_id() returns the slot id.
    void _setup_rf_predicates(HdfsScannerContext* ctx,
                              const std::vector<std::pair<RuntimeFilterProbeDescriptor*, SlotId>>& probes);
    // Reads the reader to exhaustion, returning every value of the first INT column.
    StatusOr<std::vector<int32_t>> _read_all_int_col0(const std::shared_ptr<FileReader>& file_reader);

    std::unique_ptr<RandomAccessFile> _create_file(const std::string& file_path);
    DataCacheOptions _mock_datacache_options();

    std::shared_ptr<FileReader> _create_file_reader(const std::string& file_path, int64_t chunk_size = 4096);

    HdfsScannerContext* _create_scan_context();
    HdfsScannerContext* _create_scan_context(Utils::SlotDesc* slot_descs, const std::string& file_path,
                                             int64_t scan_length = 0);
    HdfsScannerContext* _create_scan_context(Utils::SlotDesc* slot_descs, Utils::SlotDesc* min_max_slot_descs,
                                             const std::string& file_path, int64_t scan_length = 0);

    HdfsScannerContext* _create_file1_base_context();
    HdfsScannerContext* _create_context_for_partition();
    HdfsScannerContext* _create_context_for_not_exist();

    HdfsScannerContext* _create_file2_base_context();
    HdfsScannerContext* _create_context_for_min_max();
    HdfsScannerContext* _create_context_for_filter_file();
    HdfsScannerContext* _create_context_for_dict_filter();
    HdfsScannerContext* _create_context_for_other_filter();
    HdfsScannerContext* _create_context_for_skip_group();

    HdfsScannerContext* _create_file3_base_context();
    HdfsScannerContext* _create_context_for_multi_filter();
    HdfsScannerContext* _create_context_for_late_materialization();

    HdfsScannerContext* _create_file4_base_context();
    HdfsScannerContext* _create_context_for_struct_column();
    HdfsScannerContext* _create_context_for_upper_pred();

    HdfsScannerContext* _create_file5_base_context();
    HdfsScannerContext* _create_file6_base_context();
    HdfsScannerContext* _create_file_map_char_key_context();
    HdfsScannerContext* _create_file_map_base_context();
    HdfsScannerContext* _create_file_map_partial_materialize_context();

    StatusOr<HdfsScannerContext*> _create_context_for_in_filter(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_in_filter_normal(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_min_max_all_null_group(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_has_null_page_bool(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_has_null_page_smallint(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_has_null_page_int32(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_has_null_page_int64(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_has_null_page_datetime(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_has_null_page_string(SlotId slot_id);
    StatusOr<HdfsScannerContext*> _create_context_for_has_null_page_decimal(SlotId slot_id);

    StatusOr<ExprContext*> _create_in_const_pred(SlotId slot_id, const std::vector<int32_t>& values, bool has_null,
                                                 bool is_runtime_filter);

    StatusOr<HdfsScannerContext*> _create_context_for_filter_row_group_1(SlotId slot_id, int32_t start, int32_t end,
                                                                         bool has_null);

    StatusOr<HdfsScannerContext*> _create_context_for_filter_row_group_update_rf(SlotId slot_id);

    StatusOr<HdfsScannerContext*> _create_context_for_filter_page_index(SlotId slot_id, int32_t start, int32_t end,
                                                                        bool has_null);

    HdfsScannerContext* _create_file_random_read_context(const std::string& file_path, Utils::SlotDesc* slot_descs);

    HdfsScannerContext* _create_file_struct_in_struct_read_context(const std::string& file_path);

    HdfsScannerContext* _create_file_struct_in_struct_prune_and_no_output_read_context(const std::string& file_path);

    void _create_int_conjunct_ctxs(TExprOpcode::type opcode, SlotId slot_id, int value,
                                   std::vector<ExprContext*>* conjunct_ctxs);
    void _create_string_conjunct_ctxs(TExprOpcode::type opcode, SlotId slot_id, const std::string& value,
                                      std::vector<ExprContext*>* conjunct_ctxs);

    void _append_struct_subfield_predicate_nodes(TExprOpcode::type opcode, SlotId slot_id, const TypeDescriptor& type,
                                                 const std::vector<std::string>& subfiled_path,
                                                 const std::string& value, std::vector<TExprNode>* nodes);
    void _create_struct_subfield_predicate_conjunct_ctxs(TExprOpcode::type opcode, SlotId slot_id,
                                                         const TypeDescriptor& type,
                                                         const std::vector<std::string>& subfiled_path,
                                                         const std::string& value,
                                                         std::vector<ExprContext*>* conjunct_ctxs);

    static ChunkPtr _create_chunk();
    static ChunkPtr _create_int_chunk();
    static ChunkPtr _create_multi_page_chunk();
    static ChunkPtr _create_struct_chunk();
    static ChunkPtr _create_required_array_chunk();
    static ChunkPtr _create_chunk_for_partition();
    static ChunkPtr _create_chunk_for_not_exist();
    static void _append_column_for_chunk(LogicalType column_type, ChunkPtr* chunk);

    THdfsScanRange* _create_scan_range(const std::string& file_path, size_t scan_length = 0);
    static void _set_scan_range(HdfsScannerContext* ctx, const THdfsScanRange* scan_range);

    // Description: A simple parquet file that all columns are null
    // one row group
    //
    // col1    col2    col3    col4
    // int    bigint  varchar  datetime
    // -------------------------------------------
    // NULL    NULL    NULL    NULL
    // NULL    NULL    NULL    NULL
    // NULL    NULL    NULL    NULL
    // NULL    NULL    NULL    NULL
    std::string _file1_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test.parquet1";

    // Description: A simple parquet file contains single page
    //
    // c1      c2      c3       c4
    // -------------------------------------------
    // 0       10      a       2021-01-01 00:00:00
    // 1       11      b       2021-01-02 00:00:00
    // 2       12      b       2021-01-03 00:00:00
    // 3       13      c       2021-01-04 00:00:00
    // 4       14      c       2021-01-05 00:00:00
    // 5       15      c       2021-01-06 00:00:00
    // 6       16      d       2021-01-07 00:00:00
    // 7       17      d       2021-01-08 00:00:00
    // 8       18      d       2021-01-09 00:00:00
    // 9       19      d       2021-01-10 00:00:00
    // NULL    NULL    NULL    NULL
    std::string _file2_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test.parquet2";

    // Description: A parquet file contains multiple pages
    //
    // c1      c2      c3      c4                       c5
    // -------------------------------------------------------------------------
    // 0       10      a       2022-07-12 03:52:14  {"e": 0, "f": 10, "g": 20}
    // 1       11      a       2022-07-12 03:52:14  {"e": 1, "f": 11, "g": 21}
    // 2       12      a       2022-07-12 03:52:14  {"e": 2, "f": 12, "g": 22}
    // 3       13      c       2022-07-12 03:52:14  {"e": 3, "f": 13, "g": 23}
    // 4       14      c       2022-07-12 03:52:14  {"e": 4, "f": 14, "g": 24}
    // 5       15      c       2022-07-12 03:52:14  {"e": 5, "f": 15, "g": 25}
    // 6       16      a       2022-07-12 03:52:14  {"e": 6, "f": 16, "g": 26}
    // ...    ...     ...      ...
    // 4092   4102     a       2022-07-12 03:52:14  {"e": 4092, "f": 4102, "g": 4112}
    // 4093   4103     a       2022-07-12 03:52:14  {"e": 4093, "f": 4103, "g": 4113}
    // 4094   4104     a       2022-07-12 03:52:14  {"e": 4094, "f": 4104, "g": 4114}
    // 4095   4105     a       2022-07-12 03:52:14  {"e": 4095, "f": 4105, "g": 4115}
    std::string _file3_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test.parquet3";

    // Description: A complex parquet file contains contains struct, array and uppercase columns
    //
    //c1    | c2                                       | c3   |                      c4                      | B1
    // --------------------------------- ------------------------------------------------------------------------
    // 0    | {'f1': 0, 'f2': 'a', 'f3': [0, 1, 2]}   |  a   |  [{'e1': 0, 'e2': 'a'} {'e1': 1, 'e2': 'a'}]  | A
    // 1    | {'f1': 1, 'f2': 'a', 'f3': [1, 2, 3]}   |  a   |  [{'e1': 1, 'e2': 'a'} {'e1': 2, 'e2': 'a'}]  | A
    // 2    | {'f1': 2, 'f2': 'a', 'f3': [2, 3, 4]}   |  a   |  [{'e1': 2, 'e2': 'a'} {'e1': 3, 'e2': 'a'}]  | A
    // 3    | {'f1': 3, 'f2': 'c', 'f3': [3, 4, 5]}   |  c   |  [{'e1': 3, 'e2': 'c'} {'e1': 4, 'e2': 'c'}]  | C
    // 4    | {'f1': 4, 'f2': 'c', 'f3': [4, 5, 6]}   |  c   |  [{'e1': 4, 'e2': 'c'} {'e1': 5, 'e2': 'c'}]  | C
    // 5    | {'f1': 5, 'f2': 'c', 'f3': [5, 6, 7]}   |  c   |  [{'e1': 5, 'e2': 'c'} {'e1': 6, 'e2': 'c'}]  | C
    // 6    | {'f1': 6, 'f2': 'a', 'f3': [6, 7, 8]}   |  a   |  [{'e1': 6, 'e2': 'a'} {'e1': 7, 'e2': 'a'}]  | A
    // 7    | {'f1': 7, 'f2': 'a', 'f3': [7, 8, 9]}   |  a   |  [{'e1': 7, 'e2': 'a'} {'e1': 8, 'e2': 'a'}]  | A
    // ...... more rows
    // 1023
    std::string _file4_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test.parquet4";

    // Description: Column of Array<Array<int>>
    //
    //c1    | c2
    // --------------------------------- ------------------------------------------------------------------------
    // 1    | [[1,2]]
    // 2    | [[1,2],[3,4]]
    // 3    | [[1,2,3],[4]]
    // 4    | [[1,2,3],[4],[5]]
    // 5    | [[1,2,3],[4,5]]
    std::string _file5_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test.parquet5";

    // Description: A parquet file contains required array columns
    // col_int  |   col_array
    // 8        |   [8, 80, 800]
    std::string _file6_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test.parquet6";

    // Description: A complex parquet file contains contains map
    //
    //c1    | c2                            |  c3                                                   | c4
    // 1    | {'k1': 0, 'k2': 1}            |  {'e1': {'f1': 1, 'f2': 2}}                           | {'g1': [1, 2]}
    // 2    | {'k1': 1, 'k3': 2, 'k4': 3}   |  {'e1': {'f1': 1, 'f2': 2}, 'e2': {'f1': 1, 'f2': 2}} | {'g2': [1], 'g3': [2]}
    // 3    | {'k2': 2, 'k3': 3, 'k5': 4}   |  {'e1': {'f1': 1, 'f2': 2, 'f3': 3}}                  | {'g1': [1, 2, 3]}
    // 4    | {'k1': 3, 'k2': 4, 'k3': 5}   |  {'e2': {'f2': 2}}                                    | {'g1': [1]}
    // 5    | {'k3': 4}                     |  {'e2': {'f2': 2}}                                    | {'g1': [null]}
    // 6    | {'k1': null}                  |  {'e2': {'f2': null}}                                 | {'g1': [1]}
    // 7    | {'k1': 1, 'k2': 2}            |  {'e2': {'f2': 2}}                                    | {'g1': [1, 2, 3]}
    // 8    | {'k3': 4}                     |  {'e1': {'f1': 1, 'f2': 2, 'f3': 3}}                  | {'g2': [1], 'g3': [2]}
    std::string _file_map_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test_map.parquet";

    // Description: A parquet file contains map which key is char
    // It's key_schema is BYTE_ARRAY and optional
    //
    // col_int   | col_map
    // 7         | {"abc-123":-327}
    std::string _file_map_char_key_path =
            "./be/test/exec/test_data/parquet_scanner/file_reader_test_map_char_key.parquet";

    // c0                      int
    // c1                      struct<c1_0:int,c1_1:array<int>>
    // c2                      array<struct<c2_0:int,c2_1:int>>
    // Data:
    // 1    {"c1_0":1,"c1_1":[1,2,3]}       [{"c2_0":1,"c2_1":1},{"c2_0":2,"c2_1":2},{"c2_0":3,"c2_1":3}]
    // 2    {"c1_0":null,"c1_1":[2,3,4]}    [{"c2_0":null,"c2_1":2},{"c2_0":null,"c2_1":3}]
    // 3    {"c1_0":3,"c1_1":[null]}        [{"c2_0":null,"c2_1":null},{"c2_0":null,"c2_1":null},{"c2_0":null,"c2_1":null}]
    // 4    {"c1_0":4,"c1_1":[4,5,6]}       [{"c2_0":4,"c2_1":null},{"c2_0":5,"c2_1":null},{"c2_0":6,"c2_1":4}]
    std::string _file_struct_null_path =
            "./be/test/exec/test_data/parquet_scanner/file_reader_test_struct_null.parquet";

    std::string _file_col_not_null_path = "./be/test/exec/test_data/parquet_scanner/col_not_null.parquet";

    std::string _file_map_null_path = "./be/test/exec/test_data/parquet_scanner/map_null.parquet";

    std::string _file_array_map_path = "./be/test/exec/test_data/parquet_scanner/hudi_array_map.parquet";

    std::string _file_binary_path = "./be/test/exec/test_data/parquet_scanner/file_reader_test_binary.parquet";

    // The length of binary type is greater than 4k, and there is no min max statistics
    std::string _file_no_min_max_stats_path = "./be/test/exec/test_data/parquet_scanner/no_min_max_statistics.parquet";

    // 2 row group, 3 row per row group
    //        +--------+--------+
    //        |   col1 |   col2 |
    //        |--------+--------|
    //        |      1 |     11 |
    //        |      2 |     22 |
    //        |      3 |     33 |
    //        |      4 |     44 |
    //        |      5 |     55 |
    //        |      6 |     66 |
    //        +--------+--------+
    std::string _filter_row_group_path_1 =
            "./be/test/formats/parquet/test_data/file_read_test_filter_row_group_1.parquet";

    // 2 row group, 3 rows per group
    //      +--------+--------+
    //      |   col1 |   col2 |
    //      |--------+--------|
    //      |    nan |     11 |
    //      |      2 |     22 |
    //      |      3 |     33 |
    //      |      4 |     44 |
    //      |      5 |     55 |
    //      |      6 |     66 |
    //      +--------+--------+
    std::string _filter_row_group_path_2 =
            "./be/test/formats/parquet/test_data/file_read_test_filter_row_group_2.parquet";
    // 3 row group, 3 rows per group
    //      +--------+--------+
    //      |   col1 |   col2 |
    //      |--------+--------|
    //      |      1 |     11 |
    //      |      2 |     22 |
    //      |      3 |     33 |
    //      |      4 |     44 |
    //      |      5 |     55 |
    //      |      6 |     66 |
    //      |      7 |     77 |
    //      |      8 |     88 |
    //      |      9 |     99 |
    //      +--------+--------+
    std::string _filter_row_group_path_3 =
            "./be/test/formats/parquet/test_data/file_read_test_filter_row_group_update_rf.parquet";

    std::unique_ptr<FragmentDictState> _fragment_dict_state;
    std::unique_ptr<RuntimeState> _runtime_state_owner;
    RuntimeState* _runtime_state = nullptr;
    ObjectPool _pool;
    ObjectPool _scan_ctx_pool;

    HdfsScannerContext _scanner_ctx;
    const size_t _chunk_size = 4096;

    std::string _filter_page_index_with_rf_has_null =
            "./be/test/formats/parquet/test_data/filter_page_index_with_rf_has_null.parquet";

    // c1        c2      c3
    // (int32)  (int64) (int32, no group stats)
    // ======================
    // null      null     null
    // null      null     null
    // null      null     null
    // null      null     null
    // null      null     null
    // null      null     null
    std::string _all_null_parquet_file = "./be/test/formats/parquet/test_data/all_null.parquet";
    std::string _has_null_page_file = "./be/test/formats/parquet/test_data/has_null_page.parquet";

    RuntimeFilterProbeCollector* _rf_probe_collector;
    const TypeDescriptor TYPE_DECIMAL128_DESC = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 27, 9);
    const TypeDescriptor TYPE_INT_ARRAY_ARRAY_DESC = TypeDescriptor::create_array_type(TYPE_ARRAY_INT_DESC);
    const TypeDescriptor TYPE_INT_INT_MAP_DESC = TypeDescriptor::create_map_type(TYPE_INT_DESC, TYPE_INT_DESC);
    const TypeDescriptor TYPE_CHAR_INT_MAP_DESC = TypeDescriptor::create_map_type(TYPE_CHAR_DESC, TYPE_INT_DESC);
    const TypeDescriptor TYPE_VARCHAR_INT_MAP_DESC = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_INT_DESC);
    const TypeDescriptor TYPE_VARBINARY_INT_MAP_DESC =
            TypeDescriptor::create_map_type(TYPE_VARBINARY_DESC, TYPE_INT_DESC);
    const TypeDescriptor TYPE_VARCHAR_INTARRAY_MAP_DESC =
            TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_ARRAY_INT_DESC);
    const TypeDescriptor TYPE_VARCHAR_UNKNOWN_MAP_DESC =
            TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_UNKNOWN_DESC);
    const TypeDescriptor TYPE_UNKNOWN_INTARRAY_MAP_DESC =
            TypeDescriptor::create_map_type(TYPE_UNKNOWN_DESC, TYPE_ARRAY_INT_DESC);
    const TypeDescriptor TYPE_VARCHAR_ARRAY_DESC = TypeDescriptor::create_array_type(TYPE_VARCHAR_DESC);
};

StatusOr<RuntimeFilterProbeDescriptor*> FileReaderTest::gen_runtime_filter_desc(SlotId slot_id) {
    return gen_runtime_filter_desc(slot_id, 1);
}

void FileReaderTest::_setup_rf_predicates(HdfsScannerContext* ctx,
                                          const std::vector<std::pair<RuntimeFilterProbeDescriptor*, SlotId>>& probes) {
    ctx->predicates.runtime_filter_preds = RuntimeFilterPredicates(0 /*driver_sequence*/);
    for (const auto& [desc, slot_id] : probes) {
        ctx->predicates.runtime_filter_preds.add_predicate(_pool.add(new RuntimeFilterPredicate(desc, slot_id)));
    }
    ctx->format_scan_context.runtime_filter_preds = &ctx->predicates.runtime_filter_preds;
    ctx->format_scan_context.driver_sequence = 0;
}

StatusOr<std::vector<int32_t>> FileReaderTest::_read_all_int_col0(const std::shared_ptr<FileReader>& file_reader) {
    std::vector<int32_t> values;
    while (true) {
        auto chunk = _create_int_chunk();
        Status st = file_reader->get_next(&chunk);
        if (st.is_end_of_file()) break;
        RETURN_IF_ERROR(st);
        const Column* col = ColumnHelper::get_data_column(chunk->get_column_by_index(0).get());
        const auto& data = down_cast<const Int32Column*>(col)->get_data();
        values.insert(values.end(), data.begin(), data.end());
    }
    return values;
}

StatusOr<RuntimeFilterProbeDescriptor*> FileReaderTest::gen_runtime_filter_desc(SlotId slot_id, int32_t filter_id) {
    TRuntimeFilterDescription tRuntimeFilterDescription;
    tRuntimeFilterDescription.__set_filter_id(filter_id);
    tRuntimeFilterDescription.__set_has_remote_targets(false);
    tRuntimeFilterDescription.__set_build_plan_node_id(1);
    tRuntimeFilterDescription.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
    tRuntimeFilterDescription.__set_filter_type(TRuntimeFilterBuildType::TOPN_FILTER);

    TExpr col_ref = ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(slot_id, true);
    tRuntimeFilterDescription.__isset.plan_node_id_to_target_expr = true;
    tRuntimeFilterDescription.plan_node_id_to_target_expr.emplace(1, col_ref);

    auto* runtime_filter_desc = _pool.add(new RuntimeFilterProbeDescriptor());
    RETURN_IF_ERROR(runtime_filter_desc->init(&_pool, tRuntimeFilterDescription, 1, _runtime_state));

    return runtime_filter_desc;
}

std::unique_ptr<RandomAccessFile> FileReaderTest::_create_file(const std::string& file_path) {
    return *FileSystem::Default()->new_random_access_file(file_path);
}

DataCacheOptions FileReaderTest::_mock_datacache_options() {
    return DataCacheOptions{.enable_datacache = true,
                            .enable_cache_select = false,
                            .enable_populate_datacache = true,
                            .enable_datacache_async_populate_mode = true,
                            .enable_datacache_io_adaptor = true,
                            .modification_time = 100000,
                            .datacache_evict_probability = 100,
                            .datacache_priority = 0,
                            .datacache_ttl_seconds = 0};
}

HdfsScannerContext* FileReaderTest::_create_scan_context() {
    auto* ctx = _scan_ctx_pool.add(new HdfsScannerContext());
    auto* lazy_column_coalesce_counter = _pool.add(new std::atomic<int32_t>(0));
    _scanner_ctx.format_scan_context.lazy_column_coalesce_counter = lazy_column_coalesce_counter;
    _scanner_ctx.runtime_filter_collector = _rf_probe_collector;

    ctx->format_scan_context.lazy_column_coalesce_counter =
            _scanner_ctx.format_scan_context.lazy_column_coalesce_counter;
    ctx->runtime_filter_collector = _scanner_ctx.runtime_filter_collector;
    ctx->format_scan_context.timezone = "Asia/Shanghai";
    ctx->format_scan_context.stats = &g_hdfs_stats;
    ctx->format_scan_context.predicate_tree = &ctx->predicates.predicate_tree;
    return ctx;
}

std::shared_ptr<FileReader> FileReaderTest::_create_file_reader(const std::string& file_path, int64_t chunk_size) {
    auto file = _create_file(file_path);
    auto* file_ptr = _pool.add(file.release());
    uint64_t file_size = std::filesystem::file_size(file_path);
    return std::make_shared<FileReader>(chunk_size, file_ptr, file_size, _mock_datacache_options());
}

void FileReaderTest::_set_scan_range(HdfsScannerContext* ctx, const THdfsScanRange* scan_range) {
    ctx->scan_range = scan_range;
    ctx->format_scan_context.scan_range_offset = scan_range->offset;
    ctx->format_scan_context.scan_range_length = scan_range->length;
}

HdfsScannerContext* FileReaderTest::_create_scan_context(Utils::SlotDesc* slot_descs, const std::string& file_path,
                                                         int64_t scan_length) {
    auto* ctx = _scan_ctx_pool.add(new HdfsScannerContext());
    auto* lazy_column_coalesce_counter = _pool.add(new std::atomic<int32_t>(0));
    _scanner_ctx.format_scan_context.lazy_column_coalesce_counter = lazy_column_coalesce_counter;
    _scanner_ctx.runtime_filter_collector = _rf_probe_collector;
    _set_scan_range(&_scanner_ctx, _create_scan_range(file_path, scan_length));
    _scanner_ctx.format_scan_context.options.parquet_bloom_filter_enable = true;
    _scanner_ctx.format_scan_context.options.parquet_page_index_enable = true;

    ctx->format_scan_context.lazy_column_coalesce_counter =
            _scanner_ctx.format_scan_context.lazy_column_coalesce_counter;
    ctx->runtime_filter_collector = _scanner_ctx.runtime_filter_collector;
    _set_scan_range(ctx, _scanner_ctx.scan_range);
    ctx->format_scan_context.options.parquet_bloom_filter_enable =
            _scanner_ctx.format_scan_context.options.parquet_bloom_filter_enable;
    ctx->format_scan_context.options.parquet_page_index_enable =
            _scanner_ctx.format_scan_context.options.parquet_page_index_enable;

    ctx->format_scan_context.timezone = "Asia/Shanghai";
    ctx->format_scan_context.stats = &g_hdfs_stats;
    ctx->format_scan_context.predicate_tree = &ctx->predicates.predicate_tree;

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    Utils::make_column_info_vector(tuple_desc, &ctx->format_scan_context.materialized_columns);
    ctx->slot_descs = tuple_desc->slots();
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_scan_context(Utils::SlotDesc* slot_descs,
                                                         Utils::SlotDesc* min_max_slot_descs,
                                                         const std::string& file_path, int64_t scan_length) {
    auto* ctx = _create_scan_context(slot_descs, file_path, scan_length);
    ctx->min_max_tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, min_max_slot_descs);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_file1_base_context() {
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_BIGINT_DESC},
            {"c3", TYPE_VARCHAR_DESC},
            {"c4", TYPE_DATETIME_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file1_path, 1024);
}

HdfsScannerContext* FileReaderTest::_create_context_for_partition() {
    Utils::SlotDesc slot_descs[] = {
            {"c5", TYPE_INT_DESC},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, _file1_path, 1024);

    auto column = ColumnHelper::create_const_column<LogicalType::TYPE_INT>(1, 1);
    ctx->format_scan_context.partition_values.emplace_back(column);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_context_for_not_exist() {
    Utils::SlotDesc slot_descs[] = {
            {"c5", TYPE_INT_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file1_path, 1024);
}

HdfsScannerContext* FileReaderTest::_create_file2_base_context() {
    // tuple desc and conjuncts
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_BIGINT_DESC},
            {"c3", TYPE_VARCHAR_DESC},
            {"c4", TYPE_DATETIME_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file2_path, 850);
}

HdfsScannerContext* FileReaderTest::_create_context_for_min_max() {
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_BIGINT_DESC},
            {"c3", TYPE_VARCHAR_DESC},
            {"c4", TYPE_DATETIME_DESC},
            {""},
    };
    Utils::SlotDesc min_max_slots[] = {
            {"c1", TYPE_INT_DESC},
            {""},
    };

    auto* ctx = _create_scan_context(slot_descs, min_max_slots, _file2_path, 850);

    // create min max conjuncts
    // c1 >= 1
    _create_int_conjunct_ctxs(TExprOpcode::GE, 0, 1, &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_context_for_filter_file() {
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},      {"c2", TYPE_BIGINT_DESC}, {"c3", TYPE_VARCHAR_DESC},
            {"c4", TYPE_DATETIME_DESC}, {"c5", TYPE_INT_DESC},    {""},
    };
    auto* ctx = _create_scan_context(slot_descs, _file2_path, 850);
    // create conjuncts
    // c5 >= 1
    _create_int_conjunct_ctxs(TExprOpcode::GE, 4, 1, &ctx->format_scan_context.conjunct_ctxs_by_slot[4]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_context_for_dict_filter() {
    auto* ctx = _create_file2_base_context();
    // create conjuncts
    // c3 = "c"
    _create_string_conjunct_ctxs(TExprOpcode::EQ, 2, "c", &ctx->format_scan_context.conjunct_ctxs_by_slot[2]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_context_for_other_filter() {
    auto* ctx = _create_file2_base_context();
    // create conjuncts
    // c1 >= 4
    _create_int_conjunct_ctxs(TExprOpcode::GE, 0, 4, &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_context_for_skip_group() {
    auto* ctx = _create_file2_base_context();
    // create conjuncts
    // c1 > 10000
    _create_int_conjunct_ctxs(TExprOpcode::GE, 0, 10000, &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_file3_base_context() {
    // tuple desc and conjuncts
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},      {"c2", TYPE_BIGINT_DESC},  {"c3", TYPE_VARCHAR_DESC},
            {"c4", TYPE_DATETIME_DESC}, {"c5", TYPE_VARCHAR_DESC}, {""},
    };
    return _create_scan_context(slot_descs, _file3_path);
}

HdfsScannerContext* FileReaderTest::_create_context_for_multi_filter() {
    auto ctx = _create_file3_base_context();
    _create_string_conjunct_ctxs(TExprOpcode::EQ, 2, "c", &ctx->format_scan_context.conjunct_ctxs_by_slot[2]);
    _create_int_conjunct_ctxs(TExprOpcode::GE, 0, 4, &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_context_for_late_materialization() {
    auto ctx = _create_file3_base_context();
    _create_int_conjunct_ctxs(TExprOpcode::GE, 0, 4080, &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_file4_base_context() {
    // tuple desc and conjuncts
    // struct columns are not supported now, so we skip reading them
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c3", TYPE_VARCHAR_DESC},
            {"B1", TYPE_VARCHAR_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file4_path);
}

HdfsScannerContext* FileReaderTest::_create_file5_base_context() {
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_INT_ARRAY_ARRAY_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file5_path);
}

HdfsScannerContext* FileReaderTest::_create_context_for_struct_column() {
    auto* ctx = _create_file4_base_context();
    // create conjuncts
    // c3 = "c", c2 is not in slots, so the slot_id=1
    _create_string_conjunct_ctxs(TExprOpcode::EQ, 1, "c", &ctx->format_scan_context.conjunct_ctxs_by_slot[1]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_context_for_upper_pred() {
    auto* ctx = _create_file4_base_context();
    // create conjuncts
    // B1 = "C", c2,c4 is not in slots, so the slot_id=2
    _create_string_conjunct_ctxs(TExprOpcode::EQ, 2, "C", &ctx->format_scan_context.conjunct_ctxs_by_slot[2]);
    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_file6_base_context() {
    // tuple desc and conjuncts
    // struct columns are not supported now, so we skip reading them
    Utils::SlotDesc slot_descs[] = {
            {"col_int", TYPE_INT_DESC},
            {"col_array", TYPE_ARRAY_INT_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file6_path);
}

StatusOr<ExprContext*> FileReaderTest::_create_in_const_pred(SlotId slot_id, const std::vector<int32_t>& values,
                                                             bool has_null, bool is_runtime_filter) {
    ColumnRef* col_ref = _pool.add(new ColumnRef(TYPE_INT_DESC, slot_id));
    VectorizedInConstPredicateBuilder builder(_runtime_state, &_pool, col_ref);
    RETURN_IF_ERROR(builder.create());

    ExprContext* expr_ctx = builder.get_in_const_predicate();
    RETURN_IF_ERROR(expr_ctx->prepare(_runtime_state));

    auto* in_pred = reinterpret_cast<VectorizedInConstPredicate<TYPE_INT>*>(expr_ctx->root());
    for (auto& v : values) {
        in_pred->insert(v);
    }
    if (has_null) {
        in_pred->insert_null();
    }
    in_pred->set_is_join_runtime_filter(is_runtime_filter);
    RETURN_IF_ERROR(expr_ctx->open(_runtime_state));
    return expr_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_in_filter(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_BIGINT_DESC, 2}, {"c3", TYPE_VARCHAR_DESC, 3}, {""}};

    std::vector<int32_t> values{1, 3, 5};
    ASSIGN_OR_RETURN(auto* expr_ctx, _create_in_const_pred(slot_id, values, true, false));

    std::vector<ExprContext*> expr_ctxs{expr_ctx};
    auto scan_ctx = _create_scan_context(slot_descs, _all_null_parquet_file);
    scan_ctx->format_scan_context.conjunct_ctxs_by_slot.insert({slot_id, expr_ctxs});
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(scan_ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], nullptr,
                                           tuple_desc, _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_in_filter_normal(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"col1", TYPE_INT_DESC, 1}, {"col2", TYPE_INT_DESC, 2}, {"col3", TYPE_INT_DESC, 3},
                                    {"col4", TYPE_INT_DESC, 4}, {"col5", TYPE_INT_DESC, 5}, {""}};

    std::vector<int32_t> values{5, 6};
    ASSIGN_OR_RETURN(auto* expr_ctx, _create_in_const_pred(slot_id, values, false, false));

    std::vector<ExprContext*> expr_ctxs{expr_ctx};
    auto scan_ctx = _create_scan_context(slot_descs, _filter_row_group_path_1);
    scan_ctx->format_scan_context.conjunct_ctxs_by_slot.insert({slot_id, expr_ctxs});
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(scan_ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], nullptr,
                                           tuple_desc, _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_min_max_all_null_group(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {"c2", TYPE_BIGINT_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_int_conjunct(TExprOpcode::GE, slot_id, 4, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _all_null_parquet_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_has_null_page_bool(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c_bool", TYPE_BOOLEAN_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_int_conjunct(TExprOpcode::GE, slot_id, false, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _has_null_page_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_has_null_page_smallint(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c_smallint", TYPE_SMALLINT_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_smallint_conjunct(TExprOpcode::GT, slot_id, 3, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _has_null_page_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_has_null_page_int32(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c_int32", TYPE_INT_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_int_conjunct(TExprOpcode::GT, slot_id, 33, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _has_null_page_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_has_null_page_int64(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c_int64", TYPE_BIGINT_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_bigint_conjunct(TExprOpcode::GT, slot_id, 333, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _has_null_page_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_has_null_page_string(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c_string", TYPE_VARCHAR_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_string_conjunct(TExprOpcode::GT, slot_id, "33333", &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _has_null_page_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_has_null_page_decimal(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c_decimal", TYPE_DECIMAL128_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_decimal_conjunct(TExprOpcode::GT, slot_id, "333.300000000", &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _has_null_page_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_has_null_page_datetime(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"c_datetime", TYPE_DATETIME_DESC}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_datetime_conjunct(TExprOpcode::GT, slot_id, "2024-01-10 00:00:00", &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto scan_ctx = _create_scan_context(slot_descs, slot_descs, _has_null_page_file);
    _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.insert(
            _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs.end(), expr_ctxs.begin(), expr_ctxs.end());
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, nullptr, tuple_desc,
                                           _runtime_state, scan_ctx);

    return scan_ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_filter_row_group_update_rf(SlotId slot_id) {
    Utils::SlotDesc slot_descs[] = {{"col1", TYPE_INT_DESC, 0}, {"col2", TYPE_INT_DESC, 1}, {""}};
    auto ctx = _create_scan_context(slot_descs, _filter_row_group_path_3);
    ASSIGN_OR_RETURN(auto* rf_desc, gen_runtime_filter_desc(slot_id));

    _rf_probe_collector->add_descriptor(rf_desc);

    auto* pred_parser = _pool.add(new ConnectorPredicateParser(&ctx->slot_descs));
    auto* rf_list = _pool.add(new UnarrivedRuntimeFilterList());
    rf_list->driver_sequence = 1;
    rf_list->unarrived_runtime_filters.emplace_back(rf_desc);
    rf_list->slot_descs.emplace_back(ctx->slot_descs[0]);
    ctx->predicates.runtime_filter_scan_range_pruner = std::make_unique<RuntimeScanRangePruner>(pred_parser, *rf_list);
    ctx->format_scan_context.runtime_filter_scan_range_pruner = ctx->predicates.runtime_filter_scan_range_pruner.get();

    return ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_filter_row_group_1(SlotId slot_id, int32_t start,
                                                                                     int32_t end, bool has_null) {
    Utils::SlotDesc slot_descs[] = {{"col1", TYPE_INT_DESC, 1}, {"col2", TYPE_INT_DESC, 2}, {"col3", TYPE_INT_DESC, 3},
                                    {"col4", TYPE_INT_DESC, 4}, {"col5", TYPE_INT_DESC, 5}, {""}};
    auto ctx = _create_scan_context(slot_descs, _filter_row_group_path_1);

    auto* rf = _pool.add(new Int32RF());

    ASSIGN_OR_RETURN(auto* rf_desc, gen_runtime_filter_desc(slot_id));

    rf->get_membership_filter()->init(10);
    rf->insert(start);
    rf->insert(end);
    if (has_null) {
        rf->insert_null();
    }

    rf_desc->set_runtime_filter(rf);
    _rf_probe_collector->add_descriptor(rf_desc);

    ColumnPtr partition_col3 = ColumnHelper::create_const_column<TYPE_INT>(5, 1);
    ColumnPtr partition_col4 = ColumnHelper::create_const_column<TYPE_INT>(2, 1);
    ColumnPtr partition_col5 = ColumnHelper::create_const_null_column(1);
    ctx->format_scan_context.partition_columns.emplace_back(FormatColumnInfo{3, ctx->slot_descs[2], false});
    ctx->format_scan_context.partition_columns.emplace_back(FormatColumnInfo{4, ctx->slot_descs[3], false});
    ctx->format_scan_context.partition_columns.emplace_back(FormatColumnInfo{5, ctx->slot_descs[4], false});
    ctx->format_scan_context.partition_values.emplace_back(partition_col3);
    ctx->format_scan_context.partition_values.emplace_back(partition_col4);
    ctx->format_scan_context.partition_values.emplace_back(partition_col5);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], _rf_probe_collector,
                                           tuple_desc, _runtime_state, ctx);

    return ctx;
}

StatusOr<HdfsScannerContext*> FileReaderTest::_create_context_for_filter_page_index(SlotId slot_id, int32_t start,
                                                                                    int32_t end, bool has_null) {
    Utils::SlotDesc slot_descs[] = {{"lo_orderkey", TYPE_INT_DESC, 1}, {"col2", TYPE_INT_DESC, 2},
                                    {"col3", TYPE_INT_DESC, 3},        {"col4", TYPE_INT_DESC, 4},
                                    {"col5", TYPE_INT_DESC, 5},        {""}};

    auto* rf = _pool.add(new ComposedRuntimeBloomFilter<TYPE_INT>());
    ASSIGN_OR_RETURN(auto* rf_desc, gen_runtime_filter_desc(slot_id));

    rf->membership_filter().init(10);
    rf->insert(start);
    rf->insert(end);
    if (has_null) {
        rf->insert_null();
    }

    rf_desc->set_runtime_filter(rf);
    _rf_probe_collector->add_descriptor(rf_desc);

    Expr* min_max_predicate = nullptr;
    RuntimeFilterHelper::create_min_max_value_predicate(&_pool, slot_id, TYPE_INT, rf, &min_max_predicate);
    ExprContext* expr_ctx = _pool.add(new ExprContext(min_max_predicate));
    RETURN_IF_ERROR(expr_ctx->prepare(_runtime_state));
    RETURN_IF_ERROR(expr_ctx->open(_runtime_state));
    std::vector<ExprContext*> expr_ctxs{expr_ctx};
    auto ctx = _create_scan_context(slot_descs, _filter_row_group_path_1);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({slot_id, expr_ctxs});

    ColumnPtr partition_col3 = ColumnHelper::create_const_column<TYPE_INT>(5, 1);
    ColumnPtr partition_col4 = ColumnHelper::create_const_column<TYPE_INT>(2, 1);
    ColumnPtr partition_col5 = ColumnHelper::create_const_null_column(1);
    ctx->format_scan_context.partition_columns.emplace_back(FormatColumnInfo{3, ctx->slot_descs[2], false});
    ctx->format_scan_context.partition_columns.emplace_back(FormatColumnInfo{4, ctx->slot_descs[3], false});
    ctx->format_scan_context.partition_columns.emplace_back(FormatColumnInfo{5, ctx->slot_descs[4], false});
    ctx->format_scan_context.partition_values.emplace_back(partition_col3);
    ctx->format_scan_context.partition_values.emplace_back(partition_col4);
    ctx->format_scan_context.partition_values.emplace_back(partition_col5);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], _rf_probe_collector,
                                           tuple_desc, _runtime_state, ctx);

    return ctx;
}

HdfsScannerContext* FileReaderTest::_create_file_map_char_key_context() {
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_CHAR_INT_MAP_DESC},
            {"c3", TYPE_VARCHAR_INT_MAP_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file_map_char_key_path);
}

HdfsScannerContext* FileReaderTest::_create_file_map_base_context() {
    const TypeDescriptor type_map_map = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_VARCHAR_INT_MAP_DESC);
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_VARCHAR_INT_MAP_DESC},
            {"c3", type_map_map},
            {"c4", TYPE_VARCHAR_INTARRAY_MAP_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file_map_path);
}

HdfsScannerContext* FileReaderTest::_create_file_map_partial_materialize_context() {
    TypeDescriptor type_map_map = TypeDescriptor::create_map_type(TYPE_UNKNOWN_DESC, TYPE_VARCHAR_UNKNOWN_MAP_DESC);

    // tuple desc
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_VARCHAR_UNKNOWN_MAP_DESC},
            {"c3", type_map_map},
            {"c4", TYPE_UNKNOWN_INTARRAY_MAP_DESC},
            {""},
    };
    return _create_scan_context(slot_descs, _file_map_path);
}

HdfsScannerContext* FileReaderTest::_create_file_random_read_context(const std::string& file_path,
                                                                     Utils::SlotDesc* slot_descs) {
    return _create_scan_context(slot_descs, file_path);
}

HdfsScannerContext* FileReaderTest::_create_file_struct_in_struct_read_context(const std::string& file_path) {
    TypeDescriptor type_struct =
            TypeDescriptor::create_struct_type({"c0", "c1"}, {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});
    TypeDescriptor type_struct_in_struct =
            TypeDescriptor::create_struct_type({"c0", "c_struct"}, {TYPE_VARCHAR_DESC, type_struct});

    // tuple desc
    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_INT_DESC},
            {"c1", TYPE_INT_DESC},
            {"c_struct", type_struct},
            {"c_struct_struct", type_struct_in_struct},
            {""},
    };
    return _create_scan_context(slot_descs, file_path);
}

HdfsScannerContext* FileReaderTest::_create_file_struct_in_struct_prune_and_no_output_read_context(
        const std::string& file_path) {
    TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"c0"}, {TYPE_VARCHAR_DESC});
    TypeDescriptor type_struct_in_struct = TypeDescriptor::create_struct_type({"c_struct"}, {type_struct});

    // tuple desc
    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_INT_DESC},
            {"c_struct_struct", type_struct_in_struct},
            {""},
    };
    TupleDescriptor* tupleDescriptor = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    SlotDescriptor* slot = tupleDescriptor->slots()[1];
    TSlotDescriptorBuilder builder;
    builder.column_name(std::string(slot->col_name()))
            .type(slot->type())
            .id(slot->id())
            .nullable(slot->is_nullable())
            .is_output_column(false);
    TSlotDescriptor tslot = builder.build();
    SlotDescriptor* new_slot = _pool.add(new SlotDescriptor(tslot));
    (tupleDescriptor->slots())[1] = new_slot;
    auto ctx = _create_scan_context(slot_descs, file_path);
    ctx->format_scan_context.materialized_columns[1].decode_needed = false;

    return ctx;
}

void FileReaderTest::_create_int_conjunct_ctxs(TExprOpcode::type opcode, SlotId slot_id, int value,
                                               std::vector<ExprContext*>* conjunct_ctxs) {
    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_int_conjunct(opcode, slot_id, value, &t_conjuncts);

    ASSERT_OK(ExprFactory::create_expr_trees(&_pool, t_conjuncts, conjunct_ctxs, nullptr));
    ASSERT_OK(ExprExecutor::prepare(*conjunct_ctxs, _runtime_state));
    ASSERT_OK(ExprExecutor::open(*conjunct_ctxs, _runtime_state));
}

void FileReaderTest::_create_string_conjunct_ctxs(TExprOpcode::type opcode, SlotId slot_id, const std::string& value,
                                                  std::vector<ExprContext*>* conjunct_ctxs) {
    std::vector<TExprNode> nodes;

    TExprNode node0 = ExprsTestHelper::create_binary_pred_node(TPrimitiveType::VARCHAR, opcode);
    TExprNode node1 = ExprsTestHelper::create_slot_expr_node_t<TYPE_VARCHAR>(0, slot_id, true);
    TExprNode node2 = ExprsTestHelper::create_literal<TYPE_VARCHAR, std::string>(value, false);

    nodes.emplace_back(node0);
    nodes.emplace_back(node1);
    nodes.emplace_back(node2);

    TExpr t_expr;
    t_expr.nodes = nodes;

    std::vector<TExpr> t_conjuncts;
    t_conjuncts.emplace_back(t_expr);

    ASSERT_OK(ExprFactory::create_expr_trees(&_pool, t_conjuncts, conjunct_ctxs, nullptr));
    ASSERT_OK(ExprExecutor::prepare(*conjunct_ctxs, _runtime_state));
    ASSERT_OK(ExprExecutor::open(*conjunct_ctxs, _runtime_state));
}

void FileReaderTest::_append_struct_subfield_predicate_nodes(TExprOpcode::type opcode, SlotId slot_id,
                                                             const TypeDescriptor& type,
                                                             const std::vector<std::string>& subfiled_path,
                                                             const std::string& value, std::vector<TExprNode>* nodes) {
    TExprNode node0 = ExprsTestHelper::create_binary_pred_node(TPrimitiveType::VARCHAR, opcode);
    node0.__set_is_monotonic(true);
    nodes->emplace_back(node0);

    TExprNode node1;
    node1.node_type = TExprNodeType::SUBFIELD_EXPR;
    node1.is_nullable = true;
    node1.type = gen_type_desc(TPrimitiveType::VARCHAR);
    node1.num_children = 1;
    node1.used_subfield_names = subfiled_path;
    node1.__isset.used_subfield_names = true;
    node1.__set_is_monotonic(true);
    nodes->emplace_back(node1);

    TExprNode node2;
    node2.node_type = TExprNodeType::SLOT_REF;
    node2.type = type.to_thrift();
    node2.num_children = 0;
    TSlotRef t_slot_ref = TSlotRef();
    t_slot_ref.slot_id = slot_id;
    t_slot_ref.tuple_id = 0;
    node2.__set_slot_ref(t_slot_ref);
    node2.is_nullable = true;
    node2.__set_is_monotonic(true);
    nodes->emplace_back(node2);

    TExprNode node3;
    node3.node_type = TExprNodeType::STRING_LITERAL;
    node3.type = gen_type_desc(TPrimitiveType::VARCHAR);
    node3.num_children = 0;
    TStringLiteral string_literal;
    string_literal.value = value;
    node3.__set_string_literal(string_literal);
    node3.is_nullable = false;
    node3.__set_is_monotonic(true);
    nodes->emplace_back(node3);
}

void FileReaderTest::_create_struct_subfield_predicate_conjunct_ctxs(TExprOpcode::type opcode, SlotId slot_id,
                                                                     const TypeDescriptor& type,
                                                                     const std::vector<std::string>& subfiled_path,
                                                                     const std::string& value,
                                                                     std::vector<ExprContext*>* conjunct_ctxs) {
    std::vector<TExprNode> nodes;
    _append_struct_subfield_predicate_nodes(opcode, slot_id, type, subfiled_path, value, &nodes);

    TExpr t_expr;
    t_expr.nodes = nodes;

    std::vector<TExpr> t_conjuncts;
    t_conjuncts.emplace_back(t_expr);

    ASSERT_OK(ExprFactory::create_expr_trees(&_pool, t_conjuncts, conjunct_ctxs, nullptr));
    ASSERT_OK(ExprExecutor::prepare(*conjunct_ctxs, _runtime_state));
    ASSERT_OK(ExprExecutor::open(*conjunct_ctxs, _runtime_state));
}

THdfsScanRange* FileReaderTest::_create_scan_range(const std::string& file_path, size_t scan_length) {
    auto* scan_range = _pool.add(new THdfsScanRange());

    scan_range->relative_path = file_path;
    scan_range->file_length = std::filesystem::file_size(file_path);
    scan_range->offset = 4;
    scan_range->length = scan_length > 0 ? scan_length : scan_range->file_length;

    return scan_range;
}

void FileReaderTest::_append_column_for_chunk(LogicalType column_type, ChunkPtr* chunk) {
    auto c = ColumnHelper::create_column(TypeDescriptor::from_logical_type(column_type), true);
    (*chunk)->append_column(std::move(c), (*chunk)->num_columns());
}

ChunkPtr FileReaderTest::_create_chunk() {
    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_BIGINT, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_VARCHAR, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_DATETIME, &chunk);
    return chunk;
}

ChunkPtr FileReaderTest::_create_int_chunk() {
    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    return chunk;
}

ChunkPtr FileReaderTest::_create_multi_page_chunk() {
    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_BIGINT, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_VARCHAR, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_DATETIME, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_VARCHAR, &chunk);
    return chunk;
}

ChunkPtr FileReaderTest::_create_struct_chunk() {
    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_VARCHAR, &chunk);
    _append_column_for_chunk(LogicalType::TYPE_VARCHAR, &chunk);
    return chunk;
}

ChunkPtr FileReaderTest::_create_required_array_chunk() {
    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);

    auto c = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    chunk->append_column(std::move(c), chunk->num_columns());
    return chunk;
}

ChunkPtr FileReaderTest::_create_chunk_for_partition() {
    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    return chunk;
}

ChunkPtr FileReaderTest::_create_chunk_for_not_exist() {
    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    return chunk;
}

TEST_F(FileReaderTest, TestInit) {
    auto file_reader = _create_file_reader(_file1_path);

    // init
    auto* ctx = _create_file1_base_context();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
}

TEST_F(FileReaderTest, TestGetNext) {
    auto file_reader = _create_file_reader(_file1_path);

    // init
    auto* ctx = _create_file1_base_context();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(4, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestGetNextWithSkipID) {
    roaring64_bitmap_t* bitmap = roaring64_bitmap_create();
    roaring64_bitmap_add(bitmap, 1);

    SkipRowsContextPtr skip_rows_ctx = std::make_shared<SkipRowsContext>();
    skip_rows_ctx->deletion_bitmap = std::make_shared<DeletionBitmap>(bitmap);
    auto file = _create_file(_file1_path);
    auto file_reader =
            std::make_shared<FileReader>(config::vector_chunk_size, file.get(), std::filesystem::file_size(_file1_path),
                                         _mock_datacache_options(), nullptr, skip_rows_ctx);

    // init
    auto* ctx = _create_file1_base_context();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(3, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestGetNextPartition) {
    auto file_reader = _create_file_reader(_file1_path);
    // init
    auto* ctx = _create_context_for_partition();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_chunk_for_partition();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(4, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestGetNextEmpty) {
    auto file_reader = _create_file_reader(_file1_path);
    // init
    auto* ctx = _create_context_for_not_exist();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_chunk_for_not_exist();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(4, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestMinMaxConjunct) {
    auto file_reader = _create_file_reader(_file2_path);
    // init
    auto* ctx = _create_context_for_min_max();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(11, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestFilterFile) {
    auto file_reader = _create_file_reader(_file2_path);
    // init
    auto* ctx = _create_context_for_filter_file();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // check file is filtered
    ASSERT_TRUE(file_reader->_is_file_filtered);

    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestGetNextDictFilter) {
    auto file = _create_file(_file2_path);
    std::shared_ptr<io::SeekableInputStream> input_stream = file->stream();
    std::shared_ptr<SharedBufferedInputStream> shared_buffered_input_stream =
            std::make_shared<SharedBufferedInputStream>(input_stream, file->filename(),
                                                        std::filesystem::file_size(_file2_path));

    auto wrap_file = std::make_unique<RandomAccessFile>(shared_buffered_input_stream, file->filename());

    auto file_reader = std::make_shared<FileReader>(config::vector_chunk_size, wrap_file.get(),
                                                    std::filesystem::file_size(_file2_path), _mock_datacache_options(),
                                                    shared_buffered_input_stream.get());
    // init
    auto* ctx = _create_context_for_dict_filter();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // c3 is dict filter column
    {
        const auto& dict_column_indices =
                file_reader->_row_group_readers[0]->_column_materializer->dict_column_indices();
        ASSERT_EQ(1, dict_column_indices.size());
        int col_idx = dict_column_indices[0];
        ASSERT_EQ(2, file_reader->_row_group_readers[0]->_param.read_cols[col_idx].slot_id());
    }

    // get next
    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(3, chunk->num_rows());
    for (int i = 0; i < chunk->num_rows(); ++i) {
        std::cout << "row" << i << ": " << chunk->debug_row(i) << std::endl;
    }

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
    ASSERT_EQ(1, shared_buffered_input_stream->direct_io_count());
    ASSERT_EQ(1, shared_buffered_input_stream->shared_io_count());
}
// Several conjuncts on the same dict column must register the column (and its sub field path) only
// once; otherwise the per row group dict predicate rewrite runs N^2 times for N conjuncts.
TEST_F(FileReaderTest, TestDictFilterRegistersColumnOnceForMultipleConjuncts) {
    auto file_reader = _create_file_reader(_file2_path);
    auto* ctx = _create_file2_base_context();
    // c3 >= "c" AND c3 <= "c"
    auto& c3_conjuncts = ctx->format_scan_context.conjunct_ctxs_by_slot[2];
    for (auto opcode : {TExprOpcode::GE, TExprOpcode::LE}) {
        std::vector<ExprContext*> ctxs;
        _create_string_conjunct_ctxs(opcode, 2, "c", &ctxs);
        c3_conjuncts.insert(c3_conjuncts.end(), ctxs.begin(), ctxs.end());
    }
    ASSERT_EQ(2, c3_conjuncts.size());

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    const auto& materializer = file_reader->_row_group_readers[0]->_column_materializer;
    const auto& dict_column_indices = materializer->dict_column_indices();
    ASSERT_EQ(1, dict_column_indices.size());
    int col_idx = dict_column_indices[0];
    ASSERT_EQ(2, file_reader->_row_group_readers[0]->_param.read_cols[col_idx].slot_id());
    ASSERT_EQ(1, materializer->dict_column_sub_field_paths().at(col_idx).size());

    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(3, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestGetNextOtherFilter) {
    auto file_reader = _create_file_reader(_file2_path);
    // init
    auto* ctx = _create_context_for_other_filter();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // c1 is other conjunct filter column
    ASSERT_EQ(1u, file_reader->_row_group_readers[0]->_column_materializer->post_read_conjuncts_by_slot().count(0));
    const auto& conjunct_ctxs_by_slot = file_reader->_row_group_readers[0]->_param.conjunct_ctxs_by_slot;
    ASSERT_NE(conjunct_ctxs_by_slot.find(0), conjunct_ctxs_by_slot.end());

    // get next
    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(6, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestSkipRowGroup) {
    auto file_reader = _create_file_reader(_file2_path);
    // c1 > 10000
    auto* ctx = _create_context_for_skip_group();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(0, chunk->num_rows());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestMultiFilterWithMultiPage) {
    auto file_reader = _create_file_reader(_file3_path);
    // c3 = "c", c1 >= 4
    auto* ctx = _create_context_for_multi_filter();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // c3 is dict filter column
    {
        const auto& dict_column_indices =
                file_reader->_row_group_readers[0]->_column_materializer->dict_column_indices();
        ASSERT_EQ(1, dict_column_indices.size());
        int col_idx = dict_column_indices[0];
        ASSERT_EQ(2, file_reader->_row_group_readers[0]->_param.read_cols[col_idx].slot_id());
    }

    // c0 is conjunct filter column
    ASSERT_EQ(1u, file_reader->_row_group_readers[0]->_column_materializer->post_read_conjuncts_by_slot().count(0));
    const auto& conjunct_ctxs_by_slot = file_reader->_row_group_readers[0]->_param.conjunct_ctxs_by_slot;
    ASSERT_NE(conjunct_ctxs_by_slot.find(0), conjunct_ctxs_by_slot.end());

    // get next
    auto chunk = _create_multi_page_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(2, chunk->num_rows());
    for (int i = 0; i < chunk->num_rows(); ++i) {
        std::cout << "row" << i << ": " << chunk->debug_row(i) << std::endl;
    }

    status = file_reader->get_next(&chunk);
    // for both group_reader.cpp _do_get_next && _do_get_next_new
    ASSERT_TRUE(status.is_end_of_file() || status.ok());
}

TEST_F(FileReaderTest, TestOtherFilterWithMultiPage) {
    auto file_reader = _create_file_reader(_file3_path);

    // c1 >= 4080
    auto* ctx = _create_context_for_late_materialization();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // c0 is conjunct filter column
    ASSERT_EQ(1u, file_reader->_row_group_readers[0]->_column_materializer->post_read_conjuncts_by_slot().count(0));
    const auto& conjunct_ctxs_by_slot = file_reader->_row_group_readers[0]->_param.conjunct_ctxs_by_slot;
    ASSERT_NE(conjunct_ctxs_by_slot.find(0), conjunct_ctxs_by_slot.end());

    // get next
    while (!status.is_end_of_file()) {
        auto chunk = _create_multi_page_chunk();
        status = file_reader->get_next(&chunk);
        if (!status.ok()) {
            break;
        }
    }
    ASSERT_TRUE(status.is_end_of_file());
}

TEST_F(FileReaderTest, TestReadStructUpperColumns) {
    auto file_reader = _create_file_reader(_file4_path);

    // init
    auto* ctx = _create_context_for_struct_column();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // c3 is dict filter column
    {
        const auto& dict_column_indices =
                file_reader->_row_group_readers[0]->_column_materializer->dict_column_indices();
        ASSERT_EQ(1, dict_column_indices.size());
        int col_idx = dict_column_indices[0];
        ASSERT_EQ(1, file_reader->_row_group_readers[0]->_param.read_cols[col_idx].slot_id());
    }

    // get next
    auto chunk = _create_struct_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(3, chunk->num_rows());

    ColumnPtr int_col = chunk->get_column_by_slot_id(0);
    int i = int_col->get(0).get_int32();
    EXPECT_EQ(i, 3);

    ColumnPtr char_col = chunk->get_column_by_slot_id(2);
    Slice s = char_col->get(0).get_slice();
    std::string res(s.data, s.size);
    EXPECT_EQ(res, "C");
}

TEST_F(FileReaderTest, TestReadWithUpperPred) {
    auto file_reader = _create_file_reader(_file4_path);

    // init
    auto* ctx = _create_context_for_upper_pred();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_struct_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(3, chunk->num_rows());

    ColumnPtr int_col = chunk->get_column_by_slot_id(0);
    int i = int_col->get(0).get_int32();
    EXPECT_EQ(i, 3);

    ColumnPtr char_col = chunk->get_column_by_slot_id(2);
    Slice s = char_col->get(0).get_slice();
    std::string res(s.data, s.size);
    EXPECT_EQ(res, "C");
}

TEST_F(FileReaderTest, TestReadArray2dColumn) {
    auto file_reader = _create_file_reader(_file5_path);

    //init
    auto* ctx = _create_file5_base_context();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);

    EXPECT_EQ(file_reader->_file_metadata->num_rows(), 5);

    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    auto c = ColumnHelper::create_column(TYPE_INT_ARRAY_ARRAY_DESC, true);
    chunk->append_column(std::move(c), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(chunk->num_rows(), 5);
    EXPECT_EQ(chunk->debug_row(0), "[1, [[1,2]]]");
    EXPECT_EQ(chunk->debug_row(1), "[2, [[1,2],[3,4]]]");
    EXPECT_EQ(chunk->debug_row(2), "[3, [[1,2,3],[4]]]");
    EXPECT_EQ(chunk->debug_row(3), "[4, [[1,2,3],[4],[5]]]");
    EXPECT_EQ(chunk->debug_row(4), "[5, [[1,2,3],[4,5]]]");
}

TEST_F(FileReaderTest, TestReadRequiredArrayColumns) {
    auto file_reader = _create_file_reader(_file6_path);

    // init
    auto* ctx = _create_file6_base_context();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // get next
    auto chunk = _create_required_array_chunk();
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(1, chunk->num_rows());
    for (int i = 0; i < chunk->num_rows(); ++i) {
        std::cout << "row" << i << ": " << chunk->debug_row(i) << std::endl;
    }
}

// when key type is char or varchar, not string
// the real type is BYTE_ARRAY which is OPTIONAL
TEST_F(FileReaderTest, TestReadMapCharKeyColumn) {
    auto file_reader = _create_file_reader(_file_map_char_key_path);

    //init
    auto* ctx = _create_file_map_char_key_context();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();

    EXPECT_EQ(file_reader->row_group_size(), 1);
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);

    // c1, c2.key, c2.value, c3.key, c3.value
    EXPECT_EQ(ranges.size(), 5);

    EXPECT_EQ(file_reader->_file_metadata->num_rows(), 1);

    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    auto c = ColumnHelper::create_column(TYPE_CHAR_INT_MAP_DESC, true);
    chunk->append_column(std::move(c), chunk->num_columns());
    auto c_map1 = ColumnHelper::create_column(TYPE_VARCHAR_INT_MAP_DESC, true);
    chunk->append_column(std::move(c_map1), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    EXPECT_EQ(chunk->num_rows(), 1);
    EXPECT_EQ(chunk->debug_row(0), "[0, {'abc':123}, {'def':456}]");
}

TEST_F(FileReaderTest, TestReadMapColumn) {
    auto file_reader = _create_file_reader(_file_map_path);

    //init
    auto* ctx = _create_file_map_base_context();
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);

    // c1, c2.key, c2.value, c3.key, c3.value.key, c3.value.value, c4.key. c4.value
    EXPECT_EQ(ranges.size(), 8);

    EXPECT_EQ(file_reader->_file_metadata->num_rows(), 8);

    TypeDescriptor type_map_map = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_VARCHAR_INT_MAP_DESC);

    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    auto c = ColumnHelper::create_column(TYPE_VARCHAR_INT_MAP_DESC, true);
    chunk->append_column(std::move(c), chunk->num_columns());
    auto c_map_map = ColumnHelper::create_column(type_map_map, true);
    chunk->append_column(std::move(c_map_map), chunk->num_columns());
    auto c_map_array = ColumnHelper::create_column(TYPE_VARCHAR_INTARRAY_MAP_DESC, true);
    chunk->append_column(std::move(c_map_array), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(chunk->num_rows(), 8);
    EXPECT_EQ(chunk->debug_row(0), "[1, {'k1':0,'k2':1}, {'e1':{'f1':1,'f2':2}}, {'g1':[1,2]}]");
    EXPECT_EQ(chunk->debug_row(1),
              "[2, {'k1':1,'k3':2,'k4':3}, {'e1':{'f1':1,'f2':2},'e2':{'f1':1,'f2':2}}, {'g1':[1],'g3':[2]}]");
    EXPECT_EQ(chunk->debug_row(2), "[3, {'k2':2,'k3':3,'k5':4}, {'e1':{'f1':1,'f2':2,'f3':3}}, {'g1':[1,2,3]}]");
    EXPECT_EQ(chunk->debug_row(3), "[4, {'k1':3,'k2':4,'k3':5}, {'e2':{'f2':2}}, {'g1':[1]}]");
    EXPECT_EQ(chunk->debug_row(4), "[5, {'k3':4}, {'e2':{'f2':2}}, {'g1':[NULL]}]");
    EXPECT_EQ(chunk->debug_row(5), "[6, {'k1':NULL}, {'e2':{'f2':NULL}}, {'g1':[1]}]");
    EXPECT_EQ(chunk->debug_row(6), "[7, {'k1':1,'k2':2}, {'e2':{'f2':2}}, {'g1':[1,2,3]}]");
    EXPECT_EQ(chunk->debug_row(7), "[8, {'k3':4}, {'e1':{'f1':1,'f2':2,'f3':3}}, {'g2':[1],'g3':[2]}]");
}

TEST_F(FileReaderTest, TestReadStruct) {
    auto file_reader = _create_file_reader(_file4_path);

    // --------------init context---------------
    TypeDescriptor c2 = TypeDescriptor::create_struct_type({"f2", "f1", "f3"},
                                                           {TYPE_VARCHAR_DESC, TYPE_INT_DESC, TYPE_ARRAY_INT_DESC});
    TypeDescriptor c4_struct = TypeDescriptor::create_struct_type({"e1", "e2"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});
    TypeDescriptor c4 = TypeDescriptor::create_array_type(c4_struct);

    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC}, {"c2", c2}, {"c3", TYPE_VARCHAR_DESC}, {"c4", c4}, {"B1", TYPE_VARCHAR_DESC}, {""},
    };
    auto ctx = _create_scan_context(slot_descs, _file4_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);

    // c1, c2.f1, c2.f2, c2.f3, c3, c4.e1, c4.e2, B1
    EXPECT_EQ(ranges.size(), 8);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c2, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c4, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(1024, chunk->num_rows());

    EXPECT_EQ("[0, {f2:'a',f1:0,f3:[0,1,2]}, 'a', [{e1:0,e2:'a'},{e1:1,e2:'a'}], 'A']", chunk->debug_row(0));
    EXPECT_EQ("[1, {f2:'a',f1:1,f3:[1,2,3]}, 'a', [{e1:1,e2:'a'},{e1:2,e2:'a'}], 'A']", chunk->debug_row(1));
    EXPECT_EQ("[2, {f2:'a',f1:2,f3:[2,3,4]}, 'a', [{e1:2,e2:'a'},{e1:3,e2:'a'}], 'A']", chunk->debug_row(2));
    EXPECT_EQ("[3, {f2:'c',f1:3,f3:[3,4,5]}, 'c', [{e1:3,e2:'c'},{e1:4,e2:'c'}], 'C']", chunk->debug_row(3));
    EXPECT_EQ("[4, {f2:'c',f1:4,f3:[4,5,6]}, 'c', [{e1:4,e2:'c'},{e1:5,e2:'c'}], 'C']", chunk->debug_row(4));
    EXPECT_EQ("[5, {f2:'c',f1:5,f3:[5,6,7]}, 'c', [{e1:5,e2:'c'},{e1:6,e2:'c'}], 'C']", chunk->debug_row(5));
    EXPECT_EQ("[6, {f2:'a',f1:6,f3:[6,7,8]}, 'a', [{e1:6,e2:'a'},{e1:7,e2:'a'}], 'A']", chunk->debug_row(6));
    EXPECT_EQ("[7, {f2:'a',f1:7,f3:[7,8,9]}, 'a', [{e1:7,e2:'a'},{e1:8,e2:'a'}], 'A']", chunk->debug_row(7));
    EXPECT_EQ("[8, {f2:'a',f1:8,f3:[8,9,10]}, 'a', [{e1:8,e2:'a'},{e1:9,e2:'a'}], 'A']", chunk->debug_row(8));
    EXPECT_EQ("[9, {f2:'a',f1:9,f3:[9,10,11]}, 'a', [{e1:9,e2:'a'},{e1:10,e2:'a'}], 'A']", chunk->debug_row(9));
}

TEST_F(FileReaderTest, TestReadStructSubField) {
    auto file_reader = _create_file_reader(_file4_path);

    // --------------init context---------------
    TypeDescriptor c2 = TypeDescriptor::create_struct_type({"f1", "f3"}, {TYPE_INT_DESC, TYPE_ARRAY_INT_DESC});
    TypeDescriptor c4_struct = TypeDescriptor::create_struct_type({"e2"}, {TYPE_VARCHAR_DESC});
    TypeDescriptor c4 = TypeDescriptor::create_array_type(c4_struct);

    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC}, {"c2", c2}, {"c3", TYPE_VARCHAR_DESC}, {"c4", c4}, {"B1", TYPE_VARCHAR_DESC}, {""},
    };
    auto ctx = _create_scan_context(slot_descs, _file4_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);

    // c1, c2.f1, c2.f3, c3, c4.e2, B1
    EXPECT_EQ(ranges.size(), 6);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c2, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c4, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(1024, chunk->num_rows());

    EXPECT_EQ("[0, {f1:0,f3:[0,1,2]}, 'a', [{e2:'a'},{e2:'a'}], 'A']", chunk->debug_row(0));
    EXPECT_EQ("[1, {f1:1,f3:[1,2,3]}, 'a', [{e2:'a'},{e2:'a'}], 'A']", chunk->debug_row(1));
    EXPECT_EQ("[2, {f1:2,f3:[2,3,4]}, 'a', [{e2:'a'},{e2:'a'}], 'A']", chunk->debug_row(2));
    EXPECT_EQ("[3, {f1:3,f3:[3,4,5]}, 'c', [{e2:'c'},{e2:'c'}], 'C']", chunk->debug_row(3));
    EXPECT_EQ("[4, {f1:4,f3:[4,5,6]}, 'c', [{e2:'c'},{e2:'c'}], 'C']", chunk->debug_row(4));
    EXPECT_EQ("[5, {f1:5,f3:[5,6,7]}, 'c', [{e2:'c'},{e2:'c'}], 'C']", chunk->debug_row(5));
    EXPECT_EQ("[6, {f1:6,f3:[6,7,8]}, 'a', [{e2:'a'},{e2:'a'}], 'A']", chunk->debug_row(6));
    EXPECT_EQ("[7, {f1:7,f3:[7,8,9]}, 'a', [{e2:'a'},{e2:'a'}], 'A']", chunk->debug_row(7));
    EXPECT_EQ("[8, {f1:8,f3:[8,9,10]}, 'a', [{e2:'a'},{e2:'a'}], 'A']", chunk->debug_row(8));
    EXPECT_EQ("[9, {f1:9,f3:[9,10,11]}, 'a', [{e2:'a'},{e2:'a'}], 'A']", chunk->debug_row(9));

    //    for (int i = 0; i < 10; ++i) {
    //        std::cout << "row" << i << ": " << chunk->debug_row(i) << std::endl;
    //    }
}

TEST_F(FileReaderTest, TestReadStructAbsentSubField) {
    auto file_reader = _create_file_reader(_file4_path);

    // --------------init context---------------
    TypeDescriptor c2 = TypeDescriptor::create_struct_type(
            {"f1", "f2", "f3", "not_existed"},
            {TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_ARRAY_INT_DESC, TYPE_VARCHAR_DESC});
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", c2},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, _file4_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c2, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(1024, chunk->num_rows());

    EXPECT_EQ("[0, {f1:0,f2:'a',f3:[0,1,2],not_existed:NULL}]", chunk->debug_row(0));
    EXPECT_EQ("[1, {f1:1,f2:'a',f3:[1,2,3],not_existed:NULL}]", chunk->debug_row(1));
    EXPECT_EQ("[2, {f1:2,f2:'a',f3:[2,3,4],not_existed:NULL}]", chunk->debug_row(2));
    EXPECT_EQ("[3, {f1:3,f2:'c',f3:[3,4,5],not_existed:NULL}]", chunk->debug_row(3));
    EXPECT_EQ("[4, {f1:4,f2:'c',f3:[4,5,6],not_existed:NULL}]", chunk->debug_row(4));
}

TEST_F(FileReaderTest, TestReadStructCaseSensitive) {
    auto file_reader = _create_file_reader(_file4_path);

    // --------------init context---------------
    TypeDescriptor c2 = TypeDescriptor::create_struct_type({"F1", "F2", "F3"},
                                                           {TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_ARRAY_INT_DESC});

    Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {"c2", c2}, {""}};
    auto ctx = _create_scan_context(slot_descs, _file4_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c2, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(1024, chunk->num_rows());

    EXPECT_EQ("[0, {F1:0,F2:'a',F3:[0,1,2]}]", chunk->debug_row(0));
}

TEST_F(FileReaderTest, TestReadStructCaseSensitiveError) {
    auto file_reader = _create_file_reader(_file4_path);

    // --------------init context---------------
    TypeDescriptor c2 = TypeDescriptor::create_struct_type({"F1", "F2", "F3"},
                                                           {TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_ARRAY_INT_DESC});

    Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {"c2", c2}, {""}};
    auto ctx = _create_scan_context(slot_descs, _file4_path);
    ctx->format_scan_context.options.case_sensitive = true;
    // --------------finish init context---------------

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c2, true), chunk->num_columns());

    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(1024, chunk->num_rows());
    EXPECT_EQ("[0, NULL]", chunk->debug_row(0));
}

TEST_F(FileReaderTest, TestReadStructNull) {
    auto file_reader = _create_file_reader(_file_struct_null_path);

    // --------------init context---------------
    TypeDescriptor c1 = TypeDescriptor::create_struct_type({"c1_0", "c1_1"}, {TYPE_INT_DESC, TYPE_ARRAY_INT_DESC});
    TypeDescriptor c2_struct = TypeDescriptor::create_struct_type({"c2_0", "c2_1"}, {TYPE_INT_DESC, TYPE_INT_DESC});
    TypeDescriptor c2 = TypeDescriptor::create_array_type(c2_struct);

    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_INT_DESC}, {"c1", c1}, {"c2", c2}, {""}};

    auto ctx = _create_scan_context(slot_descs, _file_struct_null_path);
    // --------------finish init context---------------

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c1, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c2, true), chunk->num_columns());

    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(4, chunk->num_rows());

    EXPECT_EQ("[1, {c1_0:1,c1_1:[1,2,3]}, [{c2_0:1,c2_1:1},{c2_0:2,c2_1:2},{c2_0:3,c2_1:3}]]", chunk->debug_row(0));
    EXPECT_EQ("[2, {c1_0:NULL,c1_1:[2,3,4]}, [{c2_0:NULL,c2_1:2},{c2_0:NULL,c2_1:3}]]", chunk->debug_row(1));
    EXPECT_EQ("[3, {c1_0:3,c1_1:[NULL]}, [{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL}]]",
              chunk->debug_row(2));
    EXPECT_EQ("[4, {c1_0:4,c1_1:[4,5,6]}, [{c2_0:4,c2_1:NULL},{c2_0:5,c2_1:NULL},{c2_0:6,c2_1:4}]]",
              chunk->debug_row(3));
}

// An array<struct> used only through its length (/c2/OFFSET) reads one leaf of the element for the levels:
// the offsets are those of the full read, and every subfield is NULL.
TEST_F(FileReaderTest, TestReadArrayOfStructOffsetsOnly) {
    auto file_reader = _create_file_reader(_file_struct_null_path);

    TypeDescriptor c2_struct = TypeDescriptor::create_struct_type({"c2_0", "c2_1"}, {TYPE_INT_DESC, TYPE_INT_DESC});
    TypeDescriptor c2 = TypeDescriptor::create_array_type(c2_struct);
    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_INT_DESC}, {"c2", c2}, {""}};
    auto ctx = _create_scan_context(slot_descs, _file_struct_null_path);

    auto root = ColumnAccessPath::create(TAccessPathType::ROOT, "c2", 0);
    ASSERT_OK(root.status());
    auto offset = ColumnAccessPath::create(TAccessPathType::OFFSET, "OFFSET", 0, root.value()->absolute_path());
    ASSERT_OK(offset.status());
    root.value()->children().emplace_back(std::move(offset).value());
    ctx->format_scan_context.column_access_paths.emplace_back(std::move(root).value());

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);

    // c0 and a single leaf of c2's element, instead of both leaves.
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);
    EXPECT_EQ(2, ranges.size());

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(c2, true), chunk->num_columns());
    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(4, chunk->num_rows());

    EXPECT_EQ("[1, [{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL}]]", chunk->debug_row(0));
    EXPECT_EQ("[2, [{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL}]]", chunk->debug_row(1));
    EXPECT_EQ("[3, [{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL}]]", chunk->debug_row(2));
    EXPECT_EQ("[4, [{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL},{c2_0:NULL,c2_1:NULL}]]", chunk->debug_row(3));
}

TEST_F(FileReaderTest, TestReadBinary) {
    auto file_reader = _create_file_reader(_file_binary_path);

    // --------------init context---------------
    Utils::SlotDesc slot_descs[] = {{"k1", TYPE_INT_DESC}, {"k2", TYPE_VARBINARY_DESC}, {""}};

    auto ctx = _create_scan_context(slot_descs, _file_binary_path);
    // --------------finish init context---------------

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARBINARY_DESC, true), chunk->num_columns());

    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(1, chunk->num_rows());

    std::string s = chunk->debug_row(0);
    EXPECT_EQ("[6, '\017']", chunk->debug_row(0));
}

TEST_F(FileReaderTest, TestReadMapColumnWithPartialMaterialize) {
    auto file_reader = _create_file_reader(_file_map_path);

    //init
    auto* ctx = _create_file_map_partial_materialize_context();

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);

    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);

    // c1, c2.key, c3.value.key, c4.value
    EXPECT_EQ(ranges.size(), 4);

    EXPECT_EQ(file_reader->_file_metadata->num_rows(), 8);

    TypeDescriptor type_map_map = TypeDescriptor::create_map_type(TYPE_UNKNOWN_DESC, TYPE_VARCHAR_UNKNOWN_MAP_DESC);
    TypeDescriptor type_map_array = TypeDescriptor::create_map_type(TYPE_UNKNOWN_DESC, TYPE_ARRAY_INT_DESC);

    ChunkPtr chunk = std::make_shared<Chunk>();
    _append_column_for_chunk(LogicalType::TYPE_INT, &chunk);
    auto c = ColumnHelper::create_column(TYPE_VARCHAR_UNKNOWN_MAP_DESC, true);
    chunk->append_column(std::move(c), chunk->num_columns());
    auto c_map_map = ColumnHelper::create_column(type_map_map, true);
    chunk->append_column(std::move(c_map_map), chunk->num_columns());
    auto c_map_array = ColumnHelper::create_column(type_map_array, true);
    chunk->append_column(std::move(c_map_array), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(chunk->num_rows(), 8);
    EXPECT_EQ(chunk->debug_row(0), "[1, {'k1':NULL,'k2':NULL}, {NULL:{'f1':NULL,'f2':NULL}}, {NULL:[1,2]}]");
    EXPECT_EQ(chunk->debug_row(1),
              "[2, {'k1':NULL,'k3':NULL,'k4':NULL}, {NULL:{'f1':NULL,'f2':NULL},NULL:{'f1':NULL,'f2':NULL}}, "
              "{NULL:[1],NULL:[2]}]");
    EXPECT_EQ(chunk->debug_row(2),
              "[3, {'k2':NULL,'k3':NULL,'k5':NULL}, {NULL:{'f1':NULL,'f2':NULL,'f3':NULL}}, {NULL:[1,2,3]}]");
    EXPECT_EQ(chunk->debug_row(3), "[4, {'k1':NULL,'k2':NULL,'k3':NULL}, {NULL:{'f2':NULL}}, {NULL:[1]}]");
    EXPECT_EQ(chunk->debug_row(4), "[5, {'k3':NULL}, {NULL:{'f2':NULL}}, {NULL:[NULL]}]");
    EXPECT_EQ(chunk->debug_row(5), "[6, {'k1':NULL}, {NULL:{'f2':NULL}}, {NULL:[1]}]");
    EXPECT_EQ(chunk->debug_row(6), "[7, {'k1':NULL,'k2':NULL}, {NULL:{'f2':NULL}}, {NULL:[1,2,3]}]");
    EXPECT_EQ(chunk->debug_row(7), "[8, {'k3':NULL}, {NULL:{'f1':NULL,'f2':NULL,'f3':NULL}}, {NULL:[1],NULL:[2]}]");
}

TEST_F(FileReaderTest, TestReadNotNull) {
    auto file_reader = _create_file_reader(_file_col_not_null_path);

    // --------------init context---------------
    TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"a", "b"}, {TYPE_VARCHAR_DESC, TYPE_INT_DESC});
    Utils::SlotDesc slot_descs[] = {
            {"col_int", TYPE_INT_DESC},
            {"col_map", TYPE_VARCHAR_INT_MAP_DESC},
            {"col_struct", type_struct},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, _file_col_not_null_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_INT_MAP_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(3, chunk->num_rows());

    EXPECT_EQ("[1, {'a':1}, {a:'a',b:1}]", chunk->debug_row(0));
    EXPECT_EQ("[2, {'b':2,'c':3}, {a:'b',b:2}]", chunk->debug_row(1));
    EXPECT_EQ("[3, {'c':3}, {a:'c',b:3}]", chunk->debug_row(2));
}

TEST_F(FileReaderTest, TestTwoNestedLevelArray) {
    // format:
    // id: INT, b: ARRAY<ARRAY<INT>>
    const std::string filepath = "./be/test/exec/test_data/parquet_data/two_level_nested_array.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    TypeDescriptor type_array = TypeDescriptor::create_array_type(TYPE_ARRAY_INT_DESC);
    Utils::SlotDesc slot_descs[] = {
            {"id", TYPE_INT_DESC},
            {"b", type_array},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, filepath);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_array, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());

    chunk->check_or_die();

    EXPECT_EQ("[1, NULL]", chunk->debug_row(0));
    EXPECT_EQ("[2, [NULL]]", chunk->debug_row(1));
    EXPECT_EQ("[3, [NULL,NULL,NULL]]", chunk->debug_row(2));
    EXPECT_EQ("[4, [[1,2,3,4],NULL,[1,2,3,4]]]", chunk->debug_row(3));
    EXPECT_EQ("[5, [[1,2,3,4,5]]]", chunk->debug_row(4));

    size_t total_row_nums = 0;
    total_row_nums += chunk->num_rows();

    {
        while (!status.is_end_of_file()) {
            chunk->reset();
            status = file_reader->get_next(&chunk);
            chunk->check_or_die();
            total_row_nums += chunk->num_rows();
        }
    }

    EXPECT_EQ(163840, total_row_nums);
}

TEST_F(FileReaderTest, TestReadMapNull) {
    auto file_reader = _create_file_reader(_file_map_null_path);

    // --------------init context---------------
    Utils::SlotDesc slot_descs[] = {
            {"uuid", TYPE_INT_DESC},
            {"c1", TYPE_VARCHAR_INT_MAP_DESC},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, _file_map_null_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_INT_MAP_DESC, true), chunk->num_columns());

    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(3, chunk->num_rows());

    EXPECT_EQ("[1, NULL]", chunk->debug_row(0));
    EXPECT_EQ("[2, NULL]", chunk->debug_row(1));
    EXPECT_EQ("[3, NULL]", chunk->debug_row(2));
}

// Illegal parquet files, not support it anymore
TEST_F(FileReaderTest, TestReadArrayMap) {
    // optional group col_array_map (LIST) {
    //     repeated group array (MAP) {
    //         repeated group map (MAP_KEY_VALUE) {
    //             required binary key (UTF8);
    //             optional int32 value;
    //         }
    //     }
    // }

    auto file_reader = _create_file_reader(_file_array_map_path);

    // --------------init context---------------
    TypeDescriptor type_array_map = TypeDescriptor::create_array_type(TYPE_VARBINARY_INT_MAP_DESC);
    Utils::SlotDesc slot_descs[] = {
            {"uuid", TYPE_VARCHAR_DESC},
            {"col_array_map", type_array_map},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, _file_array_map_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);

    // Illegal parquet files, not support it anymore
    ASSERT_FALSE(status.ok());

    //  ASSERT_TRUE(status.ok()) << status.message();
    //  EXPECT_EQ(file_reader->_row_group_readers.size(), 1);
    //
    //  auto chunk = std::make_shared<Chunk>();
    //  chunk->append_column(ColumnHelper::create_column(type_string, true), chunk->num_columns());
    //  chunk->append_column(ColumnHelper::create_column(type_array_map, true), chunk->num_columns());
    //
    //  status = file_reader->get_next(&chunk);
    //  ASSERT_TRUE(status.ok());
    //  ASSERT_EQ(2, chunk->num_rows());
    //
    //  EXPECT_EQ("['0', [{'def':11,'abc':10},{'ghi':12},{'jkl':13}]]", chunk->debug_row(0));
    //  EXPECT_EQ("['1', [{'happy new year':11,'hello world':10},{'vary happy':12},{'ok':13}]]", chunk->debug_row(1));
}

TEST_F(FileReaderTest, TestStructArrayNull) {
    // message table {
    //  optional int32 id = 1;
    //  optional group col = 2 {
    //    optional int32 a = 3;
    //    optional group b (LIST) = 4 {
    //      repeated group list {
    //        optional group element = 5 {
    //          optional int32 c = 6;
    //          optional binary d (STRING) = 7;
    //        }
    //      }
    //    }
    //  }
    // }
    std::string filepath = "./be/test/exec/test_data/parquet_data/struct_array_null.parquet";

    // With config's vector chunk size
    {
        auto file_reader = _create_file_reader(filepath);

        // --------------init context---------------
        TypeDescriptor type_array_struct =
                TypeDescriptor::create_struct_type({"c", "d"}, {TYPE_INT_DESC, TYPE_VARBINARY_DESC});
        TypeDescriptor type_array = TypeDescriptor::create_array_type(type_array_struct);
        TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"a", "b"}, {TYPE_INT_DESC, type_array});

        Utils::SlotDesc slot_descs[] = {
                {"id", TYPE_INT_DESC},
                {"col", type_struct},
                {""},
        };
        auto ctx = _create_scan_context(slot_descs, filepath);
        // --------------finish init context---------------

        Status status = file_reader->init(&ctx->format_scan_context);
        ASSERT_TRUE(status.ok());

        EXPECT_EQ(file_reader->row_group_size(), 1);

        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
        chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());

        status = file_reader->get_next(&chunk);
        ASSERT_TRUE(status.ok());

        EXPECT_EQ("[1, NULL]", chunk->debug_row(0));
        EXPECT_EQ("[2, {a:2,b:NULL}]", chunk->debug_row(1));
        EXPECT_EQ("[3, {a:NULL,b:[NULL]}]", chunk->debug_row(2));
        EXPECT_EQ("[4, {a:4,b:[NULL]}]", chunk->debug_row(3));
        EXPECT_EQ("[5, {a:5,b:[NULL,{c:5,d:'hello'},{c:5,d:'world'},NULL,{c:5,d:NULL}]}]", chunk->debug_row(4));
        EXPECT_EQ("[6, {a:NULL,b:[{c:6,d:'hello'},NULL,{c:NULL,d:'world'}]}]", chunk->debug_row(5));
        EXPECT_EQ("[7, {a:7,b:[NULL,NULL,NULL,NULL]}]", chunk->debug_row(6));
        EXPECT_EQ("[8, {a:8,b:[{c:8,d:'hello'},{c:NULL,d:'danny'},{c:8,d:'world'}]}]", chunk->debug_row(7));

        size_t total_row_nums = 0;
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();

        {
            while (!status.is_end_of_file()) {
                chunk->reset();
                status = file_reader->get_next(&chunk);
                chunk->check_or_die();
                total_row_nums += chunk->num_rows();
            }
        }
        EXPECT_EQ(524288, total_row_nums);
    }

    // With 1024 chunk size
    {
        auto file_reader = _create_file_reader(filepath, 1024);

        // --------------init context---------------
        TypeDescriptor type_array_struct =
                TypeDescriptor::create_struct_type({"c", "d"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});
        TypeDescriptor type_array = TypeDescriptor::create_array_type(type_array_struct);
        TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"a", "b"}, {TYPE_INT_DESC, type_array});

        Utils::SlotDesc slot_descs[] = {
                {"id", TYPE_INT_DESC},
                {"col", type_struct},
                {""},
        };
        auto ctx = _create_scan_context(slot_descs, filepath);
        // --------------finish init context---------------

        Status status = file_reader->init(&ctx->format_scan_context);
        ASSERT_TRUE(status.ok());

        EXPECT_EQ(file_reader->row_group_size(), 1);

        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
        chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());

        status = file_reader->get_next(&chunk);
        ASSERT_TRUE(status.ok());

        EXPECT_EQ("[1, NULL]", chunk->debug_row(0));
        EXPECT_EQ("[2, {a:2,b:NULL}]", chunk->debug_row(1));
        EXPECT_EQ("[3, {a:NULL,b:[NULL]}]", chunk->debug_row(2));
        EXPECT_EQ("[4, {a:4,b:[NULL]}]", chunk->debug_row(3));
        EXPECT_EQ("[5, {a:5,b:[NULL,{c:5,d:'hello'},{c:5,d:'world'},NULL,{c:5,d:NULL}]}]", chunk->debug_row(4));
        EXPECT_EQ("[6, {a:NULL,b:[{c:6,d:'hello'},NULL,{c:NULL,d:'world'}]}]", chunk->debug_row(5));
        EXPECT_EQ("[7, {a:7,b:[NULL,NULL,NULL,NULL]}]", chunk->debug_row(6));
        EXPECT_EQ("[8, {a:8,b:[{c:8,d:'hello'},{c:NULL,d:'danny'},{c:8,d:'world'}]}]", chunk->debug_row(7));

        size_t total_row_nums = 0;
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();

        {
            while (!status.is_end_of_file()) {
                chunk->reset();
                status = file_reader->get_next(&chunk);
                chunk->check_or_die();
                total_row_nums += chunk->num_rows();
            }
        }
        EXPECT_EQ(524288, total_row_nums);
    }
}

TEST_F(FileReaderTest, TestComplexTypeNotNull) {
    // message table {
    //  optional int32 id = 1;
    //  optional group col = 2 {
    //    optional int32 a = 3;
    //    optional group b (LIST) = 4 {
    //      repeated group list {
    //        optional group element = 5 {
    //          optional int32 c = 6;
    //          optional binary d (STRING) = 7;
    //        }
    //      }
    //    }
    //  }
    // }

    std::string filepath = "./be/test/exec/test_data/parquet_data/complex_subfield_not_null.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    TypeDescriptor type_array_struct =
            TypeDescriptor::create_struct_type({"c", "d"}, {TYPE_INT_DESC, TYPE_VARBINARY_DESC});
    TypeDescriptor type_array = TypeDescriptor::create_array_type(type_array_struct);
    TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"a", "b"}, {TYPE_INT_DESC, type_array});

    Utils::SlotDesc slot_descs[] = {
            {"id", TYPE_INT_DESC},
            {"col", type_struct},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, filepath);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ("[1, {a:1,b:[{c:1,d:'hello'}]}]", chunk->debug_row(0));
    EXPECT_EQ("[2, {a:2,b:[{c:2,d:'hello'},NULL,{c:2,d:NULL}]}]", chunk->debug_row(1));
    EXPECT_EQ("[3, {a:3,b:[NULL,NULL]}]", chunk->debug_row(2));
    EXPECT_EQ("[4, {a:4,b:[NULL,{c:4,d:NULL}]}]", chunk->debug_row(3));

    size_t total_row_nums = 0;
    chunk->check_or_die();
    total_row_nums += chunk->num_rows();

    {
        while (!status.is_end_of_file()) {
            chunk->reset();
            status = file_reader->get_next(&chunk);
            chunk->check_or_die();
            total_row_nums += chunk->num_rows();
        }
    }

    EXPECT_EQ(262144, total_row_nums);
}

// Legacy two-level nested list written by Hudi (parquet-avro):
//   optional group c (LIST) {
//     repeated group array (LIST) {
//       repeated int32 array;
//     }
//   }
// The single repeated child makes it a nested list, not a list of struct<array>.
TEST_F(FileReaderTest, TestHudiMORTwoNestedLevelArray) {
    // format:
    // b: varchar
    // c: ARRAY<ARRAY<INT>>
    const std::string filepath = "./be/test/exec/test_data/parquet_data/hudi_mor_two_level_nested_array.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    Utils::SlotDesc slot_descs[] = {
            {"b", TYPE_VARCHAR_DESC},
            {"c", TYPE_INT_ARRAY_ARRAY_DESC},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, filepath);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);

    ASSERT_TRUE(status.ok()) << status.message();

    EXPECT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_ARRAY_ARRAY_DESC, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());

    chunk->check_or_die();

    EXPECT_EQ("['hello', [[10,20,30],[40,50,60,70]]]", chunk->debug_row(0));
    EXPECT_EQ("[NULL, [[30,40],[10,20,30]]]", chunk->debug_row(1));
    EXPECT_EQ("['hello', NULL]", chunk->debug_row(2));
}

TEST_F(FileReaderTest, TestLateMaterializationAboutRequiredComplexType) {
    // Schema:
    //  message schema {
    //    required int64 a (INTEGER(64,true));
    //    required group b {
    //      required int64 b1 (INTEGER(64,true));
    //      required int64 b2 (INTEGER(64,true));
    //  }
    //    required group c (MAP) {
    //      repeated group key_value {
    //        required int64 key (INTEGER(64,true));
    //        required int64 value (INTEGER(64,true));
    //      }
    //    }
    //  }
    const std::string filepath = "./be/test/formats/parquet/test_data/map_struct_subfield_required.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    TypeDescriptor type_b = TypeDescriptor::create_struct_type({"b1", "b2"}, {TYPE_INT_DESC, TYPE_INT_DESC});

    Utils::SlotDesc slot_descs[] = {
            {"a", TYPE_INT_DESC},
            {"b", type_b},
            {"c", TYPE_INT_INT_MAP_DESC},
            {""},
    };

    auto ctx = _create_scan_context(slot_descs, filepath);

    _create_int_conjunct_ctxs(TExprOpcode::EQ, 0, 8000, &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 3);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_b, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_INT_MAP_DESC, true), chunk->num_columns());

    ASSERT_EQ(1u, file_reader->_row_group_readers[0]->_column_materializer->post_read_conjuncts_by_slot().count(0));
    const auto& conjunct_ctxs_by_slot = file_reader->_row_group_readers[0]->_param.conjunct_ctxs_by_slot;
    ASSERT_NE(conjunct_ctxs_by_slot.find(0), conjunct_ctxs_by_slot.end());

    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        if (!status.ok() && !status.is_end_of_file()) {
            std::cout << status.message() << std::endl;
            break;
        }
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() == 1) {
            EXPECT_EQ("[8000, {b1:8000,b2:8000}, {8000:8000}]", chunk->debug_row(0));
        }
    }

    EXPECT_EQ(1, total_row_nums);
}

TEST_F(FileReaderTest, TestLateMaterializationAboutOptionalComplexType) {
    // Schema:
    // message schema {
    //  optional int64 a (INTEGER(64,true));
    //  optional group b {
    //    optional int64 b1 (INTEGER(64,true));
    //    optional int64 b2 (INTEGER(64,true));
    //  }
    //  optional group c (MAP) {
    //    repeated group key_value {
    //      required int64 key (INTEGER(64,true));
    //      optional int64 value (INTEGER(64,true));
    //    }
    //  }
    // }
    const std::string filepath = "./be/test/formats/parquet/test_data/map_struct_subfield_optional.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    TypeDescriptor type_b = TypeDescriptor::create_struct_type({"b1", "b2"}, {TYPE_INT_DESC, TYPE_INT_DESC});

    Utils::SlotDesc slot_descs[] = {
            {"a", TYPE_INT_DESC},
            {"b", type_b},
            {"c", TYPE_INT_INT_MAP_DESC},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, filepath);

    _create_int_conjunct_ctxs(TExprOpcode::EQ, 0, 8000, &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    EXPECT_EQ(file_reader->row_group_size(), 3);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_b, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_INT_MAP_DESC, true), chunk->num_columns());

    ASSERT_EQ(1u, file_reader->_row_group_readers[0]->_column_materializer->post_read_conjuncts_by_slot().count(0));
    const auto& conjunct_ctxs_by_slot = file_reader->_row_group_readers[0]->_param.conjunct_ctxs_by_slot;
    ASSERT_NE(conjunct_ctxs_by_slot.find(0), conjunct_ctxs_by_slot.end());

    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() == 1) {
            EXPECT_EQ("[8000, {b1:8000,b2:8000}, {8000:8000}]", chunk->debug_row(0));
        }
    }

    EXPECT_EQ(1, total_row_nums);
}

TEST_F(FileReaderTest, CheckDictOutofBouds) {
    const std::string filepath = "./be/test/exec/test_data/parquet_scanner/type_mismatch_decode_min_max.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    TypeDescriptor type_is_collection = TYPE_INT_DESC;
    TypeDescriptor type_is_center = TYPE_INT_DESC;
    TypeDescriptor type_is_cloud = TYPE_INT_DESC;
    TypeDescriptor type_is_original = TYPE_INT_DESC;

    Utils::SlotDesc slot_descs[] = {
            {"vin", TYPE_VARCHAR_DESC},
            {"type_log_domain", TYPE_VARCHAR_DESC},
            {"file_name", TYPE_VARCHAR_DESC},
            {"is_collection", type_is_collection},
            {"is_center", type_is_center},
            {"is_cloud", type_is_cloud},
            {"collection_time", TYPE_VARCHAR_DESC},
            {"center_time", TYPE_VARCHAR_DESC},
            {"cloud_time", TYPE_VARCHAR_DESC},
            {"error_collection_tips", TYPE_VARCHAR_DESC},
            {"error_center_tips", TYPE_VARCHAR_DESC},
            {"error_cloud_tips", TYPE_VARCHAR_DESC},
            {"error_collection_time", TYPE_VARCHAR_DESC},
            {"error_center_time", TYPE_VARCHAR_DESC},
            {"error_cloud_time", TYPE_VARCHAR_DESC},
            {"original_time", TYPE_VARCHAR_DESC},
            {"is_original", type_is_original},
            {""},
    };

    auto ctx = _create_scan_context(slot_descs, filepath);

    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_is_collection, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_is_center, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_is_cloud, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_is_original, true), chunk->num_columns());

    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        if (!status.ok()) {
            break;
        }
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
    }
    EXPECT_EQ(0, total_row_nums);
}

TEST_F(FileReaderTest, CheckLargeParquetHeader) {
    const std::string filepath = "./be/test/formats/parquet/test_data/large_page_header.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    Utils::SlotDesc slot_descs[] = {
            {"myString", TYPE_VARCHAR_DESC},
            {"myInteger", TYPE_INT_DESC},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, filepath);

    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());

    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        if (!status.ok()) {
            std::cout << status.message() << std::endl;
            break;
        }
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
    }
    EXPECT_EQ(5, total_row_nums);
}

TEST_F(FileReaderTest, TestMinMaxForIcebergTable) {
    // Schema:
    // message table {
    //  required binary data (STRING) = 1;
    //  required group struct = 2 {
    //    optional binary x (STRING) = 4;
    //    optional binary y (STRING) = 5;
    //  }
    //  required int32 int = 3;
    // }
    const std::string filepath =
            "./be/test/formats/parquet/test_data/iceberg_schema_evolution/iceberg_string_map_string.parquet";
    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    TIcebergSchema schema = TIcebergSchema{};

    TIcebergSchemaField field_data{};
    field_data.__set_field_id(1);
    field_data.__set_name("data");

    TIcebergSchemaField field_struct{};
    field_struct.__set_field_id(2);
    field_struct.__set_name("struct");

    TIcebergSchemaField field_struct_a{};
    field_struct_a.__set_field_id(4);
    field_struct_a.__set_name("x");

    TIcebergSchemaField field_struct_b{};
    field_struct_b.__set_field_id(5);
    field_struct_b.__set_name("y");

    std::vector<TIcebergSchemaField> subfields{field_struct_a, field_struct_b};
    field_struct.__set_children(subfields);

    TIcebergSchemaField field_int{};
    field_int.__set_field_id(3);
    field_int.__set_name("int");

    std::vector<TIcebergSchemaField> fields{field_data, field_struct, field_int};
    schema.__set_fields(fields);

    TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"x", "y"}, {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});

    Utils::SlotDesc slot_descs[] = {
            {"data", TYPE_VARCHAR_DESC, 0},
            {"struct", type_struct, 1},
            {"int", TYPE_INT_DESC, 2},
            {""},
    };
    Utils::SlotDesc min_max_slots[] = {
            {"int", TYPE_INT_DESC, 2},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, min_max_slots, filepath);
    ctx->format_scan_context.lake_schema = &schema;

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_int_conjunct(TExprOpcode::GE, 2, 5, &t_conjuncts);
    ParquetUTBase::append_int_conjunct(TExprOpcode::LE, 2, 5, &t_conjuncts);

    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                        &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());

    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() == 1) {
            EXPECT_EQ("['hello', {x:'world',y:'danny'}, 5]", chunk->debug_row(0));
        }
    }

    EXPECT_EQ(1, total_row_nums);
}

TEST_F(FileReaderTest, TestRandomReadWith2PageSize) {
    std::random_device rd;
    std::mt19937 rng(rd());

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true), chunk->num_columns());

    // c0 = np.arange(1, 20001)
    // c1 = np.arange(20000, 0, -1)
    // data = {
    //     'c0': c0,
    //     'c1': c1
    // }
    // df = pd.DataFrame(data)
    // df_with_dict = pd.DataFrame({
    //     "c0": df["c0"],
    //     "c1": df["c1"],
    //     "c2": df.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else str(x["c0"] % 100), axis = 1),
    //     "c3": df.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else [x["c0"] % 1000, pd.NA, x["c1"] % 1000], axis = 1)
    // })
    const std::string small_page_file = "./be/test/formats/parquet/test_data/read_range_test.parquet";

    // c0 = np.arange(1, 100001)
    // c1 = np.arange(100000, 0, -1)
    // data = {
    //     'c0': c0,
    //     'c1': c1
    // }
    // df = pd.DataFrame(data)
    // df_with_dict = pd.DataFrame({
    //     "c0": df["c0"],
    //     "c1": df["c1"],
    //     "c2": df.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else str(x["c0"] % 100), axis = 1),
    //     "c3": df.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else [x["c0"] % 1000, pd.NA, x["c1"] % 1000], axis = 1)
    // })
    const std::string big_page_file = "./be/test/formats/parquet/test_data/read_range_big_page_test.parquet";

    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_INT_DESC}, {"c1", TYPE_INT_DESC}, {"c2", TYPE_VARCHAR_DESC}, {"c3", TYPE_ARRAY_INT_DESC}, {""}};

    // for small page 1000 values / page
    // for big page 10000 values / page
    for (size_t index = 0; index < 2; index++) {
        const std::string& file_path = index == 0 ? small_page_file : big_page_file;
        std::cout << "file_path: " << file_path << std::endl;

        std::uniform_int_distribution<int> dist_small(1, 20000);
        std::uniform_int_distribution<int> dist_big(1, 100000);

        std::set<int32_t> in_oprands;
        auto _print_in_predicate = [&]() {
            std::stringstream ss;
            ss << "predicate: in ( ";
            for (int32_t op : in_oprands) {
                ss << op << " ";
            }
            ss << ")";
            return ss.str();
        };
        std::vector<int32_t> in_oprand_sizes{5, 50};
        for (int32_t in_oprand_size : in_oprand_sizes) {
            // use 20 to save ci's time, change bigger to test more case
            for (int32_t i = 0; i < 20; i++) {
                in_oprands.clear();
                for (int32_t j = 0; j < in_oprand_size; j++) {
                    int32_t num = index == 0 ? dist_small(rng) : dist_big(rng);
                    in_oprands.emplace(num);
                }
                auto ctx = _create_file_random_read_context(file_path, slot_descs);
                ctx->format_scan_context.conjunct_ctxs_by_slot[0].clear();
                std::vector<TExpr> t_conjuncts;
                ParquetUTBase::create_in_predicate_int_conjunct_ctxs(TExprOpcode::FILTER_IN, 0, in_oprands,
                                                                     &t_conjuncts);
                ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                                    &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);

                auto file_reader = _create_file_reader(file_path);

                Status status = file_reader->init(&ctx->format_scan_context);
                ASSERT_TRUE(status.ok());
                size_t total_row_nums = 0;
                while (!status.is_end_of_file()) {
                    chunk->reset();
                    status = file_reader->get_next(&chunk);
                    chunk->check_or_die();
                    total_row_nums += chunk->num_rows();
                    if (!status.ok() && !status.is_end_of_file()) {
                        std::cout << status.message() << std::endl;
                        DCHECK(false) << "file path: " << file_path << ", " << _print_in_predicate();
                    }
                    // check row value
                    if (chunk->num_rows() > 0) {
                        ColumnPtr c0 = chunk->get_column_by_index(0);
                        ColumnPtr c1 = chunk->get_column_by_index(1);
                        ColumnPtr c2 = chunk->get_column_by_index(2);
                        ColumnPtr c3 = chunk->get_column_by_index(3);
                        for (size_t row_index = 0; row_index < chunk->num_rows(); row_index++) {
                            int32_t c0_value = c0->get(row_index).get_int32();
                            bool flag = (in_oprands.find(c0_value) != in_oprands.end());
                            int32_t c1_value = c1->get(row_index).get_int32();
                            flag &= index == 0 ? c0_value + c1_value == 20001 : c0_value + c1_value == 100001;
                            if (c0_value % 10 == 0) {
                                flag &= c2->is_null(row_index);
                                flag &= c3->is_null(row_index);
                            } else {
                                flag &= (!c2->is_null(row_index));
                                flag &= (!c3->is_null(row_index));
                                if (!flag) {
                                    std::cout << "file path: " << file_path << ", " << _print_in_predicate();
                                }
                                EXPECT_TRUE(flag);
                                std::string expected_string = std::to_string(c0_value % 100);
                                Slice expected_value = Slice(expected_string);
                                Slice c2_value = c2->get(row_index).get_slice();
                                flag &= (c2_value == expected_value);
                                DatumArray c3_value = c3->get(row_index).get_array();
                                flag &= (c3_value.size() == 3) && (!c3_value[0].is_null()) &&
                                        (c3_value[0].get_int32() == (c0_value % 1000)) && (c3_value[1].is_null()) &&
                                        (!c3_value[2].is_null()) && (c3_value[2].get_int32() == (c1_value % 1000));
                            }
                            if (!flag) {
                                std::cout << "file path: " << file_path << ", " << _print_in_predicate();
                            }
                            EXPECT_TRUE(flag);
                        }
                    }
                }
                EXPECT_EQ(total_row_nums, in_oprands.size());
            }
        }
    }
}

TEST_F(FileReaderTest, TestStructSubfieldDictFilter) {
    /*
    c1 = np.arange(10000, 0, -1)
    data = {
        'c1': c1
    }
    data['c0'] = np.arange(1, 10001)
    data['c1'] = np.arange(10000, 0, -1)
    df = pd.DataFrame(data)
    df_dict = pd.DataFrame({
        "c_struct": df.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else {"c1": str(x["c1"] % 100), "c0": str(x["c0"] % 100)}, axis=1),
        "c0": df["c0"],
        "c1": df["c1"]
    })
    df_with_dict = pd.DataFrame({
        "c0": df_dict["c0"],
        "c1": df_dict["c1"],
        "c_struct" : df_dict["c_struct"],
        "c_struct_struct" : df_dict.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else {"c0" : str(x["c0"] % 100), "c_struct" : x["c_struct"]}, axis = 1)
    })
     */
    const std::string struct_in_struct_file_path =
            "./be/test/formats/parquet/test_data/test_parquet_struct_in_struct.parquet";
    auto ctx = _create_file_struct_in_struct_read_context(struct_in_struct_file_path);

    TypeDescriptor type_struct =
            TypeDescriptor::create_struct_type({"c0", "c1"}, {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});
    TypeDescriptor type_struct_in_struct =
            TypeDescriptor::create_struct_type({"c0", "c_struct"}, {TYPE_VARCHAR_DESC, type_struct});

    std::vector<std::string> subfield_path({"c_struct", "c0"});
    _create_struct_subfield_predicate_conjunct_ctxs(TExprOpcode::EQ, 3, type_struct_in_struct, subfield_path, "55",
                                                    &ctx->format_scan_context.conjunct_ctxs_by_slot[3]);
    // Use a small chunk size so that the scan takes multiple rounds and some ranges are fully
    // filtered out by the dict filter (hit_count == 0), exercising the temporary dict-code
    // column restore path in ScalarColumnReader.
    auto file_reader = _create_file_reader(struct_in_struct_file_path, 13);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct_in_struct, true), chunk->num_columns());

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    const auto& dict_column_indices = file_reader->_row_group_readers[0]->_column_materializer->dict_column_indices();
    const auto& dict_column_sub_field_paths =
            file_reader->_row_group_readers[0]->_column_materializer->dict_column_sub_field_paths();
    ASSERT_EQ(1, dict_column_indices.size());
    ASSERT_EQ(3, dict_column_indices[0]);
    ASSERT_EQ(1, dict_column_sub_field_paths.size());
    ASSERT_EQ(1, dict_column_sub_field_paths.at(3).size());
    ASSERT_EQ(subfield_path, dict_column_sub_field_paths.at(3)[0]);
    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() != 0) {
            ASSERT_EQ("{c0:'55',c_struct:{c0:'55',c1:'46'}}", chunk->get_column_by_slot_id(3)->debug_item(0));
            const auto& c_struct_struct = chunk->get_column_by_slot_id(3);
            expect_string_data_column(get_struct_field_column(c_struct_struct, "c0"));
            ColumnPtr c_struct = get_struct_field_column(c_struct_struct, "c_struct");
            expect_string_data_column(get_struct_field_column(c_struct, "c0"));
            expect_string_data_column(get_struct_field_column(c_struct, "c1"));
        }
    }
    EXPECT_EQ(100, total_row_nums);
}
// Different sub field paths of one struct column are still registered separately, while repeated
// conjuncts on the same sub field path are registered once.
TEST_F(FileReaderTest, TestStructDictFilterRegistersEachSubFieldPathOnce) {
    const std::string struct_in_struct_file_path =
            "./be/test/formats/parquet/test_data/test_parquet_struct_in_struct.parquet";
    auto ctx = _create_file_struct_in_struct_read_context(struct_in_struct_file_path);

    TypeDescriptor type_struct =
            TypeDescriptor::create_struct_type({"c0", "c1"}, {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});
    TypeDescriptor type_struct_in_struct =
            TypeDescriptor::create_struct_type({"c0", "c_struct"}, {TYPE_VARCHAR_DESC, type_struct});

    std::vector<std::string> inner_path({"c_struct", "c0"});
    std::vector<std::string> outer_path({"c0"});
    auto& conjuncts = ctx->format_scan_context.conjunct_ctxs_by_slot[3];
    auto add_conjunct = [&](TExprOpcode::type opcode, const std::vector<std::string>& path) {
        std::vector<ExprContext*> ctxs;
        _create_struct_subfield_predicate_conjunct_ctxs(opcode, 3, type_struct_in_struct, path, "55", &ctxs);
        conjuncts.insert(conjuncts.end(), ctxs.begin(), ctxs.end());
    };
    // c_struct_struct.c_struct.c0 = '55' AND c_struct_struct.c_struct.c0 >= '55' AND c_struct_struct.c0 = '55'
    add_conjunct(TExprOpcode::EQ, inner_path);
    add_conjunct(TExprOpcode::GE, inner_path);
    add_conjunct(TExprOpcode::EQ, outer_path);
    ASSERT_EQ(3, conjuncts.size());

    auto file_reader = _create_file_reader(struct_in_struct_file_path);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct_in_struct, true), chunk->num_columns());

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    const auto& materializer = file_reader->_row_group_readers[0]->_column_materializer;
    const auto& dict_column_indices = materializer->dict_column_indices();
    const auto& dict_column_sub_field_paths = materializer->dict_column_sub_field_paths();
    ASSERT_EQ(1, dict_column_indices.size());
    ASSERT_EQ(3, dict_column_indices[0]);
    ASSERT_EQ(2, dict_column_sub_field_paths.at(3).size());
    ASSERT_EQ(inner_path, dict_column_sub_field_paths.at(3)[0]);
    ASSERT_EQ(outer_path, dict_column_sub_field_paths.at(3)[1]);

    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        ASSERT_TRUE(status.ok() || status.is_end_of_file());
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() != 0) {
            ASSERT_EQ("{c0:'55',c_struct:{c0:'55',c1:'46'}}", chunk->get_column_by_slot_id(3)->debug_item(0));
        }
    }
    EXPECT_EQ(100, total_row_nums);
}

// Reproduce: when a chunk is fully filtered (hit_count==0), the ScalarColumnReader's
// fill_dst_column() is skipped and the subfield slot is left pointing at the internal
// Int32 dict-code column. The next chunk that does survive then reads/fills against
// a wrong column type, causing a type-mismatch crash or corrupt output.
// Using chunk_size=30 ensures the first chunk (rows 1-30, c0%100 in 1..30) has no
// match for c_struct.c0='55', forcing the skipped-fill path before a matching chunk.
TEST_F(FileReaderTest, TestStructSubfieldDictCodeNoLeakOnSkippedFill) {
    const std::string struct_in_struct_file_path =
            "./be/test/formats/parquet/test_data/test_parquet_struct_in_struct.parquet";
    auto ctx = _create_file_struct_in_struct_read_context(struct_in_struct_file_path);

    TypeDescriptor type_struct =
            TypeDescriptor::create_struct_type({"c0", "c1"}, {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});
    TypeDescriptor type_struct_in_struct =
            TypeDescriptor::create_struct_type({"c0", "c_struct"}, {TYPE_VARCHAR_DESC, type_struct});

    std::vector<std::string> subfield_path({"c_struct", "c0"});
    _create_struct_subfield_predicate_conjunct_ctxs(TExprOpcode::EQ, 3, type_struct_in_struct, subfield_path, "55",
                                                    &ctx->format_scan_context.conjunct_ctxs_by_slot[3]);

    // Small chunk size: first chunk (rows 1-30) has no match for c_struct.c0='55',
    // so hit_count==0 and fill is skipped — this is what triggers the bug.
    auto file_reader = _create_file_reader(struct_in_struct_file_path, 30);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct_in_struct, true), chunk->num_columns());

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());

    // After a successful fill (get_next returns >0 rows), verify that the inner
    // struct subfield c_struct.c0 in _read_chunk is still a binary column.
    // Without the fix, gap B leaves _ori_column pointing at _tmp_code_column (Int32),
    // so fill_dst_column "restores" c0 to Int32 instead of Binary — detectable here.
    auto assert_read_chunk_c_struct_c0_is_binary = [&]() {
        const auto& rg = file_reader->_row_group_readers[0];
        const ChunkPtr& rc = rg->_column_materializer->read_chunk();
        ASSERT_TRUE(rc != nullptr);
        // Use as_mutable_raw_ptr() to navigate const ColumnPtr& without casts.
        auto* outer_col = rc->get_column_by_slot_id(3)->as_mutable_raw_ptr();
        auto* outer_nullable = down_cast<NullableColumn*>(outer_col);
        auto* outer_struct = down_cast<StructColumn*>(outer_nullable->data_column_raw_ptr());
        auto c_struct_r = outer_struct->field_column("c_struct");
        ASSERT_TRUE(c_struct_r.ok());
        auto* inner_nullable = down_cast<NullableColumn*>(c_struct_r.value()->as_mutable_raw_ptr());
        auto* inner_struct = down_cast<StructColumn*>(inner_nullable->data_column_raw_ptr());
        auto c0_r = inner_struct->field_column("c0");
        ASSERT_TRUE(c0_r.ok());
        // c0 is NullableColumn(BinaryColumn); unwrap to check the data column type.
        Column* c0_data = ColumnHelper::get_data_column(c0_r.value()->as_mutable_raw_ptr());
        ASSERT_TRUE(c0_data->is_binary())
                << "Bug: c_struct.c0 in _read_chunk leaked as dict-code column: " << c0_r.value()->get_name();
    };

    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        ASSERT_TRUE(status.ok() || status.is_end_of_file()) << status.message();
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() != 0) {
            ASSERT_EQ("{c0:'55',c_struct:{c0:'55',c1:'46'}}", chunk->get_column_by_slot_id(3)->debug_item(0));
            // Verify internal state: c_struct.c0 must be binary, not a leaked Int32 dict-code column.
            assert_read_chunk_c_struct_c0_is_binary();
        }
    }
    EXPECT_EQ(100, total_row_nums);
}

TEST_F(FileReaderTest, TestStructSubfieldZonemap) {
    const std::string struct_in_struct_file_path =
            "./be/test/formats/parquet/test_data/test_parquet_struct_in_struct.parquet";

    auto file = _create_file(struct_in_struct_file_path);

    TypeDescriptor type_struct = TypeDescriptor::from_logical_type(LogicalType::TYPE_STRUCT);
    type_struct.children.emplace_back(TYPE_VARCHAR_DESC);
    type_struct.field_names.emplace_back("c0");

    type_struct.children.emplace_back(TYPE_VARCHAR_DESC);
    type_struct.field_names.emplace_back("c1");

    TypeDescriptor type_struct_in_struct = TypeDescriptor::from_logical_type(LogicalType::TYPE_STRUCT);
    type_struct_in_struct.children.emplace_back(TYPE_VARCHAR_DESC);
    type_struct_in_struct.field_names.emplace_back("c0");

    type_struct_in_struct.children.emplace_back(type_struct);
    type_struct_in_struct.field_names.emplace_back("c_struct");

    std::vector<std::string> subfield_path({"c_struct", "c0"});
    std::vector<ExprContext*> expr_ctxs;
    _create_struct_subfield_predicate_conjunct_ctxs(TExprOpcode::EQ, 3, type_struct_in_struct, subfield_path, "0",
                                                    &expr_ctxs);
    auto ctx = _create_file_struct_in_struct_read_context(struct_in_struct_file_path);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({3, expr_ctxs});

    auto file_reader = std::make_shared<FileReader>(config::vector_chunk_size, file.get(),
                                                    std::filesystem::file_size(struct_in_struct_file_path));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct_in_struct, true), chunk->num_columns());

    // setup OlapScanConjunctsManager
    // TypeDescriptor type_struct = TypeDescriptor::from_logical_type(LogicalType::TYPE_STRUCT);
    // type_struct.children.emplace_back(TYPE_VARCHAR_DESC);
    // type_struct.field_names.emplace_back("c0");
    //
    // type_struct.children.emplace_back(TYPE_VARCHAR_DESC);
    // type_struct.field_names.emplace_back("c1");
    //
    // TypeDescriptor type_struct_in_struct = TypeDescriptor::from_logical_type(LogicalType::TYPE_STRUCT);
    // type_struct_in_struct.children.emplace_back(TYPE_VARCHAR_DESC);
    // type_struct_in_struct.field_names.emplace_back("c0");
    //
    // type_struct_in_struct.children.emplace_back(type_struct);
    // type_struct_in_struct.field_names.emplace_back("c_struct");

    // tuple desc
    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_INT_DESC},
            {"c1", TYPE_INT_DESC},
            {"c_struct", type_struct},
            {"c_struct_struct", type_struct_in_struct},
            {""},
    };
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    // RETURN_IF_ERROR(ExprExecutor::clone_if_not_exists(state, &_pool, _min_max_conjunct_ctxs, &cloned_conjunct_ctxs));
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[3], nullptr, tuple_desc,
                                           _runtime_state, ctx);
    for (const auto& [cid, col_children] : ctx->predicates.predicate_tree.root().col_children_map()) {
        for (const auto& child : col_children) {
            std::cout << "pred type" << child.col_pred()->type() << "pred" << child.debug_string() << std::endl;
        }
    }
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(1, file_reader->_group_reader_param.stats->filtered_row_groups);
    EXPECT_EQ(0, file_reader->_row_group_readers.size());
    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
    }
    EXPECT_EQ(0, total_row_nums);
}

TEST_F(FileReaderTest, bloom_filter_reader) {
    const std::string bloom_filter_file = "./be/test/formats/parquet/test_data/sample.parquet";
    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_BOOLEAN_DESC}, {"c1", TYPE_VARCHAR_DESC}, {""}};
    auto file_reader = _create_file_reader(bloom_filter_file);
    auto ctx = _create_file_random_read_context(bloom_filter_file, slot_descs);
    Status status = file_reader->init(&ctx->format_scan_context);
    //auto chunk = std::make_shared<Chunk>();
    // chunk->append_column(ColumnHelper::create_column(TYPE_BOOLEAN_DESC, true), chunk->num_columns());
    // chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    // status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_TRUE(file_reader->get_file_metadata() != nullptr);
    std::cout << "bloom filter meta info,"
              << " offset is set:"
              << file_reader->get_file_metadata()
                         ->t_metadata()
                         .row_groups[0]
                         .columns[1]
                         .meta_data.__isset.bloom_filter_offset
              << " offset:"
              << file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset
              << " length is set:"
              << file_reader->get_file_metadata()
                         ->t_metadata()
                         .row_groups[0]
                         .columns[1]
                         .meta_data.__isset.bloom_filter_length
              << " length:"
              << file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_length
              << std::endl;
    std::vector<char> buffer;
    buffer.resize(256);
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset,
            buffer.data(), 256);
    uint32_t header_len = 256;
    tparquet::BloomFilterHeader header;
    deserialize_thrift_msg(reinterpret_cast<const uint8*>(buffer.data()), &header_len, TProtocolType::COMPACT, &header);
    //uint64_t value = 1ULL * buffer[0] + (buffer[1] >> 8) + (buffer[2] >> 16) + (buffer[3] >> 24);
    std::cout << "bloom filter header info, header length:" << header_len;
    EXPECT_EQ(header_len, 18);
    header.printTo(std::cout);
    std::cout << std::endl;

    buffer.resize(header.numBytes + 1);
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset +
                    header_len,
            buffer.data(), header.numBytes);

    ParquetBlockSplitBloomFilter bloom_filter;

    bloom_filter.init(buffer.data(), header.numBytes + 1, Hasher::HashStrategy::XXHASH64, 0);

    ASSERT_TRUE(bloom_filter.test_bytes("A", 1));
    ASSERT_TRUE(bloom_filter.test_bytes("D", 1));
    ASSERT_FALSE(bloom_filter.test_bytes("AB", 2));
}

TEST_F(FileReaderTest, bloom_filter_reader_test_not_hit) {
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());

    const std::string file = "./be/test/formats/parquet/test_data/sample.parquet";

    Utils::SlotDesc slot_descs[] = {{"a_bool", TYPE_BOOLEAN_DESC}, {"a_str", TYPE_VARCHAR_DESC}, {""}};
    //auto ctx = _create_file_random_read_context(file, slot_descs);

    auto ctx = _create_scan_context(slot_descs, slot_descs, file);

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_string_conjunct(TExprOpcode::EQ, 1, "2", &t_conjuncts);
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                        &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs);

    // attr_value = '2'
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    _create_string_conjunct_ctxs(TExprOpcode::EQ, 1, "2", &ctx->format_scan_context.conjunct_ctxs_by_slot[1]);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[1], nullptr, tuple_desc,
                                           _runtime_state, ctx);
    // --------------finish init context---------------
    auto file_reader = _create_file_reader(file);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    EXPECT_EQ(file_reader->row_group_size(), 0);
}

TEST_F(FileReaderTest, bloom_filter_reader_test_hit) {
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());

    const std::string file = "./be/test/formats/parquet/test_data/sample.parquet";

    Utils::SlotDesc slot_descs[] = {{"a_bool", TYPE_BOOLEAN_DESC}, {"a_str", TYPE_VARCHAR_DESC}, {""}};
    //auto ctx = _create_file_random_read_context(file, slot_descs);

    auto ctx = _create_scan_context(slot_descs, slot_descs, file);

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_string_conjunct(TExprOpcode::EQ, 1, "A", &t_conjuncts);
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                        &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs);

    // attr_value = '2'
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    _create_string_conjunct_ctxs(TExprOpcode::EQ, 1, "A", &ctx->format_scan_context.conjunct_ctxs_by_slot[1]);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[1], nullptr, tuple_desc,
                                           _runtime_state, ctx);
    // --------------finish init context---------------
    auto file_reader = _create_file_reader(file);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    EXPECT_EQ(file_reader->row_group_size(), 1);
}

/*
    c1 = [f"a{i:04d}" for i in range(1000) if i != 500] + ["a0999"] + [f"b{i:04d}" for i in range(1000)]
    table = pa.table({
        "c0": pa.array(range(len(c1)), pa.int32()),
        "c_struct": pa.StructArray.from_arrays(
                [pa.array(range(len(c1)), pa.int32()), pa.array(c1, pa.string())], ["c0", "c1"]),
    })
    pq.write_table(table, path, row_group_size=1000, use_dictionary=False, write_page_index=False,
                   bloom_filter_options={"c_struct.c1": {"ndv": 1000, "fpp": 0.01}})
 */
TEST_F(FileReaderTest, StructSubfieldStringBloomFilter) {
    const std::string file_path = "./be/test/formats/parquet/test_data/struct_subfield_bloom_filter.parquet";
    TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"c0", "c1"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});
    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_INT_DESC}, {"c_struct", type_struct}, {""}};

    auto scan = [&](const std::string& value, size_t* total_rows, int* bloom_filtered_row_groups) {
        // ObjectPool destroys objects in reverse insertion order, so register the TupleDescriptor and expression
        // tree in _pool before ctx to ensure they outlive ColumnExprPredicate teardown (including on early ASSERT_*
        // exits and across both scan() calls).
        TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
        std::vector<ExprContext*> conjunct_ctxs;
        _create_struct_subfield_predicate_conjunct_ctxs(TExprOpcode::EQ, 1, type_struct, {"c1"}, value, &conjunct_ctxs);
        auto* ctx = _create_scan_context(slot_descs, file_path);
        ctx->format_scan_context.conjunct_ctxs_by_slot[1] = std::move(conjunct_ctxs);
        ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[1], nullptr, tuple_desc,
                                               _runtime_state, ctx);
        FormatScannerStats stats;
        ctx->format_scan_context.stats = &stats;

        auto file_reader = _create_file_reader(file_path);
        Status status = file_reader->init(&ctx->format_scan_context);
        ASSERT_OK(status);

        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
        chunk->append_column(ColumnHelper::create_column(type_struct, true), chunk->num_columns());
        *total_rows = 0;
        while (!status.is_end_of_file()) {
            chunk->reset();
            status = file_reader->get_next(&chunk);
            chunk->check_or_die();
            *total_rows += chunk->num_rows();
        }
        *bloom_filtered_row_groups = stats.bloom_filter_success_counter;
    };

    size_t total_rows = 0;
    int bloom_filtered_row_groups = 0;

    // Row group 0 holds 'a0400' and its bloom filter contains it, so it must not be pruned.
    scan("a0400", &total_rows, &bloom_filtered_row_groups);
    EXPECT_EQ(1, total_rows);
    EXPECT_EQ(0, bloom_filtered_row_groups);

    // 'a0500' is inside row group 0's min/max but absent, so only the bloom filter can prune it.
    scan("a0500", &total_rows, &bloom_filtered_row_groups);
    EXPECT_EQ(0, total_rows);
    EXPECT_EQ(1, bloom_filtered_row_groups);
}

// c_struct.c1 = 'a0500' OR (c0 = 400 AND c_struct.c1 = 'a0400') over the file above. The bloom filter rules the first
// branch out and says nothing about the second one, so row group 0, which holds the matching row, must not be pruned.
TEST_F(FileReaderTest, BloomFilterOrWithUndecidedBranch) {
    const std::string file_path = "./be/test/formats/parquet/test_data/struct_subfield_bloom_filter.parquet";
    TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"c0", "c1"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});
    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_INT_DESC}, {"c_struct", type_struct}, {""}};
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);

    auto compound_node = [](TExprOpcode::type opcode) {
        TExprNode node;
        node.node_type = TExprNodeType::COMPOUND_PRED;
        node.num_children = 2;
        node.__set_opcode(opcode);
        node.__set_child_type(TPrimitiveType::BOOLEAN);
        node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        return node;
    };
    std::vector<TExprNode> nodes = {compound_node(TExprOpcode::COMPOUND_OR)};
    _append_struct_subfield_predicate_nodes(TExprOpcode::EQ, 1, type_struct, {"c1"}, "a0500", &nodes);
    nodes.emplace_back(compound_node(TExprOpcode::COMPOUND_AND));
    std::vector<TExpr> c0_conjuncts;
    ParquetUTBase::append_int_conjunct(TExprOpcode::EQ, 0, 400, &c0_conjuncts);
    nodes.insert(nodes.end(), c0_conjuncts[0].nodes.begin(), c0_conjuncts[0].nodes.end());
    _append_struct_subfield_predicate_nodes(TExprOpcode::EQ, 1, type_struct, {"c1"}, "a0400", &nodes);
    TExpr t_expr;
    t_expr.nodes = nodes;
    std::vector<TExpr> t_conjuncts = {t_expr};
    std::vector<ExprContext*> conjunct_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &conjunct_ctxs);

    auto* ctx = _create_scan_context(slot_descs, file_path);
    ParquetUTBase::setup_conjuncts_manager(conjunct_ctxs, nullptr, tuple_desc, _runtime_state, ctx);
    FormatScannerStats stats;
    ctx->format_scan_context.stats = &stats;
    auto file_reader = _create_file_reader(file_path);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    EXPECT_GT(stats.bloom_filter_tried_counter, 0);
    // Row group 1 is pruned by its min/max.
    EXPECT_EQ(1, file_reader->row_group_size());
}

TEST_F(FileReaderTest, read_parquet_bloom_filter_by_parquet_hadoop) {
    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_VARCHAR_DESC}, {"c1", TYPE_INT_DESC}, {"c2", TYPE_DATETIME_DESC}, {""}};
    const std::string bloom_filter_file =
            "./be/test/formats/parquet/test_data/bloom_filter_by_parquet_hadoop_1.parquet";
    auto file_reader = _create_file_reader(bloom_filter_file);
    auto ctx = _create_file_random_read_context(bloom_filter_file, slot_descs);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    ASSERT_TRUE(file_reader->get_file_metadata() != nullptr);
    std::vector<char> buffer;
    buffer.resize(256);
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset,
            buffer.data(), 256);
    uint32_t header_len = 256;
    tparquet::BloomFilterHeader header;
    deserialize_thrift_msg(reinterpret_cast<const uint8*>(buffer.data()), &header_len, TProtocolType::COMPACT, &header);
    //uint64_t value = 1ULL * buffer[0] + (buffer[1] >> 8) + (buffer[2] >> 16) + (buffer[3] >> 24);
    std::cout << "bloom filter header info, header length:" << header_len;
    EXPECT_EQ(header_len, 18);
    header.printTo(std::cout);
    std::cout << std::endl;

    buffer.resize(header.numBytes + 1);
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset +
                    header_len,
            buffer.data(), header.numBytes);

    ParquetBlockSplitBloomFilter bloom_filter;
    bloom_filter.init(buffer.data(), header.numBytes + 1, Hasher::HashStrategy::XXHASH64, 0);
    int32_t v = 1;
    char buf[4];
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_TRUE(bloom_filter.test_bytes(buf, 4));
    v = 10000;
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_TRUE(bloom_filter.test_bytes(buf, 4));
    v = 1000000000;
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_FALSE(bloom_filter.test_bytes(buf, 4));
}

TEST_F(FileReaderTest, read_parquet_bloom_filter_by_parquet_hadoop2) {
    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_VARCHAR_DESC}, {"myInteger", TYPE_INT_DESC}, {"c2", TYPE_DATETIME_DESC}, {""}};
    const std::string bloom_filter_file =
            "./be/test/formats/parquet/test_data/bloom_filter_by_parquet_hadoop_2.parquet";

    auto ctx = _create_scan_context(slot_descs, slot_descs, bloom_filter_file);

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_int_conjunct(TExprOpcode::EQ, 1, 6, &t_conjuncts);
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                        &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    _create_int_conjunct_ctxs(TExprOpcode::EQ, 1, 6, &ctx->format_scan_context.conjunct_ctxs_by_slot[1]);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[1], nullptr, tuple_desc,
                                           _runtime_state, ctx);

    auto file_reader = _create_file_reader(bloom_filter_file);
    //auto ctx = _create_file_random_read_context(bloom_filter_file, slot_descs);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    ASSERT_TRUE(file_reader->get_file_metadata() != nullptr);
    std::vector<char> buffer;
    buffer.resize(256);
    std::cout << "bloom filter offset: "
              << file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset
              << "bloom filter length: "
              << file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_length
              << std::endl;
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset,
            buffer.data(), 256);
    uint32_t header_len = 256;
    tparquet::BloomFilterHeader header;
    deserialize_thrift_msg(reinterpret_cast<const uint8*>(buffer.data()), &header_len, TProtocolType::COMPACT, &header);
    //uint64_t value = 1ULL * buffer[0] + (buffer[1] >> 8) + (buffer[2] >> 16) + (buffer[3] >> 24);
    std::cout << "bloom filter header info, header length:" << header_len;
    EXPECT_EQ(header_len, 18);
    header.printTo(std::cout);
    std::cout << std::endl;

    buffer.resize(header.numBytes + 1);
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset +
                    header_len,
            buffer.data(), header.numBytes);

    ParquetBlockSplitBloomFilter bloom_filter;
    auto& col_meta = file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data;
    if (col_meta.__isset.statistics && col_meta.statistics.__isset.null_count) {
        if (col_meta.statistics.null_count > 0) {
            buffer.back() = 1;
        } else {
            buffer.back() = 0;
        }
    } else if (file_reader->group_readers().at(0)->get_column_reader(1)->get_column_parquet_field()->is_nullable) {
        buffer.back() = 1; //set has null as default, to avoid `column is null` to filter the group.
    } else {
        buffer.back() = 0;
    }

    bloom_filter.init(buffer.data(), header.numBytes + 1, Hasher::HashStrategy::XXHASH64, 0);
    for (const auto& [cid, col_children] : ctx->predicates.predicate_tree.root().col_children_map()) {
        for (const auto& child : col_children) {
            std::cout << "pred" << child.debug_string() << std::endl;
            ASSERT_TRUE(child.col_pred()->support_original_bloom_filter());
            ASSERT_FALSE(child.col_pred()->original_bloom_filter(&bloom_filter));
        }
    }
    int32_t v = 3;
    char buf[4];
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_TRUE(bloom_filter.test_bytes(buf, 4));
    ASSERT_TRUE(bloom_filter.test_bytes(reinterpret_cast<const char*>(&v), sizeof(v)));
    v = 10000;
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_FALSE(bloom_filter.test_bytes(buf, 4));
    ASSERT_FALSE(bloom_filter.test_bytes(reinterpret_cast<const char*>(&v), sizeof(v)));
    v = 1000000000;
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_FALSE(bloom_filter.test_bytes(buf, 4));
    ASSERT_FALSE(bloom_filter.test_bytes(reinterpret_cast<const char*>(&v), sizeof(v)));
}

TEST_F(FileReaderTest, read_parquet_bloom_filter_by_parquet_hadoop3) {
    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_VARCHAR_DESC}, {"myInteger", TYPE_INT_DESC}, {"c2", TYPE_DATETIME_DESC}, {""}};
    const std::string bloom_filter_file =
            "./be/test/formats/parquet/test_data/bloom_filter_by_parquet_hadoop_2.parquet";

    auto ctx = _create_scan_context(slot_descs, slot_descs, bloom_filter_file);

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_int_conjunct(TExprOpcode::EQ, 1, 6, &t_conjuncts);
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                        &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    _create_int_conjunct_ctxs(TExprOpcode::EQ, 1, 6, &ctx->format_scan_context.conjunct_ctxs_by_slot[1]);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[1], nullptr, tuple_desc,
                                           _runtime_state, ctx);

    auto file_reader = _create_file_reader(bloom_filter_file);
    //auto ctx = _create_file_random_read_context(bloom_filter_file, slot_descs);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    ASSERT_TRUE(file_reader->get_file_metadata() != nullptr);
    std::vector<char> buffer;
    buffer.resize(256);
    std::cout << "bloom filter offset: "
              << file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset
              << "bloom filter length: "
              << file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_length
              << std::endl;
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset,
            buffer.data(), 256);
    uint32_t header_len = 256;
    tparquet::BloomFilterHeader header;
    deserialize_thrift_msg(reinterpret_cast<const uint8*>(buffer.data()), &header_len, TProtocolType::COMPACT, &header);
    //uint64_t value = 1ULL * buffer[0] + (buffer[1] >> 8) + (buffer[2] >> 16) + (buffer[3] >> 24);
    std::cout << "bloom filter header info, header length:" << header_len;
    EXPECT_EQ(header_len, 18);
    header.printTo(std::cout);
    std::cout << std::endl;

    buffer.resize(header.numBytes + 1);
    file_reader->_file->read_at_fully(
            file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data.bloom_filter_offset +
                    header_len,
            buffer.data(), header.numBytes);

    ParquetBlockSplitBloomFilter bloom_filter;
    auto& col_meta = file_reader->get_file_metadata()->t_metadata().row_groups[0].columns[1].meta_data;
    if (col_meta.__isset.statistics && col_meta.statistics.__isset.null_count) {
        if (col_meta.statistics.null_count > 0) {
            buffer.back() = 1;
        } else {
            buffer.back() = 0;
        }
    } else if (file_reader->group_readers().at(0)->get_column_reader(1)->get_column_parquet_field()->is_nullable) {
        buffer.back() = 1; //set has null as default, to avoid `column is null` to filter the group.
    } else {
        buffer.back() = 0;
    }

    bloom_filter.init(buffer.data(), header.numBytes + 1, Hasher::HashStrategy::XXHASH64, 0);

    for (const auto& [cid, col_children] : ctx->predicates.predicate_tree.root().col_children_map()) {
        for (const auto& child : col_children) {
            std::cout << "pred" << child.debug_string() << std::endl;
            ASSERT_TRUE(child.col_pred()->support_original_bloom_filter());
            ASSERT_FALSE(child.col_pred()->original_bloom_filter(&bloom_filter));
        }
    }
    int32_t v = 3;
    char buf[4];
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_TRUE(bloom_filter.test_bytes(buf, 4));
    ASSERT_TRUE(bloom_filter.test_bytes(reinterpret_cast<const char*>(&v), sizeof(v)));
    v = 10000;
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_FALSE(bloom_filter.test_bytes(buf, 4));
    ASSERT_FALSE(bloom_filter.test_bytes(reinterpret_cast<const char*>(&v), sizeof(v)));
    v = 1000000000;
    std::memcpy(buf, &v, sizeof(v));
    ASSERT_FALSE(bloom_filter.test_bytes(buf, 4));
    ASSERT_FALSE(bloom_filter.test_bytes(reinterpret_cast<const char*>(&v), sizeof(v)));
}

TEST_F(FileReaderTest, read_parquet_bloom_filter_by_parquet_hadoop4) {
    TypeDescriptor type_struct =
            TypeDescriptor::create_struct_type({"col_long", "col_double"}, {TYPE_BIGINT_DESC, TYPE_DOUBLE_DESC});

    // tuple desc
    Utils::SlotDesc slot_descs[] = {
            {"col_bool", TYPE_BOOLEAN_DESC},
            {"col_int", TYPE_INT_DESC},
            {"col_float", TYPE_FLOAT_DESC},
            {"col_struct", type_struct},
            {"col_string", TYPE_VARCHAR_DESC},
            {"col_date", TYPE_DATE_DESC},
            //{"col_decimal32", TypeDescriptor::from_logical_type(LogicalType::TYPE_DECIMAL32)},
            {""},
    };
    const std::string bloom_filter_file =
            "./be/test/formats/parquet/test_data/data_with_page_index_and_bloom_filter.parquet";

    std::vector<std::string> subfield_path({"col_long"});
    std::vector<ExprContext*> expr_ctxs;

    std::vector<TExprNode> nodes;

    TExprNode node0 = ExprsTestHelper::create_binary_pred_node(TPrimitiveType::BIGINT, TExprOpcode::EQ);
    node0.__set_is_monotonic(true);
    nodes.emplace_back(node0);

    TExprNode node1;
    node1.node_type = TExprNodeType::SUBFIELD_EXPR;
    node1.is_nullable = true;
    node1.type = gen_type_desc(TPrimitiveType::BIGINT);
    node1.num_children = 1;
    node1.used_subfield_names = subfield_path;
    node1.__isset.used_subfield_names = true;
    node1.__set_is_monotonic(true);
    nodes.emplace_back(node1);

    TExprNode node2;
    node2.node_type = TExprNodeType::SLOT_REF;
    node2.type = type_struct.to_thrift();
    node2.num_children = 0;
    TSlotRef t_slot_ref = TSlotRef();
    t_slot_ref.slot_id = 3;
    t_slot_ref.tuple_id = 0;
    node2.__set_slot_ref(t_slot_ref);
    node2.is_nullable = true;
    node2.__set_is_monotonic(true);
    nodes.emplace_back(node2);

    TExprNode node3;
    node3.node_type = TExprNodeType::INT_LITERAL;
    node3.type = gen_type_desc(TPrimitiveType::BIGINT);
    node3.num_children = 0;
    TIntLiteral int_literal;
    int_literal.value = 20;
    node3.__set_int_literal(int_literal);
    node3.is_nullable = false;
    node3.__set_is_monotonic(true);
    nodes.emplace_back(node3);

    TExpr t_expr;
    t_expr.nodes = nodes;

    std::vector<TExpr> t_conjuncts;
    t_conjuncts.emplace_back(t_expr);

    ASSERT_OK(ExprFactory::create_expr_trees(&_pool, t_conjuncts, &expr_ctxs, nullptr));
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, _runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, _runtime_state));

    auto ctx = _create_scan_context(slot_descs, slot_descs, bloom_filter_file);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({3, expr_ctxs});

    // ParquetUTBase::append_int_conjunct(TExprOpcode::EQ, 2, 6, &t_conjuncts);
    // ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &_scanner_ctx.conjuncts.min_max_ctxs);
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    // _create_int_conjunct_ctxs(TExprOpcode::EQ, 2, 6, &ctx->conjunct_ctxs_by_slot[1]);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[3], nullptr, tuple_desc,
                                           _runtime_state, ctx);
    for (const auto& [cid, col_children] : ctx->predicates.predicate_tree.root().col_children_map()) {
        for (const auto& child : col_children) {
            std::cout << "pred type" << child.col_pred()->type() << "pred" << child.debug_string() << std::endl;
        }
    }
    auto file_reader = _create_file_reader(bloom_filter_file);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    ASSERT_TRUE(file_reader->get_file_metadata() != nullptr);
    EXPECT_EQ(file_reader->row_group_size(), 0);
}

TEST_F(FileReaderTest, TestReadRoundByRound) {
    // c0 = np.arange(1, 100001)
    // c1 = np.arange(100000, 0, -1)
    // data = {
    //     'c0': c0,
    //     'c1': c1
    // }
    // df = pd.DataFrame(data)
    // df_with_dict = pd.DataFrame({
    //     "c0": df["c0"],
    //     "c1": df["c1"],
    //     "c2": df.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else str(x["c0"] % 100), axis = 1),
    //     "c3": df.apply(lambda x: pd.NA if x["c0"] % 10 == 0 else [x["c0"] % 1000, pd.NA, x["c1"] % 1000], axis = 1)
    // })
    const std::string file_path = "./be/test/formats/parquet/test_data/read_range_big_page_test.parquet";

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true), chunk->num_columns());

    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_INT_DESC}, {"c1", TYPE_INT_DESC}, {"c2", TYPE_VARCHAR_DESC}, {"c3", TYPE_ARRAY_INT_DESC}, {""}};

    auto ctx = _create_file_random_read_context(file_path, slot_descs);
    // c0 >= 100
    _create_int_conjunct_ctxs(TExprOpcode::GE, 0, 100, &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    // c1 <= 100
    _create_int_conjunct_ctxs(TExprOpcode::LE, 1, 100, &ctx->format_scan_context.conjunct_ctxs_by_slot[1]);
    auto file_reader = _create_file_reader(file_path);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
    }
    EXPECT_EQ(100, total_row_nums);
    EXPECT_EQ(g_hdfs_stats.group_min_round_cost, 1);
}

TEST_F(FileReaderTest, TestStructSubfieldNoDecodeNotOutput) {
    const std::string struct_in_struct_file_path =
            "./be/test/formats/parquet/test_data/test_parquet_struct_in_struct.parquet";
    auto ctx = _create_file_struct_in_struct_prune_and_no_output_read_context(struct_in_struct_file_path);

    TypeDescriptor type_struct = TypeDescriptor::create_struct_type({"c0"}, {TYPE_VARCHAR_DESC});
    TypeDescriptor type_struct_in_struct = TypeDescriptor::create_struct_type({"c_struct"}, {type_struct});

    std::vector<std::string> subfield_path({"c_struct", "c0"});
    _create_struct_subfield_predicate_conjunct_ctxs(TExprOpcode::EQ, 1, type_struct_in_struct, subfield_path, "55",
                                                    &ctx->format_scan_context.conjunct_ctxs_by_slot[1]);
    auto file_reader = _create_file_reader(struct_in_struct_file_path);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(type_struct_in_struct, true), chunk->num_columns());

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    const auto& dict_column_indices = file_reader->_row_group_readers[0]->_column_materializer->dict_column_indices();
    const auto& dict_column_sub_field_paths =
            file_reader->_row_group_readers[0]->_column_materializer->dict_column_sub_field_paths();
    ASSERT_EQ(1, dict_column_indices.size());
    ASSERT_EQ(1, dict_column_indices[0]);
    ASSERT_EQ(1, dict_column_sub_field_paths.size());
    ASSERT_EQ(1, dict_column_sub_field_paths.at(1).size());
    ASSERT_EQ(std::vector<std::string>({"c_struct", "c0"}), dict_column_sub_field_paths.at(1)[0]);
    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() != 0) {
            ASSERT_EQ("{c_struct:{c0:NULL}}", chunk->get_column_by_slot_id(1)->debug_item(0));
        }
    }
    EXPECT_EQ(100, total_row_nums);
}

TEST_F(FileReaderTest, TestReadFooterCache) {
    MemCacheOptions options{.mem_space_size = 100 * MB};
    auto local_cache = std::make_shared<LRUCacheEngine>();
    ASSERT_OK(local_cache->init(options));
    auto cache = std::make_shared<StoragePageCache>(local_cache.get());

    auto file = _create_file(_file1_path);
    auto file_reader = std::make_shared<FileReader>(config::vector_chunk_size, file.get(),
                                                    std::filesystem::file_size(_file1_path), _mock_datacache_options());
    file_reader->_cache = cache.get();

    // first init, populate footer cache
    auto* ctx = _create_file1_base_context();
    ctx->format_scan_context.stats->footer_cache_read_count = 0;
    ctx->format_scan_context.stats->footer_cache_write_count = 0;
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(ctx->format_scan_context.stats->footer_cache_read_count, 0);
    ASSERT_EQ(ctx->format_scan_context.stats->footer_cache_write_count, 1);

    auto file_reader2 = std::make_shared<FileReader>(
            config::vector_chunk_size, file.get(), std::filesystem::file_size(_file1_path), _mock_datacache_options());
    file_reader2->_cache = cache.get();

    // second init, read footer cache
    auto* ctx2 = _create_file1_base_context();
    ctx2->format_scan_context.stats->footer_cache_read_count = 0;
    ctx2->format_scan_context.stats->footer_cache_write_count = 0;
    ctx2->format_scan_context.stats->footer_cache_read_ns = 0;
    Status status2 = file_reader2->init(&ctx2->format_scan_context);
    ASSERT_TRUE(status2.ok());
    ASSERT_EQ(ctx2->format_scan_context.stats->footer_cache_read_count, 1);
    ASSERT_EQ(ctx2->format_scan_context.stats->footer_cache_write_count, 0);
}

TEST_F(FileReaderTest, TestTime) {
    // format:
    // id: INT, b: TIME
    const std::string filepath = "./be/test/formats/parquet/test_data/test_parquet_time_type.parquet";

    auto file_reader = _create_file_reader(filepath);

    // --------------init context---------------
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {"c2", TYPE_TIME_DESC},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, filepath);
    // --------------finish init context---------------

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    EXPECT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_TIME_DESC, true), chunk->num_columns());

    ASSERT_OK(file_reader->get_next(&chunk));

    chunk->check_or_die();

    EXPECT_EQ("[1, 3723]", chunk->debug_row(0));
    EXPECT_EQ("[4, NULL]", chunk->debug_row(1));
    EXPECT_EQ("[3, 11045]", chunk->debug_row(2));
    EXPECT_EQ("[2, 7384]", chunk->debug_row(3));

    size_t total_row_nums = 0;
    total_row_nums += chunk->num_rows();

    {
        Status status;
        while (!status.is_end_of_file()) {
            chunk->reset();
            status = file_reader->get_next(&chunk);
            chunk->check_or_die();
            total_row_nums += chunk->num_rows();
        }
    }

    EXPECT_EQ(4, total_row_nums);
}

TEST_F(FileReaderTest, TestReadNoMinMaxStatistics) {
    auto file_reader = _create_file_reader(_file_no_min_max_stats_path);

    // --------------init context---------------
    Utils::SlotDesc slot_descs[] = {
            {"attr_value", TYPE_VARCHAR_DESC},
            {""},
    };
    auto ctx = _create_scan_context(slot_descs, slot_descs, _file_no_min_max_stats_path);

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_string_conjunct(TExprOpcode::GE, 0, "2", &t_conjuncts);
    ParquetUTBase::append_string_conjunct(TExprOpcode::LE, 0, "2", &t_conjuncts);
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                        &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs);

    // attr_value = '2'
    _create_string_conjunct_ctxs(TExprOpcode::EQ, 0, "2", &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);
    // --------------finish init context---------------

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    EXPECT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());

    ASSERT_OK(file_reader->get_next(&chunk));

    chunk->check_or_die();

    EXPECT_EQ("['2']", chunk->debug_row(0));
    EXPECT_EQ("['2']", chunk->debug_row(1));
    EXPECT_EQ("['2']", chunk->debug_row(2));
    EXPECT_EQ(chunk->num_rows(), 111);
}

TEST_F(FileReaderTest, TestIsNotNullStatistics) {
    auto file_reader = _create_file_reader(_file1_path);

    auto* ctx = _create_file1_base_context();
    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::is_null_pred(0, false, &t_conjuncts);
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts,
                                        &ctx->format_scan_context.conjunct_ctxs_by_slot[0]);

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    EXPECT_EQ(file_reader->row_group_size(), 0);
}

TEST_F(FileReaderTest, TestIsNullStatistics) {
    const std::string small_page_file = "./be/test/formats/parquet/test_data/read_range_test.parquet";
    auto file = _create_file(small_page_file);
    auto file_reader = std::make_shared<FileReader>(config::vector_chunk_size, file.get(),
                                                    std::filesystem::file_size(small_page_file));

    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_INT_DESC}, {"c1", TYPE_INT_DESC}, {"c2", TYPE_VARCHAR_DESC}, {"c3", TYPE_ARRAY_INT_DESC}, {""},
    };
    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::is_null_pred(0, true, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto ctx = _create_file_random_read_context(small_page_file, slot_descs);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({0, expr_ctxs});

    // setup OlapScanConjunctsManager
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[0], nullptr, tuple_desc,
                                           _runtime_state, ctx);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(file_reader->row_group_size(), 0);
}

// c3 is list<map<struct<c3_1 int, c3_2 boolean>, list<struct<c3_3_1 date>>>>. A group map key no longer makes the
// whole file unreadable: the schema resolves (key subtree, then value subtree) and the other columns read normally.
TEST_F(FileReaderTest, TestMapKeyIsStruct) {
    const std::string filename = "./be/test/formats/parquet/test_data/map_key_is_struct.parquet";

    auto file_reader = _create_file_reader(filename);
    Utils::SlotDesc slot_descs[] = {
            {"c1", TYPE_INT_DESC},
            {""},
    };
    auto ctx = _create_file_random_read_context(filename, slot_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    const auto& schema = file_reader->get_file_metadata()->schema();
    const ParquetField* c3 = schema.get_stored_column_by_field_idx(schema.get_field_idx_by_column_name("c3"));
    ASSERT_EQ(ColumnType::ARRAY, c3->type);
    const ParquetField& map = c3->children[0];
    ASSERT_EQ(ColumnType::MAP, map.type);
    ASSERT_EQ(2, map.children.size());
    ASSERT_EQ(ColumnType::STRUCT, map.children[0].type);
    ASSERT_EQ(2, map.children[0].children.size());
    // the value follows the whole key subtree
    ASSERT_EQ("value", map.children[1].name);
    ASSERT_EQ(ColumnType::ARRAY, map.children[1].type);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    ASSERT_OK(file_reader->get_next(&chunk));
    chunk->check_or_die();
    ASSERT_EQ(1, chunk->num_rows());
    EXPECT_EQ("[3]", chunk->debug_row(0));
}

TEST_F(FileReaderTest, TestInFilterStatitics) {
    // there are 4 row groups
    const std::string multi_rg_file = "./be/test/formats/parquet/test_data/page_index_big_page.parquet";

    auto file_reader = _create_file_reader(multi_rg_file);
    Utils::SlotDesc slot_descs[] = {
            {"c0", TYPE_INT_DESC}, {"c1", TYPE_INT_DESC}, {"c2", TYPE_VARCHAR_DESC}, {"c3", TYPE_ARRAY_INT_DESC}, {""},
    };
    // min value and max value in this file, so it will be in the first and last row group
    std::set<int32_t> in_oprands{1, 100000};
    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::create_in_predicate_int_conjunct_ctxs(TExprOpcode::FILTER_IN, 0, in_oprands, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);

    auto ctx = _create_file_random_read_context(multi_rg_file, slot_descs);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({0, expr_ctxs});

    // setup OlapScanConjunctsManager
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[0], nullptr, tuple_desc,
                                           _runtime_state, ctx);

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    EXPECT_EQ(file_reader->row_group_size(), 2);
}

// parquet has no null
// filter the first row group
TEST_F(FileReaderTest, filter_row_group_with_rf_1) {
    SlotId slot_id = 1;

    auto file_reader = _create_file_reader(_filter_row_group_path_1);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 5, 6, false);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
}

// parquet has no null
// filter no group
TEST_F(FileReaderTest, filter_row_group_with_rf_2) {
    SlotId slot_id = 1;

    auto file_reader = _create_file_reader(_filter_row_group_path_1);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 2, 5, false);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 2);
}

// parquet has no null
// filter all group
TEST_F(FileReaderTest, filter_row_group_with_rf_3) {
    SlotId slot_id = 1;

    auto file_reader = _create_file_reader(_filter_row_group_path_1);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 7, 10, false);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 0);
}

// parquet has null
// filter no group
TEST_F(FileReaderTest, filter_row_group_with_rf_4) {
    SlotId slot_id = 1;

    auto file_reader = _create_file_reader(_filter_row_group_path_2);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 5, 6, true);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 2);
}

// parquet has null
// partition column has no null
// filter no group
TEST_F(FileReaderTest, filter_row_group_with_rf_5) {
    SlotId slot_id = 3;

    auto file_reader = _create_file_reader(_filter_row_group_path_2);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 5, 6, true);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 2);
}

// parquet has null
// partition column has no null
// filter all group
TEST_F(FileReaderTest, filter_row_group_with_rf_6) {
    SlotId slot_id = 4;

    auto file_reader = _create_file_reader(_filter_row_group_path_2);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 5, 6, true);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 0);
}

// parquet has null
// partition column has null
// filter no group
TEST_F(FileReaderTest, filter_row_group_with_rf_7) {
    SlotId slot_id = 5;

    auto file_reader = _create_file_reader(_filter_row_group_path_2);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 5, 6, true);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 2);
}

// parquet has null
// column not exist
// filter no group
TEST_F(FileReaderTest, filter_row_group_with_rf_8) {
    SlotId slot_id = 8;

    auto file_reader = _create_file_reader(_filter_row_group_path_2);

    auto ret = _create_context_for_filter_row_group_1(slot_id, 5, 6, true);
    ASSERT_TRUE(ret.ok());

    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 2);
}

TEST_F(FileReaderTest, update_rf_and_filter_row_group) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_filter_row_group_path_3);
    ASSIGN_OR_ASSERT_FAIL(auto* ctx, _create_context_for_filter_row_group_update_rf(slot_id));

    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 3);

    ChunkPtr chunk = _create_int_chunk();
    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(chunk->num_rows(), 3);
    ASSERT_EQ(chunk->debug_row(0), "[1, 11]");
    ASSERT_EQ(chunk->debug_row(1), "[2, 22]");
    ASSERT_EQ(chunk->debug_row(2), "[3, 33]");

    auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&_pool, 3, false);
    _scanner_ctx.runtime_filter_collector->descriptors().at(1)->set_runtime_filter(rf);

    chunk->reset();
    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(chunk->num_rows(), 3);
    ASSERT_EQ(chunk->debug_row(0), "[4, 44]");
    ASSERT_EQ(chunk->debug_row(1), "[5, 55]");
    ASSERT_EQ(chunk->debug_row(2), "[6, 66]");

    chunk->reset();
    auto st = file_reader->get_next(&chunk);
    ASSERT_TRUE(st.is_end_of_file());
}

// ── Join runtime filter row-level pushdown (GroupReader stage 4.1) ──────────
//
// _filter_row_group_path_1 holds 2 row groups of 3 rows: col1 = 1..6, col2 = 11..66.
// Every filter below spans [1,6], so row group statistics can never prune anything --
// whatever rows disappear were dropped by the row-level probe, which is the point.

// Probe column carries a conjunct entry, so it is classified active and the probe reads
// it straight out of active_chunk.
TEST_F(FileReaderTest, runtime_filter_pushdown_on_active_column) {
    const SlotId slot_id = 0;
    // Slot ids must match _create_int_chunk(), which keys columns positionally.
    Utils::SlotDesc slot_descs[] = {{"col1", TYPE_INT_DESC, 0}, {"col2", TYPE_INT_DESC, 1}, {""}};
    auto* ctx = _create_scan_context(slot_descs, _filter_row_group_path_1);

    auto* rf = _pool.add(new Int32RF());
    rf->get_membership_filter()->init(10);
    rf->insert(1);
    rf->insert(6);
    ASSIGN_OR_ABORT(auto* rf_desc, gen_runtime_filter_desc(slot_id));
    rf_desc->set_runtime_filter(rf);
    _rf_probe_collector->add_descriptor(rf_desc);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], _rf_probe_collector,
                                           tuple_desc, _runtime_state, ctx);
    _setup_rf_predicates(ctx, {{rf_desc, slot_id}});

    auto file_reader = _create_file_reader(_filter_row_group_path_1);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    // min/max spans the whole file: neither row group is pruned by statistics.
    ASSERT_EQ(file_reader->row_group_size(), 2);

    // g_hdfs_stats is shared by every test in this file, so compare deltas.
    const int64_t input_before = g_hdfs_stats.rf_cond_input_rows;
    const int64_t output_before = g_hdfs_stats.rf_cond_output_rows;
    ASSIGN_OR_ABORT(auto values, _read_all_int_col0(file_reader));
    EXPECT_EQ(std::vector<int32_t>({1, 6}), values);
    EXPECT_EQ(6, g_hdfs_stats.rf_cond_input_rows - input_before);
    EXPECT_EQ(2, g_hdfs_stats.rf_cond_output_rows - output_before);
}

// Probe column has no conjunct, so classify_columns() leaves it lazy. The probe must
// pull it on demand via materialize_slot(), and stage 5 must still emit correct values
// for it through the _slot_cache triggered path.
TEST_F(FileReaderTest, runtime_filter_pushdown_on_lazy_column) {
    const SlotId probe_slot = 0; // col1: runtime filter target, no conjunct -> lazy
    const SlotId other_slot = 1; // col2: carries the conjunct entry -> active
    // Slot ids must match _create_int_chunk(), which keys columns positionally.
    Utils::SlotDesc slot_descs[] = {{"col1", TYPE_INT_DESC, 0}, {"col2", TYPE_INT_DESC, 1}, {""}};
    auto* ctx = _create_scan_context(slot_descs, _filter_row_group_path_1);

    auto* rf = _pool.add(new Int32RF());
    rf->get_membership_filter()->init(10);
    rf->insert(1);
    rf->insert(6);
    ASSIGN_OR_ABORT(auto* rf_desc, gen_runtime_filter_desc(probe_slot));
    rf_desc->set_runtime_filter(rf);
    _rf_probe_collector->add_descriptor(rf_desc);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[other_slot],
                                           _rf_probe_collector, tuple_desc, _runtime_state, ctx);
    _setup_rf_predicates(ctx, {{rf_desc, probe_slot}});

    auto file_reader = _create_file_reader(_filter_row_group_path_1);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 2);

    const int64_t lazy_reads_before = g_hdfs_stats.parquet_lazy_read_count;
    ASSIGN_OR_ABORT(auto values, _read_all_int_col0(file_reader));
    EXPECT_EQ(std::vector<int32_t>({1, 6}), values);
    // Proves the probe really went through materialize_slot() rather than finding the
    // column already in active_chunk -- without this the test would also pass if col1
    // had been classified active.
    EXPECT_GT(g_hdfs_stats.parquet_lazy_read_count, lazy_reads_before);
}

// Nothing has arrived: any_filter_ready() must short-circuit before any column is
// materialized, and every row must still be emitted.
TEST_F(FileReaderTest, runtime_filter_pushdown_filter_not_arrived) {
    const SlotId slot_id = 0;
    // Slot ids must match _create_int_chunk(), which keys columns positionally.
    Utils::SlotDesc slot_descs[] = {{"col1", TYPE_INT_DESC, 0}, {"col2", TYPE_INT_DESC, 1}, {""}};
    auto* ctx = _create_scan_context(slot_descs, _filter_row_group_path_1);

    // Descriptor registered but set_runtime_filter() never called.
    ASSIGN_OR_ABORT(auto* rf_desc, gen_runtime_filter_desc(slot_id));
    _rf_probe_collector->add_descriptor(rf_desc);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], _rf_probe_collector,
                                           tuple_desc, _runtime_state, ctx);
    _setup_rf_predicates(ctx, {{rf_desc, slot_id}});

    auto file_reader = _create_file_reader(_filter_row_group_path_1);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    ASSIGN_OR_ABORT(auto values, _read_all_int_col0(file_reader));
    EXPECT_EQ(std::vector<int32_t>({1, 2, 3, 4, 5, 6}), values);
}

// Two filters probing the same column. The probe chunk keys columns by id and rejects
// duplicates, so the column must be collected once even though both predicates run.
TEST_F(FileReaderTest, runtime_filter_pushdown_two_filters_same_column) {
    const SlotId slot_id = 0;
    // Slot ids must match _create_int_chunk(), which keys columns positionally.
    Utils::SlotDesc slot_descs[] = {{"col1", TYPE_INT_DESC, 0}, {"col2", TYPE_INT_DESC, 1}, {""}};
    auto* ctx = _create_scan_context(slot_descs, _filter_row_group_path_1);

    auto* rf1 = _pool.add(new Int32RF());
    rf1->get_membership_filter()->init(10);
    rf1->insert(1);
    rf1->insert(6);
    ASSIGN_OR_ABORT(auto* rf_desc1, gen_runtime_filter_desc(slot_id, 1));
    rf_desc1->set_runtime_filter(rf1);
    _rf_probe_collector->add_descriptor(rf_desc1);

    // Overlaps rf1 on 6 only, so the two together must keep exactly {6}.
    auto* rf2 = _pool.add(new Int32RF());
    rf2->get_membership_filter()->init(10);
    rf2->insert(3);
    rf2->insert(6);
    ASSIGN_OR_ABORT(auto* rf_desc2, gen_runtime_filter_desc(slot_id, 2));
    rf_desc2->set_runtime_filter(rf2);
    _rf_probe_collector->add_descriptor(rf_desc2);

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], _rf_probe_collector,
                                           tuple_desc, _runtime_state, ctx);
    _setup_rf_predicates(ctx, {{rf_desc1, slot_id}, {rf_desc2, slot_id}});

    auto file_reader = _create_file_reader(_filter_row_group_path_1);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    ASSIGN_OR_ABORT(auto values, _read_all_int_col0(file_reader));
    EXPECT_EQ(std::vector<int32_t>({6}), values);
}

TEST_F(FileReaderTest, filter_page_index_with_rf_has_null) {
    SlotId slot_id = 1;

    auto file_reader = _create_file_reader(_filter_page_index_with_rf_has_null);
    auto ret = _create_context_for_filter_page_index(slot_id, 92880, 92990, true);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([0,20000), [40000,40100))");
}

TEST_F(FileReaderTest, all_type_has_null_page_bool) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_has_null_page_file);
    auto ret = _create_context_for_has_null_page_bool(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([0,90000))");
}

TEST_F(FileReaderTest, all_type_has_null_page_smallint) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_has_null_page_file);
    auto ret = _create_context_for_has_null_page_smallint(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([40000,90000))");
}

TEST_F(FileReaderTest, all_type_has_null_page_int) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_has_null_page_file);
    auto ret = _create_context_for_has_null_page_int32(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([40000,90000))");
}

TEST_F(FileReaderTest, all_type_has_null_page_bigint) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_has_null_page_file);
    auto ret = _create_context_for_has_null_page_int64(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([40000,90000))");
}

TEST_F(FileReaderTest, all_type_has_null_page_datetime) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_has_null_page_file);
    auto ret = _create_context_for_has_null_page_datetime(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([40000,90000))");
}

TEST_F(FileReaderTest, all_type_has_null_page_string) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_has_null_page_file);
    auto ret = _create_context_for_has_null_page_string(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([40000,90000))");
}

TEST_F(FileReaderTest, all_type_has_null_page_decimal) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_has_null_page_file);
    auto ret = _create_context_for_has_null_page_decimal(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
    const auto& group_readers = file_reader->group_readers();
    ASSERT_EQ(group_readers[0]->get_range().to_string(), "([40000,90000))");
}

// test_data/fixed_length_decimal_legacy.parquet comes from apache/parquet-testing. parquet-mr 1.8.2 wrote value
// DECIMAL(13,2) = 1.00 ... 24.00 as FIXED_LEN_BYTE_ARRAY and compared the bytes as signed, so the footer says
// min = 2.00 (0x..C8) although the smallest value is 1.00 (0x..64).
TEST_F(FileReaderTest, legacy_fixed_length_decimal_ignores_min_max) {
    const std::string file_path = "./be/test/formats/parquet/test_data/fixed_length_decimal_legacy.parquet";
    const SlotId slot_id = 0;
    Utils::SlotDesc slot_descs[] = {{"value", TYPE_DECIMAL128_DESC, slot_id}, {""}};

    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::append_decimal_conjunct(TExprOpcode::EQ, slot_id, "1.000000000", &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto* ctx = _create_scan_context(slot_descs, file_path);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({slot_id, expr_ctxs});
    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[slot_id], nullptr, tuple_desc,
                                           _runtime_state, ctx);

    auto file_reader = _create_file_reader(file_path);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(1, file_reader->row_group_size());

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_DECIMAL128_DESC, true), slot_id);
    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(1, chunk->num_rows());
    EXPECT_EQ("1.000000000", chunk->get_column_by_slot_id(slot_id)->debug_item(0));
}

TEST_F(FileReaderTest, all_null_group_in_filter) {
    SlotId slot_id = 1;

    auto file_reader = _create_file_reader(_all_null_parquet_file);
    auto ret = _create_context_for_in_filter(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 0);
}

TEST_F(FileReaderTest, in_filter_filter_one_group) {
    SlotId slot_id = 1;

    auto file_reader = _create_file_reader(_filter_row_group_path_1);
    auto ret = _create_context_for_in_filter_normal(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 1);
}

TEST_F(FileReaderTest, min_max_filter_all_null_group) {
    SlotId slot_id = 0;

    auto file_reader = _create_file_reader(_all_null_parquet_file);
    auto ret = _create_context_for_min_max_all_null_group(slot_id);

    ASSERT_TRUE(ret.ok());
    ASSERT_OK(file_reader->init(&ret.value()->format_scan_context));
    ASSERT_EQ(file_reader->row_group_size(), 0);
}

// Column b is an optional BOOLEAN whose data page is RLE_DICTIONARY over a PLAIN dictionary page of {false, true}.
TEST_F(FileReaderTest, boolean_rle_dictionary) {
    const std::string file = "./be/test/formats/parquet/test_data/boolean_rle_dictionary.parquet";

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_BOOLEAN_DESC, true), chunk->num_columns());

    Utils::SlotDesc slot_descs[] = {{"id", TYPE_INT_DESC}, {"b", TYPE_BOOLEAN_DESC}, {""}};
    auto ctx = _create_file_random_read_context(file, slot_descs);
    auto file_reader = _create_file_reader(file);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(10, chunk->num_rows());
    const std::vector<std::string> expected = {"[0, 1]", "[1, 0]",    "[2, NULL]", "[3, 1]", "[4, 1]",
                                               "[5, 0]", "[6, NULL]", "[7, 0]",    "[8, 1]", "[9, 1]"};
    for (size_t i = 0; i < expected.size(); i++) {
        EXPECT_EQ(expected[i], chunk->debug_row(i));
    }
}

TEST_F(FileReaderTest, plain_string_decode) {
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_ARRAY_DESC, true), chunk->num_columns());

    const std::string file = "./be/test/formats/parquet/test_data/low_rows_non_dict.parquet";

    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_INT_DESC},
                                    {"c1", TYPE_INT_DESC},
                                    {"c2", TYPE_VARCHAR_DESC},
                                    {"c3", TYPE_VARCHAR_ARRAY_DESC},
                                    {""}};

    std::set<int32_t> in_oprands{1, 100};
    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::create_in_predicate_int_conjunct_ctxs(TExprOpcode::FILTER_IN, 0, in_oprands, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto ctx = _create_file_random_read_context(file, slot_descs);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({0, expr_ctxs});

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[0], nullptr, tuple_desc,
                                           _runtime_state, ctx);

    auto file_reader = _create_file_reader(file);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() == 2) {
            ASSERT_EQ(chunk->debug_row(0), "[1, 100, '1', ['1',NULL,'0']]");
            ASSERT_EQ(chunk->debug_row(1), "[100, 1, NULL, NULL]");
        }
    }

    EXPECT_EQ(2, total_row_nums);
}

TEST_F(FileReaderTest, test_filter_to_dict_decoder) {
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_ARRAY_DESC, true), chunk->num_columns());

    const std::string file_path = "./be/test/formats/parquet/test_data/big_string_dict_with_plain_code.parquet";

    Utils::SlotDesc slot_descs[] = {{"c0", TYPE_INT_DESC},
                                    {"c1", TYPE_INT_DESC},
                                    {"c2", TYPE_VARCHAR_DESC},
                                    {"c3", TYPE_VARCHAR_ARRAY_DESC},
                                    {""}};

    std::set<int32_t> in_oprands{1, 100};
    std::vector<TExpr> t_conjuncts;
    ParquetUTBase::create_in_predicate_int_conjunct_ctxs(TExprOpcode::FILTER_IN, 0, in_oprands, &t_conjuncts);
    std::vector<ExprContext*> expr_ctxs;
    ParquetUTBase::create_conjunct_ctxs(&_pool, _runtime_state, &t_conjuncts, &expr_ctxs);
    auto ctx = _create_file_random_read_context(file_path, slot_descs);
    ctx->format_scan_context.conjunct_ctxs_by_slot.insert({0, expr_ctxs});

    TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
    ParquetUTBase::setup_conjuncts_manager(ctx->format_scan_context.conjunct_ctxs_by_slot[0], nullptr, tuple_desc,
                                           _runtime_state, ctx);

    auto file_reader = _create_file_reader(file_path);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        if (chunk->num_rows() == 2) {
            ASSERT_EQ(chunk->debug_row(0), "[1, 100000, '0000000001', ['1','','0']]");
            ASSERT_EQ(chunk->debug_row(1), "[100, 99901, '', []]");
        }
    }

    EXPECT_EQ(2, total_row_nums);
}

TEST_F(FileReaderTest, test_data_page_v2) {
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());

    const std::string file_path = "./be/test/formats/parquet/test_data/data_page_v2_test.parquet";
    Utils::SlotDesc slot_descs[] = {{"id", TYPE_INT_DESC}, {"name", TYPE_VARCHAR_DESC}, {""}};
    auto ctx = _create_file_random_read_context(file_path, slot_descs);
    auto file_reader = _create_file_reader(file_path);
    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok());
    size_t total_row_nums = 0;
    while (!status.is_end_of_file()) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        chunk->check_or_die();
        total_row_nums += chunk->num_rows();
        // for (int i = 0; i < chunk->num_rows(); i++) {
        //     std::cout << chunk->debug_row(i) << std::endl;
        // }
        if (chunk->num_rows() == 4) {
            ASSERT_EQ(chunk->debug_row(0), "[1, 'a']");
            ASSERT_EQ(chunk->debug_row(1), "[2, 'b']");
            ASSERT_EQ(chunk->debug_row(2), "[3, 'c']");
            ASSERT_EQ(chunk->debug_row(3), "[4, 'd']");
        }
    }
    EXPECT_EQ(4, total_row_nums);
}

TEST_F(FileReaderTest, test_read_variant) {
    const std::string variant_file_path = "./be/test/exec/test_data/parquet_data/variant.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    // --------------init context---------------
    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {
            {"name", TYPE_VARCHAR_DESC}, {"col_variant", variant_type}, {"json_col", TYPE_VARCHAR_DESC}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);
    // --------------finish init context---------------

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << "Failed to initialize file reader: " << status.message();

    EXPECT_EQ(file_reader->row_group_size(), 1);
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    file_reader->_row_group_readers[0]->collect_io_ranges(&ranges, &end_offset);

    // Should have 4 IO ranges: name, col_variant.metadata, col_variant.value, json_col
    EXPECT_EQ(ranges.size(), 4);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), chunk->num_columns());

    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << "Failed to read variant data: " << status.message();

    chunk->check_or_die();

    std::vector<std::string> expected_rows = {
            R"(['object_primitive', {"boolean_false_field":false,"boolean_true_field":true,"double_field":1.23456789,"int_field":1,"null_field":null,"string_field":"Apache Parquet","timestamp_field":"2025-04-16T12:34:56.78"}, '{"boolean_false_field":false,"boolean_true_field":true,"double_field":1.23456789,"int_field":1,"null_field":null,"string_field":"Apache Parquet","timestamp_field":"2025-04-16T12:34:56.78"}'])",
            R"(['primitive_string', "This string is longer than 64 bytes and therefore does not fit in a short_string and it also includes several non ascii characters such as 🐢, 💖, ♥️, 🎣 and 🤦!!", '"This string is longer than 64 bytes and therefore does not fit in a short_string and it also includes several non ascii characters such as 🐢, 💖, ♥️, 🎣 and 🤦!!"'])",
            R"(['object_nested', {"id":1,"observation":{"location":"In the Volcano","time":"12:34:56","value":{"humidity":456,"temperature":123}},"species":{"name":"lava monster","population":6789}}, '{"id":1,"observation":{"location":"In the Volcano","time":"12:34:56","value":{"humidity":456,"temperature":123}},"species":{"name":"lava monster","population":6789}}'])",
            R"(['array_nested', [{"id":1,"thing":{"names":["Contrarian","Spider"]}},null,{"id":2,"names":["Apple","Ray",null],"type":"if"}], '[{"id":1,"thing":{"names":["Contrarian","Spider"]}},null,{"id":2,"names":["Apple","Ray",null],"type":"if"}]'])",
            R"==(['short_string', "Less than 64 bytes (❤️ with utf8)", '"Less than 64 bytes (❤️ with utf8)"'])==",
            R"(['primitive_decimal16', 12345678912345678.9, '12345678912345678.9'])",
            R"(['primitive_timestampntz', "2025-04-16 12:34:56.780000", '"2025-04-16 12:34:56.78"'])",
            R"(['primitive_timestamp', "2025-04-16 04:34:56.78+00:00", '"2025-04-16 12:34:56.78+08:00"'])",
            R"(['array_primitive', [2,1,5,9], '[2,1,5,9]'])",
            R"(['primitive_binary', "AxM33q2+78r+", '"AxM33q2+78r+"'])",
            R"(['primitive_decimal8', 12345678.9, '12345678.9'])",
            R"(['primitive_double', 1234567890.1234, '1.2345678901234E9'])",
            R"(['primitive_int64', 1234567890123456789, '1234567890123456789'])",
            R"(['primitive_boolean_true', true, 'true'])",
            R"(['primitive_decimal4', 12.34, '12.34'])",
            R"(['primitive_boolean_false', false, 'false'])",
            R"(['primitive_date', "2025-04-16", '"2025-04-16"'])",
            R"(['primitive_int32', 123456, '123456'])",
            R"(['primitive_float', 1.234568e+09, '1.23456794E9'])",
            R"(['primitive_int16', 1234, '1234'])",
            R"(['primitive_int8', 42, '42'])",
            R"(['object_empty', {}, '{}'])",
            R"(['array_empty', [], '[]'])",
            R"(['primitive_null', NULL, NULL])"};

    for (size_t i = 0; i < chunk->num_rows(); ++i) {
        ASSERT_EQ(chunk->debug_row(i), expected_rows[i]) << "Row " << i << " does not match";
    }

    ColumnPtr variant_column = chunk->get_column_by_index(1);
    ASSERT_TRUE(variant_column->is_variant()) << "Column should be variant type";

    size_t total_rows = chunk->num_rows();
    while (true) {
        chunk->reset();
        status = file_reader->get_next(&chunk);
        if (status.is_end_of_file()) {
            break;
        }
        ASSERT_TRUE(status.ok()) << "Error reading subsequent chunks: " << status.message();
        total_rows += chunk->num_rows();
    }

    ASSERT_EQ(total_rows, 24) << "Should have read all 24 rows from the variant parquet file";
}

// Reads `path` from row `row` of a VariantColumn through VariantPathReader, as JSON ("<missing>" when absent).
static std::string read_variant_path_json(const VariantColumn* column, size_t row, const std::string& path) {
    auto parsed = VariantPathParser::parse(path);
    if (!parsed.ok()) {
        return "<bad path>";
    }
    VariantPathReader reader;
    reader.prepare(column, &parsed.value());
    auto read = reader.read_row(row);
    if (read.state != VariantReadState::kValue) {
        return "<missing>";
    }
    auto json = read.value.to_json();
    return json.ok() ? json.value() : "<bad value>";
}

// The element VariantColumn of the ARRAY<VARIANT> typed path `path`, or nullptr.
static const VariantColumn* variant_array_element_column(const VariantColumn* column, const std::string& path) {
    const int idx = column->find_shredded_path(path);
    if (idx < 0) {
        return nullptr;
    }
    const Column* typed = ColumnHelper::get_data_column(column->typed_column_by_index(idx));
    if (!typed->is_array()) {
        return nullptr;
    }
    const Column* elements =
            ColumnHelper::get_data_column(down_cast<const ArrayColumn*>(typed)->elements_column().get());
    return elements->is_variant() ? down_cast<const VariantColumn*>(elements) : nullptr;
}

TEST_F(FileReaderTest, test_read_variant_shredding) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(file_reader->row_group_size(), 1);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(5, chunk->num_rows());

    const ColumnPtr& variant_col_nullable = chunk->get_column_by_index(0);
    ASSERT_TRUE(variant_col_nullable->is_nullable());
    const auto* nullable = down_cast<const NullableColumn*>(variant_col_nullable.get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_NE(variant_col, nullptr);
    ASSERT_TRUE(variant_col->is_shredded_variant());
    ASSERT_FALSE(variant_col->shredded_paths().empty());
    ASSERT_NE(-1, variant_col->find_shredded_path("id"));
    ASSERT_NE(-1, variant_col->find_shredded_path("age"));
    ASSERT_NE(-1, variant_col->find_shredded_path("score"));
    ASSERT_NE(-1, variant_col->find_shredded_path("profile.salary"));
    ASSERT_NE(-1, variant_col->find_shredded_path("events"));
    ASSERT_NE(-1, variant_col->find_shredded_path("numbers"));
    ASSERT_NE(-1, variant_col->find_shredded_path("groups"));

    // "score" mixes INT32 typed values and string fallback values in this batch: the path keeps its INT type and
    // the strings are carried in its fallback column.
    const int score_idx = variant_col->find_shredded_path("score");
    EXPECT_EQ(TYPE_INT, variant_col->shredded_types()[score_idx].type);
    EXPECT_TRUE(variant_col->has_any_fallback_value(score_idx));
    EXPECT_FALSE(variant_col->has_fallback_value(score_idx, 0));
    EXPECT_TRUE(variant_col->has_fallback_value(score_idx, 1));
    auto score_fallback = variant_col->fallback_value(score_idx, 1);
    ASSERT_TRUE(score_fallback.ok()) << score_fallback.status().to_string();
    EXPECT_EQ(R"("S81")", score_fallback->to_json().value());

    // Shredded arrays are kept as ARRAY<VARIANT>, with the element children as typed paths of the element column.
    const TypeDescriptor array_of_variant = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
    for (const char* array_path : {"events", "numbers", "groups"}) {
        EXPECT_EQ(array_of_variant, variant_col->shredded_types()[variant_col->find_shredded_path(array_path)])
                << array_path;
    }
    const VariantColumn* event_elements = variant_array_element_column(variant_col, "events");
    ASSERT_NE(nullptr, event_elements);
    EXPECT_EQ(10, event_elements->size()); // 5 rows x 2 events
    EXPECT_NE(-1, event_elements->find_shredded_path("type"));
    EXPECT_NE(-1, event_elements->find_shredded_path("count"));
    EXPECT_EQ("2", read_variant_path_json(variant_col, 0, "$.events[1].count"));
    EXPECT_EQ(R"("click")", read_variant_path_json(variant_col, 0, "$.events[1].type"));
    EXPECT_EQ(R"("detail_view_0")", read_variant_path_json(variant_col, 0, "$.events[0].detail"));
    EXPECT_EQ("41", read_variant_path_json(variant_col, 1, "$.groups[1].scores[0]"));
    EXPECT_EQ(R"("note_1_1")", read_variant_path_json(variant_col, 1, "$.groups[1].note"));
    EXPECT_EQ("4", read_variant_path_json(variant_col, 1, "$.numbers[2]"));

    VariantRowValue row0;
    ASSERT_NE(variant_col->get_row_value(0, &row0), nullptr);
    auto row0_json = row0.to_json();
    ASSERT_TRUE(row0_json.ok());
    ASSERT_TRUE(row0_json.value().find("\"id\":1000") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"age\":20") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"score\":80") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"department\":\"dept_0\"") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"count\":2") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"numbers\":[1,2,3]") != std::string::npos);
    // groups: array-of-objects-with-nested-array; verifies BUG-2 fix in _collect_overlays_for_array_element
    ASSERT_TRUE(row0_json.value().find("\"groups\"") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"scores\":[10,20,30]") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"scores\":[40,50,60]") != std::string::npos);

    VariantRowValue row1;
    ASSERT_NE(variant_col->get_row_value(1, &row1), nullptr);
    auto row1_json = row1.to_json();
    ASSERT_TRUE(row1_json.ok());
    ASSERT_TRUE(row1_json.value().find("\"score\":\"S81\"") != std::string::npos);
    ASSERT_TRUE(row1_json.value().find("\"rank\":\"L2\"") != std::string::npos);
    ASSERT_TRUE(row1_json.value().find("\"numbers\":[2,3,4]") != std::string::npos);
}

// A shredded array requested through an access path keeps its shredded element fields: the element children have
// element-relative paths and must be read even though they do not match the row-level requested path.
TEST_F(FileReaderTest, test_read_variant_shredding_with_array_access_path) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    std::vector<ColumnAccessPathPtr> column_access_paths;
    auto root_or = ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0);
    ASSERT_TRUE(root_or.ok()) << root_or.status().to_string();
    auto root = std::move(root_or).value();
    for (const char* field : {"events", "groups"}) {
        auto field_or = ColumnAccessPath::create(TAccessPathType::FIELD, field, 0, root->absolute_path());
        ASSERT_TRUE(field_or.ok()) << field_or.status().to_string();
        root->children().emplace_back(std::move(field_or).value());
    }
    column_access_paths.emplace_back(std::move(root));
    ctx->format_scan_context.column_access_paths = std::move(column_access_paths);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    for (size_t row = 0; row < 5; ++row) {
        EXPECT_EQ(std::to_string(row + 1), read_variant_path_json(variant_col, row, "$.events[0].count"));
        EXPECT_EQ(std::to_string((row + 1) * 2), read_variant_path_json(variant_col, row, "$.events[1].count"));
        EXPECT_EQ(R"("view")", read_variant_path_json(variant_col, row, "$.events[0].type"));
        EXPECT_EQ(std::to_string(40 + row), read_variant_path_json(variant_col, row, "$.groups[1].scores[0]"));
    }
    VariantRowValue row0;
    ASSERT_NE(nullptr, variant_col->get_row_value(0, &row0));
    auto row0_json = row0.to_json();
    ASSERT_TRUE(row0_json.ok());
    EXPECT_NE(std::string::npos, row0_json.value().find(R"("count":1)")) << row0_json.value();
    EXPECT_NE(std::string::npos, row0_json.value().find(R"("scores":[40,50,60])")) << row0_json.value();
}

TEST_F(FileReaderTest, test_read_variant_shredding_with_access_paths) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    std::vector<ColumnAccessPathPtr> column_access_paths;
    auto root_or = ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0);
    ASSERT_TRUE(root_or.ok()) << root_or.status().to_string();
    auto root = std::move(root_or).value();
    auto id_or = ColumnAccessPath::create(TAccessPathType::FIELD, "id", 0, root->absolute_path());
    ASSERT_TRUE(id_or.ok()) << id_or.status().to_string();
    root->children().emplace_back(std::move(id_or).value());
    auto profile_or = ColumnAccessPath::create(TAccessPathType::FIELD, "profile", 0, root->absolute_path());
    ASSERT_TRUE(profile_or.ok()) << profile_or.status().to_string();
    auto profile = std::move(profile_or).value();
    auto salary_or = ColumnAccessPath::create(TAccessPathType::FIELD, "salary", 0, profile->absolute_path());
    ASSERT_TRUE(salary_or.ok()) << salary_or.status().to_string();
    profile->children().emplace_back(std::move(salary_or).value());
    root->children().emplace_back(std::move(profile));
    column_access_paths.emplace_back(std::move(root));
    ctx->format_scan_context.column_access_paths = std::move(column_access_paths);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    ASSERT_NE(nullable, nullptr);
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_NE(variant_col, nullptr);
    ASSERT_TRUE(variant_col->is_shredded_variant());
    ASSERT_EQ(2u, variant_col->shredded_paths().size());
    ASSERT_EQ(2u, variant_col->typed_columns().size());
    // Fast path: all bindings are SCALAR, so base payload (metadata/remain) is not populated.
    ASSERT_FALSE(variant_col->has_metadata_column());
    ASSERT_FALSE(variant_col->has_remain_value());
    int id_idx = variant_col->find_shredded_path("id");
    int salary_idx = variant_col->find_shredded_path("profile.salary");
    ASSERT_NE(-1, id_idx);
    ASSERT_NE(-1, salary_idx);
    ASSERT_EQ(-1, variant_col->find_shredded_path("age"));
    ASSERT_EQ(-1, variant_col->find_shredded_path("score"));
    ASSERT_EQ(-1, variant_col->find_shredded_path("events"));

    // Verify typed column values directly (id: INT64, salary: DOUBLE).
    const auto& id_col = variant_col->typed_columns()[id_idx];
    const auto& salary_col = variant_col->typed_columns()[salary_idx];
    ASSERT_FALSE(id_col->is_null(0));
    ASSERT_FALSE(salary_col->is_null(0));
    ASSERT_EQ(1000, id_col->get(0).get_int64());
    ASSERT_NEAR(50000.0, salary_col->get(0).get_double(), 0.1);
}

TEST_F(FileReaderTest, test_read_variant_shredding_with_access_paths_nulls) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_sparse.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    std::vector<ColumnAccessPathPtr> column_access_paths;
    auto root_or = ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0);
    ASSERT_TRUE(root_or.ok()) << root_or.status().to_string();
    auto root = std::move(root_or).value();
    auto id_or = ColumnAccessPath::create(TAccessPathType::FIELD, "id", 0, root->absolute_path());
    ASSERT_TRUE(id_or.ok()) << id_or.status().to_string();
    root->children().emplace_back(std::move(id_or).value());
    auto profile_or = ColumnAccessPath::create(TAccessPathType::FIELD, "profile", 0, root->absolute_path());
    ASSERT_TRUE(profile_or.ok()) << profile_or.status().to_string();
    auto profile = std::move(profile_or).value();
    auto salary_or = ColumnAccessPath::create(TAccessPathType::FIELD, "salary", 0, profile->absolute_path());
    ASSERT_TRUE(salary_or.ok()) << salary_or.status().to_string();
    profile->children().emplace_back(std::move(salary_or).value());
    root->children().emplace_back(std::move(profile));
    column_access_paths.emplace_back(std::move(root));
    ctx->format_scan_context.column_access_paths = std::move(column_access_paths);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    ASSERT_NE(nullable, nullptr);
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_NE(variant_col, nullptr);
    ASSERT_TRUE(variant_col->is_shredded_variant());
    ASSERT_EQ(2u, variant_col->typed_columns().size());
    ASSERT_FALSE(variant_col->has_metadata_column());
    ASSERT_FALSE(variant_col->has_remain_value());

    int id_idx = variant_col->find_shredded_path("id");
    int salary_idx = variant_col->find_shredded_path("profile.salary");
    ASSERT_NE(-1, id_idx);
    ASSERT_NE(-1, salary_idx);

    const auto& id_col = variant_col->typed_columns()[id_idx];
    const auto& salary_col = variant_col->typed_columns()[salary_idx];
    ASSERT_EQ(1000, id_col->get(0).get_int64());
    ASSERT_NEAR(50000.0, salary_col->get(0).get_double(), 0.1);
    ASSERT_FALSE(id_col->is_null(2));
    ASSERT_TRUE(salary_col->is_null(2));
    ASSERT_TRUE(id_col->is_null(3));
    ASSERT_FALSE(salary_col->is_null(3));
    ASSERT_TRUE(id_col->is_null(4));
    ASSERT_TRUE(salary_col->is_null(4));
    ASSERT_TRUE(nullable->is_null(4));
}

TEST_F(FileReaderTest, test_read_variant_shredding_with_prefix_access_path) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    std::vector<ColumnAccessPathPtr> column_access_paths;
    auto root_or = ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0);
    ASSERT_TRUE(root_or.ok()) << root_or.status().to_string();
    auto root = std::move(root_or).value();
    auto profile_or = ColumnAccessPath::create(TAccessPathType::FIELD, "profile", 0, root->absolute_path());
    ASSERT_TRUE(profile_or.ok()) << profile_or.status().to_string();
    root->children().emplace_back(std::move(profile_or).value());
    column_access_paths.emplace_back(std::move(root));
    ctx->format_scan_context.column_access_paths = std::move(column_access_paths);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    ASSERT_NE(nullable, nullptr);
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_NE(variant_col, nullptr);
    ASSERT_TRUE(variant_col->is_shredded_variant());
    ASSERT_EQ(1u, variant_col->shredded_paths().size());
    ASSERT_EQ(1u, variant_col->typed_columns().size());
    ASSERT_NE(-1, variant_col->find_shredded_path("profile"));
    ASSERT_EQ(-1, variant_col->find_shredded_path("profile.salary"));
    ASSERT_EQ(-1, variant_col->find_shredded_path("profile.department"));
    ASSERT_EQ(-1, variant_col->find_shredded_path("id"));

    VariantRowValue row0;
    ASSERT_NE(variant_col->get_row_value(0, &row0), nullptr);
    auto row0_json = row0.to_json();
    ASSERT_TRUE(row0_json.ok());
    ASSERT_TRUE(row0_json.value().find("\"salary\":50000.0") != std::string::npos);
    ASSERT_TRUE(row0_json.value().find("\"department\":\"dept_0\"") != std::string::npos);
}

TEST_F(FileReaderTest, test_read_variant_shredding_with_prefix_access_path_null_row) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_sparse.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    std::vector<ColumnAccessPathPtr> column_access_paths;
    auto root_or = ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0);
    ASSERT_TRUE(root_or.ok()) << root_or.status().to_string();
    auto root = std::move(root_or).value();
    auto profile_or = ColumnAccessPath::create(TAccessPathType::FIELD, "profile", 0, root->absolute_path());
    ASSERT_TRUE(profile_or.ok()) << profile_or.status().to_string();
    root->children().emplace_back(std::move(profile_or).value());
    column_access_paths.emplace_back(std::move(root));
    _scanner_ctx.format_scan_context.column_access_paths = std::move(column_access_paths);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    ASSERT_NE(nullable, nullptr);
    ASSERT_TRUE(nullable->is_null(4));
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_NE(variant_col, nullptr);
    ASSERT_TRUE(variant_col->is_shredded_variant());
    ASSERT_TRUE(variant_col->has_metadata_column());
    ASSERT_TRUE(variant_col->has_remain_value());

    VariantRowValue row0;
    ASSERT_NE(variant_col->get_row_value(0, &row0), nullptr);
    auto row0_json = row0.to_json();
    ASSERT_TRUE(row0_json.ok());
    ASSERT_TRUE(row0_json.value().find("\"salary\":50000.0") != std::string::npos);

    VariantRowValue row4;
    ASSERT_NE(variant_col->get_row_value(4, &row4), nullptr);
    auto row4_json = row4.to_json();
    ASSERT_TRUE(row4_json.ok());
    ASSERT_EQ("null", row4_json.value());
}

TEST_F(FileReaderTest, test_read_variant_shredding_with_whole_column_access_path) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    std::vector<ColumnAccessPathPtr> column_access_paths;
    auto root_or = ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0);
    ASSERT_TRUE(root_or.ok()) << root_or.status().to_string();
    column_access_paths.emplace_back(std::move(root_or).value());
    _scanner_ctx.format_scan_context.column_access_paths = std::move(column_access_paths);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    ASSERT_NE(nullable, nullptr);
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_NE(variant_col, nullptr);
    ASSERT_TRUE(variant_col->is_shredded_variant());
    ASSERT_GT(variant_col->shredded_paths().size(), 2u);
    ASSERT_NE(-1, variant_col->find_shredded_path("id"));
    ASSERT_NE(-1, variant_col->find_shredded_path("age"));
    ASSERT_NE(-1, variant_col->find_shredded_path("profile.salary"));
    ASSERT_NE(-1, variant_col->find_shredded_path("events"));
}

// variant_shredding_nested_residual.parquet (see gen_variant_shredding_nested_residual.py) shreds
// `commit.collection` and keeps the other fields of `commit` in the residual `typed_value.commit.value`.
static const char* kNestedResidualVariantFile =
        "./be/test/formats/parquet/test_data/variant_shredding_nested_residual.parquet";

static std::string variant_row_json(const VariantColumn* variant_col, size_t row) {
    VariantRowValue value;
    EXPECT_NE(variant_col->get_row_value(row, &value), nullptr);
    auto json = value.to_json();
    EXPECT_TRUE(json.ok()) << json.status().to_string();
    return json.ok() ? json.value() : std::string();
}

TEST_F(FileReaderTest, test_read_variant_shredding_nested_residual) {
    auto file_reader = _create_file_reader(kNestedResidualVariantFile);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, kNestedResidualVariantFile);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    // The residual of `commit` is the fallback of path `commit` (its typed column stays null), and the shredded
    // child `commit.collection` keeps its own typed path; rows are rebuilt from the residual plus the children.
    const int commit_idx = variant_col->find_shredded_path("commit");
    ASSERT_NE(-1, commit_idx);
    EXPECT_EQ(TYPE_VARIANT, variant_col->shredded_types()[commit_idx].type);
    EXPECT_TRUE(variant_col->has_any_fallback_value(commit_idx));
    ASSERT_NE(-1, variant_col->find_shredded_path("commit.collection"));
    // A residual field is read from the residual, a shredded child from its typed column, and the object itself
    // merges both.
    EXPECT_EQ(R"({"text":"hello"})", read_variant_path_json(variant_col, 0, "$.commit.record"));
    EXPECT_EQ(R"("post")", read_variant_path_json(variant_col, 0, "$.commit.collection"));
    EXPECT_EQ(R"({"collection":"post","record":{"text":"hello"}})", read_variant_path_json(variant_col, 0, "$.commit"));
    EXPECT_EQ("<missing>", read_variant_path_json(variant_col, 1, "$.commit.record"));

    ASSERT_EQ(R"({"commit":{"collection":"post","record":{"text":"hello"}},"kind":"commit"})",
              variant_row_json(variant_col, 0));
    ASSERT_EQ(R"({"commit":{"collection":"like"},"kind":"commit"})", variant_row_json(variant_col, 1));
    // `note` lives only in its own fallback `value` column.
    ASSERT_EQ(R"({"extra":1,"kind":"identity","note":"n1"})", variant_row_json(variant_col, 2));
    ASSERT_TRUE(nullable->is_null(3));
    // A row whose only payload is the residual of `commit` is not null.
    ASSERT_FALSE(nullable->is_null(4));
    ASSERT_EQ(R"({"commit":{"rev":"r1"}})", variant_row_json(variant_col, 4));
}

TEST_F(FileReaderTest, test_read_variant_shredding_nested_residual_with_access_path) {
    auto file_reader = _create_file_reader(kNestedResidualVariantFile);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, kNestedResidualVariantFile);

    // data.commit.record is not shredded: it lives in the residual of the shredded `commit`.
    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0));
    ASSIGN_OR_ABORT(auto commit, ColumnAccessPath::create(TAccessPathType::FIELD, "commit", 0, root->absolute_path()));
    ASSIGN_OR_ABORT(auto record,
                    ColumnAccessPath::create(TAccessPathType::FIELD, "record", 0, commit->absolute_path()));
    commit->children().emplace_back(std::move(record));
    root->children().emplace_back(std::move(commit));
    std::vector<ColumnAccessPathPtr> column_access_paths;
    column_access_paths.emplace_back(std::move(root));
    ctx->format_scan_context.column_access_paths = std::move(column_access_paths);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    int record_idx = variant_col->find_shredded_path("commit.record");
    ASSERT_NE(-1, record_idx);
    const Column* record_col = variant_col->typed_column_by_index(record_idx);
    ASSERT_FALSE(record_col->is_null(0));
    const auto* record_variant =
            down_cast<const VariantColumn*>(down_cast<const NullableColumn*>(record_col)->data_column().get());
    ASSERT_EQ(R"({"text":"hello"})", variant_row_json(record_variant, 0));
    ASSERT_TRUE(record_col->is_null(1));
    ASSERT_TRUE(record_col->is_null(2));
    ASSERT_TRUE(nullable->is_null(3));
}

// When a key is both in the residual `value` of an object and a shredded field, the shredded field owns the key, and
// the key is removed from the residual when the shredded field has no value in the row. The rows are in
// test_data/gen_variant_shredding_residual_key.py.
TEST_F(FileReaderTest, test_read_variant_shredding_field_owns_key_over_residual) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_residual_key.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(4, chunk->num_rows());

    const ColumnPtr& column = chunk->get_column_by_index(0);
    const auto* nullable = down_cast<const NullableColumn*>(column.get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_FALSE(nullable->is_null(0));
    EXPECT_EQ(R"({"a":10,"b":2,"p":{"c":20,"d":2}})", variant_row_json(variant_col, 0));
    ASSERT_FALSE(nullable->is_null(1));
    EXPECT_EQ(R"({"b":2})", variant_row_json(variant_col, 1));
    ASSERT_FALSE(nullable->is_null(2));
    EXPECT_EQ(R"({"a":7,"b":2})", variant_row_json(variant_col, 2));
    // The values of the residual object are stored out of the order of its field names (b first): the offsets are not
    // increasing, and the kept field b must still get its own bytes.
    ASSERT_FALSE(nullable->is_null(3));
    EXPECT_EQ(R"({"a":30,"b":"xy"})", variant_row_json(variant_col, 3));
}

// A residual whose offset table is corrupt (the offsets [0, 8, 0xfffffff0, 4] of an object with 4 bytes of data) next to a shadowed
// key: the sum of a 32-bit offset and the start of the data wrapped, passed the bounds check and copied about 4 GB. The read
// fails with an error and reads nothing outside the value.
TEST_F(FileReaderTest, test_read_variant_shredding_residual_with_corrupt_offsets_is_rejected) {
    const std::string variant_file_path =
            "./be/test/formats/parquet/test_data/variant_shredding_residual_corrupt.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_FALSE(status.ok());
    EXPECT_TRUE(status.is_corruption()) << status.message();
}

TEST_F(FileReaderTest, test_read_variant_shredding_full_column_ignores_extended_access_path) {
    auto file_reader = _create_file_reader(kNestedResidualVariantFile);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, kNestedResidualVariantFile);

    // The extended access path the FE emits for a virtual column of get_variant_string(data, '$.commit.collection')
    // describes that virtual column, not `data`: the full `data` column must not be narrowed to it.
    TColumnAccessPath tleaf;
    tleaf.__set_type(TAccessPathType::FIELD);
    tleaf.__set_type_desc(TYPE_VARCHAR_DESC.to_thrift());
    TColumnAccessPath tcommit;
    tcommit.__set_type(TAccessPathType::FIELD);
    tcommit.__set_children({tleaf});
    TColumnAccessPath troot;
    troot.__set_type(TAccessPathType::ROOT);
    troot.__set_extended(true);
    troot.__set_children({tcommit});
    std::vector<std::string> resolved = {"data", "commit", "collection"};
    size_t resolve_index = 0;
    auto resolver = [&](const TColumnAccessPath&) -> StatusOr<std::string> { return resolved[resolve_index++]; };
    ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(troot, resolver));
    std::vector<ColumnAccessPathPtr> column_access_paths;
    column_access_paths.emplace_back(std::move(root));
    ctx->format_scan_context.column_access_paths = std::move(column_access_paths);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    ASSERT_OK(file_reader->get_next(&chunk));
    ASSERT_EQ(5, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_EQ(R"({"commit":{"collection":"post","record":{"text":"hello"}},"kind":"commit"})",
              variant_row_json(variant_col, 0));
    // `note` lives only in its own fallback `value` column.
    ASSERT_EQ(R"({"extra":1,"kind":"identity","note":"n1"})", variant_row_json(variant_col, 2));
}

// The same path n is shredded as INT64 in one file and as DOUBLE in another. Reading both files into one column used to
// merge n into a DOUBLE, which turned 2^53 + 1 into 2^53 and INT64_MAX into 9.2233720368547758e+18. The values of the
// INT64 file must come back exact.
TEST_F(FileReaderTest, test_read_variant_shredding_int64_and_double_files_merge_without_losing_precision) {
    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    const auto read_file = [&](const std::string& file) {
        const std::string path = "./be/test/formats/parquet/test_data/" + file;
        auto file_reader = _create_file_reader(path);
        Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
        auto ctx = _create_scan_context(slot_descs, path);
        Status status = file_reader->init(&ctx->format_scan_context);
        EXPECT_TRUE(status.ok()) << file << ": " << status.message();
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
        status = file_reader->get_next(&chunk);
        EXPECT_TRUE(status.ok()) << file << ": " << status.message();
        return chunk;
    };
    const auto variant_of = [](const ChunkPtr& chunk) {
        const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
        return down_cast<const VariantColumn*>(nullable->data_column().get());
    };

    const ChunkPtr int64_chunk = read_file("variant_shredding_n_int64.parquet");
    const ChunkPtr double_chunk = read_file("variant_shredding_n_double.parquet");
    ASSERT_EQ(2, int64_chunk->num_rows());
    ASSERT_EQ(1, double_chunk->num_rows());

    // The order in which the files are appended must not matter.
    for (const bool int64_first : {true, false}) {
        auto merged = VariantColumn::create();
        const VariantColumn* first = variant_of(int64_first ? int64_chunk : double_chunk);
        const VariantColumn* second = variant_of(int64_first ? double_chunk : int64_chunk);
        merged->append(*first, 0, first->size());
        merged->append(*second, 0, second->size());
        ASSERT_EQ(3, merged->size());

        const size_t base = int64_first ? 0 : 1; // row of the first INT64 value
        EXPECT_EQ(R"({"n":9007199254740993})", variant_row_json(merged.get(), base));
        EXPECT_EQ(R"({"n":9223372036854775807})", variant_row_json(merged.get(), base + 1));
        EXPECT_EQ(R"({"n":1.5})", variant_row_json(merged.get(), int64_first ? 2 : 0));
    }
}

// A present variant group that holds neither `value` nor `typed_value` is a variant null; only a null group (a null
// metadata) is a SQL NULL. The rows are: nothing set, typed_value 5, a null group, and an explicit variant null value.
TEST_F(FileReaderTest, test_read_variant_shredding_reads_empty_group_as_variant_null) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_variant_null.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(4, chunk->num_rows());

    const ColumnPtr& column = chunk->get_column_by_index(0);
    const auto* nullable = down_cast<const NullableColumn*>(column.get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_FALSE(nullable->is_null(0));
    EXPECT_EQ("null", variant_row_json(variant_col, 0));
    ASSERT_FALSE(nullable->is_null(1));
    EXPECT_EQ("5", variant_row_json(variant_col, 1));
    EXPECT_TRUE(nullable->is_null(2));
    ASSERT_FALSE(nullable->is_null(3));
    EXPECT_EQ("null", variant_row_json(variant_col, 3));
}

// A present object group with no value in it is an empty object, not SQL NULL. The rows are {}, NULL, {"x":1}
// and {"p":{}}.
TEST_F(FileReaderTest, test_read_variant_shredding_keeps_empty_objects) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_empty_object.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(4, chunk->num_rows());

    const ColumnPtr& column = chunk->get_column_by_index(0);
    const auto* nullable = down_cast<const NullableColumn*>(column.get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_FALSE(nullable->is_null(0));
    EXPECT_EQ("{}", variant_row_json(variant_col, 0));
    EXPECT_TRUE(nullable->is_null(1));
    ASSERT_FALSE(nullable->is_null(2));
    EXPECT_EQ(R"({"x":1})", variant_row_json(variant_col, 2));
    ASSERT_FALSE(nullable->is_null(3));
    EXPECT_EQ(R"({"p":{}})", variant_row_json(variant_col, 3));
}

// A shredded scalar field that has both `value` and `typed_value` set is invalid per the shredding spec. Reading it
// must fail instead of silently dropping `value`.
TEST_F(FileReaderTest, test_read_variant_shredding_rejects_value_and_typed_value_conflict) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_conflict.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    // The shredded columns are read in get_next, but accept an error from init too.
    Status status = file_reader->init(&ctx->format_scan_context);
    if (status.ok()) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
        status = file_reader->get_next(&chunk);
    }
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.message().find("value and typed_value are both set"), std::string::npos) << status.message();
    EXPECT_NE(status.message().find("'x'"), std::string::npos) << status.message();
}

// A scalar top-level `value` next to a present object typed_value group whose fields are all null (an empty partially
// shredded object) is invalid too: the present group alone counts as shredded fields.
TEST_F(FileReaderTest, test_read_variant_shredding_rejects_non_object_value_with_empty_object) {
    const std::string variant_file_path =
            "./be/test/formats/parquet/test_data/variant_shredding_empty_object_conflict.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    if (status.ok()) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
        status = file_reader->get_next(&chunk);
    }
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.message().find("non-object value with shredded fields at the top level at row 1"),
              std::string::npos)
            << status.message();
}

// A list of shredded variants whose typed_value is an object. The levels of the leaves below the variants have one entry
// per element, so they cannot tell the presence of an object per row: the column must still read as before.
TEST_F(FileReaderTest, test_read_variant_shredding_in_array_reads_objects_with_variant_null_rows) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_in_array.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor array_of_variant = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
    Utils::SlotDesc slot_descs[] = {{"arr", array_of_variant}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(array_of_variant, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(R"([{"x":1},{"x":2}])", chunk->get_column_by_index(0)->debug_item(0));
    EXPECT_EQ(R"([{"x":3}])", chunk->get_column_by_index(0)->debug_item(1));
}

// A list of shredded variants whose typed_value is an object. The levels of the leaves below the variants have one entry
// per element, so they cannot tell the presence of an object per row: the column must still read as before.
TEST_F(FileReaderTest, test_read_variant_shredding_in_array_reads_objects_with_residual_keys) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_in_array.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor array_of_variant = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
    Utils::SlotDesc slot_descs[] = {{"arr", array_of_variant}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(array_of_variant, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(R"([{"x":1},{"x":2}])", chunk->get_column_by_index(0)->debug_item(0));
    EXPECT_EQ(R"([{"x":3}])", chunk->get_column_by_index(0)->debug_item(1));
}

// A shredded BINARY and a shredded UUID leaf must not make the rebuild of the row drop the other fields. The exact
// text of the binary/UUID values is not asserted; only that the fields are present and that n survives.
TEST_F(FileReaderTest, test_read_variant_shredding_binary_uuid_keeps_other_fields) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_binary_uuid.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(2, chunk->num_rows());

    const ColumnPtr& column = chunk->get_column_by_index(0);
    const auto* nullable = down_cast<const NullableColumn*>(column.get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    ASSERT_FALSE(nullable->is_null(0));
    const std::string row0 = variant_row_json(variant_col, 0);
    EXPECT_NE(row0.find("\"n\":5"), std::string::npos) << row0;
    EXPECT_NE(row0.find("\"b\":"), std::string::npos) << row0;
    EXPECT_NE(row0.find("\"u\":"), std::string::npos) << row0;
    EXPECT_EQ(R"({"n":6})", variant_row_json(variant_col, 1));
}

static int64_t variant_primitive_int64(const VariantValue& value) {
    const std::string_view raw = value.raw();
    int64_t result = 0;
    std::memcpy(&result, raw.data() + 1, sizeof(result));
    return result;
}

// A shredded timestamp is written as the variant type of its Parquet logical type, with the value of the file: no
// time zone shift, and nanoseconds are kept. Written values: 2025-01-02 03:04:05.123456[789] and ...123 for millis.
TEST_F(FileReaderTest, test_read_variant_shredding_timestamps_keep_type_and_instant) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_timestamps.parquet";
    auto file_reader = _create_file_reader(variant_file_path);

    TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
    Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(1, chunk->num_rows());

    const auto* nullable = down_cast<const NullableColumn*>(chunk->get_column_by_index(0).get());
    const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
    VariantRowValue row;
    ASSERT_NE(variant_col->get_row_value(0, &row), nullptr);

    constexpr int64_t kEpochSeconds = 1735787045; // 2025-01-02 03:04:05 UTC
    const auto check = [&](const char* key, VariantType expected_type, int64_t expected_value) {
        auto field = row.get_value().get_object_by_key(row.get_metadata(), key);
        ASSERT_TRUE(field.ok()) << key << ": " << field.status().to_string();
        EXPECT_EQ(expected_type, field.value().type()) << key;
        EXPECT_EQ(expected_value, variant_primitive_int64(field.value())) << key;
    };
    check("ts_utc_us", VariantType::TIMESTAMP_TZ, kEpochSeconds * 1000000 + 123456);
    check("ts_ntz_us", VariantType::TIMESTAMP_NTZ, kEpochSeconds * 1000000 + 123456);
    check("ts_utc_ns", VariantType::TIMESTAMP_TZ_NANOS, kEpochSeconds * 1000000000 + 123456789);
    // Milliseconds are not a shredded variant type: they keep the usual mapping, a datetime in microseconds.
    check("ts_ntz_ms", VariantType::TIMESTAMP_NTZ, kEpochSeconds * 1000000 + 123000);
}

// Timestamp fields of objects in a list keep their variant type (not their raw INT64 storage), with and without a
// residual in the object. Corpus: no apache/parquet-testing file (own fixture).
TEST_F(FileReaderTest, test_read_variant_shredding_timestamps_in_array_keep_type) {
    const std::string variant_file_path =
            "./be/test/formats/parquet/test_data/variant_shredding_timestamps_in_array.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor array_of_variant = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
    Utils::SlotDesc slot_descs[] = {{"arr", array_of_variant}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(array_of_variant, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(R"([{"n":1,"ns":"2025-01-02 03:04:05.123456789+00:00","ts":"2025-01-02 03:04:05.123456+00:00"},)"
              R"({"n":2,"ns":"2025-01-02 03:04:06.123456789+00:00","ts":"2025-01-02 03:04:06.123456+00:00"}])",
              chunk->get_column_by_index(0)->debug_item(0));
    EXPECT_EQ(
            R"([{"extra":7,"n":3,"ns":"2025-01-02 03:04:05.123456789+00:00","ts":"2025-01-02 03:04:05.123456+00:00"}])",
            chunk->get_column_by_index(0)->debug_item(1));
}

// A list of shredded variants whose typed_value is an object. The levels of the leaves below the variants have one entry
// per element, so they cannot tell the presence of an object per row: the column must still read as before.
TEST_F(FileReaderTest, test_read_variant_shredding_in_array_reads_objects_with_typed_scalars) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_in_array.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor array_of_variant = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
    Utils::SlotDesc slot_descs[] = {{"arr", array_of_variant}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(array_of_variant, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(R"([{"x":1},{"x":2}])", chunk->get_column_by_index(0)->debug_item(0));
    EXPECT_EQ(R"([{"x":3}])", chunk->get_column_by_index(0)->debug_item(1));
}

// Boolean columns whose values are RLE-encoded: parquet-mr does this for every boolean column in
// PARQUET_2_0 mode and pyarrow for data_page_version=2.0 (the v1-page file shows the encoding is
// independent of the page layout). 200 rows: a run of true, a run of false, alternating literal
// groups, then nulls interleaved with alternating values.
TEST_F(FileReaderTest, test_rle_boolean_values) {
    auto expected_flag = [](int i) -> int {
        if (i < 50) return 1;
        if (i < 100) return 0;
        if (i < 150) return i % 2 == 0;
        return i % 3 == 0 ? -1 : (i % 2 == 0);
    };

    for (const std::string& name :
         {"rle_boolean_v2_parquet_mr.parquet", "rle_boolean_v2_pyarrow.parquet", "rle_boolean_v1_pyarrow.parquet"}) {
        const std::string file_path = "./be/test/formats/parquet/test_data/" + name;
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), chunk->num_columns());
        chunk->append_column(ColumnHelper::create_column(TYPE_BOOLEAN_DESC, true), chunk->num_columns());

        Utils::SlotDesc slot_descs[] = {{"id", TYPE_INT_DESC}, {"flag", TYPE_BOOLEAN_DESC}, {""}};
        auto ctx = _create_file_random_read_context(file_path, slot_descs);
        auto file_reader = _create_file_reader(file_path);
        Status status = file_reader->init(&ctx->format_scan_context);
        ASSERT_TRUE(status.ok()) << name << ": " << status.to_string();

        size_t total_rows = 0;
        while (!status.is_end_of_file()) {
            chunk->reset();
            status = file_reader->get_next(&chunk);
            ASSERT_TRUE(status.ok() || status.is_end_of_file()) << name << ": " << status.to_string();
            chunk->check_or_die();

            const auto* id_col = down_cast<const NullableColumn*>(chunk->columns()[0].get());
            const auto* flag_col = down_cast<const NullableColumn*>(chunk->columns()[1].get());
            const auto& ids =
                    down_cast<const FixedLengthColumn<int32_t>*>(id_col->data_column().get())->immutable_data();
            const auto& flags =
                    down_cast<const FixedLengthColumn<uint8_t>*>(flag_col->data_column().get())->immutable_data();
            for (size_t r = 0; r < chunk->num_rows(); ++r) {
                int id = ids[r];
                int expected = expected_flag(id);
                if (expected < 0) {
                    ASSERT_TRUE(flag_col->is_null(r)) << name << " id=" << id;
                } else {
                    ASSERT_FALSE(flag_col->is_null(r)) << name << " id=" << id;
                    ASSERT_EQ(expected, static_cast<int>(flags[r])) << name << " id=" << id;
                }
            }
            total_rows += chunk->num_rows();
        }
        EXPECT_EQ(200, total_rows) << name;
    }
}

// A whole-variant read of the shredded shapes in test_data/gen_variant_shredding_top_level_shapes.py: a top-level array
// typed_value (of scalars, of arrays and of objects), and variants or array elements that have no `value` column. The
// shredding specification makes `value` optional, and other engines may either read or reject such files; this reader
// reads them. "NULL" in the expected rows is a SQL NULL.
TEST_F(FileReaderTest, test_read_variant_shredding_top_level_shapes) {
    struct ShapeCase {
        std::string file;
        std::vector<std::string> expected_rows;
    };
    const std::vector<ShapeCase> cases = {
            {"variant_shredding_top_level_array.parquet",
             {R"(["red","green"])", R"(["red",null,"blue"])", "[null]", "[1]", "NULL", "[]", R"(["red",1])"}},
            {"variant_shredding_nested_array.parquet", {R"([["a","b"],[],["c"]])"}},
            {"variant_shredding_array_of_objects.parquet", {R"([{"a":1,"b":"x"},{"a":2,"b":"y"}])"}},
            {"variant_shredding_array_of_object_groups.parquet",
             {R"([{"a":1,"extra":7},{"a":2},5,null])", R"([{"b":"y"}])"}},
            {"variant_shredding_no_value_column.parquet", {"34", "35"}},
            {"variant_shredding_array_no_element_value.parquet", {R"(["red","green"])"}},
    };
    for (const auto& shape : cases) {
        SCOPED_TRACE(shape.file);
        const std::string variant_file_path = "./be/test/formats/parquet/test_data/" + shape.file;
        auto file_reader = _create_file_reader(variant_file_path);
        TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
        Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
        auto ctx = _create_scan_context(slot_descs, variant_file_path);

        Status status = file_reader->init(&ctx->format_scan_context);
        ASSERT_TRUE(status.ok()) << status.message();
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
        status = file_reader->get_next(&chunk);
        ASSERT_TRUE(status.ok()) << status.message();
        ASSERT_EQ(shape.expected_rows.size(), chunk->num_rows());

        const ColumnPtr& column = chunk->get_column_by_index(0);
        const auto* nullable = down_cast<const NullableColumn*>(column.get());
        const auto* variant_col = down_cast<const VariantColumn*>(nullable->data_column().get());
        for (size_t row = 0; row < shape.expected_rows.size(); ++row) {
            if (shape.expected_rows[row] == "NULL") {
                EXPECT_TRUE(nullable->is_null(row)) << "row " << row;
                continue;
            }
            ASSERT_FALSE(nullable->is_null(row)) << "row " << row;
            EXPECT_EQ(shape.expected_rows[row], variant_row_json(variant_col, row)) << "row " << row;
        }
    }
}

// A list of shredded variants whose typed_value is an object. The levels of the leaves below the variants have one entry
// per element, so they cannot tell the presence of an object per row: the column must still read as before.
TEST_F(FileReaderTest, test_read_variant_shredding_in_array_reads_objects_with_top_level_shapes) {
    const std::string variant_file_path = "./be/test/formats/parquet/test_data/variant_shredding_in_array.parquet";
    auto file_reader = _create_file_reader(variant_file_path);
    TypeDescriptor array_of_variant = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
    Utils::SlotDesc slot_descs[] = {{"arr", array_of_variant}, {""}};
    auto ctx = _create_scan_context(slot_descs, variant_file_path);

    Status status = file_reader->init(&ctx->format_scan_context);
    ASSERT_TRUE(status.ok()) << status.message();
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnHelper::create_column(array_of_variant, true), chunk->num_columns());
    status = file_reader->get_next(&chunk);
    ASSERT_TRUE(status.ok()) << status.message();
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(R"([{"x":1},{"x":2}])", chunk->get_column_by_index(0)->debug_item(0));
    EXPECT_EQ(R"([{"x":3}])", chunk->get_column_by_index(0)->debug_item(1));
}

namespace {

// A test file is written with Arrow instead of being checked in as a binary: columns `id` (INT32) and `data`, a shredded
// variant whose object has the shredded fields `age` (INT32, value i) and, if with_price, `price` (DECIMAL(9, 2) stored
// in an INT32, value i + 0.25). Every row has an empty metadata dictionary and no residual `value`. The row null_age_row
// (if not negative) has no `age`. The file is cut into row groups of row_group_rows rows and pages of at most
// rows_per_page rows, with statistics and a page index, so a test can rely on the layout.
struct ShreddedVariantFileSpec {
    int64_t rows = 0;
    int64_t row_group_rows = 0;
    int64_t rows_per_page = 0;
    int64_t null_age_row = -1;
    bool with_price = false;
};

void check_arrow(const ::arrow::Status& status) {
    CHECK(status.ok()) << status.ToString();
}

std::shared_ptr<::arrow::DataType> shredded_leaf_type(const std::shared_ptr<::arrow::DataType>& typed) {
    return ::arrow::struct_(
            {::arrow::field("value", ::arrow::binary(), true), ::arrow::field("typed_value", typed, true)});
}

using ArrowBuilders = std::vector<std::shared_ptr<::arrow::ArrayBuilder>>;

// Builds the columns row by row: every nested builder gets a slot for every row, a null one for an absent field.
class ShreddedVariantTableBuilder {
public:
    explicit ShreddedVariantTableBuilder(bool with_price) : _with_price(with_price) {
        auto* pool = ::arrow::default_memory_pool();
        _age_value = std::make_shared<::arrow::BinaryBuilder>();
        _age_typed = std::make_shared<::arrow::Int32Builder>();
        _age = std::make_shared<::arrow::StructBuilder>(shredded_leaf_type(::arrow::int32()), pool,
                                                        ArrowBuilders{_age_value, _age_typed});
        _price_value = std::make_shared<::arrow::BinaryBuilder>();
        _price_typed = std::make_shared<::arrow::Decimal128Builder>(_decimal_type);
        _price = std::make_shared<::arrow::StructBuilder>(shredded_leaf_type(_decimal_type), pool,
                                                          ArrowBuilders{_price_value, _price_typed});
        std::vector<std::shared_ptr<::arrow::Field>> typed_fields = {
                ::arrow::field("age", shredded_leaf_type(::arrow::int32()), true)};
        ArrowBuilders typed_children = {_age};
        if (with_price) {
            typed_fields.push_back(::arrow::field("price", shredded_leaf_type(_decimal_type), true));
            typed_children.push_back(_price);
        }
        const auto typed_type = ::arrow::struct_(typed_fields);
        _variant_type = ::arrow::struct_({::arrow::field("metadata", ::arrow::binary(), false),
                                          ::arrow::field("value", ::arrow::binary(), true),
                                          ::arrow::field("typed_value", typed_type, true)});
        _metadata = std::make_shared<::arrow::BinaryBuilder>();
        _value = std::make_shared<::arrow::BinaryBuilder>();
        _typed = std::make_shared<::arrow::StructBuilder>(typed_type, pool, typed_children);
        _data = std::make_shared<::arrow::StructBuilder>(_variant_type, pool, ArrowBuilders{_metadata, _value, _typed});
    }

    void append_row(int32_t id, bool has_age) {
        constexpr std::string_view kEmptyMetadata("\x01\x00\x00", 3); // version 1, empty dictionary
        check_arrow(_id.Append(id));
        check_arrow(_data->Append());
        check_arrow(_metadata->Append(kEmptyMetadata));
        check_arrow(_value->AppendNull());
        check_arrow(_typed->Append());
        check_arrow(_age->Append(has_age));
        check_arrow(_age_value->AppendNull());
        check_arrow(has_age ? _age_typed->Append(id) : _age_typed->AppendNull());
        if (_with_price) {
            check_arrow(_price->Append());
            check_arrow(_price_value->AppendNull());
            check_arrow(_price_typed->Append(::arrow::Decimal128(static_cast<int64_t>(id) * 100 + 25)));
        }
    }

    std::shared_ptr<::arrow::Table> finish() {
        std::shared_ptr<::arrow::Array> id_array;
        std::shared_ptr<::arrow::Array> data_array;
        check_arrow(_id.Finish(&id_array));
        check_arrow(_data->Finish(&data_array));
        const auto schema = ::arrow::schema(
                {::arrow::field("id", ::arrow::int32(), false), ::arrow::field("data", _variant_type, true)});
        return ::arrow::Table::Make(schema, {id_array, data_array});
    }

private:
    const bool _with_price;
    const std::shared_ptr<::arrow::DataType> _decimal_type = ::arrow::decimal128(9, 2);
    std::shared_ptr<::arrow::DataType> _variant_type;
    ::arrow::Int32Builder _id;
    std::shared_ptr<::arrow::BinaryBuilder> _metadata, _value, _age_value, _price_value;
    std::shared_ptr<::arrow::Int32Builder> _age_typed;
    std::shared_ptr<::arrow::Decimal128Builder> _price_typed;
    std::shared_ptr<::arrow::StructBuilder> _age, _price, _typed, _data;
};

// Writes the file and returns its size.
int64_t write_shredded_variant_file(const std::string& path, const ShreddedVariantFileSpec& spec) {
    ShreddedVariantTableBuilder builder(spec.with_price);
    for (int64_t i = 0; i < spec.rows; ++i) {
        builder.append_row(static_cast<int32_t>(i), i != spec.null_age_row);
    }
    auto sink = ::arrow::io::FileOutputStream::Open(path).ValueOrDie();
    ::parquet::WriterProperties::Builder props;
    props.compression(::parquet::Compression::UNCOMPRESSED)
            ->disable_dictionary()
            ->enable_statistics()
            ->enable_write_page_index()
            ->max_rows_per_page(spec.rows_per_page)
            ->enable_store_decimal_as_integer();
    check_arrow(::parquet::arrow::WriteTable(*builder.finish(), ::arrow::default_memory_pool(), sink,
                                             spec.row_group_rows, props.build()));
    check_arrow(sink->Close());
    return static_cast<int64_t>(std::filesystem::file_size(path));
}

// Writes a file with one column `data`, a shredded variant whose object has one shredded string field s, one row group
// and pages of rows_per_page rows, with statistics and a page index. A value is kept as it is, including a trailing
// newline.
void write_string_variant_file(const std::string& path, const std::vector<std::string>& values, int64_t rows_per_page) {
    const auto check = [](const ::arrow::Status& status) { CHECK(status.ok()) << status.ToString(); };
    const auto leaf_type = ::arrow::struct_(
            {::arrow::field("value", ::arrow::binary(), true), ::arrow::field("typed_value", ::arrow::utf8(), true)});
    const auto typed_type = ::arrow::struct_({::arrow::field("s", leaf_type, true)});
    const auto variant_type = ::arrow::struct_({::arrow::field("metadata", ::arrow::binary(), false),
                                                ::arrow::field("value", ::arrow::binary(), true),
                                                ::arrow::field("typed_value", typed_type, true)});
    auto* pool = ::arrow::default_memory_pool();
    auto s_value = std::make_shared<::arrow::BinaryBuilder>();
    auto s_typed = std::make_shared<::arrow::StringBuilder>();
    auto s = std::make_shared<::arrow::StructBuilder>(
            leaf_type, pool, std::vector<std::shared_ptr<::arrow::ArrayBuilder>>{s_value, s_typed});
    auto typed = std::make_shared<::arrow::StructBuilder>(typed_type, pool,
                                                          std::vector<std::shared_ptr<::arrow::ArrayBuilder>>{s});
    auto metadata = std::make_shared<::arrow::BinaryBuilder>();
    auto value = std::make_shared<::arrow::BinaryBuilder>();
    ::arrow::StructBuilder data(variant_type, pool,
                                std::vector<std::shared_ptr<::arrow::ArrayBuilder>>{metadata, value, typed});

    constexpr std::string_view kEmptyMetadata("\x01\x00\x00", 3); // version 1, empty dictionary
    for (const std::string& v : values) {
        check(data.Append());
        check(metadata->Append(kEmptyMetadata));
        check(value->AppendNull());
        check(typed->Append());
        check(s->Append());
        check(s_value->AppendNull());
        check(s_typed->Append(v));
    }
    std::shared_ptr<::arrow::Array> array;
    check(data.Finish(&array));
    const auto table = ::arrow::Table::Make(::arrow::schema({::arrow::field("data", variant_type, true)}), {array});
    auto sink = ::arrow::io::FileOutputStream::Open(path).ValueOrDie();
    ::parquet::WriterProperties::Builder props;
    props.compression(::parquet::Compression::UNCOMPRESSED)
            ->disable_dictionary()
            ->enable_statistics()
            ->enable_write_page_index()
            ->max_rows_per_page(rows_per_page);
    check(::parquet::arrow::WriteTable(*table, pool, sink, static_cast<int64_t>(values.size()), props.build()));
    check(sink->Close());
}

// Writes a file with one column `data`, a shredded variant whose object has one shredded INT64 field a:
//   row 0: a = 1     typed_value
//   row 1: a = 2     typed_value
//   row 2: a = "x"   does not fit INT64, so it is kept in the field's own `value` column (the fallback)
// Reading only the path a takes the typed-only fast path for rows 0 and 1, but row 2 has a fallback value, so the
// batch is read again together with the base payload.
void write_field_fallback_variant_file(const std::string& path) {
    const auto check = [](const ::arrow::Status& status) { CHECK(status.ok()) << status.ToString(); };
    const auto leaf_type = ::arrow::struct_(
            {::arrow::field("value", ::arrow::binary(), true), ::arrow::field("typed_value", ::arrow::int64(), true)});
    const auto typed_type = ::arrow::struct_({::arrow::field("a", leaf_type, true)});
    const auto variant_type = ::arrow::struct_({::arrow::field("metadata", ::arrow::binary(), false),
                                                ::arrow::field("value", ::arrow::binary(), true),
                                                ::arrow::field("typed_value", typed_type, true)});
    auto* pool = ::arrow::default_memory_pool();
    auto a_value = std::make_shared<::arrow::BinaryBuilder>();
    auto a_typed = std::make_shared<::arrow::Int64Builder>();
    auto a = std::make_shared<::arrow::StructBuilder>(
            leaf_type, pool, std::vector<std::shared_ptr<::arrow::ArrayBuilder>>{a_value, a_typed});
    auto typed = std::make_shared<::arrow::StructBuilder>(typed_type, pool,
                                                          std::vector<std::shared_ptr<::arrow::ArrayBuilder>>{a});
    auto metadata = std::make_shared<::arrow::BinaryBuilder>();
    auto value = std::make_shared<::arrow::BinaryBuilder>();
    ::arrow::StructBuilder data(variant_type, pool,
                                std::vector<std::shared_ptr<::arrow::ArrayBuilder>>{metadata, value, typed});

    constexpr std::string_view kEmptyMetadata("\x01\x00\x00", 3); // version 1, empty dictionary
    constexpr std::string_view kShortStringX("\x05x", 2);         // variant short string of length 1
    for (int64_t i = 0; i < 3; ++i) {
        check(data.Append());
        check(metadata->Append(kEmptyMetadata));
        check(value->AppendNull());
        check(typed->Append());
        check(a->Append());
        if (i < 2) {
            check(a_value->AppendNull());
            check(a_typed->Append(i + 1));
        } else {
            check(a_value->Append(kShortStringX));
            check(a_typed->AppendNull());
        }
    }
    std::shared_ptr<::arrow::Array> array;
    check(data.Finish(&array));
    const auto table = ::arrow::Table::Make(::arrow::schema({::arrow::field("data", variant_type, true)}), {array});
    auto sink = ::arrow::io::FileOutputStream::Open(path).ValueOrDie();
    ::parquet::WriterProperties::Builder props;
    props.compression(::parquet::Compression::UNCOMPRESSED);
    check(::parquet::arrow::WriteTable(*table, pool, sink, 3, props.build()));
    check(sink->Close());
}

// A file in the temp directory that is removed with the object.
class ScopedShreddedVariantFile {
public:
    explicit ScopedShreddedVariantFile(const std::string& name)
            : _path((std::filesystem::temp_directory_path() / name).string()) {}
    ~ScopedShreddedVariantFile() {
        std::error_code error;
        std::filesystem::remove(_path, error);
    }
    const std::string& path() const { return _path; }

private:
    std::string _path;
};

constexpr int64_t kLookupFileRows = 16000;
constexpr int64_t kLookupFileFirstRowId = 1000000;

// The _row_id stored in the file, or -1 for a NULL that inherits first_row_id + position.
int64_t lookup_file_stored_row_id(int64_t pos) {
    return pos == 5 || pos == 9001 ? -1 : pos * 7919 % kLookupFileRows;
}

std::string lookup_file_wide_value(int64_t pos) {
    return "wide-value-of-row-" + std::to_string(pos);
}

// Two row groups with small pages and a page index. `low` is dictionary encoded in every page. The dictionary of `wide`
// fills up in the first pages, so its later pages are plain encoded.
void write_lookup_file(const std::string& path, bool with_row_id, ::parquet::Compression::type codec,
                       ::parquet::ParquetDataPageVersion page_version) {
    const auto check = [](const ::arrow::Status& status) { CHECK(status.ok()) << status.ToString(); };
    ::arrow::StringBuilder low;
    ::arrow::StringBuilder wide;
    ::arrow::Int64Builder row_id;
    for (int64_t i = 0; i < kLookupFileRows; ++i) {
        check(low.Append("low-" + std::to_string(i % 7)));
        check(wide.Append(lookup_file_wide_value(i)));
        const int64_t id = lookup_file_stored_row_id(i);
        check(id < 0 ? row_id.AppendNull() : row_id.Append(id));
    }
    std::vector<std::shared_ptr<::arrow::Array>> arrays{low.Finish().ValueOrDie(), wide.Finish().ValueOrDie()};
    ::arrow::FieldVector fields{::arrow::field("low", ::arrow::utf8()), ::arrow::field("wide", ::arrow::utf8())};
    if (with_row_id) {
        arrays.emplace_back(row_id.Finish().ValueOrDie());
        fields.emplace_back(::arrow::field("_row_id", ::arrow::int64()));
    }
    auto sink = ::arrow::io::FileOutputStream::Open(path).ValueOrDie();
    ::parquet::WriterProperties::Builder props;
    props.compression(codec)
            ->data_page_version(page_version)
            ->dictionary_pagesize_limit(16 * 1024)
            ->write_batch_size(100)
            ->max_rows_per_page(200)
            ->enable_statistics()
            ->enable_write_page_index();
    check(::parquet::arrow::WriteTable(*::arrow::Table::Make(::arrow::schema(fields), arrays),
                                       ::arrow::default_memory_pool(), sink, kLookupFileRows / 2, props.build()));
    check(sink->Close());
}

} // namespace

// A predicate on a virtual column of a shredded variant, as the planner emits for get_variant_int(data, '$.age') (a BIGINT
// slot named data.age whose physical column is `data`), is pushed to the statistics of the INT32 leaf `age`. The file has
// three row groups of ten rows with age [0, 9], [10, 19] and [20, 28] plus one row without `age`. Each predicate must
// return exactly the rows that satisfy it, and skip the row groups whose statistics cannot satisfy it. The last row group
// holds a NULL, and the comparison predicates `=`, `<` and `<=` test the minimum with min_or_null_value(), which is NULL
// for a group with nulls, so that group is read for them even when its non-null values cannot match.
TEST_F(FileReaderTest, test_read_variant_virtual_column_skips_row_groups) {
    ScopedShreddedVariantFile file("variant_shredding_row_groups_ut.parquet");
    const std::string& file_path = file.path();
    write_shredded_variant_file(file_path, {.rows = 30, .row_group_rows = 10, .rows_per_page = 10, .null_age_row = 29});
    constexpr int64_t kNull = std::numeric_limits<int64_t>::min();
    struct Case {
        std::string name;
        std::function<void(SlotId, std::vector<TExpr>*)> make;
        std::vector<int64_t> expected;
        int64_t skipped_row_groups;
    };
    auto compare = [](TExprOpcode::type opcode, int64_t value) {
        return [opcode, value](SlotId slot, std::vector<TExpr>* exprs) {
            ParquetUTBase::append_bigint_conjunct(opcode, slot, value, exprs);
        };
    };
    auto range = [](int64_t first, int64_t last) {
        std::vector<int64_t> values;
        for (int64_t v = first; v <= last; ++v) values.push_back(v);
        return values;
    };
    const std::vector<Case> cases = {
            {"age >= 25", compare(TExprOpcode::GE, 25), range(25, 28), 2},
            {"age > 28", compare(TExprOpcode::GT, 28), {}, 3},
            {"age = 15", compare(TExprOpcode::EQ, 15), {15}, 1},
            {"age < 10", compare(TExprOpcode::LT, 10), range(0, 9), 1},
            {"age <= 9", compare(TExprOpcode::LE, 9), range(0, 9), 1},
            {"age >= 0", compare(TExprOpcode::GE, 0),
             [&] {
                 auto v = range(0, 28);
                 return v;
             }(),
             0},
            // operands outside the INT32 range of the leaf are not restated on its statistics (the literal would
            // wrap): every row group is read and the predicate is evaluated on the values
            {"age = 5000000000", compare(TExprOpcode::EQ, 5000000000), {}, 0},
            {"age > 5000000000", compare(TExprOpcode::GT, 5000000000), {}, 0},
            {"age < 5000000000", compare(TExprOpcode::LT, 5000000000),
             [&] {
                 auto v = range(0, 28);
                 return v;
             }(),
             0},
            {"age <> 5000000000", compare(TExprOpcode::NE, 5000000000),
             [&] {
                 auto v = range(0, 28);
                 return v;
             }(),
             0},
            {"age is null",
             [](SlotId slot, std::vector<TExpr>* exprs) { ParquetUTBase::is_null_pred(slot, true, exprs); },
             {kNull},
             2},
    };

    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        auto file_reader = _create_file_reader(file_path);
        Utils::SlotDesc slot_descs[] = {{"data.age", TYPE_BIGINT_DESC}, {""}};
        auto ctx = _create_scan_context(slot_descs, file_path);

        // The virtual column reads the physical column `data`.
        SlotDescriptor* planned = ctx->format_scan_context.materialized_columns[0].slot_desc;
        TSlotDescriptor thrift_slot;
        thrift_slot.__set_id(planned->id());
        thrift_slot.__set_colName("data.age");
        thrift_slot.__set_col_physical_name("data");
        thrift_slot.__set_col_unique_id(-1);
        thrift_slot.__set_slotType(TYPE_BIGINT_DESC.to_thrift());
        auto* slot = _pool.add(new SlotDescriptor(thrift_slot));
        ctx->format_scan_context.materialized_columns[0].slot_desc = slot;

        TColumnAccessPath tleaf;
        tleaf.__set_type(TAccessPathType::FIELD);
        tleaf.__set_type_desc(TYPE_BIGINT_DESC.to_thrift());
        TColumnAccessPath troot;
        troot.__set_type(TAccessPathType::ROOT);
        troot.__set_extended(true);
        troot.__set_children({tleaf});
        std::vector<std::string> resolved = {"data", "age"};
        size_t resolve_index = 0;
        auto resolver = [&](const TColumnAccessPath&) -> StatusOr<std::string> { return resolved[resolve_index++]; };
        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(troot, resolver));
        ctx->format_scan_context.column_access_paths.emplace_back(std::move(root));

        std::vector<TExpr> exprs;
        c.make(slot->id(), &exprs);
        auto& conjunct_ctxs = ctx->format_scan_context.conjunct_ctxs_by_slot[slot->id()];
        ASSERT_OK(ExprFactory::create_expr_trees(&_pool, exprs, &conjunct_ctxs, nullptr));
        ASSERT_OK(ExprExecutor::prepare(conjunct_ctxs, _runtime_state));
        ASSERT_OK(ExprExecutor::open(conjunct_ctxs, _runtime_state));
        // The row group filter reads the predicate tree that the conjuncts manager builds from the conjuncts.
        TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
        ParquetUTBase::setup_conjuncts_manager(conjunct_ctxs, nullptr, tuple_desc, _runtime_state, ctx);

        const int64_t skipped_before = g_hdfs_stats.filtered_row_groups;
        ASSERT_OK(file_reader->init(&ctx->format_scan_context));
        std::vector<int64_t> actual;
        while (true) {
            auto chunk = std::make_shared<Chunk>();
            chunk->append_column(ColumnHelper::create_column(TYPE_BIGINT_DESC, true), slot->id());
            Status status = file_reader->get_next(&chunk);
            if (status.is_end_of_file()) break;
            ASSERT_OK(status);
            const ColumnPtr& column = chunk->get_column_by_slot_id(slot->id());
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                actual.push_back(column->is_null(row) ? kNull : column->get(row).get_int64());
            }
        }
        std::sort(actual.begin(), actual.end());
        std::vector<int64_t> expected = c.expected;
        std::sort(expected.begin(), expected.end());
        EXPECT_EQ(expected, actual);
        EXPECT_EQ(c.skipped_row_groups, g_hdfs_stats.filtered_row_groups - skipped_before);
    }
}

// Page-index pruning of a variant virtual column. The file (written by the test) has ONE row group of 2000 rows written as
// many small pages with a page index; the shredded fields are age (INT32, value i) and price (DECIMAL(9, 2), value i +
// 0.25), both increasing with the row. The row group statistics cannot skip the group, so a predicate that matches few
// rows can only be served by skipping pages: raw_rows_read is the number of rows the reader decided to read. Here a BIGINT
// slot over the INT32 leaf `age`, restated by the variant zone-map reader.
TEST_F(FileReaderTest, test_read_variant_virtual_column_skips_pages) {
    ScopedShreddedVariantFile file("variant_shredding_pages_ut.parquet");
    const std::string& file_path = file.path();
    write_shredded_variant_file(file_path,
                                {.rows = 2000, .row_group_rows = 2000, .rows_per_page = 100, .with_price = true});
    constexpr int64_t kRows = 2000;
    enum class Pruning { kNone, kSome, kAll };
    struct Case {
        std::string name;
        std::string leaf;     // the shredded field
        bool decimal = false; // a DECIMAL(27, 9) slot instead of a BIGINT one
        std::function<void(SlotId, std::vector<TExpr>*)> make;
        std::vector<double> expected;
        Pruning pruning;
    };
    auto bigint_compare = [](TExprOpcode::type opcode, int64_t value) {
        return [opcode, value](SlotId slot, std::vector<TExpr>* exprs) {
            ParquetUTBase::append_bigint_conjunct(opcode, slot, value, exprs);
        };
    };
    auto decimal_compare = [](TExprOpcode::type opcode, const std::string& value) {
        return [opcode, value](SlotId slot, std::vector<TExpr>* exprs) {
            ParquetUTBase::append_decimal_conjunct(opcode, slot, value, exprs);
        };
    };
    auto range = [](double first, double last, double step = 1) {
        std::vector<double> values;
        for (double v = first; v <= last; v += step) values.push_back(v);
        return values;
    };
    const std::vector<Case> cases = {
            {"age >= 1900", "age", false, bigint_compare(TExprOpcode::GE, 1900), range(1900, 1999), Pruning::kSome},
            {"age < 100", "age", false, bigint_compare(TExprOpcode::LT, 100), range(0, 99), Pruning::kSome},
            {"age = 1234", "age", false, bigint_compare(TExprOpcode::EQ, 1234), {1234}, Pruning::kSome},
            {"age >= 0", "age", false, bigint_compare(TExprOpcode::GE, 0), range(0, 1999), Pruning::kNone},
            // an operand outside the INT32 range of the leaf is not restated on its statistics: all pages are read
            {"age = 5000000000", "age", false, bigint_compare(TExprOpcode::EQ, 5000000000), {}, Pruning::kNone},
            // a DECIMAL(27, 9) slot over the DECIMAL(9, 2) leaf `price`: the cast is exact, and `=` is two bounds
            {"price > 1990.0", "price", true, decimal_compare(TExprOpcode::GT, "1990.0"), range(1990.25, 1999.25),
             Pruning::kSome},
            {"price < 10.0", "price", true, decimal_compare(TExprOpcode::LT, "10.0"), range(0.25, 9.25),
             Pruning::kSome},
            {"price = 500.25", "price", true, decimal_compare(TExprOpcode::EQ, "500.25"), {500.25}, Pruning::kSome},
            // no row has this price, but the pages that could hold it are read
            {"price = 500.0", "price", true, decimal_compare(TExprOpcode::EQ, "500.0"), {}, Pruning::kSome},
            {"price >= 0.0", "price", true, decimal_compare(TExprOpcode::GE, "0.0"), range(0.25, 1999.25),
             Pruning::kNone},
    };

    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        auto file_reader = _create_file_reader(file_path, 4096);
        const TypeDescriptor slot_type =
                c.decimal ? TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 27, 9) : TYPE_BIGINT_DESC;
        const std::string slot_name = "data." + c.leaf;
        Utils::SlotDesc slot_descs[] = {{slot_name, slot_type}, {""}};
        auto ctx = _create_scan_context(slot_descs, file_path);

        SlotDescriptor* planned = ctx->format_scan_context.materialized_columns[0].slot_desc;
        TSlotDescriptor thrift_slot;
        thrift_slot.__set_id(planned->id());
        thrift_slot.__set_colName(slot_name);
        thrift_slot.__set_col_physical_name("data");
        thrift_slot.__set_col_unique_id(-1);
        thrift_slot.__set_slotType(slot_type.to_thrift());
        auto* slot = _pool.add(new SlotDescriptor(thrift_slot));
        ctx->format_scan_context.materialized_columns[0].slot_desc = slot;

        TColumnAccessPath tleaf;
        tleaf.__set_type(TAccessPathType::FIELD);
        tleaf.__set_type_desc(slot_type.to_thrift());
        TColumnAccessPath troot;
        troot.__set_type(TAccessPathType::ROOT);
        troot.__set_extended(true);
        troot.__set_children({tleaf});
        std::vector<std::string> resolved = {"data", c.leaf};
        size_t resolve_index = 0;
        auto resolver = [&](const TColumnAccessPath&) -> StatusOr<std::string> { return resolved[resolve_index++]; };
        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(troot, resolver));
        ctx->format_scan_context.column_access_paths.emplace_back(std::move(root));

        std::vector<TExpr> exprs;
        c.make(slot->id(), &exprs);
        auto& conjunct_ctxs = ctx->format_scan_context.conjunct_ctxs_by_slot[slot->id()];
        ASSERT_OK(ExprFactory::create_expr_trees(&_pool, exprs, &conjunct_ctxs, nullptr));
        ASSERT_OK(ExprExecutor::prepare(conjunct_ctxs, _runtime_state));
        ASSERT_OK(ExprExecutor::open(conjunct_ctxs, _runtime_state));
        TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
        ParquetUTBase::setup_conjuncts_manager(conjunct_ctxs, nullptr, tuple_desc, _runtime_state, ctx);

        const int64_t rows_before = g_hdfs_stats.raw_rows_read;
        ASSERT_OK(file_reader->init(&ctx->format_scan_context));
        std::vector<double> actual;
        while (true) {
            auto chunk = std::make_shared<Chunk>();
            chunk->append_column(ColumnHelper::create_column(slot_type, true), slot->id());
            Status status = file_reader->get_next(&chunk);
            if (status.is_end_of_file()) break;
            ASSERT_OK(status);
            const ColumnPtr& column = chunk->get_column_by_slot_id(slot->id());
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                ASSERT_FALSE(column->is_null(row));
                actual.push_back(c.decimal ? static_cast<double>(column->get(row).get_int128()) / 1e9
                                           : static_cast<double>(column->get(row).get_int64()));
            }
        }
        std::sort(actual.begin(), actual.end());
        EXPECT_EQ(c.expected, actual);

        const int64_t rows_read = g_hdfs_stats.raw_rows_read - rows_before;
        switch (c.pruning) {
        case Pruning::kNone:
            EXPECT_EQ(kRows, rows_read);
            break;
        case Pruning::kSome:
            EXPECT_GT(rows_read, static_cast<int64_t>(c.expected.size()) - 1);
            EXPECT_LT(rows_read, kRows);
            break;
        case Pruning::kAll:
            EXPECT_EQ(0, rows_read);
            break;
        }
    }
}

// A DECIMAL(27, 9) virtual column over the shredded DECIMAL(5, 1) leaf c of a file written by Spark
// (variant_spark/evo_e2_bigint.parquet: one row group of 100 rows, c = 2000.5, 2001.5, .., 2099.5), and a BIGINT virtual
// column over the INT64 leaf a (9007199254742993 .. 9007199254743092, above 2^53). The row group statistics decide the
// comparisons that no row can satisfy; every case checks the number of rows returned as well as the number of row groups
// skipped. A value that lies inside the statistics without being a value of the leaf (2050.25) is
// decided by the equality bounds; 2099.4 is not skipped, as 2099.5 satisfies a comparison with it.
TEST_F(FileReaderTest, test_read_variant_virtual_column_skips_row_group_of_spark_decimal_leaf) {
    const std::string file_path = "./be/test/formats/parquet/test_data/variant_spark/evo_e2_bigint.parquet";
    struct Case {
        std::string name;
        std::string leaf;
        bool decimal;
        std::function<void(SlotId, std::vector<TExpr>*)> make;
        size_t expected_rows;
        int64_t skipped_row_groups;
    };
    auto decimal_compare = [](TExprOpcode::type opcode, const std::string& value) {
        return [opcode, value](SlotId slot, std::vector<TExpr>* exprs) {
            ParquetUTBase::append_decimal_conjunct(opcode, slot, value, exprs);
        };
    };
    auto bigint_compare = [](TExprOpcode::type opcode, int64_t value) {
        return [opcode, value](SlotId slot, std::vector<TExpr>* exprs) {
            ParquetUTBase::append_bigint_conjunct(opcode, slot, value, exprs);
        };
    };
    const std::vector<Case> cases = {
            {"c > 2099.5", "c", true, decimal_compare(TExprOpcode::GT, "2099.5"), 0, 1},
            {"c > 2099.4", "c", true, decimal_compare(TExprOpcode::GT, "2099.4"), 1, 0},
            {"c < 2000.5", "c", true, decimal_compare(TExprOpcode::LT, "2000.5"), 0, 1},
            {"c <= 2000.5", "c", true, decimal_compare(TExprOpcode::LE, "2000.5"), 1, 0},
            {"c = 2050.5", "c", true, decimal_compare(TExprOpcode::EQ, "2050.5"), 1, 0},
            // inside the statistics, but not a value of a DECIMAL(5, 1) leaf, so no row can equal it
            {"c = 2050.25", "c", true, decimal_compare(TExprOpcode::EQ, "2050.25"), 0, 1},
            {"c = 3000", "c", true, decimal_compare(TExprOpcode::EQ, "3000"), 0, 1},
            {"c >= 2050", "c", true, decimal_compare(TExprOpcode::GE, "2050"), 50, 0},
            {"a > 9007199254743092", "a", false, bigint_compare(TExprOpcode::GT, 9007199254743092), 0, 1},
            {"a >= 9007199254743092", "a", false, bigint_compare(TExprOpcode::GE, 9007199254743092), 1, 0},
            {"a = 9007199254742992", "a", false, bigint_compare(TExprOpcode::EQ, 9007199254742992), 0, 1},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        const TypeDescriptor slot_type = c.decimal ? TYPE_DECIMAL128_DESC : TYPE_BIGINT_DESC;
        auto file_reader = _create_file_reader(file_path);
        Utils::SlotDesc slot_descs[] = {{"v." + c.leaf, slot_type}, {""}};
        auto ctx = _create_scan_context(slot_descs, file_path);

        // The virtual column reads the physical column `v`.
        SlotDescriptor* planned = ctx->format_scan_context.materialized_columns[0].slot_desc;
        TSlotDescriptor thrift_slot;
        thrift_slot.__set_id(planned->id());
        thrift_slot.__set_colName("v." + c.leaf);
        thrift_slot.__set_isNullable(true);
        thrift_slot.__set_col_physical_name("v");
        thrift_slot.__set_col_unique_id(-1);
        thrift_slot.__set_slotType(slot_type.to_thrift());
        auto* slot = _pool.add(new SlotDescriptor(thrift_slot));
        ctx->format_scan_context.materialized_columns[0].slot_desc = slot;

        TColumnAccessPath tleaf;
        tleaf.__set_type(TAccessPathType::FIELD);
        tleaf.__set_type_desc(slot_type.to_thrift());
        TColumnAccessPath troot;
        troot.__set_type(TAccessPathType::ROOT);
        troot.__set_extended(true);
        troot.__set_children({tleaf});
        std::vector<std::string> resolved = {"v", c.leaf};
        size_t resolve_index = 0;
        auto resolver = [&](const TColumnAccessPath&) -> StatusOr<std::string> { return resolved[resolve_index++]; };
        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(troot, resolver));
        ctx->format_scan_context.column_access_paths.emplace_back(std::move(root));

        std::vector<TExpr> exprs;
        c.make(slot->id(), &exprs);
        auto& conjunct_ctxs = ctx->format_scan_context.conjunct_ctxs_by_slot[slot->id()];
        ASSERT_OK(ExprFactory::create_expr_trees(&_pool, exprs, &conjunct_ctxs, nullptr));
        ASSERT_OK(ExprExecutor::prepare(conjunct_ctxs, _runtime_state));
        ASSERT_OK(ExprExecutor::open(conjunct_ctxs, _runtime_state));
        TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
        ParquetUTBase::setup_conjuncts_manager(conjunct_ctxs, nullptr, tuple_desc, _runtime_state, ctx);

        const int64_t skipped_before = g_hdfs_stats.filtered_row_groups;
        ASSERT_OK(file_reader->init(&ctx->format_scan_context));
        size_t rows = 0;
        while (true) {
            auto chunk = std::make_shared<Chunk>();
            chunk->append_column(ColumnHelper::create_column(slot_type, true), slot->id());
            Status status = file_reader->get_next(&chunk);
            if (status.is_end_of_file()) break;
            ASSERT_OK(status);
            rows += chunk->num_rows();
        }
        EXPECT_EQ(c.expected_rows, rows);
        EXPECT_EQ(c.skipped_row_groups, g_hdfs_stats.filtered_row_groups - skipped_before);
    }
}

// `LIKE pattern` on a shredded string path, as the planner sends it: a virtual column `v.s` over the column `v`, read
// through the file reader. The row group statistics are checked alone (the page index and the bloom filter are off), so
// the number of row groups they skip is `statistics_success_counter`.
//
// 1. variant_spark/prune_rowgroups.parquet, written by Spark: the shredded string field s has the values s000000 ..
//    s002999 in id order, in six row groups with the statistics [s000000, s000644], [s000645, s001212],
//    [s001213, s001696], [s001697, s002255], [s002256, s002834] and [s002835, s002999]. A pattern with a literal
//    prefix skips the row groups outside the range of the prefix; a pattern without one, or one that the LIKE
//    evaluation reads differently from a plain prefix (a dangling escape), reads them all.
// 2. A file with values that end in a newline. A pattern of plain characters and escaped wildcards is compared for
//    equality, but one with a backslash before an ordinary character ('a\b') is compiled to `^ab$`, and `$` also
//    matches before a trailing newline, so 'ab\n' LIKE 'a\b' is true. A pattern without a wildcard must therefore not
//    be restated as an equality range, with the statistics alone and with the page index on, whose pages hold the
//    values in pairs.
TEST_F(FileReaderTest, test_read_variant_virtual_column_like_prefix_skips_row_groups) {
    // Reads the file with `slot LIKE pattern` and returns the values, sorted, and the row groups that the statistics
    // skipped.
    auto read_like = [&](const std::string& file_path, const std::string& pattern, bool page_index,
                         std::vector<std::string>* actual, int64_t* skipped_row_groups) {
        // The variant column of the Spark file is `v`, the one of the written file is `data`.
        const std::string physical_name = file_path.find("variant_spark") != std::string::npos ? "v" : "data";
        const std::string slot_name = physical_name + ".s";
        auto file_reader = _create_file_reader(file_path);
        Utils::SlotDesc slot_descs[] = {{slot_name.c_str(), TYPE_VARCHAR_DESC}, {""}};
        auto ctx = _create_scan_context(slot_descs, file_path);
        ctx->format_scan_context.options.parquet_page_index_enable = page_index;
        ctx->format_scan_context.options.parquet_bloom_filter_enable = false;

        // The virtual column reads the physical column.
        SlotDescriptor* planned = ctx->format_scan_context.materialized_columns[0].slot_desc;
        TSlotDescriptor thrift_slot;
        thrift_slot.__set_id(planned->id());
        thrift_slot.__set_colName(slot_name);
        thrift_slot.__set_isNullable(true);
        thrift_slot.__set_col_physical_name(physical_name);
        thrift_slot.__set_col_unique_id(-1);
        thrift_slot.__set_slotType(TYPE_VARCHAR_DESC.to_thrift());
        auto* slot = _pool.add(new SlotDescriptor(thrift_slot));
        ctx->format_scan_context.materialized_columns[0].slot_desc = slot;

        TColumnAccessPath tleaf;
        tleaf.__set_type(TAccessPathType::FIELD);
        tleaf.__set_type_desc(TYPE_VARCHAR_DESC.to_thrift());
        TColumnAccessPath troot;
        troot.__set_type(TAccessPathType::ROOT);
        troot.__set_extended(true);
        troot.__set_children({tleaf});
        std::vector<std::string> resolved = {physical_name, "s"};
        size_t resolve_index = 0;
        auto resolver = [&](const TColumnAccessPath&) -> StatusOr<std::string> { return resolved[resolve_index++]; };
        ASSIGN_OR_ABORT(auto root, ColumnAccessPath::create(troot, resolver));
        ctx->format_scan_context.column_access_paths.emplace_back(std::move(root));

        // slot LIKE pattern, as the planner sends it
        TFunction function;
        TFunctionName function_name;
        function_name.__set_function_name("like");
        function.__set_name(function_name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_fid(60010);
        function.__set_has_var_args(false);
        function.__set_arg_types({gen_type_desc(TPrimitiveType::VARCHAR), gen_type_desc(TPrimitiveType::VARCHAR)});
        function.__set_ret_type(gen_type_desc(TPrimitiveType::BOOLEAN));
        TExprNode like_node;
        like_node.node_type = TExprNodeType::FUNCTION_CALL;
        like_node.num_children = 2;
        like_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        like_node.__set_fn(function);
        TExpr expr;
        expr.nodes = {like_node, ExprsTestHelper::create_slot_expr_node_t<TYPE_VARCHAR>(0, slot->id(), true),
                      ExprsTestHelper::create_literal<TYPE_VARCHAR, std::string>(pattern, false)};
        auto& conjunct_ctxs = ctx->format_scan_context.conjunct_ctxs_by_slot[slot->id()];
        ASSERT_OK(ExprFactory::create_expr_trees(&_pool, {expr}, &conjunct_ctxs, nullptr));
        ASSERT_OK(ExprExecutor::prepare(conjunct_ctxs, _runtime_state));
        ASSERT_OK(ExprExecutor::open(conjunct_ctxs, _runtime_state));
        TupleDescriptor* tuple_desc = Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs);
        ParquetUTBase::setup_conjuncts_manager(conjunct_ctxs, nullptr, tuple_desc, _runtime_state, ctx);

        const int64_t skipped_before = g_hdfs_stats.statistics_success_counter;
        ASSERT_OK(file_reader->init(&ctx->format_scan_context));
        while (true) {
            auto chunk = std::make_shared<Chunk>();
            chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), slot->id());
            Status status = file_reader->get_next(&chunk);
            if (status.is_end_of_file()) break;
            ASSERT_OK(status);
            const ColumnPtr& column = chunk->get_column_by_slot_id(slot->id());
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                // the conjunct is evaluated by the reader; a NULL cannot satisfy a LIKE
                ASSERT_FALSE(column->is_null(row));
                actual->push_back(column->get(row).get_slice().to_string());
            }
        }
        std::sort(actual->begin(), actual->end());
        *skipped_row_groups = g_hdfs_stats.statistics_success_counter - skipped_before;
    };

    {
        const std::string file_path = "./be/test/formats/parquet/test_data/variant_spark/prune_rowgroups.parquet";
        struct Case {
            std::string pattern;
            size_t expected_rows;
            std::string first_value; // the smallest value returned, empty when there is none
            std::string last_value;  // the largest value returned
            int64_t skipped_row_groups;
        };
        const std::vector<Case> cases = {
                {"s0029%", 100, "s002900", "s002999", 5},  // inside the last row group
                {"s000%", 1000, "s000000", "s000999", 4},  // two row groups overlap the range
                {"s001%", 1000, "s001000", "s001999", 3},  // three row groups overlap the range
                {"s0%", 3000, "s000000", "s002999", 0},    // every row group overlaps the range
                {"s002999", 1, "s002999", "s002999", 5},   // no wildcard: the range of the value as a prefix
                {"s0029\\%", 0, "", "", 5},                // an escaped percent sign: the prefix is "s0029%"
                {"x%", 0, "", "", 6},                      // after every value
                {"%99", 30, "s000099", "s002999", 0},      // a leading wildcard: no prefix
                {"s002999\\", 1, "s002999", "s002999", 0}, // a dangling escape is dropped by the LIKE: no range
        };
        for (const auto& c : cases) {
            SCOPED_TRACE(c.pattern);
            std::vector<std::string> actual;
            int64_t skipped = 0;
            read_like(file_path, c.pattern, /*page_index=*/false, &actual, &skipped);
            ASSERT_EQ(c.expected_rows, actual.size());
            if (!actual.empty()) {
                EXPECT_EQ(c.first_value, actual.front());
                EXPECT_EQ(c.last_value, actual.back());
            }
            EXPECT_EQ(c.skipped_row_groups, skipped);
        }
    }

    {
        ScopedShreddedVariantFile file("variant_like_trailing_newline_ut.parquet");
        // one row group of six rows in three pages of two: the values ab\n, ab\n | b, b | c, c
        write_string_variant_file(file.path(), {"ab\n", "ab\n", "b", "b", "c", "c"}, /*rows_per_page=*/2);
        struct Case {
            std::string pattern;
            size_t expected_rows;
        };
        const std::vector<Case> cases = {
                {"a\\b", 2}, // `^ab$`: matches ab\n through `$` before the trailing newline, no wildcard
                {"ab", 0},   // a plain pattern is an equality: ab\n is not ab
                {"a%", 2},   // a prefix
                {"b", 2},    // a plain value
                {"ac", 0},   // between the values
                {"d%", 0},   // after every value
        };
        for (bool page_index : {false, true}) {
            for (const auto& c : cases) {
                SCOPED_TRACE(c.pattern + (page_index ? " with the page index" : " with the statistics only"));
                std::vector<std::string> actual;
                int64_t skipped = 0;
                read_like(file.path(), c.pattern, page_index, &actual, &skipped);
                EXPECT_EQ(c.expected_rows, actual.size());
            }
        }
    }
}

// The ParquetVariant* scan counters count the rows of a VARIANT column by read path: the typed-only fast path (only the
// requested shredded leaves are read), a fast path that found a fallback value in a leaf (the batch is read again with
// the base payload), and a read of the whole variant (metadata and base payload).
TEST_F(FileReaderTest, test_read_variant_counts_rows_by_read_path) {
    struct RowCounts {
        int64_t typed_only = 0;
        int64_t fast_path_fallback = 0;
        int64_t base_payload = 0;
    };
    // Reads one file with the given top-level field paths requested (none: the whole variant) and returns the change of
    // the counters. g_hdfs_stats is shared by the tests of this file, so only the difference is meaningful.
    auto read_counts = [&](const std::string& file, const std::vector<std::string>& fields, size_t expected_rows,
                           RowCounts* counts) {
        const RowCounts before{g_hdfs_stats.parquet_variant_typed_only_rows,
                               g_hdfs_stats.parquet_variant_fast_path_fallback_rows,
                               g_hdfs_stats.parquet_variant_base_payload_rows};
        const std::string& variant_file_path = file;
        auto file_reader = _create_file_reader(variant_file_path);
        TypeDescriptor variant_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT);
        Utils::SlotDesc slot_descs[] = {{"data", variant_type}, {""}};
        auto ctx = _create_scan_context(slot_descs, variant_file_path);
        if (!fields.empty()) {
            auto root_or = ColumnAccessPath::create(TAccessPathType::ROOT, "data", 0);
            ASSERT_TRUE(root_or.ok()) << root_or.status().to_string();
            auto root = std::move(root_or).value();
            for (const auto& field : fields) {
                auto field_or = ColumnAccessPath::create(TAccessPathType::FIELD, field, 0, root->absolute_path());
                ASSERT_TRUE(field_or.ok()) << field_or.status().to_string();
                root->children().emplace_back(std::move(field_or).value());
            }
            ctx->format_scan_context.column_access_paths.emplace_back(std::move(root));
        }
        Status status = file_reader->init(&ctx->format_scan_context);
        ASSERT_TRUE(status.ok()) << status.message();
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(variant_type, true), chunk->num_columns());
        status = file_reader->get_next(&chunk);
        ASSERT_TRUE(status.ok()) << status.message();
        ASSERT_EQ(expected_rows, chunk->num_rows());
        counts->typed_only = g_hdfs_stats.parquet_variant_typed_only_rows - before.typed_only;
        counts->fast_path_fallback = g_hdfs_stats.parquet_variant_fast_path_fallback_rows - before.fast_path_fallback;
        counts->base_payload = g_hdfs_stats.parquet_variant_base_payload_rows - before.base_payload;
    };

    const std::string test_data = "./be/test/formats/parquet/test_data/";
    RowCounts counts;
    read_counts(test_data + "variant_shredding_sparse.parquet", {"id"}, 5, &counts);
    EXPECT_EQ(5, counts.typed_only);
    EXPECT_EQ(0, counts.fast_path_fallback);
    EXPECT_EQ(0, counts.base_payload);

    read_counts(test_data + "variant_shredding_sparse.parquet", {}, 5, &counts);
    EXPECT_EQ(0, counts.typed_only);
    EXPECT_EQ(0, counts.fast_path_fallback);
    EXPECT_EQ(5, counts.base_payload);

    ScopedShreddedVariantFile fallback_file("variant_shredding_field_fallback_ut.parquet");
    write_field_fallback_variant_file(fallback_file.path());
    read_counts(fallback_file.path(), {"a"}, 3, &counts);
    EXPECT_EQ(0, counts.typed_only);
    EXPECT_EQ(3, counts.fast_path_fallback);
    EXPECT_EQ(0, counts.base_payload);
}

// A global late materialization lookup reads exactly the requested rows, whether _row_id is stored in the file (in any
// order, with NULLs that inherit the position based id) or fully inherited.
TEST_F(FileReaderTest, test_lookup_row_ids_reads_only_requested_rows) {
    auto page_cache_engine = std::make_shared<LRUCacheEngine>();
    ASSERT_OK(page_cache_engine->init(MemCacheOptions{.mem_space_size = 100 * 1024 * 1024}));
    auto* data_cache = DataCache::GetInstance();
    auto old_page_cache = data_cache->page_cache_ptr();
    data_cache->set_page_cache(std::make_shared<StoragePageCache>(page_cache_engine.get()));
    DeferOp restore_page_cache([&] { data_cache->set_page_cache(old_page_cache); });

    struct Param {
        bool with_row_id;
        ::parquet::Compression::type codec;
        ::parquet::ParquetDataPageVersion page_version;
        bool use_page_cache;
    };
    constexpr auto kPlain = ::parquet::Compression::UNCOMPRESSED;
    constexpr auto kSnappy = ::parquet::Compression::SNAPPY;
    constexpr auto kV1 = ::parquet::ParquetDataPageVersion::V1;
    constexpr auto kV2 = ::parquet::ParquetDataPageVersion::V2;
    const std::vector<Param> params = {{true, kPlain, kV1, false},  {false, kPlain, kV1, false},
                                       {true, kSnappy, kV1, false}, {true, kSnappy, kV2, false},
                                       {true, kPlain, kV1, true},   {true, kSnappy, kV1, true}};
    for (size_t p = 0; p < params.size(); ++p) {
        const auto& param = params[p];
        const bool with_row_id = param.with_row_id;
        SCOPED_TRACE("param " + std::to_string(p));
        // One file name per param: it is a part of the page cache key.
        ScopedShreddedVariantFile file("lookup_row_id_ut_" + std::to_string(p) + ".parquet");
        write_lookup_file(file.path(), with_row_id, param.codec, param.page_version);
        const int64_t cache_hits_before = g_hdfs_stats.page_cache_read_counter;
        auto row_id_at = [&](int64_t pos) {
            const int64_t stored = with_row_id ? lookup_file_stored_row_id(pos) : -1;
            return stored >= 0 ? stored : kLookupFileFirstRowId + pos;
        };

        const std::vector<std::vector<int64_t>> cases = {
                {5, 6, 7, 3333, 7999, 8000, 9001, 15999}, // both row groups, NULL ids included
                {7900},                                   // one late page: plain in `wide`, dictionary in `low`
                {100, 7900},                              // the dictionary page of `wide` is needed first
                {8000, 12000, 12001},                     // nothing in the first row group
                {},                                       // nothing at all
                {7900},                                   // again: from the page cache when it is on
        };
        for (const auto& positions : cases) {
            SCOPED_TRACE(positions.size());
            std::map<int64_t, int64_t> expected; // _row_id -> position
            for (int64_t pos : positions) {
                expected.emplace(row_id_at(pos), pos);
            }
            SparseRange<int64_t> wanted;
            for (const auto& [id, _] : expected) {
                wanted.add(Range<int64_t>(id, id + 1));
            }
            // An id that no row has.
            wanted.add(Range<int64_t>(5000000, 5000001));

            const size_t file_size = std::filesystem::file_size(file.path());
            auto raw_file = _create_file(file.path());
            auto sb_stream =
                    std::make_shared<SharedBufferedInputStream>(raw_file->stream(), raw_file->filename(), file_size);
            sb_stream->set_coalesce_options({.max_dist_size = 1024, .max_buffer_size = 1024 * 1024});
            auto wrap_file = std::make_unique<RandomAccessFile>(sb_stream, raw_file->filename());
            auto file_reader = std::make_shared<FileReader>(config::vector_chunk_size, wrap_file.get(), file_size,
                                                            DataCacheOptions(), sb_stream.get());

            Utils::SlotDesc slot_descs[] = {{"low", TYPE_VARCHAR_DESC, 0}, {"wide", TYPE_VARCHAR_DESC, 1}, {""}};
            auto* ctx = _create_scan_context(slot_descs, file.path());
            ctx->format_scan_context.reserved_field_slots.push_back(
                    _pool.add(new SlotDescriptor(100, "_row_id", TYPE_BIGINT_DESC)));
            ctx->format_scan_context.first_row_id = kLookupFileFirstRowId;
            ctx->format_scan_context.lookup_row_id_ranges = &wanted;
            ctx->format_scan_context.options.use_file_pagecache = param.use_page_cache;
            const int64_t raw_rows_before = g_hdfs_stats.raw_rows_read;
            ASSERT_OK(file_reader->init(&ctx->format_scan_context));

            std::map<int64_t, int64_t> actual;
            Status status;
            while (!status.is_end_of_file()) {
                auto chunk = std::make_shared<Chunk>();
                chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), 0);
                chunk->append_column(ColumnHelper::create_column(TYPE_VARCHAR_DESC, true), 1);
                chunk->append_column(ColumnHelper::create_column(TYPE_BIGINT_DESC, true), 100);
                status = file_reader->get_next(&chunk);
                ASSERT_TRUE(status.ok() || status.is_end_of_file()) << status;
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    const int64_t id = chunk->get_column_by_slot_id(100)->get(i).get_int64();
                    ASSERT_TRUE(expected.contains(id)) << id;
                    const int64_t pos = expected.at(id);
                    EXPECT_EQ("low-" + std::to_string(pos % 7),
                              chunk->get_column_by_slot_id(0)->get(i).get_slice().to_string());
                    EXPECT_EQ(lookup_file_wide_value(pos),
                              chunk->get_column_by_slot_id(1)->get(i).get_slice().to_string());
                    ASSERT_TRUE(actual.emplace(id, pos).second) << id;
                }
            }
            EXPECT_EQ(expected, actual);
            EXPECT_EQ(static_cast<int64_t>(positions.size()), g_hdfs_stats.raw_rows_read - raw_rows_before);
        }
        EXPECT_EQ(param.use_page_cache, g_hdfs_stats.page_cache_read_counter > cache_hits_before);
    }
}

// An empty row group has no data page and its offsets start from 0. It must not become a split task, whose range would
// select the row group at the head of the file again.
TEST_F(FileReaderTest, TestSplitTasksWithEmptyRowGroup) {
    std::vector<int32_t> expected(40);
    std::iota(expected.begin(), expected.end(), 0);

    for (const std::string position : {"head", "middle", "tail"}) {
        SCOPED_TRACE(position);
        const std::string path = "./be/test/formats/parquet/test_data/empty_row_group_" + position + ".parquet";
        Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};

        auto* ctx = _create_scan_context(slot_descs, path);
        ctx->format_scan_context.options.enable_split_tasks = true;
        // one split task per row group
        ctx->format_scan_context.options.connector_max_split_size = 1;
        auto file_reader = _create_file_reader(path);
        ASSERT_OK(file_reader->init(&ctx->format_scan_context));
        const auto& split_tasks = ctx->format_scan_context.split.split_tasks;
        EXPECT_EQ(4, split_tasks.size());

        std::vector<int32_t> actual;
        for (const auto& split_task : split_tasks) {
            auto* split_ctx = _create_scan_context(slot_descs, path);
            split_ctx->format_scan_context.options.enable_split_tasks = true;
            split_ctx->format_scan_context.split_context = split_task.get();
            split_ctx->format_scan_context.scan_range_offset = split_task->start_offset;
            split_ctx->format_scan_context.scan_range_length = split_task->end_offset - split_task->start_offset;
            auto split_reader = _create_file_reader(path);
            ASSERT_OK(split_reader->init(&split_ctx->format_scan_context));
            while (true) {
                auto chunk = std::make_shared<Chunk>();
                chunk->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), 0);
                Status status = split_reader->get_next(&chunk);
                if (status.is_end_of_file()) break;
                ASSERT_OK(status);
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    actual.push_back(chunk->get_column_by_slot_id(0)->get(i).get_int32());
                }
            }
        }
        std::sort(actual.begin(), actual.end());
        EXPECT_EQ(expected, actual);
    }
}

} // namespace starrocks::parquet
