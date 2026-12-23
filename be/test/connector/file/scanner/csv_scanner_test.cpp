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

#include "connector/file/scanner/csv_scanner.h"

#include <gtest/gtest.h>

#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/datum_tuple.h"
#include "common/config_exec_fwd.h"
#include "compute_env/load/load_stream_mgr.h"
#include "compute_env/load/stream_load_pipe.h"
#include "fs/fs_memory.h"
#include "fs/fs_util.h"
#include "gen_cpp/Descriptors_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/byte_buffer.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"
#include "testutil/type_test_helper.h"

namespace starrocks {

using ::testing::TestWithParam;
using ::testing::Values;

class CSVScannerTest : public TestWithParam<bool> {
protected:
    virtual void SetUp() override { _use_v2 = GetParam(); }
    void TearDown() override {}

    std::unique_ptr<CSVScanner> create_csv_scanner(const std::vector<TypeDescriptor>& types,
                                                   const std::vector<TBrokerRangeDesc>& ranges,
                                                   TBrokerScanRangeParams* params,
                                                   const QueryExecutionServices* services = nullptr) {
        /// Init DescriptorTable
        TDescriptorTableBuilder desc_tbl_builder;
        TTupleDescriptorBuilder tuple_desc_builder;
        for (auto& t : types) {
            TSlotDescriptorBuilder slot_desc_builder;
            slot_desc_builder.type(t).length(t.len).precision(t.precision).scale(t.scale).nullable(true);
            tuple_desc_builder.add_slot(slot_desc_builder.build());
        }
        tuple_desc_builder.build(&desc_tbl_builder);

        DescriptorTbl* desc_tbl = nullptr;
        Status st = DescriptorTbl::create(&_runtime_state, &_obj_pool, desc_tbl_builder.desc_tbl(), &desc_tbl,
                                          config::vector_chunk_size);
        CHECK(st.ok()) << st.to_string();

        /// Init RuntimeState
        RuntimeState* state =
                _obj_pool.add(new RuntimeState(TUniqueId(), TQueryOptions(), TQueryGlobals(), services, nullptr));
        state->set_desc_tbl(desc_tbl);
        state->init_instance_mem_tracker();
        state->_query_options.query_type = TQueryType::LOAD;

        params->strict_mode = true;
        params->dest_tuple_id = 0;
        params->src_tuple_id = 0;
        for (int i = 0; i < types.size(); i++) {
            params->expr_of_dest_slot[i] = TExpr();
            params->expr_of_dest_slot[i].nodes.emplace_back(TExprNode());
            params->expr_of_dest_slot[i].nodes[0].__set_type(types[i].to_thrift());
            params->expr_of_dest_slot[i].nodes[0].__set_node_type(TExprNodeType::SLOT_REF);
            params->expr_of_dest_slot[i].nodes[0].__set_is_nullable(true);
            params->expr_of_dest_slot[i].nodes[0].__set_slot_ref(TSlotRef());
            params->expr_of_dest_slot[i].nodes[0].slot_ref.__set_slot_id(i);
            params->expr_of_dest_slot[i].nodes[0].__set_type(types[i].to_thrift());
        }

        for (int i = 0; i < types.size(); i++) {
            params->src_slot_ids.emplace_back(i);
        }

        RuntimeProfile* profile = _obj_pool.add(new RuntimeProfile("test_prof", true));

        ScannerCounter* counter = _obj_pool.add(new ScannerCounter());

        TBrokerScanRange* broker_scan_range = _obj_pool.add(new TBrokerScanRange());
        broker_scan_range->params = *params;
        broker_scan_range->ranges = ranges;
        auto scanner = std::make_unique<CSVScanner>(state, profile, *broker_scan_range, counter);
        EXPECT_EQ("csv", scanner->file_format());
        // scan_type is not set in TBrokerScanRangeParams, default to LOAD
        EXPECT_EQ("load", scanner->scan_type());
        return scanner;
    }

    std::unique_ptr<CSVScanner> create_csv_scanner(const std::vector<TypeDescriptor>& types,
                                                   const std::vector<TBrokerRangeDesc>& ranges,
                                                   const std::string& multi_row_delimiter = "\n",
                                                   const std::string& multi_column_separator = "|",
                                                   const int64_t skip_header = 0, const bool trim_space = false,
                                                   const char enclose = 0, const char escape = 0,
                                                   const QueryExecutionServices* services = nullptr) {
        /// TBrokerScanRangeParams
        TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
        params->__set_multi_row_delimiter(multi_row_delimiter);
        params->__set_multi_column_separator(multi_column_separator);
        params->__set_skip_header(skip_header);
        params->__set_trim_space(trim_space);
        params->__set_enclose(enclose);
        params->__set_escape(escape);

        return create_csv_scanner(types, ranges, params, services);
    }

    bool _use_v2;

    // For scanners that read a stream load pipe (FILE_STREAM).
    LoadStreamMgr _load_stream_mgr;
    RuntimeServices _runtime_services;
    QueryExecutionServices _query_execution_services;

private:
    RuntimeState _runtime_state;
    ObjectPool _obj_pool;
};

class CSVScannerTrimSpaceTest : public CSVScannerTest {};

TEST_P(CSVScannerTest, test_scalar_types) {
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    types.emplace_back(TYPE_DOUBLE);
    types.emplace_back(TYPE_VARCHAR);
    types.emplace_back(TYPE_DATE);
    types.emplace_back(TYPE_VARCHAR);

    types[2].len = 10;
    types[4].len = 6;

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range_one;
    range_one.__set_path("./be/test/exec/test_data/csv_scanner/csv_file1");
    range_one.__set_start_offset(0);
    range_one.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range_one);

    TBrokerRangeDesc range_second;
    range_second.__set_path("./be/test/exec/test_data/csv_scanner/csv_file2");
    range_second.__set_start_offset(0);
    range_second.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range_second);

    auto scanner = create_csv_scanner(types, ranges);
    EXPECT_NE(scanner, nullptr);

    auto st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    auto res = scanner->get_next();
    ASSERT_TRUE(res.ok()) << res.status().to_string();
    auto chunk = res.value();

    auto chunk2 = scanner->get_next().value();

    chunk->append(*chunk2);

    EXPECT_EQ(5, chunk->num_columns());
    EXPECT_EQ(4, chunk->num_rows());

    // int column
    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(-1, chunk->get(1)[0].get_int32());
    EXPECT_EQ(10, chunk->get(2)[0].get_int32());
    EXPECT_EQ(10, chunk->get(3)[0].get_int32());

    // double column
    EXPECT_FLOAT_EQ(1.1, chunk->get(0)[1].get_double());
    EXPECT_FLOAT_EQ(-0.1, chunk->get(1)[1].get_double());
    EXPECT_TRUE(chunk->get(2)[1].is_null());
    EXPECT_FLOAT_EQ(10.1, chunk->get(3)[1].get_double());

    // string column
    EXPECT_EQ("apple", chunk->get(0)[2].get_slice());
    EXPECT_EQ("banana", chunk->get(1)[2].get_slice());
    EXPECT_EQ("grapefruit", chunk->get(2)[2].get_slice());
    EXPECT_EQ("orange", chunk->get(3)[2].get_slice());

    // date column
    EXPECT_EQ("2020-01-01", chunk->get(0)[3].get_date().to_string());
    EXPECT_EQ("1998-09-01", chunk->get(1)[3].get_date().to_string());
    EXPECT_EQ("2021-02-19", chunk->get(2)[3].get_date().to_string());
    EXPECT_EQ("2021-01-01", chunk->get(3)[3].get_date().to_string());

    // string column with size limit.
    // len(apple) == 5 < 6
    EXPECT_EQ(false, chunk->get(0)[4].is_null());
    EXPECT_EQ("apple", chunk->get(0)[4].get_slice());
    // len(banana) == 6
    EXPECT_EQ(false, chunk->get(1)[4].is_null());
    EXPECT_EQ("banana", chunk->get(1)[4].get_slice());
    // len(grapefruit) == 10 > 6
    EXPECT_EQ(true, chunk->get(2)[4].is_null());
    // len(oranges) == 7 > 6
    EXPECT_EQ(true, chunk->get(3)[4].is_null());

    ASSERT_GT(scanner->TEST_scanner_counter()->file_read_count, 0);
    ASSERT_GT(scanner->TEST_scanner_counter()->file_read_ns, 0);
    ASSERT_EQ(ranges.size(), scanner->TEST_scanner_counter()->num_files_read);
}

TEST_P(CSVScannerTest, test_adaptive_nullable_column1) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(3);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file20");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, true, '\'', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(4, chunk->num_rows());

    EXPECT_EQ(true, chunk->get(0)[0].is_null());
    EXPECT_EQ(2, chunk->get(1)[0].get_int32());
    EXPECT_EQ(true, chunk->get(2)[0].is_null());
    EXPECT_EQ(4, chunk->get(3)[0].get_int32());

    EXPECT_EQ(true, chunk->get(0)[1].is_null());
    EXPECT_EQ(true, chunk->get(1)[1].is_null());
    EXPECT_EQ(true, chunk->get(2)[1].is_null());
    EXPECT_EQ("Julia", chunk->get(3)[1].get_slice());

    EXPECT_EQ(true, chunk->get(0)[2].is_null());
    EXPECT_EQ(true, chunk->get(1)[2].is_null());
    EXPECT_EQ(25, chunk->get(2)[2].get_int32());
    EXPECT_EQ(25, chunk->get(3)[2].get_int32());
}

TEST_P(CSVScannerTest, test_adaptive_nullable_column2) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(3);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file21");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, true, '\'', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(4, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(2, chunk->get(1)[0].get_int32());
    EXPECT_EQ(3, chunk->get(2)[0].get_int32());
    EXPECT_EQ(true, chunk->get(3)[0].is_null());

    EXPECT_EQ("Julia", chunk->get(0)[1].get_slice());
    EXPECT_EQ("Andy", chunk->get(1)[1].get_slice());
    EXPECT_EQ("Joke", chunk->get(2)[1].get_slice());
    EXPECT_EQ(true, chunk->get(3)[1].is_null());

    EXPECT_EQ(20, chunk->get(0)[2].get_int32());
    EXPECT_EQ(21, chunk->get(1)[2].get_int32());
    EXPECT_EQ(22, chunk->get(2)[2].get_int32());
    EXPECT_EQ(25, chunk->get(3)[2].get_int32());
}

TEST_P(CSVScannerTest, test_adaptive_nullable_column3) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(3);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file20");
    ranges.push_back(range);

    TBrokerRangeDesc range2;
    range2.__set_num_of_columns_from_file(3);
    range2.__set_path("./be/test/exec/test_data/csv_scanner/csv_file21");
    ranges.push_back(range2);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, true, '\'', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(4, chunk->num_rows());

    EXPECT_EQ(true, chunk->get(0)[0].is_null());
    EXPECT_EQ(2, chunk->get(1)[0].get_int32());
    EXPECT_EQ(true, chunk->get(2)[0].is_null());
    EXPECT_EQ(4, chunk->get(3)[0].get_int32());

    EXPECT_EQ(true, chunk->get(0)[1].is_null());
    EXPECT_EQ(true, chunk->get(1)[1].is_null());
    EXPECT_EQ(true, chunk->get(2)[1].is_null());
    EXPECT_EQ("Julia", chunk->get(3)[1].get_slice());

    EXPECT_EQ(true, chunk->get(0)[2].is_null());
    EXPECT_EQ(true, chunk->get(1)[2].is_null());
    EXPECT_EQ(25, chunk->get(2)[2].get_int32());
    EXPECT_EQ(25, chunk->get(3)[2].get_int32());

    chunk = scanner->get_next().value();
    EXPECT_EQ(4, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(2, chunk->get(1)[0].get_int32());
    EXPECT_EQ(3, chunk->get(2)[0].get_int32());
    EXPECT_EQ(true, chunk->get(3)[0].is_null());

    EXPECT_EQ("Julia", chunk->get(0)[1].get_slice());
    EXPECT_EQ("Andy", chunk->get(1)[1].get_slice());
    EXPECT_EQ("Joke", chunk->get(2)[1].get_slice());
    EXPECT_EQ(true, chunk->get(3)[1].is_null());

    EXPECT_EQ(20, chunk->get(0)[2].get_int32());
    EXPECT_EQ(21, chunk->get(1)[2].get_int32());
    EXPECT_EQ(22, chunk->get(2)[2].get_int32());
    EXPECT_EQ(25, chunk->get(3)[2].get_int32());
}

TEST_P(CSVScannerTest, test_multi_seprator) {
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    types.emplace_back(TYPE_DOUBLE);
    types.emplace_back(TYPE_VARCHAR);
    types.emplace_back(TYPE_DATE);
    types.emplace_back(TYPE_VARCHAR);

    types[2].len = 10;
    types[4].len = 6;

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range_one;
    range_one.__set_path("./be/test/exec/test_data/csv_scanner/csv_file14");
    range_one.__set_start_offset(0);
    range_one.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range_one);

    auto scanner = create_csv_scanner(types, ranges, "<br>", "^^");
    EXPECT_NE(scanner, nullptr);

    auto st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    auto res = scanner->get_next();
    ASSERT_TRUE(res.ok()) << res.status().to_string();
    auto chunk = res.value();

    EXPECT_EQ(5, chunk->num_columns());
    EXPECT_EQ(2, chunk->num_rows());

    // int column
    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(-1, chunk->get(1)[0].get_int32());

    // double column
    EXPECT_FLOAT_EQ(1.1, chunk->get(0)[1].get_double());
    EXPECT_FLOAT_EQ(-0.1, chunk->get(1)[1].get_double());

    // string column
    EXPECT_EQ("ap", chunk->get(0)[2].get_slice());
    EXPECT_EQ("br", chunk->get(1)[2].get_slice());

    // date column
    EXPECT_EQ("2020-01-01", chunk->get(0)[3].get_date().to_string());
    EXPECT_EQ("1998-09-01", chunk->get(1)[3].get_date().to_string());
}

TEST_P(CSVScannerTest, test_array_of_int) {
    TypeDescriptor t;
    t.type = TYPE_ARRAY;
    t.children.emplace_back(TYPE_INT);

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file3");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(1);
    ranges.push_back(range);

    auto scanner = create_csv_scanner({t}, ranges);
    EXPECT_NE(scanner, nullptr);

    auto st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    auto chunk = scanner->get_next().value();
    EXPECT_EQ(1, chunk->num_columns());
    EXPECT_EQ(5, chunk->num_rows());

    // 1st row
    EXPECT_EQ(0, chunk->get(0)[0].get_array().size());

    // 2nd row
    EXPECT_EQ(1, chunk->get(1)[0].get_array().size());
    EXPECT_TRUE(chunk->get(1)[0].get_array()[0].is_null());

    // 3rd row
    EXPECT_TRUE(chunk->get(2)[0].is_null());

    // 4th row
    EXPECT_EQ(2, chunk->get(3)[0].get_array().size());
    EXPECT_EQ(1, chunk->get(3)[0].get_array()[0].get_int32());
    EXPECT_EQ(2, chunk->get(3)[0].get_array()[1].get_int32());

    // 5th row
    EXPECT_EQ(2, chunk->get(4)[0].get_array().size());
    EXPECT_EQ(1, chunk->get(4)[0].get_array()[0].get_int32());
    EXPECT_TRUE(chunk->get(4)[0].get_array()[1].is_null());
}

TEST_P(CSVScannerTest, test_array_of_string) {
    std::vector<TypeDescriptor> types;
    // ARRAY<VARCHAR(10)>
    TypeDescriptor t;
    t.type = TYPE_ARRAY;
    t.children.emplace_back(TYPE_VARCHAR);
    t.children.back().len = 10;

    types.emplace_back(t);

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file4");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges);
    EXPECT_NE(scanner, nullptr);

    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();
    scanner->use_v2(_use_v2);
    auto res = scanner->get_next();
    ASSERT_TRUE(res.ok()) << res.status().to_string();
    auto chunk = res.value();
    EXPECT_EQ(1, chunk->num_columns());
    EXPECT_EQ(6, chunk->num_rows());

    // []
    EXPECT_EQ(0, chunk->get(0)[0].get_array().size());

    // [null]
    EXPECT_EQ(1, chunk->get(1)[0].get_array().size());
    EXPECT_TRUE(chunk->get(1)[0].get_array()[0].is_null());

    // \N
    EXPECT_TRUE(chunk->get(2)[0].is_null());

    // ["apple",null,"pear"]
    EXPECT_EQ(3, chunk->get(3)[0].get_array().size());
    EXPECT_EQ("apple", chunk->get(3)[0].get_array()[0].get_slice());
    EXPECT_TRUE(chunk->get(3)[0].get_array()[1].is_null());
    EXPECT_EQ("pear", chunk->get(3)[0].get_array()[2].get_slice());

    // ["str with left bracket([)","str with dot(,)"]
    EXPECT_EQ(2, chunk->get(4)[0].get_array().size());
    EXPECT_EQ("str with left bracket([)", chunk->get(4)[0].get_array()[0].get_slice());
    EXPECT_EQ("str with dot(,)", chunk->get(4)[0].get_array()[1].get_slice());

    // ["I""m hungry!",""]
    EXPECT_EQ(2, chunk->get(5)[0].get_array().size());
    EXPECT_EQ("I\"m hungry!", chunk->get(5)[0].get_array()[0].get_slice());
    EXPECT_EQ("", chunk->get(5)[0].get_array()[1].get_slice());
}

TEST_P(CSVScannerTest, test_array_of_date) {
    TypeDescriptor t;
    t.type = TYPE_ARRAY;
    t.children.emplace_back(TYPE_DATE);

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file5");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(1);
    ranges.push_back(range);

    auto scanner = create_csv_scanner({t}, ranges);
    EXPECT_NE(scanner, nullptr);

    Status st;

    st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();
    scanner->use_v2(_use_v2);
    auto res = scanner->get_next();
    ASSERT_TRUE(res.ok()) << res.status().to_string();
    auto chunk = res.value();
    EXPECT_EQ(1, chunk->num_columns());
    EXPECT_EQ(5, chunk->num_rows());

    // []
    EXPECT_EQ(0, chunk->get(0)[0].get_array().size());

    // [null]
    EXPECT_EQ(1, chunk->get(1)[0].get_array().size());
    EXPECT_TRUE(chunk->get(1)[0].get_array()[0].is_null());

    // \N
    EXPECT_TRUE(chunk->get(2)[0].is_null());

    // ["2020-01-01","2021-01-01"]
    EXPECT_EQ(2, chunk->get(3)[0].get_array().size());
    EXPECT_EQ("2020-01-01", chunk->get(3)[0].get_array()[0].get_date().to_string());
    EXPECT_EQ("2021-01-01", chunk->get(3)[0].get_array()[1].get_date().to_string());

    // ["2022-01-01",null]
    EXPECT_EQ(2, chunk->get(4)[0].get_array().size());
    EXPECT_EQ("2022-01-01", chunk->get(4)[0].get_array()[0].get_date().to_string());
    EXPECT_TRUE(chunk->get(4)[0].get_array()[1].is_null());
}

TEST_P(CSVScannerTest, test_nested_array_of_int) {
    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file6");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(1);
    ranges.push_back(range);

    auto scanner = create_csv_scanner({TYPE_ARRAY_ARRAY_INT_DESC}, ranges);
    EXPECT_NE(scanner, nullptr);

    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();
    scanner->use_v2(_use_v2);
    ChunkPtr chunk = scanner->get_next().value();

    EXPECT_EQ(8, chunk->num_rows());

    // []
    EXPECT_EQ(0, chunk->get(0)[0].get_array().size());

    // [[]]
    EXPECT_EQ(1, chunk->get(1)[0].get_array().size());
    EXPECT_EQ(0, chunk->get(1)[0].get_array()[0].get_array().size());

    // \N
    EXPECT_TRUE(chunk->get(2)[0].is_null());

    // [[1,2,3]]
    EXPECT_EQ(1, chunk->get(3)[0].get_array().size());
    //  -> [1,2,3]
    EXPECT_EQ(3, chunk->get(3)[0].get_array()[0].get_array().size());
    EXPECT_EQ(1, chunk->get(3)[0].get_array()[0].get_array()[0].get_int32());
    EXPECT_EQ(2, chunk->get(3)[0].get_array()[0].get_array()[1].get_int32());
    EXPECT_EQ(3, chunk->get(3)[0].get_array()[0].get_array()[2].get_int32());

    // [[1],[2],[3]]
    EXPECT_EQ(3, chunk->get(4)[0].get_array().size());
    //  -> [1]
    EXPECT_EQ(1, chunk->get(4)[0].get_array()[0].get_array().size());
    EXPECT_EQ(1, chunk->get(4)[0].get_array()[0].get_array()[0].get_int32());
    //  -> [2]
    EXPECT_EQ(1, chunk->get(4)[0].get_array()[1].get_array().size());
    EXPECT_EQ(2, chunk->get(4)[0].get_array()[1].get_array()[0].get_int32());
    //  -> [3]
    EXPECT_EQ(1, chunk->get(4)[0].get_array()[2].get_array().size());
    EXPECT_EQ(3, chunk->get(4)[0].get_array()[2].get_array()[0].get_int32());

    // [[1,2],[3]]
    EXPECT_EQ(2, chunk->get(5)[0].get_array().size());
    //  -> [1,2]
    EXPECT_EQ(2, chunk->get(5)[0].get_array()[0].get_array().size());
    EXPECT_EQ(1, chunk->get(5)[0].get_array()[0].get_array()[0].get_int32());
    EXPECT_EQ(2, chunk->get(5)[0].get_array()[0].get_array()[1].get_int32());
    //  -> [3]
    EXPECT_EQ(1, chunk->get(5)[0].get_array()[1].get_array().size());
    EXPECT_EQ(3, chunk->get(5)[0].get_array()[1].get_array()[0].get_int32());

    // [null]
    EXPECT_EQ(1, chunk->get(6)[0].get_array().size());
    EXPECT_TRUE(chunk->get(6)[0].get_array()[0].is_null());

    // [[null]]
    EXPECT_EQ(1, chunk->get(7)[0].get_array().size());
    EXPECT_EQ(1, chunk->get(7)[0].get_array()[0].get_array().size());
    EXPECT_TRUE(chunk->get(7)[0].get_array()[0].get_array()[0].is_null());
}

TEST_P(CSVScannerTest, test_invalid_field_as_null) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file7");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range);

    auto scanner = create_csv_scanner({types}, ranges);
    EXPECT_NE(scanner, nullptr);

    Status st;

    st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(3, chunk->num_rows());

    EXPECT_TRUE(chunk->get(0)[0].is_null());
    EXPECT_TRUE(chunk->get(1)[0].is_null());
    EXPECT_TRUE(chunk->get(2)[0].is_null());
}

TEST_P(CSVScannerTest, test_invalid_field_of_array_as_null) {
    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_ARRAY)};
    types[0].children.emplace_back(TYPE_INT);

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file8");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges);
    EXPECT_NE(scanner, nullptr);

    Status st;

    st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(3, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].is_null());
    EXPECT_EQ(1, chunk->get(1)[0].is_null());
    EXPECT_EQ(1, chunk->get(2)[0].is_null());
}

TEST_P(CSVScannerTest, test_start_offset) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(2);
    range.__set_start_offset(4);
    range.__set_size(10);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file9");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges);
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(2, chunk->num_rows());

    EXPECT_EQ(5, chunk->get(0)[0].get_int32());
    EXPECT_EQ(7, chunk->get(1)[0].get_int32());

    EXPECT_EQ(6, chunk->get(0)[1].get_int32());
    EXPECT_EQ(8, chunk->get(1)[1].get_int32());
    // the start_offset is not 0, so the num_files_read is not increased.
    EXPECT_EQ(0, scanner->TEST_scanner_counter()->num_files_read);
}

TEST_P(CSVScannerTest, test_split_multi_scan_ranges) {
    // ----- csv_file9 -----
    // 1|2\n
    // 3|4\n
    // 5|6\n
    // 7|8\n
    // 9|0\n

    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_INT_DESC};

    {
        // split at row delimiter
        // 1|2\n
        //     |<- split point is '\n'
        // 3|4\n
        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(2);
        range.__set_start_offset(0);
        range.__set_size(4);
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file9");
        ranges.push_back(range);

        auto scanner = create_csv_scanner(types, ranges);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        scanner->use_v2(_use_v2);

        ChunkPtr chunk = scanner->get_next().value();
        ASSERT_TRUE(st.ok()) << st.to_string();

        EXPECT_EQ(2, chunk->num_rows());
        EXPECT_EQ("[1, 2]", chunk->debug_row(0));
        EXPECT_EQ("[3, 4]", chunk->debug_row(1));
    }

    {
        // split before row delimiter
        // 3|4\n
        // 5|6\n
        //   |<- split point is '6'
        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(2);
        range.__set_start_offset(4);
        range.__set_size(7);
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file9");
        ranges.push_back(range);

        auto scanner = create_csv_scanner(types, ranges);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        scanner->use_v2(_use_v2);

        ChunkPtr chunk = scanner->get_next().value();
        ASSERT_TRUE(st.ok()) << st.to_string();

        EXPECT_EQ(1, chunk->num_rows());
        EXPECT_EQ("[5, 6]", chunk->debug_row(0));
    }

    {
        // split after row delimiter
        // 7|8\n
        // 9|0\n
        // |<- split point is '9'
        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(2);
        range.__set_start_offset(11);
        range.__set_size(6);
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file9");
        ranges.push_back(range);

        auto scanner = create_csv_scanner(types, ranges);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        scanner->use_v2(_use_v2);

        ChunkPtr chunk = scanner->get_next().value();
        ASSERT_TRUE(st.ok()) << st.to_string();

        EXPECT_EQ(2, chunk->num_rows());
        EXPECT_EQ("[7, 8]", chunk->debug_row(0));
        EXPECT_EQ("[9, 0]", chunk->debug_row(1));
    }

    {
        // left
        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(2);
        range.__set_start_offset(17);
        range.__set_size(3);
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file9");
        ranges.push_back(range);

        auto scanner = create_csv_scanner(types, ranges);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        scanner->use_v2(_use_v2);

        auto st2 = scanner->get_next();
        ASSERT_TRUE(st2.status().is_end_of_file());
    }
}

TEST_P(CSVScannerTest, test_skip_header) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(2);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file15");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", "|", 4);
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(5, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(3, chunk->get(1)[0].get_int32());
    EXPECT_EQ(5, chunk->get(2)[0].get_int32());
    EXPECT_EQ(7, chunk->get(3)[0].get_int32());
    EXPECT_EQ(9, chunk->get(4)[0].get_int32());

    EXPECT_EQ(2, chunk->get(0)[1].get_int32());
    EXPECT_EQ(4, chunk->get(1)[1].get_int32());
    EXPECT_EQ(6, chunk->get(2)[1].get_int32());
    EXPECT_EQ(8, chunk->get(3)[1].get_int32());
    EXPECT_EQ(0, chunk->get(4)[1].get_int32());
}

TEST_P(CSVScannerTest, test_skip_header_start_offset_not_0) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    // the first line is not included
    range.__set_start_offset(1);
    range.__set_num_of_columns_from_file(2);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file15");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", "|", 4);
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(8, chunk->num_rows());

    EXPECT_EQ(33, chunk->get(0)[0].get_int32());
    EXPECT_EQ(55, chunk->get(1)[0].get_int32());
    EXPECT_EQ(77, chunk->get(2)[0].get_int32());
    EXPECT_EQ(1, chunk->get(3)[0].get_int32());
    EXPECT_EQ(3, chunk->get(4)[0].get_int32());
    EXPECT_EQ(5, chunk->get(5)[0].get_int32());
    EXPECT_EQ(7, chunk->get(6)[0].get_int32());
    EXPECT_EQ(9, chunk->get(7)[0].get_int32());

    EXPECT_EQ(44, chunk->get(0)[1].get_int32());
    EXPECT_EQ(66, chunk->get(1)[1].get_int32());
    EXPECT_EQ(88, chunk->get(2)[1].get_int32());
    EXPECT_EQ(2, chunk->get(3)[1].get_int32());
    EXPECT_EQ(4, chunk->get(4)[1].get_int32());
    EXPECT_EQ(6, chunk->get(5)[1].get_int32());
    EXPECT_EQ(8, chunk->get(6)[1].get_int32());
    EXPECT_EQ(0, chunk->get(7)[1].get_int32());
}

TEST_P(CSVScannerTrimSpaceTest, test_trim_space) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(2);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file16");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", "|", 0, true, '"');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(2, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(3, chunk->get(1)[0].get_int32());

    EXPECT_EQ("aa  ", chunk->get(0)[1].get_slice());
    EXPECT_EQ(" bb", chunk->get(1)[1].get_slice());
}

TEST_P(CSVScannerTrimSpaceTest, test_trim_space_with_ENCLOSE) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(3);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file19");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, true, '\'', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(4, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(2, chunk->get(1)[0].get_int32());
    EXPECT_EQ(3, chunk->get(2)[0].get_int32());
    EXPECT_EQ(4, chunk->get(3)[0].get_int32());

    EXPECT_EQ("  Lily,  asdf\n\n\nsafsdfaasfsdfa23'1111111  ", chunk->get(0)[1].get_slice());
    EXPECT_EQ(" Ro 'se", chunk->get(1)[1].get_slice());
    EXPECT_EQ("Al  i   ce", chunk->get(2)[1].get_slice());
    EXPECT_EQ("Julia", chunk->get(3)[1].get_slice());

    EXPECT_EQ(24, chunk->get(0)[2].get_int32());
    EXPECT_EQ(23, chunk->get(1)[2].get_int32());
    EXPECT_EQ(24, chunk->get(2)[2].get_int32());
    EXPECT_EQ(25, chunk->get(3)[2].get_int32());
}

TEST_P(CSVScannerTest, test_ENCLOSE) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(3);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file17");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", "|", 0, true, '"', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(7, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(3, chunk->get(1)[0].get_int32());
    EXPECT_EQ(5, chunk->get(2)[0].get_int32());
    EXPECT_EQ(7, chunk->get(3)[0].get_int32());
    EXPECT_EQ(9, chunk->get(4)[0].get_int32());
    EXPECT_EQ(11, chunk->get(5)[0].get_int32());
    EXPECT_EQ(13, chunk->get(6)[0].get_int32());

    EXPECT_EQ("aa", chunk->get(0)[1].get_slice());
    EXPECT_EQ("bb|BB", chunk->get(1)[1].get_slice());
    EXPECT_EQ("cc\nadf,1,3455", chunk->get(2)[1].get_slice());
    EXPECT_EQ("dd", chunk->get(3)[1].get_slice());
    EXPECT_EQ("\"ee\"", chunk->get(4)[1].get_slice());
    EXPECT_EQ("", chunk->get(5)[1].get_slice());
    EXPECT_EQ("\"cd\"", chunk->get(6)[1].get_slice());

    EXPECT_EQ("abc", chunk->get(0)[2].get_slice());
    EXPECT_EQ("", chunk->get(1)[2].get_slice());
    EXPECT_EQ("e", chunk->get(2)[2].get_slice());
    EXPECT_EQ("abc|ef\ngh", chunk->get(3)[2].get_slice());
    EXPECT_EQ("", chunk->get(4)[2].get_slice());
    EXPECT_EQ("ab", chunk->get(5)[2].get_slice());
    EXPECT_EQ("ab\"c", chunk->get(6)[2].get_slice());
}

TEST_P(CSVScannerTest, test_ESCAPE) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(3);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file18");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", "|", 0, true, '"', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(5, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(3, chunk->get(1)[0].get_int32());
    EXPECT_EQ(5, chunk->get(2)[0].get_int32());
    EXPECT_EQ(7, chunk->get(3)[0].get_int32());
    EXPECT_EQ(9, chunk->get(4)[0].get_int32());

    EXPECT_EQ("\"aa\"", chunk->get(0)[1].get_slice());
    EXPECT_EQ("bb|BB", chunk->get(1)[1].get_slice());
    EXPECT_EQ("cc\nadf,1,3455", chunk->get(2)[1].get_slice());
    EXPECT_EQ("dd", chunk->get(3)[1].get_slice());
    EXPECT_EQ("\\ee", chunk->get(4)[1].get_slice());

    EXPECT_EQ("abc\"", chunk->get(0)[2].get_slice());
    EXPECT_EQ("", chunk->get(1)[2].get_slice());
    EXPECT_EQ("\"e", chunk->get(2)[2].get_slice());
    EXPECT_EQ("abc|ef\ngh", chunk->get(3)[2].get_slice());
    EXPECT_EQ("", chunk->get(4)[2].get_slice());
}

TEST_P(CSVScannerTest, TEST_Pile_not_ended_with_record_delimiter) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(types.size());
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file10");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges);
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(5, chunk->num_rows());

    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(3, chunk->get(1)[0].get_int32());
    EXPECT_EQ(5, chunk->get(2)[0].get_int32());
    EXPECT_EQ(7, chunk->get(3)[0].get_int32());
    EXPECT_EQ(9, chunk->get(4)[0].get_int32());

    EXPECT_EQ(2, chunk->get(0)[1].get_int32());
    EXPECT_EQ(4, chunk->get(1)[1].get_int32());
    EXPECT_EQ(6, chunk->get(2)[1].get_int32());
    EXPECT_EQ(8, chunk->get(3)[1].get_int32());
    EXPECT_EQ(0, chunk->get(4)[1].get_int32());
}

TEST_P(CSVScannerTest, test_large_record_size) {
    constexpr size_t record_length = 65533 * 5;
    constexpr size_t field_length = 65533;
    constexpr size_t field_count = (record_length + field_length - 1) / field_length;

    TypeDescriptor large_varchar_type;
    large_varchar_type.type = TYPE_VARCHAR;
    large_varchar_type.len = field_length;

    std::vector<TypeDescriptor> types(field_count, large_varchar_type);

    constexpr int kNumRecords = 5;

    // Construct kNumRecords records, each record contains |field_count| fields and each field
    // starts with 'x' and ends with two digit suffix.
    std::stringstream ss;
    std::string csv_field(field_length, 'x');
    for (int i = 0; i < kNumRecords; i++) {
        csv_field[csv_field.size() - 2] = '0' + (i % 10);
        for (int j = 0; j < field_count; j++) {
            csv_field[csv_field.size() - 1] = '0' + (j % 10);
            ss << csv_field << (j == field_count - 1 ? '\n' : '|');
        }
    }
    std::string csv_content = ss.str();
    ss.clear();

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file11");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges);
    EXPECT_NE(scanner, nullptr);

    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(kNumRecords, chunk->num_rows());
    EXPECT_EQ(field_count, chunk->num_columns());
    for (int col = 0; col < chunk->num_columns(); col++) {
        const auto& column = chunk->get_column_by_index(col);
        for (int row = 0; row < chunk->num_rows(); row++) {
            auto datum = column->get(row);
            auto s = datum.get_slice();
            ASSERT_EQ(field_length, s.size);
            ASSERT_EQ(row % 10, s[s.size - 2] - '0');
            ASSERT_EQ(col % 10, s[s.size - 1] - '0');
        }
    }
}

TEST_P(CSVScannerTest, test_record_length_exceed_limit) {
    constexpr size_t record_length = TypeDescriptor::MAX_VARCHAR_LENGTH;
    constexpr size_t field_length = TypeDescriptor::MAX_VARCHAR_LENGTH;
    constexpr size_t field_count = (record_length + field_length - 1) / field_length;

    TypeDescriptor large_varchar_type;
    large_varchar_type.type = TYPE_VARCHAR;
    large_varchar_type.len = field_length;

    std::vector<TypeDescriptor> types(field_count, large_varchar_type);

    // Construct 1 record with |field_count| fixed-length fields and the
    // total record length is greater than |TypeDescriptor::MAX_VARCHAR_LENGTH|.
    std::stringstream ss;
    std::string csv_field(field_length, 'x');
    for (int i = 0; i < field_count; i++) {
        ss << csv_field << (i == field_count - 1 ? '\n' : '|');
    }
    std::string csv_content = ss.str();
    ss.clear();

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file12");
    range.__set_start_offset(0);
    range.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges);
    EXPECT_NE(scanner, nullptr);

    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    auto res = scanner->get_next();
    EXPECT_TRUE(!res.ok());
}

TEST_P(CSVScannerTest, test_empty) {
    auto run_test = [this](LogicalType lt) {
        std::vector<TypeDescriptor> types{TypeDescriptor(lt)};
        if (lt == TYPE_VARCHAR || lt == TYPE_CHAR) {
            types[0].len = 10;
        }
        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_start_offset(0);
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file13");
        range.__set_num_of_columns_from_file(types.size());
        ranges.push_back(range);

        auto scanner = create_csv_scanner(types, ranges);
        ASSERT_TRUE(scanner->open().ok());
        scanner->use_v2(_use_v2);
        auto res = scanner->get_next();
        ASSERT_TRUE(res.status().is_end_of_file());
    };
    run_test(TYPE_VARCHAR);
    run_test(TYPE_CHAR);
    run_test(TYPE_INT);
    run_test(TYPE_DATE);
    run_test(TYPE_DATETIME);
}

// 21431,"Rowdy" Roddy Piper, Superstar,,,,1,-999
TEST_P(CSVScannerTest, test_enclose_fanatics) {
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC, TYPE_INT_DESC,
                                      TYPE_INT_DESC, TYPE_INT_DESC,     TYPE_INT_DESC,     TYPE_INT_DESC};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(types.size());
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file22");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, true, '"', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(1, chunk->num_rows());
    EXPECT_EQ(8, chunk->num_columns());
    EXPECT_EQ(21431, chunk->get(0)[0].get_int32());
    EXPECT_EQ("\"Rowdy\" Roddy Piper", chunk->get(0)[1].get_slice());
    EXPECT_EQ("Superstar", chunk->get(0)[2].get_slice());
    EXPECT_TRUE(chunk->get(0)[3].is_null());
    EXPECT_TRUE(chunk->get(0)[4].is_null());
    EXPECT_TRUE(chunk->get(0)[5].is_null());
    EXPECT_EQ(1, chunk->get(0)[6].get_int32());
    EXPECT_EQ(-999, chunk->get(0)[7].get_int32());
}

TEST_P(CSVScannerTest, test_escaped_ordinary_character_inside_enclosed_field) {
    // Issue #43613. An escape before an ordinary character used to drop the parser out of the
    // enclosed field, after which the field's own separators and newlines were read as structure
    // and the row was cut into the wrong columns. Only escapes before an enclose, an escape or a
    // delimiter kept the field open.
    std::vector<TypeDescriptor> types{TYPE_INT_DESC, TypeDescriptor(TYPE_VARCHAR), TypeDescriptor(TYPE_VARCHAR)};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(types.size());
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file24");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', '\\');
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(1, chunk->num_rows());
    EXPECT_EQ(3, chunk->num_columns());
    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ("reported \"NO\" symptoms,.brabdominal cramping", chunk->get(0)[1].get_slice());
    EXPECT_EQ("ok", chunk->get(0)[2].get_slice());
}

TEST_P(CSVScannerTest, test_lone_enclose_outside_a_field_does_not_consume_the_next_character) {
    // A lone enclose character in an unenclosed field used to escape whatever came after it, so the
    // separator behind it was swallowed and two columns arrived as one. A row delimiter there ran
    // two records together the same way. A doubled one still stands for a literal enclose.
    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_VARCHAR), TypeDescriptor(TYPE_VARCHAR)};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(types.size());
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file25");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', 0);
    Status st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ChunkPtr chunk = scanner->get_next().value();
    EXPECT_EQ(2, chunk->num_rows());
    EXPECT_EQ(2, chunk->num_columns());
    EXPECT_EQ("a", chunk->get(0)[0].get_slice());
    EXPECT_EQ("b", chunk->get(0)[1].get_slice());
    EXPECT_EQ("c", chunk->get(1)[0].get_slice());
    EXPECT_EQ("d\"e", chunk->get(1)[1].get_slice());
}

TEST_P(CSVScannerTest, test_get_split_offsets_ignores_enclosed_row_delimiters) {
    // Issue #65245. csv_file26 holds three records, the middle one carrying a row delimiter inside
    // an enclosed field at offset 33. A range may only begin at 0, 13 or 66; beginning at 34, which
    // is where seeking to the next raw row delimiter lands, cuts that record in half.
    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_VARCHAR), TypeDescriptor(TYPE_VARCHAR),
                                      TypeDescriptor(TYPE_VARCHAR)};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(types.size());
    range.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file26");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', 0);

    // A split size of 1 keeps every boundary. No boundary is reported at end of file.
    std::vector<int64_t> offsets;
    Status st = scanner->get_split_offsets(1, &offsets);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(std::vector<int64_t>({0, 13, 66}), offsets);

    // Thinning drops boundaries that are too close together, and never invents one: 13 goes, 66
    // stays, and 34 was never a candidate.
    std::vector<int64_t> thinned;
    st = scanner->get_split_offsets(40, &thinned);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(std::vector<int64_t>({0, 66}), thinned);
}

TEST_P(CSVScannerTest, test_record_aligned_range_stops_on_a_limit_reached_at_a_blank_row) {
    // csv_file27 is "a,b" then a blank line then "c,d", so records begin at 0 and 5 and the first
    // aligned range ends at 5 - on the blank row. NEWROW charges that row to the range before it
    // takes the empty-row branch, so a range that ignores its limit there carries on into the
    // record after it, which the next range reads as well, and the row arrives twice.
    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_VARCHAR), TypeDescriptor(TYPE_VARCHAR)};

    auto make_range = [&types](int64_t start_offset, int64_t size) {
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(types.size());
        range.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file27");
        range.__set_start_offset(start_offset);
        range.__set_size(size);
        range.__set_record_aligned(true);
        return range;
    };

    {
        std::vector<TBrokerRangeDesc> ranges{make_range(0, 5)};
        auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', 0);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        ChunkPtr chunk = scanner->get_next().value();
        ASSERT_EQ(1, chunk->num_rows());
        EXPECT_EQ("a", chunk->get(0)[0].get_slice());
        EXPECT_EQ("b", chunk->get(0)[1].get_slice());
    }

    {
        std::vector<TBrokerRangeDesc> ranges{make_range(5, 4)};
        auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', 0);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        ChunkPtr chunk = scanner->get_next().value();
        ASSERT_EQ(1, chunk->num_rows());
        EXPECT_EQ("c", chunk->get(0)[0].get_slice());
        EXPECT_EQ("d", chunk->get(0)[1].get_slice());
    }
}

TEST_P(CSVScannerTest, test_get_split_offsets_is_accounted_for_like_a_scan) {
    // The boundary pass reads the whole file before the real scan starts and the load waits on it,
    // so it is counted the way ScannerCSVReader::_fill_buffer counts its own reads. Left out, load
    // timings would omit this phase entirely and report only that it finished.
    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_VARCHAR), TypeDescriptor(TYPE_VARCHAR),
                                      TypeDescriptor(TYPE_VARCHAR)};

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_num_of_columns_from_file(types.size());
    range.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file26");
    ranges.push_back(range);

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', 0);

    std::vector<int64_t> offsets;
    Status st = scanner->get_split_offsets(1, &offsets);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // csv_file26 is 79 bytes: one read returns all of it, the next returns nothing and ends the pass.
    EXPECT_EQ(1, scanner->TEST_scanner_counter()->num_files_read);
    EXPECT_EQ(2, scanner->TEST_scanner_counter()->file_read_count);
    EXPECT_EQ(79, scanner->TEST_runtime_state()->num_bytes_scan_from_source());
}

TEST_P(CSVScannerTest, test_csv_split_offsets_fails_when_a_file_cannot_be_read) {
    // A file that cannot be read part way through the set abandons the whole request: the frontend
    // has no boundaries for it and loads everything whole rather than guess at where records begin.
    TBrokerScanRangeParams params;
    params.__set_multi_row_delimiter("\n");
    params.__set_multi_column_separator(",");
    params.__set_enclose('"');

    auto make_range = [](const std::string& path) {
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(3);
        range.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
        range.__set_path(path);
        return range;
    };

    std::vector<TBrokerRangeDesc> ranges{make_range("./be/test/exec/test_data/csv_scanner/csv_file26"),
                                         make_range("./be/test/exec/test_data/csv_scanner/does_not_exist")};

    TBrokerScanRange scan_range;
    scan_range.params = params;
    scan_range.ranges = ranges;

    RuntimeState state(TUniqueId(), TQueryOptions(), TQueryGlobals(), nullptr);
    std::vector<std::vector<int64_t>> offsets;
    Status st = FileScanner::csv_split_offsets(&state, scan_range, 1, &offsets);
    EXPECT_FALSE(st.ok());
}

TEST_P(CSVScannerTest, test_csv_split_offsets_reports_one_list_per_file_in_order) {
    // What the get_csv_splits RPC calls. Each file in the range is framed on its own and the
    // boundaries come back in the order the files were given, which is the only thing tying a list
    // of offsets back to the path it belongs to - the reply carries no paths of its own.
    TBrokerScanRangeParams params;
    params.__set_multi_row_delimiter("\n");
    params.__set_multi_column_separator(",");
    params.__set_skip_header(0);
    params.__set_trim_space(false);
    params.__set_enclose('"');
    params.__set_escape(0);

    auto make_range = [](const std::string& path) {
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(3);
        range.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
        range.__set_path(path);
        return range;
    };

    // csv_file26 carries a row delimiter inside an enclosed field; csv_file24 is a single record.
    std::vector<TBrokerRangeDesc> ranges{make_range("./be/test/exec/test_data/csv_scanner/csv_file26"),
                                         make_range("./be/test/exec/test_data/csv_scanner/csv_file24")};

    TBrokerScanRange scan_range;
    scan_range.params = params;
    scan_range.ranges = ranges;

    RuntimeState state(TUniqueId(), TQueryOptions(), TQueryGlobals(), nullptr);
    std::vector<std::vector<int64_t>> offsets;
    Status st = FileScanner::csv_split_offsets(&state, scan_range, 1, &offsets);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_EQ(2, offsets.size());
    EXPECT_EQ(std::vector<int64_t>({0, 13, 66}), offsets[0]);
    EXPECT_EQ(std::vector<int64_t>({0}), offsets[1]);
}

TEST_P(CSVScannerTest, test_record_aligned_ranges_read_every_record_once) {
    // The two ranges below are the ones get_csv_splits yields for csv_file26, and between them they
    // must produce each of its three records exactly once.
    //
    // The first range ends exactly on a boundary, so it must stop there: reading on until it has
    // passed the limit, which is what an unaligned range does, would take the third record as well
    // and load it twice. The second range starts exactly on a boundary, so nothing may be discarded
    // at its head: skipping to the next row delimiter, which is what an unaligned range does, would
    // drop the third record entirely.
    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_VARCHAR), TypeDescriptor(TYPE_VARCHAR),
                                      TypeDescriptor(TYPE_VARCHAR)};

    auto make_range = [&types](int64_t start_offset, int64_t size) {
        TBrokerRangeDesc range;
        range.__set_num_of_columns_from_file(types.size());
        range.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file26");
        range.__set_start_offset(start_offset);
        range.__set_size(size);
        range.__set_record_aligned(true);
        return range;
    };

    {
        std::vector<TBrokerRangeDesc> ranges{make_range(0, 66)};
        auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', 0);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        ChunkPtr chunk = scanner->get_next().value();
        ASSERT_EQ(2, chunk->num_rows());
        EXPECT_EQ("id", chunk->get(0)[0].get_slice());
        EXPECT_EQ("1", chunk->get(1)[0].get_slice());
        EXPECT_EQ("FIA CARD SERVICES\nNATIONAL ASSOCIATION_501330", chunk->get(1)[1].get_slice());
        EXPECT_EQ("ok", chunk->get(1)[2].get_slice());
    }

    {
        std::vector<TBrokerRangeDesc> ranges{make_range(66, 13)};
        auto scanner = create_csv_scanner(types, ranges, "\n", ",", 0, false, '"', 0);
        Status st = scanner->open();
        ASSERT_TRUE(st.ok()) << st.to_string();

        ChunkPtr chunk = scanner->get_next().value();
        ASSERT_EQ(1, chunk->num_rows());
        EXPECT_EQ("2", chunk->get(0)[0].get_slice());
        EXPECT_EQ("plain", chunk->get(0)[1].get_slice());
        EXPECT_EQ("fine", chunk->get(0)[2].get_slice());
    }
}

TEST_P(CSVScannerTest, test_column_count_inconsistent) {
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    types.emplace_back(TYPE_DOUBLE);
    types.emplace_back(TYPE_VARCHAR);
    types.emplace_back(TYPE_DATE);

    types[2].len = 10;

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range_one;
    range_one.__set_path("./be/test/exec/test_data/csv_scanner/csv_file1");
    range_one.__set_start_offset(0);
    range_one.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range_one);

    auto scanner = create_csv_scanner(types, ranges);
    EXPECT_NE(scanner, nullptr);

    auto st = scanner->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    scanner->use_v2(_use_v2);

    auto log_file_path = "test_column_count_inconsistent_error_log_file";
    std::ofstream wfile(log_file_path, std::ofstream::out);
    scanner->TEST_runtime_state()->_error_log_file = &wfile;
    auto res = scanner->get_next();
    ASSERT_TRUE(res.status().is_end_of_file()) << res.status().to_string();
    wfile.close();
    scanner->TEST_runtime_state()->_error_log_file = nullptr;

    std::ifstream rfile(log_file_path, std::ifstream::in);
    std::string line;
    line.resize(1024);
    rfile.getline(line.data(), line.size());
    auto found = line.find("Target column count: 4 doesn't match source value column count: 5");
    ASSERT_TRUE(found != std::string::npos);
    rfile.close();

    (void)fs::remove(log_file_path);
}

TEST_P(CSVScannerTest, test_get_schema) {
    {
        // sample 1 row
        std::vector<std::pair<std::string, LogicalType>> expected_schema = {
                {"$1", TYPE_BIGINT}, {"$2", TYPE_DOUBLE}, {"$3", TYPE_DOUBLE}, {"$4", TYPE_BOOLEAN}};

        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file23");
        range.__set_num_of_columns_from_file(0);
        ranges.push_back(range);

        TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
        params->__set_row_delimiter('\n');
        params->__set_column_separator(',');
        params->__set_schema_sample_file_row_count(1);
        auto scanner = create_csv_scanner({}, ranges, params);
        EXPECT_OK(scanner->open());
        std::vector<SlotDescriptor> schema;
        EXPECT_OK(scanner->get_schema(&schema));
        EXPECT_EQ(expected_schema.size(), schema.size());

        for (size_t i = 0; i < schema.size(); i++) {
            EXPECT_EQ(expected_schema[i].first, schema[i].col_name());
            EXPECT_EQ(expected_schema[i].second, schema[i].type().type) << schema[i].col_name();
        }
    }

    {
        // sample 2 row
        std::vector<std::pair<std::string, LogicalType>> expected_schema = {{"$1", TYPE_BIGINT},
                                                                            {"$2", TYPE_VARCHAR},
                                                                            {"$3", TYPE_VARCHAR},
                                                                            {"$4", TYPE_VARCHAR},
                                                                            {"$5", TYPE_BOOLEAN}};

        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file23");
        range.__set_num_of_columns_from_file(0);
        ranges.push_back(range);

        TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
        params->__set_row_delimiter('\n');
        params->__set_column_separator(',');
        params->__set_schema_sample_file_row_count(2);
        auto scanner = create_csv_scanner({}, ranges, params);
        EXPECT_OK(scanner->open());
        std::vector<SlotDescriptor> schema;
        EXPECT_OK(scanner->get_schema(&schema));
        EXPECT_EQ(expected_schema.size(), schema.size());

        for (size_t i = 0; i < schema.size(); i++) {
            EXPECT_EQ(expected_schema[i].first, schema[i].col_name());
            EXPECT_EQ(expected_schema[i].second, schema[i].type().type) << schema[i].col_name();
        }
    }

    {
        // sample 1 row, skip header 1, enclose ", escape "\"
        std::vector<std::pair<std::string, LogicalType>> expected_schema = {
                {"$1", TYPE_BIGINT}, {"$2", TYPE_VARCHAR}, {"$3", TYPE_DOUBLE}, {"$4", TYPE_BOOLEAN}};

        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file23");
        range.__set_num_of_columns_from_file(0);
        ranges.push_back(range);

        TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
        params->__set_row_delimiter('\n');
        params->__set_column_separator(',');
        params->__set_skip_header(1);
        params->__set_enclose('"');
        params->__set_escape('\\');
        params->__set_schema_sample_file_row_count(1);
        auto scanner = create_csv_scanner({}, ranges, params);
        EXPECT_OK(scanner->open());
        std::vector<SlotDescriptor> schema;
        EXPECT_OK(scanner->get_schema(&schema));
        EXPECT_EQ(expected_schema.size(), schema.size());

        for (size_t i = 0; i < schema.size(); i++) {
            EXPECT_EQ(expected_schema[i].first, schema[i].col_name());
            EXPECT_EQ(expected_schema[i].second, schema[i].type().type) << schema[i].col_name();
        }
    }

    {
        // sample 1 row, enclose ", escape "\"
        std::vector<std::pair<std::string, LogicalType>> expected_schema = {
                {"$1", TYPE_BIGINT}, {"$2", TYPE_VARCHAR}, {"$3", TYPE_DOUBLE}, {"$4", TYPE_BOOLEAN}};

        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_path("./be/test/exec/test_data/csv_scanner/type_sniff.csv");
        range.__set_num_of_columns_from_file(0);
        ranges.push_back(range);

        TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
        params->__set_row_delimiter('\n');
        params->__set_column_separator(',');
        params->__set_enclose('"');
        params->__set_escape('\\');
        params->__set_schema_sample_file_row_count(1);
        auto scanner = create_csv_scanner({}, ranges, params);
        EXPECT_OK(scanner->open());
        std::vector<SlotDescriptor> schema;
        EXPECT_OK(scanner->get_schema(&schema));
        EXPECT_EQ(expected_schema.size(), schema.size());

        for (size_t i = 0; i < schema.size(); i++) {
            EXPECT_EQ(expected_schema[i].first, schema[i].col_name());
            EXPECT_EQ(expected_schema[i].second, schema[i].type().type) << schema[i].col_name();
        }
    }

    {
        // sample 1 row, enclose ", escape "\", no type detection
        std::vector<std::pair<std::string, LogicalType>> expected_schema = {
                {"$1", TYPE_VARCHAR}, {"$2", TYPE_VARCHAR}, {"$3", TYPE_VARCHAR}, {"$4", TYPE_VARCHAR}};

        std::vector<TBrokerRangeDesc> ranges;
        TBrokerRangeDesc range;
        range.__set_path("./be/test/exec/test_data/csv_scanner/type_sniff.csv");
        range.__set_num_of_columns_from_file(0);
        ranges.push_back(range);

        TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
        params->__set_row_delimiter('\n');
        params->__set_column_separator(',');
        params->__set_enclose('"');
        params->__set_escape('\\');
        params->__set_schema_sample_file_row_count(1);
        params->__set_schema_sample_types(false);
        auto scanner = create_csv_scanner({}, ranges, params);
        EXPECT_OK(scanner->open());
        std::vector<SlotDescriptor> schema;
        EXPECT_OK(scanner->get_schema(&schema));
        EXPECT_EQ(expected_schema.size(), schema.size());

        for (size_t i = 0; i < schema.size(); i++) {
            EXPECT_EQ(expected_schema[i].first, schema[i].col_name());
            EXPECT_EQ(expected_schema[i].second, schema[i].type().type) << schema[i].col_name();
        }
    }
}

TEST_P(CSVScannerTest, test_flexible_column_mapping) {
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_BIGINT);
    types.emplace_back(TYPE_DOUBLE);
    types.emplace_back(TYPE_VARCHAR);
    types.emplace_back(TYPE_VARCHAR);
    types.emplace_back(TYPE_VARCHAR);
    // not existing column
    types.emplace_back(TYPE_INT);

    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_start_offset(0);
    range.__set_path("./be/test/exec/test_data/csv_scanner/csv_file1");
    range.__set_num_of_columns_from_file(types.size());
    ranges.push_back(range);

    TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
    params->__set_row_delimiter('\n');
    params->__set_column_separator('|');
    params->__set_flexible_column_mapping(true);
    auto scanner = create_csv_scanner(types, ranges, params);
    scanner->use_v2(_use_v2);
    EXPECT_OK(scanner->open());

    auto res = scanner->get_next();
    EXPECT_OK(res.status());

    ChunkPtr chunk = res.value();
    EXPECT_EQ(6, chunk->num_columns());
    EXPECT_EQ(3, chunk->num_rows());

    EXPECT_EQ("[1, 1.1, 'apple', '2020-01-01', 'apple', NULL]", chunk->debug_row(0));
    EXPECT_EQ("[-1, -0.1, 'banana', '1998-09-01', 'banana', NULL]", chunk->debug_row(1));
    EXPECT_EQ("[10, NULL, 'grapefruit', '2021-02-19', 'grapefruit', NULL]", chunk->debug_row(2));
}

TEST_P(CSVScannerTest, test_skip_headers) {
    std::vector<TBrokerRangeDesc> ranges;
    TBrokerRangeDesc range;
    range.__set_path("./be/test/exec/test_data/csv_scanner/small.csv");
    range.__set_num_of_columns_from_file(0);
    ranges.push_back(range);

    TBrokerScanRangeParams* params = _obj_pool.add(new TBrokerScanRangeParams());
    params->__set_row_delimiter('\n');
    // there are only 2 rows within file small.csv
    // if we set skip first 3 line, we expect to get a clear error message
    params->__set_skip_header(3);
    params->__set_column_separator(',');
    params->__set_enclose('"');
    params->__set_escape('\\');

    auto scanner = create_csv_scanner({}, ranges, params);
    EXPECT_OK(scanner->open());
    std::vector<SlotDescriptor> schema;
    auto st = scanner->get_schema(&schema);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(0, schema.size());
    EXPECT_EQ(st.to_string(false),
              "End of file: The parameter 'skip_header' is set to 3, but there are only 2 rows in the csv file");
}

// A channel or merge-commit stream load reads its pipe without blocking: the scanner gets TimedOut while the next
// piece of the data has not arrived, and is called again later. Header rows still to skip, and a row cut by a
// timed-out read, carry over to that call.
TEST_P(CSVScannerTest, test_stream_pipe_resumes_after_timed_out_reads) {
    _runtime_services.load_stream_mgr = &_load_stream_mgr;
    _query_execution_services.runtime = &_runtime_services;
    const UniqueId load_id = UniqueId::gen_uid();
    auto pipe = std::make_shared<StreamLoadPipe>(/*non_blocking_read=*/true, /*non_blocking_wait_us=*/1000,
                                                 DEFAULT_STREAM_LOAD_PIPE_BUFFERED_BYTES,
                                                 DEFAULT_STREAM_LOAD_PIPE_CHUNK_SIZE);
    ASSERT_OK(_load_stream_mgr.put(load_id, pipe));
    DeferOp remove_pipe([&] { _load_stream_mgr.remove(load_id); });

    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_VARCHAR)};
    std::vector<TBrokerRangeDesc> ranges(1);
    ranges[0].file_type = TFileType::FILE_STREAM;
    ranges[0].format_type = TFileFormatType::FORMAT_CSV_PLAIN;
    ranges[0].__set_load_id(load_id.to_thrift());
    ranges[0].__set_start_offset(0);
    ranges[0].__set_num_of_columns_from_file(2);

    // Two header rows, which would load as data if they were not skipped; the second is cut by a timed-out read.
    // The third piece arrives on its own, so the read after it times out in the middle of a row: with enclose (the
    // state-machine parser), inside an enclosed field.
    char enclose = 0;
    std::vector<std::string> pieces;
    std::string first_value;
    if (_use_v2) {
        enclose = '"';
        pieces = {"100,h1\n2", "00,h2\n", "1,\"a", ",b\"\n2,c\n"};
        first_value = "a,b";
    } else {
        pieces = {"100,h1\n2", "00,h2\n", "1,a", "b\n2,c\n"};
        first_value = "ab";
    }
    auto scanner = create_csv_scanner(types, ranges, "\n", ",", /*skip_header=*/2, /*trim_space=*/false, enclose,
                                      /*escape=*/0, &_query_execution_services);
    ASSERT_OK(scanner->open());

    auto append = [&pipe](const std::string& piece) {
        auto buf = ByteBuffer::allocate_with_tracker(piece.size()).value();
        buf->put_bytes(piece.data(), piece.size());
        buf->flip_to_read();
        return pipe->append(std::move(buf));
    };
    // Nothing has arrived yet.
    auto res = scanner->get_next();
    ASSERT_TRUE(res.status().is_time_out()) << res.status();
    // Each piece but the last leaves a header row or a data row incomplete, or the pipe empty.
    for (size_t i = 0; i + 1 < pieces.size(); ++i) {
        ASSERT_OK(append(pieces[i]));
        res = scanner->get_next();
        ASSERT_TRUE(res.status().is_time_out()) << "piece " << i << ": " << res.status();
    }
    ASSERT_OK(append(pieces.back()));
    ASSERT_OK(pipe->finish());

    res = scanner->get_next();
    ASSERT_OK(res.status());
    ChunkPtr chunk = res.value();
    ASSERT_EQ(2, chunk->num_rows());
    EXPECT_EQ(1, chunk->get(0)[0].get_int32());
    EXPECT_EQ(first_value, chunk->get(0)[1].get_slice().to_string());
    EXPECT_EQ(2, chunk->get(1)[0].get_int32());
    EXPECT_EQ("c", chunk->get(1)[1].get_slice().to_string());
    EXPECT_TRUE(scanner->get_next().status().is_end_of_file());
}

// A load counts the bytes it received through its pipe when the scanner is done with the finished pipe.
TEST_P(CSVScannerTest, test_stream_pipe_reports_received_bytes) {
    _runtime_services.load_stream_mgr = &_load_stream_mgr;
    _query_execution_services.runtime = &_runtime_services;
    const UniqueId load_id = UniqueId::gen_uid();
    auto pipe = std::make_shared<StreamLoadPipe>();
    ASSERT_OK(_load_stream_mgr.put(load_id, pipe));
    DeferOp remove_pipe([&] { _load_stream_mgr.remove(load_id); });

    std::vector<TypeDescriptor> types{TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_VARCHAR)};
    std::vector<TBrokerRangeDesc> ranges(1);
    ranges[0].file_type = TFileType::FILE_STREAM;
    ranges[0].format_type = TFileFormatType::FORMAT_CSV_PLAIN;
    ranges[0].__set_load_id(load_id.to_thrift());
    ranges[0].__set_start_offset(0);
    ranges[0].__set_num_of_columns_from_file(2);

    const std::string data = "1,a\n2,b\n";
    ASSERT_OK(pipe->append(data.data(), data.size()));
    ASSERT_OK(pipe->finish());

    auto scanner = create_csv_scanner(types, ranges, "\n", ",", /*skip_header=*/0, /*trim_space=*/false,
                                      /*enclose=*/0, /*escape=*/0, &_query_execution_services);
    ASSERT_OK(scanner->open());
    auto res = scanner->get_next();
    ASSERT_OK(res.status());
    EXPECT_EQ(2, res.value()->num_rows());
    EXPECT_TRUE(scanner->get_next().status().is_end_of_file());
    scanner->close();

    EXPECT_EQ(static_cast<int64_t>(data.size()), scanner->TEST_runtime_state()->num_bytes_received_from_stream());
}

INSTANTIATE_TEST_CASE_P(CSVScannerTestParams, CSVScannerTest, Values(true, false));
INSTANTIATE_TEST_CASE_P(CSVScannerTestParams, CSVScannerTrimSpaceTest, Values(true));

} // namespace starrocks
