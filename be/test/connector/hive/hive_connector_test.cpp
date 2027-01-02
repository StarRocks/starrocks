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

#include "connector/hive/hive_connector.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "common/object_pool.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

class HiveConnectorTest : public ::testing::Test {};

TEST_F(HiveConnectorTest, partition_topn_budget_is_range_local) {
    HivePartitionTopNBudget first;
    HivePartitionTopNBudget second;
    EXPECT_EQ(4096, first.take(4096));
    first.reset(3);
    second.reset(3);
    EXPECT_EQ(0, first.take(0));
    EXPECT_EQ(2, first.take(2));
    EXPECT_FALSE(first.exhausted());
    EXPECT_EQ(1, first.take(4096));
    EXPECT_TRUE(first.exhausted());
    EXPECT_EQ(0, first.take(1));
    EXPECT_EQ(3, second.take(3));
    EXPECT_TRUE(second.exhausted());
    first.reset(4);
    EXPECT_EQ(4, first.take(4));
    EXPECT_TRUE(first.exhausted());
    first.reset(-1);
    EXPECT_FALSE(first.exhausted());
    EXPECT_EQ(4096, first.take(4096));
    first.reset(0);
    EXPECT_EQ(4096, first.take(4096));
}

// Test HiveConnector type
TEST_F(HiveConnectorTest, test_connector_type) {
    HiveConnector connector;
    EXPECT_EQ(connector.connector_type(), ConnectorType::HIVE);
}

// Test HiveDataSourceProvider creates data source
TEST_F(HiveConnectorTest, test_create_data_source) {
    THdfsScanNode hdfs_scan_node;
    HiveDataSourceProvider provider(0, hdfs_scan_node);

    TScanRange scan_range;
    scan_range.__set_hdfs_scan_range(THdfsScanRange());

    auto data_source = provider.create_data_source(scan_range);
    EXPECT_NE(data_source, nullptr);
    EXPECT_EQ(data_source->name(), "HiveDataSource");
}

// Test open with no data (file_length = 0) - covers early return path
TEST_F(HiveConnectorTest, test_open_no_data) {
    THdfsScanNode hdfs_scan_node;
    hdfs_scan_node.__set_tuple_id(0);
    HiveDataSourceProvider provider(0, hdfs_scan_node);

    THdfsScanRange hdfs_scan_range;
    hdfs_scan_range.file_length = 0; // Triggers early return before _check_all_slots_nullable

    auto data_source = std::make_unique<HiveDataSource>(&provider, hdfs_scan_range);

    auto runtime_state = std::make_shared<RuntimeState>();

    auto status = data_source->open(runtime_state.get());
    EXPECT_TRUE(status.ok());
}

#if !WITH_CONNECTOR_KUDU
TEST_F(HiveConnectorTest, test_kudu_not_included) {
    THdfsScanNode scan_node;
    HiveDataSourceProvider provider(0, scan_node);
    THdfsScanRange scan_range;
    scan_range.__set_use_kudu_jni_reader(true);
    HiveDataSource data_source(&provider, scan_range);

    auto status = data_source.open(nullptr);
    EXPECT_TRUE(status.is_not_supported());
    EXPECT_NE(status.message().find("Kudu is not included in this build"), std::string::npos);
}
#endif

// Test bucket properties constructor
TEST_F(HiveConnectorTest, test_bucket_properties) {
    THdfsScanNode hdfs_scan_node;
    hdfs_scan_node.__isset.bucket_properties = true;

    HiveDataSourceProvider provider(0, hdfs_scan_node);

    TScanRange scan_range;
    scan_range.__set_hdfs_scan_range(THdfsScanRange());

    auto data_source = provider.create_data_source(scan_range);
    EXPECT_NE(data_source, nullptr);
}

// Test extended column index
TEST_F(HiveConnectorTest, test_extended_column_index) {
    THdfsScanNode hdfs_scan_node;
    hdfs_scan_node.__isset.extended_slot_ids = true;
    hdfs_scan_node.extended_slot_ids = {10, 20, 30};

    HiveDataSourceProvider provider(0, hdfs_scan_node);

    THdfsScanRange hdfs_scan_range;
    auto data_source = std::make_unique<HiveDataSource>(&provider, hdfs_scan_range);

    EXPECT_EQ(data_source->extended_column_index(10), 0);
    EXPECT_EQ(data_source->extended_column_index(20), 1);
    EXPECT_EQ(data_source->extended_column_index(30), 2);
    EXPECT_EQ(data_source->extended_column_index(99), -1); // Not found
}

// Test scan_range_indicate_const_column_index
TEST_F(HiveConnectorTest, test_scan_range_indicate_const_column_index) {
    THdfsScanNode hdfs_scan_node;

    HiveDataSourceProvider provider(0, hdfs_scan_node);

    THdfsScanRange hdfs_scan_range;
    hdfs_scan_range.__isset.identity_partition_slot_ids = true;
    hdfs_scan_range.identity_partition_slot_ids = {5, 10, 15};

    auto data_source = std::make_unique<HiveDataSource>(&provider, hdfs_scan_range);

    EXPECT_EQ(data_source->scan_range_indicate_const_column_index(5), 0);
    EXPECT_EQ(data_source->scan_range_indicate_const_column_index(10), 1);
    EXPECT_EQ(data_source->scan_range_indicate_const_column_index(15), 2);
    EXPECT_EQ(data_source->scan_range_indicate_const_column_index(99), -1); // Not found
}

TEST_F(HiveConnectorTest, test_can_estimate_mem_usage_by_reader) {
    THdfsScanNode scan_node;
    HiveDataSourceProvider provider(0, scan_node);
    auto can_estimate = [&](const HiveDataSourceProvider& p, THdfsFileFormat::type format, auto&& set) {
        THdfsScanRange range;
        range.__set_file_format(format);
        set(range);
        return HiveDataSource(&p, range).can_estimate_mem_usage();
    };
    auto none = [](THdfsScanRange&) {};
    EXPECT_TRUE(can_estimate(provider, THdfsFileFormat::PARQUET, none));
    EXPECT_TRUE(can_estimate(provider, THdfsFileFormat::ORC, none));
    EXPECT_FALSE(can_estimate(provider, THdfsFileFormat::TEXT, none));
    EXPECT_FALSE(can_estimate(provider, THdfsFileFormat::AVRO, none));
    EXPECT_FALSE(can_estimate(provider, THdfsFileFormat::RC_FILE, none));

    // the JNI readers read Parquet files too
    EXPECT_FALSE(can_estimate(provider, THdfsFileFormat::PARQUET, [](auto& r) { r.__set_use_hudi_jni_reader(true); }));
    EXPECT_TRUE(can_estimate(provider, THdfsFileFormat::PARQUET, [](auto& r) { r.__set_use_hudi_jni_reader(false); }));
    EXPECT_FALSE(
            can_estimate(provider, THdfsFileFormat::PARQUET, [](auto& r) { r.__set_use_paimon_jni_reader(true); }));
    EXPECT_TRUE(
            can_estimate(provider, THdfsFileFormat::UNKNOWN, [](auto& r) { r.__set_use_paimon_native_reader(true); }));

    scan_node.__set_use_partition_column_value_only(true);
    HiveDataSourceProvider partition_provider(0, scan_node);
    EXPECT_FALSE(can_estimate(partition_provider, THdfsFileFormat::PARQUET, none));
}

// An older FE may still plan a global dict on a lake scan during a rolling upgrade: the scan must reject it
// with GLOBAL_DICT_NOT_MATCH so that FE re-plans, but dicts of other scans in the fragment must not matter.
TEST_F(HiveConnectorTest, test_reject_query_global_dicts) {
    RuntimeState runtime_state;
    ObjectPool pool;
    TDescriptorTableBuilder table_desc_builder;
    TTupleDescriptorBuilder tuple_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    tuple_desc_builder.add_slot(slot_desc_builder.column_name("c1").type(TYPE_INT).id(1).nullable(true).build());
    tuple_desc_builder.add_slot(slot_desc_builder.column_name("c2").type(TYPE_INT).id(2).nullable(true).build());
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(&runtime_state, &pool, table_desc_builder.desc_tbl(), &tbl, 4096));
    const TupleDescriptor* tuple_desc = tbl->get_tuple_descriptor(0);

    ASSERT_OK(HiveDataSource::reject_query_global_dicts(nullptr, tuple_desc));

    FragmentDictState dict_state;
    ASSERT_OK(HiveDataSource::reject_query_global_dicts(&dict_state, tuple_desc));

    // a dict for a slot of another scan
    dict_state.mutable_query_global_dicts()->emplace(100, GlobalDictMapEntity{});
    ASSERT_OK(HiveDataSource::reject_query_global_dicts(&dict_state, tuple_desc));

    // a dict for a slot of this scan
    dict_state.mutable_query_global_dicts()->emplace(2, GlobalDictMapEntity{});
    auto status = HiveDataSource::reject_query_global_dicts(&dict_state, tuple_desc);
    EXPECT_EQ(TStatusCode::GLOBAL_DICT_NOT_MATCH, status.code());
    EXPECT_EQ(std::string::npos, status.message().find("SlotId:"));
}

} // namespace starrocks::connector
