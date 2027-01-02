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

#pragma once

#include <algorithm>
#include <unordered_map>

#include "column/column_access_path.h"
#include "column/vectorized_fwd.h"
#include "connector/hive/hive_chunk_sink.h"
#include "connector/hive/scanner/hdfs_scanner.h"
#include "connector_primitive/connector.h"
#include "fs/credential/refreshable_cloud_configuration.h"

namespace starrocks {
class FragmentDictState;
class HiveTableDescriptor;
class TupleDescriptor;
} // namespace starrocks

namespace starrocks::connector {

class HiveConnector final : public Connector {
public:
    ~HiveConnector() override = default;

    DataSourceProviderPtr create_data_source_provider(ConnectorScanNode* scan_node,
                                                      const TPlanNode& plan_node) const override;

    StatusOr<std::unique_ptr<ConnectorSinkProvider>> create_sink_provider(
            ConnectorSinkProviderType type, std::shared_ptr<ConnectorSinkContext> context) const override;

    ConnectorType connector_type() const override { return ConnectorType::HIVE; }
};

class HiveDataSource;
class HiveDataSourceProvider;

class HiveDataSourceProvider final : public DataSourceProvider {
public:
    ~HiveDataSourceProvider() override = default;
    friend class HiveDataSource;
    explicit HiveDataSourceProvider(const TPlanNode& plan_node);
    HiveDataSourceProvider(int32_t plan_node_id, const THdfsScanNode& hdfs_scan_node);
    DataSourcePtr create_data_source(const TScanRange& scan_range) override;
    const TupleDescriptor* tuple_descriptor(RuntimeState* state) const override;

    void prepare_scan_ranges(const std::vector<TScanRangeParams>& scan_ranges) override;
    void default_data_source_mem_bytes(int64_t* min_value, int64_t* max_value) override;

    friend class HiveDataSource;

protected:
    int32_t _plan_node_id;
    const THdfsScanNode _hdfs_scan_node;
    // Read through this, not _hdfs_scan_node.cloud_configuration: vended credentials are refreshed in it while
    // the query runs, and every scan range of this node on this instance shares one refresh.
    const RefreshableCloudConfiguration _cloud_configuration;
    int64_t _max_file_length = 0;
    mutable std::atomic<int32_t> _lazy_column_coalesce_counter = 0;
};

// Each data source owns its budget. A negative budget leaves ordinary scans unchanged.
class HivePartitionTopNBudget {
public:
    void reset(int64_t limit) { _remaining = limit > 0 ? limit : -1; }
    size_t take(size_t rows) {
        if (_remaining < 0) {
            return rows;
        }
        const size_t count = std::min(rows, static_cast<size_t>(_remaining));
        _remaining -= static_cast<int64_t>(count);
        return count;
    }
    bool exhausted() const { return _remaining == 0; }

private:
    int64_t _remaining = -1;
};

class HiveDataSource final : public DataSource {
public:
    ~HiveDataSource() override = default;

    HiveDataSource(const HiveDataSourceProvider* provider, const TScanRange& scan_range);
    HiveDataSource(const HiveDataSourceProvider* provider, const THdfsScanRange& hdfs_scan_range);
    std::string name() const override;
    Status open(RuntimeState* state) override;
    void close(RuntimeState* state) override;
    Status get_next(RuntimeState* state, ChunkPtr* chunk) override;
    const std::string get_custom_coredump_msg() const override;
    int32_t scan_range_indicate_const_column_index(SlotId id) const;
    int32_t extended_column_index(SlotId id) const;
    void set_lookup_row_id_ranges(const SparseRange<int64_t>* ranges) {
        _scanner_ctx.format_scan_context.lookup_row_id_ranges = ranges;
    }

    int64_t raw_rows_read() const override;
    int64_t num_rows_read() const override;
    int64_t num_bytes_read() const override;
    ScanAuditCounters scan_audit_counters() const override;
    int64_t cpu_time_spent() const override;
    int64_t io_time_spent() const override;
    int64_t estimated_mem_usage() const override;
    // Decided by the reader that is going to read the scan range, since it has to be known before open().
    bool can_estimate_mem_usage() const override;

    void get_split_tasks(std::vector<pipeline::ScanSplitContextPtr>* split_tasks) override;
    Status _init_chunk_if_needed(ChunkPtr* chunk, size_t n) override;

    // Returns GLOBAL_DICT_NOT_MATCH when the fragment carries a query global dict for a slot of this scan.
    static Status reject_query_global_dicts(const FragmentDictState* fragment_dict_state,
                                            const TupleDescriptor* tuple_desc);

private:
    const HiveDataSourceProvider* _provider;
    THdfsScanRange _scan_range;

    // ============= init func =============
    Status _init_conjunct_ctxs(RuntimeState* state);
    void _update_has_any_predicate();
    Status _decompose_conjunct_ctxs(RuntimeState* state);
    void _init_tuples_and_slots(RuntimeState* state);
    void _init_counter(RuntimeState* state);
    void _init_runtime_filter_counters();
    void _init_global_late_materialization_context(RuntimeState* state);

    Status _init_partition_values();
    Status _init_extended_values();
    Status _init_scanner(RuntimeState* state);
    Status _check_all_slots_nullable();

    // =====================================
    // _scanner_ctx must outlive _pool: pooled JNI scanners may dereference
    // _scanner_ctx during destruction (JniScanner::~JniScanner → close()).
    HdfsScannerContext _scanner_ctx;
    ObjectPool _pool;
    RuntimeState* _runtime_state = nullptr;

    HdfsScanner* _scanner = nullptr;
    // What _init_scanner opened the file system with; FSOptions only points at it, so it lives as long as this.
    std::shared_ptr<const TCloudConfiguration> _cloud_configuration;

    // Partition-level predicate evaluation — not passed to scanners.
    struct PartitionFilter {
        std::vector<ExprContext*> conjunct_ctxs;
        bool has_conjuncts = false;
        bool filter_by_eval = false;
    };
    PartitionFilter _partition_filter;
    // Scan ranges skipped at open because a conjunct or a runtime filter rejects their partition values.
    RuntimeProfile::Counter* _scan_ranges_pruned_by_partition_value_counter = nullptr;

    HivePartitionTopNBudget _partition_topn;
    bool _no_more_chunks = false;
};

} // namespace starrocks::connector
