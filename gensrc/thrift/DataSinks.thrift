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
//
// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/gensrc/thrift/DataSinks.thrift

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

namespace cpp starrocks
namespace java com.starrocks.thrift

include "CloudConfiguration.thrift"
include "Exprs.thrift"
include "Types.thrift"
include "Descriptors.thrift"
include "Partitions.thrift"
include "PlanNodes.thrift"

// NOTE: enum values are assigned explicitly on purpose.
// Under implicit numbering, inserting a member anywhere but the end silently
// shifts the value of every member after it, which breaks the wire format
// between mixed-version processes. Explicit values make such an insertion a
// no-op for existing members.
// Rules for this enum:
//   - append new members with the next free value; never renumber or reuse one;
//   - values >= 300 are reserved for extension fields and must not be used here.
// REMOTE_SCAN_RESULT_SINK reserves the value used by the enterprise build.
enum TDataSinkType {
    DATA_STREAM_SINK = 0,
    RESULT_SINK = 1,
    DATA_SPLIT_SINK = 2,
    MYSQL_TABLE_SINK = 3,
    EXPORT_SINK = 4,
    OLAP_TABLE_SINK = 5,
    MEMORY_SCRATCH_SINK = 6,
    MULTI_CAST_DATA_STREAM_SINK = 7,
    SCHEMA_TABLE_SINK = 8,
    ICEBERG_TABLE_SINK = 9,
    HIVE_TABLE_SINK = 10,
    TABLE_FUNCTION_TABLE_SINK = 11,
    BLACKHOLE_TABLE_SINK = 12,
    DICTIONARY_CACHE_SINK = 13,
    MULTI_OLAP_TABLE_SINK = 14,
    SPLIT_DATA_STREAM_SINK = 15,
    NOOP_SINK = 16,
    ICEBERG_DELETE_SINK = 17,
    ICEBERG_ROW_DELTA_SINK = 18,
    REMOTE_SCAN_RESULT_SINK = 19,
    PAIMON_TABLE_SINK = 20,
    DELTA_LAKE_TABLE_SINK = 21
}

enum TResultSinkType {
    MYSQL_PROTOCAL,
    FILE,
    STATISTIC,
    VARIABLE,
    HTTP_PROTOCAL,
    METADATA_ICEBERG,
    CUSTOMIZED,
    ARROW_FLIGHT_PROTOCAL
}

enum TResultSinkFormatType {
    JSON,
    OTHERS
}

struct TResultFileSinkOptions {
    1: required string file_path
    2: required PlanNodes.TFileFormatType file_format
    3: optional string column_separator    // only for csv
    4: optional string row_delimiter  // only for csv
    5: optional i64 max_file_size_bytes
    6: optional list<Types.TNetworkAddress> broker_addresses; // only for remote file
    7: optional map<string, string> broker_properties // only for remote file.
    // If use_broker is set, we will write hdfs thourgh broker
    // If use_broker is not set, we will write through libhdfs/S3 directly
    8: optional bool use_broker
    // hdfs_write_buffer_size_kb for writing through lib hdfs directly
    9: optional i32 hdfs_write_buffer_size_kb = 0
    // properties from hdfs-site.xml, core-site.xml and load_properties
    10: optional PlanNodes.THdfsProperties hdfs_properties
    11: optional Types.TParquetOptions parquet_options
    12: optional list<string> file_column_names
}

struct TMemoryScratchSink {

}

// Specification of one output destination of a plan fragment
struct TPlanFragmentDestination {
  // the globally unique fragment instance id
  1: required Types.TUniqueId fragment_instance_id

  // ... which is being executed on this server

  // 'deprecated_server' changed from required to optional in version 3.2
  // can be removed in version 4.0
  2: optional Types.TNetworkAddress deprecated_server
  3: optional Types.TNetworkAddress brpc_server

  4: optional i32 pipeline_driver_sequence
}

// Sink which forwards data to a remote plan fragment,
// according to the given output partition specification
// (ie, the m:1 part of an m:n data stream)
struct TDataStreamSink {
  // destination node id
  1: required Types.TPlanNodeId dest_node_id

  // Specification of how the output of a fragment is partitioned.
  // If the partitioning type is UNPARTITIONED, the output is broadcast
  // to each destination host.
  2: required Partitions.TDataPartition output_partition

  3: optional bool ignore_not_found

  // Only useful in pipeline mode
  // If receiver side is ExchangeMergeSortSourceOperator, then all the
  // packets should be kept in order (according sequence), so the sender
  // side need to maintain a send window in order to avoiding the receiver
  // buffer too many out-of-order packets
  4: optional bool is_merge

  // degree of paralleliasm of destination
  // only used in pipeline engine
  5: optional i32 dest_dop

  // Specify the columns which need to send
  6: optional list<i32> output_columns

  // Specify limit on output columns
  7: optional i64 limit;
}

struct TMultiCastDataStreamSink {
    1: required list<TDataStreamSink> sinks;
    2: required list< list<TPlanFragmentDestination> > destinations;
}

struct TResultSink {
    1: optional TResultSinkType type;
    2: optional TResultFileSinkOptions file_options;
    3: optional TResultSinkFormatType format;
    4: optional bool is_binary_row;
    // It is non-empty only for ARROW_FLIGHT_PROTOCAL.
    5: optional list<string> output_column_names;
}

struct TMysqlTableSink {
    1: required string host
    2: required i32 port
    3: required string user
    4: required string passwd
    5: required string db
    6: required string table
}

struct TExportSink {
    1: required Types.TFileType file_type
    2: required string export_path
    3: required string column_separator
    4: required string row_delimiter
    // properties need to access broker.
    5: optional list<Types.TNetworkAddress> broker_addresses
    6: optional map<string, string> properties

    // If use_broker is set, we will write hdfs thourgh broker
    // If use_broker is not set, we will write through libhdfs/S3 directly
    7: optional bool use_broker
    // hdfs_write_buffer_size_kb for writing through lib hdfs directly
    8: optional i32 hdfs_write_buffer_size_kb = 0
    // properties from hdfs-site.xml, core-site.xml and load_properties
    9: optional PlanNodes.THdfsProperties hdfs_properties

    // export file name prefix
    30: optional string file_name_prefix
    // column names for CSV header row
    31: optional list<string> column_names
    // whether to include header row in CSV output
    32: optional bool with_header = false
}

struct TDictionaryCacheSink {
    1: optional list<Types.TNetworkAddress> nodes
    2: optional i64 dictionary_id
    3: optional i64 txn_id
    4: optional Descriptors.TOlapTableSchemaParam schema
    5: optional i64 memory_limit
    6: optional i32 key_size
}

struct TAdaptiveLoadSpillMerge {
    1: optional i64 min_bytes
    2: optional i32 tasks
}

struct TOlapTableSink {
    1: required Types.TUniqueId load_id
    2: required i64 txn_id
    3: required i64 db_id
    4: required i64 table_id
    5: required i32 tuple_id
    6: required i32 num_replicas
    7: required bool need_gen_rollup // Deprecated
    8: optional string db_name
    9: optional string table_name
    10: required Descriptors.TOlapTableSchemaParam schema
    11: required Descriptors.TOlapTablePartitionParam partition
    12: required Descriptors.TOlapTableLocationParam location
    13: required Descriptors.TNodesInfo nodes_info
    14: optional i64 load_channel_timeout_s // the timeout of load channels in second
    15: optional bool is_lake_table
    16: optional string txn_trace_parent
    17: optional Types.TKeysType keys_type
    18: optional Types.TWriteQuorumType write_quorum_type
    19: optional bool enable_replicated_storage
    20: optional string merge_condition
    21: optional bool null_expr_in_auto_increment
    22: optional bool miss_auto_increment_column
    23: optional bool abort_delete // Deprecated
    24: optional i32 auto_increment_slot_id
    25: optional Types.TPartialUpdateMode partial_update_mode
    26: optional string label
    // enable colocated for sync mv 
    27: optional bool enable_colocate_mv_index 
    28: optional i64 automatic_bucket_size
    29: optional bool write_txn_log
    30: optional bool ignore_out_of_partition
    31: optional binary encryption_meta;
    32: optional bool dynamic_overwrite
    33: optional bool enable_data_file_bundling
    34: optional bool is_multi_statements_txn
    // Shared-data only: FE-controlled switch that tells each target CN to elect
    // a per-partition coordinator for combined_txn_log collection instead of the
    // legacy "sender_id == 0 collects all" rule. FE only sets this to true once
    // it knows every target CN supports the mode (rolling-upgrade interlock).
    35: optional bool enable_lake_per_partition_coordinator_txn_log
    // Shared-data only: when true, a tablet's `TTabletLocation.node_ids` is a SHARD set rather than
    // a replica set -- the sender round-robins rows across those nodes so one tablet is written by
    // several CNs in parallel, instead of sending the same rows to every node in the list. FE sets
    // it only when the session variable `lake_multi_node_tablet_write_mode` selects it AND the transaction uses
    // combined txn logs (each writing CN produces a PARTIAL txn log for the tablet; the sender
    // aggregates them into one before writing the combined log).
    36: optional bool enable_multi_node_write
    // Shared-data only: the destination table's flat_json.* properties, set when the table has any.
    // The CN writer takes them from here instead of from its tablet metadata cache, which is empty
    // for a tablet's first write under light_weight_tablet_creation.
    37: optional Descriptors.TFlatJsonConfig flat_json_config

    // Enterprise-only fields start at 300, reserve some fields for upstream StarRocks so a sync
    // never collides on ordinals.
    // Flexible partial update (shared-data primary key tables only): different rows of one load may
    // update different column subsets. The plan carries a hidden "__cset__" SMALLINT slot (the per-row
    // column-set id) immediately before the "__op" slot, so "__op" stays the last column.
    300: optional bool flexible_partial_update

    // Shared-data only: the destination table's enable_tablet_write_log property. The CN writers
    // record their writes in be_tablet_write_log even when the CN's enable_tablet_write_log config
    // is off.
    302: optional bool enable_tablet_write_log

    // Shared-data only: set when the session variable enable_adaptive_load_spill_merge is on. A load spill
    // merge task is then cut at 1/tasks of the bytes the tablet has spilled, no less than min_bytes and no
    // more than the CN's load_spill_max_merge_bytes, which is where it is cut without this field.
    303: optional TAdaptiveLoadSpillMerge adaptive_load_spill_merge

    // Shared-data primary key tables only: the version that all alive BEs and CNs have reported in their
    // heartbeats. Not set when they run different versions, as in a rolling upgrade, or when the version of
    // one of them is unknown. A CN writes what an older CN cannot publish only when this is its own version.
    // It is a version instead of a flag because FE learns only from the next heartbeat that a node has been
    // restarted on another version.
    306: optional string common_node_version
}

struct TSchemaTableSink {
    1: optional string table
    2: optional Descriptors.TNodesInfo nodes_info
}

enum TIcebergWriteMode {
    APPEND,
    // Iceberg row-delta UPDATE layout:
    //   [_file, _pos, data_col1, ..., data_colN]
    ROW_DELTA_UPDATE,
    // Iceberg row-delta mixed-operation layout:
    //   [_file, _pos, data_col1, ..., data_colN, op_code]
    ROW_DELTA_MIXED
}

// Extension point for TIcebergTableSink. DO NOT MODIFY: do not add fields
// here, and do not rename, renumber or remove it. The field numbers inside are
// allocated separately, so anything added here collides with them, and
// renaming or removing it breaks whatever fills it in. New TIcebergTableSink
// fields belong on TIcebergTableSink itself, whose remaining numbers are free.
struct TIcebergTableSinkExt {
}

struct TIcebergTableSink {
    // table location
    1: optional string location
    2: optional string file_format
    3: optional i64 target_table_id
    4: optional Types.TCompressionType compression_type
    5: optional bool is_static_partition_sink
    6: optional CloudConfiguration.TCloudConfiguration cloud_configuration
    7: optional i64 target_max_file_size
    8: optional i32 tuple_id
    9: optional string data_location
    // write mode: ROW_DELTA_UPDATE for pure UPDATE, ROW_DELTA_MIXED for MERGE-style
    // mixed routing (delete / update / insert / no-op)
    10: optional TIcebergWriteMode write_mode
    // Codec for position-delete files. `compression_type` is the codec for data
    // files. Each sink populates only the field(s) it actually writes:
    //   IcebergTableSink    (data only)   → compression_type
    //   IcebergDeleteSink   (delete only) → delete_compression_type
    //   IcebergRowDeltaSink (both)        → both
    11: optional Types.TCompressionType delete_compression_type
    12: optional TIcebergTableSinkExt ext
    // Parquet encryption info for encrypted Iceberg tables
    13: optional PlanNodes.TParquetEncryptionInfo parquet_encryption_info
    // Explicit data-file Parquet writer sizes. Unset preserves BE defaults.
    14: optional i32 parquet_page_size_bytes
    15: optional i32 parquet_dict_size_bytes
    16: optional i32 parquet_row_group_size_bytes
    // Explicit compression level for Parquet data files. Unset uses the codec default.
    17: optional i32 parquet_compression_level
    // Explicit data-page version for Parquet data files. Unset uses the BE default (v1).
    18: optional string parquet_data_page_version
    // Explicit max rows per Parquet data page. Unset uses the Arrow writer default (20000).
    19: optional i32 parquet_page_row_limit
    // Per-column Parquet compression for data files. Unset when no Iceberg
    // write.parquet.compression-codec.column.* / compression-level.column.* properties are set.
    20: optional map<string, Types.TCompressionType> parquet_column_compression_codec
    21: optional map<string, i32> parquet_column_compression_level
    // Per-column dictionary encoding for Parquet data files. Unset keeps Arrow's default (on).
    22: optional map<string, bool> parquet_column_dict_encoding_enabled
    // Per-column non-dictionary value encoding for Parquet data files. Unset keeps PLAIN fallback.
    23: optional map<string, string> parquet_column_encoding
<<<<<<< HEAD
=======
    // The declared type of each column with a DECIMAL in it. The BE fails a write of a value with more digits than it
    // allows. Unset means no check.
    24: optional map<string, Types.TTypeDesc> decimal_column_types

    // Enterprise-only fields start at 50, reserve some fields for upstream StarRocks so a sync
    // never collides on ordinals.
    // Iceberg table format version. BE selects the DV write sub-mode when >= 3.
    50: optional i32 format_version
    // Per-data-file previous deletes (old DV / position deletes) to merge into the new DV.
    51: optional list<Types.TIcebergPreviousDeleteFile> previous_delete_files
    // Row delta: the file shuffle columns, right before op_code (MIXED) or last (UPDATE). The BE hashes them in the
    // local exchange before the sink and does not write them. Unset means 0.
    52: optional i32 row_delta_file_shuffle_column_count
>>>>>>> 0ded5e65ae3... [BugFix][RB-3273] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#75799)
}

struct THiveTableSink {
    1: optional string staging_dir
    2: optional string file_format
    3: optional list<string> data_column_names
    4: optional list<string> partition_column_names
    5: optional Types.TCompressionType compression_type
    6: optional bool is_static_partition_sink
    7: optional CloudConfiguration.TCloudConfiguration cloud_configuration
    8: optional i64 target_max_file_size
    9: optional Descriptors.TTextFileDesc text_file_desc // for textfile format
    // The declared type of each data column with a DECIMAL in it. The BE fails a write of a value with more digits than
    // it allows. Unset means no check.
    10: optional map<string, Types.TTypeDesc> decimal_column_types
}

// Writes the data files of a Delta Lake INSERT. FE commits them to the Delta log.
struct TDeltaLakeTableSink {
    // Table root location. Data files are written under it, in Hive-style partition directories.
    1: optional string location
    // Columns stored in the data files, in output expression order. Partition columns are not stored.
    2: optional list<string> data_column_names
    // Partition columns, in output expression order after the data columns.
    3: optional list<string> partition_column_names
    // Data columns whose min/max/null count are returned for the Delta file statistics.
    4: optional list<string> stats_column_names
    5: optional Types.TCompressionType compression_type
    6: optional i64 target_max_file_size
    7: optional CloudConfiguration.TCloudConfiguration cloud_configuration
    // Explicit Parquet writer sizes. Unset keeps the BE defaults.
    8: optional i32 parquet_page_size_bytes
    9: optional i32 parquet_dict_size_bytes
    // Set by the FE and not read by the BE yet; reserved for spilling in the connector sink.
    10: optional i32 tuple_id
}

struct TTableFunctionTableSink {
    1: optional Descriptors.TTableFunctionTable target_table
    2: optional CloudConfiguration.TCloudConfiguration cloud_configuration
}

struct TSplitDataStreamSink {
    1: optional list<TDataStreamSink> sinks;
    2: optional list< list<TPlanFragmentDestination> > destinations;
    3: optional list<Exprs.TExpr> splitExprs;
}

enum TPaimonOverwriteMode {
    APPEND = 0,
    FULL = 1,
    STATIC = 2,
    DYNAMIC = 3
}

enum TPaimonDmlType {
    INSERT = 0,
    DELETE = 1,
    UPDATE = 2
}

// Frozen write contract. Native schema JSON retains field ids, nested nullability and
// timestamp precision that cannot be reconstructed from the scan tuple alone.
struct TPaimonTableSink {
    1: optional i64 target_table_id
    2: optional i32 tuple_id
    3: optional string location
    4: optional string table_identity
    5: optional i64 schema_id
    6: optional string schema_json
    7: optional list<string> column_names
    8: optional list<string> partition_columns
    9: optional list<string> bucket_columns
    10: optional list<string> primary_key_columns
    11: optional i32 bucket_count
    12: optional map<string, string> options
    13: optional string commit_user
    // Field 14 is reserved.
    15: optional string operation_id
    // Legacy field for compatibility with backends that predate write_mode.
    16: optional string overwrite_mode
    17: optional map<string, string> static_partition
    18: optional CloudConfiguration.TCloudConfiguration cloud_configuration
    19: optional string time_zone
    20: optional i32 writer_protocol_version
    21: optional i32 routing_bucket_slot_id
    22: optional bool bucket_routed
    23: optional TPaimonOverwriteMode write_mode
    24: optional TPaimonDmlType dml_type
}

// Extension point for TDataSink. DO NOT MODIFY: do not add fields here, and do
// not rename, renumber or remove it. The field numbers inside are allocated
// separately, so anything added here collides with them, and renaming or
// removing it breaks whatever fills it in. New TDataSink fields belong on
// TDataSink itself, whose remaining numbers are free.
struct TDataSinkExt {
}

struct TDataSink {
  1: required TDataSinkType type
  2: optional TDataStreamSink stream_sink
  3: optional TResultSink result_sink
  5: optional TMysqlTableSink mysql_table_sink
  6: optional TExportSink export_sink
  7: optional TOlapTableSink olap_table_sink
  8: optional TMemoryScratchSink memory_scratch_sink
  9: optional TMultiCastDataStreamSink multi_cast_stream_sink
  10: optional TSchemaTableSink schema_table_sink
  11: optional TIcebergTableSink iceberg_table_sink
  12: optional THiveTableSink hive_table_sink
  13: optional TTableFunctionTableSink table_function_table_sink
  14: optional TDictionaryCacheSink dictionary_cache_sink
  15: optional list<TDataSink> multi_olap_table_sinks
  16: optional i64 sink_id
  17: optional TSplitDataStreamSink split_stream_sink
  18: optional TDataSinkExt ext
  19: optional TPaimonTableSink paimon_table_sink
  20: optional TDeltaLakeTableSink delta_lake_table_sink
}
