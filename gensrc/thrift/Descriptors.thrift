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
//   https://github.com/apache/incubator-doris/blob/master/gensrc/thrift/Descriptors.thrift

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

include "Types.thrift"
include "Exprs.thrift"

enum TRowPositionType {
    ICEBERG_V3_ROW_POSITION,
    OLAP_ROW_POSITION,
    LAKE_ROW_POSITION,
    LANCE_ROW_POSITION,
}

// used to describe row position for different tables
struct TRowPositionDescriptor {
    1: optional TRowPositionType row_position_type;
    // which node used to do fetch operation
    2: optional Types.TSlotId row_source_slot;
    3: optional list<Types.TSlotId> fetch_ref_slots;
    4: optional list<Types.TSlotId> lookup_ref_slots;
    5: optional i32 scan_node_id;
}

struct TSlotDescriptor {
  1: optional Types.TSlotId id
  2: optional Types.TTupleId parent
  3: optional Types.TTypeDesc slotType
  4: optional i32 columnPos   // Deprecated
  5: optional i32 byteOffset  // Deprecated
  6: optional i32 nullIndicatorByte = 0 // Deprecated
  7: optional i32 nullIndicatorBit = -1 // Deprecated
  8: optional string colName;
  9: optional i32 slotIdx // Deprecated
  10: optional bool isMaterialized // Deprecated
  11: optional bool isOutputColumn // Deprecated
  12: optional bool isNullable // replace nullIndicatorBit & nullIndicatorByte
  13: optional i32 col_unique_id = -1
  // col_physical_name is used to store the physical name of the column in the storage layer.
  // for example, the physical name of a column in a parquet file.
  // used in delta lake column mapping name mode
  14: optional string col_physical_name
  15: optional bool is_virtual_column = false
}

struct TTupleDescriptor {
  1: optional Types.TTupleId id
  2: optional i32 byteSize // Deprecated
  3: optional i32 numNullBytes // Deprecated
  4: optional Types.TTableId tableId
  5: optional i32 numNullSlots // Deprecated
}

enum THdfsFileFormat {
  TEXT = 0,
  LZO_TEXT = 1, // Deprecated
  RC_FILE = 2,
  // THdfsFileFormat is only used to represent FileFormat, not SerializeFormat,
  // so there is no need to split it into RC_BINARY and RC_TEXT.
  RC_TEXT = 3, // Deprecated
  AVRO = 4,
  PARQUET = 5,
  ORC = 6,
  SEQUENCE_FILE = 7,
  LANCE = 8,

  UNKNOWN = 100
}

// Text file desc
struct TTextFileDesc {
    // property 'field.delim'
    1: optional string  field_delim

    // property 'line.delim'
    2: optional string line_delim

    // property 'collection.delim' 
    3: optional string collection_delim

    // property 'mapkey.delim'
    4: optional string mapkey_delim

    // compression type.
    5: optional Types.TCompressionType compression_type;

    // specifies whether to remove white space from fields
    6: optional bool trim_space

    // enclose character
    7: optional i8 enclose
    
    // escape character
    8: optional i8 escape

    9: optional i32 skip_header_line_count
}

// NOTE: enum values are assigned explicitly on purpose.
// Under implicit numbering, inserting a member anywhere but the end silently
// shifts the value of every member after it, which breaks the wire format
// between mixed-version processes. Explicit values make such an insertion a
// no-op for existing members.
// Rules for this enum:
//   - append new members with the next free value; never renumber or reuse one;
//   - values >= 300 are reserved for extension fields and must not be used here.
enum TSchemaTableType {
    SCH_AUTHORS= 0,
    SCH_CHARSETS = 1,
    SCH_COLLATIONS = 2,
    SCH_COLLATION_CHARACTER_SET_APPLICABILITY = 3,
    SCH_COLUMNS = 4,
    SCH_COLUMN_PRIVILEGES = 5,
    SCH_CREATE_TABLE = 6,
    SCH_ENGINES = 7,
    SCH_EVENTS = 8,
    SCH_FILES = 9,
    SCH_GLOBAL_STATUS = 10,
    SCH_GLOBAL_VARIABLES = 11,
    SCH_KEY_COLUMN_USAGE = 12,
    SCH_MATERIALIZED_VIEWS = 13,
    SCH_OPEN_TABLES = 14,
    SCH_PARTITIONS = 15,
    SCH_PLUGINS = 16,
    SCH_PROCESSLIST = 17,
    SCH_PROFILES = 18,
    SCH_REFERENTIAL_CONSTRAINTS = 19,
    SCH_PROCEDURES = 20,
    SCH_SCHEMATA = 21,
    SCH_SCHEMA_PRIVILEGES = 22,
    SCH_SESSION_STATUS = 23,
    SCH_SESSION_VARIABLES = 24,
    SCH_STATISTICS = 25,
    SCH_STATUS = 26,
    SCH_TABLES = 27,
    SCH_TABLES_CONFIG = 28,
    SCH_TABLE_CONSTRAINTS = 29,
    SCH_TABLE_NAMES = 30,
    SCH_TABLE_PRIVILEGES = 31,
    SCH_TRIGGERS = 32,
    SCH_USER_PRIVILEGES = 33,
    SCH_VARIABLES = 34,
    SCH_VIEWS = 35,
    SCH_TASKS = 36,
    SCH_TASK_RUNS = 37,
    SCH_VERBOSE_SESSION_VARIABLES = 38,
    SCH_BE_TABLETS = 39,
    SCH_BE_METRICS = 40,
    SCH_BE_TXNS = 41,
    SCH_BE_CONFIGS = 42,
    SCH_LOADS = 43,
    SCH_LOAD_TRACKING_LOGS = 44,
    SCH_FE_TABLET_SCHEDULES = 45,
    SCH_BE_COMPACTIONS = 46,
    SCH_BE_THREADS = 47,
    SCH_BE_LOGS = 48,
    SCH_BE_BVARS = 49,
    SCH_BE_CLOUD_NATIVE_COMPACTIONS = 50,

    STARROCKS_ROLE_EDGES = 51,
    STARROCKS_GRANT_TO_ROLES = 52,
    STARROCKS_GRANT_TO_USERS = 53,
    SCH_ROUTINE_LOAD_JOBS = 54,
    SCH_STREAM_LOADS = 55,
    SCH_PIPE_FILES = 56,
    SCH_PIPES = 57,
    SCH_FE_METRICS = 58,
    STARROCKS_OBJECT_DEPENDENCIES = 59,
    SYS_FE_LOCKS = 60,
    SYS_FE_MEMORY_USAGE = 61,
    SCH_PARTITIONS_META = 62,
    SCH_BE_DATACACHE_METRICS = 63,
    SCH_TEMP_TABLES = 64,
    
    SCH_COLUMN_STATS_USAGE = 65,
    SCH_ANALYZE_STATUS = 66,

    SCH_CLUSTER_SNAPSHOTS = 67,
    SCH_CLUSTER_SNAPSHOT_JOBS = 68,

    SCH_KEYWORDS = 69,
    SCH_APPLICABLE_ROLES = 70,

    SCH_WAREHOUSE_METRICS = 71,
    SCH_WAREHOUSE_QUERIES = 72,

    SCH_TABLET_RESHARD_JOBS = 73,
    SCH_RECYCLEBIN_CATALOGS = 74,

    SCH_FE_THREADS = 75,

    SCH_BE_TABLET_WRITE_LOG = 76,

    SCH_MATERIALIZED_VIEW_REFRESH_JOBS = 77
    // Value 78 is reserved (allocated separately for extensions). Next value must start at 79.
}

enum THdfsCompression {
  NONE,
  DEFAULT,
  GZIP,
  DEFLATE,
  BZIP2,
  SNAPPY,
  SNAPPY_BLOCKED // Used by sequence and rc files but not stored in the metadata.
}

enum TIndexType {
  BITMAP,
  GIN,
  NGRAMBF,
  VECTOR,
  // Plain (non-ngram) bloom filter. Used as a fast-path thrift tag for the
  // lake ADD INDEX IDG flow to carry plain-BF build requests; no TabletIndex
  // object is created on the FE side for plain BF (source of truth is the
  // column-level is_bf_column flag driven by the `bloom_filter_columns`
  // table property).
  BLOOM_FILTER,
}

// Not define UNKNOWN type for better compatibility with
// DistributionInfo.DistributionInfoType definition
enum TOlapTableDistributionType {
    HASH,
    RANDOM,
    RANGE,
}

// Mapping from names defined by Avro to the enum.
// We permit gzip and bzip2 in addition.
const map<string, THdfsCompression> COMPRESSION_MAP = {
  "": THdfsCompression.NONE,
  "none": THdfsCompression.NONE,
  "deflate": THdfsCompression.DEFAULT,
  "gzip": THdfsCompression.GZIP,
  "bzip2": THdfsCompression.BZIP2,
  "snappy": THdfsCompression.SNAPPY
}

struct TColumn {                                                                                      
    1: required string column_name          
    // Deprecated, use |index_len| and |type_desc| instead.                                           
    // TColumnType is too simple to represent complex types, e.g, array.
    2: optional Types.TColumnType column_type      
    3: optional Types.TAggregationType aggregation_type
    4: optional bool is_key                      
    5: optional bool is_allow_null                                                                    
    6: optional string default_value               
    7: optional bool is_bloom_filter_column     
    8: optional Exprs.TExpr define_expr 
    9: optional bool is_auto_increment
    10: optional i32 col_unique_id  = -1
    11: optional bool has_bitmap_index = false
    12: optional Types.TAggStateDesc agg_state_desc
    // column-level compression dictionary (a ZSTD dictionary) (per-column enable flag).
    13: optional bool use_zstd_compression = false
    // Data page size for this column, in bytes. 0 / unset keeps the BE default
    // (config::data_page_size). The page is the unit of decompression, so the size
    // that pays off depends on the column's row length; see the
    // zstd_compression_columns table property.
    14: optional i32 zstd_compression_page_size = 0
                                                                                                      
    // How many bytes used for short key index encoding.
    // For fixed-length column, this value may be ignored by BE when creating a tablet.
    20: optional i32 index_len                 
    // column type. If this field is set, the |column_type| will be ignored.
    21: optional Types.TTypeDesc type_desc
    // Default value expression for complex types (array/map/struct).
    // If set, BE will evaluate this expression and convert to JSON string for storage.
    // For simple types, use |default_value| (field 6) instead.
    22: optional Exprs.TExpr default_expr
}

// Key information for locating a specific table schema version.
struct TTableSchemaKey {
  1: optional i64 db_id
  2: optional i64 table_id
  3: optional i64 schema_id
}

struct TOlapTableTablet {
    1: optional i64 id // tablet id
    2: optional Types.TTabletRange range
}

struct TOlapTableIndexTablets {
    // Because multiple versions of a materialized index cannot be loaded simultaneously,
    // the `index id` is set to the `index meta id`.
    1: required i64 index_id
    2: required list<i64> tablet_ids
    3: optional list<TOlapTableTablet> tablets
}

// its a closed-open range
struct TOlapTablePartition {
    1: required i64 id
    // deprecated, use 'start_keys' and 'end_keys' instead
    2: optional Exprs.TExprNode start_key
    3: optional Exprs.TExprNode end_key

    // Deprecated, different indexes could have different buckets
    4: optional i32 deprecated_num_buckets = 0

    5: required list<TOlapTableIndexTablets> indexes

    6: optional list<Exprs.TExprNode> start_keys
    7: optional list<Exprs.TExprNode> end_keys

    8: optional list<list<Exprs.TExprNode>> in_keys
    // for automatic partition
    9: optional bool is_shadow_partition = false
}

struct TOlapTablePartitionParam {
    1: required i64 db_id
    2: required i64 table_id
    3: required i64 version

    // used to split a logical table to multiple paritions
    // deprecated, use 'partition_columns' instead
    4: optional string partition_column

    // used to split a partition to multiple tablets
    5: optional list<string> distributed_columns

    // partitions
    6: required list<TOlapTablePartition> partitions

    7: optional list<string> partition_columns
    8: optional list<Exprs.TExpr> partition_exprs

    9: optional bool enable_automatic_partition

    10: optional TOlapTableDistributionType distribution_type
}

struct TOlapTableColumnParam {
    1: required list<TColumn> columns
    2: required list<i32> sort_key_uid
    3: required i32 short_key_column_count
}

// Table-level flat JSON settings (the flat_json.* table properties). Defined here rather than in
// AgentService.thrift because DataSinks.thrift carries it on TOlapTableSink and AgentService.thrift
// already includes DataSinks.thrift through InternalService.thrift.
struct TFlatJsonConfig {
    1: optional bool flat_json_enable;
    2: optional double flat_json_null_factor;
    3: optional double flat_json_sparsity_factor;
    4: optional i64 flat_json_column_max;
    5: optional i64 version;

    // Enterprise-only fields start at 50, reserve some fields for upstream StarRocks so a sync
    // never collides on ordinals.
    // flat_json.zero.null.slots: write zeros into the value slots of the NULL rows of flat JSON sub-columns
    // wherever they hold anything else. Unset means false.
    50: optional bool zero_null_slots;
}

struct TOlapTableIndexSchema {
    // Because multiple versions of a materialized index cannot be loaded simultaneously,
    // the `id` is set to the `index meta id`.
    1: required i64 id
    2: required list<string> columns
    3: required i32 schema_hash
    4: optional TOlapTableColumnParam column_param
    5: optional Exprs.TExpr where_clause
    6: optional i64 schema_id // schema id
    7: optional map<string, string> column_to_expr_value
    8: optional bool is_shadow
    // Per-index distribution routing expressions (slot/cast/literal trees), evaluated
    // at the sink SENDER to pick the destination tablet for this index. Mirrors
    // TOlapTablePartitionParam.partition_exprs. When unset, the sink falls back to the
    // partition-level `distributed_columns` routing (default for all existing loads).
    // An explicitly EMPTY list means "single tablet, do not route" (degenerate K=1).
    9: optional list<Exprs.TExpr> distributed_exprs
}

struct TOlapTableSchemaParam {
    1: required i64 db_id
    2: required i64 table_id
    3: required i64 version

    // Logical columns, contain all column that in logical table
    4: required list<TSlotDescriptor> slot_descs
    5: required TTupleDescriptor tuple_desc
    6: required list<TOlapTableIndexSchema> indexes
}

struct TOlapTableIndex {
  1: optional string index_name
  2: optional list<string> columns
  3: optional TIndexType index_type
  4: optional string comment
  5: optional i64 index_id

  // for standalone index
  // critical common properties
  6: optional map<string, string> common_properties

  // properties to affect index building
  7: optional map<string, string> index_properties

  // default properties to affect index searching, can rewrite them through hint
  8: optional map<string, string> search_properties

  // properties that are different from the above three
  9: optional map<string, string> extra_properties
}

struct TTabletLocation {
    1: required i64 tablet_id
    2: required list<i64> node_ids
}

struct TOlapTableLocationParam {
    1: required i64 db_id
    2: required i64 table_id
    3: required i64 version
    4: required list<TTabletLocation> tablets
}

struct TNodeInfo {
    1: required i64 id
    2: required i64 option
    3: required string host
    // used to transfer data between nodes
    4: required i32 async_internal_port
}

struct TNodesInfo {
    1: required i64 version
    2: required list<TNodeInfo> nodes
}

struct TOlapTable {
    1: required string tableName
}

struct TMySQLTable {
  1: required string host
  2: required string port
  3: required string user
  4: required string passwd
  5: required string db
  6: required string table
}

struct TEsTable {
}

struct TSchemaTable {
  1: required TSchemaTableType tableType
}

struct TBrokerTable {
}

// Represents an HDFS partition's location in a compressed format.
struct THdfsPartitionLocation {
    // Index of THdfsTable.partition_prefixes.
    // -1 if this location has not been compressed.
    1: optional i32 prefix_index = -1

    // 'suffix' is the rest of the partition location.
    // prefix + suffix = partition path 
    2: optional string suffix
}

struct THdfsPartition {
    1: optional THdfsFileFormat file_format

    // Literal expressions
    2: optional list<Exprs.TExpr> partition_key_exprs

    // Represents an HDFS partition's location in a compressed format.
    3: optional THdfsPartitionLocation location
}

struct THdfsTable {
    // Hdfs table base dir
    1: optional string hdfs_base_dir

    // Schema columns, except partition columns
    2: optional list<TColumn> columns

    // Partition columns
    3: optional list<TColumn> partition_columns

    // Map from partition id to partition metadata.
    4: optional map<i64, THdfsPartition> partitions

    // The prefixes of locations of partitions in this table
    5: optional list<string> partition_prefixes

    // hive table hive_column_names
    6: optional string hive_column_names

    // hive table hive_column_types
    7: optional string hive_column_types

    // hive table input_format
    8: optional string input_format

    // hive table serde_lib
    9: optional string serde_lib

    // hive table serde properties
    10: optional map<string, string> serde_properties

    // timezone
    11: optional string time_zone

    // resolved Avro reader schema json from avro.schema.literal/url
    12: optional string avro_schema_json
}

struct TFileTable {
    // File table base dir
    1: optional string location

    // Schema columns
    2: optional list<TColumn> columns

    3: optional string hive_column_names

    4: optional string hive_column_types

    5: optional string input_format

    6: optional string serde_lib

    // timezone
    7: optional string time_zone
}

struct TTableFunctionTable {
    // Table Function Table's file dir 
    1: optional string path 

    // Schema columns
    2: optional list<TColumn> columns

    // File format
    3: optional string file_format;

    // Compression type
    4: optional Types.TCompressionType compression_type

    // Partition column ids, set if partition_by used in table function
    5: optional list<i32> partition_column_ids

    // Write single file
    6: optional bool write_single_file

    7: optional i64 target_max_file_size

    8: optional string csv_row_delimiter

    9: optional string csv_column_seperator

    10: optional bool parquet_use_legacy_encoding
    11: optional Types.TParquetOptions parquet_options

    12: optional bool csv_include_header

    // enclose character for CSV unload. When set, all non-NULL field values are
    // wrapped with this character; occurrences of the enclose character (and the
    // escape character itself) within field content are escaped using csv_escape.
    13: optional i8 csv_enclose

    // escape character for CSV unload. Used together with csv_enclose.
    14: optional i8 csv_escape

    // Enterprise-only fields start at 300, reserve some fields for upstream StarRocks so a sync
    // never collides on ordinals.

    // User-chosen start of the unloaded file names, used instead of the query id. Files are named
    // {file_name_prefix}{seq}.{ext} when write_single_file is set, and
    // {file_name_prefix}{be_number}_{driver_id}_{seq}.{ext} otherwise.
    300: optional string file_name_prefix

    // Set with file_name_prefix when the unload may replace files that already have its names: the
    // writers then truncate an existing file instead of failing on it.
    301: optional bool allow_overwrite
}

// External Iceberg schema identity, not a native StarRocks SQL type.
enum TIcebergGeoKind {
    UNKNOWN = 0,
    GEOGRAPHY = 1,
    GEOMETRY = 2
}

// CRS and edge algorithm retain the source vocabulary as strings.
struct TIcebergGeoMetadata {
    1: optional TIcebergGeoKind kind
    2: optional string crs
    3: optional string edge_algorithm
}

struct TIcebergSchemaField {
    // Refer to field id in iceberg schema
    1: optional i32 field_id

    // Refer to field name
    2: optional string name

    // Mirrors Types.NestedField#isOptional(). Unset means optional: never enforce
    // NOT NULL without an explicit signal from the Iceberg schema.
    3: optional bool is_optional

    // You can fill other field properties here if you needed
    // .......

    4: optional TIcebergGeoMetadata geo_metadata

    // Iceberg initial-default of the field as a string BE parses with the field's type. Readers use it for a
    // struct subfield missing from a data file; top-level columns use TColumn.default_value instead.
    5: optional string initial_default

    // Names the field may have in data files without field ids, from the table's schema.name-mapping.default
    // (all names kept across renames). Readers resolve such files by these names instead of the current name.
    6: optional list<string> mapped_names

    // True for Iceberg timestamptz (TimestampType.withZone()) fields so writers encode values in UTC
    // and set Parquet TimestampLogicalType.isAdjustedToUTC=true. Unset/false preserves wall-clock encoding.
    7: optional bool is_adjusted_to_utc

    // Children fields for struct, map and list(array)
    100: optional list<TIcebergSchemaField> children
}

struct TIcebergSchema {
    1: optional list<TIcebergSchemaField> fields
}

struct TPartitionMap {
    1: optional map<i64, THdfsPartition> partitions
}

struct TCompressedPartitionMap {
    1: optional i32 original_len
    2: optional i32 compressed_len
    3: optional string compressed_serialized_partitions
}

struct TIcebergPartitionInfo {
    1: optional string source_column_name
    2: optional string partition_column_name
    3: optional string transform_expr
    4: optional Exprs.TExpr partition_expr
}

struct TSortOrder {
    1: optional list<i32> sort_key_idxes
    2: optional list<bool> is_ascs;
    3: optional list<bool> is_null_firsts;
}

struct TIcebergTable {
    // table location
    1: optional string location

    // Schema columns, except partition columns
    2: optional list<TColumn> columns

    // Iceberg schema, used to support schema evolution
    3: optional TIcebergSchema iceberg_schema

    // partition column names
    4: optional list<string> partition_column_names //Deprecated, move to TIcebergPartitionInfo

    // partition map may be very big, serialize costs too much, just use serialized byte[]
    5: optional TCompressedPartitionMap compressed_partitions

    // if serialize partition info throws exception, then use unserialized partitions
    6: optional map<i64, THdfsPartition> partitions

    // Iceberg equality delete schema, used to support schema evolution
    7: optional TIcebergSchema iceberg_equal_delete_schema

    8: optional list<TIcebergPartitionInfo> partition_info

    // Iceberg sort order, used to sort data before writing to Iceberg
    9: optional TSortOrder sort_order
}

struct THudiTable {
    // table location
    1: optional string location

    // Schema columns, except partition columns
    2: optional list<TColumn> columns

    // Partition columns
    3: optional list<TColumn> partition_columns

    // Map from partition id to partition metadata.
    4: optional map<i64, THdfsPartition> partitions

    // The prefixes of locations of partitions in this table
    5: optional list<string> partition_prefixes

    // hudi table instant time
    6: optional string instant_time

    // hudi table hive_column_names
    7: optional string hive_column_names

    // hudi table hive_column_types
    8: optional string hive_column_types

    // hudi table input_format
    9: optional string input_format

    // hudi table serde_lib
    10: optional string serde_lib

    // timezone
    11: optional string time_zone
}

struct TPaimonTable {
    // paimon table options
    1: optional string paimon_options
    // paimon table
    2: optional string paimon_native_table

    // timezone
    3: optional string time_zone

    // reuse iceberg schema here, used to support schema evolution
    4: optional TIcebergSchema paimon_schema

    // Paimon table base path used by the C++ native reader
    5: optional string paimon_table_path

    // Paimon TableSchema serialized as JSON at planning time
    6: optional string paimon_table_schema_json
}

struct TFlussTable {
    // Encoded scan-time configuration. FE merges catalog-level options and table properties;
    // BE forwards this to the Java reader for Fluss connection and lake-source setup.
    1: optional string runtime_conf

    // timezone
    2: optional string time_zone

    // StarRocks catalog name, used by BE Java reader to reuse Fluss connections.
    3: optional string catalog_name
}

struct TDeltaLakeTable {
    // table location
    1: optional string location

    // Schema columns, except partition columns
    2: optional list<TColumn> columns

    // Partition columns
    3: optional list<TColumn> partition_columns

    // Map from partition id to partition metadata.
    4: optional map<i64, THdfsPartition> partitions

    // The prefixes of locations of partitions in this table
    5: optional list<string> partition_prefixes
}

struct TJDBCTable {
    1: optional string jdbc_driver_name
    2: optional string jdbc_driver_url
    3: optional string jdbc_driver_checksum
    4: optional string jdbc_driver_class
    5: optional string jdbc_url
    6: optional string jdbc_table
    7: optional string jdbc_user
    8: optional string jdbc_passwd
}

struct TLanceTable {
  1: optional string lance_dataset_uri
  // Dataset snapshot used for both schema discovery and every scan in the query.
  2: optional i64 lance_dataset_version
}

// "Union" of all table types.
struct TTableDescriptor {
  1: required Types.TTableId id
  2: required Types.TTableType tableType
  3: required i32 numCols
  4: required i32 numClusteringCols

  // Unqualified name of table
  7: required string tableName;

  // Name of the database that the table belongs to
  8: required string dbName;
  10: optional TMySQLTable mysqlTable
  11: optional TOlapTable olapTable
  12: optional TSchemaTable schemaTable
  14: optional TBrokerTable BrokerTable
  15: optional TEsTable esTable
  16: optional TJDBCTable jdbcTable

  // Hdfs Table schema
  30: optional THdfsTable hdfsTable

  // Iceberg Table schema
  31: optional TIcebergTable icebergTable

  // Hudi Table schema
  32: optional THudiTable hudiTable

  // Delta Lake schema
  33: optional TDeltaLakeTable deltaLakeTable

  // File Table
  34: optional TFileTable fileTable

  // Table Function Table
  35: optional TTableFunctionTable tableFunctionTable

  // Paimon Table schema
  36: optional TPaimonTable paimonTable

  // Lance Table
  37: optional TLanceTable lanceTable

  // Fluss Table schema
  38: optional TFlussTable flussTable
}

struct TDescriptorTable {
  1: optional list<TSlotDescriptor> slotDescriptors;
  2: required list<TTupleDescriptor> tupleDescriptors;

  // all table descriptors referenced by tupleDescriptors
  3: optional list<TTableDescriptor> tableDescriptors;
  4: optional bool is_cached;
}

// Describe route info of a Olap Table
struct TOlapTableRouteInfo {
  1: optional TOlapTableSchemaParam schema
  2: optional TOlapTablePartitionParam partition
  3: optional TOlapTableLocationParam location
  5: optional i32 num_replicas
  6: optional string db_name
  7: optional string table_name
  8: optional TNodesInfo nodes_info
  9: optional Types.TKeysType keys_type
}

enum TIMTType {
  OLAP_TABLE,
  ROWSTORE_TABLE, // Not implemented
}

struct TIMTDescriptor {
  1: optional TIMTType imt_type
  2: optional TOlapTableRouteInfo olap_table
  3: optional bool need_maintain // Not implemented

  // For maintained IMT, some extra information are necessary
  11: optional Types.TUniqueId load_id
  12: optional i64 txn_id
}
