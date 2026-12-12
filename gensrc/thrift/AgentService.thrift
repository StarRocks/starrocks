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
//   https://github.com/apache/incubator-doris/blob/master/gensrc/thrift/AgentService.thrift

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

include "Status.thrift"
include "Types.thrift"
include "InternalService.thrift"
include "PlanNodes.thrift"
include "Descriptors.thrift"
include "Exprs.thrift"

struct TTabletSchema {
    1: required i16 short_key_column_count
    2: required Types.TSchemaHash schema_hash
    3: required Types.TKeysType keys_type
    4: required Types.TStorageType storage_type
    5: required list<Descriptors.TColumn> columns
    6: optional double bloom_filter_fpp
    7: optional list<Descriptors.TOlapTableIndex> indexes
    8: optional bool is_in_memory // Deprecated
    9: optional i64 id;
    10: optional list<i32> sort_key_idxes
    11: optional list<i32> sort_key_unique_ids
    12: optional i32 schema_version;
    13: optional Types.TCompressionType compression_type = Types.TCompressionType.LZ4_FRAME
    14: optional i32 compression_level = -1;
    15: optional Types.TPrimaryKeyEncodingType primary_key_encoding_type;
}

// this enum stands for different storage format in src_backends
// V1 for Segment-V1
// V2 for Segment-V2
enum TStorageFormat { //Deprecated
    DEFAULT,
    V1,
    V2
}

enum TTabletType {
    TABLET_TYPE_DISK = 0,
    TABLET_TYPE_MEMORY = 1,
    TABLET_TYPE_LAKE = 2
}

struct TBinlogConfig {
    // Version of the configuration, and FE should deliver it to
    // the BE when executing 'ALTER TABLE'. The configuration with
    // a higher version can override that with a lower version.
    1: optional i64 version;
    2: optional bool binlog_enable;
    3: optional i64 binlog_ttl_second;
    4: optional i64 binlog_max_size;
}

// If you want to add types,
// don't forget to also add type to PersistentIndexTypePB
enum TPersistentIndexType {
    LOCAL = 0
    CLOUD_NATIVE = 1
}

enum TCompactionStrategy {
    DEFAULT = 0
    REAL_TIME = 1
}

// Extension point for TCreateTabletReq. DO NOT MODIFY: do not add fields here,
// and do not rename, renumber or remove it. The field numbers inside are
// allocated separately, so anything added here collides with them, and
// renaming or removing it breaks whatever fills it in. New TCreateTabletReq
// fields belong on TCreateTabletReq itself, whose remaining numbers are free.
struct TCreateTabletReqExt {
}

struct TCreateTabletReq {
    1: required Types.TTabletId tablet_id
    2: required TTabletSchema tablet_schema
    3: optional Types.TVersion version
    4: optional Types.TVersionHash version_hash // Deprecated
    5: optional Types.TStorageMedium storage_medium
    6: optional bool in_restore_mode
    // this new tablet should be colocate with base tablet
    7: optional Types.TTabletId base_tablet_id
    8: optional Types.TSchemaHash base_schema_hash
    9: optional i64 table_id
    10: optional i64 partition_id
    // used to find the primary replica among tablet's replicas
    // replica with the largest term is primary replica
    11: optional i64 allocation_term
    // indicate whether this tablet is a compute storage split mode, we call it "eco mode"
    12: optional bool is_eco_mode
    13: optional TStorageFormat storage_format //Deprecated
    14: optional TTabletType tablet_type
    15: optional bool enable_persistent_index
    16: optional Types.TCompressionType compression_type = Types.TCompressionType.LZ4_FRAME
    17: optional TBinlogConfig binlog_config;
    18: optional TPersistentIndexType persistent_index_type;
    19: optional i32 primary_index_cache_expire_sec;
    // Whether or not need to create a separate file to hold schema information.
    20: optional bool create_schema_file = true;
    21: optional i32 compression_level = -1;
    // Where BE writes the version-1 (initial) tablet metadata of a shared-data tablet.
    //   true:  as the partition-shared initial metadata object, a plain TabletMetadataPB named after
    //          tablet id 0 (meta/0000000000000000_0000000000000001.meta) in the partition's metadata
    //          path. FE sends this one request on behalf of every tablet of the physical partition, and
    //          each of them resolves its version 1 from that object.
    //   false: under the tablet's own id, as usual. FE sends one request per tablet.
    // FE sets it to true only if all of these hold, and to false in every other case:
    //   - the table is cloud-native and its `file_bundling` property is true;
    //   - the table is not range-distributed, since the shared object carries a single tablet range;
    //   - FE is creating the tablets of physical partitions (CREATE TABLE, ADD PARTITION, automatic
    //     partition creation, TRUNCATE TABLE, INSERT OVERWRITE and the like, or the version-1 backfill
    //     after light_weight_tablet_creation is turned off), and the partition has a single index,
    //     since the object name carries no index id.
    // Rollup, schema-change and other alter jobs always send false, so a new index never overwrites
    // the base index's shared object. With light_weight_tablet_creation on, FE sends no create request
    // at all. The FE config lake_enable_tablet_creation_optimization is retired and no longer affects
    // this field; while it existed, an FE with it on also sent true for tables without `file_bundling`.
    22: optional bool enable_tablet_creation_optimization = false;
    // The timeout FE will wait for the tablet to be created.
    23: optional i64 timeout_ms = -1;
    // Global transaction id
    24: optional i64 gtid = 0;
    25: optional Descriptors.TFlatJsonConfig flat_json_config;
    26: optional TCompactionStrategy compaction_strategy;
    27: optional Types.TTabletRange range;
    // Id 29 is occupied by a downstream distribution.
    30: optional bool enable_primary_index_memory_saving;

    // New fields should be added above this comment.
    // NOTE: If you add a new field here that ends up in tablet metadata,
    // also update TCloudTabletMeta in FrontendService.thrift to keep the two paths in sync.
    28: optional TCreateTabletReqExt ext
}

struct TDropTabletReq {
    1: required Types.TTabletId tablet_id
    2: optional Types.TSchemaHash schema_hash
    3: optional bool force
}

struct TAlterTabletReq {
    1: required Types.TTabletId base_tablet_id
    2: required Types.TSchemaHash base_schema_hash
    3: required TCreateTabletReq new_tablet_req
}

struct TAlterTabletMaterializedColumnReq {
    1: optional InternalService.TQueryGlobals query_globals
    2: optional InternalService.TQueryOptions query_options
    3: optional map<i32, Exprs.TExpr> mc_exprs
}

enum TAlterJobType {
    ROLLUP = 0,
    SCHEMA_CHANGE = 1,
    DECOMMISSION_BACKEND = 2
}

struct TAlterMaterializedViewParam {
    1: required string column_name
    2: optional string origin_column_name
    3: optional Exprs.TExpr mv_expr
}

// This v2 request will replace the old TAlterTabletReq.
// TAlterTabletReq should be deprecated after new alter job process merged.
struct TAlterTabletReqV2 {
    1: required Types.TTabletId base_tablet_id
    2: required Types.TTabletId new_tablet_id
    3: required Types.TSchemaHash base_schema_hash
    4: required Types.TSchemaHash new_schema_hash
    // version of data which this alter task should transform
    5: optional Types.TVersion alter_version
    7: optional list<TAlterMaterializedViewParam> materialized_view_params
    8: optional TTabletType tablet_type
    9: optional i64 txn_id
    10: optional TAlterTabletMaterializedColumnReq materialized_column_req
    11: optional i64 job_id
    12: optional InternalService.TQueryGlobals query_globals
    13: optional InternalService.TQueryOptions query_options
    // This field is used for shared-nothing fast schema evolution, and shared-data use base_tablet_read_schema instead.
    14: optional list<Descriptors.TColumn> columns
    // synchronized materialized view parameters
    15: optional TAlterJobType alter_job_type = TAlterJobType.SCHEMA_CHANGE
    16: optional Descriptors.TDescriptorTable desc_tbl
    17: optional Exprs.TExpr where_expr
    18: optional list<string> base_table_column_names 
    // Schema from FE catalog for reading data from base tablet in shared-data. This may be newer than the schema stored
    // in tablet metadata in Fast Schema Evolution v2 scenario. Must use this schema to read data, otherwise correctness
    // issues may occur. Why shared-data doesn't reuse the 'columns' field from shared-nothing:
    // 1. shared-nothing only sends columns, requiring BE to construct complete schema (complex, not extensible).
    //    For example, shared-nothing assumes adding key columns won't trigger fast schema evolution,
    //    so BE won't rebuild sort key when constructing schema. This would cause issues in shared-data,
    //    where fast schema evolution supports adding key columns, requiring complete schema info.
    // 2. In shared-data's original fast schema evolution (non-v2), columns were meaningless since FE catalog
    //    schema matches tablet metadata schema. base_tablet_read_schema can directly replace columns;
    //    old BE will fall back to tablet metadata schema if columns are missing, with no compatibility impact.
    19: optional TTabletSchema base_tablet_read_schema

    // ADD INDEX fast-path (lake-only). When true, BE skips data rewrite and
    // builds indexes into standalone .idx files (Index Delta Group). The
    // indexes_to_add list carries the new TabletIndex entries to build.
    // A BE that does not recognize this field runs the request as a regular
    // schema change, and because the fast path sends base_tablet_id ==
    // new_tablet_id that rewrites the tablet into itself and duplicates its
    // rows. FE therefore sends it only to nodes reporting
    // TBackendInfo.support_lake_index_fast_path. Same for only_drop_index.
    20: optional bool only_add_index
    21: optional list<Descriptors.TOlapTableIndex> indexes_to_add

    // DROP INDEX fast-path (lake-only). When true, BE writes a logical
    // tombstone into IDG metadata; physical .idx file cleanup happens at
    // compaction time.
    22: optional bool only_drop_index
    23: optional list<TDropIndexInfo> drop_indexes

    // New schema id/version FE allocated for the lake ADD INDEX fast path. BE
    // stamps them onto the tablet metadata schema (via OpAddIndex) so all by-id
    // schema caches miss and future loads / compaction build the new index.
    24: optional i64 new_index_schema_id
    25: optional i64 new_index_schema_version
}

// One index removal request used by the DROP INDEX fast-path.
struct TDropIndexInfo {
    1: optional i64 index_id
    2: optional i32 col_unique_id
    3: optional Descriptors.TIndexType index_type
}

struct TClusterInfo {
    1: required string user
    2: required string password
}

struct TPushReq {
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
    3: required Types.TVersion version
    4: required Types.TVersionHash version_hash // Deprecated
    5: required i64 timeout
    6: required Types.TPushType push_type
    7: optional string http_file_path
    8: optional i64 http_file_size
    9: optional list<InternalService.TCondition> delete_conditions
    10: optional bool need_decompress
    // for real time load
    11: optional Types.TTransactionId transaction_id
    12: optional Types.TPartitionId partition_id
    // fe should inform be that this request is running during schema change
    // be should write two files
    13: optional bool is_schema_changing
    // 14 and 15 are used by spark load
    14: optional PlanNodes.TBrokerScanRange broker_scan_range
    15: optional Descriptors.TDescriptorTable desc_tbl
    16: optional list<Descriptors.TColumn> columns_desc

    30: optional bool use_vectorized
    // 31 are used by spark load
    31: optional string timezone

    32: optional TTabletType tablet_type
}

struct TCloneReq {
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
    3: required list<Types.TBackend> src_backends
    4: optional Types.TStorageMedium storage_medium
    // these are visible version(hash) actually
    5: optional Types.TVersion committed_version
    6: optional Types.TVersionHash committed_version_hash // Deprecated
    7: optional i32 task_version
    8: optional i64 src_path_hash
    9: optional i64 dest_path_hash
    10: optional i32 timeout_s

    30: optional bool is_local
    31: optional bool need_rebuild_pk_index
}

struct TStorageMediumMigrateReq {
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
    3: required Types.TStorageMedium storage_medium
    4: optional bool need_rebuild_pk_index
}

struct TCancelDeleteDataReq {
    // deprecated
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
    3: required Types.TVersion version
    4: required Types.TVersionHash version_hash // Deprecated
}

struct TCheckConsistencyReq {
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
    3: required Types.TVersion version
    4: required Types.TVersionHash version_hash // Deprecated
}

struct TCompactionReq {
    1: optional list<Types.TTableId> tablet_ids
    2: optional bool is_base_compaction
}

struct TCompactionControlReq {
    1: optional map<Types.TTableId, i64> table_to_disable_deadline
}

struct TUpdateSchemaReq {
    1: optional i64 index_id
    2: optional i64 schema_id
    3: optional i64 schema_version
    4: optional list<i64> tablet_ids
    5: optional Descriptors.TOlapTableColumnParam column_param
}

struct TUploadReq {
    1: required i64 job_id;
    2: required map<string, string> src_dest_map
    3: required Types.TNetworkAddress broker_addr
    4: optional map<string, string> broker_prop
    // If use_broker is set, we will write hdfs thourgh broker
    // If use_broker is not set, we will write through libhdfs/S3 directly
    5: optional bool use_broker
    // hdfs_write_buffer_size_kb for writing through lib hdfs directly
    6: optional i32 hdfs_write_buffer_size_kb = 0
    // properties from hdfs-site.xml, core-site.xml and load_properties
    7: optional PlanNodes.THdfsProperties hdfs_properties 
}

struct TDownloadReq {
    1: required i64 job_id
    2: required map<string, string> src_dest_map
    3: required Types.TNetworkAddress broker_addr
    4: optional map<string, string> broker_prop
    // If use_broker is set, we will write hdfs thourgh broker
    // If use_broker is not set, we will write through libhdfs/S3 directly
    5: optional bool use_broker
    // hdfs_read_buffer_size_kb for writing through lib hdfs directly
    6: optional i32 hdfs_read_buffer_size_kb = 0
    // properties from hdfs-site.xml, core-site.xml and load_properties
    7: optional PlanNodes.THdfsProperties hdfs_properties 
}

struct TSnapshotRequest {
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
    3: optional Types.TVersion version // not used
    4: optional Types.TVersionHash version_hash // Deprecated
    5: optional i64 timeout
    6: optional list<Types.TVersion> missing_version
    7: optional bool list_files
    // if all nodes has been upgraded, it can be removed.
    8: optional bool allow_incremental_clone
    9: optional i32 preferred_snapshot_format = Types.TPREFER_SNAPSHOT_REQ_VERSION
    // new format to replace `missing_version`, currently only used for primary tablet snapshot
    // [range1_start, range1_end(inclusive), ... rangeN_start (implicit to INT64_MAX)]
    // size must be 2*N + 1
    10:optional list<Types.TVersion> missing_version_ranges
    11:optional bool is_restore_task = false;
}

struct TReleaseSnapshotRequest {
    1: required string snapshot_path
}

struct TClearRemoteFileReq {
    1: required string remote_file_path
    2: required map<string, string> remote_source_properties
}

struct TPartitionVersionInfo {
    1: required Types.TPartitionId partition_id
    2: required Types.TVersion version
    3: required Types.TVersionHash version_hash // Deprecated
    4: optional TBinlogConfig binlog_config
    5: optional i64 gtid
    6: optional bool is_double_write
}

struct TMoveDirReq {
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
    3: required string src
    4: required i64 job_id
    5: required bool overwrite
}

struct TDropAutoIncrementMapReq {
    1: required i64 table_id
}

enum TAgentServiceVersion {
    V1
}

struct TPublishVersionRequest {
    1: required Types.TTransactionId transaction_id
    2: required list<TPartitionVersionInfo> partition_version_infos
    // strict mode means BE will check tablet missing version
    3: optional bool strict_mode = false // Deprecated
    4: optional i64 commit_timestamp
    5: optional string txn_trace_parent
    6: optional bool enable_sync_publish = false
    7: optional Types.TTxnType txn_type = Types.TTxnType.TXN_NORMAL
    8: optional i64 gtid
    9: optional bool is_version_overwrite = false
}

struct TClearAlterTaskRequest {
    1: required Types.TTabletId tablet_id
    2: required Types.TSchemaHash schema_hash
}

struct TClearTransactionTaskRequest {
    1: required Types.TTransactionId transaction_id
    2: required list<Types.TPartitionId> partition_id
    3: optional Types.TTxnType txn_type = Types.TTxnType.TXN_NORMAL
}

struct TRecoverTabletReq {
    1: optional Types.TTabletId tablet_id
    2: optional Types.TSchemaHash schema_hash
    3: optional Types.TVersion version
    4: optional Types.TVersionHash version_hash // Deprecated
}

struct TRemoteSnapshotRequest {
     1: optional Types.TTransactionId transaction_id
     2: optional Types.TTableId table_id
     3: optional Types.TPartitionId partition_id
     4: optional Types.TTabletId tablet_id
     5: optional TTabletType tablet_type
     6: optional Types.TSchemaHash schema_hash
     7: optional Types.TVersion visible_version
     8: optional string src_token
     9: optional Types.TTabletId src_tablet_id
     10: optional TTabletType src_tablet_type
     11: optional Types.TSchemaHash src_schema_hash
     12: optional Types.TVersion src_visible_version
     13: optional list<Types.TBackend> src_backends
     14: optional i32 timeout_sec
     15: optional Types.TVersion data_version
 }

struct TReplicateSnapshotRequest {
    1: optional Types.TTransactionId transaction_id
    2: optional Types.TTableId table_id
    3: optional Types.TPartitionId partition_id
    4: optional Types.TTabletId tablet_id
    5: optional TTabletType tablet_type
    6: optional Types.TSchemaHash schema_hash
    7: optional Types.TVersion visible_version
    8: optional string src_token
    9: optional Types.TTabletId src_tablet_id
    10: optional TTabletType src_tablet_type
    11: optional Types.TSchemaHash src_schema_hash
    12: optional Types.TVersion src_visible_version
    13: optional list<Types.TSnapshotInfo> src_snapshot_infos
    14: optional binary encryption_meta
    15: optional Types.TVersion data_version
    16: optional Types.TTabletId virtual_tablet_id
    17: optional Types.TDatabaseId src_db_id
    18: optional Types.TTableId src_table_id
    19: optional Types.TPartitionId src_partition_id
    // Full path of source partition for S3 storage type
    // Format: "s3://bucket/[computed-prefix/]service_id/db{db_id}/{table_id}/{partition_id}"
    // Note: [computed-prefix/] is dynamically computed by StarClient based on partition ID hash,
    //       only present when partitioned prefix is enabled on the storage volume.
    // When set, BE should use this path directly instead of constructing path via RemoteStarletLocationProvider
    20: optional string src_partition_full_path
}

// Placeholder for external cluster snapshot feature.
struct TComputeNodeTablets {
    1: optional Types.TBackend compute_node
    2: optional list<Types.TTabletId> tablets
}

// Placeholder for external cluster snapshot feature.
// NOTE: fields 9-11 replace a prior placeholder definition (src_tablets/compute_nodes
// at 9/10) that was never wired into any code path.
struct TExternalClusterSnapshotRequest {
    1: optional i64 job_id
    2: optional i64 db_id
    3: optional Types.TTableId table_id
    4: optional Types.TPartitionId partition_id
    5: optional Types.TPartitionId physical_partition_id
    6: optional Types.TVersion pre_version
    7: optional Types.TVersion new_version
    8: optional Types.TTabletId dest_tablet_id
    9: optional bool is_filebundling
    10: optional bool is_drop_partition
    11: optional list<TComputeNodeTablets> compute_node_tablets
    // Milliseconds left before FE gives up on the job, as of sending the task. Not set by an older FE.
    12: optional i64 timeout_ms
}

// Placeholder for external cluster snapshot feature.
struct TRestoreTabletInfo {
    1: optional Types.TTabletId source_tablet_id
    2: optional Types.TTabletId target_tablet_id
    3: optional i64 target_schema_id
}

// Placeholder for external cluster snapshot feature.
struct TRestoreTabletRequest {
    1: optional list<TRestoreTabletInfo> tablet_infos
    2: optional i64 source_visible_version
}

// Placeholder for external cluster snapshot feature.
struct TRestoreTabletResult {
     1: optional bool success
     2: optional string error_msg
}

// NOTE: enum values are assigned explicitly on purpose.
// Under implicit numbering, inserting a member anywhere but the end silently
// shifts the value of every member after it, which breaks the wire format
// between mixed-version processes. Explicit values make such an insertion a
// no-op for existing members.
// Rules for this enum:
//   - append new members with the next free value; never renumber or reuse one;
//   - values >= 300 are reserved for extension fields and must not be used here.
enum TTabletMetaType {
    PARTITIONID = 0,
    INMEMORY = 1,
    ENABLE_PERSISTENT_INDEX = 2,
    WRITE_QUORUM = 3,
    REPLICATED_STORAGE = 4,
    DISABLE_BINLOG = 5,
    BINLOG_CONFIG = 6,
    BUCKET_SIZE = 7,
    PRIMARY_INDEX_CACHE_EXPIRE_SEC = 8,
    STORAGE_TYPE = 9,
    MUTABLE_BUCKET_NUM = 10,
    ENABLE_LOAD_PROFILE = 11,
    BASE_COMPACTION_FORBIDDEN_TIME_RANGES = 12,
    FLAT_JSON_CONFIG = 13,
    ENABLE_FILE_BUNDLING = 14,
    COMPACTION_STRATEGY = 15,
    ENABLE_PRIMARY_INDEX_MEMORY_SAVING = 16
}

// Extension point for TTabletMetaInfo. DO NOT MODIFY: do not add fields here,
// and do not rename, renumber or remove it. The field numbers inside are
// allocated separately, so anything added here collides with them, and
// renaming or removing it breaks whatever fills it in. New TTabletMetaInfo
// fields belong on TTabletMetaInfo itself, whose remaining numbers are free.
struct TTabletMetaInfoExt {
}

struct TTabletMetaInfo {
    1: optional Types.TTabletId tablet_id
    2: optional Types.TSchemaHash schema_hash
    3: optional Types.TPartitionId partition_id
    4: optional TTabletMetaType meta_type
    5: optional bool is_in_memory // Deprecated
    6: optional bool enable_persistent_index
    7: optional TBinlogConfig binlog_config
    8: optional i32 primary_index_cache_expire_sec
    9: optional TTabletSchema tablet_schema;
    // |create_schema_file| only used when |tablet_schema| exists
    10: optional bool create_schema_file;
    11: optional TPersistentIndexType persistent_index_type;
    12: optional Descriptors.TFlatJsonConfig flat_json_config;
    13: optional bool bundle_tablet_metadata;
    14: optional TCompactionStrategy compaction_strategy;
    15: optional Types.TTabletRange tablet_range;
    16: optional TTabletMetaInfoExt ext;
    // Id 17 is occupied by a downstream distribution.
    18: optional bool enable_primary_index_memory_saving;
}

struct TUpdateTabletMetaInfoReq {
    1: optional list<TTabletMetaInfo> tabletMetaInfos
    // for update lake tablet meta
    2: optional TTabletType tablet_type
    3: optional i64 txn_id
}

struct TPluginMetaInfo {
    1: required string name
    2: required i32 type
    3: optional string so_name
    4: optional string source
}

struct TAgentTaskRequest {
    1: required TAgentServiceVersion protocol_version
    2: required Types.TTaskType task_type
    3: required i64 signature // every request has unique signature
    4: optional Types.TPriority priority
    5: optional TCreateTabletReq create_tablet_req
    6: optional TDropTabletReq drop_tablet_req
    7: optional TAlterTabletReq alter_tablet_req
    8: optional TCloneReq clone_req
    9: optional TPushReq push_req
    10: optional TCancelDeleteDataReq cancel_delete_data_req //deprecated
    // Deprecated
    11: optional Types.TResourceInfo resource_info
    12: optional TStorageMediumMigrateReq storage_medium_migrate_req
    13: optional TCheckConsistencyReq check_consistency_req
    14: optional TUploadReq upload_req
    15: optional TDownloadReq download_req
    16: optional TSnapshotRequest snapshot_req
    17: optional TReleaseSnapshotRequest release_snapshot_req
    18: optional TClearRemoteFileReq clear_remote_file_req
    19: optional TPublishVersionRequest publish_version_req
    20: optional TClearAlterTaskRequest clear_alter_task_req
    21: optional TClearTransactionTaskRequest clear_transaction_task_req
    22: optional TMoveDirReq move_dir_req
    23: optional TRecoverTabletReq recover_tablet_req
    24: optional TAlterTabletReqV2 alter_tablet_req_v2
    25: optional i64 recv_time // time the task is inserted to queue
    26: optional TUpdateTabletMetaInfoReq update_tablet_meta_info_req
    27: optional TDropAutoIncrementMapReq drop_auto_increment_map_req
    28: optional TCompactionReq compaction_req
    29: optional TRemoteSnapshotRequest remote_snapshot_req
    30: optional TReplicateSnapshotRequest replicate_snapshot_req
    31: optional TUpdateSchemaReq update_schema_req
    32: optional TCompactionControlReq compaction_control_req
    33: optional TExternalClusterSnapshotRequest external_cluster_snapshot_req
    // Placeholder for external cluster snapshot feature.
    34: optional TRestoreTabletRequest restore_tablet_req
}

struct TAgentResult {
    1: required Status.TStatus status
    2: optional string snapshot_path
    3: optional bool allow_incremental_clone
    // the snapshot that be has done according 
    // to the preferred snapshot version that client requests
    4: optional i32 snapshot_format = 1
}

struct TTopicItem {
    1: required string key
    2: optional i64 int_value
    3: optional double double_value
    4: optional string string_value
}

enum TTopicType {
    RESOURCE
}

struct TTopicUpdate {
    1: required TTopicType type
    2: optional list<TTopicItem> updates
    3: optional list<string> deletes
}

struct TAgentPublishRequest {
    1: required TAgentServiceVersion protocol_version
    2: required list<TTopicUpdate> updates
}

struct TMiniLoadEtlTaskRequest {
    1: required TAgentServiceVersion protocol_version
    2: required InternalService.TExecPlanFragmentParams params
}

struct TMiniLoadEtlStatusRequest {
    1: required TAgentServiceVersion protocol_version
    2: required Types.TUniqueId mini_load_id
}

struct TMiniLoadEtlStatusResult {
    1: required Status.TStatus status
    2: required Types.TEtlState etl_state
    3: optional map<string, i64> file_map
    4: optional map<string, string> counters
    5: optional string tracking_url
    // progress
}

struct TDeleteEtlFilesRequest {
    1: required TAgentServiceVersion protocol_version
    2: required Types.TUniqueId mini_load_id
    3: required string db_name
    4: required string label
}

