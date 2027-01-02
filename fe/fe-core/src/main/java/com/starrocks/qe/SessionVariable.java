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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/qe/SessionVariable.java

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

package com.starrocks.qe;

import com.google.common.base.Enums;
import com.google.common.base.Joiner;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.io.Text;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.CompressionUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.ConnectorSinkShuffleMode;
import com.starrocks.connector.ConnectorSinkSortScope;
import com.starrocks.connector.PlanMode;
import com.starrocks.connector.paimon.PaimonGlobalIndexMode;
import com.starrocks.datacache.DataCachePopulateMode;
import com.starrocks.monitor.unit.TimeValue;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.VariableMgr.VarAttr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.StorageVolumeMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.common.QueryDebugOptions;
import com.starrocks.storagevolume.StorageVolume;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.thrift.TBinaryEncodingFormat;
import com.starrocks.thrift.TBinaryEncodingLevel;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TOverflowMode;
import com.starrocks.thrift.TPipelineProfileLevel;
import com.starrocks.thrift.TPredicateTreeParams;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TSpillMode;
import com.starrocks.thrift.TSpillOptions;
import com.starrocks.thrift.TSpillToRemoteStorageOptions;
import com.starrocks.thrift.TTabletInternalParallelMode;
import com.starrocks.thrift.TTimeUnit;
import org.apache.commons.lang3.EnumUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.TestOnly;
import org.json.JSONObject;

import java.io.DataInput;
import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.starrocks.qe.SessionVariableConstants.BlacklistBackupRoutingPolicy;
import static com.starrocks.qe.SessionVariableConstants.ChooseInstancesMode.LOCALITY;
import static com.starrocks.qe.SessionVariableConstants.ComputationFragmentSchedulingPolicy.COMPUTE_NODES_ONLY;
import static com.starrocks.qe.SessionVariableConstants.DefaultViewSqlSecurity;

// System variable
@SuppressWarnings("FieldMayBeFinal")
public class SessionVariable implements Serializable, Writable, Cloneable {
    public static final ImmutableMap<String, Method> SETTER_MAP;
    static {
        ImmutableMap.Builder<String, Method> builder = ImmutableMap.builder();
        for (Field field : SessionVariable.class.getDeclaredFields()) {
            if (!field.isAnnotationPresent(VarAttr.class)) {
                continue;
            }
            String fieldName = field.getName();
            String setterName = "set" + Character.toUpperCase(fieldName.charAt(0)) + fieldName.substring(1);
            try {
                Method setter = SessionVariable.class.getMethod(setterName, field.getType());
                builder.put(fieldName, setter);
            } catch (NoSuchMethodException ignored) {
            }
        }
        SETTER_MAP = builder.build();
    }

    /**
     * How a load may spread one tablet's write across compute nodes.
     *
     * <p>AUTO covers the one shape that has no other way to fill the cluster: a table on a
     * range-bucket distribution whose partition still has fewer tablets than the load is worth
     * writers -- i.e. pre-split did not run or did not manage to split. Every key type qualifies:
     * rows sharing a key are routed by a hash of the key columns and so meet in one writer, which
     * leaves nothing about the result depending on which node wrote which row, and therefore nothing
     * to put to the user before turning it on.
     *
     * <p>A hash-bucket table is left to FORCE -- not because spreading it would be wrong, but
     * because it can simply be given more buckets to fill the cluster.
     */
    public enum MultiNodeTabletWriteMode {
        OFF,
        AUTO,
        FORCE
    }

    public enum PaimonReaderMode {
        AUTO,
        JNI,
        NATIVE
    }

    public enum BinaryEncodingFormat {
        RAW("raw", TBinaryEncodingFormat.RAW),
        HEX("hex", TBinaryEncodingFormat.HEX),
        BASE64("base64", TBinaryEncodingFormat.BASE64);

        private final String sessionValue;
        private final TBinaryEncodingFormat thriftValue;

        BinaryEncodingFormat(String sessionValue, TBinaryEncodingFormat thriftValue) {
            this.sessionValue = sessionValue;
            this.thriftValue = thriftValue;
        }

        public String sessionValue() {
            return sessionValue;
        }

        public TBinaryEncodingFormat thriftValue() {
            return thriftValue;
        }

        public static BinaryEncodingFormat fromString(String value) {
            for (BinaryEncodingFormat format : values()) {
                if (format.sessionValue.equalsIgnoreCase(value)) {
                    return format;
                }
            }
            String legalValues = Joiner.on(", ").join(
                    Arrays.stream(values()).map(BinaryEncodingFormat::sessionValue).collect(Collectors.toList()));
            throw new IllegalArgumentException("Legal values of binary_encoding_format are " + legalValues);
        }
    }

    public enum BinaryEncodingLevel {
        ALL("all", TBinaryEncodingLevel.ALL),
        NESTED("nested", TBinaryEncodingLevel.NESTED);

        private final String sessionValue;
        private final TBinaryEncodingLevel thriftValue;

        BinaryEncodingLevel(String sessionValue, TBinaryEncodingLevel thriftValue) {
            this.sessionValue = sessionValue;
            this.thriftValue = thriftValue;
        }

        public String sessionValue() {
            return sessionValue;
        }

        public TBinaryEncodingLevel thriftValue() {
            return thriftValue;
        }

        public static BinaryEncodingLevel fromString(String value) {
            for (BinaryEncodingLevel level : values()) {
                if (level.sessionValue.equalsIgnoreCase(value)) {
                    return level;
                }
            }
            String legalValues = Joiner.on(", ").join(
                    Arrays.stream(values()).map(BinaryEncodingLevel::sessionValue).collect(Collectors.toList()));
            throw new IllegalArgumentException("Legal values of binary_encoding_level are " + legalValues);
        }
    }

    private static final Logger LOG = LogManager.getLogger(SessionVariable.class);

    public static final SessionVariable DEFAULT_SESSION_VARIABLE = new SessionVariable();
    private static final Gson GSON = new GsonBuilder()
            .setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE) // explicit default, may be omitted
            .create();

    public static final String USE_COMPUTE_NODES = "use_compute_nodes";
    public static final String PREFER_COMPUTE_NODE = "prefer_compute_node";
    // The schedule policy of backend and compute nodes.
    // The optional values are "compute_nodes_only" and "all_nodes".
    public static final String COMPUTATION_FRAGMENT_SCHEDULING_POLICY = "computation_fragment_scheduling_policy";
    public static final String EXEC_MEM_LIMIT = "exec_mem_limit";
    public static final String VECTOR_DISTANCE_COLUMN_NAME = "vector_distance_column_name";

    /**
     * configure the mem limit of load process on BE.
     * Previously users used exec_mem_limit to set memory limits.
     * To maintain compatibility, the default value of load_mem_limit is 0,
     * which means that the load memory limit is still using exec_mem_limit.
     * Users can set a value greater than zero to explicitly specify the load memory limit.
     * This variable is mainly for INSERT operation, because INSERT operation has both query and load part.
     * Using only the exec_mem_limit variable does not make a good distinction of memory limit between the two parts.
     */
    public static final String LOAD_MEM_LIMIT = "load_mem_limit";

    /**
     * The mem limit of query on BE. It takes effects only when enabling pipeline engine.
     * If `query_mem_limit` > 0, use it to limit the memory of a query.
     * Otherwise, no limitation
     */
    public static final String QUERY_MEM_LIMIT = "query_mem_limit";

    public static final String QUERY_TIMEOUT = "query_timeout";

    public static final String METADATA_COLLECT_QUERY_TIMEOUT = "metadata_collect_query_timeout";
    public static final String ENABLE_METADATA_PROFILE = "enable_metadata_profile";

    /*
     * When FE does not set the pagecache parameter, we expect a query to follow the pagecache policy of BE.
     * If pagecache is set by FE, a query whether to use pagecache follows the policy specified by FE.
     */
    public static final String USE_PAGE_CACHE = "use_page_cache";

    public static final String QUERY_DELIVERY_TIMEOUT = "query_delivery_timeout";
    public static final String MAX_EXECUTION_TIME = "max_execution_time";
    public static final String IS_REPORT_SUCCESS = "is_report_success";
    public static final String COLOR_EXPLAIN_OUTPUT = "enable_color_explain_output";
    public static final String ENABLE_PROFILE = "enable_profile";
    public static final String ENABLE_EXPLAIN_IN_PROFILE = "enable_explain_in_profile";
    public static final String BINARY_ENCODING_FORMAT = "binary_encoding_format";
    public static final String BINARY_ENCODING_LEVEL = "binary_encoding_level";

    /**
     * Shared-data only. When on, a load writes each row into a delta writer on the compute node its
     * sink instance already runs on, instead of sending it to the single node the tablet is assigned
     * to. That both spreads a single tablet's write across the cluster and removes the network hop.
     * <p>
     * Only takes effect while a partition has fewer tablets than the width this load is actually
     * spread over -- the smallest of the size-derived node count, lake_multi_node_write_max_nodes,
     * and the alive compute nodes (createLocation's spreadsIndex). NOT the warehouse size: a load
     * worth three writers landing on a five-tablet partition is already spread wider than it asked
     * for, and above that width bucket-level parallelism already fills the cluster, so writing
     * locally would give up read-side cache locality (a tablet has one owner and scans are
     * scheduled to it) for nothing.
     * <p>
     * Rows sharing a key are not spread across nodes: an aggregate, unique or primary key table
     * routes by a hash of the key columns, so all of a key's rows reach one node and resolve against
     * each other in arrival order exactly as they do on the single-node path. A DUPLICATE KEY table
     * keeps every row where it was produced, its rowset being the union of its segments.
     */
    public static final String LAKE_MULTI_NODE_TABLET_WRITE_MODE = "lake_multi_node_tablet_write_mode";

    /**
     * Upper bound on how many compute nodes may write ONE tablet. Every node in a tablet's location
     * opens its own delta writer and produces its own segments, so a very wide warehouse would split
     * one load into many small segments. Nodes left out still run their sink instance -- their rows
     * travel, which is the behaviour that existed before this feature -- so the bound costs locality
     * but never correctness. <= 0 means no bound (every alive compute node).
     */
    public static final String LAKE_MULTI_NODE_WRITE_MAX_NODES = "lake_multi_node_write_max_nodes";

    /**
     * How many bytes of a load one node should be given before another node is added to a tablet's
     * write set. The node count is the estimated load size divided by this, then capped by
     * lake_multi_node_write_max_nodes and by the number of alive compute nodes.
     * <p>
     * Spreading is not free: every node in a tablet's node list writes its own segments and emits its
     * own partial txn log, and open/close reach every node in that list whether or not it ends up with
     * any rows. So a small load spread wide pays one extra segment and one extra log per node and gets
     * little back -- the measured speedup is ~1.35x at 5 GB against ~3x at 20-50 GB.
     * <p>
     * Which is why streaming ingest is refused outright rather than sized (OlapTableSink.
     * writerNodeCount): stream and routine load set no estimate, so sizing them would fall back to
     * lake_multi_node_write_max_nodes and hand the widest spread to the smallest, most frequent
     * writes -- precisely the cost this knob exists to bound.
     */
    public static final String LAKE_MULTI_NODE_WRITE_BYTES_PER_NODE = "lake_multi_node_write_bytes_per_node";

    public static final String ENABLE_LOAD_PROFILE = "enable_load_profile";
    public static final String PROFILING = "profiling";
    public static final String SQL_MODE = "sql_mode";
    /**
     * Because we modified the default value of sql_mode.
     * The default value in v1 version is 0, and in v2 we support sql mode not set only_full_group_by.
     * In order to ensure the consistency of logic,
     * the storage name of sql_mode is changed here, in order to achieve compatibility
     */
    public static final String SQL_MODE_STORAGE_NAME = "sql_mode_v2";
    public static final String RESOURCE_GROUP = "resource_group";
    public static final String AUTO_COMMIT = "autocommit";
    public static final String TX_ISOLATION = "tx_isolation";
    public static final String TX_READ_ONLY = "tx_read_only";
    public static final String TRANSACTION_ISOLATION = "transaction_isolation";
    public static final String TRANSACTION_READ_ONLY = "transaction_read_only";
    // Enable SQL transaction capability. If false, only keep syntax without enabling transaction behavior.
    public static final String ENABLE_SQL_TRANSACTION = "enable_sql_transaction";
    public static final String DEFAULT_STORAGE_ENGINE = "default_storage_engine";
    public static final String DEFAULT_TMP_STORAGE_ENGINE = "default_tmp_storage_engine";
    public static final String DEFAULT_AUTHENTICATION_PLUGIN = "default_authentication_plugin";
    public static final String AUTHENTICATION_POLICY = "authentication_policy";
    public static final String CHARACTER_SET_CLIENT = "character_set_client";
    public static final String CHARACTER_SET_CONNNECTION = "character_set_connection";
    public static final String CHARACTER_SET_RESULTS = "character_set_results";
    public static final String CHARACTER_SET_SERVER = "character_set_server";
    public static final String COLLATION_CONNECTION = "collation_connection";
    public static final String COLLATION_DATABASE = "collation_database";
    public static final String COLLATION_SERVER = "collation_server";
    public static final String SQL_AUTO_IS_NULL = "SQL_AUTO_IS_NULL";
    public static final String SQL_SELECT_LIMIT = "sql_select_limit";
    public static final String MAX_ALLOWED_PACKET = "max_allowed_packet";
    public static final String AUTO_INCREMENT_INCREMENT = "auto_increment_increment";
    public static final String QUERY_CACHE_TYPE = "query_cache_type";
    public static final String INTERACTIVE_TIMEOUT = "interactive_timeout";
    public static final String WAIT_TIMEOUT = "wait_timeout";

    public static final String CATALOG = "catalog";
    public static final String NET_WRITE_TIMEOUT = "net_write_timeout";
    public static final String NET_READ_TIMEOUT = "net_read_timeout";
    public static final String TIME_ZONE = "time_zone";
    public static final String INNODB_READ_ONLY = "innodb_read_only";
    public static final String SQL_SAFE_UPDATES = "sql_safe_updates";
    public static final String NET_BUFFER_LENGTH = "net_buffer_length";
    public static final String CODEGEN_LEVEL = "codegen_level";
    public static final String BATCH_SIZE = "batch_size";
    public static final String CHUNK_SIZE = "chunk_size";
    public static final String STREAMING_PREAGGREGATION_MODE = "streaming_preaggregation_mode";
    public static final String DISABLE_COLOCATE_JOIN = "disable_colocate_join";
    public static final String DISABLE_COLOCATE_SET = "disable_colocate_set";
    public static final String DISABLE_BUCKET_JOIN = "disable_bucket_join";
    public static final String PARALLEL_FRAGMENT_EXEC_INSTANCE_NUM = "parallel_fragment_exec_instance_num";
    public static final String MAX_PARALLEL_SCAN_INSTANCE_NUM = "max_parallel_scan_instance_num";
    public static final String ENABLE_INSERT_STRICT = "enable_insert_strict";
    public static final String INSERT_MAX_FILTER_RATIO = "insert_max_filter_ratio";
    public static final String INSERT_TIMEOUT = "insert_timeout";
    public static final String DYNAMIC_OVERWRITE = "dynamic_overwrite";
    public static final String ENABLE_CACHE_UDAF = "enable_cache_udaf";
    public static final String ENABLE_SPILL = "enable_spill";

    public static final String ENABLE_LAKE_PREPARED_PHYSICAL_SPLIT_SCAN =
            "enable_lake_prepared_physical_split_scan";
    public static final String ENABLE_SPILL_TO_REMOTE_STORAGE = "enable_spill_to_remote_storage";
    public static final String DISABLE_SPILL_TO_LOCAL_DISK = "disable_spill_to_local_disk";
    public static final String SPILLABLE_OPERATOR_MASK = "spillable_operator_mask";
    // spill mode: auto, force
    public static final String SPILL_MODE = "spill_mode";
    public static final String ENABLE_AGG_SPILL_PREAGGREGATION = "enable_agg_spill_preaggregation";

    public static final String SPILL_PARTITIONWISE_AGG = "spill_partitionwise_agg";
    public static final String SPILL_PARTITIONWISE_AGG_PARTITION_NUM = "spill_partitionwise_agg_partition_num";
    public static final String SPILL_PARTITIONWISE_AGG_SKEW_ELIMINATION = "spill_partitionwise_agg_skew_elimination";
    public static final String ENABLE_SPILL_BUFFER_READ = "enable_spill_buffer_read";
    public static final String MAX_SPILL_READ_BUFFER_BYTES_PER_DRIVER = "max_spill_read_buffer_bytes_per_driver";
    public static final String SPILL_HASH_JOIN_PROBE_OP_MAX_BYTES = "spill_hash_join_probe_op_max_bytes";
    // enable table pruning(RBO) in cardinality-preserving joins
    public static final String ENABLE_RBO_TABLE_PRUNE = "enable_rbo_table_prune";

    // enable table pruning(CBO) in cardinality-preserving joins
    public static final String ENABLE_CBO_TABLE_PRUNE = "enable_cbo_table_prune";

    // Table pruning on update statement is risky, so turn off in default.
    public static final String ENABLE_TABLE_PRUNE_ON_UPDATE = "enable_table_prune_on_update";

    public static final String ENABLE_UKFK_OPT = "enable_ukfk_opt";
    public static final String ENABLE_UKFK_JOIN_REORDER = "enable_ukfk_join_reorder";
    public static final String MAX_UKFK_JOIN_REORDER_SCALE_RATIO = "max_ukfk_join_reorder_scale_ratio";
    public static final String MAX_UKFK_JOIN_REORDER_FK_ROWS = "max_ukfk_join_reorder_fk_rows";
    public static final String ENABLE_ELIMINATE_AGG = "enable_eliminate_agg";

    // if set to true, some of stmt will be forwarded to leader FE to get result

    // if set to true, some of stmt will be forwarded to leader FE to get result
    public static final String FORWARD_TO_LEADER = "forward_to_leader";
    public static final String FORWARD_TO_MASTER = "forward_to_master";
    // user can set instance num after exchange, no need to be equal to nums of before exchange
    public static final String PARALLEL_EXCHANGE_INSTANCE_NUM = "parallel_exchange_instance_num";
    public static final String EVENT_SCHEDULER = "event_scheduler";
    public static final String STORAGE_ENGINE = "storage_engine";
    public static final String DIV_PRECISION_INCREMENT = "div_precision_increment";
    public static final String DECIMAL_OVERFLOW_TO_DOUBLE = "decimal_overflow_to_double";

    // see comment of `starrocks_max_scan_key_num` and `max_pushdown_conditions_per_column` in BE config
    public static final String MAX_SCAN_KEY_NUM = "max_scan_key_num";
    public static final String MAX_PUSHDOWN_CONDITIONS_PER_COLUMN = "max_pushdown_conditions_per_column";

    public static final String ENABLE_LAMBDA_PUSHDOWN = "enable_lambda_pushdown";

    // Large IN predicate optimization: special fast path for queries with large IN constant lists.
    // When enabled, IN predicates with many constants will be converted to a special streamlined format
    // to avoid high overhead in FE parse/Analyzer/Planner/Deploy phases.
    // LargeInPredicate will be transformed to Left semi/anti join for execution.
    public static final String ENABLE_LARGE_IN_PREDICATE = "enable_large_in_predicate";
    // Threshold for converting regular IN predicate to LargeInPredicate.
    // When the number of constant elements in an IN predicate exceeds this threshold,
    // it will be converted to LargeInPredicate for optimized processing.
    public static final String LARGE_IN_PREDICATE_THRESHOLD = "large_in_predicate_threshold";

    // use new execution engine instead of the old one if enable_pipeline_engine is true,
    // the new execution engine split a fragment into pipelines, then create several drivers
    // from the pipeline for parallel executing, threads from global pool pick out the
    // ready-to-run drivers to execute and switch the blocked drivers off cores;
    // the old one put each fragment into a thread, then pull final result from the root fragment,
    // leaf fragments always waiting for disk IO's completion and intermediate fragments wait
    // for chunk arrival and blocked on receive queues of its exchange node, so among
    // threads allocated for a query in the old execution engine, only small number of
    // them do the real work on core.
    public static final String ENABLE_PIPELINE = "enable_pipeline";

    public static final String ENABLE_RUNTIME_ADAPTIVE_DOP = "enable_runtime_adaptive_dop";
    public static final String ADAPTIVE_DOP_MAX_BLOCK_ROWS_PER_DRIVER_SEQ =
            "runtime_adaptive_dop_max_block_rows_per_driver_seq";
    public static final String ADAPTIVE_DOP_MAX_OUTPUT_AMPLIFICATION_FACTOR =
            "runtime_adaptive_dop_max_output_amplification_factor";

    public static final String ENABLE_PIPELINE_ENGINE = "enable_pipeline_engine";

    public static final String MAX_BUCKETS_PER_BE_TO_USE_BALANCER_ASSIGNMENT = "max_buckets_per_be_to_use_balancer_assignment";

    public static final String ENABLE_MV_PLANNER = "enable_mv_planner";
    public static final String ENABLE_INCREMENTAL_REFRESH_MV = "enable_incremental_mv";

    public static final String LOG_REJECTED_RECORD_NUM = "log_rejected_record_num";

    /**
     * Whether to allow the generation of one-phase local aggregation with the local shuffle operator
     * (ScanNode->LocalShuffleNode->OnePhaseAggNode) regardless of the differences between grouping keys
     * and scan distribution keys, when there is only one BE.
     */
    public static final String ENABLE_LOCAL_SHUFFLE_AGG = "enable_local_shuffle_agg";

    public static final String ENABLE_QUERY_TABLET_AFFINITY = "enable_query_tablet_affinity";
    public static final String ENABLE_GATHER_FRAGMENT_LOCALITY_OPTIMIZATION = "enable_gather_fragment_locality_optimization";
    public static final String ENABLE_GATHER_FRAGMENT_CHILD_AFFINITY = "enable_gather_fragment_child_affinity";

    public static final String SKIP_LOCAL_DISK_CACHE = "skip_local_disk_cache";

    public static final String SKIP_PAGE_CACHE = "skip_page_cache";

    public static final String SKIP_BLACK_LIST = "skip_black_list";

    /**
     * Policy for selecting a backup compute node when the tablet's primary worker cannot be used in shared-data mode.
     */
    public static final String BLACKLIST_BACKUP_ROUTING = "blacklist_backup_routing";

    // The default SQL SECURITY characteristic (NONE | INVOKER) applied when CREATE VIEW omits the SECURITY clause.
    public static final String DEFAULT_VIEW_SQL_SECURITY = "default_view_sql_security";

    public static final String ENABLE_TABLET_INTERNAL_PARALLEL = "enable_tablet_internal_parallel";
    public static final String ENABLE_TABLET_INTERNAL_PARALLEL_V2 = "enable_tablet_internal_parallel_v2";

    public static final String ENABLE_LAKE_TABLET_INTERNAL_PARALLEL = "enable_lake_tablet_internal_parallel";

    public static final String LAKE_TABLET_INTERNAL_PARALLEL_SKEW_SPLIT_RATIO =
            "lake_tablet_internal_parallel_skew_split_ratio";

    public static final String ENABLE_LAKE_PREPARED_SPLIT_ON_DUP_TABLE_SCAN =
            "enable_lake_prepared_split_on_dup_table_scan";

    public static final String TABLET_INTERNAL_PARALLEL_MODE = "tablet_internal_parallel_mode";
    public static final String ENABLE_SHARED_SCAN = "enable_shared_scan";
    public static final String PIPELINE_DOP = "pipeline_dop";
    public static final String MAX_PIPELINE_DOP = "max_pipeline_dop";

    public static final String PROFILE_TIMEOUT = "profile_timeout";
    public static final String RUNTIME_PROFILE_REPORT_INTERVAL = "runtime_profile_report_interval";
    public static final String PIPELINE_PROFILE_LEVEL = "pipeline_profile_level";
    public static final String ENABLE_ASYNC_PROFILE = "enable_async_profile";
    // Profile output format version: 1 = legacy (separate MIN/MAX counters), 2 = compact (inline min/max)
    public static final String PROFILE_FORMAT_VERSION = "profile_format_version";

    public static final String RESOURCE_GROUP_ID = "workgroup_id";
    public static final String RESOURCE_GROUP_ID_V2 = "resource_group_id";

    // hash join right table push down
    public static final String HASH_JOIN_PUSH_DOWN_RIGHT_TABLE = "hash_join_push_down_right_table";

    // disable join reorder
    public static final String DISABLE_JOIN_REORDER = "disable_join_reorder";

    // open predicate reorder
    public static final String ENABLE_PREDICATE_REORDER = "enable_predicate_reorder";

    public static final String ENABLE_FILTER_UNUSED_COLUMNS_IN_SCAN_STAGE =
            "enable_filter_unused_columns_in_scan_stage";

    public static final String JOIN_LATE_MATERIALIZATION = "join_late_materialization";
    public static final String ENABLE_PARTITION_HASH_JOIN = "enable_partition_hash_join";

    public static final String ENABLE_GROUP_BY_COMPRESSED_KEY = "enable_group_by_compressed_key";

    public static final String ENABLE_PRUNE_COLUMN_AFTER_INDEX_FILTER =
            "enable_prune_column_after_index_filter";

    public static final String ENABLE_GIN_FILTER = "enable_gin_filter";

    // the maximum time, in seconds, waiting for an insert statement's transaction state
    // transfer from COMMITTED to VISIBLE.
    // If the time exceeded but the transaction state is not VISIBLE, the transaction will
    // still be considered as succeeded and an OK packet will be sent to the client, but
    // the affected records may not be visible to the subsequent queries, even if it's in
    // the same session.
    public static final String TRANSACTION_VISIBLE_WAIT_TIMEOUT = "tx_visible_wait_timeout";
    // only for Aliyun DTS, no actual use.
    public static final String FOREIGN_KEY_CHECKS = "foreign_key_checks";

    // force schedule local be for HybridBackendSelector
    // only for hive external table now
    public static final String FORCE_SCHEDULE_LOCAL = "force_schedule_local";

    // --------  New planner session variables start --------
    public static final String NEW_PLANER_AGG_STAGE = "new_planner_agg_stage";
    public static final String ENABLE_COST_BASED_MULTI_STAGE_AGG = "enable_cost_based_multi_stage_agg";
    public static final String BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR =
            "broadcast_mem_exceeded_penalty_factor";
    public static final double MAX_BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR = 1_000_000.0;
    public static final String BROADCAST_ROW_LIMIT = "broadcast_row_limit";
    public static final String BROADCAST_MEM_THRESHOLD = "broadcast_mem_threshold";
    public static final String BROADCAST_RIGHT_TABLE_SCALE_FACTOR =
            "broadcast_right_table_scale_factor";
    public static final String NEW_PLANNER_OPTIMIZER_TIMEOUT = "new_planner_optimize_timeout";
    public static final String ENABLE_GROUPBY_USE_OUTPUT_ALIAS = "enable_groupby_use_output_alias";
    public static final String ENABLE_QUERY_DUMP = "enable_query_dump";
    public static final String QUERY_DEBUG_OPTIONS = "query_debug_options";
    public static final String VECTOR_SEARCH_OPTIONS = "vector_search_options";

    // --------------------------- Limitations for Materialized View ------------------------------------ //
    public static final String OPTIMIZER_MATERIALIZED_VIEW_TIMELIMIT = "optimizer_materialized_view_timelimit";
    public static final String CBO_MATERIALIZED_VIEW_REWRITE_RULE_OUTPUT_LIMIT =
            "cbo_materialized_view_rewrite_rule_output_limit";
    public static final String CBO_MATERIALIZED_VIEW_REWRITE_CANDIDATE_LIMIT =
            "cbo_materialized_view_rewrite_candidate_limit";
    public static final String CBO_MATERIALIZED_VIEW_REWRITE_RELATED_MVS_LIMIT =
            "cbo_materialized_view_rewrite_related_mvs_limit";

    public static final String CBO_MAX_REORDER_NODE_USE_EXHAUSTIVE = "cbo_max_reorder_node_use_exhaustive";
    public static final String CBO_ENABLE_DP_JOIN_REORDER = "cbo_enable_dp_join_reorder";
    public static final String CBO_MAX_REORDER_NODE_USE_DP = "cbo_max_reorder_node_use_dp";
    public static final String CBO_ENABLE_GREEDY_JOIN_REORDER = "cbo_enable_greedy_join_reorder";
    public static final String CBO_JOIN_REORDER_WITH_UNKNOWN_STATS = "cbo_join_reorder_with_unknown_stats";
    public static final String CBO_MAX_REORDER_NODE_USE_GREEDY = "cbo_max_reorder_node_use_greedy";
    public static final String CBO_ENABLE_REPLICATED_JOIN = "cbo_enable_replicated_join";
    public static final String CBO_USE_CORRELATED_JOIN_ESTIMATE = "cbo_use_correlated_join_estimate";
    public static final String CBO_USE_COMPOSITE_NDV_JOIN_ESTIMATE = "cbo_use_composite_ndv_join_estimate";
    public static final String CBO_USE_SCAN_ROWS_GROUP_BY_ESTIMATE = "cbo_use_scan_rows_group_by_estimate";
    public static final String CBO_USE_CORRELATED_PREDICATE_ESTIMATE = "cbo_use_correlated_predicate_estimate";
    public static final String ALWAYS_COLLECT_LOW_CARD_DICT = "always_collect_low_card_dict";
    public static final String ALWAYS_COLLECT_LOW_CARD_DICT_ON_LAKE = "always_collect_low_card_dict_on_lake";
    public static final String CBO_ENABLE_LOW_CARDINALITY_OPTIMIZE = "cbo_enable_low_cardinality_optimize";
    public static final String CBO_ENABLE_LOW_CARDINALITY_OPTIMIZE_FOR_JOIN = "cbo_enable_low_cardinality_optimize_for_join";
    public static final String LOW_CARDINALITY_OPTIMIZE_V2 = "low_cardinality_optimize_v2";
    public static final String LOW_CARDINALITY_OPTIMIZE_ON_LAKE = "low_cardinality_optimize_on_lake";
    public static final String ARRAY_LOW_CARDINALITY_OPTIMIZE = "array_low_cardinality_optimize";
    public static final String STRUCT_LOW_CARDINALITY_OPTIMIZE = "struct_low_cardinality_optimize";
    public static final String ENABLE_LOW_CARDINALITY_OPTIMIZE_FOR_UNION_ALL =
                    "enable_low_cardinality_optimize_for_union_all";
    public static final String ARRAY_AGG_LOW_CARDINALITY_OPTIMIZE = "array_agg_low_cardinality_optimize";
    public static final String CBO_USE_NTH_EXEC_PLAN = "cbo_use_nth_exec_plan";
    public static final String CBO_CTE_REUSE = "cbo_cte_reuse";
    public static final String CBO_CTE_REUSE_RATE = "cbo_cte_reuse_rate";
    public static final String CBO_CTE_MAX_LIMIT = "cbo_cte_max_limit";
    public static final String CBO_CTE_REUSE_RATE_V2 = "cbo_cte_reuse_rate_v2";
    public static final String PREFER_CTE_REWRITE = "prefer_cte_rewrite";
    public static final String CBO_CTE_FORCE_REUSE_NODE_COUNT = "cbo_cte_force_reuse_node_count";
    public static final String CBO_CTE_FORCE_REUSE_LIMIT_WITHOUT_ORDER_BY =
            "cbo_cte_force_reuse_limit_without_order_by";
    public static final String ENABLE_SQL_DIGEST = "enable_sql_digest";
    public static final String CBO_MAX_REORDER_NODE = "cbo_max_reorder_node";
    public static final String CBO_PRUNE_SHUFFLE_COLUMN_RATE = "cbo_prune_shuffle_column_rate";
    public static final String CBO_PUSH_DOWN_AGGREGATE_MODE = "cbo_push_down_aggregate_mode";
    public static final String CBO_PUSH_DOWN_COUNT_AGGREGATE = "cbo_push_down_count_aggregate";
    public static final String CBO_PUSH_DOWN_AGGREGATE_CHECK_REDUCTION = "cbo_push_down_aggregate_check_reduction";
    public static final String CBO_PUSH_DOWN_AGGREGATE_ON_BROADCAST_JOIN = "cbo_push_down_aggregate_on_broadcast_join";
    public static final String CBO_PUSH_DOWN_AGGREGATE_ON_BROADCAST_JOIN_ROW_COUNT_LIMIT =
            "cbo_push_down_aggregate_on_broadcast_join_row_count_limit";
    public static final String CBO_ENABLE_INTERSECT_ADD_DISTINCT = "cbo_enable_intersect_add_distinct";
    public static final String CBO_ENABLE_HISTOGRAM_JOIN_ESTIMATION = "cbo_enable_histogram_join_estimation";
    public static final String CBO_ENABLE_SINGLE_NODE_PREFER_TWO_STAGE_AGGREGATE =
            "cbo_enable_single_node_prefer_two_stage_aggregate";

    public static final String CBO_JSON_V2_REWRITE = "cbo_json_v2_rewrite";
    public static final String CBO_JSON_V2_DICT_OPT = "cbo_json_v2_dict_opt";
    public static final String CBO_VARIANT_PATH_REWRITE = "cbo_variant_path_rewrite";
    // An explicit cast to DECIMAL(p, s) gives NULL (or the overflow error with ERROR_IF_OVERFLOW) for a value with
    // more than p digits. Off keeps the former behavior, which checks only the range of the storage type.
    public static final String ENABLE_DECIMAL_CAST_PRECISION_CHECK = "enable_decimal_cast_precision_check";

    public static final String CBO_DISABLED_RULES = "cbo_disabled_rules";

    public static final String CBO_PUSH_DOWN_DISTINCT_BELOW_WINDOW = "cbo_push_down_distinct_below_window";
    public static final String CBO_PUSH_DOWN_AGGREGATE = "cbo_push_down_aggregate";
    public static final String CBO_PUSH_DOWN_GROUPINGSET = "cbo_push_down_groupingset";
    public static final String CBO_PUSH_DOWN_GROUPINGSET_RESHUFFLE = "cbo_push_down_groupingset_reshuffle";
    public static final String CBO_PUSH_DOWN_GROUPINGSET_CASCADE_LEVEL =
            "cbo_push_down_groupingset_cascade_level";
    public static final String CBO_DEBUG_ALIVE_BACKEND_NUMBER = "cbo_debug_alive_backend_number";
    public static final String ENABLE_CBO_WAREHOUSE_EXEC_NODES = "enable_cbo_warehouse_exec_nodes";
    public static final String CBO_PRUNE_SUBFIELD = "cbo_prune_subfield";
    public static final String CBO_PRUNE_JSON_SUBFIELD = "cbo_prune_json_subfield";
    public static final String CBO_PRUNE_JSON_SUBFIELD_DEPTH = "cbo_prune_json_subfield_depth";
    public static final String ENABLE_UNION_CHILD_SUBFIELD_PUSHDOWN = "enable_union_child_subfield_pushdown";
    public static final String CBO_PUSH_DOWN_AGG_WITH_MULTI_COLUMN_STATS = "cbo_push_down_aggregate_with_multi_column_stats";
    public static final String CBO_USE_HISTOGRAM_EVALUDATE_LIST_PARTITION = "cbo_use_histogram_evaluate_list_partition";
    public static final String ENABLE_OPTIMIZER_REWRITE_GROUPINGSETS_TO_UNION_ALL =
            "enable_rewrite_groupingsets_to_union_all";
    public static final String ENABLE_ELIMINATE_IMPLIED_SEMI_JOIN = "enable_eliminate_implied_semi_join";
    public static final String ENABLE_CTE_SEMI_JOIN_REDUCTION = "enable_cte_semi_join_reduction";
    public static final String ENABLE_OUTER_JOIN_SEMI_JOIN_REDUCTION = "enable_outer_join_semi_join_reduction";
    public static final String OUTER_JOIN_SEMI_JOIN_REDUCTION_MIN_AGG_ROWS =
            "outer_join_semi_join_reduction_min_agg_rows";
    public static final String OUTER_JOIN_SEMI_JOIN_REDUCTION_MAX_KEY_SET_RATIO =
            "outer_join_semi_join_reduction_max_key_set_ratio";
    public static final String ENABLE_PARTITION_LEVEL_CARDINALITY_ESTIMATION =
            "enable_partition_level_cardinality_estimation";
    public static final String ENABLE_OPTIMIZER_SKEW_JOIN_V1 =
            "enable_optimize_skew_join_v1";
    public static final String ENABLE_OPTIMIZER_SKEW_JOIN_V2 =
            "enable_optimize_skew_join_v2";

    public static final String CBO_USE_DB_LOCK = "cbo_use_lock_db";
    public static final String CBO_PREDICATE_SUBFIELD_PATH = "cbo_enable_predicate_subfield_path";
    public static final String CBO_PREPARE_METADATA_THREAD_POOL_SIZE = "cbo_prepare_metadata_thread_pool_size";
    public static final String CBO_REWRITE_MONOTONIC_MINMAX = "cbo_rewrite_monotonic_minmax_aggregation";

    public static final String CBO_ENABLE_PARALLEL_PREPARE_METADATA = "enable_parallel_prepare_metadata";

    public static final String SKEW_JOIN_RAND_RANGE = "skew_join_rand_range";
    public static final String ENABLE_STATS_TO_OPTIMIZE_SKEW_JOIN = "enable_stats_to_optimize_skew_join";
    public static final String SKEW_JOIN_OPTIMIZE_USE_MCV_COUNT = "skew_join_use_mcv_count";
    public static final String SKEW_JOIN_DATA_SKEW_THRESHOLD = "skew_join_data_skew_threshold";
    public static final String SKEW_JOIN_MAX_OTHER_SIDE_OVERLAP_ROW_COUNT = "skew_join_max_other_side_overlap_row_count";
    public static final String SKEW_JOIN_MCV_SINGLE_THRESHOLD = "skew_join_mcv_single_threshold";
    public static final String SKEW_JOIN_MCV_MIN_INPUT_ROWS = "skew_join_mcv_min_input_rows";
    public static final String ENABLE_SKEW_DETECT_WITH_INACCURATE_STATS = "enable_skew_detect_with_inaccurate_stats";

    public static final String CHOOSE_EXECUTE_INSTANCES_MODE = "choose_execute_instances_mode";

    public static final String ENABLE_RECURSIVE_CTE = "enable_recursive_cte";
    public static final String RECURSIVE_CTE_MAX_DEPTH = "recursive_cte_max_depth";
    public static final String RECURSIVE_CTE_THROW_LIMIT_EXCEPTION = "recursive_cte_throw_limit_exception";
    public static final String RECURSIVE_CTE_FINALIZE_TEMPORAL_TABLE = "recursive_cte_finalize_temporal_table";

    // --------  New planner session variables end --------

    // Type of compression of transmitted data
    // Different compression algorithms may be chosen in different hardware environments. For example,
    // in the case of insufficient network bandwidth, but excess CPU resources, an algorithm with a
    // higher compression ratio may be chosen to use more CPU and make the overall query time lower.
    public static final String TRANSMISSION_COMPRESSION_TYPE = "transmission_compression_type";
    public static final String LOAD_TRANSMISSION_COMPRESSION_TYPE = "load_transmission_compression_type";

    public static final String RUNTIME_JOIN_FILTER_PUSH_DOWN_LIMIT = "runtime_join_filter_push_down_limit";
    public static final String ENABLE_GLOBAL_RUNTIME_FILTER = "enable_global_runtime_filter";
    public static final String GLOBAL_RUNTIME_FILTER_BUILD_MAX_SIZE = "global_runtime_filter_build_max_size";

    public static final String GLOBAL_RUNTIME_FILTER_BUILD_MIN_SIZE = "global_runtime_filter_build_min_size";
    public static final String GLOBAL_RUNTIME_FILTER_PROBE_MIN_SIZE = "global_runtime_filter_probe_min_size";
    public static final String GLOBAL_RUNTIME_FILTER_PROBE_MIN_SELECTIVITY =
            "global_runtime_filter_probe_min_selectivity";
    public static final String GLOBAL_RUNTIME_FILTER_WAIT_TIMEOUT = "global_runtime_filter_wait_timeout";
    public static final String GLOBAL_RUNTIME_FILTER_RPC_TIMEOUT = "global_runtime_filter_rpc_timeout";
    public static final String RUNTIME_FILTER_EARLY_RETURN_SELECTIVITY = "runtime_filter_early_return_selectivity";
    public static final String ENABLE_TOPN_RUNTIME_FILTER = "enable_topn_runtime_filter";
    public static final String AGG_IN_FILTER_LIMIT = "agg_in_filter_limit";
    public static final String GLOBAL_RUNTIME_FILTER_RPC_HTTP_MIN_SIZE = "global_runtime_filter_rpc_http_min_size";
    public static final String ENABLE_JOIN_RUNTIME_FILTER_PUSH_DOWN = "enable_join_runtime_filter_push_down";
    public static final String ENABLE_JOIN_RUNTIME_BITSET_FILTER = "enable_join_runtime_bitset_filter";

    public static final String ENABLE_HASH_JOIN_RANGE_DIRECT_MAPPING_OPT = "enable_hash_join_range_direct_mapping_opt";
    public static final String ENABLE_HASH_JOIN_LINEAR_CHAINED_OPT = "enable_hash_join_linear_chained_opt";
    public static final String ENABLE_HASH_JOIN_SERIALIZE_FIXED_SIZE_STRING = "enable_hash_join_serialize_fixed_size_string";

    public static final String ENABLE_PIPELINE_LEVEL_MULTI_PARTITIONED_RF =
            "enable_pipeline_level_multi_partitioned_rf";

    public static final String ENABLE_COLUMN_EXPR_PREDICATE = "enable_column_expr_predicate";
    public static final String ENABLE_EXCHANGE_PASS_THROUGH = "enable_exchange_pass_through";
    public static final String ENABLE_EXCHANGE_PERF = "enable_exchange_perf";
    public static final String ENABLE_EXCHANGE_SINK_BUFFER_FLUSH =
            "enable_exchange_sink_buffer_flush";
    public static final String ENABLE_SLEEP_FUNCTION = "enable_sleep_function";

    public static final String SINGLE_NODE_EXEC_PLAN = "single_node_exec_plan";

    public static final String ALLOW_DEFAULT_PARTITION = "allow_default_partition";

    public static final String ENABLE_RANGE_DISTRIBUTION = "enable_range_distribution";

    public static final String ENABLE_TABLET_PRE_SPLIT = "enable_tablet_pre_split";

    public static final String ENABLE_PRUNE_ICEBERG_MANIFEST = "enable_prune_iceberg_manifest";

    public static final String ENABLE_READ_ICEBERG_PUFFIN_NDV = "enable_read_iceberg_puffin_ndv";

    public static final String ENABLE_ICEBERG_COLUMN_STATISTICS = "enable_iceberg_column_statistics";
    public static final String ENABLE_ICEBERG_METADATA_COUNT = "enable_iceberg_metadata_count";
    public static final String ENABLE_READ_ICEBERG_EQUALITY_DELETE_WITH_PARTITION_EVOLUTION =
            "enable_read_iceberg_equality_delete_with_partition_evolution";
    public static final String ENABLE_ICEBERG_EQ_DELETE_RUNTIME_FILTER_PRUNING =
            "enable_iceberg_eq_delete_runtime_filter_pruning";
    public static final String ENABLE_ICEBERG_FUNCTION_PREDICATE_PRUNING =
            "enable_iceberg_function_predicate_pruning";
    public static final String ICEBERG_ROW_DELTA_SALT_BUCKETS = "iceberg_row_delta_salt_buckets";
    public static final String ICEBERG_ROW_DELTA_SEGMENT_ROWS = "iceberg_row_delta_segment_rows";
    public static final String ENABLE_ICEBERG_MERGE_INSERT_SPREAD = "enable_iceberg_merge_insert_spread";
    public static final String ENABLE_DELTA_LAKE_COLUMN_STATISTICS = "enable_delta_lake_column_statistics";
    public static final String ENABLE_DELTA_LAKE_FUNCTION_PREDICATE_PRUNING =
            "enable_delta_lake_function_predicate_pruning";
    public static final String ENABLE_HIVE_FUNCTION_PREDICATE_PRUNING = "enable_hive_function_predicate_pruning";
    public static final String ENABLE_FLUSS_FUNCTION_PREDICATE_PRUNING = "enable_fluss_function_predicate_pruning";
    public static final String ENABLE_PAIMON_FUNCTION_PREDICATE_PRUNING = "enable_paimon_function_predicate_pruning";
    public static final String ENABLE_LIST_PARTITION_EXPRESSION_PRUNING = "enable_list_partition_expression_pruning";

    public static final String DISABLE_TABLE_STATS_FROM_METADATA_FOR_SINGLE_TABLE =
            "disable_table_stats_from_metadata_for_single_table";

    public static final String ENABLE_QUERY_TRIGGER_ANALYZE = "enable_query_trigger_analyze";

    public static final String ENABLE_PAIMON_COLUMN_STATISTICS = "enable_paimon_column_statistics";

    public static final String PLAN_MODE = "plan_mode";

    public static final String ENABLE_HIVE_COLUMN_STATS = "enable_hive_column_stats";

    public static final String ENABLE_WRITE_HIVE_EXTERNAL_TABLE = "enable_write_hive_external_table";

    public static final String ENABLE_HIVE_METADATA_CACHE_WITH_INSERT = "enable_hive_metadata_cache_with_insert";

    public static final String DEFAULT_TABLE_COMPRESSION = "default_table_compression";

    // In most cases, the partition statistics obtained from the hive metastore are empty.
    // Because we get partition statistics asynchronously for the first query of a table or partition,
    // if the gc of any service is caused, you can set the value to 100 for testing.
    public static final String HIVE_PARTITION_STATS_SAMPLE_SIZE = "hive_partition_stats_sample_size";

    public static final String ENABLE_CONNECTOR_SINK_GLOBAL_SHUFFLE = "enable_connector_sink_global_shuffle";
    // Ideally, we should use the variable `enable_connector_sink_global_shuffle` to control the global shuffle
    // behavior of all connectors. However, this session variable is currently default true, and we do not want
    // to default to enabling Iceberg's global shuffle for now, as it can cause significant performance degradation
    // when writing to fewer partitions. Therefore, we introduce a new invisible session variable with a default
    // false value temporarily. Once we can handle the shuffle behavior automatically to avoid some bad cases,
    // We will make it be controlled by the common connector session.
    // Deprecated: Use connector_sink_shuffle_mode instead
    public static final String ENABLE_ICEBERG_SINK_GLOBAL_SHUFFLE = "enable_iceberg_sink_global_shuffle";

    // Control global shuffle mode for connector table sink (Iceberg, Hive, File, etc.)
    // Supports three modes:
    // - force: Always enable global shuffle
    // - auto: Automatically decide based on partition count and backend count (adaptive)
    // - never: Never enable global shuffle
    // Default is "auto" for adaptive optimization.
    public static final String CONNECTOR_SINK_SHUFFLE_MODE = "connector_sink_shuffle_mode";

    // The absolute threshold of partition count to enable adaptive global shuffle.
    // When the estimated partition count is >= this value, adaptive shuffle will be enabled.
    // Default is 500 partitions.
    public static final String CONNECTOR_SINK_SHUFFLE_PARTITION_THRESHOLD = "connector_sink_shuffle_partition_threshold";

    // The ratio of partition count to backend count to enable adaptive global shuffle.
    // When estimated partition count >= backend count * this ratio, adaptive shuffle will be enabled.
    // Default is 2.0 (i.e., enable shuffle when partitions >= backends * 2).
    public static final String CONNECTOR_SINK_SHUFFLE_PARTITION_NODE_RATIO = "connector_sink_shuffle_partition_node_ratio";

    // Enable adaptive skewed-partition rebalancing on dedicated Hive/Iceberg sink global hash exchanges.
    public static final String ENABLE_CONNECTOR_SINK_SKEW_REBALANCE = "enable_connector_sink_skew_rebalance";

    // Gate adaptive skewed-partition rebalancing on per-destination SinkBuffer congestion and sustained-congestion
    // early checks. Disable to fall back to purely byte-driven rebalancing.
    public static final String ENABLE_CONNECTOR_SINK_SKEW_REBALANCE_BACKPRESSURE =
            "enable_connector_sink_skew_rebalance_backpressure";

    public static final String ENABLE_CONNECTOR_SINK_SPILL = "enable_connector_sink_spill";
    public static final String CONNECTOR_SINK_SPILL_MEM_LIMIT_THRESHOLD = "connector_sink_spill_mem_limit_threshold";
    public static final String CONNECTOR_SINK_SORT_SCOPE = "connector_sink_sort_scope";
    // Whether an INSERT honors write.distribution-mode=range of the target Iceberg table. Off by default: other engines
    // set the property on sorted tables, and honoring it takes more memory and can make the write slower.
    public static final String ENABLE_ICEBERG_WRITE_DISTRIBUTION_MODE = "enable_iceberg_write_distribution_mode";
    public static final String PIPELINE_SINK_DOP = "pipeline_sink_dop";
    public static final String ENABLE_ADAPTIVE_SINK_DOP = "enable_adaptive_sink_dop";
    public static final String RUNTIME_FILTER_SCAN_WAIT_TIME = "runtime_filter_scan_wait_time";
    public static final String RUNTIME_FILTER_ON_EXCHANGE_NODE = "runtime_filter_on_exchange_node";
    public static final String ENABLE_MULTI_COLUMNS_ON_GLOBAL_RUNTIME_FILTER =
            "enable_multicolumn_global_runtime_filter";

    public static final String ENABLE_MULTI_COLUMNS_ON_GLOBAL_RUNTIME_FILTER_V2 =
            "enable_multicolumn_global_runtime_filter_v2";

    // command, file
    public static final String TRACE_LOG_MODE = "trace_log_mode";
    public static final String TRACE_LOG_LEVEL = "trace_log_level";
    public static final String JOIN_IMPLEMENTATION_MODE = "join_implementation_mode";
    public static final String JOIN_IMPLEMENTATION_MODE_V2 = "join_implementation_mode_v2";

    public static final String STATISTIC_COLLECT_PARALLEL = "statistic_collect_parallel";

    public static final String STATISTIC_META_COLLECT_PARALLEL = "statistic_meta_collect_parallel";

    // Bounded-cost external-table statistics-scan budgets. Set by the external ANALYZE job (from Config or
    // ANALYZE ... PROPERTIES) and read by IcebergScanNode when building connector scan params; INVISIBLE
    // because they are an internal transport channel, not a user-tunable knob.
    public static final String EXTERNAL_STATS_SCAN_BYTES_CAP = "external_stats_scan_bytes_cap";
    public static final String EXTERNAL_STATS_SCAN_FILES_CAP = "external_stats_scan_files_cap";
    public static final String EXTERNAL_STATS_SCAN_ROWS_CAP = "external_stats_scan_rows_cap";
    public static final String EXTERNAL_STATS_SCAN_WEIGHTED = "external_stats_scan_weighted";

    public static final String ENABLE_ANALYZE_PHASE_PRUNE_COLUMNS = "enable_analyze_phase_prune_columns";

    public static final String ENABLE_SHOW_ALL_VARIABLES = "enable_show_all_variables";

    public static final String ENABLE_QUERY_DEBUG_TRACE = "enable_query_debug_trace";

    public static final String INTERPOLATE_PASSTHROUGH = "interpolate_passthrough";

    public static final String HASH_JOIN_INTERPOLATE_PASSTHROUGH = "hash_join_interpolate_passthrough";

    public static final String PARSE_TOKENS_LIMIT = "parse_tokens_limit";

    public static final String ENABLE_SORT_AGGREGATE = "enable_sort_aggregate";
    public static final String ENABLE_PER_BUCKET_OPTIMIZE = "enable_per_bucket_optimize";
    public static final String ENABLE_PARTITION_BUCKET_OPTIMIZE = "enable_partition_bucket_optimize";
    public static final String ENABLE_BUCKET_AWARE_EXECUTION_ON_LAKE = "enable_bucket_aware_execution_on_lake";
    public static final String LAKE_BUCKET_ASSIGN_MODE = "lake_bucket_assign_mode";
    public static final String ENABLE_GROUP_EXECUTION = "enable_group_execution";
    public static final String GROUP_EXECUTION_GROUP_SCALE = "group_execution_group_scale";
    public static final String GROUP_EXECUTION_MAX_GROUPS = "group_execution_max_groups";
    public static final String GROUP_EXECUTION_MIN_SCAN_ROWS = "group_execution_min_scan_rows";

    public static final String ENABLE_PARALLEL_MERGE = "enable_parallel_merge";
    public static final String PARALLEL_MERGE_LATE_MATERIALIZATION_MODE = "parallel_merge_late_materialization_mode";
    public static final String ENABLE_QUERY_QUEUE = "enable_query_queue";
    public static final String EXEC_MODE = "exec_mode";

    public static final String WINDOW_PARTITION_MODE = "window_partition_mode";

    public static final String ENABLE_SCAN_DATACACHE = "enable_scan_datacache";
    public static final String ENABLE_POPULATE_DATACACHE = "enable_populate_datacache";
    public static final String POPULATE_DATACACHE_MODE = "populate_datacache_mode";
    public static final String ENABLE_DATACACHE_ASYNC_POPULATE_MODE = "enable_datacache_async_populate_mode";
    public static final String ENABLE_DATACACHE_IO_ADAPTOR = "enable_datacache_io_adaptor";
    public static final String DATACACHE_EVICT_PROBABILITY = "datacache_evict_probability";

    // The following configurations will be deprecated, and we use the `datacache` suffix instead.
    // But it is temporarily necessary to keep them for a period of time to be compatible with
    // the old session variable names.
    public static final String ENABLE_SCAN_BLOCK_CACHE = "enable_scan_block_cache";
    public static final String ENABLE_POPULATE_BLOCK_CACHE = "enable_populate_block_cache";

    public static final String ENABLE_FILE_METACACHE = "enable_file_metacache";
    public static final String ENABLE_FILE_PAGECACHE = "enable_file_pagecache";
    public static final String HUDI_MOR_FORCE_JNI_READER = "hudi_mor_force_jni_reader";
    public static final String PAIMON_FORCE_JNI_READER = "paimon_force_jni_reader";
    public static final String PAIMON_GLOBAL_INDEX_MODE = "paimon_global_index_mode";
    public static final String PAIMON_READER_MODE = "paimon_reader_mode";
    public static final String AVRO_USE_JNI_READER = "avro_use_jni_reader";
    public static final String ENABLE_DYNAMIC_PRUNE_SCAN_RANGE = "enable_dynamic_prune_scan_range";
    public static final String ENABLE_RUNTIME_FILTER_SCAN_RANGE_PRUNING = "enable_runtime_filter_scan_range_pruning";
    public static final String ENABLE_ICEBERG_PARALLEL_SCAN_PLANNING = "enable_iceberg_parallel_scan_planning";
    public static final String IO_TASKS_PER_SCAN_OPERATOR = "io_tasks_per_scan_operator";
    public static final String CONNECTOR_IO_TASKS_PER_SCAN_OPERATOR = "connector_io_tasks_per_scan_operator";
    public static final String ENABLE_CONNECTOR_ADAPTIVE_IO_TASKS = "enable_connector_adaptive_io_tasks";
    public static final String CONNECTOR_IO_TASKS_SLOW_IO_LATENCY_MS = "connector_io_tasks_slow_io_latency_ms";
    public static final String SCAN_USE_QUERY_MEM_RATIO = "scan_use_query_mem_ratio";
    public static final String CONNECTOR_SCAN_USE_QUERY_MEM_RATIO = "connector_scan_use_query_mem_ratio";
    public static final String CONNECTOR_SINK_COMPRESSION_CODEC = "connector_sink_compression_codec";

    public static final String CONNECTOR_SINK_TARGET_MAX_FILE_SIZE = "connector_sink_target_max_file_size";
    public static final String ENABLE_CONNECTOR_SPLIT_IO_TASKS = "enable_connector_split_io_tasks";
    public static final String ENABLE_QUERY_CACHE = "enable_query_cache";
    public static final String QUERY_CACHE_FORCE_POPULATE = "query_cache_force_populate";
    public static final String QUERY_CACHE_ENTRY_MAX_BYTES = "query_cache_entry_max_bytes";
    public static final String QUERY_CACHE_ENTRY_MAX_ROWS = "query_cache_entry_max_rows";

    // We assume that for PRIMARY_KEYS and UNIQUE_KEYS, the latest partitions are hot partitions that are updated
    // frequently, so it should not be cached in query cache since its disruptive cache invalidation.
    public static final String QUERY_CACHE_HOT_PARTITION_NUM = "query_cache_hot_partition_num";

    public static final String QUERY_CACHE_AGG_CARDINALITY_LIMIT = "query_cache_agg_cardinality_limit";
    public static final String TRANSMISSION_ENCODE_LEVEL = "transmission_encode_level";
    public static final String RPC_HTTP_MIN_SIZE = "rpc_http_min_size";

    public static final String NESTED_MV_REWRITE_MAX_LEVEL = "nested_mv_rewrite_max_level";
    public static final String ENABLE_MATERIALIZED_VIEW_REWRITE = "enable_materialized_view_rewrite";
    public static final String ENABLE_MATERIALIZED_VIEW_UNION_REWRITE = "enable_materialized_view_union_rewrite";
    public static final String MATERIALIZED_VIEW_UNION_REWRITE_MODE = "materialized_view_union_rewrite_mode";
    public static final String ENABLE_MATERIALIZED_VIEW_TRANSPARENT_UNION_REWRITE =
            "enable_materialized_view_transparent_union_rewrite";

    public static final String ENABLE_MATERIALIZED_VIEW_REWRITE_PARTITION_COMPENSATE =
            "enable_materialized_view_rewrite_partition_compensate";
    public static final String ENABLE_MATERIALIZED_VIEW_AGG_PUSHDOWN_REWRITE
            = "enable_materialized_view_agg_pushdown_rewrite";
    public static final String ENABLE_MATERIALIZED_VIEW_AGG_PUSHDOWN_REWRITE_V2 =
            "enable_materialized_view_agg_pushdown_rewrite_v2";
    public static final String ENABLE_MATERIALIZED_VIEW_TIMESERIES_AGG_PUSHDOWN_REWRITE =
            "enable_materialized_view_timeseries_agg_pushdown_rewrite";

    public static final String ENABLE_MATERIALIZED_VIEW_TEXT_MATCH_REWRITE =
            "enable_materialized_view_text_match_rewrite";
    public static final String MATERIALIZED_VIEW_SUBQUERY_TEXT_MATCH_MAX_COUNT =
            "materialized_view_subquery_text_match_max_count";

    public static final String LARGE_DECIMAL_UNDERLYING_TYPE = "large_decimal_underlying_type";

    // Deprecated: an Iceberg identity partition column always takes its value from the partition metadata.
    @Deprecated
    public static final String ENABLE_ICEBERG_IDENTITY_COLUMN_OPTIMIZE = "enable_iceberg_identity_column_optimize";

    public static final String ENABLE_ICEBERG_COMPACTION_WITH_ROW_LINEAGE =
            "enable_iceberg_compaction_with_row_lineage";
    public static final String ENABLE_PIPELINE_LEVEL_SHUFFLE = "enable_pipeline_level_shuffle";
    public static final String EXCHANGE_HASH_FUNCTION_VERSION = "exchange_hash_function_version";

    public static final String ENABLE_PLAN_SERIALIZE_CONCURRENTLY = "enable_plan_serialize_concurrently";

    public static final String ENABLE_STRICT_ORDER_BY = "enable_strict_order_by";
    private static final String ENABLE_FINE_GRAINED_RANGE_PREDICATE = "enable_fine_grained_range_predicate";

    private static final String ENABLE_RESULT_SINK_ACCUMULATE = "enable_result_sink_accumulate";

    public static final String ENABLE_WAIT_DEPENDENT_EVENT = "enable_wait_dependent_event";

    public static final String ENABLE_PHASED_SCHEDULER = "enable_phased_scheduler";
    public static final String PHASED_SCHEDULER_MAX_CONCURRENCY = "phased_scheduler_max_concurrency";
    public static final String ENABLE_SINGLE_NODE_SCHEDULE = "enable_single_node_schedule";

    public static final String CUSTOM_QUERY_ID = "custom_query_id";

    // Access ORC columns by name. By default, columns in ORC files are accessed by
    // their ordinal position in the Hive table definition.
    public static final String ORC_USE_COLUMN_NAMES = "orc_use_column_names";

    public static final String ENABLE_EXECUTION_ONLY = "enable_execution_only";

    public static final String ENABLE_PIPELINE_EVENT_SCHEDULER = "enable_pipeline_event_scheduler";

    public static final String ENABLE_SPLIT_TOPN_AGG = "enable_split_topn_agg";

    public static final String SPLIT_TOPN_AGG_LIMIT = "enable_split_topn_agg_limit";

    public static final String ENABLE_DISTINCT_AGG_OVER_WINDOW =
            "enable_distinct_agg_over_window";

    public static final String OPTIMIZE_DISTINCT_AGG_OVER_FRAMED_WINDOW =
            "optimize_distinct_agg_over_framed_window";

    public static final String CUSTOM_SESSION_NAME = "custom_session_name";
    public static final int CUSTOM_SESSION_NAME_MAX_LENGTH = 64;

    // Flag to control whether to proxy follower's query statement to leader/follower.
    public enum FollowerQueryForwardMode {
        DEFAULT,    // proxy queries by the follower's replay progress (default)
        FOLLOWER,   // proxy queries to follower no matter the follower's replay progress
        LEADER      // proxy queries to leader no matter the follower's replay progress
    }

    public static final String FOLLOWER_QUERY_FORWARD_MODE = "follower_query_forward_mode";

    public static final String ENABLE_ARRAY_DISTINCT_AFTER_AGG_OPT = "enable_array_distinct_after_agg_opt";

    public enum MaterializedViewRewriteMode {
        DISABLE,            // disable materialized view rewrite
        DEFAULT,            // default, choose the materialized view or not by cost optimizer
        DEFAULT_OR_ERROR,   // default, but throw exception if no materialized view is not chosen.
        FORCE,              // force to choose the materialized view if possible, otherwise use the original query
        FORCE_OR_ERROR;     // force to choose the materialized view if possible, throw exception if no materialized view is
        // not chosen.

        public static String MODE_DISABLE = DISABLE.toString();
        public static String MODE_DEFAULT = DEFAULT.toString();
        public static String MODE_DEFAULT_OR_ERROR = DEFAULT_OR_ERROR.toString();
        public static String MODE_FORCE = FORCE.toString();
        public static String MODE_FORCE_OR_ERROR = FORCE_OR_ERROR.toString();

        public static MaterializedViewRewriteMode parse(String str) {
            return EnumUtils.getEnumIgnoreCase(MaterializedViewRewriteMode.class, str);
        }
    }

    public static final String MATERIALIZED_VIEW_REWRITE_MODE = "materialized_view_rewrite_mode";

    public static final String ENABLE_MATERIALIZED_VIEW_REWRITE_FOR_INSERT = "enable_materialized_view_for_insert";

    public static final String ENABLE_SYNC_MATERIALIZED_VIEW_REWRITE = "enable_sync_materialized_view_rewrite";
    public static final String ENABLE_FORCE_RULE_BASED_MV_REWRITE =
            "enable_force_rule_based_mv_rewrite";

    public static final String ENABLE_MATERIALIZED_VIEW_VIEW_DELTA_REWRITE =
            "enable_materialized_view_view_delta_rewrite";
    public static final String ENABLE_MATERIALIZED_VIEW_MULTI_STAGES_REWRITE =
            "enable_materialized_view_multi_stages_rewrite";
    public static final String MATERIALIZED_VIEW_MAX_RELATION_MAPPING_SIZE =
            "materialized_view_max_relation_mapping_size";

    public static final String MATERIALIZED_VIEW_JOIN_SAME_TABLE_PERMUTATION_LIMIT =
            "materialized_view_join_same_table_permutation_limit";

    public static final String ENABLE_MATERIALIZED_VIEW_SINGLE_TABLE_VIEW_DELTA_REWRITE =
            "enable_materialized_view_single_table_view_delta_rewrite";

    @Deprecated
    public static final String ANALYZE_FOR_MV = "analyze_mv";
    public static final String QUERY_EXCLUDING_MV_NAMES = "query_excluding_mv_names";
    public static final String QUERY_INCLUDING_MV_NAMES = "query_including_mv_names";
    public static final String ENABLE_MATERIALIZED_VIEW_REWRITE_GREEDY_MODE =
            "enable_materialized_view_rewrite_greedy_mode";

    public static final String ENABLE_MATERIALIZED_VIEW_PLAN_CACHE = "enable_materialized_view_plan_cache";

    public static final String ENABLE_MATERIALIZED_VIEW_CONCURRENT_PREPARE =
            "enable_materialized_view_concurrent_prepare";

    public static final String ENABLE_VIEW_BASED_MV_REWRITE = "enable_view_based_mv_rewrite";

    public static final String ENABLE_CBO_VIEW_BASED_MV_REWRITE = "enable_cbo_view_based_mv_rewrite";
    public static final String ENABLE_CBO_BASED_MV_REWRITE = "enable_cbo_based_mv_rewrite";

    public static final String ENABLE_IVM_REFRESH = "enable_ivm_refresh";
    public static final String TVR_TARGET_MVID = "tvr_target_mvid";
    public static final String ENABLE_ADAPTIVE_LOAD_SPILL_MERGE = "enable_adaptive_load_spill_merge";
    public static final String ADAPTIVE_LOAD_SPILL_MERGE_MIN_BYTES = "adaptive_load_spill_merge_min_bytes";
    public static final String ADAPTIVE_LOAD_SPILL_MERGE_TASKS = "adaptive_load_spill_merge_tasks";
    public static final String ENABLE_IVM_MV_SCAN_SORT_KEY_JOIN_KEYS = "enable_ivm_mv_scan_sort_key_join_keys";

    public static final String ENABLE_SPM_REWRITE = "enable_spm_rewrite";
    public static final String SPM_REWRITE_TIMEOUT_MS = "spm_rewrite_timeout_ms";

    public static final String ENABLE_BIG_QUERY_LOG = "enable_big_query_log";
    public static final String BIG_QUERY_LOG_CPU_SECOND_THRESHOLD = "big_query_log_cpu_second_threshold";
    public static final String BIG_QUERY_LOG_SCAN_BYTES_THRESHOLD = "big_query_log_scan_bytes_threshold";
    public static final String BIG_QUERY_LOG_SCAN_ROWS_THRESHOLD = "big_query_log_scan_rows_threshold";
    public static final String BIG_QUERY_PROFILE_THRESHOLD = "big_query_profile_threshold";
    public static final String PROFILE_LOG_LATENCY_THRESHOLD_MS = "profile_log_latency_threshold_ms";

    public static final String SQL_DIALECT = "sql_dialect";

    // Is Trino dialect downgraded to Starrocks
    public static final String ENABLE_DIALECT_DOWNGRADE = "enable_dialect_downgrade";

    public static final String ENABLE_OUTER_JOIN_REORDER = "enable_outer_join_reorder";

    public static final String CBO_REORDER_THRESHOLD_USE_EXHAUSTIVE = "cbo_reorder_threshold_use_exhaustive";
    public static final String ENABLE_REWRITE_SUM_BY_ASSOCIATIVE_RULE = "enable_rewrite_sum_by_associative_rule";
    public static final String ENABLE_REWRITE_SIMPLE_AGG_TO_META_SCAN = "enable_rewrite_simple_agg_to_meta_scan";
    public static final String ENABLE_REWRITE_SIMPLE_AGG_TO_HDFS_SCAN = "enable_rewrite_simple_agg_to_hdfs_scan";
    public static final String ENABLE_REWRITE_PARTITION_COLUMN_MINMAX = "enable_rewrite_partition_column_minmax";
    public static final String ENABLE_MIN_MAX_OPTIMIZATION = "enable_min_max_optimization";
    public static final String ENABLE_PRUNE_COMPLEX_TYPES = "enable_prune_complex_types";
    public static final String ENABLE_SUBFIELD_NO_COPY = "enable_subfield_no_copy";
    public static final String ENABLE_PRUNE_COMPLEX_TYPES_IN_UNNEST = "enable_prune_complex_types_in_unnest";
    public static final String RANGE_PRUNER_PREDICATES_MAX_LEN = "range_pruner_max_predicate";
    public static final String ENABLE_EVALUATE_SCHEMA_SCAN_RULE = "enable_evaluate_schema_scan_rule";

    public static final String GROUP_CONCAT_MAX_LEN = "group_concat_max_len";

    public static final String MAX_ARRAY_LENGTH = "max_array_length";

    // These parameters are experimental. They may be removed in the future
    public static final String SPILL_MEM_TABLE_SIZE = "spill_mem_table_size";
    public static final String SPILL_MEM_TABLE_NUM = "spill_mem_table_num";
    public static final String SPILL_MEM_LIMIT_THRESHOLD = "spill_mem_limit_threshold";
    public static final String SPILL_OPERATOR_MIN_BYTES = "spill_operator_min_bytes";
    public static final String SPILL_OPERATOR_MAX_BYTES = "spill_operator_max_bytes";
    public static final String SPILL_REVOCABLE_MAX_BYTES = "spill_revocable_max_bytes";
    public static final String SPILL_ENABLE_DIRECT_IO = "spill_enable_direct_io";
    public static final String SPILL_ENABLE_COMPACTION = "spill_enable_compaction";
    // only used in test. spill_mode="RANDOM"
    public static final String SPILL_RAND_RATIO = "spill_rand_ratio";
    public static final String SPILL_ENCODE_LEVEL = "spill_encode_level";
    public static final String SPILL_STORAGE_VOLUME = "spill_storage_volume";

    // full_sort_max_buffered_{rows,bytes} are thresholds that limits input size of partial_sort
    // in full sort.
    public static final String FULL_SORT_MAX_BUFFERED_ROWS = "full_sort_max_buffered_rows";

    public static final String FULL_SORT_MAX_BUFFERED_BYTES = "full_sort_max_buffered_bytes";

    // Used by full sort inorder to permute only order-by columns in cascading merging phase, after
    // that, non-order-by output columns are permuted according to the ordinal column.
    public static final String FULL_SORT_LATE_MATERIALIZATION_V2 = "full_sort_late_materialization_v2";
    public static final String FULL_SORT_LATE_MATERIALIZATION = "full_sort_late_materialization";

    // For group-by-count-distinct query like select a, count(distinct b) from t group by a, if group-by column a
    // is low-cardinality while count-distinct column b is high-cardinality, there exists a performance bottleneck
    // if column a is a0 for the majority rows, since the data is shuffle by only column a, so one PipelineDriver will
    // tackle with the majority portion of data that can not scale to multi-machines or multi-cores. so we add a
    // bucket column produced from evaluation of expression hash(b)%num_buckets to the partition-by column of shuffle
    // ExchangeNode to make the computation scale-out to multi-machines/multi-cores.
    // Here: count_distinct_column_buckets means the num_buckets and enable_distinct_column_bucketization is switch to
    // control on/off of this bucketization optimization.
    public static final String DISTINCT_COLUMN_BUCKETS = "count_distinct_column_buckets";
    public static final String ENABLE_DISTINCT_COLUMN_BUCKETIZATION = "enable_distinct_column_bucketization";
    public static final String DATA_SKEW_ROW_PERCENTAGE_THRESHOLD = "data_skew_row_percentage_threshold";
    public static final String ENABLE_FORCE_GROUP_BY_SKEW_ELIMINATE_WHEN_SKEWED =
            "enable_force_group_by_skew_eliminate_when_skewed";
    public static final String ENABLE_SPLIT_WINDOW_SKEW_TO_UNION = "enable_split_window_skew_to_union";
    public static final String ENABLE_WINDOW_SKEW_MERGE_SORT = "enable_window_skew_merge_sort";
    public static final String HDFS_BACKEND_SELECTOR_SCAN_RANGE_SHUFFLE = "hdfs_backend_selector_scan_range_shuffle";

    public static final String SQL_QUOTE_SHOW_CREATE = "sql_quote_show_create";

    public static final String ENABLE_PLAN_VALIDATION = "enable_plan_validation";

    public static final String ENABLE_OPTIMIZER_RULE_DEBUG = "enable_optimizer_rule_debug";

    public static final String ENABLE_STRICT_TYPE = "enable_strict_type";

    public static final String PARTIAL_UPDATE_MODE = "partial_update_mode";

    public static final String ENABLE_INSERT_PARTIAL_UPDATE = "enable_insert_partial_update";

    public static final String SCAN_OR_TO_UNION_LIMIT = "scan_or_to_union_limit";

    public static final String SCAN_OR_TO_UNION_THRESHOLD = "scan_or_to_union_threshold";

    public static final String ONE_TABLET_OPT_MAX_TABLET_ROWS = "one_tablet_opt_max_tablet_rows";

    public static final String ENABLE_PUSHDOWN_OR_PREDICATE = "enable_pushdown_or_predicate";
    public static final String ENABLE_SHOW_PREDICATE_TREE_IN_PROFILE = "enable_show_predicate_tree_in_profile";
    public static final String MAX_PUSHDOWN_OR_PREDICATES = "max_pushdown_or_predicates";

    public static final String SELECT_RATIO_THRESHOLD = "select_ratio_threshold";

    public static final String DISABLE_FUNCTION_FOLD_CONSTANTS = "disable_function_fold_constants";

    public static final String ENABLE_SIMPLIFY_CASE_WHEN = "enable_simplify_case_when";

    public static final String ENABLE_COUNT_STAR_OPTIMIZATION = "enable_count_star_optimization";

    public static final String ENABLE_PARTITION_COLUMN_VALUE_ONLY_OPTIMIZATION =
            "enable_partition_column_value_only_optimization";

    public static final String WAREHOUSE_NAME = "warehouse";

    public static final String HDFS_BACKEND_SELECTOR_HASH_ALGORITHM = "hdfs_backend_selector_hash_algorithm";

    public static final String HDFS_BACKEND_SELECTOR_FORCE_REBALANCE = "hdfs_backend_selector_force_rebalance";

    public static final String HDFS_BACKEND_SELECTOR_CACHE_REPLICA_NUM = "hdfs_backend_selector_cache_replica_num";

    public static final String CONSISTENT_HASH_VIRTUAL_NUMBER = "consistent_hash_virtual_number";

    public static final String ENABLE_COLLECT_TABLE_LEVEL_SCAN_STATS = "enable_collect_table_level_scan_stats";

    public static final String HIVE_TEMP_STAGING_DIR = "hive_temp_staging_dir";

    // binary, json, compact
    public static final String THRIFT_PLAN_PROTOCOL = "thrift_plan_protocol";

    public static final String COUNT_DISTINCT_IMPLEMENTATION = "count_distinct_implementation";

    public static final String ENABLE_COUNT_DISTINCT_REWRITE_BY_HLL_BITMAP = "enable_count_distinct_rewrite_by_hll_bitmap";

    // 0 means disable interleaving, positive value sets the group size, but adaptively enable interleaving,
    // negative value means force interleaving under the group size of abs(interleaving_group_size)
    public static final String INTERLEAVING_GROUP_SIZE = "interleaving_group_size";

    public static final String CBO_PUSHDOWN_TOPN_LIMIT = "cbo_push_down_topn_limit";

    public static final String ENABLE_AI_TOPN_PUSHDOWN = "enable_ai_topn_pushdown";
    public static final String AI_TOPN_PUSHDOWN_MAX_GLOBAL_LIMIT = "ai_topn_pushdown_max_global_limit";

    public static final String CBO_PUSHDOWN_DISTINCT_LIMIT = "cbo_push_down_distinct_limit";

    public static final String ENABLE_AGGREGATION_PIPELINE_SHARE_LIMIT = "enable_aggregation_pipeline_share_limit";

    public static final String ENABLE_EXPR_PRUNE_PARTITION = "enable_expr_prune_partition";

    public static final String ALLOW_HIVE_WITHOUT_PARTITION_FILTER = "allow_hive_without_partition_filter";

    public static final String ALLOW_LAKE_WITHOUT_PARTITION_FILTER = "allow_lake_without_partition_filter";

    public static final String SCAN_HIVE_PARTITION_NUM_LIMIT = "scan_hive_partition_num_limit";

    public static final String SCAN_OLAP_PARTITION_NUM_LIMIT = "scan_olap_partition_num_limit";

    public static final String SCAN_LAKE_PARTITION_NUM_LIMIT = "scan_lake_partition_num_limit";

    public static final String PLAN_FRAGMENT_NUM_LIMIT = "plan_fragment_num_limit";

    public static final String ENABLE_CROSS_JOIN = "enable_cross_join";

    public static final String ENABLE_NESTED_LOOP_JOIN = "enable_nested_loop_join";

    public static final String AUDIT_EXECUTE_STMT = "audit_execute_stmt";

    public static final String CROSS_JOIN_COST_PENALTY = "cross_join_cost_penalty";

    public static final String CBO_DERIVE_RANGE_JOIN_PREDICATE = "cbo_derive_range_join_predicate";

    public static final String CBO_DERIVE_JOIN_IS_NULL_PREDICATE = "cbo_derive_join_is_null_predicate";

    public static final String CBO_DECIMAL_CAST_STRING_STRICT = "cbo_decimal_cast_string_strict";

    public static final String CBO_EQ_BASE_TYPE = "cbo_eq_base_type";

    public static final String ENABLE_SHORT_CIRCUIT = "enable_short_circuit";

    public static final String ENABLE_PREPARE_STMT = "enable_prepare_stmt";

    public static final String ENABLE_HYPERSCAN_VEC = "enable_hyperscan_vec";

    // whether rewrite bitmap_union(to_bitmap(x)) to bitmap_agg(x) directly.
    public static final String ENABLE_REWRITE_BITMAP_UNION_TO_BITMAP_AGG = "enable_rewrite_bitmap_union_to_bitamp_agg";

    public static final String ENABLE_PREDICATE_MOVE_AROUND = "enable_predicate_move_around";

    public static final String JIT_LEVEL = "jit_level";

    // ann params like: nprobe
    public static final String ANN_PARAMS = "ann_params";

    public static final String PQ_REFINE_FACTOR = "pq_refine_factor";

    public static final String K_FACTOR = "k_factor";

    public static final String ENABLE_VECTOR_INDEX_REFINE = "enable_vector_index_refine";

    /**
     * Used to split files stored in dfs such as object storage or hdfs into smaller files.
     */
    public static final String CONNECTOR_MAX_SPLIT_SIZE = "connector_max_split_size";

    /**
     * BE can split file of some specific formats, so FE don't need to split at all.
     * But if a file is very huge, we still want FE to split them to more BEs.
     * And this parameter is to define how huge this file is.
     */
    public static final String CONNECTOR_HUGE_FILE_SIZE = "connector_huge_file_size";

    public static final String ENABLE_CONNECTOR_SINK_WRITER_SCALING = "enable_connector_sink_writer_scaling";

    public static final String ENABLE_CONSTANT_EXECUTE_IN_FE = "enable_constant_execute_in_fe";

    // A group of like predicates with the same column and concatenated by OR, can be consolidated into
    // regexp predicate, only the number of like predicates is not less that `like_predicate_consolidate_min`
    // would be consolidated, since when the number of like predicates is too small, its corresponding
    // regexp predicate is less efficient than like predicates.
    public static final String LIKE_PREDICATE_CONSOLIDATE_MIN = "like_predicate_consolidate_min";

    public static final String CONNECTOR_REMOTE_FILE_ASYNC_QUEUE_SIZE = "connector_remote_file_async_queue_size";
    public static final String CONNECTOR_REMOTE_FILE_ASYNC_TASK_SIZE = "connector_remote_file_async_task_size";
    public static final String ENABLE_CONNECTOR_INCREMENTAL_SCAN_RANGES = "enable_connector_incremental_scan_ranges";
    public static final String CONNECTOR_INCREMENTAL_SCAN_RANGE_SIZE = "connector_incremental_scan_ranges_size";
    public static final String ENABLE_CONNECTOR_ASYNC_LIST_PARTITIONS = "enable_connector_async_list_partitions";
    public static final String ENABLE_CONNECTOR_DEPLOY_SCAN_RANGES_BACKGROUND =
            "enable_connector_deploy_scan_ranges_background";
    public static final String ENABLE_PLAN_ANALYZER = "enable_plan_analyzer";

    public static final String ENABLE_PLAN_ADVISOR = "enable_plan_advisor";
    public static final String ENABLE_PLAN_ADVISOR_BLACKLIST = "enable_plan_advisor_blacklist";
    public static final String ENABLE_BOUNDED_FORCE_PREAGGREGATION = "enable_bounded_force_preaggregation";

    public static final String DISABLE_GENERATED_COLUMN_REWRITE = "disable_generated_column_rewrite";

    public static final String ENABLE_PUSH_DOWN_PRE_AGG_WITH_RANK = "enable_push_down_pre_agg_with_rank";

    public static final String INSERT_LOCAL_SHUFFLE_FOR_WINDOW_PRE_AGG = "insert_local_shuffle_for_window_pre_agg";

    public static final String ENABLE_REWRITE_UNNEST_BITMAP_TO_ARRAY = "enable_rewrite_unnest_bitmap_to_array";

    public static final String ENABLE_SCAN_PREDICATE_EXPR_REUSE = "enable_scan_predicate_expr_reuse";
    public static final String ENABLE_PREDICATE_EXPR_REUSE = "enable_predicate_expr_reuse";
    public static final String ENABLE_SHARE_JSON_PARSE = "enable_share_json_parse";
    public static final String SHARE_JSON_PARSE_MIN_EXTRACTIONS = "share_json_parse_min_extractions";
    public static final String ENABLE_PARQUET_READER_BLOOM_FILTER = "enable_parquet_reader_bloom_filter";
    public static final String ENABLE_PARQUET_READER_PAGE_INDEX = "enable_parquet_reader_page_index";

    public static final String ENABLE_REWRITE_OR_TO_UNION_ALL_JOIN = "enable_rewrite_or_to_union_all_join";

    public static final String MAX_OR_TO_UNION_ALL_JOIN_PREDICATES = "max_or_to_union_all_join_predicates";

    // 0 for disable, 1 for too many data; 2 for force
    public static final String TOPN_FILTER_BACK_PRESSURE_MODE = "topn_filter_back_pressure_mode";
    public static final String BACK_PRESSURE_MAX_ROUNDS = "back_pressure_back_rounds";
    public static final String BACK_PRESSURE_THROTTLE_TIME_UPPER_BOUND = "back_pressure_throttle_time_upper_bound";
    // TopN runtime-filter back-pressure tuning knobs for the lake/connector self-enabled path.
    public static final String TOPN_FILTER_BACK_PRESSURE_IO_TASKS = "topn_filter_back_pressure_io_tasks";
    public static final String ENABLE_TOPN_FILTER_BACK_PRESSURE =
            "enable_topn_filter_back_pressure";
    public static final String TOPN_BACK_PRESSURE_MAX_ROUNDS = "topn_back_pressure_max_rounds";
    public static final String TOPN_BACK_PRESSURE_NUM_ROWS = "topn_back_pressure_num_rows";
    public static final String TOPN_BACK_PRESSURE_THROTTLE_TIME_MS = "topn_back_pressure_throttle_time_ms";
    public static final String TOPN_BACK_PRESSURE_THROTTLE_TIME_UPPER_BOUND_MS =
            "topn_back_pressure_throttle_time_upper_bound_ms";

    public static final String LOWER_UPPER_SUPPORT_UTF8 = "lower_upper_support_utf8";
    public static final String NGRAM_SEARCH_SUPPORT_UTF8 = "ngram_search_support_utf8";

    public static final String SEMI_JOIN_DEDUPLICATE_MODE = "semi_join_deduplicat_mode";
    public static final String ENABLE_INNER_JOIN_TO_SEMI = "enable_inner_join_to_semi";
    public static final String ENABLE_JOIN_REORDER_BEFORE_DEDUPLICATE = "enable_join_reorder_before_deduplicate";
    public static final String JOIN_REORDER_DRIVING_TABLE_MAX_ELEMENT = "join_reorder_driving_table_max_element";

    public static final String CBO_PUSH_DOWN_DISTINCT = "cbo_push_down_distinct";

    public static final String ENABLE_DATACACHE_SHARING = "enable_datacache_sharing";
    public static final String DATACACHE_SHARING_WORK_PERIOD = "datacache_sharing_work_period";
    public static final String HISTORICAL_NODES_MIN_UPDATE_INTERVAL = "historical_nodes_min_update_interval";

    public static final String COLUMN_VIEW_CONCAT_ROWS_LIMIT = "column_view_concat_rows_limit";
    public static final String COLUMN_VIEW_CONCAT_BYTES_LIMIT = "column_view_concat_bytes_limit";
    public static final String ENABLE_DEFER_PROJECT_AFTER_TOPN = "enable_defer_project_after_topn";

    public static final String ENABLE_MULTI_CAST_LIMIT_PUSH_DOWN = "enable_multi_cast_limit_push_down";
    public static final String ENABLE_GLOBAL_LATE_MATERIALIZATION = "enable_global_late_materialization";
    public static final String GLOBAL_LATE_MATERIALIZE_MAX_FETCH_OPS = "global_late_materialization_max_fetch_ops";
    public static final String GLOBAL_LATE_MATERIALIZE_MAX_LIMIT = "global_late_materialization_max_limit";
    public static final String ENABLE_GLOBAL_LATE_MATERIALIZATION_COST_BASED =
            "enable_global_late_materialization_cost_based";

    public static final String ENABLE_DROP_TABLE_CHECK_MV_DEPENDENCY = "enable_drop_table_check_mv_dependency";

    public static final String ENABLE_DESENSITIZE_EXPLAIN = "enable_desensitize_explain";

    /**
     * When true, EXPLAIN output may include extended sections (e.g. query queue info at COSTS/VERBOSE level).
     * Extensible for future explain-related features. Default false to preserve original explain output.
     */
    public static final String ENABLE_EXTENDED_EXPLAIN = "enable_extended_explain";

    public static final String ENABLE_FULL_SORT_USE_GERMAN_STRING = "enable_full_sort_use_german_string";

    public static final String ENABLE_INSERT_SELECT_EXTERNAL_AUTO_REFRESH = "enable_insert_select_external_auto_refresh";
    public static final String ENABLE_PREDICATE_COL_LATE_MATERIALIZE = "enable_predicate_col_late_materialize";

    public static final String PUSH_DOWN_HEAVY_EXPRS = "push_down_heavy_exprs";

    public static final String TOPN_PUSH_DOWN_AGG_MODE = "topn_push_down_agg_mode";

    public static final String ENABLE_LABELED_COLUMN_STATISTIC_OUTPUT = "enable_labeled_column_statistic_output";

    public static final String DYNAMIC_PARTITION_PRUNE_VALUES_LIMIT = "dynamic_partition_prune_limit";
    public static final String MCV_ROW_PERCENTAGE_PROPAGATION_THRESHOLD = "mcv_row_percentage_propagation_threshold";

    public static final List<String> DEPRECATED_VARIABLES = ImmutableList.<String>builder()
            .add(CODEGEN_LEVEL)
            .add(MAX_EXECUTION_TIME)
            .add(PROFILING)
            .add(BATCH_SIZE)
            .add(DISABLE_BUCKET_JOIN)
            .add(CBO_ENABLE_REPLICATED_JOIN)
            .add(FOREIGN_KEY_CHECKS)
            .add(ANALYZE_FOR_MV)
            .add("enable_cbo")
            .add("enable_vectorized_engine")
            .add("vectorized_engine_enable")
            .add("enable_vectorized_insert")
            .add("vectorized_insert_enable")
            .add("prefer_join_method")
            .add("rewrite_count_distinct_to_bitmap_hll")
            .build();

    // Limitations
    // mem limit can't smaller than bufferpool's default page size
    public static final long MIN_EXEC_MEM_LIMIT = 2097152;
    // query timeout cannot greater than one month
    public static final int MAX_QUERY_TIMEOUT = 259200;

    @VariableMgr.VarAttr(name = ENABLE_PIPELINE, alias = ENABLE_PIPELINE_ENGINE, show = ENABLE_PIPELINE_ENGINE)
    private boolean enablePipelineEngine = true;

    /**
     * The threshold for determining whether to use a more evenly assignment bucket sequences to backend algorithm for query
     * execution.
     *
     * <p> This algorithm is only used when {@code numBucketsPerBe} is smaller than this threshold, because the time complexity
     * of it is {@code numBucketsPerBe} times than the previous algorithm.
     *
     * @see ColocatedBackendSelector
     */
    @VariableMgr.VarAttr(name = MAX_BUCKETS_PER_BE_TO_USE_BALANCER_ASSIGNMENT, flag = VariableMgr.INVISIBLE)
    private int maxBucketsPerBeToUseBalancerAssignment = 6;

    @VariableMgr.VarAttr(name = ENABLE_RUNTIME_ADAPTIVE_DOP)
    private boolean enableRuntimeAdaptiveDop = false;

    @VariableMgr.VarAttr(name = ADAPTIVE_DOP_MAX_BLOCK_ROWS_PER_DRIVER_SEQ, flag = VariableMgr.INVISIBLE)
    private long adaptiveDopMaxBlockRowsPerDriverSeq = 4096L * 4;

    // Effective when it is positive.
    @VariableMgr.VarAttr(name = ADAPTIVE_DOP_MAX_OUTPUT_AMPLIFICATION_FACTOR, flag = VariableMgr.INVISIBLE)
    private long adaptiveDopMaxOutputAmplificationFactor = 0;

    @VarAttr(name = ENABLE_MV_PLANNER)
    private boolean enableMVPlanner = false;
    @VarAttr(name = ENABLE_INCREMENTAL_REFRESH_MV)
    private boolean enableIncrementalRefreshMV = false;

    @VariableMgr.VarAttr(name = ENABLE_LOCAL_SHUFFLE_AGG)
    private boolean enableLocalShuffleAgg = true;

    @VariableMgr.VarAttr(name = ENABLE_LARGE_IN_PREDICATE)
    private boolean enableLargeInPredicate = true;

    @VariableMgr.VarAttr(name = LARGE_IN_PREDICATE_THRESHOLD)
    private int largeInPredicateThreshold = 100000;

    @VariableMgr.VarAttr(name = USE_COMPUTE_NODES)
    private int useComputeNodes = -1;

    @VariableMgr.VarAttr(name = PREFER_COMPUTE_NODE)
    private boolean preferComputeNode = false;

    @VariableMgr.VarAttr(name = COMPUTATION_FRAGMENT_SCHEDULING_POLICY)
    private String computationFragmentSchedulingPolicy = COMPUTE_NODES_ONLY.name();

    @VariableMgr.VarAttr(name = LOG_REJECTED_RECORD_NUM)
    private long logRejectedRecordNum = 0;

    /**
     * Determines whether to enable query tablet affinity. When enabled, attempts to schedule
     * fragments that access the same tablet to run on the same node to improve cache hit.
     */
    @VariableMgr.VarAttr(name = ENABLE_QUERY_TABLET_AFFINITY)
    private boolean enableQueryTabletAffinity = false;

    /**
     * used for test
     * Determines whether to enable gather fragment locality optimization. When enabled,
     * gather fragments will be assigned to the same node as other fragments if all
     * other fragments' instances are on the same node.
     */
    @VariableMgr.VarAttr(name = ENABLE_GATHER_FRAGMENT_LOCALITY_OPTIMIZATION)
    private boolean enableGatherFragmentLocalityOptimization = false;

    /**
     * When enabled, the gather fragment (UNPARTITIONED, single instance) is assigned to a worker
     * already used by one of its child fragments, rather than via global round-robin.
     * Child fragment workers are label-constrained through data locality, so this keeps the
     * gather fragment within the same label boundary. Disable to revert to legacy behavior.
     */
    @VariableMgr.VarAttr(name = ENABLE_GATHER_FRAGMENT_CHILD_AFFINITY)
    private boolean enableGatherFragmentChildAffinity = false;

    @VariableMgr.VarAttr(name = SKIP_LOCAL_DISK_CACHE)
    private boolean skipLocalDiskCache = false;

    @VariableMgr.VarAttr(name = SKIP_PAGE_CACHE)
    private boolean skipPageCache = false;

    @VariableMgr.VarAttr(name = SKIP_BLACK_LIST)
    private boolean skipBlackList = false;

    @VariableMgr.VarAttr(name = BLACKLIST_BACKUP_ROUTING)
    private String blacklistBackupRouting = BlacklistBackupRoutingPolicy.getDefault().name();

    @VariableMgr.VarAttr(name = DEFAULT_VIEW_SQL_SECURITY)
    private String defaultViewSqlSecurity = DefaultViewSqlSecurity.getDefault().name();

    @VariableMgr.VarAttr(name = RUNTIME_FILTER_SCAN_WAIT_TIME, flag = VariableMgr.INVISIBLE)
    private long runtimeFilterScanWaitTime = 20L;

    @VariableMgr.VarAttr(name = RUNTIME_FILTER_ON_EXCHANGE_NODE)
    private boolean runtimeFilterOnExchangeNode = false;

    @VariableMgr.VarAttr(name = ENABLE_MULTI_COLUMNS_ON_GLOBAL_RUNTIME_FILTER_V2, alias =
            ENABLE_MULTI_COLUMNS_ON_GLOBAL_RUNTIME_FILTER, show = ENABLE_MULTI_COLUMNS_ON_GLOBAL_RUNTIME_FILTER)
    private boolean enableMultiColumnsOnGlobalRuntimeFilter = true;

    @VariableMgr.VarAttr(name = ENABLE_TABLET_INTERNAL_PARALLEL_V2,
            alias = ENABLE_TABLET_INTERNAL_PARALLEL, show = ENABLE_TABLET_INTERNAL_PARALLEL)
    private boolean enableTabletInternalParallel = true;

    @VariableMgr.VarAttr(name = ENABLE_LAKE_TABLET_INTERNAL_PARALLEL)
    private boolean enableLakeTabletInternalParallel = true;

    // A lake tablet whose row count exceeds this ratio times the per-driver ideal share is treated as a
    // skewed straggler and split under the prepared-physical-split scan even when the scan-range count
    // already reaches pipeline_dop. Only affects enable_lake_prepared_physical_split_scan.
    @VariableMgr.VarAttr(name = LAKE_TABLET_INTERNAL_PARALLEL_SKEW_SPLIT_RATIO)
    private double lakeTabletInternalParallelSkewSplitRatio = 1.5;

    // When false (default), a lake table scanned by >=2 scan operators in the same query (self-join /
    // multi-scan) does NOT use the prepared-physical-split scan: its per-scan reuse of a shared prepared
    // read state is unsafe across sibling scans of the same table. Set true to opt such scans back in.
    @VariableMgr.VarAttr(name = ENABLE_LAKE_PREPARED_SPLIT_ON_DUP_TABLE_SCAN)
    private boolean enableLakePreparedSplitOnDupTableScan = false;

    @VariableMgr.VarAttr(name = "range_scan_execution_mode", flag = VariableMgr.SESSION_ONLY)
    private String rangeScanExecutionMode = "colocate";

    // The strategy mode of TabletInternalParallel, which is effective only when enableTabletInternalParallel is true.
    // The optional values are "auto" and "force_split".
    @VariableMgr.VarAttr(name = TABLET_INTERNAL_PARALLEL_MODE, flag = VariableMgr.INVISIBLE)
    private String tabletInternalParallelMode = "auto";

    @VariableMgr.VarAttr(name = ENABLE_SHARED_SCAN)
    private boolean enableSharedScan = false;

    // max memory used on each fragment instance
    // NOTE: only used for non-pipeline engine and stream_load
    // The pipeline engine uses the query_mem_limit
    public static final long DEFAULT_EXEC_MEM_LIMIT = 2147483648L;
    @VariableMgr.VarAttr(name = EXEC_MEM_LIMIT, flag = VariableMgr.INVISIBLE)
    public long maxExecMemByte = DEFAULT_EXEC_MEM_LIMIT;

    @VariableMgr.VarAttr(name = LOAD_MEM_LIMIT)
    private long loadMemLimit = 0L;

    @VariableMgr.VarAttr(name = LAKE_MULTI_NODE_TABLET_WRITE_MODE)
    private String lakeMultiNodeTabletWriteMode = "auto";

    @VariableMgr.VarAttr(name = LAKE_MULTI_NODE_WRITE_MAX_NODES)
    private int lakeMultiNodeWriteMaxNodes = 6;

    @VariableMgr.VarAttr(name = LAKE_MULTI_NODE_WRITE_BYTES_PER_NODE)
    private long lakeMultiNodeWriteBytesPerNode = 2147483648L;

    @VariableMgr.VarAttr(name = QUERY_MEM_LIMIT)
    private long queryMemLimit = 0L;

    // query timeout in second.
    @VariableMgr.VarAttr(name = QUERY_TIMEOUT)
    private int queryTimeoutS = 300;

    // metadata collect query timeout in second
    @VariableMgr.VarAttr(name = METADATA_COLLECT_QUERY_TIMEOUT)
    private int metadataCollectQueryTimeoutS = 60;

    @VariableMgr.VarAttr(name = USE_PAGE_CACHE)
    private boolean usePageCache = true;

    // Execution of a query contains two phase.
    // 1. Deliver all the fragment instances to BEs.
    // 2. Pull data from BEs, after all the fragments are prepared and ready to execute in BEs.
    // queryDeliveryTimeoutS is the timeout of the first phase.
    @VariableMgr.VarAttr(name = QUERY_DELIVERY_TIMEOUT)
    private int queryDeliveryTimeoutS = 300;

    // if true, need report to coordinator when plan fragment execute successfully.
    @VariableMgr.VarAttr(name = ENABLE_PROFILE, alias = IS_REPORT_SUCCESS)
    private boolean enableProfile = false;

    // When true and a profile is built for the query, the EXPLAIN COSTS text
    // of the executed plan is embedded in the profile's Summary section.
    @VariableMgr.VarAttr(name = ENABLE_EXPLAIN_IN_PROFILE)
    private boolean enableExplainInProfile = false;

    @VariableMgr.VarAttr(name = BINARY_ENCODING_FORMAT)
    private String binaryEncodingFormat = BinaryEncodingFormat.HEX.sessionValue();

    @VariableMgr.VarAttr(name = BINARY_ENCODING_LEVEL)
    private String binaryEncodingLevel = BinaryEncodingLevel.NESTED.sessionValue();

    // Toggle ANSI color in explain output
    @VariableMgr.VarAttr(name = COLOR_EXPLAIN_OUTPUT)
    private boolean colorExplainOutput = true;

    // When true, EXPLAIN may include extended sections (e.g. query queue info). Extensible for other features.
    @VariableMgr.VarAttr(name = ENABLE_EXTENDED_EXPLAIN)
    private boolean enableExtendedExplain = false;

    @VariableMgr.VarAttr(name = ENABLE_METADATA_PROFILE)
    private boolean enableMetadataProfile = false;

    // if true, will generate profile when load finished
    @VariableMgr.VarAttr(name = ENABLE_LOAD_PROFILE)
    private boolean enableLoadProfile = false;

    // Default sqlMode is ONLY_FULL_GROUP_BY
    @VariableMgr.VarAttr(name = SQL_MODE_STORAGE_NAME, alias = SQL_MODE, show = SQL_MODE)
    private long sqlMode = 32L;

    /**
     * Comma-separated list of optimizer rule types to disable
     *
     * This is used to temporarily disable specific optimizer rules when they cause query errors,
     * allowing queries to complete successfully while the rule bug is being fixed.
     *
     * Supports TF_ (Transformation rules) and GP_ (Group combination rules) rule types.
     *
     * Example:
     *   SET cbo_disabled_rules = 'TF_JOIN_COMMUTATIVITY,GP_PRUNE_COLUMNS';
     */
    @VariableMgr.VarAttr(name = CBO_DISABLED_RULES)
    private String cboDisabledRules = "";

    // The specified resource group of this session
    @VariableMgr.VarAttr(name = RESOURCE_GROUP, flag = VariableMgr.SESSION_ONLY)
    private String resourceGroup = "";

    // this is used to make mysql client happy
    @VariableMgr.VarAttr(name = AUTO_COMMIT)
    private boolean autoCommit = true;

    @VariableMgr.VarAttr(name = ENABLE_SQL_TRANSACTION)
    private boolean enableSqlTransaction = true;

    public boolean isEnableSqlTransaction() {
        return enableSqlTransaction;
    }

    public void setEnableSqlTransaction(boolean enableSqlTransaction) {
        this.enableSqlTransaction = enableSqlTransaction;
    }

    // this is used to make c3p0 library happy
    @VariableMgr.VarAttr(name = TX_ISOLATION)
    private String txIsolation = "REPEATABLE-READ";

    // this is used to compatible mysql 5.8
    @VariableMgr.VarAttr(name = TRANSACTION_ISOLATION)
    private String transactionIsolation = "REPEATABLE-READ";
    @VariableMgr.VarAttr(name = TRANSACTION_READ_ONLY, alias = TX_READ_ONLY)
    private boolean transactionReadOnly = false;

    // this is used to compatible mysql 8.0
    @VariableMgr.VarAttr(name = DEFAULT_STORAGE_ENGINE)
    private String defaultStorageEngine = "InnoDB";
    @VariableMgr.VarAttr(name = DEFAULT_TMP_STORAGE_ENGINE)
    private String defaultTmpStorageEngine = "InnoDB";
    @VariableMgr.VarAttr(name = DEFAULT_AUTHENTICATION_PLUGIN)
    private String defaultAuthenticationPlugin = "mysql_native_password";
    @VariableMgr.VarAttr(name = AUTHENTICATION_POLICY)
    private String authenticationPolicy = "*,,";

    // this is used to make c3p0 library happy
    @VariableMgr.VarAttr(name = CHARACTER_SET_CLIENT)
    private String charsetClient = "utf8";
    @VariableMgr.VarAttr(name = CHARACTER_SET_CONNNECTION)
    private String charsetConnection = "utf8";
    @VariableMgr.VarAttr(name = CHARACTER_SET_RESULTS)
    private String charsetResults = "utf8";
    @VariableMgr.VarAttr(name = CHARACTER_SET_SERVER)
    private String charsetServer = "utf8";
    @VariableMgr.VarAttr(name = COLLATION_CONNECTION)
    private String collationConnection = "utf8_general_ci";
    @VariableMgr.VarAttr(name = COLLATION_DATABASE)
    private String collationDatabase = "utf8_general_ci";
    @VariableMgr.VarAttr(name = COLLATION_SERVER)
    private String collationServer = "utf8_general_ci";

    // this is used to make c3p0 library happy
    @VariableMgr.VarAttr(name = SQL_AUTO_IS_NULL)
    private boolean sqlAutoIsNull = false;

    public static final long DEFAULT_SELECT_LIMIT = 9223372036854775807L;
    @VariableMgr.VarAttr(name = SQL_SELECT_LIMIT)
    private long sqlSelectLimit = DEFAULT_SELECT_LIMIT;

    // this is used to make c3p0 library happy
    // Max packet length to send to or receive from the server,
    // try to set it to a higher value if `PacketTooBigException` is thrown at client
    @VariableMgr.VarAttr(name = MAX_ALLOWED_PACKET)
    private int maxAllowedPacket = 33554432; // 32MB
    @VariableMgr.VarAttr(name = AUTO_INCREMENT_INCREMENT)
    private int autoIncrementIncrement = 1;

    // this is used to make c3p0 library happy
    @VariableMgr.VarAttr(name = QUERY_CACHE_TYPE)
    private int queryCacheType = 0;

    // The number of seconds the server waits for activity on an interactive connection before closing it
    @VariableMgr.VarAttr(name = INTERACTIVE_TIMEOUT)
    private int interactiveTimeout = 3600;

    // The number of seconds the server waits for activity on a noninteractive connection before closing it.
    @VariableMgr.VarAttr(name = WAIT_TIMEOUT)
    private int waitTimeout = 28800;

    // The number of seconds to wait for a block to be written to a connection before aborting the write
    @VariableMgr.VarAttr(name = NET_WRITE_TIMEOUT)
    private int netWriteTimeout = 60;

    // The number of seconds to wait for a block to be written to a connection before aborting the write
    @VariableMgr.VarAttr(name = NET_READ_TIMEOUT)
    private int netReadTimeout = 60;

    // The current time zone
    @VariableMgr.VarAttr(name = TIME_ZONE)
    private String timeZone = TimeUtils.getSystemTimeZone().getID();

    @VariableMgr.VarAttr(name = INNODB_READ_ONLY)
    private boolean innodbReadOnly = true;

    @VariableMgr.VarAttr(name = PARALLEL_EXCHANGE_INSTANCE_NUM)
    private int exchangeInstanceParallel = -1;

    @VariableMgr.VarAttr(name = SQL_SAFE_UPDATES)
    private int sqlSafeUpdates = 0;

    // only
    @VariableMgr.VarAttr(name = NET_BUFFER_LENGTH, flag = VariableMgr.READ_ONLY)
    private int netBufferLength = 16384;

    @VariableMgr.VarAttr(name = CHUNK_SIZE, flag = VariableMgr.INVISIBLE)
    private int chunkSize = 4096;

    // auto, force_streaming, force_preaggregation
    @VariableMgr.VarAttr(name = STREAMING_PREAGGREGATION_MODE)
    private String streamingPreaggregationMode = SessionVariableConstants.AUTO;

    @VariableMgr.VarAttr(name = DISABLE_COLOCATE_JOIN)
    private boolean disableColocateJoin = false;

    @VariableMgr.VarAttr(name = DISABLE_COLOCATE_SET)
    private boolean disableColocateSet = false;
    @VariableMgr.VarAttr(name = CBO_USE_CORRELATED_JOIN_ESTIMATE, flag = VariableMgr.INVISIBLE)
    private boolean useCorrelatedJoinEstimate = true;

    // Cap the correlated estimate of a multi-key equi join with the NDV of all its keys taken as one composite key.
    // Only takes effect when cbo_use_correlated_join_estimate is on.
    @VariableMgr.VarAttr(name = CBO_USE_COMPOSITE_NDV_JOIN_ESTIMATE, flag = VariableMgr.INVISIBLE)
    private boolean useCompositeNdvJoinEstimate = true;

    // Bound the groups of a multi-column GROUP BY: the columns of one scan form no more groups than it outputs rows.
    @VariableMgr.VarAttr(name = CBO_USE_SCAN_ROWS_GROUP_BY_ESTIMATE, flag = VariableMgr.INVISIBLE)
    private boolean useScanRowsGroupByEstimate = true;

    @VariableMgr.VarAttr(name = CBO_USE_CORRELATED_PREDICATE_ESTIMATE)
    private boolean useCorrelatedPredicateEstimate = true;

    @VariableMgr.VarAttr(name = CBO_USE_NTH_EXEC_PLAN, flag = VariableMgr.INVISIBLE)
    private int useNthExecPlan = 0;

    @VarAttr(name = CBO_CTE_REUSE)
    private boolean cboCteReuse = true;

    // -1 (< 0): disable cte, force inline. 0: force cte; other (> 0): compute by costs * ratio
    @VarAttr(name = CBO_CTE_REUSE_RATE_V2, flag = VariableMgr.INVISIBLE, alias = CBO_CTE_REUSE_RATE,
            show = CBO_CTE_REUSE_RATE)
    private double cboCTERuseRatio = 1.15;

    @VarAttr(name = CBO_CTE_MAX_LIMIT, flag = VariableMgr.INVISIBLE)
    private int cboCTEMaxLimit = 10;

    // If the number of nodes in a CTE producer tree exceeds the threshold, force reuse of that CTE.
    // When the value is 0, disable the force reuse optimization.
    @VarAttr(name = CBO_CTE_FORCE_REUSE_NODE_COUNT)
    private int cboCTEForceReuseNodeCount = 2000;

    // If true, force CTE reuse when CTE contains LIMIT without ORDER BY to avoid unstable results.
    // When false, allow inline even if CTE has LIMIT without ORDER BY (may cause inconsistent results).
    @VarAttr(name = CBO_CTE_FORCE_REUSE_LIMIT_WITHOUT_ORDER_BY, flag = VariableMgr.INVISIBLE)
    private boolean cboCTEForceReuseLimitWithoutOrderBy = true;

    @VarAttr(name = PREFER_CTE_REWRITE, flag = VariableMgr.INVISIBLE)
    private boolean preferCTERewrite = false;

    @VarAttr(name = CBO_PRUNE_SUBFIELD, flag = VariableMgr.INVISIBLE)
    private boolean cboPruneSubfield = true;

    // it's need BE to enable flat json, else will take a poor performance
    @VarAttr(name = CBO_PRUNE_JSON_SUBFIELD + "_v2", alias = CBO_PRUNE_JSON_SUBFIELD, show = CBO_PRUNE_JSON_SUBFIELD)
    private boolean cboPruneJsonSubfield = true;

    @VarAttr(name = CBO_PRUNE_JSON_SUBFIELD_DEPTH, flag = VariableMgr.INVISIBLE)
    private int cboPruneJsonSubfieldDepth = 20;

    @VarAttr(name = ENABLE_UNION_CHILD_SUBFIELD_PUSHDOWN)
    private boolean enableUnionChildSubfieldPushdown = true;

    @VarAttr(name = CBO_USE_HISTOGRAM_EVALUDATE_LIST_PARTITION, flag = VariableMgr.INVISIBLE)
    private boolean cboUseHistogramEvaluateListPartition = false;

    @VarAttr(name = ENABLE_SQL_DIGEST, flag = VariableMgr.INVISIBLE)
    private boolean enableSQLDigest = false;

    @VarAttr(name = CBO_USE_DB_LOCK, flag = VariableMgr.INVISIBLE)
    private boolean cboUseDBLock = false;

    @VarAttr(name = CBO_JSON_V2_REWRITE)
    private boolean cboJSONV2Rewrite = true;

    @VarAttr(name = CBO_JSON_V2_DICT_OPT)
    private boolean cboJSONV2DictOpt = true;

    @VarAttr(name = CBO_VARIANT_PATH_REWRITE)
    private boolean cboVariantPathRewrite = false;

    @VarAttr(name = ENABLE_DECIMAL_CAST_PRECISION_CHECK)
    private boolean enableDecimalCastPrecisionCheck = true;

    @VarAttr(name = ENABLE_SPLIT_TOPN_AGG)
    private boolean enableSplitTopNAgg = true;

    @VarAttr(name = SPLIT_TOPN_AGG_LIMIT)
    private long splitTopNAggLimit = 10000;

    @VarAttr(name = ENABLE_DISTINCT_AGG_OVER_WINDOW)
    private boolean enableDistinctAggOverWindow = true;
    // 0: auto, 1: opimize, -1: do not optimize
    @VarAttr(name = OPTIMIZE_DISTINCT_AGG_OVER_FRAMED_WINDOW, flag = VariableMgr.INVISIBLE)
    private int optimizeDistinctAggOverFramedWindow = 0;

    /*
     * the parallel exec instance num for one Fragment in one BE
     * 1 means disable this feature
     */
    @VariableMgr.VarAttr(name = PARALLEL_FRAGMENT_EXEC_INSTANCE_NUM)
    private int parallelExecInstanceNum = 1;

    @VariableMgr.VarAttr(name = MAX_PARALLEL_SCAN_INSTANCE_NUM)
    private int maxParallelScanInstanceNum = -1;

    @VariableMgr.VarAttr(name = PIPELINE_DOP)
    private int pipelineDop = 0;

    @VariableMgr.VarAttr(name = PIPELINE_SINK_DOP)
    private int pipelineSinkDop = 0;

    // Add a global shuffle between the connector sink fragment and its child fragment.
    @VariableMgr.VarAttr(name = ENABLE_CONNECTOR_SINK_GLOBAL_SHUFFLE, flag = VariableMgr.INVISIBLE)
    private boolean enableConnectorSinkGlobalShuffle = true;

    // Deprecated: Use connector_sink_shuffle_mode instead
    @VariableMgr.VarAttr(name = ENABLE_ICEBERG_SINK_GLOBAL_SHUFFLE, flag = VariableMgr.INVISIBLE)
    private boolean enableIcebergSinkGlobalShuffle = false;

    // Lake prepared physical split scan: seed prunes each segment once and shares the prepared read state
    // across split children. Default off; a per-scan decision in PlanFragmentBuilder gates it further.
    @VariableMgr.VarAttr(name = ENABLE_LAKE_PREPARED_PHYSICAL_SPLIT_SCAN)
    private boolean enableLakePreparedPhysicalSplitScan = false;

    @VariableMgr.VarAttr(name = CONNECTOR_SINK_SHUFFLE_MODE)
    private String connectorSinkShuffleMode = ConnectorSinkShuffleMode.AUTO.modeName();

    @VariableMgr.VarAttr(name = CONNECTOR_SINK_SHUFFLE_PARTITION_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private long connectorSinkShufflePartitionThreshold = 500;

    @VariableMgr.VarAttr(name = CONNECTOR_SINK_SHUFFLE_PARTITION_NODE_RATIO, flag = VariableMgr.INVISIBLE)
    private double connectorSinkShufflePartitionNodeRatio = 2.0;

    @VariableMgr.VarAttr(name = ENABLE_CONNECTOR_SINK_SKEW_REBALANCE)
    private boolean enableConnectorSinkSkewRebalance = false;

    @VariableMgr.VarAttr(name = ENABLE_CONNECTOR_SINK_SKEW_REBALANCE_BACKPRESSURE)
    private boolean enableConnectorSinkSkewRebalanceBackpressure = true;

    @VariableMgr.VarAttr(name = ENABLE_CONNECTOR_SINK_SPILL, flag = VariableMgr.INVISIBLE)
    private boolean enableConnectorSinkSpill = true;

    @VariableMgr.VarAttr(name = CONNECTOR_SINK_SPILL_MEM_LIMIT_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private double connectorSinkSpillMemLimitThreshold = 0.5;

    @VariableMgr.VarAttr(name = CONNECTOR_SINK_SORT_SCOPE)
    private String connectorSinkSortScope = ConnectorSinkSortScope.FILE.scopeName();

    @VariableMgr.VarAttr(name = ENABLE_ICEBERG_WRITE_DISTRIBUTION_MODE)
    private boolean enableIcebergWriteDistributionMode = false;

    // execute sql don't return result, for performance test
    @VarAttr(name = ENABLE_EXECUTION_ONLY, flag = VariableMgr.INVISIBLE)
    private boolean enableExecutionOnly = false;

    /*
     * The maximum pipeline dop limit which only takes effect when pipeline_dop=0.
     * This limitation is to avoid the negative overhead caused by scheduling on super multi-core scenarios.
     */
    @VariableMgr.VarAttr(name = MAX_PIPELINE_DOP)
    private int maxPipelineDop = 64;

    @VariableMgr.VarAttr(name = PROFILE_TIMEOUT, flag = VariableMgr.INVISIBLE)
    private int profileTimeout = 10;

    @VariableMgr.VarAttr(name = RUNTIME_PROFILE_REPORT_INTERVAL)
    private int runtimeProfileReportInterval = 10;

    @VariableMgr.VarAttr(name = PIPELINE_PROFILE_LEVEL)
    private int pipelineProfileLevel = 1;

    @VariableMgr.VarAttr(name = ENABLE_ASYNC_PROFILE, flag = VariableMgr.INVISIBLE)
    private boolean enableAsyncProfile = true;

    @VariableMgr.VarAttr(name = BIG_QUERY_PROFILE_THRESHOLD)
    private String bigQueryProfileThreshold = "30s";

    // -1 = use FE config profile_log_latency_threshold_ms; >= 0 = minimum latency (ms) to log to fe.profile.log
    @VariableMgr.VarAttr(name = PROFILE_LOG_LATENCY_THRESHOLD_MS, flag = VariableMgr.SESSION_ONLY)
    private long profileLogLatencyThresholdMs = -1;

    // Profile output format version: 1 = legacy (separate MIN/MAX counters), 2 = compact (inline min/max)
    @VariableMgr.VarAttr(name = PROFILE_FORMAT_VERSION)
    private int profileFormatVersion = 1;

    @VariableMgr.VarAttr(name = RESOURCE_GROUP_ID, alias = RESOURCE_GROUP_ID_V2,
            show = RESOURCE_GROUP_ID_V2, flag = VariableMgr.INVISIBLE)
    private int resourceGroupId = 0;

    @VariableMgr.VarAttr(name = ENABLE_INSERT_STRICT)
    private boolean enableInsertStrict = true;

    @VariableMgr.VarAttr(name = DYNAMIC_OVERWRITE)
    private boolean dynamicOverwrite = false;

    @VariableMgr.VarAttr(name = INSERT_MAX_FILTER_RATIO)
    private double insertMaxFilterRatio = 0;

    @VariableMgr.VarAttr(name = INSERT_TIMEOUT)
    private int insertTimeoutS = 14400;

    @VariableMgr.VarAttr(name = ENABLE_CACHE_UDAF)
    private boolean enableCacheUdaf = false;

    @VariableMgr.VarAttr(name = ENABLE_SPILL)
    private boolean enableSpill = false;

    @VariableMgr.VarAttr(name = ENABLE_SPILL_TO_REMOTE_STORAGE)
    private boolean enableSpillToRemoteStorage = false;

    @VariableMgr.VarAttr(name = DISABLE_SPILL_TO_LOCAL_DISK)
    private boolean disableSpillToLocalDisk = false;

    // this is used to control which operators can spill, only meaningful when enable_spill=true
    // it uses a bit to identify whether the spill of each operator is in effect, 0 means no, 1 means yes
    // at present, only the lowest 4 bits are meaningful, corresponding to the four operators
    // HASH_JOIN, AGG, AGG_DISTINCT and SORT respectively (see TSpillableOperatorType in InternalService.thrift)
    // e.g.
    // if spillable_operator_mask & 1 != 0, hash join operator can spill
    // if spillable_operator_mask & 2 != 0, agg operator can spill
    // if spillable_operator_mask & 4 != 0, agg distinct operator can spill
    // if spillable_operator_mask & 8 != 0, sort operator can spill
    // if spillable_operator_mask & 16 != 0, nest loop join operator can spill
    // ...
    // default value is -1, means all operators can spill
    @VariableMgr.VarAttr(name = SPILLABLE_OPERATOR_MASK, flag = VariableMgr.INVISIBLE)
    private long spillableOperatorMask = -1;

    @VariableMgr.VarAttr(name = SPILL_MODE)
    private String spillMode = "auto";

    // These parameters are experimental. They may be removed in the future
    @VarAttr(name = SPILL_MEM_TABLE_SIZE, flag = VariableMgr.INVISIBLE)
    private int spillMemTableSize = 1024 * 1024 * 100;
    @VarAttr(name = SPILL_MEM_TABLE_NUM, flag = VariableMgr.INVISIBLE)
    private int spillMemTableNum = 2;
    @VarAttr(name = SPILL_MEM_LIMIT_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private double spillMemLimitThreshold = 0.8;
    @VarAttr(name = SPILL_OPERATOR_MIN_BYTES, flag = VariableMgr.INVISIBLE)
    private long spillOperatorMinBytes = 1024L * 1024 * 50;
    @VarAttr(name = SPILL_OPERATOR_MAX_BYTES, flag = VariableMgr.INVISIBLE)
    private long spillOperatorMaxBytes = 1024L * 1024 * 1000;
    // If the operator memory revocable memory exceeds this value, the operator will perform a spill as soon as possible
    @VarAttr(name = SPILL_REVOCABLE_MAX_BYTES)
    private long spillRevocableMaxBytes = 0;
    // the encoding level of spilled data, the meaning of values is similar to transmission_encode_level,
    // see more details in the comment above transmissionEncodeLevel
    @VarAttr(name = SPILL_ENCODE_LEVEL)
    private int spillEncodeLevel = 7;

    @VarAttr(name = SPILL_ENABLE_DIRECT_IO)
    private boolean spillEnableDirectIO = false;

    @VarAttr(name = SPILL_STORAGE_VOLUME)
    private String spillStorageVolume = "";

    @VarAttr(name = SPILL_RAND_RATIO, flag = VariableMgr.INVISIBLE)
    private double spillRandRatio = 0.1;

    @VarAttr(name = SPILL_ENABLE_COMPACTION, flag = VariableMgr.INVISIBLE)
    private boolean spillEnableCompaction = true;

    @VarAttr(name = ENABLE_AGG_SPILL_PREAGGREGATION, flag = VariableMgr.INVISIBLE)
    public boolean enableAggSpillPreaggregation = true;

    @VarAttr(name = SPILL_PARTITIONWISE_AGG)
    public boolean spillPartitionWiseAgg = false;

    @VarAttr(name = SPILL_PARTITIONWISE_AGG_PARTITION_NUM, flag = VariableMgr.INVISIBLE)
    public int spillPartitionWiseAggPartitionNum = 32;

    @VarAttr(name = SPILL_PARTITIONWISE_AGG_SKEW_ELIMINATION, flag = VariableMgr.INVISIBLE)
    public boolean spillPartitionWiseAggSkewElimination = true;

    @VarAttr(name = ENABLE_SPILL_BUFFER_READ, flag = VariableMgr.INVISIBLE)
    public boolean enableSpillBufferRead = true;

    @VarAttr(name = MAX_SPILL_READ_BUFFER_BYTES_PER_DRIVER, flag = VariableMgr.INVISIBLE)
    public long maxSpillReadBufferBytesPerDriver = 1024 * 1024 * 16;

    @VarAttr(name = SPILL_HASH_JOIN_PROBE_OP_MAX_BYTES, flag = VariableMgr.INVISIBLE)
    public long spillHashJoinProbeOpMaxBytes = 1L << 31;

    @VarAttr(name = ENABLE_RBO_TABLE_PRUNE)
    private boolean enableRboTablePrune = false;

    @VarAttr(name = ENABLE_CBO_TABLE_PRUNE)
    private boolean enableCboTablePrune = false;

    @VarAttr(name = ENABLE_TABLE_PRUNE_ON_UPDATE)
    private boolean enableTablePruneOnUpdate = false;

    @VarAttr(name = ENABLE_UKFK_OPT)
    private boolean enableUKFKOpt = false;

    @VarAttr(name = ENABLE_UKFK_JOIN_REORDER)
    private boolean enableUKFKJoinReorder = false;

    @VarAttr(name = MAX_UKFK_JOIN_REORDER_SCALE_RATIO, flag = VariableMgr.INVISIBLE)
    private int maxUKFKJoinReorderScaleRatio = 100;

    @VarAttr(name = MAX_UKFK_JOIN_REORDER_FK_ROWS, flag = VariableMgr.INVISIBLE)
    private int maxUKFKJoinReorderFKRows = 100000000;

    @VarAttr(name = ENABLE_ELIMINATE_AGG)
    private boolean enableEliminateAgg = true;

    @VariableMgr.VarAttr(name = FORWARD_TO_LEADER, alias = FORWARD_TO_MASTER)
    private boolean forwardToLeader = false;

    // compatible with some mysql client connect, say DataGrip of JetBrains
    @VariableMgr.VarAttr(name = EVENT_SCHEDULER)
    private String eventScheduler = "OFF";
    @VariableMgr.VarAttr(name = STORAGE_ENGINE)
    private String storageEngine = "olap";
    @VariableMgr.VarAttr(name = DIV_PRECISION_INCREMENT)
    private int divPrecisionIncrement = 4;

    @VariableMgr.VarAttr(name = DECIMAL_OVERFLOW_TO_DOUBLE)
    private boolean decimalOverflowToDouble = false;

    // -1 means unset, BE will use its config value
    @VariableMgr.VarAttr(name = MAX_SCAN_KEY_NUM)
    private int maxScanKeyNum = -1;
    @VariableMgr.VarAttr(name = MAX_PUSHDOWN_CONDITIONS_PER_COLUMN)
    private int maxPushdownConditionsPerColumn = -1;
    @VariableMgr.VarAttr(name = ENABLE_LAMBDA_PUSHDOWN)
    private boolean enableLambdaPushdown = true;

    @VariableMgr.VarAttr(name = HASH_JOIN_PUSH_DOWN_RIGHT_TABLE)
    private boolean hashJoinPushDownRightTable = true;

    @VariableMgr.VarAttr(name = DISABLE_JOIN_REORDER)
    private boolean disableJoinReorder = false;

    @VariableMgr.VarAttr(name = ENABLE_PREDICATE_REORDER)
    private boolean enablePredicateReorder = false;

    @VariableMgr.VarAttr(name = ENABLE_FILTER_UNUSED_COLUMNS_IN_SCAN_STAGE)
    private boolean enableFilterUnusedColumnsInScanStage = true;

    @VariableMgr.VarAttr(name = JOIN_LATE_MATERIALIZATION)
    private boolean joinLateMaterialization = false;

    @VariableMgr.VarAttr(name = ENABLE_PARTITION_HASH_JOIN)
    private boolean enablePartitionHashJoin = true;

    @VariableMgr.VarAttr(name = ENABLE_GROUP_BY_COMPRESSED_KEY)
    private boolean enableGroupByCompressedKey = true;

    @VariableMgr.VarAttr(name = ENABLE_PRUNE_COLUMN_AFTER_INDEX_FILTER, flag = VariableMgr.INVISIBLE)
    private boolean enablePruneColumnAfterIndexFilter = true;

    @VariableMgr.VarAttr(name = ENABLE_GIN_FILTER)
    private boolean enableGinFilter = true;

    @VariableMgr.VarAttr(name = CBO_MAX_REORDER_NODE_USE_EXHAUSTIVE)
    private int cboMaxReorderNodeUseExhaustive = 4;

    @VariableMgr.VarAttr(name = CBO_MAX_REORDER_NODE, flag = VariableMgr.INVISIBLE)
    private int cboMaxReorderNode = 50;

    @VariableMgr.VarAttr(name = CBO_ENABLE_DP_JOIN_REORDER, flag = VariableMgr.INVISIBLE)
    private boolean cboEnableDPJoinReorder = true;

    @VariableMgr.VarAttr(name = CBO_MAX_REORDER_NODE_USE_DP)
    private long cboMaxReorderNodeUseDP = 10;

    @VariableMgr.VarAttr(name = CBO_MAX_REORDER_NODE_USE_GREEDY)
    private long cboMaxReorderNodeUseGreedy = 16;

    @VariableMgr.VarAttr(name = CBO_ENABLE_GREEDY_JOIN_REORDER, flag = VariableMgr.INVISIBLE)
    private boolean cboEnableGreedyJoinReorder = true;

    // By default a multi-join with any unknown column statistics is reordered left-deep only (no DP, no greedy).
    // When on, DP and greedy reorder still run on the estimates, which then use the known side of a key whose
    // statistics are unknown on one side.
    @VariableMgr.VarAttr(name = CBO_JOIN_REORDER_WITH_UNKNOWN_STATS, flag = VariableMgr.INVISIBLE)
    private boolean cboJoinReorderWithUnknownStats = false;

    @VariableMgr.VarAttr(name = CBO_DEBUG_ALIVE_BACKEND_NUMBER, flag = VariableMgr.INVISIBLE)
    private int cboDebugAliveBackendNumber = 0;

    // In shared-data mode, the planner counts the alive execution nodes of the query's warehouse when it costs
    // broadcast and hash joins and decides runtime filters. Turn it off to go back to the previous counts: the alive
    // backends for the broadcast cost, the broadcast_row_limit check and runtime filters, and the alive backends plus
    // every alive compute node of the cluster for the hash join cost. Shared-nothing mode is not affected either way.
    @VariableMgr.VarAttr(name = ENABLE_CBO_WAREHOUSE_EXEC_NODES, flag = VariableMgr.INVISIBLE)
    private boolean enableCboWarehouseExecNodes = true;

    @VariableMgr.VarAttr(name = TRANSACTION_VISIBLE_WAIT_TIMEOUT)
    private long transactionVisibleWaitTimeout = 10;

    @VariableMgr.VarAttr(name = FORCE_SCHEDULE_LOCAL)
    private boolean forceScheduleLocal = false;

    // Cost penalty for estimated broadcast inputs above the memory threshold.
    @VariableMgr.VarAttr(name = BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR)
    private double broadcastMemExceededPenaltyFactor = 1000.0;

    @VariableMgr.VarAttr(name = BROADCAST_ROW_LIMIT)
    private long broadcastRowCountLimit = 15000000;

    // Estimated broadcast bytes per backend above which the optimizer applies a cost penalty.
    @VariableMgr.VarAttr(name = BROADCAST_MEM_THRESHOLD)
    private long broadcastMemThreshold = 2147483648L; // 2GB

    @VariableMgr.VarAttr(name = BROADCAST_RIGHT_TABLE_SCALE_FACTOR, flag = VariableMgr.INVISIBLE)
    private double broadcastRightTableScaleFactor = 10.0;

    @VariableMgr.VarAttr(name = NEW_PLANNER_OPTIMIZER_TIMEOUT)
    private long optimizerExecuteTimeout = 3000;

    @VariableMgr.VarAttr(name = QUERY_DEBUG_OPTIONS, flag = VariableMgr.INVISIBLE)
    private String queryDebugOptions = "";

    @VariableMgr.VarAttr(name = OPTIMIZER_MATERIALIZED_VIEW_TIMELIMIT)
    private long optimizerMaterializedViewTimeLimitMillis = 1000;

    @VariableMgr.VarAttr(name = ENABLE_QUERY_DUMP)
    private boolean enableQueryDump = false;

    // only used for test case
    @VariableMgr.VarAttr(name = ALWAYS_COLLECT_LOW_CARD_DICT, flag = VariableMgr.INVISIBLE)
    private boolean alwaysCollectDict = false;

    // Deprecated: global dict on lake was removed. Kept as a no-op so existing SET statements still work.
    @VariableMgr.VarAttr(name = ALWAYS_COLLECT_LOW_CARD_DICT_ON_LAKE, flag = VariableMgr.INVISIBLE)
    private boolean alwaysCollectDictOnLake = false;

    @VariableMgr.VarAttr(name = CBO_ENABLE_LOW_CARDINALITY_OPTIMIZE)
    private boolean enableLowCardinalityOptimize = true;

    @VariableMgr.VarAttr(name = CBO_ENABLE_LOW_CARDINALITY_OPTIMIZE_FOR_JOIN)
    private boolean enableLowCardinalityOptimizeForJoin = true;

    @VariableMgr.VarAttr(name = ENABLE_LOW_CARDINALITY_OPTIMIZE_FOR_UNION_ALL)
    private boolean enableLowCardinalityOptimizeForUnionAll = true;

    // Deprecated: the v1 global dict rewrite was removed and v2 is always used.
    // Kept as a no-op so existing SET statements and query dumps still work.
    @VariableMgr.VarAttr(name = LOW_CARDINALITY_OPTIMIZE_V2, flag = VariableMgr.INVISIBLE)
    private boolean useLowCardinalityOptimizeV2 = true;

    // Deprecated: global dict on lake was removed. Kept as a no-op so existing SET statements still work.
    @VariableMgr.VarAttr(name = LOW_CARDINALITY_OPTIMIZE_ON_LAKE, flag = VariableMgr.INVISIBLE)
    private boolean useLowCardinalityOptimizeOnLake = false;

    @VarAttr(name = ARRAY_LOW_CARDINALITY_OPTIMIZE)
    private boolean enableArrayLowCardinalityOptimize = true;

    @VarAttr(name = STRUCT_LOW_CARDINALITY_OPTIMIZE)
    private boolean enableStructLowCardinalityOptimize = true;

    @VarAttr(name = ARRAY_AGG_LOW_CARDINALITY_OPTIMIZE)
    private boolean enableArrayAggLowCardinalityOptimize = true;

    @VariableMgr.VarAttr(name = ENABLE_OPTIMIZER_REWRITE_GROUPINGSETS_TO_UNION_ALL)
    private boolean enableRewriteGroupingSetsToUnionAll = false;

    // Every consumer of a shared CTE joins a group key of it with a small filtered table: pre-filter the CTE's
    // aggregation with a semi join on the keys the consumers can match. See CTESemiJoinReductionRule.
    @VariableMgr.VarAttr(name = ENABLE_CTE_SEMI_JOIN_REDUCTION, flag = VariableMgr.INVISIBLE)
    private boolean enableCteSemiJoinReduction = true;

    // A LEFT JOIN B LEFT JOIN C WHERE (pred on B) OR (pred on C): pre-filter A's aggregation with a
    // semi join on the join keys that can satisfy the OR. See OuterJoinSemiJoinReductionRule.
    @VariableMgr.VarAttr(name = ENABLE_OUTER_JOIN_SEMI_JOIN_REDUCTION, flag = VariableMgr.INVISIBLE)
    private boolean enableOuterJoinSemiJoinReduction = true;

    // Remove a semi join on a CTE that another semi join on the same column implies. See EliminateImpliedSemiJoinRule.
    @VariableMgr.VarAttr(name = ENABLE_ELIMINATE_IMPLIED_SEMI_JOIN, flag = VariableMgr.INVISIBLE)
    private boolean enableEliminateImpliedSemiJoin = true;

    // The rewrite only pays off when the aggregation it filters is large: below this estimated group count it is
    // skipped. <= 0 removes the limit.
    @VariableMgr.VarAttr(name = OUTER_JOIN_SEMI_JOIN_REDUCTION_MIN_AGG_ROWS, flag = VariableMgr.INVISIBLE)
    private long outerJoinSemiJoinReductionMinAggRows = 1_000_000L;

    // The rewrite is skipped when the key set (bounded by the rows of the right sides it reads) exceeds this
    // multiple of the aggregation's input. <= 0 removes the limit. Q78 on 1T statistics comes out at 2.19: the
    // store_sales anti-join (LEFT JOIN store_returns ... IS NULL) is estimated at the 0.1 IS NULL floor although
    // about 90% of its rows survive, so the bound leaves margin above that.
    @VariableMgr.VarAttr(name = OUTER_JOIN_SEMI_JOIN_REDUCTION_MAX_KEY_SET_RATIO, flag = VariableMgr.INVISIBLE)
    private double outerJoinSemiJoinReductionMaxKeySetRatio = 3.0;

    @VariableMgr.VarAttr(name = ENABLE_PARTITION_LEVEL_CARDINALITY_ESTIMATION, flag = VariableMgr.INVISIBLE)
    private boolean enablePartitionLevelCardinalityEstimation = true;

    @VariableMgr.VarAttr(name = ENABLE_OPTIMIZER_SKEW_JOIN_V1)
    private boolean enableOptimizerSkewJoinByQueryRewrite = true;

    @VariableMgr.VarAttr(name = ENABLE_OPTIMIZER_SKEW_JOIN_V2)
    private boolean enableOptimizerSkewJoinByBroadCastSkewValues = false;

    // value should be 0~4
    // 0 represents automatic selection, and 1, 2, 3, and 4 represent forced selection of AGG of
    // corresponding stages respectively. However, stages 3 and 4 can only be generated in
    // single-column distinct scenarios
    @VariableMgr.VarAttr(name = NEW_PLANER_AGG_STAGE)
    private int newPlannerAggStage = SessionVariableConstants.AggregationStage.AUTO.ordinal();

    @VariableMgr.VarAttr(name = ENABLE_COST_BASED_MULTI_STAGE_AGG)
    private boolean enableCostBasedMultiStageAgg = true;

    @VariableMgr.VarAttr(name = TRANSMISSION_COMPRESSION_TYPE)
    private String transmissionCompressionType = "AUTO";

    // if a packet's size is larger than RPC_HTTP_MIN_SIZE, it will use RPC via http, as the std rpc has 2GB size limit.
    // the setting size is a bit smaller than 2GB, as the pre-computed serialization size of packets may not accurate.
    // no need to change it in general.
    @VariableMgr.VarAttr(name = RPC_HTTP_MIN_SIZE, flag = VariableMgr.INVISIBLE)
    private long rpcHttpMinSize = ((1L << 31) - (1L << 10));

    // encode integers/binary per column for exchange, controlled by transmission_encode_level
    // if transmission_encode_level & 2, intergers are encode by streamvbyte, in order or not;
    // if transmission_encode_level & 4, binary columns are compressed by lz4
    // if transmission_encode_level & 1, enable adaptive encoding.
    // e.g.
    // if transmission_encode_level = 7, SR will adaptively encode numbers and string columns according to the proper encoding
    // ratio(< 0.9);
    // if transmission_encode_level = 6, SR will force encoding numbers and string columns.
    // in short,
    // for transmission_encode_level,
    // 2 for encoding integers or types supported by integers,
    // 4 for encoding string,
    // json and object columns are left to be supported later.
    @VariableMgr.VarAttr(name = TRANSMISSION_ENCODE_LEVEL)
    private int transmissionEncodeLevel = 7;

    @VariableMgr.VarAttr(name = LOAD_TRANSMISSION_COMPRESSION_TYPE)
    private String loadTransmissionCompressionType = "NO_COMPRESSION";

    @VariableMgr.VarAttr(name = RUNTIME_JOIN_FILTER_PUSH_DOWN_LIMIT)
    private long runtimeJoinFilterPushDownLimit = 1024000;

    @VariableMgr.VarAttr(name = ENABLE_GLOBAL_RUNTIME_FILTER)
    private boolean enableGlobalRuntimeFilter = true;

    @VariableMgr.VarAttr(name = ENABLE_TOPN_RUNTIME_FILTER)
    private boolean enableTopNRuntimeFilter = true;

    @VariableMgr.VarAttr(name = AGG_IN_FILTER_LIMIT, flag = VariableMgr.INVISIBLE)
    private int aggInFilterLimit = 1024;

    // Parameters to determine the usage of runtime filter
    // Either the build_max or probe_min equal to 0 would force use the filter,
    // otherwise would decide based on the cardinality
    @VariableMgr.VarAttr(name = GLOBAL_RUNTIME_FILTER_BUILD_MAX_SIZE, flag = VariableMgr.INVISIBLE)
    private long globalRuntimeFilterBuildMaxSize = 64L * 1024L * 1024L;

    @VariableMgr.VarAttr(name = GLOBAL_RUNTIME_FILTER_BUILD_MIN_SIZE, flag = VariableMgr.INVISIBLE)
    private long globalRuntimeFilterBuildMinSize = 128L * 1024L;
    @VariableMgr.VarAttr(name = GLOBAL_RUNTIME_FILTER_PROBE_MIN_SIZE, flag = VariableMgr.INVISIBLE)
    private long globalRuntimeFilterProbeMinSize = 100L * 1024L;
    @VariableMgr.VarAttr(name = GLOBAL_RUNTIME_FILTER_PROBE_MIN_SELECTIVITY, flag = VariableMgr.INVISIBLE)
    private float globalRuntimeFilterProbeMinSelectivity = 0.5f;
    @VariableMgr.VarAttr(name = GLOBAL_RUNTIME_FILTER_WAIT_TIMEOUT, flag = VariableMgr.INVISIBLE)
    private int globalRuntimeFilterWaitTimeout = 20;
    @VariableMgr.VarAttr(name = GLOBAL_RUNTIME_FILTER_RPC_TIMEOUT, flag = VariableMgr.INVISIBLE)
    private int globalRuntimeFilterRpcTimeout = 400;
    @VariableMgr.VarAttr(name = RUNTIME_FILTER_EARLY_RETURN_SELECTIVITY, flag = VariableMgr.INVISIBLE)
    private float runtimeFilterEarlyReturnSelectivity = 0.05f;
    @VariableMgr.VarAttr(name = GLOBAL_RUNTIME_FILTER_RPC_HTTP_MIN_SIZE, flag = VariableMgr.INVISIBLE)
    private long globalRuntimeFilterRpcHttpMinSize = 64L * 1024 * 1024;
    @VariableMgr.VarAttr(name = ENABLE_JOIN_RUNTIME_FILTER_PUSH_DOWN, flag = VariableMgr.INVISIBLE)
    private boolean enableJoinRuntimeFilterPushDown = true;
    @VariableMgr.VarAttr(name = ENABLE_JOIN_RUNTIME_BITSET_FILTER, flag = VariableMgr.INVISIBLE)
    private boolean enableJoinRuntimeBitsetFilter = true;

    @VarAttr(name = ENABLE_HASH_JOIN_RANGE_DIRECT_MAPPING_OPT)
    private boolean enableHashJoinRangeDirectMappingOpt = true;

    @VarAttr(name = ENABLE_HASH_JOIN_LINEAR_CHAINED_OPT)
    private boolean enableHashJoinLinearChainedOpt = true;

    @VarAttr(name = ENABLE_HASH_JOIN_SERIALIZE_FIXED_SIZE_STRING)
    private boolean enableHashJoinSerializeFixedSizeString = true;

    @VarAttr(name = ENABLE_PIPELINE_LEVEL_MULTI_PARTITIONED_RF)
    private boolean enablePipelineLevelMultiPartitionedRf = false;

    //In order to be compatible with the logic of the old planner,
    //When the column name is the same as the alias name,
    //the alias will be used as the groupby column if set to true.
    @VariableMgr.VarAttr(name = ENABLE_GROUPBY_USE_OUTPUT_ALIAS)
    private boolean enableGroupbyUseOutputAlias = false;

    @VariableMgr.VarAttr(name = ENABLE_COLUMN_EXPR_PREDICATE, flag = VariableMgr.INVISIBLE)
    private boolean enableColumnExprPredicate = true;

    @VariableMgr.VarAttr(name = ENABLE_EXCHANGE_PASS_THROUGH, flag = VariableMgr.INVISIBLE)
    private boolean enableExchangePassThrough = true;

    // Whether an exchange sink bounds the memory of the partial chunks it buffers while shuffling; the
    // threshold is the BE config exchange_sink_buffer_flush_threshold_bytes.
    @VariableMgr.VarAttr(name = ENABLE_EXCHANGE_SINK_BUFFER_FLUSH)
    private boolean enableExchangeSinkBufferFlush = true;

    // When false, sleep() returns at once without sleeping. Lets an admin (SET GLOBAL) take away a function that a
    // per-row predicate can use to hold every scan thread of a BE.
    @VariableMgr.VarAttr(name = ENABLE_SLEEP_FUNCTION)
    private boolean enableSleepFunction = true;

    @VariableMgr.VarAttr(name = ENABLE_EXCHANGE_PERF, flag = VariableMgr.INVISIBLE)
    private boolean enableExchangePerf = false;

    @VariableMgr.VarAttr(name = ALLOW_DEFAULT_PARTITION, flag = VariableMgr.INVISIBLE)
    private boolean allowDefaultPartition = false;

    @VariableMgr.VarAttr(name = ENABLE_RANGE_DISTRIBUTION, flag = VariableMgr.INVISIBLE)
    private boolean enableRangeDistribution = false;

    // Per-session opt-out for Sample-Based Tablet Pre-Split. Defaults to true so the FE-side
    // Config gates (enable_tablet_pre_split_for_*) are the primary on/off switch; users with
    // session-specific reasons (e.g. a one-off load they want to leave undisturbed) can flip
    // this to false. Both the Config and the session var must be true for pre-split to run.
    @VariableMgr.VarAttr(name = ENABLE_TABLET_PRE_SPLIT)
    private boolean enableTabletPreSplit = true;

    @VariableMgr.VarAttr(name = SINGLE_NODE_EXEC_PLAN, flag = VariableMgr.INVISIBLE)
    private boolean singleNodeExecPlan = false;

    @VariableMgr.VarAttr(name = ENABLE_HIVE_COLUMN_STATS)
    private boolean enableHiveColumnStats = true;

    @VariableMgr.VarAttr(name = ENABLE_WRITE_HIVE_EXTERNAL_TABLE)
    private boolean enableWriteHiveExternalTable = false;

    @VariableMgr.VarAttr(name = ENABLE_HIVE_METADATA_CACHE_WITH_INSERT)
    private boolean enableHiveMetadataCacheWithInsert = false;

    @VariableMgr.VarAttr(name = HIVE_PARTITION_STATS_SAMPLE_SIZE)
    private int hivePartitionStatsSampleSize = 3000;

    @VarAttr(name = DEFAULT_TABLE_COMPRESSION)
    private String defaultTableCompressionAlgorithm = "lz4_frame";

    @VariableMgr.VarAttr(name = ENABLE_ADAPTIVE_SINK_DOP)
    private boolean enableAdaptiveSinkDop = true;

    @VariableMgr.VarAttr(name = JOIN_IMPLEMENTATION_MODE_V2, alias = JOIN_IMPLEMENTATION_MODE)
    private String joinImplementationMode = "auto"; // auto, merge, hash, nestloop

    @VariableMgr.VarAttr(name = ENABLE_QUERY_DEBUG_TRACE, flag = VariableMgr.INVISIBLE)
    private boolean enableQueryDebugTrace = false;

    // command, file
    @VarAttr(name = TRACE_LOG_MODE, flag = VariableMgr.INVISIBLE)
    private String traceLogMode = "command";

    // 0, 1, 2... : more detail logs will be printed with higher level
    @VarAttr(name = TRACE_LOG_LEVEL, flag = VariableMgr.INVISIBLE)
    private int traceLogLevel = 0;

    @VariableMgr.VarAttr(name = INTERPOLATE_PASSTHROUGH, flag = VariableMgr.INVISIBLE)
    private boolean interpolatePassthrough = true;

    @VariableMgr.VarAttr(name = HASH_JOIN_INTERPOLATE_PASSTHROUGH, flag = VariableMgr.INVISIBLE)
    private boolean hashJoinInterpolatePassthrough = false;

    @VarAttr(name = STATISTIC_COLLECT_PARALLEL, flag = VariableMgr.INVISIBLE)
    private int statisticCollectParallelism = 1;

    // Bounded-cost external-table statistics-scan budgets (see design 2.4). <= 0 means the dimension is
    // unlimited; all three <= 0 disables early stop, so a plain query never inherits a budget by accident.
    @VarAttr(name = EXTERNAL_STATS_SCAN_BYTES_CAP, flag = VariableMgr.INVISIBLE)
    private long externalStatsScanBytesCap = -1;

    @VarAttr(name = EXTERNAL_STATS_SCAN_FILES_CAP, flag = VariableMgr.INVISIBLE)
    private long externalStatsScanFilesCap = -1;

    @VarAttr(name = EXTERNAL_STATS_SCAN_ROWS_CAP, flag = VariableMgr.INVISIBLE)
    private long externalStatsScanRowsCap = -1;

    // Under a scan cap, pick a size-aware weighted sample (the external histogram job; see
    // IcebergMetadata#pickWeightedSampleTasks). Honored only on a statistics connection.
    @VarAttr(name = EXTERNAL_STATS_SCAN_WEIGHTED, flag = VariableMgr.INVISIBLE)
    private boolean externalStatsScanWeighted = false;

    @VarAttr(name = STATISTIC_META_COLLECT_PARALLEL, flag = VariableMgr.INVISIBLE)
    private int statisticMetaCollectParallelism = 10;

    @VarAttr(name = ENABLE_ANALYZE_PHASE_PRUNE_COLUMNS, flag = VariableMgr.INVISIBLE)
    private boolean enableAnalyzePhasePruneColumns = false;

    @VarAttr(name = ENABLE_SHOW_ALL_VARIABLES, flag = VariableMgr.INVISIBLE)
    private boolean enableShowAllVariables = false;

    @VarAttr(name = CBO_PRUNE_SHUFFLE_COLUMN_RATE, flag = VariableMgr.INVISIBLE)
    private double cboPruneShuffleColumnRate = 0.1;

    // 0: auto, 1: force push down, -1: don't push down, 2: push down medium, 3: push down high
    @VarAttr(name = "cboPushDownAggregateMode_v1", alias = CBO_PUSH_DOWN_AGGREGATE_MODE,
            show = CBO_PUSH_DOWN_AGGREGATE_MODE, flag = VariableMgr.INVISIBLE)
    private int cboPushDownAggregateMode = 0;

    @VarAttr(name = CBO_PUSH_DOWN_AGGREGATE_ON_BROADCAST_JOIN, flag = VariableMgr.INVISIBLE)
    private boolean cboPushDownAggregateOnBroadcastJoin = true;

    @VarAttr(name = CBO_PUSH_DOWN_AGGREGATE_ON_BROADCAST_JOIN_ROW_COUNT_LIMIT, flag = VariableMgr.INVISIBLE)
    private long cboPushDownAggregateOnBroadcastJoinRowCountLimit = 250000;

    @VarAttr(name = CBO_PUSH_DOWN_COUNT_AGGREGATE, flag = VariableMgr.INVISIBLE)
    private boolean cboPushDownCountAggregate = true;

    // Refuse aggregation push downs that cannot reduce rows. Off restores the previous push down gate.
    @VarAttr(name = CBO_PUSH_DOWN_AGGREGATE_CHECK_REDUCTION, flag = VariableMgr.INVISIBLE)
    private boolean cboPushDownAggregateCheckReduction = true;

    @VarAttr(name = CBO_ENABLE_INTERSECT_ADD_DISTINCT)
    private boolean cboEnableIntersectAddDistinct = true;

    // auto, global, local
    @VarAttr(name = CBO_PUSH_DOWN_AGGREGATE, flag = VariableMgr.INVISIBLE)
    private String cboPushDownAggregate = "global";

    @VarAttr(name = CBO_PUSH_DOWN_GROUPINGSET, flag = VariableMgr.INVISIBLE)
    private boolean cboPushDownGroupingSet = true;

    @VarAttr(name = CBO_PUSH_DOWN_GROUPINGSET_RESHUFFLE, flag = VariableMgr.INVISIBLE)
    private boolean cboPushDownGroupingSetReshuffle = true;

    // How many levels of the rollup cascade PushDownAggregateGroupingSetsRule may build: each level
    // re-aggregates from the previous one instead of expanding every level from the finest grouping
    // set. 1 means the historical single split, and <= 0 is treated as 1 so it doubles as the rollback
    // switch. The bound also caps the extra CTEs / fragments the rewrite introduces.
    @VarAttr(name = CBO_PUSH_DOWN_GROUPINGSET_CASCADE_LEVEL, flag = VariableMgr.INVISIBLE)
    private int cboPushDownGroupingSetCascadeLevel = 5;

    @VarAttr(name = CBO_PUSH_DOWN_AGG_WITH_MULTI_COLUMN_STATS)
    private boolean cboPushDownAggWithMultiColumnStats = true;

    @VarAttr(name = CBO_ENABLE_HISTOGRAM_JOIN_ESTIMATION, flag = VariableMgr.INVISIBLE)
    private boolean cboEnableHistogramJoinEstimation = true;

    @VarAttr(name = CBO_ENABLE_SINGLE_NODE_PREFER_TWO_STAGE_AGGREGATE, flag = VariableMgr.INVISIBLE)
    private boolean cboEnableSingleNodePreferTwoStageAggregate = true;

    @VariableMgr.VarAttr(name = PARSE_TOKENS_LIMIT)
    private int parseTokensLimit = 3500000;

    @VarAttr(name = ENABLE_SORT_AGGREGATE)
    private boolean enableSortAggregate = false;

    @VarAttr(name = ENABLE_PER_BUCKET_OPTIMIZE)
    private boolean enablePerBucketComputeOptimize = true;

    @VarAttr(name = ENABLE_PARTITION_BUCKET_OPTIMIZE, flag = VariableMgr.INVISIBLE)
    private boolean enablePartitionBucketOptimize = false;

    @VarAttr(name = ENABLE_BUCKET_AWARE_EXECUTION_ON_LAKE)
    private boolean enableBucketAwareExecutionOnLake = true;

    @VarAttr(name = LAKE_BUCKET_ASSIGN_MODE)
    private String lakeBucketAssignMode = SessionVariableConstants.BALANCE;

    @VarAttr(name = ENABLE_GROUP_EXECUTION)
    private boolean enableGroupExecution = true;

    @VarAttr(name = GROUP_EXECUTION_GROUP_SCALE)
    private int groupExecutionGroupScale = 64;

    @VarAttr(name = GROUP_EXECUTION_MAX_GROUPS)
    private int groupExecutionMaxGroups = 128;

    @VarAttr(name = GROUP_EXECUTION_MIN_SCAN_ROWS)
    private long groupExecutionMinScanRows = 5000000;

    @VarAttr(name = ENABLE_PARALLEL_MERGE)
    private boolean enableParallelMerge = true;

    // AUTO/ALWAYS/NEVER
    @VarAttr(name = PARALLEL_MERGE_LATE_MATERIALIZATION_MODE)
    private String parallelMergeLateMaterializationMode = SessionVariableConstants.AUTO;

    @VarAttr(name = ENABLE_QUERY_QUEUE, flag = VariableMgr.INVISIBLE)
    private boolean enableQueryQueue = true;

    // DEFAULT/ETL
    @VarAttr(name = EXEC_MODE)
    private String execMode = SessionVariableConstants.ExecMode.DEFAULT.name();

    // 1: sort based, 2: hash based
    @VarAttr(name = WINDOW_PARTITION_MODE, flag = VariableMgr.INVISIBLE)
    private int windowPartitionMode = 1;

    @VarAttr(name = ENABLE_REWRITE_SUM_BY_ASSOCIATIVE_RULE)
    private boolean enableRewriteSumByAssociativeRule = true;

    @VarAttr(name = ENABLE_REWRITE_SIMPLE_AGG_TO_META_SCAN)
    private boolean enableRewriteSimpleAggToMetaScan = true;

    @VarAttr(name = ENABLE_REWRITE_PARTITION_COLUMN_MINMAX)
    private boolean enableRewritePartitionColumnMinMax = true;

    @VarAttr(name = ENABLE_REWRITE_SIMPLE_AGG_TO_HDFS_SCAN)
    private boolean enableRewriteSimpleAggToHdfsScan = true;

    @VarAttr(name = ENABLE_EVALUATE_SCHEMA_SCAN_RULE)
    private boolean enableEvaluateSchemaScanRule = true;

    @VariableMgr.VarAttr(name = INTERLEAVING_GROUP_SIZE)
    private int interleavingGroupSize = 10;

    // support auto|row|column
    @VariableMgr.VarAttr(name = PARTIAL_UPDATE_MODE)
    private String partialUpdateMode = "auto";

    @VariableMgr.VarAttr(name = ENABLE_INSERT_PARTIAL_UPDATE)
    private boolean enableInsertPartialUpdate = true;

    @VariableMgr.VarAttr(name = HDFS_BACKEND_SELECTOR_HASH_ALGORITHM, flag = VariableMgr.INVISIBLE)
    private String hdfsBackendSelectorHashAlgorithm = "consistent";

    @VariableMgr.VarAttr(name = HDFS_BACKEND_SELECTOR_FORCE_REBALANCE, flag = VariableMgr.INVISIBLE)
    private boolean hdfsBackendSelectorForceRebalance = false;

    @VariableMgr.VarAttr(name = HDFS_BACKEND_SELECTOR_CACHE_REPLICA_NUM)
    private int hdfsBackendSelectorCacheReplicaNum = 1;

    @VariableMgr.VarAttr(name = CONSISTENT_HASH_VIRTUAL_NUMBER, flag = VariableMgr.INVISIBLE)
    private int consistentHashVirtualNodeNum = 256;

    // binary, json, compact,
    @VarAttr(name = THRIFT_PLAN_PROTOCOL)
    private String thriftPlanProtocol = "binary";

    @VarAttr(name = CBO_PUSHDOWN_TOPN_LIMIT)
    private long cboPushDownTopNLimit = 1000;

    @VarAttr(name = ENABLE_AI_TOPN_PUSHDOWN, flag = VariableMgr.INVISIBLE)
    private boolean enableAITopnPushdown = true;

    // Larger limits use per-instance candidates; zero selects the local path for all eligible limits.
    @VarAttr(name = AI_TOPN_PUSHDOWN_MAX_GLOBAL_LIMIT)
    private long aiTopnPushdownMaxGlobalLimit = 1000;

    @VarAttr(name = CBO_PUSHDOWN_DISTINCT_LIMIT)
    private long cboPushDownDistinctLimit = 4096;

    @VarAttr(name = ENABLE_AGGREGATION_PIPELINE_SHARE_LIMIT, flag = VariableMgr.INVISIBLE)
    private boolean enableAggregationPipelineShareLimit = true;

    @VarAttr(name = ENABLE_HYPERSCAN_VEC)
    private boolean enableHyperscanVec = true;

    @VarAttr(name = ENABLE_PLAN_ANALYZER, flag = VariableMgr.INVISIBLE)
    private boolean enablePlanAnalyzer = false;

    @VarAttr(name = ENABLE_PLAN_ADVISOR)
    private boolean enablePlanAdvisor = true;

    @VarAttr(name = ENABLE_PLAN_ADVISOR_BLACKLIST)
    private boolean enablePlanAdvisorBlacklist = true;

    // Lets a forced streaming pre-aggregation hand a large, poorly reducing hash table downstream and start a new
    // one instead of growing it until the BE runs out of memory. False keeps the whole table, as before.
    @VarAttr(name = ENABLE_BOUNDED_FORCE_PREAGGREGATION)
    private boolean enableBoundedForcePreaggregation = true;

    @VarAttr(name = COUNT_DISTINCT_IMPLEMENTATION)
    private String countDistinctImplementation = "default";

    // By default, we always use the created mv's bitmap/hll to rewrite count distinct, but result is not
    // exactly matched with the original result.
    // If we want to get the exactly matched result, we can disable this.
    @VarAttr(name = ENABLE_COUNT_DISTINCT_REWRITE_BY_HLL_BITMAP)
    private boolean enableCountDistinctRewriteByHllBitmap = true;

    @VarAttr(name = DISABLE_GENERATED_COLUMN_REWRITE, flag = VariableMgr.INVISIBLE)
    private boolean disableGeneratedColumnRewrite = false;

    @VarAttr(name = ENABLE_SCAN_PREDICATE_EXPR_REUSE, flag = VariableMgr.INVISIBLE)
    private boolean enableScanPredicateExprReuse = true;

    @VarAttr(name = ENABLE_PREDICATE_EXPR_REUSE, flag = VariableMgr.INVISIBLE)
    private boolean enablePredicateExprReuse = true;

    // Parse a VARCHAR document once when several get_json_xxx calls in one projection read it.
    @VarAttr(name = ENABLE_SHARE_JSON_PARSE, flag = VariableMgr.INVISIBLE)
    private boolean enableShareJsonParse = true;

    // Minimum number of distinct get_json_xxx calls on one VARCHAR document before its parse is shared.
    @VarAttr(name = SHARE_JSON_PARSE_MIN_EXTRACTIONS, flag = VariableMgr.INVISIBLE)
    private int shareJsonParseMinExtractions = 2;

    @VarAttr(name = TOPN_FILTER_BACK_PRESSURE_MODE)
    private int topnFilterBackPressureMode = 0;
    @VarAttr(name = BACK_PRESSURE_MAX_ROUNDS)
    private int backPressureMaxRounds = 3;
    @VarAttr(name = BACK_PRESSURE_THROTTLE_TIME_UPPER_BOUND)
    private long backPressureThrottleTimeUpperBound = 300;

    // Read-ahead IO-task cap while a TopN runtime filter is still pending; <=0 disables the clamp.
    @VarAttr(name = TOPN_FILTER_BACK_PRESSURE_IO_TASKS)
    private int topnFilterBackPressureIoTasks = 1;
    // Whether scans (both shared-nothing olap and shared-data lake/connector) self-enable TopN
    // back-pressure even when the FE topn_filter_back_pressure_mode flag is 0.
    @VarAttr(name = ENABLE_TOPN_FILTER_BACK_PRESSURE)
    private boolean enableTopnFilterBackPressure = true;
    // Throttle window parameters for the lake/connector self-enabled back-pressure path (tuned defaults).
    @VarAttr(name = TOPN_BACK_PRESSURE_MAX_ROUNDS)
    private int topnBackPressureMaxRounds = 8;
    @VarAttr(name = TOPN_BACK_PRESSURE_NUM_ROWS)
    private long topnBackPressureNumRows = 1024;
    @VarAttr(name = TOPN_BACK_PRESSURE_THROTTLE_TIME_MS)
    private long topnBackPressureThrottleTimeMs = 8;
    @VarAttr(name = TOPN_BACK_PRESSURE_THROTTLE_TIME_UPPER_BOUND_MS)
    private long topnBackPressureThrottleTimeUpperBoundMs = 100;

    // Determines whether the upper/lower function supports utf8,
    // introduced by https://github.com/StarRocks/starrocks/pull/56192
    // Before this, the upper/lower function only supports ascii characters, and SR has made special optimizations in performance.
    // After this change, the upper/lower function is able to handle utf8 characters,
    // but the performance will be slightly reduced in the scenario of only ascii characters.
    // This variable is added to give the user the right to choose.
    // If the user does not use utf8 characters, turning off the switch can avoid performance degradation.
    // In order to be compatible with the previous behavior, the default value is false.
    @VarAttr(name = LOWER_UPPER_SUPPORT_UTF8)
    private boolean lowerUpperSupportUTF8 = false;

    // Enable UTF-8 support for ngram_search and ngram_search_case_insensitive functions.
    // When enabled, n-grams are computed based on UTF-8 characters instead of bytes.
    // This allows proper similarity computation for non-ASCII text (e.g., Cyrillic, Chinese).
    // Default is false for backward compatibility.
    @VarAttr(name = NGRAM_SEARCH_SUPPORT_UTF8)
    private boolean ngramSearchSupportUTF8 = false;

    // this sv controls whether to create distinct agg below semi join
    // -1 means disable this optimization
    // 0 means auto, and the optimizer will decide whether to enable this optimization based on cardinality
    // 1 means froce, optimizer will add distinct agg below semi-join regardless of cardinality
    @VarAttr(name = SEMI_JOIN_DEDUPLICATE_MODE)
    private int semiJoinDeduplicateMode = 0;

    @VarAttr(name = ENABLE_INNER_JOIN_TO_SEMI)
    private boolean enableInnerJoinToSemi = true;

    @VarAttr(name = JOIN_REORDER_DRIVING_TABLE_MAX_ELEMENT)
    private int joinReorderDrivingTableMaxElement = 5;

    @VarAttr(name = ENABLE_JOIN_REORDER_BEFORE_DEDUPLICATE)
    private boolean enableJoinReorderBeforeDeduplicate = false;

    // when enable distinct agg below semi-join optimization
    // this sv controls create a global agg or local agg
    // local won't add exchange node, but the aggregate effect will be worse than global
    @VarAttr(name = CBO_PUSH_DOWN_DISTINCT, flag = VariableMgr.INVISIBLE)
    private String cboPushDownDistinct = "global";

    @VarAttr(name = ENABLE_DATACACHE_SHARING)
    private boolean enableDataCacheSharing = true;

    @VarAttr(name = DATACACHE_SHARING_WORK_PERIOD)
    private int datacacheSharingWorkPeriod = 600;

    @VarAttr(name = HISTORICAL_NODES_MIN_UPDATE_INTERVAL)
    private int historicalNodesMinUpdateInterval = 600;

    // when rows_num of ColumnView is less than column_view_concat_rows_limit or
    // bytes size of ColumnView is less than column_view concat_bytes_limit, underlying columns of
    // column view is concatenated together.
    // 1. when both these variables are -1, ColumnView is disabled;
    // 2. when either of these variables are 0, ColumnView is always enabled;
    // 3. otherwise, ColumnView concatenation depends on its rows_num and bytes_size
    @VarAttr(name = COLUMN_VIEW_CONCAT_ROWS_LIMIT)
    private long columnViewConcatRowsLimit = -1;

    @VarAttr(name = COLUMN_VIEW_CONCAT_BYTES_LIMIT)
    private long columnViewConcatBytesLimit = 4294967296L;

    @VarAttr(name = ENABLE_DEFER_PROJECT_AFTER_TOPN)
    private boolean enableDeferProjectAfterTopN = true;

    @VarAttr(name = ENABLE_DESENSITIZE_EXPLAIN)
    private boolean enableDesensitizeExplain = false;

    // When this variable is enabled, the limits of consumers a CTE are pushed down to the producer of the CTE.
    // The limits can then be applied before the exchange.
    // For example:
    //
    //   Fragment-2              Fragment-3            Fragment-2              Fragment-3
    //        \                       /                      \                    /
    //       limit-1              limit-2                shuffle by v1       shuffle by v2
    //           \                 /              ==>           \               /
    //    shuffle by v1      shuffle by v2                    limit-1        limit-2
    //              \           /                                 \           /
    //                Fragment-1                                    Fragment-1
    @VarAttr(name = ENABLE_MULTI_CAST_LIMIT_PUSH_DOWN, flag = VariableMgr.INVISIBLE)
    private boolean enableMultiCastLimitPushDown = true;
    @VarAttr(name = ENABLE_GLOBAL_LATE_MATERIALIZATION)
    private boolean enableGlobalLateMaterialization = true;

    @VarAttr(name = GLOBAL_LATE_MATERIALIZE_MAX_FETCH_OPS)
    private int globalLateMaterializeMaxFetchOps = 4;
    @VarAttr(name = GLOBAL_LATE_MATERIALIZE_MAX_LIMIT)
    private int globalLateMaterializeMaxLimit = 4096;
    // When enabled, GLM is only applied to a scan if the estimated byte-cost of the
    // columns that would be deferred exceeds the byte-cost of the row-id locator columns
    // that GLM adds to the scan output.  This prevents GLM from being applied when the
    // deferred columns are small (e.g. a single INT) and the row-id overhead would cost
    // more than simply reading those columns eagerly.
    @VarAttr(name = ENABLE_GLOBAL_LATE_MATERIALIZATION_COST_BASED)
    private boolean enableGlobalLateMaterializationCostBased = true;

    @VarAttr(name = ENABLE_DROP_TABLE_CHECK_MV_DEPENDENCY)
    public boolean enableDropTableCheckMvDependency = false;

    @VarAttr(name = ENABLE_RECURSIVE_CTE)
    private boolean enableRecursiveCTE = false;

    @VarAttr(name = RECURSIVE_CTE_MAX_DEPTH)
    private int recursiveCteMaxDepth = 5;

    @VarAttr(name = RECURSIVE_CTE_FINALIZE_TEMPORAL_TABLE, flag = VariableMgr.INVISIBLE)
    private boolean recursiveCteFinalizeTemporalTable = true;

    @VarAttr(name = RECURSIVE_CTE_THROW_LIMIT_EXCEPTION)
    private boolean recursiveCteThrowLimitException = true;

    public boolean isEnableRecursiveCTE() {
        return enableRecursiveCTE;
    }

    public void setEnableRecursiveCTE(boolean enableRecursiveCTE) {
        this.enableRecursiveCTE = enableRecursiveCTE;
    }

    public boolean isRecursiveCteFinalizeTemporalTable() {
        return recursiveCteFinalizeTemporalTable;
    }

    public boolean isRecursiveCteThrowLimitException() {
        return recursiveCteThrowLimitException;
    }

    public int getRecursiveCteMaxDepth() {
        return recursiveCteMaxDepth;
    }

    public void setRecursiveCteMaxDepth(int recursiveCteMaxDepth) {
        this.recursiveCteMaxDepth = recursiveCteMaxDepth;
    }

    public boolean isEnableSplitTopNAgg() {
        return enableSplitTopNAgg;
    }

    public boolean isEnableLakePreparedPhysicalSplitScan() {
        return enableLakePreparedPhysicalSplitScan;
    }

    public void setEnableLakePreparedPhysicalSplitScan(boolean enableLakePreparedPhysicalSplitScan) {
        this.enableLakePreparedPhysicalSplitScan = enableLakePreparedPhysicalSplitScan;
    }

    public long getSplitTopNAggLimit() {
        return splitTopNAggLimit;
    }

    public void setEnableSplitTopNAgg(boolean enableSplitTopNAgg) {
        this.enableSplitTopNAgg = enableSplitTopNAgg;
    }

    public void setEnableDistinctAggOverWindow(boolean value) {
        this.enableDistinctAggOverWindow = value;
    }

    public boolean isEnableDistinctAggOverWindow() {
        return enableDistinctAggOverWindow;
    }

    public void setOptimizeDistinctAggOverFramedWindow(int value) {
        this.optimizeDistinctAggOverFramedWindow = value;
    }

    public int getOptimizeDistinctAggOverFramedWindow() {
        return optimizeDistinctAggOverFramedWindow;
    }

    public boolean isEnableDesensitizeExplain() {
        return enableDesensitizeExplain;
    }

    public void setEnableDesensitizeExplain(boolean enableDesensitizeExplain) {
        this.enableDesensitizeExplain = enableDesensitizeExplain;
    }

    @VarAttr(name = ENABLE_FULL_SORT_USE_GERMAN_STRING)
    private boolean enableFullSortUseGermanString = true;

    @VarAttr(name = ENABLE_INSERT_SELECT_EXTERNAL_AUTO_REFRESH)
    private boolean enableInsertSelectExternalAutoRefresh = true;

    @VarAttr(name = ENABLE_PREDICATE_COL_LATE_MATERIALIZE)
    private boolean enablePredicateColLateMaterialize = true;

    @VarAttr(name = PUSH_DOWN_HEAVY_EXPRS)
    private boolean pushDownHeavyExprs = true;

    @VarAttr(name = TOPN_PUSH_DOWN_AGG_MODE, flag = VariableMgr.INVISIBLE)
    private int topNPushDownAggMode = 1;

    @VarAttr(name = ENABLE_LABELED_COLUMN_STATISTIC_OUTPUT)
    private boolean enableLabeledColumnStatisticOutput = false;

    @VarAttr(name = DYNAMIC_PARTITION_PRUNE_VALUES_LIMIT)
    private int dynamicPartitionPruneValuesLimit = 4096;

    public int getDynamicPartitionPruneValuesLimit() {
        return dynamicPartitionPruneValuesLimit;
    }

    public int getCboPruneJsonSubfieldDepth() {
        return cboPruneJsonSubfieldDepth;
    }

    public void setCboPruneJsonSubfieldDepth(int cboPruneJsonSubfieldDepth) {
        this.cboPruneJsonSubfieldDepth = cboPruneJsonSubfieldDepth;
    }

    public boolean isCboUseHistogramEvaluateListPartition() {
        return cboUseHistogramEvaluateListPartition;
    }

    public void setCboUseHistogramEvaluateListPartition(boolean cboUseHistogramEvaluateListPartition) {
        this.cboUseHistogramEvaluateListPartition = cboUseHistogramEvaluateListPartition;
    }

    public boolean isEnableExecutionOnly() {
        return enableExecutionOnly;
    }

    public boolean isCboPruneJsonSubfield() {
        return cboPruneJsonSubfield;
    }

    public void setCboPruneJsonSubfield(boolean cboPruneJsonSubfield) {
        this.cboPruneJsonSubfield = cboPruneJsonSubfield;
    }

    public boolean isEnableUnionChildSubfieldPushdown() {
        return enableUnionChildSubfieldPushdown;
    }

    public void setEnableUnionChildSubfieldPushdown(boolean enableUnionChildSubfieldPushdown) {
        this.enableUnionChildSubfieldPushdown = enableUnionChildSubfieldPushdown;
    }

    public void setEnableArrayLowCardinalityOptimize(boolean enableArrayLowCardinalityOptimize) {
        this.enableArrayLowCardinalityOptimize = enableArrayLowCardinalityOptimize;
    }

    public boolean isEnableArrayLowCardinalityOptimize() {
        return enableArrayLowCardinalityOptimize;
    }

    public void setEnableStructLowCardinalityOptimize(boolean enableStructLowCardinalityOptimize) {
        this.enableStructLowCardinalityOptimize = enableStructLowCardinalityOptimize;
    }

    public boolean isEnableStructLowCardinalityOptimize() {
        return enableStructLowCardinalityOptimize;
    }

    public boolean isEnableArrayAggLowCardinalityOptimize() {
        return enableArrayAggLowCardinalityOptimize;
    }

    public void setEnableArrayAggLowCardinalityOptimize(boolean enableArrayAggLowCardinalityOptimize) {
        this.enableArrayAggLowCardinalityOptimize = enableArrayAggLowCardinalityOptimize;
    }

    @VarAttr(name = ENABLE_REWRITE_BITMAP_UNION_TO_BITMAP_AGG)
    private boolean enableRewriteBitmapUnionToBitmapAgg = true;

    public boolean isEnableRewriteBitmapUnionToBitmapAgg() {
        return enableRewriteBitmapUnionToBitmapAgg;
    }

    public void setEnableRewriteBitmapUnionToBitmapAgg(boolean enableRewriteBitmapUnionToBitmapAgg) {
        this.enableRewriteBitmapUnionToBitmapAgg = enableRewriteBitmapUnionToBitmapAgg;
    }

    public long getCboPushDownTopNLimit() {
        return cboPushDownTopNLimit;
    }

    public boolean isEnableAITopnPushdown() {
        return enableAITopnPushdown;
    }

    public void setEnableAITopnPushdown(boolean enableAITopnPushdown) {
        this.enableAITopnPushdown = enableAITopnPushdown;
    }

    public long getAITopnPushdownMaxGlobalLimit() {
        return aiTopnPushdownMaxGlobalLimit;
    }

    public void setAiTopnPushdownMaxGlobalLimit(long aiTopnPushdownMaxGlobalLimit) {
        // SET_VAR hints reach this setter without going through SetStmtAnalyzer.
        if (aiTopnPushdownMaxGlobalLimit < 0) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_VALUE,
                    AI_TOPN_PUSHDOWN_MAX_GLOBAL_LIMIT, aiTopnPushdownMaxGlobalLimit, "a non-negative integer");
        }
        this.aiTopnPushdownMaxGlobalLimit = aiTopnPushdownMaxGlobalLimit;
    }

    public long cboPushDownDistinctLimit() {
        return cboPushDownDistinctLimit;
    }
    public void setCboPushDownDistinctLimit(long cboPushDownDistinctLimit) {
        this.cboPushDownDistinctLimit = cboPushDownDistinctLimit;
    }

    public void setCboPushDownTopNLimit(long cboPushDownTopNLimit) {
        this.cboPushDownTopNLimit = cboPushDownTopNLimit;
    }

    public boolean getEnableAggregationPipelineShareLimit() {
        return enableAggregationPipelineShareLimit;
    }

    public String getThriftPlanProtocol() {
        return thriftPlanProtocol;
    }

    public void setTraceLogMode(String traceLogMode) {
        this.traceLogMode = traceLogMode;
    }

    public String getTraceLogMode() {
        return traceLogMode;
    }

    public void setTraceLogLevel(int traceLogLevel) {
        this.traceLogLevel = traceLogLevel;
    }

    public int getTraceLogLevel() {
        return traceLogLevel;
    }

    public void setPartialUpdateMode(String mode) {
        this.partialUpdateMode = mode;
    }

    public String getPartialUpdateMode() {
        return this.partialUpdateMode;
    }

    public void setEnableInsertPartialUpdate(boolean enableInsertPartialUpdate) {
        this.enableInsertPartialUpdate = enableInsertPartialUpdate;
    }

    public boolean isEnableInsertPartialUpdate() {
        return this.enableInsertPartialUpdate;
    }

    public boolean isEnableSortAggregate() {
        return enableSortAggregate;
    }

    public boolean isEnablePerBucketComputeOptimize() {
        return enablePerBucketComputeOptimize;
    }

    public boolean isEnablePartitionBucketOptimize() {
        return enablePartitionBucketOptimize;
    }

    public void setEnablePartitionBucketOptimize(boolean enablePartitionBucketOptimize) {
        this.enablePartitionBucketOptimize = enablePartitionBucketOptimize;
    }

    public boolean isEnableBucketAwareExecutionOnLake() {
        return enableBucketAwareExecutionOnLake;
    }

    public String getLakeBucketAssignMode() {
        return lakeBucketAssignMode;
    }

    public void setLakeBucketAssignMode(String mode) {
        if (mode.equalsIgnoreCase(SessionVariableConstants.ELASTIC) ||
                mode.equalsIgnoreCase(SessionVariableConstants.BALANCE)) {
            lakeBucketAssignMode = mode.toLowerCase();
        } else {
            throw new IllegalArgumentException(
                    "Legal values of lake_bucket_assign_mode are elastic|balance");
        }
    }

    public void setEnableGroupExecution(boolean enableGroupExecution) {
        this.enableGroupExecution = enableGroupExecution;
    }

    public boolean isCboEnableIntersectAddDistinct() {
        return cboEnableIntersectAddDistinct;
    }

    public void setCboEnableIntersectAddDistinct(boolean cboEnableIntersectAddDistinct) {
        this.cboEnableIntersectAddDistinct = cboEnableIntersectAddDistinct;
    }

    // runtime dop requires join probe to wait for all builds to complete before executing.
    // It conflicts with group execution.
    public boolean isEnableGroupExecution() {
        return enableGroupExecution && !isEnableRuntimeAdaptiveDop();
    }

    public int getGroupExecutionGroupScale() {
        return groupExecutionGroupScale;
    }

    public int getGroupExecutionMaxGroups() {
        return groupExecutionMaxGroups;
    }

    public long getGroupExecutionMinScanRows() {
        return groupExecutionMinScanRows;
    }

    public int getWindowPartitionMode() {
        return windowPartitionMode;
    }

    public SessionVariableConstants.ExecMode getExecMode() {
        return SessionVariableConstants.ExecMode.parse(execMode);
    }

    public boolean isETLExecMode() {
        return SessionVariableConstants.ETL.equalsIgnoreCase(execMode);
    }

    public void setExecMode(String execMode) {
        SessionVariableConstants.ExecMode result =
                Enums.getIfPresent(SessionVariableConstants.ExecMode.class, StringUtils.upperCase(execMode))
                        .orNull();
        if (result == null) {
            String legalValues = Joiner.on(" | ").join(SessionVariableConstants.ExecMode.values());
            throw new IllegalArgumentException("Legal values of exec_mode are " + legalValues);
        }
        switch (result) {
            case ETL: {
                setEnableWaitDependentEvent(true);
                setEnablePhasedScheduler(true);
                setEnableSpill(true);
                setEnableQueryQueue(Config.enable_query_queue_v2);
                break;
            }
            case DEFAULT: {
                // Reset ETL-tuned session flags to their default values when switching back from ETL mode
                setEnableWaitDependentEvent(DEFAULT_SESSION_VARIABLE.enableWaitDependentEvent);
                setEnablePhasedScheduler(DEFAULT_SESSION_VARIABLE.enablePhasedScheduler);
                setEnableSpill(DEFAULT_SESSION_VARIABLE.enableSpill);
                setEnableQueryQueue(DEFAULT_SESSION_VARIABLE.enableQueryQueue);
                setSpillPartitionWiseAgg(DEFAULT_SESSION_VARIABLE.spillPartitionWiseAgg);
                break;
            }
            default: {
                // do nothing
                break;
            }
        }
        this.execMode = execMode.toUpperCase();
    }

    public void setEnableSortAggregate(boolean enableSortAggregate) {
        this.enableSortAggregate = enableSortAggregate;
    }

    public boolean isEnableParallelMerge() {
        return enableParallelMerge;
    }

    public String getParallelMergeLateMaterializationMode() {
        return parallelMergeLateMaterializationMode;
    }

    public void setEnableParallelMerge(boolean enableParallelMerge) {
        this.enableParallelMerge = enableParallelMerge;
    }

    public void setEnableQueryQueue(boolean enableQueryQueue) {
        this.enableQueryQueue = enableQueryQueue;
    }

    public boolean isEnableQueryQueue() {
        return enableQueryQueue;
    }

    @VariableMgr.VarAttr(name = ENABLE_SCAN_DATACACHE, alias = ENABLE_SCAN_BLOCK_CACHE)
    private boolean enableScanDataCache = true;

    @VariableMgr.VarAttr(name = ENABLE_POPULATE_DATACACHE, alias = ENABLE_POPULATE_BLOCK_CACHE, flag = VariableMgr.INVISIBLE)
    private boolean enablePopulateDataCache = true;

    @VariableMgr.VarAttr(name = POPULATE_DATACACHE_MODE)
    private String dataCachePopulateMode = DataCachePopulateMode.AUTO.modeName();

    @VariableMgr.VarAttr(name = CATALOG, flag = VariableMgr.SESSION_ONLY)
    private String catalog = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;

    public void setCatalog(String catalog) {
        this.catalog = catalog;
    }

    public String getCatalog() {
        return this.catalog;
    }

    @VariableMgr.VarAttr(name = ENABLE_DATACACHE_ASYNC_POPULATE_MODE)
    private boolean enableDataCacheAsyncPopulateMode = true;

    @VariableMgr.VarAttr(name = ENABLE_DATACACHE_IO_ADAPTOR)
    private boolean enableDataCacheIOAdaptor = true;

    @VariableMgr.VarAttr(name = DATACACHE_EVICT_PROBABILITY, flag = VariableMgr.INVISIBLE)
    private int datacacheEvictProbability = 100;

    private int datacachePriority = 0;

    private long datacacheTTLSeconds = 0L;

    private boolean enableCacheSelect = false;

    @VariableMgr.VarAttr(name = ENABLE_DYNAMIC_PRUNE_SCAN_RANGE)
    private boolean enableDynamicPruneScanRange = true;

    // The FE skips the files of an external table scan that a join runtime filter rules out before it ships their
    // scan ranges: the BEs report the filters that arrived at the scan with the replies to its incremental scan range
    // deployments. Only files the BE would skip itself are skipped (enable_dynamic_prune_scan_range turns both off).
    @VariableMgr.VarAttr(name = ENABLE_RUNTIME_FILTER_SCAN_RANGE_PRUNING)
    private boolean enableRuntimeFilterScanRangePruning = true;

    // The coordinator starts the file planning of every Iceberg scan of a query before it assigns their first scan
    // ranges one scan after another, so the scans plan their files at the same time.
    @VariableMgr.VarAttr(name = ENABLE_ICEBERG_PARALLEL_SCAN_PLANNING)
    private boolean enableIcebergParallelScanPlanning = true;

    @VariableMgr.VarAttr(name = IO_TASKS_PER_SCAN_OPERATOR)
    private int ioTasksPerScanOperator = 4;

    @VariableMgr.VarAttr(name = CONNECTOR_IO_TASKS_PER_SCAN_OPERATOR)
    private int connectorIoTasksPerScanOperator = 16;

    @VariableMgr.VarAttr(name = ENABLE_CONNECTOR_ADAPTIVE_IO_TASKS)
    private boolean enableConnectorAdaptiveIoTasks = true;

    @VariableMgr.VarAttr(name = ENABLE_CONNECTOR_SPLIT_IO_TASKS)
    private boolean enableConnectorSplitIoTasks = true;

    @VariableMgr.VarAttr(name = CONNECTOR_IO_TASKS_SLOW_IO_LATENCY_MS, flag = VariableMgr.INVISIBLE)
    private int connectorIoTasksSlowIoLatency = 50;

    @VariableMgr.VarAttr(name = SCAN_USE_QUERY_MEM_RATIO)
    private double scanUseQueryMemRatio = 0.3;

    @VariableMgr.VarAttr(name = CONNECTOR_SCAN_USE_QUERY_MEM_RATIO)
    private double connectorScanUseQueryMemRatio = 0.3;

    @VariableMgr.VarAttr(name = CONNECTOR_SINK_COMPRESSION_CODEC)
    private String connectorSinkCompressionCodec = "uncompressed";

    public String getConnectorSinkCompressionCodec() {
        return connectorSinkCompressionCodec;
    }

    public void setConnectorSinkCompressionCodec(String connectorSinkCompressionCodec) {
        this.connectorSinkCompressionCodec = connectorSinkCompressionCodec;
    }

    @VariableMgr.VarAttr(name = CONNECTOR_SINK_TARGET_MAX_FILE_SIZE)
    private long connectorSinkTargetMaxFileSize = 1024L * 1024 * 1024;

    public long getConnectorSinkTargetMaxFileSize() {
        return connectorSinkTargetMaxFileSize;
    }

    public boolean isEnableIcebergWriteDistributionMode() {
        return enableIcebergWriteDistributionMode;
    }

    public void setEnableIcebergWriteDistributionMode(boolean enableIcebergWriteDistributionMode) {
        this.enableIcebergWriteDistributionMode = enableIcebergWriteDistributionMode;
    }

    public String getConnectorSinkSortScope() {
        return connectorSinkSortScope;
    }

    public void setConnectorSinkSortScope(String connectorSinkSortScope) {
        this.connectorSinkSortScope = connectorSinkSortScope;
    }

    @VariableMgr.VarAttr(name = ENABLE_FILE_METACACHE)
    private boolean enableFileMetaCache = true;

    @VariableMgr.VarAttr(name = ENABLE_FILE_PAGECACHE)
    private boolean enableFilePageCache = true;

    @VariableMgr.VarAttr(name = HUDI_MOR_FORCE_JNI_READER)
    private boolean hudiMORForceJNIReader = false;

    @VariableMgr.VarAttr(name = PAIMON_FORCE_JNI_READER)
    private boolean paimonForceJNIReader = false;

    @VariableMgr.VarAttr(name = PAIMON_GLOBAL_INDEX_MODE)
    private String paimonGlobalIndexMode = PaimonGlobalIndexMode.AUTO.modeName();

    @VariableMgr.VarAttr(name = PAIMON_READER_MODE)
    private String paimonReaderMode = PaimonReaderMode.AUTO.name();

    @VariableMgr.VarAttr(name = AVRO_USE_JNI_READER)
    private boolean avroUseJNIReader = false;

    @VarAttr(name = ENABLE_QUERY_CACHE)
    private boolean enableQueryCache = false;

    @VarAttr(name = QUERY_CACHE_FORCE_POPULATE)
    private boolean queryCacheForcePopulate = false;

    @VarAttr(name = QUERY_CACHE_ENTRY_MAX_BYTES)
    private long queryCacheEntryMaxBytes = 4194304;

    @VarAttr(name = QUERY_CACHE_ENTRY_MAX_ROWS)
    private long queryCacheEntryMaxRows = 409600;

    @VarAttr(name = QUERY_CACHE_HOT_PARTITION_NUM)
    private int queryCacheHotPartitionNum = 3;

    @VarAttr(name = QUERY_CACHE_AGG_CARDINALITY_LIMIT)
    private long queryCacheAggCardinalityLimit = 5000000;

    @VarAttr(name = NESTED_MV_REWRITE_MAX_LEVEL)
    private int nestedMvRewriteMaxLevel = 3;

    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_REWRITE)
    private boolean enableMaterializedViewRewrite = true;

    /**
     * Whether enable materialized-view rewrite for INSERT statement
     */
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_REWRITE_FOR_INSERT)
    private boolean enableMaterializedViewRewriteForInsert = false;

    @VarAttr(name = ENABLE_SYNC_MATERIALIZED_VIEW_REWRITE)
    private boolean enableSyncMaterializedViewRewrite = true;

    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_UNION_REWRITE)
    private boolean enableMaterializedViewUnionRewrite = true;

    /**
     * see {@code MaterializedViewUnionRewriteMode} for more details.
     */
    @VarAttr(name = MATERIALIZED_VIEW_UNION_REWRITE_MODE)
    private int materializedViewUnionRewriteMode = 0;

    /**
     * Whether to enable transparent union rewrite for materialized view which treats materialized view as always-consistent
     * and then union rewrite.
     */
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_TRANSPARENT_UNION_REWRITE)
    private boolean enableMaterializedViewTransparentUnionRewrite = true;

    /**
     * Whether to compensate partition predicates in mv rewrite, see
     * <code>Materialization#isCompensatePartitionPredicate</code> for more details.
     * NOTE: if set it false, it will be rewritten by the mv defined sql with user's query and will not add
     * extra compensated predicates which can rewrite more cases but may lose consistency check.
     */
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_REWRITE_PARTITION_COMPENSATE, flag = VariableMgr.INVISIBLE)
    private boolean enableMaterializedViewRewritePartitionCompensate = true;

    /**
     * Whether to support to rewrite query with materialized view by using aggregate pushdown.
     */
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_AGG_PUSHDOWN_REWRITE_V2, alias = ENABLE_MATERIALIZED_VIEW_AGG_PUSHDOWN_REWRITE,
            show = ENABLE_MATERIALIZED_VIEW_AGG_PUSHDOWN_REWRITE)
    private boolean enableMaterializedViewPushDownRewrite = true;

    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_TIMESERIES_AGG_PUSHDOWN_REWRITE)
    private boolean enableMaterializedViewTimeSeriesPushDownRewrite = true;

    @VarAttr(name = ENABLE_FORCE_RULE_BASED_MV_REWRITE)
    private boolean enableForceRuleBasedMvRewrite = true;

    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_TEXT_MATCH_REWRITE)
    private boolean enableMaterializedViewTextMatchRewrite = true;

    @VarAttr(name = MATERIALIZED_VIEW_SUBQUERY_TEXT_MATCH_MAX_COUNT)
    private int materializedViewSubQueryTextMatchMaxCount = 4;

    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_VIEW_DELTA_REWRITE)
    private boolean enableMaterializedViewViewDeltaRewrite = true;

    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_MULTI_STAGES_REWRITE)
    private boolean enableMaterializedViewMultiStagesRewrite = true;

    @VarAttr(name = MATERIALIZED_VIEW_MAX_RELATION_MAPPING_SIZE)
    private int materializedViewMaxRelationMappingSize = 10;

    @VarAttr(name = MATERIALIZED_VIEW_JOIN_SAME_TABLE_PERMUTATION_LIMIT, flag = VariableMgr.INVISIBLE)
    private int materializedViewJoinSameTablePermutationLimit = 5;

    @VarAttr(name = MATERIALIZED_VIEW_REWRITE_MODE)
    private String materializedViewRewriteMode = MaterializedViewRewriteMode.MODE_DEFAULT;

    //  Whether to enable view delta compensation for single table,
    //  - try to rewrite single table query into candidate view-delta mvs if enabled which will choose
    //      plan by cost.
    //  - otherwise not try to write single table query by using candidate view-delta mvs which only
    //      try to rewrite by single table mvs and is determined by rule rather than by cost.
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_SINGLE_TABLE_VIEW_DELTA_REWRITE, flag = VariableMgr.INVISIBLE)
    private boolean enableMaterializedViewSingleTableViewDeltaRewrite = false;

    // Enable greedy mode in mv rewrite to cut down optimizer time for mv rewrite:
    // - Use plan cache if possible to avoid regenerating plan tree.
    // - Use the max plan tree to rewrite in view-delta mode to avoid too many rewrites.
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_REWRITE_GREEDY_MODE)
    private boolean enableMaterializedViewRewriteGreedyMode = false;

    // whether to use materialized view plan context cache to reduce mv rewrite time cost
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_PLAN_CACHE, flag = VariableMgr.INVISIBLE)
    private boolean enableMaterializedViewPlanCache = true;

    // whether to use materialized view concurrent prepare to reduce mv rewrite time cost
    @VarAttr(name = ENABLE_MATERIALIZED_VIEW_CONCURRENT_PREPARE)
    private boolean enableMaterializedViewConcurrentPrepare = true;

    @VarAttr(name = ENABLE_VIEW_BASED_MV_REWRITE)
    private boolean enableViewBasedMvRewrite = true;

    @VarAttr(name = ENABLE_CBO_VIEW_BASED_MV_REWRITE)
    private boolean enableCBOViewBasedMvRewrite = false;

    // Whether enable mv rewrite in CBO phase, true by default which means will try best to use mv
    // to rewrite in RBO and CBO phase.
    @VarAttr(name = ENABLE_CBO_BASED_MV_REWRITE)
    private boolean enableCBOBasedMVRewrite = true;

    @VarAttr(name = TVR_TARGET_MVID, flag = VariableMgr.INVISIBLE)
    private String tvrTargetMvId = "";

    @VarAttr(name = ENABLE_IVM_REFRESH, flag = VariableMgr.INVISIBLE)
    private boolean enableIVMRefresh = false;

    // Whether an INSERT into a cloud native table sizes its load spill merge tasks by the bytes a tablet spilled. An
    // incremental refresh turns it on by itself, unless the view sets it as a session property.
    @VarAttr(name = ENABLE_ADAPTIVE_LOAD_SPILL_MERGE, flag = VariableMgr.INVISIBLE)
    private boolean enableAdaptiveLoadSpillMerge = false;

    // A merge task is cut at 1/adaptive_load_spill_merge_tasks of the bytes the tablet has spilled so far, no less than
    // adaptive_load_spill_merge_min_bytes and no more than the BE config load_spill_max_merge_bytes.
    @VarAttr(name = ADAPTIVE_LOAD_SPILL_MERGE_MIN_BYTES, flag = VariableMgr.INVISIBLE)
    private long adaptiveLoadSpillMergeMinBytes = 256L * 1024 * 1024;

    @VarAttr(name = ADAPTIVE_LOAD_SPILL_MERGE_TASKS, flag = VariableMgr.INVISIBLE)
    private int adaptiveLoadSpillMergeTasks = 8;

    @VarAttr(name = ENABLE_IVM_MV_SCAN_SORT_KEY_JOIN_KEYS)
    private boolean enableIvmMvScanSortKeyJoinKeys = true;

    @VarAttr(name = ENABLE_SPM_REWRITE)
    private boolean enableSPMRewrite = false;

    @VarAttr(name = SPM_REWRITE_TIMEOUT_MS, flag = VariableMgr.INVISIBLE)
    private int spmRewriteTimeoutMs = 1000;

    /**
     * Materialized view rewrite rule output limit: how many MVs would be chosen in a Rule for an OptExpr ?
     */
    @VarAttr(name = CBO_MATERIALIZED_VIEW_REWRITE_RULE_OUTPUT_LIMIT, flag = VariableMgr.INVISIBLE)
    private int cboMaterializedViewRewriteRuleOutputLimit = 3;

    /**
     * Materialized view rewrite candidate limit: how many MVs would be considered in a Rule for an OptExpr ?
     */
    @VarAttr(name = CBO_MATERIALIZED_VIEW_REWRITE_CANDIDATE_LIMIT, flag = VariableMgr.INVISIBLE)
    private int cboMaterializedViewRewriteCandidateLimit = 12;

    /**
     * Materialized view rewrite related mv limit: how many related MVs would be considered for rewrite to a query?
     */
    @VarAttr(name = CBO_MATERIALIZED_VIEW_REWRITE_RELATED_MVS_LIMIT, flag = VariableMgr.INVISIBLE)
    private int cboMaterializedViewRewriteRelatedMVsLimit = 16;

    @VarAttr(name = QUERY_EXCLUDING_MV_NAMES, flag = VariableMgr.INVISIBLE)
    private String queryExcludingMVNames = "";

    @VarAttr(name = QUERY_INCLUDING_MV_NAMES, flag = VariableMgr.INVISIBLE)
    private String queryIncludingMVNames = "";

    // if enable_big_query_log = true and cpu/io cost of a query exceeds the related threshold,
    // the information will be written to the big query log
    @VarAttr(name = ENABLE_BIG_QUERY_LOG)
    private boolean enableBigQueryLog = true;
    // the value is set for testing,
    // if a query needs to perform 10s for computing tasks at full load on three 16-core machines,
    // we treat it as a big query, so set this value to 480(10 * 16 * 3).
    // Users need to set up according to their own scenario.
    @VarAttr(name = BIG_QUERY_LOG_CPU_SECOND_THRESHOLD)
    private long bigQueryLogCPUSecondThreshold = 480;
    // the value is set for testing, if a query needs to scan more than 10GB of data, we treat it as a big query.
    // Users need to set up according to their own scenario.
    @VarAttr(name = BIG_QUERY_LOG_SCAN_BYTES_THRESHOLD)
    private long bigQueryLogScanBytesThreshold = 1024L * 1024 * 1024 * 10;
    // the value is set for testing, if a query need to scan more than 1 billion rows of data,
    // we treat it as a big query.
    // Users need to set up according to their own scenario.
    @VarAttr(name = BIG_QUERY_LOG_SCAN_ROWS_THRESHOLD)
    private long bigQueryLogScanRowsThreshold = 1000000000L;

    @VarAttr(name = SQL_DIALECT)
    private String sqlDialect = "StarRocks";

    @VarAttr(name = ENABLE_DIALECT_DOWNGRADE)
    private boolean enableDialectDowngrade = true;

    @VarAttr(name = ENABLE_OUTER_JOIN_REORDER)
    private boolean enableOuterJoinReorder = true;

    // This value is different from cboMaxReorderNodeUseExhaustive which only counts innerOrCross join node, while it
    // counts all types of join node including outer/semi/anti join.
    @VarAttr(name = CBO_REORDER_THRESHOLD_USE_EXHAUSTIVE)
    private int cboReorderThresholdUseExhaustive = 6;

    @VarAttr(name = ENABLE_PRUNE_COMPLEX_TYPES)
    private boolean enablePruneComplexTypes = true;

    @VarAttr(name = ENABLE_SUBFIELD_NO_COPY)
    private boolean enableSubfieldNoCopy = true;

    @VarAttr(name = ENABLE_PRUNE_COMPLEX_TYPES_IN_UNNEST)
    private boolean enablePruneComplexTypesInUnnest = true;

    @VarAttr(name = RANGE_PRUNER_PREDICATES_MAX_LEN)
    public int rangePrunerPredicateMaxLen = 100;

    @VarAttr(name = SQL_QUOTE_SHOW_CREATE)
    private boolean quoteShowCreate = true; // Defined but unused now, for compatibility with MySQL

    @VariableMgr.VarAttr(name = GROUP_CONCAT_MAX_LEN)
    private long groupConcatMaxLen = 1024;

    // Maximum number of elements in an array produced by an array function. A query that exceeds it
    // fails instead of returning an oversized array. 0 or negative means unlimited. This is meant to
    // cover every array-producing function, but only array_agg enforces it so far.
    @VariableMgr.VarAttr(name = MAX_ARRAY_LENGTH)
    private long maxArrayLength = 0;

    @VariableMgr.VarAttr(name = FULL_SORT_MAX_BUFFERED_ROWS, flag = VariableMgr.INVISIBLE)
    private long fullSortMaxBufferedRows = 1 * 1024 * 1024 * 1024;

    @VariableMgr.VarAttr(name = FULL_SORT_MAX_BUFFERED_BYTES, flag = VariableMgr.INVISIBLE)
    private long fullSortMaxBufferedBytes = 256L * 1024 * 1024;

    @VariableMgr.VarAttr(name = FULL_SORT_LATE_MATERIALIZATION_V2, alias = FULL_SORT_LATE_MATERIALIZATION,
            show = FULL_SORT_LATE_MATERIALIZATION)
    private boolean fullSortLateMaterialization = true;

    @VariableMgr.VarAttr(name = DISTINCT_COLUMN_BUCKETS)
    private int distinctColumnBuckets = 1024;

    @VariableMgr.VarAttr(name = ENABLE_DISTINCT_COLUMN_BUCKETIZATION)
    private boolean enableDistinctColumnBucketization = false;

    @VariableMgr.VarAttr(name = DATA_SKEW_ROW_PERCENTAGE_THRESHOLD)
    private double dataSkewRowPercentageThreshold = 0.2;

    @VariableMgr.VarAttr(name = ENABLE_FORCE_GROUP_BY_SKEW_ELIMINATE_WHEN_SKEWED)
    private boolean enableForceGroupBySkewEliminateWhenSkewed = false;

    @VariableMgr.VarAttr(name = ENABLE_SPLIT_WINDOW_SKEW_TO_UNION)
    private boolean enableSplitWindowSkewToUnion = false;

    @VariableMgr.VarAttr(name = ENABLE_WINDOW_SKEW_MERGE_SORT, flag = VariableMgr.INVISIBLE)
    private boolean enableWindowSkewMergeSort = false;

    @VariableMgr.VarAttr(name = HDFS_BACKEND_SELECTOR_SCAN_RANGE_SHUFFLE, flag = VariableMgr.INVISIBLE)
    private boolean hdfsBackendSelectorScanRangeShuffle = false;

    @VariableMgr.VarAttr(name = CBO_PUSH_DOWN_DISTINCT_BELOW_WINDOW)
    private boolean cboPushDownDistinctBelowWindow = true;

    @VarAttr(name = ENABLE_PLAN_VALIDATION, flag = VariableMgr.INVISIBLE)
    private boolean enablePlanValidation = true;

    @VarAttr(name = ENABLE_OPTIMIZER_RULE_DEBUG)
    private boolean enableOptimizerRuleDebug = false;

    @VarAttr(name = SCAN_OR_TO_UNION_LIMIT, flag = VariableMgr.INVISIBLE)
    private int scanOrToUnionLimit = 4;

    @VarAttr(name = SCAN_OR_TO_UNION_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private long scanOrToUnionThreshold = 50000000;

    // Gate one-phase aggregation and direct output by the selected tablet's fuzzy row count.
    // On an oversized range tablet, a histogram on the leading key can still establish that
    // the selected range is small (StatisticsCalcUtils.isSmallSingleTabletRange).
    // Set to -1 to disable the gate entirely.
    @VarAttr(name = ONE_TABLET_OPT_MAX_TABLET_ROWS)
    private long oneTabletOptMaxTabletRows = 10000000;

    @VarAttr(name = ENABLE_PUSHDOWN_OR_PREDICATE, flag = VariableMgr.INVISIBLE)
    private boolean enablePushdownOrPredicate = true;

    @VarAttr(name = ENABLE_SHOW_PREDICATE_TREE_IN_PROFILE, flag = VariableMgr.INVISIBLE)
    private boolean enableShowPredicateTreeInProfile = false;

    @VarAttr(name = MAX_PUSHDOWN_OR_PREDICATES, flag = VariableMgr.INVISIBLE)
    private int maxPushdownOrPredicates = 32;

    @VarAttr(name = SELECT_RATIO_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private double selectRatioThreshold = 0.15;

    @VarAttr(name = DISABLE_FUNCTION_FOLD_CONSTANTS, flag = VariableMgr.INVISIBLE)
    private boolean disableFunctionFoldConstants = false;

    @VarAttr(name = ENABLE_SIMPLIFY_CASE_WHEN, flag = VariableMgr.INVISIBLE)
    private boolean enableSimplifyCaseWhen = true;

    @VarAttr(name = ENABLE_COUNT_STAR_OPTIMIZATION, flag = VariableMgr.INVISIBLE)
    private boolean enableCountStarOptimization = true;

    @VarAttr(name = ENABLE_MIN_MAX_OPTIMIZATION)
    private boolean enableMinMaxOptimization = true;

    @VariableMgr.VarAttr(name = WAREHOUSE_NAME, flag = VariableMgr.SESSION_ONLY)
    private String warehouseName = WarehouseManager.DEFAULT_WAREHOUSE_NAME;

    @VarAttr(name = ENABLE_PARTITION_COLUMN_VALUE_ONLY_OPTIMIZATION, flag = VariableMgr.INVISIBLE)
    private boolean enablePartitionColumnValueOnlyOptimization = true;

    // This variable is introduced to solve compatibility issues/
    // see more details: https://github.com/StarRocks/starrocks/pull/29678
    @VarAttr(name = ENABLE_COLLECT_TABLE_LEVEL_SCAN_STATS)
    private boolean enableCollectTableLevelScanStats = true;

    public boolean isEnableCollectTableLevelScanStats() {
        return enableCollectTableLevelScanStats;
    }

    @VarAttr(name = HIVE_TEMP_STAGING_DIR)
    private String hiveTempStagingDir = "/tmp/starrocks";

    @VarAttr(name = ENABLE_EXPR_PRUNE_PARTITION, flag = VariableMgr.INVISIBLE)
    private boolean enableExprPrunePartition = true;

    @VarAttr(name = ALLOW_LAKE_WITHOUT_PARTITION_FILTER, alias = ALLOW_HIVE_WITHOUT_PARTITION_FILTER)
    private boolean allowLakeWithoutPartitionFilter = true;

    // For the maximum number of partitions allowed to be scanned in a single olap table, 0 means no limit.
    @VarAttr(name = SCAN_OLAP_PARTITION_NUM_LIMIT)
    private int scanOlapPartitionNumLimit = 0;

    // For the maximum number of partitions allowed to be scanned in a single lake table, 0 means no limit.
    @VarAttr(name = SCAN_LAKE_PARTITION_NUM_LIMIT, alias = SCAN_HIVE_PARTITION_NUM_LIMIT)
    private int scanLakePartitionNumLimit = 0;

    // The maximum number of plan fragments of a query, checked before its scan ranges are listed and
    // its fragments are deployed. A plan this large (typically a view inlined many times) holds the FE
    // heap with its deploy requests, which carry the descriptor table once per fragment instance.
    // 0 means no limit.
    @VarAttr(name = PLAN_FRAGMENT_NUM_LIMIT)
    private int planFragmentNumLimit = 2000;

    @VarAttr(name = ENABLE_CROSS_JOIN)
    private boolean enableCrossJoin = true;

    @VarAttr(name = ENABLE_NESTED_LOOP_JOIN)
    private boolean enableNestedLoopJoin = true;

    @VariableMgr.VarAttr(name = AUDIT_EXECUTE_STMT)
    private boolean auditExecuteStmt = true;

    @VariableMgr.VarAttr(name = ENABLE_SHORT_CIRCUIT)
    private boolean enableShortCircuit = false;

    @VariableMgr.VarAttr(name = ENABLE_PREPARE_STMT)
    private boolean enablePrepareStmt = true;

    @VarAttr(name = JIT_LEVEL)
    private int jitLevel = 1;

    @VarAttr(name = CONNECTOR_MAX_SPLIT_SIZE)
    private long connectorMaxSplitSize = 64L * 1024L * 1024L;

    @VarAttr(name = CONNECTOR_HUGE_FILE_SIZE)
    private long connectorHugeFileSize = 512L * 1024L * 1024L;

    @VarAttr(name = ENABLE_CONNECTOR_SINK_WRITER_SCALING)
    private boolean enableConnectorSinkWriterScaling = true;

    private int exprChildrenLimit = -1;

    @VarAttr(name = CBO_PREDICATE_SUBFIELD_PATH, flag = VariableMgr.INVISIBLE)
    private boolean cboPredicateSubfieldPath = true;

    @VarAttr(name = CBO_REWRITE_MONOTONIC_MINMAX, flag = VariableMgr.INVISIBLE)
    private boolean cboRewriteMonotonicMinMaxAggregation = true;

    @VarAttr(name = CROSS_JOIN_COST_PENALTY, flag = VariableMgr.INVISIBLE)
    private long crossJoinCostPenalty = 1000000;

    // Deprecated: parallel metadata preparation was removed. Kept as no-ops so existing SET statements and
    // SET_VAR hints still work.
    @VarAttr(name = CBO_PREPARE_METADATA_THREAD_POOL_SIZE, flag = VariableMgr.INVISIBLE)
    private int prepareMetadataPoolSize = 16;

    @VarAttr(name = CBO_ENABLE_PARALLEL_PREPARE_METADATA, flag = VariableMgr.INVISIBLE)
    private boolean enableParallelPrepareMetadata = false;

    // The percentage of rows that need to be contained in MCVs so that MCV propagation through operators is enabled
    // while losing bucket information. Lowering this threshold can lead to worse plans.
    @VarAttr(name = MCV_ROW_PERCENTAGE_PROPAGATION_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private double mcvRowPercentagePropagationThreshold = 0.5;

    // To set ANN tuning parameters for user.
    // Since the session variables does not support map variables,
    // it needs to be passed in the form of a JSON string.
    @VarAttr(name = ANN_PARAMS)
    private String annParams = "";

    @VarAttr(name = PQ_REFINE_FACTOR)
    private double pqRefineFactor = 1;

    @VarAttr(name = K_FACTOR)
    private double kFactor = 1;

    // When on, a quantized vector index (IVFPQ, or HNSW with a non-flat quantizer) refines its ANN
    // result by recomputing the exact distance on the full-precision vectors. Off = trust the (lossy)
    // index distance. No effect on a non-quantized index, whose distance is already exact.
    @VarAttr(name = ENABLE_VECTOR_INDEX_REFINE)
    private boolean enableVectorIndexRefine = false;

    public boolean isEnableVectorIndexRefine() {
        return enableVectorIndexRefine;
    }

    public void setEnableVectorIndexRefine(boolean enableVectorIndexRefine) {
        this.enableVectorIndexRefine = enableVectorIndexRefine;
    }

    public void setAnnParams(String annParams) {
        this.annParams = annParams;
    }

    public double getKFactor() {
        return kFactor;
    }

    public void setKFactor(double kFactor) {
        this.kFactor = kFactor;
    }

    public double getPqRefineFactor() {
        return pqRefineFactor;
    }

    public Map<String, String> getAnnParams() {
        if (Strings.isNullOrEmpty(annParams)) {
            return Maps.newHashMap();
        }
        Type type = new com.google.gson.reflect.TypeToken<Map<String, String>>() {
        }.getType();
        return GsonUtils.GSON.fromJson(annParams, type);
    }

    public String getHiveTempStagingDir() {
        return hiveTempStagingDir;
    }

    public boolean enableWriteHiveExternalTable() {
        return enableWriteHiveExternalTable;
    }

    public SessionVariable setHiveTempStagingDir(String hiveTempStagingDir) {
        this.hiveTempStagingDir = hiveTempStagingDir;
        return this;
    }

    @VarAttr(name = ENABLE_PRUNE_ICEBERG_MANIFEST)
    private boolean enablePruneIcebergManifest = true;

    @VarAttr(name = ENABLE_READ_ICEBERG_PUFFIN_NDV)
    private boolean enableReadIcebergPuffinNdv = true;

    // Deprecated: the statistics of an Iceberg scan no longer depend on it. Kept, and ignored, so that `SET` of it
    // still succeeds.
    @VarAttr(name = ENABLE_ICEBERG_COLUMN_STATISTICS, flag = VariableMgr.INVISIBLE)
    private boolean enableIcebergColumnStatistics = false;

    // Deprecated: an Iceberg scan always counts its rows from table-level metadata first. Kept, and ignored, so that
    // `SET` of it still succeeds.
    @VarAttr(name = ENABLE_ICEBERG_METADATA_COUNT, flag = VariableMgr.INVISIBLE)
    private boolean enableIcebergMetadataCount = true;

    @VarAttr(name = ENABLE_READ_ICEBERG_EQUALITY_DELETE_WITH_PARTITION_EVOLUTION)
    private boolean enableReadIcebergEqDeleteWithPartitionEvolution = true;

    // Let a runtime filter on an identity partition column skip the equality delete files of the partitions it rejects.
    @VarAttr(name = ENABLE_ICEBERG_EQ_DELETE_RUNTIME_FILTER_PRUNING)
    private boolean enableIcebergEqDeleteRuntimeFilterPruning = true;

    // Prune Iceberg files on the column preimage of predicates on functions of it (year(), date_trunc(), left(), ...).
    @VarAttr(name = ENABLE_ICEBERG_FUNCTION_PREDICATE_PRUNING)
    private boolean enableIcebergFunctionPredicatePruning = true;

    // Prune Delta Lake files and row groups on the column preimage of predicates on functions of it (year(), ...).
    @VarAttr(name = ENABLE_DELTA_LAKE_FUNCTION_PREDICATE_PRUNING)
    private boolean enableDeltaLakeFunctionPredicatePruning = true;

    // Prune Hive and Hudi partitions and row groups on the column preimage of predicates on functions of it
    // (year(), ...), and prune their partitions by any expression over partition columns.
    @VarAttr(name = ENABLE_HIVE_FUNCTION_PREDICATE_PRUNING)
    private boolean enableHiveFunctionPredicatePruning = true;

    // Prune Fluss partitions on the column preimage of predicates on functions of it (year(), ...) and by any
    // expression over partition columns.
    @VarAttr(name = ENABLE_FLUSS_FUNCTION_PREDICATE_PRUNING)
    private boolean enableFlussFunctionPredicatePruning = true;

    // Prune Paimon files on the column preimage of predicates on functions of it (year(), ...), and Paimon splits
    // by any expression over partition columns.
    @VarAttr(name = ENABLE_PAIMON_FUNCTION_PREDICATE_PRUNING)
    private boolean enablePaimonFunctionPredicatePruning = true;

    // Prune the partitions of a native LIST partitioned table by any expression over partition columns.
    @VarAttr(name = ENABLE_LIST_PARTITION_EXPRESSION_PRUNING)
    private boolean enableListPartitionExpressionPruning = true;

    // Salt buckets that spread one partition of an Iceberg UPDATE / MERGE INTO over more sink drivers. All rows of one
    // data file, or of one segment of it, get the same salt. 0 lets the planner decide it from the partitions the
    // statement may touch (IcebergRowDeltaSalt). 1 means no salt, and the table then shuffles by partition only.
    @VarAttr(name = ICEBERG_ROW_DELTA_SALT_BUCKETS, flag = VariableMgr.INVISIBLE)
    private int icebergRowDeltaSaltBuckets = 0;

    // The rows of a data file of an Iceberg V2 table that get the same salt, so a larger file is spread over several
    // drivers, each of which writes a position delete file for it. 0: as many as the planner decides along with the salt
    // buckets, or the whole file if iceberg_row_delta_salt_buckets is set.
    @VarAttr(name = ICEBERG_ROW_DELTA_SEGMENT_ROWS, flag = VariableMgr.INVISIBLE)
    private long icebergRowDeltaSegmentRows = 0;

    // Spreads the rows an Iceberg MERGE INTO inserts into one partition over all workers, as a plain INSERT does.
    // Off: they go to as many drivers as there are nodes at most, which keeps that many new files per partition. It only
    // applies to a statement that uses salt buckets.
    @VarAttr(name = ENABLE_ICEBERG_MERGE_INSERT_SPREAD, flag = VariableMgr.INVISIBLE)
    private boolean enableIcebergMergeInsertSpread = false;

    @VarAttr(name = ENABLE_DELTA_LAKE_COLUMN_STATISTICS)
    private boolean enableDeltaLakeColumnStatistics = false;

    @VarAttr(name = DISABLE_TABLE_STATS_FROM_METADATA_FOR_SINGLE_TABLE)
    private boolean disableTableStatsFromMetadataForSingleTable = true;

    @VarAttr(name = ENABLE_QUERY_TRIGGER_ANALYZE)
    private boolean enableQueryTriggerAnalyze = true;

    @VarAttr(name = ENABLE_PAIMON_COLUMN_STATISTICS)
    private boolean enablePaimonColumnStatistics = false;

    @VarAttr(name = PLAN_MODE)
    private String planMode = PlanMode.LOCAL.modeName();

    @VarAttr(name = SKEW_JOIN_RAND_RANGE, flag = VariableMgr.INVISIBLE)
    private int skewJoinRandRange = 1000;
    @VarAttr(name = ENABLE_STATS_TO_OPTIMIZE_SKEW_JOIN)
    private boolean enableStatsToOptimizeSkewJoin = false;

    // mcv means most common value in histogram statistics
    @VarAttr(name = SKEW_JOIN_OPTIMIZE_USE_MCV_COUNT, flag = VariableMgr.INVISIBLE)
    private int skewJoinOptimizeUseMCVCount = 5;

    @VarAttr(name = SKEW_JOIN_DATA_SKEW_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private double skewJoinDataSkewThreshold = 0.2;

    // Maximum number of overlapping MCV rows on the other side of the join. When exceeding the overlap,
    // the skew join optimization is skipped as this can lead to a row explosion.
    // With the default value of `skewJoinRandRange` = 1000, an overlap of 1M leads to 1Bn rows.
    @VarAttr(name = SKEW_JOIN_MAX_OTHER_SIDE_OVERLAP_ROW_COUNT, flag = VariableMgr.INVISIBLE)
    private long skewJoinMaxOtherSideOverlapRowCount = 1_000_000;

    // A single MCV value must exceed this total-domain ratio to be considered as a skew value candidate.
    @VarAttr(name = SKEW_JOIN_MCV_SINGLE_THRESHOLD, flag = VariableMgr.INVISIBLE)
    private double skewJoinMcvSingleThreshold = 0.1;

    // Minimal input rows (estimated) to enable MCV-based skew join elimination rewrite.
    @VarAttr(name = SKEW_JOIN_MCV_MIN_INPUT_ROWS, flag = VariableMgr.INVISIBLE)
    private long skewJoinMcvMinInputRows = 10000000;

    // When enabled, skew detection proceeds even when table row count is marked as potentially inaccurate (isTableRowCountMayInaccurate).
    // This allows rules consuming skew info (joins, aggregations, window functions) to fire based on
    // histogram/MCV data regardless of row count reliability.
    @VarAttr(name = ENABLE_SKEW_DETECT_WITH_INACCURATE_STATS, flag = VariableMgr.INVISIBLE)
    private boolean enableSkewDetectWithInaccurateStats = false;

    @VarAttr(name = LARGE_DECIMAL_UNDERLYING_TYPE)
    private String largeDecimalUnderlyingType = SessionVariableConstants.PANIC;

    @VarAttr(name = CBO_DERIVE_RANGE_JOIN_PREDICATE)
    private boolean cboDeriveRangeJoinPredicate = false;

    @VarAttr(name = ENABLE_FINE_GRAINED_RANGE_PREDICATE)
    private boolean enableFineGrainedRangePredicate = false;

    @VarAttr(name = CBO_DERIVE_JOIN_IS_NULL_PREDICATE)
    private boolean cboDeriveJoinIsNullPredicate = true;

    @VarAttr(name = CBO_DECIMAL_CAST_STRING_STRICT, flag = VariableMgr.INVISIBLE)
    private boolean cboDecimalCastStringStrict = true;

    @VarAttr(name = CBO_EQ_BASE_TYPE)
    private String cboEqBaseType = SessionVariableConstants.DECIMAL;

    @VariableMgr.VarAttr(name = ENABLE_RESULT_SINK_ACCUMULATE)
    private boolean enableResultSinkAccumulate = true;

    @VarAttr(name = CHOOSE_EXECUTE_INSTANCES_MODE)
    private String chooseExecuteInstancesMode = LOCALITY.name();

    @VarAttr(name = ENABLE_PREDICATE_MOVE_AROUND)
    private boolean enablePredicateMoveAround = true;

    @VarAttr(name = CONNECTOR_REMOTE_FILE_ASYNC_QUEUE_SIZE, flag = VariableMgr.INVISIBLE)
    private int connectorRemoteFileAsyncQueueSize = 1000;

    @VarAttr(name = CONNECTOR_REMOTE_FILE_ASYNC_TASK_SIZE, flag = VariableMgr.INVISIBLE)
    private int connectorRemoteFileAsyncTaskSize = 4;

    @VarAttr(name = ENABLE_CONNECTOR_INCREMENTAL_SCAN_RANGES)
    private boolean enableConnectorIncrementalScanRanges = true;

    @VarAttr(name = ENABLE_CONNECTOR_DEPLOY_SCAN_RANGES_BACKGROUND)
    private boolean enableConnectorDeployScanRangesBackground = true;

    @VarAttr(name = CONNECTOR_INCREMENTAL_SCAN_RANGE_SIZE)
    private int connectorIncrementalScanRangeSize = 500;

    @VarAttr(name = ENABLE_CONNECTOR_ASYNC_LIST_PARTITIONS)
    private boolean enableConnectorAsyncListPartitions = false;

    @VarAttr(name = ENABLE_PUSH_DOWN_PRE_AGG_WITH_RANK)
    private boolean enablePushDownPreAggWithRank = true;

    @VarAttr(name = INSERT_LOCAL_SHUFFLE_FOR_WINDOW_PRE_AGG)
    private boolean insertLocalShuffleForWindowPreAgg = true;

    public SessionVariableConstants.ChooseInstancesMode getChooseExecuteInstancesMode() {
        return Enums.getIfPresent(SessionVariableConstants.ChooseInstancesMode.class,
                        StringUtils.upperCase(chooseExecuteInstancesMode))
                .or(SessionVariableConstants.ChooseInstancesMode.LOCALITY);
    }

    public void setChooseExecuteInstancesMode(String mode) {
        SessionVariableConstants.ChooseInstancesMode result =
                Enums.getIfPresent(SessionVariableConstants.ChooseInstancesMode.class, StringUtils.upperCase(mode))
                        .orNull();
        if (result == null) {
            String legalValues = Joiner.on(" | ").join(SessionVariableConstants.ChooseInstancesMode.values());
            throw new IllegalArgumentException("Legal values of choose_execute_instances_mode are " + legalValues);
        }
        this.chooseExecuteInstancesMode = StringUtils.upperCase(mode);
    }

    public boolean isCboDecimalCastStringStrict() {
        return cboDecimalCastStringStrict;
    }

    public boolean isDecimalOverflowToDouble() {
        return decimalOverflowToDouble;
    }

    public void setDecimalOverflowToDouble(boolean decimalOverflowToDouble) {
        this.decimalOverflowToDouble = decimalOverflowToDouble;
    }

    @VarAttr(name = ENABLE_ARRAY_DISTINCT_AFTER_AGG_OPT)
    private boolean enableArrayDistinctAfterAggOpt = true;

    public String getCboEqBaseType() {
        return cboEqBaseType;
    }

    public boolean isEnablePruneIcebergManifest() {
        return enablePruneIcebergManifest;
    }

    public void setEnablePruneIcebergManifest(boolean enablePruneIcebergManifest) {
        this.enablePruneIcebergManifest = enablePruneIcebergManifest;
    }

    public boolean enableReadIcebergPuffinNdv() {
        return enableReadIcebergPuffinNdv;
    }

    public void setEnableReadIcebergPuffinNdv(boolean enableReadIcebergPuffinNdv) {
        this.enableReadIcebergPuffinNdv = enableReadIcebergPuffinNdv;
    }

    public boolean enableDeltaLakeColumnStatistics() {
        return enableDeltaLakeColumnStatistics;
    }

    public boolean disableTableStatsFromMetadataForSingleTable() {
        return disableTableStatsFromMetadataForSingleTable;
    }

    public void setDisableTableStatsFromMetadataForSingleTable(boolean value) {
        this.disableTableStatsFromMetadataForSingleTable = value;
    }

    public boolean enableReadIcebergEqDeleteWithPartitionEvolution() {
        return enableReadIcebergEqDeleteWithPartitionEvolution;
    }

    public void setEnableReadIcebergEqDeleteWithPartitionEvolution(boolean enableReadIcebergEqDeleteWithPartitionEvolution) {
        this.enableReadIcebergEqDeleteWithPartitionEvolution = enableReadIcebergEqDeleteWithPartitionEvolution;
    }

    public boolean isEnableIcebergEqDeleteRuntimeFilterPruning() {
        return enableIcebergEqDeleteRuntimeFilterPruning;
    }

    public void setEnableIcebergEqDeleteRuntimeFilterPruning(boolean enableIcebergEqDeleteRuntimeFilterPruning) {
        this.enableIcebergEqDeleteRuntimeFilterPruning = enableIcebergEqDeleteRuntimeFilterPruning;
    }

    public boolean isEnableIcebergFunctionPredicatePruning() {
        return enableIcebergFunctionPredicatePruning;
    }

    public void setEnableIcebergFunctionPredicatePruning(boolean enableIcebergFunctionPredicatePruning) {
        this.enableIcebergFunctionPredicatePruning = enableIcebergFunctionPredicatePruning;
    }

    public boolean isEnableDeltaLakeFunctionPredicatePruning() {
        return enableDeltaLakeFunctionPredicatePruning;
    }

    public void setEnableDeltaLakeFunctionPredicatePruning(boolean enableDeltaLakeFunctionPredicatePruning) {
        this.enableDeltaLakeFunctionPredicatePruning = enableDeltaLakeFunctionPredicatePruning;
    }

    public boolean isEnableHiveFunctionPredicatePruning() {
        return enableHiveFunctionPredicatePruning;
    }

    public void setEnableHiveFunctionPredicatePruning(boolean enableHiveFunctionPredicatePruning) {
        this.enableHiveFunctionPredicatePruning = enableHiveFunctionPredicatePruning;
    }

    public boolean isEnableListPartitionExpressionPruning() {
        return enableListPartitionExpressionPruning;
    }

    public void setEnableListPartitionExpressionPruning(boolean enableListPartitionExpressionPruning) {
        this.enableListPartitionExpressionPruning = enableListPartitionExpressionPruning;
    }

    public boolean isEnableFlussFunctionPredicatePruning() {
        return enableFlussFunctionPredicatePruning;
    }

    public void setEnableFlussFunctionPredicatePruning(boolean enableFlussFunctionPredicatePruning) {
        this.enableFlussFunctionPredicatePruning = enableFlussFunctionPredicatePruning;
    }

    public boolean isEnablePaimonFunctionPredicatePruning() {
        return enablePaimonFunctionPredicatePruning;
    }

    public void setEnablePaimonFunctionPredicatePruning(boolean enablePaimonFunctionPredicatePruning) {
        this.enablePaimonFunctionPredicatePruning = enablePaimonFunctionPredicatePruning;
    }

    public int getIcebergRowDeltaSaltBuckets() {
        return icebergRowDeltaSaltBuckets < 0 ? 1 : icebergRowDeltaSaltBuckets;
    }

    public void setIcebergRowDeltaSaltBuckets(int icebergRowDeltaSaltBuckets) {
        this.icebergRowDeltaSaltBuckets = icebergRowDeltaSaltBuckets;
    }

    public long getIcebergRowDeltaSegmentRows() {
        return icebergRowDeltaSegmentRows;
    }

    public void setIcebergRowDeltaSegmentRows(long icebergRowDeltaSegmentRows) {
        this.icebergRowDeltaSegmentRows = icebergRowDeltaSegmentRows;
    }

    public boolean isEnableIcebergMergeInsertSpread() {
        return enableIcebergMergeInsertSpread;
    }

    public void setEnableIcebergMergeInsertSpread(boolean enableIcebergMergeInsertSpread) {
        this.enableIcebergMergeInsertSpread = enableIcebergMergeInsertSpread;
    }

    public boolean enablePaimonColumnStatistics() {
        return enablePaimonColumnStatistics;
    }

    public void setEnableDeltaLakeColumnStatistics(boolean enableDeltaLakeColumnStatistics) {
        this.enableDeltaLakeColumnStatistics = enableDeltaLakeColumnStatistics;
    }

    public boolean isEnableQueryTriggerAnalyze() {
        return enableQueryTriggerAnalyze;
    }

    public String getPlanMode() {
        return planMode;
    }

    public void setPlanMode(String planMode) {
        PlanMode.fromName(planMode);
        this.planMode = planMode;
    }

    public boolean isCboPredicateSubfieldPath() {
        return cboPredicateSubfieldPath;
    }

    // Deprecated and invisible, no effect: kept so that SET of it still succeeds.
    @Deprecated
    @VarAttr(name = ENABLE_ICEBERG_IDENTITY_COLUMN_OPTIMIZE, flag = VariableMgr.INVISIBLE)
    private boolean enableIcebergIdentityColumnOptimize = true;

    @VarAttr(name = ENABLE_ICEBERG_COMPACTION_WITH_ROW_LINEAGE, flag = VariableMgr.INVISIBLE)
    private boolean enableIcebergCompactionWithRowLineage = true;

    @VarAttr(name = ENABLE_PLAN_SERIALIZE_CONCURRENTLY)
    private boolean enablePlanSerializeConcurrently = true;

    @VarAttr(name = ORC_USE_COLUMN_NAMES)
    private boolean orcUseColumnNames = false;

    @VarAttr(name = FOLLOWER_QUERY_FORWARD_MODE, flag = VariableMgr.INVISIBLE | VariableMgr.DISABLE_FORWARD_TO_LEADER)
    private String followerForwardMode = "";

    @VarAttr(name = ENABLE_STRICT_ORDER_BY)
    private boolean enableStrictOrderBy = true;

    // enable wait dependent event in plan fragment
    // the operators will wait for the dependent event to be completed before executing
    // all of the probe side operators will wait for the build side operators to complete.
    // Scenarios where AGG is present in the probe side will reduce peak memory usage,
    // but in some cases will result in increased latency for individual queries.
    //
    @VarAttr(name = ENABLE_WAIT_DEPENDENT_EVENT)
    private boolean enableWaitDependentEvent = false;

    @VarAttr(name = ENABLE_PHASED_SCHEDULER)
    private boolean enablePhasedScheduler = false;

    @VarAttr(name = ENABLE_SINGLE_NODE_SCHEDULE)
    private boolean enableSingleNodeSchedule = false;

    @VarAttr(name = ENABLE_PIPELINE_EVENT_SCHEDULER)
    private boolean enablePipelineEventScheduler = true;

    @VarAttr(name = PHASED_SCHEDULER_MAX_CONCURRENCY)
    private int phasedSchedulerMaxConcurrency = 2;

    @VarAttr(name = ENABLE_PARQUET_READER_BLOOM_FILTER)
    private boolean enableParquetReaderBloomFilter = true;

    @VarAttr(name = ENABLE_PARQUET_READER_PAGE_INDEX)
    private boolean enableParquetReaderPageIndex = true;

    public int getPhasedSchedulerMaxConcurrency() {
        return phasedSchedulerMaxConcurrency;
    }

    public void setPhasedSchedulerMaxConcurrency(int phasedSchedulerMaxConcurrency) {
        this.phasedSchedulerMaxConcurrency = phasedSchedulerMaxConcurrency;
    }

    public boolean enableWaitDependentEvent() {
        return enableWaitDependentEvent;
    }

    public void setEnableWaitDependentEvent(boolean enableWaitDependentEvent) {
        this.enableWaitDependentEvent = enableWaitDependentEvent;
    }

    public boolean enablePhasedScheduler() {
        return enablePhasedScheduler;
    }

    public void setEnablePhasedScheduler(boolean enablePhasedScheduler) {
        this.enablePhasedScheduler = enablePhasedScheduler;
    }

    public boolean enableSingleNodeSchedule() {
        return enableSingleNodeSchedule;
    }

    public void setEnableSingleNodeSchedule(boolean enableSingleNodeSchedule) {
        this.enableSingleNodeSchedule = enableSingleNodeSchedule;
    }

    public void setFollowerQueryForwardMode(String mode) {
        this.followerForwardMode = mode;
    }

    public Optional<Boolean> isFollowerForwardToLeaderOpt() {
        if (Strings.isNullOrEmpty(this.followerForwardMode) ||
                followerForwardMode.equalsIgnoreCase(FollowerQueryForwardMode.DEFAULT.toString())) {
            return Optional.empty();
        }
        return Optional.of(followerForwardMode.equalsIgnoreCase(FollowerQueryForwardMode.LEADER.toString()));
    }

    public void setEnablePaimonColumnStatistics(boolean enablePaimonColumnStatistics) {
        this.enablePaimonColumnStatistics = enablePaimonColumnStatistics;
    }

    @VarAttr(name = ENABLE_PIPELINE_LEVEL_SHUFFLE, flag = VariableMgr.INVISIBLE)
    private boolean enablePipelineLevelShuffle = true;

    // Hash function version for exchange shuffle
    // 0: fnv_hash (reserved for backward compatibility)
    // 1: xxh3_hash (default, faster)
    @VarAttr(name = EXCHANGE_HASH_FUNCTION_VERSION, flag = VariableMgr.INVISIBLE)
    private int exchangeHashFunctionVersion = 1;

    @VarAttr(name = ENABLE_CONSTANT_EXECUTE_IN_FE)
    private boolean enableConstantExecuteInFE = true;

    @VarAttr(name = LIKE_PREDICATE_CONSOLIDATE_MIN)
    private int likePredicateConsolidateMin = 2;

    @VarAttr(name = CUSTOM_QUERY_ID, flag = VariableMgr.SESSION_ONLY)
    private String customQueryId = "";

    @VarAttr(name = CUSTOM_SESSION_NAME, flag = VariableMgr.SESSION_ONLY)
    private String customSessionName = "";

    @VarAttr(name = ENABLE_REWRITE_UNNEST_BITMAP_TO_ARRAY)
    private boolean enableRewriteUnnestBitmapToArray = true;

    @VarAttr(name = ENABLE_REWRITE_OR_TO_UNION_ALL_JOIN)
    private boolean enabledRewriteOrToUnionAllJoin = false;

    @VarAttr(name = MAX_OR_TO_UNION_ALL_JOIN_PREDICATES)
    private int maxOrToUnionAllPredicates = 3;

    public int getExprChildrenLimit() {
        return exprChildrenLimit;
    }

    public void setExprChildrenLimit(int exprChildrenLimit) {
        this.exprChildrenLimit = exprChildrenLimit;
    }

    public long getMaxArrayLength() {
        return maxArrayLength;
    }

    public long getGroupConcatMaxLen() {
        return groupConcatMaxLen;
    }

    public void setGroupConcatMaxLen(long groupConcatMaxLen) {
        this.groupConcatMaxLen = groupConcatMaxLen;
    }

    public void setMaxArrayLength(long maxArrayLength) {
        this.maxArrayLength = maxArrayLength;
    }

    public void setFullSortMaxBufferedRows(long v) {
        fullSortMaxBufferedRows = v;
    }

    public void setFullSortMaxBufferedBytes(long v) {
        fullSortMaxBufferedBytes = v;
    }

    public long getFullSortMaxBufferedRows() {
        return fullSortMaxBufferedRows;
    }

    public long getFullSortMaxBufferedBytes() {
        return fullSortMaxBufferedBytes;
    }

    public void setFullSortLateMaterialization(boolean v) {
        fullSortLateMaterialization = v;
    }

    public boolean isFullSortLateMaterialization() {
        return fullSortLateMaterialization;
    }

    public void setDistinctColumnBuckets(int buckets) {
        distinctColumnBuckets = buckets;
    }

    public boolean enableLargeInPredicate() {
        return enableLargeInPredicate;
    }

    public void setEnableLargeInPredicate(boolean enableLargeInPredicate) {
        this.enableLargeInPredicate = enableLargeInPredicate;
    }

    public int getLargeInPredicateThreshold() {
        return largeInPredicateThreshold;
    }

    public void setLargeInPredicateThreshold(int largeInPredicateThreshold) {
        this.largeInPredicateThreshold = largeInPredicateThreshold;
    }

    public int getDistinctColumnBuckets() {
        return distinctColumnBuckets;
    }

    public void setEnableDistinctColumnBucketization(boolean flag) {
        enableDistinctColumnBucketization = flag;
    }

    public boolean isEnableDistinctColumnBucketization() {
        return enableDistinctColumnBucketization;
    }

    public void setDataSkewRowPercentageThreshold(double threshold) {
        dataSkewRowPercentageThreshold = threshold;
    }

    public double getDataSkewRowPercentageThreshold() {
        return dataSkewRowPercentageThreshold;
    }

    public void setEnableForceGroupBySkewEliminateWhenSkewed(boolean enableForceGroupBySkewEliminateWhenSkewed) {
        this.enableForceGroupBySkewEliminateWhenSkewed = enableForceGroupBySkewEliminateWhenSkewed;
    }

    public boolean isEnableForceGroupBySkewEliminateWhenSkewed() {
        return enableForceGroupBySkewEliminateWhenSkewed;
    }

    public boolean isEnableSplitWindowSkewToUnion() {
        return enableSplitWindowSkewToUnion;
    }

    public void setEnableSplitWindowSkewToUnion(boolean enableSplitWindowSkewToUnion) {
        this.enableSplitWindowSkewToUnion = enableSplitWindowSkewToUnion;
    }

    public boolean isEnableWindowSkewMergeSort() {
        return enableWindowSkewMergeSort;
    }

    public void setEnableWindowSkewMergeSort(boolean enableWindowSkewMergeSort) {
        this.enableWindowSkewMergeSort = enableWindowSkewMergeSort;
    }

    public boolean getHudiMORForceJNIReader() {
        return hudiMORForceJNIReader;
    }

    public PaimonGlobalIndexMode getPaimonGlobalIndexMode() {
        return PaimonGlobalIndexMode.fromName(paimonGlobalIndexMode);
    }

    public void setPaimonGlobalIndexMode(String mode) {
        paimonGlobalIndexMode = PaimonGlobalIndexMode.fromName(mode).modeName();
    }

    public boolean getPaimonForceJNIReader() {
        return paimonForceJNIReader;
    }

    public PaimonReaderMode getPaimonReaderMode() {
        // The SET path is validated by PaimonReaderModeConverter, but the raw string can also be
        // written through non-validated paths (e.g. the reflective setter), so parse defensively
        // instead of throwing IllegalArgumentException at plan time.
        try {
            return PaimonReaderMode.valueOf(paimonReaderMode.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return PaimonReaderMode.AUTO;
        }
    }

    public void setPaimonReaderMode(String paimonReaderMode) {
        this.paimonReaderMode = paimonReaderMode.toUpperCase(Locale.ROOT);
    }

    public boolean getAvroUseJNIReader() {
        return avroUseJNIReader;
    }

    public void setCboCTEMaxLimit(int cboCTEMaxLimit) {
        this.cboCTEMaxLimit = cboCTEMaxLimit;
    }

    public int getCboCTEMaxLimit() {
        return cboCTEMaxLimit;
    }

    public int getCboCTEForceReuseNodeCount() {
        return cboCTEForceReuseNodeCount;
    }

    public void setCboCTEForceReuseNodeCount(int cboCTEForceReuseNodeCount) {
        this.cboCTEForceReuseNodeCount = cboCTEForceReuseNodeCount;
    }

    public boolean isCboCTEForceReuseLimitWithoutOrderBy() {
        return cboCTEForceReuseLimitWithoutOrderBy;
    }

    public void setCboCTEForceReuseLimitWithoutOrderBy(boolean cboCTEForceReuseLimitWithoutOrderBy) {
        this.cboCTEForceReuseLimitWithoutOrderBy = cboCTEForceReuseLimitWithoutOrderBy;
    }

    public double getCboPruneShuffleColumnRate() {
        return cboPruneShuffleColumnRate;
    }

    public void setCboPruneShuffleColumnRate(double cboPruneShuffleColumnRate) {
        this.cboPruneShuffleColumnRate = cboPruneShuffleColumnRate;
    }

    public boolean isEnableShowAllVariables() {
        return enableShowAllVariables;
    }

    public void setEnableShowAllVariables(boolean enableShowAllVariables) {
        this.enableShowAllVariables = enableShowAllVariables;
    }

    @VarAttr(name = ENABLE_STRICT_TYPE, flag = VariableMgr.INVISIBLE)
    private boolean enableStrictType = false;

    public boolean isEnableScanDataCache() {
        return enableScanDataCache;
    }

    public void setEnableScanDataCache(boolean enableScanDataCache) {
        this.enableScanDataCache = enableScanDataCache;
    }

    public boolean isEnablePopulateDataCache() {
        return this.enablePopulateDataCache;
    }

    public void setEnablePopulateDataCache(boolean enablePopulateDataCache) {
        this.enablePopulateDataCache = enablePopulateDataCache;
    }

    public DataCachePopulateMode getDataCachePopulateMode() {
        return DataCachePopulateMode.fromName(this.dataCachePopulateMode);
    }

    public void setDataCachePopulateMode(String mode) {
        this.dataCachePopulateMode = mode;
    }

    public void setEnableDataCacheAsyncPopulateMode(boolean enableDataCacheAsyncPopulateMode) {
        this.enableDataCacheAsyncPopulateMode = enableDataCacheAsyncPopulateMode;
    }

    public void setEnableDataCacheIOAdaptor(boolean enableDataCacheIOAdaptor) {
        this.enableDataCacheIOAdaptor = enableDataCacheIOAdaptor;
    }

    public void setDataCacheEvictProbability(int datacacheEvictProbability) {
        this.datacacheEvictProbability = datacacheEvictProbability;
    }

    public void setDataCachePriority(int dataCachePriority) {
        this.datacachePriority = dataCachePriority;
    }

    public void setDatacacheTTLSeconds(long datacacheTTLSeconds) {
        this.datacacheTTLSeconds = datacacheTTLSeconds;
    }

    public void setEnableCacheSelect(boolean enableCacheSelect) {
        this.enableCacheSelect = enableCacheSelect;
    }

    public boolean isEnableCacheSelect() {
        return enableCacheSelect;
    }

    public void setConnectorIoTasksPerScanOperator(int connectorIoTasksPerScanOperator) {
        this.connectorIoTasksPerScanOperator = connectorIoTasksPerScanOperator;
    }

    public boolean isCboUseDBLock() {
        return cboUseDBLock;
    }

    @TestOnly
    public void setCboUseDBLock(boolean cboUseDBLock) {
        this.cboUseDBLock = cboUseDBLock;
    }

    public boolean isEnableQueryTabletAffinity() {
        return enableQueryTabletAffinity;
    }

    public boolean isEnableGatherFragmentLocalityOptimization() {
        return enableGatherFragmentLocalityOptimization;
    }

    public boolean isEnableGatherFragmentChildAffinity() {
        return enableGatherFragmentChildAffinity;
    }

    public boolean isSkipLocalDiskCache() {
        return skipLocalDiskCache;
    }

    public boolean isSkipPageCache() {
        return skipPageCache;
    }

    public boolean isSkipBlackList() {
        return skipBlackList;
    }

    public void setBlacklistBackupRouting(String blacklistBackupRouting) {
        BlacklistBackupRoutingPolicy result =
                Enums.getIfPresent(BlacklistBackupRoutingPolicy.class,
                        StringUtils.upperCase(blacklistBackupRouting)).orNull();
        if (result == null) {
            String legalValues = Joiner.on(" | ").join(BlacklistBackupRoutingPolicy.values());
            throw new IllegalArgumentException("Legal values of " + BLACKLIST_BACKUP_ROUTING + " are " + legalValues);
        }
        this.blacklistBackupRouting = StringUtils.upperCase(blacklistBackupRouting);
    }

    public BlacklistBackupRoutingPolicy getBlacklistBackupRoutingPolicy() {
        return Enums.getIfPresent(BlacklistBackupRoutingPolicy.class,
                        StringUtils.upperCase(blacklistBackupRouting))
                .or(BlacklistBackupRoutingPolicy.getDefault());
    }

    public void setDefaultViewSqlSecurity(String defaultViewSqlSecurity) {
        DefaultViewSqlSecurity result =
                Enums.getIfPresent(DefaultViewSqlSecurity.class,
                        StringUtils.upperCase(defaultViewSqlSecurity)).orNull();
        if (result == null) {
            String legalValues = Joiner.on(" | ").join(DefaultViewSqlSecurity.values());
            throw new IllegalArgumentException("Legal values of " + DEFAULT_VIEW_SQL_SECURITY + " are " + legalValues);
        }
        this.defaultViewSqlSecurity = StringUtils.upperCase(defaultViewSqlSecurity);
    }

    public DefaultViewSqlSecurity getDefaultViewSqlSecurity() {
        return Enums.getIfPresent(DefaultViewSqlSecurity.class,
                        StringUtils.upperCase(defaultViewSqlSecurity))
                .or(DefaultViewSqlSecurity.getDefault());
    }

    public int getStatisticCollectParallelism() {
        return statisticCollectParallelism;
    }

    public void setStatisticCollectParallelism(int parallelism) {
        this.statisticCollectParallelism = parallelism;
    }

    public long getExternalStatsScanBytesCap() {
        return externalStatsScanBytesCap;
    }

    public void setExternalStatsScanBytesCap(long externalStatsScanBytesCap) {
        this.externalStatsScanBytesCap = externalStatsScanBytesCap;
    }

    public long getExternalStatsScanFilesCap() {
        return externalStatsScanFilesCap;
    }

    public void setExternalStatsScanFilesCap(long externalStatsScanFilesCap) {
        this.externalStatsScanFilesCap = externalStatsScanFilesCap;
    }

    public long getExternalStatsScanRowsCap() {
        return externalStatsScanRowsCap;
    }

    public void setExternalStatsScanRowsCap(long externalStatsScanRowsCap) {
        this.externalStatsScanRowsCap = externalStatsScanRowsCap;
    }

    public boolean isExternalStatsScanWeighted() {
        return externalStatsScanWeighted;
    }

    public void setExternalStatsScanWeighted(boolean externalStatsScanWeighted) {
        this.externalStatsScanWeighted = externalStatsScanWeighted;
    }

    public int getStatisticMetaCollectParallelism() {
        return statisticMetaCollectParallelism;
    }

    public void setStatisticMetaCollectParallelism(int statisticMetaCollectParallelism) {
        this.statisticMetaCollectParallelism = statisticMetaCollectParallelism;
    }

    public boolean isEnableAnalyzePhasePruneColumns() {
        return enableAnalyzePhasePruneColumns;
    }

    public void setEnableAnalyzePhasePruneColumns(boolean enableAnalyzePhasePruneColumns) {
        this.enableAnalyzePhasePruneColumns = enableAnalyzePhasePruneColumns;
    }

    public int getUseComputeNodes() {
        return useComputeNodes;
    }

    public void setUseComputeNodes(int useComputeNodes) {
        this.useComputeNodes = useComputeNodes;
    }

    public boolean isPreferComputeNode() {
        return preferComputeNode;
    }

    public void setPreferComputeNode(boolean preferComputeNode) {
        this.preferComputeNode = preferComputeNode;
    }

    public void setComputationFragmentSchedulingPolicy(String computationFragmentSchedulingPolicy) {
        SessionVariableConstants.ComputationFragmentSchedulingPolicy result =
                Enums.getIfPresent(SessionVariableConstants.ComputationFragmentSchedulingPolicy.class,
                        StringUtils.upperCase(computationFragmentSchedulingPolicy)).orNull();
        if (result == null) {
            String legalValues = Joiner.on(" | ").join(SessionVariableConstants.ComputationFragmentSchedulingPolicy.values());
            throw new IllegalArgumentException("Legal values of computation_fragment_scheduling_policy are " + legalValues);
        }
        this.computationFragmentSchedulingPolicy = StringUtils.upperCase(computationFragmentSchedulingPolicy);
    }

    public SessionVariableConstants.ComputationFragmentSchedulingPolicy getComputationFragmentSchedulingPolicy() {
        return Enums.getIfPresent(SessionVariableConstants.ComputationFragmentSchedulingPolicy.class,
                        StringUtils.upperCase(computationFragmentSchedulingPolicy))
                .or(SessionVariableConstants.ComputationFragmentSchedulingPolicy.COMPUTE_NODES_ONLY);
    }

    public boolean enableHiveColumnStats() {
        return enableHiveColumnStats;
    }

    public void setEnableHiveColumnStats(boolean enableHiveColumnStats) {
        this.enableHiveColumnStats = enableHiveColumnStats;
    }

    public boolean isEnableHiveMetadataCacheWithInsert() {
        return enableHiveMetadataCacheWithInsert;
    }

    public void setEnableHiveMetadataCacheWithInsert(boolean enableHiveMetadataCacheWithInsert) {
        this.enableHiveMetadataCacheWithInsert = enableHiveMetadataCacheWithInsert;
    }

    public int getHivePartitionStatsSampleSize() {
        return hivePartitionStatsSampleSize;
    }

    public void setForceScheduleLocal(boolean forceScheduleLocal) {
        this.forceScheduleLocal = forceScheduleLocal;
    }

    public boolean getEnableAdaptiveSinkDop() {
        return enableAdaptiveSinkDop;
    }

    public void setEnableAdaptiveSinkDop(boolean e) {
        this.enableAdaptiveSinkDop = e;
    }

    public long getMaxExecMemByte() {
        return maxExecMemByte;
    }

    public long getLoadMemLimit() {
        return loadMemLimit;
    }

    public String getLakeMultiNodeTabletWriteMode() {
        return lakeMultiNodeTabletWriteMode;
    }

    // Named for the field so VariableMgr's SETTER_MAP picks it up: a bad mode must fail the SET
    // rather than be stored and quietly read as something else later.
    public void setLakeMultiNodeTabletWriteMode(String mode) {
        this.lakeMultiNodeTabletWriteMode = parseMultiNodeTabletWriteMode(mode).name().toLowerCase();
    }

    public MultiNodeTabletWriteMode getMultiNodeTabletWriteMode() {
        return parseMultiNodeTabletWriteMode(lakeMultiNodeTabletWriteMode);
    }

    // Public so a load that planned its sink from a persisted snapshot of this variable resolves the
    // mode exactly as a SET does, rejection included.
    public static MultiNodeTabletWriteMode parseMultiNodeTabletWriteMode(String mode) {
        if (mode != null) {
            for (MultiNodeTabletWriteMode candidate : MultiNodeTabletWriteMode.values()) {
                if (candidate.name().equalsIgnoreCase(mode.trim())) {
                    return candidate;
                }
            }
        }
        throw new SemanticException("Invalid " + LAKE_MULTI_NODE_TABLET_WRITE_MODE + ": '" + mode
                + "'. Valid values are off, auto, force.");
    }

    public int getLakeMultiNodeWriteMaxNodes() {
        return lakeMultiNodeWriteMaxNodes;
    }

    public void setLakeMultiNodeWriteMaxNodes(int lakeMultiNodeWriteMaxNodes) {
        this.lakeMultiNodeWriteMaxNodes = lakeMultiNodeWriteMaxNodes;
    }

    public long getLakeMultiNodeWriteBytesPerNode() {
        return lakeMultiNodeWriteBytesPerNode;
    }

    public void setLakeMultiNodeWriteBytesPerNode(long lakeMultiNodeWriteBytesPerNode) {
        this.lakeMultiNodeWriteBytesPerNode = lakeMultiNodeWriteBytesPerNode;
    }

    public long getQueryMemLimit() {
        return queryMemLimit;
    }

    public void copyQueryQueuePolicyFrom(SessionVariable caller) {
        enableQueryQueue = caller.enableQueryQueue;
        // Inherit queue classification without applying the unrelated execution-mode presets.
        execMode = caller.execMode;
    }

    public void copyQueryResourcePolicyFrom(SessionVariable caller) {
        queryMemLimit = caller.queryMemLimit;
        maxExecMemByte = caller.maxExecMemByte;
        resourceGroup = caller.resourceGroup;
        resourceGroupId = caller.resourceGroupId;
    }

    public void copyDataCachePolicyFrom(SessionVariable caller) {
        enableScanDataCache = caller.enableScanDataCache;
        enablePopulateDataCache = caller.enablePopulateDataCache;
        dataCachePopulateMode = caller.dataCachePopulateMode;
        enableDataCacheAsyncPopulateMode = caller.enableDataCacheAsyncPopulateMode;
        enableDataCacheIOAdaptor = caller.enableDataCacheIOAdaptor;
        datacacheEvictProbability = caller.datacacheEvictProbability;
        datacachePriority = caller.datacachePriority;
        datacacheTTLSeconds = caller.datacacheTTLSeconds;
        enableDataCacheSharing = caller.enableDataCacheSharing;
        datacacheSharingWorkPeriod = caller.datacacheSharingWorkPeriod;
        hdfsBackendSelectorCacheReplicaNum = caller.hdfsBackendSelectorCacheReplicaNum;
    }

    public int getQueryTimeoutS() {
        return queryTimeoutS;
    }

    public void setQueryDeliveryTimeoutS(int queryDeliveryTimeoutS) {
        this.queryDeliveryTimeoutS = queryDeliveryTimeoutS;
    }

    public int getMetadataCollectQueryTimeoutS() {
        return metadataCollectQueryTimeoutS;
    }

    public void setMetadataCollectQueryTimeoutS(int metadataCollectQueryTimeoutS) {
        this.metadataCollectQueryTimeoutS = metadataCollectQueryTimeoutS;
    }

    public boolean isEnableMetadataProfile() {
        return enableMetadataProfile;
    }

    public void setEnableMetadataProfile(boolean enableMetadataProfile) {
        this.enableMetadataProfile = enableMetadataProfile;
    }

    public int getQueryDeliveryTimeoutS() {
        return queryDeliveryTimeoutS;
    }

    public boolean isEnableProfile() {
        return enableProfile;
    }

    public void setEnableProfile(boolean enableProfile) {
        this.enableProfile = enableProfile;
    }

    public boolean isEnableExplainInProfile() {
        return enableExplainInProfile;
    }

    public void setEnableExplainInProfile(boolean enableExplainInProfile) {
        this.enableExplainInProfile = enableExplainInProfile;
    }

    public boolean getColorExplainOutput() {
        return colorExplainOutput;
    }

    public boolean isEnableExtendedExplain() {
        return enableExtendedExplain;
    }

    public void setEnableExtendedExplain(boolean enableExtendedExplain) {
        this.enableExtendedExplain = enableExtendedExplain;
    }

    public boolean isEnableLoadProfile() {
        return enableLoadProfile;
    }

    public void setEnableLoadProfile(boolean enableLoadProfile) {
        this.enableLoadProfile = enableLoadProfile;
    }

    public boolean isEnableBigQueryProfile() {
        return TimeValue.parseTimeValue(bigQueryProfileThreshold).getMillis() > 0;
    }

    public long getBigQueryProfileMilliSecondThreshold() {
        return TimeValue.parseTimeValue(bigQueryProfileThreshold).getMillis();
    }

    public int getWaitTimeoutS() {
        return waitTimeout;
    }

    public long getSqlMode() {
        return sqlMode;
    }

    public void setSqlMode(long sqlMode) {
        this.sqlMode = sqlMode;
    }

    public String getCboDisabledRules() {
        return cboDisabledRules;
    }

    public void setCboDisabledRules(String rulesStr) {
        this.cboDisabledRules = rulesStr;
    }

    public long getSqlSelectLimit() {
        return sqlSelectLimit;
    }

    public void setSqlSelectLimit(long limit) {
        this.sqlSelectLimit = limit;
    }

    public String getTimeZone() {
        return timeZone;
    }

    public void setTimeZone(String timeZone) {
        this.timeZone = timeZone;
    }

    public boolean isInnodbReadOnly() {
        return innodbReadOnly;
    }

    public void setInnodbReadOnly(boolean innodbReadOnly) {
        this.innodbReadOnly = innodbReadOnly;
    }

    public void setMaxExecMemByte(long maxExecMemByte) {
        this.maxExecMemByte = maxExecMemByte;
    }

    public void setLoadMemLimit(long loadMemLimit) {
        this.loadMemLimit = loadMemLimit;
    }

    public void setUsePageCache(boolean usePageCache) {
        this.usePageCache = usePageCache;
    }

    public void setQueryTimeoutS(int queryTimeoutS) {
        this.queryTimeoutS = queryTimeoutS;
    }

    public String getResourceGroup() {
        return resourceGroup;
    }

    public void setResourceGroup(String resourceGroup) {
        this.resourceGroup = resourceGroup;
    }

    public boolean isDisableColocateJoin() {
        return disableColocateJoin;
    }

    public boolean isDisableColocateSet() {
        return disableColocateSet;
    }

    public void setDisableColocateSet(boolean value) {
        disableColocateSet = value;
    }

    public int getParallelExecInstanceNum() {
        return parallelExecInstanceNum;
    }

    public int getMaxParallelScanInstanceNum() {
        return maxParallelScanInstanceNum;
    }

    public String getWarehouseName() {
        return warehouseName;
    }

    // NOTE: It's not recommended to set warehouse name in session variable, use ConnectContext#setCurrentWarehouse to change.
    public void setWarehouseName(String warehouseName) {
        this.warehouseName = warehouseName;
    }

    public String getHdfsBackendSelectorHashAlgorithm() {
        return hdfsBackendSelectorHashAlgorithm;
    }

    public void setHdfsBackendSelectorHashAlgorithm(String hdfsBackendSelectorHashAlgorithm) {
        this.hdfsBackendSelectorHashAlgorithm = hdfsBackendSelectorHashAlgorithm;
    }

    public boolean getHdfsBackendSelectorForceRebalance() {
        return hdfsBackendSelectorForceRebalance;
    }

    public void setHdfsBackendSelectorForceRebalance(boolean hdfsBackendSelectorForceRebalance) {
        this.hdfsBackendSelectorForceRebalance = hdfsBackendSelectorForceRebalance;
    }

    public int getConsistentHashVirtualNodeNum() {
        return consistentHashVirtualNodeNum;
    }

    public void setConsistentHashVirtualNodeNum(int consistentHashVirtualNodeNum) {
        this.consistentHashVirtualNodeNum = consistentHashVirtualNodeNum;
    }

    public int getHdfsBackendSelectorCacheReplicaNum() {
        return Math.max(1, hdfsBackendSelectorCacheReplicaNum);
    }

    public void setHdfsBackendSelectorCacheReplicaNum(int hdfsBackendSelectorCacheReplicaNum) {
        this.hdfsBackendSelectorCacheReplicaNum = hdfsBackendSelectorCacheReplicaNum;
    }

    public void setBigQueryProfileThreshold(String bigQueryProfileThreshold) {
        this.bigQueryProfileThreshold = bigQueryProfileThreshold;
    }

    public long getProfileLogLatencyThresholdMs() {
        return profileLogLatencyThresholdMs;
    }

    public void setProfileLogLatencyThresholdMs(long profileLogLatencyThresholdMs) {
        this.profileLogLatencyThresholdMs = profileLogLatencyThresholdMs;
    }

    // when pipeline engine is enabled
    // in case of pipeline_dop > 0: return pipeline_dop * parallelExecInstanceNum;
    // in case of pipeline_dop <= 0 and avgNumCores < 2: return 1;
    // in case of pipeline_dop <= 0 and avgNumCores >=2; return avgNumCores;
    public int getDegreeOfParallelism(long warehouseId) {
        if (enablePipelineEngine) {
            if (pipelineDop > 0) {
                return pipelineDop;
            }
            if (maxPipelineDop <= 0) {
                return BackendResourceStat.getInstance().getDefaultDOP(warehouseId);
            }
            return Math.min(maxPipelineDop, BackendResourceStat.getInstance().getDefaultDOP(warehouseId));
        } else {
            return parallelExecInstanceNum;
        }
    }

    public int getSinkDegreeOfParallelism(long warehouseId) {
        if (enablePipelineEngine) {
            if (pipelineDop > 0) {
                return pipelineDop;
            }
            if (maxPipelineDop <= 0) {
                return BackendResourceStat.getInstance().getSinkDefaultDOP(warehouseId);
            }
            return Math.min(maxPipelineDop, BackendResourceStat.getInstance().getSinkDefaultDOP(warehouseId));
        } else {
            return parallelExecInstanceNum;
        }
    }

    public void setParallelExecInstanceNum(int parallelExecInstanceNum) {
        this.parallelExecInstanceNum = parallelExecInstanceNum;
    }

    public void setMaxParallelScanInstanceNum(int maxParallelScanInstanceNum) {
        this.maxParallelScanInstanceNum = maxParallelScanInstanceNum;
    }

    public int getExchangeInstanceParallel() {
        return exchangeInstanceParallel;
    }

    public void setChunkSize(int chunkSize) {
        this.chunkSize = chunkSize;
    }

    public int getChunkSize() {
        return chunkSize;
    }

    public boolean getEnableInsertStrict() {
        return enableInsertStrict;
    }

    public void setEnableInsertStrict(boolean enableInsertStrict) {
        this.enableInsertStrict = enableInsertStrict;
    }

    public boolean isDynamicOverwrite() {
        return dynamicOverwrite;
    }

    public void setDynamicOverwrite(boolean dynamicOverwrite) {
        this.dynamicOverwrite = dynamicOverwrite;
    }

    public double getInsertMaxFilterRatio() {
        return insertMaxFilterRatio;
    }

    public void setInsertMaxFilterRatio(double insertMaxFilterRatio) {
        if (insertMaxFilterRatio < 0 || insertMaxFilterRatio > 1) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_VALUE, SessionVariable.INSERT_MAX_FILTER_RATIO,
                    insertMaxFilterRatio, "between 0.0 and 1.0");
        }
        this.insertMaxFilterRatio = insertMaxFilterRatio;
    }

    public int getInsertTimeoutS() {
        return insertTimeoutS;
    }

    public void setInsertTimeoutS(int insertTimeoutS) {
        this.insertTimeoutS = insertTimeoutS;
    }

    public boolean isEnableCacheUdaf() {
        return enableCacheUdaf;
    }

    public void setEnableCacheUdaf(boolean enableCacheUdaf) {
        this.enableCacheUdaf = enableCacheUdaf;
    }

    public boolean isEnableSpill() {
        return enableSpill;
    }

    public void setEnableSpill(boolean enableSpill) {
        this.enableSpill = enableSpill;
    }

    public void setSpillMode(String spillMode) {
        this.spillMode = spillMode;
    }

    public String getSpillMode() {
        return spillMode;
    }

    public void setEnableRboTablePrune(boolean enableRboTablePrune) {
        this.enableRboTablePrune = enableRboTablePrune;
    }

    public void setEnableCboTablePrune(boolean enableCboTablePrune) {
        this.enableCboTablePrune = enableCboTablePrune;
    }

    public boolean isEnableRboTablePrune() {
        return enableRboTablePrune;
    }

    public boolean isEnableCboTablePrune() {
        return enableCboTablePrune;
    }

    public void setEnableTablePruneOnUpdate(boolean on) {
        this.enableTablePruneOnUpdate = on;
    }

    public boolean isEnableTablePruneOnUpdate() {
        return enableTablePruneOnUpdate;
    }

    public boolean isEnableEliminateAgg() {
        return enableEliminateAgg;
    }

    public void setEnableEliminateAgg(boolean enableEliminateAgg) {
        this.enableEliminateAgg = enableEliminateAgg;
    }

    public boolean isEnableUKFKOpt() {
        return enableUKFKOpt;
    }

    public void setEnableUKFKOpt(boolean enableUKFKOpt) {
        this.enableUKFKOpt = enableUKFKOpt;
    }

    public boolean isEnableUKFKJoinReorder() {
        return enableUKFKJoinReorder;
    }

    public void setEnableUKFKJoinReorder(boolean enableUKFKJoinReorder) {
        this.enableUKFKJoinReorder = enableUKFKJoinReorder;
    }

    public int getMaxUKFKJoinReorderScaleRatio() {
        return maxUKFKJoinReorderScaleRatio;
    }

    public void setMaxUKFKJoinReorderScaleRatio(int maxUKFKJoinReorderScaleRatio) {
        this.maxUKFKJoinReorderScaleRatio = maxUKFKJoinReorderScaleRatio;
    }

    public int getMaxUKFKJoinReorderFKRows() {
        return maxUKFKJoinReorderFKRows;
    }

    public void setMaxUKFKJoinReorderFKRows(int maxUKFKJoinReorderFKRows) {
        this.maxUKFKJoinReorderFKRows = maxUKFKJoinReorderFKRows;
    }

    public int getSpillMemTableSize() {
        return this.spillMemTableSize;
    }

    public int getSpillMemTableNum() {
        return this.spillMemTableNum;
    }

    public double getSpillMemLimitThreshold() {
        return this.spillMemLimitThreshold;
    }

    public void setSpillMemLimitThreshold(double spillMemLimitThreshold) {
        this.spillMemLimitThreshold = spillMemLimitThreshold;
    }

    public double getConnectorSinkSpillMemLimitThreshold() {
        return this.connectorSinkSpillMemLimitThreshold;
    }

    public long getSpillOperatorMinBytes() {
        return this.spillOperatorMinBytes;
    }

    public int getSpillEncodeLevel() {
        return this.spillEncodeLevel;
    }

    public void setSpillPartitionWiseAgg(boolean value) {
        this.spillPartitionWiseAgg = value;
    }

    public boolean getSpillPartitionWiseAgg() {
        return this.spillPartitionWiseAgg;
    }

    public void setSpillPartitionWiseAggPartitionNum(int value) {
        this.spillPartitionWiseAggPartitionNum = value;
    }

    public int getSpillPartitionWiseAggPartitionNum() {
        return this.spillPartitionWiseAggPartitionNum;
    }

    public void setSpillPartitionWiseAggSkewElimination(boolean value) {
        this.spillPartitionWiseAggSkewElimination = value;
    }

    public boolean getSpillPartitionWiseAggSkewElimination() {
        return this.spillPartitionWiseAggSkewElimination;
    }

    public boolean getForwardToLeader() {
        return forwardToLeader;
    }

    public void setMaxScanKeyNum(int maxScanKeyNum) {
        this.maxScanKeyNum = maxScanKeyNum;
    }

    public void setMaxPushdownConditionsPerColumn(int maxPushdownConditionsPerColumn) {
        this.maxPushdownConditionsPerColumn = maxPushdownConditionsPerColumn;
    }

    public boolean isHashJoinPushDownRightTable() {
        return this.hashJoinPushDownRightTable;
    }

    public String getStreamingPreaggregationMode() {
        return streamingPreaggregationMode;
    }

    public boolean isDisableJoinReorder() {
        return disableJoinReorder;
    }

    public void disableJoinReorder() {
        this.disableJoinReorder = true;
    }

    public void enableJoinReorder() {
        this.disableJoinReorder = false;
    }

    public boolean isEnablePredicateReorder() {
        return enablePredicateReorder;
    }

    public void disablePredicateReorder() {
        this.enablePredicateReorder = false;
    }

    public void enablePredicateReorder() {
        this.enablePredicateReorder = true;
    }

    public boolean isEnableFilterUnusedColumnsInScanStage() {
        return enableFilterUnusedColumnsInScanStage;
    }

    public boolean isEnablePruneColumnAfterIndexFilter() {
        return enablePruneColumnAfterIndexFilter;
    }

    public boolean isEnableGinFilter() {
        return enableGinFilter;
    }

    public boolean isJoinLateMaterialization() {
        return joinLateMaterialization;
    }

    public boolean enablePartitionHashJoin() {
        return enablePartitionHashJoin;
    }

    public boolean enableGroupByCompressedKey() {
        return enableGroupByCompressedKey;
    }

    public void disableTrimOnlyFilteredColumnsInScanStage() {
        this.enableFilterUnusedColumnsInScanStage = false;
    }

    public void enableTrimOnlyFilteredColumnsInScanStage() {
        this.enableFilterUnusedColumnsInScanStage = true;
    }

    public boolean isCboEnableDPJoinReorder() {
        return cboEnableDPJoinReorder;
    }

    public void disableDPJoinReorder() {
        this.cboEnableDPJoinReorder = false;
    }

    public void enableDPJoinReorder() {
        this.cboEnableDPJoinReorder = true;
    }

    public long getCboMaxReorderNodeUseDP() {
        return cboMaxReorderNodeUseDP;
    }

    public boolean isCboJoinReorderWithUnknownStats() {
        return cboJoinReorderWithUnknownStats;
    }

    public void setCboJoinReorderWithUnknownStats(boolean cboJoinReorderWithUnknownStats) {
        this.cboJoinReorderWithUnknownStats = cboJoinReorderWithUnknownStats;
    }

    public boolean isCboEnableGreedyJoinReorder() {
        return cboEnableGreedyJoinReorder;
    }

    public long getCboMaxReorderNodeUseGreedy() {
        return cboMaxReorderNodeUseGreedy;
    }

    public void disableGreedyJoinReorder() {
        this.cboEnableGreedyJoinReorder = false;
    }

    public void enableGreedyJoinReorder() {
        this.cboEnableGreedyJoinReorder = true;
    }

    public int getCboMaxReorderNode() {
        return cboMaxReorderNode;
    }

    public int getCboDebugAliveBackendNumber() {
        return cboDebugAliveBackendNumber;
    }

    public void setCboDebugAliveBackendNumber(int cboDebugAliveBackendNumber) {
        this.cboDebugAliveBackendNumber = cboDebugAliveBackendNumber;
    }

    public boolean isEnableCboWarehouseExecNodes() {
        return enableCboWarehouseExecNodes;
    }

    public void setEnableCboWarehouseExecNodes(boolean enableCboWarehouseExecNodes) {
        this.enableCboWarehouseExecNodes = enableCboWarehouseExecNodes;
    }

    public long getTransactionVisibleWaitTimeout() {
        return transactionVisibleWaitTimeout;
    }

    public void setTransactionVisibleWaitTimeout(long transactionVisibleWaitTimeout) {
        this.transactionVisibleWaitTimeout = transactionVisibleWaitTimeout;
    }

    public boolean getForceScheduleLocal() {
        return forceScheduleLocal;
    }

    public int getCboMaxReorderNodeUseExhaustive() {
        return cboMaxReorderNodeUseExhaustive;
    }

    public int getNewPlannerAggStage() {
        return newPlannerAggStage;
    }

    public void setNewPlanerAggStage(int stage) {
        this.newPlannerAggStage = stage;
    }

    public boolean isEnableCostBasedMultiStageAgg() {
        return newPlannerAggStage == SessionVariableConstants.AggregationStage.AUTO.ordinal() && enableCostBasedMultiStageAgg;
    }

    public void setMaxTransformReorderJoins(int maxReorderNodeUseExhaustive) {
        this.cboMaxReorderNodeUseExhaustive = maxReorderNodeUseExhaustive;
    }

    public int getMaxTransformReorderJoins() {
        return this.cboMaxReorderNodeUseExhaustive;
    }

    public double getBroadcastMemExceededPenaltyFactor() {
        return broadcastMemExceededPenaltyFactor;
    }

    public void setBroadcastMemExceededPenaltyFactor(double multiplier) {
        // SET_VAR hints reach this setter without going through SetStmtAnalyzer.
        this.broadcastMemExceededPenaltyFactor = checkBroadcastMemExceededPenaltyFactor(multiplier);
    }

    public static double checkBroadcastMemExceededPenaltyFactor(double multiplier) {
        if (!Double.isFinite(multiplier) || multiplier < 1.0 || multiplier > MAX_BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_VALUE,
                    BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR, multiplier,
                    "a finite number in [1.0, " + MAX_BROADCAST_MEM_EXCEEDED_PENALTY_FACTOR + "]");
        }
        return multiplier;
    }

    public long getBroadcastRowCountLimit() {
        return broadcastRowCountLimit;
    }

    public void setBroadcastRowCountLimit(long broadcastRowCountLimit) {
        this.broadcastRowCountLimit = broadcastRowCountLimit;
    }

    public long getBroadcastMemThreshold() {
        return broadcastMemThreshold;
    }

    public void setBroadcastMemThreshold(long broadcastMemThreshold) {
        // SET_VAR hints reach this setter without going through SetStmtAnalyzer.
        if (broadcastMemThreshold < 0) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_VALUE,
                    BROADCAST_MEM_THRESHOLD, broadcastMemThreshold, "a non-negative integer");
        }
        this.broadcastMemThreshold = broadcastMemThreshold;
    }

    public double getBroadcastRightTableScaleFactor() {
        return broadcastRightTableScaleFactor;
    }

    public long getOptimizerExecuteTimeout() {
        if (FeConstants.runningUnitTest) {
            return 30_000;
        }
        return optimizerExecuteTimeout;
    }

    public void setOptimizerExecuteTimeout(long optimizerExecuteTimeout) {
        this.optimizerExecuteTimeout = optimizerExecuteTimeout;
    }

    public QueryDebugOptions getQueryDebugOptions() {
        if (Strings.isNullOrEmpty(queryDebugOptions)) {
            return QueryDebugOptions.getInstance();
        }

        return QueryDebugOptions.read(queryDebugOptions);
    }

    public void setQueryDebugOptions(String queryDebugOptions) throws SemanticException {
        if (!Strings.isNullOrEmpty(queryDebugOptions)) {
            try {
                QueryDebugOptions.read(queryDebugOptions);
            } catch (Exception e) {
                throw new SemanticException("Invalid planner options: %s", queryDebugOptions);
            }
        }
        this.queryDebugOptions = queryDebugOptions;
    }

    public long getOptimizerMaterializedViewTimeLimitMillis() {
        return optimizerMaterializedViewTimeLimitMillis;
    }

    public void setOptimizerMaterializedViewTimeLimitMillis(long millis) {
        this.optimizerMaterializedViewTimeLimitMillis = millis;
    }

    public boolean getEnableGroupbyUseOutputAlias() {
        return enableGroupbyUseOutputAlias;
    }

    public void setEnableGroupbyUseOutputAlias(boolean enableGroupbyUseOutputAlias) {
        this.enableGroupbyUseOutputAlias = enableGroupbyUseOutputAlias;
    }

    public boolean getEnableQueryDump() {
        return enableQueryDump;
    }

    public void setEnableQueryDump(boolean enable) {
        this.enableQueryDump = enable;
    }

    public boolean getEnableGlobalRuntimeFilter() {
        return enableGlobalRuntimeFilter;
    }

    public void setEnableGlobalRuntimeFilter(boolean value) {
        enableGlobalRuntimeFilter = value;
    }

    public boolean getEnableTopNRuntimeFilter() {
        return enableTopNRuntimeFilter;
    }

    public void setEnableTopNRuntimeFilter(boolean enableTopNRuntimeFilter) {
        this.enableTopNRuntimeFilter = enableTopNRuntimeFilter;
    }

    public int getAggInFilterLimit() {
        return aggInFilterLimit;
    }

    public void setGlobalRuntimeFilterBuildMaxSize(long globalRuntimeFilterBuildMaxSize) {
        this.globalRuntimeFilterBuildMaxSize = globalRuntimeFilterBuildMaxSize;
    }

    public long getGlobalRuntimeFilterBuildMaxSize() {
        return globalRuntimeFilterBuildMaxSize;
    }

    public void setGlobalRuntimeFilterBuildMinSize(long value) {
        this.globalRuntimeFilterBuildMinSize = value;
    }

    public long getGlobalRuntimeFilterBuildMinSize() {
        return globalRuntimeFilterBuildMinSize;
    }

    public long getGlobalRuntimeFilterProbeMinSize() {
        return globalRuntimeFilterProbeMinSize;
    }

    public void setGlobalRuntimeFilterProbeMinSize(long globalRuntimeFilterProbeMinSize) {
        this.globalRuntimeFilterProbeMinSize = globalRuntimeFilterProbeMinSize;
    }

    public float getGlobalRuntimeFilterProbeMinSelectivity() {
        return globalRuntimeFilterProbeMinSelectivity;
    }

    public void setEnablePipelineLevelMultiPartitionedRf(boolean on) {
        enablePipelineLevelMultiPartitionedRf = on;
        if (on) {
            enableRuntimeAdaptiveDop = false;
        }
    }

    public boolean isEnablePipelineLevelMultiPartitionedRf() {
        return enablePipelineLevelMultiPartitionedRf && enablePipelineEngine;
    }

    public boolean isMVPlanner() {
        return false;
    }

    public void setMVPlanner(boolean enable) {
        // Deprecated no-op kept for dump/session replay compatibility.
    }

    public boolean isEnableIncrementalRefreshMV() {
        return false;
    }

    public void setEnableIncrementalRefreshMv(boolean enable) {
        // Deprecated no-op kept for dump/session replay compatibility.
    }

    public long getLogRejectedRecordNum() {
        return logRejectedRecordNum;
    }

    public void setLogRejectedRecordNum(long logRejectedRecordNum) {
        this.logRejectedRecordNum = logRejectedRecordNum;
    }

    public String getRangeScanExecutionMode() {
        return rangeScanExecutionMode;
    }

    public void setRangeScanExecutionMode(String mode) {
        if (!"colocate".equalsIgnoreCase(mode) && !"parallel".equalsIgnoreCase(mode)
                && !"grouped".equalsIgnoreCase(mode)) {
            throw new IllegalArgumentException("Legal values of range_scan_execution_mode are colocate|parallel|grouped");
        }
        rangeScanExecutionMode = mode.toLowerCase(Locale.ROOT);
    }

    public boolean isGroupedRangeScan() {
        return "grouped".equals(rangeScanExecutionMode);
    }

    public boolean isRangeScanExecutionOverride() {
        return isParallelRangeScan() || isGroupedRangeScan();
    }

    public boolean isParallelRangeScan() {
        return "parallel".equals(rangeScanExecutionMode);
    }

    public boolean isEnablePipelineEngine() {
        return enablePipelineEngine;
    }

    public boolean isEnablePipelineAdaptiveDop() {
        return enablePipelineEngine && pipelineDop <= 0;
    }

    public void setEnableRuntimeAdaptiveDop(boolean on) {
        enableRuntimeAdaptiveDop = on;
        if (on) {
            enablePipelineLevelMultiPartitionedRf = false;
        }
    }

    public boolean isEnableRuntimeAdaptiveDop() {
        // Runtime adaptive DOP is not used together with spill: a spill-process pipeline is its own adaptive
        // group, instantiated and prepared before the spilling operators it serves, and the BE crashes when the
        // two disagree on the lifetime of the shared aggregator (#84323).
        return enablePipelineEngine && enableRuntimeAdaptiveDop && !enableSpill;
    }

    public long getAdaptiveDopMaxBlockRowsPerDriverSeq() {
        return adaptiveDopMaxBlockRowsPerDriverSeq;
    }

    public long getAdaptiveDopMaxOutputAmplificationFactor() {
        return adaptiveDopMaxOutputAmplificationFactor;
    }

    public void setEnablePipelineEngine(boolean enablePipelineEngine) {
        this.enablePipelineEngine = enablePipelineEngine;
    }

    public void setEnableLocalShuffleAgg(boolean enableLocalShuffleAgg) {
        this.enableLocalShuffleAgg = enableLocalShuffleAgg;
    }

    public boolean isEnableLocalShuffleAgg() {
        return enableLocalShuffleAgg;
    }

    public boolean isEnableTabletInternalParallel() {
        return enableTabletInternalParallel || (RunMode.isSharedDataMode() && enableLakeTabletInternalParallel);
    }

    public double getLakeTabletInternalParallelSkewSplitRatio() {
        return lakeTabletInternalParallelSkewSplitRatio;
    }

    public boolean isEnableLakePreparedSplitOnDupTableScan() {
        return enableLakePreparedSplitOnDupTableScan;
    }

    public void setEnableLakePreparedSplitOnDupTableScan(boolean enableLakePreparedSplitOnDupTableScan) {
        this.enableLakePreparedSplitOnDupTableScan = enableLakePreparedSplitOnDupTableScan;
    }

    public void setLakeTabletInternalParallelSkewSplitRatio(double ratio) {
        // The BE multiplies the per-driver ideal share by this ratio to decide has_skewed_big_tablet;
        // a non-positive value would flag every sufficiently large tablet as skewed (over-splitting),
        // while NaN/Infinity would silently disable the skew override. Require a positive finite number.
        if (!Double.isFinite(ratio) || ratio <= 0) {
            ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_VALUE,
                    LAKE_TABLET_INTERNAL_PARALLEL_SKEW_SPLIT_RATIO, ratio, "a positive finite number");
        }
        this.lakeTabletInternalParallelSkewSplitRatio = ratio;
    }

    public boolean isEnableResourceGroup() {
        return true;
    }

    public int getMaxBucketsPerBeToUseBalancerAssignment() {
        return maxBucketsPerBeToUseBalancerAssignment;
    }

    public void setMaxBucketsPerBeToUseBalancerAssignment(int maxBucketsPerBeToUseBalancerAssignment) {
        this.maxBucketsPerBeToUseBalancerAssignment = maxBucketsPerBeToUseBalancerAssignment;
    }

    public void setPipelineDop(int pipelineDop) {
        this.pipelineDop = pipelineDop;
    }

    public int getPipelineDop() {
        return this.pipelineDop;
    }

    public int getPipelineSinkDop() {
        return pipelineSinkDop;
    }

    public boolean isEnableConnectorSinkGlobalShuffle() {
        return enableConnectorSinkGlobalShuffle;
    }

    public boolean isEnableConnectorSinkSkewRebalance() {
        return enableConnectorSinkSkewRebalance;
    }

    public void setEnableConnectorSinkSkewRebalance(boolean enableConnectorSinkSkewRebalance) {
        this.enableConnectorSinkSkewRebalance = enableConnectorSinkSkewRebalance;
    }

    public boolean isEnableConnectorSinkSkewRebalanceBackpressure() {
        return enableConnectorSinkSkewRebalanceBackpressure;
    }

    public void setEnableConnectorSinkSkewRebalanceBackpressure(boolean enableConnectorSinkSkewRebalanceBackpressure) {
        this.enableConnectorSinkSkewRebalanceBackpressure = enableConnectorSinkSkewRebalanceBackpressure;
    }

    public ConnectorSinkShuffleMode getConnectorSinkShuffleMode() {
        return ConnectorSinkShuffleMode.fromName(this.connectorSinkShuffleMode);
    }

    public void setConnectorSinkShuffleMode(String connectorSinkShuffleMode) {
        this.connectorSinkShuffleMode = connectorSinkShuffleMode;
    }

    public ConnectorSinkShuffleMode getIcebergConnectorSinkShuffleMode() {
        ConnectorSinkShuffleMode mode = getConnectorSinkShuffleMode();
        // Backward compatibility: legacy iceberg-only boolean implies FORCE when new mode stays at default AUTO.
        if (mode == ConnectorSinkShuffleMode.AUTO && enableIcebergSinkGlobalShuffle) {
            return ConnectorSinkShuffleMode.FORCE;
        }
        return mode;
    }

    public boolean isEnableIcebergSinkGlobalShuffle() {
        return enableIcebergSinkGlobalShuffle;
    }

    public long getConnectorSinkShufflePartitionThreshold() {
        return connectorSinkShufflePartitionThreshold;
    }

    public double getConnectorSinkShufflePartitionNodeRatio() {
        return connectorSinkShufflePartitionNodeRatio;
    }

    public boolean isEnableConnectorSinkSpill() {
        return enableConnectorSinkSpill;
    }

    public void setPipelineSinkDop(int pipelineSinkDop) {
        this.pipelineSinkDop = pipelineSinkDop;
    }

    public void setMaxPipelineDop(int maxPipelineDop) {
        this.maxPipelineDop = maxPipelineDop;
    }

    public int getMaxPipelineDop() {
        return this.maxPipelineDop;
    }

    // Shared scan was hard-disabled in 3.5 (#63543) because the shared round-robin chunk
    // buffer could drop driver wakeups under event-based scheduling: a chunk produced by one
    // scan driver lands in a sibling driver's buffer slot, but only the producer's own
    // observer was notified, so the slot owner could hang. The BE scan operators now notify
    // all sibling drivers whenever shared scan is active (see {Olap,Connector}ScanOperator::
    // need_notify_all), making shared scan compatible with event scheduling again. Honor the
    // session variable. (Query cache still forces shared scan off in the BE; see
    // fragment_executor.cpp.)
    public boolean isEnableSharedScan() {
        return enableSharedScan;
    }

    public int getResourceGroupId() {
        return resourceGroupId;
    }

    public int getProfileTimeout() {
        return profileTimeout;
    }

    public void setRuntimeProfileReportInterval(int runtimeProfileReportInterval) {
        this.runtimeProfileReportInterval = runtimeProfileReportInterval;
    }

    public int getRuntimeProfileReportInterval() {
        return runtimeProfileReportInterval;
    }

    public void setPipelineProfileLevel(int pipelineProfileLevel) {
        this.pipelineProfileLevel = pipelineProfileLevel;
    }

    public int getPipelineProfileLevel() {
        return pipelineProfileLevel;
    }

    public boolean isEnableAsyncProfile() {
        return enableAsyncProfile;
    }

    public String getBinaryEncodingFormat() {
        return binaryEncodingFormat;
    }

    public void setBinaryEncodingFormat(String binaryEncodingFormat) {
        BinaryEncodingFormat format = binaryEncodingFormat == null ? BinaryEncodingFormat.HEX
                : BinaryEncodingFormat.fromString(binaryEncodingFormat);
        this.binaryEncodingFormat = format.sessionValue();
    }

    public String getBinaryEncodingLevel() {
        return binaryEncodingLevel;
    }

    public void setBinaryEncodingLevel(String binaryEncodingLevel) {
        BinaryEncodingLevel level = binaryEncodingLevel == null ? BinaryEncodingLevel.NESTED
                : BinaryEncodingLevel.fromString(binaryEncodingLevel);
        this.binaryEncodingLevel = level.sessionValue();
    }

    public void setEnableAsyncProfile(boolean enableAsyncProfile) {
        this.enableAsyncProfile = enableAsyncProfile;
    }

    public int getProfileFormatVersion() {
        return profileFormatVersion;
    }

    public void setProfileFormatVersion(int profileFormatVersion) {
        this.profileFormatVersion = profileFormatVersion;
    }

    public boolean isEnableReplicationJoin() {
        return false;
    }

    public String getMaterializedViewRewriteMode() {
        return materializedViewRewriteMode;
    }

    public void setMaterializedViewRewriteMode(String materializedViewRewriteMode) {
        this.materializedViewRewriteMode = materializedViewRewriteMode;
    }

    public boolean isDisableMaterializedViewRewrite() {
        return materializedViewRewriteMode.equalsIgnoreCase(MaterializedViewRewriteMode.MODE_DISABLE);
    }

    public boolean isEnableMaterializedViewForceRewrite() {
        return materializedViewRewriteMode.equalsIgnoreCase(MaterializedViewRewriteMode.MODE_FORCE) ||
                materializedViewRewriteMode.equalsIgnoreCase(MaterializedViewRewriteMode.MODE_FORCE_OR_ERROR);
    }

    public boolean isEnableMaterializedViewRewriteOrError() {
        return materializedViewRewriteMode.equalsIgnoreCase(MaterializedViewRewriteMode.MODE_FORCE_OR_ERROR) ||
                materializedViewRewriteMode.equalsIgnoreCase(MaterializedViewRewriteMode.MODE_DEFAULT_OR_ERROR);
    }

    public boolean isSetUseNthExecPlan() {
        return useNthExecPlan > 0;
    }

    public int getUseNthExecPlan() {
        return useNthExecPlan;
    }

    public void setUseNthExecPlan(int nthExecPlan) {
        this.useNthExecPlan = nthExecPlan;
    }

    public void setEnableReplicationJoin(boolean enableReplicationJoin) {
    }

    public boolean isUseCorrelatedJoinEstimate() {
        return useCorrelatedJoinEstimate;
    }

    public void setUseCorrelatedJoinEstimate(boolean useCorrelatedJoinEstimate) {
        this.useCorrelatedJoinEstimate = useCorrelatedJoinEstimate;
    }

    public boolean isUseScanRowsGroupByEstimate() {
        return useScanRowsGroupByEstimate;
    }

    public void setUseScanRowsGroupByEstimate(boolean useScanRowsGroupByEstimate) {
        this.useScanRowsGroupByEstimate = useScanRowsGroupByEstimate;
    }

    public boolean isUseCompositeNdvJoinEstimate() {
        return useCompositeNdvJoinEstimate;
    }

    public void setUseCompositeNdvJoinEstimate(boolean useCompositeNdvJoinEstimate) {
        this.useCompositeNdvJoinEstimate = useCompositeNdvJoinEstimate;
    }

    public boolean isUseCorrelatedPredicateEstimate() {
        return useCorrelatedPredicateEstimate;
    }

    public void setUseCorrelatedPredicateEstimate(boolean useCorrelatedPredicateEstimate) {
        this.useCorrelatedPredicateEstimate = useCorrelatedPredicateEstimate;
    }

    public boolean isAlwaysCollectDict() {
        return alwaysCollectDict;
    }

    public boolean isEnableLowCardinalityOptimize() {
        return enableLowCardinalityOptimize;
    }

    public boolean isEnableLowCardinalityOptimizeForJoin() {
        return enableLowCardinalityOptimizeForJoin;
    }

    public boolean isEnableLowCardinalityOptimizeForUnionAll() {
        return enableLowCardinalityOptimizeForUnionAll;
    }

    public void setEnableLowCardinalityOptimizeForUnionAll(boolean enableLowCardinalityOptimizeForUnionAll) {
        this.enableLowCardinalityOptimizeForUnionAll = enableLowCardinalityOptimizeForUnionAll;
    }

    public boolean isEnableRewriteGroupingsetsToUnionAll() {
        return enableRewriteGroupingSetsToUnionAll;
    }

    public void setEnableRewriteGroupingSetsToUnionAll(boolean enableRewriteGroupingSetsToUnionAll) {
        this.enableRewriteGroupingSetsToUnionAll = enableRewriteGroupingSetsToUnionAll;
    }

    public boolean isEnableEliminateImpliedSemiJoin() {
        return enableEliminateImpliedSemiJoin;
    }

    public void setEnableEliminateImpliedSemiJoin(boolean enableEliminateImpliedSemiJoin) {
        this.enableEliminateImpliedSemiJoin = enableEliminateImpliedSemiJoin;
    }

    public boolean isEnableCteSemiJoinReduction() {
        return enableCteSemiJoinReduction;
    }

    public void setEnableCteSemiJoinReduction(boolean enableCteSemiJoinReduction) {
        this.enableCteSemiJoinReduction = enableCteSemiJoinReduction;
    }

    public boolean isEnableOuterJoinSemiJoinReduction() {
        return enableOuterJoinSemiJoinReduction;
    }

    public void setEnableOuterJoinSemiJoinReduction(boolean enableOuterJoinSemiJoinReduction) {
        this.enableOuterJoinSemiJoinReduction = enableOuterJoinSemiJoinReduction;
    }

    public long getOuterJoinSemiJoinReductionMinAggRows() {
        return outerJoinSemiJoinReductionMinAggRows;
    }

    public void setOuterJoinSemiJoinReductionMinAggRows(long outerJoinSemiJoinReductionMinAggRows) {
        this.outerJoinSemiJoinReductionMinAggRows = outerJoinSemiJoinReductionMinAggRows;
    }

    public double getOuterJoinSemiJoinReductionMaxKeySetRatio() {
        return outerJoinSemiJoinReductionMaxKeySetRatio;
    }

    public void setOuterJoinSemiJoinReductionMaxKeySetRatio(double outerJoinSemiJoinReductionMaxKeySetRatio) {
        this.outerJoinSemiJoinReductionMaxKeySetRatio = outerJoinSemiJoinReductionMaxKeySetRatio;
    }

    public boolean isEnablePartitionLevelCardinalityEstimation() {
        return enablePartitionLevelCardinalityEstimation;
    }

    public void setEnablePartitionLevelCardinalityEstimation(boolean enablePartitionLevelCardinalityEstimation) {
        this.enablePartitionLevelCardinalityEstimation = enablePartitionLevelCardinalityEstimation;
    }

    public void setEnableLowCardinalityOptimize(boolean enableLowCardinalityOptimize) {
        this.enableLowCardinalityOptimize = enableLowCardinalityOptimize;
    }

    public void setEnableOptimizerSkewJoinOptimizeV2(boolean enableOptimizerSkewJoinByBroadCastSkewValues) {
        this.enableOptimizerSkewJoinByBroadCastSkewValues = enableOptimizerSkewJoinByBroadCastSkewValues;
        this.enableOptimizerSkewJoinByQueryRewrite = !enableOptimizerSkewJoinByBroadCastSkewValues;
    }

    public boolean isEnableOptimizerSkewJoinOptimizeV1() {
        return enableOptimizerSkewJoinByQueryRewrite && !enableOptimizerSkewJoinByBroadCastSkewValues;
    }

    public boolean isEnableOptimizerSkewJoinOptimizeV2() {
        return enableOptimizerSkewJoinByBroadCastSkewValues;
    }

    public void setEnableOptimizerSkewJoinOptimizeV1(boolean enableOptimizerSkewJoinByQueryRewrite) {
        this.enableOptimizerSkewJoinByQueryRewrite = enableOptimizerSkewJoinByQueryRewrite;
        this.enableOptimizerSkewJoinByBroadCastSkewValues = !enableOptimizerSkewJoinByQueryRewrite;
    }

    // Disable both skew-join rewrites at once. setEnableOptimizerSkewJoinOptimizeV1/V2 each turn the
    // other on, so callers that need both off (e.g. MERGE INTO, whose per-driver duplicate check must
    // not have its join key salted by V1 or broadcast by V2) must use this.
    public void disableSkewJoinOptimize() {
        this.enableOptimizerSkewJoinByBroadCastSkewValues = false;
        this.enableOptimizerSkewJoinByQueryRewrite = false;
    }

    public boolean isEnableColumnExprPredicate() {
        return enableColumnExprPredicate;
    }

    public boolean isEnableExchangePassThrough() {
        return enableExchangePassThrough;
    }

    public boolean isEnableExchangeSinkBufferFlush() {
        return enableExchangeSinkBufferFlush;
    }

    public void setEnableExchangeSinkBufferFlush(boolean enable) {
        this.enableExchangeSinkBufferFlush = enable;
    }

    public boolean isEnableSleepFunction() {
        return enableSleepFunction;
    }

    public void setEnableSleepFunction(boolean enable) {
        this.enableSleepFunction = enable;
    }

    public boolean isEnableExchangePerf() {
        return enableExchangePerf;
    }

    public boolean isAllowDefaultPartition() {
        return allowDefaultPartition;
    }

    public boolean isEnableRangeDistribution() {
        return enableRangeDistribution;
    }

    public void setEnableRangeDistribution(boolean enableRangeDistribution) {
        this.enableRangeDistribution = enableRangeDistribution;
    }

    public boolean isEnableTabletPreSplit() {
        return enableTabletPreSplit;
    }

    public void setEnableTabletPreSplit(boolean enableTabletPreSplit) {
        this.enableTabletPreSplit = enableTabletPreSplit;
    }

    public void setAllowDefaultPartition(boolean allowDefaultPartition) {
        this.allowDefaultPartition = allowDefaultPartition;
    }

    /**
     * check cbo_cte_reuse && enable_pipeline
     */
    public boolean isCboCteReuse() {
        return cboCteReuse && enablePipelineEngine;
    }

    public void setCboCteReuse(boolean cboCteReuse) {
        this.cboCteReuse = cboCteReuse;
    }

    public boolean isPreferCTERewrite() {
        return preferCTERewrite;
    }

    public void setSingleNodeExecPlan(boolean singleNodeExecPlan) {
        this.singleNodeExecPlan = singleNodeExecPlan;
    }

    public boolean isSingleNodeExecPlan() {
        return singleNodeExecPlan;
    }

    // -1 (< 0): disable cte, force inline. 0: force cte; other (> 0): compute by costs * ratio
    public double getCboCTERuseRatio() {
        return cboCTERuseRatio;
    }

    public void setCboCTERuseRatio(double cboCTERuseRatio) {
        this.cboCTERuseRatio = cboCTERuseRatio;
    }

    public int getCboPushDownAggregateMode() {
        return cboPushDownAggregateMode;
    }

    public boolean getEnableLambdaPushDown() {
        return enableLambdaPushdown;
    }

    public void setEnableLambdaPushdown(boolean enableLambdaPushdown) {
        this.enableLambdaPushdown = enableLambdaPushdown;
    }

    public void setCboPushDownAggregateMode(int cboPushDownAggregateMode) {
        this.cboPushDownAggregateMode = cboPushDownAggregateMode;
    }

    public boolean isCboPushDownAggregateOnBroadcastJoin() {
        return cboPushDownAggregateOnBroadcastJoin;
    }

    public void setCboPushDownAggregateOnBroadcastJoin(boolean cboPushDownAggregateOnBroadcastJoin) {
        this.cboPushDownAggregateOnBroadcastJoin = cboPushDownAggregateOnBroadcastJoin;
    }

    public long getCboPushDownAggregateOnBroadcastJoinRowCountLimit() {
        return cboPushDownAggregateOnBroadcastJoinRowCountLimit;
    }

    public void setCboPushDownAggregateOnBroadcastJoinRowCountLimit(long cboPushDownAggregateOnBroadcastJoinRowCountLimit) {
        this.cboPushDownAggregateOnBroadcastJoinRowCountLimit = cboPushDownAggregateOnBroadcastJoinRowCountLimit;
    }

    public boolean isCboPushDownCountAggregate() {
        return cboPushDownCountAggregate;
    }

    public void setCboPushDownCountAggregate(boolean cboPushDownCountAggregate) {
        this.cboPushDownCountAggregate = cboPushDownCountAggregate;
    }

    public boolean isCboPushDownAggregateCheckReduction() {
        return cboPushDownAggregateCheckReduction;
    }

    public void setCboPushDownAggregateCheckReduction(boolean cboPushDownAggregateCheckReduction) {
        this.cboPushDownAggregateCheckReduction = cboPushDownAggregateCheckReduction;
    }

    public String getCboPushDownAggregate() {
        return cboPushDownAggregate;
    }

    public void setCboPushDownAggregate(String cboPushDownAggregate) {
        this.cboPushDownAggregate = cboPushDownAggregate;
    }

    public boolean isCboPushDownGroupingSet() {
        return cboPushDownGroupingSet;
    }

    public void setCboPushDownGroupingSet(boolean cboPushDownGroupingSet) {
        this.cboPushDownGroupingSet = cboPushDownGroupingSet;
    }

    public boolean isCboPushDownGroupingSetReshuffle() {
        return cboPushDownGroupingSetReshuffle;
    }

    public void setCboPushDownGroupingSetReshuffle(boolean cboPushDownGroupingSetReshuffle) {
        this.cboPushDownGroupingSetReshuffle = cboPushDownGroupingSetReshuffle;
    }

    public int getCboPushDownGroupingSetCascadeLevel() {
        return cboPushDownGroupingSetCascadeLevel;
    }

    public void setCboPushDownGroupingSetCascadeLevel(int cboPushDownGroupingSetCascadeLevel) {
        this.cboPushDownGroupingSetCascadeLevel = cboPushDownGroupingSetCascadeLevel;
    }

    public boolean isCboPushDownAggWithMultiColumnStats() {
        return cboPushDownAggWithMultiColumnStats;
    }

    public void setCboPushDownAggWithMultiColumnStats(boolean cboPushDownAggWithMultiColumnStats) {
        this.cboPushDownAggWithMultiColumnStats = cboPushDownAggWithMultiColumnStats;
    }

    public void setCboPushDownDistinctBelowWindow(boolean flag) {
        this.cboPushDownDistinctBelowWindow = flag;
    }

    public boolean isCboEnableHistogramJoinEstimation() {
        return cboEnableHistogramJoinEstimation;
    }

    public void setCboEnableHistogramJoinEstimation(boolean cboEnableHistogramJoinEstimation) {
        this.cboEnableHistogramJoinEstimation = cboEnableHistogramJoinEstimation;
    }

    public boolean isCboEnableSingleNodePreferTwoStageAggregate() {
        return cboEnableSingleNodePreferTwoStageAggregate;
    }

    public void setCboEnableSingleNodePreferTwoStageAggregate(boolean value) {
        this.cboEnableSingleNodePreferTwoStageAggregate = value;
    }

    public boolean isCboPushDownDistinctBelowWindow() {
        return this.cboPushDownDistinctBelowWindow;
    }

    public boolean isEnableSQLDigest() {
        return enableSQLDigest;
    }

    public void enableJoinReorder(boolean value) {
        this.disableJoinReorder = !value;
    }

    public String getJoinImplementationMode() {
        return joinImplementationMode;
    }

    public void setJoinImplementationMode(String joinImplementationMode) {
        this.joinImplementationMode = joinImplementationMode;
    }

    public boolean isRuntimeFilterOnExchangeNode() {
        return runtimeFilterOnExchangeNode;
    }

    public void setEnableRuntimeFilterOnExchangeNode(boolean value) {
        this.runtimeFilterOnExchangeNode = value;
    }

    public boolean isEnableMultiColumnsOnGlobbalRuntimeFilter() {
        return enableMultiColumnsOnGlobalRuntimeFilter;
    }

    public void setEnableMultiColumnsOnGlobbalRuntimeFilter(boolean value) {
        this.enableMultiColumnsOnGlobalRuntimeFilter = value;
    }

    public boolean isEnableQueryDebugTrace() {
        return enableQueryDebugTrace;
    }

    public void setEnableQueryDebugTrace(boolean val) {
        this.enableQueryDebugTrace = val;
    }

    public String getloadTransmissionCompressionType() {
        return loadTransmissionCompressionType;
    }

    public void setLoadTransmissionCompressionType(String loadTransmissionCompressionType) {
        this.loadTransmissionCompressionType = loadTransmissionCompressionType;
    }

    public boolean isInterpolatePassthrough() {
        return interpolatePassthrough;
    }

    public void setInterpolatePassthrough(boolean value) {
        this.interpolatePassthrough = value;
    }

    public boolean isHashJoinInterpolatePassthrough() {
        return hashJoinInterpolatePassthrough;
    }

    public int getParseTokensLimit() {
        return parseTokensLimit;
    }

    public void setParseTokensLimit(int parseTokensLimit) {
        this.parseTokensLimit = parseTokensLimit;
    }

    public boolean isEnableQueryCache() {
        return isEnablePipelineEngine() && enableQueryCache;
    }

    public long getQueryCacheEntryMaxBytes() {
        return queryCacheEntryMaxBytes;
    }

    public long getQueryCacheEntryMaxRows() {
        return queryCacheEntryMaxRows;
    }

    public void setQueryCacheHotPartitionNum(int n) {
        queryCacheHotPartitionNum = n;
    }

    public int getQueryCacheHotPartitionNum() {
        return queryCacheHotPartitionNum;
    }

    public void setQueryCacheAggCardinalityLimit(long limit) {
        this.queryCacheAggCardinalityLimit = limit;
    }

    public long getQueryCacheAggCardinalityLimit() {
        return queryCacheAggCardinalityLimit;
    }

    public void setEnableQueryCache(boolean on) {
        enableQueryCache = on;
    }

    public boolean isQueryCacheForcePopulate() {
        return queryCacheForcePopulate;
    }

    public int getNestedMvRewriteMaxLevel() {
        return nestedMvRewriteMaxLevel;
    }

    public boolean isEnableMaterializedViewRewrite() {
        return enableMaterializedViewRewrite;
    }

    public void setEnableMaterializedViewRewrite(boolean enableMaterializedViewRewrite) {
        this.enableMaterializedViewRewrite = enableMaterializedViewRewrite;
    }

    public boolean isEnableMaterializedViewRewriteForInsert() {
        return enableMaterializedViewRewriteForInsert;
    }

    public void setEnableMaterializedViewRewriteForInsert(boolean value) {
        this.enableMaterializedViewRewriteForInsert = value;
    }

    public boolean isEnableMaterializedViewUnionRewrite() {
        return enableMaterializedViewUnionRewrite;
    }

    public void setEnableMaterializedViewUnionRewrite(boolean enableMaterializedViewUnionRewrite) {
        this.enableMaterializedViewUnionRewrite = enableMaterializedViewUnionRewrite;
    }

    public int getMaterializedViewUnionRewriteMode() {
        return materializedViewUnionRewriteMode;
    }

    public void setMaterializedViewUnionRewriteMode(int materializedViewUnionRewriteMode) {
        this.materializedViewUnionRewriteMode = materializedViewUnionRewriteMode;
    }

    public boolean isEnableSyncMaterializedViewRewrite() {
        return enableSyncMaterializedViewRewrite;
    }

    public void setEnableSyncMaterializedViewRewrite(boolean enableSyncMaterializedViewRewrite) {
        this.enableSyncMaterializedViewRewrite = enableSyncMaterializedViewRewrite;
    }

    // 1 means the mvs directly based on base table
    public void setNestedMvRewriteMaxLevel(int nestedMvRewriteMaxLevel) {
        if (nestedMvRewriteMaxLevel <= 0) {
            nestedMvRewriteMaxLevel = 1;
        }
        this.nestedMvRewriteMaxLevel = nestedMvRewriteMaxLevel;
    }

    public boolean isEnableMaterializedViewTextMatchRewrite() {
        return enableMaterializedViewTextMatchRewrite;
    }

    public void setEnableMaterializedViewTextMatchRewrite(boolean enable) {
        this.enableMaterializedViewTextMatchRewrite = enable;
    }

    public int getMaterializedViewSubQueryTextMatchMaxCount() {
        return materializedViewSubQueryTextMatchMaxCount;
    }

    public void setMaterializedViewSubQueryTextMatchMaxCount(int materializedViewSubQueryTextMatchMaxCount) {
        this.materializedViewSubQueryTextMatchMaxCount = materializedViewSubQueryTextMatchMaxCount;
    }

    public boolean isEnableForceRuleBasedMvRewrite() {
        return enableForceRuleBasedMvRewrite;
    }

    public void setEnableForceRuleBasedMvRewrite(boolean enableForceRuleBasedMvRewrite) {
        this.enableForceRuleBasedMvRewrite = enableForceRuleBasedMvRewrite;
    }

    public boolean isEnableMaterializedViewRewritePartitionCompensate() {
        return enableMaterializedViewRewritePartitionCompensate;
    }

    public void setEnableMaterializedViewRewritePartitionCompensate(boolean enableMaterializedViewRewritePartitionCompensate) {
        this.enableMaterializedViewRewritePartitionCompensate = enableMaterializedViewRewritePartitionCompensate;
    }

    public boolean isEnableMaterializedViewTransparentUnionRewrite() {
        return enableMaterializedViewTransparentUnionRewrite;
    }

    public void setEnableMaterializedViewTransparentUnionRewrite(boolean enableMaterializedViewTransparentUnionRewrite) {
        this.enableMaterializedViewTransparentUnionRewrite = enableMaterializedViewTransparentUnionRewrite;
    }

    public boolean isEnableMaterializedViewPushDownRewrite() {
        return enableMaterializedViewPushDownRewrite;
    }

    public void setEnableMaterializedViewPushDownRewrite(boolean enableMaterializedViewPushDownRewrite) {
        this.enableMaterializedViewPushDownRewrite = enableMaterializedViewPushDownRewrite;
    }

    public boolean isEnableMaterializedViewTimeSeriesPushDownRewrite() {
        return enableMaterializedViewTimeSeriesPushDownRewrite;
    }

    public void setEnableMaterializedViewTimeSeriesPushDownRewrite(
            boolean enableMaterializedViewTimeSeriesPushDownRewrite) {
        this.enableMaterializedViewTimeSeriesPushDownRewrite = enableMaterializedViewTimeSeriesPushDownRewrite;
    }

    public boolean isEnableMaterializedViewViewDeltaRewrite() {
        return enableMaterializedViewViewDeltaRewrite;
    }

    public void setEnableMaterializedViewViewDeltaRewrite(boolean enableMaterializedViewViewDeltaRewrite) {
        this.enableMaterializedViewViewDeltaRewrite = enableMaterializedViewViewDeltaRewrite;
    }

    public boolean isEnableMaterializedViewMultiStagesRewrite() {
        return enableMaterializedViewMultiStagesRewrite;
    }

    public void setEnableMaterializedViewMultiStagesRewrite(boolean enableMaterializedViewMultiStagesRewrite) {
        this.enableMaterializedViewMultiStagesRewrite = enableMaterializedViewMultiStagesRewrite;
    }

    public int getMaterializedViewMaxRelationMappingSize() {
        return materializedViewMaxRelationMappingSize;
    }

    public void setMaterializedViewMaxRelationMappingSize(int materializedViewMaxRelationMappingSize) {
        this.materializedViewMaxRelationMappingSize = materializedViewMaxRelationMappingSize;
    }

    public int getMaterializedViewJoinSameTablePermutationLimit() {
        return materializedViewJoinSameTablePermutationLimit;
    }

    @Deprecated
    public boolean isEnableMaterializedViewSingleTableViewDeltaRewrite() {
        return enableMaterializedViewSingleTableViewDeltaRewrite;
    }

    public void setEnableMaterializedViewSingleTableViewDeltaRewrite(
            boolean enableMaterializedViewSingleTableViewDeltaRewrite) {
        this.enableMaterializedViewSingleTableViewDeltaRewrite = enableMaterializedViewSingleTableViewDeltaRewrite;
    }

    public void setEnableMaterializedViewRewriteGreedyMode(boolean enableMaterializedViewRewriteGreedyMode) {
        this.enableMaterializedViewRewriteGreedyMode = enableMaterializedViewRewriteGreedyMode;
    }

    public boolean isEnableMaterializedViewRewriteGreedyMode() {
        return this.enableMaterializedViewRewriteGreedyMode;
    }

    public void setEnableMaterializedViewPlanCache(boolean enableMaterializedViewPlanCache) {
        this.enableMaterializedViewPlanCache = enableMaterializedViewPlanCache;
    }

    public boolean isEnableMaterializedViewPlanCache() {
        return this.enableMaterializedViewPlanCache;
    }

    public void setEnableMaterializedViewConcurrentPrepare(boolean enableMaterializedViewConcurrentPrepare) {
        this.enableMaterializedViewConcurrentPrepare = enableMaterializedViewConcurrentPrepare;
    }

    public boolean isEnableMaterializedViewConcurrentPrepare() {
        return enableMaterializedViewConcurrentPrepare;
    }

    public void setEnableViewBasedMvRewrite(boolean enableViewBasedMvRewrite) {
        this.enableViewBasedMvRewrite = enableViewBasedMvRewrite;
    }

    public boolean isEnableViewBasedMvRewrite() {
        return this.enableViewBasedMvRewrite;
    }

    public void setEnableCBOViewBasedMvRewrite(boolean enableCBOViewBasedMvRewrite) {
        this.enableCBOViewBasedMvRewrite = enableCBOViewBasedMvRewrite;
    }

    public boolean isEnableCBOViewBasedMvRewrite() {
        return this.enableCBOViewBasedMvRewrite;
    }

    public boolean isEnableCBOBasedMVRewrite() {
        return enableCBOBasedMVRewrite;
    }

    public void setEnableCboBasedMvRewrite(boolean enableCBOBasedMVRewrite) {
        this.enableCBOBasedMVRewrite = enableCBOBasedMVRewrite;
    }

    public void setEnableIVMRefresh(boolean enableIvmRefresh) {
        this.enableIVMRefresh = enableIvmRefresh;
    }

    public boolean isEnableIVMRefresh() {
        return enableIVMRefresh;
    }

    public void setEnableAdaptiveLoadSpillMerge(boolean enableAdaptiveLoadSpillMerge) {
        this.enableAdaptiveLoadSpillMerge = enableAdaptiveLoadSpillMerge;
    }

    public boolean isEnableAdaptiveLoadSpillMerge() {
        return enableAdaptiveLoadSpillMerge;
    }

    public long getAdaptiveLoadSpillMergeMinBytes() {
        return adaptiveLoadSpillMergeMinBytes;
    }

    public int getAdaptiveLoadSpillMergeTasks() {
        return adaptiveLoadSpillMergeTasks;
    }

    public void setEnableIvmMvScanSortKeyJoinKeys(boolean enableIvmMvScanSortKeyJoinKeys) {
        this.enableIvmMvScanSortKeyJoinKeys = enableIvmMvScanSortKeyJoinKeys;
    }

    public boolean isEnableIvmMvScanSortKeyJoinKeys() {
        return enableIvmMvScanSortKeyJoinKeys;
    }

    public void setTvrTargetMvid(String tvrTargetMvid) {
        this.tvrTargetMvId = tvrTargetMvid;
    }

    public String getTvrTargetMvId() {
        return this.tvrTargetMvId;
    }

    public int getCboMaterializedViewRewriteRuleOutputLimit() {
        return cboMaterializedViewRewriteRuleOutputLimit;
    }

    public void setCboMaterializedViewRewriteRuleOutputLimit(int limit) {
        this.cboMaterializedViewRewriteRuleOutputLimit = limit;
    }

    public int getCboMaterializedViewRewriteCandidateLimit() {
        return cboMaterializedViewRewriteCandidateLimit;
    }

    public void setCboMaterializedViewRewriteCandidateLimit(int limit) {
        this.cboMaterializedViewRewriteCandidateLimit = limit;
    }

    public int getCboMaterializedViewRewriteRelatedMVsLimit() {
        return cboMaterializedViewRewriteRelatedMVsLimit;
    }

    public void setCboMaterializedViewRewriteRelatedMVsLimit(int cboMaterializedViewRewriteRelatedMVsLimit) {
        this.cboMaterializedViewRewriteRelatedMVsLimit = cboMaterializedViewRewriteRelatedMVsLimit;
    }

    public String getQueryExcludingMVNames() {
        return queryExcludingMVNames;
    }

    public void setQueryExcludingMVNames(String queryExcludingMVNames) {
        this.queryExcludingMVNames = queryExcludingMVNames;
    }

    public String getQueryIncludingMVNames() {
        return queryIncludingMVNames;
    }

    public void setQueryIncludingMVNames(String queryIncludingMVNames) {
        this.queryIncludingMVNames = queryIncludingMVNames;
    }

    public boolean isEnableBigQueryLog() {
        return enableBigQueryLog;
    }

    public void setEnableBigQueryLog(boolean enableBigQueryLog) {
        this.enableBigQueryLog = enableBigQueryLog;
    }

    public long getBigQueryLogCPUSecondThreshold() {
        return this.bigQueryLogCPUSecondThreshold;
    }

    public void setBigQueryLogCpuSecondThreshold(long bigQueryLogCPUSecondThreshold) {
        this.bigQueryLogCPUSecondThreshold = bigQueryLogCPUSecondThreshold;
    }

    public long getBigQueryLogScanBytesThreshold() {
        return bigQueryLogScanBytesThreshold;
    }

    public void setBigQueryLogScanBytesThreshold(long bigQueryLogScanBytesThreshold) {
        this.bigQueryLogScanBytesThreshold = bigQueryLogScanBytesThreshold;
    }

    public long getBigQueryLogScanRowsThreshold() {
        return bigQueryLogScanRowsThreshold;
    }

    public void setBigQueryLogScanRowsThreshold(long bigQueryLogScanRowsThreshold) {
        this.bigQueryLogScanRowsThreshold = bigQueryLogScanRowsThreshold;
    }

    public String getSqlDialect() {
        return this.sqlDialect;
    }

    public void setSqlDialect(String dialect) {
        this.sqlDialect = dialect;
    }

    public boolean isEnableDialectDowngrade() {
        return enableDialectDowngrade;
    }

    public void setEnableDialectDowngrade(boolean enableDialectDowngrade) {
        this.enableDialectDowngrade = enableDialectDowngrade;
    }

    public boolean isEnableOuterJoinReorder() {
        return enableOuterJoinReorder;
    }

    public void setEnableOuterJoinReorder(boolean enableOuterJoinReorder) {
        this.enableOuterJoinReorder = enableOuterJoinReorder;
    }

    public int getCboReorderThresholdUseExhaustive() {
        return cboReorderThresholdUseExhaustive;
    }

    public void setCboReorderThresholdUseExhaustive(int cboReorderThresholdUseExhaustive) {
        this.cboReorderThresholdUseExhaustive = cboReorderThresholdUseExhaustive;
    }

    public void setEnableRewriteSumByAssociativeRule(boolean enableRewriteSumByAssociativeRule) {
        this.enableRewriteSumByAssociativeRule = enableRewriteSumByAssociativeRule;
    }

    public boolean isEnableRewriteSumByAssociativeRule() {
        return this.enableRewriteSumByAssociativeRule;
    }

    public void setEnableRewriteSimpleAggToMetaScan(boolean enableRewriteSimpleAggToMetaScan) {
        this.enableRewriteSimpleAggToMetaScan = enableRewriteSimpleAggToMetaScan;
    }

    public boolean isEnableRewriteSimpleAggToMetaScan() {
        return this.enableRewriteSimpleAggToMetaScan;
    }

    public boolean isEnableRewritePartitionColumnMinMax() {
        return enableRewritePartitionColumnMinMax;
    }

    public void setEnableRewriteSimpleAggToHdfsScan(boolean v) {
        this.enableRewriteSimpleAggToHdfsScan = v;
    }

    public boolean isEnableRewriteSimpleAggToHdfsScan() {
        return this.enableRewriteSimpleAggToHdfsScan;
    }

    public boolean isEnableEvaluateSchemaScanRule() {
        return enableEvaluateSchemaScanRule;
    }

    public boolean getEnablePruneComplexTypes() {
        return this.enablePruneComplexTypes;
    }

    public void setEnablePruneComplexTypes(boolean enablePruneComplexTypes) {
        this.enablePruneComplexTypes = enablePruneComplexTypes;
    }

    public boolean getEnableSubfieldNoCopy() {
        return this.enableSubfieldNoCopy;
    }

    public void setEnableSubfieldNoCopy(boolean enableSubfieldNoCopy) {
        this.enableSubfieldNoCopy = enableSubfieldNoCopy;
    }

    public boolean getEnablePruneComplexTypesInUnnest() {
        return this.enablePruneComplexTypesInUnnest;
    }

    public void setEnablePruneComplexTypesInUnnest(boolean enablePruneComplexTypesInUnnest) {
        this.enablePruneComplexTypesInUnnest = enablePruneComplexTypesInUnnest;
    }

    public int getRangePrunerPredicateMaxLen() {
        return rangePrunerPredicateMaxLen;
    }

    public void setRangePrunerPredicateMaxLen(int rangePrunerPredicateMaxLen) {
        this.rangePrunerPredicateMaxLen = rangePrunerPredicateMaxLen;
    }

    public String getDefaultTableCompression() {
        return defaultTableCompressionAlgorithm;
    }

    public void setDefaultTableCompression(String compression) {
        this.defaultTableCompressionAlgorithm = compression;
    }

    public boolean getHDFSBackendSelectorScanRangeShuffle() {
        return hdfsBackendSelectorScanRangeShuffle;
    }

    public boolean isEnableStrictType() {
        return enableStrictType;
    }

    public void setEnableStrictType(boolean val) {
        this.enableStrictType = val;
    }

    public boolean getEnablePlanValidation() {
        return this.enablePlanValidation;
    }

    public void setEnablePlanValidation(boolean val) {
        this.enablePlanValidation = val;
    }

    public boolean enableOptimizerRuleDebug() {
        return this.enableOptimizerRuleDebug;
    }

    public void setEnableOptimizerRuleDebug(boolean enableOptimizerRuleDebug) {
        this.enableOptimizerRuleDebug = enableOptimizerRuleDebug;
    }

    public boolean isCboPruneSubfield() {
        return cboPruneSubfield;
    }

    public void setCboPruneSubfield(boolean cboPruneSubfield) {
        this.cboPruneSubfield = cboPruneSubfield;
    }

    public int getScanOrToUnionLimit() {
        return scanOrToUnionLimit;
    }

    public void setScanOrToUnionLimit(int scanOrToUnionLimit) {
        this.scanOrToUnionLimit = scanOrToUnionLimit;
    }

    public long getScanOrToUnionThreshold() {
        return scanOrToUnionThreshold;
    }

    public void setScanOrToUnionThreshold(long scanOrToUnionThreshold) {
        this.scanOrToUnionThreshold = scanOrToUnionThreshold;
    }

    public long getOneTabletOptMaxTabletRows() {
        return oneTabletOptMaxTabletRows;
    }

    public void setOneTabletOptMaxTabletRows(long oneTabletOptMaxTabletRows) {
        this.oneTabletOptMaxTabletRows = oneTabletOptMaxTabletRows;
    }

    public TPredicateTreeParams getPredicateTreeParams() {
        TPredicateTreeParams params = new TPredicateTreeParams();
        params.setEnable_or(enablePushdownOrPredicate);
        params.setEnable_show_in_profile(enableShowPredicateTreeInProfile);
        params.setMax_pushdown_or_predicates(maxPushdownOrPredicates);
        return params;
    }

    public double getSelectRatioThreshold() {
        return selectRatioThreshold;
    }

    public void setSelectRatioThreshold(double selectRatioThreshold) {
        this.selectRatioThreshold = selectRatioThreshold;
    }

    public boolean isDisableFunctionFoldConstants() {
        return disableFunctionFoldConstants;
    }

    public void setDisableFunctionFoldConstants(boolean disableFunctionFoldConstants) {
        this.disableFunctionFoldConstants = disableFunctionFoldConstants;
    }

    public boolean isEnableSimplifyCaseWhen() {
        return enableSimplifyCaseWhen;
    }

    public void setEnableSimplifyCaseWhen(boolean enableSimplifyCaseWhen) {
        this.enableSimplifyCaseWhen = enableSimplifyCaseWhen;
    }

    public boolean isEnableCountStarOptimization() {
        return enableCountStarOptimization;
    }

    public void setEnableCountStarOptimization(boolean v) {
        enableCountStarOptimization = v;
    }

    public boolean isEnableMinMaxOptimization() {
        return enableMinMaxOptimization;
    }

    public void setIsEnableMinMaxOptimization(boolean v) {
        this.enableMinMaxOptimization = v;
    }

    public boolean isEnablePartitionColumnValueOnlyOptimization() {
        return enablePartitionColumnValueOnlyOptimization;
    }

    public void setEnablePartitionColumnValueOnlyOptimization(boolean v) {
        enablePartitionColumnValueOnlyOptimization = v;
    }

    public boolean isEnableExprPrunePartition() {
        return enableExprPrunePartition;
    }

    public void setEnableExprPrunePartition(boolean enableExprPrunePartition) {
        this.enableExprPrunePartition = enableExprPrunePartition;
    }

    public boolean isAllowLakeWithoutPartitionFilter() {
        return allowLakeWithoutPartitionFilter;
    }

    public void setAllowLakeWithoutPartitionFilter(boolean allowLakeWithoutPartitionFilter) {
        this.allowLakeWithoutPartitionFilter = allowLakeWithoutPartitionFilter;
    }

    public int getScanOlapPartitionNumLimit() {
        return scanOlapPartitionNumLimit;
    }

    public void setScanOlapPartitionNumLimit(int scanOlapPartitionNumLimit) {
        this.scanOlapPartitionNumLimit = scanOlapPartitionNumLimit;
    }

    public int getScanLakePartitionNumLimit() {
        return scanLakePartitionNumLimit;
    }

    public void setScanLakePartitionNumLimit(int scanLakePartitionNumLimit) {
        this.scanLakePartitionNumLimit = scanLakePartitionNumLimit;
    }

    public int getPlanFragmentNumLimit() {
        return planFragmentNumLimit;
    }

    public void setPlanFragmentNumLimit(int planFragmentNumLimit) {
        this.planFragmentNumLimit = planFragmentNumLimit;
    }

    public boolean isEnableCrossJoin() {
        return enableCrossJoin;
    }

    public void setEnableCrossJoin(boolean enableCrossJoin) {
        this.enableCrossJoin = enableCrossJoin;
    }

    public boolean isEnableNestedLoopJoin() {
        return enableNestedLoopJoin;
    }

    public void setEnableNestedLoopJoin(boolean enableNestedLoopJoin) {
        this.enableNestedLoopJoin = enableNestedLoopJoin;
    }

    public boolean enableCboDeriveRangeJoinPredicate() {
        return cboDeriveRangeJoinPredicate;
    }

    public void setCboDeriveRangeJoinPredicate(boolean cboDeriveRangeJoinPredicate) {
        this.cboDeriveRangeJoinPredicate = cboDeriveRangeJoinPredicate;
    }

    public boolean isEnableFineGrainedRangePredicate() {
        return enableFineGrainedRangePredicate;
    }

    public void setEnableFineGrainedRangePredicate(boolean enableFineGrainedRangePredicate) {
        this.enableFineGrainedRangePredicate = enableFineGrainedRangePredicate;
    }

    public boolean isCboDeriveJoinIsNullPredicate() {
        return cboDeriveJoinIsNullPredicate;
    }

    public void setCboEqBaseType(String cboEqBaseType) {
        this.cboEqBaseType = cboEqBaseType;
    }

    public void setCboRewriteMonotonicMinmax(boolean value) {
        this.cboRewriteMonotonicMinMaxAggregation = value;
    }

    public boolean isCboRewriteMonotonicMinMaxAggregation() {
        return cboRewriteMonotonicMinMaxAggregation;
    }

    public boolean isAuditExecuteStmt() {
        return auditExecuteStmt;
    }

    public void setEnableShortCircuit(boolean enableShortCircuit) {
        this.enableShortCircuit = enableShortCircuit;
    }

    public boolean isEnableShortCircuit() {
        return enableShortCircuit && !RunMode.isSharedDataMode();
    }

    public boolean isEnablePrepareStmt() {
        return enablePrepareStmt;
    }

    public void setEnablePrepareStmt(boolean enablePrepareStmt) {
        this.enablePrepareStmt = enablePrepareStmt;
    }

    public void setLargeDecimalUnderlyingType(String type) {
        if (type.equalsIgnoreCase(SessionVariableConstants.PANIC) ||
                type.equalsIgnoreCase(SessionVariableConstants.DECIMAL) ||
                type.equalsIgnoreCase(SessionVariableConstants.DOUBLE)) {
            largeDecimalUnderlyingType = type.toLowerCase();
        } else {
            throw new IllegalArgumentException(
                    "Legal values of large_decimal_underlying_type are panic|decimal|double");
        }
    }

    public String getLargeDecimalUnderlyingType() {
        return largeDecimalUnderlyingType;
    }

    public boolean getEnableIcebergCompactionWithRowLineage() {
        return enableIcebergCompactionWithRowLineage;
    }

    public void setEnableIcebergCompactionWithRowLineage(boolean enableIcebergCompactionWithRowLineage) {
        this.enableIcebergCompactionWithRowLineage = enableIcebergCompactionWithRowLineage;
    }

    public boolean getEnablePlanSerializeConcurrently() {
        return enablePlanSerializeConcurrently;
    }

    public void setEnablePlanSerializeConcurrently(boolean enablePlanSerializeConcurrently) {
        this.enablePlanSerializeConcurrently = enablePlanSerializeConcurrently;
    }

    public long getCrossJoinCostPenalty() {
        return crossJoinCostPenalty;
    }

    public void setCrossJoinCostPenalty(long crossJoinCostPenalty) {
        this.crossJoinCostPenalty = crossJoinCostPenalty;
    }

    public int getSkewJoinRandRange() {
        return skewJoinRandRange;
    }

    public void setSkewJoinRandRange(int skewJoinRandRange) {
        this.skewJoinRandRange = skewJoinRandRange;
    }

    public boolean isEnableStatsToOptimizeSkewJoin() {
        return enableStatsToOptimizeSkewJoin;
    }

    public void setEnableStatsToOptimizeSkewJoin(boolean enableStatsToOptimizeSkewJoin) {
        this.enableStatsToOptimizeSkewJoin = enableStatsToOptimizeSkewJoin;
    }

    public boolean isEnableSkewDetectWithInaccurateStats() {
        return enableSkewDetectWithInaccurateStats;
    }

    public void setEnableSkewDetectWithInaccurateStats(boolean enableSkewDetectWithInaccurateStats) {
        this.enableSkewDetectWithInaccurateStats = enableSkewDetectWithInaccurateStats;
    }

    public int getSkewJoinOptimizeUseMCVCount() {
        return skewJoinOptimizeUseMCVCount;
    }

    public void setSkewJoinOptimizeUseMCVCount(int skewJoinOptimizeUseMCVCount) {
        this.skewJoinOptimizeUseMCVCount = skewJoinOptimizeUseMCVCount;
    }

    public double getSkewJoinDataSkewThreshold() {
        return skewJoinDataSkewThreshold;
    }

    public void setSkewJoinDataSkewThreshold(double skewJoinDataSkewThreshold) {
        this.skewJoinDataSkewThreshold = skewJoinDataSkewThreshold;
    }

    public long getSkewJoinMaxOtherSideOverlapRowCount() {
        return skewJoinMaxOtherSideOverlapRowCount;
    }

    public void setSkewJoinMaxOtherSideOverlapRowCount(long skewJoinMaxOtherSideOverlapRowCount) {
        this.skewJoinMaxOtherSideOverlapRowCount = skewJoinMaxOtherSideOverlapRowCount;
    }

    public double getSkewJoinMcvSingleThreshold() {
        return skewJoinMcvSingleThreshold;
    }

    public void setSkewJoinMcvSingleThreshold(double skewJoinMcvSingleThreshold) {
        this.skewJoinMcvSingleThreshold = skewJoinMcvSingleThreshold;
    }

    public long getSkewJoinMcvMinInputRows() {
        return skewJoinMcvMinInputRows;
    }

    public void setSkewJoinMcvMinInputRows(long skewJoinMcvMinInputRows) {
        this.skewJoinMcvMinInputRows = skewJoinMcvMinInputRows;
    }

    public boolean isEnableStrictOrderBy() {
        return enableStrictOrderBy;
    }

    public void setEnableStrictOrderBy(boolean enableStrictOrderBy) {
        this.enableStrictOrderBy = enableStrictOrderBy;
    }

    public boolean getEnableArrayDistinctAfterAggOpt() {
        return enableArrayDistinctAfterAggOpt;
    }

    public int getIoTasksPerScanOperator() {
        return ioTasksPerScanOperator;
    }

    public long getConnectorMaxSplitSize() {
        return connectorMaxSplitSize;
    }

    public void setConnectorMaxSplitSize(long size) {
        connectorMaxSplitSize = size;
    }

    public long getConnectorHugeFileSize() {
        return connectorHugeFileSize;
    }

    public void setConnectorHugeFileSize(long size) {
        connectorHugeFileSize = size;
    }

    public boolean isEnableConnectorSplitIoTasks() {
        return enableConnectorSplitIoTasks;
    }

    public void setEnableConnectorSplitIoTasks(boolean v) {
        enableConnectorSplitIoTasks = v;
    }

    public boolean isEnablePredicateMoveAround() {
        return enablePredicateMoveAround;
    }

    public void setEnablePredicateMoveAround(boolean enablePredicateMoveAround) {
        this.enablePredicateMoveAround = enablePredicateMoveAround;
    }

    public boolean isEnableConstantExecuteInFE() {
        return enableConstantExecuteInFE;
    }

    public void setEnableConstantExecuteInFE(boolean enableConstantExecuteInFE) {
        this.enableConstantExecuteInFE = enableConstantExecuteInFE;
    }

    public int getLikePredicateConsolidateMin() {
        return likePredicateConsolidateMin;
    }

    public void setLikePredicateConsolidateMin(int value) {
        this.likePredicateConsolidateMin = value;
    }

    public String getCustomQueryId() {
        return customQueryId;
    }

    public void setCustomQueryId(String customQueryId) {
        this.customQueryId = customQueryId;
    }

    public String getCustomSessionName() {
        return customSessionName;
    }

    public void setCustomSessionName(String customSessionName) {
        this.customSessionName = customSessionName;
    }

    public int getConnectorRemoteFileAsyncQueueSize() {
        return connectorRemoteFileAsyncQueueSize;
    }

    public int getConnectorRemoteFileAsyncTaskSize() {
        return connectorRemoteFileAsyncTaskSize;
    }

    public boolean isEnablePlanAnalyzer() {
        return enablePlanAnalyzer;
    }

    public void setEnablePlanAnalyzer(boolean enablePlanAnalyzer) {
        this.enablePlanAnalyzer = enablePlanAnalyzer;
    }

    public boolean isEnablePlanAdvisor() {
        return enablePlanAdvisor;
    }

    public void setEnablePlanAdvisor(boolean enablePlanAdvisor) {
        this.enablePlanAdvisor = enablePlanAdvisor;
    }

    public boolean isEnablePlanAdvisorBlacklist() {
        return enablePlanAdvisorBlacklist;
    }

    public void setEnablePlanAdvisorBlacklist(boolean enablePlanAdvisorBlacklist) {
        this.enablePlanAdvisorBlacklist = enablePlanAdvisorBlacklist;
    }

    public boolean isEnableBoundedForcePreaggregation() {
        return enableBoundedForcePreaggregation;
    }

    public void setEnableBoundedForcePreaggregation(boolean enableBoundedForcePreaggregation) {
        this.enableBoundedForcePreaggregation = enableBoundedForcePreaggregation;
    }

    public void setCountDistinctImplementation(String countDistinctImplementation) {
        this.countDistinctImplementation = countDistinctImplementation;
    }

    public SessionVariableConstants.CountDistinctImplMode getCountDistinctImplementation() {
        return SessionVariableConstants.CountDistinctImplMode.parse(countDistinctImplementation);
    }

    public boolean isEnableCountDistinctRewriteByHllBitmap() {
        return enableCountDistinctRewriteByHllBitmap;
    }

    public void setEnableCountDistinctRewriteByHllBitmap(boolean enableCountDistinctRewriteByHllBitmap) {
        this.enableCountDistinctRewriteByHllBitmap = enableCountDistinctRewriteByHllBitmap;
    }

    public boolean isDisableGeneratedColumnRewrite() {
        return disableGeneratedColumnRewrite;
    }

    public boolean isEnableScanPredicateExprReuse() {
        return enableScanPredicateExprReuse;
    }

    public void setEnablePredicateExprReuse(boolean enablePredicateExprReuse) {
        this.enablePredicateExprReuse = enablePredicateExprReuse;
    }

    public boolean isEnablePredicateExprReuse() {
        return enablePredicateExprReuse;
    }

    public void setEnableShareJsonParse(boolean enableShareJsonParse) {
        this.enableShareJsonParse = enableShareJsonParse;
    }

    public boolean isEnableShareJsonParse() {
        return enableShareJsonParse;
    }

    public void setShareJsonParseMinExtractions(int shareJsonParseMinExtractions) {
        this.shareJsonParseMinExtractions = shareJsonParseMinExtractions;
    }

    public int getShareJsonParseMinExtractions() {
        return shareJsonParseMinExtractions;
    }

    public int getConnectorIncrementalScanRangeNumber() {
        return connectorIncrementalScanRangeSize;
    }

    public void setConnectorIncrementalScanRangeNumber(int v) {
        connectorIncrementalScanRangeSize = v;
    }

    public boolean isEnableConnectorIncrementalScanRanges() {
        return enableConnectorIncrementalScanRanges;
    }

    public boolean isEnableConnectorDeployScanRangesBackground() {
        return enableConnectorDeployScanRangesBackground;
    }

    public boolean isEnableConnectorAsyncListPartitions() {
        return enableConnectorAsyncListPartitions;
    }

    public void setEnableConnectorAsyncListPartitions(boolean v) {
        enableConnectorAsyncListPartitions = v;
    }

    public void setEnableConnectorIncrementalScanRanges(boolean v) {
        enableConnectorIncrementalScanRanges = v;
    }

    public boolean getEnablePushDownPreAggWithRank() {
        return enablePushDownPreAggWithRank;
    }

    public boolean isInsertLocalShuffleForWindowPreAgg() {
        return insertLocalShuffleForWindowPreAgg;
    }

    public boolean isEnableRewriteUnnestBitmapToArray() {
        return enableRewriteUnnestBitmapToArray;
    }

    public boolean isEnabledRewriteOrToUnionAllJoin() {
        return enabledRewriteOrToUnionAllJoin;
    }

    public void setEnabledRewriteOrToUnionAllJoin(boolean enabledRewriteOrToUnionAllJoin) {
        this.enabledRewriteOrToUnionAllJoin = enabledRewriteOrToUnionAllJoin;
    }

    public int getMaxOrToUnionAllPredicates() {
        return maxOrToUnionAllPredicates;
    }

    public void setMaxOrToUnionAllPredicates(int maxOrToUnionAllPredicates) {
        this.maxOrToUnionAllPredicates = maxOrToUnionAllPredicates;
    }

    public int getTopnFilterBackPressureMode() {
        return topnFilterBackPressureMode;
    }

    public void setTopnFilterBackPressureMode(int value) {
        this.topnFilterBackPressureMode = value;
    }

    public int getBackPressureMaxRounds() {
        return this.backPressureMaxRounds;
    }

    public void setBackPressureMaxRounds(int value) {
        this.backPressureMaxRounds = value;
    }

    public long getBackPressureThrottleTimeUpperBound() {
        return this.backPressureThrottleTimeUpperBound;
    }

    public void setBackPressureThrottleTimeUpperBound(long value) {
        this.backPressureThrottleTimeUpperBound = value;
    }

    public int getTopnFilterBackPressureIoTasks() {
        return this.topnFilterBackPressureIoTasks;
    }

    public boolean isEnableTopnFilterBackPressure() {
        return this.enableTopnFilterBackPressure;
    }

    public int getTopnBackPressureMaxRounds() {
        return this.topnBackPressureMaxRounds;
    }

    public long getTopnBackPressureNumRows() {
        return this.topnBackPressureNumRows;
    }

    public long getTopnBackPressureThrottleTimeMs() {
        return this.topnBackPressureThrottleTimeMs;
    }

    public long getTopnBackPressureThrottleTimeUpperBoundMs() {
        return this.topnBackPressureThrottleTimeUpperBoundMs;
    }

    public boolean isEnableDataCacheSharing() {
        return enableDataCacheSharing;
    }

    public void setEnableDataCacheSharing(boolean enableDataCacheSharing) {
        this.enableDataCacheSharing = enableDataCacheSharing;
    }

    public int getDataCacheSharingWorkPeriod() {
        return datacacheSharingWorkPeriod;
    }

    public void setDataCacheSharingWorkPeriod(int datacacheSharingWorkPeriod) {
        this.datacacheSharingWorkPeriod = datacacheSharingWorkPeriod;
    }

    public int getHistoricalNodesMinUpdateInterval() {
        return historicalNodesMinUpdateInterval;
    }

    public void setHistoricalNodesMinUpdateInterval(int historicalNodesMinUpdateInterval) {
        this.historicalNodesMinUpdateInterval = historicalNodesMinUpdateInterval;
    }

    public long getColumnViewConcatRowsLimit() {
        return columnViewConcatRowsLimit;
    }

    public void setColumnViewConcatRowsLimit(long value) {
        this.columnViewConcatRowsLimit = value;
    }

    public long getColumnViewConcatBytesLimit() {
        return columnViewConcatBytesLimit;
    }

    public void setColumnViewConcatBytesLimit(long value) {
        this.columnViewConcatBytesLimit = value;
    }

    public void setEnableDeferProjectAfterTopN(boolean enableDeferProjectAfterTopN) {
        this.enableDeferProjectAfterTopN = enableDeferProjectAfterTopN;
    }

    public boolean isEnableDeferProjectAfterTopN() {
        return enableDeferProjectAfterTopN;
    }

    public boolean isEnableSPMRewrite() {
        return enableSPMRewrite;
    }

    public void setEnableSPMRewrite(boolean enableSPMRewrite) {
        this.enableSPMRewrite = enableSPMRewrite;
    }

    public int getSemiJoinDeduplicateMode() {
        return semiJoinDeduplicateMode;
    }

    public void setSemiJoinDeduplicateMode(int semiJoinDeduplicateMode) {
        this.semiJoinDeduplicateMode = semiJoinDeduplicateMode;
    }

    public boolean isEnableInnerJoinToSemi() {
        return enableInnerJoinToSemi;
    }

    public void setEnableInnerJoinToSemi(boolean enableInnerJoinToSemi) {
        this.enableInnerJoinToSemi = enableInnerJoinToSemi;
    }

    public String getCboPushDownDistinct() {
        return cboPushDownDistinct;
    }

    public int getJoinReorderDrivingTableMaxElement() {
        return joinReorderDrivingTableMaxElement;
    }

    public boolean isEnableJoinReorderBeforeDeduplicate() {
        return enableJoinReorderBeforeDeduplicate;
    }

    public void setEnableJoinReorderBeforeDeduplicate(boolean enableJoinReorderBeforeDeduplicate) {
        this.enableJoinReorderBeforeDeduplicate = enableJoinReorderBeforeDeduplicate;
    }

    public int getSpmRewriteTimeoutMs() {
        return spmRewriteTimeoutMs;
    }

    public void setSpmRewriteTimeoutMs(int spmRewriteTimeoutMs) {
        this.spmRewriteTimeoutMs = spmRewriteTimeoutMs;
    }

    public void setEnableMultiCastLimitPushDown(boolean enableMultiCastLimitPushDown) {
        this.enableMultiCastLimitPushDown = enableMultiCastLimitPushDown;
    }

    public boolean isEnableMultiCastLimitPushDown() {
        return enableMultiCastLimitPushDown;
    }
    public boolean isEnableGlobalLateMaterialization() {
        return this.enableGlobalLateMaterialization;
    }

    public boolean isEnableGlobalLateMaterializationCostBased() {
        return enableGlobalLateMaterializationCostBased;
    }

    public void setEnableGlobalLateMaterializationCostBased(boolean enableGlobalLateMaterializationCostBased) {
        this.enableGlobalLateMaterializationCostBased = enableGlobalLateMaterializationCostBased;
    }

    public void setEnableGlobalLateMaterialization(boolean enableGlobalLateMaterialization) {
        this.enableGlobalLateMaterialization = enableGlobalLateMaterialization;
    }

    public void setGlobalLateMaterializeMaxFetchOps(int maxOpts) {
        this.globalLateMaterializeMaxFetchOps = maxOpts;
    }
    public int getGlobalLateMaterializeMaxFetchOps() {
        return globalLateMaterializeMaxFetchOps;
    }

    public void setGlobalLateMaterializeMaxLimit(int limit) {
        globalLateMaterializeMaxLimit = limit;
    }
    public int getGlobalLateMaterializeMaxLimit() {
        return globalLateMaterializeMaxLimit;
    }

    public boolean isEnableJSONV2Rewrite() {
        return cboJSONV2Rewrite;
    }

    public void setEnableJSONV2Rewrite(boolean enableJSONV2Rewrite) {
        this.cboJSONV2Rewrite = enableJSONV2Rewrite;
    }

    public boolean isEnableVariantPathRewrite() {
        return cboVariantPathRewrite;
    }

    public void setEnableVariantPathRewrite(boolean enableVariantPathRewrite) {
        this.cboVariantPathRewrite = enableVariantPathRewrite;
    }

    public boolean isEnableDecimalCastPrecisionCheck() {
        return enableDecimalCastPrecisionCheck;
    }

    public void setEnableDecimalCastPrecisionCheck(boolean enableDecimalCastPrecisionCheck) {
        this.enableDecimalCastPrecisionCheck = enableDecimalCastPrecisionCheck;
    }

    public boolean isEnableDropTableCheckMvDependency() {
        return enableDropTableCheckMvDependency;
    }

    public void setEnableDropTableCheckMvDependency(boolean enableDropTableCheckMvDependency) {
        this.enableDropTableCheckMvDependency = enableDropTableCheckMvDependency;
    }

    public boolean isEnableJSONV2DictOpt() {
        return cboJSONV2DictOpt;
    }

    public void setEnableJSONV2DictOpt(boolean value) {
        this.cboJSONV2DictOpt = value;
    }

    public void setEnableFullSortUseGermanString(boolean value) {
        this.enableFullSortUseGermanString = value;
    }

    public boolean isEnableFullSortUseGermanString() {
        return this.enableFullSortUseGermanString;
    }

    public boolean isEnableInsertSelectExternalAutoRefresh() {
        return enableInsertSelectExternalAutoRefresh;
    }

    public void setEnableInsertSelectExternalAutoRefresh(boolean enableInsertSelectExternalAutoRefresh) {
        this.enableInsertSelectExternalAutoRefresh = enableInsertSelectExternalAutoRefresh;
    }

    public void setEnablePredicateColLateMaterialize(boolean enablePredicateColLateMaterialize) {
        this.enablePredicateColLateMaterialize = enablePredicateColLateMaterialize;
    }

    public boolean isEnablePredicateColLateMaterialize() {
        return enablePredicateColLateMaterialize;
    }

    public void setPushDownHeavyExprs(boolean flag) {
        this.pushDownHeavyExprs = flag;
    }

    public boolean isPushDownHeavyExprs() {
        return this.pushDownHeavyExprs;
    }

    public void setEnablePreAggTopNPushDown(int  topNPushDownAggMode) {
        this.topNPushDownAggMode = topNPushDownAggMode;
    }

    public int getTopNPushDownAggMode() {
        return topNPushDownAggMode;
    }

    public void setEnableLabeledColumnStatisticOutput(boolean flag) {
        this.enableLabeledColumnStatisticOutput = flag;
    }

    public boolean isEnableLabeledColumnStatisticOutput() {
        return this.enableLabeledColumnStatisticOutput;
    }

    public void setMcvRowPercentagePropagationThreshold(double mcvRowPercentagePropagationThreshold) {
        this.mcvRowPercentagePropagationThreshold = mcvRowPercentagePropagationThreshold;
    }

    public double getMcvRowPercentagePropagationThreshold() {
        return mcvRowPercentagePropagationThreshold;
    }

    // Serialize to thrift object
    // used for rest api
    public TQueryOptions toThrift() {
        TQueryOptions tResult = new TQueryOptions();
        tResult.setCatalog(catalog);
        tResult.setMem_limit(maxExecMemByte);
        tResult.setQuery_mem_limit(queryMemLimit);
        tResult.setSql_dialect(sqlDialect.toLowerCase());

        // Avoid integer overflow
        tResult.setQuery_timeout(Math.min(Integer.MAX_VALUE / 1000, queryTimeoutS));
        if (enablePhasedScheduler) {
            tResult.setQuery_delivery_timeout(tResult.getQuery_timeout());
        } else {
            tResult.setQuery_delivery_timeout(Math.min(Integer.MAX_VALUE / 1000, queryDeliveryTimeoutS));
        }
        tResult.setEnable_profile(enableProfile);
        tResult.setBinary_encoding_format(BinaryEncodingFormat.fromString(binaryEncodingFormat).thriftValue());
        tResult.setBinary_encoding_level(BinaryEncodingLevel.fromString(binaryEncodingLevel).thriftValue());
        tResult.setBig_query_profile_threshold(TimeValue.parseTimeValue(bigQueryProfileThreshold).getMillis());
        tResult.setBig_query_profile_threshold_unit(TTimeUnit.MILLISECOND);
        tResult.setRuntime_profile_report_interval(runtimeProfileReportInterval);
        tResult.setBatch_size(chunkSize);
        tResult.setLoad_mem_limit(loadMemLimit);
        tResult.setEnable_full_sort_use_german_string(enableFullSortUseGermanString);
        if (maxScanKeyNum > -1) {
            tResult.setMax_scan_key_num(maxScanKeyNum);
        }
        if (maxPushdownConditionsPerColumn > -1) {
            tResult.setMax_pushdown_conditions_per_column(maxPushdownConditionsPerColumn);
        }

        if (SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_ERROR_IF_OVERFLOW)) {
            tResult.setOverflow_mode(TOverflowMode.REPORT_ERROR);
        }
        if (SqlModeHelper.check(sqlMode, SqlModeHelper.MODE_ERROR_FOR_DIVISION_BY_ZERO)) {
            tResult.setError_for_division_by_zero(true);
        }

        tResult.setEnable_cache_udaf(enableCacheUdaf);
        tResult.setEnable_spill(enableSpill);
        if (enableSpill) {
            TSpillOptions spillOptions = new TSpillOptions();
            spillOptions.setSpill_mem_table_size(spillMemTableSize);
            spillOptions.setSpill_mem_table_num(spillMemTableNum);
            spillOptions.setSpill_mem_limit_threshold(spillMemLimitThreshold);
            spillOptions.setSpill_operator_min_bytes(spillOperatorMinBytes);
            spillOptions.setSpill_operator_max_bytes(spillOperatorMaxBytes);
            spillOptions.setSpill_revocable_max_bytes(spillRevocableMaxBytes);
            spillOptions.setSpill_encode_level(spillEncodeLevel);
            spillOptions.setSpillable_operator_mask(spillableOperatorMask);
            spillOptions.setEnable_agg_spill_preaggregation(enableAggSpillPreaggregation);
            spillOptions.setSpill_partitionwise_agg(spillPartitionWiseAgg);
            spillOptions.setSpill_partitionwise_agg_partition_num(spillPartitionWiseAggPartitionNum);
            spillOptions.setSpill_partitionwise_agg_skew_elimination(spillPartitionWiseAggSkewElimination);
            spillOptions.setSpill_enable_direct_io(spillEnableDirectIO);
            spillOptions.setSpill_rand_ratio(spillRandRatio);
            spillOptions.setSpill_enable_compaction(spillEnableCompaction);
            spillOptions.setSpill_mode(TSpillMode.valueOf(spillMode.toUpperCase()));
            spillOptions.setEnable_spill_buffer_read(enableSpillBufferRead);
            spillOptions.setMax_spill_read_buffer_bytes_per_driver(maxSpillReadBufferBytesPerDriver);
            if (enableSpillToRemoteStorage && !spillStorageVolume.isEmpty()) {
                // find storage volume config
                GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
                StorageVolumeMgr storageVolumeMgr = globalStateMgr.getStorageVolumeMgr();
                StorageVolume sv = storageVolumeMgr.getStorageVolumeByName(spillStorageVolume);
                if (sv != null) {
                    spillOptions.setEnable_spill_to_remote_storage(true);
                    TSpillToRemoteStorageOptions options = new TSpillToRemoteStorageOptions();
                    options.setRemote_storage_paths(sv.getLocations());
                    TCloudConfiguration tCloudConfiguration = new TCloudConfiguration();
                    sv.getCloudConfiguration().toThrift(tCloudConfiguration);
                    options.setRemote_storage_conf(tCloudConfiguration);
                    options.setDisable_spill_to_local_disk(disableSpillToLocalDisk);
                    spillOptions.setSpill_to_remote_storage_options(options);
                }
            }
            tResult.setSpill_options(spillOptions);
        }

        // Compression Type
        TCompressionType compressionType = CompressionUtils.findTCompressionByName(transmissionCompressionType);
        if (compressionType != null) {
            tResult.setTransmission_compression_type(compressionType);
        }

        tResult.setTransmission_encode_level(transmissionEncodeLevel);
        tResult.setGroup_concat_max_len(groupConcatMaxLen);
        tResult.setMax_array_length(maxArrayLength);
        tResult.setRpc_http_min_size(rpcHttpMinSize);
        tResult.setInterleaving_group_size(interleavingGroupSize);
        tResult.setEnable_predicate_col_late_materialize(enablePredicateColLateMaterialize);

        TCompressionType loadCompressionType =
                CompressionUtils.findTCompressionByName(loadTransmissionCompressionType);
        if (loadCompressionType != null) {
            tResult.setLoad_transmission_compression_type(loadCompressionType);
        }

        // Propagate log_rejected_record_num so INSERT (and any path using
        // context.getSessionVariable().toThrift()) can emit rejected records
        // to _statistics_.rejected_records. Without this, the BE writer stays
        // disabled because log_rejected_record_num defaults to 0. Only
        // forward when the user has set a non-default value so existing
        // tests that assert the field is unset on default sessions stay
        // correct, and broker-load / stream-load paths that inject their own
        // value keep winning the last-writer race.
        if (logRejectedRecordNum != 0) {
            tResult.setLog_rejected_record_num(logRejectedRecordNum);
        }

        tResult.setRuntime_join_filter_pushdown_limit(runtimeJoinFilterPushDownLimit);
        tResult.setGlobal_runtime_filter_build_max_size(globalRuntimeFilterBuildMaxSize);
        tResult.setRuntime_filter_wait_timeout_ms(globalRuntimeFilterWaitTimeout);
        tResult.setRuntime_filter_send_timeout_ms(globalRuntimeFilterRpcTimeout);
        tResult.setRuntime_filter_scan_wait_time_ms(runtimeFilterScanWaitTime);
        tResult.setRuntime_filter_rpc_http_min_size(globalRuntimeFilterRpcHttpMinSize);
        tResult.setEnable_join_runtime_filter_pushdown(enableJoinRuntimeFilterPushDown);
        tResult.setEnable_join_runtime_bitset_filter(enableJoinRuntimeBitsetFilter);
        tResult.setLower_upper_support_utf8(lowerUpperSupportUTF8);
        tResult.setNgram_search_support_utf8(ngramSearchSupportUTF8);
        tResult.setEnable_global_late_materialization(enableGlobalLateMaterialization);
        tResult.setPipeline_dop(pipelineDop);
        if (pipelineProfileLevel == 2) {
            tResult.setPipeline_profile_level(TPipelineProfileLevel.DETAIL);
        } else {
            tResult.setPipeline_profile_level(TPipelineProfileLevel.MERGE);
        }

        if (RunMode.isSharedDataMode()) {
            tResult.setEnable_tablet_internal_parallel(enableLakeTabletInternalParallel);
        } else {
            tResult.setEnable_tablet_internal_parallel(enableTabletInternalParallel);
        }
        tResult.setLake_tablet_internal_parallel_skew_split_ratio(lakeTabletInternalParallelSkewSplitRatio);

        tResult.setTablet_internal_parallel_mode(
                TTabletInternalParallelMode.valueOf(tabletInternalParallelMode.toUpperCase()));
        tResult.setEnable_query_debug_trace(enableQueryDebugTrace);
        tResult.setEnable_pipeline_query_statistic(true);
        tResult.setRuntime_filter_early_return_selectivity(runtimeFilterEarlyReturnSelectivity);

        tResult.setAllow_throw_exception((sqlMode & SqlModeHelper.MODE_ALLOW_THROW_EXCEPTION) != 0);

        tResult.setEnable_scan_datacache(enableScanDataCache);
        tResult.setEnable_populate_datacache(enablePopulateDataCache);
        tResult.setEnable_datacache_async_populate_mode(enableDataCacheAsyncPopulateMode);
        tResult.setEnable_datacache_io_adaptor(enableDataCacheIOAdaptor);
        tResult.setDatacache_evict_probability(datacacheEvictProbability);
        tResult.setDatacache_priority(datacachePriority);
        tResult.setDatacache_ttl_seconds(datacacheTTLSeconds);
        tResult.setEnable_cache_select(enableCacheSelect);
        tResult.setEnable_file_metacache(enableFileMetaCache);
        tResult.setEnable_file_pagecache(enableFilePageCache);
        tResult.setHudi_mor_force_jni_reader(hudiMORForceJNIReader);
        tResult.setIo_tasks_per_scan_operator(ioTasksPerScanOperator);
        tResult.setConnector_io_tasks_per_scan_operator(connectorIoTasksPerScanOperator);
        tResult.setTopn_filter_back_pressure_io_tasks(topnFilterBackPressureIoTasks);
        tResult.setEnable_topn_filter_back_pressure(enableTopnFilterBackPressure);
        tResult.setTopn_back_pressure_max_rounds(topnBackPressureMaxRounds);
        tResult.setTopn_back_pressure_num_rows(topnBackPressureNumRows);
        tResult.setTopn_back_pressure_throttle_time_ms(topnBackPressureThrottleTimeMs);
        tResult.setTopn_back_pressure_throttle_time_upper_bound_ms(topnBackPressureThrottleTimeUpperBoundMs);
        tResult.setEnable_dynamic_prune_scan_range(enableDynamicPruneScanRange);
        tResult.setUse_page_cache(usePageCache);

        tResult.setEnable_connector_adaptive_io_tasks(enableConnectorAdaptiveIoTasks);
        tResult.setEnable_connector_split_io_tasks(enableConnectorSplitIoTasks);
        tResult.setConnector_io_tasks_slow_io_latency_ms(connectorIoTasksSlowIoLatency);
        tResult.setConnector_scan_use_query_mem_ratio(connectorScanUseQueryMemRatio);
        tResult.setScan_use_query_mem_ratio(scanUseQueryMemRatio);
        tResult.setAnn_params(getAnnParams());
        tResult.setPq_refine_factor(pqRefineFactor);
        tResult.setK_factor(kFactor);
        tResult.setEnable_collect_table_level_scan_stats(enableCollectTableLevelScanStats);
        tResult.setEnable_pipeline_level_shuffle(enablePipelineLevelShuffle);
        tResult.setEnable_exchange_sink_buffer_flush(enableExchangeSinkBufferFlush);
        tResult.setEnable_sleep_function(enableSleepFunction);
        tResult.setExchange_hash_function_version(exchangeHashFunctionVersion);
        tResult.setEnable_hyperscan_vec(enableHyperscanVec);
        tResult.setJit_level(jitLevel);
        tResult.setEnable_result_sink_accumulate(enableResultSinkAccumulate);
        tResult.setEnable_connector_sink_writer_scaling(enableConnectorSinkWriterScaling);
        tResult.setEnable_connector_sink_skew_rebalance_backpressure(enableConnectorSinkSkewRebalanceBackpressure);
        tResult.setEnable_wait_dependent_event(enableWaitDependentEvent);
        tResult.setConnector_max_split_size(connectorMaxSplitSize);
        tResult.setOrc_use_column_names(orcUseColumnNames);
        tResult.setEnable_pipeline_event_scheduler(enablePipelineEventScheduler);
        tResult.setEnable_parquet_reader_bloom_filter(enableParquetReaderBloomFilter);
        tResult.setEnable_parquet_reader_page_index(enableParquetReaderPageIndex);
        tResult.setColumn_view_concat_rows_limit(columnViewConcatRowsLimit);
        tResult.setColumn_view_concat_bytes_limit(columnViewConcatRowsLimit);
        tResult.setEnable_hash_join_range_direct_mapping_opt(enableHashJoinRangeDirectMappingOpt);
        tResult.setEnable_hash_join_linear_chained_opt(enableHashJoinLinearChainedOpt);
        tResult.setEnable_hash_join_serialize_fixed_size_string(enableHashJoinSerializeFixedSizeString);

        // http_request function SSL verification (admin-enforced setting from Config)
        tResult.setHttp_request_ssl_verification_required(Config.http_request_ssl_verification_required);

        // http_request function SSRF protection settings (admin-enforced from Config)
        tResult.setHttp_request_security_level(Config.http_request_security_level);
        tResult.setHttp_request_ip_allowlist(Config.http_request_ip_allowlist);
        tResult.setHttp_request_host_allowlist_regexp(Config.http_request_host_allowlist_regexp);
        tResult.setHttp_request_allow_private_in_allowlist(Config.http_request_allow_private_in_allowlist);

        return tResult;
    }

    public String getJsonString() throws IOException {
        JSONObject root = new JSONObject();
        try {
            for (Field field : SessionVariable.class.getDeclaredFields()) {
                VarAttr attr = field.getAnnotation(VarAttr.class);
                if (attr == null) {
                    continue;
                }
                switch (field.getType().getSimpleName()) {
                    case "boolean":
                    case "int":
                    case "long":
                    case "float":
                    case "double":
                    case "String":
                        root.put(attr.name(), field.get(this));
                        break;
                    default:
                        // Unsupported type variable.
                        throw new IOException("invalid type: " + field.getType().getSimpleName());
                }
            }
        } catch (Exception e) {
            throw new IOException("failed to write session variable: " + e.getMessage());
        }
        return root.toString();
    }

    private void readFromJson(DataInput in) throws IOException {
        String json = Text.readString(in);
        replayFromJson(json);
    }

    public void replayFromJson(String json) throws IOException {
        JSONObject root = new JSONObject(json);
        try {
            for (Field field : SessionVariable.class.getDeclaredFields()) {
                VarAttr attr = field.getAnnotation(VarAttr.class);
                if (attr == null) {
                    continue;
                }

                String key = attr.name();
                if (!root.has(key) && !attr.alias().isEmpty() && root.has(attr.alias())) {
                    key = attr.alias();
                }
                if (!root.has(key)) {
                    continue;
                }
                // Do not restore the session_only variable
                if ((attr.flag() & VariableMgr.SESSION_ONLY) != 0) {
                    continue;
                }

                switch (field.getType().getSimpleName()) {
                    case "boolean":
                        field.set(this, root.getBoolean(key));
                        break;
                    case "int":
                        field.set(this, root.getInt(key));
                        break;
                    case "long":
                        field.set(this, root.getLong(key));
                        break;
                    case "float":
                        field.set(this, root.getFloat(key));
                        break;
                    case "double":
                        field.set(this, root.getDouble(key));
                        break;
                    case "String":
                        field.set(this, root.getString(key));
                        break;
                    default:
                        // Unsupported type variable.
                        throw new IOException("invalid type: " + field.getType().getSimpleName());
                }
            }
        } catch (Exception e) {
            LOG.warn("failed to read session variable: {}", e.getMessage());
        }
    }

    public Map<String, NonDefaultValue> getNonDefaultVariables() {
        Map<String, NonDefaultValue> nonDefaultVariables = Maps.newHashMap();
        Class<SessionVariable> clazz = SessionVariable.class;
        Field[] fields = clazz.getDeclaredFields();
        try {
            for (Field field : fields) {
                VarAttr varAttr = field.getAnnotation(VarAttr.class);
                if (varAttr == null) {
                    continue;
                }
                field.setAccessible(true);

                Object defaultValue = field.get(DEFAULT_SESSION_VARIABLE);
                Object actualValue = field.get(this);
                if (!Objects.equals(defaultValue, actualValue)) {
                    nonDefaultVariables.put(varAttr.name(), new NonDefaultValue(defaultValue, actualValue));
                }
            }
        } catch (IllegalAccessException e) {
            LOG.warn("failed to get non default variables", e);
        }
        return nonDefaultVariables;
    }

    public String getNonDefaultVariablesJson() {
        return GSON.toJson(getNonDefaultVariables());
    }

    public static final class NonDefaultValue {
        public final Object defaultValue;
        public final Object actualValue;

        public NonDefaultValue(Object defaultValue, Object actualValue) {
            this.defaultValue = defaultValue;
            this.actualValue = actualValue;
        }

        public static Map<String, NonDefaultValue> parseFrom(String content) {
            return GSON.fromJson(content, new TypeToken<Map<String, NonDefaultValue>>() {
            }.getType());
        }
    }

    @Override
    public SessionVariable clone() {
        try {
            return (SessionVariable) super.clone();
        } catch (CloneNotSupportedException e) {
            throw new RuntimeException(e);
        }
    }

    public boolean isEnableDynamicPruneScanRange() {
        return enableDynamicPruneScanRange;
    }

    public boolean isEnableIcebergParallelScanPlanning() {
        return enableIcebergParallelScanPlanning;
    }

    public void setEnableIcebergParallelScanPlanning(boolean enableIcebergParallelScanPlanning) {
        this.enableIcebergParallelScanPlanning = enableIcebergParallelScanPlanning;
    }

    public boolean isEnableRuntimeFilterScanRangePruning() {
        return enableRuntimeFilterScanRangePruning;
    }

    public void setEnableRuntimeFilterScanRangePruning(boolean enableRuntimeFilterScanRangePruning) {
        this.enableRuntimeFilterScanRangePruning = enableRuntimeFilterScanRangePruning;
    }
}
