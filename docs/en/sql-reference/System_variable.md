---
displayed_sidebar: docs
keywords: ['session variable']
description: "StarRocks provides many system variables that can be set and modified to suit your requirements."
products: [oss, enterprise, cloud, anywhere]
---

# System variables


StarRocks provides many system variables that can be set and modified to suit your requirements. This section describes the variables supported by StarRocks. You can view the settings of these variables by running the [SHOW VARIABLES](sql-statements/cluster-management/config_vars/SHOW_VARIABLES.md) command on your MySQL client. You can also use the [SET](sql-statements/cluster-management/config_vars/SET.md) command to dynamically set or modify variables. You can make these variables take effect globally on the entire system, only in the current session, or only in a single query statement.

The variables in StarRocks refer to the variable sets in MySQL, but **some variables are only compatible with the MySQL client protocol and do not function on the MySQL database**.

> **NOTE**
>
> Any user has the privilege to run SHOW VARIABLES and make a variable take effect at session level. However, only users with the SYSTEM-level OPERATE privilege can make a variable take effect globally. Globally effective variables take effect on the current session and all the future sessions, but not on other existing sessions.

## Variable hierarchy and types

StarRocks supports three types (levels) of variables: global variables, session variables, and `SET_VAR` hints. Their hierarchical relationship is as follows:

* Global variables take effect on global level, and can be overridden by session variables and `SET_VAR` hints.
* Session variables take effect only on the current session, and can be overridden by `SET_VAR` hints.
* `SET_VAR` hints take effect only on the current query statement.

## View variables

You can view all or some variables by using `SHOW VARIABLES [LIKE 'xxx']`. Example:

```SQL
-- Show all variables in the system.
SHOW VARIABLES;

-- Show variables that match a certain pattern.
SHOW VARIABLES LIKE '%time_zone%';
```

## Set variables

### Set variables globally or for a single session

You can set variables to take effect **globally** or **only on the current session**. When set to global, the new value will be used by the current session and all the future sessions, while other existing sessions still use the original value until you run [REFRESH CONNECTIONS](sql-statements/cluster-management/config_vars/REFRESH_CONNECTIONS.md). Variables that only take effect globally (listed below) are an exception: a new value takes effect on all sessions at once. When set to "current session only", the variable will only take effect on the current session.

A variable set by `SET <var_name> = xxx;` only takes effect for the current session. Example:

```SQL
SET query_mem_limit = 137438953472;

SET forward_to_master = true;

SET time_zone = "Asia/Shanghai";
```

A variable set by `SET GLOBAL <var_name> = xxx;` takes effect globally. Example:

```SQL
SET GLOBAL query_mem_limit = 137438953472;
```

The following variables only take effect globally. They cannot take effect for a single session, which means you must use `SET GLOBAL <var_name> = xxx;` for these variables. If you try to set such a variable for a single session (`SET <var_name> = xxx;`), an error is returned.

* activate_all_roles_on_login
* character_set_database
* cngroup_low_watermark_cpu_used_permille
* cngroup_low_watermark_running_query_count
* cngroup_resource_usage_fresh_ratio
* cngroup_schedule_mode
* default_rowset_type
* enable_reduce_cast_varchar_expr_sync_type
* enable_reduce_cast_varchar_length_inheritance
* enable_group_level_query_queue
* enable_query_history
* enable_query_queue_load
* enable_query_queue_select
* enable_query_queue_statistic
* enable_table_name_case_insensitive
* enable_tde
* init_connect
* language
* license
* lower_case_table_names
* performance_schema
* query_cache_size
* query_history_keep_seconds
* query_history_load_interval_seconds
* query_queue_concurrency_limit
* query_queue_cpu_used_permille_limit
* query_queue_driver_high_water
* query_queue_driver_low_water
* query_queue_fresh_resource_usage_interval_ms
* query_queue_max_queued_queries
* query_queue_mem_used_pct_limit
* query_queue_pending_timeout_second
* system_time_zone
* version
* version_comment


In addition, variable settings also support constant expressions, such as:

```SQL
SET query_mem_limit = 10 * 1024 * 1024 * 1024;
```

 ```SQL
SET forward_to_master = concat('tr', 'u', 'e');
```

### Set variables in a single query statement

In some scenarios, you may need to set variables specifically for certain queries. By using the `SET_VAR` hint, you can set session variables that will take effect only within a single statement.

StarRocks supports using `SET_VAR` in the following statements;

- SELECT
- INSERT (from v3.1.12 and v3.2.0 onwards)
- UPDATE (from v3.1.12 and v3.2.0 onwards)
- DELETE (from v3.1.12 and v3.2.0 onwards)

`SET_VAR` can only be placed after the above keywords and enclosed in `/*+...*/`.

Example:

```sql
SELECT /*+ SET_VAR(query_mem_limit = 8589934592) */ name FROM people ORDER BY name;

SELECT /*+ SET_VAR(query_timeout = 1) */ sleep(3);

UPDATE /*+ SET_VAR(insert_timeout=100) */ tbl SET c1 = 2 WHERE c1 = 1;

DELETE /*+ SET_VAR(query_mem_limit = 8589934592) */
FROM my_table PARTITION p1
WHERE k1 = 3;

INSERT /*+ SET_VAR(insert_timeout = 86400) */
INTO insert_wiki_edit
    SELECT * FROM FILES(
        "path" = "s3://inserttest/parquet/insert_wiki_edit_append.parquet",
        "format" = "parquet",
        "aws.s3.access_key" = "XXXXXXXXXX",
        "aws.s3.secret_key" = "YYYYYYYYYY",
        "aws.s3.region" = "us-west-2"
);
```

You can also set multiple variables in a single statement. Example:

```sql
SELECT /*+ SET_VAR
  (
  query_mem_limit = 515396075520,
  query_timeout=86400,
  batch_size=4096,
  parallel_fragment_exec_instance_num=32
  )
  */ * FROM TABLE;
```

### Set variables as user properties

You can set session variables as user properties using the [ALTER USER](./sql-statements/account-management/ALTER_USER.md). This feature is supported from v3.3.3.

Example:

```SQL
-- Set the session variable `query_timeout` to `600` for the user jack.
ALTER USER 'jack' SET PROPERTIES ('session.query_timeout' = '600');
```

## Descriptions of variables

The variables are described **in alphabetical order**. Variables with the `global` label can only take effect globally. Other variables can take effect either globally or for a single session.

### activate_all_roles_on_login (global)

* **Description**: Whether to enable all roles (including default roles and granted roles) for a StarRocks user when the user connects to the StarRocks cluster.
  * If enabled (`true`), all roles of the user are activated at user login. This takes precedence over the roles set by [SET DEFAULT ROLE](sql-statements/account-management/SET_DEFAULT_ROLE.md).
  * If disabled (`false`), the roles set by SET DEFAULT ROLE are activated.
* **Default**: false
* **Introduced in**: v3.0

If you want to activate the roles assigned to you in a session, use the [SET ROLE](sql-statements/account-management/SET_DEFAULT_ROLE.md) command.

### ai_topn_pushdown_max_global_limit

* **Description**: The largest SQL `LIMIT` that uses a global candidate TopN below an eligible AI projection. Larger limits use local candidate TopN pruning per fragment instance. `0` selects local-only pruning; it does not disable the optimization.
* **Default**: 1000
* **Data type**: long
* **Range**: [0, 9223372036854775807]
* **Scope**: Session, Global
* **Introduced in**: v4.2.0

Supports `SET`, `SET GLOBAL`, and statement-level `SET_VAR` hints without restarting. For strategy details and examples, see [Reducing AI input rows](sql-functions/ai-functions/ai_functions.mdx#reducing-ai-input-rows).

### ann_params

* **Description**: Specifies query-time parameters for approximate nearest neighbor (ANN) vector index searches. The value is a JSON object string whose keys and values are strings. HNSW supports `efsearch`; IVFPQ supports `nprobe`, `max_codes`, `scan_table_threshold`, `polysemous_ht`, and `range_search_confidence`. You can set the variable for a session or a single statement, for example `SET ann_params = '{"efsearch":"256"}'` or `SET_VAR (ann_params='{"efsearch":"256"}')`.
* **Default**: `""`
* **Data type**: String
* **Scope**: Session

### array_agg_low_cardinality_optimize

* **Description**: Whether to apply low-cardinality (dictionary-based) optimization to [`array_agg`](sql-functions/array-functions/array_agg.md) on low-cardinality string columns. Takes effect only when `array_low_cardinality_optimize` and `struct_low_cardinality_optimize` are also `true`.
* **Default**: true
* **Data type**: Boolean
* **Introduced in**: v4.2.0

### array_low_cardinality_optimize

* **Scope**: Session
* **Description**: Controls whether the optimizer will consider `ARRAY<VARCHAR>` columns for low-cardinality (dictionary-based) decoding and related optimizations. When enabled, the optimizer's low-cardinality rules (for example, `DecodeCollector`) may define dictionary columns and apply dictionary decoding to expressions whose type is VARCHAR or `ARRAY<VARCHAR>`. When disabled, only scalar VARCHAR columns are eligible and `ARRAY<VARCHAR>` types are ignored by those low-cardinality optimizations.
* **Default**: true
* **Data Type**: boolean
* **Introduced in**: v3.3.0, v3.4.0, v3.5.0

### authentication_policy

* **Scope**: Session
* **Description**: Session-level variable that holds the raw authentication policy string (kept for MySQL 8.0 compatibility). It is declared and stored on the FE as part of the session state and exposed under the name `authentication_policy`. In the current codebase snapshot the value is stored as an opaque comma-separated string and there is no other usage or internal parsing of this field in FE (it is not referenced elsewhere). It is related to the `default_authentication_plugin` session variable: `authentication_policy` represents per-session authentication policy data while `default_authentication_plugin` indicates the default authentication plugin. Administrators or clients can set this variable per session (for example with `SET authentication_policy = '...'`) to preserve compatibility with MySQL clients or tooling.
* **Default**: `*,,`
* **Data Type**: String
* **Introduced in**: -

### binary_encoding_format

* **Scope**: Session
* **Description**: Controls how `BINARY` / `VARBINARY` values are encoded when StarRocks serializes MySQL text results. Valid values are `raw`, `hex`, and `base64`. The default is `hex`. This variable works together with `binary_encoding_level`. MySQL clients can already handle top-level binary values, but nested binary values inside `ARRAY`, `MAP`, or `STRUCT` are returned through JSON-like strings, so they may need extra encoding to stay printable and well-formed. Set this variable to `base64` if you prefer a denser printable representation, or `raw` to disable extra encoding entirely.
* **Default**: `hex`
* **Data Type**: String
* **Introduced in**: v4.1

### binary_encoding_level

* **Scope**: Session
* **Description**: Controls which binary values are encoded for MySQL text results. Valid values are `nested` and `all`. The default is `nested`, which preserves historical behavior for top-level binary columns while still encoding nested binary values inside `ARRAY`, `MAP`, or `STRUCT`, where the result is rendered as a JSON-like string. Set this variable to `all` if your team wants a uniform convention and prefers top-level binary values to be encoded as well. If `binary_encoding_format = raw`, no additional binary encoding is applied even when this variable is set to `nested` or `all`, which may make nested output less readable.
* **Default**: `nested`
* **Data Type**: String
* **Introduced in**: v4.1

### auto_increment_increment

Used for MySQL client compatibility. No practical usage.

### avro_use_jni_reader

* **Scope**: Session
* **Description**: Controls whether StarRocks uses the JNI-based Avro reader when scanning Avro data from external catalogs such as Hive. When enabled (`true`), StarRocks uses the JNI reader. When disabled (`false`), StarRocks uses the native Avro reader. This option is mainly used as a compatibility fallback. Because the default value is `false`, StarRocks uses the native Avro reader by default.

  Current notes:
  - The native Avro reader and the JNI reader are now aligned for `CHAR(n)` semantics. See [#73579](https://github.com/StarRocks/starrocks/pull/73579) for the alignment change, so the native and JNI behaviors are currently consistent on this point.
  - The native Avro reader currently supports only `null`, `deflate`, and `snappy`, and does not support other codecs such as `bzip2`. If you need to process a codec that is unsupported by the native reader, manually enable the JNI reader.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v4.1.1

### big_query_profile_threshold

* **Description**: Used to set the threshold for big queries. When the session variable `enable_profile` is set to `false` and the amount of time taken by a query exceeds the threshold specified by the variable `big_query_profile_threshold`, a profile is generated for that query.

  Note: In versions v3.1.5 to v3.1.7, as well as v3.2.0 to v3.2.2, we introduced the `big_query_profile_second_threshold` for setting the threshold for big queries. In versions v3.1.8, v3.2.3, and subsequent releases, this parameter has been replaced by `big_query_profile_threshold` to offer more flexible configuration options.
* **Default**: `30s` from v3.3.12, v3.4.2, and v3.5.0 onwards. `0` in earlier versions, which disables this feature.
* **Unit**: Specified in the value with a time unit, for example, `30s`, `500ms`, or `1m`.
* **Data type**: String
* **Introduced in**: v3.1

### blacklist_backup_routing

* **Scope**: Session
* **Description**: In shared-data mode, if the compute node the plan prefers for a scan is not among the workers available to the current query (for example, the node is down or appears on the host blocklist), the planner must choose a backup compute node. This variable sets how that backup is chosen among eligible nodes (other than the primary). `RANDOM` samples uniformly at random from the eligible set. `CIRCULAR` walks the sorted compute node id ring from the primary and takes the first eligible node (deterministic). `TABLET_HASH` takes the eligible node with the highest hash of the tablet and the node (rendezvous hashing): the tablets of an unavailable node spread evenly over the other nodes, while each tablet keeps going to the same backup across queries, so its data is cached on only one backup node. For a colocated scan, the hash uses the colocation group and the bucket instead of the tablet, so every table in the group sends the same bucket to the same backup. FEs choose the same backup for a tablet as long as they see the same set of eligible nodes. The variable also applies when a load (for example, `INSERT`) writes to a tablet whose compute node is unavailable. Which nodes are eligible for backup also depends on `skip_black_list`: by default, nodes on the host blocklist are excluded; if `skip_black_list` is `true`, a node that is on the blocklist may still be chosen as a backup when it is otherwise available (for example, alive and in the warehouse). The default value is changed from `CIRCULAR` to `TABLET_HASH` in v4.2.0.
* **Default**: `TABLET_HASH` (versions earlier than v4.2.0: `CIRCULAR`)
* **Data type**: String
* **Valid values**: `CIRCULAR`, `RANDOM`, `TABLET_HASH`
* **Introduced in**: v4.1.1

### broadcast_mem_exceeded_penalty_factor

* **Description**: Multiplier for broadcast CPU, memory, and network costs when the estimated build-side size per BE/CN exceeds the broadcast memory threshold. Set to `1.0` to disable this penalty.
* **Scope**: Session, Global
* **Default**: `1000.0`
* **Data Type**: Double
* **Valid Values**: Finite numbers in `[1.0, 1000000.0]`. Values outside this range, non-numeric values, `NaN`, and infinity are rejected.
* **Introduced in**: v4.2.0

You can use `SET`, `SET GLOBAL`, or a statement-level `SET_VAR` hint. For example:

```sql
SET broadcast_mem_exceeded_penalty_factor = 10.0;
SET GLOBAL broadcast_mem_exceeded_penalty_factor = 10.0;
```

### broadcast_mem_threshold

* **Description**: Sets the estimated build-side size threshold above which the optimizer penalizes broadcast plans. The threshold applies to the estimated bytes sent to each backend. An estimate equal to the threshold receives no penalty. This is an optimizer threshold, not a runtime memory limit. It is independent of `exec_mem_limit`; `broadcast_row_limit` still controls the row-count check for broadcast selection. Setting this variable to `0` penalizes every broadcast with a positive estimated size.
* **Scope**: Session, Global
* **Default**: `2147483648` (2 GiB)
* **Unit**: Byte
* **Data Type**: long
* **Valid Values**: [0, 9223372036854775807]
* **Introduced in**: v4.2.0

### broadcast_row_limit

* **Scope**: Session
* **Description**: Limits the right-side table's output row count for a broadcast join. The optimizer (see `EnforceAndCostTask`) treats a candidate as ineligible for broadcast when the right table's row count exceeds this limit or when combined size/scale checks indicate the right table is not sufficiently smaller than the left. A non‑positive value disables this limit. `PushDownAggregateCollector` also uses this variable to identify "small broadcast" joins for aggregate push‑down: it requires the rightRows less than or equal to this limit and less than or equal to `cbo_push_down_aggregate_on_broadcast_join_row_count_limit` before allowing push‑down. It interacts with `broadcast_right_table_scale_factor` and the number of BE nodes when comparing left/right sizes. For example, when `leftOutputSize` is less than `rightOutputSize * beNum * broadcast_right_table_scale_factor` and `rightRowCount` is greater than `broadcast_row_limit`, broadcast is rejected.
* **Default**: `15000000`
* **Data Type**: long
* **Introduced in**: v3.2.0

### catalog

* **Description**: Used to specify the catalog to which the session belongs.
* **Default**: default_catalog
* **Data type**: String
* **Introduced in**: v3.2.4

### cbo_cte_force_reuse_node_count

* **Description**: Session-scoped threshold that controls an optimizer shortcut for Common Table Expressions (CTEs). In RelationTransformer.visitCTE the planner counts nodes in a CTE producer tree (cteContext.getCteNodeCount). If that count is greater than or equal to this threshold and the threshold is greater than 0, the transformer forces reuse of the CTE: it skips inlining/transforming the producer plan, builds a consume operator with precomputed expression mappings (no inputs) and uses generated column refs instead. This reduces optimizer time for very large CTE producer trees at the cost of potentially less optimal physical plans. Setting the value to `0` disables the force-reuse optimization. This variable has a getter/setter in SessionVariable and is applied per session.
* **Scope**: Session
* **Default**: `2000`
* **Data Type**: int
* **Introduced in**: v3.5.3

### cbo_cte_reuse

* **Description**: Controls whether the optimizer may rewrite multi-distinct aggregate queries by reusing a Common Table Expression (CTE) (the CBO CTE‑reuse rewrite). When enabled, the planner (RewriteMultiDistinctRule) may choose a CTE-based rewrite for multi-column distincts, skewed aggregations, or when statistics indicate the CTE rewrite is more efficient; it also respects the `prefer_cte_rewrite` hint. When disabled, CTE-based rewrite is not allowed and the planner will attempt the multi-function rewrite; if a query requires CTE (for example, multi-column DISTINCT or functions that cannot be handled by multi-function rewrite) the planner will raise a user error. Note: the effective setting checked by the optimizer is the logical AND of this flag and the pipeline engine flag — i.e. `isCboCteReuse()` returns this variable AND `enablePipelineEngine`, so CTE reuse is only effective when `enablePipelineEngine` is on.
* **Default**: `true`
* **Data Type**: Boolean
* **Introduced in**: `v3.2.0`

### cbo_disabled_rules

* **Description**: Comma-separated list of optimizer rule names to disable for the current session. Each name must match a `RuleType` enum value and only rules whose names start with `TF_` (transformation rules) or `GP_` (group-combination rules) may be disabled. The session variable is stored on `SessionVariable` (`getCboDisabledRules` / `setCboDisabledRules`) and is applied by the optimizer via `OptimizerOptions.applyDisableRuleFromSessionVariable()`, which parses the list and clears the corresponding rule switches so those rules are skipped during planning. When set through a SET statement, values are validated and the server will reject unknown names or names not starting with `TF_`/`GP_` with clear error messages (e.g. "Unknown rule name(s): ..." or "Only TF_ ... and GP_ ... can be disabled"). At planner runtime, unknown rule names are ignored with a warning (logged as "Ignoring unknown rule name: ... (may be from different version)"). Names must match enum identifiers exactly (case-sensitive). Whitespace around names is trimmed; empty entries are ignored.
* **Scope**: Session
* **Default**: `""` (no disabled rules)
* **Data Type**: String
* **Introduced in**: -

### cbo_enable_low_cardinality_optimize

* **Description**: Whether to enable low cardinality optimization. After this feature is enabled, the performance of querying STRING columns improves by about three times.
* **Default**: true

### cbo_enable_low_cardinality_optimize_for_join

* **Scope**: Session
* **Description**: Controls whether the optimizer rewrites join operators to take advantage of low-cardinality (dictionary-encoded) string columns. When enabled (default), the optimizer (DecodeCollector / DecodeRewriter) will:
  * rewrite join ON predicates, join predicates and projections to use dictionary-encoded column refs for low-cardinality string columns (affects hash joins);
  * extract equality groups for join columns and enable decoding-based optimizations for supported join patterns.
  When disabled, join-related low-cardinality rewrites are skipped and string columns are left unchanged for join processing. Note: the implementation currently targets broadcast joins and avoids rewrite when both sides use shuffle distribution.
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### cbo_eq_base_type

* **Description**: Specifies the data type used for data comparison between DECIMAL data and STRING data. The default value is `DECIMAL`, and VARCHAR is also a valid value. **This variable takes effect only for `=` and `!=` comparison.**
* **Data type**: String
* **Introduced in**: v2.5.14

### cbo_json_v2_dict_opt

* **Description**: Whether to enable low-cardinality dictionary optimization for Flat JSON (JSON v2) extended string subcolumns created by JSON path rewrite. When enabled, the optimizer may build and use global dictionaries for those subcolumns to accelerate string expressions, GROUP BY, and JOIN operations.
* **Default**: true
* **Data type**: Boolean

### cbo_json_v2_rewrite

* **Description**: Whether to enable JSON v2 path rewrite in the optimizer. When enabled, JSON functions (such as `get_json_*`) can be rewritten to direct access of Flat JSON subcolumns, enabling predicate pushdown, column pruning, and dictionary optimization.
* **Default**: true
* **Data type**: Boolean

### cbo_max_reorder_node_use_dp

* **Description**: Session-scoped limit that controls when the cost-based optimizer (CBO) will include the DP (dynamic programming) join-reorder algorithm. The optimizer compares the number of join inputs (MultiJoinNode.atoms.size()) against this value and only runs or adds the DP reorder when `multiJoinNode.getAtoms().size() <= cbo_max_reorder_node_use_dp` and `cbo_enable_dp_join_reorder` is enabled. Used in JoinReorderFactory.createJoinReorderAdaptive (to add JoinReorderDP to the candidate algorithms) and in ReorderJoinRule.transform/rewrite (to decide whether to execute JoinReorderDP when copying plans into the memo). Default value 10 reflects a practical performance cutoff (comment in code: "10 table join reorder takes more than 100ms"). Tune this to trade optimizer runtime (DP is expensive) versus potential plan quality for larger multi-join queries. Interacts with `cbo_enable_dp_join_reorder` and the greedy threshold `cbo_max_reorder_node_use_greedy`. The comparison is inclusive (`<=`).
* **Scope**: Session
* **Default**: `10`
* **Data Type**: long
* **Introduced in**: `v3.2.0`

### cbo_max_reorder_node_use_exhaustive

* **Scope**: Session
* **Description**: Controls the join-reorder algorithm selection threshold in the CBO. The optimizer counts inner/cross join nodes in the query; when that count is greater than this value the planner takes the transform-based (more aggressive) reorder path: it forces collection of CTE statistics and calls ReorderJoinRule.transform and related commutativity rules. When the count is less than or equal to this value the planner applies the cheaper join-transformation rules (and may add the INNER_JOIN_LEFT_ASSCOM_RULE for certain semi/anti-join cases). This session variable is read by the optimizer (`SPMOptimizer`, `QueryOptimizer`) and can be set at the session level via `setMaxTransformReorderJoins`.
* **Default**: `4`
* **Data Type**: int
* **Introduced in**: v3.2.0

### cbo_max_reorder_node_use_greedy

* **Description**: Maximum number of join inputs (atoms) in a multi-join for which the cost-based optimizer will consider the greedy join-reorder algorithm. The optimizer checks this limit (together with `cbo_enable_greedy_join_reorder`) when building the list of candidate reorder algorithms: if `multiJoinNode.getAtoms().size()` is less than or equal to this value, a `JoinReorderGreedy` instance will be added and executed. This variable is used by `JoinReorderFactory.createJoinReorderAdaptive()` and `ReorderJoinRule` to gate greedy reordering during join-reorder phases; it applies per session and affects whether greedy reordering is attempted (if statistics are available and greedy is enabled). Adjust this to control optimizer time/complexity trade-offs for queries with many joined relations.
* **Scope**: Session (can be changed per-session)
* **Default**: `16`
* **Data type**: long
* **Introduced in**: v3.4.0, v3.5.0

### cbo_prune_json_subfield

* **Scope**: Session
* **Description**: When enabled, the cost-based optimizer collects and prunes JSON subfield expressions so that JSON access paths (subfields) are recognized and converted into ColumnAccessPath for scan operators. This enables flat-JSON path optimizations and push-down of JSON subfield access into the scan layer (see PruneSubfieldRule and SubfieldExpressionCollector). Note: normalization of cast-from-JSON expressions is gated by the general `cbo_prune_subfield` optimization; both work together to produce `get_json_xxx(...)` or cast-wrapped calls so BE can apply flat JSON optimizations. Enabling `cbo_prune_json_subfield` without backend support for `flat json` may degrade performance; disable it if the BE does not support flat JSON path pushdown.
* **Default**: `true`
* **Data type**: boolean
* **Introduced in**: v3.3.0, v3.4.0, v3.5.0

### cbo_push_down_count_aggregate

* **Description**: Controls whether `count(*)`/`count(col)` aggregates participate in `PushDownAggregateRule`'s push-down-below-join optimization, alongside the already-pushable `sum`/`max`/`min`/`hll_union`/`bitmap_union`/`percentile_union` functions. When enabled (default), the optimizer may push a `count` down to a narrower, join-key-only group-by on one side of an `INNER`/`CROSS` join (only the left/child-0 side, since count over a join is a cross product and cannot be recovered by summing partials from both sides) before rebuilding the top-level aggregate via the existing `COUNT -> SUM` rollup; whether the push-down is actually applied to a given query still depends on the `cbo_push_down_aggregate_mode` cost heuristic, exactly as for the other pushable functions. `count(col)` is never pushed when `col` comes from a `CASE WHEN`/`IF()` branch, because a never-firing branch must roll up to `0` for `count` (not `NULL`, as for `sum`). Disable this to fall back to the prior behavior of leaving `count` above the join.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: Boolean
* **Introduced in**: v4.2.0

### cbo_use_correlated_predicate_estimate

* **Description**: Session flag that controls whether the optimizer applies a correlation-aware heuristic when estimating selectivity for conjunctive equality predicates across multiple columns. When enabled (default), the estimator applies exponential-decay weights to the selectivities of additional columns beyond the primary multi-column stats or most selective predicate, reducing the multiplicative impact of further predicates (weights: 0.5, 0.25, 0.125 for up to three additional columns). When disabled, no decay is applied (decay factor = 1) and the estimator multiplies full selectivities for those columns (stronger independence assumption). This flag is checked by StatisticsEstimateUtils.estimateConjunctiveEqualitySelectivity to choose the decay factor in both the multi-column-statistics path and the fallback path, thereby affecting cardinality estimates used by the CBO.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.5.0

### cbo_variant_path_rewrite

* **Description**: Whether the optimizer rewrites VARIANT path functions that use constant paths, such as `get_variant_int(v, '$.a.b')`, into direct reads of the subfield (`v.a.b`) in queries on Iceberg tables, so that these reads can use subfield pruning and predicate pushdown on shredded VARIANT columns. Only paths made up of object field names are rewritten.
* **Default**: false
* **Data type**: Boolean
* **Introduced in**: v4.2.0

### character_set_database (global)

* **Data type**: StringThe character set supported by StarRocks. Only UTF8 (`utf8`) is supported.
* **Default**: utf8
* **Data type**: String

### collation_connection

* **Description**: Session-scoped variable that stores the connection collation name for the current client session. It is declared in `SessionVariable` as `collationConnection` and exposed with the show-name `collation_connection`. The variable is surfaced in metadata and SHOW outputs (for example, used when building `SHOW CREATE VIEW` rows in `ShowExecutor` and returned as a constant for `information_schema.views` via `ViewsSystemTable.CONSTANT_MAP`). It represents the collation reported by the server for the connection (paired with `character_set_client` and related character-set variables) but does not by itself indicate runtime collation enforcement beyond what other components implement.
* **Scope**: Session
* **Default**: `utf8_general_ci`
* **Data Type**: String
* **Introduced in**: v3.2.0

### collation_database

* **Description**: Session-level variable that holds the default database collation name for the current session. It is declared in SessionVariable (annotated with `@VariableMgr.VarAttr`) and lives alongside other charset/collation session variables such as `character_set_client`, `collation_connection` and `collation_server`. The value is serialized when session variables are exported (e.g., included in the JSON produced by SessionVariable#getJsonString and in the session variable machinery), and is used to report the session's database collation. Changing this variable updates the session's reported database collation name; engine-level or object-level collation settings (server/table/column) may still take precedence for actual comparison/ordering behavior depending on context.
* **Scope**: Session
* **Default**: `utf8_general_ci`
* **Data Type**: String
* **Introduced in**: v3.2.0

### collation_server

* **Scope**: Session
* **Description**: Session-level server collation name used by the FE to present MySQL-compatible collation behavior for this session. This variable sets the default collation identifier (for example `utf8_general_ci`) that FE reports to clients and that is associated with `character_set_server` / `collation_connection` / `collation_database`. It is persisted in the session variable JSON (see SessionVariable#getJsonString / replayFromJson) and is exposed via the variable manager (`@VarAttr(name = COLLATION_SERVER)`), so it appears in SHOW VARIABLES and can be changed per-session. The value is stored as a plain String in SessionVariable and typically holds a standard MySQL collation name (e.g. `utf8_general_ci`, `utf8mb4_unicode_ci`); the code does not enforce a fixed enum or perform additional validation here, so the effective behavior depends on downstream components that interpret the collation name for comparisons, ordering and other collation-sensitive operations.
* **Default Value**: `utf8_general_ci`
* **Data Type**: String
* **Introduced in**: `v3.2.0`

### computation_fragment_scheduling_policy

* **Scope**: Session
* **Description**: Controls the scheduler policy used to choose execution instances for computation fragments. Valid values (case-insensitive) are:
  * `compute_nodes_only` — schedule fragments only on compute nodes (default).
  * `all_nodes` — allow scheduling on both compute nodes and traditional backend nodes.
  The variable is backed by the enum `SessionVariableConstants.ComputationFragmentSchedulingPolicy`. When set, the value is validated (upper-cased) against the enum; invalid values cause an error (`IllegalArgumentException` when set via API, `SemanticException` when used in a SET statement). The getter returns the corresponding enum value and falls back to `COMPUTE_NODES_ONLY` if unset or unrecognized. This setting affects how the FE chooses target nodes for fragment placement at planning/deployment time.
* **Default**: `COMPUTE_NODES_ONLY`
* **Data Type**: String
* **Introduced in**: v3.2.7

### connector_io_tasks_per_scan_operator

* **Description**: The maximum number of concurrent I/O tasks that can be issued by a scan operator during external table queries. The value is an integer. Currently, StarRocks can adaptively adjust the number of concurrent I/O tasks when querying external tables. This feature is controlled by the variable `enable_connector_adaptive_io_tasks`, which is enabled by default.
* **Default**: 16
* **Data type**: Int
* **Introduced in**: v2.5

### connector_scan_use_query_mem_ratio

* **Description**: The maximum fraction of the query memory limit that the scan operators can use when querying external tables. Before it reads a file, an I/O task reserves the memory it is estimated to use. If the reservation does not fit, the I/O task waits until other I/O tasks release their memory. For the native Parquet and ORC readers and the native Paimon reader, this applies regardless of the variable `enable_connector_adaptive_io_tasks`. For other readers, it only applies when that variable is set to `true`. Setting this variable to `0` disables the check, and the number of concurrent I/O tasks is then calculated based on the whole query memory limit.
* **Default**: 0.3
* **Data type**: Double
* **Introduced in**: v2.5

### connector_sink_compression_codec

* **Description**: Specifies the compression algorithm used for writing data into Hive tables or Iceberg tables, or exporting data with Files(). This parameter only takes effect in the following situations:
  * The `compression_codec` property does not exist in the Hive tables.
  * The `write.parquet.compression-codec` properties do not exist in the Iceberg tables.
  * The `compression` property is not set for `INSERT INTO FILES`.
* **Valid values**: `uncompressed`, `snappy`, `lz4`, `zstd`, and `gzip`.
* **Default**: uncompressed
* **Data type**: String
* **Introduced in**: v3.2.3

### connector_sink_shuffle_mode

* **Description**: Whether to shuffle data by the partition columns before writing it to a partitioned Iceberg or Hive table. With the shuffle, the data of each partition is written by one node, which produces fewer and larger files. From v4.2.0 onwards, this variable also applies to Hive tables. Valid values:
  * `force`: Always shuffles.
  * `auto`: Shuffles when the estimated number of partitions to write is at least 500 or at least twice the number of BE and CN nodes.
  * `never`: Never shuffles.
* **Default**: auto
* **Data type**: String
* **Introduced in**: v4.0.5

### connector_sink_sort_scope

* **Description**: The scope within which data is sorted by the sort order of an Iceberg table when it is written. It takes effect only on Iceberg tables with a sort order. Valid values:
  * `none`: Does not sort data.
  * `file`: Sorts data within each file. The sort key ranges of different files overlap, so filters on the sort key cannot skip files.
  * `host`: Each node sorts all the data it writes, by the sort fields with the identity transform. The files written by one writer barely overlap, so filters on the sort key can skip many files. Files written by different nodes, or by different writers of one node, can still overlap. It uses more CPU and memory than `file`.
* **Default**: file
* **Data type**: String
* **Introduced in**: v4.0.6

### connector_sink_target_max_file_size

* **Description**: Specifies the maximum size of target file for writing data into Hive tables or Iceberg tables, or exporting data with Files(). The limit is not exact and is applied on a best-effort basis.
* **Unit**: Bytes
* **Default**: 1073741824
* **Data type**: Long
* **Introduced in**: v3.3.0

### count_distinct_column_buckets

* **Description**: The number of buckets for the COUNT DISTINCT column in a group-by-count-distinct query. This variable takes effect only when `enable_distinct_column_bucketization` is set to `true`.
* **Default**: 1024
* **Introduced in**: v2.5

### count_distinct_implementation

* **Description**: Controls the function implementation when `COUNT(DISTINCT expr)` contains only one parameter. Valid values (case-insensitive):
  * `default`: Reserves the `COUNT(DISTINCT expr)` implementation. The optimizer chooses the suitable aggregation plan based on query form, statistics, and costs.
  * `multi_count_distinct`: Changes the `COUNT(DISTINCT expr)` implementation to `multi_distinct_count` for precise counting. For counting on low- and medium-cardinality columns, this implementation can reduce a shuffle and deduplication phase, and thereby increase the speed. However, it will reserve the distinct values in HashSet, causing excessive memory consumption and even OOM when deduplicating high-cardinality columns. Do not set this value globally without first verifying it using representative loads.
  * `ndv`:Changes the `COUNT(DISTINCT expr)` implementation to `ndv(expr)`. This function uses HyperLogLog, which returns approximate results with lower memory overhead.
* **Default**: `default`
* **Introduced in**: v3.3.6、v3.4.0

:::note[Usage Notes for `multi_distinct_count`]
`multi_distinct_count()` returns precise results.

For most queries, `COUNT(DISTINCT expr)` is recommended. Set `count_distinct_implementation` to `default` to allow the optimizer to choose a suitable aggregation plan.

When deduplicating low- and medium-cardinality columns, you can test and use `multi_distinct_count()`. This function uses two phases of aggregation, and can reduce a shuffle and deduplication phase for better performance. However, its HashSet status and final merging can cause excessive memory consumption and even OOM when deduplicating high-cardinality columns.

If you want to test this implementation on one `COUNT(DISTINCT expr)` instead of changing the whole session, you can set `count_distinct_implementation` in a query hint:

```SQL
SELECT /*+ SET_VAR(count_distinct_implementation = multi_count_distinct) */
       COUNT(DISTINCT category)
FROM test;
```

Setting this value with hints applies only to `COUNT(DISTINCT)` with a single parameter. It will not affect multi-column deduplication expressions such as `COUNT(DISTINCT expr1, expr2)`.
:::

### custom_query_id (session)

* **Description**: Used to bind some external identifier to a current query. Can be set using `SET SESSION custom_query_id = 'my-query-id';` before executing a query. The value is reset after query is finished. This value can be passed to `KILL QUERY 'my-query-id'`. Value can be found in audit logs as a `customQueryId` field.
* **Default**: ""
* **Data type**: String
* **Introduced in**: v3.4.0

### custom_session_name (session)

* **Description**: Used to specify custom name of current session, analog of `applicationName` or `program_name` in DMBS like MySQL or PostgreSQL. Can be set using `SET SESSION custom_session_name = 'my session name';`. Value can be found in audit logs in `customSessionName` field.
* **Default**: ""
* **Data type**: String
* **Introduced in**: v4.1.0

### datacache_sharing_work_period

* **Description**: The period of time that Cache Sharing takes effect. After each cluster scaling operation, only the requests within this period of time will try to access the cache data from other nodes if the Cache Sharing feature is enabled.
* **Default**: 600
* **Unit**: Seconds
* **Introduced in**: v3.5.1

### decimal_overflow_to_double

* **Scope**: Session
* **Description**: When enabled, the analyzer converts decimal arithmetic results that would overflow the maximum decimal precision into 64-bit floating point (`DOUBLE`) instead of widening to larger decimal types or failing. Concretely, in DecimalV3 arithmetic (see DecimalV3FunctionAnalyzer), if a multiplication's computed precision exceeds the engine's max decimal precision but its return scale is within the maximum, the session flag `decimal_overflow_to_double = true` causes the return type and operand target types to be set to `DOUBLE`. This yields an approximate (lossy) numeric result but avoids decimal precision overflow errors or forced use of larger decimal types. When false (default), the planner will keep decimal semantics (attempt decimal128/256 or throw on unrepresentable scale/precision).
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: -

### default_authentication_plugin

* **Scope**: Session
* **Description**: Session-scoped variable that specifies the default MySQL authentication plugin name for this session. It is stored as SessionVariable.defaultAuthenticationPlugin and is used by StarRocks' MySQL-protocol compatibility layers when the server needs to advertise or use a default authentication plugin (for example during handshake or when a plugin is not specified). Accepts standard MySQL authentication plugin identifiers (e.g. `mysql_native_password`, `caching_sha2_password`) supported by the server. This variable affects session behavior only; persistent user account authentication configuration is managed separately. See related session variable `authentication_policy`.
* **Default**: `mysql_native_password`
* **Data Type**: String
* **Introduced in**: -

### default_rowset_type (global)

Used to set the default storage format used by the storage engine of the computing node. The currently supported storage formats are `alpha` and `beta`.

### default_storage_engine

* **Scope**: Session
* **Description**: Session system variable exposed as `default_storage_engine` (see SessionVariable VarAttr). It exists for MySQL 8.0 compatibility and to satisfy MySQL clients/libraries that query the session default storage engine. The variable is stored per-session in the SessionVariable object and is returned to clients (e.g., via SHOW VARIABLES). It is informational for compatibility; changing it adjusts the session-reported value but does not imply StarRocks will change internal storage implementation.
* **Default**: `InnoDB`
* **Data Type**: String
* **Introduced in**: v3.4.2, v3.5.0

### default_table_compression

* **Description**: The default compression algorithm for table storage. Supported compression algorithms are `snappy, lz4, zlib, zstd`.

  Note that if you specified the `compression` property in a CREATE TABLE statement, the compression algorithm specified by `compression` takes effect.

* **Default**: lz4_frame
* **Introduced in**: v3.0

### default_tmp_storage_engine

* **Description**: Session variable that controls the default storage engine used for temporary tables (both explicit `CREATE TEMPORARY TABLE` and internal/implicit temporary tables created by the engine). Declared in `SessionVariable.java` with a `@VariableMgr.VarAttr` annotation, it exists primarily for MySQL 8.0 compatibility so clients and tools expecting MySQL-like behavior can observe or change the temporary-table engine per session. Changing this value affects how temporary table data is stored/managed on storage layers that honor different engines (for example, choosing between memory-backed vs. disk-backed engines).
* **Scope**: Session
* **Default**: `InnoDB`
* **Data Type**: String
* **Introduced in**: v3.4.2, v3.5.0

### default_view_sql_security

* **Description**: The default SQL SECURITY characteristic applied when a `CREATE VIEW` statement does not specify a `SECURITY` clause. `NONE` (equivalent to an explicit `SECURITY NONE` clause) means querying the view only requires the invoker to have the `SELECT` privilege on the view itself; the tables the view references are not checked against the invoker. `INVOKER` (equivalent to `SECURITY INVOKER`) means the invoker must additionally have the `SELECT` privilege on the tables the view references. An explicit `SECURITY NONE` or `SECURITY INVOKER` clause in the statement always overrides this variable. This variable only affects `CREATE VIEW`; `ALTER VIEW` is unaffected.
* **Scope**: Session
* **Default**: `NONE`
* **Data Type**: String
* **Valid values**: `NONE`, `INVOKER`
* **Introduced in**: v4.2.0

### disable_colocate_join

* **Description**: Used to control whether the Colocation Join is enabled. The default value is `false`, meaning the feature is enabled. When this feature is disabled, query planning will not attempt to execute Colocation Join.
* **Default**: false

### disable_colocate_set

* **Scope**: Session
* **Description**: When false (default), the optimizer may apply "colocate set" handling for set operations (e.g., UNION / UNION DISTINCT) when the first child's hash distribution is local: the planner attempts to keep children colocated — avoiding full repartitioning by checking pairwise colocation and either converting to compatible bucket shuffles or keeping colocated execution. When true, this session flag disables that colocate-set optimization path; the planner will not rely on colocated-set guarantees and will instead fall back to converting the set operation to round-robin distribution or enforce explicit bucket shuffle conversions for non-colocated children. This flag is consulted by the planner (see ChildOutputPropertyGuarantor.visitPhysicalSetOperation) and exposed on the session via SessionVariable getter/setter (`isDisableColocateSet` / `setDisableColocateSet`).
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.5.0

### disable_join_reorder

* **Scope**: Session
* **Description**: Controls whether the cost-based optimizer performs join reordering. When `false` (default) the optimizer may apply join-reorder transformations (e.g. `ReorderJoinRule`, join transformation and outer-join transformation rules) during logical optimization in the new planner paths (seen in `SPMOptimizer` and `QueryOptimizer`). When `true`, join reordering and related outer-join reorder rules are skipped, preventing the optimizer from changing join order. This is useful to reduce optimization time, to obtain stable/reproducible join ordering, or to work around cases where CBO reordering produces suboptimal plans. This setting interacts with other CBO/session controls such as `cbo_max_reorder_node`, `cbo_max_reorder_node_use_exhaustive`, and `enable_outer_join_reorder`.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### disable_spill_to_local_disk

* **Description**: When set to `true` for the session, FE will instruct BE to disable spilling to local disk and instead rely on remote storage spill (if remote spill is configured). This flag is only meaningful when `enable_spill` = `true`, `enable_spill_to_remote_storage` = `true`, and a valid `spill_storage_volume` is provided and found by FE. The value is serialized into TSpillToRemoteStorageOptions (sent to BE) as `disable_spill_to_local_disk`. If remote spill is not configured or the named storage volume cannot be resolved, this setting has no effect. Use with caution: disabling local-disk spill can increase network I/O and latency and requires reliable, performant remote storage.
* **Scope**: Session
* **Default**: false
* **Data Type**: boolean
* **Introduced in**: v3.3.0, v3.4.0, v3.5.0

### div_precision_increment

Used for MySQL client compatibility. No practical usage.

### dynamic_overwrite

* **Description**: Whether to enable the [Dynamic Overwrite](./sql-statements/loading_unloading/INSERT.md#dynamic-overwrite) semantic for INSERT OVERWRITE with partitioned tables. Valid values:
  * `true`: Enables Dynamic Overwrite.
  * `false`: Disables Dynamic Overwrite and uses the default semantic.
* **Default**: false
* **Introduced in**: v3.4.0

### dynamic_partition_prune_limit

* **Description**: The maximum number of partition key values in a partition for BE-side dynamic partition pruning. FE sends the value range of the partition columns of each partition to BE, so that BE can prune partitions during execution. FE does not send the range of a partition that covers more partition key values than this limit, and BE does not prune that partition dynamically.
* **Default**: 4096
* **Data type**: Int
* **Introduced in**: v4.1.1

### enable_adaptive_sink_dop

* **Description**: Specifies whether to enable adaptive parallelism for data loading. After this feature is enabled, the system automatically sets load parallelism for INSERT INTO and Broker Load jobs, which is equivalent to the mechanism of `pipeline_dop`. The default behavior varies by version:
  * Versions later than v4.2.0: The default value is `true`. A cluster whose persisted metadata already holds a value for this variable keeps that value. For example, a cluster upgraded from v2.4 or earlier keeps `false`. `SET enable_adaptive_sink_dop = DEFAULT` and `SET GLOBAL enable_adaptive_sink_dop = DEFAULT` set the variable to `true`, even if the cluster currently holds `false`.
  * v4.2.0 and earlier: The default value is `false`, but a newly deployed cluster sets the global value to `true` at its first startup. A cluster upgraded from v2.4 or earlier keeps `false`.
* **Default**: true (v4.2.0 and earlier: false)
* **Introduced in**: v2.5

### enable_bounded_force_preaggregation

* **Description**: Whether a `force_preaggregation` streaming pre-aggregation may send its partially aggregated results downstream and start a new hash table once the table exceeds 128 MB and reduces the data too little, or the BE is under memory pressure. When it is `false`, the hash table keeps growing until the pre-aggregation finishes, which can run the BE out of memory when the group keys are scattered.
* **Default**: true
* **Data type**: Boolean
* **Introduced in**: -

### enable_bucket_aware_execution_on_lake

* **Description**: Whether to enable bucket-aware execution for queries against data lakes (such as Iceberg tables). When this feature is enabled, the system optimizes query execution by leveraging bucketing information to reduce data shuffling and improve performance. This optimization is particularly effective for join operations and aggregations on bucketed tables.
* **Default**: true
* **Data type**: Boolean
* **Introduced in**: v4.0

### enable_cbo_based_mv_rewrite

* **Description**: Whether to enable materialized view rewrite in CBO phase which can maximize the likelihood of successful query rewriting (e.g., when the join order differs between materialized views and queries), but it will increase the execution time of the optimizer phase.
* **Default**: true
* **Introduced in**: v3.5.5, v4.0.1

### enable_cbo_table_prune

* **Description**: When enabled, the optimizer will add the CBO table pruning rule (CboTablePruneRule) during memo optimization to perform cost-based table pruning for cardinality-preserving joins. The rule is conditionally added in the optimizer (see QueryOptimizer.memoOptimize and SPMOptimizer.memoOptimize) only when the join-node count in the join tree is small (fewer than 10 join nodes). This option complements the rule-based pruning toggle `enable_rbo_table_prune` and lets the Cost-Based Optimizer try to remove unnecessary tables or inputs from join processing to reduce planning and execution complexity. Default is off because pruning can change plan shape; enable it only after validating on representative workloads.
* **Scope**: Session
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_cache_udaf

* **Description**: When set to `true`, enables in-memory caching of the class-level Java UDAF initialization (class loading, method introspection, and batch-update stub generation). The cache is populated on first use and reused across all aggregator/analytor instances within the same BE process, eliminating the repeated per-instance initialization overhead that is otherwise proportional to pipeline DOP. Caching only applies to UDAFs and window functions that were created with `"isolation" = "shared"`. Functions created with `"isolation" = "private"` always go through the uncached path regardless of this setting. Default is `false`; enable after verifying that shared-isolation UDAFs are safe to share their class-level state across concurrent queries. The runtime profile exposes `UdafCacheHitCount`, `UdafCachePopulateCount`, and `UdafLoadTime` counters to observe cache behavior.
* **Scope**: Session
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.4.0

### enable_color_explain_output

* **Scope**: Session
* **Description**: Controls whether ANSI color escape sequences are included in textual EXPLAIN / PROFILE outputs. When enabled (`true`), StmtExecutor passes the session setting into the explain/profile pipeline (via calls to ExplainAnalyzer) so explain, EXPLAIN ANALYZE and analyze-profile outputs contain colored highlighting for readability in ANSI-capable terminals. When disabled (`false`), the output is produced without ANSI sequences (plain text), which is appropriate for logging, clients that do not support ANSI, or when piping output to files. This is a per-session toggle and does not change execution semantics—only the presentation of explain/profile text.
* **Default**: `true`
* **Data type**: boolean
* **Introduced in**: v3.5.0

### enable_connector_adaptive_io_tasks

* **Description**: Whether to adaptively adjust the number of concurrent I/O tasks when querying external tables. Default value is `true`. If this feature is not enabled, you can manually set the number of concurrent I/O tasks using the variable `connector_io_tasks_per_scan_operator`.
* **Default**: true
* **Introduced in**: v2.5

### enable_cost_based_multi_stage_agg

* **Description**: Controls whether the new planner uses cost-based decisions to generate and compare multi-stage aggregation plans for queries with DISTINCT aggregates. When enabled, the optimizer may produce alternative 3-stage and 4-stage aggregation candidates and rely on cost estimates to pick the better plan. It also enables post-processing in `PruneAggregateNodeRule` to merge or prune split aggregate nodes when beneficial (that is, reducing unnecessary serialization or deserialization). Note that the effective check in code is gated by `new_planner_agg_stage` — the helper `isEnableCostBasedMultiStageAgg()` returns true only when `new_planner_agg_stage` is set to `AUTO` and this parameter is set to `true`; if `new_planner_agg_stage` is non-`AUTO`, this parameter will not enable cost-based multi-stage behavior. Disabling this flag forces the planner to prefer the simpler 3-stage transformation for distinct aggregations and skips cost-driven candidate generation and certain aggregate-node merges.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### enable_datacache_async_populate_mode

* **Description**: Whether to populate the data cache in asynchronous mode. By default, the system uses the synchronous mode to populate data cache, that is, populating the cache while querying data.
* **Default**: false
* **Introduced in**: v3.2.7

### enable_datacache_io_adaptor

* **Description**: Whether to enable the Data Cache I/O Adaptor. Setting this to `true` enables the feature. When this feature is enabled, the system automatically routes some cache requests to remote storage when the disk I/O load is high, reducing disk pressure.
* **Default**: true
* **Introduced in**: v3.3.0

### enable_datacache_sharing

* **Description**: Whether to enable Cache Sharing. Setting this to `true` enables the feature. Cache Sharing is used to support accessing cache data from other nodes through the network, which can help to reduce performance jitter caused by cache invalidation during cluster scaling. This variable takes effect only when the FE parameter `enable_trace_historical_node` is set to `true`.
* **Default**: true
* **Introduced in**: v3.5.1

### enable_decimal_cast_precision_check

* **Description**: Whether an explicit `CAST` to `DECIMAL(p, s)` checks the precision `p`. When enabled, a value with more than `p` digits, which the storage type of the DECIMAL could still hold, becomes NULL, as a value past the range of the storage type does. With the SQL mode `ERROR_IF_OVERFLOW`, the cast raises an overflow error instead. This also applies to the DECIMAL elements of an ARRAY, MAP or STRUCT in an explicit cast. For example, `CAST('99999' AS DECIMAL(3, 0))` returns NULL, and `CAST(1234567.89 AS DECIMAL(5, 2))` returns NULL. The implicit cast that adapts a value to its column in INSERT or a load is not affected: a value with too many digits still fails the column's range check. Set it to `false` to check only the range of the storage type, as before, in which case such a cast returns the value unchanged.
* **Default**: true
* **Data Type**: boolean
* **Introduced in**: -

### enable_delta_lake_function_predicate_pruning

* **Description**: Whether a predicate on a function of a Delta Lake column can skip data files. StarRocks converts such a predicate into a condition on the column itself, for example `year(dt) = 2024` into `dt >= '2024-01-01' AND dt < '2025-01-01'`, so that files are skipped through partition values and file column statistics, and Parquet row groups are skipped through their column statistics. It applies to the string and date/datetime-column functions listed for `enable_iceberg_function_predicate_pruning`. The original predicate is still evaluated on the rows. Set it to `false` to plan such queries as before, for example to compare results.
* **Default**: true
* **Introduced in**: v4.2.1

### enable_distinct_agg_over_window

* **Description**: Controls the optimizer rewrite that transforms DISTINCT aggregate calls over WINDOW clauses into an equivalent join-based plan. When enabled (`true`, the default) QueryOptimizer.invoke convertDistinctAggOverWindowToNullSafeEqualJoin will:
  * detect queries containing a LogicalWindowOperator,
  * run project-merge rewrites, derive logical properties,
  * apply DistinctAggregationOverWindowRule to convert the DISTINCT-OVER-WINDOW pattern into a null-safe equality join (changing plan shape to enable further push-downs and aggregation optimizations),
  * then run SeparateProjectRule and re-derive properties.
  When disabled (`false`) the optimizer skips this transformation and leaves DISTINCT aggregates over windows unchanged. This setting is session-scoped and affects only the optimizer rewrite phase (see QueryOptimizer.convertDistinctAggOverWindowToNullSafeEqualJoin).
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### enable_distinct_column_bucketization

* **Description**: Whether to enable bucketization for the COUNT DISTINCT colum in a group-by-count-distinct query. Use the `select a, count(distinct b) from t group by a;` query as an example. If the GROUP BY colum `a` is a low-cardinality column and the COUNT DISTINCT column `b` is a high-cardinality column which has severe data skew, performance bottleneck will occur. In this situation, you can split data in the COUNT DISTINCT column into multiple buckets to balance data and prevent data skew. You must use this variable with the variable `count_distinct_column_buckets`.

  You can also enable bucketization for the COUNT DISTINCT column by adding the `skew` hint to your query, for example, `select a,count(distinct [skew] b) from t group by a;`.

* **Default**: false, which means this feature is disabled.
* **Introduced in**: v2.5

### enable_eliminate_agg

* **Description**: Controls optimizer transformations that remove or simplify aggregation operators when it is safe to do so. When enabled, the planner applies rules (EliminateAggRule and EliminateAggFunctionRule) to replace a LogicalAggregationOperator with a LogicalProjectOperator (and optionally a LogicalFilterOperator) in two cases:
  - Whole-aggregation elimination (EliminateAggRule): when grouping keys form a unique key on the child (unique/UKFK constraints) and all aggregate calls are supported, non-distinct functions (SUM, COUNT, AVG, FIRST_VALUE, MAX, MIN, GROUP_CONCAT). COUNT is rewritten to an IF/CAST expression (COUNT(col) -> IF(col IS NULL, 0, 1); COUNT(*) -> 1).
  - Per-function elimination (EliminateAggFunctionRule): when individual non-distinct aggregate functions over a grouped column (FIRST_VALUE, LAST_VALUE, ANY_VALUE, MAX, MIN) can be replaced by the column itself while preserving other aggregations.
  The optimization requires non-empty group-by keys, supported function sets, and presence of relevant unique constraints or column relationships; it does not apply to DISTINCT aggregates.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.3.8, v3.4.0, v3.5.0

### enable_exchange_sink_buffer_flush

* **Description**: Whether to limit the memory that an exchange sink uses to buffer rows for a shuffle before they are sent. The exchange sink keeps one partial chunk per destination pipeline driver and normally sends it only when the chunk is full; when this variable is `true` and the partial chunks of a driver retain more memory than the BE configuration item `exchange_sink_buffer_flush_threshold_bytes`, they are sent immediately. Set it to `false` to restore the previous behavior for a session.
* **Default**: true
* **Introduced in**: v4.2.0

### enable_filter_unused_columns_in_scan_stage

* **Description**: Controls pruning of columns produced by Scan nodes so the scan stage only outputs columns that are actually needed downstream (either as outputs or for non-pushable predicates). When enabled, PlanFragmentBuilder.setUnUsedOutputColumns will mark scan output columns that are exclusively used in pushdownable predicates and not required later, allowing the scan to trim those columns and reduce I/O and network transfer. The pruning is guarded: it will not apply for aggregation-family indexes in the non-skip-aggregation (non-skip-aggr) scan stage (keys/value columns must be retained to merge/aggregate), and the planner always ensures at least one column is returned from a scan. See `isEnableFilterUnusedColumnsInScanStage()` and the enable/disable helpers `enableTrimOnlyFilteredColumnsInScanStage()` / `disableTrimOnlyFilteredColumnsInScanStage()` in SessionVariable.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_fluss_function_predicate_pruning

* **Description**: Whether predicates on the partition columns of a Fluss table that are not plain comparisons can prune partitions. A predicate on a function of a date or datetime partition column is converted into a condition on the column itself, for example `year(dt) = 2024` into `dt >= '2024-01-01' AND dt < '2025-01-01'`. Any other deterministic predicate that references only partition columns, for example `substr(category, 1, 1) = 'p'` or `concat(y, m, d) = '20260901'`, is evaluated against each partition's values, and a partition is skipped only when the predicate is definitely false for it. The original predicate is still evaluated on the rows. Set it to `false` to plan such queries as before, for example to compare results.
* **Default**: true
* **Introduced in**: v26.3

### enable_force_rule_based_mv_rewrite

* **Description**: Whether to enable query rewrite for queries against multiple tables in the optimizer's rule-based optimization phase. Enabling this feature will improve the robustness of the query rewrite. However, it will also increase the time consumption if the query misses the materialized view.
* **Default**: true
* **Introduced in**: v3.3.0

### enable_gather_fragment_child_affinity

* **Description**: Whether to schedule the gather fragment (the single-instance result fragment with `DataPartition = UNPARTITIONED`) on a BE that already runs one of its child fragments, instead of selecting a BE via global round-robin. In shared-nothing clusters that use `labels.location`, this prevents the gather fragment from being placed on a BE that the rest of the query does not use. It does not guarantee label isolation by itself: if any other fragment of the query runs outside the label, the gather fragment may also run there. Known cases include scans of external catalog tables (such as Hive or Iceberg), `choose_execute_instances_mode` values other than `LOCALITY`, `prefer_compute_node=true`, and right or full bucket-shuffle joins with pruned buckets. If the gather fragment has no child instances, it falls back to round-robin.
* **Default**: false
* **Introduced in**: v4.2

### enable_gin_filter

* **Description**: Whether to utilize the [fulltext inverted index](../table_design/indexes/inverted_index.md) during queries.
* **Default**: true
* **Introduced in**: v3.3.0

### enable_global_late_materialization

* **Description**: Whether to enable global late materialization. When it is enabled, for a query with a LIMIT (for example, `ORDER BY ... LIMIT`), StarRocks first reads only the columns needed to produce the result rows, and reads the other columns only for the rows left after the LIMIT is applied. This reduces the data read when a query returns a few rows from a large table. The default value is changed from `false` to `true` in v4.2.0.
* **Default**: true (versions earlier than v4.2.0: false)
* **Data type**: Boolean
* **Introduced in**: v4.1.0

### enable_global_late_materialization_cost_based

* **Description**: Whether global late materialization decides by cost whether to apply. When it is enabled, global late materialization applies only to a query that has an `ORDER BY ... LIMIT` or a LIMIT above a join, and only to a scan whose deferred columns are estimated to be larger than the row ID columns that it adds. When it is disabled, global late materialization can apply to any query that has a LIMIT. Takes effect only when `enable_global_late_materialization` is `true`.
* **Default**: true
* **Data type**: Boolean
* **Introduced in**: v4.2.0

### enable_global_runtime_filter

Whether to enable global runtime filter (RF for short). RF filters data at runtime. Data filtering often occurs in the Join stage. During multi-table joins, optimizations such as predicate pushdown are used to filter data, in order to reduce the number of scanned rows for Join and the I/O in the Shuffle stage, thereby speeding up the query.

StarRocks offers two types of RF: Local RF and Global RF. Local RF is suitable for Broadcast Hash Join and Global RF is suitable for Shuffle Join.

Default value: `true`, which means global RF is enabled. If this feature is disabled, global RF does not take effect. Local RF can still work.

### enable_group_by_compressed_key

* **Description**: Whether to use accurate statistical information to compress the GROUP BY Key column. Valid values: `true` and `false`.
* **Default**: true
* **Introduced in**: v4.0

### enable_group_execution

* **Description**: Whether to enable Colocate Group Execution. Colocate Group Execution is an execution pattern that leverages physical data partitioning, where a fixed number of threads sequentially process their respective data ranges to enhance locality and throughput. Enabling this feature can reduce memory usage.
* **Default**: true
* **Introduced in**: v3.3

### enable_group_level_query_queue (global)

* **Description**: Whether to enable resource group-level [query queue](../administration/management/resource_management/query_queues.md).
* **Default**: false, which means this feature is disabled.
* **Introduced in**: v3.1.4

### enable_hive_function_predicate_pruning

* **Description**: Whether a predicate on a function of a date or datetime column of a Hive or Hudi table can prune partitions. StarRocks converts such a predicate into a condition on the column itself, for example `year(dt) = 2024` into `dt >= '2024-01-01' AND dt < '2025-01-01'`, so that partitions are pruned on a partition column and row groups are skipped through their column statistics. It applies to the date and time functions listed for `enable_iceberg_function_predicate_pruning`. Any other deterministic predicate that references only partition columns, for example `concat(y, m, d) = '20260901'` or `p % 2 = 0`, is evaluated against each partition's values, and a partition is skipped only when the predicate is definitely false for it. The original predicate is still evaluated on the rows. Set it to `false` to plan such queries as before, for example to compare results.
* **Default**: true
* **Introduced in**: v4.2.1

### enable_iceberg_eq_delete_runtime_filter_pruning

* **Description**: Whether runtime filters can skip the equality delete files of an Iceberg table. It applies when the table has never changed its partition spec and every partition field is an identity transform of an INT, DATE, or STRING column that the query reads. A runtime filter that a join builds on such a column then skips the equality delete files of the partitions it rejects. Set it to `false` to apply every equality delete file, for example when a query fails with an error that names this variable.
* **Default**: true
* **Introduced in**: v4.1.8

### enable_iceberg_function_predicate_pruning

* **Description**: Whether a predicate on a function of an Iceberg column can skip data files. StarRocks converts such a predicate into a condition on the column itself, for example `year(dt) = 2024` into `dt >= '2024-01-01' AND dt < '2025-01-01'`, so that files are skipped through any partition transform of the column (`year`, `month`, `day`, `hour`, `truncate`) and through file column statistics. It applies to `year()`, `to_date()`, `date()`, `date_trunc()`, `date_format()` with a zero-padded format such as `'%Y-%m'`, `datediff()`, `weeks_add()`/`hours_add()`/`minutes_add()`/`seconds_add()` and their `_sub` forms, `year() = ... AND month()/quarter() = ...`, `left()`/`substr(s, 1, n)` compared for equality, and `starts_with()`. For Iceberg file pruning, it also supports `CAST(from_unixtime(column) AS DATETIME)` on an INT or BIGINT column compared with a DATETIME constant using `=`, `<`, `<=`, `>`, or `>=`, when the session time zone has a fixed offset, such as UTC or `+05:30`. Named time zones with historical offset changes, input casts, and format/time-zone overloads remain row filters. The original predicate is still evaluated on the rows. Set it to `false` to plan such queries as before, for example to compare results.
* **Default**: true
* **Introduced in**: v4.2.1

### enable_iceberg_metadata_count

* **Scope**: Session
* **Description**: Deprecated and has no effect. The variable is kept so that existing `SET` statements still succeed. An Iceberg scan always counts its rows from table-level metadata only, without reading the manifest entries of the snapshot while the query is planned. The count uses a partition summary of the latest snapshot that the FE builds in the background (see the FE parameters `connector_metadata_summary_*`); until it is ready, the count uses the manifest list of the snapshot. Each partition predicate is either applied by the count, when every partition (or manifest) is kept whole, dropped, or, for a range on a partition source column, kept in part and estimated over its range, or not used by the count at all and estimated by the optimizer. The deletion vectors of live data files are subtracted over the partition summary; position and equality delete files are not. The value distribution of the columns comes from ANALYZE statistics; without them, only the NDVs the table version records (identity partition values, Puffin NDVs) are used. Incremental reads and scans with LIMIT do not use the count; they, and a scan the count cannot answer, are planned from ANALYZE statistics, else from the row count of the manifest list.
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### enable_iceberg_parallel_scan_planning

* **Scope**: Session
* **Description**: Whether a query with more than one Iceberg scan starts the file planning of all its scans at the same time before it sends their first scan ranges to the BEs. When it is disabled, each scan plans its files only when its turn comes, so the planning time of the scans adds up. Scans of tables with equality delete files, and scans that do not send their scan ranges in batches, are not affected.
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### enable_iceberg_write_distribution_mode

* **Scope**: Session
* **Description**: Whether INSERT honors the property `write.distribution-mode` of an Iceberg table when it is set to `range`. If the table has a sort order whose fields all use the identity transform, and `connector_sink_sort_scope` is `file`, INSERT writes the table as if `connector_sink_sort_scope` were `host`. If `connector_sink_shuffle_mode` is also `auto`, data is also shuffled by the partition columns, unless the INSERT is estimated to write only one partition. INSERT statements with a LIMIT clause are not affected. Compared with sorting within each file, the write uses more CPU and memory, and can take longer for a partitioned table.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: -

### enable_incremental_mv

* **Description**: Session flag that controls whether the server will plan and keep an in-memory plan for materialized views that use incremental refresh. When enabled, `MaterializedViewAnalyzer.planMVQuery` will proceed for create-MV statements whose refresh scheme is an `IncrementalRefreshSchemeDesc`: it builds the logical and physical plan for the view query and sets the session `enableMVPlanner` flag (`setMVPlanner(true)`). When disabled, planning for incremental-refresh MVs is skipped. Accessible via `isEnableIncrementalRefreshMV()` and `setEnableIncrementalRefreshMv(boolean)` in `SessionVariable`.
* **Scope**: Session (per-connection)
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_insert_partial_update

* **Description**: Whether to enable Partial Update for INSERT statements on Primary Key tables. When this item is set to `true` (default), if an INSERT statement specifies only a subset of columns (fewer than the number of all non-generated columns in the table), the system performs a Partial Update to update only the specified columns while preserving existing values in other columns. When set to `false`, the system uses default values for unspecified columns instead of preserving existing values. This feature is particularly useful for updating specific columns in Primary Key tables without affecting other column values. From v4.2.1 onwards, if no transaction has ever committed to the target partitions, there are no existing values to preserve, so the INSERT runs as a plain insert that fills the unspecified columns with default values and skips the Partial Update processing. This applies only when every unspecified column can be filled that way (it is nullable or has a default value, and is not an AUTO_INCREMENT column), and not to INSERT OVERWRITE or to an INSERT inside an explicit transaction (`BEGIN ... COMMIT`), which keep the Partial Update. If another write reaches those partitions first, the INSERT is automatically planned and run once more as a Partial Update.
* **Default**: true
* **Introduced in**: v3.3.20, v3.4.9, v3.5.8, v4.0.2

### enable_insert_strict

* **Description**: Whether to enable strict mode while loading data using INSERT from files(). Valid values: `true` and `false` (Default). When strict mode is enabled, the system loads only qualified rows. It filters out unqualified rows and returns details about the unqualified rows. For more information, see [Strict mode](../loading/strict_mode.md). In versions earlier than v3.4.0, when `enable_insert_strict` is set to `true`, the INSERT jobs fails when there is an unqualified rows.
* **Default**: true

### enable_lake_prepared_physical_split_scan

* **Description**: Whether to enable the Prepared Physical Split scan for Cloud-native (lake) tables in a shared-data cluster. When enabled, each segment is pruned once and the resulting prepared read state is shared across the tablet's split children, which can speed up scans of large or skewed tablets. The optimization is decided per scan node and additionally requires a Cloud-native table with Query Cache disabled. Takes effect only in a shared-data cluster.
* **Default**: false
* **Data type**: Boolean
* **Introduced in**: v4.2

### lake_tablet_internal_parallel_skew_split_ratio

* **Description**: The skew threshold that lets a single oversized lake tablet be split under the Prepared Physical Split scan even when the scan-range count already reaches the pipeline DOP. A tablet is treated as a skewed straggler and split when its row count exceeds this ratio times the per-driver ideal share (total rows divided by the effective DOP). A larger value requires more extreme skew before splitting; a smaller value splits more eagerly. Must be a positive, finite number. Only affects scans with `enable_lake_prepared_physical_split_scan` enabled, and takes effect only in a shared-data cluster.
* **Default**: 1.5
* **Data type**: Double
* **Introduced in**: v4.2

### enable_lake_prepared_split_on_dup_table_scan

* **Description**: Whether to allow the prepared-physical-split scan on a Cloud-native (lake) table that is scanned by two or more scan operators in the same query (for example, a self-join, or a table referenced multiple times). When `false` (default), such duplicated scans fall back to the regular scan, because the prepared read state that the optimization reuses per scan is unsafe to share across sibling scans of the same table. Set it to `true` to opt those scans back into the optimization. Only affects scans with `enable_lake_prepared_physical_split_scan` enabled, and takes effect only in a shared-data cluster.
* **Default**: false
* **Data type**: Boolean
* **Introduced in**: v4.2

### enable_lake_tablet_internal_parallel

* **Description**: Whether to enable Parallel Scan for Cloud-native tables in a shared-data cluster.
* **Default**: true
* **Data type**: Boolean
* **Introduced in**: v3.3.0

### enable_lambda_pushdown

* **Description**: Session-scoped boolean toggle that controls predicate pushdown behavior in the optimizer. Specifically, the `PushDownPredicateProjectRule` consults this flag: when `true` (default) the rule may push predicates through `Project` operators even if those projects contain `LambdaFunctionOperator` expressions; when `false` the rule inspects the project's expressions and aborts the pushdown if any lambda is present (the rule returns no transformation). This affects only the optimizer transformation phase (planning) and can be changed per session via the `SessionVariable` getter/setter (`getEnableLambdaPushDown` / `setEnableLambdaPushdown`).
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.3.6, v3.4.0, v3.5.0

### enable_large_in_predicate

* **Scope**: Session
* **Description**: When enabled, the parser will convert IN-lists whose literal count meets or exceeds `large_in_predicate_threshold` into a special `LargeInPredicate` (handled in `AstBuilder`). The optimizer rule `LargeInPredicateToJoinRule` then converts that predicate into a `LEFT_SEMI_JOIN` (for IN) or `NULL_AWARE_LEFT_ANTI_JOIN` (for NOT IN) against a `RawValues` constant table, reducing FE memory and planning cost for very large IN lists by avoiding one expression node per constant. The transformation has correctness restrictions (no OR compound predicates, only one large-IN per query); if these restrictions or other conditions cause the optimization to fail, the planner throws `LargeInPredicateException` and upper layers (via `StmtExecutor` / `ConnectProcessor`) retry the query from the parser stage with `enable_large_in_predicate` disabled so the query falls back to the traditional expression-based IN handling. Use `large_in_predicate_threshold` to control the minimum literal count that triggers this behavior.
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### max_unknown_string_meta_length (global)

* **Description**: Fallback length for string columns in query result metadata when the max length is unknown. Clients that rely on the metadata may return empty values or truncation if the reported length is smaller than actual values. Valid range is `1` to `1048576`.
* **Default**: 64
* **Data Type**: int
* **Introduced in**: v3.5.16, v4.0.9

### enable_reduce_cast_varchar_length_inheritance (global)

* **Description**: Whether to preserve the target `VARCHAR(N)` length when `ReduceCastRule` eliminates a same-type `VARCHAR -> VARCHAR` cast. Enable this variable to keep prepare and execute result-set metadata consistent for statements such as `CAST(col AS VARCHAR(N))`.
* **Default**: false
* **Data Type**: Boolean
* **Introduced in**: v3.5.16, v4.0.9

### enable_reduce_cast_varchar_expr_sync_type (global)

* **Description**: Whether to synchronize the reused planner `Expr` type and origin type with the rewritten `VARCHAR(N)` type after `ReduceCastRule` eliminates a same-type `VARCHAR -> VARCHAR` cast.
* **Default**: true
* **Data Type**: Boolean
* **Introduced in**: v3.5.16, v4.0.9

### enable_list_partition_expression_pruning

* **Description**: Whether a predicate on an expression over the partition columns of a StarRocks table that uses list partitioning can prune partitions. A deterministic predicate that references only partition columns, for example `concat(y, m) = '202609'` or `p % 2 = 0`, is evaluated against each partition's values, and a partition is skipped only when the predicate is definitely false for it. A partition with several values for a referenced column is not skipped. The original predicate is still evaluated on the rows. Set it to `false` to plan such queries as before, for example to compare results.
* **Default**: true
* **Introduced in**: v26.3

### enable_load_profile

* **Scope**: Session
* **Description**: When enabled, the FE requests collection of the runtime profile for load jobs and the load coordinator will collect/export the profile after a load completes. For stream load, FE sets `TQueryOptions.enable_profile = true` and passes `load_profile_collect_second` (from `stream_load_profile_collect_threshold_second`) to backends; the coordinator then conditionally calls profile collection (see StreamLoadTask.collectProfile()). The effective behavior is the logical OR of this session variable and the table-level property `enable_load_profile` on the destination table; collection is further gated by `load_profile_collect_interval_second` (FE-side sampling interval) to avoid frequent collection. The session flag is read via `SessionVariable.isEnableLoadProfile()` and can be set per-connection with `setEnableLoadProfile(...)`.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_local_shuffle_agg

* **Description**: Controls whether the planner and cost model may produce a one-phase local aggregation plan that uses a local shuffle (Scan -> LocalShuffle -> OnePhaseAgg) instead of a two-phase/global-shuffle aggregation. When enabled (the default), the optimizer and cost model will:
  - allow replacing a SHUFFLE exchange between Scan and Global Agg with a local shuffle + one-phase agg on single-backend-and-compute-node clusters (see `PruneShuffleDistributionNodeRule` and `EnforceAndCostTask`),
  - let the cost model ignore network cost for SHUFFLE in that single-node case to favor the one-phase plan (`CostModel`).
  The replacement is only considered when `enable_pipeline_engine` is enabled and the cluster is a single backend+compute node. The planner still rejects local-shuffle conversion in unsafe cases (e.g., DISTINCT aggregates, detected data skew, missing/unknown column statistics, multi-input operators like joins, or other semantic restrictions). Some code paths (INSERT/UPDATE/DELETE planners and MaterializedViewOptimizer) temporarily disable this session flag because non-query sinks or certain rewrites require per-driver scan assignment that local-shuffle cannot use.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_low_cardinality_optimize_for_union_all

* **Description**: Whether to apply low-cardinality optimization through UNION ALL. When it is enabled, StarRocks merges the global dictionaries of the low-cardinality string columns from the inputs of a UNION ALL, so that its output column stays dictionary-encoded. The merge is skipped if the merged dictionary exceeds the threshold set by the FE configuration item `low_cardinality_threshold`.
* **Default**: true
* **Data type**: Boolean
* **Introduced in**: v4.2.0

### enable_materialized_view_agg_pushdown_rewrite

* **Description**: Whether to enable aggregation pushdown for materialized view query rewrite. If it is set to `true`, aggregate functions will be pushed down to Scan Operator during query execution and rewritten by the materialized view before the Join Operator is executed. This will relieve the data expansion caused by Join and thereby improve the query performance. For detailed information about the scenarios and limitations of this feature, see [Aggregation pushdown](../using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views.md#aggregation-pushdown).
* **Default**: false
* **Introduced in**: v3.3.0

### enable_materialized_view_for_insert

* **Description**: Whether to allow StarRocks to rewrite queries in INSERT INTO SELECT statements.
* **Default**: false, which means Query Rewrite in such scenarios is disabled by default.
* **Introduced in**: v2.5.18, v3.0.9, v3.1.7, v3.2.2

### enable_materialized_view_text_match_rewrite

* **Description**: Whether to enable text-based materialized view rewrite. When this item is set to true, the optimizer will compare the query with the existing materialized views. A query will be rewritten if the abstract syntax tree of the materialized view's definition matches that of the query or its sub-query.
* **Default**: true
* **Introduced in**: v3.2.5, v3.3.0

### enable_materialized_view_union_rewrite

* **Description**: Whether to enable materialized view union rewrite. If this item is set to `true`, the system seeks to compensate the predicates using UNION ALL when the predicates in the materialized view cannot satisfy the query's predicates.
* **Default**: true
* **Introduced in**: v2.5.20, v3.1.9, v3.2.7, v3.3.0

### enable_metadata_profile

* **Description**: Whether to enabled Profile for Iceberg Catalog metadata.
* **Default**: true
* **Introduced in**: v3.3.3

### enable_multicolumn_global_runtime_filter

Whether to enable multi-column global runtime filter. Default value: `false`, which means multi-column global RF is disabled.

If a Join (other than Broadcast Join and Replicated Join) has multiple equi-join conditions:

* If this feature is disabled, only Local RF works.
* If this feature is enabled, multi-column Global RF takes effect and carries `multi-column` in the partition by clause.

### enable_mv_planner

* **Scope**: Session
* **Description**: When enabled, activates the Materialized View (MV) planner mode for the current session. In this mode the optimizer:
  - Uses MV-specific rule set via `context.getRuleSet().addRealtimeMVRules()` instead of the regular join implementation rules (QueryOptimizer).
  - Allows stream implementation rules to apply (see `StreamImplementationRule.check` which returns true only when MV planner is on).
  - Alters scan/operator construction during logical plan transformation (e.g., RelationTransformer chooses `LogicalBinlogScanOperator` for native tables/materialized views when MV planner is enabled).
  - Disables or bypasses some standard transformations (for example, `SplitMultiPhaseAggRule.check` returns false when MV planner is on).
  Materialized view planning code (MaterializedViewAnalyzer) sets this flag around MV planning work (sets to true before planning and resets to false afterward), so it is primarily intended for MV plan generation and testing. Setting this session variable affects only the current session’s optimizer behavior.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_not_in_subquery_ignore_null

* **Scope**: Session
* **Description**: Whether `NULL` is ignored in `WHERE <expr> NOT IN (<subquery>)`. By default, `NOT IN` follows the SQL standard: a comparison with `NULL` is unknown, so a row is removed if its value or a value returned by the subquery is `NULL` and no other column of the comparison is different. When this variable is set to `true`, `NULL` is not equal to any value: `NULL` values returned by the subquery are ignored, and rows whose value is `NULL` are returned. For example, `1 NOT IN (2, NULL)`, with the values returned by a subquery, removes the row by default and keeps it when this variable is `true`. The query then runs as an ordinary left anti join, which can use a shuffle join instead of only a broadcast join, so it can be much faster if the subquery returns many rows. **The query results change if there are `NULL` values.** This variable only applies to `NOT IN` with a subquery that is a conjunct of the `WHERE` clause. It does not apply to `NOT IN` in the `SELECT` list or inside `OR`, or to `NOT IN` with a list of values. Asynchronous materialized views do not use this variable of the session or its global value. Set the property `session.enable_not_in_subquery_ignore_null` when you create the materialized view instead. The property of an existing materialized view cannot be changed. Queries with a different setting are not rewritten with a materialized view that contains such a `NOT IN`.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: -

### enable_optimize_skew_join_v1

* **Scope**: Session
* **Description**: Controls which skew-join optimization strategy the optimizer uses. When set to `true`, the optimizer enables the query-rewrite based skew join optimization: QueryOptimizer checks `sessionVariable.isEnableOptimizerSkewJoinByQueryRewrite()` after join-expression pushdown and, if enabled and `enableOptimizerSkewJoinByBroadCastSkewValues` is disabled, invokes `skewJoinOptimize(...)` which applies `SkewJoinOptimizeRule`. If `isEnableStatsToOptimizeSkewJoin` is enabled, `skewJoinOptimize` first merges projects and computes statistics (`Utils.calculateStatistics`) before applying the rule. The session setters enforce mutual exclusivity between `enableOptimizerSkewJoinByQueryRewrite` and `enableOptimizerSkewJoinByBroadCastSkewValues` (setting one flips the other), so only one skew strategy is active at a time.
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### enable_optimize_skew_join_v2

* **Description**: When enabled, the optimizer uses the broadcasted-skew-values strategy (Skew Join v2) to handle skewed joins. In the optimizer this flag activates the SkewShuffleJoinEliminationRule during dynamic rewrite and disables the query-rewrite based skew-join path (skewJoinOptimize). The two skew-join strategies are mutually exclusive: enabling this variable sets `enable_optimize_skew_join_v1` off and vice versa. This is a session-level variable intended to switch optimizer behavior for queries that benefit from using broadcasted skew statistics instead of query-rewrite transformations. Usage locations: `QueryOptimizer.dynamicRewrite(...)` and the main optimization flow in `QueryOptimizer` where skew-join optimization is applied.
* **Scope**: Session
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: -

### enable_paimon_function_predicate_pruning

* **Description**: Whether predicates on functions of Paimon columns can prune data. A predicate on a function of a date or datetime column, or a string prefix function of a string column, is converted into a condition on the column itself, for example `year(dt) = 2024` into `dt >= '2024-01-01' AND dt < '2025-01-01'`, so that Paimon skips partitions and files with it. It applies to the string and date/datetime-column functions listed for `enable_iceberg_function_predicate_pruning`. Any other deterministic predicate that references only string, integer, or date partition columns, for example `concat(y, m, d) = '20260901'`, is evaluated against each partition's values, and the splits of a partition are skipped only when the predicate is definitely false for it. The original predicate is still evaluated on the rows. Set it to `false` to plan such queries as before, for example to compare results.
* **Default**: true
* **Introduced in**: v26.3

### enable_parallel_merge

* **Description**: Whether to enable parallel merge for sorting. When this feature is enabled, the merge phase of sorting will utilize multiple threads for merge operations.
* **Default**: true
* **Introduced in**: v3.3

### enable_parquet_reader_bloom_filter

* **Default**: true
* **Type**: Boolean
* **Unit**: -
* **Description**: Whether to enable Bloom Filter optimization when reading Parquet files.
  * `true` (Default): Enable Bloom Filter optimization when reading Parquet files.
  * `false`: Disable Bloom Filter optimization when reading Parquet files.
* **Introduced in**: v3.5.0

### enable_parquet_reader_page_index

* **Default**: true
* **Type**: Boolean
* **Unit**: -
* **Description**: Whether to enable Page Index optimization when reading Parquet files.
  * `true` (Default): Enable Page Index optimization when reading Parquet files.
  * `false`: Disable Page Index optimization when reading Parquet files.
* **Introduced in**: v3.5.0

### enable_partition_hash_join

* **Description**: Whether to enable adaptive Partition Hash Join.
* **Default**: true
* **Introduced in**: v3.4

### enable_per_bucket_optimize

* **Description**: Whether to enable bucketed computation. When this feature is enabled, stage-one aggregation can be computed in bucketed order, reducing memory usage.
* **Default**: true
* **Introduced in**: v3.0

### enable_phased_scheduler

* **Description**: Whether to enable multi-phased scheduling. When multi-phased scheduling is enabled, it will schedule fragments according to their dependencies. For example, the system will first schedule the fragment on the build side of a Shuffle Join, and then the fragment on the probe side (Note that, unlike stage-by-stage scheduling, phased scheduling is still under the MPP execution mode). Enabling multi-phased scheduling can significantly reduce memory usage for a large number of UNION ALL queries.
* **Default**: false
* **Introduced in**: v3.3

### enable_pipeline_engine

* **Description**: Specifies whether to enable the pipeline execution engine. `true` indicates enabled and `false` indicates the opposite. Default value: `true`.
* **Default**: true

### enable_plan_advisor

* **Description**: Whether to enable Query Feedback feature for slow queries and manually marked queries.
* **Default**: true
* **Introduced in**: v3.4.0

### enable_predicate_reorder

* **Scope**: Session
* **Description**: When enabled, the optimizer applies the Predicate Reorder rule to AND (conjunctive) predicates during logical/physical plan rewrite. The rule extracts conjuncts via `Utils.extractConjuncts`, estimates each conjunct's selectivity with `DefaultPredicateSelectivityEstimator`, and reorders the conjuncts in ascending order of estimated selectivity (less restrictive first) to form a new `CompoundPredicateOperator` (AND). The rule only runs when the operator has a `CompoundPredicateOperator` with more than one conjunct. Statistics are gathered from child `OptExpression` statistics when available; for `PhysicalOlapScanOperator` it will fetch column statistics from `GlobalStateMgr.getCurrentState().getStatisticStorage()`. If child statistics are missing and the scan is not an OLAP scan, the rule skips reordering. The session variable is exposed via `SessionVariable.isEnablePredicateReorder()`, with `enablePredicateReorder()` and `disablePredicateReorder()` helper methods.
* **Default**: false
* **Data type**: boolean
* **Introduced in**: v3.2.0

### enable_profile

* **Description**: Specifies whether to send the profile of a query for analysis. The default value is `false`, which means no profile is required.

  By default, a profile is sent to the FE only when a query error occurs in the BE. Profile sending causes network overhead and therefore affects high concurrency.

  If you need to analyze the profile of a query, you can set this variable to `true`. After the query is completed, the profile can be viewed on the web page of the currently connected FE (address: `fe_host:fe_http_port/query`). This page lists the most recent profiles cached on that FE, up to the number specified by the FE configuration item `profile_info_reserved_num` (default: 500).

* **Default**: false

### enable_explain_in_profile

* **Scope**: Session
* **Description**: When set to `true` and a profile is built for the query, the `EXPLAIN COSTS` text of the executed plan is embedded in the profile's `Summary` section under the `ExplainPlan` key. This lets the optimizer's cardinality estimates, column statistics, predicates, runtime-filter declarations, and overall plan cost be inspected offline alongside the runtime metrics, which is useful when triaging slow queries from a saved profile artifact without access to the live cluster.

  The embedded plan honors the same desensitization controls as other persisted SQL artifacts: credential literals (e.g. in `FILES(...)`) are always redacted, and predicate / projection literals are rendered as digests when either the cluster-wide FE config `enable_sql_desensitize_in_log` or the session variable `enable_desensitize_explain` is enabled.
* **Default**: false
* **Data type**: boolean

### profile_log_latency_threshold_ms

* **Scope**: Session
* **Description**: Minimum query latency (milliseconds) for the FE to write a profile to `fe.profile.log`. Only queries with execution time greater than or equal to this value are logged. When set to `-1` (default), the FE config `profile_log_latency_threshold_ms` is used. When set to `0`, all profiles are logged. When set to a positive value (e.g. `1000`), only queries with latency ≥ that value (in ms) are logged. Use this session variable to override the deployment-wide config per connection.
* **Default**: -1
* **Data type**: long
* **Unit**: Milliseconds
* **Introduced in**: v4.2

### enable_query_cache

* **Description**: Specifies whether to enable the Query Cache feature. Valid values: true and false. `true` specifies to enable this feature, and `false` specifies to disable this feature. When this feature is enabled, it works only for queries that meet the conditions specified in the application scenarios of [Query Cache](../using_starrocks/caching/query_cache.md#application-scenarios).
* **Default**: false
* **Introduced in**: v2.5

### enable_query_dump

* **Description**: Controls per-session query dumping. When this variable is set to true and HTTP Query Dump mode is not active, the server will collect and persist the session's Dump informatation. For non-HTTP queries, the system will serialize the session Dump information and write it to the Query Dump Log when an exception occurs. For HTTP-triggered dumps, the system uses a separate path (to add exception stack traces into the connection's Dump information). Use this variable to opt a session into FE-side query dump collection for post-mortem analysis and debugging; it is evaluated at runtime per session and does not affect global behavior.
* **Default**: false
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_query_queue_load (global)

* **Description**: Boolean value to enable query queues for loading tasks.
* **Default**: false

### enable_query_queue_select (global)

* **Description**: Whether to enable query queues for SELECT queries.
* **Default**: false

### enable_query_queue_statistic (global)

* **Description**: Whether to enable query queues for statistics queries.
* **Default**: false

### enable_query_tablet_affinity

* **Description**: Boolean value to control whether to direct multiple queries against the same tablet to a fixed replica.

  In scenarios where the table to query has a large number of tablets, this feature significantly improves query performance because the meta information and data of the tablet can be cached in memory more quickly.

  However, if there are some hotspot tablets, this feature may degrade the query performance because it directs the queries to the same BE, making it unable to fully use the resources of multiple BEs in high concurrency scenarios.

* **Default**: false, which means the system selects a replica for each query.
* **Introduced in**: v2.5.6, v3.0.8, v3.1.4, and v3.2.0.

### enable_query_trigger_analyze

* **Default**: true
* **Type**: Boolean
* **Description**: Whether to enable query-trigger ANALYZE tasks on tables under external catalogs.
* **Introduced in**: v3.4.0

### enable_rbo_table_prune

* **Description**: When enabled, the optimizer applies Rule-Based (RBO) table pruning for cardinality-preserving joins in the current session. The optimizer runs a sequence of rewrite and pruning steps (partition pruning, project merge/separate, `UniquenessBasedTablePruneRule`, join reorder, and `RboTablePruneRule`) to remove unnecessary table scan alternatives and reduce scanned partitions/rows in joins. Enabling this option also disables join-equivalence derivation (`context.setEnableJoinEquivalenceDerive(false)`) while logical rule rewrite is running to avoid conflicting transformations. The pruning flow may additionally run `PrimaryKeyUpdateTableRule` for update statements if `enable_table_prune_on_update` is set. The rule is only executed when a query contains prunable joins (checked via `Utils.hasPrunableJoin(tree)`).
* **Scope**: Session
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_rewrite_groupingsets_to_union_all

* **Scope**: Session
* **Description**: When enabled, the optimizer applies the RewriteGroupingSetsByCTERule to transform SQL GROUPING SETS (including ROLLUP and CUBE semantics) into equivalent plans expressed as multiple aggregation branches combined with UNION ALL (implemented via CTEs). The system will conditionally run the iterative rewrite pass. This rewrite can improve compatibility with existing aggregation planning rules and enable further rule-based optimizations, but it typically expands the plan into multiple aggregation/union branches which may increase intermediate rows, memory usage, and planning time. If `cbo_push_down_grouping_set` is also set to `true`, the optimizer may additionally attempt push-down of grouping-set aggregates after or instead of this rewrite.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_runtime_adaptive_dop

* **Scope**: Session
* **Description**: When enabled for a session, the planner and fragment builder will mark pipeline-capable fragments that support runtime adaptive DOP to use adaptive degree-of-parallelism at runtime. This option only takes effect when `enable_pipeline_engine` is true and, from v4.2.1 onwards, spill is not enabled: with `enable_spill` set to true, or when a statement turns spill on itself (for example, writing to an Iceberg, Hive or FILES() table with `enable_connector_sink_spill` on), runtime adaptive DOP is not used. Enabling it causes fragments to call `enableAdaptiveDop()` during plan construction, and has runtime implications: join probes may wait for all build phases to complete (which conflicts with `group_execution` behavior), and enabling runtime adaptive DOP will disable pipeline-level multi-partitioned runtime filters (the setter clears `enablePipelineLevelMultiPartitionedRf`). The flag is recorded in the query profile and can be toggled per-session.
* **Default**: `false`
* **Data type**: boolean
* **Introduced in**: v3.2.0

### enable_runtime_filter_scan_range_pruning

* **Scope**: Session
* **Description**: Whether the FE skips the data files of an external table scan that a join runtime filter rules out, before it sends their scan ranges to the BEs. Scan ranges of an external table are sent in batches. When the runtime filter of a broadcast join arrives at the scan, the BE reports the minimum and maximum value of the filter to the FE with the reply to a batch, and the FE skips the files of the later batches whose values of the column, given by an identity partition value or by the column bounds of the file, do not overlap them. A file with no value that can pass the filter is the only kind skipped, so query results do not change. It applies to integer, DATE, DATETIME, and string (VARCHAR) columns of Iceberg tables. Setting `enable_dynamic_prune_scan_range` to `false` also turns it off.
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v4.2.1

### enable_scan_datacache

* **Description**: Specifies whether to enable the Data Cache feature. After this feature is enabled, StarRocks caches hot data read from external storage systems into blocks, which accelerates queries and analysis. For more information, see [Data Cache](../data_source/data_cache/data_cache.md). In versions prior to 3.2, this variable was named as `enable_scan_block_cache`.
* **Default**: true
* **Introduced in**: v2.5

### enable_shared_scan

* **Scope**: Session
* **Description**: Session-level boolean flag intended to request shared scan execution for pipeline queries. When pipeline execution is enabled, the FE will propagate this setting into the fragment execution parameters (`TExecPlanFragmentParams.enable_shared_scan`) so the BE can perform shared scanning (see `.../TFragmentInstanceFactory.java:153-159`). However, the FE currently does not honor user changes: `SessionVariable.isEnableSharedScan()` always returns `false` (see `.../SessionVariable.java:4176-4180`) and the feature has been disabled in FE since later versions due to incompatibility with event-based scheduling. As a result, setting this variable in a session has no effect in current releases.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### enable_short_circuit

* **Description**: Whether to enable short circuiting for queries. Default: `false`. If it is set to `true`, when the query meets the criteria (to evaluate whether the query is a point query): the conditional columns in the WHERE clause include all primary key columns, and the operators in the WHERE clause are `=` or `IN`, the query takes the short circuit.
* **Default**: false
* **Introduced in**: v3.2.3

### enable_sleep_function

* **Scope**: Session, Global
* **Description**: Whether `sleep()` actually sleeps. When set to `false`, `sleep(n)` returns its usual result (`true`, or `NULL` for a `NULL` argument) at once without sleeping. A `sleep()` in a `WHERE` clause runs once per row and holds a scan thread for the whole query. To stop SQL injected through an application from stalling the scan threads of every BE, an administrator can run `SET GLOBAL enable_sleep_function = false`. Like other global variables, the new value applies only to the current session and new sessions. Run [REFRESH CONNECTIONS](sql-statements/cluster-management/config_vars/REFRESH_CONNECTIONS.md) to apply it to existing connections, such as those in an application's connection pool. Statements that are already running are not affected.
* **Default**: `true`
* **Data Type**: boolean

### enable_sort_aggregate

* **Description**: Specifies whether to enable sorted streaming. `true` indicates sorted streaming is enabled to sort data in data streams.
* **Default**: false
* **Introduced in**: v2.5

### enable_spill

* **Description**: Whether to enable intermediate result spilling. Default: `false`. If it is set to `true`, StarRocks spills the intermediate results to disk to reduce the memory usage when processing aggregate, sort, or join operators in queries.
* **Default**: false
* **Introduced in**: v3.0

From v4.2.1 onwards, when aggregation spilling is enabled, grouping keys that cannot be sorted, such as MAP or ARRAY/STRUCT containing MAP, automatically use hash-partitioned (partitionwise) spilling even if `spill_partitionwise_agg` is `false`. Sortable grouping keys continue to follow that setting.

### enable_spill_to_remote_storage

* **Description**: Whether to enable intermediate result spilling to object storage. If it is set to `true`, StarRocks spills the intermediate results to the storage volume specified in `spill_storage_volume` after the capacity limit of the local disk is reached. For more information, see [Spill to object storage](../administration/management/resource_management/spill_to_disk.md#preview-spill-intermediate-result-to-object-storage).
* **Default**: false
* **Introduced in**: v3.3.0

### enable_split_topn_agg

* **Description**: Controls whether the optimizer may apply the SplitTopNAggregate transformation (implemented in `SplitTopNAggregateRule.java`). When enabled, the optimizer can rewrite a plan that has a TopN on top of an aggregation over an OLAP scan into a plan that:
  - computes a restricted TopN-aggregation on a right-side partial scan (push-down),
  - joins the TopN result back to the full scan,
  - and finalizes aggregation on the join result.
  This rewrite is intended to reduce work when TopN orders by aggregated columns and the limit is small. The rule is gated by several precise checks:
  - TopN limit is set and less than or equal to `split_topn_agg_limit` (session `splitTopNAggLimit`, default 10000).
  - scan/agg projections are identity (no column remapping).
  - statistics/row-count heuristics (skip when outputRowCount < limit * 10 and stats are reliable, unless running unit tests).
  - duplicated columns to be read twice ≤ 3.
  - duplicated columns are not long strings or complex types (string with averageRowSize ≥ 5 or missing stats is treated as long).
  - predicate complexity limits (≤ 2 conjuncts and ≤ 2 disjuncts).
  - only a subset (not zero or all) of aggregations are referenced by ORDER BY.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: -

### enable_split_topn_agg_limit

* **Description**: Session-level threshold (row count) that controls whether the SplitTopN aggregate optimization may be applied. When `enable_split_topn_agg` is on, the optimizer's SplitTopNAggregateRule will skip the split transformation if the TopN operator's LIMIT is equal to the default unlimited value or greater than this threshold. This variable only governs the numeric cutoff (number of rows); the rule still enforces other correctness and cost checks (projections, predicates, column/type constraints and scan statistics) before applying the transformation.
* **Scope**: Session
* **Default**: `10000`
* **Data Type**: long
* **Introduced in**: -

### enable_spm_rewrite

* **Description**: Whether to enable SQL Plan Manager (SPM) query rewrite. When enabled, StarRocks automatically rewrites queries to use bound query plans, improving query performance and stability.
* **Default**: false

### enable_strict_order_by

* **Description**: Used to check whether the column name referenced in ORDER BY is ambiguous. When this variable is set to the default value `TRUE`, an error is reported for such a query pattern: Duplicate alias is used in different expressions of the query and this alias is also a sorting field in ORDER BY, for example, `select distinct t1.* from tbl1 t1 order by t1.k1;`. The logic is the same as that in v2.3 and earlier. When this variable is set to `FALSE`, a loose deduplication mechanism is used, which processes such queries as valid SQL queries.
* **Default**: true
* **Introduced in**: v2.5.18 and v3.1.7

### enable_sync_materialized_view_rewrite

* **Description**: Whether to enable query rewrite based on synchronous materialized views.
* **Default**: true
* **Introduced in**: v3.1.11, v3.2.5

### enable_table_prune_on_update

* **Description**: Session-level boolean that controls whether the optimizer applies primary-key-specific table pruning rules for UPDATE statements. When enabled, QueryOptimizer (during the pruneTables stage) invokes `PrimaryKeyUpdateTableRule` to rewrite/prune update plans — potentially improving pruning for primary-key update patterns. This flag is only effective when rule-based/CBO table pruning is active (see `enable_rbo_table_prune`). It is disabled by default because the transformation can change data-layout/plan shape (e.g., bucket-shuffle layout for OlapTableSink) and may cause correctness or performance regressions for concurrent updates.
* **Default**: `false`
* **Data type**: boolean
* **Introduced in**: v3.2.4

### enable_tablet_internal_parallel

* **Description**: Whether to enable adaptive parallel scanning of tablets. After this feature is enabled, multiple threads can be used to scan one tablet by segment, increasing the scan concurrency.
* **Default**: true
* **Introduced in**: v2.3

### enable_tablet_pre_split

* **Description**: Per-session opt-out for Sample-Based Tablet Pre-Split. Defaults to `true` so the FE Config gates (`enable_tablet_pre_split_for_*`) remain the primary on/off switch. Set this to `false` for a session whose load you want to leave undisturbed. Both the matching Config flag and this session variable must be `true` for pre-split to run.
* **Default**: true
* **Introduced in**: v4.1.0

### enable_topn_filter_back_pressure

* **Description**: Whether a scan self-enables TopN runtime-filter (RF) back-pressure. When a TopN/stream-build RF (from an `ORDER BY ... LIMIT` query, or an aggregate runtime in-filter) targets a scan, back-pressure clamps the scan's read-ahead to a small number of IO tasks until the RF actually arrives. This prevents a burst of concurrent readers from overshooting the (non-concurrency-aware) row budget and flooding the downstream aggregation before the RF can prune. Applies to both shared-nothing (OLAP) and shared-data (lake/connector) scans. When set to `false`, a scan only back-pressures if the FE `topn_filter_back_pressure_mode` is enabled.
* **Default**: true
* **Introduced in**: v4.2.0

The following variables tune the back-pressure behavior and only take effect when `enable_topn_filter_back_pressure` is `true`:

| Variable | Default | Description |
| --- | --- | --- |
| `topn_filter_back_pressure_io_tasks` | 1 | Read-ahead IO-task cap applied while the TopN RF is still pending. Set it to `<= 0` to disable the clamp (the scan uses the full `io_tasks_per_scan_operator`). |
| `topn_back_pressure_num_rows` | 1024 | Number of rows a scan may read in the first throttle round before back-pressure starts throttling. The allowance doubles each subsequent round. |
| `topn_back_pressure_throttle_time_ms` | 8 | Duration (in milliseconds) of the first throttle window. The window doubles each subsequent round. |
| `topn_back_pressure_throttle_time_upper_bound_ms` | 100 | Upper bound (in milliseconds) on the total time back-pressure throttles a scan before giving up and letting it proceed at full read-ahead, even if the RF never arrived. |
| `topn_back_pressure_max_rounds` | 8 | Maximum number of throttle rounds before back-pressure gives up. |

### enable_topn_runtime_filter

* **Description**: Whether to enable TopN Runtime Filter. If this feature is enabled, a runtime filter will be dynamically constructed for ORDER BY LIMIT queries and pushed down to the scan for filtering.
* **Default**: true
* **Introduced in**: v3.3

### enable_ukfk_join_reorder

* **Scope**: Session
* **Description**: When enabled, the optimizer collects Unique Key (UK) / Foreign Key (FK) column constraints for the two join sides and uses that information to bias join reordering. If a join has an intact UK constraint, the optimizer may choose the FK table as the right child (probe/input) instead of using plain row-count comparison. The decision uses the helper allowFKAsRightTable(), which:
  * rejects reordering when the FK side is ordered by the FK column (`fkConstraint.isOrderByFK`),
  * computes normalized row counts by scaling row counts with summed column type sizes,
  * computes a scale ratio = fkNormalizedRows / max(1, ukNormalizedRows), and
  * allows the FK as right table only when the scale ratio and FK rows are below session thresholds (`max_ukfk_join_reorder_scale_ratio` and `max_ukfk_join_reorder_fk_rows`).
  If UK/FK conditions are not met, join ordering falls back to the default smaller-table-as-right-child heuristic (rowCount comparison). The variable is accessed via SessionVariable getters/setters and used in the JoinOrder optimizer rule.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.4

### enable_ukfk_opt

* **Description**: Enables optimizer support for Unique-Key / Foreign-Key (UK/FK) based transformations and statistics enhancements. When set, the optimizer runs `UKFKConstraintsCollector` to collect unique and foreign-key constraints bottom‑up and attach them to plan nodes (OptExpressions). The collected constraints are consumed by transformation rules such as `PruneUKFKJoinRule` (which can prune the UK-side of joins, rewrite predicates from UK to FK columns and add IS NULL checks for outer-join cases) and `PruneUKFKGroupByKeysRule` (which can remove redundant GROUP BY keys derived from UK/FK relationships). The collected UK/FK information is also used in `StatisticsCalculator` to produce tighter join cardinality estimates for UK‑FK joins and may replace default estimates when more precise. Default is conservative (`false`) because these optimizations rely on declared schema constraints and can change plan shape and predicate placement.
* **Default**: `false`
* **Scope**: Session
* **Data Type**: boolean
* **Introduced in**: v3.2.4

### enable_union_child_subfield_pushdown

* **Description**: Allows the optimizer to visit UNION branches and push down their own JSON or complex-type subfield expressions even when no subfield expression needs to be pushed down from above the UNION. This can expose scan access paths for expressions inside a branch, such as a JSON extraction above a JOIN. Requires the applicable subfield-pruning optimizations to be enabled. Setting this variable to `false` restores the previous behavior for this branch traversal only; it does not disable existing pushdown of subfield expressions from above a UNION or optimization of queries without a UNION. Check `ColumnAccessPath` or `ExtendedColumnAccessPath` in `EXPLAIN VERBOSE` to inspect the selected paths.
* **Default**: `true`
* **Data type**: Boolean
* **Scope**: Session

### enable_vector_index_refine

* **Description**: Whether to recompute exact distances from the original vectors and rerank candidates returned by a quantized vector index. This variable applies to IVFPQ and HNSW indexes using the `sq4`, `sq8`, or `pq` quantizer. It has no effect on unquantized HNSW indexes (`quantizer = flat`). Enabling it can improve result accuracy but increases I/O and computation. Use `EXPLAIN` and check `Refine: ON/OFF` to confirm whether refinement is active.
* **Default**: `false`
* **Data type**: Boolean
* **Scope**: Session
* **Introduced in**: v4.2.0

### enable_view_based_mv_rewrite

* **Description**: Whether to enable query rewrite for logical view-based materialized views. If this item is set to `true`, the logical view is used as a unified node to rewrite the queries against itself for better performance. If this item is set to `false`, the system transcribes the queries against logical views into queries against physical tables or materialized views and then rewrites them.
* **Default**: false
* **Introduced in**: v3.1.9, v3.2.5, v3.3.0

### enable_wait_dependent_event

* **Description**: Whether Pipeline waits for a dependent operator to finish execution before continuing within the same fragment. For example, in a left join query, when this feature is enabled, the probe-side operator waits for the build-side operator to finish before it starts executing. Enabling this feature can reduce memory usage, but may increase the query latency. However, for queries reused in CTE, enabling this feature may increase memory usage.
* **Default**: false
* **Introduced in**: v3.3

### enable_write_hive_external_table

* **Description**: Whether to allow for sinking data to external tables of Hive.
* **Default**: false
* **Introduced in**: v3.2

### event_scheduler

Used for MySQL client compatibility. No practical usage.

### force_schedule_local (Session)

* **Scope**: Session
* **Description**: When enabled, the query scheduler prefers assigning HDFS/file scan ranges to co‑located (local) compute backends that host the data blocks. `HDFSBackendSelector` receives this flag from the session and calls its computeForceScheduleLocalAssignment(...) path to: 1) select backends whose hostnames match scan-range locations, 2) choose among those local backends using reBalanceScanRangeForComputeNode(...) (which considers per-node assigned bytes and a max imbalance ratio), and 3) return remaining ranges for remote assignment via consistent hashing. `HiveConnectorScanRangeSource` also reads this session variable and, when set, emits block-level scan ranges (one per block) to enable local placement. Use this to improve data locality and reduce network I/O. Note it can increase skew (assignment imbalance) and may cause more rebalancing in heavy-locality scenarios.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### forward_to_leader

Used to specify whether some commands will be forwarded to the leader FE for execution. Alias: `forward_to_master`. The default value is `false`, meaning not forwarding to the leader FE. There are multiple FEs in a StarRocks cluster, one of which is the leader FE. Normally, users can connect to any FE for full-featured operations. However, some information is only available on the leader FE.

SHOW FRONTENDS, SHOW BACKENDS, and SHOW COMPUTE NODES are always forwarded to the leader FE, regardless of this variable.

The commands affected by this variable are as follows:

* SHOW BROKER: Forwarding to the leader FE allows users to view the boot time and last heartbeat information.

* SHOW TABLET

* SHOW RESOURCES

* ADMIN SHOW REPLICA DISTRIBUTION

* ADMIN SHOW REPLICA STATUS: Forwarding to the leader FE allows users to view the tablet information stored in the metadata of the leader FE. Normally, the tablet information should be the same in the metadata of different FEs. If an error occurs, you can use this method to compare the metadata of the current FE and the leader FE.

* ADMIN SHOW TABLET STATUS

* ADMIN SHOW AUTOMATED CLUSTER SNAPSHOT

* Show PROC: Forwarding to the leader FE allows users to view the PROC information stored in the metadata. This is mainly used for metadata comparison. Some PROC paths, such as `/transactions` and `/routine_loads`, are always forwarded to the leader FE, regardless of this variable.

### global_late_materialization_max_fetch_ops

* **Description**: The maximum number of Fetch operators that global late materialization can add to a query plan. A Fetch operator reads the deferred columns by row ID. After this limit is reached, the remaining deferred columns are read by the scan instead.
* **Default**: 4
* **Data type**: Int
* **Introduced in**: v4.2.0

### global_late_materialization_max_limit

* **Description**: The LIMIT threshold of global late materialization. The deferred columns are read only above an operator whose LIMIT is smaller than this value, so that they are read for at most this number of rows. If no operator in a query has a LIMIT smaller than this value, the columns are not deferred.
* **Default**: 4096
* **Data type**: Int
* **Introduced in**: v4.2.0

### group_concat_max_len

* **Description**: The maximum length of string returned by the [group_concat](sql-functions/string-functions/group_concat.md) function.
* **Default**: 1024
* **Min value**: 4
* **Unit**: Characters
* **Data type**: Long

### group_execution_max_groups

* **Description**: Maximum number of groups allowed for Group Execution. It is used to limit the granularity of splitting, preventing excessive scheduling overhead caused by an excessive number of groups.
* **Default**: 128
* **Introduced in**: v3.3

### group_execution_min_scan_rows

* **Description**: Minimum number of rows processed per group for Group Execution.
* **Default**: 5000000
* **Introduced in**: v3.3

### hash_join_push_down_right_table

* **Description**: Used to control whether the data of the left table can be filtered by using the filter condition against the right table in the Join query. If so, it can reduce the amount of data that needs to be processed during the query.
**Default**: `true` indicates the operation is allowed and the system decides whether the left table can be filtered. `false` indicates the operation is disabled. The default value is `true`.

### historical_nodes_min_update_interval

* **Description**: The minimum interval between two updates of historical node records. If the nodes of a cluster change frequently in a short period of time (that is, less than the value set in this variable), some intermediate states will not be recorded as valid historical node snapshots. The historical nodes are the main basis for the Cache Sharing feature to choose the right cache nodes during cluster scaling.
* **Default**: 600
* **Unit**: Seconds
* **Introduced in**: v3.5.1

### init_connect (global)

Used for MySQL client compatibility. No practical usage.

### innodb_read_only

* **Description**: Session-level flag (MySQL-compatible) that indicates the session's InnoDB read-only mode. The variable is declared and stored on the session as the Java field `innodbReadOnly` in `SessionVariable.java` and is accessible via `isInnodbReadOnly()` and `setInnodbReadOnly(boolean)`. The SessionVariable class only holds the flag; any enforcement (preventing write/DDL to InnoDB tables or altering transaction behavior) must be implemented by the transaction/storage/authorization layers which should read this session flag. Use this variable to convey client intent for read-only behavior within the current session for components that respect it.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### insert_max_filter_ratio

* **Description**: The maximum error tolerance of INSERT from files(). It's the maximum ratio of data records that can be filtered out due to inadequate data quality. When the ratio of unqualified data records reaches this threshold, the job fails. Range: [0, 1].
* **Default**: 0
* **Introduced in**: v3.4.0

### insert_timeout

* **Description**: The timeout duration of the INSERT job. Unit: Seconds. From v3.4.0 onwards, `insert_timeout` applies to operations involved INSERT (for example, UPDATE, DELETE, CTAS, materialized view refresh, statistics collection, and PIPE), replacing `query_timeout`.
* **Default**: 14400
* **Introduced in**: v3.4.0

### interactive_timeout

Used for MySQL client compatibility. No practical usage.

### io_tasks_per_scan_operator

* **Description**: The number of concurrent I/O tasks that can be issued by a scan operator. Increase this value if you want to access remote storage systems such as HDFS or S3 but the latency is high. However, a larger value causes more memory consumption.
* **Default**: 4
* **Data type**: Int
* **Introduced in**: v2.5

### jit_level

* **Description**: The level at which JIT compilation for expressions is enabled. Valid values:
  * `1`: The system adaptively enables JIT compilation for compilable expressions.
  * `-1`: JIT compilation is enabled for all compilable, non-constant expressions.
  * `0`: JIT compilation is disabled. You can disable it manually if any error is returned for this feature.
* **Default**: 1
* **Data type**: Int
* **Introduced in**: -

### join_late_materialization

* **Scope**: Session
* **Description**: Controls whether the planner enables "late materialization" on join operators. When set to `true`, PlanFragmentBuilder reads the session flag and calls `joinNode.setEnableLateMaterialization(...)` so join execution can defer full row/payload materialization until after join/key-based filtering. This reduces memory usage and I/O for joins with large payload columns or highly selective join predicates by carrying only join keys through the join and materializing payloads for matched rows. The flag is defined in `SessionVariable.java` as `JOIN_LATE_MATERIALIZATION` and defaults to `false`. Enabling this may interact with column-trimming and scan-stage pruning optimizations (for example `enable_filter_unused_columns_in_scan_stage`) and can change join runtime behavior; test queries for correctness and performance before enabling broadly.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.3.0, v3.4.0, v3.5.0

### k_factor

* **Description**: Multiplies the query `LIMIT` to determine how many vector index candidates each Segment returns. Values greater than `1` can improve recall after candidates from multiple Segments are merged, but increase index, memory, and downstream processing costs. The final candidate count is clamped to at least `1`.
* **Default**: `1`
* **Data type**: Double
* **Scope**: Session

### lake_bucket_assign_mode

* **Description**: The bucket assignment mode for queries against tables in external catalogs (data lakes). It applies only to scans of external catalog tables in colocate or bucket shuffle join fragments, and has no effect on StarRocks internal tables, including cloud-native tables in shared-data clusters. This variable controls how buckets are distributed among worker nodes when bucket-aware execution takes effect during query execution. Valid values:
  * `balance`: Distributes buckets evenly across worker nodes to achieve balanced workload and better performance.
  * `elastic`: Uses consistent hashing to assign buckets to worker nodes, which can provide better load distribution in elastic environments.
* **Default**: balance
* **Data type**: String
* **Introduced in**: v4.0

### language (global)

Used for MySQL client compatibility. No practical usage.

### large_in_predicate_threshold

* **Scope**: Session
* **Description**: Threshold (number of constants) at which the planner switches a regular IN-list predicate into the compact LargeInPredicate representation to avoid building very large ASTs and heavy FE analysis/planning overhead. When `enable_large_in_predicate` is true and an IN-list (string or integer) contains >= this many literals, the parser (AstBuilder) creates a LargeInPredicate containing the raw text and a compact value list (and keeps only a minimal representative Expr in the AST). For integer lists the parser additionally verifies all literals can be parsed as integral values and will fall back to a normal InPredicate if parsing fails. LargeInPredicate is later transformed into a left semi/anti join for execution, improving parse/analyze/deploy performance for queries with very large constant IN lists. The variable is exposed as a session-level `VariableMgr.VarAttr` and can be get/set per session.
* **Default**: `100000`
* **Data Type**: int
* **Introduced in**: -

### license (global)

* **Description**: Displays the license of StarRocks.
* **Default**: Apache License 2.0

### load_mem_limit

Specifies the memory limit for the import operation. The default value is 0, meaning that no per-task limit is set and the import is limited only by the memory limit of all load processes on each BE node (BE configuration items `load_process_max_memory_limit_percent` and `load_process_max_memory_limit_bytes`).

For an `INSERT` operation, which involves both query and import, the memory limit for the query part is set by `query_mem_limit` and the memory limit for the import part is set by `load_mem_limit`.

Broker Load also uses this variable unless the `load_mem_limit` job property is specified. For Broker Load, this value limits both the query part and the import part of the job. Stream Load uses the `load_mem_limit` HTTP header instead. Routine Load does not use this variable.

### log_rejected_record_num (v3.1 and later)

Specifies the maximum number of unqualified data rows that can be logged. Valid values: `0`, `-1`, and any non-zero positive integer. Default value: `0`.

* The value `0` specifies that data rows that are filtered out will not be logged.
* The value `-1` specifies that all data rows that are filtered out will be logged.
* A non-zero positive integer such as `n` specifies that up to `n` data rows that are filtered out can be logged on each BE.

### low_cardinality_optimize_v2

* **Scope**: Session
* **Description**: Deprecated and has no effect. The legacy low-cardinality rewrite (`AddDecodeNodeForDictStringRule`) was removed, and the optimizer always uses `LowCardinalityRewriteRule` when `cbo_enable_low_cardinality_optimize` is enabled. The variable is kept so that existing `SET` statements still succeed.
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.3.0, v3.4.0, v3.5.0

### lower_case_table_names (global)

Used for MySQL client compatibility. No practical usage. Table names in StarRocks are case-sensitive.

### materialized_view_rewrite_mode (v3.2 and later)

Specifies the query rewrite mode of asynchronous materialized views. Valid values:

* `disable`: Disable automatic query rewrite of asynchronous materialized views.
* `default` (Default value): Enable automatic query rewrite of asynchronous materialized views, and allow the optimizer to decide whether a query can be rewritten using the materialized view based on the cost. If the query cannot be rewritten, it directly scans the data in the base table.
* `default_or_error`: Enable automatic query rewrite of asynchronous materialized views, and allow the optimizer to decide whether a query can be rewritten using the materialized view based on the cost. If the query cannot be rewritten, an error is returned.
* `force`: Enable automatic query rewrite of asynchronous materialized views, and the optimizer prioritizes query rewrite using the materialized view. If the query cannot be rewritten, it directly scans the data in the base table.
* `force_or_error`: Enable automatic query rewrite of asynchronous materialized views, and the optimizer prioritizes query rewrite using the materialized view. If the query cannot be rewritten, an error is returned.

### materialized_view_subquery_text_match_max_count

* **Description**: Specifies the maximum number of times that the system checks whether a query's sub-query matches the materialized views' definition.
* **Default**: 4
* **Introduced in**: v3.2.5, v3.3.0

### max_allowed_packet

* **Description**: Used for compatibility with the JDBC connection pool C3P0. This variable specifies the maximum size of packets that can be transmitted between the client and server.
* **Default**: 33554432 (32 MB). You can raise this value if the client reports "PacketTooBigException".
* **Unit**: Byte
* **Data type**: Int

### max_array_length

* **Scope**: Session
* **Description**: The maximum number of elements in an array produced by an array function. If a function produces a larger array, the query fails instead of returning an oversized array. `0` or a negative value means no limit. This limit is intended for all functions that build arrays, but only [array_agg](sql-functions/array-functions/array_agg.md) enforces it so far.
* **Default**: 0
* **Data type**: Long
* **Introduced in**: v4.2

### max_parallel_scan_instance_num

* **Scope**: Session
* **Description**: Session-level integer that caps the number of parallel scan instances the planner will produce for scan operators (applied to OLAP/Lake scan nodes). The value is propagated into the scan node Thrift message (`TOlapScanNode.max_parallel_scan_instance_num`) and is included in query/load runtime profiles. It is declared with `@VariableMgr.VarAttr` and can be read/set via the session variable APIs (`getMaxParallelScanInstanceNum` / `setMaxParallelScanInstanceNum`). Use this to limit scan parallelism per session for resource control or debugging. When left at the default `-1`, the planner/system default (resource- or configuration-derived) parallelism is used.
* **Default**: `-1`
* **Data Type**: int
* **Introduced in**: v3.2.0

### max_pipeline_dop

* **Scope**: Session
* **Description**: The per-session upper bound for the pipeline engine's degree-of-parallelism (DOP). Behavior:
  * Applies only when `enable_pipeline_engine` is enabled and `pipeline_dop` is not explicitly set (greater than 0). If `pipeline_dop` greater than 0 this variable is ignored and `pipeline_dop` is used directly.
  * When `pipeline_dop` less than or equal to 0 (adaptive/default mode), the effective DOP for execution is computed as min(`max_pipeline_dop`, the backend default DOP returned by BackendResourceStat). For pipeline sinks the same logic uses the sink default DOP.
  * If `max_pipeline_dop` less than or equal to 0 no additional cap is applied and the backend default DOP is used.
  * Purpose: avoid negative overhead from scheduling on machines with very large core counts by capping automatically computed parallelism.
* **Default**: `64`
* **Data Type**: int
* **Introduced in**: v3.2.0

### max_pushdown_conditions_per_column

* **Description**: The maximum number of predicates that can be pushed down for a column.
* **Default**: -1, indicating that the value in the `be.conf` file is used. If this variable is set to a value greater than 0, the value in `be.conf` is ignored.
* **Data type**: Int

### max_scan_key_num

* **Description**: The maximum number of scan key segmented by each query.
* **Default**: -1, indicating that the value in the `be.conf` file is used. If this variable is set to a value greater than 0, the value in `be.conf` is ignored.

### metadata_collect_query_timeout

* **Description**: The timeout duration for Iceberg Catalog metadata collection queries.
* **Unit**: Second
* **Default**: 60
* **Introduced in**: v3.3.3

### nested_mv_rewrite_max_level

* **Description**: The maximum levels of nested materialized views that can be used for query rewrite.
* **Value range**: [1, +∞). The value of `1` indicates that only materialized views created on base tables can be used for query rewrite.
* **Default**: 3
* **Data type**: Int

### net_buffer_length

Used for MySQL client compatibility. No practical usage.

### net_read_timeout

Used for MySQL client compatibility. No practical usage.

### net_write_timeout

Used for MySQL client compatibility. No practical usage.

### new_planner_agg_stage

* **Scope**: Session
* **Description**: Controls how the new planner selects aggregation phase decomposition. Valid integer values (0–4):
  * `0` (AUTO) — allow the optimizer to choose the aggregation stage selection. When `0` is set, cost-based multi-stage decisions can be enabled via `enable_cost_based_multi_stage_agg`.
  * `1` (ONE_STAGE) — force a single-stage aggregate.
  * `2` (TWO_STAGE) — force a two-stage aggregate.
  * `3` (THREE_STAGE) — force a three-stage aggregate (only producible for single-column DISTINCT scenarios).
  * `4` (FOUR_STAGE) — force a four-stage aggregate (only producible for single-column DISTINCT scenarios).
  Setting a forced stage overrides automatic selection logic used by optimizer rules (for example, SplitMultiPhaseAggRule and related cost checks). When `0` is set, the planner may still be constrained by `enable_cost_based_multi_stage_agg`. The variable is consulted in cost enforcement (EnforceAndCostTask), aggregation-splitting rules, and plan-fragment construction to influence exchange/partitioning and pruning decisions.
* **Default**: `0`
* **Data Type**: int
* **Introduced in**: v3.2.0

### new_planner_optimize_timeout

* **Description**: The timeout duration of the query optimizer. When the optimizer times out, an error is returned and the query is stopped, which affects the query performance. You can set this variable to a larger value based on your query or contact StarRocks technical support for troubleshooting. A timeout often occurs when a query has too many joins.
* **Default**: 3000
* **Unit**: ms

### ngram_search_support_utf8

* **Description**: Whether [`ngram_search`](sql-functions/string-functions/ngram_search.md) and `ngram_search_case_insensitive` compute n-grams by UTF-8 characters instead of bytes. Set it to `true` to compute the similarity of non-ASCII text, such as Chinese or Cyrillic text, correctly.
* **Default**: false
* **Data type**: Boolean
* **Introduced in**: v4.2.0

### one_tablet_opt_max_tablet_rows

* **Description**: When a query scans one tablet, StarRocks can run a single aggregation phase and return results without a shuffle. If the tablet exceeds this row limit, StarRocks normally uses a distributed plan. For a range-distributed table, the optimization can still apply when the first range key column is also the first sort key column. The histogram on that column must indicate that the estimated row count for the selected range is at most 1,048,576 and does not exceed this limit. Without a usable histogram, StarRocks uses the tablet row count. Set this variable to `-1` to disable the size check.
* **Default**: 10000000
* **Data type**: Long
* **Introduced in**: v4.2

### optimizer_materialized_view_timelimit

* **Description**: Specifies the maximum time that one materialized view rewrite rule can consume. When the threshold is reached, this rule will not be used for query rewrite.
* **Default**: 1000
* **Unit**: ms
* **Introduced in**: v3.1.9, v3.2.5

### orc_use_column_names

* **Description**: Used to specify how columns are matched when StarRocks reads ORC files from Hive. The default value is `false`, which means columns in ORC files are read based on their ordinal positions in the Hive table definition. If this variable is set to `true`, columns are read based on their names.
* **Default**: false
* **Introduced in**: v3.1.10

### paimon_global_index_mode

* **Description**: Controls where Paimon Global Index predicates are evaluated during scan planning. Values are case-insensitive:
  * `off`: Disables Global Index use, including during optimizer statistics collection. Ordinary partition and file pruning remain available.
  * `local`: Uses the Paimon Java SDK on FE, respecting the table's `global-index.enabled` setting.
  * `auto`: Sends eligible scalar BTree index file information to BE/CN for evaluation, then passes the returned bitmap to the Java SDK to generate data splits. If distributed evaluation is unavailable or fails, including when applying the bitmap to split planning, plans a fresh data scan with the original predicate and snapshot. Automatic SDK index evaluation is disabled, including during optimizer statistics collection.
  * `distributed`: Uses the same distributed evaluation path as `auto`, and returns index discovery, validation, execution, collection, or bitmap application errors to the caller. Scans without an eligible indexed predicate use ordinary data planning with automatic SDK index evaluation disabled.
* **Default**: auto
* **Data type**: String
* **Introduced in**: v4.2.1
* **Limits**: Distributed evaluation applies to snapshot reads of data evolution tables on the main branch with compatible key schemas and complete index coverage. At most 4096 index shards and 1 MiB of serialized bitmap per shard. FE collection sets a budget of one eighth of the query memory limit, capped at 64 MiB, with conservative bounds on serialized bytes and candidate row count. Coverage, budget, row-filtering, and column-masking checks can reject distributed evaluation. In `auto`, these errors trigger ordinary data planning without Global Index pruning. In `distributed`, they are returned to the caller. Query cancellation, an exhausted outer timeout, or a failed fallback scan stops planning.
* **Diagnostics**: External traces include `PaimonGlobalIndex.Mode`, `PaimonGlobalIndex.Evaluate`, `PaimonGlobalIndex.ValidateCoverage`, `PaimonGlobalIndex.Result` and `PaimonGlobalIndex.Fallback`. With metadata profiling enabled, native scanner profiles include index open, evaluation and serialization times, serialized bytes and filesystem I/O counters.

### paimon_reader_mode

* **Description**: Controls the reader used for Paimon tables. Valid values are `AUTO`, `JNI`, and `NATIVE` (case-insensitive).

  * `AUTO`: StarRocks automatically selects an appropriate reader.
  * `JNI`: Forces the Paimon Java reader through JNI.
  * `NATIVE`: Uses the StarRocks file reader when compatible; otherwise requires a compatible paimon-cpp read. The query fails instead of falling back to JNI.
  * Setting `paimon_force_jni_reader=true` is equivalent to selecting `JNI` and takes precedence over this variable.
* **Default**: AUTO
* **Data type**: String
* **Introduced in**: v4.2

### parallel_exchange_instance_num

Used to set the number of exchange nodes that an upper-level node uses to receive data from a lower-level node in the execution plan. The default value is -1, meaning the number of exchange nodes is equal to the number of execution instances of the lower-level node. When  this variable is set to be greater than 0 but smaller than the number of execution instances of the lower-level node, the number of exchange nodes equals the set value.

In a distributed query execution plan, the upper-level node usually has one or more exchange nodes to receive data from the execution instances of the lower-level node on different BEs. Usually the number of exchange nodes is equal to the number of execution instances of the lower-level node.

In some aggregation query scenarios where the amount of data decreases drastically after aggregation, you can try to modify this variable to a smaller value to reduce the resource overhead. An example would be running aggregation queries using the Duplicate Key table.

### parallel_fragment_exec_instance_num

Used to set the number of instances used to scan nodes on each BE. The default value is 1.

This variable takes effect only when the pipeline engine is disabled (`enable_pipeline_engine` is `false`). When the pipeline engine is enabled (default), StarRocks does not use this variable to set query parallelism. Use [pipeline_dop](#pipeline_dop) instead. The only exception is that, when `enable_adaptive_sink_dop` is `false`, the sink parallelism of INSERT INTO, UPDATE, and DELETE jobs is set to the value of this variable.

A query plan typically produces a set of scan ranges. This data is distributed across multiple BE nodes. A BE node will have one or more scan ranges, and by default, each BE node's set of scan ranges is processed by only one execution instance. When machine resources suffice, you can increase this variable to allow more execution instances to process a scan range simultaneously for efficiency purposes.

The number of scan instances determines the number of other execution nodes in the upper level, such as aggregation nodes and join nodes. Therefore, it increases the concurrency of the entire query plan execution. Modifying this variable will help  improve efficiency, but larger values will consume more machine resources, such as CPU, memory, and disk IO.

### parallel_merge_late_materialization_mode

* **Description**: The late materialization mode of parallel merge for sorting. Valid values:
  * `AUTO`
  * `ALWAYS`
  * `NEVER`
* **Default**: `AUTO`
* **Introduced in**: v3.3

### partial_update_mode

* **Description**: Used to control the mode of partial updates. Valid values:

  * `auto` (default): The system automatically determines the mode of partial updates by analyzing the UPDATE statement and the columns involved.
  * `column`: The column mode is used for the partial updates, which is particularly suitable for the partial updates which involve a small number of columns and a large number of rows.

  For more information, see [UPDATE](sql-statements/table_bucket_part_index/UPDATE.md#partial-updates-in-column-mode-since-v31).
* **Default**: auto
* **Introduced in**: v3.1

### performance_schema (global)

Used for compatibility with MySQL JDBC versions 8.0.16 and above. No practical usage.

### phased_scheduler_max_concurrency

* **Description**: The concurrency for phased scheduler scheduling leaf node fragments. For example, the default value means that, in a large number of UNION ALL Scan queries, at most two scan fragments are allowed to be scheduled at the same time.
* **Default**: 2
* **Introduced in**: v3.3

### pipeline_dop

* **Description**: The parallelism of a pipeline instance, which is used to adjust the query concurrency. Default value: 0, indicating the system automatically adjusts the parallelism of each pipeline instance. This variable also controls the parallelism of loading jobs on OLAP tables. You can also set this variable to a value greater than 0. Generally, set the value to half the number of physical CPU cores. From v3.0 onwards, StarRocks adaptively adjusts this variable based on query parallelism.

* **Default**: 0
* **Data type**: Int

### pipeline_profile_level

* **Description**: Controls the level of the query profile. A query profile often has five layers: Fragment, FragmentInstance, Pipeline, PipelineDriver, and Operator. Different levels provide different details of the profile:

  * 1: default value. StarRocks simplifies the profile and combines metrics of the profile to reduce profile layers.
  * 2: StarRocks retains all the layers of the profile. The profile size is large in this scenario, especially when the SQL query is complex. This value is not recommended.

  From v3.1.3 onwards, level 0 is no longer supported, and any value other than `2` is treated as `1`.

* **Default**: 1
* **Data type**: Int

### pipeline_sink_dop

* **Description**: The parallelism of sink for loading data into Iceberg tables and Hive tables, updating Iceberg tables using UPDATE and MERGE INTO, and unloading data using INSERT INTO FILES(). It is used to adjust the concurrency of these jobs. Default value: 0, indicating the system automatically adjusts the parallelism. You can also set this variable to a value greater than 0. `pipeline_dop` does not limit the parallelism of these sinks. The exception is UPDATE and MERGE INTO that do not distribute rows by partition, for example, on unpartitioned Iceberg tables, when this variable is 0. To limit the parallelism, set this variable.
* **Default**: 0
* **Data type**: Int

### plan_fragment_num_limit

* **Description**: The maximum number of plan fragments of a query. The limit is checked after the query is planned and before its scan ranges are listed and its fragments are deployed; when exceeded, the query returns an error. A very large plan, typically produced by a view that is referenced many times and inlined once per reference, can exhaust the FE memory while it is deployed. When set to `0`, no limit is applied.
* **Scope**: Session
* **Default**: `2000`
* **Data type**: Int

### plan_mode

* **Description**: The metadata retrieval strategy of Iceberg Catalog. For more information, see [Iceberg Catalog metadata retrieval strategy](../data_source/catalog/iceberg/iceberg.md#appendix-a-periodic-metadata-refresh-strategy). Valid values:
  * `auto`: The system will automatically select the retrieval plan.
  * `local`: The FE parses Iceberg manifest files locally and streams scan ranges to BEs incrementally as manifests are processed. This avoids collecting all splits before execution begins, reducing memory usage and first-byte latency.
  * `distributed`: Manifest parsing is offloaded to multiple BEs in parallel. The FE must wait for all BEs to finish before delivering any scan ranges, which can cause high memory usage and long wait times on large tables with many manifest files. Prefer this only if FE CPU is a bottleneck and the table has a very large number of manifests.
* **Default**: local (changed from `auto` in v4.2.0; with incremental scan range delivery enabled by default since v3.5, `local` mode provides lower memory usage and lower latency than `distributed` for most workloads)
* **Introduced in**: v3.3.3

#### enable_iceberg_column_statistics

* **Description**: Deprecated and has no effect. The statistics of an Iceberg scan no longer depend on it: the column value distribution comes from ANALYZE statistics and the NDVs the table version records (see [`enable_iceberg_metadata_count`](#enable_iceberg_metadata_count)). The variable is kept so that existing `SET` statements still succeed.
* **Default**: false
* **Introduced in**: v3.4

### populate_datacache_mode

* **Description**: Specifies the population behavior of Data Cache when reading data blocks from external storage systems. Valid values:
  * `auto` (default): the system automatically caches data selectively based on the population rule.
  * `always`: Always cache the data.
  * `never`: Never cache the data.
* **Default**: auto
* **Introduced in**: v3.3.2

### pq_refine_factor

* **Description**: Additional candidate multiplier for a vector range search when `enable_vector_index_refine` is enabled. It is applied after `k_factor`. Increasing it can improve recall before exact-distance reranking, but increases index, I/O, and distance-computation costs.
* **Default**: `1`
* **Data type**: Double
* **Scope**: Session

### prefer_compute_node

* **Description**: Specifies whether the FEs distribute query execution plans to CN nodes. This variable takes effect only in shared-nothing clusters. Valid values:
  * `true`: indicates that the FEs distribute query execution plans to CN nodes.
  * `false`: indicates that the FEs do not distribute query execution plans to CN nodes.

  Regardless of this variable, scans of external tables run only on CN nodes whenever any CN node is alive.
* **Default**: false
* **Introduced in**: v2.4

### query_cache_agg_cardinality_limit

* **Description**: The upper limit of cardinality for GROUP BY in Query Cache. Query Cache is not enabled if the rows generated by GROUP BY exceeds this value. Default value: 5000000. If `query_cache_entry_max_bytes` or `query_cache_entry_max_rows` is set to 0, the Passthrough mode is used even when no computation results are generated from the involved tablets.
* **Default**: 5000000
* **Data type**: Long
* **Introduced in**: v2.5

### query_cache_entry_max_bytes

* **Description**: The threshold for triggering the Passthrough mode. When the number of bytes or rows from the computation results of a specific tablet accessed by a query exceeds the threshold specified by `query_cache_entry_max_bytes` or `query_cache_entry_max_rows`, the query is switched to Passthrough mode.
* **Valid values**: 0 to 9223372036854775807
* **Default**: 4194304
* **Unit**: Byte
* **Introduced in**: v2.5

### query_cache_entry_max_rows

* **Description**: The upper limit of rows that can be cached. See the description in `query_cache_entry_max_bytes`. Default value: .
* **Default**: 409600
* **Introduced in**: v2.5

### query_cache_size (global)

Used for MySQL client compatibility. No practical use.

### query_cache_type

Used for compatibility with JDBC connection pool C3P0. No practical use.

### query_delivery_timeout

* **Scope**: Session
* **Description**: Timeout (in seconds) for phase 1 of query execution — the delivery of all plan fragment instances from the coordinator (FE) to backend executors (BEs). StarRocks executes queries in two phases: (1) deliver fragments to BEs, and (2) pull results after fragments are prepared. `query_delivery_timeout` controls how long the coordinator waits for fragment delivery to complete before timing out. When building the query options sent to the backend, the value is assigned to the `query_delivery_timeout` field (subject to an internal cap to avoid integer overflow). If `enablePhasedScheduler` is enabled, the system uses the `query_timeout` value instead for delivery timeout.
* **Default**: `300`
* **Data Type**: int (seconds)
* **Introduced in**: v3.2.0

### query_history_load_interval_seconds (global)

* **Description**: The interval at which the query history buffered in FE memory is written to the `_statistics_.query_history` table when `enable_query_history` is `true`. There is no background timer: the buffered history is written when a SELECT statement finishes after this interval has elapsed since the last write. On busy clusters, it can also be written before the interval elapses, once the serialized buffer reaches 200 MB.
* **Default**: 900
* **Unit**: Second
* **Introduced in**: v4.0

### query_mem_limit

* **Description**: Used to set the memory limit of a query on each BE node. The default value is 0, which means no limit for it. This item takes effect only after Pipeline Engine is enabled. When the `Memory Exceed Limit` error happens, you could try to increase this variable. Setting it to `0` indicates no limit is imposed.
* **Default**: 0
* **Unit**: Byte

### query_queue_concurrency_limit (global)

* **Description**: The upper limit of concurrent queries on a BE. It takes effect only after being set greater than `0`. Setting it to `0` indicates no limit is imposed.
* **Default**: 0
* **Data type**: Int

### query_queue_cpu_used_permille_limit (global)

* **Description**: The upper limit of CPU usage permille (CPU usage * 1000) on a BE. It takes effect only after being set greater than `0`. Setting it to `0` indicates no limit is imposed.
* **Value range**: [0, 1000]
* **Default**: `0`

### query_queue_max_queued_queries (global)

* **Description**: The upper limit of queries in a queue. When this threshold is reached, incoming queries are rejected. It takes effect only after being set greater than `0`. Setting it to `0` indicates no limit is imposed.
* **Default**: `1024`.

### query_queue_mem_used_pct_limit (global)

* **Description**: The upper limit of memory usage percentage on a BE. It takes effect only after being set greater than `0`. Setting it to `0` indicates no limit is imposed. Under Query Queue v1, it applies to every BE and CN node of the cluster. Under Query Queue v2, new queries wait while any alive node reaches the limit. See [Memory admission](../administration/management/resource_management/query_queues.md#memory-admission).
* **Value range**: [0, 1]
* **Default**: 0

### query_queue_pending_timeout_second (global)

* **Description**: The maximum timeout of a pending query in a queue. When this threshold is reached, the corresponding query is rejected.
* **Default**: 300
* **Unit**: Second

### query_timeout

* **Description**: Used to set the query timeout in "seconds". This variable will act on all query statements in the current connection. The default value is 300 seconds. From v3.4.0 onwards, `query_timeout` does not apply to operations involved INSERT (for example, UPDATE, DELETE, CTAS, materialized view refresh, statistics collection, and PIPE).
* **Value range**: [1, 259200]
* **Default**: 300
* **Data type**: Int
* **Unit**: Second

### range_pruner_max_predicate

* **Description**: The maximum number of IN predicates that can be used for Range partition pruning. Default value: 100. A value larger than 100 may cause the system to scan all tablets, which compromises the query performance.
* **Default**: 100
* **Introduced in**: v3.0

### range_scan_execution_mode

* **Description**: Experimental execution mode for read-only single-table aggregates on native shared-data range-colocate tables. `colocate` preserves range colocation. `parallel` gives the scan effective ANY distribution and requires Hash/Gather Exchanges to merge aggregates, including exact `COUNT DISTINCT`. Values are case-insensitive; `auto` is unsupported.
* **Scope**: Session
* **Default**: `colocate`
* **Data type**: String
* **Valid values**: `colocate`, `parallel`, `grouped`
* **Introduced in**: v4.2.1

A nonempty parallel scan must select at least two logical partitions and two real tablets, and the selected compute resource must contain at least two eligible CNs. Among aggregates with the DISTINCT modifier, only `COUNT DISTINCT` is supported. Pipeline execution and `parallel_fragment_exec_instance_num = 1` are required. Parallel mode adds network and aggregate-state transfer costs and can increase non-owner remote reads; it does not guarantee a speedup or use of every compute node. Partition and tablet pruning remain unchanged.

Parallel mode rejects writes/refreshes, joins, set operations, CTEs, subqueries, analytic functions, grouping sets, special/historical/metadata/cache-stat or sampled/hinted scans, MV/rollup source replacement, multiple final scans, Query Cache, phased scheduling, prepared physical split scans, single-node plans, and nonpipeline execution. Fully pruned input retains normal empty-aggregate semantics. Unsupported requests fail explicitly without changing other session settings.

`grouped` is a session-only experimental opt-in. It forms temporary groups from tablet range boundaries and aligns scan tasks for the same key range across selected partitions. All input rows for a SQL aggregation group are processed by one aggregate logical driver on one CN, eliminating key-based shuffles of raw rows between CNs and within a CN. Filters, output aliases, HAVING, and final ORDER BY/LIMIT retain their semantics when the complete grouping proof is preserved. Applicability is checked during planning; requests outside the current experimental implementation fail explicitly.

Grouped execution captures source versions and tablet ranges once, then forms complete key-range groups across all selected physical partitions. It requires at least two selected physical partitions and two nonempty key-range groups. Each group feeds one blocking HASH aggregate and only finalized scalar results are gathered. It requires Pipeline and Group Execution, and `parallel_fragment_exec_instance_num = 1`. The parallel-mode exclusions also apply; forced multi-stage aggregation and incompatible global late materialization are unsupported. Sort aggregation and per-bucket aggregation are disabled for this path. Fully pruned input retains normal empty-input semantics. PREPARE/EXECUTE re-plans aggregates under the current mode instead of reusing a complete physical plan.

Grouped scans support ordinary, nonprepared physical rowid splitting when `enable_lake_tablet_internal_parallel` is enabled. Each complete key group still has one aggregate logical driver on one CN; additional I/O tasks feed that same driver without a key shuffle. Disabling `enable_lake_tablet_internal_parallel` retains the unsplit path. The default 16 I/O slots limit live I/O concurrency, not the number of generated child tasks.

A scan supports at most 1,024 groups and 8,192 root clip tasks; these limits do not cap generated I/O children. Group Execution capacity also applies. EXPLAIN reports grouped execution and unique source/group/root-task counts. `RangeClipTasks` counts successfully opened root clips once and excludes children; `MorselsCount` includes roots and children. Use `PeakIOTasks` with scan time, rows and remote bytes to assess I/O concurrency. Ordinary tablet and segment counters may count repeated task reads and are not global unique-source counts. This mode does not guarantee a speedup or constant-memory DISTINCT aggregation. The default remains `colocate`.

### resource_group

        * **Description**: The specified resource group of this session
        * **Default**: ""
        * **Data Type**: String
        * **Introduced in**: 3.2.0

### runtime_filter_on_exchange_node

* **Description**: Whether to place GRF on Exchange Node after GRF is pushed down across the Exchange operator to a lower-level operator. The default value is `false`, which means GRF will not be placed on Exchange Node after it is pushed down across the Exchange operator to a lower-level operator. This prevents repetitive use of GRF and reduces the computation time.

  However, GRF delivery is a "try-best" process. If the lower-level operator fails to receive the GRF but the GRF is not placed on Exchange Node, data cannot be filtered, which compromises filter performance. `true` means GRF will still be placed on Exchange Node even after it is pushed down across the Exchange operator to a lower-level operator.

* **Default**: false

### runtime_join_filter_push_down_limit

* **Description**: The maximum number of rows allowed for the Hash table based on which Bloom filter Local RF is generated. Local RF will not be generated if this value is exceeded. This variable prevents the generation of an excessively long Local RF.
* **Default**: 1024000
* **Data type**: Int

### runtime_profile_report_interval

* **Description**: The time interval at which runtime profiles are reported.
* **Default**: 10
* **Unit**: Second
* **Data type**: Int
* **Introduced in**: v3.1.0

### scan_olap_partition_num_limit

* **Description**: The number of partitions allowed to be scanned for a single table in the execution plan.
* **Default**: 0 (No limit)
* **Introduced in**: v3.3.9

### allow_lake_without_partition_filter

* **Description**: Whether to allow queries on lake tables (Hive, Iceberg, Delta Lake, Paimon, etc.) without a partition filter predicate. When set to `false`, queries that do not contain a valid partition predicate on these tables will be rejected to prevent accidental full-table scans.
* **Scope**: Session
* **Default**: `true`
* **Data type**: Boolean
* **Alias**: `allow_hive_without_partition_filter`

### scan_lake_partition_num_limit

* **Description**: The maximum number of partitions allowed to be scanned for a single lake table (Hive, Iceberg, Delta Lake, Paimon, etc.). When set to `0`, no limit is applied. When exceeded, the query will return an error. Note that for catalog types that enumerate splits incrementally (Iceberg, Delta Lake), the limit check is performed during scan-range dispatch and the query may fail mid-execution rather than being rejected upfront.
* **Scope**: Session
* **Default**: `0` (No limit)
* **Data type**: Int
* **Alias**: `scan_hive_partition_num_limit`

### skip_local_disk_cache

* **Description**: Session flag that instructs the FE, when building scan ranges, to mark each tablet's internal scan range with `skip_disk_cache`. When set to `true`, `OlapScanNode.addScanRangeLocations()` sets `internalRange.setSkip_disk_cache(true)` on the created `TInternalScanRange` objects so downstream BE scan nodes are told to bypass the local disk cache for that scan. It is applied per-session and is evaluated at plan/scan-range construction time. Use this together with `skip_page_cache` (to control page cache skipping) and data-cache related variables (`enable_scan_datacache` / `enable_populate_datacache`) as appropriate.
* **Scope**: Session
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.3.9, v3.4.0, v3.5.0

### skip_page_cache

* **Scope**: Session
* **Description**: Session-level boolean flag that instructs the planner/frontend to mark scan ranges so backends should bypass the page cache when reading data. When enabled, `OlapScanNode.addScanRangeLocations` sets `TInternalScanRange.skip_page_cache` for each scan range sent to the backend, causing storage reads to skip the OS/page caching layer. Typical use cases: large one-time scans where avoiding page-cache pollution is desired or when a user prefers direct I/O semantics. Do not confuse with `skip_local_disk_cache`, which controls the storage-layer data cache; `fill_data_cache` can also influence caching behavior.
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.3.9, v3.4.0, v3.5.0

### spill_encode_level

* **Scope**: Session
* **Description**: Controls the encoding/compression behaviour applied to operator spill files. The integer is a bit-flag level whose meanings mirror `transmission_encode_level`:
  * bit 1 (value `1`) — enable adaptive encoding;
  * bit 2 (value `2`) — encode integer-like columns with streamvbyte;
  * bit 4 (value `4`) — compress binary/string columns with LZ4.
  Example semantics from the related `transmission_encode_level` comment: `7` enables adaptive encoding for numbers and strings; `6` forces encoding of numbers and strings. Changing this value adjusts CPU vs. disk I/O trade-offs for spills (higher encoding levels increase CPU work but reduce spill size / I/O).
  Implemented as the session variable annotated `SPILL_ENCODE_LEVEL` in `SessionVariable.java` (getter `getSpillEncodeLevel()`), and documented adjacent to other spill tunables such as `spill_mem_table_size`.
* **Default**: `7`
* **Data Type**: int
* **Introduced in**: v3.2.0

### spill_mode (3.0 and later)

The execution mode of intermediate result spilling. Valid values:

* `auto`: Spilling is automatically triggered when the memory usage threshold is reached.
* `force`: StarRocks forcibly executes spilling for all relevant operators, regardless of memory usage.

This variable takes effect only when the variable `enable_spill` is set to `true`.

### spill_partitionwise_agg

* **Description**: Session-level flag that enables partition-wise aggregation behavior when spill is used for aggregation operators. When `spill_partitionwise_agg` is true (and `enable_spill` is enabled), the execution engine will partition spilled aggregation data and perform per-partition spill/merge processing. The flag is propagated to execution via `TSpillOptions.setSpill_partitionwise_agg`. Related session settings that affect its behavior are `spill_partitionwise_agg_partition_num` (number of partitions created) and `spill_partitionwise_agg_skew_elimination` (skew handling). This option reduces peak memory usage for large-group aggregations by splitting work across partitions during spill, but may increase I/O and merge overhead.
* **Scope**: Session
* **Default**: `false`
* **Data Type**: boolean
* **Introduced in**: v3.5.2

### spill_revocable_max_bytes

* **Scope**: Session
* **Description**: Experimental per-session threshold (in bytes) for operator revocable memory. If an operator's revocable memory exceeds this value, the operator will initiate spilling to disk "as soon as possible" to free revocable memory. Use this to tune aggressive spilling for memory‑intensive operators; the value is interpreted in bytes.
* **Default**: `0`
* **Data Type**: long
* **Introduced in**: v3.2.0

### spill_storage_volume

* **Description**: The storage volume with which you want to store the intermediate results of queries that triggered spilling. For more information, see [Spill to object storage](../administration/management/resource_management/spill_to_disk.md#preview-spill-intermediate-result-to-object-storage).
* **Default**: Empty string
* **Introduced in**: v3.3.0

### sql_dialect

* **Description**: The SQL dialect that is used. For example, you can run the `set sql_dialect = 'trino';` command to set the SQL dialect to Trino, so you can use Trino-specific SQL syntax and functions in your queries.

  > **NOTICE**
  >
  > After you configure StarRocks to use the Trino dialect, identifiers in queries are not case-sensitive by default. Therefore, you must specify names in lowercase for your databases and tables at database and table creation. If you specify database and table names in uppercase, queries against these databases and tables will fail.

* **Data type**: StarRocks
* **Introduced in**: v3.0

### sql_mode

Used to specify the SQL mode to accommodate certain SQL dialects. Valid values include:

* `PIPES_AS_CONCAT`: The pipe symbol `|` is used to concatenate strings, for example, `select 'hello ' || 'world'`.
* `ONLY_FULL_GROUP_BY` (Default): The SELECT LIST can only contain GROUP BY columns or aggregate functions.
* `ALLOW_THROW_EXCEPTION`: returns an error instead of NULL when type conversion fails.
* `FORBID_INVALID_DATE`: prohibits invalid dates.
* `MODE_DOUBLE_LITERAL`: interprets floating-point types as DOUBLE rather than DECIMAL.
* `SORT_NULLS_LAST`: places NULL values at the end after sorting.
* `ERROR_IF_OVERFLOW`: returns an error instead of NULL in the case of arithmetic overflow. Currently, only the DECIMAL data type supports this option.
* `GROUP_CONCAT_LEGACY`: uses the `group_concat` syntax of v2.5 and earlier. This option is supported from v3.0.9 and v3.1.6.
* `FORBID_INVALID_IMPLICIT_CAST`: enforces Trino-style strict type checking at plan time. Only widening coercions within the same type family are allowed implicitly (for example, `TINYINT`→`INT`→`BIGINT`→`DECIMAL`→`DOUBLE`, `DATE`→`DATETIME`). Casts within the `VARCHAR`/`CHAR` family are allowed regardless of declared length. Cross-family casts (such as `string`↔`numeric`, `string`↔`date`, `numeric`↔`date`, `boolean`↔other types) and narrowing numeric casts (such as `BIGINT`→`INT` or `DOUBLE`→`FLOAT`) are rejected with a semantic error. Use an explicit `CAST` to perform those conversions.
* `STRUCT_CAST_BY_NAME`: enables name-based field matching when casting between STRUCT types, rather than the default position-based matching. When this mode is enabled, fields in the source struct are matched to fields in the target struct by field name (case-insensitively), regardless of the order in which they are declared. Fields present in the source but absent in the target are ignored; fields present in the target but absent in the source are filled with NULL. This mode affects both the FE type resolution (common supertype computation for UNION ALL and castability checks) and the BE cast evaluation (runtime field reordering in CastStructExpr). This is particularly useful when performing UNION ALL on STRUCT columns whose fields are defined in different orders across branches.

You can set only one SQL mode, for example:

```SQL
set sql_mode = 'PIPES_AS_CONCAT';
```

Or, you can set multiple modes at a time, for example:

```SQL
set sql_mode = 'PIPES_AS_CONCAT,ERROR_IF_OVERFLOW,GROUP_CONCAT_LEGACY';
```

### sql_safe_updates

Used for MySQL client compatibility. No practical usage.

### sql_select_limit

* **Description**: Used to limit the maximum number of rows returned by a query, which can prevent issues such as insufficient memory or network congestion caused by the query returning too much data.
* **Default**: Unlimited
* **Data type**: Long

### storage_engine

The types of engines supported by StarRocks:

* olap (default): StarRocks system-owned engine.
* mysql: MySQL external tables.
* broker: Access external tables through a broker program.
* elasticsearch or es: Elasticsearch external tables.
* hive: Hive external tables.
* iceberg: Iceberg external tables, supported from v2.1.
* hudi: Hudi external tables, supported from v2.2.
* jdbc: external table for JDBC-compatible databases, supported from v2.3.

### streaming_preaggregation_mode

Used to specify the preaggregation mode for the first phase of GROUP BY. If the preaggregation effect in the first phase is not satisfactory, you can use the streaming mode, which performs simple data serialization before streaming data to the destination. Valid values:

* `auto`: The system first tries local preaggregation. If the effect is not satisfactory, it switches to the streaming mode. This is the default value.
* `force_preaggregation`: The system directly performs local preaggregation. To limit memory usage, once the hash table of a preaggregation instance exceeds 128 MB, it keeps growing only while the preaggregation reduces the data well enough for `auto` mode to grow it. Otherwise, the instance sends the partially aggregated results downstream and starts a new hash table. The second phase merges these partial results, so query results are not affected.
* `force_streaming`: The system directly performs streaming.

### struct_low_cardinality_optimize

* **Description**: Whether to apply low-cardinality (dictionary-based) optimization to the STRING and `ARRAY<STRING>` fields of STRUCT columns. Fields of nested STRUCTs are not supported. `array_agg_low_cardinality_optimize` also requires this variable to be `true`.
* **Default**: true
* **Data type**: Boolean
* **Introduced in**: v4.2.0

### system_time_zone

Used to display the time zone of the current system. Cannot be changed.

### lake_multi_node_tablet_write_mode

* **Description**: Only applies in shared-data mode. Controls whether a load may spread one tablet's write across several compute nodes instead of sending every row to the single node the tablet is assigned to. Three values:
  * `off` -- never spreads; the behavior that existed before this feature.
  * `auto` (default) -- spreads for a table on a **range-bucket** distribution whose partition still holds fewer tablets than the number of writers this load is worth (see `lake_multi_node_write_bytes_per_node`). Pre-split runs and is waited on before the statement is planned, so that tablet count is pre-split's result: if it split the partition wide enough, `auto` declines; if it was skipped, or its wait timed out and the load fell back to the layout it can see, `auto` engages. Applies to every key type -- rows sharing a key are routed by a hash of the key columns and therefore all reach one node, so the result does not depend on which node wrote which row and nothing has to be asked of the user first. Hash-bucket tables are excluded because they can simply be given more buckets to fill the cluster.
  * `force` -- spreads whenever the remaining preconditions allow, including hash-bucket distributions. Use it when you want the spread on a table `auto` declines to take.
* Regardless of the mode, the feature also requires a cloud-native table with `file_bundling` enabled, a transaction on combined txn logs, and a partition with fewer tablets than the number of nodes this load is actually spread over. That width is the smallest of three: the node count derived from the load's size (`lake_multi_node_write_bytes_per_node`), `lake_multi_node_write_max_nodes`, and the alive compute nodes. A partition that already holds that many tablets stays on the single-node path even under `force` -- five tablets on a six-node warehouse do not spread if the load's size is only worth three writers. Stream load and routine load are excluded outright: neither can be sized at planning time, and treating an unknown size as a large one there would give the smallest and most frequent batches the widest spread. Partial updates (row and column mode), condition updates, loads omitting an auto-increment column, and loads during a schema change are all supported.
* A partition that automatic partitioning creates during the load itself is spread too. It is not in the plan, so its tablets are handed to the load afterwards, over the create-partition RPC: they are spread over the same number of nodes the load resolved when it was planned, picked from the compute nodes alive at the moment the partition is created -- a long load can outlive the node list it was planned against. Such a partition normally starts with a single tablet, because the data boundaries that would have split it have not been seen yet, so it is exactly the shape this setting exists for.
* Sub-partitions that automatic bucketing (`bucket_size`) adds during the load are spread as well. Automatic bucketing applies only to `RANDOM` distribution, so this takes effect only under `force`.
* **Default**: auto
* **Type**: String
* **Scope**: Session
* **Introduced in**: v4.2

### lake_multi_node_write_max_nodes

* **Description**: Upper bound on how many compute nodes may write **one tablet** in parallel. Every node in a tablet's node list opens its own delta writer and produces its own segments, so on a very wide warehouse an otherwise ordinary load would be cut into that many small segments. Nodes beyond this bound still run their sink instance -- their rows simply travel over the network to a node inside the list, which is the behavior that existed before this feature, so the bound costs locality but never correctness. This is an upper bound, not the parallelism itself: the number actually used is the smallest of this, the node count derived from the load's estimated size (`lake_multi_node_write_bytes_per_node`), and the number of alive compute nodes. Set to `0` or less for no bound.
* **Default**: 6
* **Type**: Int
* **Scope**: Session
* **Introduced in**: v4.2

### lake_multi_node_write_bytes_per_node

* **Description**: Only applies in shared-data mode, and only when `lake_multi_node_tablet_write_mode` is enabled. How many bytes of a load one compute node is given before another node is added to a tablet's write set. The node count is the load's estimated size divided by this value (integer division, so a node joins only once there is a whole share for it), and the parallelism finally used is the smallest of that number, the session variable `lake_multi_node_write_max_nodes`, and the number of alive compute nodes. For example, a 10 GB load at the default 2 GB gives 5 nodes, which a 3-node warehouse then clamps to 3. Spreading a load is not free: every node in a tablet's node list writes its own segments and emits its own partial transaction log, and the open/close round trips reach every node in that list whether or not it ends up holding any rows -- so a small load spread wide pays an extra segment and an extra log per node for little gain. The size comes from the optimizer's estimate for an `INSERT`, and from the resolved file list for a Broker Load. Primary Key `UPDATE` and `DELETE` use the estimated output row count and widths of the columns actually written. A partial update counts the key and updated/generated columns; a delete counts the key, any required generated partition columns, and the operation column. These estimates do not use the source scan size. If the row count is reliable but column widths are unknown, type sizes are used. Missing or inaccurate row counts keep the size unknown; the existing node and alive-node bounds then apply. Stream load and routine load are the exception and do not spread at all -- there an unknown size means a micro-batch, not an unmeasured bulk load. Set to 0 to disable size-based sizing.
* **Default**: 2147483648 (2 GB)
* **Unit**: Bytes
* **Type**: Long
* **Scope**: Session
* **Introduced in**: v4.2

### time_zone

Used to set the time zone of the current session. The time zone can affect the results of certain time functions.

### transaction_isolation

* **Description**: Session-scoped compatibility variable that records the client-requested transaction isolation level using MySQL-style names. Declared in SessionVariable as `transactionIsolation` and annotated with `@VariableMgr.VarAttr(name = TRANSACTION_ISOLATION)`; its presence ensures compatibility with MySQL 5.8 clients. There is a related `tx_isolation` variable (kept for c3p0 client compatibility). The value is stored per-session to satisfy client/libraries, e.g., `REPEATABLE-READ`. Transaction isolation semantics in the engine are managed by StarRocks' transaction subsystem and may not be changed solely by modifying this session variable.
* **Scope**: Session
* **Default**: `REPEATABLE-READ`
* **Data Type**: String
* **Introduced in**: v3.2.0

### transaction_read_only

* **Description**: Used for MySQL 5.8 compatibility. The alias is `tx_read_only`. This variable specifies the transaction access mode. `ON` indicates read only and `OFF` indicates readable and writable.
* **Default**: OFF
* **Introduced in**: v2.5.18, v3.0.9, v3.1.7

### transmission_compression_type

* **Description**: Controls the compression algorithm used for transmitting query-related data (RPC/exchange payloads). Use `AUTO` to let the system pick a suitable algorithm based on environment (trade CPU for network bandwidth when beneficial). Other valid values are names recognized by `CompressionUtils.findTCompressionByName()` (for example, codec identifiers exposed by the runtime). For load-specific transmission you can use the separate `load_transmission_compression_type` session variable or supply transmission compression in stream-load parameters (HTTP header `HTTP_TRANSMISSION_COMPRESSION_TYPE` / thrift field `transmission_compression_type`).
* **Scope**: Session
* **Default**: `AUTO`
* **Data Type**: String
* **Introduced in**: v3.2.0

### tx_isolation

Used for MySQL client compatibility. No practical usage. The alias is `transaction_isolation`.

### tx_visible_wait_timeout

* **Description**: Session-scoped timeout (in seconds) that controls how long the server waits for a committed transaction to become visible (published) before proceeding. If the visible wait expires, the transaction is treated as COMMITTED but not yet VISIBLE. Materialized view refresh logic (`MVTaskRunProcessor`) temporarily sets this variable to `Long.MAX_VALUE / 1000` to wait effectively indefinitely for visibility and restores the original value after refresh. When `enable_sync_publish` is set to `true`, this variable is ignored because the publish wait is derived from the job deadline instead.
* **Scope**: Session
* **Default**: `10`
* **Data Type**: long
* **Introduced in**: v3.2.0

### use_compute_nodes

* **Description**: The maximum number of CN nodes that can be used. This variable takes effect only in shared-nothing clusters. It limits the CN nodes used when `prefer_compute_node` is `true` and the CN nodes used to scan external tables. Valid values:

  * A value less than or equal to `0` (for example, `-1`): indicates that all CN nodes are used.
  * A positive integer: indicates that at most this number of CN nodes are used.
* **Default**: -1
* **Data type**: Int
* **Introduced in**: v2.4

### use_page_cache

* **Description**: Session-scoped boolean that controls whether a query should use the backend page cache. If not explicitly set by FE, the query follows the BE's page-cache policy; if set in the session, FE enforces the session value. The session variable is propagated to the execution layer (e.g., `tResult.setUse_page_cache`) so BE execution honors the decision. Commonly disabled (`false`) for internal/background jobs (statistics collection, hyper queries, online optimize) to avoid polluting the shared page cache with non-user data — see usages in `StatisticsCollectJob`, `HyperQueryJob`, and `OnlineOptimizeJobV2`.
* **Scope**: Session
* **Default**: `true`
* **Data Type**: boolean
* **Introduced in**: v3.2.0

### version (global)

The MySQL server version returned to the client. The value is the same as FE parameter `mysql_server_version`.

### version_comment (global)

The StarRocks version. Cannot be changed.

### wait_timeout

* **Description**: The number of seconds the server waits for activity on an idle connection before closing it. It applies to all connections, interactive or not. `interactive_timeout` is not used. If a client does not interact with StarRocks for this length of time, StarRocks will actively close the connection.
* **Default**: 28800 (8 hours).
* **Unit**: Second
* **Data type**: Int

