---
displayed_sidebar: docs
keywords: ['session','variable']
products: [oss, enterprise, cloud, anywhere]
---

# 系统变量


StarRocks 提供多个系统变量（system variables），方便您根据业务情况进行调整。本文介绍 StarRocks 支持的变量。您可以在 MySQL 客户端通过命令 [SHOW VARIABLES](sql-statements/cluster-management/config_vars/SHOW_VARIABLES.md) 查看当前变量。也可以通过 [SET](sql-statements/cluster-management/config_vars/SET.md) 命令动态设置或者修改变量。您可以设置变量在系统全局 (global) 范围内生效、仅在当前会话 (session) 中生效、或者仅在单个查询语句中生效。

StarRocks 中的变量参考 MySQL 中的变量设置，但**部分变量仅用于兼容 MySQL 客户端协议，并不产生其在 MySQL 数据库中的实际意义**。

> **说明**
>
> 任何用户都有权限通过 SHOW VARIABLES 查看变量。任何用户都有权限设置变量在 Session 级别生效。只有拥有 System 级 OPERATE 权限的用户才可以设置变量为全局生效。设置全局生效后，后续所有新的会话都会使用新配置，当前会话仍然使用老的配置。

## 查看变量

可以通过 `SHOW VARIABLES [LIKE 'xxx'];` 查看所有或指定的变量。例如：

```SQL

-- 查看系统中所有变量。
SHOW VARIABLES;

-- 查看符合匹配规则的变量。
SHOW VARIABLES LIKE '%time_zone%';
```

## 变量层级和类型

StarRocks 支持三种类型（层级）的变量：全局变量、Session 变量和 `SET_VAR` Hint。它们的层级关系如下：

* 全局变量在全局级别生效，可以被 Session 变量和 `SET_VAR` Hint 覆盖。
* Session 变量仅在当前会话中生效，可以被 `SET_VAR` Hint 覆盖。
* `SET_VAR` Hint 仅在当前查询语句中生效。

## 设置变量

### 设置变量全局生效或在会话中生效

变量一般可以设置为**全局**生效或**仅当前会话**生效。设置为全局生效后，**后续所有新的会话**连接中会使用新设置的值，当前会话还会继续使用之前设置的值；设置为仅当前会话生效时，变量仅对当前会话产生作用。

通过 `SET <var_name> = xxx;` 语句设置的变量仅在当前会话生效。如：

```SQL
SET query_mem_limit = 137438953472;

SET forward_to_master = true;

SET time_zone = "Asia/Shanghai";
```

通过 `SET GLOBAL <var_name> = xxx;` 语句设置的变量全局生效。如：

 ```SQL
SET GLOBAL query_mem_limit = 137438953472;
 ```

以下变量仅支持全局生效，不支持设置为会话级别生效。您必须使用 `SET GLOBAL <var_name> = xxx;`，不能使用 `SET <var_name> = xxx;`，否则返回错误。

* activate_all_roles_on_login
* character_set_database
* default_rowset_type
* enable_reduce_cast_varchar_expr_sync_type
* enable_reduce_cast_varchar_length_inheritance
* enable_query_queue_select
* enable_query_queue_statistic
* enable_query_queue_load
* init_connect
* lower_case_table_names
* license
* language
* query_cache_size
* query_queue_fresh_resource_usage_interval_ms
* query_queue_concurrency_limit
* query_queue_mem_used_pct_limit
* query_queue_cpu_used_permille_limit
* query_queue_pending_timeout_second
* query_queue_max_queued_queries
* system_time_zone
* version_comment
* version

Session 级变量既可以设置全局生效也可以设置 session 级生效。

此外，变量设置也支持常量表达式，如：

```SQL
SET query_mem_limit = 10 * 1024 * 1024 * 1024;
```

```SQL
SET forward_to_master = concat('tr', 'u', 'e');
```

### 设置变量在单个查询语句中生效

在一些场景中，可能需要对某些查询专门设置变量。可以使用 SET_VAR 提示 (Hint) 在查询中设置仅在单个语句内生效的会话变量。

当前，StarRocks 支持在以下语句中使用 `SET_VAR` Hint：

- SELECT
- INSERT（自 v3.1.12 和 v3.2.0 起支持）
- UPDATE（自 v3.1.12 和 v3.2.0 起支持）
- DELETE（自 v3.1.12 和 v3.2.0 起支持）

`SET_VAR` 只能跟在以上关键字之后，必须以 `/*+` 开头，以 `*/` 结束。

举例：

```sql
SELECT /*+ SET_VAR(query_mem_limit = 8589934592) */ name FROM people ORDER BY name;

SELECT /*+ SET_VAR(query_timeout = 1) */ sleep(3);

UPDATE /*+ SET_VAR(insert_timeout=100) */ tbl SET c1 = 2 WHERE c1 = 1;

DELETE /*+ SET_VAR(query_mem_limit = 8589934592) */
FROM my_table PARTITION p1
WHERE k1 = 3;

INSERT /*+ SET_VAR(insert_timeout = 10000000) */
INTO insert_wiki_edit
    SELECT * FROM FILES(
        "path" = "s3://inserttest/parquet/insert_wiki_edit_append.parquet",
        "format" = "parquet",
        "aws.s3.access_key" = "XXXXXXXXXX",
        "aws.s3.secret_key" = "YYYYYYYYYY",
        "aws.s3.region" = "us-west-2"
);
```

StarRocks 同时支持在单个语句中设置多个变量，参考如下示例：

```sql
SELECT /*+ SET_VAR
  (
  exec_mem_limit = 515396075520,
  query_timeout=10000000,
  batch_size=4096,
  parallel_fragment_exec_instance_num=32
  )
  */ * FROM TABLE;
```

### 设置变量为用户属性

您可以通过 [ALTER USER](../sql-reference/sql-statements/account-management/ALTER_USER.md) 将 Session 变量设置为用户属性该功能自 v3.3.3 起支持。

示例：

```SQL
-- 设置用户 jack 的 Session 变量 `query_timeout` 为 `600`。
ALTER USER 'jack' SET PROPERTIES ('session.query_timeout' = '600');
```

## 支持的变量

本节以字母顺序对变量进行解释。带 `global` 标记的变量为全局变量，仅支持全局生效。其余变量既可以设置全局生效，也可设置会话级别生效。

### activate_all_roles_on_login (global)

* 描述：用于控制是否在用户登录时默认激活所有角色（包括默认角色和授予的角色）。
  * 开启后，在用户登录时默认激活所有角色，优先级高于通过 [SET DEFAULT ROLE](sql-statements/account-management/SET_DEFAULT_ROLE.md) 设置的角色。
  * 如果不开启，则会默认激活 SET DEFAULT ROLE 中设置的角色。
* 默认值：false，表示不开启。
* 引入版本：v3.0

如果要在当前会话中激活一个角色，可以使用 [SET ROLE](sql-statements/account-management/SET_ROLE.md)。

### auto_increment_increment

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：1
* 类型：Int

### autocommit

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：true

### chunk_size

用于指定在查询执行过程中，各个节点传输的单个数据包的行数。默认一个数据包的行数为 4096 行，即源端节点每产生 4096 行数据后，打包发给目的节点。较大的行数，会在扫描大数据量场景下提升查询的吞吐率，但可能会在小查询场景下增加查询延迟。同时，也会增加查询的内存开销。建议设置范围 1024 至 4096。

### big_query_profile_threshold

* 描述：用于设定大查询的阈值。当会话变量 `enable_profile` 设置为 `false` 且查询时间超过 `big_query_profile_threshold` 设定的阈值时，则会生成 Profile。

  NOTE：在 v3.1.5 至 v3.1.7 以及 v3.2.0 至 v3.2.2 中，引入了 `big_query_profile_second_threshold` 参数，用于设定大查询的阈值。而在 v3.1.8、v3.2.3 及后续版本中，此参数被 `big_query_profile_threshold` 替代，以便提供更加灵活的配置选项。
* 默认值：0
* 单位：秒
* 类型：String
* 引入版本：v3.1

### catalog（3.2.4 及以后）

* 描述：用于指定当前会话所在的 Catalog。
* 默认值：default_catalog
* 类型：String
* 引入版本：v3.2.4

### cbo_decimal_cast_string_strict

* 描述：用于优化器控制 DECIMAL 类型转为 STRING 类型的行为。取值为 `true` 时，使用 v2.5.x及之后版本的处理逻辑，执行严格转换（按 Scale 截断补 `0`）；取值为 `false`时，保留 v2.5.x 之前版本的处理逻辑（按有效数字处理）。默认值是 `true`。
* 默认值：true
* 引入版本：v2.5.14

### cbo_enable_low_cardinality_optimize

* 描述：是否开启低基数全局字典优化。开启后，查询 STRING 列时查询速度会有 3 倍左右提升。
* 默认值：true

### cbo_eq_base_type

* 描述：用来指定 DECIMAL 类型和 STRING 类型的数据比较时的强制类型，默认按照 `DECIMAL` 类型进行比较，可选 `VARCHAR`（按数值进行比较）。**该变量仅在进行 `=` 和 `!=` 比较时生效。**
* 类型：String
* 引入版本：v2.5.14

### cbo_json_v2_dict_opt

* 描述：是否为 JSON v2 路径改写生成的 Flat JSON 字符串子列启用低基数字典优化。开启后，优化器可以为这些子列构建并使用全局字典，从而加速字符串表达式、GROUP BY、JOIN 等操作。
* 默认值：true
* 类型：Boolean

### cbo_json_v2_rewrite

* 描述：是否在优化器中启用 JSON v2 路径改写。开启后，会将 JSON 函数（如 `get_json_*`）改写为直接访问 Flat JSON 子列，从而启用谓词下推、列裁剪以及字典优化。
* 默认值：true
* 类型：Boolean

### cbo_materialized_view_rewrite_related_mvs_limit

* 描述：用于指定查询在 Plan 阶段最多拥有的候选物化视图个数。
* 默认值：64
* 类型：Int
* 引入版本：v3.1.9, v3.2.5

### cbo_prune_subfield

* 描述：是否开启 JSON 子列裁剪。需要配合 BE 动态参数 `enable_json_flat` 一起使用，单独使用可能会导致 JSON 性能变慢。
* 默认值：false
* 引入版本：v3.3.0

### enable_sync_materialized_view_rewrite

* 描述：是否启用基于同步物化视图的查询改写。
* 默认值：true
* 引入版本：v3.1.11，v3.2.5

### enable_datacache_async_populate_mode

* 描述：是否使用异步方式进行 Data Cache 填充。系统默认使用同步方式进行填充，即在查询数据时同步填充进行缓存填充。
* 默认值：false
* 引入版本：v3.2.7

### query_including_mv_names

* 描述：指定需要在查询执行过程中包含的异步物化视图的名称。您可以使用此变量来限制候选物化视图的数量，并提高优化器中的查询改写性能。此项优先于 `query_excluding_mv_names` 生效。
* 默认值：空字符串
* 类型：String
* 引入版本：v3.1.11，v3.2.5

### query_excluding_mv_names

* 描述：指定需要在查询执行过程中排除的异步物化视图的名称。您可以使用此变量来限制候选物化视图的数量，并提高优化器中的查询改写性能。`query_including_mv_names` 优先于此项生效。
* 默认值：空字符串
* 类型：String
* 引入版本：v3.1.11，v3.2.5

### optimizer_materialized_view_timelimit

* 描述：指定一个物化视图改写规则可消耗的最大时间。当达到阈值时，将不再使用该规则进行查询改写。
* 默认值：1000
* 单位：毫秒
* 类型：Long

### enable_materialized_view_agg_pushdown_rewrite

* 描述：是否为物化视图查询改写启用聚合函数下推。如果设置为 `true`，聚合函数将在查询执行期间下推至 Scan Operator，并在执行 Join Operator 之前被物化视图改写。此举可以缓解 Join 操作导致的数据膨胀，从而提高查询性能。有关此功能的具体场景和限制的详细信息，请参见 [聚合函数下推](../using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views.md#聚合下推)。
* 默认值：false
* 引入版本：v3.3.0

### enable_materialized_view_text_match_rewrite

* 描述：是否启用基于文本的物化视图改写。当此项设置为 `true` 时，优化器将查询与现有的物化视图进行比较。如果物化视图定义的抽象语法树与查询或其子查询的抽象语法树匹配，则会对查询进行改写。
* 默认值：true
* 引入版本：v3.2.5，v3.3.0

### materialized_view_subuqery_text_match_max_count

* 描述：指定系统比对查询的子查询是否与物化视图定义匹配的最大次数。
* 默认值：4
* 引入版本：v3.2.5，v3.3.0

### enable_exchange_sink_buffer_flush

* 描述：是否限制 Exchange Sink 在 Shuffle 时用于缓存待发送数据的内存。Exchange Sink 会为每个目标 Pipeline Driver 保留一个未填满的 Chunk，通常在 Chunk 填满后才发送；当该变量为 `true` 且一个 Driver 的这些 Chunk 占用的内存超过 BE 配置项 `exchange_sink_buffer_flush_threshold_bytes` 时，会立即发送。默认关闭，设置为 `true` 可在当前会话中开启。
* 默认值：false
* 引入版本：-


### enable_force_rule_based_mv_rewrite

* 描述：在优化器的 RBO（rule-based optimization）阶段是否针对多表查询启用查询改写。启用此功能将提高查询改写的鲁棒性。但如果查询未命中物化视图，则会增加优化耗时。
* 默认值：true
* 引入版本：v3.3

### enable_view_based_mv_rewrite

* 描述：是否为基于逻辑视图创建的物化视图启用查询改写。如果此项设置为 `true`，则逻辑视图被用作统一节点进行查询改写，从而获得更好的性能。如果此项设置为 `false`，则系统将针对逻辑视图的查询展开变为针对物理表或物化视图的查询，然后进行改写。
* 默认值：false
* 引入版本：v3.1.9，v3.2.5，v3.3.0

### enable_materialized_view_union_rewrite

* 描述：是否启用物化视图 UNION 改写。如果此项设置为 true，则系统在物化视图的谓词不能满足查询的谓词时，会尝试使用 UNION ALL 来补偿谓词。
* 默认值：true
* 引入版本：v2.5.20，v3.1.9，v3.2.7，v3.3.0

### enable_materialized_view_plan_cache

* 描述：是否开启物化视图查询计划缓存，用于提高物化视图查询改写性能。默认值是 `true`，即开启物化视图查询计划缓存。
* 默认值：true
* 引入版本：v2.5.13，v3.0.7，v3.1.4，v3.2.0，v3.3.0

### enable_cbo_based_mv_rewrite

* 描述：是否在 CBO 阶段启用物化视图改写，这可以最大化查询改写成功的可能性（例如，当物化视图和查询之间的连接顺序不同时），但这会增加优化器阶段的执行时间。
* 默认值：true
* 引入版本：v3.5.5，v4.0.1

### enable_parquet_reader_bloom_filter

* 描述：是否启用 Parquet 文件的 Bloom Filter 以提高性能。`true` 表示启用 Bloom Filter，`false` 表示禁用。还可以使用 BE 参数 `parquet_reader_bloom_filter_enable` 在 Session 级别上控制这一行为。Parquet 中的 Bloom Filter 是在**每个行组的列级维护的**。如果 Parquet 文件包含某些列的 Bloom Filter，查询就可以使用这些列上的谓词来有效地跳过行组。
* 默认值：true
* 引入版本：v3.5

### enable_plan_advisor

* 描述：是否为慢查询或手动标记查询开启 Query Feedback 功能。
* 默认值：true
* 引入版本：v3.4.0

### enable_plan_analyzer

* 描述：是否为所有查询开启 Query Feedback 功能。该变量仅在 `enable_plan_advisor` 为 `true` 是生效。
* 默认值：false
* 引入版本：v3.4.0

### enable_parquet_reader_bloom_filter

* 默认值：true
* 类型：Boolean
* 单位：-
* 描述：是否在读取 Parquet 文件时启用 Bloom Filter 优化。
  * `true`（默认）：读取 Parquet 文件时启用 Bloom Filter 优化。
  * `false`：读取 Parquet 文件时禁用 Bloom Filter 优化。
* 引入版本：v3.5.0

### enable_parquet_reader_page_index

* 默认值：true
* 类型：Boolean
* 单位：-
* 描述：是否在读取 Parquet 文件时启用 Page Index 优化。
  * `true`（默认）：读取 Parquet 文件时启用 Page Index 优化。
  * `false`：读取 Parquet 文件时禁用 Page Index 优化。
* 引入版本：v3.5.0

### follower_query_forward_mode

* 描述：用于指定将查询语句路由到 Leader FE 或 Follower FE 节点。

  有效值:
  * `default`: 将查询语句路由到 Leader FE 或 Follower FE 节点，取决于 Follower FE 节点的回放进度。如果 Follower FE 节点未完成回放，查询将会被路由至 Leader FE 节点。反之，查询会被优先路由至 Follower FE 节点。
  * `leader`: 将查询语句路由到 Leader FE 节点。
  * `follower`: 将查询语句路由到 Follower FE 节点。
* 默认值：default
* 类型：String
* 引入版本：v2.5.20，v3.1.9，v3.2.7，v3.3.0

### character_set_database（global）

* 描述：StarRocks 数据库支持的字符集，当前仅支持 UTF8 编码（`utf8`）。
* 默认值：utf8
* 类型：String

### connector_io_tasks_per_scan_operator

* 描述：外表查询时每个 Scan 算子能同时下发的 I/O 任务的最大数量。目前外表查询时会使用自适应算法来调整并发 I/O 任务的数量，通过 `enable_connector_adaptive_io_tasks` 开关来控制，默认打开。
* 默认值：16
* 类型：Int
* 引入版本：v2.5

### connector_sink_compression_codec

* 描述：用于指定写入 Hive 表或 Iceberg 表时以及使用 Files() 导出数据时的压缩算法。有效值：`uncompressed`、`snappy`、`lz4`、`zstd`、`gzip`。该参数只在以下情况生效：
  * Hive 表中未指定 `compression_codec` 属性。
  * Iceberg 表中未包含`write.parquet.compression-codec` 属性。
  * `INSERT INTO FILES` 时未设置 `compression` 属性。 
* 默认值：uncompressed
* 类型：String
* 引入版本：v3.2.3

### connector_sink_target_max_file_size

* 描述: 指定将数据写入 Hive 表或 Iceberg 表或使用 Files() 导出数据时目标文件的最大大小。该限制并不一定精确，只作为尽可能的保证。
* 单位：Bytes
* 默认值: 1073741824
* 类型: Long
* 引入版本: v3.3.0

### count_distinct_column_buckets

* 描述：group-by-count-distinct 查询中为 count distinct 列设置的分桶数。该变量只有在 `enable_distinct_column_bucketization` 设置为 `true` 时才会生效。
* 默认值：1024
* 引入版本：v2.5

### count_distinct_implementation

* 描述：控制 `COUNT(DISTINCT expr)` 仅包含一个参数时所使用的函数实现。有效值（不区分大小写）：
  * `default`：保留 `COUNT(DISTINCT expr)` 的默认实现。优化器会根据查询形式、统计信息和成本选择合适的聚合执行计划。
  * `multi_count_distinct`：将 `COUNT(DISTINCT expr)` 的实现方式更改为 `multi_distinct_count`，以进行精确计数。对于低基数和中等基数列的计数，该实现可以减少一次 Shuffle 和去重阶段，从而提升查询速度。但是，该实现会将 distinct 值保存在 HashSet 中，因此对于高基数列进行去重时，可能导致过高的内存消耗，甚至引发 OOM。在通过具有代表性的负载进行验证之前，请勿全局设置此值。
  * `ndv`：将 `COUNT(DISTINCT expr)` 的实现方式更改为 `ndv(expr)`。该函数使用 HyperLogLog，以较低的内存开销返回近似结果。
* 默认值：`default`
* 引入版本：v3.3.6、v3.4.0

:::note[`multi_distinct_count` 的使用说明]
`multi_distinct_count()` 返回精确结果。

对于大多数查询，建议使用 `COUNT(DISTINCT expr)`。将 `count_distinct_implementation` 设置为 `default`，以允许优化器选择合适的聚合执行计划。

对低基数和中等基数的列进行去重时，可以测试并使用 `multi_distinct_count()`。该函数使用两阶段聚合，可以减少一次 Shuffle 和去重阶段，从而提升性能。但是，在对高基数列进行去重时，其 HashSet 状态以及最终合并过程可能导致过高的内存消耗，甚至引发 OOM。

如果希望针对单个 `COUNT(DISTINCT expr)` 测试此实现，而不是更改整个 Session 的设置，可以在查询 Hint 中设置 `count_distinct_implementation`：

```SQL
SELECT /*+ SET_VAR(count_distinct_implementation = multi_count_distinct) */
       COUNT(DISTINCT category)
FROM test;
```

通过 Hint 设置此值时，仅对包含单个参数的 `COUNT(DISTINCT)` 生效。对于 `COUNT(DISTINCT expr1, expr2)` 等多列去重表达式，该设置不会产生影响。
:::

### custom_query_id (session)

* **描述**: 用于将某些外部标识绑定到当前查询。在执行查询前可以使用 `SET SESSION custom_query_id = 'my-query-id';` 进行设置。查询结束后该值会被重置。该值可以传递给 `KILL QUERY 'my-query-id'`。在审计日志中可以作为 `customQueryId` 字段找到该值。
* **默认值**: ""
* **类型**: String
* **引入版本**: v3.4.0

### datacache_sharing_work_period

- 描述：Cache Sharing 功能的生效时长。每次群集扩展操作后，如果启用了缓存共享功能，只有在这段时间内的请求才会尝试访问其他节点的缓存数据。
- 默认值：600
- 单位：秒
- 引入版本：v3.5.1

### default_authentication_plugin

* **范围**: Session
* **描述**: 会话范围的变量，指定本会话的默认 MySQL 认证插件名称。它以 SessionVariable.defaultAuthenticationPlugin 的形式存储，并由 StarRocks 的 MySQL 协议兼容层在服务器需要通告或使用默认认证插件时使用（例如在握手期间或未指定插件时）。接受服务器支持的标准 MySQL 认证插件标识（例如 `mysql_native_password`、`caching_sha2_password`）。此变量仅影响会话行为；持久化的用户账号认证配置由其他机制单独管理。参见相关会话变量 `authentication_policy`。
* **默认值**: `mysql_native_password`
* **类型**: String
* **引入版本**: -

### default_rowset_type (global)

全局变量，仅支持全局生效。用于设置计算节点存储引擎默认的存储格式。当前支持的存储格式包括：alpha/beta。

### default_table_compression

* 描述：存储表格数据时使用的默认压缩算法，支持 LZ4、Zstandard（或 zstd）、zlib 和 Snappy。如果您建表时在 PROPERTIES 设置了 `compression`，则 `compression` 指定的压缩算法生效。
* 默认值：lz4_frame
* 类型：String
* 引入版本：v3.0

### disable_colocate_join

* 描述：控制是否启用 Colocate Join 功能。默认值为 false，表示启用该功能。true 表示禁用该功能。当该功能被禁用后，查询规划将不会尝试执行 Colocate Join。
* 默认值：false

### disable_streaming_preaggregations (已弃用)

控制是否开启流式预聚合。默认为 `false`，即开启。3.1 版本已弃用。

### div_precision_increment

* 描述：用于兼容 MySQL 客户端，无实际作用。
* 默认值：4
* 类型：Int

### dynamic_overwrite

* 描述：是否为 INSERT OVERWRITE 语句覆盖写分区表时启用 [Dynamic Overwrite](./sql-statements/loading_unloading/INSERT.md#dynamic-overwrite) 语义。有效值：
  * `true`：启用 Dynamic Overwrite。
  * `false`：禁用 Dynamic Overwrite 并使用默认语义。
* 默认值：false
* 引入版本：v3.4.0

### enable_adaptive_sink_dop

* 描述：是否开启导入自适应并行度。开启后 INSERT INTO 和 Broker Load 自动设置导入并行度，保持和 `pipeline_dop` 一致。新部署的 2.5 版本默认值为 `true`，从 2.4 版本升级上来为 `false`。
* 默认值：false
* 引入版本：v2.5

### enable_bucket_aware_execution_on_lake

* 描述：是否针对数据湖（如 Iceberg 表）查询启用 Bucket-aware 执行。启用后，系统通过利用分桶信息来优化查询执行，减少数据 Shuffle 并提高性能。此优化对分桶表的 Join 和 Aggregation 特别有效。
* 默认值：true
* 数据类型：Boolean
* 引入版本：v4.0

### enable_cbo_based_mv_rewrite

* 描述：是否在 CBO 阶段启用物化视图改写，这可以最大化查询改写成功的可能性（例如，当物化视图和查询之间的连接顺序不同时），但这会增加优化器阶段的执行时间。
* 默认值：true
* 引入版本：v3.5.5，v4.0.1

### enable_cbo_table_prune

* **描述**: 启用后，优化器将在 memo 优化期间添加基于代价的表裁剪规则（CboTablePruneRule），对保持基数的连接进行基于代价的表裁剪。该规则仅在优化器中有条件地添加（参见 QueryOptimizer.memoOptimize 和 SPMOptimizer.memoOptimize），并且只在连接树中的连接节点数量较小时添加（少于 10 个连接节点）。此选项补充基于规则的裁剪开关 `enable_rbo_table_prune`，允许基于代价的优化器尝试从连接处理中移除不必要的表或输入，以减少计划和执行复杂度。默认关闭，因为裁剪可能改变计划形状；仅在代表性工作负载上验证后再启用。
* **范围**: Session
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_cache_udaf

* **描述**: 设置为 `true` 时，启用 Java UDAF 类级初始化的内存缓存（包括类加载、方法内省和批量更新 stub 类生成）。缓存在首次使用时填充，并在同一 BE 进程内的所有 aggregator/analytor 实例之间复用，从而消除原本与 pipeline DOP 成线性比例的重复每实例初始化开销。缓存仅适用于创建时指定 `"isolation" = "shared"` 的 UDAF 和窗口函数；使用 `"isolation" = "private"` 创建的函数无论此设置如何，始终走非缓存路径。默认为 `false`；在确认 shared 隔离模式的 UDAF 可安全跨并发查询共享类级状态后再启用。运行时 Profile 中提供 `UdafCacheHitCount`、`UdafCachePopulateCount` 和 `UdafLoadTime` 计数器用于观测缓存行为。
* **范围**: Session
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.4.0

### enable_color_explain_output

* **范围**: Session
* **描述**: 控制在文本形式的 EXPLAIN / PROFILE 输出中是否包含 ANSI 颜色转义序列。启用时（`true`），StmtExecutor 会将会话设置传递到 EXPLAIN/PROFILE 流水线，以便 EXPLAIN、EXPLAIN ANALYZE 和 ANALYZE PROFILE 输出在支持 ANSI 的终端中包含颜色高亮以提高可读性。禁用时（`false`），输出将不包含 ANSI 序列，适用于日志记录、不支持 ANSI 的客户端或将输出重定向到文件的场景。该项不改变执行语义，仅影响 EXPLAIN/PROFILE 文本的展示。
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: v3.5.0

### enable_connector_adaptive_io_tasks

* 描述：外表查询时是否使用自适应策略来调整 I/O 任务的并发数。默认打开。如果未开启自适应策略，可以通过 `connector_io_tasks_per_scan_operator` 变量来手动设置外表查询时的 I/O 任务并发数。
* 默认值：true
* 引入版本：v2.5

### enable_distinct_column_bucketization

* 描述：是否在 group-by-count-distinct 查询中开启对 count distinct 列的分桶优化。在类似 `select a, count(distinct b) from t group by a;` 的查询中，如果 group by 列 a 为低基数列，count distinct 列 b 为高基数列且发生严重数据倾斜时，会引发查询性能瓶颈。可以通过对 count distinct 列进行分桶来平衡数据，规避数据倾斜。

  该变量需要与 `count_distinct_column_buckets` 配合使用。

  您也可以通过添加 `skew` hint 来开启 count distinct 列的分桶优化，例如 `select a,count(distinct [skew] b) from t group by a;`。
* 默认值：false，表示不开启。
* 引入版本：v2.5

### enable_group_by_compressed_key

* 描述：是否利用准确的统计信息来压缩 GROUP BY Key 列。有效值：`true` 和 `false`。
* 默认值：true
* 引入版本：v4.0

### enable_gin_filter

* 描述：查询时是否使用[全文倒排索引](../table_design/indexes/inverted_index.md)。
* 默认值：true
* 引入版本：v3.3.0

### enable_group_execution

* 描述：Colocate Group Execution 是一种利用物理数据分区的执行模式，其中固定数量的线程依次处理各自的数据范围，以增强局部性和吞吐量。该模式可降低内存使用量。
* 默认值：true
* 引入版本：v3.3

### enable_group_level_query_queue (global)

* 描述：是否开启资源组粒度的[查询队列](../administration/management/resource_management/query_queues.md)。
* 默认值：false，表示不开启。
* 引入版本：v3.1.4

### enable_insert_partial_update

* **描述**：是否为主键表的 INSERT 语句启用部分更新（Partial Update）。当设置为 `true`（默认）时，如果 INSERT 语句只指定了部分列（少于表中所有非生成列），系统会执行部分更新，即仅更新指定列，并保留其他列的现有值。当设置为 `false` 时，系统会对未指定的列使用默认值，而不是保留已有值。此功能特别适用于对主键表的特定列进行更新，而不影响其他列的值。
* **默认值**：true
* **引入版本**：v3.3.20、v3.4.9、v3.5.8、v4.0.2

### enable_iceberg_metadata_cache

* 描述：是否缓存 Iceberg 表指针和分区名相关的数据。在 3.2.1 到 3.2.3 版本，该参数默认值统一为 `true`。自 3.2.4 版本起，如果 Iceberg 集群的元数据服务为 AWS Glue，该参数默认值仍为 `true`，如果 Iceberg 集群的元数据服务为 Hive Metastore（简称 HMS）或其他，则该参数默认值变更为 `false`。
* 引入版本：v3.2.1

### max_unknown_string_meta_length (global)

* 描述：当字符串列的最大长度未知时用于元数据的回退长度。如果客户端依赖该元数据且报告的长度小于真实值，部分 BI 工具可能返回空值或截断。小于等于 0 时回退为 `64`；有效范围为 `1` ~ `1048576`。
* 默认值：64
* 数据类型：Int
* 引入版本：v3.5.13

### enable_reduce_cast_varchar_length_inheritance (global)

* 描述：当 `ReduceCastRule` 消除同类型的 `VARCHAR -> VARCHAR` cast 时，是否保留目标 `VARCHAR(N)` 的长度信息。开启后，可使 `CAST(col AS VARCHAR(N))` 这类语句在 prepare 和 execute 阶段返回一致的结果集元数据。
* 默认值：false
* 数据类型：Boolean
* 引入版本：v4.0.9

### enable_reduce_cast_varchar_expr_sync_type (global)

* 描述：当 `ReduceCastRule` 消除同类型的 `VARCHAR -> VARCHAR` cast 后，是否将复用的 planner `Expr` 的 `type` 和 `originType` 同步为改写后的 `VARCHAR(N)` 类型。
* 默认值：true
* 数据类型：Boolean
* 引入版本：v4.0.9

### enable_metadata_profile

* 描述：是否为 Iceberg Catalog 的元数据收集查询开启 Profile。
* 默认值：true
* 引入版本：v3.3.3

### plan_mode

* 描述：Iceberg Catalog 元数据获取方案模式。详细信息，参考 [Iceberg Catalog 元数据获取方案](../data_source/catalog/iceberg/iceberg.md#附录元数据周期性后台刷新方案)。有效值：
  * `auto`：系统自动选择方案。
  * `local`：使用本地缓存方案。
  * `distributed`：使用分布式方案。
* 默认值：auto
* 引入版本：v3.3.3

#### enable_iceberg_column_statistics

* 描述：是否获取列统计信息，例如 `min`、`max`、`null count`、`row size` 和 `ndv`（如果存在 puffin 文件）。当此项设置为 `false` 时，仅收集行数信息。
* 默认值：false
* 引入版本：v3.4

### enable_parallel_merge

* 描述：是否启用排序的 Parallel Merge。启用后，排序的合并阶段将使用多个线程进行合并操作。
* 默认值：true
* 引入版本：v3.3

### metadata_collect_query_timeout

* 描述：Iceberg Catalog 元数据收集阶段的超时时间。
* 单位： 秒
* 默认值：60
* 引入版本：v3.3.3

### enable_insert_strict

* 描述：是否在使用 INSERT from FILES() 导入数据时启用严格模式。有效值：`true` 和 `false`（默认值）。启用严格模式时，系统仅导入合格的数据行，过滤掉不合格的行，并返回不合格行的详细信息。更多信息请参见 [严格模式](../loading/strict_mode.md)。在早于 v3.4.0 的版本中，当 `enable_insert_strict` 设置为 `true` 时，INSERT 作业会在出现不合格行时失败。
* 默认值：true

### enable_per_bucket_optimize

* 描述：是否开启分桶计算。开启后对于一阶段聚合可以按照分桶顺序计算，降低内存使用。
* 默认值：true
* 引入版本：v3.0

### insert_max_filter_ratio

* 描述：INSERT 导入作业的最大容忍率，即导入作业能够容忍的因数据质量不合格而过滤掉的数据行所占的最大比例。当不合格行数比例超过该限制时，导入作业失败。默认值：`0`。范围：[0, 1]。
* 默认值：0
* 引入版本：v3.4.0

### insert_timeout

* 描述：INSERT 作业的超时时间。单位：秒。从 v3.4.0 版本开始，`insert_timeout` 作用于所有涉及 INSERT 的操作（例如，UPDATE、DELETE、CTAS、物化视图刷新、统计信息收集和 PIPE），替代原本的 `query_timeout`。
* 默认值：14400
* 引入版本：v3.4.0

### enable_materialized_view_for_insert

* 描述：是否允许 StarRocks 改写 INSERT INTO SELECT 语句中的查询。
* 默认值：false，即默认关闭该场景下的物化视图查询改写。
* 引入版本：v2.5.18, v3.0.9, v3.1.7, v3.2.2

### enable_rule_based_materialized_view_rewrite

* 描述：是否开启基于规则的物化视图查询改写功能，主要用于处理单表查询改写。
* 默认值：true
* 引入版本：v2.5

### enable_short_circuit

* 描述：是否启用短路径查询。默认值：`false`。如果将其设置为 `true`，当[查询满足条件](../table_design/hybrid_table.md#查询数据)（用于评估是否为点查）：WHERE 子句的条件列必须包含所有主键列，并且运算符为 `=` 或者 `IN`，则该查询才会走短路径。
* 默认值：false
* 引入版本：v3.2.3

### enable_spm_rewrite

* 描述：是否启用 SQL Plan Manager (SPM) 查询改写功能。启用此功能后，StarRocks 将自动将相应的查询改写为绑定的查询计划，以提升查询性能和稳定性。
* 默认值：false

### enable_spill

* 描述：是否启用中间结果落盘。默认值：`false`。如果将其设置为 `true`，StarRocks 会将中间结果落盘，以减少在查询中处理聚合、排序或连接算子时的内存使用量。
* 默认值：false
* 引入版本：v3.0

启用聚合落盘时，MAP 或包含 MAP 的 ARRAY/STRUCT 等不可排序的分组键会自动使用基于哈希分区的 partitionwise 落盘，即使 `spill_partitionwise_agg` 为 `false`。可排序的分组键仍遵循该设置。

### enable_spill_to_remote_storage

* 描述：是否启用将中间结果落盘至对象存储。如果设置为 `true`，当本地磁盘的用量达到上限后，StarRocks 将中间结果落盘至 `spill_storage_volume` 中指定的存储卷中。有关更多信息，请参阅 [将中间结果落盘至对象存储](../administration/management/resource_management/spill_to_disk.md#preview-将中间结果落盘至对象存储)。
* 默认值：false
* 引入版本：v3.3.0

### enable_strict_order_by

* 描述：是否校验 ORDER BY 引用列是否有歧义。设置为默认值 `TRUE` 时，如果查询中的输出列存在不同的表达式使用重复别名的情况，且按照该别名进行排序，查询会报错，例如 `select distinct t1.* from tbl1 t1 order by t1.k1;`。该行为和 2.3 及之前版本的逻辑一致。如果取值为 `FALSE`，采用宽松的去重机制，把这类查询作为有效 SQL 处理。
* 默认值：true
* 引入版本：v2.5.18，v3.1.7

### enable_profile

用于设置是否需要查看查询的 profile。默认为 `false`，即不需要查看 profile。2.5 版本之前，该变量名称为 `is_report_success`，2.5 版本之后更名为 `enable_profile`。

默认情况下，只有在查询发生错误时，BE 才会发送 profile 给 FE，用于查看错误。正常结束的查询不会发送 profile。发送 profile 会产生一定的网络开销，对高并发查询场景不利。当用户希望对一个查询的 profile 进行分析时，可以将这个变量设为 `true` 后，发送查询。查询结束后，可以通过在当前连接的 FE 的 web 页面（地址：fe_host:fe_http_port/query）查看 profile。该页面会显示最近 100 条开启了 `enable_profile` 的查询的 profile。

### enable_query_queue_load (global)

* 描述：用于控制是否为导入任务启用查询队列。
* 默认值：false
* 类型：Boolean

### enable_query_queue_select (global)

* 描述：用于控制是否为 SELECT 查询启用查询队列。
* 默认值：false
* 类型：Boolean

### enable_query_queue_statistic (global)

* 描述：用于控制是否为统计信息查询启用查询队列。
* 默认值：false
* 类型：Boolean

### enable_query_tablet_affinity

* 描述：用于控制在多次查询同一个 tablet 时是否倾向于选择固定的同一个副本。

  如果待查询的表中存在大量 tablet，开启该特性会对性能有提升，因为会更快的将 tablet 的元信息以及数据缓存在内存中。但是，如果查询存在一些热点 tablet，开启该特性可能会导致性能有所退化，因为该特性倾向于将一个热点 tablet 的查询调度到相同的 BE 上，在高并发的场景下无法充分利用多台 BE 的资源。
* 默认值：`false`，表示使用原来的机制，即每次查询会从多个副本中选择一个。
* 类型：Boolean
* 引入版本：v2.5.6、v3.0.8、v3.1.4、v3.2.0

### enable_lake_tablet_internal_parallel

* 描述：是否开启存算分离集群内云原生表的 Tablet 并行 Scan.
* 默认值：true
* 类型：Boolean
* 引入版本：v3.3.0

### tablet_internal_parallel_mode

* 描述：Tablet 内部并行 Scan 策略。有效值:
  * `auto`: 在 BE 或 CN 节点需要扫描的 Tablet 数小于 DOP 时，系统根据预估的 Tablet 大小自动判断是否需要并行 Scan。
  * `force_split`: 强制对 Tablet 进行拆分和并行扫描。
* 默认值：auto
* 类型：String
* 引入版本：v2.5.0

### enable_scan_datacache

* 描述：是否开启 Data Cache 特性。该特性开启之后，StarRocks 通过将外部存储系统中的热数据缓存成多个 block，加速数据查询和分析。更多信息，参见 [Data Cache](../data_source/data_cache/data_cache.md)。该特性从 2.5 版本开始支持。在 3.2 之前各版本中，对应变量为 `enable_scan_block_cache`。
* 默认值：true
* 引入版本：v2.5

### populate_datacache_mode

* 描述：StarRocks 从外部存储系统读取数据时，控制数据缓存填充行为。有效值包括：
  * `auto`（默认）：系统自动根据查询的特点，选择性进行缓存。
  * `always`：总是缓存数据。 
  * `never` 永不缓存数据。
* 默认值：auto
* 引入版本：v3.3.2

### enable_datacache_io_adaptor

* 描述：是否开启 Data Cache I/O 自适应开关。`true` 表示开启。开启后，系统会根据当前磁盘 I/O 负载自动将一部分缓存请求路由到远端存储来减少磁盘压力。
* 默认值：true
* 引入版本：v3.3.0

### enable_file_metacache

* 描述：是否启用远端文件元数据缓存（Footer Cache）。`true` 表示开启。Footer Cache 通过将解析后生成 Footer 对象直接缓存在内存中，在后续访问相同文件 Footer 时，可以直接从缓存中获得该对象句柄进行使用，避免进行重复解析。该功能依赖 Data Cache 的内存缓存，因此需要保证 BE 参数 `datacache_enable` 为 `true` 且为 `datacache_mem_size` 配置一个合理值后才会生效。
* 默认值：true
* 引入版本：v3.3.0

### enable_file_pagecache

* 描述：是否启用远端文件页面缓存。`true` 表示开启。页面缓存将解压缩后的 Parquet 页面数据存储在内存中。在后续查询中访问相同页面时，可以直接从缓存中获取数据，避免重复的 I/O 操作和解压缩。此功能与数据缓存协同工作并使用相同的内存模块。启用后，对于具有重复页面访问模式的工作负载，可以显著提高查询性能。
* 默认值：true
* 引入版本：v4.0

### enable_datacache_sharing

- 描述：是否启用 Cache Sharing。设置为 `true` 可启用该功能。Cache Sharing 能够在本地缓存未命中时通过网络访问其他节点上的缓存数据，这有助于减少集群扩展过程中缓存失效造成的性能抖动。只有当 FE 参数 `enable_trace_historical_node` 设置为 `true` 时，此变量才会生效。
- 默认值：true
- 引入版本：v3.5.1

### datacache_sharing_work_period

- 描述：Cache Sharing 功能的生效时长。每次群集扩展操作后，如果启用了缓存共享功能，只有在这段时间内的请求才会尝试访问其他节点的缓存数据。
- 默认值：600
- 单位：秒
- 引入版本：v3.5.1

### historical_nodes_min_update_interval

- 描述：历史节点记录两次更新之间的最小间隔。如果集群的节点在短时间内频繁变化（即小于此变量中设置的值），一些中间状态将不会被记录为有效的历史节点快照。历史节点是 Cache Sharing 功能在集群扩展时选择正确缓存节点的主要依据。
- 默认值：600
- 单位：秒
- 引入版本：v3.5.1

### enable_tablet_internal_parallel

* 描述：是否开启自适应 Tablet 并行扫描，使用多个线程并行分段扫描一个 Tablet，可以减少 Tablet 数量对查询能力的限制。
* 默认值：true
* 引入版本：v2.3

### enable_query_cache

* 描述：是否开启 Query Cache。取值范围：true 和 false。true 表示开启，false 表示关闭（默认值）。开启该功能后，只有当查询满足[Query Cache](../using_starrocks/caching/query_cache.md#应用场景) 所述条件时，才会启用 Query Cache。
* 默认值：false
* 引入版本：v2.5

### enable_adaptive_sink_dop

* 描述：是否开启导入自适应并行度。开启后 INSERT INTO 和 Broker Load 自动设置导入并行度，保持和 `pipeline_dop` 一致。新部署的 2.5 版本默认值为 `true`，从 2.4 版本升级上来为 `false`。
* 默认值：false
* 引入版本：v2.5

### enable_bucket_aware_execution_on_lake

* 描述：是否针对数据湖（如 Iceberg 表）查询启用 Bucket-aware 执行。启用后，系统通过利用分桶信息来优化查询执行，减少数据 Shuffle 并提高性能。此优化对分桶表的 Join 和 Aggregation 特别有效。
* 默认值：true
* 数据类型：Boolean
* 引入版本：v4.0

### lake_bucket_assign_mode

* 描述：数据湖表查询的分桶分配模式。此变量控制系统执行查询期间启用 Bucket-aware 执行时如何将分桶分配给工作节点。有效值：
  * `balance`：在工作节点间均匀分配分桶以实现负载均衡，以获取更好的性能。
  * `elastic`：使用一致性哈希将分桶分配给工作节点，可以在弹性环境中提供更好的负载分配。
* 默认值：balance
* 数据类型：String
* 引入版本：v4.0

### enable_pipeline_engine

* 描述：是否启用 Pipeline 执行引擎。`true`：启用（默认），`false`：不启用。
* 默认值：true

### enable_sort_aggregate

* 描述：是否开启 sorted streaming 聚合。`true` 表示开启 sorted streaming 聚合功能，对流中的数据进行排序。
* 默认值：false
* 引入版本：v2.5

### enable_global_runtime_filter

* 描述：Global runtime filter 开关。Runtime Filter（简称 RF）在运行时对数据进行过滤，过滤通常发生在 Join 阶段。当多表进行 Join 时，往往伴随着谓词下推等优化手段进行数据过滤，以减少 Join 表的数据扫描以及 shuffle 等阶段产生的 IO，从而提升查询性能。StarRocks 中有两种 RF，分别是 Local RF 和 Global RF。Local RF 应用于 Broadcast Hash Join 场景。Global RF 应用于 Shuffle Join 场景。
* 默认值 `true`，表示打开 global runtime filter 开关。关闭该开关后, 不生成 Global RF, 但是依然会生成 Local RF。

### enable_multicolumn_global_runtime_filter

* 描述：多列 Global runtime filter 开关。默认值为 false，表示关闭该开关。

  对于 Broadcast 和 Replicated Join 类型之外的其他 Join，当 Join 的等值条件有多个的情况下：
  * 如果该选项关闭: 则只会产生 Local RF。
  * 如果该选项打开, 则会生成 multi-part GRF, 并且该 GRF 需要携带 multi-column 作为 partition-by 表达式.

* 默认值：false

### enable_strict_type

* 描述：是否对所有复合谓词以及 WHERE 子句中的表达式进行隐式转换。
* 默认值：false
* 引入版本：v3.1

### enable_write_hive_external_table

* 描述：是否开启往 Hive 的 External Table 写数据的功能。
* 默认值：false
* 引入版本：v3.2

### enable_query_trigger_analyze

* 默认值：true
* 类型：Boolean
* 单位：-
* 描述：是否开启查询触发 ANALYZE 外表任务。
* 引入版本：v3.4.0

<<<<<<< HEAD
=======
### enable_rbo_table_prune

* **描述**: 启用后，优化器在当前会话中对保持基数的连接应用基于规则的 (RBO) 表裁剪。优化器运行一系列重写和裁剪步骤（分区裁剪、投影合并/拆分、`UniquenessBasedTablePruneRule`、连接重排 和 `RboTablePruneRule`）以移除不必要的表扫描备选项并减少连接中的扫描分区/行数。启用此选项还会在逻辑规则重写运行时禁用连接等价推导（`context.setEnableJoinEquivalenceDerive(false)`），以避免冲突的转换。如果设置了 `enable_table_prune_on_update`，裁剪流程在处理 UPDATE 语句时可能额外运行 `PrimaryKeyUpdateTableRule`。该规则仅在查询包含可裁剪连接时执行（通过 `Utils.hasPrunableJoin(tree)` 检查）。
* **范围**: Session
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_runtime_adaptive_dop

* **范围**: Session
* **描述**: 当为某个 Session 启用此功能时，Planner 和 Fragment Builder 会标记支持运行时自适应 DOP 的 Pipeline-capable Fragment，使其在运行时使用自适应并行度。此选项仅在 `enable_pipeline_engine` 为 true 且（自 v4.2.1 起）未开启 Spill 时生效：`enable_spill` 为 true，或语句自身开启了 Spill（例如在 `enable_connector_sink_spill` 开启时写入 Iceberg、Hive 或 FILES() 表）时，不会使用运行时自适应 DOP。启用后，Fragment 在计划构建期间会使用自适应并行度：Join 的 Probe 可能会等待所有 Build 阶段完成（这与 `group_execution` 行为冲突），启用运行时自适应 DOP 会禁用 Pipeline 级别的 Multi-Partitioned Runtime Filter。该参数会记录在 Query Profile 中，并且可以在每个会话中切换。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_runtime_filter_scan_range_pruning

* **范围**: Session
* **描述**: FE 是否在把外表扫描的数据文件的 scan range 发给 BE 之前，跳过被 join runtime filter 排除的文件。外表的 scan range 分批下发。当 broadcast join 的 runtime filter 到达扫描时，BE 在某一批的返回中把该 filter 的最小值和最大值报告给 FE，FE 跳过之后各批中该列取值（来自 identity 分区值或文件的列上下界）与之不重叠的文件。只跳过没有任何值能通过该 filter 的文件，所以查询结果不变。适用于 Iceberg 表的整数、DATE、DATETIME 和字符串（VARCHAR）列。把 `enable_dynamic_prune_scan_range` 设为 `false` 也会关闭它。
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: v4.2.1

### enable_scan_datacache

* 描述：是否开启 Data Cache 特性。该特性开启之后，StarRocks 通过将外部存储系统中的热数据缓存成多个 block，加速数据查询和分析。更多信息，参见 [Data Cache](../data_source/data_cache/data_cache.md)。该特性从 2.5 版本开始支持。在 3.2 之前各版本中，对应变量为 `enable_scan_block_cache`。
* 默认值：true
* 引入版本：v2.5

### enable_short_circuit

* 描述：是否启用短路径查询。默认值：`false`。如果将其设置为 `true`，当[查询满足条件](../table_design/hybrid_table.md#查询数据)（用于评估是否为点查）：WHERE 子句的条件列必须包含所有主键列，并且运算符为 `=` 或者 `IN`，则该查询才会走短路径。
* 默认值：false
* 引入版本：v3.2.3

### enable_sleep_function

* **作用范围**：Session，Global
* **描述**：`sleep()` 是否真正休眠。设为 `false` 时，`sleep(n)` 立即返回原本的结果（`true`；参数为 `NULL` 时返回 `NULL`），不再休眠。`WHERE` 子句中的 `sleep()` 会逐行执行并在整个查询期间占住扫描线程。为防止经由应用注入的 SQL 卡住所有 BE 的扫描线程，管理员可以执行 `SET GLOBAL enable_sleep_function = false`。与其他全局变量一样，新值只对当前会话和后续新建的会话生效。执行 [REFRESH CONNECTIONS](sql-statements/cluster-management/config_vars/REFRESH_CONNECTIONS.md) 可以让已有连接（例如应用连接池中的连接）也使用新值。已在运行的语句不受影响。
* **默认值**：`true`
* **类型**：Boolean

### enable_sort_aggregate

* 描述：是否开启 sorted streaming 聚合。`true` 表示开启 sorted streaming 聚合功能，对流中的数据进行排序。
* 默认值：false
* 引入版本：v2.5

### enable_spill

* 描述：是否启用中间结果落盘。默认值：`false`。如果将其设置为 `true`，StarRocks 会将中间结果落盘，以减少在查询中处理聚合、排序或连接算子时的内存使用量。
* 默认值：false
* 引入版本：v3.0

自 v4.2.1 起，启用聚合落盘时，MAP 或包含 MAP 的 ARRAY/STRUCT 等不可排序的分组键会自动使用基于哈希分区的 partitionwise 落盘，即使 `spill_partitionwise_agg` 为 `false`。可排序的分组键仍遵循该设置。

### enable_spill_to_remote_storage

* 描述：是否启用将中间结果落盘至对象存储。如果设置为 `true`，当本地磁盘的用量达到上限后，StarRocks 将中间结果落盘至 `spill_storage_volume` 中指定的存储卷中。有关更多信息，请参阅 [将中间结果落盘至对象存储](../administration/management/resource_management/spill_to_disk.md#preview-将中间结果落盘至对象存储)。
* 默认值：false
* 引入版本：v3.3.0

### enable_spm_rewrite

* 描述：是否启用 SQL Plan Manager (SPM) 查询改写功能。启用此功能后，StarRocks 将自动将相应的查询改写为绑定的查询计划，以提升查询性能和稳定性。
* 默认值：false

### enable_strict_order_by

* 描述：是否校验 ORDER BY 引用列是否有歧义。设置为默认值 `TRUE` 时，如果查询中的输出列存在不同的表达式使用重复别名的情况，且按照该别名进行排序，查询会报错，例如 `select distinct t1.* from tbl1 t1 order by t1.k1;`。该行为和 2.3 及之前版本的逻辑一致。如果取值为 `FALSE`，采用宽松的去重机制，把这类查询作为有效 SQL 处理。
* 默认值：true
* 引入版本：v2.5.18，v3.1.7

### enable_sync_materialized_view_rewrite

* 描述：是否启用基于同步物化视图的查询改写。
* 默认值：true
* 引入版本：v3.1.11，v3.2.5

### enable_table_prune_on_update

* **范围**: Session
* **描述**: 控制优化器是否为 UPDATE 语句应用针对主键的表裁剪规则。启用时，QueryOptimizer（在 pruneTables 阶段）会调用 `PrimaryKeyUpdateTableRule` 来重写/裁剪更新计划 —— 可能在主键更新模式下改进裁剪效果。该标志仅在基于规则/成本模型（rule-based/CBO）表裁剪启用时生效（参见 `enable_rbo_table_prune`）。默认禁用，因为该转换可能会改变数据布局/计划形态（例如 OlapTableSink 的 bucket-shuffle 布局），并可能在并发更新时导致正确性或性能回退。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.4

### enable_tablet_internal_parallel

* 描述：是否开启自适应 Tablet 并行扫描，使用多个线程并行分段扫描一个 Tablet，可以减少 Tablet 数量对查询能力的限制。
* 默认值：true
* 引入版本：v2.3

### enable_tablet_pre_split

* 描述：基于采样的 Tablet 预分裂（Sample-Based Tablet Pre-Split）的会话级开关。默认 `true`，因此主开关由 FE 配置 `enable_tablet_pre_split_for_*` 控制。对于不希望被预分裂干扰的会话，可将其设为 `false`。预分裂需同时满足对应 FE 配置和该会话变量都为 `true`。
* 默认值：true
* 引入版本：v4.1.0

### enable_topn_filter_back_pressure

* 描述: Scan 是否自动启用 TopN Runtime Filter（RF）背压。当一个 TopN/流式构建的 RF（来自 `ORDER BY ... LIMIT` 查询，或聚合 in-filter）作用于某个 Scan 时,背压会在该 RF 真正到达之前,将 Scan 的预读 IO 任务数钳制到较小的值,避免大量并发读取超出(非并发感知的)行预算、在 RF 生效前就淹没下游聚合。该机制对 shared-nothing（OLAP）和 shared-data（湖仓/connector）Scan 均生效。设为 `false` 时,Scan 仅在 FE 的 `topn_filter_back_pressure_mode` 开启时才启用背压。
* 默认值: true
* 引入版本: v4.2.0

以下变量用于调节背压行为,仅在 `enable_topn_filter_back_pressure` 为 `true` 时生效:

| 变量 | 默认值 | 描述 |
| --- | --- | --- |
| `topn_filter_back_pressure_io_tasks` | 1 | TopN RF 尚未到达期间,Scan 预读的 IO 任务数上限。设为 `<= 0` 可关闭钳制（Scan 使用完整的 `io_tasks_per_scan_operator`）。 |
| `topn_back_pressure_num_rows` | 1024 | 第一个节流轮次中,背压开始节流前 Scan 可读取的行数。每个后续轮次翻倍。 |
| `topn_back_pressure_throttle_time_ms` | 8 | 第一个节流窗口的时长（毫秒）。每个后续轮次翻倍。 |
| `topn_back_pressure_throttle_time_upper_bound_ms` | 100 | 背压节流某个 Scan 的总时长上限（毫秒）；达到上限后即使 RF 仍未到达,也会放行 Scan 以完整预读运行。 |
| `topn_back_pressure_max_rounds` | 8 | 背压放弃前的最大节流轮次数。 |

### enable_topn_runtime_filter

* 描述: 是否启用 TopN Runtime Filter。如果启用此功能，对于 ORDER BY LIMIT 查询，将动态构建一个 Runtime Filter 并将其下推到 Scan 阶段进行过滤。
* 默认值: true
* 引入版本: v3.3

### enable_ukfk_opt

* **描述**: 启用优化器对 Unique-Key / Foreign-Key (UK/FK) 基于的转换和统计增强的支持。设置后，优化器会运行 `UKFKConstraintsCollector` 自底向上收集唯一键和外键约束并将其附加到计划节点（OptExpressions）。收集到的约束将被像 `PruneUKFKJoinRule`（可以裁剪连接的 UK 侧、将谓词从 UK 列重写到 FK 列并为外连接场景添加 IS NULL 检查）和 `PruneUKFKGroupByKeysRule`（可以删除由 UK/FK 关系派生的冗余 GROUP BY 键）等转换规则使用。收集的 UK/FK 信息也被 `StatisticsCalculator` 使用，以为 UK‑FK 连接生成更紧的连接基数估计，并在更精确时替代默认估计。默认关闭（`false`），因为这些优化依赖于声明性的模式约束，并且可能改变计划形状和谓词放置。
* **默认值**: `false`
* **范围**: Session
* **数据类型**: boolean
* **引入版本**: v3.2.4

### enable_union_child_subfield_pushdown

* **描述**：允许优化器在 UNION 上方没有待下推子字段表达式时，仍遍历各分支并下推分支内部的 JSON 或复杂类型子字段表达式。例如，分支中位于 JOIN 上方的 JSON 提取表达式因此可以形成扫描访问路径。需要启用相应的子字段裁剪优化。设为 `false` 仅恢复此次分支遍历优化之前的行为，不会关闭已有的从 UNION 上方向下推送子字段表达式的优化，也不会影响不含 UNION 的查询。可通过 `EXPLAIN VERBOSE` 中的 `ColumnAccessPath` 或 `ExtendedColumnAccessPath` 查看选中的路径。
* **默认值**：`true`
* **数据类型**：Boolean
* **作用域**：Session

### enable_vector_index_refine

* **描述**：是否基于原始向量重新计算量化向量索引返回候选项的精确距离，并重新排序。该变量适用于 IVFPQ 以及使用 `sq4`、`sq8` 或 `pq` 量化器的 HNSW 索引；对未量化的 HNSW 索引（`quantizer = flat`）无效。开启后可以提高结果准确性，但会增加 I/O 和计算开销。可以通过 `EXPLAIN` 中的 `Refine: ON/OFF` 确认是否生效。
* **默认值**：`false`
* **数据类型**：Boolean
* **作用域**：Session
* **引入版本**：v4.2.0

### enable_view_based_mv_rewrite

* 描述：是否为基于逻辑视图创建的物化视图启用查询改写。如果此项设置为 `true`，则逻辑视图被用作统一节点进行查询改写，从而获得更好的性能。如果此项设置为 `false`，则系统将针对逻辑视图的查询展开变为针对物理表或物化视图的查询，然后进行改写。
* 默认值：false
* 引入版本：v3.1.9，v3.2.5，v3.3.0

### enable_wait_dependent_event

* 描述: 在同一 Fragment 内，Pipeline 是否等待依赖的 Operator 完成执行后再继续执行。例如，在 Left Join 查询中，当启用此功能时，Probe Side Operator 会在 Build Side Operator 完成执行后再开始执行。启用此功能可减少内存使用，但可能增加查询延迟。然而，对于在CTE中重用的查询，启用此功能可能增加内存使用。
* 默认值: false
* 引入版本: v3.3

### enable_write_hive_external_table

* 描述：是否开启往 Hive 的 External Table 写数据的功能。
* 默认值：false
* 引入版本：v3.2

>>>>>>> 3327f5a ([BugFix] Keep sleep() out of scan predicates and add enable_sleep_function (#87379))
### event_scheduler

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：OFF
* 类型：String

### force_streaming_aggregate（已弃用）

用于控制聚合节点是否启用流式聚合计算策略。默认为 false，表示不启用该策略。

### forward_to_leader

用于设置是否将一些命令转发到 Leader FE 节点执行。默认为 `false`，即不转发。StarRocks 中存在多个 FE 节点，其中一个为 Leader 节点。通常用户可以连接任意 FE 节点进行全功能操作。但部分信息查看指令只有从 Leader FE 节点才能获取详细信息。别名 `forward_to_master`。

如 `SHOW BACKENDS;` 命令，如果不转发到 Leader FE 节点，则仅能看到节点是否存活等一些基本信息，而转发到 Leader FE 则可以获取包括节点启动时间、最后一次心跳时间等更详细的信息。

当前受该参数影响的命令如下：

* SHOW FRONTENDS;

  转发到 Leader 可以查看最后一次心跳信息。

* SHOW BACKENDS;

  转发到 Leader 可以查看启动时间、最后一次心跳信息、磁盘容量信息。

* SHOW BROKER;

  转发到 Leader 可以查看启动时间、最后一次心跳信息。

* SHOW TABLET;
* ADMIN SHOW REPLICA DISTRIBUTION;
* ADMIN SHOW REPLICA STATUS;

  转发到 Leader 可以查看 Leader FE 元数据中存储的 tablet 信息。正常情况下，不同 FE 元数据中 tablet 信息应该是一致的。当出现问题时，可以通过这个方法比较当前 FE 和 Leader FE 元数据的差异。

* SHOW PROC;

  转发到 Leader 可以查看 Leader FE 元数据中存储的相关 PROC 的信息。主要用于元数据比对。

### group_concat_max_len

* 描述：[group_concat](sql-functions/string-functions/group_concat.md) 函数返回的字符串的最大长度，单位为字符。
* 默认值：1024
* 最小值：4
* 类型：Long

### group_execution_max_groups

* 描述：Group Execution 允许的最大组数。用于限制拆分粒度，防止因组数过多导致过度的调度开销。
* 默认值：128
* 引入版本：v3.3

### group_execution_min_scan_rows

* 描述：Group Execution 每组处理的最小行数。
* 默认值：5000000
* 引入版本：v3.3

### hash_join_push_down_right_table

* 描述：用于控制在 Join 查询中是否可以使用针对右表的过滤条件来过滤左表的数据，可以减少 Join 过程中需要处理的左表的数据量。取值为 `true` 时表示允许该操作，系统将根据实际情况决定是否能对左表进行过滤；取值为 `false` 表示禁用该操作。
* 默认值：true

### init_connect (global)

用于兼容 MySQL 客户端。无实际作用。

### interactive_timeout

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：1024
* 单位：秒
* 类型：Int

### interpolate_passthrough

* 描述：是否为某些算子添加 local-exchang-passthrough。当前支持算子包括 Streaming Aggregates 等。添加 local-exchange-passthrough 会降低数据倾斜的影响，但是会稍微增加内存使用。
* 默认值：true
* 引入版本：v3.2

### io_tasks_per_scan_operator

* 每个 Scan 算子能同时下发的 I/0 任务的数量。如果使用远端存储系统（比如 HDFS 或 S3）且时延较长，可以增加该值。但是值过大会增加内存消耗。
* 默认值：4
* 类型：Int
* 引入版本：v2.5

### jit_level

* 描述：表达式 JIT 编译的启用级别。有效值：
  * `1`：系统为可编译表达式自适应启用 JIT 编译。
  * `-1`：对所有可编译的非常量表达式启用 JIT 编译。
  * `0`：禁用 JIT 编译。如果该功能返回任何错误，您可以手动禁用。
* 默认值：1
* 数据类型：Int
* 引入版本：-

### language (global)

用于兼容 MySQL 客户端。无实际作用。

### license (global)

* 描述：显示 StarRocks 的 license。无其他作用。
* 默认值：Apache License 2.0
* 类型：String

### load_mem_limit

* 描述：用于指定导入操作的内存限制，单位为 Byte。默认值为 0，即表示不使用该变量，而采用 `query_mem_limit` 作为导入操作的内存限制。

  这个变量仅用于 INSERT 操作。因为 INSERT 操作涉及查询和导入两个部分，如果用户不设置此变量，则查询和导入操作各自的内存限制均为 `query_mem_limit`。否则，INSERT 的查询部分内存限制为 `query_mem_limit`，而导入部分限制为 `load_mem_limit`。

  其他导入方式，如 Broker Load，STREAM LOAD 的内存限制依然使用 `query_mem_limit`。

* 默认值：0
* 单位：Byte

### log_rejected_record_num（3.1 及以后）

* 描述：指定最多允许记录多少条因数据质量不合格而过滤掉的数据行数。取值范围：`0`、`-1`、大于 0 的正整数。
* 取值为 `0` 表示不记录过滤掉的数据行。
* 取值为 `-1` 表示记录所有过滤掉的数据行。
* 取值为大于 0 的正整数（比如 `n`）表示每个 BE 节点上最多可以记录 `n` 条过滤掉的数据行。

### lower_case_table_names (global)

用于兼容 MySQL 客户端，无实际作用。StarRocks 中的表名是大小写敏感的。

### lower_upper_support_utf8

* 默认值：false
* 类型：Boolean
* 单位：-
* 描述：是否在 `lower` 和 `upper` 函数中支持 UTF-8 字符的大小写转换。有效值：
  * `true`：支持 UTF-8 字符的大小写转换。
  * `false`（默认）：不支持 UTF-8 字符的大小写转换。
* 引入版本：v3.5.0

### low_cardinality_optimize_on_lake

* 默认值：true
* 类型：Boolean
* 单位：-
* 描述：是否在数据湖查询中启用低基数优化。有效值：
  * `true`（默认）：在数据湖查询中启用低基数优化。
  * `false`: 在数据湖查询中禁用低基数优化。
* 引入版本：v3.5.0

### materialized_view_rewrite_mode（3.2 及以后）

指定异步物化视图的查询改写模式。有效值：

* `disable`：禁用异步物化视图的自动查询改写。
* `default`（默认值）：启用异步物化视图的自动查询改写，并允许优化器根据 Cost 决定是否可以使用物化视图改写查询。如果查询无法改写，则直接查询基表中的数据。
* `default_or_error`：启用异步物化视图的自动查询改写，并允许优化器根据 Cost 决定是否可以使用物化视图改写查询。如果查询无法改写，将返回错误。
* `force`：启用异步物化视图的自动查询改写，并且优化器优先使用物化视图改写查询。如果查询无法改写，则直接查询基表中的数据。
* `force_or_error`：启用异步物化视图的自动查询改写，并且优化器优先使用物化视图改写查询。如果查询无法改写，将返回错误。

### max_allowed_packet

* 描述：用于兼容 JDBC 连接池 C3P0。该变量值决定了服务端发送给客户端或客户端发送给服务端的最大 packet 大小。当客户端报 `PacketTooBigException` 异常时，可以考虑调大该值。
* 默认值：33554432 (32 MB)
* 单位：Byte
* 类型：Int

### max_pushdown_conditions_per_column

* 描述：该变量的具体含义请参阅 [BE 配置项](../administration/configuration/BE_parameters/BE_parameters.md)中 `max_pushdown_conditions_per_column` 的说明。
* 默认值：`-1`，表示使用 `be.conf` 中的配置值。如果设置大于 0，则忽略 `be.conf` 中的配置值。
* 类型：Int

### max_scan_key_num

* 描述：该变量的具体含义请参阅 [BE 配置项](../administration/configuration/BE_parameters/BE_parameters.md)中 `max_scan_key_num` 的说明。
* 默认值：`-1`，表示使用 `be.conf` 中的配置值。如果设置大于 0，则忽略 `be.conf` 中的配置值。

### nested_mv_rewrite_max_level

* 描述：可用于查询改写的嵌套物化视图的最大层数。
* 取值范围：[1, +∞)。取值为 `1` 表示只可使用基于基表创建的物化视图用于查询改写。
* 默认值：`3`
* 类型：Int

### net_buffer_length

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：16384
* 类型：Int

### net_read_timeout

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：60
* 单位：秒
* 类型：Int

### net_write_timeout

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：60
* 单位：秒
* 类型：Int

### new_planner_optimize_timeout

* 描述：查询优化器的超时时间。一般查询中 Join 过多时容易出现超时。超时后会报错并停止查询，影响查询性能。您可以根据查询的具体情况调大该参数配置，也可以将问题上报给 StarRocks 技术支持进行排查。
* 默认值：3000
* 单位：毫秒

### parallel_exchange_instance_num

用于设置执行计划中，一个上层节点接收下层节点数据所使用的 exchange node 数量。默认为 -1，即表示 exchange node 数量等于下层节点执行实例的个数（默认行为）。当设置大于 0，并且小于下层节点执行实例的个数，则 exchange node 数量等于设置值。

在一个分布式的查询执行计划中，上层节点通常有一个或多个 exchange node 用于接收来自下层节点在不同 BE 上的执行实例的数据。通常 exchange node 数量等于下层节点执行实例数量。

在一些聚合查询场景下，如果底层需要扫描的数据量较大，但聚合之后的数据量很小，则可以尝试修改此变量为一个较小的值，可以降低此类查询的资源开销。如在 DUPLICATE KEY 明细表上进行聚合查询的场景。

### parallel_fragment_exec_instance_num

针对扫描节点，设置其在每个 BE 节点上执行实例的个数。默认为 1。

一个查询计划通常会产生一组 scan range，即需要扫描的数据范围。这些数据分布在多个 BE 节点上。一个 BE 节点会有一个或多个 scan range。默认情况下，每个 BE 节点的一组 scan range 只由一个执行实例处理。当机器资源比较充裕时，可以将增加该变量，让更多的执行实例同时处理一组 scan range，从而提升查询效率。

而 scan 实例的数量决定了上层其他执行节点，如聚合节点，join 节点的数量。因此相当于增加了整个查询计划执行的并发度。修改该参数会对大查询效率提升有帮助，但较大数值会消耗更多的机器资源，如CPU、内存、磁盘I/O。

### parallel_merge_late_materialization_mode

* 描述：Parallel Merge 的延迟物化模式。有效值：
  * `AUTO`
  * `ALWAYS`
  * `NEVER`
* 默认值：`AUTO`
* 引入版本：v3.3

### partial_update_mode

* 描述：控制部分更新的模式，有效值为：

  * `auto`（默认值），表示由系统通过分析更新语句以及其涉及的列，自动判断执行部分更新时使用的模式。
  * `column`，指定使用列模式执行部分更新，比较适用于涉及少数列并且大量行的部分列更新场景。

  详细信息，请参见[UPDATE](sql-statements/table_bucket_part_index/UPDATE.md#列模式的部分更新自-31)。
* 默认值：auto
* 引入版本：v3.1

### performance_schema (global)

用于兼容 8.0.16 及以上版本的 MySQL JDBC。无实际作用。

### pipeline_dop

* 描述：一个 Pipeline 实例的并行数量。可通过设置实例的并行数量调整查询并发度。默认值为 0，即系统自适应调整每个 pipeline 的并行度。该变量还控制着 OLAP 表上导入作业的并行度。您也可以设置为大于 0 的数值，通常为 BE 节点 CPU 物理核数的一半。从 3.0 版本开始，支持根据查询并发度自适应调节 `pipeline_dop`。
* 默认值：0
* 类型：Int

### pipeline_sink_dop

* 描述：用于向 Iceberg 表、Hive 表导入数据以及通过 INSERT INTO FILES() 导出数据的 Sink 并行数量。该参数用于调整这些导入作业的并发性。默认值为 0，即系统自适应调整并行度。您也可以将此变量设置为大于 0 的值。
* 默认值：0
* 类型：Int

### pipeline_profile_level

* 描述：用于控制 profile 的等级。一个 profile 通常有 5 个层级：Fragment、FragmentInstance、Pipeline、PipelineDriver、Operator。不同等级下，profile 的详细程度有所区别：
  * 0：在此等级下，StarRocks 会合并 profile，只显示几个核心指标。
  * 1：默认值。在此等级下，StarRocks 会对 profile 进行简化处理，将同一个 pipeline 的指标做合并来缩减层级。
  * 2：在此等级下，StarRocks 会保留 Profile 所有的层级，不做简化。该设置下 profile 的体积会非常大，特别是 SQL 较复杂时，因此不推荐该设置。
* 默认值：1
* 类型：Int

### query_cache_size (global)

用于兼容 MySQL 客户端。无实际作用。

### query_cache_type

 用于兼容 JDBC 连接池 C3P0。无实际作用。

### query_cache_entry_max_bytes

* 描述：Cache 项的字节数上限，触发 Passthrough 模式的阈值。当一个 Tablet 上产生的计算结果的字节数或者行数超过 `query_cache_entry_max_bytes` 或 `query_cache_entry_max_rows` 指定的阈值时，则查询采用 Passthrough 模式执行。当 `query_cache_entry_max_bytes` 或 `query_cache_entry_max_rows` 取值为 0 时, 即便 Tablet 产生结果为空，也采用 Passthrough 模式。
* 取值范围：0 ~ 9223372036854775807
* 默认值：4194304
* 单位：字节
* 类型：Long
* 引入版本：v2.5

### query_cache_entry_max_rows

* 描述：Cache 项的行数上限，见 `query_cache_entry_max_bytes` 描述。
* 默认值：409600
* 类型：Long
* 引入版本：v2.5

### query_cache_agg_cardinality_limit

* 描述：GROUP BY 聚合的高基数上限。GROUP BY 聚合的输出预估超过该行数, 则不启用 cache。
* 默认值：5000000
* 类型：Long
* 引入版本：v2.5

### query_mem_limit

* 描述：用于设置每个 BE 节点上单个查询的内存限制。该项仅在启用 Pipeline Engine 后生效。设置为 `0` 表示没有限制。
* 单位：字节
* 默认值：`0`

### query_queue_concurrency_limit (global)

* 描述：单个 BE 节点中并发查询上限。仅在设置为大于 `0` 后生效。设置为 `0` 表示没有限制。
* 默认值：`0`
* 单位：-
* 类型：Int

### query_queue_cpu_used_permille_limit (global)

* 描述：单个 BE 节点中内存使用千分比上限（即 CPU 使用率）。仅在设置为大于 `0` 后生效。设置为 `0` 表示没有限制。
* 默认值：0。
* 取值范围：[0, 1000]

### query_queue_max_queued_queries (global)

* 描述：队列中查询数量的上限。当达到此阈值时，新增查询将被拒绝执行。仅在设置为大于 `0` 后生效。设置为 `0` 表示没有限制。
* 默认值：1024。

### query_queue_mem_used_pct_limit (global)

* 描述：单个 BE 节点中内存使用百分比上限。仅在设置为大于 `0` 后生效。设置为 `0` 表示没有限制。
* 默认值：`0`
* 取值范围：[0, 1]

### query_queue_pending_timeout_second (global)

* 描述：队列中单个查询的最大超时时间。当达到此阈值时，该查询将被拒绝执行。
* 默认值：300
* 单位：秒

### query_timeout

* 描述：用于设置查询超时时间，单位为秒。该变量会作用于当前连接中所有的查询语句。从 v3.4.0 起，`query_timeout` 不再适用于涉及 INSERT 的操作（例如，UPDATE、DELETE、CTAS、物化视图刷新、统计数据收集和 PIPE）。
* 默认值：300 （5 分钟）
* 单位：秒
* 类型：Int
* 取值范围：1 ~ 259200

### range_pruner_max_predicate

* 描述：设置进行 Range 分区裁剪时，最多能使用的 IN 谓词的个数，默认值：100。如果超过该值，会扫描全部 tablet，降低查询性能。
* 默认值：100
* 引入版本：v3.0

### resource_group

暂不使用。

### rewrite_count_distinct_to_bitmap_hll (已弃用)

是否将 Bitmap 和 HLL 类型的 count distinct 查询改写为 bitmap_union_count 和 hll_union_agg。

### runtime_filter_on_exchange_node

* 描述：GRF 成功下推跨过 Exchange 算子后，是否在 Exchange Node 上放置 GRF。当一个 GRF 下推跨越 Exchange 算子，最终安装在 Exchange 算子更下层的算子上时，Exchange 算子本身是不放置 GRF 的，这样可以避免重复性使用 GRF 过滤数据而增加计算时间。但是 GRF 的投递本身是 try-best 模式，如果 query 执行时，Exchange 下层的算子接收 GRF 失败，而 Exchange 本身又没有安装 GRF，数据无法被过滤，会造成性能衰退.

  该选项打开（设置为 `true`）时，GRF 即使下推跨过了 Exchange 算子, 依然会在 Exchange 算子上放置 GRF 并生效。
* 默认值：false

### runtime_join_filter_push_down_limit

* 描述：生成 Bloomfilter 类型的 Local RF 的 Hash Table 的行数阈值。超过该阈值, 则不产生 Local RF。该变量避免产生过大 Local RF。取值为整数，表示行数。
* 默认值：1024000
* 类型：Long

### runtime_profile_report_interval

* 描述：Runtime Profile 的上报间隔。
* 默认值：10
* 单位：秒
* 类型：Int
* 引入版本：v3.1.0

### scan_olap_partition_num_limit

* 描述：在SQL执行计划中, 单表允许的最大扫描分区数.
* 默认值：0 (无限制)
* 引入版本：v3.3.9

### spill_mode (3.0 及以后)

中间结果落盘的执行方式。默认值：`auto`。有效值包括：

* `auto`：达到内存使用阈值时，会自动触发落盘。
* `force`：无论内存使用情况如何，StarRocks 都会强制落盘所有相关算子的中间结果。

此变量仅在变量 `enable_spill` 设置为 `true` 时生效。

### spill_storage_volume

* 描述：用于存储触发落盘的查询的中间结果的存储卷。有关更多信息，请参阅 [将中间结果落盘至对象存储](../administration/management/resource_management/spill_to_disk.md#preview-将中间结果落盘至对象存储)。
* 默认值：空字符串
* 引入版本：v3.3.0

### SQL_AUTO_IS_NULL

用于兼容 JDBC 连接池 C3P0，无实际作用。默认值：false。

### sql_dialect

* 描述：设置生效的 SQL 语法。例如，执行 `set sql_dialect = 'trino';` 命令可以切换为 Trino 语法，这样您就可以在查询中使用 Trino 特有的 SQL 语法和函数。

  > **注意**
  >
  > 设置使用 Trino 语法后，查询默认对大小写不敏感。因此，您在 StarRocks 内建库、表时必须使用小写的库、表名称，否则查询会失败。
* 默认值：StarRocks
* 类型：String
* 引入版本：v3.0

### sql_mode

用于指定 SQL 模式，以适应某些 SQL 方言。有效值包括：

* `PIPES_AS_CONCAT`：管道符号 `|` 用于连接字符串。例如：`select 'hello ' || 'world'`。
* `ONLY_FULL_GROUP_BY` (默认值)：SELECT LIST 中只能包含 GROUP BY 列或者聚合函数。
* `ALLOW_THROW_EXCEPTION`：类型转换报错而不是返回 NULL。
* `FORBID_INVALID_DATE`：禁止非法的日期。
* `MODE_DOUBLE_LITERAL`：将浮点类型解释为 DOUBLE 而非 DECIMAL。
* `SORT_NULLS_LAST`：排序后，将 NULL 值放到最后。
* `ERROR_IF_OVERFLOW`：运算溢出时，报错而不是返回 NULL，目前仅 DECIMAL 支持这一行为。
* `GROUP_CONCAT_LEGACY`：使用 2.5 及以前的 `group_concat` 的语法。该选项从 3.0.9，3.1.6 开始支持。

不同模式之间可以独立设置，您可以单独开启某一个模式，例如：

```SQL
set sql_mode = 'PIPES_AS_CONCAT';
```

或者，您也可以同时设置多个模式，例如：

```SQL
set sql_mode = 'PIPES_AS_CONCAT,ERROR_IF_OVERFLOW,GROUP_CONCAT_LEGACY';
```

### sql_safe_updates

用于兼容 MySQL 客户端。无实际作用。

### sql_select_limit

* 描述：用于限制查询返回的结果集的最大行数，可以防止因查询返回过多的数据而导致内存不足或网络拥堵等问题。
* 默认值：无限制
* 类型：Long

### statistic_collect_parallel

* 描述：用于调整 BE 上能并发执行的统计信息收集任务的个数，默认值为 1，可以调大该数值来加快采集任务的执行速度。
* 默认值：1
* 类型：Int

### storage_engine

指定系统使用的存储引擎。StarRocks 支持的引擎类型包括：

* olap (默认值)：StarRocks 系统自有引擎。
* mysql：使用 MySQL 外部表。
* broker：通过 Broker 程序访问外部表。
* ELASTICSEARCH 或者 es：使用 Elasticsearch 外部表。
* HIVE：使用 Hive 外部表。
* ICEBERG：使用 Iceberg 外部表。从 2.1 版本开始支持。
* HUDI: 使用 Hudi 外部表。从 2.2 版本开始支持。
* jdbc: 使用 JDBC 外部表。从2.3 版本开始支持。

### streaming_preaggregation_mode

用于设置多阶段聚合时，group-by 第一阶段的预聚合方式。如果第一阶段本地预聚合效果不好，则可以关闭预聚合，走流式方式，把数据简单序列化之后发出去。取值含义如下：

* `auto`（默认值）：先探索本地预聚合，如果预聚合效果好，则进行本地预聚合；否则切换成流式。默认值，建议保留。
* `force_preaggregation`: 不进行探索，直接进行本地预聚合。
* `force_streaming`: 不进行探索，直接做流式。

### system_time_zone (global)

显示当前系统时区。不可更改。

### time_zone

用于设置当前会话的时区。时区会对某些时间函数的结果产生影响。

### trace_log_mode

* 描述：用于控制 Query Trace Profile 的 Logs 的输出位置。有效值包括：
  * `command`：在执行 TRACE LOGS 后作为 **Explain String** 返回。
  * `file`：在 FE 日志文件 **fe.log** 中以 `FileLogTracer` 为类名返回。

  有关 Query Trace Profile 的更多信息，请参阅 [Query Trace Profile](../developers/trace-tools/query_trace_profile.md)。

* 默认值：`command`
* 类型：String
* 引入版本：v3.2.0

### transaction_read_only

* 描述：用于兼容 MySQL 5.8 以上客户端，无实际作用。别名 `tx_read_only`。该变量用于指定事务访问模式。取值 `ON` 表示只读。取值 `OFF` 表示可读可写。
* 默认值：OFF
* 引入版本：v2.5.18, v3.0.9, v3.1.7

### tx_isolation

用于兼容 MySQL 客户端，无实际作用。别名 `transaction_isolation`。

### use_v2_rollup

用于控制查询使用 segment v2 存储格式的 Rollup 索引获取数据。该变量用于上线 segment v2 的时进行验证使用。其他情况不建议使用。

### vectorized_engine_enable (2.4 版本开始弃用)

用于控制是否使用向量化引擎执行查询。值为 true 时表示使用向量化引擎，否则使用非向量化引擎。默认值为 true。2.4 版本开始默认打开，所以弃用该变量。

### version (global)

MySQL 服务器的版本，取值等于 FE 参数 `mysql_server_version`。

### version_comment (global)

用于显示 StarRocks 的版本，不可更改。

### wait_timeout

* 描述：用于设置客户端与 StarRocks 数据库交互时的最大空闲时长。如果一个空闲连接在该时长内与 StarRocks 数据库没有任何交互，StarRocks 会主动断开这个连接。
* 默认值：28800（即 8 小时）
* 单位：秒
* 类型：Int

### orc_use_column_names

* 描述：设置通过 Hive Catalog 读取 ORC 文件时，列的对应方式。默认值是 `false`，即按照 Hive 表中列的顺序对应。如果设置为 `true`，则按照列名称对应。
* 引入版本：v3.1.10

### enable_phased_scheduler

* 描述: 是否启用多阶段调度。当启用多阶段调度时，系统将根据 Fragment 之间的依赖关系进行调度。例如，系统将首先调度 Shuffle Join 的 Build Side Fragment ，然后调度 Probe Side Fragment （注意，与分阶段调度不同，多阶段调度仍处于 MPP 执行模式下）。启用多阶段调度可显著降低大量 UNION ALL 查询的内存使用量。
* 默认值: false
* 引入版本: v3.3

### phased_scheduler_max_concurrency

* 描述: 多阶段调度器调度 Leaf Node Fragment 的并发度。例如，默认值表示在大量 UNION ALL Scan 查询中，最多允许同时调度两个 Scan Fragment。
* 默认值: 2
* 引入版本: v3.3

### enable_wait_dependent_event

* 描述: 在同一 Fragment 内，Pipeline 是否等待依赖的 Operator 完成执行后再继续执行。例如，在 Left Join 查询中，当启用此功能时，Probe Side Operator 会在 Build Side Operator 完成执行后再开始执行。启用此功能可减少内存使用，但可能增加查询延迟。然而，对于在CTE中重用的查询，启用此功能可能增加内存使用。
* 默认值: false
* 引入版本: v3.3

### enable_topn_runtime_filter

* 描述: 是否启用 TopN Runtime Filter。如果启用此功能，对于 ORDER BY LIMIT 查询，将动态构建一个 Runtime Filter 并将其下推到 Scan 阶段进行过滤。
* 默认值: true
* 引入版本: v3.3

### enable_union_child_subfield_pushdown

* **描述**：允许优化器在 UNION 上方没有待下推子字段表达式时，仍遍历各分支并下推分支内部的 JSON 或复杂类型子字段表达式。例如，分支中位于 JOIN 上方的 JSON 提取表达式因此可以形成扫描访问路径。需要启用相应的子字段裁剪优化。设为 `false` 仅恢复此次分支遍历优化之前的行为，不会关闭已有的从 UNION 上方向下推送子字段表达式的优化，也不会影响不含 UNION 的查询。可通过 `EXPLAIN VERBOSE` 中的 `ColumnAccessPath` 或 `ExtendedColumnAccessPath` 查看选中的路径。
* **默认值**：`true`
* **数据类型**：Boolean
* **作用域**：Session

### enable_partition_hash_join

* 描述: 是否启用自适应 Partition Hash Join。
* 默认值: true
* 引入版本: v3.4

### spill_enable_direct_io

* 描述: 是否在 Spill 读写文件时跳过 Page Cache。如果启用此功能，Spill 将使用直接 I/O 模式直接读写文件。直接 I/O 模式可以减少对操作系统 Page Cache 的影响，但可能会导致磁盘读写时间增加。
* 默认值: false
* 引入版本: v3.4

### spill_enable_compaction

* 描述: 是否对 Spill 小文件启用 Compaction。启用此功能后，可减少聚合和排序操作的内存使用量。
* 默认值: true
* 引入版本: v3.4

