---
displayed_sidebar: docs
description: "StarRocks 系统变量可通过 SET 命令动态设置，支持全局和会话范围的配置。"
keywords: ['session','variable']
products: [oss, enterprise, cloud, anywhere]
---

# 系统变量


StarRocks 提供多个系统变量（system variables），方便您根据业务情况进行调整。本文介绍 StarRocks 支持的变量。您可以在 MySQL 客户端通过命令 [SHOW VARIABLES](sql-statements/cluster-management/config_vars/SHOW_VARIABLES.md) 查看当前变量。也可以通过 [SET](sql-statements/cluster-management/config_vars/SET.md) 命令动态设置或者修改变量。您可以设置变量在系统全局 (global) 范围内生效、仅在当前会话 (session) 中生效、或者仅在单个查询语句中生效。

StarRocks 中的变量参考 MySQL 中的变量设置，但**部分变量仅用于兼容 MySQL 客户端协议，并不产生其在 MySQL 数据库中的实际意义**。

> **说明**
>
> 任何用户都有权限通过 SHOW VARIABLES 查看变量。任何用户都有权限设置变量在 Session 级别生效。只有拥有 System 级 OPERATE 权限的用户才可以设置变量为全局生效。设置全局生效后，当前会话和后续所有新的会话都会使用新配置，其他已有的会话仍然使用老的配置。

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

变量一般可以设置为**全局**生效或**仅当前会话**生效。设置为全局生效后，当前会话和**后续所有新的会话**连接中会使用新设置的值，其他已有的会话还会继续使用之前设置的值，直到执行 [REFRESH CONNECTIONS](sql-statements/cluster-management/config_vars/REFRESH_CONNECTIONS.md)。下文所列仅支持全局生效的变量除外，其新值会立即对所有会话生效；设置为仅当前会话生效时，变量仅对当前会话产生作用。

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

StarRocks 同时支持在单个语句中设置多个变量，参考如下示例：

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

### 设置变量为用户属性

您可以通过 [ALTER USER](./sql-statements/account-management/ALTER_USER.md) 将 Session 变量设置为用户属性该功能自 v3.3.3 起支持。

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

### ai_topn_pushdown_max_global_limit

* **描述**：在满足条件的 AI 投影下方使用全局候选 TopN 的最大 SQL `LIMIT` 值。超过阈值时，按每个 Fragment Instance 使用本地候选 TopN 裁剪。`0` 表示仅使用本地裁剪，不会禁用优化。
* **默认值**：1000
* **数据类型**：long
* **取值范围**：[0, 9223372036854775807]
* **作用域**：Session、Global
* **引入版本**：v4.2.0

支持通过 `SET`、`SET GLOBAL` 或语句级 `SET_VAR` Hint 设置，无需重启。策略说明和示例参见 [减少 AI 输入行数](sql-functions/ai-functions/ai_functions.mdx#减少-ai-输入行数)。

### ann_params

* **描述**：指定近似最近邻（ANN）向量索引检索的查询参数。取值是键和值均为字符串的 JSON 对象字符串。HNSW 支持 `efsearch`；IVFPQ 支持 `nprobe`、`max_codes`、`scan_table_threshold`、`polysemous_ht` 和 `range_search_confidence`。可以在会话或单条语句中设置，例如 `SET ann_params = '{"efsearch":"256"}'` 或 `SET_VAR (ann_params='{"efsearch":"256"}')`。
* **默认值**：`""`
* **数据类型**：String
* **作用域**：Session

### array_agg_low_cardinality_optimize

* 描述：是否对低基数字符串列上的 [`array_agg`](sql-functions/array-functions/array_agg.md) 应用低基数（基于字典的）优化。仅当 `array_low_cardinality_optimize` 和 `struct_low_cardinality_optimize` 也为 `true` 时生效。
* 默认值：true
* 类型：Boolean
* 引入版本：v4.2.0

### array_low_cardinality_optimize

* **作用域**: Session
* **描述**: 控制优化器是否将 `ARRAY<VARCHAR>` 列纳入低基数（基于字典）的解码及相关优化的考虑范围。启用时，优化器的低基数规则（例如 `DecodeCollector`）可能会定义字典列，并将字典解码应用于类型为 VARCHAR 或 `ARRAY<VARCHAR>` 的表达式。禁用时，仅标量 VARCHAR 列有资格参与，`ARRAY<VARCHAR>` 类型会被这些低基数优化忽略。该变量由 `DecodeCollector.supportAndEnabledLowCardinality(...)` 读取以控制对数组的支持，并通过 `SessionVariable` 的 getter/setter 方法暴露。
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: v3.3.0, v3.4.0, v3.5.0

### auto_increment_increment

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：1
* 类型：Int

### avro_use_jni_reader

* **作用域**: Session
* **描述**: 控制 StarRocks 在扫描 Hive 等外部 Catalog 中的 Avro 数据时，是否使用基于 JNI 的 Avro Reader。启用后（`true`），StarRocks 会使用 JNI Reader；关闭后（`false`），StarRocks 会使用原生 Avro Reader。当前该变量主要用于兼容性兜底。该变量默认关闭，因此默认会使用原生 Avro Reader。

  当前说明：
  - 原生 Avro Reader 与 JNI Reader 在 `CHAR(n)` 语义上已经对齐。相关对齐见 [#73579](https://github.com/StarRocks/starrocks/pull/73579)，因此当前 native 与 JNI 行为在这一点上保持一致。
  - 原生 Avro Reader 目前仅支持 `null`、`deflate` 和 `snappy` 这几种 codec，不支持 `bzip2` 等其他 codec。如果需要处理原生 Reader 不支持的 codec，请手动启用 JNI Reader。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v4.1.1

### binary_encoding_format

* **作用域**: Session
* **描述**: 控制 StarRocks 在 MySQL 文本结果中如何编码 `BINARY` / `VARBINARY` 值。可选值为 `raw`、`hex` 和 `base64`，默认值为 `hex`。该变量需要结合 `binary_encoding_level` 一起理解。对于顶层二进制列，MySQL 客户端通常可以直接处理；但当二进制值出现在 `ARRAY`、`MAP`、`STRUCT` 等嵌套类型中时，结果会以类 JSON 字符串的形式返回，此时为了保证内容可打印且格式稳定，往往需要额外编码。若希望结果更紧凑可读，可以使用 `base64`；若希望完全保留原始字节，可以设置为 `raw`。
* **默认值**: `hex`
* **数据类型**: String
* **引入版本**: v4.1

### binary_encoding_level

* **作用域**: Session
* **描述**: 控制 MySQL 文本结果中哪些二进制值需要编码。可选值为 `nested` 和 `all`，默认值为 `nested`。`nested` 用于兼容历史行为，即仅对 `ARRAY`、`MAP`、`STRUCT` 等嵌套类型中的二进制值进行编码，而顶层二进制列保持原有行为。若团队希望所有二进制输出都遵循统一的编码规范，可以设置为 `all`，此时顶层二进制值也会一起编码。若 `binary_encoding_format = raw`，则不会额外执行二进制编码，即使这里设置为 `nested` 或 `all`，嵌套输出的可读性也可能下降。
* **默认值**: `nested`
* **数据类型**: String
* **引入版本**: v4.1

### big_query_profile_threshold

* 描述：用于设定大查询的阈值。当会话变量 `enable_profile` 设置为 `false` 且查询时间超过 `big_query_profile_threshold` 设定的阈值时，则会生成 Profile。

  NOTE：在 v3.1.5 至 v3.1.7 以及 v3.2.0 至 v3.2.2 中，引入了 `big_query_profile_second_threshold` 参数，用于设定大查询的阈值。而在 v3.1.8、v3.2.3 及后续版本中，此参数被 `big_query_profile_threshold` 替代，以便提供更加灵活的配置选项。
* 默认值：从 v3.3.12、v3.4.2 和 v3.5.0 开始为 `30s`。更早版本为 `0`，即不启用该功能。
* 单位：在取值中指定时间单位，例如 `30s`、`500ms` 或 `1m`。
* 类型：String
* 引入版本：v3.1

### blacklist_backup_routing

* **范围**：Session
* **描述**：在 shared-data（存算分离）模式下，若某次扫描在规划中偏好的计算节点不在本查询当前可使用的计算节点范围内（例如节点宕机或出现在主机黑名单上），则规划器需另选备份计算节点。本变量控制在该候选集合中如何挑选备份节点。`RANDOM` 在候选集中均匀随机选取。`CIRCULAR` 在按 id 排好序的节点环上、从主节点起向后寻找第一个可用候选（确定性、与旧版行为类似）。`TABLET_HASH` 对 tablet 与各候选节点计算哈希（rendezvous hashing），选取哈希值最大的节点：不可用节点上的 tablet 会均匀分散到其余节点，而同一个 tablet 在不同查询中始终落到同一个备份节点，其数据只需缓存在这一个节点上。Colocate 扫描以 Colocation Group 和分桶代替 tablet 计算哈希，同一 Group 内各表的同一分桶会选中同一个备份节点。只要各 FE 看到的候选节点相同，它们为同一 tablet 选出的备份节点也相同。导入（例如 `INSERT`）写入的 tablet 所在计算节点不可用时，同样按本变量选择备份节点。哪些节点可作为备份还受 `skip_black_list` 影响：默认会排除位于主机黑名单上的节点；`skip_black_list` 为 `true` 时，位于黑名单的节点在集群中仍属可用时，也可能被选为备份。v4.2.0 起默认值由 `CIRCULAR` 改为 `TABLET_HASH`。

* **默认值**：`TABLET_HASH`（v4.2.0 之前的版本：`CIRCULAR`）
* **类型**：String
* **合法取值**：`CIRCULAR`、`RANDOM`、`TABLET_HASH`
* **引入版本**：v4.1.1

### broadcast_mem_exceeded_penalty_factor

* **描述**: 设置广播 CPU、内存和网络成本的惩罚因子，在每个 BE/CN 的构建侧估算数据量超过广播内存阈值时生效。设置为 `1.0` 可禁用此惩罚。
* **作用域**: Session, Global
* **默认值**: `1000.0`
* **数据类型**: Double
* **有效值**: `[1.0, 1000000.0]` 范围内的有限数值。超出此范围的值、非数值、`NaN` 和无穷大均会被拒绝。
* **引入版本**：v4.2.0

支持通过 `SET`、`SET GLOBAL` 或语句级 `SET_VAR` Hint 设置。例如：

```sql
SET broadcast_mem_exceeded_penalty_factor = 10.0;
SET GLOBAL broadcast_mem_exceeded_penalty_factor = 10.0;
```

### broadcast_mem_threshold

* **描述**：设置构建侧预估大小阈值，超过此阈值时优化器会惩罚广播计划。此阈值适用于预估发送到每个 BE 的字节数。预估大小等于阈值时不会受到惩罚。此变量是优化器阈值，而非运行时内存限制。它独立于 `exec_mem_limit`；`broadcast_row_limit` 仍控制广播选择的行数检查。设置为 `0` 时，所有预估大小大于零的广播都会受到惩罚。
* **范围**：Session、Global
* **默认值**：`2147483648`（2 GiB）
* **单位**：字节
* **类型**：long
* **合法取值**：[0, 9223372036854775807]
* **引入版本**：v4.2.0

### catalog（3.2.4 及以后）

* 描述：用于指定当前会话所在的 Catalog。
* 默认值：default_catalog
* 类型：String
* 引入版本：v3.2.4

### cbo_cte_force_reuse_node_count

* **描述**: 会话级阈值，用于控制优化器对公用表表达式（CTE）的一种快捷处理。在 RelationTransformer.visitCTE 中，规划器会统计 CTE 生产者树中的节点数（cteContext.getCteNodeCount）。如果该计数大于或等于此阈值且阈值大于 0，则 transformer 强制重用该 CTE：跳过对生产者计划的内联/转换，构建一个带有预计算表达式映射（无输入）的 consume 操作符，并改用生成的列引用。这样可以在面对非常大的 CTE 生产者树时减少优化器时间，但可能以生成的物理计划不是最优为代价。将该值设置为 `0` 可禁用强制重用优化。此变量在 SessionVariable 中有 getter/setter，并按会话应用。
* **范围**: Session
* **默认值**: `2000`
* **数据类型**: int
* **引入版本**: v3.5.3

### cbo_cte_reuse

* **描述**: 控制优化器是否可以通过重用 Common Table Expression (CTE) 重写 multi-distinct 聚合查询（CBO 的 CTE‑reuse 重写）。启用时，Planner ）可能会为多列 DISTINCT、偏斜聚合或当统计信息表明 CTE 重写更高效时选择基于 CTE 的重写；此配置项也会尊重 `prefer_cte_rewrite` hint。禁用时，不允许基于 CTE 的重写，Planner 将尝试 multi-function 重写；如果查询需要 CTE（例如，多列 DISTINCT 或 multi-function 重写无法处理的函数），Planner 将抛出错误。注意：只有在 Pipeline Engine 打开时 CTE 重用才生效。
* **默认值**: `true`
* **数据类型**: Boolean
* **引入版本**: v3.2.0

### cbo_disabled_rules

* **描述**: 以逗号分隔的优化器规则名称列表，用于在当前会话中禁用规则。每个名称必须与 `RuleType` 枚举值匹配，且仅可禁用名称以 `TF_`（转换规则）或 `GP_`（组组合规则）开头的规则。该会话变量存储在 `SessionVariable`（`getCboDisabledRules` / `setCboDisabledRules`）中，并由优化器通过 `OptimizerOptions.applyDisableRuleFromSessionVariable()` 应用；该方法解析列表并清除对应的规则开关，从而在规划期间跳过这些规则。通过 SET 语句设置时，值会被校验，服务器会以明确错误信息拒绝未知名称或不以 `TF_`/`GP_` 开头的名称（例如 "Unknown rule name(s): ..." 或 "Only TF_ ... and GP_ ... can be disabled"）。在规划器运行时，未知的规则名称会被忽略并记录警告（记录为 "Ignoring unknown rule name: ... (may be from different version)"）。名称必须与枚举标识符完全匹配（区分大小写）。名称周围的空白会被修剪；空条目会被忽略。
* **作用域**: Session
* **默认值**: `""`（无被禁用规则）
* **数据类型**: String
* **引入版本**: -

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

### cbo_max_reorder_node_use_dp

* **描述**: 会话级限制，用于控制 CBO 何时包含 DP（dynamic programming，动态规划）连接重排序算法。优化器将连接输入数量（MultiJoinNode.atoms.size()）与此值比较，只有在 `multiJoinNode.getAtoms().size()` 小于等于 `cbo_max_reorder_node_use_dp` 且启用了 `cbo_enable_dp_join_reorder` 时才运行或添加 DP 重排序。用于 将 JoinReorderDP 添加到候选算法以及在将计划复制到 memo 时决定是否执行 JoinReorderDP。默认值 10 反映了一个实际性能的截止点。可通过调优该值在优化器运行时长（DP 开销较大）与对更大多表连接查询潜在计划质量之间进行权衡。该设置与 `cbo_enable_dp_join_reorder` 和贪心阈值 `cbo_max_reorder_node_use_greedy` 交互。比较为包含等号（`<=`）。
* **范围**: Session
* **默认值**: `10`
* **数据类型**: long
* **引入版本**: v3.2.0

### cbo_max_reorder_node_use_exhaustive

* **范围**: Session
* **描述**: 控制 CBO 中 Join 重排序算法选择的阈值。优化器会统计查询中的内/交叉连接节点数量；当该计数大于此值时，planner 会走基于变换（更激进）的重排序路径：强制收集 CTE 统计信息并调用 ReorderJoinRule.transform 及相关的交换律规则。 当计数小于或等于此值时，planner 应用开销较小的连接变换规则（并且在某些半/反连接情况下可能会添加 INNER_JOIN_LEFT_ASSCOM_RULE）。优化器（`SPMOptimizer`, `QueryOptimizer`）会读取此会话变量，并且可以通过 `setMaxTransformReorderJoins` 在会话级别设置。
* **默认值**: `4`
* **数据类型**: int
* **引入版本**: v3.2.0

### cbo_max_reorder_node_use_greedy

* **描述**: 在 multi-join 中，CBO 优化器会考虑使用贪婪（greedy）join-reorder 算法的最大联接输入（atoms）数量。优化器在构建候选重排序算法列表时会检查此项以及 `cbo_enable_greedy_join_reorder`：如果 `multiJoinNode.getAtoms().size()` 小于或等于此值，则会添加并执行一个 `JoinReorderGreedy` 实例。该变量在会话范围生效，影响是否尝试贪婪重排序（前提是有统计信息且启用了贪婪算法）。调整此值以控制在有大量被联接关系的查询中优化器的时间/复杂度权衡。
* **范围**: Session
* **默认值**: `16`
* **类型**: Int
* **引入版本**: v3.4.0, v3.5.0

### cbo_push_down_count_aggregate

* **描述**: 控制 `count(*)`/`count(col)` 聚合是否参与 `PushDownAggregateRule` 的下推优化，与已经支持下推的 `sum`/`max`/`min`/`hll_union`/`bitmap_union`/`percentile_union` 一样。启用（默认）时，优化器可以将 `count` 下推到 `INNER`/`CROSS` Join 一侧（仅限左侧/child-0，因为跨 Join 的 count 本质是笛卡尔积，无法通过对两侧的部分结果求和还原）上更窄的、仅按 Join key 分组的聚合，然后通过已有的 `COUNT -> SUM` rollup 逻辑重建顶层聚合；是否真正对某个查询应用下推，仍然由 `cbo_push_down_aggregate_mode` 的代价启发式规则决定，与其他可下推函数一致。当 `col` 来自 `CASE WHEN`/`IF()` 分支时，`count(col)` 不会被下推，因为对于 `count` 来说，一个从未命中的分支必须归零为 `0`（而不是像 `sum` 那样归为 `NULL`）。禁用该变量可回退到之前 `count` 始终留在 Join 之上的行为。
* **范围**: Session
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**：v4.2.0

### cbo_use_correlated_predicate_estimate

* **描述**: 用于控制优化器在估算跨多列的合取相等谓词的选择性时，是否应用考虑相关性的启发式方法。当启用（默认）时，估算器会对主多列统计或最具选择性的谓词之外的附加列的选择性应用指数衰减权重，从而减少后续谓词的乘法影响（权重：对于最多三个附加列分别为 0.5、0.25、0.125）。当禁用时，不应用衰减（decay factor = 1），估算器会对这些列使用完整选择性相乘（更强的独立性假设）。StatisticsEstimateUtils.estimateConjunctiveEqualitySelectivity 会检查此标志，以在多列统计路径和回退路径中选择衰减因子，从而影响 CBO 使用的基数估算。
* **范围**: Session
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: v3.5.0

### cbo_variant_path_rewrite

* 描述：查询 Iceberg 表时，优化器是否将使用常量路径的 VARIANT 路径函数（例如 `get_variant_int(v, '$.a.b')`）改写为直接读取子字段（`v.a.b`），使这些读取可以利用 Shredded VARIANT 列的子字段裁剪和谓词下推。仅改写只由对象字段名组成的路径。
* 默认值：false
* 类型：Boolean
* 引入版本：v4.2.0

### character_set_database（global）

* 描述：StarRocks 数据库支持的字符集，当前仅支持 UTF8 编码（`utf8`）。
* 默认值：utf8
* 类型：String

### collation_server

* **范围**: Session
* **描述**: 会话级别的服务器校对名，由 FE 用于为该会话呈现兼容 MySQL 的校对行为。该变量设置 FE 向客户端报告并与 `character_set_server` / `collation_connection` / `collation_database` 关联的默认校对标识符（例如 `utf8_general_ci`）。它会以会话变量 JSON 的形式持久化（参见 SessionVariable#getJsonString / replayFromJson），并通过变量管理器暴露（`@VarAttr(name = COLLATION_SERVER)`），因此会出现在 SHOW VARIABLES 中并且可以按会话更改。该值以普通 String 存储在 SessionVariable 中，通常保存标准的 MySQL 校对名（例如 `utf8_general_ci`、`utf8mb4_unicode_ci`）；代码在此处不强制固定枚举或额外校验，因此实际行为取决于下游解释校对名称以用于比较、排序和其他与校对相关操作的组件。
* **默认值**: `utf8_general_ci`
* **类型**: String
* **引入版本**: `v3.2.0`

### computation_fragment_scheduling_policy

* **作用域**: Session
* **描述**: 控制用于为 computation fragments 选择执行实例的调度策略。有效值（不区分大小写）有：
  * `compute_nodes_only` — 仅在 compute nodes 上调度 fragments（默认）。
  * `all_nodes` — 允许在 compute nodes 和传统 backend nodes 上调度。
  该变量由枚举 `SessionVariableConstants.ComputationFragmentSchedulingPolicy` 支持。设置时，会将值上调为大写并与枚举校验；无效值会导致错误（通过 API 设置时抛出 `IllegalArgumentException`，在 SET 语句中使用时抛出 `SemanticException`）。getter 返回相应的枚举值，如果未设置或无法识别则回退到 `COMPUTE_NODES_ONLY`。此设置影响 FE 在规划/部署时如何选择 fragment 放置的目标节点。
* **默认值**: `COMPUTE_NODES_ONLY`
* **数据类型**: String
* **引入版本**: v3.2.7

### connector_io_tasks_per_scan_operator

* 描述：外表查询时每个 Scan 算子能同时下发的 I/O 任务的最大数量。目前外表查询时会使用自适应算法来调整并发 I/O 任务的数量，通过 `enable_connector_adaptive_io_tasks` 开关来控制，默认打开。
* 默认值：16
* 类型：Int
* 引入版本：v2.5

### connector_scan_use_query_mem_ratio

* 描述：外表查询时 Scan 算子最多可以使用的内存占查询内存上限的比例。I/O 任务在读取文件之前，会按照估算的内存用量预留内存。如果预留失败，该 I/O 任务会等待其他 I/O 任务释放内存。对于 Parquet、ORC 的 Native Reader 以及 Paimon 的 Native Reader，无论变量 `enable_connector_adaptive_io_tasks` 是否开启，该限制都生效。对于其他 Reader，仅在该变量为 `true` 时生效。设置为 `0` 表示关闭该检查，此时 I/O 任务的并发数按照整个查询的内存上限计算。
* 默认值：0.3
* 类型：Double
* 引入版本：v2.5

### connector_sink_compression_codec

* 描述：用于指定写入 Hive 表或 Iceberg 表时以及使用 Files() 导出数据时的压缩算法。有效值：`uncompressed`、`snappy`、`lz4`、`zstd`、`gzip`。该参数只在以下情况生效：
  * Hive 表中未指定 `compression_codec` 属性。
  * Iceberg 表中未包含`write.parquet.compression-codec` 属性。
  * `INSERT INTO FILES` 时未设置 `compression` 属性。
* 默认值：uncompressed
* 类型：String
* 引入版本：v3.2.3

### connector_sink_shuffle_mode

* 描述：向 Iceberg 或 Hive 分区表写入数据前，是否按分区列对数据进行 Shuffle。Shuffle 后，每个分区的数据只由一个节点写入，从而生成更少、更大的文件。v4.2.0 起，该变量同样适用于 Hive 表。有效值：
  * `force`：始终 Shuffle。
  * `auto`：当预估写入的分区数不少于 500，或不少于 BE 和 CN 节点数的两倍时 Shuffle。
  * `never`：从不 Shuffle。
* 默认值：auto
* 类型：String
* 引入版本：v4.0.5

### connector_sink_sort_scope

* 描述：写入 Iceberg 表时，按表的排序键对数据排序的范围。仅对设置了排序键的 Iceberg 表生效。有效值：
  * `none`：不排序。
  * `file`：在每个文件内排序。不同文件的排序键范围互相重叠，因此按排序键过滤时无法跳过文件。
  * `host`：每个节点对自己写入的全部数据排序，只使用 identity 转换的排序字段。同一个 writer 写入的文件之间几乎不重叠，因此按排序键过滤时可以跳过许多文件。不同节点，或同一节点的不同 writer 写入的文件仍可能重叠。CPU 和内存开销高于 `file`。
* 默认值：file
* 类型：String
* 引入版本：v4.0.6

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

### default_tmp_storage_engine

* **描述**: 会话变量，用于控制临时表的默认存储引擎（包括显式的 `CREATE TEMPORARY TABLE` 以及引擎创建的内部/隐式临时表）。在 `SessionVariable.java` 中以 `@VariableMgr.VarAttr` 注解声明，主要用于 MySQL 8.0 的兼容性，以便期望 MySQL 行为的客户端和工具可以在每个会话级别查看或更改临时表引擎。更改此值会影响在不同引擎下（例如基于内存 vs 基于磁盘的引擎）如何在存储层上存放/管理临时表数据。
* **范围**: Session
* **默认值**: `InnoDB`
* **类型**: String
* **引入版本**: v3.4.2, v3.5.0

### default_view_sql_security

* **描述**: 创建视图时，如果 `CREATE VIEW` 语句未显式指定 `SECURITY` 子句，则使用该变量作为默认的 SQL SECURITY 特性。`NONE`（等价于显式的 `SECURITY NONE` 子句）表示查询视图时只需要执行者拥有该视图本身的 `SELECT` 权限，不会针对执行者校验视图所引用的表的权限；`INVOKER`（等价于 `SECURITY INVOKER`）表示执行者还必须拥有视图所引用的表的 `SELECT` 权限。语句中显式指定的 `SECURITY NONE` 或 `SECURITY INVOKER` 子句始终优先于该变量。该变量仅影响 `CREATE VIEW`，不影响 `ALTER VIEW`。
* **范围**: Session
* **默认值**: `NONE`
* **类型**: String
* **取值范围**: `NONE`, `INVOKER`
* **引入版本**: v4.2.0

### disable_colocate_join

* 描述：控制是否启用 Colocate Join 功能。默认值为 false，表示启用该功能。true 表示禁用该功能。当该功能被禁用后，查询规划将不会尝试执行 Colocate Join。
* 默认值：false

### disable_join_reorder

* **范围**: Session
* **描述**: 控制基于代价的优化器是否执行连接重排序。当 `false`（默认）时，优化器可能在新规划路径的逻辑优化阶段应用连接重排序转换（例如 `ReorderJoinRule`、join transformation 和 outer-join transformation 规则），这些路径见于 `SPMOptimizer` 和 `QueryOptimizer`。当为 `true` 时，会跳过连接重排序及相关的外连接重排序规则，阻止优化器改变连接顺序。此选项有助于减少优化时间、获得稳定/可复现的连接顺序，或规避 CBO 重排序产生次优计划的情况。此设置会与其他 CBO/会话控制项交互，例如 `cbo_max_reorder_node`、`cbo_max_reorder_node_use_exhaustive` 和 `enable_outer_join_reorder`。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### disable_spill_to_local_disk

* **描述**: 当会话中设置为 `true` 时，FE 将指示 BE 禁用本地磁盘落盘（spilling to local disk），并改为依赖远程存储落盘（如果配置了远程溢写）。该标志仅在 `enable_spill` 为 `true`、`enable_spill_to_remote_storage` 为 `true` 且 FE 提供并找到有效的 `spill_storage_volume` 时才有意义。如果未配置远程溢写或无法解析所命名的存储卷，则此设置无效。谨慎使用：禁用本地磁盘落盘可能会增加网络 I/O 和延迟，并要求远程存储具有可靠性和良好性能。
* **范围**: Session
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.3.0, v3.4.0, v3.5.0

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

### dynamic_partition_prune_limit

* 描述：BE 侧动态分区裁剪中单个分区的分区键取值数上限。FE 会将每个分区的分区列取值范围发送给 BE，以便 BE 在执行过程中裁剪分区。如果某个分区覆盖的分区键取值数超过该上限，FE 不会发送该分区的取值范围，BE 也不会对该分区进行动态裁剪。
* 默认值：4096
* 类型：Int
* 引入版本：v4.1.1

### enable_adaptive_sink_dop

* 描述：是否开启导入自适应并行度。开启后 INSERT INTO 和 Broker Load 自动设置导入并行度，保持和 `pipeline_dop` 一致。默认行为因版本而异：
  * v4.2.0 之后的版本：默认值为 `true`。如果集群持久化的元数据中已保存该变量的值，则保留该值。例如，从 v2.4 及更早版本升级上来的集群保持 `false`。执行 `SET enable_adaptive_sink_dop = DEFAULT` 或 `SET GLOBAL enable_adaptive_sink_dop = DEFAULT` 会将该变量设为 `true`，即使集群当前的值为 `false`。
  * v4.2.0 及更早版本：默认值为 `false`，但新部署的集群会在首次启动时将该变量的全局值设为 `true`。从 v2.4 及更早版本升级上来的集群保持 `false`。
* 默认值：true（v4.2.0 及更早版本：false）
* 引入版本：v2.5

### enable_bounded_force_preaggregation

* 描述：`force_preaggregation` 模式下的流式预聚合，在哈希表超过 128 MB 且聚合效果差、或 BE 内存紧张时，是否可以把已经部分聚合的结果发往下游并重新建立哈希表。设为 `false` 时，哈希表会一直增长到预聚合结束，分组键分散时可能导致 BE 内存不足。
* 默认值：true
* 数据类型：Boolean
* 引入版本：-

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

### enable_datacache_async_populate_mode

* 描述：是否使用异步方式进行 Data Cache 填充。系统默认使用同步方式进行填充，即在查询数据时同步填充进行缓存填充。
* 默认值：false
* 引入版本：v3.2.7

### enable_datacache_io_adaptor

* 描述：是否开启 Data Cache I/O 自适应开关。`true` 表示开启。开启后，系统会根据当前磁盘 I/O 负载自动将一部分缓存请求路由到远端存储来减少磁盘压力。
* 默认值：true
* 引入版本：v3.3.0

### enable_datacache_sharing

- 描述：是否启用 Cache Sharing。设置为 `true` 可启用该功能。Cache Sharing 能够在本地缓存未命中时通过网络访问其他节点上的缓存数据，这有助于减少集群扩展过程中缓存失效造成的性能抖动。只有当 FE 参数 `enable_trace_historical_node` 设置为 `true` 时，此变量才会生效。
- 默认值：true
- 引入版本：v3.5.1

### enable_decimal_cast_precision_check

* 描述：显式 `CAST` 为 `DECIMAL(p, s)` 时是否检查精度 `p`。启用时，位数超过 `p`、但 DECIMAL 的存储类型仍能容纳的值会转换为 NULL，与超出存储类型范围的值相同；在 SQL 模式 `ERROR_IF_OVERFLOW` 下则报溢出错误。显式 CAST 中 ARRAY、MAP 或 STRUCT 内的 DECIMAL 元素同样适用。例如 `CAST('99999' AS DECIMAL(3, 0))` 和 `CAST(1234567.89 AS DECIMAL(5, 2))` 都返回 NULL。INSERT 或导入时为匹配目标列而加入的隐式转换不受影响：位数过多的值仍然无法通过该列的范围检查。设置为 `false` 时与以前一样只检查存储类型的范围，此时这类 CAST 原样返回该值。
* 默认值：true
* 类型：Boolean
* 引入版本：-

### enable_delta_lake_function_predicate_pruning

* 描述：对 Delta Lake 表列取函数后的谓词，是否用于跳过数据文件。StarRocks 会把这类谓词转换为该列本身的条件，例如把 `year(dt) = 2024` 转换为 `dt >= '2024-01-01' AND dt < '2025-01-01'`，从而通过分区值和文件列统计信息跳过文件，并通过 Parquet row group 的列统计信息跳过 row group。适用于 `enable_iceberg_function_predicate_pruning` 中列出的字符串函数及日期或日期时间列上的函数。原谓词仍会对数据行求值。设置为 `false` 时按原方式规划这类查询，例如用于对比结果。
* 默认值：true
* 引入版本：v4.2.1

### enable_distinct_agg_over_window

* **描述**: 控制优化器重写，将带有 WINDOW 子句的 DISTINCT 聚合调用转换为等价的基于 join 的计划。启用时（`true`，默认值），QueryOptimizer.invoke convertDistinctAggOverWindowToNullSafeEqualJoin 将会：
  * 检测包含 LogicalWindowOperator 的查询，
  * 运行投影合并（project-merge）重写，并推导逻辑属性，
  * 应用 DistinctAggregationOverWindowRule 将 DISTINCT-OVER-WINDOW 模式转换为 null-safe 等值连接（改变计划形状以便进一步下推和聚合优化），
  * 然后运行 SeparateProjectRule 并重新推导属性。
  禁用时（`false`），优化器跳过此转换，保留窗口上的 DISTINCT 聚合不变。该设置是会话级的，仅影响优化器重写阶段（参见 QueryOptimizer.convertDistinctAggOverWindowToNullSafeEqualJoin）。
* **默认值**: `true`
* **类型**: boolean
* **引入版本**: -

### enable_distinct_column_bucketization

* 描述：是否在 group-by-count-distinct 查询中开启对 count distinct 列的分桶优化。在类似 `select a, count(distinct b) from t group by a;` 的查询中，如果 group by 列 a 为低基数列，count distinct 列 b 为高基数列且发生严重数据倾斜时，会引发查询性能瓶颈。可以通过对 count distinct 列进行分桶来平衡数据，规避数据倾斜。

  该变量需要与 `count_distinct_column_buckets` 配合使用。

  您也可以通过添加 `skew` hint 来开启 count distinct 列的分桶优化，例如 `select a,count(distinct [skew] b) from t group by a;`。
* 默认值：false，表示不开启。
* 引入版本：v2.5

### enable_exchange_sink_buffer_flush

* 描述：是否限制 Exchange Sink 在 Shuffle 时用于缓存待发送数据的内存。Exchange Sink 会为每个目标 Pipeline Driver 保留一个未填满的 Chunk，通常在 Chunk 填满后才发送；当该变量为 `true` 且一个 Driver 的这些 Chunk 占用的内存超过 BE 配置项 `exchange_sink_buffer_flush_threshold_bytes` 时，会立即发送。设置为 `false` 可在当前会话中恢复之前的行为。
* 默认值：true
* 引入版本：v4.2.0

### enable_fluss_function_predicate_pruning

* 描述：Fluss 表分区列上不是简单比较的谓词，是否用于裁剪分区。对日期或日期时间分区列取函数后的谓词，会转换为该列本身的条件，例如把 `year(dt) = 2024` 转换为 `dt >= '2024-01-01' AND dt < '2025-01-01'`。其他只引用分区列的确定性谓词，例如 `substr(category, 1, 1) = 'p'` 或 `concat(y, m, d) = '20260901'`，会代入每个分区的值求值，只有确定不满足时才跳过该分区。原谓词仍会对数据行求值。设置为 `false` 时按原方式规划这类查询，例如用于对比结果。
* 默认值：true
* 引入版本：v26.3

### enable_force_rule_based_mv_rewrite

* 描述：在优化器的 RBO（rule-based optimization）阶段是否针对多表查询启用查询改写。启用此功能将提高查询改写的鲁棒性。但如果查询未命中物化视图，则会增加优化耗时。
* 默认值：true
* 引入版本：v3.3

### enable_gather_fragment_child_affinity

* 描述：是否将 Gather Fragment（`DataPartition = UNPARTITIONED` 的单实例结果 Fragment）调度到其子 Fragment 已使用的 BE 上，而不是通过全局轮询（round-robin）从所有 BE 中选择。在使用 `labels.location` 的存算一体集群中，开启后 Gather Fragment 不会被调度到查询其他部分未使用的 BE 上。但该参数本身并不保证标签隔离：如果查询的任一其他 Fragment 运行在标签范围外，Gather Fragment 也可能运行在该处。已知情况包括：扫描外部 Catalog 表（如 Hive 或 Iceberg）、`choose_execute_instances_mode` 不为 `LOCALITY`、`prefer_compute_node=true`，以及存在分桶裁剪的 Right/Full Bucket Shuffle Join。如果 Gather Fragment 没有子 Fragment 实例，则回退到轮询方式。
* 默认值：false
* 引入版本：v4.2

### enable_gin_filter

* 描述：查询时是否使用[全文倒排索引](../table_design/indexes/inverted_index.md)。
* 默认值：true
* 引入版本：v3.3.0

### enable_global_late_materialization

* 描述：是否启用全局延迟物化。启用后，对于带 LIMIT 的查询（例如 `ORDER BY ... LIMIT`），StarRocks 先只读取生成结果行所需的列，在应用 LIMIT 之后，只为剩余的行读取其他列。当查询从大表中返回少量行时，可以减少读取的数据量。v4.2.0 起默认值由 `false` 改为 `true`。
* 默认值：true（v4.2.0 之前的版本：false）
* 类型：Boolean
* 引入版本：v4.1.0

### enable_global_late_materialization_cost_based

* 描述：全局延迟物化是否基于代价决定是否生效。启用后，全局延迟物化仅对包含 `ORDER BY ... LIMIT` 或在 Join 之上有 LIMIT 的查询生效，并且仅对预估被延迟的列大于其新增的行 ID 列的扫描生效。关闭后，全局延迟物化可以对任何带 LIMIT 的查询生效。仅当 `enable_global_late_materialization` 为 `true` 时生效。
* 默认值：true
* 类型：Boolean
* 引入版本：v4.2.0

### enable_global_runtime_filter

* 描述：Global runtime filter 开关。Runtime Filter（简称 RF）在运行时对数据进行过滤，过滤通常发生在 Join 阶段。当多表进行 Join 时，往往伴随着谓词下推等优化手段进行数据过滤，以减少 Join 表的数据扫描以及 shuffle 等阶段产生的 IO，从而提升查询性能。StarRocks 中有两种 RF，分别是 Local RF 和 Global RF。Local RF 应用于 Broadcast Hash Join 场景。Global RF 应用于 Shuffle Join 场景。
* 默认值 `true`，表示打开 global runtime filter 开关。关闭该开关后, 不生成 Global RF, 但是依然会生成 Local RF。

### enable_group_by_compressed_key

* 描述：是否利用准确的统计信息来压缩 GROUP BY Key 列。有效值：`true` 和 `false`。
* 默认值：true
* 引入版本：v4.0

### enable_group_execution

* 描述：Colocate Group Execution 是一种利用物理数据分区的执行模式，其中固定数量的线程依次处理各自的数据范围，以增强局部性和吞吐量。该模式可降低内存使用量。
* 默认值：true
* 引入版本：v3.3

### enable_group_level_query_queue (global)

* 描述：是否开启资源组粒度的[查询队列](../administration/management/resource_management/query_queues.md)。
* 默认值：false，表示不开启。
* 引入版本：v3.1.4

### enable_hive_function_predicate_pruning

* 描述：对 Hive 或 Hudi 表日期或日期时间列取函数后的谓词，是否用于裁剪分区。StarRocks 会把这类谓词转换为该列本身的条件，例如把 `year(dt) = 2024` 转换为 `dt >= '2024-01-01' AND dt < '2025-01-01'`，从而在分区列上裁剪分区，并通过 row group 的列统计信息跳过 row group。适用于 `enable_iceberg_function_predicate_pruning` 中列出的日期和时间函数。其他只引用分区列的确定性谓词，例如 `concat(y, m, d) = '20260901'` 或 `p % 2 = 0`，会代入每个分区的值求值，只有确定不满足时才跳过该分区。原谓词仍会对数据行求值。设置为 `false` 时按原方式规划这类查询，例如用于对比结果。
* 默认值：true
* 引入版本：v4.2.1

### enable_iceberg_eq_delete_runtime_filter_pruning

* 描述：是否允许 Runtime Filter 跳过 Iceberg 表的 Equality Delete 文件。仅当表从未变更过分区规格（Partition Spec），且每个分区字段都是查询所读取的 INT、DATE 或 STRING 列的 identity 转换时生效。此时，Join 在这些列上生成的 Runtime Filter 会跳过被其过滤掉的分区的 Equality Delete 文件。设置为 `false` 时会应用所有 Equality Delete 文件，例如查询报错且错误信息中提到该变量时。
* 默认值：true
* 引入版本：v4.1.8

### enable_iceberg_function_predicate_pruning

* 描述：对 Iceberg 表列取函数后的谓词，是否用于跳过数据文件。StarRocks 会把这类谓词转换为该列本身的条件，例如把 `year(dt) = 2024` 转换为 `dt >= '2024-01-01' AND dt < '2025-01-01'`，从而通过该列的任意分区转换（`year`、`month`、`day`、`hour`、`truncate`）以及文件列统计信息跳过文件。适用于 `year()`、`to_date()`、`date()`、`date_trunc()`、使用 `'%Y-%m'` 等补零格式的 `date_format()`、`datediff()`、`weeks_add()`/`hours_add()`/`minutes_add()`/`seconds_add()` 及对应的 `_sub` 形式、`year() = ... AND month()/quarter() = ...`、做等值比较的 `left()`/`substr(s, 1, n)`，以及 `starts_with()`。对于 Iceberg 文件裁剪，还支持将 INT 或 BIGINT 列上的 `CAST(from_unixtime(column) AS DATETIME)` 与 DATETIME 常量进行 `=`、`<`、`<=`、`>` 或 `>=` 比较，但要求会话时区具有固定偏移量，例如 UTC 或 `+05:30`。具有历史偏移变化的命名时区、输入类型转换及带格式或时区参数的重载仍使用行级过滤。原谓词仍会对数据行求值。设置为 `false` 时按原方式规划这类查询，例如用于对比结果。
* 默认值：true
* 引入版本：v4.2.1

### enable_iceberg_metadata_count

* **范围**: Session
* **描述**: 已废弃，设置后不生效。保留该变量仅为了让已有的 `SET` 语句仍能执行成功。Iceberg 扫描总是只从表级元数据计算行数，在规划查询时不读取 snapshot 的 manifest entry。计数使用 FE 在后台为最新 snapshot 构建的分区汇总（见 FE 参数 `connector_metadata_summary_*`）；汇总就绪前使用 snapshot 的 manifest list。每个分区谓词要么由计数应用（每个分区或 manifest 都被整体保留、整体排除，或者对分区源列上的范围谓词部分保留并按范围估算），要么计数完全不使用它，交给优化器估算。在分区汇总上计数时扣除存活数据文件的 deletion vector；position delete 和 equality delete 文件不扣除。列的值分布来自 ANALYZE 统计信息；没有 ANALYZE 时只使用表版本记录的 NDV（identity 分区值、Puffin NDV）。增量读和带 LIMIT 的扫描不使用该计数；它们以及计数无法回答的扫描使用 ANALYZE 统计信息，没有则使用 manifest list 的行数。
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: -

### enable_iceberg_parallel_scan_planning

* **范围**: Session
* **描述**: 一条查询包含多个 Iceberg 扫描时，是否在向 BE 下发第一批 scan range 之前，同时启动所有扫描的文件规划。关闭时，每个扫描轮到自己时才开始规划文件，各扫描的规划时间会累加。带 equality delete 文件的表的扫描，以及不分批下发 scan range 的扫描，不受影响。
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: -

### enable_iceberg_write_distribution_mode

* **范围**: Session
* **描述**: Iceberg 表的属性 `write.distribution-mode` 为 `range` 时，INSERT 是否遵循该属性。如果表的排序字段全部使用 identity 转换，且 `connector_sink_sort_scope` 为 `file`，INSERT 会按 `connector_sink_sort_scope` 为 `host` 的方式写入。如果 `connector_sink_shuffle_mode` 同时为 `auto`，还会按分区列对数据进行 Shuffle，除非预估只写入一个分区。带 LIMIT 子句的 INSERT 不受影响。与只在文件内排序相比，写入会使用更多 CPU 和内存，写分区表时耗时可能更长。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: -

### enable_incremental_mv

* **描述**: 会话变量，用于控制服务器是否会为使用增量刷新（incremental refresh）的物化视图规划并保留内存中的计划。当启用时，对于刷新方案为增量刷新的物化视图创建语句，系统会为视图查询构建逻辑和物理计划并设置会话的 `enableMVPlanner` 标志（`setMVPlanner(true)`）。禁用时，增量刷新物化视图的规划将被跳过。
* **范围**: Session（每连接）
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_insert_partial_update

* **描述**：是否为主键表的 INSERT 语句启用部分更新（Partial Update）。当设置为 `true`（默认）时，如果 INSERT 语句只指定了部分列（少于表中所有非生成列），系统会执行部分更新，即仅更新指定列，并保留其他列的现有值。当设置为 `false` 时，系统会对未指定的列使用默认值，而不是保留已有值。此功能特别适用于对主键表的特定列进行更新，而不影响其他列的值。自 v4.2.1 起，如果目标分区从未有任何事务提交过数据，就不存在需要保留的已有值，此时 INSERT 会作为普通插入执行，未指定的列填充默认值，跳过部分更新的处理。这只在未指定的列都能这样填充（可为空或有默认值，且不是 AUTO_INCREMENT 列）时生效，INSERT OVERWRITE 和显式事务（`BEGIN ... COMMIT`）内的 INSERT 不适用，仍按部分更新执行。如果有其他写入抢先提交到了这些分区，该 INSERT 会自动重新规划并按部分更新再执行一次。
* **默认值**：true
* **引入版本**：v3.3.20、v3.4.9、v3.5.8、v4.0.2

### enable_insert_strict

* 描述：是否在使用 INSERT from FILES() 导入数据时启用严格模式。有效值：`true` 和 `false`（默认值）。启用严格模式时，系统仅导入合格的数据行，过滤掉不合格的行，并返回不合格行的详细信息。更多信息请参见 [严格模式](../loading/strict_mode.md)。在早于 v3.4.0 的版本中，当 `enable_insert_strict` 设置为 `true` 时，INSERT 作业会在出现不合格行时失败。
* 默认值：true

### max_unknown_string_meta_length (global)

* 描述：当字符串列的最大长度未知时用于元数据的回退长度。如果客户端依赖该元数据且报告的长度小于真实值，部分 BI 工具可能返回空值或截断。小于等于 0 时回退为 `64`；有效范围为 `1` ~ `1048576`。
* 默认值：64
* 数据类型：Int
* 引入版本：v3.5.16、v4.0.9

### enable_reduce_cast_varchar_length_inheritance (global)

* 描述：当 `ReduceCastRule` 消除同类型的 `VARCHAR -> VARCHAR` cast 时，是否保留目标 `VARCHAR(N)` 的长度信息。开启后，可使 `CAST(col AS VARCHAR(N))` 这类语句在 prepare 和 execute 阶段返回一致的结果集元数据。
* 默认值：false
* 数据类型：Boolean
* 引入版本：v3.5.16、v4.0.9

### enable_reduce_cast_varchar_expr_sync_type (global)

* 描述：当 `ReduceCastRule` 消除同类型的 `VARCHAR -> VARCHAR` cast 后，是否将复用的 planner `Expr` 的 `type` 和 `originType` 同步为改写后的 `VARCHAR(N)` 类型。
* 默认值：true
* 数据类型：Boolean
* 引入版本：v3.5.16、v4.0.9

### enable_lake_prepared_physical_split_scan

* 描述：是否为存算分离集群中的云原生表开启 Prepared Physical Split Scan。开启后，每个 Segment 只裁剪一次，并在同一 Tablet 的各 Split 子任务间共享裁剪后的读取状态，可加速大 Tablet 或数据倾斜 Tablet 的扫描。该优化按 Scan 节点决定是否生效，且要求表为云原生表并且未开启 Query Cache。仅在存算分离集群中生效。
* 默认值：false
* 类型：Boolean
* 引入版本：v4.2

### lake_tablet_internal_parallel_skew_split_ratio

* 描述：数据倾斜阈值。在 Prepared Physical Split Scan 下，即使 Scan Range 数量已达到 Pipeline DOP，仍可据此将单个超大 Lake Tablet 拆分。当某个 Tablet 的行数超过本比值乘以每 Driver 的理想份额（总行数除以有效 DOP）时，该 Tablet 被视为倾斜的长尾 Tablet 并被拆分。值越大，越需要更极端的倾斜才会拆分；值越小，越倾向于拆分。必须为正且有限的数值。仅对开启 `enable_lake_prepared_physical_split_scan` 的扫描生效，且仅在存算分离集群中生效。
* 默认值：1.5
* 类型：Double
* 引入版本：v4.2

### enable_lake_prepared_split_on_dup_table_scan

* 描述：对于在同一查询中被两个及以上 Scan 算子扫描的云原生（lake）表（例如自连接，或被多次引用的表），是否允许对其使用 Prepared Physical Split Scan。默认值为 `false`，此时这类重复扫描回退为普通扫描，因为该优化按 Scan 复用的 Prepared 读取状态在同一张表的多个兄弟 Scan 之间共享是不安全的。设为 `true` 可让这些扫描重新启用该优化。仅对开启 `enable_lake_prepared_physical_split_scan` 的扫描生效，且仅在存算分离集群中生效。
* 默认值：false
* 类型：Boolean
* 引入版本：v4.2

### enable_lake_tablet_internal_parallel

* 描述：是否开启存算分离集群内云原生表的 Tablet 并行 Scan.
* 默认值：true
* 类型：Boolean
* 引入版本：v3.3.0

### enable_list_partition_expression_pruning

* 描述：对使用 List 分区的 StarRocks 内表，分区列表达式上的谓词是否用于裁剪分区。只引用分区列的确定性谓词，例如 `concat(y, m) = '202609'` 或 `p % 2 = 0`，会代入每个分区的值求值，只有确定不满足时才跳过该分区。如果分区在所引用的列上包含多个值，则不会跳过该分区。原谓词仍会对数据行求值。设置为 `false` 时按原方式规划这类查询，例如用于对比结果。
* 默认值：true
* 引入版本：v26.3

### enable_load_profile

* **作用域**: Session
* **描述**: 启用后，FE 会请求收集 load 作业的运行时 profile，load 协调器将在 load 完成后收集/导出该 profile。对于 stream load，FE 会设置 `TQueryOptions.enable_profile = true` 并将 `load_profile_collect_second`（来自 `stream_load_profile_collect_threshold_second`）传递给 backends；协调器随后有条件地调用 profile 收集（参见 StreamLoadTask.collectProfile()）。实际行为是此会话变量与目标表上的表级属性 `enable_load_profile` 的逻辑 OR；采集还受 `load_profile_collect_interval_second`（FE 端采样间隔）的限制以避免频繁采集。会话标志通过 `SessionVariable.isEnableLoadProfile()` 读取，并且可以通过 `setEnableLoadProfile(...)` 按连接设置。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_local_shuffle_agg

* **描述**: 控制 planner 和 cost model 是否可以生成使用本地 shuffle 的单阶段局部聚合计划（Scan -> LocalShuffle -> OnePhaseAgg），而不是两阶段/全局 shuffle 聚合。启用时（默认），优化器和成本模型会：
  - 允许在单 backend+compute-node 集群中将 Scan 与 Global Agg 之间的 SHUFFLE exchange 替换为本地 shuffle + 单阶段聚合（参见 `PruneShuffleDistributionNodeRule` 和 `EnforceAndCostTask`），
  - 在该单节点场景下让成本模型忽略 SHUFFLE 的网络成本以偏好单阶段计划（`CostModel`）。
  仅在 `enable_pipeline_engine` 启用且集群为单个 backend+compute 节点时考虑替换。规划器在不安全的情况下仍会拒绝本地 shuffle 转换（例如 DISTINCT 聚合、检测到的数据倾斜、缺失/未知的列统计、多输入算子如 joins 或其他语义限制）。某些代码路径（INSERT/UPDATE/DELETE 的 planner 和 MaterializedViewOptimizer）会临时禁用该会话标志，因为非查询的 sink 或某些重写需要按 driver 分配扫描，而本地 shuffle 无法使用这种分配。
* **范围**: Session
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_low_cardinality_optimize_for_union_all

* 描述：是否对 UNION ALL 应用低基数优化。启用后，StarRocks 会合并 UNION ALL 各输入中低基数字符串列的全局字典，使 UNION ALL 的输出列保持字典编码。如果合并后的字典超过 FE 配置项 `low_cardinality_threshold` 设置的阈值，则不合并。
* 默认值：true
* 类型：Boolean
* 引入版本：v4.2.0

### enable_materialized_view_agg_pushdown_rewrite

* 描述：是否为物化视图查询改写启用聚合函数下推。如果设置为 `true`，聚合函数将在查询执行期间下推至 Scan Operator，并在执行 Join Operator 之前被物化视图改写。此举可以缓解 Join 操作导致的数据膨胀，从而提高查询性能。有关此功能的具体场景和限制的详细信息，请参见 [聚合函数下推](../using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views.md#聚合下推)。
* 默认值：false
* 引入版本：v3.3.0

### enable_materialized_view_for_insert

* 描述：是否允许 StarRocks 改写 INSERT INTO SELECT 语句中的查询。
* 默认值：false，即默认关闭该场景下的物化视图查询改写。
* 引入版本：v2.5.18, v3.0.9, v3.1.7, v3.2.2

### enable_materialized_view_text_match_rewrite

* 描述：是否启用基于文本的物化视图改写。当此项设置为 `true` 时，优化器将查询与现有的物化视图进行比较。如果物化视图定义的抽象语法树与查询或其子查询的抽象语法树匹配，则会对查询进行改写。
* 默认值：true
* 引入版本：v3.2.5，v3.3.0

### enable_materialized_view_union_rewrite

* 描述：是否启用物化视图 UNION 改写。如果此项设置为 true，则系统在物化视图的谓词不能满足查询的谓词时，会尝试使用 UNION ALL 来补偿谓词。
* 默认值：true
* 引入版本：v2.5.20，v3.1.9，v3.2.7，v3.3.0

### enable_metadata_profile

* 描述：是否为 Iceberg Catalog 的元数据收集查询开启 Profile。
* 默认值：true
* 引入版本：v3.3.3

### enable_multicolumn_global_runtime_filter

* 描述：多列 Global runtime filter 开关。默认值为 false，表示关闭该开关。

  对于 Broadcast 和 Replicated Join 类型之外的其他 Join，当 Join 的等值条件有多个的情况下：
  * 如果该选项关闭: 则只会产生 Local RF。
  * 如果该选项打开, 则会生成 multi-part GRF, 并且该 GRF 需要携带 multi-column 作为 partition-by 表达式.

* 默认值：false

### enable_mv_planner

* **范围**: Session
* **描述**: 启用后，为当前 Session 激活 Materialized View (MV) planner 模式。在此模式下，优化器将：
  - 使用物化视图专用规则集，替代常规的 Join 实现规则。
  - 允许流（stream）实现规则生效。
  - 在逻辑计划转换过程中改变 Scan/Operator 的构造（例如，当启用 MV planner 时，RelationTransformer 会为原生表/物化视图选择 `LogicalBinlogScanOperator`）。
  - 禁用或绕过一些标准转换（例如，当 MV planner 开启时，`SplitMultiPhaseAggRule.check` 返回 false）。
  Materialized view 规划代码（MaterializedViewAnalyzer）在 MV 规划工作前后会设置该标志（在规划前设为 true，之后重置为 false），因此主要用于 MV 计划生成和测试。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_not_in_subquery_ignore_null

* **范围**: Session
* **描述**: 在 `WHERE <expr> NOT IN (<subquery>)` 中是否忽略 `NULL`。默认情况下，`NOT IN` 遵循 SQL 标准：与 `NULL` 比较的结果是未知，因此当某行的值或子查询返回的值为 `NULL`，并且参与比较的其他列没有不相等时，该行会被过滤。设置为 `true` 后，`NULL` 与任何值都不相等：子查询返回的 `NULL` 会被忽略，值为 `NULL` 的行会被返回。例如，对于 `1 NOT IN (2, NULL)`（其中的值由子查询返回），默认会过滤该行，设置为 `true` 后会保留该行。此时查询按普通的 Left Anti Join 执行，可以使用 Shuffle Join，而不是只能使用 Broadcast Join，因此当子查询返回的行数较多时，查询可能会快很多。**如果数据中有 `NULL`，查询结果会发生变化。** 该变量仅对作为 `WHERE` 子句合取条件（以 `AND` 连接）的 `NOT IN` 子查询生效，对 `SELECT` 列表或 `OR` 中的 `NOT IN`，以及 `NOT IN` 值列表不生效。异步物化视图不使用该变量的会话值和全局值，需要在创建物化视图时设置属性 `session.enable_not_in_subquery_ignore_null`，创建后不能修改该属性。如果查询的设置与包含此类 `NOT IN` 的物化视图不同，则不会用该物化视图改写查询。
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: -

### enable_paimon_function_predicate_pruning

* 描述：对 Paimon 表列取函数后的谓词，是否用于裁剪数据。对日期或日期时间列取函数、或对字符串列取前缀函数后的谓词，会转换为该列本身的条件，例如把 `year(dt) = 2024` 转换为 `dt >= '2024-01-01' AND dt < '2025-01-01'`，由 Paimon 据此跳过分区和文件。适用于 `enable_iceberg_function_predicate_pruning` 中列出的字符串函数及日期或日期时间列上的函数。其他只引用字符串、整数或日期类型分区列的确定性谓词，例如 `concat(y, m, d) = '20260901'`，会代入每个分区的值求值，只有确定不满足时才跳过该分区的 split。原谓词仍会对数据行求值。设置为 `false` 时按原方式规划这类查询，例如用于对比结果。
* 默认值：true
* 引入版本：v26.3

### enable_parallel_merge

* 描述：是否启用排序的 Parallel Merge。启用后，排序的合并阶段将使用多个线程进行合并操作。
* 默认值：true
* 引入版本：v3.3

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

### enable_partition_hash_join

* 描述: 是否启用自适应 Partition Hash Join。
* 默认值: true
* 引入版本: v3.4

### enable_per_bucket_optimize

* 描述：是否开启分桶计算。开启后对于一阶段聚合可以按照分桶顺序计算，降低内存使用。
* 默认值：true
* 引入版本：v3.0

### enable_phased_scheduler

* 描述: 是否启用多阶段调度。当启用多阶段调度时，系统将根据 Fragment 之间的依赖关系进行调度。例如，系统将首先调度 Shuffle Join 的 Build Side Fragment ，然后调度 Probe Side Fragment （注意，与分阶段调度不同，多阶段调度仍处于 MPP 执行模式下）。启用多阶段调度可显著降低大量 UNION ALL 查询的内存使用量。
* 默认值: false
* 引入版本: v3.3

### enable_pipeline_engine

* 描述：是否启用 Pipeline 执行引擎。`true`：启用（默认），`false`：不启用。
* 默认值：true

### enable_plan_advisor

* 描述：是否为慢查询或手动标记查询开启 Query Feedback 功能。
* 默认值：true
* 引入版本：v3.4.0

### enable_predicate_reorder

* **范围**: Session
* **描述**: 启用后，优化器在逻辑/物理计划重写阶段对 AND（合取）谓词应用 Predicate Reorder 规则。该规则通过 `Utils.extractConjuncts` 提取合取项，使用 `DefaultPredicateSelectivityEstimator` 估算每个合取项的选择性，并按估算选择性升序（较不限制的先）重排合取项以构造新的 `CompoundPredicateOperator`（AND）。只有当操作符包含超过一个合取项的 `CompoundPredicateOperator` 时，规则才会运行。当可用时，统计信息从子 `OptExpression` 的统计信息收集；对于 `PhysicalOlapScanOperator`，它会从 `GlobalStateMgr.getCurrentState().getStatisticStorage()` 获取列统计。如果缺少子统计且扫描不是 OLAP 扫描，则规则将跳过重排序。该会话变量通过 `SessionVariable.isEnablePredicateReorder()` 暴露，并提供辅助方法 `enablePredicateReorder()` 与 `disablePredicateReorder()`。
* **默认值**: false
* **数据类型**: boolean
* **引入版本**: v3.2.0

### enable_profile

用于设置是否需要查看查询的 profile。默认为 `false`，即不需要查看 profile。2.5 版本之前，该变量名称为 `is_report_success`，2.5 版本之后更名为 `enable_profile`。

默认情况下，只有在查询发生错误时，BE 才会发送 profile 给 FE，用于查看错误。正常结束的查询不会发送 profile。发送 profile 会产生一定的网络开销，对高并发查询场景不利。当用户希望对一个查询的 profile 进行分析时，可以将这个变量设为 `true` 后，发送查询。查询结束后，可以通过在当前连接的 FE 的 web 页面（地址：fe_host:fe_http_port/query）查看 profile。该页面会列出该 FE 上缓存的最近的 profile，数量上限由 FE 配置项 `profile_info_reserved_num`（默认值：500）指定。

### enable_explain_in_profile

* **范围**: Session
* **描述**: 当该变量为 `true` 且该查询会生成 profile 时，会将已执行计划的 `EXPLAIN COSTS` 文本嵌入到 profile 的 `Summary` 段中，键名为 `ExplainPlan`。这样在离线分析 profile 工件（无需访问运行中的集群）时，可以同时查看优化器的基数估算、列统计、谓词下推、Runtime Filter 声明和总体计划代价等信息，便于排查慢查询。

  嵌入到 profile 中的计划与其他持久化的 SQL 工件遵循一致的脱敏控制：包含凭据的字面量（例如 `FILES(...)`）始终会被屏蔽；当集群级 FE 配置 `enable_sql_desensitize_in_log` 或会话变量 `enable_desensitize_explain` 任一项开启时，谓词 / 投影中的字面量将以摘要形式渲染。
* **默认值**: false
* **类型**: boolean

### profile_log_latency_threshold_ms

* **范围**: Session
* **描述**: 写入 `fe.profile.log` 的查询最小延迟（毫秒）。仅当查询执行时间大于或等于该值时才记录 profile。设为 `-1`（默认）时使用 FE 配置项 `profile_log_latency_threshold_ms`。设为 `0` 时记录所有 profile。设为正数（如 `1000`）时仅记录延迟 ≥ 该值（毫秒）的查询。可通过该会话变量按连接覆盖集群级配置。
* **默认值**: -1
* **类型**: long
* **单位**: 毫秒
* **引入版本**: v4.2

### enable_query_cache

* 描述：是否开启 Query Cache。取值范围：true 和 false。true 表示开启，false 表示关闭（默认值）。开启该功能后，只有当查询满足[Query Cache](../using_starrocks/caching/query_cache.md#应用场景) 所述条件时，才会启用 Query Cache。
* 默认值：false
* 引入版本：v2.5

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

### enable_query_trigger_analyze

* 默认值：true
* 类型：Boolean
* 单位：-
* 描述：是否开启查询触发 ANALYZE 外表任务。
* 引入版本：v3.4.0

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

### event_scheduler

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：OFF
* 类型：String

### forward_to_leader

用于设置是否将一些命令转发到 Leader FE 节点执行。默认为 `false`，即不转发。StarRocks 中存在多个 FE 节点，其中一个为 Leader 节点。通常用户可以连接任意 FE 节点进行全功能操作。但部分信息查看指令只有从 Leader FE 节点才能获取详细信息。别名 `forward_to_master`。

`SHOW FRONTENDS;`、`SHOW BACKENDS;` 和 `SHOW COMPUTE NODES;` 无论该参数如何设置，始终会转发到 Leader FE 节点执行。

当前受该参数影响的命令如下：

* SHOW BROKER;

  转发到 Leader 可以查看启动时间、最后一次心跳信息。

* SHOW TABLET;
* SHOW RESOURCES;
* ADMIN SHOW REPLICA DISTRIBUTION;
* ADMIN SHOW REPLICA STATUS;

  转发到 Leader 可以查看 Leader FE 元数据中存储的 tablet 信息。正常情况下，不同 FE 元数据中 tablet 信息应该是一致的。当出现问题时，可以通过这个方法比较当前 FE 和 Leader FE 元数据的差异。

* ADMIN SHOW TABLET STATUS;
* ADMIN SHOW AUTOMATED CLUSTER SNAPSHOT;
* SHOW PROC;

  转发到 Leader 可以查看 Leader FE 元数据中存储的相关 PROC 的信息。主要用于元数据比对。部分 PROC 路径（如 `/transactions` 和 `/routine_loads`）无论该参数如何设置，始终会转发到 Leader FE。

### global_late_materialization_max_fetch_ops

* 描述：全局延迟物化在一个查询计划中最多可添加的 Fetch 算子数。Fetch 算子按行 ID 读取被延迟的列。达到该上限后，其余被延迟的列改由扫描直接读取。
* 默认值：4
* 类型：Int
* 引入版本：v4.2.0

### global_late_materialization_max_limit

* 描述：全局延迟物化的 LIMIT 阈值。被延迟的列只在 LIMIT 小于该值的算子之上读取，因此最多只需为该数量的行读取这些列。如果查询中没有 LIMIT 小于该值的算子，则不延迟读取这些列。
* 默认值：4096
* 类型：Int
* 引入版本：v4.2.0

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

### historical_nodes_min_update_interval

- 描述：历史节点记录两次更新之间的最小间隔。如果集群的节点在短时间内频繁变化（即小于此变量中设置的值），一些中间状态将不会被记录为有效的历史节点快照。历史节点是 Cache Sharing 功能在集群扩展时选择正确缓存节点的主要依据。
- 默认值：600
- 单位：秒
- 引入版本：v3.5.1

### init_connect (global)

用于兼容 MySQL 客户端。无实际作用。

### innodb_read_only

* **描述**: 会话级别标志（兼容 MySQL），指示会话的 InnoDB 只读模式。该变量在会话中以 Java 字段 `innodbReadOnly`（定义于 `SessionVariable.java`）声明并存储，可通过 `isInnodbReadOnly()` 和 `setInnodbReadOnly(boolean)` 访问。SessionVariable 类仅保存该标志；任何强制执行（例如阻止对 InnoDB 表的写/DDL 或改变事务行为）必须由事务/存储/授权层来实现，这些层应读取此会话标志。对尊重该标志的组件而言，使用此变量在当前会话中传达客户端的只读意图。
* **范围**: Session
* **默认值**: `true`
* **类型**: boolean
* **引入版本**: v3.2.0

### insert_max_filter_ratio

* 描述：INSERT 导入作业的最大容忍率，即导入作业能够容忍的因数据质量不合格而过滤掉的数据行所占的最大比例。当不合格行数比例超过该限制时，导入作业失败。默认值：`0`。范围：[0, 1]。
* 默认值：0
* 引入版本：v3.4.0

### insert_timeout

* 描述：INSERT 作业的超时时间。单位：秒。从 v3.4.0 版本开始，`insert_timeout` 作用于所有涉及 INSERT 的操作（例如，UPDATE、DELETE、CTAS、物化视图刷新、统计信息收集和 PIPE），替代原本的 `query_timeout`。
* 默认值：14400
* 引入版本：v3.4.0

### interactive_timeout

* 描述：用于兼容 MySQL 客户端。无实际作用。
* 默认值：3600
* 单位：秒
* 类型：Int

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

### k_factor

* **描述**：将查询的 `LIMIT` 乘以该值，得到每个 Segment 返回的向量索引候选数量。大于 `1` 的值可以提高多个 Segment 候选结果合并后的召回率，但会增加索引检索、内存和下游处理开销。最终候选数量至少为 `1`。
* **默认值**：`1`
* **数据类型**：Double
* **作用域**：Session

### lake_bucket_assign_mode

* 描述：External Catalog（数据湖）表查询的分桶分配模式。仅作用于 Colocate 或 Bucket Shuffle Join Fragment 中对 External Catalog 表的扫描，对 StarRocks 内表（包括存算分离集群中的云原生表）无效。此变量控制系统执行查询期间启用 Bucket-aware 执行时如何将分桶分配给工作节点。有效值：
  * `balance`：在工作节点间均匀分配分桶以实现负载均衡，以获取更好的性能。
  * `elastic`：使用一致性哈希将分桶分配给工作节点，可以在弹性环境中提供更好的负载分配。
* 默认值：balance
* 数据类型：String
* 引入版本：v4.0

### language (global)

用于兼容 MySQL 客户端。无实际作用。

### license (global)

* 描述：显示 StarRocks 的 license。无其他作用。
* 默认值：Apache License 2.0
* 类型：String

### load_mem_limit

* 描述：用于指定导入操作的内存限制，单位为 Byte。默认值为 0，即表示不限制单个导入任务的内存，导入仅受各 BE 节点上所有导入任务的内存上限（BE 配置项 `load_process_max_memory_limit_percent` 和 `load_process_max_memory_limit_bytes`）限制。

  INSERT 操作涉及查询和导入两个部分，其中查询部分的内存限制由 `query_mem_limit` 设置，导入部分的内存限制由 `load_mem_limit` 设置。

  如果未指定作业属性 `load_mem_limit`，Broker Load 也使用该变量。对于 Broker Load，该值同时限制作业的查询部分和导入部分。Stream Load 则使用 HTTP Header `load_mem_limit`。Routine Load 不使用该变量。

* 默认值：0
* 单位：Byte

### log_rejected_record_num（3.1 及以后）

* 描述：指定最多允许记录多少条因数据质量不合格而过滤掉的数据行数。取值范围：`0`、`-1`、大于 0 的正整数。
* 取值为 `0` 表示不记录过滤掉的数据行。
* 取值为 `-1` 表示记录所有过滤掉的数据行。
* 取值为大于 0 的正整数（比如 `n`）表示每个 BE 节点上最多可以记录 `n` 条过滤掉的数据行。

### low_cardinality_optimize_v2

* **作用域**: Session
* **描述**: 已废弃，设置后不生效。旧版低基数重写（`AddDecodeNodeForDictStringRule`）已删除，开启 `cbo_enable_low_cardinality_optimize` 时优化器始终使用 `LowCardinalityRewriteRule`。保留该变量仅为了让已有的 `SET` 语句仍能执行成功。
* **默认值**: `true`
* **数据类型**: boolean
* **引入版本**: v3.3.0, v3.4.0, v3.5.0

### lower_case_table_names (global)

用于兼容 MySQL 客户端，无实际作用。StarRocks 中的表名是大小写敏感的。

### materialized_view_rewrite_mode（3.2 及以后）

指定异步物化视图的查询改写模式。有效值：

* `disable`：禁用异步物化视图的自动查询改写。
* `default`（默认值）：启用异步物化视图的自动查询改写，并允许优化器根据 Cost 决定是否可以使用物化视图改写查询。如果查询无法改写，则直接查询基表中的数据。
* `default_or_error`：启用异步物化视图的自动查询改写，并允许优化器根据 Cost 决定是否可以使用物化视图改写查询。如果查询无法改写，将返回错误。
* `force`：启用异步物化视图的自动查询改写，并且优化器优先使用物化视图改写查询。如果查询无法改写，则直接查询基表中的数据。
* `force_or_error`：启用异步物化视图的自动查询改写，并且优化器优先使用物化视图改写查询。如果查询无法改写，将返回错误。

### materialized_view_subquery_text_match_max_count

* 描述：指定系统比对查询的子查询是否与物化视图定义匹配的最大次数。
* 默认值：4
* 引入版本：v3.2.5，v3.3.0

### max_allowed_packet

* 描述：用于兼容 JDBC 连接池 C3P0。该变量值决定了服务端发送给客户端或客户端发送给服务端的最大 packet 大小。当客户端报 `PacketTooBigException` 异常时，可以考虑调大该值。
* 默认值：33554432 (32 MB)
* 单位：Byte
* 类型：Int

### max_array_length

* **作用域**: Session
* **描述**: 数组函数生成的数组中最大的元素数量。当某个函数生成的数组超过该限制时，查询会直接失败，而不会返回超大数组。设置为 `0` 或负数表示不限制。该限制适用于所有生成数组的函数，但目前仅 [array_agg](sql-functions/array-functions/array_agg.md) 会校验该限制。
* **默认值**: 0
* **数据类型**: Long
* **引入版本**: v4.2

### max_pipeline_dop

* **范围**: Session
* **描述**: 每会话的 pipeline 引擎并行度（DOP）上限。行为：
  * 仅在 `enable_pipeline_engine` 启用且未显式设置 `pipeline_dop`（大于 0）时生效。如果 `pipeline_dop` 大于 0 则忽略此变量并直接使用 `pipeline_dop`。
  * 当 `pipeline_dop` 小于或等于 0（自适应/默认模式）时，执行的实际 DOP 计算为 min(`max_pipeline_dop`, BackendResourceStat 返回的后端默认 DOP)。对于 pipeline sinks，同样的逻辑使用 sink 的默认 DOP。
  * 如果 `max_pipeline_dop` 小于或等于 0，则不施加额外上限，使用后端默认 DOP。
  * 目的：通过对自动计算的并行度设置上限，避免在核数非常大的机器上调度带来的负面开销。
* **默认值**: `64`
* **数据类型**: int
* **引入版本**: v3.2.0

### max_pushdown_conditions_per_column

* 描述：该变量的具体含义请参阅 BE 配置项中 `max_pushdown_conditions_per_column` 的说明。
* 默认值：`-1`，表示使用 `be.conf` 中的配置值。如果设置大于 0，则忽略 `be.conf` 中的配置值。
* 类型：Int

### max_scan_key_num

* 描述：该变量的具体含义请参阅 BE 配置项中 `max_scan_key_num` 的说明。
* 默认值：`-1`，表示使用 `be.conf` 中的配置值。如果设置大于 0，则忽略 `be.conf` 中的配置值。

### metadata_collect_query_timeout

* 描述：Iceberg Catalog 元数据收集阶段的超时时间。
* 单位： 秒
* 默认值：60
* 引入版本：v3.3.3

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

### ngram_search_support_utf8

* 描述：[`ngram_search`](sql-functions/string-functions/ngram_search.md) 和 `ngram_search_case_insensitive` 是否按 UTF-8 字符（而非字节）计算 n-gram。如需正确计算中文、西里尔文等非 ASCII 文本的相似度，请设为 `true`。
* 默认值：false
* 类型：Boolean
* 引入版本：v4.2.0

### one_tablet_opt_max_tablet_rows

* 描述：当查询只扫描一个 Tablet 时，StarRocks 可以执行一阶段聚合并直接返回结果，省去 Shuffle。如果该 Tablet 的行数超过此阈值，StarRocks 通常使用分布式计划。对于按范围分布的表，如果范围键和排序键的首列相同，StarRocks 会根据该列的直方图估算所选范围的行数。估算行数不超过 1,048,576 行且不超过此阈值时，仍可采用单 Tablet 优化。没有可用的直方图时，StarRocks 使用整个 Tablet 的行数进行判断。设为 `-1` 可关闭行数检查。
* 默认值：10000000
* 类型：Long
* 引入版本：v4.2

### optimizer_materialized_view_timelimit

* 描述：指定一个物化视图改写规则可消耗的最大时间。当达到阈值时，将不再使用该规则进行查询改写。
* 默认值：1000
* 单位：毫秒
* 类型：Long

### orc_use_column_names

* 描述：设置通过 Hive Catalog 读取 ORC 文件时，列的对应方式。默认值是 `false`，即按照 Hive 表中列的顺序对应。如果设置为 `true`，则按照列名称对应。
* 引入版本：v3.1.10

### paimon_global_index_mode

* 描述：控制扫描规划期间 Paimon Global Index 谓词的求值位置。取值不区分大小写：
  * `off`：禁用 Global Index，包括优化器收集统计信息时。仍可使用普通的分区和文件裁剪。
  * `local`：由 FE 中的 Paimon Java SDK 处理，遵循表的 `global-index.enabled` 配置。
  * `auto`：将符合条件的标量 BTree 索引文件信息交给 BE/CN 求值，再将返回的 bitmap 交给 Java SDK 生成数据分片。分布式求值不可用或失败，包括应用 bitmap 规划分片时失败，会保留原谓词和同一快照，重新规划普通数据扫描。关闭 SDK 自动索引求值，包括优化器收集统计信息时。
  * `distributed`：使用与 `auto` 相同的分布式求值路径，索引发现、校验、执行、结果收集或 bitmap 应用出错时，将错误返回给调用者。没有符合条件的索引谓词时，使用普通数据规划，并关闭 SDK 自动索引求值。
* 默认值：auto
* 类型：String
* 引入版本：v4.2.1
* 限制：分布式求值适用于 main 分支上 data evolution 表的快照查询，要求索引键的 schema 兼容且索引完整覆盖数据。最多 4096 个索引分片，每个分片最多返回 1 MiB 序列化 bitmap。FE 收集预算最多为查询内存限制的八分之一，上限 64 MiB，并对序列化字节数和候选行数实施保守限制。覆盖范围、预算、行过滤和列脱敏检查可能拒绝分布式求值。`auto` 遇到这些错误会规划不使用 Global Index 裁剪的普通数据扫描，`distributed` 会将错误返回给调用者。查询被取消、外层超时预算耗尽或回退扫描失败时停止规划。
* 诊断：External Trace 包括 `PaimonGlobalIndex.Mode`、`PaimonGlobalIndex.Evaluate`、`PaimonGlobalIndex.ValidateCoverage`、`PaimonGlobalIndex.Result` 和 `PaimonGlobalIndex.Fallback`。开启 metadata profile 后，可查看原生 scanner 的索引打开、求值、序列化耗时、序列化字节数以及文件系统 I/O 计数。

### paimon_reader_mode

* 描述：控制 Paimon 表使用的 Reader。有效值为 `AUTO`、`JNI` 和 `NATIVE`（不区分大小写）。

  * `AUTO`：由 StarRocks 自动选择合适的读取模式。
  * `JNI`：强制使用 Paimon Java Reader，通过 JNI 读取。
  * `NATIVE`：兼容时使用 StarRocks 文件 Reader，否则要求使用兼容的 paimon-cpp Reader；无法支持时查询报错，不回退到 JNI。
  * 设置 `paimon_force_jni_reader=true` 等价于选择 `JNI`，优先于本变量的设置。
* 默认值：AUTO
* 类型：String
* 引入版本：v4.2

### parallel_exchange_instance_num

用于设置执行计划中，一个上层节点接收下层节点数据所使用的 exchange node 数量。默认为 -1，即表示 exchange node 数量等于下层节点执行实例的个数（默认行为）。当设置大于 0，并且小于下层节点执行实例的个数，则 exchange node 数量等于设置值。

在一个分布式的查询执行计划中，上层节点通常有一个或多个 exchange node 用于接收来自下层节点在不同 BE 上的执行实例的数据。通常 exchange node 数量等于下层节点执行实例数量。

在一些聚合查询场景下，如果底层需要扫描的数据量较大，但聚合之后的数据量很小，则可以尝试修改此变量为一个较小的值，可以降低此类查询的资源开销。如在 DUPLICATE KEY 明细表上进行聚合查询的场景。

### parallel_fragment_exec_instance_num

针对扫描节点，设置其在每个 BE 节点上执行实例的个数。默认为 1。

该变量仅在关闭 Pipeline 引擎（`enable_pipeline_engine` 为 `false`）时生效。开启 Pipeline 引擎时（默认），StarRocks 不使用该变量设置查询并行度，请使用 [pipeline_dop](#pipeline_dop)。唯一的例外是：当 `enable_adaptive_sink_dop` 为 `false` 时，INSERT INTO、UPDATE 和 DELETE 作业的 Sink 并行度取该变量的值。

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

### phased_scheduler_max_concurrency

* 描述: 多阶段调度器调度 Leaf Node Fragment 的并发度。例如，默认值表示在大量 UNION ALL Scan 查询中，最多允许同时调度两个 Scan Fragment。
* 默认值: 2
* 引入版本: v3.3

### pipeline_dop

* 描述：一个 Pipeline 实例的并行数量。可通过设置实例的并行数量调整查询并发度。默认值为 0，即系统自适应调整每个 pipeline 的并行度。该变量还控制着 OLAP 表上导入作业的并行度。您也可以设置为大于 0 的数值，通常为 BE 节点 CPU 物理核数的一半。从 3.0 版本开始，支持根据查询并发度自适应调节 `pipeline_dop`。
* 默认值：0
* 类型：Int

### pipeline_profile_level

* 描述：用于控制 profile 的等级。一个 profile 通常有 5 个层级：Fragment、FragmentInstance、Pipeline、PipelineDriver、Operator。不同等级下，profile 的详细程度有所区别：
  * 1：默认值。在此等级下，StarRocks 会对 profile 进行简化处理，将同一个 pipeline 的指标做合并来缩减层级。
  * 2：在此等级下，StarRocks 会保留 Profile 所有的层级，不做简化。该设置下 profile 的体积会非常大，特别是 SQL 较复杂时，因此不推荐该设置。

  从 v3.1.3 开始，不再支持等级 0，除 `2` 以外的取值均按 `1` 处理。
* 默认值：1
* 类型：Int

### pipeline_sink_dop

* 描述：用于向 Iceberg 表、Hive 表导入数据、通过 UPDATE 和 MERGE INTO 更新 Iceberg 表以及通过 INSERT INTO FILES() 导出数据的 Sink 并行数量。该参数用于调整这些作业的并发性。默认值为 0，即系统自适应调整并行度。您也可以将此变量设置为大于 0 的值。`pipeline_dop` 不会限制这些 Sink 的并行度，但此变量为 0 时，不按分区分发数据的 UPDATE 和 MERGE INTO（例如更新非分区 Iceberg 表）例外。如需限制并行度，请设置此变量。
* 默认值：0
* 类型：Int

### plan_fragment_num_limit

* 描述：一个查询的执行计划中 fragment 的最大数量。在查询完成规划之后、列出 scan range 和部署 fragment 之前检查，超出限制时查询报错。过大的执行计划（通常由被多次引用、每次引用都被内联展开的视图产生）在部署时可能耗尽 FE 内存。设置为 `0` 表示无限制。
* 作用域：Session
* 默认值：`2000`
* 数据类型：Int

### plan_mode

* 描述：Iceberg Catalog 元数据获取方案模式。详细信息，参考 [Iceberg Catalog 元数据获取方案](../data_source/catalog/iceberg/iceberg.md#附录-a周期性元数据刷新策略)。有效值：
  * `auto`：系统自动选择方案。
  * `local`：由 FE 在本地解析 Iceberg manifest 文件，并在解析过程中将 scan range 增量下发给 BE，无需等待所有 manifest 解析完成，可降低内存占用和首包延迟。
  * `distributed`：将 manifest 解析任务分发给多个 BE 并行处理，但 FE 需等待所有 BE 返回结果后才能下发 scan range，对于 manifest 文件较多的大表，可能导致较高内存占用和较长等待时间。仅在 FE CPU 成为瓶颈且 manifest 数量极多时建议使用。
* 默认值：local（v4.2.0 起由 `auto` 改为 `local`；v3.5 起增量 scan range 下发默认开启，`local` 模式在大多数场景下内存占用更低、延迟更小）
* 引入版本：v3.3.3

#### enable_iceberg_column_statistics

* 描述：已废弃，设置后不生效。Iceberg 扫描的统计信息不再依赖该变量：列的值分布来自 ANALYZE 统计信息和表版本记录的 NDV（见 [`enable_iceberg_metadata_count`](#enable_iceberg_metadata_count)）。保留该变量仅为了让已有的 `SET` 语句仍能执行成功。
* 默认值：false
* 引入版本：v3.4

### populate_datacache_mode

* 描述：StarRocks 从外部存储系统读取数据时，控制数据缓存填充行为。有效值包括：
  * `auto`（默认）：系统自动根据查询的特点，选择性进行缓存。
  * `always`：总是缓存数据。
  * `never` 永不缓存数据。
* 默认值：auto
* 引入版本：v3.3.2

### pq_refine_factor

* **描述**：启用 `enable_vector_index_refine` 后，向量范围查询使用的额外候选倍率。该值在 `k_factor` 之后生效。增大该值可以在精确距离重排前提高召回率，但会增加索引检索、I/O 和距离计算开销。
* **默认值**：`1`
* **数据类型**：Double
* **作用域**：Session

### prefer_compute_node

* 描述：将部分执行计划调度到 CN 节点执行。该变量仅在存算一体集群中生效。无论该变量如何设置，只要有存活的 CN 节点，外表的扫描都只会在 CN 节点上执行。
* 默认值：false
* 引入版本：v2.4

### query_cache_agg_cardinality_limit

* 描述：GROUP BY 聚合的高基数上限。GROUP BY 聚合的输出预估超过该行数, 则不启用 cache。
* 默认值：5000000
* 类型：Long
* 引入版本：v2.5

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

### query_cache_size (global)

用于兼容 MySQL 客户端。无实际作用。

### query_cache_type

 用于兼容 JDBC 连接池 C3P0。无实际作用。

### query_history_load_interval_seconds (global)

* 描述：当 `enable_query_history` 为 `true` 时，FE 内存中缓存的查询历史写入 `_statistics_.query_history` 表的间隔。系统没有后台定时任务：在距上次写入超过该间隔后有 SELECT 语句执行结束时，会写入缓存的查询历史。在繁忙的集群上，如果序列化后的缓存达到 200 MB，也可能在间隔到期之前写入。
* 单位：秒
* 默认值：`900`
* 引入版本：v4.0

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

* 描述：单个 BE 节点中内存使用百分比上限。仅在设置为大于 `0` 后生效。设置为 `0` 表示没有限制。在 Query Queue v1 下，它作用于集群中的每个 BE 和 CN 节点。在 Query Queue v2 下，任一存活节点达到该上限时，新查询会等待。详细信息，参见 [内存准入](../administration/management/resource_management/query_queues.md#内存准入)。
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

### range_scan_execution_mode

* 描述：原生存算分离范围 Colocate 表的只读单表聚合实验执行模式。`colocate` 保留范围 Colocate 执行；`parallel` 将扫描的有效分布设为 ANY，通过 Hash/Gather Exchange 合并聚合结果，包括精确的 `COUNT DISTINCT`。取值不区分大小写，不支持 `auto`。
* 作用域：Session
* 默认值：`colocate`
* 数据类型：String
* 有效值：`colocate`、`parallel`、`grouped`
* **引入版本**：v4.2.1

非空并行扫描必须选中至少两个逻辑分区和两个真实 Tablet，所选计算资源中必须至少有两个可用 CN。使用 DISTINCT 修饰符的聚合目前仅支持 `COUNT DISTINCT`。必须启用 Pipeline 执行，且 `parallel_fragment_exec_instance_num = 1`。并行模式会增加网络及聚合状态传输开销，并可能增加非归属节点的远程读取；不保证加速或使用全部计算节点。分区及 Tablet 裁剪保持不变。

并行模式不支持写入/刷新、JOIN、集合运算、CTE、子查询、窗口函数、Grouping Sets、特殊/历史/元数据/缓存统计扫描、采样或扫描 Hint、MV/Rollup 源替换、多个最终扫描、Query Cache、分阶段调度、预备物理分片扫描、单节点计划和非 Pipeline 执行。输入完全裁剪时保留普通空输入聚合语义。不支持的请求会明确报错，不会修改其他会话设置。

`grouped` 是仅限会话的实验性显式选项。它根据 Tablet 范围边界构造临时键范围分组，跨选中分区对齐同一键范围内的扫描任务。同一 SQL 聚合分组的全部输入由同一 CN 上的一个聚合逻辑 driver 处理，从而省去原始行在 CN 之间及节点内的按键 Shuffle。过滤条件、输出别名、HAVING 和最终 ORDER BY/LIMIT 在保留完整分组归属证明时继续生效。该模式的适用性在规划阶段检查，不满足当前实验性实现条件的请求会明确报错。

Grouped 执行一次性捕获源版本和 Tablet 范围，在所有选中物理分区上构造完整键范围分组。至少需要两个选中物理分区和两个非空键范围分组。每个分组交给一个阻塞式 HASH 聚合，仅汇总已最终计算的标量结果。必须启用 Pipeline 和 Group Execution，且 `parallel_fragment_exec_instance_num = 1`。并行模式的限制同样适用；不支持强制多阶段聚合及不兼容的全局延迟物化。此路径禁用排序聚合和逐桶聚合。完全裁剪的输入保留普通空输入语义。PREPARE/EXECUTE 按当前模式重新规划聚合，不复用完整物理计划。

当 `enable_lake_tablet_internal_parallel` 开启时，grouped 扫描支持普通的非 prepared 物理行号拆分。每个完整键分组仍由一个 CN 上的一个聚合逻辑 driver 处理；新增 I/O 任务直接向同一个 driver 提供数据，不引入按键 Shuffle。关闭 `enable_lake_tablet_internal_parallel` 时保留不拆分路径。默认的 16 个 I/O 槽位限制同时活跃的 I/O 数量，并非生成子任务的数量上限。

每次扫描最多支持 1,024 个分组和 8,192 个根裁剪任务；这两个限制不约束生成的 I/O 子任务数量。Group Execution 容量限制仍然适用。EXPLAIN 显示 grouped 执行以及唯一源、分组和根任务数量。`RangeClipTasks` 对成功打开的根裁剪任务计数一次，不包含子任务；`MorselsCount` 包含根任务和子任务。结合 `PeakIOTasks`、扫描时间、行数和远端读取字节数评估 I/O 并发。普通 Tablet 和 Segment 计数可能包含重复任务读取，不代表全局唯一源数量。此模式不保证加速，也不保证 DISTINCT 聚合使用恒定内存。默认模式仍为 `colocate`。

### resource_group

* **描述**: 此会话指定的 resource group
* **默认值**: ""
* **数据类型**: String
* **引入版本**: 3.2.0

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

### allow_lake_without_partition_filter

* 描述：是否允许对湖仓表（Hive、Iceberg、Delta Lake、Paimon 等）进行无分区过滤条件的查询。当设置为 `false` 时，未包含有效分区过滤条件的查询将被拒绝，以防止意外的全表扫描。
* 作用域：Session
* 默认值：`true`
* 数据类型：Boolean
* 别名：`allow_hive_without_partition_filter`

### scan_lake_partition_num_limit

* 描述：单张湖仓表（Hive、Iceberg、Delta Lake、Paimon 等）允许扫描的最大分区数。设置为 `0` 表示无限制。超出限制时查询将报错。注意：对于增量式枚举分片的 catalog 类型（Iceberg、Delta Lake），分区数限制在 scan-range 分发阶段检查，查询可能在执行中途失败而非被立即拒绝。
* 作用域：Session
* 默认值：`0`（无限制）
* 数据类型：Int
* 别名：`scan_hive_partition_num_limit`

### skip_local_disk_cache

* **描述**: 会话标志，指示 FE 在构建 scan ranges 时为每个 tablet 的内部扫描范围标记 `skip_disk_cache`。当设置为 `true` 时，`OlapScanNode.addScanRangeLocations()` 会在创建的 `TInternalScanRange` 对象上调用 `internalRange.setSkip_disk_cache(true)`，从而通知下游 BE 的扫描节点在该扫描中绕过本地磁盘缓存。该设置按会话应用，并在计划/扫描范围构建时评估。可与 `skip_page_cache`（控制页面缓存跳过）和数据缓存相关变量（`enable_scan_datacache` / `enable_populate_datacache`）结合使用。
* **作用域**: Session
* **默认值**: `false`
* **数据类型**: boolean
* **引入版本**: v3.3.9, v3.4.0, v3.5.0

### spill_encode_level

* **范围**: Session
* **描述**: 控制应用于 operator 溢写（spill）文件的编码/压缩行为。该整数为位标志级别，其含义与 `transmission_encode_level` 对应：
  * bit 1 (值 `1`) — 启用自适应编码；
  * bit 2 (值 `2`) — 对类似整数的列使用 streamvbyte 编码；
  * bit 4 (值 `4`) — 对二进制/字符串列使用 LZ4 压缩。
  来自相关 `transmission_encode_level` 注释的示例语义：`7` 为数字和字符串启用自适应编码；`6` 强制对数字和字符串进行编码。更改此值会调整溢写时的 CPU 与磁盘 I/O 权衡（更高的编码级别会增加 CPU 工作但减少溢写大小 / I/O）。
  作为会话变量在 `SessionVariable.java` 中以注释 `SPILL_ENCODE_LEVEL` 实现（getter 为 `getSpillEncodeLevel()`），并与其他溢写可调项（例如 `spill_mem_table_size`）相邻记录。
* **默认值**: `7`
* **类型**: int
* **引入版本**: v3.2.0

### spill_mode (3.0 及以后)

中间结果落盘的执行方式。默认值：`auto`。有效值包括：

* `auto`：达到内存使用阈值时，会自动触发落盘。
* `force`：无论内存使用情况如何，StarRocks 都会强制落盘所有相关算子的中间结果。

此变量仅在变量 `enable_spill` 设置为 `true` 时生效。

### spill_storage_volume

* 描述：用于存储触发落盘的查询的中间结果的存储卷。有关更多信息，请参阅 [将中间结果落盘至对象存储](../administration/management/resource_management/spill_to_disk.md#preview-将中间结果落盘至对象存储)。
* 默认值：空字符串
* 引入版本：v3.3.0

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
* `FORBID_INVALID_IMPLICIT_CAST`：在计划阶段启用类似 Trino 的严格类型检查。仅允许同一类型族内的扩宽（widening）隐式转换，例如 `TINYINT`→`INT`→`BIGINT`→`DECIMAL`→`DOUBLE`、`DATE`→`DATETIME`。`VARCHAR`/`CHAR` 之间的隐式转换不校验声明长度，仍然允许。跨类型族的转换（例如 `string`↔`numeric`、`string`↔`date`、`numeric`↔`date`、`boolean` 与其他类型之间）以及数值窄化转换（例如 `BIGINT`→`INT`、`DOUBLE`→`FLOAT`）会被拒绝并返回语义错误。如需进行此类转换，请使用显式 `CAST`。
* `STRUCT_CAST_BY_NAME`：在 STRUCT 类型之间进行类型转换时，启用基于名称的字段匹配，而非默认的基于位置的匹配。启用此模式后，源 Struct 中的字段将根据字段名称（不区分大小写）与目标 Struct 中的字段进行匹配，无论它们的声明顺序如何。源 Struct 中存在而目标 Struct 中缺失的字段将被忽略；目标 Struct 中存在而源 Struct 中缺失的字段将被填充为 NULL。此模式同时影响 FE 类型解析（UNION ALL 的通用超类型计算和可转换性检查）以及 BE 转换评估（CastStructExpr 中的运行时字段重新排序）。当对 STRUCT 列执行 UNION ALL 操作时，若各分支中字段的定义顺序不同，此模式尤为有用。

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
* `force_preaggregation`: 不进行探索，直接进行本地预聚合。为了限制内存使用，一个预聚合实例的哈希表超过 128 MB 后，只有在预聚合效果好到 `auto` 模式也会继续扩容时才继续扩容；否则该实例会把已经部分聚合的结果发往下游，然后重新建立哈希表。第二阶段会合并这些部分结果，因此不影响查询结果。
* `force_streaming`: 不进行探索，直接做流式。

### struct_low_cardinality_optimize

* 描述：是否对 STRUCT 列中 STRING 和 `ARRAY<STRING>` 类型的字段应用低基数（基于字典的）优化。不支持嵌套 STRUCT 中的字段。`array_agg_low_cardinality_optimize` 也要求该变量为 `true`。
* 默认值：true
* 类型：Boolean
* 引入版本：v4.2.0

### system_time_zone (global)

显示当前系统时区。不可更改。

### lake_multi_node_tablet_write_mode

* **描述**：仅在存算分离模式下生效。控制导入是否可以把同一个 tablet 的写入分散到多个计算节点，而不是把每一行都发给该 tablet 归属的那一个节点。三个取值：
  * `off` —— 永不生效，即本功能出现之前的行为。
  * `auto`（默认）—— 当目标表采用 **range bucket** 分布、且其分区的 tablet 数仍少于本次导入的数据量所对应的写入节点数（见 `lake_multi_node_write_bytes_per_node`）时生效。presplit 会在语句规划之前执行并等待完成，因此这里读到的 tablet 数就是 presplit 的**结果**：presplit 切得足够宽则 `auto` 不介入；presplit 被跳过、或其等待超时而导入退回按当前可见布局继续，则 `auto` 生效。**对所有 key 类型都适用**：相同 key 的行按 key 列的哈希路由，会全部落到同一个节点，因此导入结果与哪个节点写了哪一行无关，无需额外确认。哈希分桶表被排除在外，因为它只要增加分桶数就能占满集群。
  * `force` —— 只要其余前置条件允许就生效，包括哈希分桶分布。当你希望在 `auto` 不会接管的表上也分散写入时使用。
* 无论哪种模式，还需同时满足：存算分离表且开启 `file_bundling`、事务使用 combined txn log、且分区的 tablet 数少于本次导入实际分散到的节点数。该宽度取三者的最小值：按导入大小算出的节点数（见 `lake_multi_node_write_bytes_per_node`）、`lake_multi_node_write_max_nodes`、以及存活的计算节点数。tablet 数已经达到该宽度的分区，即使指定 `force` 也仍走单节点写入——六个计算节点的 Warehouse 上有五个 tablet 时，若这次导入的数据量只够三个写入节点，就不会分散。Stream Load 与 Routine Load 一律不参与：这两条路径在规划阶段拿不到导入大小，若把未知大小当成大导入处理，反而会让最小、最频繁的那批写入分散得最宽。部分列更新（行模式与列模式）、条件更新、缺少自增列的导入、以及 schema change 期间的导入均受支持。
* 由自动分区在导入过程中新建的分区同样会分散写入。这类分区不在执行计划里，其 tablet 是随后通过 create-partition RPC 交给导入的：分散宽度沿用该导入在规划阶段定下的节点数，具体节点则在新建分区的那一刻从当时存活的计算节点中挑选——耗时较长的导入完全可能跨越计算节点的上下线。新建分区的数据边界尚未出现，通常只有一个 tablet，正是本变量所针对的形态。
* 自动分桶（`bucket_size`）在导入过程中新增的子分区同样会分散写入。自动分桶只适用于 `RANDOM` 分布，因此只在 `force` 模式下生效。
* **默认值**：auto
* **类型**：String
* **粒度**：Session
* **引入版本**：v4.2

### lake_multi_node_write_max_nodes

* **描述**：允许并行写入**同一个 tablet** 的最大计算节点数。位于该列表中的每个节点都会为该 tablet 建立自己的 delta writer 并产出自己的 segment，因此在节点数很多的 Warehouse 中，一次普通规模的导入会被切成同样多的小 segment。超出该上限的节点仍会运行自己的 sink 实例，只是它们的数据会走网络发往列表内的节点——也就是本功能出现之前的行为。该值是上限而非实际并行度：最终使用的并行度取三者中的最小值——本变量、根据导入预估大小推算出的节点数（`lake_multi_node_write_bytes_per_node`）、以及存活计算节点数。设置为小于等于 `0` 表示不设上限。
* **默认值**：6
* **类型**：Int
* **粒度**：Session
* **引入版本**：v4.2

### lake_multi_node_write_bytes_per_node

* **描述**：仅在存算分离模式下生效，且只有在开启 `lake_multi_node_tablet_write_mode` 后才起作用。表示在把下一个节点加入某个 tablet 的写入集合之前，先给一个计算节点分配多少字节的导入量。节点数量等于该导入的预估大小除以本变量（整除，因此只有凑满一整份时才会增加一个节点），最终使用的并行度取该数值、会话变量 `lake_multi_node_write_max_nodes` 以及存活计算节点数量三者中的最小值。例如 10 GB 的导入在默认 2 GB 下得到 5 个节点，在 3 节点的 Warehouse 上再被夹到 3。分散写入并非没有代价：tablet 节点列表中的每一个节点都会写出自己的 segment 并产生自己的部分事务日志，而且无论某个节点最终是否分到数据，open/close 都会发送到列表中的每一个节点——因此把小规模导入摊得过开，只会按节点数多付出 segment 和事务日志，收益却很有限。大小来源：`INSERT` 取优化器的预估值，Broker Load 取已解析的文件列表。主键表的 `UPDATE` 和 `DELETE` 根据预估输出行数及实际写入列的宽度估计大小：部分列更新计算主键及实际更新或生成的列，删除计算主键、必需的生成分区列及操作列，不使用源数据的扫描大小。当行数可信但列宽未知时，使用类型大小；行数缺失或不准确时保留未知大小，并沿用既有节点上限及存活节点数限制。Stream Load 与 Routine Load 则是例外，根本不会分散：对这两条路径而言，大小未知恰恰说明这是一次小批量写入，而不是没能估算出来的大批量导入。设置为 0 表示关闭按大小推算。
* **默认值**：2147483648（2 GB）
* **单位**：字节
* **类型**：Long
* **粒度**：Session
* **引入版本**：v4.2

### time_zone

用于设置当前会话的时区。时区会对某些时间函数的结果产生影响。

### transaction_read_only

* 描述：用于兼容 MySQL 5.8 以上客户端，无实际作用。别名 `tx_read_only`。该变量用于指定事务访问模式。取值 `ON` 表示只读。取值 `OFF` 表示可读可写。
* 默认值：OFF
* 引入版本：v2.5.18, v3.0.9, v3.1.7

### tx_isolation

用于兼容 MySQL 客户端，无实际作用。别名 `transaction_isolation`。

### tx_visible_wait_timeout

* **描述**: 会话范围的超时时间（秒），控制服务器在提交事务后等待该事务变为可见（published）再继续处理的最长时间。如果可见等待超时，事务将被视为已 COMMITTED 但尚未 VISIBLE。物化视图刷新逻辑（`MVTaskRunProcessor`）会临时将此变量设置为 `Long.MAX_VALUE / 1000` 以有效地无限期等待可见性，并在刷新后恢复原值。当启用 `enable_sync_publish` 时，该变量被忽略，因为 publish 等待时间将由作业截止时间推导。
* **范围**: Session
* **默认值**: `10`
* **类型**: long
* **引入版本**: v3.2.0

### use_compute_nodes

* 描述：用于设置使用 CN 节点的数量上限。该变量仅在存算一体集群中生效，用于限制 `prefer_compute_node=true` 时使用的 CN 节点以及扫描外表时使用的 CN 节点。小于或等于 `0` 的值（如 `-1`）表示使用所有 CN 节点。正整数表示最多使用该数量的 CN 节点。
* 默认值：-1
* 类型：Int
* 引入版本：v2.4

### version (global)

MySQL 服务器的版本，取值等于 FE 参数 `mysql_server_version`。

### version_comment (global)

用于显示 StarRocks 的版本，不可更改。

### wait_timeout

* 描述：用于设置客户端与 StarRocks 数据库交互时的最大空闲时长。如果一个空闲连接在该时长内与 StarRocks 数据库没有任何交互，StarRocks 会主动断开这个连接。
* 默认值：28800（即 8 小时）
* 单位：秒
* 类型：Int

