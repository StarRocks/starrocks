---
displayed_sidebar: docs
description: "创建物化视图，支持同步和异步刷新方式。"
products: [oss, enterprise, cloud, anywhere]
---

# CREATE MATERIALIZED VIEW


## 功能

创建物化视图。关于物化视图适用的场景请参考[同步物化视图](../../../using_starrocks/Materialized_view-single_table.md)和[异步物化视图](../../../using_starrocks/async_mv/Materialized_view.md)。

创建物化视图是一个异步的操作。该命令执行成功即代表创建物化视图的任务提交成功。您可以通过 [SHOW ALTER MATERIALIZED VIEW](SHOW_ALTER_MATERIALIZED_VIEW.md) 命令查看当前数据库中同步物化视图的构建状态，或通过查询 [Information Schema](../../information_schema/information_schema.md) 中的 [`tasks`](../../information_schema/tasks.md) 和 [`task_runs`](../../information_schema/task_runs.md) 来查看异步物化视图的构建状态。

:::note
- 只有拥有基表所在数据库的 CREATE MATERIALIZED VIEW 权限的用户才可以创建物化视图。
- 自 v3.4.0 起，StarRocks 存算分离集群支持同步物化视图。
:::

StarRocks 自 v2.4 起支持异步物化视图。异步物化视图与先前版本中的同步物化视图区别主要体现在以下方面：

|                              | **单表聚合** | **多表关联** | **查询改写** | **刷新策略** | **基表** |
| ---------------------------- | ----------- | ---------- | ----------- | ---------- | -------- |
| **异步物化视图** | 是 | 是 | 是 | <ul><li>异步刷新</li><li>手动刷新</li></ul> | 支持多表构建。基表可以来自：<ul><li>Default Catalog</li><li>External Catalog（v2.5）</li><li>已有异步物化视图（v2.5）</li><li>已有视图（v3.1）</li></ul> |
| **同步物化视图（Rollup）** | 仅部分聚合函数 | 否 | 是 | 导入同步刷新 | 仅支持基于 Default Catalog 的单表构建 |

## 同步物化视图

### 语法

```SQL
CREATE MATERIALIZED VIEW [IF NOT EXISTS] [database.]<mv_name>
[COMMENT ""]
[PROPERTIES ("key"="value", ...)]
AS 
<query_statement>
```

### 参数

**mv_name**（必填）

物化视图的名称。命名要求如下：

- 必须由字母（a-z 或 A-Z）、数字（0-9）或下划线（_）组成，且只能以字母开头。
- 总长度不能超过 64 个字符。
- 视图名大小写敏感。

**COMMENT**（选填）

物化视图的注释。注意建立物化视图时 `COMMENT` 必须在 `mv_name` 之后，否则创建失败。

**query_statement**（必填）

创建物化视图的查询语句，其结果即为物化视图中的数据。语法如下：

```SQL
SELECT select_expr[, select_expr ...]
[WHERE where_expr]
[GROUP BY column_name[, column_name ...]]
[ORDER BY column_name[, column_name ...]]
```

- select_expr（必填）

  构建同步物化视图的查询语句。

  - 单列或聚合列：形如 `SELECT a, b, c FROM table_a`，其中 `a`、`b` 和 `c` 为基表的列名。如果您没有为物化视图指定列名，那么 StarRocks 自动为这些列命名。
  - 表达式：形如 `SELECT a+1 AS x, b+2 AS y, c*c AS z FROM table_a`，其中 `a+1`、`b+2` 和 `c*c` 为包含基表列名的表达式，`x`、`y` 和 `z` 为物化视图的列名。

  > **说明**
  >
  > - 该参数至少需包含一个单列。
  > - 使用聚合函数创建同步物化视图时，必须指定 GROUP BY 子句，并在 `select_expr` 中指定至少一个 GROUP BY 列。
  > - 同步物化视图不支持 JOIN、以及 GROUP BY 的 HAVING 子句。
  > - 从 v3.1 开始，每个同步物化视图支持为基表的每一列使用多个聚合函数，支持形如 `select b, sum(a), min(a) from table group by b` 形式的查询语句。
  > - 从 v3.1 开始，同步物化视图支持 SELECT 和聚合函数的复杂表达式，即形如 `select b, sum(a + 1) as sum_a1, min(cast (a as bigint)) as min_a from table group by b` 或 `select abs(b) as col1, a + 1 as col2, cast(a as bigint) as col3 from table` 的查询语句。同步物化视图的复杂表达式有以下限制：
  >   - 每个复杂表达式必须有一个列名，并且基表所有同步物化视图中的不同复杂表达式的别名必须不同。例如，查询语句 `select b, sum(a + 1) as sum_a from table group by b` 和`select b, sum(a) as sum_a from table group by b` 不能同时用于为相同的基表创建同步物化视图，你可以为同一复杂表达式设置多个不同别名。STRUCT 的子字段（例如 `st.a`）也属于复杂表达式。
  >   - 您可以通过执行 `EXPLAIN <sql_statement>` 来查看您的查询是否被使用复杂表达式创建的同步物化视图改写。更多信息请参见[查询分析](../../../best_practices/query_tuning/query_planning.md)。
  > - 同步物化视图可以在表达式中使用 `GEOGRAPHY` 和 `GEOMETRY` 值，包括嵌套在容器中的值。同步物化视图的每个输出列的类型既不能是 `GEOGRAPHY` 或 `GEOMETRY`，也不能包含这两种类型中的任何一种。例如，可以使用 `length(ST_AsText([ST_GeomFromText(wkt, 'EPSG:03857')][1]))`。

- WHERE （选填）

  自 v3.1.8 起，同步物化视图支持通过 WHERE 子句筛选数据。

- GROUP BY（选填）

  构建物化视图查询语句的分组列。如不指定该参数，则默认不对数据进行分组。

- ORDER BY（选填）

  构建物化视图查询语句的排序列。

  - 排序列的声明顺序必须和 `select_expr` 中列声明顺序一致。
  - 如果查询语句中包含分组列，则排序列必须和分组列一致。
  - 如果不指定排序列，则系统根据以下规则自动补充排序列：
  
    - 如果物化视图是聚合类型，则所有的分组列自动补充为排序列。
    - 如果物化视图是非聚合类型，则系统根据前缀列自动选择排序列。

### 定义的解析规则

StarRocks 按以下固定规则解析同步物化视图的查询语句，与执行 CREATE MATERIALIZED VIEW 的会话设置无关。此后每次重新解析该定义（例如 FE 重启后，或从备份恢复物化视图后）都沿用同样的规则，因此定义的含义保持不变：

- 除当前 Catalog 和 `sql_mode` 外，会话变量一律取默认值。执行 CREATE MATERIALIZED VIEW 时生效的 `sql_mode` 随物化视图一同记录，此后始终按该值解析。
- 以基表所在的数据库作为当前数据库。未指定数据库的函数名（例如 UDF）在该数据库中查找。
- 带数据库名限定的列名，按 FROM 子句中写明的数据库解析；FROM 子句没有写数据库时，按基表所在数据库的当前名称解析。因此，如果列名带了数据库名，FROM 子句中也要写明数据库，否则数据库改名后该物化视图将不可用。

查询语句中不能使用以下内容：

- 子查询。
- 用户变量（`@var`）和系统变量（`@@var`）。
- 读取 FE 元数据的函数（例如 `inspect_table_partition_info`）以及 URL 预签名函数（例如 `get_presigned_url`）。
- 自动生成的列名与基表列同名的表达式。例如，基表已有名为 `mv_sum_v` 的列时，不能使用 `SUM(v)`。

### 在存算分离 Range 分布表上创建

对于满足条件的存算分离 [Range 分布表](../../../table_design/data_distribution/Data_distribution.md)，可以使用普通的 `CREATE MATERIALIZED VIEW ... AS SELECT` 语句。创建 Range 分布基表时，不指定 `DISTRIBUTED BY`。下例中，基表按 `id` 排序，物化视图按 `store_id` 分组；过滤条件使用的列无需出现在视图的输出中。

```sql
SET enable_range_distribution = true;

CREATE TABLE range_sales (
    id BIGINT NOT NULL,
    store_id INT NOT NULL,
    amount BIGINT,
    is_valid INT
)
DUPLICATE KEY(id)
ORDER BY(id);

CREATE MATERIALIZED VIEW range_store_amount AS
SELECT store_id, SUM(amount)
FROM range_sales
WHERE is_valid > 0
GROUP BY store_id;
```

物化视图拥有独立的 Range Tablet 布局和排序键。对于聚合视图，所有分组键都作为排序键，无需与基表的 `ORDER BY` 相同。历史数据在线构建，后续 INSERT 和导入操作同步维护视图。基表和视图的 Tablet 均支持通过 `ALTER TABLE ... SPLIT TABLETS` 和 `ALTER TABLE ... MERGE TABLETS` 进行分裂与合并；如需操作视图的布局，请指定其 Tablet ID。合并仍要求源 Tablet 不包含共享文件，Compaction 可以清除分裂产生的共享文件。当前创建任务达到 `FINISHED` 后，才能继续创建同一基表的其他同步物化视图或 Rollup。

现有的单表、表达式和基表模型限制仍然适用。Range 同步物化视图不支持存算一体集群或主键基表。基表包含 `AUTO_INCREMENT` 列时，视图列不能由该列计算得出，但可以直接选择该列，或在 `WHERE` 子句中按该列过滤。创建时，每个逻辑分区必须恰好对应一个物理分区，支持多个逻辑分区。创建前，请完成所有 FE 的协调升级：旧版本 FE 无法安全地恢复此类 Range 视图的元数据。对此类视图执行 tablet 切分或合并前，还需升级所有 CN。

自 v4.2.1 起支持在设置了 `colocate_with` 的基表上创建同步物化视图。基表设置了 `colocate_with` 时，视图的排序键必须以 Colocated Column 开头，列的顺序和类型均须与之一致。同步物化视图的排序键是 `SELECT` 列表开头的非聚合列，顺序与 `SELECT` 中一致；如果视图不含 `GROUP BY`、聚合函数或 `DISTINCT`，排序键取 `SELECT` 列表的前缀（最多三列、不超过 36 字节；遇到 VARCHAR 列时取到该列为止，遇到不能作为键的类型（如 FLOAT、DOUBLE）时在该列之前截止），`ORDER BY` 对它不起作用。如需为这类视图自行指定排序键，请改用 `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)`。

Range 同步物化视图不支持表达式生成的 MV 列名与真实基表列重名。例如，基表已包含 `mv_sum_v` 时，不能使用 `SUM(v)`。请重命名冲突的基表列，或在支持别名的表达式中使用其他别名。直接选择名称以 `mv_` 开头的真实基表列仍受支持。

如果 schema 变更或列重命名会使仍保留的 MV 表达式或 `WHERE` 子句无法解析，或改变已存储的聚合状态签名，则会拒绝该操作，包括删除被引用的 Struct 字段。添加字段和删除未引用字段仍受支持。请先删除受影响的视图。仅从指定视图中删除列不会删除其基表源列。

### 查询同步物化视图

因为同步物化视图本质上是基表的索引而不是物理表，所以您只能使用 Hint `[_SYNC_MV_]` 查询同步物化视图：

```SQL
-- 请勿省略 Hint 中的括号[]。
SELECT * FROM <mv_name> [_SYNC_MV_];
```

:::note
目前，StarRocks 会自动为同步物化视图中的列生成名称。您为同步物化视图中的列指定的 Alias 将无法生效。
:::

### 同步物化视图查询自动改写

使用同步物化视图查询时，原始查询语句将会被自动改写并用于查询物化视图中保存的中间结果。

下表展示了原始查询聚合函数和构建同步物化视图用到的聚合函数的匹配关系。您可以根据业务场景选择对应的聚合函数构建同步物化视图。

| **原始查询聚合函数**                                   | **物化视图构建聚合函数** |
| ------------------------------------------------------ | ------------------------ |
| sum                                                    | sum                      |
| min                                                    | min                      |
| max                                                    | max                      |
| count                                                  | count                    |
| bitmap_union, bitmap_union_count, count(distinct)      | bitmap_union             |
| hll_raw_agg, hll_union_agg, ndv, approx_count_distinct | hll_union                |

除了上述函数外，从 StarRocks v3.4.0 开始，同步物化视图还支持通用聚合函数。有关通用聚合函数的更多信息，请参见[通用聚合函数状态](../../../table_design/table_types/aggregate_table.md#use-generic-aggregate-states-in-materialized-views)。

```SQL
-- Create a synchronous materialized view test_mv1 to store aggregate states.
CREATE MATERIALIZED VIEW test_mv1 
AS
SELECT 
    dt,
    -- Original aggregate functions.
    min(id) AS min_id,
    max(id) AS max_id,
    sum(id) AS sum_id,
    bitmap_union(to_bitmap(id)) AS bitmap_union_id,
    hll_union(hll_hash(id)) AS hll_union_id,
    percentile_union(percentile_hash(id)) AS percentile_union_id,
    -- Generic aggregate state functions.
    ds_hll_count_distinct_union(ds_hll_count_distinct_state(id)) AS hll_id,
    avg_union(avg_state(id)) AS avg_id,
    array_agg_union(array_agg_state(id)) AS array_agg_id,
    min_by_union(min_by_state(province, id)) AS min_by_province_id
FROM t1
GROUP BY dt;
```

### Schema 变更与可用性 \{#schema-changes-and-availability}

同步物化视图存在期间，基表上的以下 schema 变更会被拒绝，报错信息会提示先删除该物化视图：

- 导致表达式列（物化视图中由表达式计算得出的列）的类型发生变化，例如修改表达式所引用基表列的类型。
- 导致物化视图的表达式或 WHERE 子句改为引用其他基表列，例如新增或重命名列后，定义中的列名指向了另一列。
- 导致定义无法再解析，例如删除定义引用的列。
- 新增与表达式列同名的基表列。
- 重命名物化视图使用的列。
- 物化视图无法解析或定义已变化（见下文）期间的任何 schema 变更。

FE 重启等情况下，StarRocks 会按基表当前的表结构重新解析每个同步物化视图的定义。如果定义已无法解析，或解析结果与物化视图不再一致，该物化视图即失效：[SHOW MATERIALIZED VIEWS](SHOW_MATERIALIZED_VIEW.md) 和 [`information_schema.materialized_views`](../../information_schema/materialized_views.md) 中的 `is_active` 为 `false`，`inactive_reason` 给出原因。失效的同步物化视图不再用于查询改写，通过 `[_SYNC_MV_]` 直接查询会报以下错误：

```Plain
Synchronous materialized view <mv_name> is not available; see SHOW MATERIALIZED VIEWS
```

同步物化视图在以下两种情况下失效：

- 定义已变化：定义仍可解析，但某个表达式列的类型与创建时不同；或者有基表列与表达式列同名；或者该物化视图由早期版本创建，为查询改写保存的定义文本已与它不一致。导入基表时仍会写入该物化视图，但在删除并重新创建该物化视图之前，基表上的 schema 变更都会被拒绝。
- 无法解析：按基表当前的表结构已无法解析该定义，例如定义调用的函数已被删除。在删除该物化视图之前，导入基表都会失败并报以下错误。DROP MATERIALIZED VIEW 仍可正常执行。

```Plain
Cannot load into table <table_name>: synchronous materialized view <mv_name> is unresolvable: <reason>. Drop the materialized view to resume loading.
```

FE 监控指标 [`mv_sync_inactive_count`](../../../administration/management/monitoring/metrics-materialized_view.md#mv_sync_inactive_count) 按上述两种情况分别统计失效的同步物化视图数量，标签 `state` 的取值为 `definition_changed` 或 `unresolvable`。

以上规则仅适用于通过 CREATE MATERIALIZED VIEW 创建的物化视图，不影响通过 CREATE TABLE 的 ROLLUP 子句或 `ALTER TABLE ... ADD ROLLUP` 创建的 Rollup。

## 异步物化视图

### 语法

```SQL
CREATE MATERIALIZED VIEW [IF NOT EXISTS] [database.]<mv_name>
[COMMENT ""]
-- 必须至少指定 `distribution_desc` 和 `refresh_scheme` 其中之一。
-- distribution_desc
[DISTRIBUTED BY HASH(<bucket_key>[,<bucket_key2> ...]) [BUCKETS <bucket_number>]]
-- refresh_desc
[REFRESH 
-- refresh_moment
    [IMMEDIATE | DEFERRED]
-- refresh_scheme
    [ON_CHANGE
     | {ASYNC | SCHEDULE} [START (<start_time>)] EVERY (INTERVAL <refresh_interval>)
     | MANUAL]
]
-- partition_expression
[PARTITION BY 
  [ <partition_column> [,...] ] | [ <date_function_expr> ]
]
-- order_by_expression
[ORDER BY (<sort_key>)]
[PROPERTIES ("key"="value", ...)]
AS 
<query_statement>
```

### 参数

**mv_name**（必填）

物化视图的名称。命名要求如下：

- 必须由字母（a-z 或 A-Z）、数字（0-9）或下划线（_）组成，且只能以字母开头。
- 总长度不能超过 64 个字符。
- 视图名大小写敏感。

:::note
同一张基表可以创建多个异步物化视图，但同一数据库内的异步物化视图名称不可重复。
:::

**COMMENT**（选填）

物化视图的注释。注意建立物化视图时 `COMMENT` 必须在 `mv_name` 之后，否则创建失败。

**distribution_desc**（选填）

异步物化视图的分布方式。StarRocks 支持哈希分桶和随机分桶（自 3.1 版本起）。在存算分离模式下同时启用 `enable_range_distribution` 与 `enable_mv_range_distribution` 时，省略该参数会选择 Range 分布。否则，`refresh_mode` 非 `INCREMENTAL` 的物化视图使用随机分桶，并由 StarRocks 自动设置分桶数量。`refresh_mode` 为 `INCREMENTAL` 的物化视图使用不同的分布规则。详细信息，请参见[增量物化视图](#增量物化视图)。

:::info
创建异步物化视图时必须至少指定 `distribution_desc` 和 `refresh_scheme` 其中之一。
:::

- **哈希分桶**：

  语法

  ```SQL
  DISTRIBUTED BY HASH (<bucket_key1>[,<bucket_key2> ...]) [BUCKETS <bucket_number>]
  ```

  更多信息，请参见 [分桶](../../../table_design/data_distribution/Data_distribution.md#分桶)。

  > **说明**
  >
  > 自 2.5.7 版本起，StarRocks 支持在建表和新增分区时自动设置分桶数量 (BUCKETS)，您无需手动设置分桶数量。更多信息，请参见 [设置分桶数量](../../../table_design/data_distribution/Data_distribution.md#设置分桶数量)。

- **随机分桶**：

  如果您选择随机分桶方式，并且自动设置分桶数量，则无需指定 `distribution_desc`。如果您需要手动设置分桶数，请使用以下语法：

  ```SQL
  DISTRIBUTED BY RANDOM BUCKETS <bucket_number>
  ```

  > **注意**
  >
  > 采用随机分桶方式的异步物化视图不支持设置 Colocation Group。

  更多信息，请参见 [随机分桶](../../../table_design/data_distribution/Data_distribution.md#随机分桶自-v31)。

**refresh_moment**（选填）

物化视图的刷新时刻。默认值：`IMMEDIATE`。有效值：

- `IMMEDIATE`：异步物化视图创建成功后立即刷新。
- `DEFERRED`：异步物化视图创建成功后不进行刷新。您可以通过手动调用或创建定时任务触发刷新。

**refresh_scheme**（选填）

:::note
- 创建异步物化视图时必须至少指定 `distribution_desc` 和 `refresh_scheme` 其中之一。
- 外表物化视图不支持**由基表数据变更触发的**自动刷新。仅支持**异步定时**刷新和手动刷新。
:::

物化视图的刷新方式。该参数支持如下值：

- `ON_CHANGE`: 基表变更触发模式。每当基表数据发生变化时，物化视图会自动刷新。该模式仅适用于基表全部为 StarRocks 内表或物化视图的物化视图。基于外表创建 `ON_CHANGE` 物化视图会失败。为兼容旧版本，`ASYNC`（不带 `EVERY`）仍然被接受，但 `SHOW CREATE MATERIALIZED VIEW` 输出该模式时始终使用 `ON_CHANGE`。
- `SCHEDULE [START (<start_time>)] EVERY(INTERVAL <interval>)`: 定时刷新模式。物化视图将按照定义的间隔定时刷新。您可以使用 `DAY`（天）、`HOUR`（小时）、`MINUTE`（分钟）和 `SECOND`（秒）作为单位指定间隔，格式为 `EVERY (interval n day/hour/minute/second)`。默认值为 `10 MINUTE`（10 分钟）。您还可以进一步指定刷新起始时间，格式为 `START('yyyy-MM-dd hh:mm:ss')`。如未指定起始时间，默认使用当前时间。示例：`SCHEDULE START ('2023-09-12 16:30:25') EVERY (INTERVAL 5 MINUTE)`。为兼容旧版本，`ASYNC [START (...)] EVERY (...)` 仍然被接受，但 `SHOW CREATE MATERIALIZED VIEW` 输出的定时刷新部分始终使用 `SCHEDULE`。
- `MANUAL`: 手动刷新模式。除非手动触发刷新任务，否则物化视图不会刷新。

如果不指定该参数，则默认使用 MANUAL 方式。

**partition_expression**（选填）

异步物化视图的分区表达式。如不指定该参数，则默认物化视图为无分区。

该参数支持如下值：

- `partition_column`：用于分区的列。形如 `PARTITION BY dt`，表示按照 `dt` 列进行分区。
- `date_function_expr`：用于分区的日期函数复杂表达式。
  - `date_trunc` 函数：形如 `PARTITION BY date_trunc("MONTH", dt)`，表示将 `dt` 列截断至以月为单位进行分区。date_trunc 函数支持截断的单位包括 `YEAR`、`MONTH`、`WEEK`、`DAY`、`HOUR` 以及 `MINUTE`。其中 `WEEK` 自 v3.3.1 起支持。
  - `str2date` 函数：用于将基表的字符串类型分区键转化为物化视图的分区键所需的日期类型。`PARTITION BY str2date(dt, "%Y%m%d")` 表示 `dt` 列是一个 STRING 类型日期，其日期格式为 `"%Y%m%d"`。`str2date` 函数支持多种日期格式。更多信息，参考[str2date](../../sql-functions/date-time-functions/str2date.md)。自 v3.1.4 起支持。
  - `time_slice` 函数：从 v3.1 开始，您可以进一步使用 time_slice 函数根据指定的时间粒度周期，将给定的时间转化到其所在的时间粒度周期的起始或结束时刻，例如在 SELECT 列表中使用 `time_slice(dt, INTERVAL 7 DAY) AS mv_dt`，并指定 `PARTITION BY date_trunc("MONTH", mv_dt)`，其中 time_slice 的时间粒度必须比 `date_trunc` 的时间粒度更细。PARTITION BY 子句中的 `date_trunc` 不支持嵌套 `time_slice`，因为其第二个参数必须为列。你可以使用它们来指定一个比分区键更细时间粒度的 GROUP BY 列，例如，`GROUP BY time_slice(dt, INTERVAL 1 MINUTE) PARTITION BY date_trunc('DAY', ts)`。

自 v3.5.0 起，异步物化视图支持多列分区表达式。您可以为物化视图指定多个分区列映射基表的全部或者部分分区列。

**多列分区表达式相关说明**:

- 当前物化视图支持的多列分区只能与基表的分区列直接映射，不支持基表分区列+函数表达式加工后映射。
- 由于 Iceberg 分区表达式支持 Transform 功能，若 Iceberg 的分区表达式映射到 StarRocks 时，需要额外处理分区表达式。以下为两者对应关系：

  | Iceberg Transform | Iceberg 分区表达式      | 物化视图分区表达式             |
  | ----------------- | --------------------- | ---------------------------- |
  | Identity          | `<col>`               | `<col>`                      |
  | hour              | `hour(<col>)`         | `date_trunc('hour', <col>)`  |
  | day               | `day(<col>)`          | `date_trunc('day', <col>)`   |
  | month             | `month(<col>)`        | `date_trunc('month', <col>)` |
  | year              | `year(<col>)`         | `date_trunc('year', <col>)`  |
  | bucket            | `bucket(<col>, <n>)`  | Not supported                |
  | truncate          | `truncate(<col>)`     | Not supported                |

- 对于非 Iceberg 类型的分区列，因不涉及分区表达式计算，创建物化视图时只需直接选择映射，不需要额外的分区表达式处理。

有关多列分区表达式的详细指导，参考 [示例五](#示例)。

**order_by_expression**（选填）

异步物化视图的排序键。如不指定该参数，StarRocks 从 SELECT 列中选择部分前缀作为排序键，例如：`select a, b, c, d` 中, 排序列可能为 `a` 和 `b`。此参数自 StarRocks 3.0 起支持。

> **注意**
> 物化视图中有两种不同的 `ORDER BY` 用法：
> - CREATE MATERIALIZED VIEW 语句中的 `ORDER BY` 定义物化视图的排序键，有助于基于排序键加速查询。这不会影响物化视图的基于 SPJG 的透明加速能力，但不保证物化视图查询结果的全局排序。
> - 物化视图查询定义中的 `ORDER BY` 保证查询结果的全局排序，但会阻止物化视图用于基于 SPJG 的透明查询改写。因此，如果物化视图用于查询改写，则不应在物化视图的查询定义中使用 `ORDER BY`。

**INDEX**（选填）

异步物化视图支持Bitmap和BloomFilter索引以加速查询性能，其使用方式同普通Table一样。关于Bitmap和BloomFilter索引的使用场景及信息，可以参考：[Bitmap 索引](../../../table_design/indexes/Bitmap_index.md)和[Bloom filter 索引](../../../table_design/indexes/Bloomfilter_index.md)。

使用Bitmap索引：
```
-- 创建索引
CREATE INDEX <index_name> ON <mv_name>(<column_name>) USING BITMAP COMMENT '<comment>';

-- 查看创建索引进程
SHOW ALTER TABLE COLUMN;

-- 查看索引
SHOW INDEXES FROM <mv_name>;

-- 删除索引
DROP INDEX <index_name> ON <mv_name>;
```

使用BloomFilter索引：
```
-- 创建索引
ALTER MATERIALIZED VIEW <mv_name> SET ("bloom_filter_columns" = "<col1,col2,col3,...>");

-- 查看索引
SHOW CREATE MATERIALIZED VIEW <mv_name>;

-- 删除索引
ALTER MATERIALIZED VIEW <mv_name> SET ("bloom_filter_columns" = "");
```

#### PROPERTIES（选填）

异步物化视图的属性。您可以使用 [ALTER MATERIALIZED VIEW](ALTER_MATERIALIZED_VIEW.md) 修改已有异步物化视图的属性。

- `session.`: 如果您想要更改与物化视图相关的 Session 变量属性，必须在属性前添加 `session.` 前缀，例如，`session.insert_timeout`。对于非 Session 属性，例如，`mv_rewrite_staleness_second`，则无需指定前缀。
- `replication_num`：创建物化视图副本数量。
- `storage_medium`：存储介质类型。有效值：`HDD` 和 `SSD`。
- `storage_cooldown_time`: 当设置存储介质为 SSD 时，指定该分区在该时间点之后从 SSD 降冷到 HDD，设置的时间必须大于当前时间。如不指定该属性，默认不进行自动降冷。取值格式为："yyyy-MM-dd HH:mm:ss"。
- `bloom_filter_columns`：开启 Bloom Filter 索引的列名数组。有关使用 Bloom Filter 索引，参见 [Bloom filter 索引](../../../table_design/indexes/Bloomfilter_index.md)。
- `partition_ttl`: 物化视图分区的生存时间 (TTL)。数据在指定的时间范围内的分区将被保留，过期的分区将被自动删除。单位：`YEAR`、`MONTH`、`DAY`、`HOUR` 和 `MINUTE`。例如，您可以将此属性设置为 `2 MONTH`（2个月）。建议您使用此属性，不推荐使用 `partition_ttl_number`。该属性自 v3.1.5 起支持。
- `partition_ttl_number`：需要保留的最近的物化视图分区数量。对于分区开始时间小于当前时间的分区，当数量超过该值之后，多余的分区将会被删除。StarRocks 将根据 FE 配置项 `dynamic_partition_check_interval_seconds` 中的时间间隔定期检查物化视图分区，并自动删除过期分区。在[动态分区](../../../table_design/data_distribution/dynamic_partitioning.md)场景下，提前创建的未来分区将不会被纳入 TTL 考虑。默认值：`-1`。当值为 `-1` 时，将保留物化视图所有分区。
- `partition_refresh_number`：单次刷新中，最多刷新的分区数量。如果需要刷新的分区数量超过该值，StarRocks 将拆分这次刷新任务，并分批完成。仅当前一批分区刷新成功时，StarRocks 会继续刷新下一批分区，直至所有分区刷新完成。如果其中有分区刷新失败，将不会产生后续的刷新任务。当值为 `-1` 时，将不会拆分刷新任务。自 v3.3 起，默认值由 `-1` 变为 `1`，表示 StarRocks 每次只刷新一个分区。
- `partition_refresh_strategy`：单次刷新中物化视图的刷新策略。当值为`adaptive`，会根据基表分区的数据量来自行判断此次刷新需要刷新的分区数，此策略会极大地提高刷新效率。当值为 `strict` 时，单次刷新完全由`partition_refresh_number`来控制。如不指定该属性，则使用 FE 配置项 `default_mv_partition_refresh_strategy` 的值，自 v4.1 起为 `adaptive`，之前版本为 `strict`。取值为 `force` 时每次刷新都会刷新全部分区；对 `refresh_mode` 为 `INCREMENTAL` 的物化视图不生效，这类视图按定义就是依据基表变更增量维护的。
- `enable_mv_mirror_base_partition`：是否镜像基表实际的（可能混合粒度的）分区边界，而不再将粗粒度基表分区拆分为固定粒度分区。默认值：`false`。仅支持采用 `PARTITION BY date_trunc(<granularity>, col)`（`<granularity>` 为 `day` 及更粗粒度）的表达式 Range 分区物化视图，且 `refresh_mode` 必须为 `PCT`。开启后，基表合并的历史分区（例如由天分区合并得到的月分区）在物化视图中保持为单个粗粒度分区，近期天分区仍保持天分区，从而避免刷新放大。如果对齐后的分区范围存在相交，将自动回退到默认的 Eager 映射器。该属性一旦设为 `true`，不支持通过 `ALTER MATERIALIZED VIEW` 改回 `false`；如需拆回细粒度分区，请重建物化视图。
- `excluded_trigger_tables`：在此项属性中列出的基表，其数据产生变化时不会触发对应物化视图自动刷新。该参数仅针对导入触发式刷新，通常需要与属性 `auto_refresh_partitions_limit` 搭配使用。形式：`[db_name.]table_name`。默认值为空字符串。当值为空字符串时，任意的基表数据变化都将触发对应物化视图刷新。

- `excluded_refresh_tables`：在此项属性中列出的基表，其数据产生变化时不会更新至物化视图。形式：`[db_name.]table_name`。默认值为空字符串。当值为空字符串时，任意的基表数据变化都将触发对应物化视图刷新。

  :::tip
  `excluded_trigger_tables` 和 `excluded_refresh_tables` 的区别为：
  - `excluded_trigger_tables` 控制的是是否触发刷新，而不控制在刷新时是否参与。例如分区物化视图是A、B两个分区表 Join 所得，A、B两个表的分区一一对应。`excluded_trigger_table` 包含表 A, 一段时间内表 A 更新了分区 [1,2,3], 但因为它是 `excluded_trigger_table`，因此没有触发物化视图的刷新。此时表B更新了分区 [3]，物化视图触发了刷新，会刷新 [1,2,3] 三个分区。在这里可以看到，`excluded_trigger_table` 只是控制是否触发刷新。A 表的更新虽然不能触发物化视图刷新，但当B表的更新触发物化视图刷新时，A 表更新的分区也会被加入至刷新任务中。
  - `excluded_refresh_tables` 控制的是是否参与刷新。上述例子中，如 A 表同时存在于 `excluded_trigger_table` 和 `excluded_refresh_tables` 中时，当 B 表更新触发了物化视图刷新时，只会刷新分区[3]。
  :::

- `auto_refresh_partitions_limit`：当触发物化视图刷新时，需要刷新的最近的物化视图分区数量。您可以通过该属性限制刷新的范围，降低刷新代价，但因为仅有部分分区刷新，有可能导致物化视图数据与基表无法保持一致。默认值：`-1`。当参数值为 `-1` 时，StarRocks 将刷新所有分区。当参数值为正整数 N 时，StarRocks 会将已存在的分区按时间先后排序，并刷新当前分区和 N-1 个历史分区。如果分区数不足 N，则刷新所有已存在的分区。如果物化视图存在提前创建的未来分区，将会刷新所有提前创建的分区。该属性不支持 `refresh_mode` 为 `INCREMENTAL` 的物化视图，因为增量维护要求基线完整。如需将此类物化视图的首次全量刷新分批，请改用 `partition_refresh_number`；此后的刷新只处理基表的变更数据，不受这两个属性影响。
- `mv_rewrite_staleness_second`：只要**基表最新修改时间**与该物化视图最近一次被确认的**完整**刷新之间的差值不超过此属性指定的时间间隔，则此物化视图可直接用于查询改写，无论基表数据是否更新。由于比较的对象是基表最新修改时间（而非当前时钟时间），因此自上次完整刷新以来基表未发生变更的物化视图会一直可用于查询改写，无论经过多长时间。否则，StarRocks 通过检查基表数据是否变更决定该物化视图能否用于查询改写。请注意，仅覆盖部分分区的刷新操作（例如手动执行的 `REFRESH ... PARTITION START ... END`，或受 `auto_refresh_partitions_limit` 限制的刷新）不会更新该新鲜度基线。单位：秒。该属性自 v3.0 起支持。
- `colocate_with`：异步物化视图的 Colocation Group。更多信息请参阅 [Colocate Join](../../../using_starrocks/Colocate_join.md)。该属性自 v3.0 起支持。
- `unique_constraints` 和 `foreign_key_constraints`：创建 View Delta Join 查询改写的异步物化视图时的 Unique Key 约束和外键约束。更多信息请参阅 [异步物化视图 - 基于 View Delta Join 场景改写查询](../../../using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views.md#view-delta-join-改写)。该属性自 v3.0 起支持。

  :::note
  Unique Key 约束和外键约束仅用于查询改写。导入数据时，不保证进行外键约束校验。您必须确保导入的数据满足约束条件。
  :::

- `resource_group`: 为物化视图刷新任务设置资源组。默认值为 `default_mv_wg`，即一个系统定义的，专门用于物化视图刷新的资源组。该资源组的 `cpu_core_limit` 为 `1`，`mem_limit` 为 `0.8`。更多关于资源组信息，请参考[资源隔离](../../../administration/management/resource_management/resource_group.md)。
- `query_rewrite_consistency`: 指定当前异步物化视图的查询改写规则。该属性自 v3.2 起支持。有效值：
  - `disable`：禁用基于该异步物化视图进行自动查询改写。
  - `checked`（默认值）：仅在物化视图满足时效性要求时启用自动查询改写，即：
    - 如果未指定 `mv_rewrite_staleness_second`，则只有当物化视图的数据与所有基表中的数据一致时，才可以将其用于查询改写。
    - 如果指定了 `mv_rewrite_staleness_second`，则只有在其最近一次被确认的完整刷新在 staleness 时间间隔内时，才可以将物化视图用于查询改写。
  - `loose`：直接启用自动查询改写，无需进行一致性检查。
  - `force_mv`：从 v3.5.0 开始，StarRocks 物化视图支持通用分区表达式（Common Partition Expression）TTL。`force_mv` 语义即专门为该场景设计。当启用该语义时：
    - 如果物化视图未定义 `partition_retention_condition` 属性，则无论基表是否有更新，都强制使用进行改写。
    - 如果物化视图定义了 `partition_retention_condition` 属性:
      - 对于 TTL 范围内的分区，无论基表是否有更新，都保证改写可用。
      - 对于 TTL 范围外的分区，无论基表是否有更新，都需通过物化视图与基表之间的 Union 进行补偿。

    例如，假设物化视图定义了 `partition_retention_condition` 属性，且分区 `20241131` 已过期，而基表的 `20241203` 数据已经更新并创建，但物化视图的 `20241203` 数据尚未刷新。当物化视图定义 `query_rewrite_consistency` 为 `force_mv` 时：
    - 物化视图始终保证基于 TTL 范围内（例如 `20241201` 至 `20241203` 之间）符合 `partition_retention_condition` 条件的分区的查询可以透明改写。
    - 对于不符合 `partition_retention_condition` 条件的分区上的查询，系统会自动基于物化视图和基表的 Union 进行补偿。

    有关通用分区表达式 TTL 和 `force_mv` 语义的详细指导，参考 [示例六](#示例)。

- `storage_volume`：如果您使用存算分离集群，则需要指定创建物化视图的 Storage Volume 名称。该属性自 v3.1 版本起支持。如果未指定该属性，则使用数据库的 Storage Volume；如果数据库未设置 Storage Volume，则使用默认 Storage Volume。示例：`"storage_volume" = "def_volume"`。
- `file_bundling`：是否为异步物化视图启用 File Bundling 优化。该属性仅适用于存算分离集群，自 v4.2.1 版本起支持。如果未指定该属性，则由 FE 配置项 `enable_file_bundling`（默认值：`true`）决定。已有的物化视图在升级后仍不启用 File Bundling，可以通过 [ALTER MATERIALIZED VIEW](ALTER_MATERIALIZED_VIEW.md) 修改该属性。File Bundling 的作用以及修改该属性的限制，参见 [CREATE TABLE](../table_bucket_part_index/CREATE_TABLE.md) 中的 `file_bundling` 属性。
- `force_external_table_query_rewrite`: 是否启用基于 External Catalog 的物化视图的查询改写。该属性自 v3.2 起支持。有效值：
  - `true`（自 v3.2 变为默认值）：启用基于 External Catalog 的物化视图的查询改写。
  - `false`：禁用基于 External Catalog 的物化视图的查询改写。

  由于无法保证基表和基于 External Catalog 的物化视图之间的数据强一致，因此在 v3.2 之前的版本中默认禁用此功能。启用此功能时，物化视图将根据 `query_rewrite_consistency` 中指定的规则改写查询。
- `enable_query_rewrite`：是否使用物化视图进行查询改写。当存在大量物化视图时，基于物化视图的查询改写可能会影响优化器的耗时。通过此属性，您可以控制是否允许使用物化视图进行查询改写。该功能自 v3.3.0 起支持。有效值：
  - `default`（默认）：系统将不会针对物化视图执行语义检查，但只有 SPJG 类型的物化视图可以用于查询改写。请注意，如果启用了基于文本的查询改写，非 SPJG 类型的物化视图也可以用于查询改写。
  - `true`：系统将在创建或修改物化视图时执行语义检查。如果物化视图不符合查询改写的条件（即，物化视图的定义不是 SPJG 类型的查询），则会返回失败信息。
  - `false`：物化视图将不会用于查询改写。
- [Preview] `transparent_mv_rewrite_mode`：为 **直接针对物化视图的查询** 指定透明改写模式。此功能从 v3.3.0 版本开始支持。有效值如下：
  - `false`（默认，与早期版本行为兼容）：直接针对物化视图的查询不会被改写，仅返回物化视图中现有的数据。根据物化视图的刷新状态（数据一致性），其结果可能与直接执行物化视图定义查询的结果不同。
  - `true`：直接针对物化视图的查询将被改写，并返回最新数据，结果与物化视图定义查询的一致。请注意，当物化视图处于失效（Inactive）状态或不支持透明查询改写时，这些查询将路由至物化视图定义查询执行。
  - `transparent_or_error`：直接针对物化视图的查询将在符合条件时可以被改写。如果物化视图处于失效（Inactive）状态或不支持透明查询改写，将返回错误。
  - `transparent_or_default`：直接针对物化视图的查询将在符合条件时可以被改写。如果物化视图处于失效（Inactive）状态或不支持透明查询改写，将返回物化视图中现有的数据。
- `partition_retention_condition`：从 v3.5.0 开始，StarRocks 物化视图支持通用分区表达式（Common Partition Expression）TTL。该属性用于声明动态保留分区的表达式。不符合表达式中条件的分区将被定期删除。示例：`"partition_retention_condition" = "dt >= CURRENT_DATE() - INTERVAL 3 MONTH"`。
  - 表达式只能包含分区列和常量。不支持非分区列。
  - 通用分区表达式式处理 List 分区和 Range 分区的方式不同：
    - 对于 List 分区物化视图，StarRocks 支持通过通用分区表达式过滤删除分区。
    - 对于 Range 分区物化视图，StarRocks 只能基于 FE 的分区裁剪功能过滤删除分区。对于分区裁剪不支持的谓词，StarRocks 无法过滤删除对应的分区。

  有关通用分区表达式 TTL 和 `force_mv` 语义的详细指导，参考 [示例六](#示例)。

- `refresh_mode`：控制物化视图的刷新方式。StarRocks v4.1 中引入。仅支持 Iceberg Append-only 表。有效值：

  - `PCT`：（默认）对于分区物化视图，当基表数据发生变化时，仅刷新受影响的分区，保证该分区的数据一致性。对于非分区物化视图，基表任何数据变化都会触发全量刷新。
  - `INCREMENTAL`：仅允许进行增量刷新。如果根据定义物化视图不支持增量刷新，或遇到无法增量处理的数据，则创建或刷新的操作会失败。

**query_statement**（必填）

创建异步物化视图的查询语句，其结果即为异步物化视图中的数据。从 v3.1.6 版本开始，StarRocks 支持使用 Common Table Expression (CTE) 创建异步物化视图。

查询语句不能指定读取某张表的哪些 Tablet 或副本，即表名后不能带 `TABLET (...)` 或 `REPLICA (...)`。查询语句引用的视图同样受此限制。如果只需要物化基表的部分数据，请使用 WHERE 子句进行过滤。

### 查询异步物化视图

异步物化视图本质是一张实体表。您可以将其作为普通表进行任何**除直接导入数据**以外的操作。

### 支持数据类型

- 基于 StarRocks 内部数据目录（Default Catalog）创建的异步物化视图支持以下数据类型：

  - **日期类型**：DATE、DATETIME
  - **字符串类型**：CHAR、VARCHAR
  - **数值类型**：BOOLEAN、TINYINT、SMALLINT、INT、BIGINT、LARGEINT、FLOAT、DOUBLE、DECIMAL、PERCENTILE
  - **半结构化类型**：ARRAY、JSON、MAP（自 v3.1 起）、STRUCT（自 v3.1 起）
  - **其他类型**：BITMAP、HLL

:::note
自 v2.4.5 起支持 BITMAP、HLL 以及 PERCENTILE。
:::

- 基于 StarRocks 外部数据目录（External Catalog）创建的异步物化视图支持以下数据类型：

  - Hive Catalog

    - **数值类型**：INT/INTEGER、BIGINT、DOUBLE、FLOAT、DECIMAL
    - **日期类型**：TIMESTAMP
    - **字符串类型**：STRING、VARCHAR、CHAR
    - **半结构化类型**：ARRAY

  - Hudi Catalog

    - **数值类型**：BOOLEAN、INT、LONG、FLOAT、DOUBLE、DECIMAL
    - **日期类型**：DATE、TimeMillis/TimeMicros、TimestampMillis/TimestampMicros
    - **字符串类型**：STRING
    - **半结构化类型**：ARRAY

  - Iceberg Catalog

    - **数值类型**：BOOLEAN、INT、LONG、FLOAT、DOUBLE、DECIMAL(P, S)
    - **日期类型**：DATE、TIME、TIMESTAMP
    - **字符串类型**：STRING、UUID、FIXED(L)、BINARY
    - **半结构化类型**：LIST

### 增量物化视图

StarRocks v4.1 引入了 `refresh_mode` 参数，用于控制物化视图的刷新行为。您可以在创建每个物化视图时指定 `refresh_mode`。如果在创建物化视图时未设置 `refresh_mode`，物化视图使用 `PCT`。FE 配置项 `default_mv_refresh_mode` 已废弃，不再生效。请注意以下使用说明：

- 调整 `refresh_mode` 时存在以下限制：
  - 不能将传统物化视图（即类型为 `PCT` 的视图）更改为 `INCREMENTAL` 刷新模式。如需更改，必须重建该物化视图。
  - 当将物化视图从 `INCREMENTAL` 类型修改时，系统会检查是否支持增量刷新。如果不支持，则操作失败。
- `refresh_mode` 为 `INCREMENTAL` 的物化视图不支持指定分区刷新。`INCREMENTAL` 类型的物化视图，如果尝试指定分区刷新，会抛出异常。

#### 分布方式

`refresh_mode` 为 `INCREMENTAL` 的物化视图遵循以下分布规则：

- 如果省略 `distribution_desc`，仅当处于存算分离模式且 `enable_range_distribution` 与 `enable_mv_range_distribution` 均已启用时，StarRocks 才使用 Range 分布。其他情况下，StarRocks 回退到基于目标表全部 Key 列的哈希分布。
- Range 分布没有用户可指定的 `DISTRIBUTED BY RANGE` 语法，无法显式指定。
- 如果显式指定哈希分布或随机分布，StarRocks 会将其归一化为基于目标表全部 Key 列的哈希分布，并保留显式指定的分桶数量。
- Range 分布的分区初始只有一个 Tablet，覆盖写刷新所写入的替换分区同样如此，这类刷新原本只能由单个节点写入。为此 StarRocks 会对该次刷新写入的 Tablet 进行预分裂，区间边界由内部 Row ID 列推导，不采样任何数据。该行为分两种情况生效：若物化视图的 Row ID 是刷新查询计算出的指纹，则该次刷新覆盖写的各分区均分预估的输出量，只要预估输出所需的 Tablet 数多于分区数，就会预分裂其中最多 `tablet_pre_split_max_partitions_per_load` 个分区；若 Row ID 由存储引擎生成，则仅当该次刷新只覆盖写单个分区时才会预分裂，例如新建视图的首次刷新。这是尽力而为的优化：其他情况下刷新将不做预分裂，原因记录在 `starrocks_fe_tablet_pre_split_eligibility_skipped` 中。将 `enable_tablet_pre_split_for_mv_refresh` 设为 `false` 可关闭该行为。

#### 排序键

`refresh_mode` 为 `INCREMENTAL` 的物化视图是以内部 Row ID 列为主键的主键表，因此 `ORDER BY` 定义的是独立的排序键，不会成为主键的一部分。

- 对于哈希分布或随机分布的物化视图，排序键即 `ORDER BY` 指定的列。
- 对于 Range 分布的物化视图，**不支持 `ORDER BY`**：排序键决定 Tablet 的区间边界，必须与主键相同，而该主键列无法由用户指定。如需排序键，请显式指定 `DISTRIBUTED BY HASH(...)`。
- 如果省略 `ORDER BY`，物化视图按其主键排序。

#### 支持的增量算子

增量刷新仅支持基表的追加（append-only）操作。如果在基表上执行了不支持的操作（如 `UPDATE`、`MERGE` 或 `OVERWRITE`），当 `refresh_mode` 设置为 `INCREMENTAL` 时，物化视图刷新将失败。

当前支持以下增量刷新操作符：

| 操作符                          | 是否支持增量刷新                                                                                                   |
|---------------------------------|-------------------------------------------------------------------------------------------------------------------|
| Select                          | 支持                                                                                                              |
| From `<Table>`                  | 仅支持 Iceberg 表，不支持其他类型表                                                                              |
| Filter                          | 支持                                                                                                              |
| Group By 聚合                   | 支持  <ul><li>暂不支持含有 `distinct` 的聚合函数。</li><li>暂不支持无 GROUP BY 的聚合。</li><li>暂不支持以复杂类型（ARRAY、MAP、STRUCT）的列作为 GROUP BY 或 SELECT DISTINCT 的键，此类键在 CREATE 时即被拒绝。</li></ul>     |
| Inner Join                      | 支持                                                                                                              |
| Union All                       | 支持                                                                                                              |
| Left/Right/Full Outer Join      | 暂不支持                                                                                                          |

:::note
- 虽然上述大部分操作符支持增量刷新，但某些操作符组合当前存在以下限制：  
  - 支持 join 后聚合和 union 后聚合的增量计算。
  - 但不支持聚合后做 join 或聚合后做 union all 的增量计算。
:::

## 注意事项

- 当前版本暂时不支持同时创建多个物化视图。仅当当前创建任务完成时，方可执行下一个创建任务。

- 关于同步物化视图：

  - 同步物化视图仅支持单列聚合函数，不支持形如 `sum(a+b)` 的查询语句。
  - 同步物化视图仅支持对同一列数据使用一种聚合函数，不支持形如 `select sum(a), min(a) from table` 的查询语句。
  - 同步物化视图中使用聚合函数需要与 GROUP BY 语句一起使用，且 SELECT 的列中至少包含一个分组列。
  - 同步物化视图创建语句不支持 JOIN 以及 GROUP BY 的 HAVING 子句。
  - 使用 ALTER TABLE DROP COLUMN 删除基表中特定列时，需要保证该基表所有同步物化视图中不包含被删除列，否则无法进行删除操作。如果必须删除该列，则需要将所有包含该列的同步物化视图删除，然后进行删除列操作。
  - 为一张表创建过多的同步物化视图会影响导入的效率。导入数据时，同步物化视图和基表数据将同步更新，如果一张基表包含 n 个物化视图，向基表导入数据时，其导入效率大约等同于导入 n 张表，数据导入的速度会变慢。

- 关于嵌套异步物化视图：

  - 每个异步物化视图的刷新方式仅影响当前物化视图。
  - 当前 StarRocks 不对嵌套层数进行限制。生产环境中建议嵌套层数不超过三层。

- 关于外部数据目录异步物化视图：

  - 外部数据目录物化视图仅支持异步定时刷新和手动刷新。
  - 物化视图中的数据不保证与外部数据目录的数据强一致。
  - 目前暂不支持基于资源（Resource）构建物化视图。
  - StarRocks 目前无法感知外部数据目录基表数据是否发生变动，所以每次刷新会默认刷新所有分区。您可以通过手动刷新方式指定刷新部分分区。

## 示例

### 同步物化视图示例

基表结构为：

```sql
mysql> desc duplicate_table;
+-------+--------+------+------+---------+-------+
| Field | Type   | Null | Key  | Default | Extra |
+-------+--------+------+------+---------+-------+
| k1    | INT    | Yes  | true | N/A     |       |
| k2    | INT    | Yes  | true | N/A     |       |
| k3    | BIGINT | Yes  | true | N/A     |       |
| k4    | BIGINT | Yes  | true | N/A     |       |
+-------+--------+------+------+---------+-------+
```

1. 创建一个仅包含原始表 （k1，k2）列的物化视图。

    ```sql
    create materialized view k1_k2 as
    select k1, k2 from duplicate_table;
    ```

    物化视图的 schema 如下图，物化视图仅包含两列 k1、k2 且不带任何聚合。

    ```sql
    +-----------------+-------+--------+------+------+---------+-------+
    | IndexName       | Field | Type   | Null | Key  | Default | Extra |
    +-----------------+-------+--------+------+------+---------+-------+
    | k1_k2           | k1    | INT    | Yes  | true | N/A     |       |
    |                 | k2    | INT    | Yes  | true | N/A     |       |
    +-----------------+-------+--------+------+------+---------+-------+
    ```

2. 创建一个以 k2 为排序列的物化视图。

    ```sql
    create materialized view k2_order as
    select k2, k1 from duplicate_table order by k2;
    ```

    物化视图的 schema 如下图，物化视图仅包含两列 k2、k1，其中 k2 列为排序列，不带任何聚合。

    ```sql
    +-----------------+-------+--------+------+-------+---------+-------+
    | IndexName       | Field | Type   | Null | Key   | Default | Extra |
    +-----------------+-------+--------+------+-------+---------+-------+
    | k2_order        | k2    | INT    | Yes  | true  | N/A     |       |
    |                 | k1    | INT    | Yes  | false | N/A     | NONE  |
    +-----------------+-------+--------+------+-------+---------+-------+
    ```

3. 创建一个以 k1，k2 分组，k3 列为 SUM 聚合的物化视图。

    ```sql
    create materialized view k1_k2_sumk3 as
    select k1, k2, sum(k3) from duplicate_table group by k1, k2;
    ```

    物化视图的 schema 如下图，物化视图包含两列 k1、k2，sum(k3) 其中 k1、k2 为分组列，sum(k3) 为根据 k1、k2 分组后的 k3 列的求和值。

    由于物化视图没有声明排序列，且物化视图带聚合数据，系统默认补充分组列 k1、k2 为排序列。

    ```sql
    +-----------------+-------+--------+------+-------+---------+-------+
    | IndexName       | Field | Type   | Null | Key   | Default | Extra |
    +-----------------+-------+--------+------+-------+---------+-------+
    | k1_k2_sumk3     | k1    | INT    | Yes  | true  | N/A     |       |
    |                 | k2    | INT    | Yes  | true  | N/A     |       |
    |                 | k3    | BIGINT | Yes  | false | N/A     | SUM   |
    +-----------------+-------+--------+------+-------+---------+-------+
    ```

4. 创建一个去除重复行的物化视图。

    ```sql
    create materialized view deduplicate as
    select k1, k2, k3, k4 from duplicate_table group by k1, k2, k3, k4;
    ```

    物化视图 schema 如下图，物化视图包含 k1、k2、k3、k4 列，且不存在重复行。

    ```sql
    +-----------------+-------+--------+------+-------+---------+-------+
    | IndexName       | Field | Type   | Null | Key   | Default | Extra |
    +-----------------+-------+--------+------+-------+---------+-------+
    | deduplicate     | k1    | INT    | Yes  | true  | N/A     |       |
    |                 | k2    | INT    | Yes  | true  | N/A     |       |
    |                 | k3    | BIGINT | Yes  | true  | N/A     |       |
    |                 | k4    | BIGINT | Yes  | true  | N/A     |       |
    +-----------------+-------+--------+------+-------+---------+-------+

    ```

5. 创建一个不声明排序列的非聚合型物化视图。

    all_type_table 的 schema 如下：

    ```sql
    +-------+--------------+------+-------+---------+-------+
    | Field | Type         | Null | Key   | Default | Extra |
    +-------+--------------+------+-------+---------+-------+
    | k1    | TINYINT      | Yes  | true  | N/A     |       |
    | k2    | SMALLINT     | Yes  | true  | N/A     |       |
    | k3    | INT          | Yes  | true  | N/A     |       |
    | k4    | BIGINT       | Yes  | true  | N/A     |       |
    | k5    | DECIMAL(9,0) | Yes  | true  | N/A     |       |
    | k6    | DOUBLE       | Yes  | false | N/A     | NONE  |
    | k7    | VARCHAR(20)  | Yes  | false | N/A     | NONE  |
    +-------+--------------+------+-------+---------+-------+
    ```

    物化视图包含 k3、k4、k5、k6、k7 列，且不声明排序列，则创建语句如下：

    ```sql
    create materialized view mv_1 as
    select k3, k4, k5, k6, k7 from all_type_table;
    ```

    系统默认补充的排序列为 k3、k4、k5 三列。这三列类型的字节数之和为 4(INT) + 8(BIGINT) + 16(DECIMAL) = 28 < 36。所以补充的是这三列作为排序列。
    物化视图的 schema 如下，可以看到其中 k3、k4、k5 列的 key 字段为 true，也就是排序列。k6、k7 列的 key 字段为 false，也就是非排序列。

    ```sql
    +----------------+-------+--------------+------+-------+---------+-------+
    | IndexName      | Field | Type         | Null | Key   | Default | Extra |
    +----------------+-------+--------------+------+-------+---------+-------+
    | mv_1           | k3    | INT          | Yes  | true  | N/A     |       |
    |                | k4    | BIGINT       | Yes  | true  | N/A     |       |
    |                | k5    | DECIMAL(9,0) | Yes  | true  | N/A     |       |
    |                | k6    | DOUBLE       | Yes  | false | N/A     | NONE  |
    |                | k7    | VARCHAR(20)  | Yes  | false | N/A     | NONE  |
    +----------------+-------+--------------+------+-------+---------+-------+
    ```

6. 使用 WHERE 子句和复杂表达式创建同步物化视图。

  ```sql
  -- 创建基表 user_event
  CREATE TABLE user_event (
      ds date   NOT NULL,
      id  varchar(256)    NOT NULL,
      user_id int DEFAULT NULL,
      user_id1    varchar(256)    DEFAULT NULL,
      user_id2    varchar(256)    DEFAULT NULL,
      column_01   int DEFAULT NULL,
      column_02   int DEFAULT NULL,
      column_03   int DEFAULT NULL,
      column_04   int DEFAULT NULL,
      column_05   int DEFAULT NULL,
      column_06   DECIMAL(12,2)   DEFAULT NULL,
      column_07   DECIMAL(12,3)   DEFAULT NULL,
      column_08   JSON   DEFAULT NULL,
      column_09   DATETIME    DEFAULT NULL,
      column_10   DATETIME    DEFAULT NULL,
      column_11   DATE    DEFAULT NULL,
      column_12   varchar(256)    DEFAULT NULL,
      column_13   varchar(256)    DEFAULT NULL,
      column_14   varchar(256)    DEFAULT NULL,
      column_15   varchar(256)    DEFAULT NULL,
      column_16   varchar(256)    DEFAULT NULL,
      column_17   varchar(256)    DEFAULT NULL,
      column_18   varchar(256)    DEFAULT NULL,
      column_19   varchar(256)    DEFAULT NULL,
      column_20   varchar(256)    DEFAULT NULL,
      column_21   varchar(256)    DEFAULT NULL,
      column_22   varchar(256)    DEFAULT NULL,
      column_23   varchar(256)    DEFAULT NULL,
      column_24   varchar(256)    DEFAULT NULL,
      column_25   varchar(256)    DEFAULT NULL,
      column_26   varchar(256)    DEFAULT NULL,
      column_27   varchar(256)    DEFAULT NULL,
      column_28   varchar(256)    DEFAULT NULL,
      column_29   varchar(256)    DEFAULT NULL,
      column_30   varchar(256)    DEFAULT NULL,
      column_31   varchar(256)    DEFAULT NULL,
      column_32   varchar(256)    DEFAULT NULL,
      column_33   varchar(256)    DEFAULT NULL,
      column_34   varchar(256)    DEFAULT NULL,
      column_35   varchar(256)    DEFAULT NULL,
      column_36   varchar(256)    DEFAULT NULL,
      column_37   varchar(256)    DEFAULT NULL
  )
  PARTITION BY date_trunc("day", ds)
  DISTRIBUTED BY hash(id);
  
  -- 使用 WHERE 子句和复杂表达式创建同步物化视图
  CREATE MATERIALIZED VIEW test_mv1
  AS 
  SELECT
  ds,
  column_19,
  column_36,
  sum(column_01) as column_01_sum,
  bitmap_union(to_bitmap( user_id)) as user_id_dist_cnt,
  bitmap_union(to_bitmap(case when column_01 > 1 and column_34 IN ('1','34')   then user_id2 else null end)) as filter_dist_cnt_1,
  bitmap_union(to_bitmap( case when column_02 > 60 and column_35 IN ('11','13') then  user_id2 else null end)) as filter_dist_cnt_2,
  bitmap_union(to_bitmap(case when column_03 > 70 and column_36 IN ('21','23') then  user_id2 else null end)) as filter_dist_cnt_3,
  bitmap_union(to_bitmap(case when column_04 > 20 and column_27 IN ('31','27') then  user_id2 else null end)) as filter_dist_cnt_4,
  bitmap_union(to_bitmap( case when column_05 > 90 and column_28 IN ('41','43') then  user_id2 else null end)) as filter_dist_cnt_5
  FROM user_event
  WHERE ds >= '2023-11-02'
  GROUP BY
  ds,
  column_19,
  column_36;
  ```

### 异步物化视图示例

以下示例基于下列基表。

```SQL
CREATE TABLE `lineorder` (
  `lo_orderkey` int(11) NOT NULL COMMENT "",
  `lo_linenumber` int(11) NOT NULL COMMENT "",
  `lo_custkey` int(11) NOT NULL COMMENT "",
  `lo_partkey` int(11) NOT NULL COMMENT "",
  `lo_suppkey` int(11) NOT NULL COMMENT "",
  `lo_orderdate` int(11) NOT NULL COMMENT "",
  `lo_orderpriority` varchar(16) NOT NULL COMMENT "",
  `lo_shippriority` int(11) NOT NULL COMMENT "",
  `lo_quantity` int(11) NOT NULL COMMENT "",
  `lo_extendedprice` int(11) NOT NULL COMMENT "",
  `lo_ordtotalprice` int(11) NOT NULL COMMENT "",
  `lo_discount` int(11) NOT NULL COMMENT "",
  `lo_revenue` int(11) NOT NULL COMMENT "",
  `lo_supplycost` int(11) NOT NULL COMMENT "",
  `lo_tax` int(11) NOT NULL COMMENT "",
  `lo_commitdate` int(11) NOT NULL COMMENT "",
  `lo_shipmode` varchar(11) NOT NULL COMMENT ""
) ENGINE=OLAP
DUPLICATE KEY(`lo_orderkey`)
COMMENT "OLAP"
PARTITION BY RANGE(`lo_orderdate`)
(PARTITION p1 VALUES [("-2147483648"), ("19930101")),
PARTITION p2 VALUES [("19930101"), ("19940101")),
PARTITION p3 VALUES [("19940101"), ("19950101")),
PARTITION p4 VALUES [("19950101"), ("19960101")),
PARTITION p5 VALUES [("19960101"), ("19970101")),
PARTITION p6 VALUES [("19970101"), ("19980101")),
PARTITION p7 VALUES [("19980101"), ("19990101")))
DISTRIBUTED BY HASH(`lo_orderkey`);

CREATE TABLE IF NOT EXISTS `customer` (
  `c_custkey` int(11) NOT NULL COMMENT "",
  `c_name` varchar(26) NOT NULL COMMENT "",
  `c_address` varchar(41) NOT NULL COMMENT "",
  `c_city` varchar(11) NOT NULL COMMENT "",
  `c_nation` varchar(16) NOT NULL COMMENT "",
  `c_region` varchar(13) NOT NULL COMMENT "",
  `c_phone` varchar(16) NOT NULL COMMENT "",
  `c_mktsegment` varchar(11) NOT NULL COMMENT ""
) ENGINE=OLAP
DUPLICATE KEY(`c_custkey`)
COMMENT "OLAP"
DISTRIBUTED BY HASH(`c_custkey`);

CREATE TABLE IF NOT EXISTS `dates` (
  `d_datekey` int(11) NOT NULL COMMENT "",
  `d_date` varchar(20) NOT NULL COMMENT "",
  `d_dayofweek` varchar(10) NOT NULL COMMENT "",
  `d_month` varchar(11) NOT NULL COMMENT "",
  `d_year` int(11) NOT NULL COMMENT "",
  `d_yearmonthnum` int(11) NOT NULL COMMENT "",
  `d_yearmonth` varchar(9) NOT NULL COMMENT "",
  `d_daynuminweek` int(11) NOT NULL COMMENT "",
  `d_daynuminmonth` int(11) NOT NULL COMMENT "",
  `d_daynuminyear` int(11) NOT NULL COMMENT "",
  `d_monthnuminyear` int(11) NOT NULL COMMENT "",
  `d_weeknuminyear` int(11) NOT NULL COMMENT "",
  `d_sellingseason` varchar(14) NOT NULL COMMENT "",
  `d_lastdayinweekfl` int(11) NOT NULL COMMENT "",
  `d_lastdayinmonthfl` int(11) NOT NULL COMMENT "",
  `d_holidayfl` int(11) NOT NULL COMMENT "",
  `d_weekdayfl` int(11) NOT NULL COMMENT ""
) ENGINE=OLAP
DUPLICATE KEY(`d_datekey`)
COMMENT "OLAP"
DISTRIBUTED BY HASH(`d_datekey`);

CREATE TABLE IF NOT EXISTS `supplier` (
  `s_suppkey` int(11) NOT NULL COMMENT "",
  `s_name` varchar(26) NOT NULL COMMENT "",
  `s_address` varchar(26) NOT NULL COMMENT "",
  `s_city` varchar(11) NOT NULL COMMENT "",
  `s_nation` varchar(16) NOT NULL COMMENT "",
  `s_region` varchar(13) NOT NULL COMMENT "",
  `s_phone` varchar(16) NOT NULL COMMENT ""
) ENGINE=OLAP
DUPLICATE KEY(`s_suppkey`)
COMMENT "OLAP"
DISTRIBUTED BY HASH(`s_suppkey`);

CREATE TABLE IF NOT EXISTS `part` (
  `p_partkey` int(11) NOT NULL COMMENT "",
  `p_name` varchar(23) NOT NULL COMMENT "",
  `p_mfgr` varchar(7) NOT NULL COMMENT "",
  `p_category` varchar(8) NOT NULL COMMENT "",
  `p_brand` varchar(10) NOT NULL COMMENT "",
  `p_color` varchar(12) NOT NULL COMMENT "",
  `p_type` varchar(26) NOT NULL COMMENT "",
  `p_size` int(11) NOT NULL COMMENT "",
  `p_container` varchar(11) NOT NULL COMMENT ""
) ENGINE=OLAP
DUPLICATE KEY(`p_partkey`)
COMMENT "OLAP"
DISTRIBUTED BY HASH(`p_partkey`);

create table orders ( 
    dt date NOT NULL, 
    order_id bigint NOT NULL, 
    user_id int NOT NULL, 
    merchant_id int NOT NULL, 
    good_id int NOT NULL, 
    good_name string NOT NULL, 
    price int NOT NULL, 
    cnt int NOT NULL, 
    revenue int NOT NULL, 
    state tinyint NOT NULL 
) 
PRIMARY KEY (dt, order_id) 
PARTITION BY RANGE(`dt`) 
( PARTITION p20210820 VALUES [('2021-08-20'), ('2021-08-21')), 
PARTITION p20210821 VALUES [('2021-08-21'), ('2021-08-22')) ) 
DISTRIBUTED BY HASH(order_id)
PROPERTIES (
    "replication_num" = "3", 
    "enable_persistent_index" = "true"
);
```

示例一：从源表创建非分区物化视图

```SQL
-- 创建一个按 lo_custkey 排序的非分区物化视图
CREATE MATERIALIZED VIEW lo_mv1
DISTRIBUTED BY HASH(`lo_orderkey`)
ORDER BY (`lo_custkey`)
REFRESH ON_CHANGE
AS
select
    lo_orderkey, 
    lo_custkey, 
    sum(lo_quantity) as total_quantity, 
    sum(lo_revenue) as total_revenue, 
    count(lo_shipmode) as shipmode_count
from lineorder 
group by lo_orderkey, lo_custkey;
```

示例二：从源表创建分区物化视图

```SQL
-- 创建一个按 `lo_orderdate` 分区并按 `lo_custkey` 排序的分区物化视图
CREATE MATERIALIZED VIEW lo_mv2
PARTITION BY `lo_orderdate`
DISTRIBUTED BY HASH(`lo_orderkey`)
ORDER BY (`lo_custkey`)
REFRESH SCHEDULE START('2023-07-01 10:00:00') EVERY (interval 1 day)
AS
select
    lo_orderkey,
    lo_orderdate,
    lo_custkey, 
    sum(lo_quantity) as total_quantity, 
    sum(lo_revenue) as total_revenue, 
    count(lo_shipmode) as shipmode_count
from lineorder 
group by lo_orderkey, lo_orderdate, lo_custkey;
```

```SQL
-- 使用 date_trunc 函数将 `dt` 列截断至以月为单位进行分区。
CREATE MATERIALIZED VIEW order_mv1
PARTITION BY date_trunc('month', `dt`)
DISTRIBUTED BY HASH(`order_id`)
REFRESH SCHEDULE START('2023-07-01 10:00:00') EVERY (interval 1 day)
AS
select
    dt,
    order_id,
    user_id,
    sum(cnt) as total_cnt,
    sum(revenue) as total_revenue, 
    count(state) as state_count
from orders
group by dt, order_id, user_id;
```

示例三：创建异步物化视图

```SQL
CREATE MATERIALIZED VIEW flat_lineorder
DISTRIBUTED BY HASH(`lo_orderkey`)
REFRESH MANUAL
AS
SELECT
    l.LO_ORDERKEY AS LO_ORDERKEY,
    l.LO_LINENUMBER AS LO_LINENUMBER,
    l.LO_CUSTKEY AS LO_CUSTKEY,
    l.LO_PARTKEY AS LO_PARTKEY,
    l.LO_SUPPKEY AS LO_SUPPKEY,
    l.LO_ORDERDATE AS LO_ORDERDATE,
    l.LO_ORDERPRIORITY AS LO_ORDERPRIORITY,
    l.LO_SHIPPRIORITY AS LO_SHIPPRIORITY,
    l.LO_QUANTITY AS LO_QUANTITY,
    l.LO_EXTENDEDPRICE AS LO_EXTENDEDPRICE,
    l.LO_ORDTOTALPRICE AS LO_ORDTOTALPRICE,
    l.LO_DISCOUNT AS LO_DISCOUNT,
    l.LO_REVENUE AS LO_REVENUE,
    l.LO_SUPPLYCOST AS LO_SUPPLYCOST,
    l.LO_TAX AS LO_TAX,
    l.LO_COMMITDATE AS LO_COMMITDATE,
    l.LO_SHIPMODE AS LO_SHIPMODE,
    c.C_NAME AS C_NAME,
    c.C_ADDRESS AS C_ADDRESS,
    c.C_CITY AS C_CITY,
    c.C_NATION AS C_NATION,
    c.C_REGION AS C_REGION,
    c.C_PHONE AS C_PHONE,
    c.C_MKTSEGMENT AS C_MKTSEGMENT,
    s.S_NAME AS S_NAME,
    s.S_ADDRESS AS S_ADDRESS,
    s.S_CITY AS S_CITY,
    s.S_NATION AS S_NATION,
    s.S_REGION AS S_REGION,
    s.S_PHONE AS S_PHONE,
    p.P_NAME AS P_NAME,
    p.P_MFGR AS P_MFGR,
    p.P_CATEGORY AS P_CATEGORY,
    p.P_BRAND AS P_BRAND,
    p.P_COLOR AS P_COLOR,
    p.P_TYPE AS P_TYPE,
    p.P_SIZE AS P_SIZE,
    p.P_CONTAINER AS P_CONTAINER FROM lineorder AS l 
INNER JOIN customer AS c ON c.C_CUSTKEY = l.LO_CUSTKEY
INNER JOIN supplier AS s ON s.S_SUPPKEY = l.LO_SUPPKEY
INNER JOIN part AS p ON p.P_PARTKEY = l.LO_PARTKEY;
```

示例四：创建分区物化视图，并将基表 STRING 类型分区键转化为日期类型作为异步物化视图分区键。

```sql
-- 创建分区键为 STRING 类型的基表。
CREATE TABLE `part_dates` (
  `d_date` varchar(20) DEFAULT NULL,
  `d_dayofweek` varchar(10) DEFAULT NULL,
  `d_month` varchar(11) DEFAULT NULL,
  `d_year` int(11) DEFAULT NULL,
  `d_yearmonthnum` int(11) DEFAULT NULL,
  `d_yearmonth` varchar(9) DEFAULT NULL,
  `d_daynuminweek` int(11) DEFAULT NULL,
  `d_daynuminmonth` int(11) DEFAULT NULL,
  `d_daynuminyear` int(11) DEFAULT NULL,
  `d_monthnuminyear` int(11) DEFAULT NULL,
  `d_weeknuminyear` int(11) DEFAULT NULL,
  `d_sellingseason` varchar(14) DEFAULT NULL,
  `d_lastdayinweekfl` int(11) DEFAULT NULL,
  `d_lastdayinmonthfl` int(11) DEFAULT NULL,
  `d_holidayfl` int(11) DEFAULT NULL,
  `d_weekdayfl` int(11) DEFAULT NULL,
  `d_datekey` varchar(11) DEFAULT NULL
) partition by (d_datekey);


-- 使用 `str2date` 函数创建分区物化视图。
CREATE MATERIALIZED VIEW IF NOT EXISTS `test_mv` 
PARTITION BY str2date(`d_datekey`,'%Y%m%d')
DISTRIBUTED BY HASH(`d_date`, `d_month`, `d_month`) 
REFRESH MANUAL 
AS
SELECT
  `d_date` ,
  `d_dayofweek`,
  `d_month` ,
  `d_yearmonthnum` ,
  `d_yearmonth` ,
  `d_daynuminweek`,
  `d_daynuminmonth`,
  `d_daynuminyear` ,
  `d_monthnuminyear` ,
  `d_weeknuminyear` ,
  `d_sellingseason`,
  `d_lastdayinweekfl`,
  `d_lastdayinmonthfl`,
  `d_holidayfl` ,
  `d_weekdayfl`,
  `d_datekey`
FROM
`hive_catalog`.`ssb_1g_orc`.`part_dates` ;
```

示例五：使用多列分区表达式基于 Iceberg Catalog（Spark）基表创建分区物化视图。

Spark 中的基表定义如下：

```SQL
-- 分区表达式包含多个分区列以及 `days` Transform。
CREATE TABLE lineitem_days (
      l_orderkey    BIGINT,
      l_partkey     INT,
      l_suppkey     INT,
      l_linenumber  INT,
      l_quantity    DECIMAL(15, 2),
      l_extendedprice  DECIMAL(15, 2),
      l_discount    DECIMAL(15, 2),
      l_tax         DECIMAL(15, 2),
      l_returnflag  VARCHAR(1),
      l_linestatus  VARCHAR(1),
      l_shipdate    TIMESTAMP,
      l_commitdate  TIMESTAMP,
      l_receiptdate TIMESTAMP,
      l_shipinstruct VARCHAR(25),
      l_shipmode     VARCHAR(10),
      l_comment      VARCHAR(44)
) USING ICEBERG
PARTITIONED BY (l_returnflag, l_linestatus, days(l_shipdate));
```

创建多列分区一一映射物化视图：

```SQL
CREATE MATERIALIZED VIEW test_days
PARTITION BY (l_returnflag, l_linestatus, date_trunc('day', l_shipdate))
REFRESH DEFERRED MANUAL
AS 
SELECT * FROM iceberg_catalog.test_db.lineitem_days;
```

示例六：创建分区物化视图，指定通用分区表达式 TTL，并启用 `force_mv` 查询改写语义。

```SQL
CREATE MATERIALIZED VIEW test_mv1 
PARTITION BY (dt, province)
REFRESH MANUAL 
PROPERTIES (
    "partition_retention_condition" = "dt >= CURRENT_DATE() - INTERVAL 3 MONTH",
    "query_rewrite_consistency" = "force_mv"
)
AS SELECT * from t1;
```

示例七：创建具有特定排序键的分区物化视图：
```SQL
CREATE MATERIALIZED VIEW lo_mv2
PARTITION BY `lo_orderdate`
DISTRIBUTED BY HASH(`lo_orderkey`)
ORDER BY (`lo_custkey`)
REFRESH SCHEDULE START('2023-07-01 10:00:00') EVERY (interval 1 day)
AS
select
    lo_orderkey,
    lo_orderdate,
    lo_custkey, 
    sum(lo_quantity) as total_quantity, 
    sum(lo_revenue) as total_revenue, 
    count(lo_shipmode) as shipmode_count
from lineorder 
group by lo_orderkey, lo_orderdate, lo_custkey;
```

示例八：创建增量物化视图。

```SQL
CREATE MATERIALIZED VIEW test_mv1 PARTITION BY dt 
REFRESH DEFERRED MANUAL 
properties
(
    "refresh_mode" = "INCREMENTAL"
)
AS SELECT 
  t1.dt, t1.col1 as col11, t2.col1 as col21, t3.col1 as col31, t4.col1 as col41, t5.col1 as col51,
  sum(t1.col2) as col12, sum(t2.col2) as col22, sum(t3.col2) as col32, sum(t4.col2) as col42, sum(t5.col2) as col52,
  avg(t1.col2) as col13, avg(t2.col2) as col23, avg(t3.col2) as col33, avg(t4.col2) as col43, avg(t5.col2) as col53,
  min(t1.col2) as col14, min(t2.col2) as col24, min(t3.col2) as col34, min(t4.col2) as col44, min(t5.col2) as col54,
  max(t1.col2) as col15, max(t2.col2) as col25, max(t3.col2) as col35, max(t4.col2) as col45, max(t5.col2) as col55,
  count(t1.col2) as col16, count(t2.col2) as col26, count(t3.col2) as col36, count(t4.col2) as col46, count(t5.col2) as col56,
  approx_count_distinct(t1.col2) as col17, approx_count_distinct(t2.col2) as col27, approx_count_distinct(t3.col2) as col37, approx_count_distinct(t4.col2) as col47, approx_count_distinct(t5.col2) as col57
FROM 
  iceberg_catalog.iceberg_test_dbt1 
  JOIN iceberg_catalog.iceberg_test_dbt2 ON t1.dt = t2.dt
  JOIN iceberg_catalog.iceberg_test_dbt3 ON t1.dt = t3.dt
  JOIN iceberg_catalog.iceberg_test_dbt4 ON t1.dt = t4.dt
  JOIN iceberg_catalog.iceberg_test_dbt5 ON t1.dt = t5.dt
 GROUP BY t1.dt, t1.col1, t2.col1, t3.col1, t4.col1, t5.col1;
 
REFRESH MATERIALIZED VIEW test_mv1 WITH SYNC MODE;
```

`information_schema.task_runs` 表中的 `EXTRA_MESSAGE` 列已新增 `refreshMode` 字段，用于标识该 `TaskRun` 的刷新模式。更多细节请参考 [materialized_view_task_run_details](../../../using_starrocks/async_mv/materialized_view_task_run_details.md)。

```SQL
mysql> select * from information_schema.task_runs order by CREATE_TIME desc limit 1\G;
     QUERY_ID: 0199f00e-2152-70a8-83da-26d6a8321ac6
    TASK_NAME: mv-78190
  CREATE_TIME: 2025-10-17 10:44:41
  FINISH_TIME: 2025-10-17 10:44:44
        STATE: SUCCESS
      CATALOG: NULL
     DATABASE: test_mv_async_db_621c29ff_ab02_11f0_9e41_00163e09349d
   DEFINITION: insert overwrite `test_mv_case_iceberg_transform_day_44` SELECT `t1`.`id`, `t1`.`v1`, `t1`.`v2`, `t1`.`dt` FROM `iceberg_catalog_621c2b62_ab02_11f0_a703_00163e09349d`.`iceberg_db_621c2bc9_ab02_11f0_885d_00163e09349d`.`t1` WHERE (`t1`.`id` > 1) AND (`t1`.`dt` >= '2025-06-01')
  EXPIRE_TIME: 2025-10-24 10:44:41
   ERROR_CODE: 0
ERROR_MESSAGE: NULL
     PROGRESS: 100%
EXTRA_MESSAGE: {"forceRefresh":false,"mvPartitionsToRefresh":["p20250718000000","p20250715000000","p20250721000000","p20250615000000","p20250618000000","p20250524000000","p20250621000000","p20250518000000"],"refBasePartitionsToRefreshMap":{"t1":["p20250718000000","p20250721000000","p20250618000000","p20250524000000","p20250621000000","p20250518000000","p20250715000000","p20250615000000","pNULL","p20250521000000","p20250624000000","p20250724000000","p20250515000000"]},"basePartitionsToRefreshMap":{},"processStartTime":1760669082430,"executeOption":{"priority":80,"taskRunProperties":{"FORCE":"false","mvId":"78190","warehouse":"default_warehouse"},"isMergeRedundant":false,"isManual":true,"isSync":true,"isReplay":false},"planBuilderMessage":{},"refreshMode":"INCREMENTAL"}
   PROPERTIES: {"FORCE":"false","mvId":"78190","warehouse":"default_warehouse"}
       JOB_ID: 0199f00e-2152-76b0-987c-76a9a19e77f9
```
