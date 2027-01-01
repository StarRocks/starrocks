---
displayed_sidebar: docs
description: "CREATE MATERIALIZED VIEW creates a materialized view."
products: [oss, enterprise, cloud, anywhere]
---

# CREATE MATERIALIZED VIEW


CREATE MATERIALIZED VIEW creates a materialized view. For usage information about materialized views, see [Synchronous materialized view](../../../using_starrocks/Materialized_view-single_table.md) and [Asynchronous materialized view](../../../using_starrocks/async_mv/Materialized_view.md).

> **CAUTION**
>
> - Only users with the CREATE MATERIALIZED VIEW privilege in the database where the base table resides can create a materialized view.
> - From v3.4.0 onwards, StarRocks supports creating synchronous materialized views in shared-data clusters.

Creating a materialized view is an asynchronous operation. Running this command successfully indicates that the task of creating the materialized view is submitted successfully. You can view the building status of a synchronous materialized view in a database via [SHOW ALTER MATERIALIZED VIEW](SHOW_ALTER_MATERIALIZED_VIEW.md) command, and view that of an asynchronous materialized view by querying the metadata views [`tasks`](../../information_schema/tasks.md) and [`task_runs`](../../information_schema/task_runs.md) in [Information Schema](../../information_schema/information_schema.md).

StarRocks supports asynchronous materialized views from v2.4. The major differences between asynchronous materialized views and synchronous materialized views in previous versions are as follows:

|                       | **Single-table aggregation** | **Multi-table join** | **Query rewrite** | **Refresh strategy** | **Base table** |
| --------------------- | ---------------------------- | -------------------- | ----------------- | -------------------- | -------------- |
| **ASYNC MV** | Yes | Yes | Yes | <ul><li>Asynchronous refresh</li><li>Manual refresh</li></ul> | Multiple tables from:<ul><li>Default catalog</li><li>External catalogs (v2.5)</li><li>Existing materialized views (v2.5)</li><li>Existing views (v3.1)</li></ul> |
| **SYNC MV (Rollup)**  | Limited choices of aggregate functions | No | Yes | Synchronous refresh during data loading | Single table in the default catalog |

## Synchronous materialized view

### Syntax

```SQL
CREATE MATERIALIZED VIEW [IF NOT EXISTS] [database.]<mv_name>
[COMMENT ""]
[PROPERTIES ("key"="value", ...)]
AS 
<query_statement>
```

Parameters in brackets [] are optional.

### Parameters

**mv_name** (required)

The name of the materialized view. The naming requirements are as follows:

- The name must consist of letters (a-z or A-Z), digits (0-9), or underscores (`_`), and it can only start with a letter.
- The length of the name cannot exceed 64 characters.
- The name is case-sensitive.

**COMMENT** (optional)

Comment on the materialized view. Note that `COMMENT` must be placed after `mv_name`. Otherwise, the materialized view cannot be created.

**query_statement** (required)

The query statement to create the materialized view. Its result is the data in the materialized view. The syntax is as follows:

```SQL
SELECT select_expr[, select_expr ...]
[WHERE where_expr]
[GROUP BY column_name[, column_name ...]]
[ORDER BY column_name[, column_name ...]]
```

- select_expr (required)

  All columns in the query statement, that is, all columns in the materialized view schema. This parameter supports the following values:

  - Simple columns or aggregate columns such as `SELECT a, abs(b), min(c) FROM table_a`, where `a`, `b`, and `c` are the names of columns in the base table. If you do not specify column names for the materialized view, StarRocks automatically assigns names to the columns.
  - Expressions such as `SELECT a+1 AS x, b+2 AS y, c*c AS z FROM table_a`, where `a+1`, `b+2` and `c*c` are the expressions that reference the columns in the base tables, and `x`, `y` and `z` are the aliases assigned to the columns in the materialized view.

  > **NOTE**
  >
  > - You must specify at least one column in `select_expr`.
  > - When creating a synchronous materialized view with an aggregate function, you must specify the GROUP BY clause, and specify at least one GROUP BY column in `select_expr`.
  > - Synchronous materialized views do not support clauses such as JOIN and the HAVING clause of GROUP BY.
  > - From v3.1 onwards, each synchronous materialized view can support more than one aggregate function for each column of the base table, for example, query statements such as `select b, sum(a), min(a) from table group by b`.
  > - From v3.1 onwards, synchronous materialized views support complex expressions for SELECT and aggregate functions, for example, query statements such as `select b, sum(a + 1) as sum_a1, min(cast (a as bigint)) as min_a from table group by b` or `select abs(b) as col1, a + 1 as col2, cast(a as bigint) as col3 from table`. The following restrictions are imposed on the complex expression used for synchronous materialized views:
  >   - Each complex expression must have an alias and different aliases must be assigned to different complex expressions among all the synchronous materialized views of a base table. For example, query statements `select b, sum(a + 1) as sum_a from table group by b` and `select b, sum(a) as sum_a from table group by b` cannot be used to create synchronous materialized views for a same base table. You can set different aliases for a complex expression. A struct field, such as `st.a`, is a complex expression too.
  >   - You can check whether your queries are rewritten by the synchronous materialized views created with complex expressions by executing `EXPLAIN <sql_statement>`. For more information, see [Query analysis](../../../best_practices/query_tuning/query_planning.md).
  > - A synchronous materialized view can use `GEOGRAPHY` and `GEOMETRY` values inside expressions, including values nested in containers. Each output column of the synchronous materialized view must have a type that neither is nor contains `GEOGRAPHY` or `GEOMETRY`. For example, the view can use `length(ST_AsText([ST_GeomFromText(wkt, 'EPSG:03857')][1]))`.

- WHERE (optional)

  From v3.1.8 onwards, synchronous materialized views support the WHERE clause which can filter rows used for the materialized view.

- GROUP BY (optional)

  The GROUP BY column of the query. If this parameter is not specified, the data will not be grouped by default.

- ORDER BY (optional)

  The ORDER BY column of the query.

  - Columns in the ORDER BY clause must be declared in the same order as the columns in `select_expr`.
  - If the query statement contains a GROUP BY clause, the ORDER BY columns must be identical to the GROUP BY columns.
  - If this parameter is not specified, the system will automatically supplement the ORDER BY column according to the following rules:
    - If the materialized view is the AGGREGATE type, all GROUP BY columns are automatically used as sort keys.
    - If the materialized view is not the AGGREGATE type, StarRocks automatically selects sort keys based on the prefix columns.

### How the definition is analyzed

StarRocks analyzes the query statement of a synchronous materialized view with the following settings, regardless of the session that runs CREATE MATERIALIZED VIEW. It uses the same settings whenever it analyzes the definition again, for example after an FE restarts or after the materialized view is restored from a backup, so the definition keeps its meaning:

- Session variables take their default values, except the current catalog and `sql_mode`. The `sql_mode` in effect when you run CREATE MATERIALIZED VIEW is recorded with the materialized view and is always used for it.
- The database of the base table is the current database, so an unqualified function name, such as the name of a user-defined function, resolves in that database.
- A column qualified with a database name resolves against the database named in the FROM clause, or, if the FROM clause names none, against the current name of the base table's database. If you qualify columns with a database name, name the database in the FROM clause as well. Otherwise the materialized view becomes unavailable after the database is renamed.

The following cannot be used in the query statement:

- Subqueries.
- User variables (`@var`) and system variables (`@@var`).
- Functions that read FE metadata, such as `inspect_table_partition_info`, and presigned URL functions, such as `get_presigned_url`.
- An expression whose generated column name is the name of a base table column. For example, `SUM(v)` cannot be used if the base table has a column named `mv_sum_v`.

### On shared-data range tables

You can use ordinary `CREATE MATERIALIZED VIEW ... AS SELECT` on eligible shared-data tables with [range distribution](../../../table_design/data_distribution/Data_distribution.md). Omit `DISTRIBUTED BY` when creating the range base table. The following view groups by `store_id`, although the base table is sorted by `id`; the filter column does not need to appear in the view's output.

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

The view owns its range tablet layout and sort keys. For an aggregate view, all grouping keys are sort keys; they do not need to match the base table's `ORDER BY`. Historical data is built online, and subsequent INSERT and load operations maintain the view synchronously. Base-table and view tablets support splitting and merging through `ALTER TABLE ... SPLIT TABLETS` and `ALTER TABLE ... MERGE TABLETS`. To target a view's layout, use its tablet IDs. Merge eligibility still requires source tablets to be free of shared files; compaction can remove files shared by a split. Wait for the creation job to reach `FINISHED` before creating another sibling view or rollup.

The existing single-table, expression and base-table model restrictions still apply. Range synchronous views do not support shared-nothing clusters or Primary Key base tables. On a base table with an `AUTO_INCREMENT` column, a view column cannot be computed from that column; selecting the column itself or filtering on it in `WHERE` is supported. Each logical partition must have exactly one physical partition during creation; multiple logical partitions are supported. Complete a coordinated upgrade of all FEs before creating these views: older FEs cannot safely reconstruct their range-view metadata. Upgrade all CNs before splitting or merging tablets of these views.

Synchronous views on base tables with `colocate_with` are supported from v4.2.1 onwards. On a base table with `colocate_with`, the view's sort key must start with the colocated columns, in the same order and with the same types. The sort key of a synchronous materialized view is its leading non-aggregated columns, in `SELECT` order. For a view without `GROUP BY`, aggregation, or `DISTINCT`, the sort key is a prefix of the `SELECT` list (at most three columns and 36 bytes; it ends with the first VARCHAR column, or before the first column whose type cannot be a key, such as FLOAT or DOUBLE), and `ORDER BY` does not change it. To choose the sort key of such a projection, use `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)` instead.

Range synchronous views reject expressions whose generated MV column name conflicts with a real base-table column. For example, `SUM(v)` cannot be used if the base table already contains `mv_sum_v`. Rename the conflicting base column or use a different expression alias where applicable. Directly selecting a real base-table column whose name starts with `mv_` is supported.

A schema change or column rename is rejected if it would leave a surviving MV expression or `WHERE` clause unresolved or change its stored aggregate-state signature, including removing a referenced struct field. Adding fields and removing unreferenced fields remain supported. Drop the affected view first. Dropping a column only from a named view does not drop its base-table source.

### Query a synchronous materialized view

Because a synchronous materialized view is essentially an index of the base table rather than a physical table, you can only query a synchronous materialized view using the hint `[_SYNC_MV_]`:

```SQL
-- Do not omit the brackets [] in the hint.
SELECT * FROM <mv_name> [_SYNC_MV_];
```

> **CAUTION**
>
> Currently, StarRocks automatically generates names for columns in a synchronous materialized view even if you have specified aliases for them.

### Automatic query rewrite with synchronous materialized view

When a query that follows the pattern of a synchronous materialized view is executed, the original query statement is automatically rewritten and the intermediate results stored in the materialized view are used.

The following table shows the correspondence between the aggregate function in the original query and the aggregate function used to construct the materialized view. You can select the corresponding aggregate function to build a materialized view according to your business scenario.

| **aggregate function in the original query**           | **aggregate function of the materialized view** |
| ------------------------------------------------------ | ----------------------------------------------- |
| sum                                                    | sum                                             |
| min                                                    | min                                             |
| max                                                    | max                                             |
| count                                                  | count                                           |
| bitmap_union, bitmap_union_count, count(distinct)      | bitmap_union                                    |
| hll_raw_agg, hll_union_agg, ndv, approx_count_distinct | hll_union                                       |
| percentile_approx, percentile_union                    | percentile_union                                |

In addition to the above functions, starting from StarRocks v3.4.0, synchronous materialized views also support generic aggregate functions. For more information about generic aggregate functions, see [Generic aggregate function states](../../../table_design/table_types/aggregate_table.md#use-generic-aggregate-states-in-materialized-views).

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

### Schema changes and availability

While a synchronous materialized view exists, the following schema changes on its base table are rejected, and the error message asks you to drop the materialized view first:

- A change that would change the type of a column that an expression of the materialized view computes, for example changing the type of a base table column that the expression reads.
- A change that would change which base table columns an expression or the WHERE clause of the materialized view reads, for example adding or renaming a column so that a name in the definition refers to a different column.
- A change after which the definition can no longer be analyzed, for example dropping a column that the definition reads.
- Adding a base table column with the name of a column that an expression of the materialized view computes.
- Renaming a column that the materialized view uses.
- Any schema change while the materialized view is unresolvable or its definition has changed (see below).

StarRocks analyzes the definition of each synchronous materialized view against its base table again, for example after an FE restarts. If the definition can no longer be analyzed, or its result no longer matches the materialized view, the materialized view becomes inactive: [SHOW MATERIALIZED VIEWS](SHOW_MATERIALIZED_VIEW.md) and [`information_schema.materialized_views`](../../information_schema/materialized_views.md) report `is_active` as `false` and give the cause in `inactive_reason`. An inactive synchronous materialized view is not used for query rewrite, and querying it with `[_SYNC_MV_]` fails with the following error:

```Plain
Synchronous materialized view <mv_name> is not available; see SHOW MATERIALIZED VIEWS
```

A synchronous materialized view becomes inactive in one of the following cases:

- Definition changed: the definition still analyzes, but a column it computes now has a different type than when the materialized view was created, a base table column has the same name as one of its computed columns, or the materialized view was created by an earlier version and the definition text it kept for query rewrite no longer matches it. Loads into the base table still write the materialized view, but schema changes on the base table are rejected until you drop the materialized view and create it again.
- Unresolvable: the definition can no longer be analyzed against the base table, for example because a function it calls was dropped. Loads into the base table fail with the following error until you drop the materialized view. DROP MATERIALIZED VIEW still works.

```Plain
Cannot load into table <table_name>: synchronous materialized view <mv_name> is unresolvable: <reason>. Drop the materialized view to resume loading.
```

The FE metric [`mv_sync_inactive_count`](../../../administration/management/monitoring/metrics-materialized_view.md#mv_sync_inactive_count) reports the number of inactive synchronous materialized views in each case, with the label `state` set to `definition_changed` or `unresolvable`.

These rules apply to materialized views created with CREATE MATERIALIZED VIEW. Rollups created with the ROLLUP clause of CREATE TABLE or with `ALTER TABLE ... ADD ROLLUP` are not affected.

## Asynchronous materialized view

### Syntax

```SQL
CREATE MATERIALIZED VIEW [IF NOT EXISTS] [database.]<mv_name>
[COMMENT ""]
-- You must specify either `distribution_desc` or `refresh_scheme`, or both.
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

Parameters in brackets [] are optional.

### Parameters

**mv_name** (required)

The name of the materialized view. The naming requirements are as follows:

- The name must consist of letters (a-z or A-Z), digits (0-9), or underscores (`_`), and it can only start with a letter.
- The length of the name cannot exceed 64 characters.
- The name is case-sensitive.

> **CAUTION**
>
> Multiple materialized views can be created on the same base table, but the names of the materialized views in the same database cannot be duplicated.

**COMMENT** (optional)

Comment on the materialized view. Note that `COMMENT` must be placed after `mv_name`. Otherwise, the materialized view cannot be created.

**distribution_desc** (optional)

The distribution strategy of the asynchronous materialized view. StarRocks supports hash bucketing and random bucketing (from v3.1 onwards). In shared-data mode, if `enable_range_distribution` and `enable_mv_range_distribution` are both enabled, omitting this parameter selects range distribution. Otherwise, a materialized view whose `refresh_mode` is not `INCREMENTAL` uses random bucketing, and StarRocks automatically sets the number of buckets. Materialized views whose `refresh_mode` is `INCREMENTAL` follow different distribution rules. For details, see [Incremental Materialized View](#incremental-materialized-view).

> **NOTE**
>
> While creating an asynchronous materialized view, you must specify either `distribution_desc` or `refresh_scheme`, or both.

- **Hash bucketing**:

  Syntax

  ```SQL
  DISTRIBUTED BY HASH (<bucket_key1>[,<bucket_key2> ...]) [BUCKETS <bucket_number>]
  ```

  For more information, see [Data distribution](../../../table_design/data_distribution/Data_distribution.md#data-distribution).

  > **NOTE**
  >
  > Since v2.5.7, StarRocks can automatically set the number of buckets (BUCKETS) when you create a table or add a partition. You no longer need to manually set the number of buckets. For detailed information, see [set the number of buckets](../../../table_design/data_distribution/Data_distribution.md#set-the-number-of-buckets).

- **Random bucketing**:

  If you choose the random bucketing strategy and allow StarRocks to set the number of buckets automatically, you do not need to specify `distribution_desc`. However, if you want to set the number of buckets manually, you can refer to the following syntax:

  ```SQL
  DISTRIBUTED BY RANDOM BUCKETS <bucket_number>
  ```

  > **CAUTION**
  >
  > Asynchronous materialized views with a random bucketing strategy cannot be assigned to a colocation group.

  For more information, see [Random bucketing](../../../table_design/data_distribution/Data_distribution.md#random-bucketing-since-v31)

**refresh_moment** (optional)

The refresh moment of the materialized view. Default value: `IMMEDIATE`. Valid values:

- `IMMEDIATE`: Refresh the asynchronous materialized view immediately after it is created.
- `DEFERRED`: The asynchronous materialized view is not refreshed after it is created. You can manually refresh the materialized view or schedule regular refresh tasks.

**refresh_scheme** (optional)

> **NOTE**
>
> - While creating an asynchronous materialized view, you must specify either `distribution_desc` or `refresh_scheme`, or both.
> - External table materialized views do not support automatic refresh **triggered by base table data changes**. They only support asynchronous **fixed-interval** refresh and manual refresh.

The refresh strategy of the asynchronous materialized view. Valid values:

- `ON_CHANGE`: Base-table-change-triggered refresh mode. Each time the base table data changes, the materialized view is automatically refreshed. This mode applies only to materialized views whose base tables are all StarRocks internal tables or materialized views. Creating an `ON_CHANGE` materialized view on external tables fails. The legacy form `ASYNC` (without `EVERY`) is still accepted for backward compatibility but `SHOW CREATE MATERIALIZED VIEW` always renders this mode with `ON_CHANGE`.
- `SCHEDULE [START (<start_time>)] EVERY(INTERVAL <interval>)`: Regular refresh mode. The materialized view is refreshed regularly at the interval defined. You can specify the interval as `EVERY (interval n day/hour/minute/second)` using the following units: `DAY`, `HOUR`, `MINUTE`, and `SECOND`. The default value is `10 MINUTE`. You can further specify the refresh start time as `START('yyyy-MM-dd hh:mm:ss')`. If the start time is not specified, the current time is used. Example: `SCHEDULE START ('2023-09-12 16:30:25') EVERY (INTERVAL 5 MINUTE)`. The legacy form `ASYNC [START (...)] EVERY (...)` is still accepted for backward compatibility but `SHOW CREATE MATERIALIZED VIEW` always renders the scheduled form with `SCHEDULE`.
- `MANUAL`: Manual refresh mode. The materialized view will not be refreshed unless you trigger a refresh task manually.

If this parameter is not specified, the default value `MANUAL` is used.

**partition_expression** (optional)

The partitioning strategy of the asynchronous materialized view. If this parameter is not specified, no partitioning strategy is adopted by default.

Valid values:

- `partition_column`: The column(s) used for partitioning. The expression `PARTITION BY dt` means to partition the materialized view according to the `dt` column.
- `date_function_expr`: The complex expression with date functions used for partitioning.
  - `date_trunc` function: The function used to truncate the time unit. `PARTITION BY date_trunc("MONTH", dt)` means that the `dt` column is truncated to month as the unit for partitioning. The `date_trunc` function supports truncating time to units including `YEAR`, `MONTH`, `WEEK`, `DAY`, `HOUR`, and `MINUTE`. `WEEK` is supported from v3.3.1 onwards.
  - `str2date` function: The function used to transform string type partitions of the base table into date types. `PARTITION BY str2date(dt, "%Y%m%d")` means that the `dt` column is a STRING date type whose date format is `"%Y%m%d"`. The `str2date` function supports a lot of date formats, you can refer to [str2date](../../sql-functions/date-time-functions/str2date.md) for more information. Supported from v3.1.4.
  - `time_slice` function: From v3.1 onwards, you can further use these functions to convert the given time into the beginning or end of a time interval based on the specified time granularity, for example, `time_slice(dt, INTERVAL 7 DAY) AS mv_dt` in the SELECT list with `PARTITION BY date_trunc("MONTH", mv_dt)`, where time_slice must have a finer granularity than date_trunc. The `time_slice` function cannot be nested in `date_trunc` within the PARTITION BY clause, because the second argument of `date_trunc` there must be a column. You can use them to specify a GROUP BY column with a finer granularity than that of the partitioning key, for example, `GROUP BY time_slice(dt, INTERVAL 1 MINUTE) PARTITION BY date_trunc('DAY', ts)`.

From v3.5.0 onwards, asynchronous materialized views support multi-column partition expressions. You can specify multiple partition columns for the materialized view to map all or part of the partition columns of the base tables.

**Notes for multi-column partition expressions**:

- Currently, multi-column partitions in materialized views can only be directly mapped to the base table's partition columns. Mapping using functions or expressions on the base table's partition columns is not supported.
- Because Iceberg partition expressions support the `transform` function, additional handling is required when mapping Iceberg partition expressions to StarRocks materialized view partition expressions. The mapping relationship is as follows:

  | Iceberg Transform | Iceberg partition expression   | Materialized view partition expression   |
  | ----------------- | ------------------------------ | ---------------------------------------- |
  | Identity          | `<col>`                        | `<col>`                                  |
  | hour              | `hour(<col>)`                  | `date_trunc('hour', <col>)`              |
  | day               | `day(<col>)`                   | `date_trunc('day', <col>)`               |
  | month             | `month(<col>)`                 | `date_trunc('month', <col>)`             |
  | year              | `year(<col>)`                  | `date_trunc('year', <col>)`              |
  | bucket            | `bucket(<col>, <n>)`           | Not supported                            |
  | truncate          | `truncate(<col>)`              | Not supported                            |

- For non-Iceberg partition columns, where partition expression computation is not involved, additional partition expression handling is not required. You can map them directly.

See [Example -5](#examples) for detailed instructions on multi-column partition expressions.

**order_by_expression** (optional)

The sort key of the asynchronous materialized view. If you do not specify the sort key, StarRocks chooses some of the prefix columns from SELECT columns as the sort keys. For example, in `select a, b, c, d`, sort keys can be `a` and `b`. This parameter is supported from StarRocks v3.0 onwards.

> **NOTE**
> There are two different uses of `ORDER BY` in materialized views:
> - `ORDER BY` in the CREATE MATERIALIZED VIEW statement defines the sort key of the materialized view, which helps accelerate queries based on the sort key. This does not affect the materialized view's SPJG-based transparent acceleration capability but does not guarantee global ordering of the materialized view's query results.
> - `ORDER BY` in the materialized view's query definition guarantees global ordering of the query results, but prevents the materialized view from being used for SPJG-based transparent query rewrite. Therefore, `ORDER BY` should not be used in the materialized view's query definition if the MV is used for query rewrite usage.

**INDEX** (optional)

Asynchronous materialized views support ​Bitmap​ and ​BloomFilter​ indexes to accelerate query performance, and their usage is the same as in regular tables. For details on the use cases and information about ​Bitmap​ and ​BloomFilter​ indexes, please refer to：[Bitmap Index](../../../table_design/indexes/Bitmap_index.md) and [Bloom filter Index](../../../table_design/indexes/Bloomfilter_index.md).

Using Bitmap Indexes:  
```sql
-- Create an index  
CREATE INDEX <index_name> ON <mv_name>(<column_name>) USING BITMAP COMMENT '<comment>';  

-- Check index creation progress  
SHOW ALTER TABLE COLUMN;  

-- View indexes  
SHOW INDEXES FROM <mv_name>;  

-- Drop an index  
DROP INDEX <index_name> ON <mv_name>;  
```  

Using BloomFilter Indexes:  
```sql
-- Create an index  
ALTER MATERIALIZED VIEW <mv_name> SET ("bloom_filter_columns" = "<col1,col2,col3,...>");  

-- View indexes  
SHOW CREATE MATERIALIZED VIEW <mv_name>;  

-- Drop an index  
ALTER MATERIALIZED VIEW <mv_name> SET ("bloom_filter_columns" = "");  
```  

#### PROPERTIES (optional)

Properties of the asynchronous materialized view. You can modify the properties of an existing materialized view using [ALTER MATERIALIZED VIEW](ALTER_MATERIALIZED_VIEW.md).

- `session.`: If you want to alter a session variable-related property of the materialized view, you must add a `session.` prefix to the property, for example, `session.insert_timeout`. You do not need to specify the prefix for non-session properties, for example, `mv_rewrite_staleness_second`.
- `replication_num`: The number of materialized view replicas to create.
- `storage_medium`: Storage medium type. Valid values: `HDD` and `SSD`.
- `storage_cooldown_time`: the storage cooldown time for a partition. If both HDD and SSD storage mediums are used, data in the SSD storage is moved to the HDD storage after the time specified by this property. Format: "yyyy-MM-dd HH:mm:ss". The specified time must be later than the current time. If this property is not explicitly specified, the storage cooldown is not performed by default.
- `bloom_filter_columns`: An array of column names that enable Bloom filter indexing. For details about Bloom filter indexes, see [Bloom filter Index](../../../table_design/indexes/Bloomfilter_index.md).
- `partition_ttl`: The time-to-live (TTL) for partitions. Partitions whose data is within the specified time range are retained. Expired partitions are deleted automatically. Unit: `YEAR`, `MONTH`, `DAY`, `HOUR`, and `MINUTE`. For example, you can specify this property as `2 MONTH`. This property is recommended over `partition_ttl_number`. It is supported from v3.1.5 onwards.
- `partition_ttl_number`: The number of most recent materialized view partitions to retain. For the partitions with a start time earlier than the current time, after the number of these partitions exceeds this value, less recent partitions will be deleted. StarRocks will periodically check materialized view partitions according to the time interval specified in the FE configuration item `dynamic_partition_check_interval_seconds`, and automatically delete expired partitions. If you enabled the [dynamic partitioning](../../../table_design/data_distribution/dynamic_partitioning.md) strategy, the partitions created in advance are not counted in. When the value is `-1`, all partitions of the materialized view will be preserved. Default: `-1`.
- `partition_refresh_number`: In a single refresh, the maximum number of partitions to refresh. If the number of partitions to be refreshed exceeds this value, StarRocks will split the refresh task and complete it in batches. Only when the previous batch of partitions is refreshed successfully, StarRocks will continue to refresh the next batch of partitions until all partitions are refreshed. If any of the partitions fail to be refreshed, no subsequent refresh tasks will be generated. When the value is `-1`, the refresh task will not be split. The default value is changed from `-1` to `1` since v3.3, meaning StarRocks refeshes partitions one by one.
- `partition_refresh_strategy`：The refresh strategy for a materialized view during a single refresh operation. When set to `adaptive`, the number of partitions to refresh will be automatically determined based on the data volume in the base table partitions, significantly improving refresh efficiency. When set to `strict`, the number of partitions refreshed in a single operation is strictly controlled by `partition_refresh_number`. If this property is not specified, the value of the FE configuration item `default_mv_partition_refresh_strategy` is used, which is `adaptive` from v4.1 onwards and `strict` in earlier versions. Setting it to `force` refreshes every partition on each refresh; it has no effect on a materialized view whose `refresh_mode` is `INCREMENTAL`, which is maintained from base table changes by definition.
- `enable_mv_mirror_base_partition`: Whether to mirror the base table's actual (possibly mixed-granularity) partition boundaries instead of unrolling coarser base partitions into fixed-granularity cells. Default: `false`. Supported only for expression range-partitioned materialized views with `PARTITION BY date_trunc(<granularity>, col)` where `<granularity>` is `day` or coarser and `refresh_mode` is `PCT`. When enabled, merged historical base partitions (for example, monthly partitions merged from daily partitions) stay as single coarser materialized view partitions while recent daily partitions stay daily, avoiding refresh amplification. If two snapped ranges intersect, mapping falls back to the default eager mapper. Once set to `true`, this property cannot be disabled via `ALTER MATERIALIZED VIEW`; recreate the materialized view if unrolled partitions are needed.
- `excluded_trigger_tables`: If a base table of the materialized view is listed here, the automatic refresh task will not be triggered when the data in the base table is changed. This parameter only applies to load-triggered refresh strategy, and is usually used together with the property `auto_refresh_partitions_limit`. Format: `[db_name.]table_name`. When the value is an empty string, any data change in all base tables triggers the refresh of the corresponding materialized view. The default value is an empty string.

- `excluded_refresh_tables`: The base tables listed in this property will not be updated to the materialized view when their data changes. Format: `[db_name.]table_name`. The default value is an empty string. When the value is an empty string, any base table data change will trigger the corresponding materialized view refresh.

  :::tip
  The difference between `excluded_trigger_tables` and `excluded_refresh_tables` is:
  - `excluded_trigger_tables` controls whether to trigger a refresh, not whether to participate in the refresh. For example, a partitioned materialized view is obtained by joining two partitioned tables A and B, and the partitions of the two tables A and B correspond one to one. `excluded_trigger_table` contains table A. During a period of time, table A updated partitions `[1,2,3]`, but because it is an `excluded_trigger_table`, the refresh of the materialized view is not triggered. At this time, table B updates partition `[3]`, and the materialized view triggers a refresh, which will refresh the three partitions `[1, 2, 3]`. Here you can see that `excluded_trigger_table` only controls whether to trigger a refresh. Although the update of table A cannot trigger a materialized view refresh, when the update of table B triggers a materialized view refresh, the partition updated by table A will also be added to the refresh task.
  - `excluded_refresh_tables` controls whether to participate in the refresh. In the above example, if table A exists in both `excluded_trigger_table` and `excluded_refresh_tables`, when the update of table B triggers a materialized view refresh, only partition `[3]` will be refreshed.
  :::

- `auto_refresh_partitions_limit`: The number of most recent materialized view partitions that need to be refreshed when a materialized view refresh is triggered. You can use this property to limit the refresh range and reduce the refresh cost. However, because not all the partitions are refreshed, the data in the materialized view may not be consistent with the base table. Default: `-1`. When the value is `-1`, all partitions will be refreshed. When the value is a positive integer N, StarRocks sorts the existing partitions in chronological order, and refreshes the current partition and N-1 most recent partitions. If the number of partitions is less than N, StarRocks refreshes all existing partitions. If there are dynamic partitions created in advance in your materialized view, StarRocks refreshes all pre-created partitions. This property is not supported on a materialized view whose `refresh_mode` is `INCREMENTAL`, because incremental maintenance requires a complete baseline. To batch the initial full refresh of such a view, use `partition_refresh_number` instead; refreshes after that process only the base table changes and are not affected by either property.
- `mv_rewrite_staleness_second`: This materialized view can be used directly for query rewrite, regardless of whether the base table data has changed, as long as the gap between the latest base-table modification time and the materialized view's last confirmed complete refresh does not exceed the time interval specified in this property. Because the comparison is against the latest base-table modification time (not the current wall-clock time), a materialized view whose base tables have not changed since its last complete refresh stays usable for query rewrite no matter how much time passes. Otherwise, StarRocks checks whether the base tables have been updated to determine whether the materialized view can be used for query rewrite. Note that a refresh covering only part of the partitions (for example, a manual `REFRESH ... PARTITION START ... END`, or a refresh limited by `auto_refresh_partitions_limit`) does not renew this freshness baseline. Unit: Second. This property is supported from v3.0.
- `colocate_with`: The colocation group of the asynchronous materialized view. See [Colocate Join](../../../using_starrocks/Colocate_join.md) for further information. This property is supported from v3.0.
- `unique_constraints` and `foreign_key_constraints`: The Unique Key constraints and Foreign Key constraints when you create an asynchronous materialized view for query rewrite in the View Delta Join scenario. See [Asynchronous materialized view - Rewrite queries in View Delta Join scenario](../../../using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views.md) for further information. This property is supported from v3.0.
- `excluded_refresh_tables`：The base tables listed in this property will not trigger data refresh to the materialized view when their data changes. This property is usually used together with the `excluded_trigger_tables` property. Format: `[db_name.]table_name`. The default value is an empty string. When the value is an empty string, any data change in all base tables will trigger the corresponding materialized view refresh.

  > **CAUTION**
  >
  > The Unique Key constraints and Foreign Key constraints are only used for query rewrite. The Foreign Key constraint checks are not guaranteed when data is loaded into the table. You must ensure the data loaded into the table meets the constraints.

- `resource_group`: The resource group to which the refresh tasks of the materialized view belong. The default value of this property is `default_mv_wg`, which is a system-defined resource group specifically used for materialized view refresh. The `cpu_core_limit` of `default_mv_wg` is `1`, `mem_limit` is `0.8`. For more about resource groups, see [Resource group](../../../administration/management/resource_management/resource_group.md).
- `query_rewrite_consistency`: The query rewrite rule for the asynchronous materialized views. This property is supported from v3.2. Valid values:
  - `disable`: Disable automatic query rewrite of the asynchronous materialized view.
  - `checked` (Default value): Enable automatic query rewrite only when the materialized view meets the timeliness requirement, which means:
    - If `mv_rewrite_staleness_second` is not specified, the materialized view can be used for query rewrite only when its data is consistent with the data in all base tables.
    - If `mv_rewrite_staleness_second` is specified, the materialized view can be used for query rewrite when its last confirmed complete refresh is within the staleness time interval.
  - `loose`: Enable automatic query rewrite directly, and no consistency check is required.
  - `force_mv`: From v3.5.0 onwards, StarRocks materialized views support Common Partition Expression TTL. The `force_mv` semantic is specifically designed for this scenario. When this semantic is enabled:
    - If the materialized view does not have the `partition_retention_condition` property, it will always force the use of the materialized view for query rewrite, regardless of whether the base table has been updated.
    - If the materialized view has the `partition_retention_condition` property:
      - For partitions within the TTL range, query rewrite based on the materialized view is always available, regardless of whether the base table has been updated.
      - For partitions outside the TTL range, a Union compensation between the materialized view and the base table is required, regardless of whether the base table has been updated.

    For example, if the materialized view has the `partition_retention_condition` property defined and the partition for `20241131` has expired, but the base table data for `20241203` has been updated while the materialized view data for `20241203` has not been refreshed, the following applies when the `query_rewrite_consistency` property is set to `force_mv`:
    - The materialized view guarantees that queries against the partitions within the TTL range (for example, from `20241201` to `20241203`) defined in `partition_retention_condition` can always be transparently rewritten.
    - For queries against partitions outside the `partition_retention_condition` range, compensation will occur automatically based on the Union of the materialized view and the base table.

    See [Example 6](#examples) for detailed instructions on the `force_mv` semantic and `partition_retention_condition`.

- `storage_volume`: The name of the storage volume used to store the asynchronous materialized view you want to create if you are using a shared-data cluster. This property is supported from v3.1 onwards. If this property is not specified, the storage volume of the database is used; if the database has no storage volume, the default storage volume is used. Example: `"storage_volume" = "def_volume"`.
- `file_bundling`: Whether to enable the File Bundling optimization for the asynchronous materialized view. This property is supported only for shared-data clusters, from v4.2.1 onwards. If this property is not specified, the FE configuration `enable_file_bundling` (Default: `true`) decides. Existing materialized views keep File Bundling disabled after the upgrade. You can change this property with [ALTER MATERIALIZED VIEW](ALTER_MATERIALIZED_VIEW.md). For what File Bundling does and the restrictions on changing it, see the `file_bundling` property in [CREATE TABLE](../table_bucket_part_index/CREATE_TABLE.md).
- `force_external_table_query_rewrite`: Whether to enable query rewrite for external catalog-based materialized views. This property is supported from v3.2. Valid values:
  - `true`(Default value since v3.2): Enable query rewrite for external catalog-based materialized views.
  - `false`: Disable query rewrite for external catalog-based materialized views.

  Because strong data consistency is not guaranteed between base tables and external catalog-based materialized views, this feature was set to `false` by default in versions earlier than v3.2. When this feature is enabled, the materialized view is used for query rewrite in accordance with the rule specified in `query_rewrite_consistency`.
- `enable_query_rewrite`: Whether to use the materialized view for query rewrite. When there are many materialized views, query rewrite based on materialized views can impact the optimizer's time consumption. With this property, you can control whether the materialized view can be used for query rewrite. This feature is supported from v3.3.0 onwards. Valid values:
  - `default` (Default): The system will not perform semantic checks on the materialized view, but only the SPJG-type materialized views can be used for query rewrite. Note that if the text-based query rewrite is enabled, non-SPJG-type materialized views can also be used for query rewrite.
  - `true`: The system will perform semantic checks when creating or modifying the materialized view. If the materialized view is not eligible for query rewrite (that is, the definition of the materialized view is not an SPJG-type query), a failure will be returned.
  - `false`: The materialized view will not be used for query rewrite.
- [Preview] `transparent_mv_rewrite_mode`: Specifies the transparent rewrite mode for **queries directly against the materialized view**. This feature is supported from v3.3.0 onwards. Valid values:
  - `false` (Default, compatible with the behavior in earlier versions): Queries directly against the materialized view will not be rewritten, and are only returned with the existing data in the materialized view. Their query results may be different from those of queries based on the definition of the materialized view according to the refresh status (data consistency) of the materialized view.
  - `true`: Queries directly against the materialized view will be rewritten and returned with the most updated data, which is consistent with the result of the materialized view definition query. Please note that when the materialized view is inactive or does not support transparent query rewrite, these queries will be executed as the materialized view definition query.
  - `transparent_or_error`: Queries directly against the materialized view will be rewritten whenever they are eligible. If the materialized view is inactive or does not support transparent query rewrite, these queries will be returned with an error.
  - `transparent_or_default` Queries directly against the materialized view will be rewritten whenever they are eligible. If the materialized view is inactive or does not support transparent query rewrite, these queries will be returned with the existing data in the materialized view.
- `partition_retention_condition`: From v3.5.0 onwards, StarRocks materialized views support Common Partition Expression TTL. This property is the expression that declares the partitions to be retained dynamically. Partitions that do not meet the condition in the expression will be dropped regularly. Example: `'partition_retention_condition' = 'dt >= CURRENT_DATE() - INTERVAL 3 MONTH'`.
  - The expression can only contain partition columns and constants. Non-partition columns are not supported.
  - Common Partition Expression applies to List partitions and Range partitions differently:
    - For materialized views with List partitions, StarRocks supports deleting partitions filtered by the Common Partition Expression.
    - For materialized views with Range partitions, StarRocks can only filter and delete partitions using the partition pruning capability of FE. Partitions correspond to predicates that are not supported by partition pruning cannot be filtered and deleted.

  See [Example 6](#examples) for detailed instructions on the `force_mv` semantic and `partition_retention_condition`.

- `refresh_mode`: Controls how a materialized view is refreshed. Introduced in StarRocks v4.1, and only supported for Iceberg append-only tables. Valid values:

  - `PCT`: (Default) For partitioned materialized views, only the affected partition is refreshed when there is a data change, ensuring result consistency for that partition. For non-partitioned materialized views, any data change in the base table triggers a full refresh of the materialized view.
  - `INCREMENTAL`: Ensures that only incremental refreshes are performed. If the materialized view does not support incremental refresh based on its definition or encounters non-incremental data, creation or refresh will fail.

**query_statement** (required)

The query statement to create the asynchronous materialized view. From v3.1.6 onwards, StarRocks supports creating asynchronous materialized views with Common Table Expression (CTE).

The query statement cannot name the tablets or replicas to read from a table, that is, a table in it cannot be followed by `TABLET (...)` or `REPLICA (...)`. This also applies to the views that the query statement reads. To materialize only a part of a base table, filter the rows with a WHERE clause.

### Query an asynchronous materialized view

An asynchronous materialized view is a physical table. You can operate it as any regular table **except that you cannot directly load data into an asynchronous materialized view**.

### Automatic query rewrite with asynchronous materialized view

StarRocks v2.5 supports automatic and transparent query rewrite based on the SPJG-type asynchronous materialized views. The SPJG-type materialized views refer to materialized views whose plan only includes Scan, Filter, Project, and Aggregate types of operators. The SPJG-type materialized views query rewrite includes single table query rewrite, Join query rewrite, aggregation query rewrite, Union query rewrite and query rewrite based on nested materialized views.

See [Asynchronous materialized view -  Rewrite queries with the asynchronous materialized view](../../../using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views.md) for further information.

### Supported data types

- Asynchronous materialized views created based on the StarRocks default catalog support the following data types:

  - **Date**: DATE, DATETIME
  - **String**: CHAR, VARCHAR
  - **Numeric**: BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, LARGEINT, FLOAT, DOUBLE, DECIMAL, PERCENTILE
  - **Semi-structured**: ARRAY, JSON, MAP (from v3.1 onwards), STRUCT (from v3.1 onwards)
  - **Other**: BITMAP, HLL

> **NOTE**
>
> BITMAP, HLL, and PERCENTILE have been supported since v2.4.5.

- Asynchronous materialized views created based on the StarRocks external catalogs support the following data types:

  - Hive Catalog

    - **Numeric**: INT/INTEGER, BIGINT, DOUBLE, FLOAT, DECIMAL
    - **Date**: TIMESTAMP
    - **String**: STRING, VARCHAR, CHAR
    - **Semi-structured**: ARRAY

  - Hudi Catalog

    - **Numeric**: BOOLEAN, INT, LONG, FLOAT, DOUBLE, DECIMAL
    - **Date**: DATE, TimeMillis/TimeMicros, TimestampMillis/TimestampMicros
    - **String**: STRING
    - **Semi-structured**: ARRAY

  - Iceberg Catalog

    - **Numeric**: BOOLEAN, INT, LONG, FLOAT, DOUBLE, DECIMAL(P, S)
    - **Date**: DATE, TIME, TIMESTAMP
    - **String**: STRING, UUID, FIXED(L), BINARY
    - **Semi-structured**: LIST

### Incremental Materialized View

StarRocks v4.1 introduced the `refresh_mode` parameter to control the refresh behavior of materialized views. You can specify `refresh_mode` when creating each materialized view. If `refresh_mode` is not set during materialized view creation, the materialized view uses `PCT`. The FE configuration `default_mv_refresh_mode` is deprecated and has no effect. Please note the following usage guidance:

- There are restrictions when adjusting `refresh_mode`:
  - You cannot change legacy materialized views (for example, those of type `PCT`) to use `INCREMENTAL` refresh modes. To do so, you must rebuild the materialized view.
  - When modifying a materialized view from `INCREMENTAL` types, the system will check if incremental refresh is possible. If not, the operation fails.
- Materialized views with `refresh_mode` set to `INCREMENTAL` do not support specifying partition refresh. An exception is thrown if you attempt a partition refresh.

#### Distribution

Materialized views whose `refresh_mode` is `INCREMENTAL` follow these distribution rules:

- If you omit `distribution_desc`, StarRocks uses range distribution only in shared-data mode when `enable_range_distribution` and `enable_mv_range_distribution` are both enabled. In all other cases, StarRocks falls back to hash distribution over all target key columns.
- Range distribution has no user-facing `DISTRIBUTED BY RANGE` syntax and cannot be specified explicitly.
- If you explicitly specify hash or random distribution, StarRocks normalizes it to hash distribution over all target key columns. An explicitly specified bucket count is preserved.
- A range-distributed partition starts with a single tablet, and so does the replacement partition an overwrite refresh writes into, so such a refresh would otherwise be written by one node. StarRocks therefore pre-splits the tablets that refresh writes into, deriving the boundaries from the internal row-id column instead of sampling any data. This applies in two cases. When the view's row ids are fingerprints computed by the refresh query, the partitions the refresh overwrites share the estimated output equally, and up to `tablet_pre_split_max_partitions_per_load` of them are pre-split if the estimate calls for more tablets than there are partitions. When the row ids are generated by the storage engine, only a refresh that overwrites a single partition is pre-split, for example the first refresh of a newly created view. It is best-effort: any other case is refreshed without pre-splitting and the reason is recorded under `starrocks_fe_tablet_pre_split_eligibility_skipped`. Set `enable_tablet_pre_split_for_mv_refresh` to `false` to turn it off.

#### Sort Key

A materialized view whose `refresh_mode` is `INCREMENTAL` is a Primary Key table keyed by an internal row-id column, so `ORDER BY` defines a sort key of its own instead of becoming part of the primary key.

- On a hash- or random-distributed materialized view, the sort key is the `ORDER BY` columns.
- On a range-distributed materialized view, `ORDER BY` is not supported: the sort key defines the tablet boundaries and must equal the primary key, which is a column you cannot name. Add `DISTRIBUTED BY HASH(...)` if you need a sort key.
- If you omit `ORDER BY`, the materialized view is sorted by its primary key.

#### Supported Incremental Operators

Incremental refresh supports only append-only operations on base tables. If unsupported operations such as `UPDATE`, `MERGE`, or `OVERWRITE` are performed, the refresh of materialized views whose `refresh_mode` is set to `INCREMENTAL` will fail.

The following operators are currently supported for incremental refresh:

| Operator                   | Incremental Refresh Support                                                                                               |
|----------------------------|--------------------------------------------------------------------------------------------------------------------------|
| Select                     | Supported                                                                                                                |
| From `<Table>`             | Supported only for Iceberg tables; not yet available for other table types.                                              |
| Filter                     | Supported                                                                                                                |
| Aggregate with Group By    | Supported  <ul><li>Aggregation functions with `distinct` are not yet supported.</li><li>Aggregation without GROUP BY is not supported yet.</li><li>A GROUP BY or SELECT DISTINCT key of a complex type (ARRAY, MAP, STRUCT) is not supported; such a key is rejected at CREATE.</li></ul> |
| Inner Join                 | Supported                                                                                                                |
| Union All                  | Supported                                                                                                                |
| Left/Right/Full Outer Join | Not supported yet                                                                                                        |

:::note
While operators listed above generally support incremental refresh, certain operator combinations currently have limitations:  
- Incremental computation is supported for aggregation after Join and aggregation after UNION.
- However, incremental computation is **not** supported when performing Join after aggregation or UNION ALL after aggregation.
:::

## Usage notes

- The current version of StarRocks does not support creating multiple materialized views at the same time. A new materialized view can only be created when the one before is completed.

- About synchronous materialized views:

  - Synchronous materialized views only support aggregate functions on a single column. Query statements in the form of `sum(a+b)` are not supported.
  - Synchronous materialized views support only one aggregate function for each column of the base table. Query statements such as `select sum(a), min(a) from table` are not supported.
  - When creating a synchronous materialized view with an aggregate function, you must specify the GROUP BY clause, and specify at least one GROUP BY column in SELECT.
  - Synchronous materialized views do not support clauses such as JOIN, and the HAVING clause of GROUP BY.
  - When using ALTER TABLE DROP COLUMN to drop a specific column in a base table, you must ensure that all synchronous materialized views of the base table do not contain the dropped column, otherwise, the drop operation will fail. Before you drop the column, you must first drop all synchronous materialized views that contain the column.
  - Creating too many synchronous materialized views for a table will affect the data load efficiency. When data is being loaded to the base table, the data in the synchronous materialized view and the base table will be updated synchronously. If a base table contains `n` synchronous materialized views, the efficiency of loading data into the base table is about the same as the efficiency of loading data into `n` tables.

- About nested asynchronous materialized views:

  - The refresh strategy for each materialized view only applies to the corresponding materialized view.
  - Currently, StarRocks does not limit the number of nesting levels. In a production environment, we recommend that the number of nesting layers not exceed THREE.

- About external catalog asynchronous materialized views:

  - External catalog materialized view only support asynchronous fixed-interval refresh and manual refresh.
  - Strict consistency is not guaranteed between the materialized view and the base tables in the external catalog.
  - Currently, building materialized views based on external resources is not supported.
  - Currently, StarRocks cannot perceive if the base table data in the external catalog has changed, so all partitions will be refreshed by default every time the base table is refreshed. You can manually refresh only some of partitions using [REFRESH MATERIALIZED VIEW](REFRESH_MATERIALIZED_VIEW.md).

## Examples

### Examples of synchronous materialized views

The schema of the base table is as follows:

```Plain Text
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

Example 1: Create a synchronous materialized view that only contains the columns of the original table (k1, k2).

```sql
create materialized view k1_k2 as
select k1, k2 from duplicate_table;
```

The materialized view contains only two columns k1 and k2 without any aggregation.

```plain text
+-----------------+-------+--------+------+------+---------+-------+
| IndexName       | Field | Type   | Null | Key  | Default | Extra |
+-----------------+-------+--------+------+------+---------+-------+
| k1_k2           | k1    | INT    | Yes  | true | N/A     |       |
|                 | k2    | INT    | Yes  | true | N/A     |       |
+-----------------+-------+--------+------+------+---------+-------+
```

Example 2: Create a synchronous materialized view sorted by k2.

```sql
create materialized view k2_order as
select k2, k1 from duplicate_table order by k2;
```

The materialized view's schema is shown below. The materialized view contains only two columns k2 and k1, where column k2 is a sort column without any aggregation.

```plain text
+-----------------+-------+--------+------+-------+---------+-------+
| IndexName       | Field | Type   | Null | Key   | Default | Extra |
+-----------------+-------+--------+------+-------+---------+-------+
| k2_order        | k2    | INT    | Yes  | true  | N/A     |       |
|                 | k1    | INT    | Yes  | false | N/A     | NONE  |
+-----------------+-------+--------+------+-------+---------+-------+
```

Example 3: Create a synchronous materialized view grouped by k1 and k2, and a SUM aggregation on k3.

```sql
create materialized view k1_k2_sumk3 as
select k1, k2, sum(k3) from duplicate_table group by k1, k2;
```

The materialized view's schema is shown below. The materialized view contains three columns k1, k2 and sum (k3), where k1, k2 are grouped columns, and sum (k3) is the sum of the k3 columns grouped according to k1 and k2.

```plain text
+-----------------+-------+--------+------+-------+---------+-------+
| IndexName       | Field | Type   | Null | Key   | Default | Extra |
+-----------------+-------+--------+------+-------+---------+-------+
| k1_k2_sumk3     | k1    | INT    | Yes  | true  | N/A     |       |
|                 | k2    | INT    | Yes  | true  | N/A     |       |
|                 | k3    | BIGINT | Yes  | false | N/A     | SUM   |
+-----------------+-------+--------+------+-------+---------+-------+
```

Because the materialized view does not declare a sort column, and it adopts an aggregation function, StarRocks supplements the grouped columns k1 and k2 by default.

Example 4: Create a synchronous materialized view to remove duplicate rows.

```sql
create materialized view deduplicate as
select k1, k2, k3, k4 from duplicate_table group by k1, k2, k3, k4;
```

The materialized view's schema is shown below. The materialized view contains k1, k2, k3, and k4 columns, and there are no duplicate rows.

```plain text
+-----------------+-------+--------+------+-------+---------+-------+
| IndexName       | Field | Type   | Null | Key   | Default | Extra |
+-----------------+-------+--------+------+-------+---------+-------+
| deduplicate     | k1    | INT    | Yes  | true  | N/A     |       |
|                 | k2    | INT    | Yes  | true  | N/A     |       |
|                 | k3    | BIGINT | Yes  | true  | N/A     |       |
|                 | k4    | BIGINT | Yes  | true  | N/A     |       |
+-----------------+-------+--------+------+-------+---------+-------+
```

Example 5: Create a non-aggregated synchronous materialized view that does not declare a sort column.

The schema of the base table is shown below:

```plain text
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

The materialized view contains k3, k4, k5, k6, and k7 columns, and no sort column is declared. Create the materialized view with the following statement:

```sql
create materialized view mv_1 as
select k3, k4, k5, k6, k7 from all_type_table;
```

StarRocks automatically uses k3, k4, and k5 as the sort columns by default. The sum of the bytes occupied by these three column types is 4 (INT) + 8 (BIGINT) + 16 (DECIMAL) = 28 < 36. So these three columns are added as sort columns.

The materialized view's schema is as follows.

```plain text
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

It can be observed that the `key` field of the k3, k4, and k5 columns is `true`, which indicates that they are the sort keys. The key field of the k6, and k7 columns is `false`, which indicates that they are not the sort keys.

Example 6: Create a synchronous materialized view that contains the WHERE clause and complex expressions.

```SQL
-- Create the base table: user_event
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

  -- Create the materialized view with the WHERE clause and complex expresssions.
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

### Examples of asynchronous materialized views

The following examples are based on the base tables below:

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

Example 1: Create a non-partitioned materialized view.

```SQL
-- create an unpartitioned materialized view sorted by lo_custkey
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

Example 2: Create a partitioned materialized view.

```SQL
-- create a partitioned materialized view partitioned by `lo_orderdate` and sorted by `lo_custkey`.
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

-- Use the date_trunc() function to partition the materialized view by month.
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

Example 3: Create an asynchronous materialized view.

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

Example 4: Create a partitioned materialized view and use `str2date` to transform the STRING type partition key of the base table into the date type as for the materialized view.

``` SQL

-- Hive Table with string partition column.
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


-- Create the materialied view  with `str2date`.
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

Example 5: Create a partitioned materialized view with multi-column partition expression upon the base table from Iceberg Catalog (Spark).

The definition of the base table in Spark:

```SQL
-- The partition expression of the base table contains multiple columns and a `days` transform.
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

Create a materialized view with its partition columns mapped one-to-one with those of the base table:

```SQL
CREATE MATERIALIZED VIEW test_days
PARTITION BY (l_returnflag, l_linestatus, date_trunc('day', l_shipdate))
REFRESH DEFERRED MANUAL
AS 
SELECT * FROM iceberg_catalog.test_db.lineitem_days;
```

Example 6: Create a partitioned materialized view, define Common Partition Expression TTL for it, and enable the `force_mv` semantic for query rewrite.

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

Example 7: Create a partition materialized view with a specific sort key:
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

Example 8: Create an incremental materialized view.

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

The `refreshMode` field has been added to the `EXTRA_MESSAGE` column in `information_schema.task_runs` to indicate the refresh mode of the `TaskRun`. For more details, see [materialized_view_task_run_details](../../../using_starrocks/async_mv/materialized_view_task_run_details.md).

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
