---
displayed_sidebar: docs
keywords: ['alter table']
description: "Modifies an existing StarRocks table: renaming, partitioning, bucketing, columns, rollup indexes, and table properties."
products: [oss, enterprise, cloud, anywhere]
---

# ALTER TABLE

import Beta from '../../../_assets/commonMarkdown/_beta.mdx'

ALTER TABLE Modifies an existing table, including:

- [Rename table, partition, rollup, or column](#rename)
- [Modify table comment](#alter-table-comment-from-v31)
- [Modify partitions (add/delete partitions and modify partition attributes)](#modify-partition)
- [Modify the bucketing method and number of buckets](#modify-the-bucketing-method-and-number-of-buckets-from-v32)
- [Modify the tablet size](#modify-the-tablet-size)
- [Modify columns (add/delete columns, change column order, and modify column comment)](#modify-columns-adddelete-columns-change-column-order-modify-column-comment)
- [Create/delete rollup](#modify-rollup)
- [Create/delete index](#modify-indexes)
- [Modify table properties](#modify-table-properties)
- [Atomic swap](#swap)
- [Manual data version compaction](#manual-compaction-from-31)
- [Drop Primary Key Persistent Index](#drop-primary-key-persistent-index-from-339)

:::tip
This operation requires the ALTER privilege on the destination table.
:::

## Syntax

```SQL
ALTER TABLE [<db_name>.]<tbl_name>
alter_clause1[, alter_clause2, ...]
```

`alter_clause` can held the following operations: rename, comment, partition, bucket, column, rollup, index, table property, swap, and compaction.

- rename: renames a table, rollup, partition, or column (supported from **v3.3.2 onwards**).
- comment: modifies the table comment (supported from **v3.1 onwards**).
- partition: modifies partition properties, drops a partition, or adds a partition.
- bucket: modifies the bucketing method and number of buckets.
- column: adds, drops, or reorders columns, modifies column type or comment
- rollup: creates or drops a rollup.
- index: modifies indexes.
- swap: atomic exchange of two tables.
- compaction: performs manual compaction to merge versions of loaded data (supported from **v3.1 onwards**).
- drop persistent index: Drop persistent index for Primary Key table in shared-data cluster (supported from **v3.3.9 onwards**).

## Limits and usage notes

- Operations on partition, column, and rollup index cannot be performed in one ALTER TABLE statement.
- One table can have only one ongoing schema change operation at a time. You cannot run two schema change commands on a table at the same time.
- Operations on bucket, column and rollup are asynchronous operations. A success message is return immediately after the task is submitted. You can run the [SHOW ALTER TABLE](SHOW_ALTER.md) command to check the progress, and run the [CANCEL ALTER TABLE](CANCEL_ALTER_TABLE.md) command to cancel the operation.
- Operations on rename, comment, partition, index and swap are synchronous operations, and a command return indicates that the execution is finished.

### Rename

Rename supports modification of table name, rollup, and partition name.

#### Rename a table

```sql
ALTER TABLE <tbl_name> RENAME <new_tbl_name>
```

#### Rename a rollup

```sql
ALTER TABLE [<db_name>.]<tbl_name>
RENAME ROLLUP <old_rollup_name> <new_rollup_name>
```

#### Rename a partition

```sql
ALTER TABLE [<db_name>.]<tbl_name>
RENAME PARTITION <old_partition_name> <new_partition_name>
```

#### Rename a column

From v3.3.2 onwards, StarRocks supports renaming columns.

```sql
ALTER TABLE [<db_name>.]<tbl_name>
RENAME COLUMN <old_col_name> [ TO ] <new_col_name>
```

:::note

- After renaming a column from A to B, adding a new column named A is not supported.
- Materialized views built on a renamed column will not take effect. You must rebuild them upon the column with the new name.

:::

### Alter table comment (from v3.1)

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name> COMMENT = "<new table comment>";
```

### Modify partition

#### ADD PARTITION(S)

You must strictly follow the respective syntax to add range partitions or list partitions.

:::note
- Adding expression partitions is not supported.
- Please note that `PARTITION BY date_trunc(column)` and `PARTITION BY time_slice(column)` are considered range partitioning, despite their format of expression partitioning. Therefore, you can use the following syntax for range partitions to add new partitions to tables use such partitioning strategies.
:::

Syntax：

- Range partitions

    ```SQL
    ALTER TABLE
        ADD { single_range_partition | multi_range_partitions } [distribution_desc] ["key"="value"];

    single_range_partition ::=
        PARTITION [IF NOT EXISTS] <partition_name> VALUES partition_key_desc

    partition_key_desc ::=
        { LESS THAN { MAXVALUE | value_list }
        | [ value_list , value_list ) } -- Note that [ represents a left-closed interval.

    value_list ::=
        ( <value> [, ...] )

    multi_range_partitions ::=
        { PARTITIONS START ("<start_date_value>") END ("<end_date_value>") EVERY ( INTERVAL <N> <time_unit> )
        | PARTITIONS START ("<start_integer_value>") END ("<end_integer_value>") EVERY ( <granularity> ) } -- The partition column values still need to be enclosed in double quotes even if the partition column values specified by START and END are integers. However, the interval values in the EVERY clause do not need to be enclosed in double quotes.
    ```

- List partitions

    ```SQL
    ALTER TABLE
        ADD PARTITION <partition_name> VALUES IN (value_list) [distribution_desc] ["key"="value"];

    value_list ::=
        value_item [, ...]

    value_item ::=
        { <value> | ( <value> [, ...] ) }
    ```

Parameters:

- Partition-related parameters:

  - For range partitions, you can add a single range partition (`single_range_partition`) or multiple range partitions in batch (`multi_range_partitions`).
  - For list partitions, you can only add a single list partition.

- `distribution_desc`:

   You can set the number of buckets for the new partition separately, but you cannot set the bucketing method separately.

- `"key"="value"`:

   You can set properties for the new partition. For details, see [CREATE TABLE](CREATE_TABLE.md#properties).

Examples:

- Range partitions

  - If the partition column is specified as `event_day` at table creation, for example `PARTITION BY RANGE(event_day)`, and a new partition needs to be added after table creation, you can execute:

    ```sql
    ALTER TABLE site_access ADD PARTITION p4 VALUES LESS THAN ("2020-04-30");
    ```

  - If the partition column is specified as `datekey` at table creation, for example `PARTITION BY RANGE (datekey)`, and multiple partitions need to be added in batch after table creation, you can execute:

    ```sql
    ALTER TABLE site_access
        ADD PARTITIONS START ("2021-01-05") END ("2021-01-10") EVERY (INTERVAL 1 DAY);
    ```

- List partitions

  - If a single partition column is specified at table creation, for example `PARTITION BY LIST (city)`, and a new partition needs to be added after table creation, you can execute:

    ```sql
    ALTER TABLE t_recharge_detail2
    ADD PARTITION pCalifornia VALUES IN ("Los Angeles","San Francisco","San Diego");
    ```

  - If multiple partition columns are specified at table creation, for example `PARTITION BY LIST (dt,city)`, and a new partition needs to be added after table creation, you can execute:

    ```sql
    ALTER TABLE t_recharge_detail4 
    ADD PARTITION p202204_California VALUES IN
    (
        ("2022-04-01", "Los Angeles"),
        ("2022-04-01", "San Francisco"),
        ("2022-04-02", "Los Angeles"),
        ("2022-04-02", "San Francisco")
    );
    ```

#### DROP PARTITION(S)

- Drop a single partition:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PARTITION [ IF EXISTS ] <partition_name> [ FORCE ]
```

- Drop partitions in batch (Supported from v3.4.0):

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PARTITIONS [ IF EXISTS ]  { partition_name_list | multi_range_partitions } [ FORCE ]

partition_name_list ::= ( <partition_name> [, ... ] )

multi_range_partitions ::=
    { START ("<start_date_value>") END ("<end_date_value>") EVERY ( INTERVAL <N> <time_unit> )
    | START ("<start_integer_value>") END ("<end_integer_value>") EVERY ( <granularity> ) } -- The partition column values still need to be enclosed in double quotes even if the partition column values are integers. However, the interval values in the EVERY clause do not need to be enclosed in double quotes.
```

  Notes for `multi_range_partitions`:

  - It only applies to Range Partitioning.
  - The parameters involved is consistent with those in [ADD PARTITION(S)](#add-partitions).
  - It only supports partitions with a single Partition Key.

- Drop partitions with Common Partition Expression (Supported from v3.5.0):

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PARTITIONS WHERE <expr>
```

From v3.5.0 onwards, StarRocks supports dropping partitions using Common Partition Expression. You can specify a WHERE clause with an expression to filter the partitions to drop.
- The expression declares the partitions to be dropped. Partitions that meet the condition in the expression will be dropped in batch. Be cautious when proceeding.
- The expression can only contain partition columns and constants. Non-partition columns are not supported.
- Common Partition Expression applies to List partitions and Range partitions differently:
  - For tables with List partitions, StarRocks supports deleting partitions filtered by the Common Partition Expression.
  - For tables with Range partitions, StarRocks can only filter and delete partitions using the partition pruning capability of FE. Partitions correspond to predicates that are not supported by partition pruning cannot be filtered and deleted.

Example:

```sql
-- Drop the data earlier than the last three months. Column `dt` is the partition column of the table.
ALTER TABLE t1 DROP PARTITIONS WHERE dt < CURRENT_DATE() - INTERVAL 3 MONTH;
```

:::note

- Keep at least one partition for partitioned tables.
- If FORCE is not specified, you can recover the dropped partitions by using the [RECOVER](../backup_restore/RECOVER.md) command within a specified period (1 day by default).
- If FORCE is specified, the partitions will be deleted directly regardless of whether there are any unfinished operations on the partitions, and they cannot be recovered. Thus, generally, this operation is not recommended.

:::

#### Add a temporary partition

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name> 
ADD TEMPORARY PARTITION [IF NOT EXISTS] <partition_name>
{ single_range_partition | multi_range_partitions | list_partitions }
[DISTRIBUTED BY HASH (k1[,k2 ...]) [BUCKETS num]]

-- For details of single_range_partition and multi_range_partitions, see ADD PARTITION(S) section in this page.

list_partitions::= 
    PARTITION <partition_name> VALUES IN (value_list)

value_list ::=
    value_item [, ...]

value_item ::=
    { <value> | ( <value> [, ...] ) }
```

#### Use a temporary partition to replace the current partition

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
REPLACE PARTITION <partition_name>
partition_desc ["key"="value"]
WITH TEMPORARY PARTITION
partition_desc ["key"="value"]
[PROPERTIES ("key"="value", ...)]
```

#### Drop a temporary partition

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP TEMPORARY PARTITION <partition_name>
```

#### Modify partition properties

**Syntax**

```sql
ALTER TABLE [<db_name>.]<tbl_name>
MODIFY PARTITION { <partition_name> | ( <partition1_name> [, <partition2_name> ...] ) | (*) }
SET ("key" = "value", ...);
```

**Usages**

- The following properties of a partition can be modified:

  - storage_medium
  - storage_cooldown_ttl or storage_cooldown_time
  - replication_num

- For the table that has only one partition, the partition name is the same as the table name. If the table is divided into multiple partitions, you can use `(*)`to modify the properties of all partitions, which is more convenient.

- Execute `SHOW PARTITIONS FROM <tbl_name>` to view the partition properties after modification.

### Modify the bucketing method and number of buckets (from v3.2)

Syntax:

```SQL
ALTER TABLE [<db_name>.]<table_name>
[ partition_names ]
[ distribution_desc ]

partition_names ::= 
    (PARTITION | PARTITIONS) ( <partition_name> [, <partition_name> ...] )

distribution_desc ::=
    DISTRIBUTED BY RANDOM [ BUCKETS <num> ] |
    DISTRIBUTED BY HASH ( <column_name> [, <column_name> ...] ) [ [ DEFAULT ] BUCKETS <num> ]
```

Example:

For example, the original table is a Duplicate Key table where hash bucketing is used and the number of buckets is automatically set by StarRocks.

```SQL
CREATE TABLE IF NOT EXISTS details (
    event_time DATETIME NOT NULL COMMENT "datetime of event",
    event_type INT NOT NULL COMMENT "type of event",
    user_id INT COMMENT "id of user",
    device_code INT COMMENT "device code",
    channel INT COMMENT ""
)
DUPLICATE KEY(event_time, event_type)
PARTITION BY date_trunc('day', event_time)
DISTRIBUTED BY HASH(user_id);

-- Insert data of several days
INSERT INTO details (event_time, event_type, user_id, device_code, channel) VALUES
-- Data of November 26th
('2023-11-26 08:00:00', 1, 101, 12345, 2),
('2023-11-26 09:15:00', 2, 102, 54321, 3),
('2023-11-26 10:30:00', 1, 103, 98765, 1),
-- Data of November 27th
('2023-11-27 08:30:00', 1, 104, 11111, 2),
('2023-11-27 09:45:00', 2, 105, 22222, 3),
('2023-11-27 11:00:00', 1, 106, 33333, 1),
-- Data of November 28th
('2023-11-28 08:00:00', 1, 107, 44444, 2),
('2023-11-28 09:15:00', 2, 108, 55555, 3),
('2023-11-28 10:30:00', 1, 109, 66666, 1);
```

#### Modify the bucketing method only

> **NOTICE**
>
> - The modification is applied to all partitions in the table and cannot be applied to specific partitions only.
> - Although only the bucketing method needs to be modified, the number of buckets still needs to be specified in the command using `BUCKETS <num>`. If `BUCKETS <num>` is not specified, it means that the number of buckets is automatically determined by StarRocks.

- The bucketing method is modified to random bucketing from hash bucketing and the number of buckets remains automatically set by StarRocks.

  ```SQL
  ALTER TABLE details DISTRIBUTED BY RANDOM;
  ```

- The keys for hash bucketing are modified to `user_id, event_time` from `event_time, event_type`. And the number of buckets remains automatically set by StarRocks.

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id, event_time);
  ```

#### Modify the number of buckets only

> **NOTICE**
>
> Although only the number of buckets needs to be modified, the bucketing method still needs to be specified in the command, for example, `HASH(user_id)`.

- Use the existing hash columns in the same order to change the bucket count to 10 for the whole table. The job rewrites existing partitions with 10 buckets. When the job reaches `FINISHED`, it sets the table default to 10. Partitions whose creation starts after the job finishes inherit 10 buckets when they use the table default.

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id) BUCKETS 10;
  ```

  An offline bucket-count change can finish after rewriting some partitions and skipping others. Concurrent loads can cause the job to skip a partition. `SHOW ALTER TABLE OPTIMIZE` reports the job as `FINISHED`. Users with any privilege on the table can see each skipped partition and its reason in `Msg`. Skipped partitions retain their data and bucket counts. If no partition can be replaced, the job is `CANCELLED` and the table keeps its previous default.

- Modify the default number of buckets of the table to 10 from being automatically set by StarRocks **without changing that of existing partitions** (supported from v3.5.8 and v4.0.1 onwards).

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id) DEFAULT BUCKETS 10;
  ```

  > **NOTICE**
  >
  > You cannot specify both `partition_names` and `DEFAULT`.

- Use `PARTITIONS` to change the bucket count to 15 only for the specified partitions. New partitions continue to use the existing table default.

  ```SQL
  ALTER TABLE details PARTITIONS (p20231127, p20231128) DISTRIBUTED BY HASH(user_id) BUCKETS 15 ;
  ```

  > **NOTE**
  >
  > Partition names can be viewed by executing `SHOW PARTITIONS FROM <table_name>;`.

#### Modify both the bucketing method and the number of buckets

> **NOTICE**
>
> The modification is applied to all partitions in the table and cannot be applied to specific partitions only.

- Modify the bucketing method from hash bucketing to random bucketing, and change the number of buckets to 10 from being automatically set by StarRocks.

   ```SQL
   ALTER TABLE details DISTRIBUTED BY RANDOM BUCKETS 10;
   ```

- Modify the key for hash bucketing, and change the number of buckets to 10 from being automatically set by StarRocks. The key used for hashing bucketing is modified to `user_id, event_time` from the original `event_time, event_type`. The number of buckets is modified to 10 from automatically set by StarRocks.

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id, event_time) BUCKETS 10;
  ```

### Modify the tablet size

StarRocks supports splitting and merging tablets from v4.1 onwards, allowing dynamic management of tablet size, thus an adaptive mechanism for handling data skew.

Syntax for SPLIT:

```SQL
ALTER TABLE <table_name> SPLIT { TABLET | TABLETS }
    [ 
        { PARTITION (<partition_name>) |  PARTITIONS (<partition_name1>, <partition_name2>, ...) } 
    ｜
        { (<tablet_id>) | (<tablet_id1>, <tablet_id2>, <tablet_id3>, ...) }
    ]
[PROPERTIES (
    "tablet_reshard_target_size"="<target_size>")
]
```

Syntax for MERGE:

```SQL
ALTER TABLE <table_name> MERGE { TABLET | TABLETS }
    [
        { PARTITION (<partition_name>) | PARTITIONS (<partition_name1>, <partition_name2>, ...) }
    ｜
        { (<tablet_id1>, <tablet_id2>, ...) | (<tablet_id1>, <tablet_id2>, ...) (<tablet_id3>, <tablet_id4>, ...) ... }
    ]
[PROPERTIES (
    "tablet_reshard_target_size"="<target_size>")
]
```

Parameter:

- `tablet_reshard_target_size`: The target size of the tablets after the SPLIT or MERGE operation. Default: the table property `tablet_reshard_target_size` if the table has it, otherwise the FE configuration `tablet_reshard_target_size` (Default: 10 GB). Automatic splitting and merging use the same default, referred to as the table's target size below. You do not need to specify this parameter if you have explicitly specified tablet IDs.

  For a manual SPLIT without tablet IDs, the target size must be positive. If the FE configuration `tablet_reshard_target_size` is `0`, specify a positive value in `PROPERTIES`, even if the table has the table property `tablet_reshard_target_size`; otherwise, the statement fails with `Invalid tablet_reshard_target_size: 0`. The 1.5-times split threshold below applies only to positive target sizes.

  - A tablet will be split if both the following conditions are met:
    - The size of the tablet is **at least** 1.5 times `tablet_reshard_target_size` (that is, `ceil(1.5 × tablet_reshard_target_size)`). With the 10 GB default, a tablet is split once it reaches 15 GB. Both automatic splitting and a manual `ALTER TABLE ... SPLIT` use this threshold: automatic splitting measures against the table's target size, while a manual SPLIT uses the value specified in `PROPERTIES`, or the table's target size if none is specified. This also holds when you specify tablet IDs: a specified tablet below the threshold is not split, and if no tablet qualifies, the statement fails with `No tablets need to split in table ...`.
    - The number of tablets that are running tablet SPLIT or MERGE is less than the FE configuration `tablet_reshard_max_parallel_tablets` (Default: 10240).

  - Tablets are also split before they reach that threshold while the materialized index they belong to has fewer tablets than the number of compute nodes in its warehouse -- capped by `tablet_reshard_max_split_count`, so lowering that configuration lowers the tablet count at which this stops -- and holds less data than that many times the table's target size. The free slots go to the tablets the threshold above does not already split, one more tablet at a time and to the largest pieces first, as long as every resulting tablet is at least `tablet_reshard_min_split_size` and no tablet is split into more tablets than one split allows. With `tablet_reshard_min_split_size` at its 2 GB default, a single-tablet index splits once its tablet reaches 4 GB, and on three compute nodes an index that has reached two tablets gets its third once one of them reaches 4 GB. This allows a newly created partition to reach cluster-wide write parallelism sooner. This rule applies to automatic splitting and to a manual SPLIT that specifies neither tablet IDs nor `tablet_reshard_target_size`. Specifying either one disables it, leaving only the threshold above. Setting `tablet_reshard_min_split_size` at or above the table's target size disables it for that table. To disable it for the whole cluster, set `tablet_reshard_min_split_size` at or above the FE configuration `tablet_reshard_target_size` and at or above the table property `tablet_reshard_target_size` of every table that has it.

  - MERGE requires the FE configuration `tablet_reshard_enable_tablet_merge` to be `true` (Default: `false`). Otherwise, tablets are never merged automatically, and `ALTER TABLE ... MERGE` is rejected. When it is enabled, tablets are merged as follows:
    - Automatic merging is triggered when the total size of any two adjacent tablets in a materialized index is **smaller** than 80% of `tablet_reshard_target_size` (that is, `ceil(0.8 × tablet_reshard_target_size)`), measured against the table's target size. With the 10 GB default, merging is triggered once two adjacent tablets together are smaller than 8 GB.
    - Automatic merging and a manual MERGE that does not specify tablet IDs select the tablets to merge in the same way. A manual MERGE uses the value specified in `PROPERTIES`, or the table's target size if none is specified. Only tablets smaller than `ceil(0.8 × tablet_reshard_target_size)` are merged. Adjacent tablets of this kind are grouped in range order, the total size of each group does not exceed `tablet_reshard_target_size`, and any larger tablet between them ends the group. A merge never reduces a materialized index below its parallelism floor, which is the number of compute nodes in its warehouse, capped by `tablet_reshard_max_split_count` and no less than 2. If no tablet can be merged, the manual statement fails with `No tablets need to merge in table ...`.
    - A manual MERGE that specifies tablet IDs merges each specified group as is, without checking tablet sizes or the parallelism floor. Each group must consist of at least two contiguous tablets in the same partition and materialized index.
    - A tablet is merged, automatically or manually, only when it no longer shares data files with other tablets. The tablets produced by a SPLIT share the data files of the original tablet until compaction rewrites them, so run `ALTER TABLE ... COMPACT` on their partition before merging them back.
    - In all cases, the number of tablets that are running tablet SPLIT or MERGE must be less than the FE configuration `tablet_reshard_max_parallel_tablets` (Default: 10240).

:::note

MERGE is **not supported** on a range-distributed Primary Key table whose `ORDER BY` differs from its primary key. Such a table routes rows by a range in primary-key space while its segments are laid out in sort-key order, so a merge cannot decide which source tablet still owns a given row of a segment those sources share. Both `ALTER TABLE ... MERGE TABLETS` and the automatic size-based merge are refused with `Merge tablet is not supported on a range-distributed primary key table whose ORDER BY differs from the primary key`.

SPLIT is unaffected, and a Primary Key table whose `ORDER BY` is its primary key can still be merged.

:::

From v4.2.1 onwards, for range-distributed tables in shared-data clusters, split and merge jobs on the same table can run concurrently when their target physical partitions do not overlap. Jobs that touch the same physical partition conflict, even if they target different materialized indexes. This also applies to pre-split jobs triggered by concurrent loads into different partitions.

A physical partition becomes available for another split or merge when its job finishes or aborts. The table remains in `TABLET_RESHARD` state while any split or merge job is active. From v4.2.1 onwards, in this state, you can still add, drop, and replace partitions (including temporary partitions), truncate partitions, modify partition properties, rename the table, its partitions, rollups, and columns, change the table comment, and swap the table with another table. A partition (other than a temporary partition) that a job is splitting or merging can be dropped only with `DROP PARTITION ... FORCE`, which cannot be recovered. Other ALTER TABLE statements, such as schema changes, are rejected until the jobs finish. To check the status of the jobs, query `information_schema.tablet_reshard_jobs`. The table returns to `NORMAL` after all active split and merge jobs finish or abort.

All participating FEs must support this concurrency policy. Before rolling back to an older FE version, wait for all split and merge jobs to finish or abort.

For detailed examples, see [Split or merge tablets](#split-or-merge-tablets).

### Modify columns (add/delete columns, change column order, modify column comment)

#### Native GEO columns (experimental)

With [`enable_experimental_geo_table`](../../../administration/configuration/FE_parameters/stats_storage.md#enable_experimental_geo_table)
enabled on the FE, `ADD COLUMN` and `ADD COLUMN (...)` accept only nullable `GEOGRAPHY` and `GEOMETRY('CRS')` value columns
in permanent internal OLAP `DUPLICATE KEY` and `AGGREGATE KEY` tables. You can use `AFTER` and either omit the default
or specify `DEFAULT NULL`. Existing rows read as SQL `NULL` for the added columns.
Temporary tables do not support `ALTER TABLE`.

For `AGGREGATE KEY` tables, specify `REPLACE` or `REPLACE_IF_NOT_NULL` for a GEO value column.
`CREATE TABLE` can declare a `REPLACE` column `NOT NULL`. `ADD COLUMN` requires a nullable declaration
because historical rows read as SQL `NULL`. When you use `MODIFY COLUMN`, keep the existing aggregate
method. The standard `REPLACE_IF_NOT_NULL` rules normalize the column to nullable on CREATE and MODIFY.

Use `DROP COLUMN`, `RENAME COLUMN`, and column reordering with the usual rules for the table type.
Use `MODIFY COLUMN` to change a GEO column's position or comment or to make an existing `NOT NULL`
GEO column nullable. Keep the full GEO descriptor, including the type and CRS. In a full
`MODIFY COLUMN` definition, both explicit `NULL` and omission of the nullability attribute make the
column nullable. To keep `NOT NULL`, specify it and omit the default. `DEFAULT NULL` is allowed
only for nullable columns. Changing a nullable GEO column to `NOT NULL`, converting its type, or
changing its descriptor is rejected. CRS identifiers are case-insensitive.
`EPSG:3857` and `EPSG:03857` are distinct.

#### Add a column to the specified location of the specified index

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD COLUMN [IF NOT EXISTS] column_name column_type [KEY | agg_type] [DEFAULT "default_value"]
[AFTER column_name|FIRST]
[TO rollup_index_name]
[PROPERTIES ("key"="value", ...)]
```

Note:

1. If you add a value column to an Aggregate table, you need to specify agg_type.
2. If you add a key column to a non-Aggregate table (such as a Duplicate Key table), you need to specify the KEY keyword. On an Aggregate table, a column that specifies neither `agg_type` nor `KEY` is ambiguous and is rejected, because creating a key column would change the table's aggregation key and rewrite existing data. Set the FE configuration item `allow_implicit_key_column_in_agg_add_column` to `true` to restore the earlier behavior, where such a column became a key column.
3. You cannot add a column that already exists in the base index to the rollup. (You can recreate a rollup if needed.)
4. On range-distribution tables in shared-data clusters, adding a key column (which joins the range sort key) is supported for Duplicate Key, Aggregate, and Unique Key tables, from v4.2 onwards. The operation triggers an online rewrite, and the added key column must have a constant `DEFAULT` value. It is not supported for Primary Key tables, or for tables that have a rollup or synchronous materialized view.

With `IF NOT EXISTS`, StarRocks skips a column whose name already exists in the target index, using case-insensitive comparison. The existing column's type, default value, and position remain unchanged. Without this clause, adding a column that already exists in the base index still reports an error.

For a parenthesized column list, each column is checked separately: existing columns are skipped and missing columns are added. This also applies to columns added earlier in the same ALTER TABLE statement. Each ADD COLUMN clause needs its own `IF NOT EXISTS`. If all the columns in the statement are skipped and the statement has no other clause, the statement makes no change: its `PROPERTIES` are not applied and no Schema Change task is created.

The statement must still pass the normal syntax, column definition, target index, and privilege checks, and the column named in `AFTER` must exist. A skipped column keeps its current position: `FIRST` and `AFTER` do not move it, and the key and value column order of the table is not checked for it. For example, on a Duplicate Key table, `ADD COLUMN IF NOT EXISTS v1 INT FIRST` fails when `v1` does not exist, because a value column cannot be placed before the key columns, but succeeds without any change when `v1` already exists. `IF NOT EXISTS` does not allow concurrent schema changes on the same table; wait for an ongoing change to finish before retrying.

`IF NOT EXISTS` is supported only for StarRocks native tables.

```sql
ALTER TABLE site_access ADD COLUMN IF NOT EXISTS new_col INT DEFAULT "0";
ALTER TABLE site_access ADD COLUMN IF NOT EXISTS (new_col INT DEFAULT "0", another_col INT DEFAULT "1");
```

#### Add multiple columns to specified index

Syntax:

- Add multiple columns

  ```sql
  ALTER TABLE [<db_name>.]<tbl_name>
  ADD COLUMN [IF NOT EXISTS] (column_name1 column_type [KEY | agg_type] DEFAULT "default_value", ...)
  [TO rollup_index_name]
  [PROPERTIES ("key"="value", ...)]
  ```

- Add multiple columns and use AFTER to specify locations of the added columns

  ```sql
  ALTER TABLE [<db_name>.]<tbl_name>
  ADD COLUMN [IF NOT EXISTS] column_name1 column_type [KEY | agg_type] DEFAULT "default_value" AFTER column_name,
  ADD COLUMN [IF NOT EXISTS] column_name2 column_type [KEY | agg_type] DEFAULT "default_value" AFTER column_name
  [, ...]
  [TO rollup_index_name]
  [PROPERTIES ("key"="value", ...)]
  ```

Note:

1. If you add a value column to an Aggregate table, you need to specify `agg_type`.

2. If you add a key column to a non-Aggregate table, you need to specify the KEY keyword. On an Aggregate table, a column that specifies neither `agg_type` nor `KEY` is ambiguous and is rejected. Set the FE configuration item `allow_implicit_key_column_in_agg_add_column` to `true` to restore the earlier behavior.

3. You cannot add a column that already exists in the base index to the rollup. (You can create another rollup if needed.)

4. On range-distribution tables in shared-data clusters, adding a key column (which joins the range sort key) is supported for Duplicate Key, Aggregate, and Unique Key tables, from v4.2 onwards. The operation triggers an online rewrite, and the added key column must have a constant `DEFAULT` value. It is not supported for Primary Key tables, or for tables that have a rollup or synchronous materialized view.

#### Add a generated column (from v3.1)

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD COLUMN [IF NOT EXISTS] col_name data_type [NULL] AS generation_expr [COMMENT 'string']
```

You can add a generated column and specify its expression. [The generated column](../generated_columns.md) can be used to precompute and store the results of expressions, which significantly accelerates queries with the same complex expressions. Since v3.1, StarRocks supports generated columns.

#### Drop a column from specified index

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP COLUMN column_name
[FROM rollup_index_name];
```

Note:

1. You cannot drop partition column.
2. If the column is dropped from the base index, it will also be dropped if it is included in the rollup.
3. On range-distribution tables in shared-data clusters, dropping a key column (a range sort-key column) is supported for Duplicate Key and Aggregate tables (Aggregate only when there is no `REPLACE` or `REPLACE_IF_NOT_NULL` value column), from v4.2 onwards. The operation triggers an online rewrite that re-sorts the data, and re-aggregates it under the reduced key for Aggregate tables. It is not supported for Primary Key or Unique Key tables, for a column that has an index (drop the index first), or for tables that have a rollup or synchronous materialized view.

#### Modify the column type, position, comment, and other properties

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
MODIFY COLUMN <column_name> 
[ column_type [ KEY | agg_type ] ] [ NULL | NOT NULL ] 
[ DEFAULT "<default_value>"] [ COMMENT "<new_column_comment>" ]
[ AFTER <column_name> | FIRST ]
[ FROM rollup_index_name ]
[ PROPERTIES ("key"="value", ...) ]
```

Note:

1. If you modify the value column in aggregation models, you need to specify agg_type.
2. If you modify the key column in non-aggregation models, you need to specify the KEY keyword.
3. While modifying the type, default value, nullability, and position, you must specify the full definition of the column in the statement.
4. Modifying only the column comment — whether via `MODIFY COLUMN <column_name> COMMENT "<new_column_comment>"` or via a full column definition where only the comment differs — changes only the metadata and does not initiate a Schema Change task. This applies to Primary Key columns, key columns, and regular columns. If the full definition also changes any other attribute of the column, the statement initiates a Schema Change task as usual.
5. The partition column cannot be modified.
6. The following types of conversions are currently supported (accuracy loss is guaranteed by the user).

   - Convert TINYINT/SMALLINT/INT/BIGINT to TINYINT/SMALLINT/INT/BIGINT/DOUBLE.
   - Convert TINYINT/SMALLINT/INT/BIGINT/LARGEINT/FLOAT/DOUBLE/DECIMAL to VARCHAR. VARCHAR supports modification of maximum length.
   - Convert VARCHAR to TINYINT/SMALLINT/INT/BIGINT/LARGEINT/FLOAT/DOUBLE.
   - Convert VARCHAR to DATE (currently support six formats: "%Y-%m-%d", "%y-%m-%d", "%Y%m%d", "%y%m%d", "%Y/%m/%d, "%y/%m/%d")
   - Convert DATETIME to DATE(only year-month-day information is retained, i.e.  `2019-12-09 21:47:05` `<-->` `2019-12-09`)
   - Convert DATE to DATETIME (set hour, minute, second to zero, For example: `2019-12-09` `<-->` `2019-12-09 00:00:00`)
   - Convert FLOAT to DOUBLE
   - Convert INT to DATE (If the INT data fails to convert, the original data remains the same)

7. Conversion from NULL to NOT NULL is not supported.
8. You can modify several properties in a single MODIFY COLUMN clause. However, some combination of properties are not supported.

#### Reorder the columns of specified index

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ORDER BY (column_name1, column_name2, ...)
[FROM rollup_index_name]
[PROPERTIES ("key"="value", ...)]
```

Note:

- All columns in the index must be written.
- The value column is listed after the key column.

#### Modify the sort key

Since v3.0, the sort keys for the Primary Key tables can be modified. v3.3 extends this support to Duplicate Key tables, Aggregate tables, and Unique Key tables.

The sort keys in Duplicate Key tables and Primary Key tables can be combination of any sort columns. The sort keys in Aggregate tables and Unique Key tables must include all key columns, but the order of the columns does not need to be same as the key columns.

Syntax:

```SQL
ALTER TABLE [<db_name>.]<table_name>
[ order_desc ]

order_desc ::=
    ORDER BY <column_name> [, <column_name> ...]
```

Example: modify the sort keys in Primary Key tables.

For example, the original table is a Primary Key table where the sort key and the primary key are coupled, which is `dt, order_id`.

```SQL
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
) PRIMARY KEY (dt, order_id)
PARTITION BY date_trunc('day', dt)
DISTRIBUTED BY HASH(order_id);
```

Decouple the sort key from the primary key, and modify the sort key to `dt, revenue, state`.

```SQL
ALTER TABLE orders ORDER BY (dt, revenue, state);
```

#### Modify a STRUCT column to add or drop a field

<Beta />

From v3.2.10 and v3.3.2 onwards, StarRocks supports modifying a STRUCT column to add or drop a field, which can be nested or within an ARRAY type.

Syntax:

```sql
-- Add a field
ALTER TABLE [<db_name>.]<tbl_name> MODIFY COLUMN <column_name>
ADD FIELD field_path field_desc

-- Drop a field
ALTER TABLE [<db_name>.]<tbl_name> MODIFY COLUMN <column_name>
DROP FIELD field_path

field_path ::= [ { <field_name>. | [*]. } [ ... ] ]<field_name>

  -- Note that here `[*]` as a whole is a pre-defined symbol and represents all elements in the ARRAY field 
  -- when adding or removing a field in a STRUCT type nested within an ARRAY type.
  -- For detailed information, see the parameter description and examples of `field_path`.

field_desc ::= <field_type> [ AFTER <prior_field_name> | FIRST ]
```

Parameters:

- `field_path`: The field to be added or removed. This can be a simple field name, indicating a top-dimension field, for example, `new_field_name`, or a Column Access Path that represents a nested field, for example, `lv1_k1.lv2_k2.[*].new_field_name`.
- `[*]`: When a STRUCT type is nested within an ARRAY type, `[*]` represents all elements in the ARRAY field. It is used to add or remove a field in all STRUCT elements nested under the ARRAY field.
- `prior_field_name`: The field preceding the newly added field. Used in conjunction with the AFTER keyword to specify the order of the new field. You do not need to specify this parameter if the FIRST keyword is used, indicating the new field should be the first field. The dimension of `prior_field_name` is determined by `field_path` (specifically, the part preceding `new_field_name`, that is, `level1_k1.level2_k2.[*]`) and does not need to be specified explicitly.

Examples of `field_path`:

- Add or drop a sub-field in a STRUCT field nested within a STRUCT column.

  Suppose there is a column `fx stuct<c1 int, c2 struct <v1 int, v2 int>>`. The syntax to add a `v3` field under `c2` is:

  ```SQL
  ALTER TABLE tbl MODIFY COLUMN fx ADD FIELD c2.v3 INT
  ```

  After the operation, the column becomes `fx stuct<c1 int, c2 struct <v1 int, v2 int, v3 int>>`.

- Add or drop a sub-field in every STRUCT field nested within a ARRAY field.

  Suppose there is a column `fx struct<c1 int, c2 array<struct <v1 int, v2 int>>>`. The field `c2` is an ARRAY type, which contains a STRUCT with two fields `v1` and `v2`. The syntax to add a `v3` field to the nested STRUCT is:

  ```SQL
  ALTER TABLE tbl MODIFY COLUMN fx ADD FIELD c2.[*].v3 INT
  ```

  After the operation, the column becomes `fx struct<c1 int, c2 array<struct <v1 int, v2 int, v3 int>>>`.

For more usage instructions, see [Example - Column -14](#column).

:::note

- Currently, this feature is only supported in shared-nothing clusters.
- The table must have the `fast_schema_evolution` property enabled.
- Modifying the Value type of a MAP subfield in a STRUCT type is not supported, regardless of whether the Value type is ARRAY, STRUCT, or MAP.
- Newly added fields cannot have default values or attributes such as Nullable specified. They default to being Nullable, with a default value of null.
- After this feature is used, downgrading the cluster directly to a version that does not support this feature is not allowed.

:::

### Modify rollup

#### Create a rollup

Syntax:

```SQL
ALTER TABLE [<db_name>.]<tbl_name> 
ADD ROLLUP rollup_name (column_name1, column_name2, ...)
[ORDER BY (column_name1, column_name2, ...)]
[FROM from_index_name]
[PROPERTIES ("key"="value", ...)]
```

PROPERTIES: Support setting timeout time and the default timeout time is one day.

`ORDER BY`: defines an independent sort key for the rollup that can differ from the base table's sort key. It is supported only for range-distribution tables in shared-data clusters (from v4.2 onwards), and lets queries that filter or aggregate on the rollup's leading sort-key columns be served by the rollup. The following limitations apply:

- The table must be a Duplicate Key, Aggregate, or Unique Key table. Primary Key tables are not supported.
- Rollups on a table with `colocate_with` are supported from v4.2.1 onwards. On such a table, the rollup's `ORDER BY` must start with the colocated columns, in the same order and with the same types.
- A column in the rollup's sort key cannot be dropped, and its type cannot be changed. The only allowed change is increasing the length of a VARCHAR column on its own (without repositioning it or changing another attribute) when it is applied by fast schema evolution. `ORDER BY ... FROM <rollup>` is not supported for such a rollup.
- Multiple such rollups are supported. Each `ALTER TABLE` statement adds one rollup (add several rollups with separate statements). The rollup is always derived from the base index; `FROM <another_rollup>` is not supported.

Example:

```SQL
ALTER TABLE [<db_name>.]<tbl_name> 
ADD ROLLUP r1(col1,col2) from r0;
```

Example: create a rollup with an independent sort key on a range-distribution table in a shared-data cluster.

```SQL
ALTER TABLE example_db.my_table
ADD ROLLUP r_reorder (k1, k2, v1) ORDER BY (k2, k1);
```

#### Create rollups in batches

Syntax:

```SQL
ALTER TABLE [<db_name>.]<tbl_name>
ADD ROLLUP [rollup_name (column_name1, column_name2, ...)
[FROM from_index_name]
[PROPERTIES ("key"="value", ...)],...];
```

Example:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD ROLLUP r1(col1,col2) from r0, r2(col3,col4) from r0;
```

Note:

1. If from_index_name is not specified, then create from base index by default.
2. The columns in the rollup table must be existing columns in from_index.
3. In properties, user can specify the storage format. See CREATE TABLE for details.

#### Drop a rollup

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP ROLLUP rollup_name [PROPERTIES ("key"="value", ...)];
```

Example:

```sql
ALTER TABLE [<db_name>.]<tbl_name> DROP ROLLUP r1;
```

#### Batch drop rollups

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP ROLLUP [rollup_name [PROPERTIES ("key"="value", ...)],...];
```

Example:

```sql
ALTER TABLE [<db_name>.]<tbl_name> DROP ROLLUP r1, r2;
```

Note: You cannot drop the base index.

### Modify indexes

You can create or drop the following indexes:
- [Bitmap index](../../../table_design/indexes/Bitmap_index.md)
- [N-Gram bloom filter index](../../../table_design/indexes/Ngram_Bloom_Filter_Index.md)
- [Full-Text inverted index](../../../table_design/indexes/inverted_index.md)
- [Vector index](../../../table_design/indexes/vector_index.md)

#### Create an index

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD INDEX index_name (column) [USING { BITMAP | NGRAMBF | GIN | VECTOR } ] [COMMENT '<comment>']
```

For detailed instructions and examples on creating these indexes, see the corresponding tutorials listed above.

#### Drop an index

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP INDEX index_name;
```

### Modify table properties

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
SET ("key" = "value")
```

Currently, StarRocks supports modifying the following table properties:

- `replication_num`
- `default.replication_num`
- `default.storage_medium`
- Dynamic partitioning related properties
- `enable_persistent_index`
- `bloom_filter_columns`
- `colocate_with`
- `bucket_size` (supported since 3.2)
- `base_compaction_forbidden_time_ranges` (supported since v3.2.13)
- `enable_statistic_auto_collect`
- `tablet_reshard_target_size` (range-distributed tables only; set it to `""` to remove it). See [Modify the tablet size](#modify-the-tablet-size). Supported from v4.2.1 onwards.

The following properties control the table's internal binary log (binlog). Only Duplicate Key tables in shared-nothing clusters support binlog. These properties do not provide a CDC subscription or configure ingestion from MySQL.

- `binlog_enable` enables binary logging. The default is `false`.
- `binlog_ttl_second` sets the retention period in seconds.
- `binlog_max_size` sets the retention threshold in bytes per tablet. It includes both binlog files and the rowsets they reference.

The two retention settings default to the FE configuration items of the same names. Use `SHOW CREATE TABLE` to check the table settings.

:::note

- In most cases, you are only allowed to modify one property at a time. You can only modify multiple properties at a time only if these properties have the same prefix. Currently, only `dynamic_partition.` and `binlog_` are supported.
- You can also modify the properties by merging into the above operation on column. See the [following examples](#examples).

:::

### Swap

Swap supports atomic exchange of two tables.

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
SWAP WITH <tbl_name>;
```

:::note
- Unique Key and Foreign Key constraints between OLAP tables will be validated during Swap to ensure that the constraints of the two tables being swapped are consistent. An error will be returned if inconsistencies are detected. If no inconsistencies are detected, Unique Key and Foreign Key constraints will be automatically swapped.
- Materialized views that are depended on the tables being swapped will be automatically set to inactive, and their Unique Key and Foreign Key constraints will be removed and no longer available.
:::

### Manual compaction (from 3.1)

StarRocks uses a compaction mechanism to merge different versions of loaded data. This feature can combine small files into large files, which effectively improves query performance.

Before v3.1, compaction is performed in two ways:

- Automatic compaction by system: Compaction is performed at the BE level in the background. Users cannot specify database or table for compaction.
- Users can perform compaction by calling an HTTP interface.

Starting from v3.1, StarRocks offers a SQL interface for users to manually perform compaction by running SQL commands. They can choose a specific table or partition for compaction. This provides more flexibility and control over the compaction process.

Shared-data clusters support this feature from v3.3.0 onwards.

Base Compaction for shared-data Primary Key tables is supported from v4.1.4. Use `ALTER TABLE ... COMPACT` to request manual compaction; no additional `BASE` keyword is needed. From v4.1.7, `lake_pk_compaction_base_enable_delete_trigger` only controls automatic triggering: setting it to `false` does not affect manual requests. Manual requests also bypass both delete thresholds. Tablets without deleted rows fall back to ordinary compaction selection. Requests are asynchronous, and a single request does not guarantee a full-tablet merge. See [Base Compaction for Primary Key tables](../../../administration/management/compaction.md#primary-key-base-compaction).

> **NOTE**
>
> The v3.2.13 support for [`base_compaction_forbidden_time_ranges`](./CREATE_TABLE.md#forbid-base-compaction) applies to shared-nothing non-Primary Key tables. The 4.1 series does not support setting this property on shared-data tables. Time windows and minimum intervals for automatic shared-data Base Compaction are supported from v4.2; manual `ALTER TABLE ... COMPACT` requests bypass these restrictions.

Syntax:

```SQL
ALTER TABLE <tbl_name> [ BASE | CUMULATIVE ] COMPACT [ <partition_name> | ( <partition1_name> [, <partition2_name> ...] ) ]
```

That is:

```SQL
-- Perform compaction on the entire table.
ALTER TABLE <tbl_name> COMPACT

-- Perform compaction on a single partition.
ALTER TABLE <tbl_name> COMPACT <partition_name>

-- Perform compaction on multiple partitions.
ALTER TABLE <tbl_name> COMPACT (<partition1_name>[,<partition2_name>,...])

-- Perform cumulative compaction.
ALTER TABLE <tbl_name> CUMULATIVE COMPACT (<partition1_name>[,<partition2_name>,...])

-- Perform base compaction.
ALTER TABLE <tbl_name> BASE COMPACT (<partition1_name>[,<partition2_name>,...])
```

For shared-nothing clusters, query `information_schema.be_compactions` for compaction results. For shared-data clusters, use `SHOW PROC '/compactions'` to inspect task status and `information_schema.be_cloud_native_compactions` for tablet execution details. See [View compaction tasks](../../../administration/management/compaction.md#view-compaction-tasks).

### Drop Primary Key Persistent Index (From 3.3.9)

Syntax:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PERSISTENT INDEX ON TABLETS(<tablet_id>[, <tablet_id>, ...]);
```
> **NOTE**
>
> StarRocks only supports deleting persistent indexes for cloud-native Primary Key tables in shared-data clusters.

## Examples

### Table

1. Modify the default number of replicas of the table, which is used as the default number of replicas for newly added partitions.

    ```sql
    ALTER TABLE example_db.my_table
    SET ("default.replication_num" = "2");
    ```

2. Modify the actual number of replicas of a single-partition table.

    ```sql
    ALTER TABLE example_db.my_table
    SET ("replication_num" = "3");
    ```

3. Modify data writing and replication mode among replicas.

    ```sql
    ALTER TABLE example_db.my_table
    SET ("replicated_storage" = "false");
    ```

   This example sets the data writing and replication mode among replicas to "leaderless replication", which means data is written to multiple replicas at the same time without differentiating primary and secondary replicas. For more information, see the `replicated_storage` parameter in [CREATE TABLE](CREATE_TABLE.md).

### Partition

1. Add a partition and use the default bucketing mode. The existing partition is [MIN, 2013-01-01). The added partition is [2013-01-01, 2014-01-01).

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES LESS THAN ("2014-01-01");
    ```

2. Add a partition and use the new number of buckets.

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES LESS THAN ("2015-01-01")
    DISTRIBUTED BY HASH(k1);
    ```

3. Add a partition and use the new number of replicas.

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES LESS THAN ("2015-01-01")
    ("replication_num"="1");
    ```

4. Alter the number of replicas for a partition.

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY PARTITION p1 SET("replication_num"="1");
    ```

5. Batch alter the number of replicas for specified partitions.

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY PARTITION (p1, p2, p4) SET("replication_num"="1");
    ```

6. Batch alter the storage medium of all partitions.

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY PARTITION (*) SET("storage_medium"="HDD");
    ```

7. Drop a partition.

    ```sql
    ALTER TABLE example_db.my_table
    DROP PARTITION p1;
    ```

8. Add a partition that has upper and lower boundaries.

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES [("2014-01-01"), ("2014-02-01"));
    ```

### Rollup

1. Create a rollup `example_rollup_index` based on the base index (k1,k2,k3,v1,v2). Column-based storage is used.

    ```sql
    ALTER TABLE example_db.my_table
    ADD ROLLUP example_rollup_index(k1, k3, v1, v2)
    PROPERTIES("storage_type"="column");
    ```

2. Create a rollup `example_rollup_index2` based on `example_rollup_index(k1,k3,v1,v2)`.

    ```sql
    ALTER TABLE example_db.my_table
    ADD ROLLUP example_rollup_index2 (k1, v1)
    FROM example_rollup_index;
    ```

3. Create a rollup `example_rollup_index3` based on the base index (k1, k2, k3, v1). The rollup timeout time is set to one hour.

    ```sql
    ALTER TABLE example_db.my_table
    ADD ROLLUP example_rollup_index3(k1, k3, v1)
    PROPERTIES("storage_type"="column", "timeout" = "3600");
    ```

4. Drop the rollup `example_rollup_index2`.

    ```sql
    ALTER TABLE example_db.my_table
    DROP ROLLUP example_rollup_index2;
    ```

### Column

1. Add a key column `new_col` (non-aggregate column) after the `col1` column of `example_rollup_index`.

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT KEY DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

2. Add a value column `new_col` (non-aggregate column) after the `col1` column of `example_rollup_index`.

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

3. Add a key column `new_col` (aggregate column) after the `col1` column of `example_rollup_index`.

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT KEY DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

4. Add a value column `new_col SUM` (aggregate column) after the `col1` column of `example_rollup_index`.

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT SUM DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

5. Add multiple columns to `example_rollup_index` (aggregate).

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN (col1 INT DEFAULT "1", col2 FLOAT SUM DEFAULT "2.3")
    TO example_rollup_index;
    ```

6. Add multiple columns to `example_rollup_index` (aggregate) and specify the locations of the added columns using `AFTER`.

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN col1 INT DEFAULT "1" AFTER `k1`,
    ADD COLUMN col2 FLOAT SUM AFTER `v2`
    TO example_rollup_index;
    ```

7. Drop a column from `example_rollup_index`.

    ```sql
    ALTER TABLE example_db.my_table
    DROP COLUMN col2
    FROM example_rollup_index;
    ```

8. Modify the column type of col1 of the base index to BIGINT and put it after `col2`.

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY COLUMN col1 BIGINT DEFAULT "1" AFTER col2;
    ```

9. Modify the maximum length of the `val1` column of the base index to 64. The original length is 32.

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY COLUMN val1 VARCHAR(64) REPLACE DEFAULT "abc";
    ```

10. Reorder the columns in `example_rollup_index`. The original column order is k1, k2, k3, v1, v2.

    ```sql
    ALTER TABLE example_db.my_table
    ORDER BY (k3,k1,k2,v2,v1)
    FROM example_rollup_index;
    ```

11. Perform two operations (ADD COLUMN and ORDER BY) at one time.

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN v2 INT MAX DEFAULT "0" AFTER k2 TO example_rollup_index,
    ORDER BY (k3,k1,k2,v2,v1) FROM example_rollup_index;
    ```

12. Alter the bloomfilter columns of the table.

     ```sql
     ALTER TABLE example_db.my_table
     SET ("bloom_filter_columns"="k1,k2,k3");
     ```

     This operation can also be merged into the above column operation (note that the syntax of multiple clauses is slightly different).

     ```sql
     ALTER TABLE example_db.my_table
     DROP COLUMN col2
     PROPERTIES ("bloom_filter_columns"="k1,k2,k3");
     ```

13. Modify the data type of multiple columns in a single statement.

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY COLUMN k1 VARCHAR(100) KEY NOT NULL,
    MODIFY COLUMN v2 DOUBLE DEFAULT "1" AFTER v1;
    ```

14. Add and drop fields in STRUCT-type data.

    **Prerequisites**: Create a table and insert a row of data.

    ```sql
    CREATE TABLE struct_test(
        c0 INT,
        c1 STRUCT<v1 INT, v2 STRUCT<v4 INT, v5 INT>, v3 INT>,
        c2 STRUCT<v1 INT, v2 ARRAY<STRUCT<v3 INT, v4 STRUCT<v5 INT, v6 INT>>>>
    )
    DUPLICATE KEY(c0)
    DISTRIBUTED BY HASH(`c0`) BUCKETS 1
    PROPERTIES (
        "fast_schema_evolution" = "true"
    );
    INSERT INTO struct_test VALUES (
        1, 
        ROW(1, ROW(2, 3), 4), 
        ROW(5, [ROW(6, ROW(7, 8)), ROW(9, ROW(10, 11))])
    );
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v4":2,"v5":3},"v3":4}
    c2: {"v1":5,"v2":[{"v3":6,"v4":{"v5":7,"v6":8}},{"v3":9,"v4":{"v5":10,"v6":11}}]}
    ```

    - Add a new field to a STRUCT-type column.

    ```sql
    ALTER TABLE struct_test MODIFY COLUMN c1 ADD FIELD v4 INT AFTER v2;
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v4":2,"v5":3},"v4":null,"v3":4}
    c2: {"v1":5,"v2":[{"v3":6,"v4":{"v5":7,"v6":8}},{"v3":9,"v4":{"v5":10,"v6":11}}]}
    ```

    - Add a new field to a nested STRUCT type.

    ```sql
    ALTER TABLE struct_test MODIFY COLUMN c1 ADD FIELD v2.v6 INT FIRST;
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v6":null,"v4":2,"v5":3},"v4":null,"v3":4}
    c2: {"v1":5,"v2":[{"v3":6,"v4":{"v5":7,"v6":8}},{"v3":9,"v4":{"v5":10,"v6":11}}]}
    ```

    - Add a new field to a STRUCT type in an array.

    ```sql
    ALTER TABLE struct_test MODIFY COLUMN c2 ADD FIELD v2.[*].v7 INT AFTER v3;
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v6":null,"v4":2,"v5":3},"v4":null,"v3":4}
    c2: {"v1":5,"v2":[{"v3":6,"v7":null,"v4":{"v5":7,"v6":8}},{"v3":9,"v7":null,"v4":{"v5":10,"v6":11}}]}
    ```

    - Drop a field from a STRUCT-type column.

    ```sql
    ALTER TABLE struct_test MODIFY COLUMN c1 DROP FIELD v3;
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v6":null,"v4":2,"v5":3},"v4":null}
    c2: {"v1":5,"v2":[{"v3":6,"v7":null,"v4":{"v5":7,"v6":8}},{"v3":9,"v7":null,"v4":{"v5":10,"v6":11}}]}
    ```

    - Drop a field from a nested STRUCT type.

    ```sql
    ALTER TABLE struct_test MODIFY COLUMN c1 DROP FIELD v2.v4;
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v6":null,"v5":3},"v4":null}
    c2: {"v1":5,"v2":[{"v3":6,"v7":null,"v4":{"v5":7,"v6":8}},{"v3":9,"v7":null,"v4":{"v5":10,"v6":11}}]}
    ```

    - Drop a field from a STRUCT type in an array.

    ```sql
    ALTER TABLE struct_test MODIFY COLUMN c2 DROP FIELD v2.[*].v3;
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v6":null,"v5":3},"v4":null}
    c2: {"v1":5,"v2":[{"v7":null,"v4":{"v5":7,"v6":8}},{"v7":null,"v4":{"v5":10,"v6":11}}]}
    ```

### Table property

1. Alter the Colocate property of the table.

     ```sql
     ALTER TABLE example_db.my_table
     SET ("colocate_with" = "t1");
     ```

2. Alter the dynamic partition property of the table.

     ```sql
     ALTER TABLE example_db.my_table
     SET ("dynamic_partition.enable" = "false");
     ```

     If you need to add dynamic partition properties to a table with no dynamic partition properties configured, you need to specify all the dynamic partition properties.

     ```sql
     ALTER TABLE example_db.my_table
     SET (
         "dynamic_partition.enable" = "true",
         "dynamic_partition.time_unit" = "DAY",
         "dynamic_partition.end" = "3",
         "dynamic_partition.prefix" = "p",
         "dynamic_partition.buckets" = "32"
         );
     ```

3. Alter the storage medium property of the table.

     ```sql
     ALTER TABLE example_db.my_table SET("default.storage_medium"="SSD");
     ```

### Rename

1. Rename `table1` to `table2`.

    ```sql
    ALTER TABLE table1 RENAME table2;
    ```

2. Rename rollup `rollup1` of `example_table` to `rollup2`.

    ```sql
    ALTER TABLE example_table RENAME ROLLUP rollup1 rollup2;
    ```

3. Rename partition `p1` of `example_table` to `p2`.

    ```sql
    ALTER TABLE example_table RENAME PARTITION p1 p2;
    ```

### Index

1. Create a bitmap index for column `siteid` in `table1`.

    ```sql
    ALTER TABLE table1
    ADD INDEX index_1 (siteid) USING BITMAP COMMENT 'site_id_bitmap';
    ```

2. Drop the bitmap index of column `siteid` in `table1`.

    ```sql
    ALTER TABLE table1
    DROP INDEX index_1;
    ```

### Swap

Atomic swap between `table1` and `table2`.

```sql
ALTER TABLE table1 SWAP WITH table2
```

### Manual compaction

```sql
CREATE TABLE compaction_test( 
    event_day DATE,
    pv BIGINT)
DUPLICATE KEY(event_day)
PARTITION BY date_trunc('month', event_day)
DISTRIBUTED BY HASH(event_day) BUCKETS 8
PROPERTIES("replication_num" = "3");

INSERT INTO compaction_test VALUES
('2023-02-14', 2),
('2033-03-01',2);
{'label':'insert_734648fa-c878-11ed-90d6-00163e0dcbfc', 'status':'VISIBLE', 'txnId':'5008'}

INSERT INTO compaction_test VALUES
('2023-02-14', 2),('2033-03-01',2);
{'label':'insert_85c95c1b-c878-11ed-90d6-00163e0dcbfc', 'status':'VISIBLE', 'txnId':'5009'}

ALTER TABLE compaction_test COMPACT;

ALTER TABLE compaction_test COMPACT p203303;

ALTER TABLE compaction_test COMPACT (p202302,p203303);

ALTER TABLE compaction_test CUMULATIVE COMPACT (p202302,p203303);

ALTER TABLE compaction_test BASE COMPACT (p202302,p203303);
```

### Drop Primary Key Persistent Index

Drop persistent index on tablets `100` and `101` for Primary Key table `db1.test_tbl` in a shared-data cluster.

```sql
ALTER TABLE db1.test_tbl DROP PERSISTENT INDEX ON TABLETS (100, 101);
```

### SPLIT or MERGE tablets

- Split all tablets that meet the conditions in the table to the table's target size (10 GB by default).

```SQL
ALTER TABLE table1 SPLIT TABLETS;
```

- Split all tablets that meet the conditions in a partition.

```SQL
ALTER TABLE table1 SPLIT TABLETS
PARTITION (p1);
```

- Split specific tablets by ID.

```SQL
ALTER TABLE table1 SPLIT TABLETS
(9588955, 9588956, 9588957);
```

- Merge all tablets that meet the conditions in the table to a target size of 2 GB.

```SQL
ALTER TABLE table1 MERGE TABLETS
PROPERTIES (
    "tablet_reshard_target_size"="2147483648");
```

- Merge all tablets that meet the conditions in specific partitions.

```SQL
ALTER TABLE table1 MERGE TABLETS
PARTITIONS (p1, p2, p3)
PROPERTIES (
    "tablet_reshard_target_size"="2147483648");
```

- Merge specific tablets by ID.

```SQL
ALTER TABLE table1 MERGE TABLETS
(9588955, 9588956, 9588957)
(9588958, 9588959);
```

## References

- [CREATE TABLE](CREATE_TABLE.md)
- [SHOW CREATE TABLE](SHOW_CREATE_TABLE.md)
- [SHOW TABLES](SHOW_TABLES.md)
- [SHOW ALTER TABLE](SHOW_ALTER.md)
- [DROP TABLE](DROP_TABLE.md)
