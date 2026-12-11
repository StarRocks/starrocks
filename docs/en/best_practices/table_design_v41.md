---
displayed_sidebar: docs
sidebar_position: 35
description: "Table design for shared-data clusters of v4.1+: hash bucket count by cluster scale, range bucketing for skew, and eager Primary Key index build."
keywords: ['bucketing', 'bucket count', 'tablet size', 'range bucketing', 'Primary Key table', 'eager index build', 'v4.1']
products: [oss, enterprise, cloud, anywhere]
---

# Shared-data table design best practices for v4.1 and later

This topic describes how to design tables in shared-data clusters of v4.1 and later. It covers three areas:

- [Hash bucket count](#hash-bucket-count): the bucket count is now chosen by cluster scale instead of by data size.
- [Range bucketing](#range-bucketing): an alternative when multi-tenant data is badly skewed, and its limits in v4.1.
- [Primary Key tables](#primary-key-tables): how building the primary key index early keeps loading real-time, and which tables in an upgraded cluster should be rebuilt.

:::note
This topic applies only to **shared-data clusters** of v4.1 and later. For shared-nothing clusters and for v4.0 and earlier, see [Bucketing](./bucketing.md).
:::

## Hash bucket count

### The key change: size buckets by cluster scale, not by data size

![How the bucket count is chosen in v4.0 and in v4.1](../_assets/best_practices/table_design_v41/bucket_count_v40_vs_v41.svg)

- **v4.0**: Estimate the data size of a partition, then divide it by about 1 GB per tablet. More data means more buckets.
- **v4.1 and later**: Start from the number of CN nodes in the cluster, including planned scale-out, to choose the bucket count. Then check that the resulting tablet size falls in a reasonable range.

The change is possible because, from v4.1 onwards, a single tablet can make full use of the resources of the node it is on.

:::tip Existing tables do not need new bucket counts
The recommendations in this section are mainly for new tables. After you upgrade to v4.1, existing tables that use buckets of about 1 GB under the earlier rule do not need to be changed to the sizes recommended here. Buckets of about 1 GB perform no worse in v4.1 than in v4.0, so if performance has been fine, keep using them. Consider reducing the bucket count only when too many tablets cause performance problems, for example noticeably higher overhead for queries, loading, or compaction, or latency jitter. Tables with frequent real-time loads are the most affected: every load writes to and publishes all tablets of the partition, so with buckets of about 1 GB each load takes longer and uses more CPU. For how to change it, see [Other considerations](#other-considerations).
:::

### Why v4.0 keeps tablets at about 1 GB

In v4.0, loading, publish, and compaction of a single tablet each run in a single thread. The larger a tablet becomes, the longer these tasks take, and data ingestion slows down noticeably. That is why the earlier recommendation was to keep each tablet at about 1 GB and gain parallelism from a larger number of tablets.

### From v4.1, one tablet can use the whole node

![Parallelism within a single tablet in v4.0 and in v4.1](../_assets/best_practices/table_design_v41/intra_tablet_parallelism.svg)

From v4.1, shared-data clusters support large-capacity tablets. Loading into a single tablet (MemTable flush and merge), publish of Primary Key tables, and compaction all run in multiple threads in parallel. Queries already scan a tablet in parallel, controlled by [`enable_lake_tablet_internal_parallel`](../sql-reference/System_variable.md#enable_lake_tablet_internal_parallel), which is enabled by default. As a result, the tablet size is no longer limited to about 1 GB.

### Parallelism within a tablet stays on one node

![The parallelism of a tablet is bounded by the node it is on](../_assets/best_practices/table_design_v41/tablet_single_node_bound.svg)

The parallel work inside a tablet runs only on the node that hosts the tablet. It cannot span nodes. Even if the cluster has idle nodes, the loading, compaction, and scanning of one tablet are handled by one node. This leads to two constraints:

1. **A tablet should not be too large.** Keep each tablet at no more than 70 GB. Beyond that, the single node becomes the bottleneck.
2. **The number of tablets should match the number of nodes.** With too few tablets, some nodes have nothing to do and the cluster's compute capacity is not fully used.

On the other hand, too many tablets also come at a cost: more metadata, more overhead for queries, loading, and compaction, and more latency jitter. Therefore, from v4.1 onwards, buckets of about 1 GB are no longer recommended for new tables.

Large tablets have costs even below the 70 GB limit, and these costs grow with the tablet size:

- After a large batch load, compaction takes longer to finish, because each compaction task of a tablet merges more data.
- A query that filters on the bucketing key reads only one tablet, so its latency grows with the tablet size.
- In v4.1, a query that reads data not yet in the cache opens the segment files of a tablet one by one, so a larger tablet takes longer to open.

![Recommended range of tablet size](../_assets/best_practices/table_design_v41/tablet_size_range.svg)

Taken together, a tablet size of **10 GB to 20 GB** is generally recommended. This range is not strict: tablets of 1 GB to 10 GB are acceptable as long as the bucket count meets the cluster-scale rule below, and tablets of 20 GB to 70 GB also work, with the costs above. Avoid tablets smaller than 1 GB, which lead to too many tablets, and tablets larger than 70 GB, which are bound by a single node.

### Use at least twice as many buckets as CN nodes

![Bucket count and scale-out](../_assets/best_practices/table_design_v41/bucket_count_scale_out.svg)

Because a tablet cannot run in parallel across nodes, choose the bucket count by cluster scale and leave room for scale-out. As a rule of thumb, **set the bucket count of each partition to at least twice the number of CN nodes**. Then, even after the cluster is doubled in size, every CN still gets at least one tablet and no new node sits idle.

If you already have a scale-out plan, calculate with the number of CN nodes after scale-out.

Also make the bucket count a multiple of the number of CN nodes. Each tablet is handled by one node, so when the tablets cannot be spread evenly, the nodes that hold more tablets do more work, and every load and query waits for them. For example, with 4 buckets on 3 CN nodes, one node holds half of the data.

### Steps to choose the bucket count

1. Count the CN nodes `N`. If you plan to scale out, use the node count after scale-out.
2. Set the bucket count `B = 2 × N`. To spread tablets evenly across nodes, make `B` a multiple of `N`.
3. Estimate the data size `S` of one partition, and calculate the tablet size `S / B`:
   - If it is no more than 20 GB, keep `B`.
   - If it is more than 20 GB, increase `B` until `S / B` falls between 10 GB and 20 GB.

In short: `B = max(2 × N, S / 20 GB)`, rounded up to a multiple of `N`.

The following examples assume a cluster with 8 CN nodes:

| Data size of one partition | By cluster scale (2 × 8) | Tablet size | Recommended bucket count |
| -------------------------- | ------------------------ | ----------- | ------------------------ |
| 50 GB                      | 16                       | About 3 GB  | 16. The tablets are smaller than 10 GB, but every node takes part in the work, so the cluster-scale rule wins. |
| 400 GB                     | 16                       | 25 GB, larger than 20 GB | 24 (400 GB / 20 GB = 20, rounded up to a multiple of 8), about 17 GB per tablet |
| 3 TB                       | 16                       | About 190 GB, too large | 152 (3 TB / 20 GB = 150, rounded up to a multiple of 8), about 20 GB per tablet |

### Other considerations \{#other-considerations}

- **The bucket count applies to each partition.** The bucket count is the number of tablets in each partition, and loads and queries often touch only a few partitions (for example, the latest day), so apply the rules above to a single partition. Meanwhile, the total number of tablets of a table is the number of partitions multiplied by the bucket count. If most partitions hold little data and the total number of tablets grows too large, consider a coarser partition granularity. See [Partitioning](./partitioning.md).
- **Bucketing key**: Still choose a column with high cardinality and even distribution to avoid data skew. See [Bucketing](./bucketing.md). A query that filters on the bucketing key with an equality condition reads only one tablet, so its latency grows with the tablet size. If such queries are frequent, also put the key at the front of the sort key, or choose a tablet size at the lower end of the recommended range.
- **Tablets per node and scan parallelism**: A CN node splits a tablet into smaller scan tasks only when it scans fewer tablets for a query than the query's degree of parallelism on that node, which is controlled by [`pipeline_dop`](../sql-reference/System_variable.md#pipeline_dop) and is about half the number of CPU cores by default. Otherwise, each tablet is scanned by one thread. When a node scans only slightly more tablets than the degree of parallelism, some threads scan two tablets while others scan one, and the query waits for the slowest thread. Prefer a bucket count that gives each node either fewer tablets than the degree of parallelism or several times more.
- **Specify the bucket count explicitly**: Write the bucket count calculated above in `DISTRIBUTED BY HASH(...) BUCKETS <num>` when you create the table.
- **Check regularly**: Use [SHOW PARTITIONS](../sql-reference/sql-statements/table_bucket_part_index/SHOW_PARTITIONS.md) to view `Buckets` and `DataSize` of each partition, and estimate the tablet size.
- **Adjust the bucket count**: If the bucket count falls below the number of CN nodes after scale-out, or an existing table has performance problems because of too many tablets, use [ALTER TABLE](../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md) to change the bucket count of the whole table or of specific partitions. For example:

  ```sql
  -- Change the bucket count of specific partitions.
  ALTER TABLE sales PARTITIONS (p20260101, p20260102) DISTRIBUTED BY HASH(customer_id) BUCKETS 32;
  -- Change the default bucket count of the table. Only partitions created later are affected.
  ALTER TABLE sales DISTRIBUTED BY HASH(customer_id) DEFAULT BUCKETS 32;
  ```

### Example

Suppose the cluster has 8 CN nodes and is planned to grow to 16 within a year. The table is partitioned by day, with about 400 GB of data per day. Based on 16 nodes after scale-out, the bucket count is `2 × 16 = 32`, and each tablet is about 12.5 GB, which is within the recommended range.

```sql
CREATE TABLE sales (
    sale_id     BIGINT,
    customer_id INT,
    sale_date   DATE,
    amount      DECIMAL(10, 2)
)
DUPLICATE KEY(sale_id)
PARTITION BY date_trunc('day', sale_date)
DISTRIBUTED BY HASH(customer_id) BUCKETS 32;
```

## Consider range bucketing for skewed multi-tenant data \{#range-bucketing}

### Hash bucketing cannot remove skew between tenants

With hash bucketing, the size of each tablet depends on how the values of the bucketing key are distributed. In a multi-tenant scenario where the tenant ID is the bucketing key, all data of a tenant always lands in the same tablet. When tenants differ greatly in data size, the tablet that holds a large tenant becomes much larger than the others: it is bound to one node and may exceed 70 GB, while the remaining tablets are numerous and small. Changing the bucket count does not remove this skew.

![Hash bucketing and range bucketing with skewed tenants](../_assets/best_practices/table_design_v41/hash_vs_range_skew.svg)

In this case, consider range bucketing. Range bucketing splits data by ranges of the sort key, and each tablet holds the data of one continuous range. An oversized tablet is split automatically, with a target size set by the FE configuration item `tablet_reshard_target_size` (Default: 10 GB). As a result, the data of a large tenant is split into several tablets on several nodes, and several small tenants can share one tablet. For how range bucketing works and how to use it, see [Data distribution](../table_design/data_distribution/Data_distribution.md#range-based-bucketing).

### Limits of range bucketing in v4.1

Range bucketing has some limits in v4.1. Most of them are lifted from v4.2 onwards:

| Limit | v4.1 | v4.2 and later |
| ----- | ---- | -------------- |
| Enabled by default | No. Set the FE configuration item `enable_range_distribution` to `true`. | Yes, in shared-data clusters |
| ORDER BY of Primary Key tables | Must be the same as the primary key columns, in the same order | Can differ from the primary key (requires `file_bundling`, enabled by default) |

To enable range bucketing in v4.1:

```sql
ADMIN SET FRONTEND CONFIG ("enable_range_distribution" = "true") WITH PERSISTENT;
```

`WITH PERSISTENT` also writes the value into the `fe.conf` file of each FE, so it is retained after the FE restarts. If `fe.conf` is not writable or the FE runs in a container, remove `WITH PERSISTENT` and modify `fe.conf` manually. See [ADMIN SET CONFIG](../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SET_CONFIG.md).

:::note
After it is enabled, a table created with a table type (such as `PRIMARY KEY`) but without a `DISTRIBUTED BY` clause uses range bucketing. Tables created with an explicit `DISTRIBUTED BY HASH(...)` are not affected.
:::

After it is enabled, the following statement creates a range-bucketed Primary Key table. In v4.1, omit ORDER BY so that the table is sorted by the primary key:

```sql
CREATE TABLE orders (
    tenant_id    VARCHAR(128),
    created_time DATETIME,
    id           INT,
    amount       DECIMAL(18, 2)
)
PRIMARY KEY (tenant_id, created_time, id);
```

## Primary Key tables

### Eager index build: build the primary key index during loading and compaction

From v4.1, Primary Key tables in shared-data clusters support eager index build. This is not a new index type. It changes when the existing primary key index is built. Large loads and large compactions build the SST files of the primary key index in parallel while they run. At publish time, these files are attached directly, instead of every primary key being written into the index one by one. This avoids latency spikes during publish and keeps data loading real-time.

![How eager index build affects publish](../_assets/best_practices/table_design_v41/pk_index_eager_build.svg)

Only loads and compactions that produce a large amount of data build the index files in advance. The threshold is controlled by the BE configuration item [`pk_index_eager_build_threshold_bytes`](../administration/configuration/BE_parameters/stats_storage.md#pk_index_eager_build_threshold_bytes), which defaults to 100 MB.

### Clusters upgraded from versions earlier than v4.1: rebuild some Primary Key tables

All Primary Key tables created in v4.1 or later can use eager index build. However, in a cluster upgraded from a version earlier than v4.1, an existing Primary Key table cannot use eager index build if it meets **both** of the following conditions:

- The primary key has only one column.
- The primary key column is not of the VARCHAR or CHAR type, but of a fixed-length type such as BIGINT or INT.

For such tables, the encoding order of the primary key does not match the data order in segments, so index files built in advance cannot be used. Tables whose primary key consists of multiple columns, or of a single VARCHAR or CHAR column, are not affected.

If a table meets the conditions above and requires real-time loading, rebuild it after upgrading to v4.1. Changing the table schema does not change the primary key encoding. You need to create a new table and load the data into it. For example:

```sql
-- 1. Create a table with the same schema. Tables created in v4.1 or later use the new primary key encoding.
CREATE TABLE orders_new LIKE orders;
-- 2. Load the data into the new table. Stop writing to the original table first to keep data consistent.
INSERT INTO orders_new SELECT * FROM orders;
-- 3. Swap the names of the two tables atomically, and then drop the old table.
ALTER TABLE orders SWAP WITH orders_new;
DROP TABLE orders_new;
```

For more information, see [CREATE TABLE LIKE](../sql-reference/sql-statements/table_bucket_part_index/CREATE_TABLE_LIKE.md) and [ALTER TABLE](../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md).

## Summary

| Item | v4.0 | v4.1 and later (shared-data) |
| ---- | ---- | ---------------------------- |
| Loading, publish, and compaction of a single tablet | Single-threaded | Multi-threaded within one node |
| Basis of the bucket count | Data size | Cluster scale (number of CN nodes and scale-out plan) |
| Recommended tablet size | About 1 GB | 10 GB to 20 GB (not strict); 1 GB to 70 GB acceptable |
| Minimum bucket count | None | At least twice the number of CN nodes |
| Badly skewed tenant data | Hash bucketing only | Range bucketing with automatic split (must be enabled manually in v4.1) |
| Index build for large loads into Primary Key tables | Key by key at publish | SST files built during loading and compaction (eager index build) |
