---
displayed_sidebar: docs
sidebar_position: 35
description: "v4.1 及以后版本存算分离集群的建表最佳实践：按集群规模设置 Hash 分桶数，数据倾斜时使用 Range 分桶，以及主键表提前构建索引与升级后重建。"
keywords: ['分桶', '分桶数', 'Tablet 大小', 'Range 分桶', '主键表', '提前构建主键索引', 'v4.1']
products: [oss, enterprise, cloud, anywhere]
---

# v4.1 存算分离建表最佳实践

本文介绍 v4.1 及以后版本存算分离集群的建表建议，包括三部分：

- [Hash 分桶数怎么设](#hash-bucket-count)：分桶数的选择依据从“数据量”变为“集群规模”。
- [Range 分桶](#range-bucketing)：多租户数据倾斜明显时的替代方案，以及 v4.1 上的使用限制。
- [主键表](#primary-key-tables)：提前构建主键索引带来的导入实时性提升，以及升级集群中哪些表需要重建。

:::note
本文内容仅适用于 v4.1 及以后版本的**存算分离集群**。存算一体集群和 v4.0 及以前版本，请参考 [分桶](./bucketing.md)。
:::

## Hash 分桶数怎么设 \{#hash-bucket-count}

### 核心变化：从按数据量定分桶，到按集群规模定分桶

![v4.0 与 v4.1 的分桶数确定方式对比](../_assets/best_practices/table_design_v41/bucket_count_v40_vs_v41.svg)

- **v4.0**：先估算分区数据量，再按每个 Tablet 约 1 GB 推算分桶数。数据量越大，分桶越多。
- **v4.1 及以后**：先看集群有多少个 CN 节点、未来计划扩容到多少，据此确定分桶数，再检查单个 Tablet 的大小是否落在合理区间。

之所以会有这样的转变，是因为从 v4.1 开始，单个 Tablet 已经能够充分利用所在机器的资源并行执行。

:::tip 已有表无需调整分桶数
本节的建议主要用于新建表。升级到 v4.1 后，已有表即使按旧规则使用 1 GB 左右的分桶，也不必改成这里推荐的大小：1 GB 左右的分桶在 v4.1 上的表现不会比 v4.0 差，如果之前性能没有问题，可以继续使用。只有当 Tablet 数量过多导致性能问题时，例如查询、导入或 Compaction 的开销明显增大、延迟抖动，再考虑减少分桶数，方法参见下文[其他注意事项](#other-considerations)。受影响最大的是高频实时导入的表：每次导入都要写入并 Publish 分区内的全部 Tablet，分桶在 1 GB 左右时，单次导入耗时更长，CPU 开销也更高。
:::

### 为什么 v4.0 要把 Tablet 控制在 1 GB 左右

在 v4.0 中，单个 Tablet 的导入、Publish 和 Compaction 都只能单线程执行。Tablet 越大，这些任务耗时越长，数据摄入明显变慢。因此，以前的建议是把每个 Tablet 控制在 1 GB 左右，用更多的 Tablet 换取并行度。

### v4.1 起，单个 Tablet 即可用满整台机器

![v4.0 与 v4.1 单个 Tablet 的并行能力对比](../_assets/best_practices/table_design_v41/intra_tablet_parallelism.svg)

v4.1 起，存算分离集群支持大容量 Tablet：单个 Tablet 的导入（MemTable 的 Flush 与 Merge）、主键表的 Publish、Compaction 都可以多线程并行执行；查询本来就支持在 Tablet 内部并行扫描（由 [`enable_lake_tablet_internal_parallel`](../sql-reference/System_variable.md#enable_lake_tablet_internal_parallel) 控制，默认开启）。这样一来，Tablet 大小不再受 1 GB 左右的限制。

### Tablet 的并行只限于单机

![单个 Tablet 的并行能力受限于所在节点](../_assets/best_practices/table_design_v41/tablet_single_node_bound.svg)

Tablet 内部的并行只发生在 Tablet 所在的那台机器上，无法跨机器。即便集群有很多空闲节点，一个 Tablet 的导入、Compaction 和扫描也只能由一个节点承担。由此得出两条约束：

1. **单个 Tablet 不宜过大**：建议不超过 70 GB，否则单台机器会成为瓶颈。
2. **Tablet 个数要和节点个数匹配**：Tablet 太少，部分节点无事可做，集群算力用不满。

另一方面，Tablet 过多也有代价：元数据增多，查询、导入和 Compaction 的额外开销变大，延迟也更容易抖动。所以 v4.1 起新建表时，也不再建议沿用 1 GB 左右的分桶。

即使不超过 70 GB，大 Tablet 也有代价，而且 Tablet 越大越明显：

- 大批量导入之后，Compaction 需要更长时间才能完成，因为单个 Tablet 每次 Compaction 要合并的数据更多。
- 按分桶键过滤的查询只读一个 Tablet，延迟随 Tablet 大小增长。
- 在 v4.1 中，读取未缓存数据的查询会逐个打开 Tablet 的 Segment 文件，Tablet 越大，打开耗时越长。

![单个 Tablet 大小的推荐区间](../_assets/best_practices/table_design_v41/tablet_size_range.svg)

综合来看，单个 Tablet 一般推荐 **10 GB ~ 20 GB**。这个区间不是硬性要求：只要分桶数满足下文按集群规模的要求，1 GB ~ 10 GB 的 Tablet 也可以接受；20 GB ~ 70 GB 也能正常工作，但要承担上述代价。小于 1 GB 的 Tablet 会让 Tablet 数量过多，超过 70 GB 的 Tablet 会受限于单机，都应尽量避免。

### 分桶数至少为 CN 节点数的 2 倍

![分桶数与扩容](../_assets/best_practices/table_design_v41/bucket_count_scale_out.svg)

由于 Tablet 无法跨机器并行，分桶数要按集群规模来定，并为扩容留出余量。一般建议**每个分区的分桶数至少为 CN 节点数的 2 倍**。这样即使日后集群扩容一倍，每个 CN 仍至少分到一个 Tablet，新加入的节点不会闲置。

如果已经明确了扩容计划，请按扩容后的 CN 节点数计算。

分桶数还应是 CN 节点数的整数倍。每个 Tablet 只由一个节点处理，Tablet 无法均匀分配时，分到更多 Tablet 的节点工作量更大，每次导入和查询都要等它完成。例如 3 个 CN 节点上有 4 个分桶时，其中一个节点要承担一半的数据。

### 确定分桶数的步骤

1. 统计 CN 节点数 `N`（如有扩容计划，取扩容后的节点数）。
2. 取分桶数 `B = 2 × N`。为了让 Tablet 在各节点间分布均匀，`B` 最好是 `N` 的整数倍。
3. 估算单个分区的数据量 `S`，计算单个 Tablet 大小 `S / B`：
   - 不超过 20 GB：保持 `B` 不变。
   - 超过 20 GB：增大 `B`，直到 `S / B` 落在 10 GB ~ 20 GB 之间。

简单来说：`B = max(2 × N, S / 20 GB)`，再向上取整为 `N` 的整数倍。

以下示例假设集群有 8 个 CN 节点：

| 单个分区的数据量 | 按集群规模（2 × 8） | 单个 Tablet 大小 | 建议分桶数 |
| ---------------- | ------------------- | ---------------- | ---------- |
| 50 GB            | 16                  | 约 3 GB          | 16。Tablet 虽小于 10 GB，但能让每个节点都参与计算，以集群规模为准。 |
| 400 GB           | 16                  | 25 GB，超过 20 GB | 24（400 GB / 20 GB = 20，向上取整为 8 的倍数），每个 Tablet 约 17 GB |
| 3 TB             | 16                  | 约 190 GB，过大  | 152（3 TB / 20 GB = 150，向上取整为 8 的倍数），每个 Tablet 约 20 GB |

### 其他注意事项 \{#other-considerations}

- **分桶数针对的是单个分区**。分桶数是每个分区各自的 Tablet 数，而导入和查询往往只涉及少数分区（例如最新一天），所以上述规则要按单个分区来满足。同时，表的 Tablet 总数等于分区数乘以分桶数。如果分区数据量普遍很小，导致 Tablet 总数过多，可以考虑调大分区粒度，参见 [分区](./partitioning.md)。
- **分桶键**：仍需选择基数高、分布均匀的列，避免数据倾斜，参见 [分桶](./bucketing.md)。按分桶键等值过滤的查询只读一个 Tablet，延迟随 Tablet 大小增长。如果这类查询很频繁，可以把该列放在排序键的最前面，或者让 Tablet 大小取推荐区间的下限。
- **单节点 Tablet 数与扫描并行度**：只有当一个 CN 节点上某个查询要扫描的 Tablet 数少于该查询在这个节点上的并行度时，节点才会把 Tablet 切成更小的扫描任务。并行度由 [`pipeline_dop`](../sql-reference/System_variable.md#pipeline_dop) 控制，默认约为 CPU 核数的一半。否则，每个 Tablet 只由一个线程扫描。如果节点上的 Tablet 数只比并行度多一点，有的线程要扫描两个 Tablet，有的只扫一个，整个查询要等最慢的线程。分桶数最好让每个节点上的 Tablet 数要么少于并行度，要么是它的数倍。
- **建表时显式指定分桶数**：在 `DISTRIBUTED BY HASH(...) BUCKETS <num>` 中写明按上述方法算出的分桶数。
- **定期检查**：通过 [SHOW PARTITIONS](../sql-reference/sql-statements/table_bucket_part_index/SHOW_PARTITIONS.md) 查看各分区的 `Buckets` 和 `DataSize`，估算单个 Tablet 的大小。
- **调整分桶数**：如果集群扩容后分桶数已不足 CN 节点数，或者已有表因 Tablet 过多出现性能问题，可以使用 [ALTER TABLE](../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md) 修改整张表或指定分区的分桶数，例如：

  ```sql
  -- 修改指定分区的分桶数
  ALTER TABLE sales PARTITIONS (p20260101, p20260102) DISTRIBUTED BY HASH(customer_id) BUCKETS 32;
  -- 修改表的默认分桶数，只影响之后新建的分区
  ALTER TABLE sales DISTRIBUTED BY HASH(customer_id) DEFAULT BUCKETS 32;
  ```

### 建表示例

假设集群有 8 个 CN 节点，计划一年内扩容到 16 个；按天分区，每天约 400 GB 数据。按扩容后的 16 个节点计算，分桶数为 `2 × 16 = 32`，单个 Tablet 约 12.5 GB，落在推荐区间内。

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

## 多租户数据倾斜明显时，考虑 Range 分桶 \{#range-bucketing}

### Hash 分桶无法消除租户间的数据倾斜

Hash 分桶的 Tablet 大小取决于分桶键取值的分布。在多租户场景中，如果以租户 ID 作为分桶键，同一个租户的数据总是落在同一个 Tablet 中。各租户数据量相差悬殊时，大租户所在的 Tablet 会远大于其他 Tablet：大 Tablet 受限于单机，可能超过 70 GB；小 Tablet 则数量多、数据少。这种倾斜无法通过调整分桶数解决。

![租户数据倾斜时 Hash 分桶与 Range 分桶的对比](../_assets/best_practices/table_design_v41/hash_vs_range_skew.svg)

这时可以考虑使用 Range 分桶。Range 分桶按排序键的取值范围切分数据，每个 Tablet 存放一段连续范围内的数据。Tablet 过大时会自动拆分，拆分的目标大小由 FE 配置项 `tablet_reshard_target_size` 控制，默认 10 GB。这样，大租户的数据会拆分到多个 Tablet，分布在多个节点上；多个小租户则可以共用一个 Tablet。Range 分桶的原理和用法，参见 [数据分布](../table_design/data_distribution/Data_distribution.md)。

### v4.1 上使用 Range 分桶的限制

Range 分桶在 v4.1 上还有一些限制，大部分在 v4.2 起已经解除：

| 限制 | v4.1 | v4.2 及以后 |
| ---- | ---- | ----------- |
| 是否默认开启 | 否，需要将 FE 配置项 `enable_range_distribution` 设为 `true` | 存算分离集群默认开启 |
| 主键表的 ORDER BY | 必须与主键列完全相同，且顺序一致 | 可以指定与主键不同的 ORDER BY（需开启 `file_bundling`，默认开启） |

在 v4.1 上开启 Range 分桶：

```sql
ADMIN SET FRONTEND CONFIG ("enable_range_distribution" = "true") WITH PERSISTENT;
```

`WITH PERSISTENT` 会把配置同时写入各 FE 的 **fe.conf**，FE 重启后仍然生效。如果 **fe.conf** 不可写或 FE 运行在容器中，请去掉 `WITH PERSISTENT`，并手动修改 **fe.conf**。参见 [ADMIN SET CONFIG](../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SET_CONFIG.md)。

:::note
开启后，建表时如果指定了表类型（如 `PRIMARY KEY`）但没有写 `DISTRIBUTED BY`，就会使用 Range 分桶。显式指定 `DISTRIBUTED BY HASH(...)` 的表不受影响。
:::

开启后，以下语句创建一张 Range 分桶的主键表。在 v4.1 上不写 ORDER BY，即按主键排序：

```sql
CREATE TABLE orders (
    tenant_id    VARCHAR(128),
    created_time DATETIME,
    id           INT,
    amount       DECIMAL(18, 2)
)
PRIMARY KEY (tenant_id, created_time, id);
```

## 主键表 \{#primary-key-tables}

### 提前构建主键索引：在导入和 Compaction 阶段生成索引

v4.1 起，存算分离集群的主键表支持提前构建主键索引。这不是一种新的索引类型，改变的只是主键索引的构建时机：大批量导入和大规模 Compaction 在执行阶段就并行生成好主键索引的 SST 文件，Publish 时只需直接挂载这些文件，不必再逐条把主键写入索引。这样可以避免 Publish 阶段出现延迟抖动，保证数据导入的实时性。

![提前构建主键索引对 Publish 的影响](../_assets/best_practices/table_design_v41/pk_index_eager_build.svg)

只有数据量较大的导入和 Compaction 才会提前生成索引文件，阈值由 BE 配置项 [`pk_index_eager_build_threshold_bytes`](../administration/configuration/BE_parameters/stats_storage.md#pk_index_eager_build_threshold_bytes) 控制，默认为 100 MB。

### 从 v4.1 之前版本升级的集群：部分主键表建议重建

v4.1 及以后新建的主键表都可以提前构建主键索引。但从 v4.1 之前版本升级上来的集群，如果已有主键表**同时**满足以下两个条件，就无法提前构建主键索引：

- 主键只有一列；
- 主键列不是 VARCHAR 或 CHAR 类型，而是 BIGINT、INT 等定长类型。

这类表的主键编码顺序与 Segment 中的数据顺序不一致，提前生成的索引文件无法直接使用。由多列组成主键的表，或主键为单个 VARCHAR、CHAR 列的表不受影响。

对于符合上述条件、且对导入实时性有要求的表，建议在升级到 v4.1 后重建。仅修改表结构不会改变主键编码，需要新建一张表并导入数据，例如：

```sql
-- 1. 按原表结构新建一张表。v4.1 及以后新建的表使用新的主键编码。
CREATE TABLE orders_new LIKE orders;
-- 2. 把数据导入新表。请先暂停对原表的写入，以免数据不一致。
INSERT INTO orders_new SELECT * FROM orders;
-- 3. 原子地交换两张表的名字，然后删除旧表。
ALTER TABLE orders SWAP WITH orders_new;
DROP TABLE orders_new;
```

更多信息，参见 [CREATE TABLE LIKE](../sql-reference/sql-statements/table_bucket_part_index/CREATE_TABLE_LIKE.md) 和 [ALTER TABLE](../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md)。

## 小结

| 项目 | v4.0 | v4.1 及以后（存算分离） |
| ---- | ---- | ---------------------- |
| 单个 Tablet 的导入、Publish、Compaction | 单线程 | 单机内多线程并行 |
| 分桶数的确定依据 | 数据量 | 集群规模（CN 节点数及扩容计划） |
| 推荐的单个 Tablet 大小 | 1 GB 左右 | 10 GB ~ 20 GB（非硬性），1 GB ~ 70 GB 可接受 |
| 分桶数下限 | 无 | 至少为 CN 节点数的 2 倍 |
| 租户数据严重倾斜 | 只能使用 Hash 分桶 | 可使用 Range 分桶自动拆分（v4.1 需手动开启） |
| 主键表大批量导入的索引构建 | Publish 时逐条写入 | 导入、Compaction 阶段提前生成 SST 文件 |
