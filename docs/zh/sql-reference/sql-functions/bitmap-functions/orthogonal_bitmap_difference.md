---
displayed_sidebar: docs
description: "返回维度列基准取值对应的 bitmap 减去所有指定取值对应 bitmap 的交集。"
products: [oss, enterprise, cloud, anywhere]
---

# orthogonal_bitmap_difference

返回基准值 `v1` 的 bitmap 中，不在所有指定取值的 bitmap 交集里的元素。可用于获取基准值下、但没有在其他每个指定取值下都出现的用户，例如第一天活跃、但没有在之后每一天都活跃的用户。

## 语法

```Haskell
BITMAP ORTHOGONAL_BITMAP_DIFFERENCE(bitmap_column, column_to_filter, v1[, v2, ...])
```

## 参数说明

- `bitmap_column`：进行计算的 BITMAP 列。
- `column_to_filter`：用来选取 bitmap 的维度列，例如日期列或标签列。必须是列，不能是常量。
- `v1, v2, ...`：`column_to_filter` 的一个或多个常量取值，`v1` 为基准值。

## 返回值说明

返回 BITMAP 类型的值：`bitmap(v1) - (bitmap(v1) & bitmap(v2) & ... & bitmap(vn))`。

## 使用说明

- 先把 `column_to_filter` 取值相同的所有行的 bitmap 合并（并集），再在 `v1, v2, ...` 之间计算结果。
- 如果 `v1, v2, ...` 中的某个值没有匹配的行，按空 bitmap 处理。
- 如果没有任何行参与聚合，返回 NULL。

## 示例

创建一张聚合表，存储每天的活跃用户，并插入数据。

```SQL
CREATE TABLE `tbl` (
  `dt` date NULL,
  `user_id` bitmap BITMAP_UNION NULL
) ENGINE=OLAP
AGGREGATE KEY(`dt`)
DISTRIBUTED BY HASH(`dt`);

INSERT INTO `tbl` VALUES
('2020-10-01', bitmap_from_string('1,2,3,4,5')),
('2020-10-02', bitmap_from_string('2,3,4,6')),
('2020-10-03', bitmap_from_string('3,4,7'));
```

获取 2020-10-01 活跃、但没有在三天都活跃的用户。

```plaintext
mysql> SELECT bitmap_to_string(orthogonal_bitmap_difference(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03')) FROM tbl;
+-------------------------------------------------------------------------------------------------------+
| bitmap_to_string(orthogonal_bitmap_difference(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03')) |
+-------------------------------------------------------------------------------------------------------+
| 1,2,5                                                                                                 |
+-------------------------------------------------------------------------------------------------------+
```

### 大数据量场景

没有 GROUP BY 时，该函数会先在单个节点上合并每个过滤值的完整 bitmap，再计算结果，因此 bitmap 非常大时，该节点可能成为瓶颈。如果每个用户 ID 只属于一个桶（例如 `uid_bucket` 由用户 ID 计算得到），并且表按该分桶列分布，可以先按桶分别计算，再对各桶结果求并集。按分布列分组时，内层聚合在每个桶本地完成；各桶结果之间没有重叠，所以它们的并集与对整张表计算的结果相同：

```SQL
CREATE TABLE `tbl_bucket` (
  `uid_bucket` int NULL,
  `dt` date NULL,
  `user_id` bitmap BITMAP_UNION NULL
) ENGINE=OLAP
AGGREGATE KEY(`uid_bucket`, `dt`)
DISTRIBUTED BY HASH(`uid_bucket`);

SELECT bitmap_union(b)
FROM (
    SELECT orthogonal_bitmap_difference(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') AS b
    FROM tbl_bucket
    GROUP BY uid_bucket
) t;
```

另请参阅 [intersect_count](./intersect_count.md)，该函数返回交集中的元素个数。
