---
displayed_sidebar: docs
description: "返回一个数组，包含基准 bitmap 的元素个数，以及它与其他每个指定取值的 bitmap 的差集元素个数。"
products: [oss, enterprise, cloud, anywhere]
---

# bitmap_difference_count_each_column

将基准值 `v1` 的 bitmap 分别与其他每个指定取值的 bitmap 比较，并把所有个数放在一个数组中返回。可用于在一次聚合中计算流失，例如第一天活跃的用户中，有多少人在之后每一天不再活跃。

## 语法

```Haskell
ARRAY<BIGINT> BITMAP_DIFFERENCE_COUNT_EACH_COLUMN(bitmap_column, column_to_filter, v1[, v2, ...])
```

## 参数说明

- `bitmap_column`：进行计算的 BITMAP 列。
- `column_to_filter`：用来选取 bitmap 的维度列，例如日期列或标签列。必须是列，不能是常量。
- `v1, v2, ...`：`column_to_filter` 的一个或多个常量取值，`v1` 为基准值。

## 返回值说明

返回 `ARRAY<BIGINT>` 类型的值：`[count(v1), count(v1 - v2), ..., count(v1 - vn)]`。`v1, v2, ...` 中的每个值对应数组中的一个元素。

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

计算 2020-10-01 的活跃用户数，以及其中在 2020-10-02 和 2020-10-03 不活跃的用户数。

```plaintext
mysql> SELECT bitmap_difference_count_each_column(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') FROM tbl;
+--------------------------------------------------------------------------------------------+
| bitmap_difference_count_each_column(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') |
+--------------------------------------------------------------------------------------------+
| [5,2,3]                                                                                    |
+--------------------------------------------------------------------------------------------+
```

另请参阅 [intersect_count](./intersect_count.md)，该函数返回交集中的元素个数。
