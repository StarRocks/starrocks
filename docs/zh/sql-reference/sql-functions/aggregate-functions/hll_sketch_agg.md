---
displayed_sidebar: docs
description: "将一列值聚合为一个 HLL 值，结果与 hll_union(hll_hash(expr)) 相同，但不为每一行生成 HLL 值。"
products: [oss, enterprise, cloud, anywhere]
---

# hll_sketch_agg

将表达式的值聚合为一个 HLL 值。

结果与 `hll_union(hll_hash(expr))` 返回的 HLL 值相同。`hll_sketch_agg` 将每个值直接加入所在分组的 HLL，而不是先为每一行生成一个 HLL 值，因此速度更快，占用内存更少。

## 语法

```Haskell
hll_sketch_agg(expr)
```

## 参数说明

`expr`: 需要聚合的表达式，取值必须为 VARCHAR 类型。其他类型的值会先转换为 VARCHAR，与 `hll_hash` 相同。

## 返回值说明

返回 HLL 类型的值。

## 使用说明

- NULL 值会被忽略。如果某个分组的值全部为 NULL，返回一个空的 HLL 值（基数为 0），与 `hll_union(hll_hash(expr))` 相同。没有 GROUP BY 且没有输入行时，返回 NULL。
- 返回的 HLL 值可以与其他 HLL 值合并（例如使用 `hll_union`），也可以写入 HLL 列。
- 当会话变量 [`enable_rewrite_hll_union_to_hll_sketch_agg`](../../System_variable.md#enable_rewrite_hll_union_to_hll_sketch_agg) 为 `true` 时，优化器会将 `hll_union(hll_hash(expr))` 和 `hll_raw_agg(hll_hash(expr))` 改写为 `hll_sketch_agg(expr)`。

## 示例

```Plain
CREATE TABLE t1 (k1 int, user_id varchar(32))
DUPLICATE KEY(k1)
DISTRIBUTED BY HASH(k1) BUCKETS 1
PROPERTIES ("replication_num" = "1");

INSERT INTO t1 VALUES (1, 'a'), (1, 'b'), (1, 'a'), (2, 'c'), (2, NULL), (3, NULL);

mysql> SELECT k1, hll_cardinality(hll_sketch_agg(user_id)) AS uv FROM t1 GROUP BY k1 ORDER BY k1;
+------+------+
| k1   | uv   |
+------+------+
|    1 |    2 |
|    2 |    1 |
|    3 |    0 |
+------+------+
```

## 关键词

HLL_SKETCH_AGG, HLL
