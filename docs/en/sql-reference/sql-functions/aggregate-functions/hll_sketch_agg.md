---
displayed_sidebar: docs
description: "Aggregates values into an HLL value, the same as hll_union(hll_hash(expr)), without building one HLL value per row."
products: [oss, enterprise, cloud, anywhere]
---

# hll_sketch_agg

Aggregates the values of an expression into one HLL value.

The result is the same HLL value as `hll_union(hll_hash(expr))`. `hll_sketch_agg` adds each value to the HLL of its group directly instead of building one HLL value per row first, which is faster and uses less memory.

## Syntax

```Haskell
hll_sketch_agg(expr)
```

## Parameters

`expr`: the expression whose values are aggregated. It must evaluate to VARCHAR. Values of other types are converted to VARCHAR first, as for `hll_hash`.

## Return value

Returns a value of the HLL type.

## Usage notes

- NULL values are ignored. A group whose values are all NULL returns an empty HLL value, whose cardinality is 0, as `hll_union(hll_hash(expr))` does. Without GROUP BY and without input rows, the function returns NULL.
- The result can be merged with other HLL values, for example with `hll_union`, and stored in an HLL column.
- When the session variable [`enable_rewrite_hll_union_to_hll_sketch_agg`](../../System_variable.md#enable_rewrite_hll_union_to_hll_sketch_agg) is `true`, the optimizer rewrites `hll_union(hll_hash(expr))` and `hll_raw_agg(hll_hash(expr))` to `hll_sketch_agg(expr)`.

## Examples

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

## Keywords

HLL_SKETCH_AGG, HLL
