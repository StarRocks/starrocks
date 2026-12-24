---
displayed_sidebar: docs
description: "Returns the intersection of the bitmaps of the specified values of a dimension column."
products: [oss, enterprise, cloud, anywhere]
---

# orthogonal_bitmap_intersect

Returns the intersection of the bitmaps that belong to the specified values of a dimension column. Use it to get the users who appear under all the specified values, for example the users who are active on every specified day. Unlike `intersect_count`, which returns only the number of elements, this function returns the bitmap itself, so you can process it further, for example with `bitmap_to_array` or `unnest_bitmap`.

## Syntax

```Haskell
BITMAP ORTHOGONAL_BITMAP_INTERSECT(bitmap_column, column_to_filter, v1[, v2, ...])
```

## Parameters

- `bitmap_column`: the BITMAP column to compute.
- `column_to_filter`: the dimension column whose values select the bitmaps, for example a date or a tag column. It must be a column, not a constant.
- `v1, v2, ...`: one or more constant values of `column_to_filter`. `v1` is the base value.

## Return value

Returns a value of the BITMAP type: `bitmap(v1) & bitmap(v2) & ... & bitmap(vn)`.

## Usage notes

- The bitmaps of all rows that share a value of `column_to_filter` are unioned first, then the result is computed across `v1, v2, ...`.
- A value of `v1, v2, ...` that matches no row counts as an empty bitmap.
- If no row is aggregated, the function returns NULL.

## Examples

Create an Aggregate table that stores the users active on each day, and insert data.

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

Get the users who are active on all three days.

```plaintext
mysql> SELECT bitmap_to_string(orthogonal_bitmap_intersect(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03')) FROM tbl;
+------------------------------------------------------------------------------------------------------+
| bitmap_to_string(orthogonal_bitmap_intersect(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03')) |
+------------------------------------------------------------------------------------------------------+
| 3,4                                                                                                  |
+------------------------------------------------------------------------------------------------------+
```

### Large datasets

Without a GROUP BY clause, the function merges the complete bitmap of every filter value on a single node before it computes the result, so with very large bitmaps that node can become the bottleneck. If each user ID belongs to exactly one bucket (for example, `uid_bucket` is derived from the user ID) and the table is distributed by that bucket column, compute the result per bucket and union the per-bucket results. Grouping by the distribution column runs the inner aggregation locally on each bucket, and the per-bucket results do not overlap, so their union equals the result computed over the whole table:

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
    SELECT orthogonal_bitmap_intersect(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') AS b
    FROM tbl_bucket
    GROUP BY uid_bucket
) t;
```

See also [intersect_count](./intersect_count.md), which returns the number of elements in the intersection.
