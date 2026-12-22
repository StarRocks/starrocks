---
displayed_sidebar: docs
description: "Returns an array with the size of the base bitmap and the size of its difference from the bitmap of each other specified value."
products: [oss, enterprise, cloud, anywhere]
---

# bitmap_difference_count_each_column

Compares the bitmap of the base value `v1` with the bitmap of each other specified value separately, and returns all the counts in one array. Use it to compute churn in a single aggregation, for example how many of the users who are active on the first day are no longer active on each following day.

## Syntax

```Haskell
ARRAY<BIGINT> BITMAP_DIFFERENCE_COUNT_EACH_COLUMN(bitmap_column, column_to_filter, v1[, v2, ...])
```

## Parameters

- `bitmap_column`: the BITMAP column to compute.
- `column_to_filter`: the dimension column whose values select the bitmaps, for example a date or a tag column. It must be a column, not a constant.
- `v1, v2, ...`: one or more constant values of `column_to_filter`. `v1` is the base value.

## Return value

Returns a value of the `ARRAY<BIGINT>` type: `[count(v1), count(v1 - v2), ..., count(v1 - vn)]`. The array has one element for each value of `v1, v2, ...`.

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

Compute the number of users who are active on 2020-10-01, and how many of them are not active on 2020-10-02 and on 2020-10-03.

```plaintext
mysql> SELECT bitmap_difference_count_each_column(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') FROM tbl;
+--------------------------------------------------------------------------------------------+
| bitmap_difference_count_each_column(user_id, dt, '2020-10-01', '2020-10-02', '2020-10-03') |
+--------------------------------------------------------------------------------------------+
| [5,2,3]                                                                                    |
+--------------------------------------------------------------------------------------------+
```

See also [intersect_count](./intersect_count.md), which returns the number of elements in the intersection.
