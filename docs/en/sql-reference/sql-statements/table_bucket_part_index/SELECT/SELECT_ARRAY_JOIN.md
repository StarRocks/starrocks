---
displayed_sidebar: docs
sidebar_label: "ARRAY JOIN"
description: "ARRAY JOIN expands array columns into rows with ClickHouse-compatible syntax, as a shorthand for a lateral join with UNNEST."
products: [oss, enterprise, cloud, anywhere]
---

# ARRAY JOIN

ARRAY JOIN expands one or more arrays into rows: each row of the `FROM` clause is repeated once for every element of its arrays, and every repeated row carries one element. The syntax follows ClickHouse, which helps when you migrate ClickHouse queries.

ARRAY JOIN is shorthand for a lateral join with [unnest](../../../sql-functions/array-functions/unnest.md). `ARRAY JOIN` corresponds to `CROSS JOIN LATERAL unnest(...)`, and `LEFT ARRAY JOIN` corresponds to `LEFT JOIN LATERAL unnest(...) ON true`. The difference is that ARRAY JOIN requires all its arrays to have the same length in each row.

## Syntax

```sql
SELECT ...
FROM <relations>
[LEFT] ARRAY JOIN <array_expr> [[AS] <alias>] [, <array_expr> [[AS] <alias>] ...]
[WHERE ...]
[GROUP BY ...]
...
```

## Parameters

- `<array_expr>`: an expression of the ARRAY type, usually an array column of the tables in the `FROM` clause.
- `<alias>`: the name of the column that holds the expanded elements. If you omit it, the column takes the name of the array column, or the text of the expression if `<array_expr>` is not a column.

## Usage notes

- `ARRAY JOIN` drops the rows whose arrays are empty or NULL. `LEFT ARRAY JOIN` keeps each of them as one row, in which the expanded columns are NULL. ClickHouse fills them with the default value of the element type instead.
- When you specify several arrays, they are expanded together: the n-th output row of a source row carries the n-th element of each array. All the arrays of a row must have the same length, and a NULL array counts as an empty one. Otherwise, the query fails with the error `Sizes of ARRAY-JOIN-ed arrays do not match.` To pad the shorter arrays with NULL values instead, use `unnest` with several arrays.
- As in ClickHouse, when the expanded column has the same name as a column of the `FROM` clause, for example `ARRAY JOIN scores` without an alias, the unqualified name `scores` and an unqualified `*` refer to the expanded elements. To read the original array, qualify the column with its table name, for example `student_score.scores`.
- `SELECT *` returns the columns of the `FROM` clause first, then the expanded columns.
- A query block can contain only one ARRAY JOIN clause. It applies to the whole `FROM` clause and comes before `WHERE`.

## Examples

Create a table and insert data:

```sql
CREATE TABLE student_score (
    id     BIGINT,
    scores ARRAY<INT>,
    tags   ARRAY<VARCHAR(10)>
)
DUPLICATE KEY(id)
DISTRIBUTED BY HASH(id);

INSERT INTO student_score VALUES
(1, [80, 85], ['a', 'b']),
(2, [], []),
(3, NULL, NULL);
```

Example 1: Expand an array. Rows 2 and 3 have no elements, so they are dropped.

```plain
SELECT id, s FROM student_score ARRAY JOIN scores AS s ORDER BY id, s;
+------+------+
| id   | s    |
+------+------+
|    1 |   80 |
|    1 |   85 |
+------+------+
```

Example 2: Keep the rows that have no elements.

```plain
SELECT id, s FROM student_score LEFT ARRAY JOIN scores AS s ORDER BY id, s;
+------+------+
| id   | s    |
+------+------+
|    1 |   80 |
|    1 |   85 |
|    2 | NULL |
|    3 | NULL |
+------+------+
```

Example 3: Expand two arrays of the same length together.

```plain
SELECT id, s, t FROM student_score ARRAY JOIN scores AS s, tags AS t ORDER BY id, s;
+------+------+------+
| id   | s    | t    |
+------+------+------+
|    1 |   80 | a    |
|    1 |   85 | b    |
+------+------+------+
```

Example 4: Without an alias, `scores` refers to the expanded elements, and `student_score.scores` refers to the original array.

```plain
SELECT id, student_score.scores AS arr, scores FROM student_score ARRAY JOIN scores ORDER BY id, scores;
+------+---------+--------+
| id   | arr     | scores |
+------+---------+--------+
|    1 | [80,85] |     80 |
|    1 | [80,85] |     85 |
+------+---------+--------+
```

Example 5: Arrays of different lengths are rejected.

```plain
SELECT id, s, x FROM student_score ARRAY JOIN scores AS s, [1, 2, 3] AS x;
ERROR 1064 (HY000): Sizes of ARRAY-JOIN-ed arrays do not match.: BE:10002
```
