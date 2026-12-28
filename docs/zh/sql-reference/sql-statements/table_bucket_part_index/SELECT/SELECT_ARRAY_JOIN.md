---
displayed_sidebar: docs
sidebar_label: "ARRAY JOIN"
description: "ARRAY JOIN 以兼容 ClickHouse 的语法将数组列展开为多行，是使用 UNNEST 的 Lateral Join 的简写。"
products: [oss, enterprise, cloud, anywhere]
---

# ARRAY JOIN

ARRAY JOIN 将一个或多个数组展开为多行：`FROM` 子句中的每一行按其数组的元素个数重复，每个重复行携带一个元素。该语法与 ClickHouse 一致，便于迁移 ClickHouse 查询。

ARRAY JOIN 是与 [unnest](../../../sql-functions/array-functions/unnest.md) 进行 Lateral Join 的简写。`ARRAY JOIN` 对应 `CROSS JOIN LATERAL unnest(...)`，`LEFT ARRAY JOIN` 对应 `LEFT JOIN LATERAL unnest(...) ON true`。区别在于，ARRAY JOIN 要求同一行中的所有数组长度相同。

## 语法

```sql
SELECT ...
FROM <relations>
[LEFT] ARRAY JOIN <array_expr> [[AS] <alias>] [, <array_expr> [[AS] <alias>] ...]
[WHERE ...]
[GROUP BY ...]
...
```

## 参数说明

- `<array_expr>`：ARRAY 类型的表达式，通常是 `FROM` 子句中表的数组列。
- `<alias>`：存放展开后元素的列名。如果省略，则使用数组列的列名；如果 `<array_expr>` 不是列，则使用表达式的文本作为列名。

## 注意事项

- `ARRAY JOIN` 会丢弃数组为空或为 NULL 的行。`LEFT ARRAY JOIN` 会将这样的行保留为一行，其中展开列为 NULL。ClickHouse 则会填充元素类型的默认值。
- 指定多个数组时，这些数组会一起展开：源数据中一行的第 n 个输出行携带每个数组的第 n 个元素。同一行中的所有数组长度必须相同，NULL 数组视为空数组，否则查询报错 `Sizes of ARRAY-JOIN-ed arrays do not match.`。如需用 NULL 补齐较短的数组，请使用带多个数组参数的 `unnest`。
- 与 ClickHouse 一致，当展开列与 `FROM` 子句中的某列同名时（例如不带别名的 `ARRAY JOIN scores`），不带限定的列名 `scores` 以及不带限定的 `*` 指向展开后的元素。如需读取原数组，请用表名限定该列，例如 `student_score.scores`。
- `SELECT *` 先返回 `FROM` 子句中的列，再返回展开列。
- 每个查询块只能包含一个 ARRAY JOIN 子句。它作用于整个 `FROM` 子句，且位于 `WHERE` 之前。

## 示例

建表并插入数据：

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

示例一：展开数组。第 2 行和第 3 行没有元素，因此被丢弃。

```plain
SELECT id, s FROM student_score ARRAY JOIN scores AS s ORDER BY id, s;
+------+------+
| id   | s    |
+------+------+
|    1 |   80 |
|    1 |   85 |
+------+------+
```

示例二：保留没有元素的行。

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

示例三：同时展开两个长度相同的数组。

```plain
SELECT id, s, t FROM student_score ARRAY JOIN scores AS s, tags AS t ORDER BY id, s;
+------+------+------+
| id   | s    | t    |
+------+------+------+
|    1 |   80 | a    |
|    1 |   85 | b    |
+------+------+------+
```

示例四：不带别名时，`scores` 指向展开后的元素，`student_score.scores` 指向原数组。

```plain
SELECT id, student_score.scores AS arr, scores FROM student_score ARRAY JOIN scores ORDER BY id, scores;
+------+---------+--------+
| id   | arr     | scores |
+------+---------+--------+
|    1 | [80,85] |     80 |
|    1 | [80,85] |     85 |
+------+---------+--------+
```

示例五：长度不同的数组会报错。

```plain
SELECT id, s, x FROM student_score ARRAY JOIN scores AS s, [1, 2, 3] AS x;
ERROR 1064 (HY000): Sizes of ARRAY-JOIN-ed arrays do not match.: BE:10002
```
