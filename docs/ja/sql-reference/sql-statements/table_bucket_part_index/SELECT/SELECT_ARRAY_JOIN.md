---
displayed_sidebar: docs
sidebar_label: "ARRAY JOIN"
description: "ARRAY JOIN は ClickHouse 互換の構文で配列列を行に展開します。UNNEST を使った Lateral Join の省略形です。"
products: [oss, enterprise, cloud, anywhere]
---

# ARRAY JOIN

ARRAY JOIN は 1 つ以上の配列を行に展開します。`FROM` 句の各行は配列の要素数だけ繰り返され、繰り返された各行が 1 つの要素を持ちます。構文は ClickHouse に準拠しているため、ClickHouse のクエリを移行する際に便利です。

ARRAY JOIN は [unnest](../../../sql-functions/array-functions/unnest.md) との Lateral Join の省略形です。`ARRAY JOIN` は `CROSS JOIN LATERAL unnest(...)` に、`LEFT ARRAY JOIN` は `LEFT JOIN LATERAL unnest(...) ON true` に相当します。違いは、ARRAY JOIN では同じ行のすべての配列が同じ長さでなければならない点です。

## 構文

```sql
SELECT ...
FROM <relations>
[LEFT] ARRAY JOIN <array_expr> [[AS] <alias>] [, <array_expr> [[AS] <alias>] ...]
[WHERE ...]
[GROUP BY ...]
...
```

## パラメータ

- `<array_expr>`: ARRAY 型の式。通常は `FROM` 句のテーブルの配列列です。
- `<alias>`: 展開された要素を保持する列の名前。省略した場合は配列列の名前が使われます。`<array_expr>` が列でない場合は、式のテキストが列名になります。

## 使用上の注意

- `ARRAY JOIN` は、配列が空または NULL の行を除外します。`LEFT ARRAY JOIN` はそのような行を 1 行として残し、展開列は NULL になります。ClickHouse では代わりに要素型のデフォルト値が入ります。
- 複数の配列を指定すると、それらはまとめて展開されます。元の行の n 番目の出力行は、各配列の n 番目の要素を持ちます。同じ行のすべての配列は同じ長さでなければならず、NULL の配列は空の配列として扱われます。そうでない場合、クエリは `Sizes of ARRAY-JOIN-ed arrays do not match.` というエラーで失敗します。短い配列を NULL で埋めたい場合は、複数の配列を指定した `unnest` を使用してください。
- ClickHouse と同様に、展開列が `FROM` 句の列と同じ名前の場合 (たとえば別名なしの `ARRAY JOIN scores`)、修飾なしの列名 `scores` と修飾なしの `*` は展開された要素を指します。元の配列を読み取るには、`student_score.scores` のように列をテーブル名で修飾してください。
- `SELECT *` は、まず `FROM` 句の列を返し、その後に展開列を返します。
- 1 つのクエリブロックに含められる ARRAY JOIN 句は 1 つだけです。ARRAY JOIN 句は `FROM` 句全体に適用され、`WHERE` の前に置きます。

## 例

テーブルを作成してデータを挿入します。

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

例 1: 配列を展開します。行 2 と行 3 には要素がないため除外されます。

```plain
SELECT id, s FROM student_score ARRAY JOIN scores AS s ORDER BY id, s;
+------+------+
| id   | s    |
+------+------+
|    1 |   80 |
|    1 |   85 |
+------+------+
```

例 2: 要素のない行を残します。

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

例 3: 同じ長さの 2 つの配列をまとめて展開します。

```plain
SELECT id, s, t FROM student_score ARRAY JOIN scores AS s, tags AS t ORDER BY id, s;
+------+------+------+
| id   | s    | t    |
+------+------+------+
|    1 |   80 | a    |
|    1 |   85 | b    |
+------+------+------+
```

例 4: 別名がない場合、`scores` は展開された要素を、`student_score.scores` は元の配列を指します。

```plain
SELECT id, student_score.scores AS arr, scores FROM student_score ARRAY JOIN scores ORDER BY id, scores;
+------+---------+--------+
| id   | arr     | scores |
+------+---------+--------+
|    1 | [80,85] |     80 |
|    1 | [80,85] |     85 |
+------+---------+--------+
```

例 5: 長さの異なる配列はエラーになります。

```plain
SELECT id, s, x FROM student_score ARRAY JOIN scores AS s, [1, 2, 3] AS x;
ERROR 1064 (HY000): Sizes of ARRAY-JOIN-ed arrays do not match.: BE:10002
```
