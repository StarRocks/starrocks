---
displayed_sidebar: docs
description: "値を 1 つの HLL 値に集計します。結果は hll_union(hll_hash(expr)) と同じですが、行ごとに HLL 値を作成しません。"
products: [oss, enterprise, cloud, anywhere]
---

# hll_sketch_agg

式の値を 1 つの HLL 値に集計します。

結果は `hll_union(hll_hash(expr))` と同じ HLL 値です。`hll_sketch_agg` は、行ごとに HLL 値を作成してから結合するのではなく、各値をグループの HLL に直接追加するため、高速でメモリ使用量も少なくなります。

## 構文

```Haskell
hll_sketch_agg(expr)
```

## パラメータ

`expr`: 集計する式。VARCHAR に評価される必要があります。その他の型の値は、`hll_hash` と同様に、先に VARCHAR に変換されます。

## 戻り値

HLL 型の値を返します。

## 使用上の注意

- NULL 値は無視されます。すべての値が NULL のグループは、`hll_union(hll_hash(expr))` と同様に、空の HLL 値 (カーディナリティは 0) を返します。GROUP BY がなく入力行もない場合は NULL を返します。
- 結果は他の HLL 値とマージでき (例: `hll_union`)、HLL 列に格納することもできます。
- セッション変数 [`enable_rewrite_hll_union_to_hll_sketch_agg`](../../System_variable.md#enable_rewrite_hll_union_to_hll_sketch_agg) が `true` の場合、オプティマイザは `hll_union(hll_hash(expr))` と `hll_raw_agg(hll_hash(expr))` を `hll_sketch_agg(expr)` に書き換えます。

## 例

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

## キーワード

HLL_SKETCH_AGG, HLL
