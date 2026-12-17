---
displayed_sidebar: docs
description: "数値式の中で 1 が設定されているビットの数を返します。"
products: [oss, enterprise, cloud, anywhere]
---

# bit_count

数値式の 2 の補数表現の中で 1 が設定されているビットの数 (population count) を返します。

## 構文

```Haskell
BIT_COUNT(x);
```

## パラメータ

`x`: この式は、TINYINT、SMALLINT、INT、BIGINT、LARGEINT のいずれかのデータ型に評価される必要があります。

## 戻り値

INT 型の値を返します。`x` が NULL の場合、結果は NULL です。

2 の補数表現に対して数えるため、負の値では符号ビットも数に含まれます。したがって結果は引数の型の幅に依存し、`bit_count(-1)` は TINYINT では 8、INT では 32、LARGEINT では 128 になります。

## 例

```Plain Text
mysql> select bit_count(3);
+--------------+
| bit_count(3) |
+--------------+
|            2 |
+--------------+

mysql> select bit_count(cast(-1 as int));
+----------------------------+
| bit_count(CAST(-1 AS INT)) |
+----------------------------+
|                         32 |
+----------------------------+
```
