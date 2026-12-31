---
displayed_sidebar: docs
description: "返回数值中值为 1 的二进制位的个数。"
products: [oss, enterprise, cloud, anywhere]
---

# bit_count

返回参数 `x` 的二进制补码表示中值为 1 的位的个数，即 population count。

## 语法

```Haskell
BIT_COUNT(x);
```

## 参数说明

`x`: 支持的数据类型为 TINYINT、SMALLINT、INT、BIGINT、LARGEINT。

## 返回值说明

返回值的数据类型为 INT。如果 `x` 为 NULL，则返回 NULL。

由于按二进制补码统计，负数的符号位同样计入结果，因此结果与参数类型的位宽有关：`bit_count(-1)` 在 TINYINT 上为 8，在 INT 上为 32，在 LARGEINT 上为 128。

## 示例

```Plain Text
mysql> select bit_count(3);
+--------------+
| bit_count(3) |
+--------------+
|            2 |
+--------------+
1 row in set (0.00 sec)

mysql> select bit_count(cast(-1 as int));
+----------------------------+
| bit_count(CAST(-1 AS INT)) |
+----------------------------+
|                         32 |
+----------------------------+
1 row in set (0.00 sec)
```
