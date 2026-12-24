---
displayed_sidebar: docs
description: "Returns the number of bits that are set to 1 in a numeric expression."
products: [oss, enterprise, cloud, anywhere]
---

# bit_count

Returns the number of bits that are set to 1 in the two's complement representation of a numeric expression. This is also known as the population count.

## Syntax

```Haskell
BIT_COUNT(x);
```

## Parameters

`x`: This expression must evaluate to any of the following data types: TINYINT, SMALLINT, INT, BIGINT, LARGEINT.

## Return value

Returns a value of the INT type. If `x` is NULL, the result is NULL.

Because the count is taken over the two's complement representation, a negative value also counts its sign bits. The result therefore depends on the width of the argument type: `bit_count(-1)` is 8 for a TINYINT, 32 for an INT, and 128 for a LARGEINT.

## Examples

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
