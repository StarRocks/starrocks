---
displayed_sidebar: docs
description: "From v3.3.9, StarRocks supports translating Trino SQL statements into StarRocks SQL statements."
products: [oss, enterprise, cloud, anywhere]
---

import Beta from '../../_assets/commonMarkdown/_beta.mdx'

# Translate Trino SQL

<Beta />

从 v3.3.9 开始，StarRocks 支持将 Trino SQL 语句转换为 StarRocks SQL 语句。

## 语法

```SQL
TRANSLATE TRINO <SELECT_statement>
```

## 参数

`SELECT_statement`：您想要转换的 Trino SQL 语句。

## 返回

返回 StarRocks SQL 语句。

## 示例

```Plain
mysql> TRANSLATE TRINO SELECT id, name, category FROM products WHERE name = 'Dell XPS 13'  AND category = "Electronics"  AND `price` > 500;
+---------------------------------------------------------------------------------------------------------------------------------------+
| Translated SQL                                                                                                                        |
+---------------------------------------------------------------------------------------------------------------------------------------+
| SELECT `id`, `name`, `category`
FROM `products`
WHERE ((`name` = 'Dell XPS 13') AND (`category` = 'Electronics')) AND (`price` > 500) |
+---------------------------------------------------------------------------------------------------------------------------------------+
1 row in set (0.30 sec)
```
## 十六进制整数和 UTF-8 替换

在 Trino 方言中，`0x3F`、`0X3f` 等十六进制整数字面量表示数值 `63`，与二进制字面量 `X'3F'` 不同。数值必须在有符号 BIGINT 范围内；前缀后或相邻十六进制数字之间可使用单个下划线。

双参数 `from_utf8(binary, replacement)` 将 VARBINARY 解码为字符串，并替换非法 UTF-8 序列。`replacement` 可以是 BIGINT 类型的 Unicode 标量值（0 到 1114111，但不包含代理项 55296 到 57343），或仅包含一个 Unicode 字符的 VARCHAR。空 VARCHAR 表示删除非法序列。参数为 NULL 时返回 NULL；非法替换值会报错。负数替换值会被拒绝，不复现 Trino 484 对这些非法输入的不一致行为。原有单参数转换保持不变。

```sql
SELECT from_utf8(X'61FF62', 0x3F); -- a?b
SELECT from_utf8(X'61FF62', '');   -- ab
```
