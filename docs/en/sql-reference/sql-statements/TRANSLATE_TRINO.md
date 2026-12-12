---
displayed_sidebar: docs
description: "From v3.3.9, StarRocks supports translating Trino SQL statements into StarRocks SQL statements."
products: [oss, enterprise, cloud, anywhere]
---

import Beta from '../../_assets/commonMarkdown/_beta.mdx'

# Translate Trino SQL

<Beta />

From v3.3.9, StarRocks supports translating Trino SQL statements into StarRocks SQL statements.

## Syntax

```SQL
TRANSLATE TRINO <SELECT_statement>
```

## Parameters

`SELECT_statement`: The Trino SQL statement you want to translate.

## Return

Returns the StarRocks SQL statement.

## Examples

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

## Hexadecimal integers and UTF-8 replacement

In the Trino dialect, hexadecimal integer literals such as `0x3F` and `0X3f` are numeric values (`63`), rather than binary literals (`X'3F'`). The signed BIGINT range applies; a single underscore may separate hexadecimal digits or follow the prefix.

The two-argument form `from_utf8(binary, replacement)` decodes VARBINARY and replaces malformed UTF-8 sequences. `replacement` is either a BIGINT Unicode scalar value (0 to 1114111, excluding surrogate values 55296 to 57343), or a VARCHAR containing one Unicode character. An empty VARCHAR removes malformed sequences. NULL arguments return NULL; invalid replacement values report an error. Negative numeric replacements are rejected rather than reproducing Trino 484's inconsistent behavior for these invalid inputs. The existing one-argument translation is unchanged.

```sql
SELECT from_utf8(X'61FF62', 0x3F); -- a?b
SELECT from_utf8(X'61FF62', '');   -- ab
```
