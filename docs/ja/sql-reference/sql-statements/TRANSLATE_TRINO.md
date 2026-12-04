---
displayed_sidebar: docs
description: "From v3.3.9, StarRocks supports translating Trino SQL statements into StarRocks SQL."
products: [oss, enterprise, cloud, anywhere]
---

import Beta from '../../_assets/commonMarkdown/_beta.mdx'

# トリノ SQL を変換

<Beta />

v3.3.9 から、StarRocks は Trino SQL ステートメントを StarRocks SQL ステートメントに変換することをサポートしています。

## Syntax

```SQL
TRANSLATE TRINO <SELECT_statement>
```

## Parameters

`SELECT_statement`: 変換したい Trino SQL ステートメント。

## Return

StarRocks SQL ステートメントを返します。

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
## 16進整数と UTF-8 置換

Trino 方言では、`0x3F` や `0X3f` は数値 `63` を表し、バイナリリテラル `X'3F'` とは異なります。符号付き BIGINT の範囲が適用されます。プレフィックスの後、または16進数字の間に単一のアンダースコアを使用できます。

2引数の `from_utf8(binary, replacement)` は VARBINARY をデコードし、不正な UTF-8 シーケンスを置換します。`replacement` は BIGINT の Unicode スカラー値（0～1114111、サロゲート55296～57343を除く）、または1つの Unicode 文字を含む VARCHAR です。空の VARCHAR は不正なシーケンスを削除します。NULL 引数は NULL を返し、不正な置換値はエラーになります。負の置換値は拒否し、これらの不正な入力に対する Trino 484 の不整合な動作は再現しません。既存の1引数の変換は変更されません。

```sql
SELECT from_utf8(X'61FF62', 0x3F); -- a?b
SELECT from_utf8(X'61FF62', '');   -- ab
```
