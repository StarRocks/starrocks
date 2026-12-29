---
displayed_sidebar: docs
description: "文字列内で正規表現が一致する位置を返します。一致しない場合は 0 を返します。"
products: [oss, enterprise, cloud, anywhere]
---

# regexp_instr

文字列内で正規表現パターンが指定された回数目に一致する位置を、1 から始まる文字単位で返します。一致しない場合は 0 を返します。この関数は MySQL の `REGEXP_INSTR` と互換性があります。

`regexp_instr` は `greatest(regexp_position(...), 0)` に書き換えられます。`regexp_position` と同じ動作ですが、一致しない場合に `regexp_position` は -1 を返し、`regexp_instr` は 0 を返します。結果の列名には書き換え後の式が表示されます。

## Syntax

```Haskell
INT regexp_instr(VARCHAR str, VARCHAR pattern[, INT start_pos[, INT occurrence]])
```

## Parameters

- `str`: 検索対象の文字列。
- `pattern`: 検索する正規表現。
- `start_pos`: 省略可能。`str` の何文字目から検索を開始するか（1 から数えます）。デフォルトは 1 です。
- `occurrence`: 省略可能。`pattern` の何回目の一致の位置を返すか。デフォルトは 1 です。

MySQL の `return_option` および `match_type` 引数はサポートされていません。

## Return value

INT 値を返します。一致が始まる位置を 1 から始まる文字単位で表します。

- 一致しない場合、`start_pos` または `occurrence` が 1 未満の場合、または `start_pos` が `str` の長さを超える場合は 0 を返します。
- いずれかの引数が NULL の場合は NULL を返します。

## Examples

```Plain Text
MySQL > SELECT regexp_instr('a1b2c3d4e', '[0-9]');
+----------------------------------------------------+
| greatest(regexp_position('a1b2c3d4e', '[0-9]'), 0) |
+----------------------------------------------------+
|                                                  2 |
+----------------------------------------------------+

MySQL > SELECT regexp_instr('a1b2c3d4e', '[0-9]', 1, 3);
+----------------------------------------------------------+
| greatest(regexp_position('a1b2c3d4e', '[0-9]', 1, 3), 0) |
+----------------------------------------------------------+
|                                                        6 |
+----------------------------------------------------------+

MySQL > SELECT regexp_instr('a1b2c3d4e', '[0-9]', 5);
+-------------------------------------------------------+
| greatest(regexp_position('a1b2c3d4e', '[0-9]', 5), 0) |
+-------------------------------------------------------+
|                                                     6 |
+-------------------------------------------------------+

MySQL > SELECT regexp_instr('abcdef', 'x');
+---------------------------------------------+
| greatest(regexp_position('abcdef', 'x'), 0) |
+---------------------------------------------+
|                                           0 |
+---------------------------------------------+
```
