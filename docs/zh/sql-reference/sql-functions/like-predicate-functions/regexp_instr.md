---
displayed_sidebar: docs
description: "返回正则表达式在字符串中匹配的位置，没有匹配时返回 0。"
products: [oss, enterprise, cloud, anywhere]
---

# regexp_instr

返回正则表达式 Pattern 在目标字符串中第 N 次匹配的位置，按字符从 1 开始计数。没有匹配时返回 0。该函数与 MySQL 的 `REGEXP_INSTR` 兼容。

`regexp_instr` 会被改写为 `greatest(regexp_position(...), 0)`：它与 `regexp_position` 相同，只是没有匹配时 `regexp_position` 返回 -1，而 `regexp_instr` 返回 0。结果中的列名显示的是改写后的表达式。

## 语法

```Haskell
INT regexp_instr(VARCHAR str, VARCHAR pattern[, INT start_pos[, INT occurrence]])
```

## 参数说明

- `str`：要搜索的字符串。
- `pattern`：要搜索的正则表达式。
- `start_pos`：可选。从 `str` 的第几个字符开始搜索，从 1 开始计数。默认值为 1。
- `occurrence`：可选。返回 `pattern` 第几次匹配的位置。默认值为 1。

不支持 MySQL 的 `return_option` 和 `match_type` 参数。

## 返回值说明

返回一个 INT 类型的值，即匹配开始的位置，按字符从 1 开始计数。

- 如果没有匹配，或 `start_pos`、`occurrence` 小于 1，或 `start_pos` 超出 `str` 的长度，则返回 0。
- 如果任一参数为 NULL，则返回 NULL。

## 示例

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
