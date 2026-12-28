---
displayed_sidebar: docs
description: "Returns the position of a regular expression match in a string, or 0 if there is no match."
products: [oss, enterprise, cloud, anywhere]
---

# regexp_instr

Returns the position of the specified occurrence of a regular expression pattern in a string, counted in characters from 1. It returns 0 if there is no match. The function is compatible with MySQL's `REGEXP_INSTR`.

`regexp_instr` is rewritten to `greatest(regexp_position(...), 0)`: it works like `regexp_position`, which returns -1 instead of 0 when there is no match. The column name in the result shows the rewritten expression.

## Syntax

```Haskell
INT regexp_instr(VARCHAR str, VARCHAR pattern[, INT start_pos[, INT occurrence]])
```

## Parameters

- `str`: the string to search in.
- `pattern`: the regular expression to search for.
- `start_pos`: optional. The character position in `str` to start the search from, counted from 1. Default: 1.
- `occurrence`: optional. Which occurrence of `pattern` to return. Default: 1.

MySQL's `return_option` and `match_type` arguments are not supported.

## Return value

Returns an INT value: the position, counted in characters from 1, where the match starts.

- Returns 0 if there is no match, or if `start_pos` or `occurrence` is less than 1, or if `start_pos` is beyond the end of `str`.
- Returns NULL if any argument is NULL.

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
