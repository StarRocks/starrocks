---
displayed_sidebar: docs
description: "将字符串从 application/x-www-form-urlencoded 格式转换回来。"
products: [oss, enterprise, cloud, anywhere]
---

# url_decode



将字符串从 [application/x-www-form-urlencoded](https://www.w3.org/TR/html4/interact/forms.html#h-17.13.4.1) 格式转换回来。相反函数是 [url_encode](./url_encode.md)。

该函数从 v3.2 版本开始支持。

## 语法

```plaintext
VARCHAR url_decode(VARCHAR str)
```

## 参数说明

- `str`：待解码的字符串。如果 `str` 不是字符串格式，会尝试隐式转换。

## 返回值说明

返回解码后的字符串。如果输入字符串不符合 application/x-www-form-urlencoded 格式，该函数将返回错误。

## 处理解码错误

`url_decode` 遇到非法或不完整的百分号编码时会报错。使用 `try_url_decode(str)` 可以让这些输入返回 `NULL`。合法输入与 `url_decode` 使用相同的解码规则，`NULL` 输入返回 `NULL`。

设置 `sql_dialect = 'trino'` 时，直接调用 `TRY(url_decode(str))` 会转换为 `try_url_decode(str)`。例如，`COALESCE(TRY(url_decode('bad%_n')), 'bad%_n')` 返回 `bad%_n`。

此转换仅处理解码错误，不为其他函数或传入解码器之前求值的参数表达式提供通用的 `TRY` 错误处理。现有解码规则保持不变，包括保留原始的 `+` 字符。

## 示例

```plaintext
mysql> select url_decode('https%3A%2F%2Fdocs.starrocks.io%2Fdocs%2Fintroduction%2FStarRocks_intro%2F');
+------------------------------------------------------------------------------------------+
| url_decode('https%3A%2F%2Fdocs.starrocks.io%2Fdocs%2Fintroduction%2FStarRocks_intro%2F') |
+------------------------------------------------------------------------------------------+
| https://docs.starrocks.io/docs/introduction/StarRocks_intro/                             |
+------------------------------------------------------------------------------------------+
```
