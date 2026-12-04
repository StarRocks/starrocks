---
displayed_sidebar: docs
description: "Translates a string back from the application/x-www-form-urlencoded format."
products: [oss, enterprise, cloud, anywhere]
---

# url_decode



Translates a string back from the [application/x-www-form-urlencoded](https://www.w3.org/TR/html4/interact/forms.html#h-17.13.4.1) format. This function is an inverse of [url_encode](./url_encode.md).

This functions is supported from v3.2.

## Syntax

```plaintext
VARCHAR url_decode(VARCHAR str)
```

## Parameters

- `str`: the string to decode. If `str` is not a string, the system will try implicit cast first.

## Return value

Returns a decoded string.

## Handling decoding errors

`url_decode` reports an error for malformed or incomplete percent encodings. Use `try_url_decode(str)` to return `NULL` for those inputs instead. Valid inputs use the same decoding rules as `url_decode`, and a `NULL` input returns `NULL`.

With `sql_dialect = 'trino'`, a direct `TRY(url_decode(str))` call is translated to `try_url_decode(str)`. For example, `COALESCE(TRY(url_decode('bad%_n')), 'bad%_n')` returns `bad%_n`.

This translation handles decoding errors only. It does not implement general `TRY` error handling for other functions or for expressions evaluated before the decoder's argument is passed. It also preserves the existing decoding rules, including literal `+` characters.

## Examples

```plaintext
mysql> select url_decode('https%3A%2F%2Fdocs.starrocks.io%2Fdocs%2Fintroduction%2FStarRocks_intro%2F');
+------------------------------------------------------------------------------------------+
| url_decode('https%3A%2F%2Fdocs.starrocks.io%2Fdocs%2Fintroduction%2FStarRocks_intro%2F') |
+------------------------------------------------------------------------------------------+
| https://docs.starrocks.io/docs/introduction/StarRocks_intro/                             |
+------------------------------------------------------------------------------------------+
```
