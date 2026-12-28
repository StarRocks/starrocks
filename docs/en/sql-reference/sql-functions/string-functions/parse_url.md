---
displayed_sidebar: docs
description: "Parses a URL string and extracts a specified component such as host, path, or query parameter."
products: [oss, enterprise, cloud, anywhere]
---

# parse_url



Parses a URL and extracts a component from this URL.

## Syntax

```Haskell
parse_url(expr1,expr2);
```

## Parameters

`expr1`: the URL. The supported data type is VARCHAR.

`expr2`: the component to extract from this URL. The supported data type is VARCHAR. Valid values:

- PROTOCOL
- HOST
- PATH
- REF
- AUTHORITY
- FILE
- USERINFO
- QUERY. Parameters in QUERY cannot be returned. If you want to return specific parameters, use parse_url with [trim](trim.md) to achieve this implementation. For details, see [Examples](#examples).

`expr2` is **case-sensitive**.

## Return value

Returns a value of the VARCHAR type. If the URL is invalid, an error is returned. If the requested information cannot be find, NULL is returned.

The URL is split into components in the order `[protocol://][authority][path][?query][#ref]`. A `/`, `?`, `#`, `@` or `:` that appears in a later component is not treated as a delimiter of an earlier one. For example, `parse_url('https://example.com/#/route?id=1', 'QUERY')` returns NULL, because `?id=1` is part of the REF.

## Examples

```Plain Text
select parse_url('http://facebook.com/path/p1.php?query=1', 'HOST');
+--------------------------------------------------------------+
| parse_url('http://facebook.com/path/p1.php?query=1', 'HOST') |
+--------------------------------------------------------------+
| facebook.com                                                 |
+--------------------------------------------------------------+

select parse_url('http://facebook.com/path/p1.php?query=1', 'AUTHORITY');
+-------------------------------------------------------------------+
| parse_url('http://facebook.com/path/p1.php?query=1', 'AUTHORITY') |
+-------------------------------------------------------------------+
| facebook.com                                                      |
+-------------------------------------------------------------------+

select parse_url('http://facebook.com/path/p1.php?query=1', 'QUERY');
+---------------------------------------------------------------+
| parse_url('http://facebook.com/path/p1.php?query=1', 'QUERY') |
+---------------------------------------------------------------+
| query=1                                                       |
+---------------------------------------------------------------+

select trim(parse_url('http://facebook.com/path/p1.php?query=1', 'QUERY'),'query='); 
+-------------------------------------------------------------------------------+
| trim(parse_url('http://facebook.com/path/p1.php?query=1', 'QUERY'), 'query=') |
+-------------------------------------------------------------------------------+
| 1                                                                             |
+-------------------------------------------------------------------------------+
```
