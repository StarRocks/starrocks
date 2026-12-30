---
displayed_sidebar: docs
description: "CHAR(M) 是定长字符串类型，M 的范围为 [1, 255] 字节。"
products: [oss, enterprise, cloud, anywhere]
---

# CHAR

## 描述

CHAR(M)

定长字符串，`M` 代表的是定长字符串的长度。单位：字节。`M` 的范围是 [1, 255]。

CHAR 值到第一个 NUL 字节（0x00）为止，查询只返回 NUL 之前的部分。默认情况下，导入会丢弃第一个 NUL 之后的字节。如果将 BE 配置项 [`enable_check_char_bytes_after_nul`](../../../administration/configuration/BE_parameters/query_loading.md#enable_check_char_bytes_after_nul) 设置为 `true`，CHAR 值的第一个 NUL 之后还有非 NUL 字节的行会在导入时被拒绝；第一个 NUL 之后只有 NUL 字节的值，只要不超过列长，仍可正常导入，这些 NUL 字节会被丢弃。如果数据中含有 NUL 字节且需要保留，请使用 VARCHAR 或 VARBINARY。

## 示例

创建表时指定字段类型为 CHAR。

```sql
CREATE TABLE charDemo (
    pk INT COMMENT "range [-2147483648, 2147483647]",
    pd_type CHAR(20) NOT NULL COMMENT "range char(m),m in (1-255) "
) ENGINE=OLAP 
DUPLICATE KEY(pk)
COMMENT "OLAP"
DISTRIBUTED BY HASH(pk);
```
