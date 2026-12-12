---
displayed_sidebar: docs
description: "SHOW DATABASES lists databases in your current StarRocks cluster or an external data source."
products: [oss, enterprise, cloud, anywhere]
---

# SHOW DATABASES

## 功能

查看当前 StarRocks 集群或外部数据源中的数据库。

> **注意**
>
> 自 v4.2 起，对 External Catalog 执行 SHOW DATABASES 时，需要拥有该 Catalog 的任意权限（如 USAGE），权限要求与 [SET CATALOG](../Catalog/SET_CATALOG.md) 相同。如果仅拥有该 Catalog 下数据库或表的权限，执行时会因没有该 Catalog 的访问权限而报 Access denied 错误。

## 语法

```SQL
SHOW DATABASES [FROM <catalog_name>]
```

## 参数说明

| **参数**          | **必选** | **说明**                                                     |
| ----------------- | -------- | ------------------------------------------------------------ |
| catalog_name | 否       | Internal catalog 或 external catalog 的名称。<ul><li>如不指定或指定为 internal catalog 名称，即 `default_catalog`，则查看当前 StarRocks 集群中的数据库。</li><li>如指定 external catalog 名称，则查看外部数据源中的数据库。您可以使用 [SHOW CATALOGS](../Catalog/SHOW_CATALOGS.md) 命令查看当前集群的内外部 catalog。</li></ul> |

## 示例

示例一：查看当前 StarRocks 集群中的数据库。

```SQL
SHOW DATABASES;
```

或

```SQL
SHOW DATABASES FROM default_catalog;
```

返回信息如下：

```SQL
+----------+
| Database |
+----------+
| db1      |
| db2      |
| db3      |
+----------+
```

示例二：通过 external catalog `hive1` 查看 Apache Hive™ 中的数据库。

```SQL
SHOW DATABASES FROM hive1;

+-----------+
| Database  |
+-----------+
| hive_db1  |
| hive_db2  |
| hive_db3  |
+-----------+
```

## 相关参考

- [CREATE DATABASE](CREATE_DATABASE.md)
- [SHOW CREATE DATABASE](SHOW_CREATE_DATABASE.md)
- [USE](USE.md)
- [DESC](../table_bucket_part_index/DESCRIBE.md)
- [DROP DATABASE](DROP_DATABASE.md)
