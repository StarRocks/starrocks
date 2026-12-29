---
displayed_sidebar: docs
description: "SHOW DATABASES lists databases in your current StarRocks cluster or an external data source."
products: [oss, enterprise, cloud, anywhere]
---

# SHOW DATABASES

SHOW DATABASES lists databases in your current StarRocks cluster or an external data source. StarRocks supports viewing databases of an external data source from v2.3 onwards.

> **NOTE**
>
> From v4.2 onwards, running SHOW DATABASES on an external catalog requires any privilege on that catalog, such as USAGE. This is the same requirement as [SET CATALOG](../Catalog/SET_CATALOG.md). If you have privileges only on databases or tables in the catalog, the statement returns an Access denied error at execution because you have no privilege on the catalog itself.

## Syntax

```SQL
SHOW DATABASES [FROM <catalog_name>]
```

## Parameters

| **Parameter**     | **Required** | **Description**                                              |
| ----------------- | ------------ | ------------------------------------------------------------ |
| catalog_name      | No           | The name of the internal catalog or an external catalog.<ul><li>If you do not specify the parameter or specify the name of the internal catalog, which is `default_catalog`, you can view databases in your current StarRocks cluster.</li><li>If you set the value of the parameter to the name of an external catalog, you can view databases in the corresponding external data source. You can run [SHOW CATALOGS](../Catalog/SHOW_CATALOGS.md) to view internal and external catalogs.</li></ul> |

## Examples

Example 1: View databases in your current StarRocks cluster.

```SQL
SHOW DATABASES;
```

Or

```SQL
SHOW DATABASES FROM default_catalog;
```

The output of the preceding statements is as follows.

```SQL
+----------+
| Database |
+----------+
| db1      |
| db2      |
| db3      |
+----------+
```

Example 2: View databases in a Hive cluster by using the `Hive1` external catalog.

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

## References

- [CREATE DATABASE](CREATE_DATABASE.md)
- [SHOW CREATE DATABASE](SHOW_CREATE_DATABASE.md)
- [USE](USE.md)
- [DESC](../table_bucket_part_index/DESCRIBE.md)
- [DROP DATABASE](DROP_DATABASE.md)
