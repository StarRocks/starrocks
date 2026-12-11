---
displayed_sidebar: docs
toc_max_heading_level: 5
keywords: ['iceberg']
description: "An Iceberg catalog is a type of external catalog that is supported by StarRocks from v2.4 onwards."
products: [oss, enterprise, cloud, anywhere]
---
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Iceberg catalog

---
---

:::tip
This example uses the Local Climatological Data(LCD) dataset featured in the [StarRocks Basics](../../../quick_start/shared-nothing.md) Quick Start. You can load the data and try the example yourself.
:::

An Iceberg catalog is a type of external catalog that is supported by StarRocks from v2.4 onwards. With Iceberg catalogs, you can:

- Directly query data stored in Iceberg without the need to manually create tables.
- Use [INSERT INTO](../../../sql-reference/sql-statements/loading_unloading/INSERT.md) or asynchronous materialized views (which are supported from v2.5 onwards) to process data stored in Iceberg and load the data into StarRocks.
- Perform operations on StarRocks to create or drop Iceberg databases and tables, or sink data from StarRocks tables to Parquet-formatted Iceberg tables by using [INSERT INTO](../../../sql-reference/sql-statements/loading_unloading/INSERT.md) (this feature is supported from v3.1 onwards).

To ensure successful SQL workloads on your Iceberg cluster, your StarRocks cluster must be able to access the storage system and metastore of your Iceberg cluster. StarRocks supports the following storage systems and metastores:

- Distributed file system (HDFS) or object storage like AWS S3, Microsoft Azure Storage, Google GCS, or other S3-compatible storage system (for example, MinIO)

- Metastore like Hive metastore, AWS Glue, or Tabular

:::note

- If you choose AWS S3 as storage, you can use HMS or AWS Glue as metastore. If you choose any other storage system, you can only use HMS as metastore.
- If you choose Tabular as metastore, you need to use the Iceberg REST catalog.

:::

## Iceberg type mapping

| Iceberg type | StarRocks type | Supported reads |
| --- | --- | --- |
| `geometry` | `GEOMETRY` | Top-level and nested fields in Parquet-backed tables with Iceberg format version 3 or later. The CRS must be `OGC:CRS84` (the default) or `EPSG:<n>`, where `n` contains only ASCII digits and represents a positive 32-bit signed integer. Other CRS identifiers map to `UNKNOWN_TYPE`. |

StarRocks preserves the CRS identifier as stored. `OGC:CRS84` and `EPSG:4326` are distinct. Use `ST_AsText(g)` or `ST_AsBinary(g)` to return a GEOMETRY value. Direct projection, including `SELECT *` when it includes a GEOMETRY column, fails during query analysis.

For Parquet-backed Iceberg tables with format version 3 or later, SQL queries can read `GEOGRAPHY` and `GEOMETRY` in array elements, map values, and struct fields, including an array of structs with a GEO field. `GEOGRAPHY` supports `OGC:CRS84` and spherical edges. Nested `GEOMETRY` follows the same CRS rules as top-level `GEOMETRY`.

To return a nested value, select its leaf and serialize it explicitly. For example, use `ST_AsText(places[1])` for an array, `ST_AsText(places_by_id[42])` for a map, or `ST_AsBinary(location.shape)` for a struct. Direct output of a container with GEO fields is unsupported.

A container with a GEO map key at any depth or unsupported geo metadata maps to `UNKNOWN_TYPE` as a whole. GEO comparison, grouping, ordering, spatial bounds pruning, and native table storage of these containers remain unsupported.

Views in the internal catalog support nested GEO expressions in their definitions. Materialized views and other saved SQL definitions still reject nested GEO.

During a rolling upgrade, first upgrade all BE and CN nodes to versions that can read the nested GEO types in Parquet. Then upgrade the FE nodes to the version that enables these reads in SQL.

## Usage notes

Take note of the following points when you use StarRocks to query data from Iceberg:

| **File format** | **Compression format**                                   | **Iceberg table version**                                           |
| --------------- | ---------------------------------------------- | ------------------------------------------------------------ |
| Parquet         | SNAPPY, LZ4, ZSTD, GZIP, and NO_COMPRESSION      | <ul><li>v1 tables: supported. </li><li>v2 tables: supported from StarRocks v3.1 onwards in which queries on these v2 tables support position deletes. In v3.1.10, v3.2.5, v3.3 and their later versions, queries on v2 tables also support equality deletes. </li></ul> |
| ORC             | ZLIB, SNAPPY, LZO, LZ4, ZSTD, and NO_COMPRESSION | <ul><li>v1 tables: supported. </li><li>v2 tables: supported from StarRocks v3.0 onwards in which queries on these v2 tables support position deletes. In v3.1.8, v3.2.3, v3.3 and their later versions, queries on v2 tables also support equality deletes. </li></ul> |

## Integration preparation

Before you create an Iceberg catalog, make sure your StarRocks cluster can integrate with the storage system and metastore of your Iceberg cluster.

---

### Storage

Select the tab that matches your storage type:

<Tabs groupId="storage">

<TabItem value="AWS" label="AWS S3" default>

If your Iceberg cluster uses AWS S3 as storage or AWS Glue as metastore, choose your suitable authentication method and make the required preparations to ensure that your StarRocks cluster can access the related AWS cloud resources.

The following authentication methods are recommended:

- Instance profile
- Assumed role
- IAM user

Of the above-mentioned three authentication methods, instance profile is the most widely used.

For more information, see [Preparation for authentication in AWS IAM](../../../integrations/csp_auth/authenticate_to_aws_resources.md#preparations).

</TabItem>

<TabItem value="HDFS" label="HDFS" >

If you choose HDFS as storage, configure your StarRocks cluster as follows:

- (Optional) Set the username that is used to access your HDFS cluster and Hive metastore. By default, StarRocks uses the username of the FE and BE or CN processes to access your HDFS cluster and Hive metastore. You can also set the username by adding `export HADOOP_USER_NAME="<user_name>"` at the beginning of the **fe/conf/hadoop_env.sh** file of each FE and at the beginning of the **be/conf/hadoop_env.sh** file of each BE or the **cn/conf/hadoop_env.sh** file of each CN. After you set the username in these files, restart each FE and each BE or CN to make the parameter settings take effect. You can set only one username for each StarRocks cluster.
- When you query Iceberg data, the FEs and BEs or CNs of your StarRocks cluster use the HDFS client to access your HDFS cluster. In most cases, you do not need to configure your StarRocks cluster to achieve that purpose, and StarRocks starts the HDFS client using the default configurations. You need to configure your StarRocks cluster only in the following situations:

  - High availability (HA) is enabled for your HDFS cluster: Add the **hdfs-site.xml** file of your HDFS cluster to the **$FE_HOME/conf** path of each FE and to the **$BE_HOME/conf** path of each BE or the **$CN_HOME/conf** path of each CN.
  - View File System (ViewFs) is enabled for your HDFS cluster: Add the **core-site.xml** file of your HDFS cluster to the **$FE_HOME/conf** path of each FE and to the **$BE_HOME/conf** path of each BE or the **$CN_HOME/conf** path of each CN.

:::tip

If an error indicating an unknown host is returned when you send a query, you must add the mapping between the host names and IP addresses of your HDFS cluster nodes to the **/etc/hosts** path.

:::

##### Pass HDFS client configurations through Catalog PROPERTIES

In addition to placing **hdfs-site.xml** under the **conf** directories of FEs/BEs/CNs, you can declare HDFS client configurations directly in the `PROPERTIES` of `CREATE EXTERNAL CATALOG` (for example, the HA-related keys `dfs.nameservices`, `dfs.ha.namenodes.<ns>`, `dfs.namenode.rpc-address.<ns>.<nn>`, `dfs.client.failover.proxy.provider.<ns>`, `fs.defaultFS`, etc.). Both FEs and BEs/CNs receive these properties and apply them to the HDFS client.

The main advantage of this approach is that **a single StarRocks cluster can access multiple independent HDFS HA clusters at the same time through different Iceberg Catalogs**. Because the **conf** directory of each FE/BE/CN can hold only one **hdfs-site.xml**, multiple HDFS HA clusters cannot coexist there. Passing the configuration through Catalog PROPERTIES lets each Catalog carry its own HA configuration, with no interference between Catalogs.

For a complete HA example, see the [Examples - HDFS](#examples) section below.

---

#### Kerberos authentication

If Kerberos authentication is enabled for your HDFS cluster or Hive metastore, configure your StarRocks cluster as follows:

- Run the `kinit -kt keytab_path principal` command on each FE and each BE or CN to obtain Ticket Granting Ticket (TGT) from Key Distribution Center (KDC). To run this command, you must have the permissions to access your HDFS cluster and Hive metastore. Note that accessing KDC with this command is time-sensitive. Therefore, you need to use cron to run this command periodically.
- Add `JAVA_OPTS="-Djava.security.krb5.conf=/etc/krb5.conf"` to the **$FE_HOME/conf/fe.conf** file of each FE and to the **$BE_HOME/conf/be.conf** file of each BE or the **$CN_HOME/conf/cn.conf** file of each CN. In this example, `/etc/krb5.conf` is the save path of the **krb5.conf** file. You can modify the path based on your needs.

</TabItem>

</Tabs>

---

## Create an Iceberg catalog

### Syntax

```SQL
CREATE EXTERNAL CATALOG <catalog_name>
[COMMENT <comment>]
PROPERTIES
(
    "type" = "iceberg",
    [SecurityParams],
    MetastoreParams,
    StorageCredentialParams,
    MetadataRelatedParams
)
```

---

### Parameters

#### catalog_name

The name of the Iceberg catalog. The naming conventions are as follows:

- The name can contain letters, digits (0-9), and underscores (_). It must start with a letter.
- The name is case-sensitive and cannot exceed 1023 characters in length.

#### comment

The description of the Iceberg catalog. This parameter is optional.

#### type

The type of your data source. Set the value to `iceberg`.

#### SecurityParams

Parameter(s) about how StarRocks manages data access to the catalog.

For detailed instructions on managing data access for Iceberg Catalogs, see [Security Setup for Iceberg REST Catalog](./iceberg_rest_security.md).

##### catalog.access.control

The data access control policy. Valid values:

- `native` (Default): The StarRocks built-in data access control system is used.
- `allowall`: All data access checks are delegated to the Catalog itself.
- `ranger`: Data access checks are delegated to Apache Ranger.

#### MetastoreParams

A set of parameters about how StarRocks integrates with the metastore of your data source. Choose the tab that matches your metastore type:

<Tabs groupId="metastore">

<TabItem value="HIVE" label="Hive metastore" default>

##### Hive metastore

If you choose Hive metastore as the metastore of your data source, configure `MetastoreParams` as follows:

```SQL
"iceberg.catalog.type" = "hive",
"hive.metastore.uris" = "<hive_metastore_uri>"
```

:::note

Before querying Iceberg data, you must add the mapping between the host names and IP addresses of your Hive metastore nodes to the `/etc/hosts` path. Otherwise, StarRocks may fail to access your Hive metastore when you start a query.

:::

The following table describes the parameter you need to configure in `MetastoreParams`.

- `iceberg.catalog.type`
  - Required: Yes
  - Description: The type of metastore that you use for your Iceberg cluster. Set the value to `hive`. 

- `hive.metastore.uris`
  - Required: Yes
  - Description: The URI of your Hive metastore. Format: `thrift://<metastore_IP_address>:<metastore_port>`.<br />If high availability (HA) is enabled for your Hive metastore, you can specify multiple metastore URIs and separate them with commas (`,`), for example, `"thrift://<metastore_IP_address_1>:<metastore_port_1>,thrift://<metastore_IP_address_2>:<metastore_port_2>,thrift://<metastore_IP_address_3>:<metastore_port_3>"`. 

</TabItem>

<TabItem value="GLUE" label="AWS Glue">

##### AWS Glue

If you choose AWS Glue as the metastore of your data source, which is supported only when you choose AWS S3 as storage, take one of the following actions:

- To choose the instance profile-based authentication method, configure `MetastoreParams` as follows:

  ```SQL
  "iceberg.catalog.type" = "glue",
  "aws.glue.use_instance_profile" = "true",
  "aws.glue.region" = "<aws_glue_region>"
  ```

- To choose the assumed role-based authentication method, configure `MetastoreParams` as follows:

  ```SQL
  "iceberg.catalog.type" = "glue",
  "aws.glue.use_instance_profile" = "true",
  "aws.glue.iam_role_arn" = "<iam_role_arn>",
  "aws.glue.region" = "<aws_glue_region>"
  ```

- To choose the IAM user-based authentication method, configure `MetastoreParams` as follows:

  ```SQL
  "iceberg.catalog.type" = "glue",
  "aws.glue.use_instance_profile" = "false",
  "aws.glue.access_key" = "<iam_user_access_key>",
  "aws.glue.secret_key" = "<iam_user_secret_key>",
  "aws.glue.region" = "<aws_s3_region>"
  ```

`MetastoreParams` for AWS Glue:

- `iceberg.catalog.type`
  - Required: Yes
  - Description: The type of metastore that you use for your Iceberg cluster. Set the value to `glue`. 

- `aws.glue.use_instance_profile`
  - Required: Yes
  - Description: Specifies whether to enable the instance profile-based authentication method and the assumed role-based authentication method. Valid values: `true` and `false`. Default value: `false`.

- `aws.glue.iam_role_arn`
  - Required: No
  - Description: The ARN of the IAM role that has privileges on your AWS Glue Data Catalog. If you use the assumed role-based authentication method to access AWS Glue, you must specify this parameter.

- `aws.glue.region`
  - Required: Yes
  - Description: The region in which your AWS Glue Data Catalog resides. Example: `us-west-1`.

- `aws.glue.access_key`
  - Required: No
  - Description: The access key of your AWS IAM user. If you use the IAM user-based authentication method to access AWS Glue, you must specify this parameter.

- `aws.glue.secret_key`
  - Required: No
  - Description: The secret key of your AWS IAM user. If you use the IAM user-based authentication method to access AWS Glue, you must specify this parameter.

- `aws.glue.catalog_id`
  - Required: No
  - Description: The ID of the AWS Glue Data Catalog to use. When not specified, the catalog in the current AWS account is used. You must specify this parameter when you need to access a Glue Data Catalog in a different AWS account (cross-account access).

For information about how to choose an authentication method for accessing AWS Glue and how to configure an access control policy in the AWS IAM Console, see [Authentication parameters for accessing AWS Glue](../../../integrations/csp_auth/authenticate_to_aws_resources.md#authentication-parameters-for-accessing-aws-glue).

</TabItem>

<TabItem value="REST" label="REST">

##### REST

:::note
For detailed instructions on creating an Iceberg REST catalog for S3 tables, see [Create Iceberg REST Catalog for AWS S3 tables](./iceberg_rest_s3.md).
:::

If you use REST as metastore, you must specify the metastore type as REST (`"iceberg.catalog.type" = "rest"`). Configure `MetastoreParams` as follows:

```SQL
"iceberg.catalog.type" = "rest",
"iceberg.catalog.uri" = "<rest_server_api_endpoint>",
"iceberg.catalog.security" = "oauth2",
"iceberg.catalog.oauth2.credential" = "<credential>",
"iceberg.catalog.warehouse" = "<identifier_or_path_to_warehouse>"
```

`MetastoreParams` for REST catalog:

- `iceberg.catalog.type`
  - Required: Yes
  - Description: The type of metastore that you use for your Iceberg cluster. Set the value to `rest`.  - 

- `iceberg.catalog.uri`
  - Required: Yes
  - Description: The URI of the REST service endpoint. Example: `https://api.tabular.io/ws`.   - 

- `iceberg.catalog.view-endpoints-supported`
  - Required: No
  - Description: Whether to use the view endpoints to support view-related operations when the REST service of earlier versions that does not return endpoints in `CatalogConfig`. This parameter is used for backwards compatibility with REST servers of early versions. Default: `false`.

- `iceberg.catalog.security`
  - Required: No
  - Description: The type of authorization protocol to use. Default: `NONE`. Valid values: `OAUTH2` and `JWT`. When this item is set to `OAUTH2`, either `token` or `credential` is required. When this item is set to `JWT`, the user is required to log in to the StarRocks cluster using the `JWT` method. You can omit `token` or `credential` and StarRocks will use the logged in user's JWT to access the catalog.

- `iceberg.catalog.oauth2.token`
  - Required: No
  - Description: The bearer token used for interactions with the server. A `token` or `credential` is required for `OAUTH2` authorization protocol. Example: `AbCdEf123456`.

- `iceberg.catalog.oauth2.credential`
  - Required: No
  - Description: The credential to exchange for a token in the OAuth2 client credentials flow with the server. A `token` or `credential` is required for `OAUTH2` authorization protocol. Example: `AbCdEf123456`.

- `iceberg.catalog.oauth2.scope`
  - Required: No
  - Description: Scope to be used when communicating with the REST Catalog. Applicable only when `credential` is used.

- `iceberg.catalog.oauth2.server-uri`
  - Required: No
  - Description: The endpoint to retrieve access token from OAuth2 Server.

- `iceberg.catalog.vended-credentials-enabled`
  - Required: No
  - Description: Whether to use credentials provided by REST backend for file system access. Default: `true`.

- `iceberg.catalog.warehouse`
  - Required: No
  - Description: The warehouse location or identifier of the Iceberg catalog. Example: `s3://my_bucket/warehouse_location` or `sandbox`.  - 

- `iceberg.catalog.rest.nested-namespace-enabled`
  - Required: No
  - Description: Whether to support querying objects under nested namespace. Default: `false`.

- `iceberg.catalog.rest.view-endpoints-enabled`
  - Required: No
  - Description: Whether to enable view endpoints for view-related operations. If set to `false`, view operations like `getView` will be disabled. Default: `true`.

During SELECT query planning, repeated references to an Iceberg view reuse the SDK view metadata already loaded in that query's connector metadata. Each reference still creates its own StarRocks view and is parsed and analyzed separately. This reuse follows the query-level lifecycle of native table metadata; a subsequent query loads catalog metadata again. Concurrent cache misses may load the view more than once. This cache does not guarantee a single view revision across concurrent remote DDL changes.


The following example creates an Iceberg catalog named `tabular` that uses Tabular as metastore:

```SQL
CREATE EXTERNAL CATALOG tabular
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.uri" = "https://api.tabular.io/ws",
    "iceberg.catalog.oauth2.credential" = "t-5Ii8e3FIbT9m0:aaaa-3bbbbbbbbbbbbbbbbbbb",
    "iceberg.catalog.warehouse" = "sandbox"
);
```
The following example creates an Iceberg catalog named `smith_polaris` that uses Polaris as metastore:

```sql
CREATE EXTERNAL CATALOG smith_polaris 
PROPERTIES (   
    "iceberg.catalog.uri"  = "http://xxx.xx.xx.xxx:8181/api/catalog", 
    "type"  =  "iceberg",   
    "iceberg.catalog.type"  =  "rest",   
    "iceberg.catalog.warehouse" = "starrocks_catalog",
    "iceberg.catalog.security" = "oauth2",
    "iceberg.catalog.oauth2.credential" = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
    "iceberg.catalog.oauth2.scope"='PRINCIPAL_ROLE:ALL'
 );

# `ns1.ns2.tpch_namespace` is a nested namespace
create table smith_polaris.`ns1.ns2.tpch_namespace`.tbl (c1 string);

mysql> select * from smith_polaris.`ns1.ns2.tpch_namespace`.tbl;
+------+
| c1   |
+------+
| 1    |
| 2    |
| 3    |
+------+
3 rows in set (0.34 sec)
```

The following example creates an Iceberg catalog named `r2` that uses Cloudflare R2 Data Catalog as metastore:

```SQL
CREATE EXTERNAL CATALOG r2
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.uri" = "<r2_catalog_uri>",
    "iceberg.catalog.security" = "oauth2",
    "iceberg.catalog.oauth2.token" = "<r2_api_token>",
    "iceberg.catalog.warehouse" = "<r2_warehouse_name>"
);

SET CATALOG r2;

CREATE DATABASE testdb;

SHOW DATABASES FROM r2;

+--------------------+
| Database           |
+--------------------+
| information_schema |
| testdb             |
+--------------------+
2 rows in set (0.66 sec)
```

The `<r2_warehouse_name>`,`<r2_api_token>`, and `<r2_catalog_uri>` values are obtained from the [Cloudflare Dashboard as detailed here](https://developers.cloudflare.com/r2/data-catalog/get-started/#prerequisites).

</TabItem>

<TabItem value="JDBC" label="JDBC">

##### JDBC

If you choose JDBC as the metastore of your data source, configure `MetastoreParams` as follows:

```SQL
"iceberg.catalog.type" = "jdbc",
"iceberg.catalog.uri" = "<jdbc_uri>",
"iceberg.catalog.warehouse" = "<warehouse_location>"
```

The following table describes the parameter you need to configure in `MetastoreParams`.

- `iceberg.catalog.type`
  - Required: Yes
  - Description: The type of metastore that you use for your Iceberg cluster. Set the value to `jdbc`.

- `iceberg.catalog.uri`
  - Required: Yes
  - Description: The URI of your database. Format: `jdbc:[mysql\|postgresql]://<DB_IP_address>:<DB_PORT>/<DB_NAME>`.


- `iceberg.catalog.warehouse`
  - Required: Yes
  - Description: The warehouse location or identifier of the Iceberg catalog. Example: `s3://my_bucket/warehouse_location` .

- `iceberg.catalog.jdbc.user`
  - Required: No
  - Description: The username for the database.

- `iceberg.catalog.jdbc.password`
  - Required: No
  - Description: The password for the database.

- `iceberg.catalog.jdbc.init-catalog-tables`
  - Required: No
  - Description: Whether to create the tables `iceberg_namespace_properties` and `iceberg_tables` for storing metadata in the database specified by `iceberg.catalog.uri`. The default value is `false`. Specify `true` if these two tables have not yet been created in the database specified by `iceberg.catalog.uri`.

- `iceberg.catalog.jdbc.catalog-name`
  - Required: No
  - Description: Explicitly specifies the value of the `catalog_name` column in the Iceberg JDBC metadata tables (`iceberg_tables` and `iceberg_namespace_properties`). When not set, the name of the StarRocks-side catalog (the `<catalog_name>` provided after `CREATE EXTERNAL CATALOG`) is used, which preserves backward compatibility.
  - When you need to attach StarRocks to an Iceberg JDBC catalog that has already been created by other engines (such as Spark or Flink) and share the same metadata, you must set this parameter to the catalog name used by the other engine. Otherwise the underlying `WHERE catalog_name = ?` query cannot match the existing metadata, and StarRocks will not be able to see any databases or tables.

The following example creates an Iceberg catalog named `iceberg_jdbc` and uses JDBC as metastore:

```SQL
CREATE EXTERNAL CATALOG iceberg_jdbc
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "jdbc",
    "iceberg.catalog.warehouse" = "s3://my_bucket/warehouse_location",
    "iceberg.catalog.uri" = "jdbc:mysql://ip:port/db_name",
    "iceberg.catalog.jdbc.user" = "username",
    "iceberg.catalog.jdbc.password" = "password",
    "aws.s3.endpoint" = "<s3_endpoint>",
    "aws.s3.access_key" = "<iam_user_access_key>",
    "aws.s3.secret_key" = "<iam_user_secret_key>"
);
```
If using MySQL or other custom JDBC drivers, the corresponding JAR files need to be placed in the `fe/lib` and `be/lib/jni-packages` directories.

The following example shows how to attach StarRocks to an Iceberg JDBC catalog that has already been created by another engine (for example Spark) whose underlying `catalog_name` is `"spark_ice"`. In this case, the StarRocks-side catalog name `sr_side_view` may differ from the underlying `catalog_name`, as long as you explicitly specify `iceberg.catalog.jdbc.catalog-name`:

```SQL
CREATE EXTERNAL CATALOG sr_side_view
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "jdbc",
    "iceberg.catalog.warehouse" = "s3://my_bucket/warehouse_location",
    "iceberg.catalog.uri" = "jdbc:mysql://ip:port/db_name",
    "iceberg.catalog.jdbc.user" = "username",
    "iceberg.catalog.jdbc.password" = "password",
    "iceberg.catalog.jdbc.catalog-name" = "spark_ice",
    "aws.s3.endpoint" = "<s3_endpoint>",
    "aws.s3.access_key" = "<iam_user_access_key>",
    "aws.s3.secret_key" = "<iam_user_secret_key>"
);
```

</TabItem>

</Tabs>

---

#### `StorageCredentialParams`

A set of parameters about how StarRocks integrates with your storage system. This parameter set is optional.

Note the following points:

- If you use HDFS as storage, you do not need to configure `StorageCredentialParams` and can skip this section. If you use AWS S3, other S3-compatible storage system, Microsoft Azure Storage, or Google GCS as storage, you must configure `StorageCredentialParams`.

- If you use Tabular as metastore, you do not need to configure `StorageCredentialParams` and can skip this section. If you use HMS or AWS Glue as metastore, you must configure `StorageCredentialParams`.

Choose the tab that matches your storage type:

<Tabs groupId="storage">

<TabItem value="AWS" label="AWS S3" default>

##### AWS S3

If you choose AWS S3 as storage for your Iceberg cluster, take one of the following actions:

- To choose the instance profile-based authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.region" = "<aws_s3_region>"
  ```

- To choose the assumed role-based authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.iam_role_arn" = "<iam_role_arn>",
  "aws.s3.region" = "<aws_s3_region>"
  ```

- To choose the IAM user-based authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "aws.s3.use_instance_profile" = "false",
  "aws.s3.access_key" = "<iam_user_access_key>",
  "aws.s3.secret_key" = "<iam_user_secret_key>",
  "aws.s3.region" = "<aws_s3_region>"
  ```

- To choose vended credential (supported from v4.0 onwards) with the REST catalog, configure `StorageCredentialParams` as follows:

  ```SQL
  "aws.s3.region" = "<aws_s3_region>"
  ```

`StorageCredentialParams` for AWS S3:

###### aws.s3.use_instance_profile

- Required: Yes
- Description:  Specifies whether to enable the instance profile-based authentication method and the assumed role-based authentication method. Valid values: `true` and `false`. Default value: `false`. 

###### aws.s3.iam_role_arn

- Required: No
- Description: The ARN of the IAM role that has privileges on your AWS S3 bucket. If you use the assumed role-based authentication method to access AWS S3, you must specify this parameter.

###### aws.s3.region

- Required: Yes
- Description:  The region in which your AWS S3 bucket resides. Example: `us-west-1`.

###### aws.s3.access_key

- Required: No
- Description: The access key of your IAM user. If you use the IAM user-based authentication method to access AWS S3, you must specify this parameter.

###### aws.s3.secret_key

- Required: No
- Description:  The secret key of your IAM user. If you use the IAM user-based authentication method to access AWS S3, you must specify this parameter.

###### aws.s3.sse.type

- Required: No
- Description: The S3 Server-Side Encryption type used by the objects of the Iceberg table. Valid values: `none` (default) and `sse-c` (Server-Side Encryption with Customer-provided keys). Set this to `sse-c` to read tables whose data and metadata files are encrypted with SSE-C. SSE-C applies to read operations only; writing (INSERT, UPDATE, or DELETE) to an Iceberg table backed by SSE-C-encrypted S3 is not supported and is rejected. Supported from v4.1 onwards.

###### aws.s3.sse.customer_key

- Required: No
- Description: The base64-encoded 256-bit AES key used to encrypt the objects. Required when `aws.s3.sse.type` is `sse-c`. The same key must have been used to write the objects, otherwise the read fails. This value is masked in `SHOW CREATE CATALOG`.

###### aws.s3.sse.customer_key_md5

- Required: No
- Description: The base64-encoded MD5 digest of the customer key. Optional; StarRocks computes it from `aws.s3.sse.customer_key` when omitted.

For information about how to choose an authentication method for accessing AWS S3 and how to configure an access control policy in AWS IAM Console, see [Authentication parameters for accessing AWS S3](../../../integrations/csp_auth/authenticate_to_aws_resources.md#authentication-parameters-for-accessing-aws-s3).

</TabItem>

<TabItem value="HDFS" label="HDFS" >

When using HDFS storage skip the storage credentials.

</TabItem>

<TabItem value="MINIO" label="MinIO" >

##### S3-compatible storage system

Iceberg catalogs support S3-compatible storage systems from v2.5 onwards.

If you choose an S3-compatible storage system, such as MinIO, as storage for your Iceberg cluster, configure `StorageCredentialParams` as follows to ensure a successful integration:

```SQL
"aws.s3.enable_ssl" = "false",
"aws.s3.enable_path_style_access" = "true",
"aws.s3.endpoint" = "<s3_endpoint>",
"aws.s3.access_key" = "<iam_user_access_key>",
"aws.s3.secret_key" = "<iam_user_secret_key>"
```

`StorageCredentialParams` for MinIO and other S3 compatible systems:

###### aws.s3.enable_ssl

- Required: Yes
- Description:  Specifies whether to enable SSL connection.<br />Valid values: `true` and `false`. Default value: `true`.

###### aws.s3.enable_path_style_access

- Required: Yes
- Description: Specifies whether to enable path-style access.<br />Valid values: `true` and `false`. Default value: `false`. For MinIO, you must set the value to `true`.<br />Path-style URLs use the following format: `https://s3.<region_code>.amazonaws.com/<bucket_name>/<key_name>`. For example, if you create a bucket named `DOC-EXAMPLE-BUCKET1` in the US West (Oregon) Region, and you want to access the `alice.jpg` object in that bucket, you can use the following path-style URL: `https://s3.us-west-2.amazonaws.com/DOC-EXAMPLE-BUCKET1/alice.jpg`.

###### aws.s3.endpoint

- Required: Yes
- Description: The endpoint that is used to connect to your S3-compatible storage system instead of AWS S3.

###### aws.s3.access_key

- Required: Yes
- Description: The access key of your IAM user.

###### aws.s3.secret_key

- Required: Yes
- Description: The secret key of your IAM user.

</TabItem>

<TabItem value="AZURE" label="Microsoft Azure Blob Storage" >

##### Microsoft Azure Storage

Iceberg catalogs support Microsoft Azure Storage from v3.0 onwards.

###### Azure Blob Storage

If you choose Blob Storage as storage for your Iceberg cluster, take one of the following actions:

- To choose the Shared Key authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.shared_key" = "<storage_account_shared_key>"
  ```

- To choose the SAS Token authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.container" = "<container_name>",
  "azure.blob.sas_token" = "<storage_account_SAS_token>"
  ```

- To choose REST catalog with vended credential (supported from v4.0 onwards), you do not need to configure `StorageCredentialParams`.

`StorageCredentialParams` for Microsoft Azure:

###### azure.blob.storage_account

- Required: Yes
- Description: The username of your Blob Storage account.

###### azure.blob.shared_key

- Required: Yes
- Description: The shared key of your Blob Storage account.

###### azure.blob.account_name

- Required: Yes
- Description: The username of your Blob Storage account.

###### azure.blob.container

- Required: Yes
- Description: The name of the blob container that stores your data.

###### azure.blob.sas_token

- Required: Yes
- Description: The SAS token that is used to access your Blob Storage account.

##### Azure Data Lake Storage Gen1

If you choose Data Lake Storage Gen1 as storage for your Iceberg cluster, take one of the following actions:

- To choose the Managed Service Identity authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.adls1.use_managed_service_identity" = "true"
  ```

Or:

- To choose the Service Principal authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.adls1.oauth2_client_id" = "<application_client_id>",
  "azure.adls1.oauth2_credential" = "<application_client_credential>",
  "azure.adls1.oauth2_endpoint" = "<OAuth_2.0_authorization_endpoint_v2>"
  ```

##### Azure Data Lake Storage Gen2

If you choose Data Lake Storage Gen2 as storage for your Iceberg cluster, take one of the following actions:

- To choose the Managed Identity authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.adls2.oauth2_use_managed_identity" = "true",
  "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
  "azure.adls2.oauth2_client_id" = "<service_client_id>"
  ```

  Or:

- To choose the Shared Key authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.adls2.storage_account" = "<storage_account_name>",
  "azure.adls2.shared_key" = "<storage_account_shared_key>"
  ```

  Or:

- To choose the Service Principal authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.adls2.oauth2_client_id" = "<service_client_id>",
  "azure.adls2.oauth2_client_secret" = "<service_principal_client_secret>",
  "azure.adls2.oauth2_client_endpoint" = "<service_principal_client_endpoint>"
  ```

- To choose the Workload Identity authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "azure.adls2.oauth2_token_file" = "<path_to_token>",
  "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
  "azure.adls2.oauth2_client_id" = "<service_client_id>"
  ```

  The following table describes the parameters you need to configure in `StorageCredentialParams`.

  | **Parameter**                           | **Required** | **Description**                                              |
  | --------------------------------------- | ------------ | ------------------------------------------------------------ |
  | azure.adls2.oauth2_token_file           | Yes          | The absolute file path to the OAuth2 token file projected into the pod by the Azure Workload Identity webhook. |
  | azure.adls2.oauth2_tenant_id            | Yes          | The ID of the tenant whose data you want to access.          |
  | azure.adls2.oauth2_client_id            | Yes          | The client ID (application ID) of the Azure AD application (user-assigned managed identity or app registration) associated with the workload identity. |

- To choose REST catalog with vended credential (supported from v4.0 onwards), you do not need to configure `StorageCredentialParams`.

</TabItem>

<TabItem value="GCS" label="Google GCS" >

##### Google GCS

Iceberg catalogs support Google GCS from v3.0 onwards.

If you choose Google GCS as storage for your Iceberg cluster, take one of the following actions:

- To choose the VM-based authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "gcp.gcs.use_compute_engine_service_account" = "true"
  ```

- To choose the service account-based authentication method, configure `StorageCredentialParams` as follows:

  ```SQL
  "gcp.gcs.service_account_email" = "<google_service_account_email>",
  "gcp.gcs.service_account_private_key_id" = "<google_service_private_key_id>",
  "gcp.gcs.service_account_private_key" = "<google_service_private_key>"
  ```

- To choose the impersonation-based authentication method, configure `StorageCredentialParams` as follows:

  - Make a VM instance impersonate a service account:
  
    ```SQL
    "gcp.gcs.use_compute_engine_service_account" = "true",
    "gcp.gcs.impersonation_service_account" = "<assumed_google_service_account_email>"
    ```

  - Make a service account (temporarily named as meta service account) impersonate another service account (temporarily named as data service account):

    ```SQL
    "gcp.gcs.service_account_email" = "<google_service_account_email>",
    "gcp.gcs.service_account_private_key_id" = "<meta_google_service_account_email>",
    "gcp.gcs.service_account_private_key" = "<meta_google_service_account_email>",
    "gcp.gcs.impersonation_service_account" = "<data_google_service_account_email>"
    ```

- To choose REST catalog with vended credential (supported from v4.0 onwards), you do not need to configure `StorageCredentialParams`.

  :::note
  When vended credentials are used, StarRocks accesses GCS directly with the token vended by the REST catalog. Any `gcp.gcs.impersonation_service_account` configured on the catalog is ignored for that access.
  :::

`StorageCredentialParams` for Google GCS:

###### gcp.gcs.service_account_email

- Default value: ""
- Example: "[user@hello.iam.gserviceaccount.com](mailto:user@hello.iam.gserviceaccount.com)"
- Description: The email address in the JSON file generated at the creation of the service account.

###### gcp.gcs.service_account_private_key_id

- Default value: ""
- Example: "61d257bd8479547cb3e04f0b9b6b9ca07af3b7ea"
- Description: The private key ID in the JSON file generated at the creation of the service account.

###### gcp.gcs.service_account_private_key

- Default value: ""
- Example: "-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n"  
- Description:  The private key in the JSON file generated at the creation of the service account.

###### gcp.gcs.impersonation_service_account

- Default value: ""  
- Example: "hello"  
- Description: The service account that you want to impersonate.

</TabItem>

</Tabs>

---

#### MetadataRelatedParams

A set of parameters about cache of the Iceberg metadata in StarRocks. This parameter set is optional.

From v3.3.3 onwards, StarRocks supports the [periodic metadata refresh strategy](#appendix-a-periodic-metadata-refresh-strategy). In most cases, you can ignore the parameters below and do not need to tune the policy parameters in it, because the default values of these parameters already provide you with performance out-of-the-box. You can adjust the Iceberg metadata parsing mode using the system variable [`plan_mode`](../../../sql-reference/System_variable.md#plan_mode).

| **Parameter**                                 | **Default**           | **Description**                                              |
| :-------------------------------------------- | :-------------------- | :----------------------------------------------------------- |
| enable_iceberg_metadata_cache                 | true                  | Whether to cache Iceberg-related metadata, including Table Cache, Partition Name Cache, and the Data File Cache and Delete Data File Cache in Manifest. |
| iceberg_manifest_cache_with_column_statistics | true                  | Whether to cache column statistics. When enabled, statistics of partition source columns, sort key columns, and identifier columns are always cached, together with other columns up to `iceberg_manifest_cache_statistics_max_columns` columns in total, so that file-level min/max pruning still works with a warm cache. |
| iceberg_manifest_cache_statistics_max_columns | 100                   | The maximum number of columns whose statistics are cached per manifest when `iceberg_manifest_cache_with_column_statistics` is enabled. Partition source, sort key, and identifier columns are always cached; the remaining slots go first to columns whose metrics mode writes min/max bounds (`truncate(N)` or `full`), with columns set explicitly through `write.metadata.metrics.column.<col>` first, and then to `counts`-only columns; within each group, top-level primitive columns come in field ID order, then primitive fields inside structs. Fields inside arrays and maps are never cached, because predicates cannot prune on them. Statistics are stored column by column, about 25 bytes per column per data file; bounds of STRING and BINARY columns longer than 16 characters (bytes) are truncated in the cache, as Iceberg's default `truncate(16)` metrics mode does, so pruning on them is never wrong, only occasionally weaker. Set it to `0` to cache only partition source, sort key, and identifier columns. Negative values are treated as `0`. Supported from v4.2.1 onwards. |
| refresh_iceberg_manifest_min_length           | 2 * 1024 * 1024       | The minimum Manifest file length that triggers a Data File Cache refresh. |
| iceberg_data_file_cache_memory_usage_ratio    | 0.1                   | The maximum memory usage ratio for the data file Manifest cache. Ignored when the FE configuration item `iceberg_data_file_cache_global_memory_ratio` is greater than `0`. Supported from v3.5.6 onwards. |
| iceberg_delete_file_cache_memory_usage_ratio  | 0.1                   | The maximum memory usage ratio for the delete file Manifest cache. Ignored when the FE configuration item `iceberg_delete_file_cache_global_memory_ratio` is greater than `0`. Supported from v3.5.6 onwards. |
| iceberg_table_cache_refresh_interval_sec      | 60                    | The interval (in seconds) at which the asynchronous refresh of the Iceberg table cache is triggered. Supported from v3.5.7 onwards. |

Starting from v3.4, StarRocks can obtain statistics of Iceberg tables by reading Iceberg metadata through setting the following parameters, without actively triggering the collection of Iceberg table statistics.

| **Parameter**                                 | **Default**           | **Description**                                         |
| :-------------------------------------------- | :-------------------- | :-------------------------------------------------------|
| enable_get_stats_from_external_metadata       | false                 | Whether to obtain statistics from Iceberg metadata. When this item is set to `true`, you can further control which type of statistics to collect through the session variable [`enable_get_stats_from_external_metadata`](../../../sql-reference/System_variable.md#enable_get_stats_from_external_metadata).  |

### Examples

The following examples create an Iceberg catalog named `iceberg_catalog_hms` or `iceberg_catalog_glue`, depending on the type of metastore you use, to query data from your Iceberg cluster. Chose the tab that matches your storage type:

<Tabs groupId="storage">

<TabItem value="AWS" label="AWS S3" default>

#### AWS S3

##### If you choose instance profile-based credential

- If you use Hive metastore in your Iceberg cluster, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "aws.s3.use_instance_profile" = "true",
      "aws.s3.region" = "us-west-2"
  );
  ```

- If you use AWS Glue in your Amazon EMR Iceberg cluster, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_glue
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "glue",
      "aws.glue.use_instance_profile" = "true",
      "aws.glue.region" = "us-west-2",
      "aws.s3.use_instance_profile" = "true",
      "aws.s3.region" = "us-west-2"
  );
  ```

##### If you choose assumed role-based credential

- If you use Hive metastore in your HIceberg cluster, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "aws.s3.use_instance_profile" = "true",
      "aws.s3.iam_role_arn" = "arn:aws:iam::081976408565:role/test_s3_role",
      "aws.s3.region" = "us-west-2"
  );
  ```

- If you use AWS Glue in your Amazon EMR Iceberg cluster, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_glue
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "glue",
      "aws.glue.use_instance_profile" = "true",
      "aws.glue.iam_role_arn" = "arn:aws:iam::081976408565:role/test_glue_role",
      "aws.glue.region" = "us-west-2",
      "aws.s3.use_instance_profile" = "true",
      "aws.s3.iam_role_arn" = "arn:aws:iam::081976408565:role/test_s3_role",
      "aws.s3.region" = "us-west-2"
  );
  ```

##### If you choose IAM user-based credential

- If you use Hive metastore in your Iceberg cluster, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "aws.s3.use_instance_profile" = "false",
      "aws.s3.access_key" = "<iam_user_access_key>",
      "aws.s3.secret_key" = "<iam_user_access_key>",
      "aws.s3.region" = "us-west-2"
  );
  ```

- If you use AWS Glue in your Amazon EMR Iceberg cluster, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_glue
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "glue",
      "aws.glue.use_instance_profile" = "false",
      "aws.glue.access_key" = "<iam_user_access_key>",
      "aws.glue.secret_key" = "<iam_user_secret_key>",
      "aws.glue.region" = "us-west-2",
      "aws.s3.use_instance_profile" = "false",
      "aws.s3.access_key" = "<iam_user_access_key>",
      "aws.s3.secret_key" = "<iam_user_secret_key>",
      "aws.s3.region" = "us-west-2"
  );
  ```

##### If you choose vended credential

If you choose REST catalog with vended credential, run a command like below:

```SQL
CREATE EXTERNAL CATALOG polaris_s3
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.uri" = "http://xxx:xxx/api/catalog",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.rest.nested-namespace-enabled"="true",
    "iceberg.catalog.security" = "oauth2",
    "iceberg.catalog.oauth2.credential" = "xxxxx:xxxx",
    "iceberg.catalog.oauth2.scope"='PRINCIPAL_ROLE:ALL',
    "iceberg.catalog.warehouse" = "iceberg_catalog",
    "aws.s3.region" = "us-west-2"
);
```

</TabItem>

<TabItem value="HDFS" label="HDFS" >

#### HDFS

If you use HDFS as storage, run a command like below:

```SQL
CREATE EXTERNAL CATALOG iceberg_catalog_hms
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083"
);
```

##### Access an HA-enabled HDFS cluster

If the target HDFS cluster has HA enabled, you can declare the HA configurations directly in `PROPERTIES`:

```SQL
CREATE EXTERNAL CATALOG iceberg_catalog_ha
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",

    "hadoop.security.authentication" = "simple",

    -- HDFS HA configurations
    "dfs.nameservices" = "my_cluster",
    "dfs.ha.namenodes.my_cluster" = "nn1,nn2",
    "dfs.namenode.rpc-address.my_cluster.nn1" = "host1:8020",
    "dfs.namenode.rpc-address.my_cluster.nn2" = "host2:8020",
    "dfs.client.failover.proxy.provider.my_cluster" =
        "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
    "fs.defaultFS" = "hdfs://my_cluster"
);
```

##### Access multiple HDFS HA clusters simultaneously

If you need to query Iceberg tables that live on multiple independent HDFS HA clusters from the same StarRocks cluster, create one Catalog per HDFS cluster and let each Catalog carry its own `dfs.nameservices` and related HA parameters. The Catalogs do not interfere with each other.

```SQL
-- Catalog A: access HDFS HA cluster cluster_a
CREATE EXTERNAL CATALOG iceberg_catalog_a
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://hms-a.example.com:9083",

    "hadoop.security.authentication" = "simple",
    "username" = "hdfs",

    "dfs.nameservices" = "cluster_a",
    "dfs.ha.namenodes.cluster_a" = "nn1,nn2",
    "dfs.namenode.rpc-address.cluster_a.nn1" = "host-a-1:8020",
    "dfs.namenode.rpc-address.cluster_a.nn2" = "host-a-2:8020",
    "dfs.client.failover.proxy.provider.cluster_a" =
        "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
    "fs.defaultFS" = "hdfs://cluster_a"
);

-- Catalog B: access another HDFS HA cluster cluster_b
CREATE EXTERNAL CATALOG iceberg_catalog_b
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://hms-b.example.com:9083",

    "hadoop.security.authentication" = "simple",

    "dfs.nameservices" = "cluster_b",
    "dfs.ha.namenodes.cluster_b" = "nn1,nn2",
    "dfs.namenode.rpc-address.cluster_b.nn1" = "host-b-1:8020",
    "dfs.namenode.rpc-address.cluster_b.nn2" = "host-b-2:8020",
    "dfs.client.failover.proxy.provider.cluster_b" =
        "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
    "fs.defaultFS" = "hdfs://cluster_b"
);
```


</TabItem>

<TabItem value="MINIO" label="MinIO" >

#### S3-compatible storage system

Use MinIO as an example. Run a command like below:

```SQL
CREATE EXTERNAL CATALOG iceberg_catalog_hms
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
    "aws.s3.enable_ssl" = "true",
    "aws.s3.enable_path_style_access" = "true",
    "aws.s3.endpoint" = "<s3_endpoint>",
    "aws.s3.access_key" = "<iam_user_access_key>",
    "aws.s3.secret_key" = "<iam_user_secret_key>"
);
```

</TabItem>

<TabItem value="AZURE" label="Microsoft Azure Blob Storage" >

#### Microsoft Azure Storage

##### Azure Blob Storage

- If you choose the Shared Key authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.blob.storage_account" = "<blob_storage_account_name>",
      "azure.blob.shared_key" = "<blob_storage_account_shared_key>"
  );
  ```

- If you choose the SAS Token authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.blob.storage_account" = "<blob_storage_account_name>",
      "azure.blob.container" = "<blob_container_name>",
      "azure.blob.sas_token" = "<blob_storage_account_SAS_token>"
  );
  ```

- If you choose REST catalog with vended credential, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG polaris_azure
  PROPERTIES (   
      "type"  =  "iceberg",   
      "iceberg.catalog.uri"  = "http://xxx:xxx/api/catalog",
      "iceberg.catalog.type"  =  "rest",
      "iceberg.catalog.rest.nested-namespace-enabled"="true", 
      "iceberg.catalog.security" = "oauth2",
      "iceberg.catalog.oauth2.credential" = "xxxxx:xxxx",
      "iceberg.catalog.oauth2.scope"='PRINCIPAL_ROLE:ALL',
      "iceberg.catalog.warehouse" = "iceberg_catalog"
  );
  ```

##### Azure Data Lake Storage Gen1

- If you choose the Managed Service Identity authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.adls1.use_managed_service_identity" = "true"    
  );
  ```

- If you choose the Service Principal authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.adls1.oauth2_client_id" = "<application_client_id>",
      "azure.adls1.oauth2_credential" = "<application_client_credential>",
      "azure.adls1.oauth2_endpoint" = "<OAuth_2.0_authorization_endpoint_v2>"
  );
  ```

##### Azure Data Lake Storage Gen2

- If you choose the Managed Identity authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.adls2.oauth2_use_managed_identity" = "true",
      "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
      "azure.adls2.oauth2_client_id" = "<service_client_id>"
  );
  ```

- If you choose the Shared Key authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.adls2.storage_account" = "<storage_account_name>",
      "azure.adls2.shared_key" = "<shared_key>"     
  );
  ```

- If you choose the Service Principal authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.adls2.oauth2_client_id" = "<service_client_id>",
      "azure.adls2.oauth2_client_secret" = "<service_principal_client_secret>",
      "azure.adls2.oauth2_client_endpoint" = "<service_principal_client_endpoint>"
  );
  ```

- If you choose the Workload Identity authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "azure.adls2.oauth2_token_file" = "/var/run/secrets/azure/tokens/azure-identity-token",
      "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
      "azure.adls2.oauth2_client_id" = "<service_client_id>"
  );
  ```

- If you choose REST catalog with vended credential, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG polaris_azure
  PROPERTIES (   
      "type"  =  "iceberg",   
      "iceberg.catalog.uri"  = "http://xxx:xxx/api/catalog",
      "iceberg.catalog.type"  =  "rest",
      "iceberg.catalog.rest.nested-namespace-enabled"="true", 
      "iceberg.catalog.security" = "oauth2",
      "iceberg.catalog.oauth2.credential" = "xxxxx:xxxx",
      "iceberg.catalog.oauth2.scope"='PRINCIPAL_ROLE:ALL',
      "iceberg.catalog.warehouse" = "iceberg_catalog"
  );
  ```

</TabItem>

<TabItem value="GCS" label="Google GCS" >

#### Google GCS

- If you choose the VM-based authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "gcp.gcs.use_compute_engine_service_account" = "true"    
  );
  ```

- If you choose the service account-based authentication method, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG iceberg_catalog_hms
  PROPERTIES
  (
      "type" = "iceberg",
      "iceberg.catalog.type" = "hive",
      "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
      "gcp.gcs.service_account_email" = "<google_service_account_email>",
      "gcp.gcs.service_account_private_key_id" = "<google_service_private_key_id>",
      "gcp.gcs.service_account_private_key" = "<google_service_private_key>"    
  );
  ```

- If you choose the impersonation-based authentication method:

  - If you make a VM instance impersonate a service account, run a command like below:

    ```SQL
    CREATE EXTERNAL CATALOG iceberg_catalog_hms
    PROPERTIES
    (
        "type" = "iceberg",
        "iceberg.catalog.type" = "hive",
        "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
        "gcp.gcs.use_compute_engine_service_account" = "true",
        "gcp.gcs.impersonation_service_account" = "<assumed_google_service_account_email>"    
    );
    ```

  - If you make a service account impersonate another service account, run a command like below:

    ```SQL
    CREATE EXTERNAL CATALOG iceberg_catalog_hms
    PROPERTIES
    (
        "type" = "iceberg",
        "iceberg.catalog.type" = "hive",
        "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",
        "gcp.gcs.service_account_email" = "<google_service_account_email>",
        "gcp.gcs.service_account_private_key_id" = "<meta_google_service_account_email>",
        "gcp.gcs.service_account_private_key" = "<meta_google_service_account_email>",
        "gcp.gcs.impersonation_service_account" = "<data_google_service_account_email>"
    );
    ```

- If you choose REST catalog with vended credential, run a command like below:

  ```SQL
  CREATE EXTERNAL CATALOG polaris_gcp
  PROPERTIES (   
      "type"  =  "iceberg",   
      "iceberg.catalog.uri"  = "http://xxx:xxx/api/catalog",
      "iceberg.catalog.type"  =  "rest",
      "iceberg.catalog.rest.nested-namespace-enabled"="true", 
      "iceberg.catalog.security" = "oauth2",
      "iceberg.catalog.oauth2.credential" = "xxxxx:xxxx",
      "iceberg.catalog.oauth2.scope"='PRINCIPAL_ROLE:ALL',
      "iceberg.catalog.warehouse" = "iceberg_catalog"
  );
  ```

</TabItem>

</Tabs>
 
---

## Use your catalog

### View Iceberg catalogs

You can use [SHOW CATALOGS](../../../sql-reference/sql-statements/Catalog/SHOW_CATALOGS.md) to query all catalogs in the current StarRocks cluster:

```SQL
SHOW CATALOGS;
```

You can also use [SHOW CREATE CATALOG](../../../sql-reference/sql-statements/Catalog/SHOW_CREATE_CATALOG.md) to query the creation statement of an external catalog. The following example queries the creation statement of an Iceberg catalog named `iceberg_catalog_glue`:

```SQL
SHOW CREATE CATALOG iceberg_catalog_glue;
```

---

### Switch to an Iceberg Catalog and a database in it

You can use one of the following methods to switch to an Iceberg catalog and a database in it:

- Use [SET CATALOG](../../../sql-reference/sql-statements/Catalog/SET_CATALOG.md) to specify an Iceberg catalog in the current session, and then use [USE](../../../sql-reference/sql-statements/Database/USE.md) to specify an active database:

  ```SQL
  -- Switch to a specified catalog in the current session:
  SET CATALOG <catalog_name>
  -- Specify the active database in the current session:
  USE <db_name>
  ```

- Directly use [USE](../../../sql-reference/sql-statements/Database/USE.md) to switch to an Iceberg catalog and a database in it:

  ```SQL
  USE <catalog_name>.<db_name>
  ```

---

### Drop an Iceberg catalog

You can use [DROP CATALOG](../../../sql-reference/sql-statements/Catalog/DROP_CATALOG.md) to drop an external catalog.

The following example drops an Iceberg catalog named `iceberg_catalog_glue`:

```SQL
DROP Catalog iceberg_catalog_glue;
```

---

### View the schema of an Iceberg table

You can use one of the following syntaxes to view the schema of an Iceberg table:

- View schema

  ```SQL
  DESC[RIBE] <catalog_name>.<database_name>.<table_name>
  ```

- View schema and location from the CREATE statement

  ```SQL
  SHOW CREATE TABLE <catalog_name>.<database_name>.<table_name>
  ```

---

### Query an Iceberg table

1. Use [SHOW DATABASES](../../../sql-reference/sql-statements/Database/SHOW_DATABASES.md) to view the databases in your Iceberg cluster:

   ```SQL
   SHOW DATABASES FROM <catalog_name>
   ```

2. [Switch to an Iceberg catalog and a database in it](#switch-to-an-iceberg-catalog-and-a-database-in-it).

3. Use [SELECT](../../../sql-reference/sql-statements/table_bucket_part_index/SELECT/SELECT.md) to query the destination table in the specified database:

   ```SQL
   SELECT count(*) FROM <table_name> LIMIT 10
   ```

---

### Iceberg DDL Operations

For DDL operations (CREATE/DROP DATABASE, CREATE/DROP TABLE, and CREATE/ALTER VIEW), see [Iceberg DDL operations](./DDL.md).

---

### Iceberg DML Operations

For DML operations (INSERT), see [Iceberg DML operations](./DML.md).

---

### Iceberg Stored Procedures

For Iceberg stored procedures (using snapshots, performing manual Compaction), see [Iceberg Stored Procedures](./procedures.md).

---

### Configure metadata caching

The metadata files of your Iceberg cluster may be stored in remote storage such as AWS S3 or HDFS. By default, StarRocks caches Iceberg metadata in memory. To accelerate queries, StarRocks adopts a two-level metadata caching mechanism, with which it can cache metadata both in memory and on disk. For each initial query, StarRocks caches their computation results. If any subsequent query that is semantically equivalent to a previous query is issued, StarRocks first attempts to retrieve the requested metadata from its caches, and it retrieves the metadata from the remote storage only when the metadata cannot be hit in its caches.

StarRocks uses the Least Recently Used (LRU) algorithm to cache and evict data. The basic rules are as follows:

- StarRocks first attempts to retrieve the requested metadata from the memory. If the metadata cannot be hit in the memory, StarRock attempts to retrieve the metadata from the disks. The metadata that StarRocks has retrieved from the disks will be loaded into the memory. If the metadata cannot be hit in the disks either, StarRock retrieves the metadata from the remote storage and caches the retrieved metadata in the memory.
- StarRocks writes the metadata evicted out of the memory into the disks, but it directly discards the metadata evicted out of the disks.

From v3.3.3 onwards, StarRocks supports the [periodic metadata refresh strategy](#appendix-a-periodic-metadata-refresh-strategy). You can adjust the Iceberg metadata caching plan using the system variable [`plan_mode`](../../../sql-reference/System_variable.md#plan_mode).

#### FE Configurations on Iceberg metadata caching

##### enable_iceberg_metadata_disk_cache

- Unit: N/A
- Default value: `false`
- Description: Specifies whether to enable the disk cache.

##### iceberg_metadata_cache_disk_path

- Unit: N/A
- Default value: `StarRocksFE.STARROCKS_HOME_DIR + "/caches/iceberg"`
- Description: The save path of cached metadata files on disk.

##### iceberg_metadata_disk_cache_capacity

- Unit: Bytes
- Default value: `2147483648`, equivalent to 2 GB
- Description: The maximum size of cached metadata allowed on disk.

##### iceberg_metadata_memory_cache_capacity

- Unit: Bytes
- Default value: `536870912`, equivalent to 512 MB
- Description: The maximum size of cached metadata allowed in memory.

##### iceberg_metadata_memory_cache_expiration_seconds

- Unit: Seconds
- Default value: `86500`
- Description: The amount of time after which a cache entry in memory expires counting from its last access.

##### iceberg_metadata_disk_cache_expiration_seconds

- Unit: Seconds
- Default value: `604800`, equivalent to one week
- Description: The amount of time after which a cache entry on disk expires counting from its last access.

##### iceberg_metadata_cache_max_entry_size

- Unit: Bytes
- Default value: `8388608`, equivalent to 8 MB
- Description: The maximum size of a file that can be cached. Files whose size exceeds the value of this parameter cannot be cached. If a query requests these files, StarRocks retrieves them from the remote storage.

##### iceberg_data_file_cache_global_memory_ratio

- Unit: N/A
- Default value: `0`
- Description: The share of the FE JVM heap for one data file Manifest cache shared by all Iceberg catalogs, so that its total stays within this bound however many catalogs there are. `0` (default) keeps a cache per catalog, bounded by the catalog property `iceberg_data_file_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored.

##### iceberg_delete_file_cache_global_memory_ratio

- Unit: N/A
- Default value: `0`
- Description: The share of the FE JVM heap for one delete file Manifest cache shared by all Iceberg catalogs; the delete file indexes built from them get the same share in a cache of their own. `0` (default) keeps both caches per catalog, bounded by the catalog property `iceberg_delete_file_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored.

##### iceberg_partition_cache_global_memory_ratio

- Unit: N/A
- Default value: `0`
- Description: The share of the FE JVM heap for one partition cache shared by all Iceberg catalogs. `0` (default) keeps a cache per catalog, bounded by the catalog property `iceberg_partition_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored.

##### enable_background_refresh_connector_metadata

- Unit: -
- Default value: true
- Description: Whether to enable the periodic background refresh of cached external catalog metadata. After it is enabled, StarRocks refreshes cached metadata of recently accessed Iceberg tables. It reads table metadata from the catalog service configured for the Iceberg catalog (Hive Metastore, AWS Glue, REST, Hadoop, or JDBC). When that metadata changes, StarRocks also refreshes the cached manifests and data files. `true` enables the refresh, and `false` disables it.

##### background_refresh_metadata_interval_millis

- Unit: Millisecond
- Default value: 600000
- Description: The interval between two consecutive background refreshes of cached external catalog metadata.

##### background_refresh_metadata_time_secs_since_last_access_secs

- Unit: Second
- Default value: 86400
- Description: How long StarRocks keeps refreshing an Iceberg table after that table was last accessed. StarRocks applies this cutoff to each table. A table that has not been accessed is not refreshed.

## Appendix A: Periodic Metadata Refresh Strategy

Iceberg supports [snapshots](./iceberg_timetravel.md). With the newest snapshot, you can get the newest result. Therefore, only cached snapshots can influence data freshness. As a result, you only need to pay attention to the refresh strategy of cache that contains snapshot.

The following flowchart shows the time intervals on a timeline.

![Timeline for updating and discarding cached metadata](../../../_assets/iceberg_catalog_timeline.png)

## Appendix B: Metadata File Parsing

- **Distributed Plan for Large volume of Metadata**

  To handle large volume of metadata effectively, StarRocks employs a distributed approach using multiple BE and CN nodes. This method leverages the parallel computing capabilities of modern query engines, which can distribute tasks such as reading, decompressing, and filtering manifest files across multiple nodes. By processing these manifest files in parallel, the time required for metadata retrieval is significantly reduced, leading to faster job planning. This is particularly beneficial for large queries involving numerous manifest files, as it eliminates single-point bottlenecks and enhances overall query execution efficiency.

- **Local Plan for Small volume of Metadata**

  For smaller queries, where the repeated decompression and parsing of manifest files can introduce unnecessary delays, a different strategy is employed. StarRocks caches deserialized memory objects, especially Avro files, to address this issue. By storing these deserialized files in memory, the system can bypass the decompression and parsing stages for subsequent queries. This caching mechanism allows direct access to the required metadata, significantly reducing retrieval times. As a result, the system becomes more responsive and better suited to meet high query demands and materialized view rewriting needs.

- **Adaptive Metadata Retrieval Strategy** (Default)

  StarRocks is designed to automatically select the appropriate metadata retrieval method based on various factors, including the number of FE and BE/CN nodes, their CPU core counts, and the number of manifest files required for the current query. This adaptive approach ensures that the system dynamically optimizes metadata retrieval without the need for manual adjustment of metadata-related parameters. By doing so, StarRocks provides a seamless experience, balancing between distributed and local plans to achieve optimal query performance under different conditions.

You can adjust the Iceberg metadata caching plan using the system variable [`plan_mode`](../../../sql-reference/System_variable.md#plan_mode).
