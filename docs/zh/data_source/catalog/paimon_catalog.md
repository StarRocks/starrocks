---
sidebar_position: 100
displayed_sidebar: docs
description: "StarRocks 从 v3.1 起支持 Paimon catalog，无导入直接查询 Apache Paimon 数据及转换导入。"
toc_max_heading_level: 5
products: [oss, enterprise, cloud, anywhere]
---

import Beta from '../../_assets/commonMarkdown/_beta.mdx'

# Paimon catalog

<Beta />

StarRocks 从 v3.1 开始支持 Paimon catalog。

Paimon catalog 是一种 external catalog，可以让您在不进行数据导入的情况下查询 Apache Paimon 的数据。

此外，您还可以基于 Paimon catalog 使用 [INSERT INTO](../../sql-reference/sql-statements/loading_unloading/INSERT.md) 直接转换和导入 Paimon 的数据。

为了确保在您的 Paimon 集群上成功执行 SQL 工作负载，您的 StarRocks 集群必须能够访问 Paimon 集群的存储系统和元存储。StarRocks 支持以下存储系统和元存储：

- 分布式文件系统（HDFS）或对象存储，如 AWS S3、Microsoft Azure Storage、Google GCS 或其他兼容 S3 的存储系统（例如 MinIO）
- 元存储，如您的文件系统或 Hive 元存储

## 使用注意事项

Paimon catalog 支持查询数据。自 v4.2.1 起，还支持创建和删除 Paimon 数据库与表，以及通过 INSERT INTO、INSERT OVERWRITE 和 CREATE TABLE AS SELECT 写入数据。不支持 UPDATE、DELETE 和 CREATE TABLE LIKE。

## Paimon to StarRocks data types

| Paimon Type           | StarRocks Type              |
|-----------------------|-----------------------------|
| `BINARY`              | `VARBINARY`                 |
| `VARBINARY`           | `VARBINARY`                 |
| `CHAR`                | `CHAR(length)`              |
| `VARCHAR`             | `VARCHAR`                   |
| `BOOLEAN`             | `BOOLEAN`                   |
| `DECIMAL`             | `DECIMAL(precision, scale)` |
| `TINYINT`             | `TINYINT`                   |
| `SMALLINT`            | `SMALLINT`                  |
| `INT`                 | `INT`                       |
| `BIGINT`              | `BIGINT`                    |
| `FLOAT`               | `FLOAT`                     |
| `DOUBLE`              | `DOUBLE`                    |
| `DATE`                | `DATE`                      |
| `TIME`                | `TIME`                      |
| `TIMESTAMP`           | `DATETIME`                  |
| `LocalZonedTimestamp` | `DATETIME`                  |
| `ARRAY`               | `ARRAY<element_type>`       |
| `MAP`                 | `MAP<key_type, value_type>` |
| `ROW/STRUCT`          | `STRUCT<field1:type1, ...>` |
| `VARIANT`             | `VARIANT`                   |

:::note
`VARIANT` 从 v4.2 版本起支持，且仅支持由 Native Reader 读取的 split（Append-Only 表以及 Primary Key 表中已完成 Compaction 的数据）。从尚未 Compaction 的 Primary Key 数据中读取 `VARIANT` 需要使用 JNI Reader，目前尚不支持，此类查询会在 Plan 阶段报错并被拒绝执行。
:::

## 集成准备

在创建 Paimon catalog 之前，请确保您的 StarRocks 集群可以与 Paimon 集群的存储系统和元存储集成。

### AWS IAM

如果您的 Paimon 集群使用 AWS S3 作为存储，请选择合适的身份验证方法并进行必要的准备，以确保您的 StarRocks 集群可以访问相关的 AWS 云资源。

推荐以下身份验证方法：

- 实例配置文件（推荐）
- 假设角色
- IAM 用户

在上述三种身份验证方法中，实例配置文件是最广泛使用的。

有关更多信息，请参见 [AWS IAM 中的身份验证准备](../../integrations/csp_auth/authenticate_to_aws_resources.md#preparation-for-iam-user-based-authentication)。

### HDFS

如果您选择 HDFS 作为存储，请按以下方式配置您的 StarRocks 集群：

- （可选）设置用于访问您的 HDFS 集群和 Hive 元存储的用户名。默认情况下，StarRocks 使用 FE 和 BE 或 CN 进程的用户名访问您的 HDFS 集群和 Hive 元存储。您还可以通过在每个 FE 的 **fe/conf/hadoop_env.sh** 文件的开头和每个 BE 或 CN 的 **be/conf/hadoop_env.sh** 文件的开头添加 `export HADOOP_USER_NAME="<user_name>"` 来设置用户名。在这些文件中设置用户名后，重启每个 FE 和每个 BE 或 CN 以使参数设置生效。您只能为每个 StarRocks 集群设置一个用户名。
- 当您查询 Paimon 数据时，您的 StarRocks 集群的 FEs 和 BEs 或 CNs 使用 HDFS 客户端访问您的 HDFS 集群。在大多数情况下，您无需配置您的 StarRocks 集群即可实现此目的，StarRocks 使用默认配置启动 HDFS 客户端。您仅需在以下情况下配置您的 StarRocks 集群：
  - 如果您的 HDFS 集群启用了高可用性（HA）：将您的 HDFS 集群的 **hdfs-site.xml** 文件添加到每个 FE 的 **$FE_HOME/conf** 路径和每个 BE 或 CN 的 **$BE_HOME/conf** 路径。
  - 如果您的 HDFS 集群启用了 View File System (ViewFs)：将您的 HDFS 集群的 **core-site.xml** 文件添加到每个 FE 的 **$FE_HOME/conf** 路径和每个 BE 或 CN 的 **$BE_HOME/conf** 路径。

> **注意**
>
> 如果在发送查询时返回未知主机的错误，您必须将您的 HDFS 集群节点的主机名和 IP 地址的映射添加到 **/etc/hosts** 路径。

### Kerberos 身份验证

如果您的 HDFS 集群或 Hive 元存储启用了 Kerberos 身份验证，请按以下方式配置您的 StarRocks 集群：

- 在每个 FE 和每个 BE 或 CN 上运行 `kinit -kt keytab_path principal` 命令，从密钥分发中心 (KDC) 获取票证授予票证 (TGT)。要运行此命令，您必须具有访问您的 HDFS 集群和 Hive 元存储的权限。请注意，使用此命令访问 KDC 是时间敏感的。因此，您需要使用 cron 定期运行此命令。
- 将 `JAVA_OPTS="-Djava.security.krb5.conf=/etc/krb5.conf"` 添加到每个 FE 的 **$FE_HOME/conf/fe.conf** 文件和每个 BE 或 CN 的 **$BE_HOME/conf/be.conf** 文件中。在此示例中，`/etc/krb5.conf` 是 **krb5.conf** 文件的保存路径。您可以根据需要修改路径。

## 创建 Paimon catalog

### 语法

```SQL
CREATE EXTERNAL CATALOG <catalog_name>
[COMMENT <comment>]
PROPERTIES
(
    "type" = "paimon",
    CatalogParams,
    StorageCredentialParams,
)
```

### 参数

#### catalog_name

Paimon catalog 的名称。命名规则如下：

- 名称可以包含字母、数字 (0-9) 和下划线 (_)。必须以字母开头。
- 名称区分大小写，长度不能超过 1023 个字符。

#### comment

Paimon catalog 的描述。此参数是可选的。

#### type

数据源的类型。将值设置为 `paimon`。

#### CatalogParams

关于 StarRocks 如何访问 Paimon 集群元数据的一组参数。

下表描述了您需要在 `CatalogParams` 中配置的参数。

| 参数                      | 是否必需 | 描述                                                         |
| ------------------------ | -------- | ------------------------------------------------------------ |
| paimon.catalog.type      | 是       | 您用于 Paimon 集群的元存储类型。将此参数设置为 `filesystem` 或 `hive`。 |
| paimon.catalog.warehouse | 是       | 您的 Paimon 数据的仓库存储路径。                             |
| hive.metastore.uris      | 否       | 您的 Hive 元存储的 URI。格式：`thrift://<metastore_IP_address>:<metastore_port>`。如果您的 Hive 元存储启用了高可用性（HA），您可以指定多个元存储 URI，并用逗号（`,`）分隔，例如，`"thrift://<metastore_IP_address_1>:<metastore_port_1>,thrift://<metastore_IP_address_2>:<metastore_port_2>,thrift://<metastore_IP_address_3>:<metastore_port_3>"`。 |

> **注意**
>
> 如果您使用 Hive 元存储，您必须在查询 Paimon 数据之前将您的 Hive 元存储节点的主机名和 IP 地址的映射添加到 `/etc/hosts` 路径。否则，当您启动查询时，StarRocks 可能无法访问您的 Hive 元存储。

#### StorageCredentialParams

关于 StarRocks 如何与您的存储系统集成的一组参数。此参数集是可选的。

如果您使用 HDFS 作为存储，则无需配置 `StorageCredentialParams`。

如果您使用 AWS S3、其他兼容 S3 的存储系统、Microsoft Azure Storage 或 Google GCS 作为存储，则必须配置 `StorageCredentialParams`。

##### AWS S3

如果您选择 AWS S3 作为 Paimon 集群的存储，请采取以下操作之一：

- 要选择基于实例配置文件的身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.endpoint" = "<aws_s3_endpoint>"
  ```

- 要选择基于假设角色的身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.iam_role_arn" = "<iam_role_arn>",
  "aws.s3.endpoint" = "<aws_s3_endpoint>"
  ```

- 要选择基于 IAM 用户的身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "aws.s3.use_instance_profile" = "false",
  "aws.s3.access_key" = "<iam_user_access_key>",
  "aws.s3.secret_key" = "<iam_user_secret_key>",
  "aws.s3.endpoint" = "<aws_s3_endpoint>"
  ```

下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

| 参数                           | 是否必需 | 描述                                                         |
| --------------------------- | -------- | ------------------------------------------------------------ |
| aws.s3.use_instance_profile | 是       | 指定是否启用基于实例配置文件的身份验证方法和基于假设角色的身份验证方法。有效值：`true` 和 `false`。默认值：`false`。 |
| aws.s3.iam_role_arn         | 否       | 在您的 AWS S3 存储桶上具有权限的 IAM 角色的 ARN。如果您使用基于假设角色的身份验证方法访问 AWS S3，您必须指定此参数。 |
| aws.s3.endpoint             | 是       | 用于连接到您的 AWS S3 存储桶的端点。例如，`https://s3.us-west-2.amazonaws.com`。 |
| aws.s3.access_key           | 否       | 您的 IAM 用户的访问密钥。如果您使用基于 IAM 用户的身份验证方法访问 AWS S3，您必须指定此参数。 |
| aws.s3.secret_key           | 否       | 您的 IAM 用户的秘密密钥。如果您使用基于 IAM 用户的身份验证方法访问 AWS S3，您必须指定此参数。 |

有关如何选择访问 AWS S3 的身份验证方法以及如何在 AWS IAM 控制台中配置访问控制策略的信息，请参见 [访问 AWS S3 的身份验证参数](../../integrations/csp_auth/authenticate_to_aws_resources.md#authentication-parameters-for-accessing-aws-s3)。

##### 兼容 S3 的存储系统

如果您选择兼容 S3 的存储系统，例如 MinIO，作为 Paimon 集群的存储，请按如下方式配置 `StorageCredentialParams` 以确保成功集成：

```SQL
"aws.s3.enable_ssl" = "false",
"aws.s3.enable_path_style_access" = "true",
"aws.s3.endpoint" = "<s3_endpoint>",
"aws.s3.access_key" = "<iam_user_access_key>",
"aws.s3.secret_key" = "<iam_user_secret_key>"
```

下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

| 参数                           | 是否必需 | 描述                                                         |
| ------------------------------- | -------- | ------------------------------------------------------------ |
| aws.s3.enable_ssl               | 是       | 指定是否启用 SSL 连接。<br />有效值：`true` 和 `false`。默认值：`true`。 |
| aws.s3.enable_path_style_access | 是       | 指定是否启用路径样式访问。<br />有效值：`true` 和 `false`。默认值：`false`。对于 MinIO，您必须将值设置为 `true`。<br />路径样式 URL 使用以下格式：`https://s3.<region_code>.amazonaws.com/<bucket_name>/<key_name>`。例如，如果您在美国西部（俄勒冈）区域创建了一个名为 `DOC-EXAMPLE-BUCKET1` 的存储桶，并且您想要访问该存储桶中的 `alice.jpg` 对象，您可以使用以下路径样式 URL：`https://s3.us-west-2.amazonaws.com/DOC-EXAMPLE-BUCKET1/alice.jpg`。 |
| aws.s3.endpoint                 | 是       | 用于连接到您的兼容 S3 的存储系统而不是 AWS S3 的端点。       |
| aws.s3.access_key               | 是       | 您的 IAM 用户的访问密钥。                                     |
| aws.s3.secret_key               | 是       | 您的 IAM 用户的秘密密钥。                                     |

##### Microsoft Azure Storage

###### Azure Blob Storage

如果您选择 Blob Storage 作为 Paimon 集群的存储，请采取以下操作之一：

- 要选择共享密钥身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.shared_key" = "<storage_account_shared_key>"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                      | 是否必需 | 描述                                                         |
  | -------------------------- | -------- | ------------------------------------------------------------ |
  | azure.blob.storage_account | 是       | 您的 Blob Storage 账户的用户名。                             |
  | azure.blob.shared_key      | 是       | 您的 Blob Storage 账户的共享密钥。                           |

- 要选择 SAS 令牌身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.container" = "<container_name>",
  "azure.blob.sas_token" = "<storage_account_SAS_token>"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                      | 是否必需 | 描述                                                         |
  | ------------------------- | -------- | ------------------------------------------------------------ |
  | azure.blob.storage_account| 是       | 您的 Blob Storage 账户的用户名。                             |
  | azure.blob.container      | 是       | 存储您数据的 blob 容器的名称。                               |
  | azure.blob.sas_token      | 是       | 用于访问您的 Blob Storage 账户的 SAS 令牌。                  |

###### Azure Data Lake Storage Gen2

如果您选择 Data Lake Storage Gen2 作为 Paimon 集群的存储，请采取以下操作之一：

- 要选择托管身份身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.adls2.oauth2_use_managed_identity" = "true",
  "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
  "azure.adls2.oauth2_client_id" = "<service_client_id>"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                               | 是否必需 | 描述                                                         |
  | --------------------------------------- | -------- | ------------------------------------------------------------ |
  | azure.adls2.oauth2_use_managed_identity | 是       | 指定是否启用托管身份身份验证方法。将值设置为 `true`。         |
  | azure.adls2.oauth2_tenant_id            | 是       | 您要访问的数据的租户 ID。                                     |
  | azure.adls2.oauth2_client_id            | 是       | 托管身份的客户端（应用程序）ID。                              |

- 要选择共享密钥身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.adls2.storage_account" = "<storage_account_name>",
  "azure.adls2.shared_key" = "<storage_account_shared_key>"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                   | 是否必需 | 描述                                                         |
  | --------------------------- | -------- | ------------------------------------------------------------ |
  | azure.adls2.storage_account | 是       | 您的 Data Lake Storage Gen2 存储账户的用户名。               |
  | azure.adls2.shared_key      | 是       | 您的 Data Lake Storage Gen2 存储账户的共享密钥。             |

- 要选择服务主体身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.adls2.oauth2_client_id" = "<service_client_id>",
  "azure.adls2.oauth2_client_secret" = "<service_principal_client_secret>",
  "azure.adls2.oauth2_client_endpoint" = "<service_principal_client_endpoint>"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                          | 是否必需 | 描述                                                         |
  | ---------------------------------- | -------- | ------------------------------------------------------------ |
  | azure.adls2.oauth2_client_id       | 是       | 服务主体的客户端（应用程序）ID。                              |
  | azure.adls2.oauth2_client_secret   | 是       | 创建的新客户端（应用程序）密钥的值。                          |
  | azure.adls2.oauth2_client_endpoint | 是       | 服务主体或应用程序的 OAuth 2.0 令牌端点（v1）。               |

- 要选择 Workload Identity 验证方法，请按以下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.adls2.oauth2_token_file" = "<path_to_token>",
  "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
  "azure.adls2.oauth2_client_id" = "<service_client_id>"
  ```

  以下表格描述了需要在 `StorageCredentialParams` 中配置的参数。

  | **参数**                               | **必需** | **描述**                                              |
  | ------------------------------------- | -------- | ----------------------------------------------------- |
  | azure.adls2.oauth2_token_file         | 是       | Azure Workload Identity Webhook 投射到 Pod 中的 OAuth2 令牌文件的绝对文件路径。 |
  | azure.adls2.oauth2_tenant_id          | 是       | 您要访问数据的租户的 ID。                             |
  | azure.adls2.oauth2_client_id          | 是       | 与 Workload Identity 关联的 Azure AD 应用程序（用户分配的托管身份或应用程序注册）的客户端 ID（应用程序 ID）。 |

###### Azure Data Lake Storage Gen1

如果您选择 Data Lake Storage Gen1 作为 Paimon 集群的存储，请采取以下操作之一：

- 要选择托管服务身份身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.adls1.use_managed_service_identity" = "true"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                                | 是否必需 | 描述                                                         |
  | ---------------------------------------- | -------- | ------------------------------------------------------------ |
  | azure.adls1.use_managed_service_identity | 是       | 指定是否启用托管服务身份身份验证方法。将值设置为 `true`。     |

- 要选择服务主体身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "azure.adls1.oauth2_client_id" = "<application_client_id>",
  "azure.adls1.oauth2_credential" = "<application_client_credential>",
  "azure.adls1.oauth2_endpoint" = "<OAuth_2.0_authorization_endpoint_v2>"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                     | 是否必需 | 描述                                                         |
  | ----------------------------- | -------- | ------------------------------------------------------------ |
  | azure.adls1.oauth2_client_id  | 是       | 服务主体的客户端（应用程序）ID。                              |
  | azure.adls1.oauth2_credential | 是       | 创建的新客户端（应用程序）密钥的值。                          |
  | azure.adls1.oauth2_endpoint   | 是       | 服务主体或应用程序的 OAuth 2.0 令牌端点（v1）。               |

##### Google GCS

如果您选择 Google GCS 作为 Paimon 集群的存储，请采取以下操作之一：

- 要选择基于 VM 的身份验证方法，请按如下方式配置 `StorageCredentialParams`：

```SQL
  "gcp.gcs.use_compute_engine_service_account" = "true"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                                  | 默认值         | 示例值       | 描述                                                         |
  | ------------------------------------------ | ------------- | ------------- | ------------------------------------------------------------ |
  | gcp.gcs.use_compute_engine_service_account | FALSE         | TRUE          | 指定是否直接使用绑定到您的 Compute Engine 的服务账户。         |

- 要选择基于服务账户的身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  ```SQL
  "gcp.gcs.service_account_email" = "<google_service_account_email>",
  "gcp.gcs.service_account_private_key_id" = "<google_service_private_key_id>",
  "gcp.gcs.service_account_private_key" = "<google_service_private_key>"
  ```

  下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

  | 参数                              | 默认值         | 示例值                                                      | 描述                                                         |
  | -------------------------------------- | ------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
  | gcp.gcs.service_account_email          | ""            | "[user@hello.iam.gserviceaccount.com](mailto:user@hello.iam.gserviceaccount.com)" | 在创建服务账户时生成的 JSON 文件中的电子邮件地址。            |
  | gcp.gcs.service_account_private_key_id | ""            | "61d257bd8479547cb3e04f0b9b6b9ca07af3b7ea"                   | 在创建服务账户时生成的 JSON 文件中的私钥 ID。                |
  | gcp.gcs.service_account_private_key    | ""            | "-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n"  | 在创建服务账户时生成的 JSON 文件中的私钥。                   |

- 要选择基于模拟的身份验证方法，请按如下方式配置 `StorageCredentialParams`：

  - 使 VM 实例模拟服务账户：

    ```SQL
    "gcp.gcs.use_compute_engine_service_account" = "true",
    "gcp.gcs.impersonation_service_account" = "<assumed_google_service_account_email>"
    ```

    下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

    | 参数                                  | 默认值         | 示例值       | 描述                                                         |
    | ------------------------------------------ | ------------- | ------------- | ------------------------------------------------------------ |
    | gcp.gcs.use_compute_engine_service_account | FALSE         | TRUE          | 指定是否直接使用绑定到您的 Compute Engine 的服务账户。         |
    | gcp.gcs.impersonation_service_account      | ""            | "hello"       | 您要模拟的服务账户。                                         |

  - 使服务账户（暂时命名为元服务账户）模拟另一个服务账户（暂时命名为数据服务账户）：

    ```SQL
    "gcp.gcs.service_account_email" = "<google_service_account_email>",
    "gcp.gcs.service_account_private_key_id" = "<meta_google_service_account_email>",
    "gcp.gcs.service_account_private_key" = "<meta_google_service_account_email>",
    "gcp.gcs.impersonation_service_account" = "<data_google_service_account_email>"
    ```

    下表描述了您需要在 `StorageCredentialParams` 中配置的参数。

    | 参数                              | 默认值         | 示例值                                                      | 描述                                                         |
    | -------------------------------------- | ------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
    | gcp.gcs.service_account_email          | ""            | "[user@hello.iam.gserviceaccount.com](mailto:user@hello.iam.gserviceaccount.com)" | 在创建元服务账户时生成的 JSON 文件中的电子邮件地址。          |
    | gcp.gcs.service_account_private_key_id | ""            | "61d257bd8479547cb3e04f0b9b6b9ca07af3b7ea"                   | 在创建元服务账户时生成的 JSON 文件中的私钥 ID。              |
    | gcp.gcs.service_account_private_key    | ""            | "-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n"  | 在创建元服务账户时生成的 JSON 文件中的私钥。                 |
    | gcp.gcs.impersonation_service_account  | ""            | "hello"                                                      | 您要模拟的数据服务账户。                                     |

#### MetadataCacheParams（可选）

StarRocks 会缓存 Paimon 元数据并在后台刷新，以下可选属性用于调整该缓存。

| 参数                                     | 默认值   | 说明                                                         |
| ---------------------------------------- | -------- | ------------------------------------------------------------ |
| paimon_meta_cache_ttl_sec                | 86400    | 缓存条目的存活时间，单位为秒。 |
| paimon_table_cache_refresh_interval_sec  | 60       | 同一张表由查询触发的两次刷新之间的最小间隔，单位为秒。当查询读到比上次刷新更新的 Snapshot 时触发，刷新在后台执行，查询不会等待。设置为 `0` 表示只依赖周期性后台刷新。自 v4.2.0 起支持。 |

### 示例

以下示例创建一个名为 `paimon_catalog_fs` 的 Paimon catalog，其元存储类型 `paimon.catalog.type` 设置为 `filesystem`，用于从您的 Paimon 集群查询数据。

#### AWS S3

- 如果您选择基于实例配置文件的身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<s3_paimon_warehouse_path>",
      "aws.s3.use_instance_profile" = "true",
      "aws.s3.endpoint" = "<s3_endpoint>"
  );
  ```

- 如果您选择基于假设角色的身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<s3_paimon_warehouse_path>",
      "aws.s3.use_instance_profile" = "true",
      "aws.s3.iam_role_arn" = "arn:aws:iam::081976408565:role/test_s3_role",
      "aws.s3.endpoint" = "<s3_endpoint>"
  );
  ```

- 如果您选择基于 IAM 用户的身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<s3_paimon_warehouse_path>",
      "aws.s3.use_instance_profile" = "false",
      "aws.s3.access_key" = "<iam_user_access_key>",
      "aws.s3.secret_key" = "<iam_user_secret_key>",
      "aws.s3.endpoint" = "<s3_endpoint>"
  );
  ```

#### 兼容 S3 的存储系统

以 MinIO 为例。运行如下命令：

```SQL
CREATE EXTERNAL CATALOG paimon_catalog_fs
PROPERTIES
(
    "type" = "paimon",
    "paimon.catalog.type" = "filesystem",
    "paimon.catalog.warehouse" = "<paimon_warehouse_path>",
    "aws.s3.enable_ssl" = "true",
    "aws.s3.enable_path_style_access" = "true",
    "aws.s3.endpoint" = "<s3_endpoint>",
    "aws.s3.access_key" = "<iam_user_access_key>",
    "aws.s3.secret_key" = "<iam_user_secret_key>"
);
```

#### Microsoft Azure Storage

##### Azure Blob Storage

- 如果您选择共享密钥身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<blob_paimon_warehouse_path>",
      "azure.blob.storage_account" = "<blob_storage_account_name>",
      "azure.blob.shared_key" = "<blob_storage_account_shared_key>"
  );
  ```

- 如果您选择 SAS 令牌身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<blob_paimon_warehouse_path>",
      "azure.blob.storage_account" = "<blob_storage_account_name>",
      "azure.blob.container" = "<blob_container_name>",
      "azure.blob.sas_token" = "<blob_storage_account_SAS_token>"
  );
  ```

##### Azure Data Lake Storage Gen1

- 如果您选择托管服务身份身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<adls1_paimon_warehouse_path>",
      "azure.adls1.use_managed_service_identity" = "true"
  );
  ```

- 如果您选择服务主体身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<adls1_paimon_warehouse_path>",
      "azure.adls1.oauth2_client_id" = "<application_client_id>",
      "azure.adls1.oauth2_credential" = "<application_client_credential>",
      "azure.adls1.oauth2_endpoint" = "<OAuth_2.0_authorization_endpoint_v2>"
  );
  ```

##### Azure Data Lake Storage Gen2

- 如果您选择托管身份身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<adls2_paimon_warehouse_path>",
      "azure.adls2.oauth2_use_managed_identity" = "true",
      "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
      "azure.adls2.oauth2_client_id" = "<service_client_id>"
  );
  ```

- 如果您选择共享密钥身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<adls2_paimon_warehouse_path>",
      "azure.adls2.storage_account" = "<storage_account_name>",
      "azure.adls2.shared_key" = "<shared_key>"
  );
  ```

- 如果您选择服务主体身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<adls2_paimon_warehouse_path>",
      "azure.adls2.oauth2_client_id" = "<service_client_id>",
      "azure.adls2.oauth2_client_secret" = "<service_principal_client_secret>",
      "azure.adls2.oauth2_client_endpoint" = "<service_principal_client_endpoint>"
  );
  ```

- 如果您选择 Workload Identity 身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<adls2_paimon_warehouse_path>",
      "azure.adls2.oauth2_token_file" = "/var/run/secrets/azure/tokens/azure-identity-token",
      "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
      "azure.adls2.oauth2_client_id" = "<service_client_id>"
  );
  ```

#### Google GCS

- 如果您选择基于 VM 的身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<gcs_paimon_warehouse_path>",
      "gcp.gcs.use_compute_engine_service_account" = "true"
  );
  ```

- 如果您选择基于服务账户的身份验证方法，请运行如下命令：

  ```SQL
  CREATE EXTERNAL CATALOG paimon_catalog_fs
  PROPERTIES
  (
      "type" = "paimon",
      "paimon.catalog.type" = "filesystem",
      "paimon.catalog.warehouse" = "<gcs_paimon_warehouse_path>",
      "gcp.gcs.service_account_email" = "<google_service_account_email>",
      "gcp.gcs.service_account_private_key_id" = "<google_service_private_key_id>",
      "gcp.gcs.service_account_private_key" = "<google_service_private_key>"
  );
  ```

- 如果您选择基于模拟的身份验证方法：

  - 如果您使 VM 实例模拟服务账户，请运行如下命令：

    ```SQL
    CREATE EXTERNAL CATALOG paimon_catalog_fs
    PROPERTIES
    (
        "type" = "paimon",
        "paimon.catalog.type" = "filesystem",
        "paimon.catalog.warehouse" = "<gcs_paimon_warehouse_path>",
        "gcp.gcs.use_compute_engine_service_account" = "true",
        "gcp.gcs.impersonation_service_account" = "<assumed_google_service_account_email>"
    );
    ```

  - 如果您使服务账户模拟另一个服务账户，请运行如下命令：

    ```SQL
    CREATE EXTERNAL CATALOG paimon_catalog_fs
    PROPERTIES
    (
        "type" = "paimon",
        "paimon.catalog.type" = "filesystem",
        "paimon.catalog.warehouse" = "<gcs_paimon_warehouse_path>",
        "gcp.gcs.service_account_email" = "<google_service_account_email>",
        "gcp.gcs.service_account_private_key_id" = "<meta_google_service_account_email>",
        "gcp.gcs.service_account_private_key" = "<meta_google_service_account_email>",
        "gcp.gcs.impersonation_service_account" = "<data_google_service_account_email>"
    );
    ```

## 查看 Paimon catalog

您可以使用 [SHOW CATALOGS](../../sql-reference/sql-statements/Catalog/SHOW_CATALOGS.md) 查询当前 StarRocks 集群中的所有 catalog：

```SQL
SHOW CATALOGS;
```

您还可以使用 [SHOW CREATE CATALOG](../../sql-reference/sql-statements/Catalog/SHOW_CREATE_CATALOG.md) 查询 external catalog 的创建语句。以下示例查询名为 `paimon_catalog_fs` 的 Paimon catalog 的创建语句：

```SQL
SHOW CREATE CATALOG paimon_catalog_fs;
```

## 删除 Paimon catalog

您可以使用 [DROP CATALOG](../../sql-reference/sql-statements/Catalog/DROP_CATALOG.md) 删除 external catalog。

以下示例删除名为 `paimon_catalog_fs` 的 Paimon catalog：

```SQL
DROP Catalog paimon_catalog_fs;
```

## 创建和删除 Paimon 数据库与表

该功能自 v4.2.1 起支持。

以下操作直接创建或删除 Paimon 原生对象。示例使用已有的 `paimon_catalog_fs` catalog，其 warehouse 和存储凭证已配置。

### CREATE DATABASE

#### 语法

```SQL
CREATE DATABASE [IF NOT EXISTS] <catalog_name>.<database_name>;
```

#### 参数

- `catalog_name`：已有的 Paimon catalog 名称。
- `database_name`：要创建的数据库名称。
- `IF NOT EXISTS`：数据库已存在时不报错。

不支持数据库 `PROPERTIES`，数据库使用 catalog 的存储配置。

#### 示例

```SQL
CREATE DATABASE IF NOT EXISTS paimon_catalog_fs.ddl_demo;
```

### CREATE TABLE

#### 语法

```SQL
CREATE TABLE [IF NOT EXISTS] <catalog_name>.<database_name>.<table_name> (
    <column_name> <column_type> [NULL | NOT NULL] [DEFAULT NULL] [COMMENT '<column_comment>']
    [, ...]
)
[ENGINE = paimon]
[PRIMARY KEY (<column_name> [, ...])]
[COMMENT '<table_comment>']
[PARTITION BY (<column_name> [, ...])]
[PROPERTIES ("<key>" = "<value>" [, ...])];
```

#### 参数

- **表名与引擎**：指定已有 Paimon catalog 中的数据库和新表名称。目标为 Paimon catalog 时，可以省略 `ENGINE = paimon`。`IF NOT EXISTS` 会忽略表已存在的错误，但仍会校验表定义和属性。
- **列定义**：支持 BOOLEAN、TINYINT、SMALLINT、INT、BIGINT、FLOAT、DOUBLE、DATE、DATETIME、CHAR、VARCHAR、VARBINARY、精度不超过 38 的 DECIMAL，以及 ARRAY、MAP、STRUCT 和 VARIANT。DATETIME 映射为 Paimon TIMESTAMP(6)。VARIANT 仍受现有读取限制约束。仅支持 `DEFAULT NULL`，主键列不能设置默认值。可以通过 `COMMENT` 设置列注释和表注释。
- **主键**：使用 `PRIMARY KEY (column, ...)` 或 `primary-key` 表属性定义。主键列不必位于表的开头，未显式指定可空性时会在 Paimon schema 中设为非空，不能显式声明为 `NULL`。同时指定两种形式时，解析后的列名及顺序必须一致。
- **分区**：使用 `PARTITION BY (column, ...)` 指定普通分区列，不支持分区表达式和显式分区定义。
- **表属性**：通过 `PROPERTIES` 指定 Paimon 表选项，例如 `bucket` 和 `file.format`。表使用 catalog 配置的 warehouse 和存储凭证，不允许通过表属性覆盖 catalog、存储位置、凭证或 schema。未知选项会被拒绝。部分写入相关的配置错误可能在写入时才报错。暂不支持 `fields.<column>.aggregate-function` 等动态列属性。

#### 示例

创建空的 append-only 分区表：

```SQL
CREATE TABLE IF NOT EXISTS paimon_catalog_fs.ddl_demo.append_demo (
    id BIGINT NOT NULL,
    payload VARCHAR(100) COMMENT 'Payload',
    dt DATE
)
ENGINE = paimon
PARTITION BY (dt)
PROPERTIES (
    "bucket" = "-1",
    "file.format" = "parquet"
);
```

创建主键分区表：

```SQL
CREATE TABLE IF NOT EXISTS paimon_catalog_fs.ddl_demo.pk_demo (
    payload VARCHAR(100),
    id BIGINT,
    dt DATE
)
PRIMARY KEY (id, dt)
PARTITION BY (dt)
PROPERTIES (
    "bucket" = "2",
    "bucket-key" = "id",
    "file.format" = "parquet"
);
```

也可以省略 `PRIMARY KEY (id, dt)` 子句，并在 `PROPERTIES` 中添加 `"primary-key" = "id,dt"`。

#### 限制

- 不支持 `DISTRIBUTED BY`、`ORDER BY`、`ROLLUP`、生成列、聚合列和 `AUTO_INCREMENT`。
- 不支持非 NULL 的列默认值。
- 不支持 `CREATE TABLE LIKE`。

### CREATE TABLE AS SELECT

[CREATE TABLE AS SELECT](../../sql-reference/sql-statements/table_bucket_part_index/CREATE_TABLE_AS_SELECT.md) 从查询推导目标列，创建 Paimon 表，再按 `INSERT INTO` 的规则写入查询结果。需要分区列、主键或表属性时，请在语句中声明。

Paimon CTAS 的目标表必须位于 Paimon Catalog。若目标位于 Unified Catalog，StarRocks 会在建表前报错。

```SQL
CREATE TABLE paimon_catalog.write_db.orders_copy
PROPERTIES ("bucket" = "-1", "file.format" = "parquet")
AS SELECT id, amount FROM paimon_catalog.write_db.orders;
```

建表和发布快照分两步进行。如果建表成功后写入失败，StarRocks 会尝试删除目标表。使用 `IF NOT EXISTS` 时，已有的目标表保持原样。请在显式事务之外执行 Paimon CTAS。

### DROP TABLE

#### 语法

```SQL
DROP TABLE [IF EXISTS] <catalog_name>.<database_name>.<table_name>;
```

`IF EXISTS` 表示表不存在时不报错。此操作删除 Paimon 原生表，不只是移除 StarRocks 中的表引用。

#### 示例

```SQL
DROP TABLE IF EXISTS paimon_catalog_fs.ddl_demo.append_demo;
DROP TABLE IF EXISTS paimon_catalog_fs.ddl_demo.pk_demo;
```

### DROP DATABASE

#### 语法

```SQL
DROP DATABASE [IF EXISTS] <catalog_name>.<database_name> [FORCE];
```

`IF EXISTS` 表示数据库不存在时不报错。数据库必须为空才能删除；`FORCE` 不会启用级联删除。

#### 示例

删除数据库中的表后，再删除数据库：

```SQL
DROP DATABASE IF EXISTS paimon_catalog_fs.ddl_demo;
```

## 向 Paimon 写入数据

该功能自 v4.2.1 起支持。

可以使用 `INSERT INTO ... VALUES` 或 `INSERT INTO ... SELECT` 向 Paimon catalog 中的原生 file-store 表写入数据。Append-only 表支持 `bucket = -1` 或正数固定分桶。主键表要求正数固定分桶和 `deduplicate` 合并引擎。写入已有主键会执行整行 upsert，不是部分列更新。

```sql
CREATE DATABASE IF NOT EXISTS paimon_catalog_fs.ddl_demo;
CREATE TABLE paimon_catalog_fs.ddl_demo.write_demo (
    id INT NOT NULL,
    p VARCHAR(32),
    value VARCHAR(64)
)
PARTITION BY (p)
PROPERTIES ('bucket' = '-1', 'file.format' = 'parquet');

INSERT INTO paimon_catalog_fs.ddl_demo.write_demo VALUES (1, 'a', 'one');
INSERT INTO paimon_catalog_fs.ddl_demo.write_demo PARTITION (p = 'b')
SELECT 2, 'two';
```

支持显式列列表和 `BY NAME`。指定静态分区时，输入中不包含分区列，分区列在原生 schema 中的位置不受限制。省略的可空列填充 NULL，必填列必须提供值。对于配置了 Paimon 原生默认值的列，需要显式提供值，暂不支持省略该列或使用 `DEFAULT`。

`INSERT OVERWRITE` 默认覆盖整张表。指定 `PARTITION` 时仅覆盖该分区。设置 `dynamic_overwrite = true` 且未指定分区时，仅覆盖输入数据涉及的分区。输入为空时，全表或静态分区覆盖会清空目标；动态分区覆盖不会修改数据。

主键表还支持 `UPDATE` 和 `DELETE`：

- `UPDATE <table_name> SET <col> = <expr> [, ...] WHERE <condition>` 更新主键表中满足条件的行（支持 `WITH` CTE）。必须指定 `WHERE` 子句，且不允许更新主键列、分区列、分桶列或 `sequence.field` 列；暂不支持 `FROM` 子句、Unified Catalog 目标、设置了 `deletion-vectors.enabled = true` 或 `rowkind.field` 的表，以及包含精度大于 6 的 `TIMESTAMP` 或 `TIMESTAMP_LTZ` 列的表。
- `DELETE FROM <table_name> [WHERE <condition>]` 删除主键表中满足条件的行。当省略 `WHERE` 子句，或 `WHERE` 子句仅由 `AND` 连接的 `partition_col = literal` 分区等值谓词组成（且未启用 `delete.force-produce-changelog`）时，StarRocks 会直接执行元数据级整表或分区清空；否则写入行级删除记录。暂不支持 `PARTITION (...)`、`USING`、`WITH` 子句，以及设置了 `ignore-delete = true` 的表；此外，对于设置了 `deletion-vectors.enabled = true` 的表，或主键列 / `sequence.field` 包含精度大于 6 的 `TIMESTAMP` 或 `TIMESTAMP_LTZ` 的表，不支持行级 `DELETE`（元数据级整表及分区删除不受影响）。

```sql
UPDATE paimon_catalog_fs.ddl_demo.pk_demo
SET payload = 'updated'
WHERE dt = DATE '2026-10-29' AND id = 1;

DELETE FROM paimon_catalog_fs.ddl_demo.pk_demo
WHERE dt = DATE '2026-10-29' AND id = 2;
```

:::warning

避免在 `PARTITION (...)` 中将表的 NULL 分区保留名用作字符串。Paimon 解析覆盖目标时，会将与 `partition.default-name`（默认为 `__DEFAULT_PARTITION__`）相同的分区值视为 NULL。例如，指定 `PARTITION (p = '__DEFAULT_PARTITION__')` 且输入为零行时，覆盖操作可能清空 NULL 分区。如需覆盖 NULL 分区，请使用 `PARTITION (p = NULL)`。

:::

写入要求使用 Parquet 数据文件，并且 FE/BE 版本一致、BE 安装原生 Paimon writer。写入使用 catalog 的存储凭据。`paimon_reader_mode` 只选择读取方式，不改变写入实现。暂不支持显式事务、部分列更新、主键表动态分桶、跨分区主键更新、data evolution、row tracking、全局索引和外部数据路径。

分区列支持布尔、整数、字符串和日期类型。写入数据行时，StarRocks 会拒绝分区列中的空字符串、纯空白字符串，以及与默认分区保留名相同的字符串。原生 SDK 无法将这些值与 NULL 区分保存。每个 Sink Driver 默认最多管理 64 个活跃的分区/分桶 Writer，原生和 Arrow 分配的内存预算为 256 MiB；超过限制会在发布前使语句失败。可通过表属性 `starrocks.paimon.max-active-writers`（1–4096）和 `starrocks.paimon.max-writer-memory-bytes`（2 MiB–4 GiB，以字节指定）调整限制，同时仍受查询内存限制约束。

FE 发布 Paimon 原生快照后，数据才对读取可见。空输入的 INSERT INTO 不改变数据。如果客户端收到 Paimon 提交结果未知的错误，应先核实本次操作，再决定是否重试：快照可能已经发布，重复追加可能产生重复行。Query Profile 中的 `PaimonOperationId` 和 `PaimonPublicationState` 可用于定位该操作。

## 查看 Paimon 表的 schema

您可以使用以下语法之一查看 Paimon 表的 schema：

- 查看 schema

  ```SQL
  DESC[RIBE] <catalog_name>.<database_name>.<table_name>;
  ```

- 从 CREATE 语句中查看 schema 和位置

  ```SQL
  SHOW CREATE TABLE <catalog_name>.<database_name>.<table_name>;
  ```

## 查询 Paimon 表

1. 使用 [SHOW DATABASES](../../sql-reference/sql-statements/Database/SHOW_DATABASES.md) 查看您的 Paimon 集群中的数据库：

   ```SQL
   SHOW DATABASES FROM <catalog_name>;
   ```

2. 使用 [SET CATALOG](../../sql-reference/sql-statements/Catalog/SET_CATALOG.md) 在当前会话中切换到目标 catalog：

   ```SQL
   SET CATALOG <catalog_name>;
   ```

   然后，使用 [USE](../../sql-reference/sql-statements/Database/USE.md) 指定当前会话中的活动数据库：

   ```SQL
   USE <db_name>;
   ```

   或者，您可以使用 [USE](../../sql-reference/sql-statements/Database/USE.md) 直接指定目标 catalog 中的活动数据库：

   ```SQL
   USE <catalog_name>.<db_name>;
   ```

3. 使用 [SELECT](../../sql-reference/sql-statements/table_bucket_part_index/SELECT/SELECT.md) 查询指定数据库中的目标表：

   ```SQL
   SELECT count(*) FROM <table_name> LIMIT 10;
   ```

### 查询 Paimon 向量索引

StarRocks 支持使用 Paimon 的 Lumina 向量全局索引加速单表向量 Top-N 查询。

#### 使用条件

- **表属性**：Paimon 无主键表（Append-Only），且开启 `'data-evolution.enabled' = 'true'` 和 `'row-tracking.enabled' = 'true'`，查询目标位于 `main` 分支。
- **列类型**：向量列必须为非空的 `ARRAY<FLOAT>`，且数组元素不能为空。
- **索引覆盖**：参与检索的每个向量段必须在所选快照和分区内完整可见。`lumina` 索引类型为 `bruteforce` 或 `diskann`（`rawf32` 编码、不含 tag 扩展），距离度量和向量维度与查询一致。
- **查询语法**：查询向量需为常量，包含显式 `LIMIT`，并按以下方式排序：
  - `APPROX_L2_DISTANCE(...) ASC`
  - `APPROX_COSINE_SIMILARITY(...) DESC`
  - `APPROX_INNER_PRODUCT(...) DESC`

#### 查询示例

```SQL
SELECT id, APPROX_L2_DISTANCE(embedding, CAST([1, 2, 3, 4] AS ARRAY<FLOAT>)) AS distance
FROM documents
ORDER BY distance
LIMIT 10;
```

#### 配合过滤条件查询

支持在 `WHERE` 子句中对**分区列**或**在参与检索的向量段内有完整 BTree 全局索引的列**添加过滤条件，支持比较运算、`IN`、`IS [NOT] NULL` 以及它们的 `AND` 组合：

- 分区过滤会先裁剪目标分区；
- BTree 索引过滤会先缩小候选行范围，再执行向量检索；
- 如果无法精确预过滤，默认可跳过 ANN，使用标量索引或普通扫描。

#### 执行模式与回退

通过会话变量 `paimon_global_index_mode` 控制执行行为：

- `auto`（默认）：部分覆盖时，可以在同一快照中一次读取 BTree 或 ANN 候选行和未覆盖的行范围。只要某个必要的 BTree 预过滤条件未覆盖整个向量段，就补扫整段。零覆盖、补扫量过大、无法安全使用行范围或出现可恢复错误时，可改用普通扫描。
- `distributed`：默认情况下，进入覆盖检查后发现覆盖不完整会报错。不满足索引条件的查询仍可能跳过分布式检索。
- `off` 禁用全局索引裁剪，`local` 由 Paimon 决定是否使用索引。

混合扫描在已覆盖段内使用近似 ANN，最多选取 `LIMIT + OFFSET` 个候选行。合并补扫数据后，仍按原 SQL 过滤、计算距离并执行最终 Top-N。包含未索引行不代表精确召回，结果可能与逐行计算距离得到的 Top-K 不同。

#### 仅检索已建索引的 ANN 段

会话变量 `paimon_ann_indexed_only` 默认为 `false`。只有在允许遗漏新写入等未索引数据时，才在 `auto` 或 `distributed` 模式下对只读 ANN 查询启用它。建议仅对单条语句设置：

```SQL
SELECT /*+ SET_VAR(paimon_ann_indexed_only=true) */ id
FROM documents
ORDER BY APPROX_L2_DISTANCE(embedding, CAST([1, 2, 3, 4] AS ARRAY<FLOAT>))
LIMIT 10;
```

部分覆盖时排除未覆盖段；已确认所选数据没有可检索段时返回空结果。两种情况均产生告警。可在普通 `EXPLAIN` 中查看 `search_scope=ann_indexed_only`、`excluded_row_ids` 和 `incomplete=true`。混合扫描显示 `search_scope=hybrid` 和 `supplemental_row_ids`。这些计数表示 SQL 过滤前的行 ID 数，不是结果行数。

对已识别的 ANN Top-N 查询，缺少索引提供方、无法改写或精确预过滤、覆盖未知、索引执行失败或模式冲突都会报错，不会扩大检索范围。普通标量查询和仅在输出列计算距离的查询不受影响。

### 查看计划扫描的数据量

该功能自 v4.2.1 起支持。

`EXPLAIN VERBOSE` 和 `EXPLAIN COSTS` 会为每个 Paimon 扫描节点显示候选文件指标，普通 `EXPLAIN` 不显示该指标块：

```text
0:PaimonScanNode
   ...
   avgRowSize=2.0
   Paimon Scan Metrics:
     splits=2
     data_files=3
     data_file_bytes=12000000000
     data_file_rows=9000000000
   limit: 10
   cardinality: 10
```

这些指标统计 Paimon 规划器完成分区裁剪、文件裁剪以及规划阶段的 LIMIT 裁剪后选中的 split。
统计使用扫描规划中已加载的文件元数据，与 reader 的选择无关。将文件拆分为多个扫描范围不会重复计算文件数、字节数或行数。
对于全局索引 split，指标统计底层候选文件，尚未应用索引限定的行范围。

| 字段 | 含义 |
| --- | --- |
| `splits` | 拆分扫描范围前，Paimon 输入 split 的数量。 |
| `data_files` | 选中 split 中的数据文件条目数。 |
| `data_file_bytes` | 这些数据文件在存储中的大小总和，单位为字节。 |
| `data_file_rows` | 文件元数据中的记录数总和，尚未进行剩余条件过滤、删除向量过滤或主键合并。 |

空扫描的指标为零。如果任一 split 缺少数据文件元数据（例如某些系统表的 split），三个文件指标均为 `-1`，表示不可用，避免返回零或不完整的总量。扫描规划前不显示该指标块。

`cardinality` 仍表示优化器估算的输出行数，可能受谓词和 `LIMIT` 影响而减少。`data_file_rows` 不会被该输出估算值截断。
字节数统计整个候选数据文件，不包含删除文件或索引文件，也不考虑列投影、页裁剪、缓存命中或提前结束执行。
它反映候选扫描数据量，不表示实际 I/O、输出大小或执行限制。因此，即使 `LIMIT` 很小，仍可能选中很大的文件。

### 查看全局索引决策

该功能自 v4.2.1 起支持。

物理 `EXPLAIN` 会为每个 Paimon 数据扫描显示全局索引配置模式、所选路径和规划结果。
分布式索引成功应用后，`EXPLAIN VERBOSE` 和 `EXPLAIN COSTS` 还会显示索引详情。

```text
0:PaimonScanNode
   Paimon Global Index: mode=auto, path=distributed, result=applied
     index_type=btree, indexed_columns=[id], snapshot_id=5
     shards=3/3, candidate_row_ids=1
```

`shards` 显示已校验和预期的 shard 数。`candidate_row_ids` 是分布式索引返回的去重行 ID 数，取值在剩余谓词过滤之前。
空索引结果也可显示为 `applied`，候选数为零。`Paimon Scan Metrics` 显示候选文件的元数据汇总。

`sdk_managed` 表示 `local` 模式将索引选择交给 Paimon SDK。`skipped` 表示扫描没有发起分布式索引请求。
`auto` 模式下的 `fallback` 表示分布式尝试失败，随后在 SDK 索引求值关闭的情况下完成普通 Paimon split 规划。
详细计划会显示跳过或回退的原因，`TRACE VALUES EXTERNAL` 提供底层错误的更多信息。

## 从 Paimon 导入数据

假设您有一个名为 `olap_tbl` 的 OLAP 表，您可以按如下方式转换和导入数据：

```SQL
INSERT INTO default_catalog.olap_db.olap_tbl SELECT * FROM paimon_table;
```
