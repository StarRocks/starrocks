---
sidebar_position: 40
displayed_sidebar: docs
description: "FE configuration parameters for shared-data clusters, data lake integration, and miscellaneous settings."
sidebar_label: "存算分离、数据湖和其他"
products: [oss, enterprise, cloud, anywhere]
---

# FE 配置 - 存算分离、数据湖和其他

import FEConfigMethod from '../../../_assets/commonMarkdown/FE_config_method.mdx'

import AdminSetFrontendNote from '../../../_assets/commonMarkdown/FE_config_note.mdx'

import StaticFEConfigNote from '../../../_assets/commonMarkdown/StaticFE_config_note.mdx'


<FEConfigMethod />

## 查看 FE 配置项

FE 启动后，您可以在 MySQL 客户端运行 ADMIN SHOW FRONTEND CONFIG 命令查看参数配置。如果要查询特定参数的配置，请运行以下命令：

```SQL
ADMIN SHOW FRONTEND CONFIG [LIKE "pattern"];
```

有关返回字段的详细说明，请参阅 [`ADMIN SHOW CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SHOW_CONFIG.md)。

:::note
您必须具有管理员权限才能运行集群管理相关命令。
:::

## 配置 FE 参数

### 配置 FE 动态参数

您可以使用 [`ADMIN SET FRONTEND CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SET_CONFIG.md) 命令配置或修改 FE 动态参数。

```SQL
ADMIN SET FRONTEND CONFIG ("key" = "value");
```

<AdminSetFrontendNote />

### 配置 FE 静态参数

<StaticFEConfigNote />

---

当前主题包含以下类型的 FE 配置：
- [存算分离](#存算分离)
- [数据湖](#数据湖)
- [其他](#其他)

## 存算分离

### `aws_s3_access_key`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于访问 S3 存储桶的 Access Key ID。
- 引入版本: v3.0

### `aws_s3_endpoint`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于访问 S3 存储桶的 endpoint，例如 `https://s3.us-west-2.amazonaws.com`。
- 引入版本: v3.0

### `aws_s3_external_id`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于跨账户访问 S3 存储桶的 AWS 账户的外部 ID。
- 引入版本: v3.0

### `aws_s3_iam_role_arn`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 对存储数据文件的 S3 存储桶具有权限的 IAM 角色的 ARN。
- 引入版本: v3.0

### `aws_s3_path`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于存储数据的 S3 路径。它由 S3 存储桶的名称和其下的子路径（如果有）组成，例如 `testbucket/subpath`。
- 引入版本: v3.0

### `aws_s3_region`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: S3 存储桶所在的区域，例如 `us-west-2`。
- 引入版本: v3.0

### `aws_s3_secret_key`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于访问 S3 存储桶的 Secret Access Key。
- 引入版本: v3.0

### `aws_s3_use_aws_sdk_default_behavior`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 是否使用 AWS SDK 的默认认证凭据。有效值：true 和 false (默认)。
- 引入版本: v3.0

### `aws_s3_use_instance_profile`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 是否使用实例配置文件和 assumed role 作为访问 S3 的凭证方法。有效值：true 和 false (默认)。
  - 如果您使用基于 IAM 用户（Access Key 和 Secret Key）的凭证访问 S3，则必须将此项指定为 `false`，并指定 `aws_s3_access_key` 和 `aws_s3_secret_key`。
  - 如果您使用实例配置文件访问 S3，则必须将此项指定为 `true`。
  - 如果您使用 assumed role 访问 S3，则必须将此项指定为 `true`，并指定 `aws_s3_iam_role_arn`。
  - 如果您使用外部 AWS 账户，则还必须指定 `aws_s3_external_id`。
- 引入版本: v3.0

### `azure_adls2_endpoint`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: Azure Data Lake Storage Gen2 账户的 endpoint，例如 `https://test.dfs.core.windows.net`。
- 引入版本: v3.4.1

### `azure_adls2_oauth2_client_endpoint`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 Azure Data Lake Storage Gen2 请求的托管标识的 OAuth 2.0 令牌 endpoint。在 v3.5.19、v4.0.12 和 v4.1.2 之前，该配置项名为 `azure_adls2_oauth2_oauth2_client_endpoint`。旧名称仍作为别名保留。
- 引入版本: v3.4.4

### `azure_adls2_oauth2_client_id`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 Azure Data Lake Storage Gen2 请求的托管标识的客户端 ID。
- 引入版本: v3.4.4

### `azure_adls2_oauth2_tenant_id`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 Azure Data Lake Storage Gen2 请求的托管标识的租户 ID。
- 引入版本: v3.4.4

### `azure_adls2_oauth2_token_file`

- 默认值：空字符串
- 类型：String
- 单位：-
- 是否动态：否
- 描述：创建内置 ADLS2 存储卷时，为 Workload Identity 认证指定的联合令牌文件路径。需同时配置 `azure_adls2_oauth2_tenant_id` 和 `azure_adls2_oauth2_client_id`，并将 `azure_adls2_oauth2_use_managed_identity` 保持为 `false`。请在所有 FE 和 CN 上将文件挂载到相同的可读路径。空字符串表示不使用令牌文件认证。修改后需重启 FE。

### `azure_adls2_oauth2_use_managed_identity`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 是否使用托管标识授权 Azure Data Lake Storage Gen2 请求。
- 引入版本: v3.4.4

### `azure_adls2_path`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于存储数据的 Azure Data Lake Storage Gen2 路径。它由文件系统名称和目录名称组成，例如 `testfilesystem/starrocks`。
- 引入版本: v3.4.1

### `azure_adls2_sas_token`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 Azure Data Lake Storage Gen2 请求的共享访问签名 (SAS)。
- 引入版本: v3.4.1

### `azure_adls2_shared_key`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 Azure Data Lake Storage Gen2 请求的共享密钥。
- 引入版本: v3.4.1

### `azure_blob_endpoint`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: Azure Blob Storage 账户的 endpoint，例如 `https://test.blob.core.windows.net`。
- 引入版本: v3.1

### `azure_blob_path`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于存储数据的 Azure Blob Storage 路径。它由存储账户中容器的名称和容器下的子路径（如果有）组成，例如 `testcontainer/subpath`。
- 引入版本: v3.1

### `azure_blob_sas_token`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 Azure Blob Storage 请求的共享访问签名 (SAS)。
- 引入版本: v3.1

### `azure_blob_shared_key`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 Azure Blob Storage 请求的共享密钥。
- 引入版本: v3.1

### `azure_use_native_sdk`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否使用原生 SDK 访问 Azure Blob Storage，从而允许使用托管标识和服务主体进行身份验证。如果此项设置为 `false`，则仅允许使用共享密钥和 SAS Token 进行身份验证。
- 引入版本: v3.4.4

### `s3_use_native_sdk_for_glob`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 对于 S3 及兼容 S3 协议的对象存储（`s3`、`s3a`、`s3n`、`oss`、`cosn`、`ks3`、`obs` 和 `tos`），是否使用原生 AWS S3 SDK 解析 FILES() 表函数中的通配符路径。设置为 `true` 时，通配符前最长的字面前缀会被下推到 S3 `ListObjectsV2`，而不是通过 Hadoop `globStatus` 列举整个父前缀。当前缀下对象很多但匹配项很少时，前者要快得多。设置为 `false` 时回退到 Hadoop `globStatus` 路径。
- 引入版本: v4.1.4

### `cloud_native_hdfs_url`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: HDFS 存储的 URL，例如 `hdfs://127.0.0.1:9000/user/xxx/starrocks/`。
- 引入版本: -

### `cloud_native_meta_port`

- 默认值: 6090
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: FE 云原生元数据服务器 RPC 监听端口。
- 引入版本: -

### `cloud_native_storage_type`

- 默认值: S3
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 您使用的对象存储类型。在存算分离模式下，StarRocks 支持将数据存储在 HDFS、Azure Blob（v3.1.1 起支持）、Azure Data Lake Storage Gen2（v3.4.1 起支持）、Google Storage（带原生 SDK，v3.5.1 起支持）以及与 S3 协议兼容的对象存储系统（如 AWS S3 和 MinIO）中。有效值：`S3`（默认）、`HDFS`、`AZBLOB`、`ADLS2` 和 `GS`。如果您将此参数指定为 `S3`，则必须添加以 `aws_s3` 为前缀的参数。如果您将此参数指定为 `AZBLOB`，则必须添加以 `azure_blob` 为前缀的参数。如果您将此参数指定为 `ADLS2`，则必须添加以 `azure_adls2` 为前缀的参数。如果您将此参数指定为 `GS`，则必须添加以 `gcp_gcs` 为前缀的参数。如果您将此参数指定为 `HDFS`，则只需指定 `cloud_native_hdfs_url`。
- 引入版本: -

### `enable_admin_skip_committed_txn`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用 `ADMIN SKIP COMMITTED TRANSACTION` 语句。值为 `false` 时该语句会被拒绝并报错。这是面向运维的应急通道，用于解除存算分离（lake）表上某个已 `COMMITTED` 但 publish 卡死的事务的阻塞；卡死事务的数据贡献会被丢弃，但分区可见版本仍会通过一次"no-op publish"（写出一份不含该事务数据变更的新元数据文件）正常推进。仅支持 `file_bundling=true` 的 lake 表；仅支持导入和 lake-compaction 类型事务（alter / schema change 暂不支持）。仅在运维需要手动解除卡死事务时打开，使用完毕后请重新关闭，避免被误用。
- 引入版本: -

### `enable_load_volume_from_conf`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 是否允许 StarRocks 使用 FE 配置文件中指定的对象存储相关属性创建内置存储卷。从 v3.4.1 开始，默认值从 `true` 更改为 `false`。
- 引入版本: v3.1.0

### `failpoint_pause_timeout_second`

- 默认值：300
- 类型：Int
- 单位：Seconds
- 是否动态：是
- 描述：failpoint 挂起（pause）模式的兜底超时。通过 `ADMIN ENABLE FAILPOINT ... WITH PAUSE` 挂起的线程，即使一直没有执行 `ADMIN DISABLE FAILPOINT`，也会在该秒数后自动放行，并解除该 failpoint，因此后续线程不会再次被挂起，避免遗漏放行导致节点必须重启才能恢复。小于 1 的取值会被归一为 1。该值同时随挂起请求下发给 BE/CN，因此 FE 与 BE 侧的挂起共用同一个超时。仅用于故障注入测试：FE 需以 `--failpoint` 启动，BE 侧 failpoint 还需使用 `ENABLE_FAULT_INJECTION=ON` 编译的 BE。
- 引入版本：v4.2.0

### `gcp_gcs_impersonation_service_account`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 如果您使用基于模拟的身份验证访问 Google Storage，则要模拟的服务账户。
- 引入版本: v3.5.1

### `gcp_gcs_path`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于存储数据的 Google Cloud 路径。它由 Google Cloud 存储桶的名称和其下的子路径（如果有）组成，例如 `testbucket/subpath`。
- 引入版本: v3.5.1

### `gcp_gcs_service_account_email`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 服务账户创建时生成的 JSON 文件中的电子邮件地址，例如 `user@hello.iam.gserviceaccount.com`。
- 引入版本: v3.5.1

### `gcp_gcs_service_account_private_key`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 服务账户创建时生成的 JSON 文件中的私钥，例如 `-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n`。
- 引入版本: v3.5.1

### `gcp_gcs_service_account_private_key_id`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 服务账户创建时生成的 JSON 文件中的私钥 ID。
- 引入版本: v3.5.1

### `gcp_gcs_use_compute_engine_service_account`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 是否使用绑定到 Compute Engine 的服务账户。
- 引入版本: v3.5.1

### `group_provider`

- 默认值: 空
- 类型: String[]
- 单位: -
- 是否可变: Yes
- 描述: 集群级默认 Group Provider 列表，多个之间用逗号分隔。对使用本地认证的用户生效；从 v4.2 起，未设置自身 `group_provider` 属性的 Security Integration 也会回退到该值，此前版本在这种情况下不会查询任何 Group Provider。参见[认证用户组](../../user_privs/group_provider.md)。
- 引入版本: v3.5

### `group_provider_http_connect_timeout_ms`

- 默认值: 5000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: `group_file_url` 为 `http://` 或 `https://` URL 的 File Group Provider 的连接超时，必须为正数。服务端在该时间内未接受连接时，CREATE 或 ALTER GROUP PROVIDER 语句失败，Group Provider 保持原有配置。若没有上限，一个永不响应的服务端不仅会卡住该语句，还会卡住每台 FE 的日志回放。
- 引入版本: v4.1.7

### `group_provider_http_read_timeout_ms`

- 默认值: 30000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: `group_file_url` 为 `http://` 或 `https://` URL 的 File Group Provider 的读取超时，必须为正数。限制已建立连接的服务端最多可以静默多久，超时后读取失败；失败后的行为见 `group_provider_http_connect_timeout_ms`。
- 引入版本: v4.1.7

### `hdfs_file_system_expire_seconds`

- 默认值: 300
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 由 HdfsFsManager 管理的未使用的缓存 HDFS/ObjectStore FileSystem 的存活时间（秒）。FileSystemExpirationChecker（每 60 秒运行一次）使用此值调用每个 HdfsFs.isExpired(...)；过期时，管理器关闭底层 FileSystem 并将其从缓存中删除。访问器方法（例如 `HdfsFs.getDFSFileSystem`、`getUserName`、`getConfiguration`）更新最后访问时间戳，因此过期基于不活动。较低的值会减少空闲资源占用，但会增加重新打开的开销；较高的值会保持句柄更长时间，并可能消耗更多资源。
- 引入版本: v3.2.0

### `enable_lake_add_index_fast_path`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 存算分离表上的 ADD INDEX 和 DROP INDEX 变更是否走仅修改元数据的快速路径（不创建影子索引）。设置为 `false` 时回退到常规的 Schema Change 路径。该项作为安全开关提供，快速路径是受支持的默认行为。
- 引入版本：v4.2.0

### `lake_autovacuum_grace_period_minutes`

- 默认值: 30
- 类型: Long
- 单位: 分钟
- 是否可变: Yes
- 描述: 存算分离集群中保留历史数据版本的时间范围。在此时间范围内的历史数据版本不会在 Compactions 后通过 AutoVacuum 自动清理。您需要将此值设置得大于最大查询时间，以避免正在运行的查询访问的数据在查询完成之前被删除。从 v3.3.0、v3.2.5 和 v3.1.10 开始，默认值已从 `5` 更改为 `30`。
- 引入版本: v3.1.0

### `lake_autovacuum_max_versions_per_round`

- 默认值: 500
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中增量（分批、可续传）AutoVacuum 的每轮工作量上限：单轮 AutoVacuum 针对一个分区最多可提交并提议的元数据版本数。增量协议恒为开启、无法关闭——legacy 单次遍历路径无法在其之后安全续删（会停在分批轮次留下的链空洞处，漏掉其下的垃圾），因此没有回退。该值仅限制每轮的工作量，从而让积压的大量历史版本在多轮中逐步清理，而不是反复在单次 RPC 中超时。小于 `100` 的取值会被上调为 `100`（每轮预算过小会导致清理积压需要过多轮次）。该参数不改变 tablet 到节点的路由。
- 引入版本: v4.2.0

### `lake_autovacuum_parallel_partitions`

- 默认值: 8
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中可同时进行 AutoVacuum 的分区最大数量。AutoVacuum 是 Compactions 后的垃圾回收。设置为 `0` 或负数将完全禁用 AutoVacuum。
- 引入版本: v3.1.0

### `lake_autovacuum_partition_naptime_seconds`

- 默认值: 180
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 存算分离集群中同一分区两次 AutoVacuum 操作之间的最小间隔。
- 引入版本: v3.1.0

### `lake_autovacuum_stale_partition_threshold`

- 默认值: 12
- 类型: Long
- 单位: 小时
- 是否可变: Yes
- 描述: 如果分区在此时间范围内没有更新（加载、DELETE 或 Compactions），系统将不会对此分区执行 AutoVacuum。
- 引入版本: v3.1.0

### `lake_vacuum_reset_partition_ids`

- 默认值: （空）
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中增量 AutoVacuum 卡死时的恢复手段：以分号分隔的物理分区 ID 列表（格式 `id1;id2`），列出的分区其增量 vacuum 状态将被强制重置。AutoVacuum 守护线程下次处理到列表中的分区时，会丢弃其进行中的 proposal、续跑游标和 tablet 代次（但保留已回收的 retain floor，使新一轮不会重新读取已删除的版本），跳过当前轮，并在下一轮开始一次干净的 pass。每个 ID 只消费一次——守护线程在重置后立即将其从列表中移除——因此卡死的 pass 只被推动一次，而非每轮都重置。该项仅在当前服务的 Leader FE 上生效：`ADMIN SET FRONTEND CONFIG` 会将取值广播到所有 FE，而每个 FE 在成为 Leader 的那一刻会丢弃继承到的取值，因此在 failover 前不久下发的请求会丢失，需要对新 Leader 重新下发。正常运行时请保持为空。
- 引入版本: v4.2.0

### `lake_compaction_allow_partial_success`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 如果此项设置为 `true`，则在存算分离集群中，当子任务之一成功时，系统将认为 Compaction 操作成功。
- 引入版本: v3.5.2

### `lake_compaction_admission_mode`

- 默认值: `NORMAL`
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 控制新的存算分离 Compaction 作业是否可以调度。有效值为 `NORMAL` 和 `ALLOWLIST`（区分大小写）。`NORMAL` 忽略 `lake_compaction_allow_table_ids`，保持原有调度行为；`ALLOWLIST` 仅允许名单中的表。非法模式会阻止新作业并输出日志警告。配置刷新后生效，无需重启，不取消或等待已运行的作业。两种模式下，原有黑名单和任务数量限制均有效，手动 Compaction 也受此策略限制。
- 引入版本: v4.2.1

### `lake_compaction_allow_table_ids`

- 默认值: ""
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 分号分隔的正整数**表 ID**，例如 `12345;98765`。仅在 `ALLOWLIST` 模式下生效，空名单不放行任何表。不支持分区 ID 或 `*`。表 ID 放行该表所有物理分区，包括未来新增的分区。非法名单在 `ALLOWLIST` 模式下阻止新作业并输出警告，但不影响 `NORMAL` 模式。`lake_compaction_disable_ids` 的表级或分区级黑名单优先，`lake_compaction_max_tasks = 0` 仍禁止所有新作业。配置刷新后生效，无需重启。
- 引入版本: v4.2.1

用于 replication 迁移时，先保持 `lake_compaction_max_tasks = 0`，清空白名单并切换到 `ALLOWLIST`；开始 replication 前等待已有 Compaction 作业结束。确认模式生效后，再恢复非零任务上限。名单由用户手动维护，无需修改迁移工具，也不自动维护。

仅在整张表的**所有** replication 事务均达到 **VISIBLE**、数据校验完成且没有排队、重试或后续 replication 时加白。一旦交接给目标写入或 Compaction，不得再次对该表启动 replication；如需重新迁移，必须 drop 并重建目标表。移出白名单不能恢复迁移资格。这是使用流程约束：白名单不提供 replication 与 Compaction 的事务互斥，也不实现永久禁止 replication 的状态。

使用 `ADMIN SET FRONTEND CONFIG` 动态更新即可生效，无需逐台修改在线 FE 的配置文件；SQL 修改会转发到在线 FE。为保证重启和 Leader 切换后仍有效，在支持的环境中使用 `WITH PERSISTENT` 持久化两个参数；容器部署则通过部署平台保存配置。离线或新增 FE 在具备成为 Leader 的条件前，也应配置相同的值。

### `lake_compaction_disable_ids`

- 默认值: ""
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 在存算分离模式下禁用 Compaction 的表或分区列表。格式为 `tableId1;partitionId2`，以分号分隔，例如 `12345;98765`。
- 引入版本: v3.4.5, v3.5.0

### `lake_compaction_history_size`

- 默认值: 20
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 在存算分离集群中，Leader FE 内存中保留的最近成功 Compaction 任务记录数。您可以使用 `SHOW PROC '/compactions'` 命令查看最近成功的 Compaction 任务记录。请注意，Compaction 历史记录存储在 FE 进程内存中，如果 FE 进程重启，它将丢失。
- 引入版本: v3.1.0

### `lake_compaction_max_parallel_default`

- 默认值: 5（v4.2.0 及更早版本：3）
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 当建表时未指定 `lake_compaction_max_parallel` 表属性时，每个 tablet 的默认最大并行 Compaction 子任务数。`0` 表示禁用并行 Compaction。此配置作为表属性 `lake_compaction_max_parallel` 的默认值。自 v4.2.1 起，默认值由 `3` 改为 `5`。

### `lake_compaction_max_tasks`

- 默认值: -1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中允许的最大并发 Compaction 任务数。将此项设置为 `-1` 表示以自适应方式计算并发任务数。将此值设置为 `0` 将禁用 Compaction。
- 引入版本: v3.1.0

### `lake_compaction_score_selector_min_score`

- 默认值: 10.0
- 类型: Double
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中自动 Compaction 的 Compaction Score 阈值。自动 Compaction 要求分区的分数大于 `0` 且大于或等于此阈值。即使此参数设置为 `0`，分数为 `0` 的分区也会被跳过。手动 Compaction 等优先级请求不受这些分数条件限制。
- 引入版本: v3.1.0

### `lake_compaction_score_upper_bound`

- 默认值: 2000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中分区的 Compaction Score 上限。`0` 表示无上限。此项仅在 `lake_enable_ingest_slowdown` 设置为 `true` 时生效。当分区的 Compaction Score 超过此上限时，传入的加载任务将被拒绝。从 v3.3.6 开始，默认值从 `0` 更改为 `2000`。
- 引入版本: v3.2.0

### `lake_compaction_interval_ms_on_success`

- 默认值：10000
- 类型：Long
- 单位：毫秒
- 是否动态：是
- 描述：存算分离集群某个分区 Compaction 成功后，间隔多少时间，对这个分区发起下一次 Compaction。别名为 `lake_min_compaction_interval_ms_on_success`。
- 引入版本：v3.2.0

### `lake_enable_balance_tablets_between_workers`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 在存算分离集群中，云原生表 tablet 迁移期间是否平衡计算节点之间的 tablet 数量。`true` 表示在计算节点之间平衡 tablet，`false` 表示禁用此功能。
- 引入版本: v3.3.4

### `lake_enable_ingest_slowdown`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在存算分离集群中启用数据摄取减速。当数据摄取减速启用时，如果分区的 Compaction Score 超过 `lake_ingest_slowdown_threshold`，则该分区上的加载任务将受到限制。此配置仅在 `run_mode` 设置为 `shared_data` 时生效。从 v3.3.6 开始，默认值从 `false` 更改为 `true`。
- 引入版本: v3.2.0

### `lake_ingest_slowdown_threshold`

- 默认值: 100
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 触发存算分离集群中数据摄取减速的 Compaction Score 阈值。数据摄取减速仅在 `lake_enable_ingest_slowdown` 设置为 `true` 时生效。Tablet 分裂也使用该阈值，且不受 `lake_enable_ingest_slowdown` 影响：如果分区中只有部分 Tablet 分裂，并且分区的 Compaction Score 超过该阈值，则不会立即取消该分区正在运行的 Compaction，而是等待其完成；如果分裂只剩该 Compaction 需要等待，且超过 10 分钟仍未完成，则取消该 Compaction。
- 引入版本: v3.2.0

### `publish_version_max_threads`

- 默认值: 512
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中版本发布任务的最大线程数。自 v4.0.5 和 v4.1.0 起，该参数由 `lake_publish_version_max_threads` 更名为 `publish_version_max_threads`。旧参数名仍可作为别名使用。
- 引入版本: v3.2.0

### `lake_publish_version_timeout_ms`

- 默认值: 60000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 存算分离集群中事务版本发布（Publish Version）RPC 的超时时间。该值同时限定 FE 等待计算节点响应的时长和计算节点执行发布任务的截止时间，两者始终保持一致。如果单个事务发布的 tablet 数量很多，发布确实需要更长时间，并因此出现发布超时导致事务失败，可以调大该值。
- 引入版本: v4.1.8

### `slow_publish_partition_log_threshold_ms`

- 默认值: 3000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 该阈值用于控制 `PublishVersionDaemon` 在分区发布耗时超过此值时，以 WARN 级别打印各阶段耗时明细（`executor_queue` + `db_lock_wait` + `fe_prep` + `rpc`）。在线上集群排查发布延迟时，可调小该值以捕获亚秒级抖动；可调大该值以屏蔽常规的、可接受的慢发布。在默认值下行为无变化。
- 引入版本: v4.1.2

### `meta_sync_force_delete_shard_meta`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否允许直接删除存算分离集群的元数据，绕过清理远程存储文件。建议仅在存在大量待清理分片，导致 FE JVM 内存压力过大时才将此项设置为 `true`。请注意，启用此功能后，属于分片或 tablet 的数据文件无法自动清理。
- 引入版本: v3.2.10, v3.3.3

### `run_mode`

- 默认值: `shared_nothing`
- 类型: String
- 单位: -
- 是否可变: No
- 描述: StarRocks 集群的运行模式。有效值：`shared_data` 和 `shared_nothing`（默认）。
  - `shared_data` 表示以存算分离模式运行 StarRocks。
  - `shared_nothing` 表示以共享无数据模式运行 StarRocks。

  > **CAUTION**
  >
  > - StarRocks 集群不能同时采用 `shared_data` 和 `shared_nothing` 模式。不支持混合部署。
  > - 集群部署后，请勿更改 `run_mode`。否则，集群将无法重启。不支持从共享无数据集群转换为存算分离集群，反之亦然。

- 引入版本: -

### `shard_group_clean_threshold_sec`

- 默认值: 3600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: FE 清理存算分离集群中未使用的 tablet 和 shard 组的时间。在此阈值内创建的 tablet 和 shard 组将不会被清理。
- 引入版本: -

### `star_mgr_meta_sync_interval_sec`

- 默认值: 600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: FE 在存算分离集群中与 StarMgr 进行周期性元数据同步的间隔。
- 引入版本: -

### `starmgr_grpc_server_max_worker_threads`

- 默认值: 1024
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE starmgr 模块中 gRPC 服务端处理请求的最大线程数。线程池常驻线程数与 CPU 核数相同，只有当所有线程都在忙时才会创建新线程，新增的线程空闲 60 秒后自动退出。忙碌的线程数达到该上限后，新的请求会进入队列等待。有效值为大于等于 1 的整数，`fe.conf` 和 `ADMIN SET FRONTEND CONFIG` 都会拒绝 0 或负数。
- 引入版本: v4.0.0, v3.5.8

### `starmgr_grpc_timeout_seconds`

- 默认值: 5
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述:
- 引入版本: -

### `starmgr_grpc_client_enable_http_proxy`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 存算分离集群中，FE 内的 StarMgr 向 CN 发起的 gRPC 连接，以及 FE 向 StarMgr 发起的 gRPC 连接，是否经过 HTTP 代理。FE 从 JVM 代理设置（例如 `-Dhttps.proxyHost`）获取代理，而不是直接读取 `http_proxy` 或 `https_proxy` 环境变量。默认值 `false` 表示这些连接忽略 JVM 代理设置，直接建立连接，因此为 FE 其他对外访问配置的代理不会转发集群节点之间的流量。仅当这些连接必须经过代理时才需要设为 `true`，即沿用早期版本的行为。该项不影响 FE 的其他对外访问。FE 仅在启动时读取该项，修改后需重启 FE 才能生效。CN 侧的对应配置参见 BE 参数 `starlet_grpc_client_enable_http_proxy`。
- 引入版本: v4.2.1

### `star_client_get_shard_info_batch_size`

- 默认值: 1024
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 存算分离集群中，FE 需要一次性确定大量 tablet 所在的计算节点时（例如为大表规划查询或导入、AutoVacuum 清理分区、FE 删除 tablet），单次向 StarMgr 查询的 tablet 数量上限。超出该数量时，FE 会将查询拆分为多次请求依次发送，每次最多包含该数量的 tablet。StarMgr 处理每次请求时都持有 tablet 元数据锁，期间 StarMgr 的元数据变更以及 Follower FE 上的 StarMgr 元数据回放都会被阻塞。如果一次请求就查询大表的全部 tablet，阻塞可能长达数秒。调小该值可以缩短每次阻塞的时间，代价是请求次数增加。小于 `1` 的值按 `1` 处理。
- 引入版本: v4.1.8

### `lake_scheduler_enable_colocate_group_sample`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: Tablet 调度器是否通过抽样 Tablet 来估算大型 Colocate Group 的副本分布，而不是扫描该 Group 中的全部 Tablet。调度一个属于 Colocate Group 的 Tablet 时，调度器需要在整个 Group 上构建各 Compute Node 的副本直方图，以决定新副本的落点。对于包含数万个 Tablet 的 Group，这次全量扫描会成为调度开销的主要来源，而健康的 Colocate Group 本身分布均匀，其中每个 Tablet 给出的信号都相同。当该配置项设置为 `true` 时，对于 Tablet 数超过 `lake_scheduler_colocate_group_sample_threshold` 的 Group，调度器改为随机抽取 `lake_scheduler_colocate_group_sample_size` 个 Tablet，并将抽样得到的各 Compute Node 计数按 Group 实际大小等比放大。健康且已完全放置的 Colocate Group，其全部 Tablet 位于相同的 Compute Node 上，因此抽样结果与真实分布完全一致；正在均衡中的 Group 会引入有界误差，最坏情况下只会产生次优（而非非法）的放置，后续由后台 Tablet 均衡流程修正。抽样仅适用于 Colocate Group。设置为 `false` 表示始终扫描全部 Tablet。
- 引入版本: v4.1.5

### `lake_scheduler_colocate_group_sample_threshold`

- 默认值: 256
- 类型: Int
- 单位: 个
- 是否可变: Yes
- 描述: Colocate Group 的 Tablet 数超过该值后才会被抽样。Tablet 数不超过该值的 Group 始终全量扫描，因为此时全量扫描本身开销很低，抽样只会额外引入误差。该配置项仅在 `lake_scheduler_enable_colocate_group_sample` 设置为 `true` 时生效。
- 引入版本: v4.1.5

### `lake_scheduler_colocate_group_sample_size`

- 默认值: 128
- 类型: Int
- 单位: 个
- 是否可变: Yes
- 描述: 当 Colocate Group 的 Tablet 数超过 `lake_scheduler_colocate_group_sample_threshold` 时，抽样的 Tablet 数量。抽样数越大，对分布倾斜（正在均衡中）的 Group 估算误差越小，但每次调度决策的开销也越高，即以调度延迟换取放置精度。该值应明显小于 `lake_scheduler_colocate_group_sample_threshold`，否则抽样相比全量扫描节省有限。该配置项仅在 `lake_scheduler_enable_colocate_group_sample` 设置为 `true` 时生效。
- 引入版本: v4.1.5

### `lake_scheduler_colocate_group_sample_empty_fallback_percent`

- 默认值: 40
- 类型: Int
- 单位: 百分比
- 是否可变: Yes
- 描述: Colocate Group 抽样的密度保护阈值，以允许的最大空采样百分比表示。如果某个被抽中的 Tablet 在候选 Compute Node 上没有副本（尚未放置，或不在该 Compute Node 上），则该次采样为空采样。当空采样占比超过该百分比时，说明该 Group 放置过于稀疏，抽样结果无法代表其真实分布（Group 正在从空状态批量填充时即为此种情况），调度器会丢弃本次抽样并回退到全量扫描。换言之，只有当至少 (100 - 该值)% 的抽样 Tablet 已放置在候选 Compute Node 上时，抽样结果才被采信，因此该值越小越保守，要求 Group 更稠密才允许抽样。稳定且已完全放置的 Group 空采样比例接近 0%，无论该值为多少都会走抽样快路径，因此该配置项只影响批量填充的过渡阶段。设置为 `100` 表示永不回退。该配置项仅在 `lake_scheduler_enable_colocate_group_sample` 设置为 `true` 时生效。
- 引入版本: v4.1.5

### `lake_enable_incremental_shard_replica_journal`

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：是
- 描述：StarMgr 是否将仅涉及副本的 Tablet 变更以副本增量的形式记入元数据日志，而非记录完整的 Tablet 快照。否则，新增、删除或变更单个副本都会重新序列化整条 Tablet 元数据，包括文件路径、存储凭证、属性以及全部副本，其中约 95% 的内容描述的是任何副本操作都不会改变的状态。在 Tablet 调度频繁的集群中，这些快照会成为元数据日志的主要来源。所有提供该配置项的 FE 在回放时都能识别该增量日志条目，该配置项仅约束写入方。因此，应先部署提供该配置项的版本并保持其为 `false`，使集群具备回放该条目的能力，之后再将其设置为 `true`。当集群中仍有 FE 运行较早版本时，请勿启用：此类 FE 会跳过所有副本更新（而非单条），并在不报错的情况下将由此产生的元数据分歧写入自身的 Checkpoint。如需回退，请先将该项设置为 `false`，强制触发一次元数据 Checkpoint 以使镜像吸收已写入的日志条目，然后再降级版本，因为将该项设置为 `false` 并不会撤销日志中已有的条目。仅 Leader FE 上的取值生效。运行时修改是安全的，因为同时包含两种条目的日志可以被正确回放。
- 引入版本：v4.2.0

### `lake_enable_light_weight_tablet_creation`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 新建的存算分离表是否默认开启轻量 Tablet 创建。建表时未指定表属性 `light_weight_tablet_creation` 时，以该配置项作为该属性的值。开启轻量 Tablet 创建后，为新分区、Schema Change 和 Rollup 创建 Tablet 时不再向对象存储写入初始的 Tablet 元数据，元数据在首次需要时从 FE 获取。
- 引入版本: v4.2.0

### `lake_enable_worker_shard_reverse_index`

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：StarMgr 是否维护 Compute Node 到 Tablet 的反向索引。否则，重新调度已重启 Compute Node 上的 Tablet，以及校验 Compute Node 每次心跳上报的副本，都需要扫描完整的 Tablet 映射并逐个判断该 Tablet 在该 Compute Node 上是否存在副本，对每个 Compute Node 的开销与集群 Tablet 总数成正比。启用该索引后，开销仅与该 Compute Node 自身的 Tablet 数量相关。该索引属于派生状态：在加载元数据镜像时根据 Tablet 映射重建，此后在同一把锁的保护下维护；当该项为 `false` 时既不构建也不占用内存，因此保持关闭不会带来额外开销。StarMgr 仅在加载元数据镜像时读取该项一次，因此修改后需重启 FE 才会生效。
- 引入版本：v4.2.0

### `lake_online_rewrite_partition_retry_timeout_second`

- 默认值: 600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 存算分离模式下 Range 分布表的在线数据重写在某个分区的重写 `INSERT` 失败后，持续重试该分区的时长上限，超过该时长才取消整个作业。在线数据重写（Range 排序键 Schema Change、Range Rollup、物化视图排序键重写）按 Alter 调度周期逐个分区重建数据，因此某个 Compute Node 在 `INSERT` 执行期间重启或崩溃时，只会导致该分区失败。在该时长内，作业只会在后续调度周期重跑失败的那个分区，并保留已经重写完成的所有分区；该时长耗尽后，作业被取消并报告最后一次重写错误。该时长只会被该分区自身失败的重试尝试消耗：每次失败按「该次尝试实际运行的时长 + 一个 `alter_scheduler_interval_millisecond`」计入，一旦某次尝试的计入使其达到该时长，作业立即取消。每个分区至少会获得一次重试，即使单次尝试的开销已超过整个时长——否则一个本就需要运行更久的重写会在首次瞬时故障时即被取消。分区因等待而非失败所消耗的时间——例如没有可用的 Compute Node 执行重写，或重写已 `COMMITTED` 但仍在等待 publish——不会消耗该时长，作业处理其他分区所花的时间同样不会；此类等待由 `alter_table_timeout_second` 限制。该值应大于 Compute Node 恢复可用所需的时间，同时应远小于 `alter_table_timeout_second`，因为在线数据重写运行期间该表的 Compaction 会被推迟。设置为 `0` 表示首次失败即取消作业。
- 引入版本: v4.2.0

## 数据湖

### `files_enable_insert_push_down_column_type`

- 默认值: true
- 别名: `files_enable_insert_push_down_schema`
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 启用后，StarRocks 会将目标表的列类型下推到 `files()` 表函数，用于 `INSERT INTO target_table SELECT ... FROM files()` 操作。仅对 files 推断出的已有列进行类型重写，不添加或删除列。复杂类型会跳过。这可减少由文件类型推断不准确引起的类型不匹配错误。如需完整的 schema 下推（列名和类型），请使用 INSERT 属性 `enable_push_down_schema`。
- 引入版本: v3.4.0, v3.5.0

### `hdfs_read_buffer_size_kb`

- 默认值: 8192
- 类型: Int
- 单位: 千字节
- 是否可变: Yes
- 描述: HDFS 读取缓冲区的大小（以千字节为单位）。StarRocks 将此值转换为字节（`<< 10`），并用它来初始化 `HdfsFsManager` 中的 HDFS 读取缓冲区，并在不使用 broker 访问时填充发送给 BE 任务的 thrift 字段 `hdfs_read_buffer_size_kb`（例如 `TBrokerScanRangeParams`、`TDownloadReq`）。增加 `hdfs_read_buffer_size_kb` 可以提高顺序读取吞吐量并减少系统调用开销，但代价是每个流的内存使用量更高；减小它会减少内存占用，但可能会降低 I/O 效率。调整时请考虑工作负载（许多小流与少数大型顺序读取）。
- 引入版本: v3.2.0

### `hdfs_write_buffer_size_kb`

- 默认值: 1024
- 类型: Int
- 单位: 千字节
- 是否可变: Yes
- 描述: 设置用于直接写入 HDFS 或对象存储时（不使用 broker）的 HDFS 写入缓冲区大小（以 KB 为单位）。FE 将此值转换为字节（`<< 10`），并初始化 HdfsFsManager 中的本地写入缓冲区，并在 Thrift 请求中传播（例如 TUploadReq、TExportSink、sink options），以便后端/代理使用相同的缓冲区大小。增加此值可以提高大型顺序写入的吞吐量，但代价是每个写入器占用更多内存；减小此值可以减少每个流的内存使用量，并可能降低小型写入的延迟。与 `hdfs_read_buffer_size_kb` 一起调整，并考虑可用内存和并发写入器。
- 引入版本: v3.2.0

### `lake_enable_drop_tablet_cache`

- 默认值：`true`
- 类型：Boolean
- 单位：-
- 是否动态：是
- 描述：shared-data 模式下，在实际数据被删除前，清理 BE/CN 上的缓存。
- 引入版本：v4.0

### `lake_batch_publish_max_version_num`

- 默认值: 10
- 类型: Int
- 单位: 计数
- 是否可变: Yes
- 描述: 设置在为 lake（云原生）表构建发布批次时，可能分组的连续事务版本的上限。该值传递给事务图批处理例程（参见 getReadyToPublishTxnListBatch），用于限定 TransactionStateBatch 的候选范围大小。较大的值可以通过批处理更多提交来提高发布吞吐量，但会增加原子发布的范围（更长的可见性延迟和更大的回滚表面），并且批次可能在达到该上限之前结束。批次会在 Replication 事务或 DELETE 事务（这类事务单独发布）之前结束；当 `lake_enable_batch_publish_multi_table` 为 `false` 时，也会在写入多张表的事务之前结束。此外，当某个分区的版本不连续（例如 Schema Change 占用了一个版本）或其已导入的物化索引发生变化时，以及在表已被删除的事务之前，批次也会结束。当 `lake_enable_batch_publish_retry_freeze` 为 `true` 时，重试的批次只包含上一次尝试中的事务。根据工作负载和可见性/延迟要求进行调整。
- 引入版本: v3.2.0

### `lake_batch_publish_min_version_num`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 已废弃。自 v4.2.1 起，设置后不生效。保留该参数只是为了让 **fe.conf** 中已有的配置以及针对该参数的 `ADMIN SET FRONTEND CONFIG` 语句不会报错。存算分离模式下，批量发布每一轮都会从每个无需再等待其他事务的已提交事务开始组成批次，不论批次大小都会发布，每个批次最多包含 `lake_batch_publish_max_version_num` 个事务。此前，该参数指定一个批次至少包含的事务数，事务数不足的批次在当轮不发布。如果某个批次始终达不到这一数量（例如某张表最后几次导入之后再没有新的导入，或者导入排在一个同时写入多张表的事务之后），该批次每一轮都会被跳过，其中已提交的事务一直不可见，后续写入这些表的导入也只能排队等待。
- 引入版本: v3.2.0

### `lake_publish_version_retry_interval_ms`

- 默认值: 1000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 存算分离（lake）模式下，PublishVersionDaemon 重试上次发布失败的分区之前的最小间隔。单事务发布路径和批量发布路径均适用。只有真正失败的分区才会等待：首次尝试即成功发布的分区不会被延迟，仅在等待前序版本可见的分区不算作失败。增大该值可以降低发布持续失败时 leader 和对象存储的负载，但问题恢复后的追赶速度也会变慢。设置为 `0` 表示每个守护线程周期都重试，即退避机制引入之前的行为。负值按 `0` 处理。
- 引入版本: v4.2.0

### `lake_enable_batch_publish_version`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 启用后，PublishVersionDaemon 会为同一个 Lake（存算分离）表/分区批处理就绪事务，并将其版本一起发布，而不是为每个事务单独发布。在 RunMode shared-data 中，守护进程调用 getReadyPublishTransactionsBatch() 并使用 publishVersionForLakeTableBatch(...) 执行分组发布操作（减少 RPC 并提高吞吐量）。禁用时，守护进程回退到通过 publishVersionForLakeTable(...) 进行的逐事务发布。实现通过内部集合协调进行中的工作，以避免在切换开关时重复发布，并且受 `publish_version_max_threads` 的线程池大小影响。
- 引入版本: v3.2.0

### `lake_enable_batch_publish_multi_table`

- 默认值: true（v4.2.0 及更早版本：false）
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否允许批量发布（Batch Publish）将连续的多表事务合并为一次发布操作。该功能适用于以较高频率提交小型原子多表事务的负载（例如同时写入多张表的 CDC 数据管道）。在此类负载下，逐事务发布会在共享表的依赖链上串行执行，从而显著增加事务从提交到可见的延迟。仅当 `lake_enable_batch_publish_version` 为 `true` 时生效。从 v4.2.1 开始，默认值从 `false` 更改为 `true`。v4.1.5 之前版本的 FE 不支持该功能，回放多表事务批次时只会应用其中第一张表的 Visible Log。因此，从这类版本升级时，请在每个已升级 FE 节点的 **fe.conf** 中将此参数设为 `false`，直到所有 FE 节点升级完成：升级期间一旦发生 Leader 切换，已升级的 FE 节点可能成为 Leader，而其余 FE 节点仍在运行旧版本。将集群降级到这类版本时，请先将此参数设为 `false`，等待修改之前提交的事务全部变为可见，再创建元数据快照。
- 引入版本: v4.1.5

### `lake_enable_batch_publish_retry_freeze`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 存算分离表的批量发布（Batch Publish）没有完成时，重试是否只包含上一次尝试中的事务，只包含一个事务的批次同样适用，这样重试不会把之后提交的事务加进来。不开启时，重试会重新攒批，把这些事务也加进来，各分区的新版本号随之改变，上一次尝试在旧版本号上已经完成的工作也就无法复用。设为 `false` 可恢复原来的攒批方式，从下一轮发布起生效。仅当 `lake_enable_batch_publish_version` 为 `true` 时生效。
- 引入版本: v4.2.1

### `lake_enable_tablet_creation_optimization`

- 默认值: false
- 类型: boolean
- 单位: -
- 是否可变: Yes
- 描述: 已废弃，设置后不生效。保留该参数只是为了让 **fe.conf** 中已有的配置以及针对该参数的 `ADMIN SET FRONTEND CONFIG` 语句不会报错。存算分离模式下，云原生表或物化视图在创建分区时如何写入初始 tablet 元数据，仅由表属性 `file_bundling` 决定：开启 `file_bundling` 时，同一物理分区下的所有 tablet 共用一份 tablet 元数据（Range 分布的表除外，这类表的每个 tablet 都有各自的键范围）；未开启时，每个 tablet 各写一份。rollup 和 schema 变更作业始终为每个 tablet 单独写入元数据。如果开启了表属性 `light_weight_tablet_creation`，以上两种情况在创建时都不写入初始 tablet 元数据。此前，开启该参数后，未开启 `file_bundling` 的表也会使用共享的 tablet 元数据，这类表上的 rollup 或 schema 变更作业可能覆盖同一分区中原有索引的 tablet 元数据。该参数开启期间创建的分区仍可正常读取。
- 引入版本: v3.3.1, v3.4.0, v3.5.0

### `lake_create_tablet_max_retries`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 存算分离模式下建表时 create tablet 任务失败后的最大重试次数。当 CN 不可达或宕机时，失败的任务会在其他存活的 CN 上重试。仅发送阶段的失败（RPC 错误、节点宕机）会触发重试；CN 返回的错误和超时不会重试。设置为 `0` 可禁用重试。
- 引入版本: v4.1

### `lake_use_combined_txn_log`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 当此项设置为 `true` 时，系统允许 Lake 表使用组合事务日志路径进行相关事务。仅适用于存算分离集群。
- 引入版本: v3.3.7, v3.4.0, v3.5.0

### `lake_vector_index_build_warehouse`

- 默认值：`default_warehouse`
- 类型：String
- 单位：-
- 是否动态：是
- 描述：存算分离集群中用于执行异步向量索引构建任务的 Warehouse。将该配置设置为非默认 Warehouse 名称，可以隔离向量索引构建与查询、导入负载。如果配置为 `default_warehouse`、空值，或指定的 Warehouse 不存在或不可用，StarRocks 会使用表记录的后台 Warehouse，最后回退到默认 Warehouse。
- 引入版本：v4.2.0

### `lake_vi_build_load_tail_delay_ms`

- 默认值：300000
- 类型：Long
- 单位：毫秒
- 是否动态：是
- 描述：存算分离模式下，若某个 tablet 的最新 pending 版本是纯导入（没有未构建的 compaction 产物），调度 async 向量索引构建前等待的时长。延迟窗口内若有新的 compaction 到来，其版本会和 load tail 一起构建；而 compaction 产物本身总是立即派发。仅对声明了 async 向量索引的表生效。
- 引入版本：v4.2.0

### `lake_repair_metadata_fetch_max_version_batch_size`

- 默认值：160
- 类型：Long
- 单位：-
- 是否动态：是
- 描述：存算分离集群中，Tablet 修复时获取 Tablet 元数据的版本扫描最大批次大小。批次大小从 5 开始，每次翻倍增长，直到达到此最大值。较大的值允许单次批量获取更多版本，通过跨版本文件存在性缓存提高修复效率。如果设置的值小于 5，运行时会自动调整为 5。
- 引入版本：v3.5.16, v4.0.9

### `enable_iceberg_commit_queue`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否为 Iceberg 表启用提交队列以避免并发提交冲突。Iceberg 使用乐观并发控制 (OCC) 进行元数据提交。当多个线程同时提交到同一表时，可能会发生冲突，并出现诸如“无法提交：基元数据位置与当前表元数据位置不同”之类的错误。启用后，每个 Iceberg 表都有自己的单线程执行器用于提交操作，确保对同一表的提交是序列化的，并防止 OCC 冲突。不同的表可以并发提交，从而保持整体吞吐量。这是一项系统级优化，旨在提高可靠性，应默认启用。如果禁用，并发提交可能会因乐观锁定冲突而失败。
- 引入版本: v4.1.0

### `iceberg_commit_queue_timeout_seconds`

- 默认值: 300
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 等待 Iceberg 提交操作完成的超时时间（秒）。当使用提交队列 (`enable_iceberg_commit_queue=true`) 时，每个提交操作必须在此超时时间内完成。如果提交时间超过此超时，它将被取消并引发错误。影响提交时间的因素包括：正在提交的数据文件数量、表的元数据大小、底层存储（例如 S3、HDFS）的性能。
- 引入版本: v4.1.0

### `iceberg_rewrite_commit_max_retries`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: Iceberg `rewrite_data_files` 提交时，如果 Iceberg 自身的提交重试（表属性 `commit.retry.num-retries`）全部输给其他写入方的并发提交（例如持续向表中追加数据的流式作业），在重新加载的表上再重试的次数。重试间隔从 1 秒开始指数退避，最长 30 秒。存在冲突的修改（例如对正在重写的文件的并发删除）不会重试。设置为 `0` 关闭此重试。整个提交仍需在 `iceberg_commit_queue_timeout_seconds` 内完成。
- 引入版本: v4.2.1

### `iceberg_commit_queue_max_size`

- 默认值: 1000
- 类型: Int
- 单位: 计数
- 是否可变: No
- 描述: 每个 Iceberg 表待处理提交操作的最大数量。当使用提交队列 (`enable_iceberg_commit_queue=true`) 时，这限制了可以为一个表排队的提交操作的数量。当达到限制时，额外的提交操作将在调用者线程中执行（阻塞直到容量可用）。此配置在 FE 启动时读取，并应用于新创建的表执行器。需要重启 FE 才能生效。如果您预期对同一表有许多并发提交，请增加此值。如果此值过低，在高并发期间提交可能会在调用者线程中阻塞。
- 引入版本: v4.1.0

### `deltalake_checkpoint_meta_cache_global_memory_ratio`

- 默认值: 0
- 类型: Double
- 单位: -
- 是否可变: No
- 描述: 所有 Delta Lake Catalog 共用的一份 Delta Log Checkpoint 文件缓存可以使用的 FE JVM 堆比例，无论有多少个 Catalog，总量都受此上限约束。默认值 `0` 表示每个 Catalog 独占一份缓存，大小由 Catalog 属性 `deltalake_checkpoint_meta_cache_memory_usage_ratio` 限制。大于 `0` 时，该 Catalog 属性不生效。取值范围为 `0` 到 `1`。修改后需要重启 FE 才能生效。
- 引入版本: -

### `deltalake_json_meta_cache_global_memory_ratio`

- 默认值: 0
- 类型: Double
- 单位: -
- 是否可变: No
- 描述: 所有 Delta Lake Catalog 共用的一份 Delta Log JSON 文件缓存可以使用的 FE JVM 堆比例。默认值 `0` 表示每个 Catalog 独占一份缓存，大小由 Catalog 属性 `deltalake_json_meta_cache_memory_usage_ratio` 限制。大于 `0` 时，该 Catalog 属性不生效。取值范围为 `0` 到 `1`。修改后需要重启 FE 才能生效。
- 引入版本: -

### `iceberg_data_file_cache_global_memory_ratio`

- 默认值: 0
- 类型: Double
- 单位: -
- 是否可变: No
- 描述: 所有 Iceberg Catalog 共用的一份 Data File Manifest 缓存可以使用的 FE JVM 堆比例，无论有多少个 Catalog，总量都受此上限约束。默认值 `0` 表示每个 Catalog 独占一份缓存，大小由 Catalog 属性 `iceberg_data_file_cache_memory_usage_ratio` 限制。大于 `0` 时，该 Catalog 属性不生效。取值范围为 `0` 到 `1`。修改后需要重启 FE 才能生效。
- 引入版本: -

### `iceberg_delete_file_cache_global_memory_ratio`

- 默认值: 0
- 类型: Double
- 单位: -
- 是否可变: No
- 描述: 所有 Iceberg Catalog 共用的一份 Delete File Manifest 缓存可以使用的 FE JVM 堆比例；由删除文件构建的删除文件索引另有一份同样大小的缓存。默认值 `0` 表示两者都由每个 Catalog 独占，大小由 Catalog 属性 `iceberg_delete_file_cache_memory_usage_ratio` 限制。大于 `0` 时，该 Catalog 属性不生效。取值范围为 `0` 到 `1`。修改后需要重启 FE 才能生效。
- 引入版本: -

### `iceberg_partition_cache_global_memory_ratio`

- 默认值: 0
- 类型: Double
- 单位: -
- 是否可变: No
- 描述: 所有 Iceberg Catalog 共用的一份分区缓存可以使用的 FE JVM 堆比例。默认值 `0` 表示每个 Catalog 独占一份缓存，大小由 Catalog 属性 `iceberg_partition_cache_memory_usage_ratio` 限制。大于 `0` 时，该 Catalog 属性不生效。取值范围为 `0` 到 `1`。修改后需要重启 FE 才能生效。
- 引入版本: -

### `iceberg_metadata_table_payload_mode`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 向 BE 和 CN 下发 Iceberg 元数据表查询（例如 `$files`、`$snapshots`、`$partitions`）所需的表和谓词时采用的方式。FE 总是以 Java 序列化对象的形式下发；当 BE 与 FE 不是同一个构建、并且使用不同的 Iceberg 版本时（例如滚动升级期间），BE 可能无法读取。`0`：只下发 Java 序列化形式。`1`：当存在与 FE 构建不同的存活 BE 或 CN 时，FE 额外下发任何构建都能读取的 JSON 形式，这些节点改为读取 JSON 形式。`2`：FE 总是下发 JSON 形式，所有 BE 和 CN 都读取 JSON 形式，仅用于测试。
- 引入版本: v4.2.1

### `iceberg_remove_orphan_files_min_retention_seconds`

- 默认值: 86400
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: `remove_orphan_files` procedure 的 `older_than` 必须早于 `当前时间 - 该值`，更晚的 `older_than` 会被拒绝 —— 因为删除这么新的文件可能删掉并发写入尚未提交的数据，导致表不可读。此配置仅约束显式传入的 `older_than`；不传该参数时仍使用该 procedure 自身的 7 天默认值。仅当 procedure 运行期间该表没有任何写入时，才降低此值。
- 引入版本: v4.1.5

### lake_balance_tablets_threshold

- 默认值：0.15
- 类型：Double
- 单位：-
- 是否可变：Yes
- 描述：系统用于判断存算分离集群中 Worker 之间 Tablet 分布平衡的阈值，不平衡因子的计算公式为 `f = (MAX(tablets) - MIN(tablets)) / AVERAGE(tablets)`。如果该因子大于 `lake_balance_tablets_threshold`，则会触发节点间 Tablet 调度。此配置项仅在 `lake_enable_balance_tablets_between_workers` 设为 `true`时生效。
- 引入版本：v3.3.4

## 其他

### `agent_task_resend_wait_time_ms`

- 默认值: 5000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: FE 在重新发送 agent 任务之前必须等待的持续时间。仅当任务创建时间与当前时间之间的间隔超过此参数的值时，才能重新发送 agent 任务。此参数用于防止重复发送 agent 任务。
- 引入版本: -

### `allow_system_reserved_names`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否允许用户创建以 `__op` 和 `__row` 开头的列名。要启用此功能，请将此参数设置为 `TRUE`。请注意，这些名称格式在 StarRocks 中保留用于特殊目的，创建此类列可能导致未定义的行为。因此，此功能默认禁用。
- 引入版本: v3.2.0

### `auth_token`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于 StarRocks 集群内部身份验证的令牌。如果未指定此参数，StarRocks 会在集群 Leader FE 首次启动时为集群生成一个随机令牌。
- 引入版本: -

### `authentication_failure_cache_capacity`

- 默认值: 1024
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: `authentication_failure_cache_ttl_second` 最多记住多少条被拒绝的凭据。用于限制一个客户端（或一个不断更换用户名的攻击者）能占用的内存，超出后按最早写入的顺序淘汰。
- 引入版本: v4.2, v4.1.6

### `authentication_failure_cache_ttl_second`

- 默认值: 10
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 被 security integration 认证链拒绝的凭据记住多久，使得反复重试同一个错误口令的客户端不会每次都产生一次 LDAP bind——正是这种重试会把 Active Directory 的 `badPwdCount` 推向账号锁定。缓存的 key 包含凭据的哈希，因此把口令改对后立即生效，不必等 TTL 过期；由目录本身不可用导致的失败不会被缓存。设为 `0` 表示关闭。
- 引入版本: v4.2, v4.1.6

### `authentication_group_case_insensitive`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 登录得到的组名与 `GRANT ... TO EXTERNAL GROUP` 或 `permitted_groups` 中仅大小写不同的条目是否算匹配。默认开启，因为 LDAP 的 `cn` 在目录里本就不区分大小写，用另一种大小写写的 GRANT 不应该静默失效。如果组背后的身份系统把大小写不同的组当作不同的组（例如从 JWT claim 读到的组），请设为 `false`，这样 `Admins` 和 `admins` 仍是两个组。只影响比较：组名按到达时的原样存储和显示，交给 Apache Ranger 时也不改写。
- 引入版本: v4.2

### `authentication_ldap_case_insensitive`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: StarRocks 侧匹配 LDAP/AD 用户名时是否放宽为忽略大小写。设置为 `true` 时：登录名与使用 `AUTHENTICATION_LDAP_SIMPLE` 创建的用户仅大小写不同时仍能匹配到该用户，从而保证其 per-user DN 和已授予的 Role 生效；通过 LDAP Security Integration 认证成功的登录，其会话身份取自目录中记录的用户名，而不是客户端键入的写法。由于该项同时放宽了登录可匹配到的用户范围、并改变 `current_user()` 与 `SHOW PROCESSLIST` 的返回值，默认关闭。使用原生密码、JWT 或 OAuth2 认证的用户不受影响。如果存在两个仅大小写不同、且均使用 `AUTHENTICATION_LDAP_SIMPLE` 创建的用户，同时匹配到二者的登录会被拒绝，而不会任选其一。组名的大小写匹配与该项无关，独立生效。
- 引入版本: v4.1.7

### `jwks_cache_ttl_seconds`

- 默认值: 600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 每个 JWKS URL 对应的公钥集（JWK Set）缓存生命期。HTTP Bearer 每个请求都要做一次完整认证，因此缓存公钥集，而不是每次都去 IdP 拉取。
- 引入版本: v4.2

### `jwks_cache_refresh_ahead_seconds`

- 默认值: 300
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 在缓存的 JWKS 过期前多少秒于后台提前刷新，以减少缓存未命中。必须小于 `jwks_cache_ttl_seconds`。默认值取的是 TTL 的一半，这样一次刷新失败后还剩半个 TTL 可以重试；注意它是绝对秒数而非比例，调整 TTL 时需要一并调整。
- 引入版本: v4.2

### `jwks_cache_outage_ttl_seconds`

- 默认值: 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: IdP 不可达时，最多继续使用已过期的陈旧 JWKS 多长时间，以便已签发的 token 仍能验签。
- 引入版本: v4.2

### `jwks_cache_refresh_rate_limit_seconds`

- 默认值: 30
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 未知 key ID（`kid`）触发强制刷新 JWKS 的最小时间间隔，用于防止 kid flooding。
- 引入版本: v4.2

### `authentication_ldap_simple_max_retries`

- 默认值: 2
- 类型: Int
- 单位: -
- 是否动态: 是
- 说明: 每次 Bind 或管理员 Bind/搜索操作的额外重试次数。有效范围：[0, 5]。0 表示只尝试一次，不重试。

### `authentication_ldap_simple_retry_interval_ms`

- 默认值: 200
- 类型: Int
- 单位: ms
- 是否动态: 是
- 说明: 重试退避基准间隔。有效范围：[1, 10000]。每次失败后等待时间加倍，上限为 10000 ms；等待前关闭失败搜索的资源。仅对瞬态连接错误和可识别的 JNDI 响应读取超时进行重试。同一操作的凭据、权限、DN、配置和 TLS 校验错误不重试。线程中断时终止重试及 DN pattern 切换。

每次 Bind 或搜索开始时读取配置，修改后对后续操作生效，无需重启 FE。这些配置适用于 LDAP 登录认证，不控制 LDAP Group Provider，也不保证包含多个 DN pattern 在内的整次登录总时限。

复用现有的 `authentication_ldap_simple_conn_timeout_ms` 和 `authentication_ldap_simple_conn_read_timeout_ms`，默认值保持为 30000 ms，有效范围均为 [1, 300000]。取决于 JDK 实现，初始 Bind 和 LDAPS 握手等待可能使用连接超时，而非读取超时。

### `authentication_ldap_simple_bind_base_dn`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: LDAP 服务器开始搜索用户身份验证信息的基准 DN。
- 引入版本: -

### `authentication_ldap_simple_bind_dn_pattern`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 用于直接绑定认证的 DN 模板。使用 `${USER}` 作为用户名占位符。模板必须生成合法的 LDAP Distinguished Name（DN），不支持 UPN 格式（如 `${USER}@domain`）。例如 `uid=${USER},ou=People,dc=example,dc=com`。多个模板可用分号分隔，系统会按顺序依次尝试直到成功。设置后将跳过搜索步骤，直接使用构造的 DN 进行绑定认证。

### `authentication_ldap_simple_bind_root_dn`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 用于搜索用户身份验证信息的管理员 DN。
- 引入版本: -

### `authentication_ldap_simple_bind_root_pwd`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 用于搜索用户身份验证信息的管理员密码。
- 引入版本: -

### `authentication_ldap_simple_conn_read_timeout_ms`

- 默认值: 30000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: `authentication_ldap_simple` 执行 LDAP bind 时的 socket 读超时。参见 `authentication_ldap_simple_conn_timeout_ms`。
- 引入版本: v4.2, v4.1.6

### `authentication_ldap_simple_conn_timeout_ms`

- 默认值: 30000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: `authentication_ldap_simple` 执行 LDAP bind 时的 TCP 连接超时。不设置时会退回到操作系统的 TCP 超时，目录不可达时可能把处理请求的线程占住几分钟——security integration 现在也为 HTTP、Arrow Flight 和 BE→FE 的导入 RPC 做认证，占住的就是这些通道的工作线程。需要认证快速失败时可以调小。
- 引入版本: v4.2, v4.1.6

### `authentication_ldap_simple_group_source`

- 默认值: group_provider
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 经 LDAP 认证的用户，其用户组从哪里来的集群级默认值。取值：`group_provider`（只使用已配置的 Group Provider，与低版本行为一致）、`memberof`（只使用用户自身 LDAP 条目上的组成员属性）、`both`（两者取并集）。Security Integration 上的同名属性会覆盖该值。非法取值按 `group_provider` 处理并打印 ERROR 日志，避免一处笔误导致所有 LDAP 用户无法登录。
- 引入版本: v4.1.6

### `authentication_ldap_simple_memberof_attr`

- 默认值: memberOf
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 用户条目上承载组成员关系的属性名的集群级默认值，在 `authentication_ldap_simple_group_source` 取 `memberof` 或 `both` 时使用。`memberOf` 适用于 Active Directory 以及安装了 `memberof` overlay 的 OpenLDAP；Oracle Directory Server 与 389 Directory Server 使用 `isMemberOf`。Security Integration 上的同名属性会覆盖该值。
- 引入版本: v4.1.6

### `authentication_ldap_simple_server_host`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: LDAP 服务器运行的主机。
- 引入版本: -

### `authentication_ldap_simple_server_port`

- 默认值: 389
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: LDAP 服务器的端口。
- 引入版本: -

### `authentication_ldap_simple_user_search_attr`

- 默认值: uid
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 用户条目上承载登录名的属性名，用于拼接搜索绑定模式的过滤器。`uid` 适用于 OpenLDAP；Active Directory 上请设为 `sAMAccountName`，因为 AD 条目的 RDN 是显示名，而它的 `uid` 除非管理员填过否则为空。这个选择同时排除了 `authentication_ldap_simple_bind_dn_pattern`——详见 [Security Integration](../../user_privs/authentication/security_integration.md) 里的同名属性。
- 引入版本: -

### `backup_clean_check_interval_seconds`

- 默认值: 3600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: Leader FE 扫描到期备份快照的周期。仅在 `enable_backup_snapshot_auto_clean` 为 `true` 时生效。修改后从下一轮开始生效，无需重启。
- 引入版本: v4.2.0

### `backup_clean_retry_limit`

- 默认值: 3
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 自动清理在同一个快照上连续失败多少次后不再重试。只统计自动清理自身的失败次数。计数保存在内存中，因此重启 FE、切换 Leader 或调大该值都会恢复重试。DROP SNAPSHOT 不受该值约束。
- 引入版本: v4.2.0

### `backup_job_default_timeout_ms`

- 默认值: 86400 * 1000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 备份作业的超时时长。如果超过此值，备份作业将失败。
- 引入版本: -

### `enable_backup_snapshot_auto_clean`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否自动删除仓库中已到期的备份快照。只有当远端 job info 文件中记录的创建集群是本集群、且到期时间已过时，该快照才会被删除。其他集群创建的快照、本特性引入之前创建的快照，以及保留策略读取失败的快照都不会被自动删除。参见 [BACKUP](../../../sql-reference/sql-statements/backup_restore/BACKUP.md) 的 `ttl` 属性。
- 引入版本: v4.2.0

### `enable_collect_tablet_num_in_show_proc_backend_disk_path`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在 `SHOW PROC /BACKENDS/{id}` 命令中启用收集每个磁盘的 tablet 数量。
- 引入版本: v4.0.1, v3.5.8

### `enable_colocate_restore`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否为 Colocate 表启用备份和恢复。`true` 表示为 Colocate 表启用备份和恢复，`false` 表示禁用。
- 引入版本: v3.2.10, v3.3.2

### `enable_external_catalog_information_schema_tables_access_full_metadata`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 控制在构建 `information_schema.tables` 时，是否为外部 Catalog（如 Hive、Iceberg、JDBC）中的表加载完整元数据。当该项为 `false`（默认）时不会访问远端 metastore，因此外部表在 `information_schema.tables` 中的 `TABLE_COMMENT` 等字段可能为空，但查询开销较小且不会对外部服务产生额外请求。当该项为 `true` 时，FE 会访问对应的外部元数据服务，填充 `TABLE_COMMENT` 等字段，但代价是每张外部表都会产生额外的远端调用和一定延迟。
- 引入版本: -

### `enable_hms_partition_filter_pushdown`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否将支持的 Hive `STRING` 分区谓词（不含 `CHAR(n)` / 定长 `VARCHAR(n)` 分区列及包含 Hive 分区路径转义字符的字面量，仅限由 `=`、`IN`、`AND` 及整体可转换的 `OR` 组成的非派生顶层 `AND` 合取项）通过 `get_partitions_by_filter` 下推至原生 Hive Metastore（HMS）。仅对使用原生 HMS 且尚未缓存全量分区名的 Hive Catalog 生效。由于过滤下推路径不会回填全量分区名缓存（`enable_cache_list_names`），该功能主要适用于 `enable_cache_list_names = false` 或分区名频繁变更/刷新的场景。若 Hive Catalog 在 `PROPERTIES` 中显式设置了 `"enable_hms_partition_filter_pushdown"`，则优先使用 Catalog 级配置。若 HMS 返回异常或匹配分区数超过 `hms_partition_filter_pushdown_max_partitions`，FE 会自动回退到 `listPartitionNames`。
- 引入版本: -

### `enable_materialized_view_concurrent_prepare`

- 默认值: true
- 类型: Boolean
- 单位:
- 是否可变: Yes
- 描述: 是否并发准备物化视图以提高性能。
- 引入版本: v3.4.4

### `enable_metric_calculator`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 指定是否启用用于定期收集指标的功能。有效值：`TRUE` 和 `FALSE`。`TRUE` 指定启用此功能，`FALSE` 指定禁用此功能。
- 引入版本: -

### `enable_table_metrics_collect`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: FE 中是否导出表级别指标。禁用后，FE 将跳过导出表指标（如表扫描/加载计数器和表大小指标），但仍将计数器记录在内存中。
- 引入版本: -

### `enable_mv_post_image_reload_cache`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: FE 加载镜像后是否执行重新加载标志检查。如果对一个基本物化视图执行检查，则对于其他与之相关的物化视图则不需要。
- 引入版本: v3.5.0

### `enable_mv_query_context_cache`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用查询级别物化视图重写缓存以提高查询重写性能。
- 引入版本: v3.3

### `enable_mv_refresh_collect_profile`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否默认对所有物化视图在刷新时启用 profile。
- 引入版本: v3.3.0

### `enable_mv_refresh_extra_prefix_logging`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在日志中启用带有物化视图名称的前缀，以便更好地调试。
- 引入版本: v3.4.0

### `enable_mv_refresh_query_rewrite`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在物化视图刷新期间启用重写查询，以便查询可以直接使用重写的物化视图而不是基表来提高查询性能。
- 引入版本: v3.3

### `enable_trace_historical_node`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否允许系统跟踪历史节点。通过将此项设置为 `true`，您可以启用缓存共享功能，并允许系统在弹性伸缩期间选择正确的缓存节点。
- 引入版本: v3.5.1

### `es_state_sync_interval_second`

- 默认值: 10
- 类型: Long
- 单位: 秒
- 是否可变: No
- 描述: FE 获取 Elasticsearch 索引并同步 StarRocks 外部表元数据的时间间隔。
- 引入版本: -

### `explain_dict_column_size`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: `EXPLAIN VERBOSE` 输出中每个 Scan 节点的 `dict_col` 字段所列出的低基数字典优化列的最大数量。当某个 Scan 节点应用的字典列数量超过该值时，列表将被截断并以省略号结尾。小于或等于 `0` 的值会被视为 `0`，即完全截断该列表。该参数仅影响 `EXPLAIN VERBOSE` 的输出，不会改变字典优化在查询中的实际应用方式。
- 引入版本: v4.2.0

### `gtid_batch_window_ms`

- 默认值: 5000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 下一条 gtid 将越过当前批次上界时，FE 向前预留的毫秒窗口。小于 `1` 的值按 `1` 处理。窗口还必须落在 snowflake 剩余的 42 位时间戳内；再大则发号失败，而不会把预留上界算溢出。合法范围内值越大，元数据 journal 写入越少。副作用是切主时未用完的预留作废，gtid 的时间戳最多向前跳这整个窗口。
- 引入版本: -

### `hive_meta_cache_refresh_interval_s`

- 默认值: 3600 * 2
- 类型: Long
- 单位: 秒
- 是否可变: No
- 描述: Hive 外部表缓存元数据的更新时间间隔。
- 引入版本: -

### `hive_meta_store_timeout_s`

- 默认值: 10
- 类型: Long
- 单位: 秒
- 是否可变: No
- 描述: 连接 Hive metastore 的超时时长。
- 引入版本: -

### `hive_partition_stats_rpc_batch_size`

- 默认值: 100
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 向 Hive metastore 请求分区列统计信息时，单次请求包含的最大分区数。一次请求的分区过多时可能很慢（例如 AWS Glue 会逐个分区处理），而超时的请求不会返回任何结果。因此 StarRocks 按该大小分批获取分区列统计信息。
- 引入版本: v4.2.1

### `hive_partition_stats_rpc_max_split_depth`

- 默认值: 3
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 分区列统计信息请求中的某一批因传输错误（例如读超时）失败后，将其对半拆分并重试的最大次数。只重试失败的那一批。如果仍然失败，StarRocks 不再获取该请求剩余的批次，未获取到的分区没有列统计信息；后台刷新时会保留这些分区已缓存的列统计信息。按分区名获取分区（分区元数据）的请求也按同样方式拆分重试，但由于必须返回所有分区，至少会拆分到单个分区。设置为 `0` 表示两类请求都不重试。
- 引入版本: v4.2.1

### `hms_partition_filter_pushdown_max_partitions`

- 默认值: 1000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 通过 HMS `get_partitions_by_filter` 单次允许拉取的最大分区数，超出后将回退到 `listPartitionNames`。正整数 `N`（上限钳制为 `32766`）会请求最多 `N + 1` 个分区，当匹配分区数超过 `N` 时自动回退到 `listPartitionNames`，避免宽过滤条件一次性拉回大量完整 `Partition` Thrift 对象。设置为 `0` 表示禁用 HMS 分区过滤下推；设置为 `-1` 表示不限制返回分区数（`max_parts = -1`）。如果 HMS 启用了会在 `max_parts` 截断之后按分区粒度过滤结果的自定义服务端 `MetaStoreFilterHook`，请将该项设为 `-1`（或关闭 `enable_hms_partition_filter_pushdown`）。若 Hive Catalog 在 `PROPERTIES` 中显式设置了 `"hms_partition_filter_pushdown_max_partitions"`，则优先使用 Catalog 级配置。
- 引入版本: -

### `jdbc_connection_idle_timeout_ms`

- 默认值: 600000
- 类型: Int
- 单位: 毫秒
- 是否可变: No
- 描述: 访问 JDBC Catalog 的连接超时最长时间。超时连接被视为空闲。
- 引入版本: -

### `jdbc_connection_timeout_ms`

- 默认值: 10000
- 类型: Long
- 单位: 毫秒
- 是否可变: No
- 描述: HikariCP 连接池获取连接的超时时间（毫秒）。如果在此时限内无法从池中获取连接，则操作将失败。
- 引入版本: v3.5.13

### `jdbc_query_timeout_ms`

- 默认值: 30000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: JDBC 语句查询执行的超时时间（毫秒）。此超时应用于通过 JDBC Catalog 执行的所有 SQL 查询（例如，分区元数据查询）。该值在传递给 JDBC 驱动程序时转换为秒。
- 引入版本: v3.5.13

### `jdbc_network_timeout_ms`

- 默认值: 30000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: JDBC 网络操作（套接字读取）的超时时间（毫秒）。此超时应用于数据库元数据调用（例如，getSchemas()、getTables()、getColumns()），以防止外部数据库无响应时无限期阻塞。
- 引入版本: v3.5.13

### `jdbc_connection_max_lifetime_ms`

- 默认值: 300000
- 类型: Long
- 单位: 毫秒
- 可变: 否
- 描述: JDBC 连接池中连接的最大生命周期。连接在此超时前会被回收，以防止连接失效。应短于外部数据库的连接超时。允许的最小值为 30000 (30 秒)。
- 引入版本: -

### `jdbc_connection_keepalive_time_ms`

- 默认值: 30000
- 类型: Long
- 单位: 毫秒
- 可变: 否
- 描述: 空闲 JDBC 连接的保活间隔。空闲连接会在此间隔进行测试，以主动检测失效连接。设置为 0 可禁用保活探测。启用时，必须 >= 30000 且小于 `jdbc_connection_max_lifetime_ms`。无效的启用值将被静默禁用（重置为 0）。
- 引入版本: -

### `jdbc_connection_leak_detection_threshold_ms`

- 默认值: 0
- 类型: Long
- 单位: 毫秒
- 可变: 否
- 描述: JDBC 连接泄漏检测的阈值。如果连接保持时间超过此值，将记录警告。设置为 0 可禁用。这是一个调试辅助工具，用于识别持有连接时间过长的代码路径。
- 引入版本: -

### `jdbc_connection_pool_size`

- 默认值: 8
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: 访问 JDBC Catalog 的 JDBC 连接池的最大容量。
- 引入版本: -

### `jdbc_meta_default_cache_enable`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: JDBC Catalog 元数据缓存是否启用的默认值。设置为 True 时，新创建的 JDBC Catalog 将默认启用元数据缓存。
- 引入版本: -

### `jdbc_meta_default_cache_expire_sec`

- 默认值: 600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: JDBC Catalog 元数据缓存的默认过期时间。当 `jdbc_meta_default_cache_enable` 设置为 true 时，新创建的 JDBC Catalog 将默认设置元数据缓存的过期时间。
- 引入版本: -

### `jdbc_row_count_cache_refresh_sec`

- 默认值: 600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: JDBC 表行数缓存的后台刷新间隔。超过此间隔后，立即返回旧值，同时在后台异步重新加载。可通过 Catalog 属性 `jdbc_row_count_cache_refresh_sec` 按 Catalog 覆盖。
- 引入版本: -

### `jdbc_row_count_cache_expire_sec`

- 默认值: 1200
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: JDBC 表行数缓存条目的强制淘汰 TTL。在此时间窗口内未访问的条目将被淘汰。必须大于 `jdbc_row_count_cache_refresh_sec`。可通过 Catalog 属性 `jdbc_row_count_cache_expire_sec` 按 Catalog 覆盖。
- 引入版本: -

### `jdbc_row_count_cache_max_size`

- 默认值: 10000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 每个 JDBC Catalog 的行数缓存最大条目数。限制表数量较多的 Catalog 的内存增长。可通过 Catalog 属性 `jdbc_row_count_cache_max_size` 按 Catalog 覆盖。
- 引入版本: -

### `jdbc_minimum_idle_connections`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: 访问 JDBC Catalog 的 JDBC 连接池中的最小空闲连接数。
- 引入版本: -

### `jwt_jwks_url`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: JSON Web Key Set (JWKS) 服务的 URL 或 `fe/conf` 目录下公共密钥本地文件的路径。
- 引入版本: v3.5.0

### `jwt_principal_field`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于标识 JWT 中指示 subject (`sub`) 的字段的字符串。默认值为 `sub`。此字段的值必须与登录 StarRocks 的用户名相同。
- 引入版本: v3.5.0

### `jwt_required_audience`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于标识 JWT 中 audience (`aud`) 的字符串列表。只有当列表中一个值与 JWT audience 匹配时，JWT 才被视为有效。
- 引入版本: v3.5.0

### `jwt_required_issuer`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于标识 JWT 中 issuer (`iss`) 的字符串列表。只有当列表中一个值与 JWT issuer 匹配时，JWT 才被视为有效。
- 引入版本: v3.5.0

### locale

- 默认值: `zh_CN.UTF-8`
- 类型: String
- 单位: -
- 是否可变: No
- 描述: FE 使用的字符集。
- 引入版本: -

### `max_agent_task_threads_num`

- 默认值: 4096
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: agent 任务线程池中允许的最大线程数。
- 引入版本: -

### `max_download_task_per_be`

- 默认值: 0
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 在每个 RESTORE 操作中，StarRocks 分配给 BE 节点的最大下载任务数。当此项设置为小于或等于 0 时，任务数量不受限制。
- 引入版本: v3.1.0

### `max_mv_check_base_table_change_retry_times`

- 默认值: 10
- 类型: -
- 单位: -
- 是否可变: Yes
- 描述: 刷新物化视图时检测基表变更的最大重试次数。
- 引入版本: v3.3.0

### `max_mv_refresh_failure_retry_times`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 物化视图刷新失败时的最大重试次数。
- 引入版本: v3.3.0

### `max_mv_refresh_try_lock_failure_retry_times`

- 默认值: 3
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 物化视图刷新失败时尝试锁定的最大重试次数。
- 引入版本: v3.3.0

### `max_small_file_number`

- 默认值: 100
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 可存储在 FE 目录中的小型文件最大数量。
- 引入版本: -

### `max_small_file_size_bytes`

- 默认值: 1024 * 1024
- 类型: Int
- 单位: 字节
- 是否可变: Yes
- 描述: 小型文件的最大大小。
- 引入版本: -

### `max_upload_task_per_be`

- 默认值: 0
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 在每个 BACKUP 操作中，StarRocks 分配给 BE 节点的最大上传任务数。当此项设置为小于或等于 0 时，任务数量不受限制。
- 引入版本: v3.1.0

### `mv_create_partition_batch_interval_ms`

- 默认值: 1000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 在物化视图刷新期间，如果需要批量创建多个分区，系统会将其分为每批 64 个分区。为降低频繁创建分区导致失败的风险，每个批次之间设置了默认间隔（以毫秒为单位）以控制创建频率。
- 引入版本: v3.3

### `mv_incremental_refresh_wait_visible_timeout_ms`

- 默认值: 300000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 物化视图增量刷新在规划前，等待该物化视图上已提交的事务变为可见的最长时间。超时仍有事务未可见时，本次刷新失败且不写入数据，下一次刷新会再次等待。
- 引入版本: v4.2.1

### `mv_plan_cache_max_size`

- 默认值: 1000
- 类型: Long
- 单位:
- 是否可变: Yes
- 描述: 物化视图计划缓存的最大大小（用于物化视图重写）。如果有很多物化视图用于透明查询重写，您可以增加此值。该值仅在 FE 启动创建缓存时读取一次，因此运行时修改后需重启 FE 才会生效。
- 引入版本: v3.2

### `mv_plan_cache_thread_pool_size`

- 默认值: 8
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 已废弃。自 v3.5.14、v4.0.7 和 v4.1 起，设置后不生效。加载物化视图计划缓存（用于物化视图重写）的线程池大小固定为 2 与 CPU 核数的四分之三中的较大值。
- 引入版本: v3.2

### `mv_refresh_default_planner_optimize_timeout`

- 默认值: 30000
- 类型: -
- 单位: -
- 是否可变: Yes
- 描述: 刷新物化视图时优化器规划阶段的默认超时。
- 引入版本: v3.3.0

### `mv_refresh_fail_on_filter_data`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 如果刷新过程中存在过滤数据，物化视图刷新失败，默认为 true，否则忽略过滤数据并返回成功。
- 引入版本: -

### `mv_refresh_force_partition_type`

- 默认值: 0
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 对指定分区类型的物化视图，无论基表是否发生变化，刷新时都强制刷新。适用于基于外表、无法准确检测数据变化的物化视图。该值为位图：`0` 表示禁用，`1` 表示非分区物化视图，`2` 表示 Range 分区物化视图，`4` 表示 List 分区物化视图。可将多个值相加组合使用，例如 `7` 表示以上三种类型。对 `refresh_mode` 为 `INCREMENTAL` 的物化视图不生效。
- 引入版本: v3.5.16, v4.0.9, v4.1

### `mv_refresh_try_lock_timeout_ms`

- 默认值: 30000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 物化视图刷新尝试对其基表/物化视图进行数据库锁定的默认尝试锁定超时。
- 引入版本: v3.3.0

### `mv_use_creator_based_authorization`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 控制用于授权物化视图后台操作的用户身份，涵盖刷新任务以及构建用于查询改写的执行计划缓存。当设置为 `true` 时（默认值，即基于创建者的授权），这些操作以物化视图创建者的身份进行授权，并激活该创建者的所有角色。当设置为 `false` 时（即基于 root 的授权），这些操作以 `'root'@'%'` 的身份进行授权，即物化视图的执行计划将以 ROOT 权限构建。若需兼容使用 LDAP 认证的集群，可将其设置为 `false`。
- 引入版本: v3.5.5

### `oauth2_auth_server_url`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 授权 URL。用户浏览器将被重定向到此 URL，以开始 OAuth 2.0 授权过程。
- 引入版本: v3.5.0

### `oauth2_client_id`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: StarRocks 客户端的公共标识符。
- 引入版本: v3.5.0

### `oauth2_client_secret`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于授权 StarRocks 客户端与授权服务器通信的密钥。
- 引入版本: v3.5.0

### `oauth2_jwks_url`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: JSON Web Key Set (JWKS) 服务的 URL 或 `conf` 目录下本地文件的路径。
- 引入版本: v3.5.0

### `oauth2_principal_field`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于标识 JWT 中指示 subject (`sub`) 的字段的字符串。默认值为 `sub`。此字段的值必须与登录 StarRocks 的用户名相同。
- 引入版本: v3.5.0

### `oauth2_redirect_url`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: OAuth 2.0 认证成功后，用户浏览器将被重定向到的 URL。授权码将发送到此 URL。在大多数情况下，需要将其配置为 `http://<starrocks_fe_url>:<fe_http_port>/api/oauth2`。
- 引入版本: v3.5.0

### `oauth2_required_audience`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于标识 JWT 中 audience (`aud`) 的字符串列表。只有当列表中一个值与 JWT audience 匹配时，JWT 才被视为有效。
- 引入版本: v3.5.0

### `oauth2_required_issuer`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 用于标识 JWT 中 issuer (`iss`) 的字符串列表。只有当列表中一个值与 JWT issuer 匹配时，JWT 才被视为有效。
- 引入版本: v3.5.0

### `oauth2_token_server_url`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 授权服务器上 StarRocks 获取访问令牌的 endpoint 的 URL。
- 引入版本: v3.5.0

### `plugin_dir`

- 默认值: `System.getenv("STARROCKS_HOME")` + "/plugins"
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 存储插件安装包的目录。
- 引入版本: -

### `plugin_enable`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否允许在 FE 上安装插件。插件只能在 Leader FE 上安装或卸载。
- 引入版本: -

### `proc_profile_jstack_depth`

- 默认值: 128
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 系统收集 CPU 和内存 profile 时的最大 Java 堆栈深度。此值控制每个采样堆栈捕获的 Java 堆栈帧数：较大的值会增加跟踪详细信息和输出大小，并可能增加 profiling 开销，而较小的值会减少详细信息。此设置在 CPU 和内存 profiling 启动 profiler 时使用，因此请根据诊断需求和性能影响进行调整。
- 引入版本: -

### `proc_profile_mem_enable`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用进程内存分配 profile 收集。当此项设置为 `true` 时，系统会在 `sys_log_dir/proc_profile` 下生成名为 `mem-profile-<timestamp>.html` 的 HTML profile，在采样期间休眠 `proc_profile_collect_time_s` 秒，并使用 `proc_profile_jstack_depth` 作为 Java 堆栈深度。生成的文件会根据 `proc_profile_file_retained_days` 和 `proc_profile_file_retained_size_bytes` 进行压缩和清除。原生提取路径使用 `STARROCKS_HOME_DIR` 以避免 `/tmp` noexec 问题。此项旨在用于故障排除内存分配热点。启用它会增加 CPU、I/O 和磁盘使用率，并可能生成大文件。
- 引入版本: v3.2.12

### `query_detail_explain_level`

- 默认值: COSTS
- 类型: String
- 单位: -
- 是否可变: true
- 描述: EXPLAIN 语句返回的查询计划的详细级别。有效值：COSTS, NORMAL, VERBOSE。
- 引入版本: v3.2.12, v3.3.5

### `replication_interval_ms`

- 默认值: 100
- 类型: Int
- 单位: 毫秒
- 是否可变: No
- 描述: 调度复制任务的最小时间间隔。
- 引入版本: v3.3.5

### `replication_max_parallel_data_size_mb`

- 默认值: 1048576
- 类型: Int
- 单位: MB
- 是否可变: Yes
- 描述: 允许并发同步的最大数据大小。
- 引入版本: v3.3.5

### `replication_max_parallel_replica_count`

- 默认值: 10240
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 允许并发同步的 tablet 副本的最大数量。
- 引入版本: v3.3.5

### `replication_max_parallel_table_count`

- 默认值: 100
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 允许的最大并发数据同步任务数。StarRocks 为每张表创建一个同步任务。
- 引入版本: v3.3.5

### `replication_transaction_timeout_sec`

- 默认值: 86400
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 同步任务的超时时长。
- 引入版本: v3.3.5

### `skip_whole_phase_lock_mv_limit`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 控制 StarRocks 何时对具有相关物化视图的表应用“无锁”优化。当此项设置为小于 0 时，系统始终应用无锁优化，并且不为查询复制相关物化视图（减少 FE 内存使用和元数据复制/锁争用，但可能增加元数据并发问题的风险）。当设置为 0 时，仅对没有相关物化视图的表应用无锁优化。当设置为大于 0 时，仅当相关物化视图的数量小于或等于配置阈值时才应用无锁优化。该阈值不适用于同时读取外部 Catalog 表的语句：对这类语句而言，在整个规划阶段持有锁会使锁的持有时长取决于对 FE 无法控制的外部系统发起的分区、统计信息和文件列表请求，而该锁对外部侧不提供任何保护，因此无论内表关联多少个物化视图，此类语句都走无锁路径。此外，当值大于或等于 0 时，规划器会将查询 OLAP 表记录到优化器上下文中以启用与物化视图相关的重写路径；当值小于 0 时，此步骤将被跳过。
- 引入版本: v3.2.1

### `small_file_dir`

- 默认值: `StarRocksFE.STARROCKS_HOME_DIR` + "/small_files"
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 小型文件的根目录。
- 引入版本: -

### `task_runs_max_history_number`

- 默认值: 10000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 在内存中保留的任务运行记录的最大数量，并用作查询存档任务运行历史记录时的默认 LIMIT。当 `enable_task_history_archive` 为 false 时，此值限制内存中的历史记录：强制 GC 会修剪较旧的条目，因此只保留最新的 `task_runs_max_history_number`。当查询存档历史记录时（且未提供显式 LIMIT），如果此值大于 0，`TaskRunHistoryTable.lookup` 将使用 `"ORDER BY create_time DESC LIMIT <value>"`。注意：将此值设置为 0 会禁用查询侧的 LIMIT（无上限），但会导致内存中的历史记录被截断为零（除非启用了存档）。
- 引入版本: v3.2.0

### `tmp_dir`

- 默认值: `StarRocksFE.STARROCKS_HOME_DIR` + "/temp_dir"
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 存储临时文件的目录，例如备份和恢复过程中生成的文件。这些过程完成后，生成的临时文件将被删除。
- 引入版本: -

### `transform_type_prefer_string_for_varchar`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 在物化视图创建中，是否更倾向于为固定长度的 char/varchar 列使用 string 类型。
- 引入版本: v4.0.0
