---
displayed_sidebar: docs
sidebar_label: "Shared-data, Data Lake, and Others"
description: "FE configuration parameters for shared-data clusters, data lake integration, and miscellaneous settings."
products: [oss, enterprise, cloud, anywhere]
---

# FE Configuration - Shared-data, Data Lake, and Others

import FEConfigMethod from '../../../_assets/commonMarkdown/FE_config_method.mdx'

import AdminSetFrontendNote from '../../../_assets/commonMarkdown/FE_config_note.mdx'

import StaticFEConfigNote from '../../../_assets/commonMarkdown/StaticFE_config_note.mdx'


<FEConfigMethod />

## View FE configuration items

After your FE is started, you can run the ADMIN SHOW FRONTEND CONFIG command on your MySQL client to check the parameter configurations. If you want to query the configuration of a specific parameter, run the following command:

```SQL
ADMIN SHOW FRONTEND CONFIG [LIKE "pattern"];
```

For detailed description of the returned fields, see [`ADMIN SHOW CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SHOW_CONFIG.md).

:::note
You must have administrator privileges to run cluster administration-related commands.
:::

## Configure FE parameters

### Configure FE dynamic parameters

You can configure or modify the settings of FE dynamic parameters using [`ADMIN SET FRONTEND CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SET_CONFIG.md).

```SQL
ADMIN SET FRONTEND CONFIG ("key" = "value");
```

<AdminSetFrontendNote />

### Configure FE static parameters

<StaticFEConfigNote />

---

This topic introduces the following types of FE configurations:
- [Shared-data](#shared-data)
- [Data Lake](#data-lake)
- [Other](#other)

## Shared-data

### `aws_s3_access_key`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Access Key ID used to access your S3 bucket.
- Introduced in: v3.0

### `aws_s3_endpoint`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The endpoint used to access your S3 bucket, for example, `https://s3.us-west-2.amazonaws.com`.
- Introduced in: v3.0

### `aws_s3_external_id`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The external ID of the AWS account that is used for cross-account access to your S3 bucket.
- Introduced in: v3.0

### `aws_s3_iam_role_arn`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The ARN of the IAM role that has privileges on your S3 bucket in which your data files are stored.
- Introduced in: v3.0

### `aws_s3_path`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The S3 path used to store data. It consists of the name of your S3 bucket and the sub-path (if any) under it, for example, `testbucket/subpath`.
- Introduced in: v3.0

### `aws_s3_region`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The region in which your S3 bucket resides, for example, `us-west-2`.
- Introduced in: v3.0

### `aws_s3_secret_key`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Secret Access Key used to access your S3 bucket.
- Introduced in: v3.0

### `aws_s3_use_aws_sdk_default_behavior`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether to use the default authentication credential of AWS SDK. Valid values: true and false (Default).
- Introduced in: v3.0

### `aws_s3_use_instance_profile`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether to use Instance Profile and Assumed Role as credential methods for accessing S3. Valid values: true and false (Default).
  - If you use IAM user-based credential (Access Key and Secret Key) to access S3, you must specify this item as `false`, and specify `aws_s3_access_key` and `aws_s3_secret_key`.
  - If you use Instance Profile to access S3, you must specify this item as `true`.
  - If you use Assumed Role to access S3, you must specify this item as `true`, and specify `aws_s3_iam_role_arn`.
  - And if you use an external AWS account, you must also specify `aws_s3_external_id`.
- Introduced in: v3.0

### `azure_adls2_endpoint`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The endpoint of your Azure Data Lake Storage Gen2 Account, for example, `https://test.dfs.core.windows.net`.
- Introduced in: v3.4.1

### `azure_adls2_oauth2_client_endpoint`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The OAuth 2.0 token endpoint of the Managed Identity used to authorize requests for your Azure Data Lake Storage Gen2. Before v3.5.19, v4.0.12, and v4.1.2, this item was named `azure_adls2_oauth2_oauth2_client_endpoint`. The former name is still accepted as an alias.
- Introduced in: v3.4.4

### `azure_adls2_oauth2_client_id`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Client ID of the Managed Identity used to authorize requests for your Azure Data Lake Storage Gen2.
- Introduced in: v3.4.4

### `azure_adls2_oauth2_tenant_id`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Tenant ID of the Managed Identity used to authorize requests for your Azure Data Lake Storage Gen2.
- Introduced in: v3.4.4

### `azure_adls2_oauth2_token_file`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: Path to the federated token file used for Workload Identity authentication when creating the built-in ADLS2 storage volume. Set it together with `azure_adls2_oauth2_tenant_id` and `azure_adls2_oauth2_client_id`, and keep `azure_adls2_oauth2_use_managed_identity` as `false`. Mount the file at the same readable path on every FE and CN. An empty string disables token-file authentication. Restart the FE after changing this configuration.

### `azure_adls2_oauth2_use_managed_identity`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether to use Managed Identity to authorize requests for your Azure Data Lake Storage Gen2.
- Introduced in: v3.4.4

### `azure_adls2_path`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Azure Data Lake Storage Gen2 path used to store data. It consists of the file system name and the directory name, for example, `testfilesystem/starrocks`.
- Introduced in: v3.4.1

### `azure_adls2_sas_token`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The shared access signatures (SAS) used to authorize requests for your Azure Data Lake Storage Gen2.
- Introduced in: v3.4.1

### `azure_adls2_shared_key`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Shared Key used to authorize requests for your Azure Data Lake Storage Gen2.
- Introduced in: v3.4.1

### `azure_blob_endpoint`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The endpoint of your Azure Blob Storage Account, for example, `https://test.blob.core.windows.net`.
- Introduced in: v3.1

### `azure_blob_path`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Azure Blob Storage path used to store data. It consists of the name of the container within your storage account and the sub-path (if any) under the container, for example, `testcontainer/subpath`.
- Introduced in: v3.1

### `azure_blob_sas_token`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The shared access signatures (SAS) used to authorize requests for your Azure Blob Storage.
- Introduced in: v3.1

### `azure_blob_shared_key`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Shared Key used to authorize requests for your Azure Blob Storage.
- Introduced in: v3.1

### `azure_use_native_sdk`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to use the native SDK to access Azure Blob Storage, thus allowing authentication with Managed Identities and Service Principals. If this item is set to `false`, only authentication with Shared Key and SAS Token is allowed.
- Introduced in: v3.4.4

### `s3_use_native_sdk_for_glob`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to use the native AWS S3 SDK to resolve glob paths in the FILES() table function for S3 and S3-compatible object stores (`s3`, `s3a`, `s3n`, `oss`, `cosn`, `ks3`, `obs`, and `tos`). When this item is set to `true`, the longest literal prefix of a wildcard is pushed down to S3 `ListObjectsV2` instead of listing the whole parent prefix through Hadoop `globStatus`, which is much faster when the prefix holds many objects but few of them match. Set this item to `false` to fall back to the Hadoop `globStatus` path.
- Introduced in: v4.1.4

### `cloud_native_hdfs_url`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The URL of the HDFS storage, for example, `hdfs://127.0.0.1:9000/user/xxx/starrocks/`.
- Introduced in: -

### `cloud_native_meta_port`

- Default: 6090
- Type: Int
- Unit: -
- Is mutable: No
- Description: FE cloud-native metadata server RPC listen port.
- Introduced in: -

### `cloud_native_storage_type`

- Default: S3
- Type: String
- Unit: -
- Is mutable: No
- Description: The type of object storage you use. In shared-data mode, StarRocks supports storing data in HDFS, Azure Blob (supported from v3.1.1 onwards), Azure Data Lake Storage Gen2 (supported from v3.4.1 onwards), Google Storage (with native SDK, supported from v3.5.1 onwards), and object storage systems that are compatible with the S3 protocol (such as AWS S3, and MinIO). Valid value: `S3` (Default), `HDFS`, `AZBLOB`, `ADLS2`, and `GS`. If you specify this parameter as `S3`, you must add the parameters prefixed by `aws_s3`. If you specify this parameter as `AZBLOB`, you must add the parameters prefixed by `azure_blob`. If you specify this parameter as `ADLS2`, you must add the parameters prefixed by `azure_adls2`. If you specify this parameter as `GS`, you must add the parameters prefixed by `gcp_gcs`. If you specify this parameter as `HDFS`, you only need to specify `cloud_native_hdfs_url`.
- Introduced in: -

### `enable_admin_skip_committed_txn`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable the `ADMIN SKIP COMMITTED TRANSACTION` statement. When `false`, the statement is rejected with an error. This is an operator-only escape hatch for unblocking a publish-stuck `COMMITTED` transaction on a shared-data (lake) table; the stuck transaction's data contribution is discarded, while the partition's visible version still advances via a "no-op publish" (a new metadata file is written that carries no data changes from this transaction). Only supports lake tables with `file_bundling=true`; load and lake-compaction transaction types only (alter / schema-change are not yet supported). Enable only when an operator needs to manually unblock a stuck transaction, and disable again afterwards to prevent accidental use.
- Introduced in: -

### `enable_load_volume_from_conf`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether to allow StarRocks to create the built-in storage volume by using the object storage-related properties specified in the FE configuration file. The default value is changed from `true` to `false` from v3.4.1 onwards.
- Introduced in: v3.1.0

### `failpoint_pause_timeout_second`

- Default: 300
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: Safety net for the failpoint pause mode. A thread parked at a failpoint armed with `ADMIN ENABLE FAILPOINT ... WITH PAUSE` resumes automatically after this many seconds even if `ADMIN DISABLE FAILPOINT` is never issued, and the failpoint is disarmed so later threads are not parked again. A forgotten pause therefore cannot block a node until it is restarted. Values below 1 are clamped to 1. The value is also sent to BEs/CNs with the arming request, so a frontend pause and a backend pause share the same timeout. Only relevant for fault-injection testing: the frontend must be started with `--failpoint`, and backend failpoints additionally require a backend compiled with `ENABLE_FAULT_INJECTION=ON`.
- Introduced in: v4.2.0

### `gcp_gcs_impersonation_service_account`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Service Account that you want to impersonate if you use the impersonation-based authentication to access Google Storage.
- Introduced in: v3.5.1

### `gcp_gcs_path`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Google Cloud path used to store data. It consists of the name of your Google Cloud bucket and the sub-path (if any) under it, for example, `testbucket/subpath`.
- Introduced in: v3.5.1

### `gcp_gcs_service_account_email`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The email address in the JSON file generated at the creation of the Service Account, for example, `user@hello.iam.gserviceaccount.com`.
- Introduced in: v3.5.1

### `gcp_gcs_service_account_private_key`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Private Key in the JSON file generated at the creation of the Service Account, for example, `-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n`.
- Introduced in: v3.5.1

### `gcp_gcs_service_account_private_key_id`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The Private Key ID in the JSON file generated at the creation of the Service Account.
- Introduced in: v3.5.1

### `gcp_gcs_use_compute_engine_service_account`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether to use the Service Account that is bound to your Compute Engine.
- Introduced in: v3.5.1

### `group_provider`

- Default: Empty
- Type: String[]
- Unit: -
- Is mutable: Yes
- Description: The cluster-wide default list of Group Providers, separated by commas. It applies to natively authenticated users, and from v4.2 also to a security integration that sets no `group_provider` property of its own - earlier versions consulted no Group Provider at all in that case. See [Authenticate User Groups](../../user_privs/group_provider.md).
- Introduced in: v3.5

### `group_provider_http_connect_timeout_ms`

- Default: 5000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: Connect timeout for a File Group Provider whose `group_file_url` is an `http://` or `https://` URL. Must be positive. If the server does not accept the connection within this time, the CREATE or ALTER GROUP PROVIDER statement fails and the group provider keeps its previous configuration. Without a bound, a server that never answers would block not only the statement but also journal replay on every FE.
- Introduced in: v4.1.7

### `group_provider_http_read_timeout_ms`

- Default: 30000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: Read timeout for a File Group Provider whose `group_file_url` is an `http://` or `https://` URL. Must be positive. Bounds how long a connected server may stay silent before the fetch fails; see `group_provider_http_connect_timeout_ms` for the failure behavior.
- Introduced in: v4.1.7

### `hdfs_file_system_expire_seconds`

- Default: 300
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: Time-to-live in seconds for an unused cached HDFS/ObjectStore FileSystem managed by HdfsFsManager. The FileSystemExpirationChecker (runs every 60s) calls each HdfsFs.isExpired(...) using this value; when expired the manager closes the underlying FileSystem and removes it from the cache. Accessor methods (for example `HdfsFs.getDFSFileSystem`, `getUserName`, `getConfiguration`) update the last-access timestamp, so expiry is based on inactivity. Lower values reduce idle resource holding but increase reopen overhead; higher values keep handles longer and may consume more resources.
- Introduced in: v3.2.0

### `enable_lake_add_index_fast_path`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to route ADD INDEX and DROP INDEX alters on shared-data tables through the metadata-only fast path, which creates no shadow index. Set this item to `false` to fall back to the regular schema change path. This item is intended as a safety valve; the fast path is the supported default.
- Introduced in: v4.2.0

### `lake_autovacuum_grace_period_minutes`

- Default: 30
- Type: Long
- Unit: Minutes
- Is mutable: Yes
- Description: The time range for retaining historical data versions in a shared-data cluster. Historical data versions within this time range are not automatically cleaned via AutoVacuum after Compactions. You need to set this value greater than the maximum query time to avoid that the data accessed by running queries get deleted before the queries finish. The default value has been changed from `5` to `30` since v3.3.0, v3.2.5, and v3.1.10.
- Introduced in: v3.1.0

### `lake_autovacuum_max_versions_per_round`

- Default: 500
- Type: Long
- Unit: -
- Is mutable: Yes
- Description: Per-round work cap for the incremental (bounded, resumable) AutoVacuum in a shared-data cluster: the maximum number of metadata versions a single AutoVacuum round may commit and propose for a partition. The incremental protocol is always on and cannot be disabled, because the legacy one-shot path cannot safely resume after it (it would stop at the chain holes a bounded round leaves and miss the garbage below them). This value only bounds how much work each round does, so that a large backlog of historical versions drains across many rounds instead of repeatedly timing out a single RPC. Values below `100` are clamped up to `100` (a smaller per-round budget would need too many rounds to drain a backlog). It does not change tablet-to-node routing.
- Introduced in: v4.2.0

### `lake_autovacuum_parallel_partitions`

- Default: 8
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of partitions that can undergo AutoVacuum simultaneously in a shared-data cluster. AutoVacuum is the Garbage Collection after Compactions. Setting it to `0` or a negative value disables AutoVacuum entirely.
- Introduced in: v3.1.0

### `lake_autovacuum_partition_naptime_seconds`

- Default: 180
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: The minimum interval between AutoVacuum operations on the same partition in a shared-data cluster.
- Introduced in: v3.1.0

### `lake_autovacuum_stale_partition_threshold`

- Default: 12
- Type: Long
- Unit: Hours
- Is mutable: Yes
- Description: If a partition has no updates (loading, DELETE, or Compactions) within this time range, the system will not perform AutoVacuum on this partition.
- Introduced in: v3.1.0

### `lake_vacuum_reset_partition_ids`

- Default: (empty)
- Type: String
- Unit: -
- Is mutable: Yes
- Description: A recovery escape hatch for a wedged incremental AutoVacuum in a shared-data cluster: a semicolon-separated list of physical partition IDs (format `id1;id2`) whose incremental vacuum state should be force-reset. When the AutoVacuum daemon next processes a listed partition it discards the in-flight proposal, resume cursor, and tablet generation (while preserving the already-vacuumed retain floor, so the fresh pass does not re-read already-deleted versions), skips that round, and starts a clean pass on the next round. Each ID is consumed exactly once — the daemon removes it from the list immediately after resetting — so a stuck pass is nudged once rather than reset every round. Only the serving leader acts on this item: `ADMIN SET FRONTEND CONFIG` broadcasts the value to every FE, and each FE discards whatever it inherited at the moment it becomes leader, so a request issued shortly before a failover is lost and must be re-issued against the new leader. Leave it empty in normal operation.
- Introduced in: v4.2.0

### `lake_compaction_allow_partial_success`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: If this item is set to `true`, the system will consider the Compaction operation in a shared-data cluster as successful when one of the sub-tasks succeeds.
- Introduced in: v3.5.2

### `lake_compaction_admission_mode`

- Default: `NORMAL`
- Type: String
- Unit: -
- Is mutable: Yes
- Description: Controls admission of new shared-data Compaction jobs. Valid values are `NORMAL` and `ALLOWLIST` (case-sensitive). `NORMAL` ignores `lake_compaction_allow_table_ids` and preserves existing scheduling. `ALLOWLIST` only permits tables listed in `lake_compaction_allow_table_ids`. An invalid mode blocks new jobs and logs a warning. Changes take effect on configuration refresh without a restart and do not cancel or drain running jobs. The existing denylist and task limits apply in both modes, including to manual Compaction.
- Introduced in: v4.2.1

### `lake_compaction_allow_table_ids`

- Default: ""
- Type: String
- Unit: -
- Is mutable: Yes
- Description: Semicolon-separated positive **table IDs**, for example `12345;98765`. Used only in `ALLOWLIST` mode; an empty list permits no tables. Partition IDs and `*` are not supported. A table entry covers all its physical partitions, including future partitions. Invalid input blocks new jobs in `ALLOWLIST` mode and logs a warning; it does not affect `NORMAL` mode. `lake_compaction_disable_ids` takes precedence for both tables and partitions, and `lake_compaction_max_tasks = 0` still disables all new jobs. Changes take effect on configuration refresh without a restart.
- Introduced in: v4.2.1

For a replication migration, keep `lake_compaction_max_tasks = 0` while setting an empty allowlist and switching to `ALLOWLIST`; wait for existing Compaction jobs to finish before starting replication. Restore a nonzero task limit only after the mode has taken effect. Users manage the list manually; no migration-tool changes or automatic list maintenance are required.

Add a table only after **all** its replication transactions are **VISIBLE**, data validation is complete, and no queued, retrying, or future replication remains. Once the table is handed over to target writes or Compaction, do not start replication on it again; drop and recreate the target table if another migration is required. Removing its ID does not restore replication eligibility. This is an operational contract: the allowlist does not implement a replication/Compaction transaction fence or a permanent replication ban.

Use `ADMIN SET FRONTEND CONFIG` for dynamic changes; you do not need to edit each live FE's configuration file for the change to take effect. SQL changes are forwarded to live FEs. To survive restarts and leader changes, persist both parameters with `WITH PERSISTENT` where supported, or through the deployment platform's configuration for containerized deployments. Ensure offline or newly added FEs receive the same settings before they can become leader.

### `lake_compaction_disable_ids`

- Default: ""
- Type: String
- Unit: -
- Is mutable: Yes
- Description: The table or partition list of which compaction is disabled in shared-data mode. The format is `tableId1;partitionId2`, seperated by semicolon, for example, `12345;98765`.
- Introduced in: v3.4.5, v3.5.0

### `lake_compaction_history_size`

- Default: 20
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The number of recent successful Compaction task records to keep in the memory of the Leader FE node in a shared-data cluster. You can view recent successful Compaction task records using the `SHOW PROC '/compactions'` command. Note that the Compaction history is stored in the FE process memory, and it will be lost if the FE process is restarted.
- Introduced in: v3.1.0

### `lake_compaction_max_parallel_default`

- Default: 5 (v4.2.0 and earlier: 3)
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Default max parallel compaction subtasks per tablet when `lake_compaction_max_parallel` is not specified in table properties. `0` means disable parallel compaction. This config is used as the default value for the table property `lake_compaction_max_parallel`. From v4.2.1 onwards, the default value is changed from `3` to `5`.

### `lake_compaction_max_tasks`

- Default: -1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of concurrent Compaction tasks allowed in a shared-data cluster. Setting this item to `-1` indicates to calculate the concurrent task number in an adaptive manner. Setting this value to `0` will disable compaction.
- Introduced in: v3.1.0

### `lake_compaction_score_selector_min_score`

- Default: 10.0
- Type: Double
- Unit: -
- Is mutable: Yes
- Description: The Compaction Score threshold for automatic Compaction in a shared-data cluster. Automatic Compaction requires a partition score greater than `0` and greater than or equal to this threshold. Partitions with a score of `0` are skipped even when this parameter is set to `0`. Manual Compaction and other priority requests bypass these score checks.
- Introduced in: v3.1.0

### `lake_compaction_score_upper_bound`

- Default: 2000
- Type: Long
- Unit: -
- Is mutable: Yes
- Description: The upper limit of the Compaction Score for a partition in a shared-data cluster. `0` indicates no upper limit. This item only takes effect when `lake_enable_ingest_slowdown` is set to `true`. When the Compaction Score of a partition exceeds this upper limit, incoming loading tasks will be rejected. From v3.3.6 onwards, the default value is changed from `0` to `2000`.
- Introduced in: v3.2.0

### `lake_compaction_interval_ms_on_success`

- Default: 10000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: The interval before triggering the next Compaction for a partition in a shared-data cluster after a successful Compaction on that partition. The alias is `lake_min_compaction_interval_ms_on_success`.
- Introduced in: v3.2.0

### `lake_enable_balance_tablets_between_workers`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to balance the number of tablets among Compute Nodes during the tablet migration of cloud-native tables in a shared-data cluster. `true` indicates to balance the tablets among Compute Nodes, and `false` indicates to disabling this feature.
- Introduced in: v3.3.4

### `lake_enable_ingest_slowdown`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable Data Ingestion Slowdown in a shared-data cluster. When Data Ingestion Slowdown is enabled, if the Compaction Score of a partition exceeds `lake_ingest_slowdown_threshold`, loading tasks on that partition will be throttled down. This configuration only takes effect when `run_mode` is set to `shared_data`. From v3.3.6 onwards, the default value is chenged from `false` to `true`.
- Introduced in: v3.2.0

### `lake_ingest_slowdown_threshold`

- Default: 100
- Type: Long
- Unit: -
- Is mutable: Yes
- Description: The Compaction Score threshold that triggers Data Ingestion Slowdown in a shared-data cluster. Data Ingestion Slowdown only takes effect when `lake_enable_ingest_slowdown` is set to `true`. This threshold is also used by tablet splitting, regardless of `lake_enable_ingest_slowdown`: when only some of the tablets in a partition are split and the Compaction Score of the partition exceeds this threshold, the running Compaction of the partition is not cancelled right away. It is cancelled only if it is still running 10 minutes after it becomes the only thing the split waits for.
- Introduced in: v3.2.0

### `publish_version_max_threads`

- Default: 512
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of threads for Version Publish tasks in a shared-data cluster. From v4.0.5 and v4.1.0 onwards, this item is renamed from `lake_publish_version_max_threads` to `publish_version_max_threads`. The old name is still accepted as an alias.
- Introduced in: v3.2.0

### `lake_publish_version_timeout_ms`

- Default: 60000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The timeout of the Version Publish RPC of a transaction in a shared-data cluster. It bounds both how long the FE waits for the compute node to answer and the deadline the compute node applies to the publish task itself, so the two always move together. Raise it when a publish legitimately needs longer than the default, for example when a single transaction publishes a large number of tablets and the transaction fails with a publish timeout.
- Introduced in: v4.1.8

### `slow_publish_partition_log_threshold_ms`

- Default: 3000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: The threshold above which `PublishVersionDaemon` logs a per-phase breakdown (`executor_queue` + `db_lock_wait` + `fe_prep` + `rpc`) of a slow partition publish at the WARN level. Lower this value to capture sub-second jitter when investigating publish latency on a live cluster; raise it to silence routine slow-but-acceptable publishes. There is no behavior change at the default value.
- Introduced in: v4.1.2

### `meta_sync_force_delete_shard_meta`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to allow deleting the metadata of the shared-data cluster directly, bypassing cleaning the remote storage files. It is recommended to set this item to `true` only when there is an excessive number of shards to be cleaned, which leads to extreme memory pressure on the FE JVM. Note that the data files belonging to the shards or tablets cannot be automatically cleaned after this feature is enabled.
- Introduced in: v3.2.10, v3.3.3

### `run_mode`

- Default: `shared_nothing`
- Type: String
- Unit: -
- Is mutable: No
- Description: The running mode of the StarRocks cluster. Valid values: `shared_data` and `shared_nothing` (Default).
  - `shared_data` indicates running StarRocks in shared-data mode.
  - `shared_nothing` indicates running StarRocks in shared-nothing mode.

  > **CAUTION**
  >
  > - You cannot adopt the `shared_data` and `shared_nothing` modes simultaneously for a StarRocks cluster. Mixed deployment is not supported.
  > - DO NOT change `run_mode` after the cluster is deployed. Otherwise, the cluster fails to restart. The transformation from a shared-nothing cluster to a shared-data cluster or vice versa is not supported.

- Introduced in: -

### `shard_group_clean_threshold_sec`

- Default: 3600
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: The time before FE cleans the unused tablet and shard groups in a shared-data cluster. Tablets and shard groups created within this threshold will not be cleaned.
- Introduced in: -

### `star_mgr_meta_sync_interval_sec`

- Default: 600
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: The interval at which FE runs the periodical metadata synchronization with StarMgr in a shared-data cluster.
- Introduced in: -

### `starmgr_grpc_server_max_worker_threads`

- Default: 1024
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of threads that run the gRPC server handlers in the FE starmgr module. The pool keeps one thread per CPU core and starts more threads only when all of its threads are busy. Extra threads exit after they are idle for 60 seconds. When this many threads are busy, new calls wait in a queue. Valid values: 1 or more. A value of 0 or less is rejected, both in `fe.conf` and by `ADMIN SET FRONTEND CONFIG`.
- Introduced in: v4.0.0, v3.5.8

### `starmgr_grpc_timeout_seconds`

- Default: 5
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description:
- Introduced in: -

### `starmgr_grpc_client_enable_http_proxy`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: In a shared-data cluster, whether the gRPC connections that StarMgr in the FE opens to the CNs, and that the FE opens to StarMgr, go through an HTTP proxy. The FE takes the proxy from the JVM proxy settings, such as `-Dhttps.proxyHost`, not directly from the `http_proxy` or `https_proxy` environment variables. The default value `false` makes these connections ignore the JVM proxy settings and connect directly, so a proxy configured for other outbound traffic of the FE cannot capture the traffic between cluster nodes. Set this item to `true` only if these connections must go through the proxy, as they did in earlier versions. This item does not affect other outbound traffic of the FE. The FE reads this item once at startup, so a change takes effect only after the FE restarts. For the connections that CNs open, see the BE parameter `starlet_grpc_client_enable_http_proxy`.
- Introduced in: v4.2.1

### `star_client_get_shard_info_batch_size`

- Default: 1024
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of tablets that the FE looks up in one StarMgr request when it resolves the Compute Nodes of many tablets at once in a shared-data cluster, for example when it plans a query or a load on a large table, or when AutoVacuum cleans up a partition or the FE deletes tablets. A larger lookup is split into consecutive requests of at most this many tablets. StarMgr holds a lock on its tablet metadata while it answers one request, which blocks StarMgr metadata changes and, on Follower FEs, the replay of StarMgr metadata. A request for all tablets of a large table can therefore stall them for seconds. A smaller value shortens each stall at the cost of more requests. Values less than `1` are treated as `1`.
- Introduced in: v4.1.8

### `lake_scheduler_enable_colocate_group_sample`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether the tablet scheduler estimates a large colocate group's replica distribution by sampling its tablets, instead of scanning every tablet in the group. When a tablet that belongs to a colocate group is scheduled, the scheduler builds a per-Compute Node replica histogram over the whole group to decide where the new replica goes. For a group with tens of thousands of tablets, that full scan dominates the scheduling cost, even though a healthy colocate group is uniformly placed and every tablet in it reports the same signal. When this item is set to `true`, the scheduler instead draws `lake_scheduler_colocate_group_sample_size` random tablets from any group larger than `lake_scheduler_colocate_group_sample_threshold` and scales the sampled per-Compute Node counts up to the full group size. A healthy, fully placed colocate group has all of its tablets on the same Compute Nodes, so the sample reproduces the true distribution exactly; a group that is mid-rebalance incurs a bounded error that at worst produces a sub-optimal (never invalid) placement, which the background tablet balancer later reconciles. Only colocate groups are sampled. Set this item to `false` to always scan every tablet.
- Introduced in: v4.1.5

### `lake_scheduler_colocate_group_sample_threshold`

- Default: 256
- Type: Int
- Unit: Count
- Is mutable: Yes
- Description: The minimum number of tablets a colocate group must exceed before the scheduler samples it. Groups at or below this size are always scanned in full, because the full scan is already cheap and sampling would only add error. This item takes effect only when `lake_scheduler_enable_colocate_group_sample` is set to `true`.
- Introduced in: v4.1.5

### `lake_scheduler_colocate_group_sample_size`

- Default: 128
- Type: Int
- Unit: Count
- Is mutable: Yes
- Description: The number of tablets sampled when a colocate group exceeds `lake_scheduler_colocate_group_sample_threshold`. A larger sample reduces the estimation error for a skewed (mid-rebalance) group but costs more per scheduling decision, so it trades scheduling latency for placement precision. The value should stay well below `lake_scheduler_colocate_group_sample_threshold`, otherwise sampling saves little over a full scan. This item takes effect only when `lake_scheduler_enable_colocate_group_sample` is set to `true`.
- Introduced in: v4.1.5

### `lake_scheduler_colocate_group_sample_empty_fallback_percent`

- Default: 40
- Type: Int
- Unit: Percent
- Is mutable: Yes
- Description: The density guard for colocate group sampling, expressed as the maximum tolerated percentage of empty draws. A sampled tablet is an empty draw when it holds no replica on a candidate Compute Node, that is, it is not placed yet or is not on that Compute Node. If more than this percentage of the sample is empty, the group is too sparsely placed for the sample to represent its true distribution, which is what happens while a group is still bulk filling from empty, so the scheduler discards the sample and falls back to a full scan. Equivalently, the sample is trusted only when at least (100 - this value)% of the sampled tablets are placed on a candidate Compute Node, so a lower value is more conservative and demands a denser group before sampling. A stable, fully placed group yields close to 0% empty draws and always takes the fast sampled path regardless of this value, so this item only governs the bulk-fill transient. Set it to `100` to never fall back. This item takes effect only when `lake_scheduler_enable_colocate_group_sample` is set to `true`.
- Introduced in: v4.1.5

### `lake_enable_incremental_shard_replica_journal`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether StarMgr journals a replica-only tablet change as a replica delta instead of a full tablet snapshot. Adding, removing, or transitioning a single replica otherwise re-serializes the entire tablet metadata entry, including its file path, storage credentials, properties, and every replica, of which roughly 95% describes state that no replica operation can change. On a cluster that schedules tablets heavily, those snapshots dominate the metadata journal. Every FE that offers this item understands the delta entry on replay, and only the writer is gated by it, so a cluster becomes able to replay the entry by first deploying a version that offers this item with the item left as `false`, and only then setting it to `true`. Do not enable it while any FE in the cluster still runs an earlier version: such an FE skips every replica update rather than one, and writes the resulting divergence into its own checkpoint without reporting a failure. To roll back, set this item to `false`, force a metadata checkpoint so that the image absorbs the entries already written, and only then downgrade, because setting it to `false` does not retract what is already in the journal. Only the Leader FE's value has any effect, and changing it at runtime is safe, because a journal that carries both entry kinds replays correctly.
- Introduced in: v4.2.0

### `lake_enable_light_weight_tablet_creation`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable light-weight tablet creation by default for newly created cloud-native tables. This item is used as the value of the table property `light_weight_tablet_creation` when the property is not specified at table creation. When light-weight tablet creation is enabled, creating tablets for new partitions, schema changes, and rollups skips writing the initial tablet metadata to object storage, and the metadata is fetched from FE when it is first needed.
- Introduced in: v4.2.0

### `lake_enable_worker_shard_reverse_index`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether StarMgr maintains a Compute Node to tablets reverse index. Rescheduling the tablets of a restarted Compute Node and validating the replicas that a Compute Node reports on each heartbeat otherwise both scan the whole tablet map and test each tablet for a replica on that Compute Node, which costs time proportional to the number of tablets in the cluster for each Compute Node. With the index, they cost only the Compute Node's own tablet count. The index is derived state: it is rebuilt from the tablet map when the metadata image loads and is maintained under the same lock from then on, and when this item is `false` it is neither built nor held, so leaving it disabled costs nothing. StarMgr reads this item once while the metadata image loads, so a change takes effect only after the FE restarts.
- Introduced in: v4.2.0

### `lake_online_rewrite_partition_retry_timeout_second`

- Default: 600
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: How long an online rewrite of a shared-data range-distribution table keeps retrying one partition's rewrite `INSERT` after it fails, before cancelling the whole job. An online rewrite — a range sort-key schema change, a range rollup, or a materialized view sort-key rewrite — rebuilds data one partition per alter-scheduler tick, so a compute node that restarts or crashes while one of those `INSERT` statements is in flight fails that partition. Within this window the job re-runs only the failed partition on a later tick and keeps every partition it has already rewritten; once the window is exhausted the job is cancelled and reports the last rewrite error. The window is spent only by that partition's own failed attempts, each charged for how long it ran plus one `alter_scheduler_interval_millisecond`, and the job is cancelled as soon as an attempt's charge reaches it. A partition always gets at least one retry, even when that single attempt already costs more than the whole window — otherwise a rewrite that legitimately runs longer than the window would be cancelled by its first transient failure. Time the partition spends waiting rather than failing — because no compute node is available to run the rewrite, or because a committed rewrite is waiting to publish — does not consume it, and neither does time the job spends on a different partition; such waits are bounded by `alter_table_timeout_second` instead. Set this item to a value larger than the time a compute node takes to become available again. Keep it well below `alter_table_timeout_second`, because compaction on the table is deferred for as long as the online rewrite runs. Set this item to `0` to cancel the job on the first failure.
- Introduced in: v4.2.0

## Data Lake

### `files_enable_insert_push_down_column_type`

- Default: true
- Alias: `files_enable_insert_push_down_schema`
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: When enabled, StarRocks pushes target table column types down to the `files()` table function for `INSERT INTO target_table SELECT ... FROM files()` operations. Only the types of columns already inferred from the files are rewritten; no columns are added or removed. Complex types are skipped. This reduces type-mismatch errors caused by imprecise file-based type inference. For full schema push-down (column names and types), use the INSERT property `enable_push_down_schema`.
- Introduced in: v3.4.0, v3.5.0

### `hdfs_read_buffer_size_kb`

- Default: 8192
- Type: Int
- Unit: Kilobytes
- Is mutable: Yes
- Description: Size of the HDFS read buffer in kilobytes. StarRocks converts this value to bytes (`<< 10`) and uses it to initialize HDFS read buffers in `HdfsFsManager` and to populate the thrift field `hdfs_read_buffer_size_kb` sent to BE tasks (e.g., `TBrokerScanRangeParams`, `TDownloadReq`) when broker access is not used. Increasing `hdfs_read_buffer_size_kb` can improve sequential read throughput and reduce syscall overhead at the cost of higher per-stream memory usage; decreasing it reduces memory footprint but may lower IO efficiency. Consider workload (many small streams vs. few large sequential reads) when tuning.
- Introduced in: v3.2.0

### `hdfs_write_buffer_size_kb`

- Default: 1024
- Type: Int
- Unit: Kilobytes
- Is mutable: Yes
- Description: Sets the HDFS write buffer size (in KB) used for direct writes to HDFS or object stores when not using a broker. The FE converts this value to bytes (`<< 10`) and initializes the local write buffer in HdfsFsManager, and it is propagated in Thrift requests (e.g., TUploadReq, TExportSink, sink options) so backends/agents use the same buffer size. Increasing this value can improve throughput for large sequential writes at the cost of more memory per writer; decreasing it reduces per-stream memory usage and may lower latency for small writes. Tune alongside `hdfs_read_buffer_size_kb` and consider available memory and concurrent writers.
- Introduced in: v3.2.0

### `lake_batch_publish_max_version_num`

- Default: 10
- Type: Int
- Unit: Count
- Is mutable: Yes
- Description: Sets the upper bound on how many consecutive transaction versions may be grouped together when building a publish batch for lake (cloud‑native) tables. The value is passed to the transaction graph batching routine (see getReadyToPublishTxnListBatch) and caps the candidate range size for a TransactionStateBatch. Larger values can increase publish throughput by batching more commits, but increase the scope of an atomic publish (longer visibility latency and larger rollback surface) and a batch can end before reaching this limit. A batch ends before a replication or DELETE transaction, which is published on its own, and before a transaction that writes multiple tables when `lake_enable_batch_publish_multi_table` is `false`. It also ends where a partition's versions are not consecutive (for example, because a schema change occupied a version) or its loaded materialized indexes change, and before a transaction on a dropped table. When `lake_enable_batch_publish_retry_freeze` is `true`, a retried batch contains only the transactions of the earlier attempt. Tune according to workload and visibility/latency requirements.
- Introduced in: v3.2.0

### `lake_batch_publish_min_version_num`

- Default: 1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Deprecated. From v4.2.1 onwards, this parameter no longer takes effect. It is kept only so that an existing setting in **fe.conf** or an `ADMIN SET FRONTEND CONFIG` statement on it does not fail. In shared-data mode, batch publish starts a batch in each round from every committed transaction that no longer waits for another transaction, and publishes the batch whatever its size, with at most `lake_batch_publish_max_version_num` transactions in a batch. Previously, this parameter set the minimum number of transactions in a batch, and a batch below the minimum was not published in that round. A batch that could never reach the minimum, for example the last loads into a table that receives no more loads, or loads queued behind a transaction that writes multiple tables, was skipped in every round: its committed transactions never became visible, and later loads into the same tables waited behind them.
- Introduced in: v3.2.0

### `lake_publish_version_retry_interval_ms`

- Default: 1000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: Minimum interval before PublishVersionDaemon retries a partition whose last publish attempt failed, in shared-data (lake) mode. It applies to both the single-transaction and the batch publish path. Only a partition that actually failed waits: a partition that publishes on its first attempt is never delayed, and a partition that is merely waiting for an earlier version to become visible is not treated as a failure. Raising this value reduces the load a persistently failing publish puts on the leader and on object storage, at the cost of a slower recovery once the underlying problem clears. Setting it to `0` retries on every daemon tick, which is the behavior from before the backoff existed. A negative value is treated as `0`.
- Introduced in: v4.2.0

### `lake_enable_batch_publish_version`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: When enabled, PublishVersionDaemon batches ready transactions for the same Lake (shared-data) table/partition and publishes their versions together instead of issuing per-transaction publishes. In RunMode shared-data, the daemon calls getReadyPublishTransactionsBatch() and uses publishVersionForLakeTableBatch(...) to perform grouped publish operations (reducing RPCs and improving throughput). When disabled, the daemon falls back to per-transaction publishing via publishVersionForLakeTable(...). The implementation coordinates in-flight work using internal sets to avoid duplicate publishes when the switch is toggled and is affected by the thread pool sizing via `publish_version_max_threads`.
- Introduced in: v3.2.0

### `lake_enable_batch_publish_multi_table`

- Default: true (v4.2.0 and earlier: false)
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to allow batch publish to group consecutive multi-table transactions into one publish operation. This benefits workloads that commit small atomic transactions spanning the same group of tables at a high rate (for example, CDC pipelines fanning out to multiple tables), where per-transaction publishing serializes on the shared table dependency chain and inflates the commit-to-visible latency. Effective only when `lake_enable_batch_publish_version` is `true`. From v4.2.1 onwards, the default value is changed from `false` to `true`. FE nodes running a version earlier than v4.1.5 do not support this feature: when such an FE replays a multi-table transaction batch, it applies the visible log of the first table only. Therefore, when you upgrade the cluster from such a version, set this parameter to `false` in **fe.conf** of each upgraded FE node until all FE nodes are upgraded, because a Leader FE failover during the upgrade can make an upgraded FE node the Leader while older FE nodes are still running. When you downgrade the cluster to such a version, set this parameter to `false`, wait until all transactions committed before the change have become visible, and then create the metadata snapshot.
- Introduced in: v4.1.5

### `lake_enable_batch_publish_retry_freeze`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to retry a batch publish of a shared-data table that did not finish with only the transactions of that attempt, including a batch of one transaction, so that the retry does not take in the transactions committed since. Without it, the retry batch is rebuilt from scratch and takes in those transactions, so the new version of every partition changes and the work the earlier attempt finished at the old version cannot be reused. Set it to `false` to rebuild retry batches as before, from the next publish round. Effective only when `lake_enable_batch_publish_version` is `true`.
- Introduced in: v4.2.1

### `lake_enable_tablet_creation_optimization`

- Default: false
- Type: boolean
- Unit: -
- Is mutable: Yes
- Description: Deprecated. This parameter no longer takes effect. It is kept only so that an existing setting in **fe.conf** or an `ADMIN SET FRONTEND CONFIG` statement on it does not fail. In shared-data mode, the table property `file_bundling` alone decides how a cloud-native table or materialized view writes the initial tablet metadata of a new partition: with `file_bundling` enabled, all tablets under a physical partition share a single tablet metadata (except in a table that uses range distribution, whose tablets each carry their own key range); otherwise, each tablet gets its own. Rollup and schema-change jobs always write the metadata per tablet. If the table property `light_weight_tablet_creation` is enabled, no initial tablet metadata is written at creation time in either case. Previously, enabling this parameter also gave the shared tablet metadata to tables without `file_bundling`, where a rollup or schema-change job could overwrite the tablet metadata of the existing index in the same partition. Partitions created while this parameter was enabled remain readable.
- Introduced in: v3.3.1, v3.4.0, v3.5.0

### `lake_create_tablet_max_retries`

- Default: 1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of retry attempts for failed create-tablet tasks in shared-data mode. When a CN is unreachable or down during table creation, the failed tasks are retried on an alternative alive CN. Only send-phase failures (RPC errors, node down) are retried; CN-reported errors and timeouts are not retried. Set to `0` to disable retry.
- Introduced in: v4.1

### `lake_use_combined_txn_log`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: When this item is set to `true`, the system allows Lake tables to use the combined transaction log path for relevant transactions. Available for shared-data clusters only.
- Introduced in: v3.3.7, v3.4.0, v3.5.0

### `lake_vector_index_build_warehouse`

- Default: `default_warehouse`
- Type: String
- Unit: -
- Is mutable: Yes
- Description: Warehouse used to run asynchronous vector index build tasks in shared-data clusters. Set this item to a non-default warehouse name to isolate vector index builds from query and load workloads. If the configured warehouse is `default_warehouse`, empty, missing, or unavailable, StarRocks uses the table's recorded background warehouse and finally falls back to the default warehouse.
- Introduced in: v4.2.0

### `lake_vi_build_load_tail_delay_ms`

- Default: 300000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: Delay before dispatching async vector index build for a tablet whose latest pending version is load-only (no pending compaction product). Within this window, if a new compaction arrives, its version is built together with the tail; compaction products themselves are always dispatched immediately. Only effective in shared-data mode for tables with an async vector index.
- Introduced in: v4.2.0

### `lake_repair_metadata_fetch_max_version_batch_size`

- Default: 160
- Type: Long
- Unit: -
- Is mutable: Yes
- Description: The maximum batch size for version scanning when fetching tablet metadata during lake tablet repair. The batch size starts at 5 and grows exponentially (doubling each iteration) up to this maximum. A larger value allows more versions to be fetched in a single batch, which can improve repair efficiency by leveraging file existence caching across versions. If set to a value less than 5, it will be clamped to 5 at runtime.
- Introduced in: v3.5.16, v4.0.9

### `lake_enable_drop_tablet_cache`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: In shared-data mode, clears the cache on BE/CN before the underlying data is actually deleted.
- Introduced in: v4.0


### `enable_iceberg_commit_queue`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable commit queue for Iceberg tables to avoid concurrent commit conflicts. Iceberg uses optimistic concurrency control (OCC) for metadata commits. When multiple threads concurrently commit to the same table, conflicts can occur with errors like: "Cannot commit: Base metadata location is not same as the current table metadata location". When enabled, each Iceberg table has its own single-threaded executor for commit operations, ensuring that commits to the same table are serialized and preventing OCC conflicts. Different tables can commit concurrently, maintaining overall throughput. This is a system-level optimization to improve reliability and should be enabled by default. If disabled, concurrent commits may fail due to optimistic locking conflicts.
- Introduced in: v4.1.0

### `iceberg_commit_queue_timeout_seconds`

- Default: 300
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: The timeout in seconds for waiting for an Iceberg commit operation to complete. When using the commit queue (`enable_iceberg_commit_queue=true`), each commit operation must complete within this timeout. If a commit takes longer than this timeout, it will be cancelled and an error will be raised. Factors that affect commit time include: number of data files being committed, metadata size of the table, performance of the underlying storage (e.g., S3, HDFS).
- Introduced in: v4.1.0

### `iceberg_rewrite_commit_max_retries`

- Default: 5
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: How many more times the commit of an Iceberg `rewrite_data_files` is retried on a freshly loaded table after Iceberg's own commit retries (table property `commit.retry.num-retries`) all lose to concurrent commits from other writers, for example a streaming job that keeps appending to the table. The retries back off exponentially from 1 second up to 30 seconds. Conflicting changes, such as a concurrent delete on a file being rewritten, are never retried. `0` disables these retries. The whole commit must still finish within `iceberg_commit_queue_timeout_seconds`.
- Introduced in: v4.2.1

### `iceberg_commit_queue_max_size`

- Default: 1000
- Type: Int
- Unit: Count
- Is mutable: No
- Description: The maximum number of pending commit operations per Iceberg table. When using the commit queue (`enable_iceberg_commit_queue=true`), this limits the number of commit operations that can be queued for a single table. When the limit is reached, additional commit operations will execute in the caller thread (blocking until capacity available). This configuration is read at FE startup and applies to newly created table executors. Requires FE restart to take effect. Increase this value if you expect many concurrent commits to the same table. If this value is too low, commits may block in the caller thread during high concurrency.
- Introduced in: v4.1.0

### `deltalake_checkpoint_meta_cache_global_memory_ratio`

- Default: 0
- Type: Double
- Unit: -
- Is mutable: No
- Description: The share of the FE JVM heap for one Delta Log Checkpoint file cache shared by all Delta Lake catalogs, so that its total stays within this bound however many catalogs there are. `0` (default) keeps a cache per catalog, bounded by the catalog property `deltalake_checkpoint_meta_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored. Valid values are from `0` to `1`. Changing this item requires an FE restart.
- Introduced in: -

### `deltalake_json_meta_cache_global_memory_ratio`

- Default: 0
- Type: Double
- Unit: -
- Is mutable: No
- Description: The share of the FE JVM heap for one Delta Log JSON file cache shared by all Delta Lake catalogs. `0` (default) keeps a cache per catalog, bounded by the catalog property `deltalake_json_meta_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored. Valid values are from `0` to `1`. Changing this item requires an FE restart.
- Introduced in: -

### `iceberg_data_file_cache_global_memory_ratio`

- Default: 0
- Type: Double
- Unit: -
- Is mutable: No
- Description: The share of the FE JVM heap for one data file Manifest cache shared by all Iceberg catalogs, so that its total stays within this bound however many catalogs there are. `0` (default) keeps a cache per catalog, bounded by the catalog property `iceberg_data_file_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored. Valid values are from `0` to `1`. Changing this item requires an FE restart.
- Introduced in: -

### `iceberg_delete_file_cache_global_memory_ratio`

- Default: 0
- Type: Double
- Unit: -
- Is mutable: No
- Description: The share of the FE JVM heap for one delete file Manifest cache shared by all Iceberg catalogs; the delete file indexes built from them get the same share in a cache of their own. `0` (default) keeps both caches per catalog, bounded by the catalog property `iceberg_delete_file_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored. Valid values are from `0` to `1`. Changing this item requires an FE restart.
- Introduced in: -

### `iceberg_partition_cache_global_memory_ratio`

- Default: 0
- Type: Double
- Unit: -
- Is mutable: No
- Description: The share of the FE JVM heap for one partition cache shared by all Iceberg catalogs. `0` (default) keeps a cache per catalog, bounded by the catalog property `iceberg_partition_cache_memory_usage_ratio`. When it is greater than `0`, that catalog property is ignored. Valid values are from `0` to `1`. Changing this item requires an FE restart.
- Introduced in: -

### `iceberg_metadata_table_payload_mode`

- Default: 1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: How the FE sends the Iceberg table and predicate of a metadata table query (such as `$files`, `$snapshots`, and `$partitions`) to the BEs and CNs. The FE always sends them as Java-serialized objects, which a BE can fail to read when it runs another build than the FE with another Iceberg version, as during a rolling upgrade. `0`: only the Java-serialized form. `1`: while some alive BE or CN reports another build than the FE, the FE also sends a JSON form that any build can read, and those nodes read it. `2`: the FE always sends the JSON form and every BE and CN reads it. Use `2` for testing only.
- Introduced in: v4.2.1

### `iceberg_remove_orphan_files_min_retention_seconds`

- Default: 86400
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: The `older_than` argument of the `remove_orphan_files` procedure must be earlier than `current time - this value`. A later `older_than` is rejected, because deleting files that recent can remove data that a concurrent write has not committed yet and leave the table unreadable. Only an explicit `older_than` is bounded; omitting it keeps the procedure's own 7-day default. Lower this value only when nothing writes to the table while the procedure runs.
- Introduced in: v4.1.5

##### lake_balance_tablets_threshold

- Default: 0.15
- Type: Double
- Unit: -
- Is mutable: Yes
- Description: The threshold the system used to judge the tablet balance among workers in a shared-data cluster, The imbalance factor is calculated as `f = (MAX(tablets) - MIN(tablets)) / AVERAGE(tablets)`. If the factor is greater than `lake_balance_tablets_threshold`, a tablet balance will be triggered. This item takes effect only when `lake_enable_balance_tablets_between_workers` is set to `true`.
- Introduced in: v3.3.4

## Other

### `agent_task_resend_wait_time_ms`

- Default: 5000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: The duration the FE must wait before it can resend an agent task. An agent task can be resent only when the gap between the task creation time and the current time exceeds the value of this parameter. This parameter is used to prevent repetitive sending of agent tasks.
- Introduced in: -

### `allow_system_reserved_names`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to allow users to create columns whose names are initiated with `__op` and `__row`. To enable this feature, set this parameter to `TRUE`. Please note that these name formats are reserved for special purposes in StarRocks and creating such columns may result in undefined behavior. Therefore this feature is disabled by default.
- Introduced in: v3.2.0

### `auth_token`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The token that is used for identity authentication within the StarRocks cluster to which the FE belongs. If this parameter is left unspecified, StarRocks generates a random token for the cluster at the time when the leader FE of the cluster is started for the first time.
- Introduced in: -

### `authentication_failure_cache_capacity`

- Default: 1024
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: How many rejected credentials `authentication_failure_cache_ttl_second` remembers at most. It bounds the memory a client - or an attacker cycling usernames - can occupy; the oldest entries are evicted first.
- Introduced in: v4.2, v4.1.6

### `authentication_failure_cache_ttl_second`

- Default: 10
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: How long a credential rejected by the security integration chain is remembered, so that a client retrying the same wrong password does not produce one LDAP bind per attempt - which is what drives Active Directory's `badPwdCount` toward locking the account out. The cache key includes a hash of the credential, so correcting the password takes effect immediately instead of after the TTL, and a failure caused by the directory being unreachable is never cached. Set to `0` to disable.
- Introduced in: v4.2, v4.1.6

### `authentication_group_case_insensitive`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether a group name from a login matches a `GRANT ... TO EXTERNAL GROUP` entry or a `permitted_groups` entry that differs from it only in case. On by default because an LDAP `cn` is case-insensitive in the directory, so a GRANT written in another case than the directory returns must not silently have no effect. Set it to `false` when the identity system behind the groups distinguishes them by case, for example groups read from a JWT claim, so that `Admins` and `admins` stay two groups. Only the comparison is affected: the names are stored and shown exactly as they arrived, and handed to Apache Ranger unchanged.
- Introduced in: v4.2

### `authentication_ldap_case_insensitive`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether the StarRocks-side matching of an LDAP/AD user name is relaxed to ignore case. When this item is set to `true`, a login whose name differs only in case from a user created with `AUTHENTICATION_LDAP_SIMPLE` still resolves to that user, so its per-user DN and the roles granted to it apply; and a login authenticated by an LDAP security integration takes its session identity from the name held by the directory rather than the one typed by the client. Because this both widens which stored user a login may resolve to and changes the value reported by `current_user()` and `SHOW PROCESSLIST`, it is disabled by default. Users authenticated by native password, JWT, or OAuth2 are never affected. If two users created with `AUTHENTICATION_LDAP_SIMPLE` have names that differ only in case, a login matching both of them is refused rather than resolved to either. Group names are matched without regard to case independently of this item.
- Introduced in: v4.1.7

### `authentication_ldap_simple_max_retries`

- Default: 2
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Maximum additional retries per Bind or root-bind/search operation. Valid range: [0, 5]. Zero means one attempt without retries.

### `authentication_ldap_simple_retry_interval_ms`

- Default: 200
- Type: Int
- Unit: ms
- Is mutable: Yes
- Description: Base retry backoff interval. Valid range: [1, 10000]. The delay doubles after each failed attempt and is capped at 10000 ms. Resources from a failed search are closed before waiting. Only transient connection failures and recognized JNDI response read timeouts are retried. Credential, permission, DN, configuration, and TLS validation failures are not retried for the same operation. Thread interruption stops retries and DN pattern fallback.

Values are read at the start of each Bind or search operation. Changes apply to subsequent operations without restarting FE. These settings apply to LDAP authentication, not LDAP Group Provider, and do not guarantee a deadline for an entire login, including multiple DN patterns.

The existing `authentication_ldap_simple_conn_timeout_ms` and `authentication_ldap_simple_conn_read_timeout_ms` retain their default of 30000 ms. Both accept values in [1, 300000]. Depending on the JDK, initial Bind and LDAPS handshake waits can use the connection timeout rather than the read timeout.

### `authentication_ldap_simple_bind_base_dn`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: Yes
- Description: The base DN, which is the point from which the LDAP server starts to search for users' authentication information.
- Introduced in: -

### `authentication_ldap_simple_bind_dn_pattern`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: Yes
- Description: The DN pattern for direct bind authentication. Use `${USER}` as a placeholder for the username. The pattern must produce a valid LDAP Distinguished Name (DN); UPN-style patterns like `${USER}@domain` are not supported. For example, `uid=${USER},ou=People,dc=example,dc=com`. Multiple patterns can be separated by semicolons, and the system will try each pattern in order until one succeeds. When set, the search step is skipped and the system binds directly with the constructed DN.

### `authentication_ldap_simple_bind_root_dn`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: Yes
- Description: The administrator DN used to search for users' authentication information.
- Introduced in: -

### `authentication_ldap_simple_bind_root_pwd`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: Yes
- Description: The password of the administrator used to search for users' authentication information.
- Introduced in: -

### `authentication_ldap_simple_conn_read_timeout_ms`

- Default: 30000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: Socket read timeout for the LDAP bind performed by `authentication_ldap_simple`. See `authentication_ldap_simple_conn_timeout_ms`.
- Introduced in: v4.2, v4.1.6

### `authentication_ldap_simple_conn_timeout_ms`

- Default: 30000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: TCP connect timeout for the LDAP bind performed by `authentication_ldap_simple`. Without it the bind falls back to the operating system's TCP timeout, which can hold the thread serving the request - an HTTP worker or a Thrift handler, now that a security integration also authenticates those channels - for minutes when the directory is unreachable. Lower it if authentication has to fail fast.
- Introduced in: v4.2, v4.1.6

### `authentication_ldap_simple_group_source`

- Default: group_provider
- Type: String
- Unit: -
- Is mutable: Yes
- Description: Cluster-wide default for where the groups of an LDAP-authenticated user come from. Valid values: `group_provider` (only the configured group providers, the behavior of earlier versions), `memberof` (only the group membership attribute of the user's own LDAP entry), `both` (the union of the two). A security integration property of the same name overrides this value. An illegal value is treated as `group_provider` and logged at ERROR level, so that a typo cannot lock every LDAP user out.
- Introduced in: v4.1.6

### `authentication_ldap_simple_memberof_attr`

- Default: memberOf
- Type: String
- Unit: -
- Is mutable: Yes
- Description: Cluster-wide default for the name of the attribute on the user entry that carries its group membership, used when `authentication_ldap_simple_group_source` is `memberof` or `both`. `memberOf` fits Active Directory and OpenLDAP with the `memberof` overlay installed; Oracle Directory Server and 389 Directory Server use `isMemberOf`. A security integration property of the same name overrides this value.
- Introduced in: v4.1.6

### `authentication_ldap_simple_server_host`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: Yes
- Description: The host on which the LDAP server runs.
- Introduced in: -

### `authentication_ldap_simple_server_port`

- Default: 389
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The port of the LDAP server.
- Introduced in: -

### `authentication_ldap_simple_user_search_attr`

- Default: uid
- Type: String
- Unit: -
- Is mutable: Yes
- Description: The name of the attribute that carries the login name on a user entry, used to build the search filter of search-and-bind mode. `uid` suits OpenLDAP; on Active Directory set it to `sAMAccountName`, because an AD entry's RDN is the display name and its `uid` is empty unless an administrator populated it. That choice also rules out `authentication_ldap_simple_bind_dn_pattern` - see the property of the same name in [Security Integration](../../user_privs/authentication/security_integration.md).
- Introduced in: -

### `backup_clean_check_interval_seconds`

- Default: 3600
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: The interval at which the leader FE looks for expired backup snapshots to delete. Only takes effect when `enable_backup_snapshot_auto_clean` is `true`. The new interval applies from the next round onwards, without a restart.
- Introduced in: v4.2.0

### `backup_clean_retry_limit`

- Default: 3
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: How many consecutive failures automatic cleanup makes on one snapshot before leaving it alone. Only the failures of automatic cleanup are counted. The count is kept in memory, so restarting the FE, a leader switch, or raising this value lets cleanup try again. DROP SNAPSHOT deletes the snapshot regardless of this value.
- Introduced in: v4.2.0

### `backup_job_default_timeout_ms`

- Default: 86400 * 1000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The timeout duration of a backup job. If this value is exceeded, the backup job fails.
- Introduced in: -

### `enable_backup_snapshot_auto_clean`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether expired backup snapshots are deleted from their repository automatically. A snapshot is deleted only when the job info file in the repository records this cluster as its creator and an expiration time that has passed. Snapshots created by another cluster, created before this feature existed, or whose retention cannot be read are never deleted automatically. See the `ttl` property of [BACKUP](../../../sql-reference/sql-statements/backup_restore/BACKUP.md).
- Introduced in: v4.2.0

### `enable_collect_tablet_num_in_show_proc_backend_disk_path`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable the collection of tablet numbers for each disk in the `SHOW PROC /BACKENDS/{id}` command
- Introduced in: v4.0.1, v3.5.8

### `enable_colocate_restore`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable Backup and Restore for Colocate Tables. `true` indicates enabling Backup and Restore for Colocate Tables and `false` indicates disabling it.
- Introduced in: v3.2.10, v3.3.2

### `enable_external_catalog_information_schema_tables_access_full_metadata`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Controls whether `information_schema.tables` is allowed to access external metadata services when resolving tables in external catalogs (such as Hive, Iceberg, JDBC). When set to `false` (default), columns like `TABLE_COMMENT` may be empty for external tables but the query is fast and avoids remote calls. When set to `true`, the FE contacts the corresponding external metadata service and can populate fields like `TABLE_COMMENT` at the cost of additional latency and remote calls per table.
- Introduced in: -

### `enable_hms_partition_filter_pushdown`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to push down supported Hive `STRING` partition predicates (excluding `CHAR(n)` / bounded `VARCHAR(n)` columns and literals containing Hive partition-path escape characters, restricted to non-derived top-level `AND` conjuncts built from `=`, `IN`, `AND`, and `OR` where each pushed conjunct converts wholly) to native Hive Metastore (HMS) via `get_partitions_by_filter`. Only effective for native HMS-backed Hive catalogs when full partition names are not already cached. Because the filter pushdown path does not populate the full partition-name list cache (`enable_cache_list_names`), pushdown is mainly effective when `enable_cache_list_names = false` or when partition names change or refresh frequently. A Hive catalog that sets `"enable_hms_partition_filter_pushdown"` in `PROPERTIES` overrides this global setting. If HMS returns an error or the matched partition count exceeds `hms_partition_filter_pushdown_max_partitions`, FE falls back to `listPartitionNames`.
- Introduced in: -

### `enable_materialized_view_concurrent_prepare`

- Default: true
- Type: Boolean
- Unit:
- Is mutable: Yes
- Description: Whether to prepare materialized view concurrently to improve performance.
- Introduced in: v3.4.4

### `enable_metric_calculator`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Specifies whether to enable the feature that is used to periodically collect metrics. Valid values: `TRUE` and `FALSE`. `TRUE` specifies to enable this feature, and `FALSE` specifies to disable this feature.
- Introduced in: -

### `enable_table_metrics_collect`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to export table-level metrics in FE. When disabled, FE will skip exporting table metrics (such as table scan/load counters and table size metrics), but still records the counters in memory.
- Introduced in: -

### `enable_mv_post_image_reload_cache`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to perform reload flag check after FE loaded an image. If the check is performed for a base materialized view, it is not needed for other materialized views that related to it.
- Introduced in: v3.5.0

### `enable_mv_query_context_cache`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable query-level materialized view rewrite cache to improve query rewrite performance.
- Introduced in: v3.3

### `enable_mv_refresh_collect_profile`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable profile in refreshing materialized view by default for all materialized views.
- Introduced in: v3.3.0

### `enable_mv_refresh_extra_prefix_logging`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable prefixes with materialized view names in logs for better debug.
- Introduced in: v3.4.0

### `enable_mv_refresh_query_rewrite`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable rewrite query during materialized view refresh so that the query can use the rewritten mv directly rather than the base table to improve query performance.
- Introduced in: v3.3

### `enable_trace_historical_node`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to allow the system to trace the historical nodes. By setting this item to `true`, you can enable the Cache Sharing feature and allow the system to choose the right cache nodes during elastic scaling.
- Introduced in: v3.5.1

### `es_state_sync_interval_second`

- Default: 10
- Type: Long
- Unit: Seconds
- Is mutable: No
- Description: The time interval at which the FE obtains Elasticsearch indexes and synchronizes the metadata of StarRocks external tables.
- Introduced in: -

### `explain_dict_column_size`

- Default: 5
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of low-cardinality dictionary-optimized columns listed in the `dict_col` field of each scan node in `EXPLAIN VERBOSE` output. When a scan node has more applied dictionary columns than this value, the list is truncated and followed by an ellipsis. Values less than or equal to `0` are treated as `0`, which truncates the list entirely. This item affects only the `EXPLAIN VERBOSE` output and does not change how dictionary optimization is applied to queries.
- Introduced in: v4.2.0

### `gtid_batch_window_ms`

- Default: 5000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: How far ahead the FE reserves a batch of gtids when the next gtid would pass the current batch end. Values below `1` are treated as `1`. The window must also fit in the remaining 42-bit snowflake timestamp; a larger value makes gtid allocation fail instead of wrapping the reserved batch end. A larger valid value writes the metadata journal less often. The side effect is that unused reserved gtids are discarded on leader failover, so the timestamp bits of a gtid can jump forward by at most this window.
- Introduced in: -

### `hive_meta_cache_refresh_interval_s`

- Default: 60
- Type: Long
- Unit: Seconds
- Is mutable: No
- Description: The time interval at which the cached metadata of Hive external tables is updated.
- Introduced in: -

### `hive_meta_store_timeout_s`

- Default: 10
- Type: Long
- Unit: Seconds
- Is mutable: No
- Description: The amount of time after which a connection to a Hive metastore times out.
- Introduced in: -

### `hive_partition_stats_rpc_batch_size`

- Default: 100
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of partitions in one partition column statistics request to the Hive metastore. A request for many partitions can be slow, for example when the metastore is backed by AWS Glue, which serves it one partition at a time, and a request that times out returns nothing. StarRocks therefore fetches the partition column statistics in batches of this size.
- Introduced in: v4.2.1

### `hive_partition_stats_rpc_max_split_depth`

- Default: 3
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The number of times a batch of the partition column statistics request is split in half and retried after it fails with a transport error, such as a read timeout. Only the failed batch is retried. If the batch still fails, StarRocks stops fetching the remaining batches of the request, and the partitions that were not fetched have no column statistics; a background refresh keeps their cached column statistics. A request that fetches partitions by names (partition metadata) is split and retried the same way, but always at least down to single partitions, because it must return every partition. `0` disables the retry for both requests.
- Introduced in: v4.2.1

### `hms_partition_filter_pushdown_max_partitions`

- Default: 1000
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Maximum number of partitions allowed to be fetched via HMS `get_partitions_by_filter` before falling back to `listPartitionNames`. A positive value `N` (clamped to `32766`) requests up to `N + 1` partitions and falls back to `listPartitionNames` when more than `N` partitions match, preventing large full `Partition` Thrift payloads on wide filters. `0` disables HMS partition filter pushdown. `-1` requests unlimited matching partitions (`max_parts = -1`); set `-1` (or disable `enable_hms_partition_filter_pushdown`) if HMS uses a custom server-side `MetaStoreFilterHook` that filters out individual partitions after `max_parts` is applied. A Hive catalog that sets `"hms_partition_filter_pushdown_max_partitions"` in `PROPERTIES` overrides this global setting.
- Introduced in: -

### `jdbc_connection_idle_timeout_ms`

- Default: 600000
- Type: Int
- Unit: Milliseconds
- Is mutable: No
- Description: The maximum amount of time after which a connection for accessing a JDBC catalog times out. Timed-out connections are considered idle.
- Introduced in: -

### `jdbc_connection_timeout_ms`

- Default: 10000
- Type: Long
- Unit: Milliseconds
- Is mutable: No
- Description: The timeout in milliseconds for HikariCP connection pool to acquire a connection. If a connection cannot be acquired from the pool within this time, the operation will fail.
- Introduced in: v3.5.13

### `jdbc_query_timeout_ms`

- Default: 30000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: The timeout in milliseconds for JDBC statement query execution. This timeout is applied to all SQL queries executed through JDBC catalogs (e.g., partition metadata queries). The value is converted to seconds when passed to the JDBC driver.
- Introduced in: v3.5.13

### `jdbc_network_timeout_ms`

- Default: 30000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: The timeout in milliseconds for JDBC network operations (socket read). This timeout applies to database metadata calls (e.g., getSchemas(), getTables(), getColumns()) to prevent indefinite blocking when the external database is unresponsive.
- Introduced in: v3.5.13

### `jdbc_connection_max_lifetime_ms`

- Default: 300000
- Type: Long
- Unit: Milliseconds
- Is mutable: No
- Description: Maximum lifetime of a connection in the JDBC connection pool. Connections are recycled before this timeout to prevent stale connections. Should be shorter than the external database's connection timeout. Minimum allowed value is 30000 (30 seconds).
- Introduced in: -

### `jdbc_connection_keepalive_time_ms`

- Default: 30000
- Type: Long
- Unit: Milliseconds
- Is mutable: No
- Description: Keepalive interval for idle JDBC connections. Idle connections are tested at this interval to detect stale connections proactively. Set to 0 to disable keepalive probing. When enabled, must be >= 30000 and less than `jdbc_connection_max_lifetime_ms`. Invalid enabled values are silently disabled (reset to 0).
- Introduced in: -

### `jdbc_connection_leak_detection_threshold_ms`

- Default: 0
- Type: Long
- Unit: Milliseconds
- Is mutable: No
- Description: Threshold for JDBC connection leak detection. If a connection is held longer than this, a warning is logged. Set to 0 to disable. This is a debugging aid for identifying code paths that hold connections too long.
- Introduced in: -

### `jdbc_connection_pool_size`

- Default: 8
- Type: Int
- Unit: -
- Is mutable: No
- Description: The maximum capacity of the JDBC connection pool for accessing JDBC catalogs.
- Introduced in: -

### `jdbc_meta_default_cache_enable`

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: The default value for whether the JDBC Catalog metadata cache is enabled. When set to True, newly created JDBC Catalogs will default to metadata caching enabled.
- Introduced in: -

### `jdbc_meta_default_cache_expire_sec`

- Default: 600
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: The default expiration time for the JDBC Catalog metadata cache. When `jdbc_meta_default_cache_enable` is set to true, newly created JDBC Catalogs will default to setting the expiration time of the metadata cache.
- Introduced in: -

### `jdbc_row_count_cache_refresh_sec`

- Default: 600
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: Background refresh interval for the JDBC table row-count cache. After this interval, the stale value is returned immediately while a reload runs asynchronously in the background. Overridable per-catalog via the catalog property `jdbc_row_count_cache_refresh_sec`.
- Introduced in: -

### `jdbc_row_count_cache_expire_sec`

- Default: 1200
- Type: Long
- Unit: Seconds
- Is mutable: Yes
- Description: Hard eviction TTL for JDBC table row-count cache entries. Entries not accessed within this window are evicted. Must be greater than `jdbc_row_count_cache_refresh_sec`. Overridable per-catalog via the catalog property `jdbc_row_count_cache_expire_sec`.
- Introduced in: -

### `jdbc_row_count_cache_max_size`

- Default: 10000
- Type: Long
- Unit: -
- Is mutable: Yes
- Description: Maximum number of entries in the JDBC table row-count cache per catalog. Limits memory growth for catalogs with large numbers of tables. Overridable per-catalog via the catalog property `jdbc_row_count_cache_max_size`.
- Introduced in: -

### `jdbc_minimum_idle_connections`

- Default: 1
- Type: Int
- Unit: -
- Is mutable: No
- Description: The minimum number of idle connections in the JDBC connection pool for accessing JDBC catalogs.
- Introduced in: -

### `jwks_cache_ttl_seconds`

- Default: 600
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: The lifetime of the cached JWKS (JSON Web Key Set) per JWKS URL. Because HTTP Bearer performs a full authentication on every request, the JWK set is cached instead of being fetched from the IdP each time.
- Introduced in: v4.2

### `jwks_cache_refresh_ahead_seconds`

- Default: 300
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: How many seconds before the cached JWKS expires that StarRocks refreshes it in the background, to reduce cache misses. Must be smaller than `jwks_cache_ttl_seconds`.
- Introduced in: v4.2

### `jwks_cache_outage_ttl_seconds`

- Default: 3600
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: When the IdP is unreachable, the maximum time StarRocks keeps serving the stale (expired) JWKS so that already-issued tokens can still be verified.
- Introduced in: v4.2

### `jwks_cache_refresh_rate_limit_seconds`

- Default: 30
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: The lower bound on how often an unknown key ID (`kid`) may trigger a forced JWKS refresh, to guard against key-ID flooding.
- Introduced in: v4.2

### `jwt_jwks_url`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The URL to the JSON Web Key Set (JWKS) service or the path to the public key local file under the `fe/conf` directory.
- Introduced in: v3.5.0

### `jwt_principal_field`

- Default: sub
- Type: String
- Unit: -
- Is mutable: No
- Description: The field in the JWT that identifies the subject. The default value is `sub`. The value of this field must be identical with the username for logging in to StarRocks. To extract a value from a nested claim, specify an [RFC 6901 JSON Pointer](https://datatracker.ietf.org/doc/html/rfc6901) (a path starting with `/`). Use `~1` to escape `/` and `~0` to escape `~` in key names.
- Introduced in: v3.5.0

### `jwt_required_audience`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The list of strings used to identify the audience (`aud`) in the JWT. The JWT is considered valid only if one of the values in the list match the JWT audience.
- Introduced in: v3.5.0

### `jwt_required_issuer`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The list of strings used to identify the issuers (`iss`) in the JWT. The JWT is considered valid only if one of the values in the list match the JWT issuer.
- Introduced in: v3.5.0

### locale

- Default: `zh_CN.UTF-8`
- Type: String
- Unit: -
- Is mutable: No
- Description: The character set that is used by the FE.
- Introduced in: -

### `max_agent_task_threads_num`

- Default: 4096
- Type: Int
- Unit: -
- Is mutable: No
- Description: The maximum number of threads that are allowed in the agent task thread pool.
- Introduced in: -

### `max_download_task_per_be`

- Default: 0
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: In each RESTORE operation, the maximum number of download tasks StarRocks assigned to a BE node. When this item is set to less than or equal to 0, no limit is imposed on the task number.
- Introduced in: v3.1.0

### `max_mv_check_base_table_change_retry_times`

- Default: 10
- Type: -
- Unit: -
- Is mutable: Yes
- Description: The maximum retry times for detecting base table change when refreshing materialized views.
- Introduced in: v3.3.0

### `max_mv_refresh_failure_retry_times`

- Default: 1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum retry times when materialized view fails to refresh.
- Introduced in: v3.3.0

### `max_mv_refresh_try_lock_failure_retry_times`

- Default: 3
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum retry times of try lock when materialized view fails to refresh.
- Introduced in: v3.3.0

### `max_small_file_number`

- Default: 100
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of small files that can be stored on an FE directory.
- Introduced in: -

### `max_small_file_size_bytes`

- Default: 1024 * 1024
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The maximum size of a small file.
- Introduced in: -

### `max_upload_task_per_be`

- Default: 0
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: In each BACKUP operation, the maximum number of upload tasks StarRocks assigned to a BE node. When this item is set to less than or equal to 0, no limit is imposed on the task number.
- Introduced in: v3.1.0

### `mv_create_partition_batch_interval_ms`

- Default: 1000
- Type: Int
- Unit: ms
- Is mutable: Yes
- Description: During materialized view refresh, if multiple partitions need to be created in bulk, the system divides them into batches of 64 partitions each. To reduce the risk of failures caused by frequent partition creation, a default interval (in milliseconds) is set between each batch to control the creation frequency.
- Introduced in: v3.3

### `mv_incremental_refresh_wait_visible_timeout_ms`

- Default: 300000
- Type: Long
- Unit: Milliseconds
- Is mutable: Yes
- Description: How long an incremental refresh of a materialized view waits, before it plans, for the committed transactions on the materialized view to become visible. If one is still not visible by then, the refresh fails without writing data, and the next refresh waits again.
- Introduced in: v4.2.1

### `mv_plan_cache_max_size`

- Default: 1000
- Type: Long
- Unit:
- Is mutable: Yes
- Description: The maximum size of materialized view plan cache (which is used for materialized view rewrite). If there are many materialized views used for transparent query rewrite, you may increase this value. The value is read only once, when the cache is created at FE startup, so a value changed at runtime takes effect only after the FE restarts.
- Introduced in: v3.2

### `mv_plan_cache_thread_pool_size`

- Default: 8
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Deprecated. From v3.5.14, v4.0.7, and v4.1 onwards, this parameter no longer takes effect. The size of the thread pool that loads the materialized view plan cache (which is used for materialized view rewrite) is fixed at the larger of 2 and three quarters of the number of CPU cores.
- Introduced in: v3.2

### `mv_refresh_default_planner_optimize_timeout`

- Default: 30000
- Type: -
- Unit: -
- Is mutable: Yes
- Description: The default timeout for the planning phase of the optimizer when refresh materialized views.
- Introduced in: v3.3.0

### `mv_refresh_fail_on_filter_data`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Mv refresh fails if there is filtered data in refreshing, true by default, otherwise return success by ignoring the filtered data.
- Introduced in: -

### `mv_refresh_force_partition_type`

- Default: 0
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Forces materialized view refreshes of the specified partition types to refresh regardless of whether the base tables have changed. This is useful for materialized views on external tables, where data changes cannot be accurately detected. The value is a bitmap: `0` disables this behavior, `1` applies it to non-partitioned materialized views, `2` to range-partitioned materialized views, and `4` to list-partitioned materialized views. Add the values to combine types, for example, `7` applies to all three. It does not apply to a materialized view whose `refresh_mode` is `INCREMENTAL`.
- Introduced in: v3.5.16, v4.0.9, v4.1

### `mv_refresh_try_lock_timeout_ms`

- Default: 30000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The default try lock timeout for materialized view refresh to try the DB lock of its base table/materialized view.
- Introduced in: v3.3.0

### `mv_use_creator_based_authorization`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Controls the user identity used to authorize a materialized view's background operations. This covers both refresh tasks and building the plan cache used for query rewrite. When set to `true` (the default, creator-based authorization), these operations are authorized as the materialized view's creator, with all of the creator's roles activated. When set to `false` (root-based authorization), they are authorized as `'root'@'%'`, meaning the materialized view's plans are built with ROOT privileges. Set it to `false` for compatibility with LDAP-authenticated clusters.
- Introduced in: v3.5.5

### `oauth2_auth_server_url`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The authorization URL. The URL to which the users’ browser will be redirected in order to begin the OAuth 2.0 authorization process.
- Introduced in: v3.5.0

### `oauth2_client_id`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The public identifier of the StarRocks client.
- Introduced in: v3.5.0

### `oauth2_client_secret`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The secret used to authorize StarRocks client with the authorization server.
- Introduced in: v3.5.0

### `oauth2_jwks_url`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The URL to the JSON Web Key Set (JWKS) service or the path to the local file under the `conf` directory.
- Introduced in: v3.5.0

### `oauth2_principal_field`

- Default: sub
- Type: String
- Unit: -
- Is mutable: No
- Description: The field in the JWT that identifies the subject. The default value is `sub`. The value of this field must be identical with the username for logging in to StarRocks. To extract a value from a nested claim, specify an [RFC 6901 JSON Pointer](https://datatracker.ietf.org/doc/html/rfc6901) (a path starting with `/`). Use `~1` to escape `/` and `~0` to escape `~` in key names.
- Introduced in: v3.5.0

### `oauth2_redirect_url`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The URL to which the users’ browser will be redirected after the OAuth 2.0 authentication succeeds. The authorization code will be sent to this URL. In most cases, it need to be configured as `http://<starrocks_fe_url>:<fe_http_port>/api/oauth2`.
- Introduced in: v3.5.0

### `oauth2_required_audience`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The list of strings used to identify the audience (`aud`) in the JWT. The JWT is considered valid only if one of the values in the list match the JWT audience.
- Introduced in: v3.5.0

### `oauth2_required_issuer`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The list of strings used to identify the issuers (`iss`) in the JWT. The JWT is considered valid only if one of the values in the list match the JWT issuer.
- Introduced in: v3.5.0

### `oauth2_token_server_url`

- Default: Empty string
- Type: String
- Unit: -
- Is mutable: No
- Description: The URL of the endpoint on the authorization server from which StarRocks obtains the access token.
- Introduced in: v3.5.0

### `plugin_dir`

- Default: `System.getenv("STARROCKS_HOME")` + "/plugins"
- Type: String
- Unit: -
- Is mutable: No
- Description: The directory that stores plugin installation packages.
- Introduced in: -

### `plugin_enable`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether plugins can be installed on FEs. Plugins can be installed or uninstalled only on the Leader FE.
- Introduced in: -

### `proc_profile_jstack_depth`

- Default: 128
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Maximum Java stack depth when the system collects CPU and memory profiles. This value controls how many Java stack frames are captured for each sampled stack: larger values increase trace detail and output size and may add profiling overhead, while smaller values reduce details. This setting is used when the profiler is started for both CPU and memory profiling, so adjust it to balance diagnostic needs and performance impact.
- Introduced in: -

### `proc_profile_mem_enable`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable collection of process memory allocation profiles. When this item is set to `true`, the system generates an HTML profile named `mem-profile-<timestamp>.html` under `sys_log_dir/proc_profile`, sleeps for `proc_profile_collect_time_s` seconds while sampling, and uses `proc_profile_jstack_depth` for Java stack depth. Generated files are compressed and purged according to `proc_profile_file_retained_days` and `proc_profile_file_retained_size_bytes`. The native extraction path uses `STARROCKS_HOME_DIR` to avoid `/tmp` noexec issues. This item is intended for troubleshooting memory-allocation hotspots. Enabling it increases CPU, I/O and disk usage and may produce large files.
- Introduced in: v3.2.12

### `query_detail_explain_level`

- Default: COSTS
- Type: String
- Unit: -
- Is mutable: true
- Description: The detail level of query plan returned by the EXPLAIN statement. Valid values: COSTS, NORMAL, VERBOSE.
- Introduced in: v3.2.12, v3.3.5

### `replication_interval_ms`

- Default: 100
- Type: Int
- Unit: -
- Is mutable: No
- Description: The minimum time interval at which the replication tasks are scheduled.
- Introduced in: v3.3.5

### `replication_max_parallel_data_size_mb`

- Default: 1048576
- Type: Int
- Unit: MB
- Is mutable: Yes
- Description: The maximum size of data allowed for concurrent synchronization.
- Introduced in: v3.3.5

### `replication_max_parallel_replica_count`

- Default: 10240
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of tablet replicas allowed for concurrent synchronization.
- Introduced in: v3.3.5

### `replication_max_parallel_table_count`

- Default: 100
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of concurrent data synchronization tasks allowed. StarRocks creates one synchronization task for each table.
- Introduced in: v3.3.5

### `replication_transaction_timeout_sec`

- Default: 86400
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: The timeout duration for synchronization tasks.
- Introduced in: v3.3.5

### `skip_whole_phase_lock_mv_limit`

- Default: 5
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Controls when StarRocks applies the "non-lock" optimization for tables that have related materialized views. When this item is set to less than 0, the system always applies non-lock optimization and does not copy related materialized views for queries (FE memory usage and metadata copy/lock contention is reduced but risk of metadata concurrency issues can be increased). When it is set to 0, non-lock optimization is applied only for tables that carry no related materialized view. When it is set to greater than 0, non-lock optimization is applied only for tables whose number of related materialized views is less than or equal to the configured threshold. This threshold is not applied to a statement that also reads a table in an external catalog: holding the lock for the whole planning phase would bind it to partition, statistics, and file-list requests to a system outside the FE's control, while that lock protects nothing on the external side, so such a statement uses the non-lock path however many related materialized views the internal table carries. Additionally, when the value is greater than and equal to 0, the planner records query OLAP tables into the optimizer context to enable materialized view-related rewrite paths; when it is less than 0, this step is skipped.
- Introduced in: v3.2.1

### `small_file_dir`

- Default: `StarRocksFE.STARROCKS_HOME_DIR` + "/small_files"
- Type: String
- Unit: -
- Is mutable: No
- Description: The root directory of small files.
- Introduced in: -

### `task_runs_max_history_number`

- Default: 10000
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Maximum number of task run records to retain in memory and to use as a default LIMIT when querying archived task-run history. When `enable_task_history_archive` is false, this value bounds in-memory history: Force GC trims older entries so only the newest `task_runs_max_history_number` remain. When archive history is queried (and no explicit LIMIT is provided), `TaskRunHistoryTable.lookup` uses `"ORDER BY create_time DESC LIMIT <value>"` if this value is greater than 0. Note: setting this to 0 disables the query-side LIMIT (no cap) but will cause in-memory history to be truncated to zero (unless archiving is enabled).
- Introduced in: v3.2.0

### `tmp_dir`

- Default: `StarRocksFE.STARROCKS_HOME_DIR` + "/temp_dir"
- Type: String
- Unit: -
- Is mutable: No
- Description: The directory that stores temporary files such as files generated during backup and restore procedures. After these procedures finish, the generated temporary files are deleted.
- Introduced in: -

### `transform_type_prefer_string_for_varchar`

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to prefer string type for fixed length char/varchar columns in materialized view creation.
- Introduced in: v4.0.0
