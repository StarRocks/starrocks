---
sidebar_position: 40
displayed_sidebar: docs
description: "FE 設定パラメーター：共有データクラスタ、データレイク統合、その他の設定項目。"
sidebar_label: "共有データ、データレイク、その他"
products: [oss, enterprise, cloud, anywhere]
---

# FE 設定 - 共有データ、データレイク、その他

import FEConfigMethod from '../../../_assets/commonMarkdown/FE_config_method.mdx'

import AdminSetFrontendNote from '../../../_assets/commonMarkdown/FE_config_note.mdx'

import StaticFEConfigNote from '../../../_assets/commonMarkdown/StaticFE_config_note.mdx'


<FEConfigMethod />

## FE 設定項目の表示

FE の起動後、MySQL クライアントで ADMIN SHOW FRONTEND CONFIG コマンドを実行して、パラメーター設定を確認できます。特定のパラメーターの設定をクエリするには、次のコマンドを実行します。

```SQL
ADMIN SHOW FRONTEND CONFIG [LIKE "pattern"];
```

返されるフィールドの詳細な説明については、[`ADMIN SHOW CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SHOW_CONFIG.md) を参照してください。

:::note
クラスター管理関連コマンドを実行するには、管理者権限が必要です。
:::

## FE パラメーターの設定

### FE 動的パラメーターの設定

[`ADMIN SET FRONTEND CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SET_CONFIG.md) を使用して、FE 動的パラメーターの設定を構成または変更できます。

```SQL
ADMIN SET FRONTEND CONFIG ("key" = "value");
```

<AdminSetFrontendNote />

### FE 静的パラメーターの設定

<StaticFEConfigNote />

---

このトピックでは、以下の種類のFE構成について紹介します：
- [共有データ](#共有データ)
- [データレイク](#データレイク)
- [その他](#その他)

## 共有データ

### `aws_s3_access_key`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：S3 バケットにアクセスするために使用するアクセスキー ID。
- 導入時期：v3.0

### `aws_s3_endpoint`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：S3 バケットにアクセスするために使用するエンドポイント。例: `https://s3.us-west-2.amazonaws.com`。
- 導入時期：v3.0

### `aws_s3_external_id`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：S3 バケットへのクロスアカウントアクセスに使用される AWS アカウントの外部 ID。
- 導入時期：v3.0

### `aws_s3_iam_role_arn`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：データファイルが格納されている S3 バケットに対する権限を持つ IAM ロールの ARN。
- 導入時期：v3.0

### `aws_s3_path`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：データを格納するために使用される S3 パス。S3 バケットの名前とその下のサブパス (存在する場合) で構成されます。例: `testbucket/subpath`。
- 導入時期：v3.0

### `aws_s3_region`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：S3 バケットが存在するリージョン。例: `us-west-2`。
- 導入時期：v3.0

### `aws_s3_secret_key`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：S3 バケットにアクセスするために使用するシークレットアクセスキー。
- 導入時期：v3.0

### `aws_s3_use_aws_sdk_default_behavior`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：AWS SDK のデフォルトの認証資格情報を使用するかどうか。有効な値: true および false (デフォルト)。
- 導入時期：v3.0

### `aws_s3_use_instance_profile`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：S3 にアクセスするための認証方法としてインスタンスプロファイルと引き受けロールを使用するかどうか。有効な値: true および false (デフォルト)。
  - IAM ユーザーベースの認証情報 (アクセスキーとシークレットキー) を使用して S3 にアクセスする場合、この項目を `false` に指定し、`aws_s3_access_key` と `aws_s3_secret_key` を指定する必要があります。
  - インスタンスプロファイルを使用して S3 にアクセスする場合、この項目を `true` に指定する必要があります。
  - 引き受けロールを使用して S3 にアクセスする場合、この項目を `true` に指定し、`aws_s3_iam_role_arn` を指定する必要があります。
  - 外部 AWS アカウントを使用する場合、`aws_s3_external_id` も指定する必要があります。
- 導入時期：v3.0

### `azure_adls2_endpoint`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Data Lake Storage Gen2 アカウントのエンドポイント。例: `https://test.dfs.core.windows.net`。
- 導入時期：v3.4.1

### `azure_adls2_oauth2_client_endpoint`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Data Lake Storage Gen2 の要求を承認するために使用されるマネージド ID の OAuth 2.0 トークンエンドポイント。v3.5.19、v4.0.12、v4.1.2 より前は、この項目は `azure_adls2_oauth2_oauth2_client_endpoint` という名前でした。旧名称は現在もエイリアスとして受け付けられます。
- 導入時期：v3.4.4

### `azure_adls2_oauth2_client_id`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Data Lake Storage Gen2 の要求を承認するために使用されるマネージド ID のクライアント ID。
- 導入時期：v3.4.4

### `azure_adls2_oauth2_tenant_id`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Data Lake Storage Gen2 の要求を承認するために使用されるマネージド ID のテナント ID。
- 導入時期：v3.4.4

### `azure_adls2_oauth2_token_file`

- デフォルト：空文字列
- タイプ：String
- 単位：-
- 変更可能：いいえ
- 説明：組み込み ADLS2 ストレージボリュームの作成時に、ワークロード ID 認証に使用するフェデレーション トークン ファイルのパス。`azure_adls2_oauth2_tenant_id` と `azure_adls2_oauth2_client_id` も設定し、`azure_adls2_oauth2_use_managed_identity` は `false` のままにします。すべての FE と CN で同じ読み取り可能なパスにファイルをマウントしてください。空文字列の場合、トークン ファイル認証は使用しません。変更後は FE の再起動が必要です。

### `azure_adls2_oauth2_use_managed_identity`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：Azure Data Lake Storage Gen2 の要求を承認するためにマネージド ID を使用するかどうか。
- 導入時期：v3.4.4

### `azure_adls2_path`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：データを格納するために使用される Azure Data Lake Storage Gen2 パス。ファイルシステム名とディレクトリ名で構成されます。例: `testfilesystem/starrocks`。
- 導入時期：v3.4.1

### `azure_adls2_sas_token`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Data Lake Storage Gen2 の要求を承認するために使用される共有アクセスシグネチャ (SAS)。
- 導入時期：v3.4.1

### `azure_adls2_shared_key`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Data Lake Storage Gen2 の要求を承認するために使用される共有キー。
- 導入時期：v3.4.1

### `azure_blob_endpoint`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Blob Storage アカウントのエンドポイント。例: `https://test.blob.core.windows.net`。
- 導入時期：v3.1

### `azure_blob_path`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：データを格納するために使用される Azure Blob Storage パス。ストレージアカウント内のコンテナーの名前とコンテナー内のサブパス (存在する場合) で構成されます。例: `testcontainer/subpath`。
- 導入時期：v3.1

### `azure_blob_sas_token`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Blob Storage の要求を承認するために使用される共有アクセスシグネチャ (SAS)。
- 導入時期：v3.1

### `azure_blob_shared_key`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Azure Blob Storage の要求を承認するために使用される共有キー。
- 導入時期：v3.1

### `azure_use_native_sdk`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：Azure Blob Storage にアクセスするためにネイティブ SDK を使用するかどうか。これにより、マネージド ID およびサービスプリンシパルでの認証が可能になります。この項目が `false` に設定されている場合、共有キーと SAS トークンでの認証のみが許可されます。
- 導入時期：v3.4.4

### `s3_use_native_sdk_for_glob`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：S3 および S3 互換オブジェクトストア (`s3`、`s3a`、`s3n`、`oss`、`cosn`、`ks3`、`obs`、`tos`) について、FILES() テーブル関数内の glob パスの解決にネイティブ AWS S3 SDK を使用するかどうか。この項目が `true` に設定されている場合、ワイルドカードの最長リテラルプレフィックスが S3 `ListObjectsV2` にプッシュダウンされ、Hadoop `globStatus` で親プレフィックス全体を列挙する必要がなくなります。プレフィックス配下のオブジェクトが多く、一致するものが少ない場合はこちらのほうが大幅に高速です。`false` に設定すると Hadoop `globStatus` の経路にフォールバックします。
- 導入時期：v4.1.4

### `cloud_native_hdfs_url`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：HDFS ストレージの URL。例: `hdfs://127.0.0.1:9000/user/xxx/starrocks/`。
- 導入時期：-

### `cloud_native_meta_port`

- デフォルト：6090
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE クラウドネイティブメタデータサーバー RPC リッスンポート。
- 導入時期：-

### `cloud_native_storage_type`

- デフォルト：S3
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：使用するオブジェクトストレージのタイプ。共有データモードでは、StarRocks は HDFS、Azure Blob (v3.1.1 以降でサポート)、Azure Data Lake Storage Gen2 (v3.4.1 以降でサポート)、Google Storage (ネイティブ SDK、v3.5.1 以降でサポート)、および S3 プロトコルと互換性のあるオブジェクトストレージシステム (AWS S3、MinIO など) にデータを格納することをサポートしています。有効な値: `S3` (デフォルト)、`HDFS`、`AZBLOB`、`ADLS2`、および `GS`。このパラメーターを `S3` に指定した場合、`aws_s3` で始まるパラメーターを追加する必要があります。`AZBLOB` に指定した場合、`azure_blob` で始まるパラメーターを追加する必要があります。`ADLS2` に指定した場合、`azure_adls2` で始まるパラメーターを追加する必要があります。`GS` に指定した場合、`gcp_gcs` で始まるパラメーターを追加する必要があります。`HDFS` に指定した場合、`cloud_native_hdfs_url` のみを指定する必要があります。
- 導入時期：-

### `enable_admin_skip_committed_txn`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`ADMIN SKIP COMMITTED TRANSACTION` 文を有効にするかどうかを制御します。`false` の場合、当該文はエラーで拒否されます。共有データ（lake）テーブル上で publish が永久にスタックした `COMMITTED` トランザクションを運用者が手動で解除するための非常用エスケープハッチです。スタックしたトランザクションのデータ寄与は破棄されますが、「no-op publish」（このトランザクションのデータ変更を含まない新しい tablet メタデータファイルを書き出す）によってパーティションの可視バージョンは前進します。対応するのは `file_bundling=true` の lake テーブル、かつインポートと lake-compaction 種別のトランザクションのみ（alter / schema-change は未対応）。誤操作を防ぐため、運用者がスタックしたトランザクションを解除する必要があるときだけ有効化し、復旧後は速やかに無効化してください。
- 導入時期：-

### `enable_load_volume_from_conf`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：StarRocks が FE 設定ファイルで指定されたオブジェクトストレージ関連プロパティを使用して、組み込みストレージボリュームを作成することを許可するかどうか。デフォルト値は v3.4.1 以降 `true` から `false` に変更されました。
- 導入時期：v3.1.0

### `failpoint_pause_timeout_second`

- デフォルト: 300
- タイプ: Int
- 単位: Seconds
- 変更可能: はい
- 説明: failpoint の一時停止 (pause) モードのフォールバックタイムアウト。`ADMIN ENABLE FAILPOINT ... WITH PAUSE` で一時停止したスレッドは、`ADMIN DISABLE FAILPOINT` が実行されなくてもこの秒数の経過後に自動的に再開し、その failpoint は解除されます。これにより、解除し忘れてもノードの再起動が必要になることはありません。1 未満の値は 1 に丸められます。この値は failpoint を有効化するリクエストとともに BE/CN にも送信されるため、FE と BE の一時停止は同じタイムアウトを共有します。障害注入テスト専用です。FE は `--failpoint` を付けて起動する必要があり、BE 側の failpoint にはさらに `ENABLE_FAULT_INJECTION=ON` でコンパイルした BE が必要です。
- 導入バージョン: v4.2.0

### `gcp_gcs_impersonation_service_account`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Google Storage にアクセスするために、偽装ベースの認証を使用する場合に偽装するサービスアカウント。
- 導入時期：v3.5.1

### `gcp_gcs_path`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：データを格納するために使用される Google Cloud パス。Google Cloud バケットの名前とその下のサブパス (存在する場合) で構成されます。例: `testbucket/subpath`。
- 導入時期：v3.5.1

### `gcp_gcs_service_account_email`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：サービスアカウント作成時に生成された JSON ファイル内のメールアドレス。例: `user@hello.iam.gserviceaccount.com`。
- 導入時期：v3.5.1

### `gcp_gcs_service_account_private_key`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：サービスアカウント作成時に生成された JSON ファイル内の秘密鍵。例: `-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n`。
- 導入時期：v3.5.1

### `gcp_gcs_service_account_private_key_id`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：サービスアカウント作成時に生成された JSON ファイル内の秘密鍵 ID。
- 導入時期：v3.5.1

### `gcp_gcs_use_compute_engine_service_account`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：Compute Engine にバインドされているサービスアカウントを使用するかどうか。
- 導入時期：v3.5.1

### `group_provider`

- デフォルト：Empty
- タイプ：String[]
- 単位：-
- 変更可能：Yes
- 説明：クラスター全体のデフォルトの Group Provider リスト。複数の場合はカンマで区切ります。ネイティブ認証のユーザーに適用され、v4.2 以降は自身の `group_provider` プロパティを設定していない security integration もこの値にフォールバックします。それ以前のバージョンでは、その場合に Group Provider は一切参照されませんでした。[ユーザーグループの認証](../../user_privs/group_provider.md)を参照してください。
- 導入時期：v3.5

### `group_provider_http_connect_timeout_ms`

- デフォルト：5000
- タイプ：Int
- 単位：ミリ秒
- 変更可能：Yes
- 説明：`group_file_url` が `http://` または `https://` の URL である File Group Provider の接続タイムアウト。正の値でなければなりません。この時間内にサーバーが接続を受け付けない場合、CREATE または ALTER GROUP PROVIDER ステートメントは失敗し、Group Provider は以前の設定を保持します。上限がなければ、応答しないサーバーはステートメントだけでなく、すべての FE のジャーナル再生もブロックします。
- 導入時期：v4.1.7

### `group_provider_http_read_timeout_ms`

- デフォルト：30000
- タイプ：Int
- 単位：ミリ秒
- 変更可能：Yes
- 説明：`group_file_url` が `http://` または `https://` の URL である File Group Provider の読み取りタイムアウト。正の値でなければなりません。接続済みのサーバーが応答しないまま待てる時間の上限で、超過すると取得は失敗します。失敗時の動作は `group_provider_http_connect_timeout_ms` を参照してください。
- 導入時期：v4.1.7

### `hdfs_file_system_expire_seconds`

- デフォルト：300
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：HdfsFsManager が管理する未使用のキャッシュ HDFS/ObjectStore FileSystem の Time-to-live (秒単位)。FileSystemExpirationChecker (60 秒ごとに実行) はこの値を使用して各 HdfsFs.isExpired(...) を呼び出します。期限切れになるとマネージャーは基盤となる FileSystem を閉じ、キャッシュから削除します。アクセサーメソッド (例: `HdfsFs.getDFSFileSystem`、`getUserName`、`getConfiguration`) は最終アクセス時刻を更新するため、有効期限は非アクティブに基づいています。値が小さいとアイドルリソースの保持は減りますが、再オープンオーバーヘッドが増加します。値が大きいとハンドルが長く保持され、より多くのリソースを消費する可能性があります。
- 導入時期：v3.2.0

### `enable_lake_add_index_fast_path`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：共有データテーブルに対する ADD INDEX および DROP INDEX の変更を、シャドウインデックスを作成しないメタデータのみの高速パスで処理するかどうか。`false` に設定すると、通常のスキーマ変更の経路にフォールバックします。この項目はセーフティバルブとして用意されており、高速パスがサポートされるデフォルトです。
- 導入バージョン: v4.2.0

### `lake_autovacuum_grace_period_minutes`

- デフォルト：30
- タイプ：Long
- 単位：Minutes
- 変更可能：Yes
- 説明：共有データクラスターで履歴データバージョンを保持する時間範囲。この時間範囲内の履歴データバージョンは、コンパクション後に AutoVacuum によって自動的にクリーンアップされません。実行中のクエリによってアクセスされるデータがクエリ完了前に削除されることを避けるため、この値を最大クエリ時間よりも大きく設定する必要があります。v3.3.0、v3.2.5、および v3.1.10 以降、デフォルト値は `5` から `30` に変更されました。
- 導入時期：v3.1.0

### `lake_autovacuum_max_versions_per_round`

- デフォルト：500
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターにおけるインクリメンタル（分割・再開可能）AutoVacuum の 1 ラウンドあたりの作業量上限。1 回の AutoVacuum ラウンドが 1 つのパーティションに対してコミットおよび提案できるメタデータバージョンの最大数です。インクリメンタルプロトコルは常に有効で無効化できません。レガシーの一括走査パスはその後で安全に再開できない（分割ラウンドが残したチェーンの穴で停止し、その下のガベージを取りこぼす）ため、フォールバックは存在しません。この値は各ラウンドの作業量を制限するだけで、大量に蓄積された履歴バージョンが、1 回の RPC でタイムアウトを繰り返すことなく、複数のラウンドにわたって段階的に削除されるようにします。`100` 未満の値は `100` に切り上げられます（1 ラウンドあたりの予算が小さすぎるとバックログの削除に多くのラウンドが必要になるため）。tablet からノードへのルーティングは変更しません。
- 導入時期：v4.2.0

### `lake_autovacuum_parallel_partitions`

- デフォルト：8
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターで同時に AutoVacuum を実行できるパーティションの最大数。AutoVacuum はコンパクション後のガベージコレクションです。`0` または負の値を設定すると、AutoVacuum は完全に無効になります。
- 導入時期：v3.1.0

### `lake_autovacuum_partition_naptime_seconds`

- デフォルト：180
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：共有データクラスターで同じパーティションに対する AutoVacuum 操作間の最小間隔。
- 導入時期：v3.1.0

### `lake_autovacuum_stale_partition_threshold`

- デフォルト：12
- タイプ：Long
- 単位：Hours
- 変更可能：Yes
- 説明：この時間範囲内にパーティションが更新されていない場合 (ロード、DELETE、またはコンパクション)、システムはこのパーティションに対して AutoVacuum を実行しません。
- 導入時期：v3.1.0

### `lake_vacuum_reset_partition_ids`

- デフォルト：（空）
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスタで増分 AutoVacuum がスタックした場合の復旧用エスケープハッチ：増分 vacuum 状態を強制リセットする物理パーティション ID のセミコロン区切りリスト（形式 `id1;id2`）。AutoVacuum デーモンが次にリスト内のパーティションを処理する際、進行中の proposal・再開カーソル・tablet 世代を破棄し（回収済みの retain floor は保持するため、新しいパスは削除済みバージョンを再読み込みしません）、そのラウンドをスキップして、次のラウンドでクリーンなパスを開始します。各 ID は一度だけ消費されます（デーモンがリセット後ただちにリストから削除するため）。したがってスタックしたパスは毎ラウンドリセットされるのではなく、一度だけ促されます。この項目を処理するのは現在の Leader FE だけです：`ADMIN SET FRONTEND CONFIG` は値をすべての FE にブロードキャストしますが、各 FE は Leader になった時点で引き継いだ値を破棄します。そのため failover 直前のリクエストは失われ、新しい Leader に対して再度発行する必要があります。通常運用では空のままにしてください。
- 導入時期：v4.2.0

### `lake_compaction_allow_partial_success`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `true` に設定されている場合、サブタスクの 1 つが成功した場合、システムは共有データクラスターでのコンパクション操作を成功と見なします。
- 導入時期：v3.5.2

### `lake_compaction_admission_mode`

- デフォルト：`NORMAL`
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：共有データの新規 Compaction ジョブのスケジューリングを制御します。有効値は `NORMAL` と `ALLOWLIST`（大文字小文字を区別）です。`NORMAL` は許可リストを無視し、従来の動作を維持します。`ALLOWLIST` は `lake_compaction_allow_table_ids` 内のテーブルだけを許可します。不正なモードは新規ジョブを禁止し、警告を記録します。設定更新後に再起動なしで有効になり、実行中のジョブをキャンセルしたり終了を待機したりしません。既存の拒否リストとタスク数制限は両モードで有効で、手動 Compaction にも適用されます。
- 導入時期：v4.2.1

### `lake_compaction_allow_table_ids`

- デフォルト：""
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：`12345;98765` のように正の**テーブル ID** をセミコロンで区切ります。`ALLOWLIST` モードでのみ使用し、空のリストはすべてのテーブルを禁止します。パーティション ID と `*` はサポートしません。テーブル ID は将来追加されるものも含め、すべての物理パーティションを許可します。不正なリストは `ALLOWLIST` モードで新規ジョブを禁止して警告を記録しますが、`NORMAL` モードには影響しません。`lake_compaction_disable_ids` のテーブルまたはパーティションの拒否設定が優先され、`lake_compaction_max_tasks = 0` はすべての新規ジョブを禁止します。再起動は不要です。
- 導入時期：v4.2.1

replication 移行では、`lake_compaction_max_tasks = 0` を維持したまま許可リストを空にして `ALLOWLIST` に切り替えます。replication 開始前に既存の Compaction ジョブの終了を待ち、モードの反映後にタスク上限をゼロ以外に戻してください。リストはユーザーが手動で管理し、移行ツールの変更や自動管理は不要です。

テーブルのすべての replication トランザクションが **VISIBLE** になり、データ検証が完了し、待機中、再試行中、今後予定する replication がない場合にのみ追加します。ターゲットへの書き込みまたは Compaction に引き渡した後は、そのテーブルで replication を再開しないでください。再移行にはターゲットテーブルの drop と再作成が必要です。リストから削除しても移行資格は戻りません。これは運用上の制約であり、許可リストはトランザクションの相互排他や恒久的な replication 禁止を実装しません。

動的変更には `ADMIN SET FRONTEND CONFIG` を使用し、オンライン FE ごとに設定ファイルを編集する必要はありません。SQL 変更はオンライン FE に転送されます。再起動と Leader 切り替えに備え、対応環境では `WITH PERSISTENT`、コンテナー環境ではデプロイ基盤を使って両パラメーターを永続化してください。オフラインまたは新規 FE にも、Leader になる前に同じ設定を適用してください。

### `lake_compaction_disable_ids`

- デフォルト：""
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：共有データモードでコンパクションが無効になっているテーブルまたはパーティションのリスト。形式はセミコロンで区切られた `tableId1;partitionId2` です。例: `12345;98765`。
- 導入時期：v3.4.5, v3.5.0

### `lake_compaction_history_size`

- デフォルト：20
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターのリーダー FE ノードのメモリに保持される最近の成功したコンパクションタスクレコードの数。`SHOW PROC '/compactions'` コマンドを使用して、最近の成功したコンパクションタスクレコードを表示できます。コンパクション履歴は FE プロセスメモリに格納され、FE プロセスが再起動されると失われることに注意してください。
- 導入時期：v3.1.0

### `lake_compaction_max_parallel_default`

- デフォルト：5（v4.2.0 以前：3）
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：テーブルプロパティ `lake_compaction_max_parallel` が指定されていない場合の、tablet あたりの並列コンパクションのサブタスクの最大数のデフォルト値。`0` は並列コンパクションを無効にします。この設定項目は、テーブルプロパティ `lake_compaction_max_parallel` のデフォルト値として使用されます。v4.2.1 以降、デフォルト値は `3` から `5` に変更されました。

### `lake_compaction_max_tasks`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターで許可される同時コンパクションタスクの最大数。この項目を `-1` に設定すると、同時タスク数が適応的に計算されることを示します。この値を `0` に設定すると、コンパクションが無効になります。
- 導入時期：v3.1.0

### `lake_compaction_score_selector_min_score`

- デフォルト：10.0
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターで自動コンパクションを行うためのコンパクションスコアのしきい値。自動コンパクションには、パーティションのスコアが `0` より大きく、かつこのしきい値以上であることが必要です。このパラメーターを `0` に設定しても、スコアが `0` のパーティションはスキップされます。手動コンパクションなどの優先要求には、これらのスコア条件は適用されません。
- 導入時期：v3.1.0

### `lake_compaction_score_upper_bound`

- デフォルト：2000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターのパーティションのコンパクションスコアの上限。`0` は上限がないことを示します。この項目は `lake_enable_ingest_slowdown` が `true` に設定されている場合にのみ有効になります。パーティションのコンパクションスコアがこの上限を超えると、受信ロードタスクは拒否されます。v3.3.6 以降、デフォルト値は `0` から `2000` に変更されました。
- 導入時期：v3.2.0

### `lake_compaction_interval_ms_on_success`

- デフォルト: 10000
- タイプ: Long
- 単位: ミリ秒
- 変更可能: はい
- 説明: 共有データクラスタで、あるパーティションの Compaction が成功した後、そのパーティションで次の Compaction を開始するまでの間隔。エイリアスは `lake_min_compaction_interval_ms_on_success` です。
- 導入時期：v3.2.0

### `lake_enable_balance_tablets_between_workers`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターでクラウドネイティブテーブルのタブレット移行中に、Compute ノード間でタブレットの数をバランスさせるかどうか。`true` は Compute ノード間でタブレットをバランスさせることを示し、`false` はこの機能を無効にすることを示します。
- 導入時期：v3.3.4

### `lake_enable_ingest_slowdown`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターでデータ取り込みの減速を有効にするかどうか。データ取り込みの減速が有効になっている場合、パーティションのコンパクションスコアが `lake_ingest_slowdown_threshold` を超えると、そのパーティションでのロードタスクがスロットルダウンされます。この設定は `run_mode` が `shared_data` に設定されている場合にのみ有効になります。v3.3.6 以降、デフォルト値は `false` から `true` に変更されました。
- 導入時期：v3.2.0

### `lake_ingest_slowdown_threshold`

- デフォルト：100
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターでデータ取り込みの減速をトリガーするコンパクションスコアのしきい値。データ取り込みの減速は `lake_enable_ingest_slowdown` が `true` に設定されている場合にのみ有効になります。このしきい値は、`lake_enable_ingest_slowdown` の設定にかかわらずタブレットの分割でも使用されます。パーティション内の一部のタブレットのみが分割され、かつパーティションのコンパクションスコアがこのしきい値を超える場合、そのパーティションで実行中のコンパクションはすぐにはキャンセルされず、完了を待ちます。分割の待機対象がそのコンパクションだけになってから 10 分経過しても完了しない場合は、キャンセルされます。
- 導入時期：v3.2.0

### `publish_version_max_threads`

- デフォルト：512
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターでのバージョン公開タスクの最大スレッド数。v4.0.5 および v4.1.0 以降、この項目の名前は `lake_publish_version_max_threads` から `publish_version_max_threads` に変更されました。旧名は引き続きエイリアスとして使用できます。
- 導入時期：v3.2.0

### `lake_publish_version_timeout_ms`

- デフォルト：60000
- タイプ：Int
- 単位：ミリ秒
- 変更可能：Yes
- 説明：共有データクラスターにおけるトランザクションのバージョン公開（Publish Version）RPC のタイムアウトです。この値は、FE がコンピュートノードの応答を待つ時間と、コンピュートノードが公開タスクに適用する期限の両方を制限するため、両者は常に一致します。1 つのトランザクションが大量の tablet を公開するなど、公開に本当にデフォルトより長い時間が必要で、公開タイムアウトによってトランザクションが失敗する場合は、この値を上げてください。
- 導入時期：v4.1.8

### `slow_publish_partition_log_threshold_ms`

- デフォルト：3000
- タイプ：Long
- 単位：ミリ秒
- 変更可能：Yes
- 説明：`PublishVersionDaemon` がパーティション公開の所要時間がこの値を超えた場合に、各フェーズの内訳（`executor_queue` + `db_lock_wait` + `fe_prep` + `rpc`）を WARN レベルで出力するしきい値です。稼働中のクラスターで公開レイテンシを調査する際は、この値を下げてサブ秒単位のジッターを捕捉できます。通常の許容範囲内の遅い公開を抑制するには、この値を上げます。デフォルト値では動作に変更はありません。
- 導入時期：v4.1.2

### `meta_sync_force_delete_shard_meta`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターのメタデータを直接削除し、リモートストレージファイルのクリーンアップをバイパスすることを許可するかどうか。クリーンアップするシャードが過剰に多く、FE JVM のメモリ圧力が極端に高くなる場合にのみ、この項目を `true` に設定することをお勧めします。この機能を有効にすると、シャードまたはタブレットに属するデータファイルが自動的にクリーンアップされないことに注意してください。
- 導入時期：v3.2.10, v3.3.3

### `run_mode`

- デフォルト：`shared_nothing`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks クラスターの実行モード。有効な値: `shared_data` および `shared_nothing` (デフォルト)。
  - `shared_data` は StarRocks を共有データモードで実行することを示します。
  - `shared_nothing` は StarRocks を共有なしモードで実行することを示します。

  > **CAUTION**
  >
  > - StarRocks クラスターで `shared_data` と `shared_nothing` モードを同時に採用することはできません。混合デプロイメントはサポートされていません。
  > - クラスターのデプロイ後に `run_mode` を変更しないでください。そうしないと、クラスターの再起動に失敗します。共有なしクラスターから共有データクラスターへの変換、またはその逆の変換はサポートされていません。

- 導入時期：-

### `shard_group_clean_threshold_sec`

- デフォルト：3600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：FE が共有データクラスターで未使用のタブレットおよびシャードグループをクリーンアップするまでの時間。このしきい値内に作成されたタブレットおよびシャードグループはクリーンアップされません。
- 導入時期：-

### `star_mgr_meta_sync_interval_sec`

- デフォルト：600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：FE が共有データクラスターで StarMgr と定期的なメタデータ同期を実行する間隔。
- 導入時期：-

### `starmgr_grpc_server_max_worker_threads`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE の starmgr モジュールの gRPC サーバーでハンドラーを実行するスレッドの最大数。スレッドプールは CPU コア数と同じ数のスレッドを常駐させ、すべてのスレッドがビジーの場合にのみ新しいスレッドを作成します。追加のスレッドは 60 秒間アイドル状態が続くと終了します。この数のスレッドがすべてビジーになると、新しい呼び出しはキューで待機します。有効な値: 1 以上。0 以下の値は、`fe.conf` でも `ADMIN SET FRONTEND CONFIG` でも拒否されます。
- 導入時期：v4.0.0, v3.5.8

### `starmgr_grpc_timeout_seconds`

- デフォルト：5
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- Description:
- 導入時期：-

### `starmgr_grpc_client_enable_http_proxy`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：共有データクラスターで、FE 内の StarMgr が CN に対して開始する gRPC 接続と、FE が StarMgr に対して開始する gRPC 接続が、HTTP プロキシを経由するかどうか。FE はプロキシを JVM のプロキシ設定（`-Dhttps.proxyHost` など）から取得し、`http_proxy` や `https_proxy` 環境変数を直接読み取ることはありません。デフォルト値の `false` では、これらの接続は JVM のプロキシ設定を無視して直接接続するため、FE の他の外部通信用に設定されたプロキシにクラスターノード間の通信が送られることはありません。これらの接続がプロキシを経由する必要がある場合にのみ `true` に設定してください。これは以前のバージョンの動作です。この項目は FE の他の外部通信には影響しません。FE はこの項目を起動時に一度だけ読み取るため、変更は FE の再起動後にのみ有効になります。CN 側の接続については、BE パラメータ `starlet_grpc_client_enable_http_proxy` を参照してください。
- 導入時期：v4.2.1

### `star_client_get_shard_info_batch_size`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスターで FE が多数の tablet を担当するコンピュートノードを一度に特定する場合（大きなテーブルに対するクエリやロードの計画時、AutoVacuum によるパーティションのクリーンアップ時、FE による tablet の削除時など）に、1 回の StarMgr リクエストで問い合わせる tablet 数の上限。これを超える問い合わせは、この数以下の tablet を含む複数のリクエストに分割され、順に送信されます。StarMgr は 1 回のリクエストに応答する間 tablet メタデータのロックを保持し、その間は StarMgr のメタデータ変更と、Follower FE での StarMgr メタデータのリプレイがブロックされます。そのため、大きなテーブルの全 tablet を 1 回のリクエストで問い合わせると、数秒間ブロックされることがあります。値を小さくすると 1 回あたりのブロック時間は短くなりますが、リクエスト数は増えます。`1` 未満の値は `1` として扱われます。
- 導入時期：v4.1.8

### `lake_scheduler_enable_colocate_group_sample`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：tablet スケジューラが大規模な colocate group のレプリカ分布を、group 内の全 tablet を走査する代わりに tablet のサンプリングによって推定するかどうか。colocate group に属する tablet をスケジュールする際、スケジューラは新しいレプリカの配置先を決めるために group 全体に対して Compute Node ごとのレプリカヒストグラムを構築します。数万個の tablet を含む group では、この全走査がスケジューリングコストの大部分を占めますが、正常な colocate group は均一に配置されており、その中のどの tablet も同じシグナルを返します。この項目が `true` に設定されている場合、スケジューラは `lake_scheduler_colocate_group_sample_threshold` を超える group について `lake_scheduler_colocate_group_sample_size` 個の tablet をランダムに抽出し、サンプリングした Compute Node ごとの件数を group 全体のサイズに線形にスケールアップします。正常で完全に配置された colocate group は全 tablet が同じ Compute Node 上にあるため、サンプルは真の分布を正確に再現します。リバランス中の group では誤差が生じますが、その誤差は有界であり、最悪でも準最適 (不正ではない) な配置になるだけで、バックグラウンドの tablet バランサーが後から調整します。サンプリングの対象は colocate group のみです。常に全 tablet を走査するには `false` に設定します。
- 導入時期：v4.1.5

### `lake_scheduler_colocate_group_sample_threshold`

- デフォルト：256
- タイプ：Int
- 単位：Count
- 変更可能：Yes
- 説明：colocate group がサンプリングの対象になるために超えている必要がある tablet 数。このサイズ以下の group は常に全走査されます。全走査のコストがもともと低く、サンプリングは誤差を増やすだけだからです。この項目は `lake_scheduler_enable_colocate_group_sample` が `true` に設定されている場合にのみ有効です。
- 導入時期：v4.1.5

### `lake_scheduler_colocate_group_sample_size`

- デフォルト：128
- タイプ：Int
- 単位：Count
- 変更可能：Yes
- 説明：colocate group が `lake_scheduler_colocate_group_sample_threshold` を超えたときにサンプリングされる tablet の数。サンプル数を増やすとリバランス中で偏った group に対する推定誤差は小さくなりますが、スケジューリング判断ごとのコストが増えるため、配置精度とスケジューリング遅延のトレードオフになります。この値は `lake_scheduler_colocate_group_sample_threshold` より十分に小さく保つべきです。そうでないと全走査に対する削減効果がほとんどなくなります。この項目は `lake_scheduler_enable_colocate_group_sample` が `true` に設定されている場合にのみ有効です。
- 導入時期：v4.1.5

### `lake_scheduler_colocate_group_sample_empty_fallback_percent`

- デフォルト：40
- タイプ：Int
- 単位：Percent
- 変更可能：Yes
- 説明：colocate group サンプリングの密度ガードで、許容される空サンプルの最大割合をパーセントで表します。抽出された tablet が候補 Compute Node 上にレプリカを持たない場合 (まだ配置されていない、またはその Compute Node 上にない場合)、その抽出は空サンプルとみなされます。空サンプルの割合がこのパーセンテージを超える場合、その group は配置が疎すぎてサンプルが真の分布を表せない (group が空の状態から一括で埋められている最中に起こります) ため、スケジューラはサンプルを破棄して全走査にフォールバックします。言い換えると、抽出された tablet の少なくとも (100 - この値)% が候補 Compute Node 上に配置されている場合にのみサンプルが信頼されます。したがって値が小さいほど保守的になり、サンプリングを行うためにより密な group が必要になります。安定して完全に配置された group は空サンプルがほぼ 0% になり、この値にかかわらず常に高速なサンプリング経路を通るため、この項目は一括充填中の過渡期のみを制御します。フォールバックを完全に無効にするには `100` に設定します。この項目は `lake_scheduler_enable_colocate_group_sample` が `true` に設定されている場合にのみ有効です。
- 導入時期：v4.1.5

### `lake_enable_incremental_shard_replica_journal`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：StarMgr がレプリカのみに関わる tablet の変更を、tablet 全体のスナップショットではなくレプリカの差分としてジャーナルに記録するかどうか。そうしない場合、単一のレプリカの追加、削除、状態遷移のたびに、ファイルパス、ストレージ認証情報、プロパティ、すべてのレプリカを含む tablet メタデータ全体が再シリアライズされます。そのうち約 95% は、レプリカ操作では変化しない状態を表しています。tablet のスケジューリングが頻繁なクラスタでは、これらのスナップショットがメタデータジャーナルの大半を占めます。この項目を持つ FE はすべて、リプレイ時に差分エントリを解釈できます。ゲートされるのは書き込み側だけなので、まずこの項目を持つバージョンを `false` のままデプロイしてクラスタが差分エントリをリプレイできる状態にし、その後で `true` に設定してください。クラスタ内にそれ以前のバージョンの FE が残っている間は有効にしないでください。そのような FE は 1 件ではなくすべてのレプリカ更新をスキップし、その結果生じた差異をエラーを報告しないまま自身のチェックポイントに書き込みます。ロールバックする場合は、この項目を `false` に設定し、メタデータチェックポイントを強制実行して既に書き込まれたエントリをイメージに取り込ませてから、バージョンをダウングレードしてください。`false` に設定しても、既にジャーナルにあるエントリが取り消されるわけではありません。有効なのは Leader FE の値のみで、両方の種類のエントリを含むジャーナルは正しくリプレイされるため、実行時の変更は安全です。
- 導入時期：v4.2.0

### `lake_enable_light_weight_tablet_creation`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：新規に作成するクラウドネイティブテーブルで、軽量な tablet 作成をデフォルトで有効にするかどうか。テーブル作成時にテーブルプロパティ `light_weight_tablet_creation` が指定されていない場合、この設定項目の値がそのプロパティの値として使用されます。軽量な tablet 作成を有効にすると、新しいパーティション、スキーマ変更、ロールアップのために tablet を作成する際に、初期の tablet メタデータをオブジェクトストレージに書き込まず、メタデータは最初に必要になった時点で FE から取得されます。
- 導入時期：v4.2.0

### `lake_enable_worker_shard_reverse_index`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：StarMgr が Compute Node から tablet への逆引きインデックスを保持するかどうか。そうしない場合、再起動した Compute Node の tablet を再スケジュールする処理と、Compute Node がハートビートごとに報告するレプリカを検証する処理は、いずれも tablet マップ全体を走査し、各 tablet にその Compute Node 上のレプリカがあるかを判定するため、Compute Node ごとにクラスタ内の tablet 数に比例したコストがかかります。このインデックスがあれば、コストはその Compute Node 自身の tablet 数のみに比例します。このインデックスは派生状態です。メタデータイメージのロード時に tablet マップから再構築され、以降は同じロックの下で維持されます。この項目が `false` の場合は構築も保持もされないため、無効のままにしてもコストはかかりません。StarMgr はメタデータイメージのロード時にこの項目を一度だけ読み取るため、変更は FE の再起動後にのみ有効になります。
- 導入時期：v4.2.0

### `lake_online_rewrite_partition_retry_timeout_second`

- デフォルト：600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：共有データモードの Range 分散テーブルに対するオンライン再書き込みが、あるパーティションの再書き込み `INSERT` の失敗後にそのパーティションを再試行し続ける時間の上限で、これを超えるとジョブ全体をキャンセルします。オンライン再書き込み（Range ソートキーのスキーマ変更、Range ロールアップ、またはマテリアライズドビューのソートキー再書き込み）は Alter スケジューラの 1 ティックごとに 1 パーティションずつデータを再構築するため、いずれかの `INSERT` の実行中に Compute Node が再起動またはクラッシュすると、そのパーティションだけが失敗します。この時間内であれば、ジョブは後続のティックで失敗したパーティションのみを再実行し、すでに再書き込みが完了した全パーティションをそのまま保持します。この時間を使い切ると、ジョブはキャンセルされ、直近の再書き込みエラーが報告されます。この時間は、そのパーティション自身の失敗した再試行によってのみ消費されます。各失敗は「その試行が実際に実行された時間 + 1 回の `alter_scheduler_interval_millisecond`」として計上され、ある試行の計上によってこの時間に達した時点でジョブは取り消されます。パーティションには必ず 1 回は再試行が与えられます。単一の試行だけでこの時間を超える場合でも同様です。そうでなければ、本来この時間より長く実行される再書き込みが、最初の一時的な失敗で取り消されてしまいます。パーティションが失敗ではなく待機に費やす時間——たとえば再書き込みを実行できる Compute Node が存在しない場合や、再書き込みが `COMMITTED` 済みで publish を待っている場合——はこの時間を消費せず、ジョブが別のパーティションを処理している時間も消費しません。そうした待機は代わりに `alter_table_timeout_second` によって制限されます。この値は Compute Node が復旧するまでにかかる時間より大きく設定してください。また、オンライン再書き込みが実行されている間はテーブルのコンパクションが延期されるため、`alter_table_timeout_second` よりも十分小さく保ってください。`0` に設定すると、最初の失敗でジョブをキャンセルします。
- 導入時期：v4.2.0

## データレイク

### `files_enable_insert_push_down_column_type`

- デフォルト：true
- エイリアス：`files_enable_insert_push_down_schema`
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：有効にすると、StarRocks は `INSERT INTO target_table SELECT ... FROM files()` 操作において、ターゲットテーブルの列型を `files()` テーブル関数にプッシュダウンします。files から推論済みの列の型のみが書き換えられ、列の追加や削除は行われません。複合型はスキップされます。これにより、ファイルベースの型推論の不正確さによる型不一致エラーが軽減されます。列名と型を含む完全なスキーマのプッシュダウンには、INSERT プロパティ `enable_push_down_schema` を使用してください。
- 導入時期：v3.4.0, v3.5.0

### `hdfs_read_buffer_size_kb`

- デフォルト：8192
- タイプ：Int
- 単位：Kilobytes
- 変更可能：Yes
- 説明：HDFS 読み取りバッファのサイズ (キロバイト単位)。StarRocks はこの値をバイト (`<< 10`) に変換し、`HdfsFsManager` で HDFS 読み取りバッファを初期化したり、ブローカーアクセスが使用されていない場合に BE タスク (例: `TBrokerScanRangeParams`、`TDownloadReq`) に送信される thrift フィールド `hdfs_read_buffer_size_kb` を設定したりするために使用します。`hdfs_read_buffer_size_kb` を増やすと、シーケンシャル読み取りスループットが向上し、システムコールオーバーヘッドが減少しますが、ストリームごとのメモリ使用量が増加します。減らすとメモリフットプリントが減少しますが、I/O 効率が低下する可能性があります。調整時にはワークロード (多くの小さなストリームと少数の大きなシーケンシャル読み取り) を考慮してください。
- 導入時期：v3.2.0

### `hdfs_write_buffer_size_kb`

- デフォルト：1024
- タイプ：Int
- 単位：Kilobytes
- 変更可能：Yes
- 説明：ブローカーを使用しない HDFS またはオブジェクトストレージへの直接書き込みに使用される HDFS 書き込みバッファサイズ (KB 単位) を設定します。FE はこの値をバイト (`<< 10`) に変換し、`HdfsFsManager` でローカル書き込みバッファを初期化します。また、Thrift リクエスト (例: TUploadReq、TExportSink、シンクオプション) に伝播され、バックエンド/エージェントが同じバッファサイズを使用するようにします。この値を増やすと、大きなシーケンシャル書き込みのスループットが向上しますが、ライターごとのメモリが増加します。減らすと、ストリームごとのメモリ使用量が減少し、小さな書き込みのレイテンシーが低下する可能性があります。`hdfs_read_buffer_size_kb` と並行して調整し、利用可能なメモリと同時ライターを考慮してください。
- 導入時期：v3.2.0


### `lake_enable_drop_tablet_cache`

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: Yes
- 説明: shared-data モードで、実データが削除される前に BE/CN 上のキャッシュをクリーンアップします。
- 導入バージョン: v4.0



### `lake_enable_drop_tablet_cache`

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: Yes
- 説明: shared-data モードで、実データが削除される前に BE/CN 上のキャッシュをクリーンアップします。
- 導入バージョン: v4.0


### `lake_batch_publish_max_version_num`

- デフォルト：10
- タイプ：Int
- 単位：Count
- 変更可能：Yes
- 説明：レイク (クラウドネイティブ) テーブルの公開バッチを構築する際に、連続するトランザクションバージョンをいくつのグループにまとめるかの上限を設定します。この値はトランザクショングラフバッチ処理ルーチン (getReadyToPublishTxnListBatch を参照) に渡され、TransactionStateBatch の候補範囲サイズの上限を決定します。値が大きいほど、より多くのコミットをバッチ処理することで公開スループットが向上しますが、アトミック公開の範囲が広がり (可視性レイテンシーが長く、ロールバック対象が大きくなる)、バッチはこの上限に達する前に終了する場合があります。バッチは、単独で公開されるレプリケーショントランザクションまたは DELETE トランザクションの前で終了し、`lake_enable_batch_publish_multi_table` が `false` の場合は複数のテーブルに書き込むトランザクションの前でも終了します。また、パーティションのバージョンが連続していない場合 (たとえば、スキーマ変更がバージョンを占有した場合) やロード済みのマテリアライズドインデックスが変わった場合、および削除されたテーブルに対するトランザクションの前でも終了します。`lake_enable_batch_publish_retry_freeze` が `true` の場合、再試行されるバッチには前回の試行のトランザクションのみが含まれます。ワークロードと可視性/レイテンシー要件に応じて調整してください。
- 導入時期：v3.2.0

### `lake_batch_publish_min_version_num`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：非推奨。v4.2.1 以降、このパラメータは効果がありません。**fe.conf** の既存の設定や、このパラメータに対する `ADMIN SET FRONTEND CONFIG` ステートメントがエラーにならないようにするためだけに残されています。共有データモードのバッチ公開では、各ラウンドで、他のトランザクションを待つ必要がなくなったコミット済みトランザクションごとにバッチを作成し、サイズにかかわらず公開します。1 つのバッチに含まれるトランザクションは最大 `lake_batch_publish_max_version_num` 個です。以前は、このパラメータでバッチに含めるトランザクションの最小数を設定し、最小数に満たないバッチはそのラウンドでは公開されませんでした。最小数に達することのないバッチ (たとえば、それ以降ロードが行われないテーブルへの最後のロードや、複数のテーブルに書き込むトランザクションの後ろで待機しているロード) は毎ラウンドスキップされるため、そのコミット済みトランザクションはいつまでも可視にならず、同じテーブルへの後続のロードもその後ろで待ち続けていました。
- 導入時期：v3.2.0

### `lake_publish_version_retry_interval_ms`

- デフォルト：1000
- タイプ：Long
- 単位：ミリ秒
- 変更可能：Yes
- 説明：共有データ (lake) モードにおいて、直前の公開が失敗したパーティションを PublishVersionDaemon が再試行するまでの最小間隔です。単一トランザクションの公開パスとバッチ公開パスの両方に適用されます。待機するのは実際に失敗したパーティションだけです。最初の試行で公開できたパーティションが遅延することはなく、先行バージョンが可視になるのを待っているだけのパーティションは失敗とはみなされません。この値を大きくすると、公開が失敗し続ける場合に leader とオブジェクトストレージにかかる負荷は減りますが、原因が解消してからの復旧は遅くなります。`0` を指定するとデーモンの実行ごとに再試行し、バックオフ導入前の動作に戻ります。負の値は `0` として扱われます。
- 導入時期：v4.2.0

### `lake_enable_batch_publish_version`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：有効にすると、PublishVersionDaemon は同じ Lake (共有データ) テーブル/パーティションの準備完了トランザクションをバッチ処理し、トランザクションごとの公開を発行するのではなく、まとめてバージョンを公開します。RunMode shared-data では、デーモンは getReadyPublishTransactionsBatch() を呼び出し、publishVersionForLakeTableBatch(...) を使用してグループ化された公開操作を実行します (RPC を削減し、スループットを向上させます)。無効の場合、デーモンは publishVersionForLakeTable(...) を介してトランザクションごとの公開にフォールバックします。実装は、スイッチが切り替えられたときに重複公開を避けるために内部セットを使用して進行中の作業を調整し、`publish_version_max_threads` を介したスレッドプールサイズ設定の影響を受けます。
- 導入時期：v3.2.0

### `lake_enable_batch_publish_multi_table`

- デフォルト：true（v4.2.0 以前：false）
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：バッチ発行 (Batch Publish) が連続する複数テーブルトランザクションを 1 回の発行操作にまとめることを許可するかどうか。同じテーブル群にまたがる小さなアトミックトランザクションを高頻度でコミットするワークロード（例えば、複数のテーブルに書き込む CDC パイプライン）に有効です。このようなワークロードでは、トランザクションごとの発行が共有テーブルの依存チェーン上で直列化され、コミットから可視化までのレイテンシーが増大します。`lake_enable_batch_publish_version` が `true` の場合にのみ有効です。v4.2.1 以降、デフォルト値は `false` から `true` に変更されました。v4.1.5 より前のバージョンの FE はこの機能をサポートしておらず、複数テーブルのトランザクションバッチをリプレイすると、最初のテーブルの Visible Log のみが適用されます。そのため、このようなバージョンからアップグレードする場合は、すべての FE ノードのアップグレードが完了するまで、アップグレード済みの各 FE ノードの **fe.conf** でこのパラメータを `false` に設定してください。アップグレード中に Leader FE のフェイルオーバーが発生すると、旧バージョンの FE ノードが稼働したまま、アップグレード済みの FE ノードが Leader になる可能性があるためです。クラスタをこのようなバージョンにダウングレードする場合は、このパラメータを `false` に設定し、変更前にコミットされたすべてのトランザクションが可視になるまで待ってから、メタデータスナップショットを作成してください。
- 導入時期：v4.1.5

### `lake_enable_batch_publish_retry_freeze`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：共有データテーブルのバッチ発行 (Batch Publish) が完了しなかったとき、再試行するバッチを前回の試行に含まれていたトランザクションだけに限定するかどうか。トランザクションが 1 つだけのバッチにも適用されます。これにより、その後にコミットされたトランザクションは再試行に含まれません。無効の場合、再試行時にバッチが作り直され、それらのトランザクションも含まれるため、各パーティションの新しいバージョンが変わり、前回の試行が古いバージョンで完了した作業を再利用できません。`false` に設定すると、次の発行ラウンドから従来どおりバッチを作り直します。`lake_enable_batch_publish_version` が `true` の場合にのみ有効です。
- 導入時期：v4.2.1

### `lake_enable_tablet_creation_optimization`

- デフォルト：false
- タイプ：boolean
- 単位：-
- 変更可能：Yes
- 説明：非推奨。このパラメータは効果がありません。**fe.conf** の既存の設定や、このパラメータに対する `ADMIN SET FRONTEND CONFIG` ステートメントがエラーにならないようにするためだけに残されています。共有データモードでは、クラウドネイティブテーブルまたはマテリアライズドビューが新しいパーティションの初期タブレットメタデータをどのように書き込むかは、テーブルプロパティ `file_bundling` のみで決まります。`file_bundling` が有効な場合、物理パーティション下のすべてのタブレットが単一のタブレットメタデータを共有します (Range 分散のテーブルを除きます。各タブレットが固有のキー範囲を持つためです)。無効な場合は、タブレットごとにメタデータが書き込まれます。ロールアップおよびスキーマ変更ジョブは、常にタブレットごとにメタデータを書き込みます。テーブルプロパティ `light_weight_tablet_creation` が有効な場合は、いずれの場合も作成時に初期タブレットメタデータは書き込まれません。以前は、このパラメータを有効にすると `file_bundling` が無効なテーブルでも共有タブレットメタデータが使われ、そのテーブルのロールアップまたはスキーマ変更ジョブが同じパーティション内の既存インデックスのタブレットメタデータを上書きする可能性がありました。このパラメータが有効だった間に作成されたパーティションは、引き続き読み取ることができます。
- 導入時期：v3.3.1, v3.4.0, v3.5.0

### `lake_create_tablet_max_retries`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：共有データモードでテーブル作成時に失敗した create tablet タスクの最大リトライ回数。CN が到達不能またはダウンしている場合、失敗したタスクは別の生存 CN でリトライされます。送信フェーズの失敗（RPCエラー、ノードダウン）のみがリトライされます。CN が返すエラーやタイムアウトはリトライされません。`0` に設定するとリトライを無効にします。
- 導入時期：v4.1

### `lake_use_combined_txn_log`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `true` に設定されている場合、システムは Lake テーブルが関連トランザクションの結合トランザクションログパスを使用することを許可します。共有データクラスターでのみ利用可能です。
- 導入時期：v3.3.7, v3.4.0, v3.5.0

### `lake_vector_index_build_warehouse`

- デフォルト：`default_warehouse`
- タイプ：String
- 単位：-
- 変更可能：はい
- 説明：共有データクラスタで非同期ベクターインデックス構築タスクを実行する Warehouse です。デフォルト以外の Warehouse 名を指定すると、ベクターインデックス構築をクエリおよびロードのワークロードから分離できます。`default_warehouse`、空の値、存在しない Warehouse、または利用できない Warehouse が指定された場合、StarRocks はテーブルに記録されたバックグラウンド Warehouse を使用し、最後にデフォルト Warehouse へフォールバックします。
- 導入時期：v4.2.0

### `lake_vi_build_load_tail_delay_ms`

- デフォルト：300000
- タイプ：Long
- 単位：ミリ秒
- 変更可能：はい
- 説明：最新の保留バージョンがロードのみで、保留中の Compaction 生成物を含まない Tablet について、非同期ベクターインデックス構築をディスパッチするまでの遅延時間です。この期間内に新しい Compaction が到着した場合、そのバージョンを末尾とまとめて構築し、間もなく Compaction される Rowset に対する不要な構築を回避します。Compaction 生成物は常に直ちにディスパッチされます。非同期ベクターインデックスを持つ共有データテーブルでのみ有効です。
- 導入時期：v4.2.0

### `lake_repair_metadata_fetch_max_version_batch_size`

- デフォルト: 160
- タイプ: Long
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで、タブレット修復時にタブレットメタデータを取得する際のバージョンスキャンの最大バッチサイズ。バッチサイズは 5 から開始し、この最大値に達するまで毎回倍増します。値を大きくすると、1 回のバッチでより多くのバージョンを取得でき、バージョン間のファイル存在キャッシュを活用して修復効率が向上します。5 未満の値が設定された場合、実行時に自動的に 5 に調整されます。
- 導入時期：v3.5.16, v4.0.9

### `enable_iceberg_commit_queue`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：Iceberg テーブルのコミットキューを有効にして、同時コミット競合を回避するかどうか。Iceberg は、メタデータコミットに楽観的並行性制御 (OCC) を使用します。複数のスレッドが同じテーブルに同時にコミットすると、「Cannot commit: Base metadata location is not same as the current table metadata location」のようなエラーで競合が発生する可能性があります。有効にすると、各 Iceberg テーブルにはコミット操作用の単一スレッドエクゼキューターがあり、同じテーブルへのコミットがシリアル化され、OCC 競合が防止されます。異なるテーブルは同時にコミットでき、全体のスループットを維持します。これは信頼性を向上させるためのシステムレベルの最適化であり、デフォルトで有効にする必要があります。無効にすると、楽観的ロック競合により同時コミットが失敗する可能性があります。
- 導入時期：v4.1.0

### `iceberg_commit_queue_timeout_seconds`

- デフォルト：300
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：Iceberg コミット操作が完了するまでの待機タイムアウト (秒単位)。コミットキュー (`enable_iceberg_commit_queue=true`) を使用する場合、各コミット操作はこのタイムアウト内で完了する必要があります。コミットがこのタイムアウトよりも長くかかる場合、キャンセルされ、エラーが発生します。コミット時間に影響する要因には、コミットされるデータファイルの数、テーブルのメタデータサイズ、基盤となるストレージ (S3、HDFS など) のパフォーマンスが含まれます。
- 導入時期：v4.1.0

### `iceberg_rewrite_commit_max_retries`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：Iceberg `rewrite_data_files` のコミットにおいて、Iceberg 自身のコミットリトライ (テーブルプロパティ `commit.retry.num-retries`) がすべて他のライターの同時コミット (例えばテーブルに継続的にデータを追加するストリーミングジョブ) に負けた場合に、最新の状態で再ロードしたテーブル上で追加でリトライする回数。リトライ間隔は 1 秒から指数的に増加し、最大 30 秒です。書き換え中のファイルに対する同時削除など、競合する変更はリトライされません。`0` に設定するとこのリトライを無効にします。コミット全体は引き続き `iceberg_commit_queue_timeout_seconds` 以内に完了する必要があります。
- 導入時期：v4.2.1

### `iceberg_commit_queue_max_size`

- デフォルト：1000
- タイプ：Int
- 単位：Count
- 変更可能：No
- 説明：Iceberg テーブルごとの保留中のコミット操作の最大数。コミットキュー (`enable_iceberg_commit_queue=true`) を使用する場合、これは単一テーブルのキューに入れられるコミット操作の数を制限します。制限に達すると、追加のコミット操作は呼び出し元のスレッドで実行されます (容量が利用可能になるまでブロックします)。この設定は FE 起動時に読み取られ、新しく作成されたテーブルエクゼキューターに適用されます。有効にするには FE の再起動が必要です。同じテーブルへの同時コミットが多いと予想される場合は、この値を増やしてください。この値が低すぎると、高並行時に呼び出し元スレッドでコミットがブロックされる可能性があります。
- 導入時期：v4.1.0

### `deltalake_checkpoint_meta_cache_global_memory_ratio`

- デフォルト：0
- タイプ：Double
- 単位：-
- 変更可能：No
- 説明：すべての Delta Lake カタログで共有する 1 つの Delta Log Checkpoint ファイルキャッシュに使用できる FE JVM ヒープの割合。カタログの数にかかわらず、合計がこの上限に収まります。デフォルトの `0` では、カタログごとに専用のキャッシュを持ち、その上限はカタログプロパティ `deltalake_checkpoint_meta_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。有効な値は `0` から `1` までです。変更を反映するには FE の再起動が必要です。
- 導入時期：-

### `deltalake_json_meta_cache_global_memory_ratio`

- デフォルト：0
- タイプ：Double
- 単位：-
- 変更可能：No
- 説明：すべての Delta Lake カタログで共有する 1 つの Delta Log JSON ファイルキャッシュに使用できる FE JVM ヒープの割合。デフォルトの `0` では、カタログごとに専用のキャッシュを持ち、その上限はカタログプロパティ `deltalake_json_meta_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。有効な値は `0` から `1` までです。変更を反映するには FE の再起動が必要です。
- 導入時期：-

### `iceberg_data_file_cache_global_memory_ratio`

- デフォルト：0
- タイプ：Double
- 単位：-
- 変更可能：No
- 説明：すべての Iceberg カタログで共有する 1 つの Data File Manifest キャッシュに使用できる FE JVM ヒープの割合。カタログの数にかかわらず、合計がこの上限に収まります。デフォルトの `0` では、カタログごとに専用のキャッシュを持ち、その上限はカタログプロパティ `iceberg_data_file_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。有効な値は `0` から `1` までです。変更を反映するには FE の再起動が必要です。
- 導入時期：-

### `iceberg_delete_file_cache_global_memory_ratio`

- デフォルト：0
- タイプ：Double
- 単位：-
- 変更可能：No
- 説明：すべての Iceberg カタログで共有する 1 つの Delete File Manifest キャッシュに使用できる FE JVM ヒープの割合。削除ファイルから構築される削除ファイルインデックスには、同じ割合の別キャッシュが割り当てられます。デフォルトの `0` では、どちらもカタログごとに専用で、その上限はカタログプロパティ `iceberg_delete_file_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。有効な値は `0` から `1` までです。変更を反映するには FE の再起動が必要です。
- 導入時期：-

### `iceberg_partition_cache_global_memory_ratio`

- デフォルト：0
- タイプ：Double
- 単位：-
- 変更可能：No
- 説明：すべての Iceberg カタログで共有する 1 つのパーティションキャッシュに使用できる FE JVM ヒープの割合。デフォルトの `0` では、カタログごとに専用のキャッシュを持ち、その上限はカタログプロパティ `iceberg_partition_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。有効な値は `0` から `1` までです。変更を反映するには FE の再起動が必要です。
- 導入時期：-

### `iceberg_metadata_table_payload_mode`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：Iceberg メタデータテーブルのクエリ（`$files`、`$snapshots`、`$partitions` など）に必要なテーブルと述語を、FE が BE と CN に送る方式。FE は常に Java シリアライズされたオブジェクトとして送りますが、ローリングアップグレード中のように BE が FE と異なるビルドで異なる Iceberg バージョンを使用している場合、BE はそれを読み取れないことがあります。`0`：Java シリアライズ形式のみを送ります。`1`：FE と異なるビルドを報告する稼働中の BE または CN がある間、FE はどのビルドでも読み取れる JSON 形式も送り、それらのノードは JSON 形式を読み取ります。`2`：FE は常に JSON 形式を送り、すべての BE と CN が JSON 形式を読み取ります。テスト専用です。
- 導入時期：v4.2.1

### `iceberg_remove_orphan_files_min_retention_seconds`

- デフォルト：86400
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：`remove_orphan_files` プロシージャの `older_than` は `現在時刻 - この値` より前でなければなりません。これより新しい `older_than` は拒否されます。それほど新しいファイルを削除すると、並行する書き込みがまだコミットしていないデータを消してしまい、テーブルが読み取り不能になるためです。制限されるのは明示的に指定した `older_than` のみで、省略した場合はプロシージャ自身の 7 日のデフォルトが使われます。プロシージャの実行中にそのテーブルへの書き込みが一切ない場合にのみ、この値を小さくしてください。
- 導入時期：v4.1.5

## その他

### `agent_task_resend_wait_time_ms`

- デフォルト：5000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：FE がエージェントタスクを再送信するまでに待機する必要がある期間。エージェントタスクは、タスク作成時間と現在時刻の間のギャップがこのパラメーターの値を超えた場合にのみ再送信できます。このパラメーターは、エージェントタスクの繰り返し送信を防ぐために使用されます。
- 導入時期：-

### `allow_system_reserved_names`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ユーザーが `__op` と `__row` で始まる名前の列を作成することを許可するかどうか。この機能を有効にするには、このパラメーターを `TRUE` に設定します。これらの名前形式は StarRocks の特殊な目的のために予約されており、そのような列を作成すると未定義の動作になる可能性があるため、この機能はデフォルトで無効になっています。
- 導入時期：v3.2.0

### `auth_token`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE が属する StarRocks クラスター内で ID 認証に使用されるトークン。このパラメーターが指定されていない場合、StarRocks はクラスターのリーダー FE が最初に起動されたときに、クラスターのランダムなトークンを生成します。
- 導入時期：-

### `authentication_failure_cache_capacity`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：`authentication_failure_cache_ttl_second` が記憶する拒否済み認証情報の最大件数。1 つのクライアント（またはユーザー名を次々に変える攻撃者）が占有できるメモリを制限し、超過分は古いものから破棄されます。
- 導入時期：v4.2, v4.1.6

### `authentication_failure_cache_ttl_second`

- デフォルト：10
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：security integration の認証チェーンが拒否した認証情報を記憶する時間。同じ誤ったパスワードを再試行するクライアントが試行ごとに LDAP バインドを発生させないようにするためのもので、この再試行が Active Directory の `badPwdCount` を増やしアカウントロックにつながります。キャッシュキーには認証情報のハッシュが含まれるため、パスワードを修正すると TTL の経過を待たずに直ちに反映されます。ディレクトリ自体に到達できないことによる失敗はキャッシュされません。`0` で無効になります。
- 導入時期：v4.2, v4.1.6

### `authentication_group_case_insensitive`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ログインで得られたグループ名が、大文字小文字だけが異なる `GRANT ... TO EXTERNAL GROUP` または `permitted_groups` のエントリーと一致するとみなすかどうか。LDAP の `cn` はディレクトリー内で大文字小文字を区別しないため、ディレクトリーが返す表記と異なる大文字小文字で書かれた GRANT が黙って無効になってはならず、デフォルトで有効です。グループの背後にある ID システムが大文字小文字を区別する場合（たとえば JWT の claim から読み取ったグループ）は `false` に設定し、`Admins` と `admins` を別のグループのままにしてください。影響するのは比較だけです。名前は到着したままの表記で保存・表示され、Apache Ranger にもそのまま渡されます。
- 導入時期：v4.2

### `authentication_ldap_case_insensitive`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：StarRocks 側での LDAP/AD ユーザー名の照合を大文字小文字の区別なしに緩めるかどうか。`true` に設定すると、`AUTHENTICATION_LDAP_SIMPLE` で作成されたユーザーと大文字小文字だけが異なるログイン名でもそのユーザーに解決されるため、ユーザーごとの DN と付与されたロールが有効になります。また LDAP security integration で認証されたログインは、クライアントが入力した表記ではなくディレクトリが保持する名前をセッション ID として使用します。この項目はログインが解決しうる保存済みユーザーの範囲を広げ、さらに `current_user()` と `SHOW PROCESSLIST` が返す値を変えるため、デフォルトでは無効です。ネイティブパスワード、JWT、OAuth2 で認証されたユーザーは影響を受けません。`AUTHENTICATION_LDAP_SIMPLE` で作成された 2 つのユーザーの名前が大文字小文字だけ異なる場合、その両方に一致するログインはどちらかに解決されるのではなく拒否されます。グループ名の照合はこの項目とは独立しています。
- 導入時期：v4.1.7

### `jwks_cache_ttl_seconds`

- デフォルト：600
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：JWKS URL ごとにキャッシュされる公開鍵セット（JWK Set）の有効期間。HTTP Bearer はリクエストごとに完全な認証を行うため、毎回 IdP から取得するのではなくキャッシュします。
- 導入時期：v4.2

### `jwks_cache_refresh_ahead_seconds`

- デフォルト：300
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：キャッシュされた JWKS の有効期限が切れる何秒前にバックグラウンドで更新するか。キャッシュミスを減らします。`jwks_cache_ttl_seconds` より小さい必要があります。既定値は TTL の半分にしてあり、更新が一度失敗しても TTL の半分だけ再試行の余地が残ります。ただしこれは比率ではなく絶対秒数なので、TTL を変更する際は併せて調整してください。
- 導入時期：v4.2

### `jwks_cache_outage_ttl_seconds`

- デフォルト：3600
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：IdP に到達できない場合に、発行済みトークンを検証できるよう、期限切れの古い JWKS を使い続ける最大時間。
- 導入時期：v4.2

### `jwks_cache_refresh_rate_limit_seconds`

- デフォルト：30
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：未知の鍵 ID（`kid`）が JWKS の強制更新を引き起こせる最小間隔。kid フラッディングを防ぎます。
- 導入時期：v4.2

### `authentication_ldap_simple_max_retries`

- デフォルト: 2
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: Bind または管理者 Bind/検索操作ごとの追加リトライ回数。有効範囲：[0, 5]。0 はリトライなしの 1 回の試行です。

### `authentication_ldap_simple_retry_interval_ms`

- デフォルト: 200
- タイプ: Int
- 単位: ms
- 変更可能: はい
- 説明: リトライのバックオフ基準間隔。有効範囲：[1, 10000]。失敗ごとに待機時間が倍増し、最大 10000 ms です。検索リソースは待機前に閉じられます。一時的な接続障害と認識可能な JNDI 応答読み取りタイムアウトのみリトライします。同じ操作の認証情報、権限、DN、設定、TLS 検証エラーはリトライしません。スレッドの割り込みでリトライと DN パターンの切り替えを停止します。

設定は各 Bind または検索操作の開始時に読み取られ、FE の再起動なしで後続の操作に適用されます。LDAP 認証専用であり、LDAP Group Provider には適用されません。複数の DN パターンを含むログイン全体の期限は保証しません。

既存の `authentication_ldap_simple_conn_timeout_ms` と `authentication_ldap_simple_conn_read_timeout_ms` を使用し、デフォルトの 30000 ms を維持します。どちらも有効範囲は [1, 300000] です。JDK によっては、初期 Bind と LDAPS ハンドシェイクの待機に読み取りタイムアウトではなく接続タイムアウトが使用されます。

### `authentication_ldap_simple_bind_base_dn`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：LDAP サーバーがユーザーの認証情報の検索を開始する基底 DN。
- 導入時期：-

### `authentication_ldap_simple_bind_dn_pattern`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：直接バインド認証用の DN パターン。ユーザー名のプレースホルダーとして `${USER}` を使用します。パターンは有効な LDAP Distinguished Name（DN）を生成する必要があります。`${USER}@domain` のような UPN 形式はサポートされていません。例：`uid=${USER},ou=People,dc=example,dc=com`。複数のパターンをセミコロンで区切ることができ、システムは成功するまで順番に試行します。設定すると検索ステップがスキップされ、構築された DN で直接バインド認証が行われます。

### `authentication_ldap_simple_bind_root_dn`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：ユーザーの認証情報を検索するために使用される管理者 DN。
- 導入時期：-

### `authentication_ldap_simple_bind_root_pwd`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：ユーザーの認証情報を検索するために使用される管理者のパスワード。
- 導入時期：-

### `authentication_ldap_simple_conn_read_timeout_ms`

- デフォルト：30000
- タイプ：Int
- 単位：ミリ秒
- 変更可能：Yes
- 説明：`authentication_ldap_simple` が実行する LDAP バインドのソケット読み取りタイムアウト。`authentication_ldap_simple_conn_timeout_ms` を参照してください。
- 導入時期：v4.2, v4.1.6

### `authentication_ldap_simple_conn_timeout_ms`

- デフォルト：30000
- タイプ：Int
- 単位：ミリ秒
- 変更可能：Yes
- 説明：`authentication_ldap_simple` が実行する LDAP バインドの TCP 接続タイムアウト。設定しない場合は OS の TCP タイムアウトにフォールバックし、ディレクトリに到達できないときにリクエストを処理しているスレッド（security integration が HTTP・Arrow Flight・BE→FE のロード RPC も認証するようになったため、これらのチャネルのワーカースレッド）を数分間占有する可能性があります。認証を早く失敗させたい場合は小さくしてください。
- 導入時期：v4.2, v4.1.6

### `authentication_ldap_simple_group_source`

- デフォルト：group_provider
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：LDAP で認証されたユーザーのグループの取得元に関するクラスター全体のデフォルト値。有効な値：`group_provider`（設定された Group Provider のみ。以前のバージョンと同じ動作）、`memberof`（ユーザー自身の LDAP エントリーのグループメンバーシップ属性のみ）、`both`（両方の和集合）。同名の security integration プロパティがこの値を上書きします。不正な値は `group_provider` として扱われ、ERROR レベルで記録されます。これにより、入力ミスによってすべての LDAP ユーザーがログインできなくなることを防ぎます。
- 導入時期：v4.1.6

### `authentication_ldap_simple_memberof_attr`

- デフォルト：memberOf
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：`authentication_ldap_simple_group_source` が `memberof` または `both` の場合に使用される、ユーザーエントリー上でグループメンバーシップを保持する属性名のクラスター全体のデフォルト値。`memberOf` は Active Directory および `memberof` overlay を導入した OpenLDAP に適合します。Oracle Directory Server と 389 Directory Server は `isMemberOf` を使用します。同名の security integration プロパティがこの値を上書きします。
- 導入時期：v4.1.6

### `authentication_ldap_simple_server_host`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：LDAP サーバーが実行されているホスト。
- 導入時期：-

### `authentication_ldap_simple_server_port`

- デフォルト：389
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：LDAP サーバーのポート。
- 導入時期：-

### `authentication_ldap_simple_user_search_attr`

- デフォルト：uid
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：ユーザーエントリー上でログイン名を保持する属性の名前で、検索バインドモードの検索フィルターの構築に使われます。`uid` は OpenLDAP に適しています。Active Directory では `sAMAccountName` を設定してください。AD のエントリーの RDN は表示名であり、`uid` は管理者が設定しない限り空だからです。この選択により `authentication_ldap_simple_bind_dn_pattern` は使えなくなります。詳細は [Security Integration](../../user_privs/authentication/security_integration.md) の同名プロパティを参照してください。
- 導入時期：-

### `backup_clean_check_interval_seconds`

- デフォルト: 3600
- タイプ: Long
- 単位: 秒
- 変更可能: Yes
- 説明: Leader FE が期限切れのバックアップスナップショットを探す間隔。`enable_backup_snapshot_auto_clean` が `true` の場合のみ有効です。変更は次回のラウンドから反映され、再起動は不要です。
- 導入バージョン: v4.2.0

### `backup_clean_retry_limit`

- デフォルト: 3
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: 自動クリーンアップが 1 つのスナップショットに対して連続で何回失敗したら、そのスナップショットを対象から外すか。カウントされるのは自動クリーンアップ自身の失敗のみです。カウントはメモリ上にのみ保持されるため、FE の再起動、Leader の切り替え、またはこの値を大きくすると再試行が再開されます。DROP SNAPSHOT はこの値に関係なくスナップショットを削除します。
- 導入バージョン: v4.2.0

### `backup_job_default_timeout_ms`

- デフォルト：86400 * 1000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：バックアップジョブのタイムアウト期間。この値を超えると、バックアップジョブは失敗します。
- 導入時期：-

### `enable_backup_snapshot_auto_clean`

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: Yes
- 説明: 期限切れのバックアップスナップショットをリポジトリから自動的に削除するかどうか。リポジトリ内の job info ファイルに、作成元クラスタとして本クラスタが記録されており、かつ有効期限を過ぎている場合にのみ削除されます。他のクラスタが作成したスナップショット、本機能の導入前に作成されたスナップショット、および保持ポリシーを読み取れないスナップショットが自動的に削除されることはありません。[BACKUP](../../../sql-reference/sql-statements/backup_restore/BACKUP.md) の `ttl` プロパティを参照してください。
- 導入バージョン: v4.2.0

### `enable_collect_tablet_num_in_show_proc_backend_disk_path`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`SHOW PROC /BACKENDS/{id}` コマンドで各ディスクのタブレット数を収集することを有効にするかどうか。
- 導入時期：v4.0.1, v3.5.8

### `enable_colocate_restore`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：コロケーションテーブルのバックアップと復元を有効にするかどうか。`true` はコロケーションテーブルのバックアップと復元を有効にすることを示し、`false` は無効にすることを示します。
- 導入時期：v3.2.10, v3.3.2

### `enable_external_catalog_information_schema_tables_access_full_metadata`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：外部カタログ（Hive、Iceberg、JDBC など）内のテーブルを解決する際に、`information_schema.tables` が外部メタデータサービスにアクセスすることを許可するかどうかを制御します。`false`（デフォルト）に設定すると、外部テーブルの `TABLE_COMMENT` などの列は空になる場合がありますが、クエリは高速でリモート呼び出しを回避します。`true` に設定すると、FE は対応する外部メタデータサービスに問い合わせ、`TABLE_COMMENT` などのフィールドを埋めることができますが、テーブルごとに追加のレイテンシとリモート呼び出しが発生します。
- 導入時期：-

### `enable_hms_partition_filter_pushdown`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：サポートされている Hive `STRING` パーティション述語（`CHAR(n)` / 長さ指定 `VARCHAR(n)` 列および Hive パーティションパスエスケープ文字を含むリテラルを除き、`=`、`IN`、`AND`、および全体が変換可能な `OR` からなる非派生のトップレベル `AND` 連言項に限定）を `get_partitions_by_filter` 経由でネイティブ Hive Metastore（HMS）にプッシュダウンするかどうか。全パーティション名がまだキャッシュされていないネイティブ HMS バックエンドの Hive カタログにのみ有効です。フィルタプッシュダウン経路では全パーティション名キャッシュ（`enable_cache_list_names`）は充填されないため、主に `enable_cache_list_names = false` の場合やパーティション名が頻繁に更新される環境で効果を発揮します。Hive カタログの `PROPERTIES` で `"enable_hms_partition_filter_pushdown"` が設定されている場合は、カタログ側の設定が優先されます。HMS がエラーを返した場合や一致したパーティション数が `hms_partition_filter_pushdown_max_partitions` を超えた場合、FE は `listPartitionNames` にフォールバックします。
- 導入時期：-

### `enable_materialized_view_concurrent_prepare`

- デフォルト：true
- タイプ：Boolean
- Unit:
- 変更可能：Yes
- 説明：パフォーマンスを向上させるために、マテリアライズドビューを並行して準備するかどうか。
- 導入時期：v3.4.4

### `enable_metric_calculator`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：メトリックを定期的に収集する機能を有効にするかどうかを指定します。有効な値: `TRUE` および `FALSE`。`TRUE` はこの機能を有効にすることを指定し、`FALSE` はこの機能を無効にすることを指定します。
- 導入時期：-

### `enable_table_metrics_collect`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：FE でテーブルレベルのメトリックをエクスポートするかどうか。無効にすると、FE はテーブルメトリック (テーブルスキャン/ロードカウンターやテーブルサイズメトリックなど) のエクスポートをスキップしますが、カウンターはメモリに記録されます。
- 導入時期：-

### `enable_mv_post_image_reload_cache`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：FE がイメージをロードした後、リロードフラグチェックを実行するかどうか。ベースマテリアライズドビューに対してチェックが実行された場合、それに関連する他のマテリアライズドビューに対しては不要です。
- 導入時期：v3.5.0

### `enable_mv_query_context_cache`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クエリ書き換えパフォーマンスを向上させるために、クエリレベルのマテリアライズドビュー書き換えキャッシュを有効にするかどうか。
- 導入時期：v3.3

### `enable_mv_refresh_collect_profile`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：すべてのマテリアライズドビューに対して、デフォルトでマテリアライズドビューの更新時にプロファイルを有効にするかどうか。
- 導入時期：v3.3.0

### `enable_mv_refresh_extra_prefix_logging`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：デバッグを容易にするために、ログにマテリアライズドビュー名をプレフィックスとして含めることを有効にするかどうか。
- 導入時期：v3.4.0

### `enable_mv_refresh_query_rewrite`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビューの更新中にクエリ書き換えを有効にして、クエリパフォーマンスを向上させるために基底テーブルではなく書き換えられた MV を直接使用できるようにするかどうか。
- 導入時期：v3.3

### `enable_trace_historical_node`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：システムが履歴ノードをトレースすることを許可するかどうか。この項目を `true` に設定することで、キャッシュ共有機能を有効にし、エラスティック スケーリング中にシステムが適切なキャッシュノードを選択できるようにすることができます。
- 導入時期：v3.5.1

### `es_state_sync_interval_second`

- デフォルト：10
- タイプ：Long
- 単位：Seconds
- 変更可能：No
- 説明：FE が Elasticsearch インデックスを取得し、StarRocks 外部テーブルのメタデータを同期する時間間隔。
- 導入時期：-

### `explain_dict_column_size`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：`EXPLAIN VERBOSE` の出力において、各スキャンノードの `dict_col` フィールドに表示される低カーディナリティ辞書最適化カラムの最大数。スキャンノードに適用された辞書カラムの数がこの値を超える場合、リストは切り詰められ、省略記号が付加されます。`0` 以下の値は `0` として扱われ、リスト全体が切り詰められます。この項目は `EXPLAIN VERBOSE` の出力にのみ影響し、クエリに対する辞書最適化の適用方法は変更しません。
- 導入時期：v4.2.0

### `gtid_batch_window_ms`

- デフォルト：5000
- タイプ：Long
- 単位：ミリ秒
- 変更可能：Yes
- 説明：次の gtid が現在のバッチ終端を超えるときに、FE が先回りして予約するミリ秒ウィンドウ。`1` 未満の値は `1` として扱います。ウィンドウは snowflake の残り 42 ビットタイムスタンプに収まっている必要があり、それを超えると予約境界をラップせず発番に失敗します。有効な範囲で値を大きくするとメタデータジャーナルの書き込みは減ります。副作用として、リーダーフェイルオーバー時に未使用の予約は破棄され、gtid のタイムスタンプはこのウィンドウ分まで前方に跳ねることがあります。
- 導入時期：-

### `hive_meta_cache_refresh_interval_s`

- デフォルト：3600 * 2
- タイプ：Long
- 単位：Seconds
- 変更可能：No
- 説明：Hive 外部テーブルのキャッシュされたメタデータが更新される時間間隔。
- 導入時期：-

### `hive_meta_store_timeout_s`

- デフォルト：10
- タイプ：Long
- 単位：Seconds
- 変更可能：No
- 説明：Hive メタストアへの接続がタイムアウトするまでの時間。
- 導入時期：-

### `hive_partition_stats_rpc_batch_size`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：Hive メタストアにパーティション列統計情報を要求する際、1 回のリクエストに含めるパーティションの最大数。多数のパーティションを含むリクエストは遅くなることがあり（例えば AWS Glue はパーティションを 1 つずつ処理します）、タイムアウトしたリクエストは何も返しません。そのため StarRocks はこのサイズごとにパーティション列統計情報を分割して取得します。
- 導入時期：v4.2.1

### `hive_partition_stats_rpc_max_split_depth`

- デフォルト：3
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：パーティション列統計情報リクエストのバッチが転送エラー（読み取りタイムアウトなど）で失敗した後、そのバッチを半分に分割して再試行する最大回数。再試行されるのは失敗したバッチのみです。それでも失敗した場合、StarRocks はそのリクエストの残りのバッチを取得せず、取得できなかったパーティションには列統計情報がありません。バックグラウンド更新では、それらのパーティションのキャッシュ済み列統計情報が保持されます。パーティション名によるパーティション（パーティションメタデータ）の取得リクエストも同じ方法で分割・再試行されますが、すべてのパーティションを返す必要があるため、少なくとも単一パーティションまで分割されます。`0` を指定すると両方のリクエストで再試行しません。
- 導入時期：v4.2.1

### `hms_partition_filter_pushdown_max_partitions`

- デフォルト：1000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：`listPartitionNames` にフォールバックするまでに HMS `get_partitions_by_filter` で取得を許可する最大パーティション数。正の整数 `N`（上限 `32766`）を指定すると最大 `N + 1` 個のパーティションを要求し、一致数が `N` を超えた場合は `listPartitionNames` にフォールバックして、広いフィルタ条件で大量の `Partition` Thrift オブジェクトが返されるのを防ぎます。`0` は HMS パーティションフィルタプッシュダウンを無効にします。`-1` は無制限（`max_parts = -1`）で要求します。HMS で `max_parts` 適用後に個々のパーティションを除外するカスタムサーバーサイド `MetaStoreFilterHook` を使用している場合は、`-1` に設定するか `enable_hms_partition_filter_pushdown` を無効にしてください。Hive カタログの `PROPERTIES` で `"hms_partition_filter_pushdown_max_partitions"` が設定されている場合は、カタログ側の設定が優先されます。
- 導入時期：-

### `jdbc_connection_idle_timeout_ms`

- デフォルト：600000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：No
- 説明：JDBC カタログへのアクセス接続がタイムアウトするまでの最大時間。タイムアウトした接続はアイドル状態と見なされます。
- 導入時期：-

### `jdbc_connection_timeout_ms`

- デフォルト：10000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：No
- 説明：HikariCP コネクションプールが接続を取得するまでのタイムアウト (ミリ秒単位)。この時間内にプールから接続を取得できない場合、操作は失敗します。
- 導入時期：v3.5.13

### `jdbc_query_timeout_ms`

- デフォルト：30000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：JDBC ステートメントのクエリ実行のタイムアウト (ミリ秒単位)。このタイムアウトは、JDBC カタログを通じて実行されるすべての SQL クエリ (パーティションメタデータクエリなど) に適用されます。この値は、JDBC ドライバーに渡されるときに秒に変換されます。
- 導入時期：v3.5.13

### `jdbc_network_timeout_ms`

- デフォルト：30000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：JDBC ネットワーク操作 (ソケット読み取り) のタイムアウト (ミリ秒単位)。このタイムアウトは、外部データベースが応答しない場合に無期限のブロッキングを防ぐために、データベースメタデータ呼び出し (getSchemas()、getTables()、getColumns() など) に適用されます。
- 導入時期：v3.5.13

### `jdbc_connection_max_lifetime_ms`

- デフォルト: 300000
- タイプ: Long
- 単位: ミリ秒
- 変更可能: いいえ
- 説明: JDBC接続プール内の接続の最大寿命。このタイムアウト前に接続はリサイクルされ、古い接続を防ぎます。外部データベースの接続タイムアウトよりも短くする必要があります。許可される最小値は30000（30秒）です。
- 導入バージョン: -

### `jdbc_connection_keepalive_time_ms`

- デフォルト: 30000
- タイプ: Long
- 単位: ミリ秒
- 変更可能: いいえ
- 説明: アイドル状態のJDBC接続のキープアライブ間隔。アイドル状態の接続はこの間隔でテストされ、古い接続を積極的に検出します。0に設定するとキープアライブプロービングを無効にします。有効な場合、>= 30000かつ`jdbc_connection_max_lifetime_ms`より小さい必要があります。無効な有効値はサイレントに無効化されます（0にリセット）。
- 導入バージョン: -

### `jdbc_connection_leak_detection_threshold_ms`

- デフォルト: 0
- タイプ: Long
- 単位: ミリ秒
- 変更可能: いいえ
- 説明: JDBC接続リーク検出のしきい値。この値よりも長く接続が保持された場合、警告がログに記録されます。無効にするには0に設定します。これは、接続を長時間保持するコードパスを特定するためのデバッグ支援です。
- 導入バージョン: -


### `jdbc_connection_pool_size`

- デフォルト：8
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：JDBC カタログにアクセスするための JDBC 接続プールの最大容量。
- 導入時期：-

### `jdbc_meta_default_cache_enable`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：JDBC カタログのメタデータキャッシュが有効になっているかどうかのデフォルト値。true に設定すると、新しく作成された JDBC カタログはデフォルトでメタデータキャッシュが有効になります。
- 導入時期：-

### `jdbc_meta_default_cache_expire_sec`

- デフォルト：600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：JDBC カタログのメタデータキャッシュのデフォルトの有効期限。`jdbc_meta_default_cache_enable` が true に設定されている場合、新しく作成された JDBC カタログはデフォルトでメタデータキャッシュの有効期限を設定します。
- 導入時期：-

### `jdbc_row_count_cache_refresh_sec`

- デフォルト：600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：JDBC テーブルの行数キャッシュのバックグラウンド更新間隔。この間隔を過ぎると、古い値を即座に返しながらバックグラウンドで非同期に再読み込みします。カタログプロパティ `jdbc_row_count_cache_refresh_sec` でカタログごとに上書き可能です。
- 導入時期：-

### `jdbc_row_count_cache_expire_sec`

- デフォルト：1200
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：JDBC テーブルの行数キャッシュエントリの強制削除 TTL。この期間内にアクセスされなかったエントリは削除されます。`jdbc_row_count_cache_refresh_sec` より大きい値を設定してください。カタログプロパティ `jdbc_row_count_cache_expire_sec` でカタログごとに上書き可能です。
- 導入時期：-

### `jdbc_row_count_cache_max_size`

- デフォルト：10000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：JDBC カタログごとの行数キャッシュの最大エントリ数。テーブル数が多いカタログのメモリ増大を制限します。カタログプロパティ `jdbc_row_count_cache_max_size` でカタログごとに上書き可能です。
- 導入時期：-

### `jdbc_minimum_idle_connections`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：JDBC カタログにアクセスするための JDBC 接続プールのアイドル接続の最小数。
- 導入時期：-

### `jwt_jwks_url`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JSON Web Key Set (JWKS) サービスの URL、または `fe/conf` ディレクトリ下の公開鍵ローカルファイルへのパス。
- 導入時期：v3.5.0

### `jwt_principal_field`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JWT のサブジェクト (`sub`) を示すフィールドを識別するために使用される文字列。デフォルト値は `sub` です。このフィールドの値は StarRocks へのログインに使用するユーザー名と同一である必要があります。
- 導入時期：v3.5.0

### `jwt_required_audience`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JWT のオーディエンス (`aud`) を識別するために使用される文字列のリスト。JWT が有効であると見なされるのは、リスト内の値のいずれかが JWT のオーディエンスと一致する場合のみです。
- 導入時期：v3.5.0

### `jwt_required_issuer`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JWT の発行者 (`iss`) を識別するために使用される文字列のリスト。JWT が有効であると見なされるのは、リスト内の値のいずれかが JWT の発行者と一致する場合のみです。
- 導入時期：v3.5.0

### locale

- デフォルト：`zh_CN.UTF-8`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE が使用する文字セット。
- 導入時期：-

### `max_agent_task_threads_num`

- デフォルト：4096
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：エージェントタスクスレッドプールで許可されるスレッドの最大数。
- 導入時期：-

### `max_download_task_per_be`

- デフォルト：0
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：各 RESTORE 操作において、StarRocks が BE ノードに割り当てるダウンロードタスクの最大数。この項目が 0 以下に設定されている場合、タスク数に制限は課されません。
- 導入時期：v3.1.0

### `max_mv_check_base_table_change_retry_times`

- デフォルト：10
- タイプ：-
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビューの更新時に、基底テーブルの変更を検出するための最大再試行回数。
- 導入時期：v3.3.0

### `max_mv_refresh_failure_retry_times`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビューの更新が失敗した場合の最大再試行回数。
- 導入時期：v3.3.0

### `max_mv_refresh_try_lock_failure_retry_times`

- デフォルト：3
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビューの更新が失敗した場合の、ロック試行の最大再試行回数。
- 導入時期：v3.3.0

### `max_small_file_number`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE ディレクトリに格納できる小型ファイルの最大数。
- 導入時期：-

### `max_small_file_size_bytes`

- デフォルト：1024 * 1024
- タイプ：Int
- 単位：Bytes
- 変更可能：Yes
- 説明：小型ファイルの最大サイズ。
- 導入時期：-

### `max_upload_task_per_be`

- デフォルト：0
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：各 BACKUP 操作において、StarRocks が BE ノードに割り当てるアップロードタスクの最大数。この項目が 0 以下に設定されている場合、タスク数に制限は課されません。
- 導入時期：v3.1.0

### `mv_create_partition_batch_interval_ms`

- デフォルト：1000
- タイプ：Int
- 単位：ms
- 変更可能：Yes
- 説明：マテリアライズドビューの更新中、複数のパーティションを一括作成する必要がある場合、システムはそれらをそれぞれ 64 パーティションのバッチに分割します。頻繁なパーティション作成による障害のリスクを軽減するため、作成頻度を制御するために各バッチ間にデフォルトの間隔 (ミリ秒単位) が設定されます。
- 導入時期：v3.3

### `mv_incremental_refresh_wait_visible_timeout_ms`

- デフォルト：300000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：マテリアライズドビューの増分リフレッシュが、プランを作成する前に、そのマテリアライズドビュー上のコミット済みトランザクションが可視になるまで待機する最大時間。それまでに可視にならないトランザクションが残っている場合、リフレッシュはデータを書き込まずに失敗し、次のリフレッシュで再び待機します。
- 導入時期：v4.2.1

### `mv_plan_cache_max_size`

- デフォルト：1000
- タイプ：Long
- Unit:
- 変更可能：Yes
- 説明：マテリアライズドビュー計画キャッシュの最大サイズ (マテリアライズドビューの書き換えに使用されます)。透過的クエリ書き換えに多くのマテリアライズドビューが使用されている場合、この値を増やすことができます。この値は FE 起動時にキャッシュが作成されるときに一度だけ読み取られるため、実行時に変更した値は FE を再起動するまで有効になりません。
- 導入時期：v3.2

### `mv_plan_cache_thread_pool_size`

- デフォルト：8
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：非推奨。v3.5.14、v4.0.7、v4.1 以降、このパラメータは効果がありません。マテリアライズドビュー計画キャッシュ (マテリアライズドビュー書き換えに使用されます) をロードするスレッドプールのサイズは、2 と CPU コア数の 4 分の 3 のうち大きい方に固定されています。
- 導入時期：v3.2

### `mv_refresh_default_planner_optimize_timeout`

- デフォルト：30000
- タイプ：-
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビュー更新時のオプティマイザの計画フェーズのデフォルトタイムアウト。
- 導入時期：v3.3.0

### `mv_refresh_fail_on_filter_data`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：更新時にフィルタリングされたデータがある場合、マテリアライズドビューの更新は失敗します (デフォルトは true)。そうでない場合、フィルタリングされたデータを無視して成功を返します。
- 導入時期：-

### `mv_refresh_force_partition_type`

- デフォルト：0
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：指定したパーティションタイプのマテリアライズドビューについて、ベーステーブルが変更されたかどうかにかかわらず、リフレッシュ時に強制的にリフレッシュします。データ変更を正確に検出できない外部テーブル上のマテリアライズドビューに有用です。値はビットマップです：`0` は無効、`1` は非パーティションマテリアライズドビュー、`2` は Range パーティションマテリアライズドビュー、`4` は List パーティションマテリアライズドビューを対象とします。値を合計して組み合わせることができます。たとえば `7` は 3 つすべてのタイプを対象とします。`refresh_mode` が `INCREMENTAL` のマテリアライズドビューには適用されません。
- 導入時期：v3.5.16, v4.0.9, v4.1

### `mv_refresh_try_lock_timeout_ms`

- デフォルト：30000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：マテリアライズドビューの更新が、基底テーブル/マテリアライズドビューの DB ロックを試行するデフォルトの試行ロックタイムアウト。
- 導入時期：v3.3.0

### `mv_use_creator_based_authorization`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビューのバックグラウンド操作を認可する際に使用するユーザー ID を制御します。これには、更新タスクとクエリリライトに使用されるプランキャッシュの構築の両方が含まれます。`true`（デフォルト、作成者ベースの認可）に設定すると、これらの操作はマテリアライズドビューの作成者として認可され、作成者のすべてのロールが有効化されます。`false`（root ベースの認可）に設定すると、`'root'@'%'` として認可されます。つまり、マテリアライズドビューのプランは ROOT 権限で構築されます。LDAP 認証クラスターとの互換性のために `false` に設定します。
- 導入時期：v3.5.5

### `oauth2_auth_server_url`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：認証 URL。OAuth 2.0 認証プロセスを開始するためにユーザーのブラウザがリダイレクトされる URL。
- 導入時期：v3.5.0

### `oauth2_client_id`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks クライアントの公開識別子。
- 導入時期：v3.5.0

### `oauth2_client_secret`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks クライアントを認証サーバーで認証するために使用されるシークレット。
- 導入時期：v3.5.0

### `oauth2_jwks_url`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JSON Web Key Set (JWKS) サービスの URL、または `conf` ディレクトリ下のローカルファイルへのパス。
- 導入時期：v3.5.0

### `oauth2_principal_field`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JWT のサブジェクト (`sub`) を示すフィールドを識別するために使用される文字列。デフォルト値は `sub` です。このフィールドの値は StarRocks へのログインに使用するユーザー名と同一である必要があります。
- 導入時期：v3.5.0

### `oauth2_redirect_url`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：OAuth 2.0 認証が成功した後にユーザーのブラウザがリダイレクトされる URL。認証コードはこの URL に送信されます。ほとんどの場合、`http://<starrocks_fe_url>:<fe_http_port>/api/oauth2` として設定する必要があります。
- 導入時期：v3.5.0

### `oauth2_required_audience`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JWT のオーディエンス (`aud`) を識別するために使用される文字列のリスト。JWT が有効であると見なされるのは、リスト内の値のいずれかが JWT のオーディエンスと一致する場合のみです。
- 導入時期：v3.5.0

### `oauth2_required_issuer`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：JWT の発行者 (`iss`) を識別するために使用される文字列のリスト。JWT が有効であると見なされるのは、リスト内の値のいずれかが JWT の発行者と一致する場合のみです。
- 導入時期：v3.5.0

### `oauth2_token_server_url`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks がアクセストークンを取得する認証サーバーのエンドポイントの URL。
- 導入時期：v3.5.0

### `plugin_dir`

- デフォルト：`System.getenv("STARROCKS_HOME")` + "/plugins"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：プラグインインストールパッケージを格納するディレクトリ。
- 導入時期：-

### `plugin_enable`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：プラグインを FE にインストールできるかどうか。プラグインはリーダー FE にのみインストールまたはアンインストールできます。
- 導入時期：-

### `proc_profile_jstack_depth`

- デフォルト：128
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：システムが CPU およびメモリプロファイルを収集する際の最大 Java スタック深度。この値は、サンプリングされた各スタックについていくつの Java スタックフレームがキャプチャされるかを制御します。値が大きいほどトレースの詳細と出力サイズが増加し、プロファイリングのオーバーヘッドが追加される可能性があります。値が小さいほど詳細は減少します。この設定は CPU およびメモリプロファイリングの両方でプロファイラーが起動されるときに使用されるため、診断のニーズとパフォーマンスへの影響のバランスをとるように調整してください。
- 導入時期：-

### `proc_profile_mem_enable`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：プロセスメモリ割り当てプロファイルの収集を有効にするかどうか。この項目が `true` に設定されている場合、システムは `sys_log_dir/proc_profile` に `mem-profile-<timestamp>.html` という名前の HTML プロファイルを生成し、`proc_profile_collect_time_s` 秒間サンプリングしながらスリープし、Java スタック深度に `proc_profile_jstack_depth` を使用します。生成されたファイルは `proc_profile_file_retained_days` および `proc_profile_file_retained_size_bytes` に従って圧縮され、パージされます。ネイティブ抽出パスは `/tmp` の noexec 問題を回避するために `STARROCKS_HOME_DIR` を使用します。この項目はメモリ割り当てホットスポットのトラブルシューティングを目的としています。これを有効にすると CPU、I/O、ディスク使用量が増加し、大きなファイルが生成される可能性があります。
- 導入時期：v3.2.12

### `query_detail_explain_level`

- デフォルト：COSTS
- タイプ：String
- 単位：-
- 変更可能：true
- 説明：EXPLAIN ステートメントによって返されるクエリ計画の詳細レベル。有効な値: COSTS, NORMAL, VERBOSE。
- 導入時期：v3.2.12, v3.3.5

### `replication_interval_ms`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：レプリケーションタスクがスケジュールされる最小時間間隔。
- 導入時期：v3.3.5

### `replication_max_parallel_data_size_mb`

- デフォルト：1048576
- タイプ：Int
- 単位：MB
- 変更可能：Yes
- 説明：同時同期に許可されるデータの最大サイズ。
- 導入時期：v3.3.5

### `replication_max_parallel_replica_count`

- デフォルト：10240
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：同時同期に許可されるタブレットレプリカの最大数。
- 導入時期：v3.3.5

### `replication_max_parallel_table_count`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：許可される同時データ同期タスクの最大数。StarRocks はテーブルごとに 1 つの同期タスクを作成します。
- 導入時期：v3.3.5

### `replication_transaction_timeout_sec`

- デフォルト：86400
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：同期タスクのタイムアウト期間。
- 導入時期：v3.3.5

### `skip_whole_phase_lock_mv_limit`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：関連するマテリアライズドビューを持つテーブルに「非ロック」最適化を StarRocks がいつ適用するかを制御します。この項目を 0 未満に設定した場合、システムは常に非ロック最適化を適用し、クエリのために関連するマテリアライズドビューをコピーしません（FE のメモリ使用量とメタデータのコピー/ロック競合は減りますが、メタデータの並行性問題のリスクが高まる可能性があります）。0 に設定した場合、関連するマテリアライズドビューを持たないテーブルにのみ非ロック最適化を適用します。0 より大きい値に設定した場合、関連するマテリアライズドビューの数が設定した閾値以下のテーブルにのみ非ロック最適化を適用します。この閾値は、外部 Catalog のテーブルも読み取る文には適用されません。そのような文でプランニングフェーズ全体にわたってロックを保持すると、FE が制御できない外部システムへのパーティション、統計情報、ファイル一覧の要求にロックの保持時間が左右される一方、そのロックは外部側を何も保護しないためです。したがって、内部テーブルが関連するマテリアライズドビューをいくつ持っていても、そのような文は非ロックパスを使用します。さらに、値が 0 以上の場合、プランナーはマテリアライズドビュー関連の書き換えパスを有効にするために、クエリの OLAP テーブルをオプティマイザコンテキストに記録します。0 未満の場合、この手順はスキップされます。
- 導入時期：v3.2.1

### `transform_type_prefer_string_for_varchar`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビュー作成時、固定長の char/varchar 列に string 型を優先するかどうか。
- 導入時期：v4.0.0
