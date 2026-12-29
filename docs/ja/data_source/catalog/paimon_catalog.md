---
sidebar_position: 100
displayed_sidebar: docs
description: "StarRocks v3.1 以降の Paimon catalog で、Apache Paimon からデータをインジェストせずにクエリおよび変換ロード。"
toc_max_heading_level: 5
products: [oss, enterprise, cloud, anywhere]
---

import Beta from '../../_assets/commonMarkdown/_beta.mdx'

# Paimon catalog

<Beta />

StarRocks は v3.1 以降で Paimon catalog をサポートしています。

Paimon catalog は、Apache Paimon からデータを取り込まずにクエリを実行できる外部 catalog の一種です。

また、Paimon catalog を基に [INSERT INTO](../../sql-reference/sql-statements/loading_unloading/INSERT.md) を使用して、Paimon からデータを直接変換してロードすることもできます。

Paimon クラスターで SQL ワークロードを成功させるには、StarRocks クラスターが Paimon クラスターのストレージシステムとメタストアにアクセスできる必要があります。StarRocks は以下のストレージシステムとメタストアをサポートしています。

- 分散ファイルシステム (HDFS) または AWS S3、Microsoft Azure Storage、Google GCS、その他の S3 互換ストレージシステム（例: MinIO）などのオブジェクトストレージ
- ファイルシステムまたは Hive メタストアのようなメタストア

## 使用上の注意

Paimon catalog では、データをクエリできます。v4.2.1 以降は、Paimon データベースとテーブルの作成・削除、および INSERT INTO、INSERT OVERWRITE、CREATE TABLE AS SELECT による書き込みもできます。UPDATE、DELETE、CREATE TABLE LIKE はサポートされていません。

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
`VARIANT` はv4.2以降、ネイティブリーダーで読み取られるsplit（Append-Onlyテーブル、およびPrimary KeyテーブルのCompaction済みデータ）でのみサポートされています。Compaction前のPrimary Keyデータから`VARIANT`を読み取るにはJNIリーダーが必要であり、現時点ではまだサポートされていません。該当するクエリはプランニング時にエラーとして拒否されます。
:::

## 統合準備

Paimon catalog を作成する前に、StarRocks クラスターが Paimon クラスターのストレージシステムとメタストアと統合できることを確認してください。

### AWS IAM

Paimon クラスターが AWS S3 をストレージとして使用している場合、適切な認証方法を選択し、StarRocks クラスターが関連する AWS クラウドリソースにアクセスできるように必要な準備を行ってください。

推奨される認証方法は以下の通りです。

- インスタンスプロファイル（推奨）
- アサインされたロール
- IAM ユーザー

上記の3つの認証方法の中で、インスタンスプロファイルが最も広く使用されています。

詳細については、[AWS IAM での認証準備](../../integrations/csp_auth/authenticate_to_aws_resources.md#preparation-for-iam-user-based-authentication)を参照してください。

### HDFS

HDFS をストレージとして選択する場合、StarRocks クラスターを次のように構成します。

- (オプション) HDFS クラスターおよび Hive メタストアにアクセスするために使用されるユーザー名を設定します。デフォルトでは、StarRocks は HDFS クラスターおよび Hive メタストアにアクセスするために FE および BE または CN プロセスのユーザー名を使用します。また、各 FE の **fe/conf/hadoop_env.sh** ファイルの先頭と各 BE または CN の **be/conf/hadoop_env.sh** ファイルの先頭に `export HADOOP_USER_NAME="<user_name>"` を追加することでユーザー名を設定することもできます。これらのファイルでユーザー名を設定した後、各 FE および各 BE または CN を再起動してパラメータ設定を有効にします。StarRocks クラスターごとに1つのユーザー名のみを設定できます。
- Paimon データをクエリする際、StarRocks クラスターの FEs および BEs または CNs は HDFS クライアントを使用して HDFS クラスターにアクセスします。ほとんどの場合、その目的を達成するために StarRocks クラスターを構成する必要はなく、StarRocks はデフォルトの構成を使用して HDFS クライアントを起動します。次の状況でのみ StarRocks クラスターを構成する必要があります。
  - HDFS クラスターで高可用性 (HA) が有効になっている場合: HDFS クラスターの **hdfs-site.xml** ファイルを各 FE の **$FE_HOME/conf** パスと各 BE または CN の **$BE_HOME/conf** パスに追加します。
  - HDFS クラスターで View File System (ViewFs) が有効になっている場合: HDFS クラスターの **core-site.xml** ファイルを各 FE の **$FE_HOME/conf** パスと各 BE または CN の **$BE_HOME/conf** パスに追加します。

> **注意**
>
> クエリを送信した際に不明なホストを示すエラーが返された場合、HDFS クラスターのノードのホスト名と IP アドレスのマッピングを **/etc/hosts** パスに追加する必要があります。

### Kerberos 認証

HDFS クラスターまたは Hive メタストアで Kerberos 認証が有効になっている場合、StarRocks クラスターを次のように構成します。

- 各 FE および各 BE または CN で `kinit -kt keytab_path principal` コマンドを実行して、Key Distribution Center (KDC) から Ticket Granting Ticket (TGT) を取得します。このコマンドを実行するには、HDFS クラスターおよび Hive メタストアにアクセスする権限が必要です。このコマンドを使用して KDC にアクセスすることは時間に敏感であるため、このコマンドを定期的に実行するために cron を使用する必要があります。
- 各 FE の **$FE_HOME/conf/fe.conf** ファイルと各 BE または CN の **$BE_HOME/conf/be.conf** ファイルに `JAVA_OPTS="-Djava.security.krb5.conf=/etc/krb5.conf"` を追加します。この例では、`/etc/krb5.conf` は **krb5.conf** ファイルの保存パスです。必要に応じてパスを変更できます。

## Paimon catalog の作成

### 構文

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

### パラメータ

#### catalog_name

Paimon catalog の名前。命名規則は以下の通りです。

- 名前には文字、数字 (0-9)、およびアンダースコア (_) を含めることができます。文字で始める必要があります。
- 名前は大文字と小文字を区別し、長さは 1023 文字を超えることはできません。

#### comment

Paimon catalog の説明。このパラメータはオプションです。

#### type

データソースのタイプ。値を `paimon` に設定します。

#### CatalogParams

StarRocks が Paimon クラスターのメタデータにアクセスする方法に関するパラメータのセット。

`CatalogParams` で構成する必要があるパラメータを以下の表に示します。

| パラメータ                | 必須 | 説明                                                  |
| ------------------------ | ---- | ---------------------------------------------------- |
| paimon.catalog.type      | はい | Paimon クラスターで使用するメタストアのタイプ。このパラメータを `filesystem` または `hive` に設定します。 |
| paimon.catalog.warehouse | はい | Paimon データのウェアハウスストレージパス。 |
| hive.metastore.uris      | いいえ | Hive メタストアの URI。形式: `thrift://<metastore_IP_address>:<metastore_port>`。Hive メタストアで高可用性 (HA) が有効になっている場合、複数のメタストア URI を指定し、カンマ (`,`) で区切ることができます。例: `"thrift://<metastore_IP_address_1>:<metastore_port_1>,thrift://<metastore_IP_address_2>:<metastore_port_2>,thrift://<metastore_IP_address_3>:<metastore_port_3>"`。 |

> **注意**
>
> Hive メタストアを使用する場合、Paimon データをクエリする前に、Hive メタストアノードのホスト名と IP アドレスのマッピングを `/etc/hosts` パスに追加する必要があります。そうしないと、クエリを開始する際に StarRocks が Hive メタストアにアクセスできない可能性があります。

#### StorageCredentialParams

StarRocks がストレージシステムと統合する方法に関するパラメータのセット。このパラメータセットはオプションです。

HDFS をストレージとして使用する場合、`StorageCredentialParams` を構成する必要はありません。

AWS S3、その他の S3 互換ストレージシステム、Microsoft Azure Storage、または Google GCS をストレージとして使用する場合、`StorageCredentialParams` を構成する必要があります。

##### AWS S3

Paimon クラスターのストレージとして AWS S3 を選択する場合、以下のいずれかのアクションを実行します。

- インスタンスプロファイルベースの認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.endpoint" = "<aws_s3_endpoint>"
  ```

- アサインされたロールベースの認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.iam_role_arn" = "<iam_role_arn>",
  "aws.s3.endpoint" = "<aws_s3_endpoint>"
  ```

- IAM ユーザーベースの認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "aws.s3.use_instance_profile" = "false",
  "aws.s3.access_key" = "<iam_user_access_key>",
  "aws.s3.secret_key" = "<iam_user_secret_key>",
  "aws.s3.endpoint" = "<aws_s3_endpoint>"
  ```

`StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

| パラメータ                   | 必須 | 説明                                                  |
| --------------------------- | ---- | ---------------------------------------------------- |
| aws.s3.use_instance_profile | はい | インスタンスプロファイルベースの認証方法とアサインされたロールベースの認証方法を有効にするかどうかを指定します。有効な値: `true` および `false`。デフォルト値: `false`。 |
| aws.s3.iam_role_arn         | いいえ | AWS S3 バケットに対する権限を持つ IAM ロールの ARN。アサインされたロールベースの認証方法を使用して AWS S3 にアクセスする場合、このパラメータを指定する必要があります。 |
| aws.s3.endpoint             | はい | AWS S3 バケットに接続するために使用されるエンドポイント。例: `https://s3.us-west-2.amazonaws.com`。 |
| aws.s3.access_key           | いいえ | IAM ユーザーのアクセスキー。IAM ユーザーベースの認証方法を使用して AWS S3 にアクセスする場合、このパラメータを指定する必要があります。 |
| aws.s3.secret_key           | いいえ | IAM ユーザーのシークレットキー。IAM ユーザーベースの認証方法を使用して AWS S3 にアクセスする場合、このパラメータを指定する必要があります。 |

AWS S3 にアクセスするための認証方法の選択方法と AWS IAM コンソールでのアクセス制御ポリシーの構成方法については、[AWS S3 へのアクセスのための認証パラメータ](../../integrations/csp_auth/authenticate_to_aws_resources.md#authentication-parameters-for-accessing-aws-s3)を参照してください。

##### S3 互換ストレージシステム

S3 互換ストレージシステム（例: MinIO）を選択する場合、Paimon クラスターのストレージとして、次のように `StorageCredentialParams` を構成して、統合を成功させます。

```SQL
"aws.s3.enable_ssl" = "false",
"aws.s3.enable_path_style_access" = "true",
"aws.s3.endpoint" = "<s3_endpoint>",
"aws.s3.access_key" = "<iam_user_access_key>",
"aws.s3.secret_key" = "<iam_user_secret_key>"
```

`StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

| パラメータ                       | 必須 | 説明                                                  |
| ------------------------------- | ---- | ---------------------------------------------------- |
| aws.s3.enable_ssl               | はい | SSL 接続を有効にするかどうかを指定します。<br />有効な値: `true` および `false`。デフォルト値: `true`。 |
| aws.s3.enable_path_style_access | はい | パススタイルアクセスを有効にするかどうかを指定します。<br />有効な値: `true` および `false`。デフォルト値: `false`。MinIO の場合、値を `true` に設定する必要があります。<br /> パススタイル URL は次の形式を使用します: `https://s3.<region_code>.amazonaws.com/<bucket_name>/<key_name>`。例: US West (Oregon) リージョンに `DOC-EXAMPLE-BUCKET1` というバケットを作成し、そのバケット内の `alice.jpg` オブジェクトにアクセスする場合、次のパススタイル URL を使用できます: `https://s3.us-west-2.amazonaws.com/DOC-EXAMPLE-BUCKET1/alice.jpg`。 |
| aws.s3.endpoint                 | はい | AWS S3 の代わりに S3 互換ストレージシステムに接続するために使用されるエンドポイント。 |
| aws.s3.access_key               | はい | IAM ユーザーのアクセスキー。                             |
| aws.s3.secret_key               | はい | IAM ユーザーのシークレットキー。                             |

##### Microsoft Azure Storage

###### Azure Blob Storage

Blob Storage を Paimon クラスターのストレージとして選択する場合、以下のいずれかのアクションを実行します。

- 共有キー認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.shared_key" = "<storage_account_shared_key>"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                  | 必須 | 説明                                  |
  | -------------------------- | ---- | ------------------------------------ |
  | azure.blob.storage_account | はい | Blob Storage アカウントのユーザー名。   |
  | azure.blob.shared_key      | はい | Blob Storage アカウントの共有キー。 |

- SAS トークン認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.container" = "<container_name>",
  "azure.blob.sas_token" = "<storage_account_SAS_token>"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                 | 必須 | 説明                                                  |
  | ------------------------- | ---- | ---------------------------------------------------- |
  | azure.blob.storage_account| はい | Blob Storage アカウントのユーザー名。                   |
  | azure.blob.container      | はい | データを格納する Blob コンテナの名前。        |
  | azure.blob.sas_token      | はい | Blob Storage アカウントにアクセスするために使用される SAS トークン。 |

###### Azure Data Lake Storage Gen2

Data Lake Storage Gen2 を Paimon クラスターのストレージとして選択する場合、以下のいずれかのアクションを実行します。

- マネージド ID 認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls2.oauth2_use_managed_identity" = "true",
  "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
  "azure.adls2.oauth2_client_id" = "<service_client_id>"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                               | 必須 | 説明                                                  |
  | --------------------------------------- | ---- | ---------------------------------------------------- |
  | azure.adls2.oauth2_use_managed_identity | はい | マネージド ID 認証方法を有効にするかどうかを指定します。値を `true` に設定します。 |
  | azure.adls2.oauth2_tenant_id            | はい | アクセスしたいデータのテナント ID。          |
  | azure.adls2.oauth2_client_id            | はい | マネージド ID のクライアント (アプリケーション) ID。         |

- 共有キー認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

```SQL
  "azure.adls2.storage_account" = "<storage_account_name>",
  "azure.adls2.shared_key" = "<storage_account_shared_key>"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                   | 必須 | 説明                                                  |
  | --------------------------- | ---- | ---------------------------------------------------- |
  | azure.adls2.storage_account | はい | Data Lake Storage Gen2 ストレージアカウントのユーザー名。 |
  | azure.adls2.shared_key      | はい | Data Lake Storage Gen2 ストレージアカウントの共有キー。 |

- サービスプリンシパル認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls2.oauth2_client_id" = "<service_client_id>",
  "azure.adls2.oauth2_client_secret" = "<service_principal_client_secret>",
  "azure.adls2.oauth2_client_endpoint" = "<service_principal_client_endpoint>"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                          | 必須 | 説明                                                  |
  | ---------------------------------- | ---- | ---------------------------------------------------- |
  | azure.adls2.oauth2_client_id       | はい | サービスプリンシパルのクライアント (アプリケーション) ID。        |
  | azure.adls2.oauth2_client_secret   | はい | 作成された新しいクライアント (アプリケーション) シークレットの値。    |
  | azure.adls2.oauth2_client_endpoint | はい | サービスプリンシパルまたはアプリケーションの OAuth 2.0 トークンエンドポイント (v1)。 |

- ワークロード ID 認証方法を選択する場合、`StorageCredentialParams` を次のように構成します:

  ```SQL
  "azure.adls2.oauth2_token_file" = "<path_to_token>",
  "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
  "azure.adls2.oauth2_client_id" = "<service_client_id>"
  ```

  次の表は、`StorageCredentialParams` で構成する必要があるパラメータを説明しています。

  | **Parameter**                           | **Required** | **Description**                                              |
  | --------------------------------------- | ------------ | ------------------------------------------------------------ |
  | azure.adls2.oauth2_token_file           | Yes          | Azure ワークロード ID ウェブフックによってポッドにマッピングされた、OAuth2 トークンファイルへの絶対ファイルパス。 |
  | azure.adls2.oauth2_tenant_id            | Yes          | アクセスしたいデータのテナント ID です。                    |
  | azure.adls2.oauth2_client_id            | Yes          | ワークロード ID に関連付けられている Azure AD アプリケーション（ユーザー割り当ての マネージド ID またはアプリ登録）のクライアント ID（アプリケーション ID）。 |

###### Azure Data Lake Storage Gen1

Data Lake Storage Gen1 を Paimon クラスターのストレージとして選択する場合、以下のいずれかのアクションを実行します。

- マネージドサービス ID 認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls1.use_managed_service_identity" = "true"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                                | 必須 | 説明                                                  |
  | ---------------------------------------- | ---- | ---------------------------------------------------- |
  | azure.adls1.use_managed_service_identity | はい | マネージドサービス ID 認証方法を有効にするかどうかを指定します。値を `true` に設定します。 |

- サービスプリンシパル認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls1.oauth2_client_id" = "<application_client_id>",
  "azure.adls1.oauth2_credential" = "<application_client_credential>",
  "azure.adls1.oauth2_endpoint" = "<OAuth_2.0_authorization_endpoint_v2>"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                     | 必須 | 説明                                                  |
  | ----------------------------- | ---- | ---------------------------------------------------- |
  | azure.adls1.oauth2_client_id  | はい | サービスプリンシパルのクライアント (アプリケーション) ID。        |
  | azure.adls1.oauth2_credential | はい | 作成された新しいクライアント (アプリケーション) シークレットの値。    |
  | azure.adls1.oauth2_endpoint   | はい | サービスプリンシパルまたはアプリケーションの OAuth 2.0 トークンエンドポイント (v1)。 |

##### Google GCS

Google GCS を Paimon クラスターのストレージとして選択する場合、以下のいずれかのアクションを実行します。

- VM ベースの認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "gcp.gcs.use_compute_engine_service_account" = "true"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                                  | デフォルト値 | 値の例 | 説明                                                  |
  | ------------------------------------------ | ----------- | ------- | ---------------------------------------------------- |
  | gcp.gcs.use_compute_engine_service_account | FALSE       | TRUE    | コンピュートエンジンにバインドされたサービスアカウントを直接使用するかどうかを指定します。 |

- サービスアカウントベースの認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "gcp.gcs.service_account_email" = "<google_service_account_email>",
  "gcp.gcs.service_account_private_key_id" = "<google_service_private_key_id>",
  "gcp.gcs.service_account_private_key" = "<google_service_private_key>"
  ```

  `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

  | パラメータ                              | デフォルト値 | 値の例                                                | 説明                                                  |
  | -------------------------------------- | ----------- | ---------------------------------------------------- | ---------------------------------------------------- |
  | gcp.gcs.service_account_email          | ""          | "[user@hello.iam.gserviceaccount.com](mailto:user@hello.iam.gserviceaccount.com)" | サービスアカウントの作成時に生成された JSON ファイル内のメールアドレス。 |
  | gcp.gcs.service_account_private_key_id | ""          | "61d257bd8479547cb3e04f0b9b6b9ca07af3b7ea"           | サービスアカウントの作成時に生成された JSON ファイル内のプライベートキー ID。 |
  | gcp.gcs.service_account_private_key    | ""          | "-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n" | サービスアカウントの作成時に生成された JSON ファイル内のプライベートキー。 |

- インパーソネーションベースの認証方法を選択する場合、`StorageCredentialParams` を次のように構成します。

  - VM インスタンスにサービスアカウントをインパーソネートさせる場合:

    ```SQL
    "gcp.gcs.use_compute_engine_service_account" = "true",
    "gcp.gcs.impersonation_service_account" = "<assumed_google_service_account_email>"
    ```

    `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

    | パラメータ                                  | デフォルト値 | 値の例 | 説明                                                  |
    | ------------------------------------------ | ----------- | ------- | ---------------------------------------------------- |
    | gcp.gcs.use_compute_engine_service_account | FALSE       | TRUE    | コンピュートエンジンにバインドされたサービスアカウントを直接使用するかどうかを指定します。 |
    | gcp.gcs.impersonation_service_account      | ""          | "hello" | インパーソネートしたいサービスアカウント。            |

  - サービスアカウント (一時的にメタサービスアカウントと呼ばれる) に別のサービスアカウント (一時的にデータサービスアカウントと呼ばれる) をインパーソネートさせる場合:

    ```SQL
    "gcp.gcs.service_account_email" = "<google_service_account_email>",
    "gcp.gcs.service_account_private_key_id" = "<meta_google_service_account_email>",
    "gcp.gcs.service_account_private_key" = "<meta_google_service_account_email>",
    "gcp.gcs.impersonation_service_account" = "<data_google_service_account_email>"
    ```

    `StorageCredentialParams` で構成する必要があるパラメータを以下の表に示します。

    | パラメータ                              | デフォルト値 | 値の例                                                | 説明                                                  |
    | -------------------------------------- | ----------- | ---------------------------------------------------- | ---------------------------------------------------- |
    | gcp.gcs.service_account_email          | ""          | "[user@hello.iam.gserviceaccount.com](mailto:user@hello.iam.gserviceaccount.com)" | メタサービスアカウントの作成時に生成された JSON ファイル内のメールアドレス。 |
    | gcp.gcs.service_account_private_key_id | ""          | "61d257bd8479547cb3e04f0b9b6b9ca07af3b7ea"           | メタサービスアカウントの作成時に生成された JSON ファイル内のプライベートキー ID。 |
    | gcp.gcs.service_account_private_key    | ""          | "-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n" | メタサービスアカウントの作成時に生成された JSON ファイル内のプライベートキー。 |
    | gcp.gcs.impersonation_service_account  | ""          | "hello"                                              | インパーソネートしたいデータサービスアカウント。       |

#### MetadataCacheParams（オプション）

StarRocks は Paimon のメタデータをキャッシュし、バックグラウンドで更新します。以下のオプションのプロパティでそのキャッシュを調整できます。

| パラメータ                                | デフォルト値 | 説明                                                         |
| ---------------------------------------- | ------------ | ------------------------------------------------------------ |
| paimon_meta_cache_ttl_sec                | 86400        | キャッシュエントリの有効期間（秒）。 |
| paimon_table_cache_refresh_interval_sec  | 60           | 同一テーブルに対してクエリが起点となる更新を 2 回行う間の最小間隔（秒）。クエリがより新しい Snapshot を読み取った場合に発生し、更新はバックグラウンドで実行されるためクエリは待機しません。`0` を設定すると、定期的なバックグラウンド更新のみになります。v4.2.0 以降でサポートされます。 |

### 例

以下の例では、Paimon クラスターからデータをクエリするために、メタストアタイプ `paimon.catalog.type` が `filesystem` に設定された `paimon_catalog_fs` という名前の Paimon catalog を作成します。

#### AWS S3

- インスタンスプロファイルベースの認証方法を選択する場合、以下のようなコマンドを実行します。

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

- アサインされたロールベースの認証方法を選択する場合、以下のようなコマンドを実行します。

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

- IAM ユーザーベースの認証方法を選択する場合、以下のようなコマンドを実行します。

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

#### S3 互換ストレージシステム

MinIO を例にとります。以下のようなコマンドを実行します。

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

- 共有キー認証方法を選択する場合、以下のようなコマンドを実行します。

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

- SAS トークン認証方法を選択する場合、以下のようなコマンドを実行します。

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

- マネージドサービス ID 認証方法を選択する場合、以下のようなコマンドを実行します。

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

- サービスプリンシパル認証方法を選択する場合、以下のようなコマンドを実行します。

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

- マネージド ID 認証方法を選択する場合、以下のようなコマンドを実行します。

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

- 共有キー認証方法を選択する場合、以下のようなコマンドを実行します。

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

- サービスプリンシパル認証方法を選択する場合、以下のようなコマンドを実行します。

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

- ワークロード ID 認証方法を選択する場合、以下のようなコマンドを実行します。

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

- VM ベースの認証方法を選択する場合、以下のようなコマンドを実行します。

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

- サービスアカウントベースの認証方法を選択する場合、以下のようなコマンドを実行します。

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

- インパーソネーションベースの認証方法を選択する場合:

  - VM インスタンスにサービスアカウントをインパーソネートさせる場合、以下のようなコマンドを実行します。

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

  - サービスアカウントに別のサービスアカウントをインパーソネートさせる場合、以下のようなコマンドを実行します。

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

## Paimon catalog の表示

現在の StarRocks クラスター内のすべての catalog をクエリするには、[SHOW CATALOGS](../../sql-reference/sql-statements/Catalog/SHOW_CATALOGS.md) を使用できます。

```SQL
SHOW CATALOGS;
```

また、外部 catalog の作成ステートメントをクエリするには、[SHOW CREATE CATALOG](../../sql-reference/sql-statements/Catalog/SHOW_CREATE_CATALOG.md) を使用できます。以下の例では、`paimon_catalog_fs` という名前の Paimon catalog の作成ステートメントをクエリします。

```SQL
SHOW CREATE CATALOG paimon_catalog_fs;
```

## Paimon catalog の削除

外部 catalog を削除するには、[DROP CATALOG](../../sql-reference/sql-statements/Catalog/DROP_CATALOG.md) を使用できます。

以下の例では、`paimon_catalog_fs` という名前の Paimon catalog を削除します。

```SQL
DROP Catalog paimon_catalog_fs;
```

## Paimon データベースとテーブルの作成・削除

この機能は v4.2.1 以降でサポートされています。

これらの操作は Paimon のネイティブオブジェクトを作成または削除します。例では、warehouse とストレージ認証情報を設定済みの `paimon_catalog_fs` catalog を使用します。

### CREATE DATABASE

#### 構文

```SQL
CREATE DATABASE [IF NOT EXISTS] <catalog_name>.<database_name>;
```

#### パラメータ

- `catalog_name`: 既存の Paimon catalog の名前。
- `database_name`: 作成するデータベースの名前。
- `IF NOT EXISTS`: データベースが既に存在する場合にエラーを返しません。

データベースの `PROPERTIES` はサポートされていません。データベースは catalog のストレージ設定を使用します。

#### 例

```SQL
CREATE DATABASE IF NOT EXISTS paimon_catalog_fs.ddl_demo;
```

### CREATE TABLE

#### 構文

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

#### パラメータ

- **テーブル名とエンジン**: 既存の Paimon catalog 内のデータベースと新しいテーブル名を指定します。作成先が Paimon catalog の場合、`ENGINE = paimon` は省略できます。`IF NOT EXISTS` はテーブルが既に存在する場合のエラーを抑制しますが、テーブル定義とプロパティの検証は行われます。
- **列定義**: 対応する型は BOOLEAN、TINYINT、SMALLINT、INT、BIGINT、FLOAT、DOUBLE、DATE、DATETIME、CHAR、VARCHAR、VARBINARY、精度 38 以下の DECIMAL、ARRAY、MAP、STRUCT、VARIANT です。DATETIME は Paimon TIMESTAMP(6) に変換されます。VARIANT の既存の読み取り制限は引き続き適用されます。デフォルト値は `DEFAULT NULL` のみ対応し、主キー列にはデフォルト値を指定できません。列とテーブルのコメントは `COMMENT` で指定します。
- **主キー**: `PRIMARY KEY (column, ...)` または `primary-key` テーブルプロパティで定義します。主キー列を先頭に配置する必要はありません。NULL 許容性を省略すると Paimon schema では非 NULL になります。明示的な `NULL` 宣言は使用できません。両方の形式を指定する場合、解決後の列名と順序を一致させてください。
- **パーティション**: 通常のパーティション列は `PARTITION BY (column, ...)` で指定します。パーティション式と明示的なパーティション定義はサポートされていません。
- **テーブルプロパティ**: `bucket` や `file.format` などの Paimon オプションを `PROPERTIES` で指定します。テーブルは catalog の warehouse とストレージ認証情報を使用します。catalog、保存場所、認証情報、schema を上書きするプロパティは使用できません。未知のオプションは拒否されます。書き込みに関する設定エラーの一部は、実際の書き込み時に検出される場合があります。`fields.<column>.aggregate-function` などの動的な列オプションは現在サポートされていません。

#### 例

空の append-only パーティションテーブルを作成します。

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

主キーパーティションテーブルを作成します。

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

`PRIMARY KEY (id, dt)` 句を省略し、`PROPERTIES` に `"primary-key" = "id,dt"` を追加することもできます。

#### 制限事項

- `DISTRIBUTED BY`、`ORDER BY`、`ROLLUP`、生成列、集約列、`AUTO_INCREMENT` はサポートされていません。
- NULL 以外の列デフォルト値はサポートされていません。
- `CREATE TABLE LIKE` はサポートされていません。

### CREATE TABLE AS SELECT

[CREATE TABLE AS SELECT](../../sql-reference/sql-statements/table_bucket_part_index/CREATE_TABLE_AS_SELECT.md) はクエリから対象列を推論して Paimon テーブルを作成し、`INSERT INTO` と同じ規則でクエリ結果を書き込みます。必要に応じて、パーティション列、主キー、テーブルプロパティを文で指定します。

Paimon CTAS の対象テーブルには Paimon カタログを使用してください。Unified Catalog を対象に指定すると、StarRocks はテーブルを作成する前にエラーを返します。

```SQL
CREATE TABLE paimon_catalog.write_db.orders_copy
PROPERTIES ("bucket" = "-1", "file.format" = "parquet")
AS SELECT id, amount FROM paimon_catalog.write_db.orders;
```

テーブルの作成とスナップショットの公開は別々の操作です。テーブル作成後に書き込みが失敗した場合、StarRocks は対象テーブルの削除を試みます。`IF NOT EXISTS` を指定すると、既存の対象テーブルは変更されません。Paimon の CTAS は明示的なトランザクションの外で実行してください。

### DROP TABLE

#### 構文

```SQL
DROP TABLE [IF EXISTS] <catalog_name>.<database_name>.<table_name>;
```

`IF EXISTS` を指定すると、テーブルが存在しない場合にエラーを返しません。この操作は StarRocks 内の参照だけでなく、Paimon のネイティブテーブルを削除します。

#### 例

```SQL
DROP TABLE IF EXISTS paimon_catalog_fs.ddl_demo.append_demo;
DROP TABLE IF EXISTS paimon_catalog_fs.ddl_demo.pk_demo;
```

### DROP DATABASE

#### 構文

```SQL
DROP DATABASE [IF EXISTS] <catalog_name>.<database_name> [FORCE];
```

`IF EXISTS` を指定すると、データベースが存在しない場合にエラーを返しません。空でないデータベースは削除できません。`FORCE` を指定してもカスケード削除は行われません。

#### 例

データベース内のテーブルを削除してから、データベースを削除します。

```SQL
DROP DATABASE IF EXISTS paimon_catalog_fs.ddl_demo;
```

## Paimon へのデータ書き込み

この機能は v4.2.1 以降でサポートされています。

`INSERT INTO ... VALUES` または `INSERT INTO ... SELECT` を使用して、Paimon catalog のネイティブ file-store テーブルに書き込めます。Append-only テーブルは `bucket = -1` または正の固定バケット数をサポートします。主キーテーブルでは正の固定バケット数と `deduplicate` マージエンジンが必要です。既存の主キーへの書き込みは行全体の upsert になり、部分更新ではありません。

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

明示的な列リストと `BY NAME` をサポートします。静的パーティションを指定する場合は入力からパーティション列を除外します。ネイティブ schema 内での列の位置は問いません。省略した NULL 許容列には NULL が入り、必須列には値の指定が必要です。Paimon ネイティブのデフォルト値を持つ列は、値を明示的に指定してください。列の省略と `DEFAULT` はサポートされていません。

`INSERT OVERWRITE` はデフォルトでテーブル全体を上書きします。`PARTITION` を指定すると対象パーティションのみを上書きします。`dynamic_overwrite = true` でパーティションを指定しない場合は、入力に含まれるパーティションのみを上書きします。入力が空の場合、全体または静的パーティションの上書きでは対象を消去し、動的上書きではデータを変更しません。

主キーテーブルでは `UPDATE` と `DELETE` もサポートされています。

- `UPDATE <table_name> SET <col> = <expr> [, ...] WHERE <condition>` は、主キーテーブルで条件に一致する行を更新します（`WITH` CTE をサポート）。`WHERE` 句が必須であり、主キー列、パーティション列、バケットキー列、および `sequence.field` 列は更新できません。`FROM` 句、Unified Catalog 対象、`deletion-vectors.enabled = true` または `rowkind.field` が設定されたテーブル、および精度 6 を超える `TIMESTAMP` や `TIMESTAMP_LTZ` 列を含むテーブルはサポートされていません。
- `DELETE FROM <table_name> [WHERE <condition>]` は、主キーテーブルから条件に一致する行を削除します。`WHERE` 句を省略した場合、または `WHERE` 句が `AND` で結合された `partition_col = literal` の等価述語のみで構成されている場合（かつ `delete.force-produce-changelog` が有効でない場合）、StarRocks はメタデータレベルでテーブル全体または対象パーティションを切り詰めます。それ以外の場合は行レベルの削除レコードを書き込みます。`PARTITION (...)`、`USING`、`WITH` 句、および `ignore-delete = true` が設定されたテーブルはサポートされていません。また、`deletion-vectors.enabled = true` が設定されたテーブル、または主キーや `sequence.field` に精度 6 を超える `TIMESTAMP` や `TIMESTAMP_LTZ` が含まれる場合、行レベルの `DELETE` はサポートされていません（メタデータレベルのテーブル全体およびパーティション削除は影響を受けません）。

```sql
UPDATE paimon_catalog_fs.ddl_demo.pk_demo
SET payload = 'updated'
WHERE dt = DATE '2026-10-29' AND id = 1;

DELETE FROM paimon_catalog_fs.ddl_demo.pk_demo
WHERE dt = DATE '2026-10-29' AND id = 2;
```

:::warning

`PARTITION (...)` には、テーブルの NULL パーティションの予約名を文字列として指定しないでください。Paimon は上書き対象を特定する際、`partition.default-name`（デフォルトは `__DEFAULT_PARTITION__`）と同じパーティション値を NULL として扱います。例えば、`PARTITION (p = '__DEFAULT_PARTITION__')` を指定して入力が 0 行の場合、NULL パーティションのデータが消去されることがあります。NULL パーティションを上書きする場合は、`PARTITION (p = NULL)` を使用してください。

:::

書き込みには Parquet データファイル、同一バージョンの FE/BE、および BE のネイティブ Paimon writer が必要です。catalog のストレージ認証情報を使用します。`paimon_reader_mode` は読み取り方式のみを選択し、書き込み方式は変更しません。明示的トランザクション、部分更新、主キーテーブルの動的バケット、パーティションをまたぐ主キー更新、data evolution、row tracking、グローバルインデックス、外部データパスはサポートされていません。

パーティション列には boolean、整数、文字列、日付型を使用できます。データ行の書き込み時に、StarRocks は空文字列、空白のみの文字列、およびデフォルトパーティションの予約名と同じ文字列をパーティション値として拒否します。ネイティブ SDK はこれらの値を NULL と区別して保存できません。各 Sink Driver のデフォルト上限は、アクティブなパーティション/バケット writer が 64 個、ネイティブ/Arrow メモリ割り当てが 256 MiB です。上限を超えると、公開前にステートメントが失敗します。テーブルオプション `starrocks.paimon.max-active-writers`（1–4096）と `starrocks.paimon.max-writer-memory-bytes`（2 MiB–4 GiB、バイト単位）で変更できます。クエリのメモリ制限も適用されます。

FE が Paimon ネイティブスナップショットを公開するとデータが読み取り可能になります。入力が空の INSERT INTO はデータを変更しません。コミット結果が不明というエラーが返った場合は、再試行する前に操作結果を確認してください。スナップショットが既に公開されている可能性があり、再試行で追加行が重複することがあります。Query Profile の `PaimonOperationId` と `PaimonPublicationState` で操作を確認できます。

## Paimon テーブルのスキーマを表示

Paimon テーブルのスキーマを表示するには、次のいずれかの構文を使用します。

- スキーマを表示

  ```SQL
  DESC[RIBE] <catalog_name>.<database_name>.<table_name>;
  ```

- CREATE ステートメントからスキーマと場所を表示

  ```SQL
  SHOW CREATE TABLE <catalog_name>.<database_name>.<table_name>;
  ```

## Paimon テーブルをクエリ

1. [SHOW DATABASES](../../sql-reference/sql-statements/Database/SHOW_DATABASES.md) を使用して、Paimon クラスター内のデータベースを表示します。

   ```SQL
   SHOW DATABASES FROM <catalog_name>;
   ```

2. [SET CATALOG](../../sql-reference/sql-statements/Catalog/SET_CATALOG.md) を使用して、現在のセッションで目的の catalog に切り替えます。

   ```SQL
   SET CATALOG <catalog_name>;
   ```

   次に、[USE](../../sql-reference/sql-statements/Database/USE.md) を使用して、現在のセッションでアクティブなデータベースを指定します。

   ```SQL
   USE <db_name>;
   ```

   または、[USE](../../sql-reference/sql-statements/Database/USE.md) を使用して、目的の catalog 内で直接アクティブなデータベースを指定することもできます。

   ```SQL
   USE <catalog_name>.<db_name>;
   ```

3. [SELECT](../../sql-reference/sql-statements/table_bucket_part_index/SELECT/SELECT.md) を使用して、指定されたデータベース内の目的のテーブルをクエリします。

   ```SQL
   SELECT count(*) FROM <table_name> LIMIT 10;
   ```

### Paimon ベクトルインデックスを検索する

StarRocks は Paimon の Lumina ベクトルグローバルインデックスを使用して、単一テーブルのベクトル Top-N クエリを高速化できます。

#### 利用条件

- **テーブルプロパティ**: 主キーを持たない Append-Only の Paimon テーブル（`main` ブランチ）で、`'data-evolution.enabled' = 'true'` および `'row-tracking.enabled' = 'true'` が設定されていること。
- **列の型**: ベクトル列は非 NULL の `ARRAY<FLOAT>` であり、要素も非 NULL であること。
- **インデックスのカバレッジ**: 検索する各セグメントの全行が、指定のスナップショットとパーティションで可視であること。`lumina` インデックス（`bruteforce` または `diskann`、`rawf32` エンコーディング、タグ拡張なし）の距離メトリックと次元がクエリと一致していること。
- **クエリ構文**: 定数のクエリベクトルと明示的な `LIMIT` を指定し、次のいずれかで並び替えること。
  - `APPROX_L2_DISTANCE(...) ASC`
  - `APPROX_COSINE_SIMILARITY(...) DESC`
  - `APPROX_INNER_PRODUCT(...) DESC`

#### クエリ例

```SQL
SELECT id, APPROX_L2_DISTANCE(embedding, CAST([1, 2, 3, 4] AS ARRAY<FLOAT>)) AS distance
FROM documents
ORDER BY distance
LIMIT 10;
```

#### フィルタ条件付き検索

`WHERE` 句では、**パーティション列**または **検索する各ベクトルセグメントで BTree グローバルインデックスが全行をカバーする列**に対して、比較演算子、`IN`、`IS [NOT] NULL`、およびそれらの `AND` 組み合わせを指定できます。

- パーティションフィルタは対象パーティションを事前に絞り込みます。
- BTree フィルタはベクトル検索の前に候補行を絞り込みます。
- 正確な事前フィルタリングができない場合、デフォルトでは ANN をスキップしてスカラーインデックスまたは通常スキャンを使用できます。

#### 実行モードとフォールバック

セッション変数 `paimon_global_index_mode` で実行モードを制御できます。

- `auto`（デフォルト）: 部分的にカバーされている場合、同一スナップショットの BTree または ANN の候補と未カバーの行範囲を一度に読み取れます。必要な BTree フィルタが不完全な場合、そのベクトルセグメント全体をスキャンします。カバレッジがゼロの場合、追加スキャンが大きすぎる場合、行範囲を安全に適用できない場合、または回復可能なエラーが発生した場合は通常スキャンを使用できます。
- `distributed`: デフォルトでは、カバレッジチェックで不足が検出されるとエラーになります。対象外のクエリは分散検索をスキップすることがあります。
- `off` はグローバルインデックスによる絞り込みを無効にします。`local` はインデックスの選択を Paimon に委ねます。

ハイブリッド ANN はカバーされたセグメントを近似検索し、最大 `LIMIT + OFFSET` 件の候補を選びます。追加スキャンと合わせて元の条件、スコア、最終 Top-N を適用します。未カバーの行を含めても、完全な再現率や全行の距離計算と同じ Top-K は保証されません。

#### インデックス付きの ANN セグメントのみを検索する

セッション変数 `paimon_ann_indexed_only` のデフォルトは `false` です。新規行など未カバーのデータを除外してよい場合に限り、`auto` または `distributed` モードの読み取り専用 ANN クエリで有効にします。ステートメント単位のヒントを推奨します。

```SQL
SELECT /*+ SET_VAR(paimon_ann_indexed_only=true) */ id
FROM documents
ORDER BY APPROX_L2_DISTANCE(embedding, CAST([1, 2, 3, 4] AS ARRAY<FLOAT>))
LIMIT 10;
```

部分カバレッジでは未カバーのセグメントを除外し、選択したデータに検索可能なセグメントが存在しないことが確認できた場合は空の結果を返します。いずれも警告が発生します。通常の `EXPLAIN` で `search_scope=ann_indexed_only`、`excluded_row_ids`、`incomplete=true` を確認できます。ハイブリッドスキャンでは `search_scope=hybrid` と `supplemental_row_ids` が表示されます。件数は SQL フィルタ適用前の行 ID 数です。

認識された ANN Top-N では、プロバイダー不足、書き換えや正確な事前フィルタリングの失敗、カバレッジ不明、インデックス実行の失敗、モードの競合は、検索範囲を広げずにエラーになります。スカラークエリや出力だけで距離を計算するクエリには影響しません。

### 計画されたスキャンサイズの確認

この機能は v4.2.1 以降でサポートされています。

`EXPLAIN VERBOSE` と `EXPLAIN COSTS` は、各 Paimon スキャンノードの候補ファイルのメトリクスを表示します。通常の `EXPLAIN` では、このブロックは表示されません。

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

これらのメトリクスは、Paimon プランナーによるパーティションとファイルのプルーニング、および計画時の LIMIT によるプルーニング後に選択された split を集計します。
スキャン計画で読み込み済みのファイルメタデータを使用し、reader の選択には依存しません。ファイルを複数のスキャン範囲に分割しても、ファイル数、バイト数、行数は重複して計上されません。
グローバルインデックスの split では、インデックスの行範囲を適用する前の候補ファイルを集計します。

| フィールド | 意味 |
| --- | --- |
| `splits` | スキャン範囲に分割する前の Paimon 入力 split の数。 |
| `data_files` | 選択された split に含まれるデータファイルのエントリ数。 |
| `data_file_bytes` | これらのデータファイルのストレージ上のサイズの合計（バイト単位）。 |
| `data_file_rows` | 残余条件によるフィルタリング、削除ベクトルによるフィルタリング、主キーのマージを行う前の、ファイルメタデータ内のレコード数の合計。 |

空のスキャンではゼロを表示します。システムテーブルなど、いずれかの split にデータファイルのメタデータがない場合、3 つのファイルメトリクスはすべて `-1`（取得不可）になります。ゼロや不完全な合計は表示しません。スキャン計画前には、このメトリクスブロックは表示されません。

`cardinality` は引き続きオプティマイザーが推定した出力行数を表し、述語や `LIMIT` によって減少する場合があります。`data_file_rows` は、この出力行数の推定値によって制限されません。
バイト数は候補データファイル全体のサイズを表し、削除ファイルとインデックスファイルを含みません。また、列の射影、ページのプルーニング、キャッシュヒット、実行の早期終了は考慮しません。
スキャンサイズの目安であり、実測 I/O、出力サイズ、実行制限ではありません。そのため、小さな `LIMIT` でも大きなファイルが選択される場合があります。

### グローバルインデックスの適用状況の確認

この機能は v4.2.1 以降でサポートされています。

物理 `EXPLAIN` は、Paimon のデータスキャンごとにグローバルインデックスの設定モード、選択された経路、計画結果を表示します。
分散インデックスを適用した場合は、`EXPLAIN VERBOSE` と `EXPLAIN COSTS` でインデックスの詳細も確認できます。

```text
0:PaimonScanNode
   Paimon Global Index: mode=auto, path=distributed, result=applied
     index_type=btree, indexed_columns=[id], snapshot_id=5
     shards=3/3, candidate_row_ids=1
```

`shards` は検証済みのシャード結果数と期待される結果数を示します。`candidate_row_ids` は分散インデックスが返した、残余述語での絞り込み前の一意な行 ID 数です。
候補が空の場合も `applied` と表示され、候補数はゼロです。`Paimon Scan Metrics` は候補ファイルのメタデータを集計します。

`sdk_managed` は `local` モードでインデックスの選択を Paimon SDK に委ねたことを示します。`skipped` は分散リクエストを発行せずにスキャンを計画したことを示します。
`auto` モードの `fallback` は分散インデックスの処理に失敗し、SDK によるインデックス評価を無効にした状態で通常の Paimon split の計画が成功したことを示します。
詳細な実行計画にはスキップまたはフォールバックの理由が表示されます。エラーの詳細は `TRACE VALUES EXTERNAL` で確認できます。

## Paimon からデータをロード

OLAP テーブル `olap_tbl` があると仮定し、以下のようにデータを変換してロードできます。

```SQL
INSERT INTO default_catalog.olap_db.olap_tbl SELECT * FROM paimon_table;
```
