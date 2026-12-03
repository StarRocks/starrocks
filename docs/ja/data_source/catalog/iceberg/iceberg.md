---
displayed_sidebar: docs
description: "Iceberg catalog は Iceberg データを StarRocks に手動作成なしで直接クエリおよび変換ロード。"
toc_max_heading_level: 5
keywords: ['iceberg']
products: [oss, enterprise, cloud, anywhere]
---
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Iceberg catalog

:::tip
この例では、[StarRocks Basics](../../../quick_start/shared-nothing.md) クイックスタートで紹介されている Local Climatological Data (LCD) データセットを使用しています。データをロードして、自分で例を試すことができます。
:::

Iceberg catalog は、StarRocks が v2.4 以降でサポートする外部 catalog の一種です。Iceberg catalog を使用すると、以下のことが可能です。

- Iceberg に保存されたデータを直接クエリし、手動でテーブルを作成する必要がありません。
- Iceberg に保存されたデータを処理し、StarRocks にデータをロードするために [INSERT INTO](../../../sql-reference/sql-statements/loading_unloading/INSERT.md) または非同期マテリアライズドビュー（v2.5 以降でサポート）を使用します。
- StarRocks 上で操作を行い、Iceberg データベースやテーブルを作成または削除したり、StarRocks テーブルから Parquet 形式の Iceberg テーブルにデータをシンクするために [INSERT INTO](../../../sql-reference/sql-statements/loading_unloading/INSERT.md) を使用します（この機能は v3.1 以降でサポート）。

Iceberg クラスターで SQL ワークロードを成功させるためには、StarRocks クラスターが Iceberg クラスターのストレージシステムとメタストアにアクセスできる必要があります。StarRocks は以下のストレージシステムとメタストアをサポートしています。

- 分散ファイルシステム（HDFS）または AWS S3、Microsoft Azure Storage、Google GCS、または他の S3 互換ストレージシステム（例: MinIO）

- メタストアとして Hive metastore、AWS Glue、または Tabular

:::note

- ストレージとして AWS S3 を選択した場合、メタストアとして HMS または AWS Glue を使用できます。他のストレージシステムを選択した場合、メタストアとして HMS のみを使用できます。
- メタストアとして Tabular を選択した場合、Iceberg REST catalog を使用する必要があります。

:::

## Iceberg の型マッピング

| Iceberg の型 | StarRocks の型 | 読み取り条件 |
| --- | --- | --- |
| `geometry` | `GEOMETRY` | Iceberg フォーマットバージョン 3 以降の Parquet テーブルのトップレベル列とネストされたフィールドに対応します。CRS は `OGC:CRS84`（既定値）または `EPSG:<n>` である必要があります。`n` は ASCII 数字のみで構成され、32 ビット符号付き整数の範囲内の正の値を表します。それ以外の CRS 識別子は `UNKNOWN_TYPE` にマッピングされます。 |

StarRocks は保存された CRS 識別子をそのまま保持します。`OGC:CRS84` と `EPSG:4326` は別の識別子です。GEOMETRY の値を返すには `ST_AsText(g)` または `ST_AsBinary(g)` を使用します。GEOMETRY 列を直接出力するクエリは、その列を含む `SELECT *` も含め、クエリの解析時にエラーになります。

Parquet データファイルを使用するフォーマットバージョン 3 以降の Iceberg テーブルでは、配列要素、マップの値、構造体フィールドの `GEOGRAPHY` と `GEOMETRY` を SQL で読み取れます。GEO フィールドを含む構造体の配列など、複数階層のネストにも対応します。`GEOGRAPHY` は `OGC:CRS84` と球面の辺アルゴリズムに対応します。ネストされた `GEOMETRY` には、トップレベルの `GEOMETRY` と同じ CRS の規則が適用されます。

ネストされた値を返すには、末端の値を取り出して明示的にシリアライズします。例えば、配列には `ST_AsText(places[1])`、マップには `ST_AsText(places_by_id[42])`、構造体には `ST_AsBinary(location.shape)` を使用します。GEO フィールドを含むコンテナを直接出力することはできません。

いずれかの階層に GEO 型のマップキーがある場合や、未対応の地理空間メタデータがある場合は、コンテナ全体が `UNKNOWN_TYPE` にマッピングされます。GEO の比較、グループ化、並べ替え、空間境界によるプルーニング、ネストされた GEO を含む SQL 定義の保存、これらのコンテナのネイティブテーブルへの格納には引き続き対応していません。

ローリングアップグレードでは、まずすべての BE と CN ノードを Parquet 内の該当するネストされた GEO 型の読み取りに対応するバージョンにアップグレードしてください。その後、FE ノードを SQL での読み取りを有効にするバージョンにアップグレードしてください。

## 使用上の注意

StarRocks を使用して Iceberg からデータをクエリする際には、以下の点に注意してください。

| **ファイル形式** | **圧縮形式**                                   | **Iceberg テーブルバージョン**                                           |
| --------------- | ---------------------------------------------- | ------------------------------------------------------------ |
| Parquet         | SNAPPY, LZ4, ZSTD, GZIP, NO_COMPRESSION      | <ul><li>v1 テーブル: サポートされています。 </li><li>v2 テーブル: StarRocks v3.1 以降でサポートされており、これらの v2 テーブルに対するクエリは位置削除をサポートします。v3.1.10、v3.2.5、v3.3 およびそれ以降のバージョンでは、v2 テーブルに対するクエリは等価削除もサポートします。 </li></ul> |
| ORC             | ZLIB, SNAPPY, LZO, LZ4, ZSTD, NO_COMPRESSION | <ul><li>v1 テーブル: サポートされています。 </li><li>v2 テーブル: StarRocks v3.0 以降でサポートされており、これらの v2 テーブルに対するクエリは位置削除をサポートします。v3.1.8、v3.2.3、v3.3 およびそれ以降のバージョンでは、v2 テーブルに対するクエリは等価削除もサポートします。 </li></ul> |

## 統合準備

Iceberg catalog を作成する前に、StarRocks クラスターが Iceberg クラスターのストレージシステムとメタストアと統合できることを確認してください。

---

### ストレージ

ストレージタイプに一致するタブを選択してください。

<Tabs groupId="storage">
<TabItem value="AWS" label="AWS S3" default>

Iceberg クラスターがストレージとして AWS S3 を使用している場合、またはメタストアとして AWS Glue を使用している場合、適切な認証方法を選択し、StarRocks クラスターが関連する AWS クラウドリソースにアクセスできるように必要な準備を行ってください。

以下の認証方法が推奨されます。

- インスタンスプロファイル
- 想定ロール
- IAM ユーザー

上記の 3 つの認証方法の中で、インスタンスプロファイルが最も広く使用されています。

詳細については、 [AWS IAM での認証の準備](../../../integrations/csp_auth/authenticate_to_aws_resources.md#preparations) を参照してください。

</TabItem>

<TabItem value="HDFS" label="HDFS" >

ストレージとして HDFS を選択した場合、StarRocks クラスターを次のように構成します。

- （オプション）HDFS クラスターおよび Hive metastore にアクセスするために使用するユーザー名を設定します。デフォルトでは、StarRocks は HDFS クラスターおよび Hive metastore にアクセスするために FE および BE または CN プロセスのユーザー名を使用します。また、各 FE の **fe/conf/hadoop_env.sh** ファイルの先頭、および各 BE の **be/conf/hadoop_env.sh** ファイルまたは各 CN の **cn/conf/hadoop_env.sh** ファイルの先頭に `export HADOOP_USER_NAME="<user_name>"` を追加してユーザー名を設定することもできます。これらのファイルでユーザー名を設定した後、各 FE および各 BE または CN を再起動して、パラメーター設定を有効にします。StarRocks クラスターごとに 1 つのユーザー名のみを設定できます。
- Iceberg データをクエリする際、StarRocks クラスターの FEs および BEs または CNs は HDFS クライアントを使用して HDFS クラスターにアクセスします。ほとんどの場合、その目的を達成するために StarRocks クラスターを構成する必要はなく、StarRocks はデフォルトの構成を使用して HDFS クライアントを起動します。次の状況でのみ StarRocks クラスターを構成する必要があります。

  - HDFS クラスターに高可用性 (HA) が有効になっている場合: HDFS クラスターの **hdfs-site.xml** ファイルを各 FE の **$FE_HOME/conf** パス、および各 BE の **$BE_HOME/conf** パスまたは各 CN の **$CN_HOME/conf** パスに追加します。
  - HDFS クラスターに View File System (ViewFs) が有効になっている場合: HDFS クラスターの **core-site.xml** ファイルを各 FE の **$FE_HOME/conf** パス、および各 BE の **$BE_HOME/conf** パスまたは各 CN の **$CN_HOME/conf** パスに追加します。

:::tip

クエリを送信した際に不明なホストを示すエラーが返された場合、HDFS クラスターのノードのホスト名と IP アドレスのマッピングを **/etc/hosts** パスに追加する必要があります。

:::

##### Catalog PROPERTIES で HDFS クライアント設定をパススルーさせる

**hdfs-site.xml** を FE/BE/CN の **conf** ディレクトリに配置する代わりに、`CREATE EXTERNAL CATALOG` の `PROPERTIES` に HDFS クライアント設定（HA 関連の `dfs.nameservices`、`dfs.ha.namenodes.<ns>`、`dfs.namenode.rpc-address.<ns>.<nn>`、`dfs.client.failover.proxy.provider.<ns>`、`fs.defaultFS` など）を直接記述できます。FE と BE/CN の両方がこれらの設定を受け取り、HDFS クライアントに適用します。

この方法の主な利点は、**1 つの StarRocks クラスターから複数の独立した HDFS HA クラスターに同時にアクセスできる**ことです。各 FE/BE/CN の **conf** ディレクトリに配置できる **hdfs-site.xml** は 1 つだけなので、複数の HDFS HA クラスターの nameservice 設定を同一ファイル内で共存させることはできません。Catalog PROPERTIES でパススルーさせれば、各 Catalog がそれぞれ独立した HA 設定を保持でき、Catalog 間で干渉しません。

完全な HA 設定例は下記の [例 - HDFS](#examples) を参照してください。

---

#### Kerberos 認証

HDFS クラスターまたは Hive metastore に Kerberos 認証が有効になっている場合、StarRocks クラスターを次のように構成します。

- 各 FE および各 BE または CN で `kinit -kt keytab_path principal` コマンドを実行して、Key Distribution Center (KDC) から Ticket Granting Ticket (TGT) を取得します。このコマンドを実行するには、HDFS クラスターおよび Hive metastore にアクセスする権限が必要です。このコマンドを使用して KDC にアクセスすることは時間に敏感であるため、cron を使用してこのコマンドを定期的に実行する必要があります。
- 各 FE の **$FE_HOME/conf/fe.conf** ファイル、および各 BE の **$BE_HOME/conf/be.conf** ファイルまたは各 CN の **$CN_HOME/conf/cn.conf** ファイルに `JAVA_OPTS="-Djava.security.krb5.conf=/etc/krb5.conf"` を追加します。この例では、`/etc/krb5.conf` は **krb5.conf** ファイルの保存パスです。必要に応じてパスを変更できます。

</TabItem>

</Tabs>

---

## Iceberg catalog の作成

### 構文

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

### パラメーター

#### catalog_name

Iceberg catalog の名前です。命名規則は次のとおりです。

- 名前には文字、数字 (0-9)、およびアンダースコア (_) を含めることができます。文字で始める必要があります。
- 名前は大文字と小文字を区別し、長さは 1023 文字を超えることはできません。

#### comment

Iceberg catalog の説明です。このパラメーターはオプションです。

#### type

データソースのタイプです。値を `iceberg` に設定します。

#### SecurityParams

StarRock sがカタログへのデータアクセスを管理する方法に関するパラメータ。

Iceberg REST カタログのデータアクセス管理の詳細な手順については、[Iceberg REST カタログのセキュリティ設定](./iceberg_rest_security.md)を参照してください。

##### catalog.access.control

データアクセス制御ポリシー。有効な値：

- `native` (デフォルト): StarRocks 組み込みのデータアクセス制御システムを使用します。
- `allowall`: すべてのデータアクセスチェックをカタログ自体に委譲します。
- `ranger`: データアクセスチェックを Apache Ranger に委譲します。

#### MetastoreParams

StarRocks がデータソースのメタストアと統合する方法に関する一連のパラメーターです。メタストアタイプに一致するタブを選択してください。

<Tabs groupId="metastore">

<TabItem value="HIVE" label="Hive metastore" default>

##### Hive metastore

データソースのメタストアとして Hive metastore を選択した場合、`MetastoreParams` を次のように構成します。

```SQL
"iceberg.catalog.type" = "hive",
"hive.metastore.uris" = "<hive_metastore_uri>"
```

:::note

Iceberg データをクエリする前に、Hive metastore ノードのホスト名と IP アドレスのマッピングを `/etc/hosts` パスに追加する必要があります。そうしないと、クエリを開始する際に StarRocks が Hive metastore にアクセスできない可能性があります。

:::

次の表は、`MetastoreParams` で構成する必要があるパラメーターを説明しています。

- `iceberg.catalog.type`
  - 必須: はい
  - 説明: Iceberg クラスターで使用するメタストアのタイプ。値を `hive` に設定します。

- `hive.metastore.uris`
  - 必須: はい
  - 説明: Hive metastore の URI。形式: `thrift://<metastore_IP_address>:<metastore_port>`。<br />Hive metastore に高可用性 (HA) が有効になっている場合、複数のメタストア URI を指定し、カンマ (`,`) で区切ることができます。例: `"thrift://<metastore_IP_address_1>:<metastore_port_1>,thrift://<metastore_IP_address_2>:<metastore_port_2>,thrift://<metastore_IP_address_3>:<metastore_port_3>"`。

</TabItem>

<TabItem value="GLUE" label="AWS Glue">

##### AWS Glue

データソースのメタストアとして AWS Glue を選択した場合（ストレージとして AWS S3 を選択した場合にのみサポート）、次のいずれかの操作を行います。

- インスタンスプロファイルベースの認証方法を選択するには、`MetastoreParams` を次のように構成します。

  ```SQL
  "iceberg.catalog.type" = "glue",
  "aws.glue.use_instance_profile" = "true",
  "aws.glue.region" = "<aws_glue_region>"
  ```

- 想定ロールベースの認証方法を選択するには、`MetastoreParams` を次のように構成します。

  ```SQL
  "iceberg.catalog.type" = "glue",
  "aws.glue.use_instance_profile" = "true",
  "aws.glue.iam_role_arn" = "<iam_role_arn>",
  "aws.glue.region" = "<aws_glue_region>"
  ```

- IAM ユーザーベースの認証方法を選択するには、`MetastoreParams` を次のように構成します。

  ```SQL
  "iceberg.catalog.type" = "glue",
  "aws.glue.use_instance_profile" = "false",
  "aws.glue.access_key" = "<iam_user_access_key>",
  "aws.glue.secret_key" = "<iam_user_secret_key>",
  "aws.glue.region" = "<aws_s3_region>"
  ```

AWS Glue 用の `MetastoreParams`:

- `iceberg.catalog.type`
  - 必須: はい
  - 説明: Iceberg クラスターで使用するメタストアのタイプ。値を `glue` に設定します。

- `aws.glue.use_instance_profile`
  - 必須: はい
  - 説明: インスタンスプロファイルベースの認証方法と想定ロールベースの認証方法を有効にするかどうかを指定します。 有効な値: `true` および `false`。デフォルト値: `false`。

- `aws.glue.iam_role_arn`
  - 必須: いいえ
  - 説明: AWS Glue Data Catalog に対する権限を持つ IAM ロールの ARN。想定ロールベースの認証方法を使用して AWS Glue にアクセスする場合、このパラメータを指定する必要があります。

- `aws.glue.region`
  - 必須: はい
  - 説明: AWS Glue Data Catalog が存在するリージョン。例: `us-west-1`。

- `aws.glue.access_key`
  - 必須: いいえ
  - 説明: AWS IAM ユーザーのアクセスキー。IAM ユーザーベースの認証方法を使用して AWS Glue にアクセスする場合、このパラメータを指定する必要があります。

- `aws.glue.secret_key`
  - 必須: いいえ
  - 説明: AWS IAM ユーザーのシークレットキー。IAM ユーザーベースの認証方法を使用して AWS Glue にアクセスする場合、このパラメータを指定する必要があります。

- `aws.glue.catalog_id`
  - 必須: いいえ
  - 説明: 使用する AWS Glue Data Catalog の ID。指定しない場合、現在の AWS アカウントのカタログが使用されます。別の AWS アカウントの Glue Data Catalog にアクセスする（クロスアカウントアクセス）必要がある場合は、このパラメータを指定する必要があります。

AWS Glue へのアクセス認証方法の選択方法および AWS IAM コンソールでのアクセス制御ポリシーの構成方法については、 [AWS Glue へのアクセス認証パラメーター](../../../integrations/csp_auth/authenticate_to_aws_resources.md#authentication-parameters-for-accessing-aws-glue) を参照してください。

</TabItem>

<TabItem value="REST" label="REST">

##### REST

:::note
S3 テーブル用の Iceberg REST catalog の作成に関する詳細な手順については、 [AWS S3 テーブル用 Iceberg REST Catalog の作成](./iceberg_rest_s3.md) を参照してください。
:::

メタストアとして REST を使用する場合、メタストアのタイプを REST (`"iceberg.catalog.type" = "rest"`) として指定する必要があります。`MetastoreParams` を次のように構成します。

```SQL
"iceberg.catalog.type" = "rest",
"iceberg.catalog.uri" = "<rest_server_api_endpoint>",
"iceberg.catalog.security" = "oauth2",
"iceberg.catalog.oauth2.credential" = "<credential>",
"iceberg.catalog.warehouse" = "<identifier_or_path_to_warehouse>"
```

REST catalog 用の `MetastoreParams`:

- `iceberg.catalog.type`
  - 必須: はい
  - 説明: Iceberg クラスターで使用するメタストアのタイプ。値を `rest` に設定します。

- `iceberg.catalog.uri`
  - 必須: はい
  - 説明: REST サービスエンドポイントの URI。例: `https://api.tabular.io/ws`。

- `iceberg.catalog.view-endpoints-supported`
  - 必須: いいえ
  - 説明: 以前のバージョンの REST サービスが `CatalogConfig` でエンドポイントを返さない場合に、ビュー関連の操作をサポートするためにビューエンドポイントを使用するかどうか。このパラメータは初期のバージョンの REST サーバとの下位互換性のために使用される。デフォルト: `false`。

- `iceberg.catalog.security`
  - 必須: いいえ
  - 説明: 使用する認証プロトコルのタイプ。デフォルト: `NONE`。有効な値: `OAUTH2` および `JWT`。この項目が `OAUTH2` に設定されている場合、`token` または `credential` のいずれかが必要です。この項目が `JWT` に設定されている場合、ユーザーは `JWT` メソッドを使用して StarRocks クラスターにログインする必要があります。`token` または `credential` を省略することも可能です。その場合、StarRocks はログイン済みユーザーの JWT を使用して Catalog にアクセスします。

- `iceberg.catalog.oauth2.token`
  - 必須: いいえ
  - 説明: サーバーとのやり取りに使用されるベアラートークン。`OAUTH2` 認証プロトコルには `token` または `credential` が必要です。例: `AbCdEf123456`。

- `iceberg.catalog.oauth2.credential`
  - 必須: いいえ
  - 説明: サーバーとの OAuth2 クライアント資格情報フローでトークンと交換するための資格情報。`OAUTH2` 認証プロトコルには `token` または `credential` が必要です。例: `AbCdEf123456`。

- `iceberg.catalog.oauth2.scope`
  - 必須: いいえ
  - 説明: REST Catalog と通信する際に使用するスコープ。`credential` を使用する場合にのみ適用されます。

- `iceberg.catalog.oauth2.server-uri`
  - 必須: いいえ
  - 説明: OAuth2 サーバーからアクセストークンを取得するためのエンドポイント。

- `iceberg.catalog.vended-credentials-enabled`
  - 必須: いいえ
  - 説明: ファイルシステムアクセスのために REST バックエンドによって提供される資格情報を使用するかどうか。デフォルト: `true`。

- `iceberg.catalog.warehouse`
  - 必須: いいえ
  - 説明: Iceberg catalog のウェアハウスの場所または識別子。例: `s3://my_bucket/warehouse_location` または `sandbox`。

- `iceberg.catalog.rest.nested-namespace-enabled`
  - 必須: いいえ
  - 説明: 入れ子になった Namespace の下にあるオブジェクトのクエリをサポートするかどうか。デフォルト： `false`。

- `iceberg.catalog.rest.view-endpoints-enabled`
  - 必須: いいえ
  - 説明: ビュー関連の操作をサポートするためにビューエンドポイントを有効にするかどうか。`false`に設定すると、`getView`などのビュー操作が無効になります。デフォルト：`true`。

<<<<<<< StarRocks
=======
SELECT クエリの計画時には、同じクエリの ConnectorMetadata に読み込み済みの SDK ビューメタデータを、Iceberg ビューの繰り返し参照で再利用します。各参照は独立した StarRocks ビューを作成し、解析と意味解析も個別に実行します。この再利用はネイティブテーブルのメタデータと同じクエリ単位のライフサイクルに従い、後続のクエリでは Catalog のメタデータを再度読み込みます。同時にキャッシュミスした場合、ビューを複数回読み込むことがあります。リモートで DDL 変更が同時に行われる場合、このキャッシュは単一のビューバージョンの使用を保証しません。

**Azure ワークロード ID による Databricks Unity Catalog へのアクセス**

Kubernetes Service Account の issuer、subject、および audience を信頼するフェデレーション ID 資格情報を構成し、対応する ID に Databricks ワークスペースと Unity Catalog オブジェクトへのアクセス権を付与します。Catalog を作成する前に、すべての FE で投射トークンファイルをマウントしてください。Catalog 認証には以下の明示的なプロパティのみが使用されます。環境変数や `azure.adls2.*` は使用されず、IMDS マネージド ID エンドポイントへのフォールバックも行われません。

ワークロード ID では、空でない `client-id`、`token-file`、`server-uri`、および `scope` が必要です。FE は自身の ID のトークンを送信するため、`iceberg.catalog.uri` は Azure Databricks ワークスペースの Unity Catalog Iceberg REST エンドポイント `https://adb-<workspace_id>.<n>.azuredatabricks.net/api/2.1/unity-catalog/iceberg-rest`（または対応する `databricks.azure.us`、`databricks.azure.cn` のアドレス）である必要があり、`scope` は `2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default` である必要があります。`iceberg.catalog.oauth2.token`、`.credential`、または `.audience` を同時に設定することはできません。`iceberg.catalog.oauth2.token-refresh-enabled` は未設定のままにするか、`true` に設定します。競合する生の OAuth プロパティ、`rest.auth.type`、`rest.sigv4-enabled`、および `Authorization` ヘッダーは、`iceberg.catalog.` プレフィックス付きの形式も含めて拒否されます。

FE は Catalog Access Token をキャッシュし、有効期限が近づくと後続のリクエストで更新します。トークン交換のたびに投射トークンファイルを開き直すため、Kubernetes によるファイルのローテーションに伴って Catalog DDL を更新する必要はありません。Catalog Token と ADLS アクセス用の Token は独立しています。

以下の例は、Catalog と ADLS の両方でワークロード ID を構成します。プレースホルダーをデプロイ環境の値に置き換えてください。Databricks サービスプリンシパルの構成から移行する場合は、`oauth2.credential` を削除し、`server-uri` をワークスペースの `/oidc/v1/token` エンドポイントからテナントの Microsoft Entra トークンエンドポイントに、`scope` を `all-apis` から `2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default` に変更し、3 つの新しいプロパティを追加して、`iceberg.catalog.warehouse` とストレージプロパティは維持します。デフォルトの `vended-credentials-enabled=true` は維持されます。ストレージアクセスには REST catalog が返す使用可能な資格情報が優先され、構成した ADLS 資格情報はフォールバックとして使用されます。ストレージパスで ADLS ワークロード ID を使用する場合、関連する FE および BE/CN プロセスにもストレージトークンファイルをマウントする必要があります。

```sql
CREATE EXTERNAL CATALOG unity_catalog_wi
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.uri" = "https://adb-<workspace_id>.<n>.azuredatabricks.net/api/2.1/unity-catalog/iceberg-rest",
    "iceberg.catalog.warehouse" = "<catalog_name>",
    "iceberg.catalog.security" = "oauth2",
    "iceberg.catalog.oauth2.server-uri" = "https://login.microsoftonline.com/<tenant_id>/oauth2/v2.0/token",
    "iceberg.catalog.oauth2.scope" = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default",
    "iceberg.catalog.oauth2.credential-type" = "azure_workload_identity",
    "iceberg.catalog.oauth2.client-id" = "<client_id>",
    "iceberg.catalog.oauth2.token-file" = "/var/run/secrets/azure/tokens/azure-identity-token",
    "azure.adls2.oauth2_token_file" = "/var/run/secrets/azure/tokens/azure-identity-token",
    "azure.adls2.oauth2_tenant_id" = "<tenant_id>",
    "azure.adls2.oauth2_client_id" = "<client_id>"
);
```

>>>>>>> celerdata-enterprise
次の例は、Tabular をメタストアとして使用する Iceberg catalog `tabular` を作成します。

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
次の例は、Polaris をメタストアとして使用する Iceberg catalog `smith_polaris` を作成します。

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

# `ns1.ns2.tpch_namespace` はネストされた名前空間です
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

次の例は、Cloudflare R2 Data Catalog をメタストアとして使用する Iceberg catalog `r2` を作成します。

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

`<r2_warehouse_name>`,`<r2_api_token>`, および `<r2_catalog_uri>` の値は、 [Cloudflare ダッシュボードの詳細](https://developers.cloudflare.com/r2/data-catalog/get-started/#prerequisites) から取得します。

</TabItem>

<TabItem value="JDBC" label="JDBC">

##### JDBC

データソースのメタストアとして JDBC を選択した場合、`MetastoreParams` を次のように構成します。

```SQL
"iceberg.catalog.type" = "jdbc",
"iceberg.catalog.uri" = "<jdbc_uri>",
"iceberg.catalog.warehouse" = "<warehouse_location>"
```

次の表は、`MetastoreParams` で構成する必要があるパラメーターを説明しています。

- `iceberg.catalog.type`
  - 必須：はい
  - 説明：Icebergクラスタで使用するメタストアのタイプ。値を `jdbc` に設定します。

- `iceberg.catalog.uri`
  - 必須：はい
  - 説明：データベースのURI。フォーマット：`jdbc:[mysql\|postgresql]://<DB_IP_address>:<DB_PORT>/<DB_NAME>`。

- `iceberg.catalog.warehouse`
  - 必須：はい
  - 説明：Iceberg カタログの Warehouse の場所または識別子。例: `s3://my_bucket/warehouse_location`。

説明: データベースのユーザー名。

- `iceberg.catalog.jdbc.user`
  - 必須：いいえ
  - 説明：データベースのユーザー名。

- `iceberg.catalog.jdbc.password`
  - 必須：いいえ
  - 説明：データベースのパスワード。

- `iceberg.catalog.jdbc.init-catalog-tables`
  - 必須：いいえ
  - 説明：`iceberg.catalog.uri` で指定されたデータベースにメタデータを格納するためのテーブル `iceberg_namespace_properties` および `iceberg_tables` を作成するかどうか。デフォルト値は `false` です。`iceberg.catalog.uri` で指定されたデータベースにこれらの 2 つのテーブルがまだ作成されていない場合は `true` を指定してください。

- `iceberg.catalog.jdbc.catalog-name`
  - 必須：いいえ
  - 説明：Iceberg JDBC のメタデータテーブル（`iceberg_tables` および `iceberg_namespace_properties`）の `catalog_name` 列の値を明示的に指定します。未設定の場合は、StarRocks 側のカタログ名（`CREATE EXTERNAL CATALOG` の後に指定した `<catalog_name>`）が使用され、後方互換性が維持されます。
  - StarRocks を、他のエンジン（例：Spark、Flink）で既に作成された Iceberg JDBC Catalog に接続し、同じメタデータを共有したい場合には、このパラメーターに相手側で使用しているカタログ名を設定する必要があります。設定しない場合、内部で発行される `WHERE catalog_name = ?` クエリが既存のメタデータにマッチせず、StarRocks 側から一切のデータベースやテーブルが見えなくなります。

次の例は、Iceberg catalog `iceberg_jdbc` を作成し、メタストアとして JDBC を使用します。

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

MySQL やその他のカスタム JDBC ドライバを使用する場合、対応する JAR ファイルを `fe/lib` ディレクトリおよび `be/lib/jni-packages` ディレクトリに配置する必要があります。

次の例は、他のエンジン（例：Spark）で既に作成され、内部の `catalog_name` が `"spark_ice"` になっている Iceberg JDBC Catalog に StarRocks を接続する方法を示しています。この場合、StarRocks 側のカタログ名 `sr_side_view` は内部の `catalog_name` と異なっていても構いません。`iceberg.catalog.jdbc.catalog-name` を明示的に指定するだけで接続できます。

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

StarRocks がストレージシステムと統合する方法に関する一連のパラメーターです。このパラメーターセットはオプションです。

次の点に注意してください。

- ストレージとして HDFS を使用する場合、`StorageCredentialParams` を構成する必要はなく、このセクションをスキップできます。ストレージとして AWS S3、他の S3 互換ストレージシステム、Microsoft Azure Storage、または Google GCS を使用する場合、`StorageCredentialParams` を構成する必要があります。

- メタストアとして Tabular を使用する場合、`StorageCredentialParams` を構成する必要はなく、このセクションをスキップできます。メタストアとして HMS または AWS Glue を使用する場合、`StorageCredentialParams` を構成する必要があります。

ストレージタイプに一致するタブを選択してください。

<Tabs groupId="storage">

<TabItem value="AWS" label="AWS S3" default>

##### AWS S3

Iceberg クラスターのストレージとして AWS S3 を選択した場合、次のいずれかの操作を行います。

- インスタンスプロファイルベースの認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.region" = "<aws_s3_region>"
  ```

- 想定ロールベースの認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "aws.s3.use_instance_profile" = "true",
  "aws.s3.iam_role_arn" = "<iam_role_arn>",
  "aws.s3.region" = "<aws_s3_region>"
  ```

- IAM ユーザーベースの認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "aws.s3.use_instance_profile" = "false",
  "aws.s3.access_key" = "<iam_user_access_key>",
  "aws.s3.secret_key" = "<iam_user_secret_key>",
  "aws.s3.region" = "<aws_s3_region>"
  ```

- REST カタログで Vended Credential（v4.0以降でサポート）を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "aws.s3.region" = "<aws_s3_region>"
  ```

AWS S3 用の `StorageCredentialParams`:

###### aws.s3.use_instance_profile

- 必須: はい
- 説明: インスタンスプロファイルベースの認証方法と想定ロールベースの認証方法を有効にするかどうかを指定します。 有効な値: `true` および `false`。 デフォルト値: `false`。

###### aws.s3.iam_role_arn

- 必須: いいえ
- 説明: AWS S3 バケットに対する権限を持つ IAM ロールの ARN です。想定ロールベースの認証方法を使用して AWS S3 にアクセスする場合、このパラメーターを指定する必要があります。

###### aws.s3.region

- 必須: はい
- 説明: AWS S3 バケットが存在するリージョンです。例: `us-west-1`。

###### aws.s3.access_key

- 必須: いいえ
- 説明: IAM ユーザーのアクセスキーです。IAM ユーザーベースの認証方法を使用して AWS S3 にアクセスする場合、このパラメーターを指定する必要があります。

###### aws.s3.secret_key

- 必須: いいえ
- 説明: IAM ユーザーのシークレットキーです。IAM ユーザーベースの認証方法を使用して AWS S3 にアクセスする場合、このパラメーターを指定する必要があります。

AWS S3 へのアクセス認証方法の選択方法および AWS IAM コンソールでのアクセス制御ポリシーの構成方法については、 [AWS S3 へのアクセス認証パラメーター](../../../integrations/csp_auth/authenticate_to_aws_resources.md#authentication-parameters-for-accessing-aws-s3) を参照してください。

</TabItem>

<TabItem value="HDFS" label="HDFS" >

HDFS ストレージを使用する場合、ストレージ資格情報をスキップします。

</TabItem>

<TabItem value="MINIO" label="MinIO" >

##### S3 互換ストレージシステム

Iceberg catalog は v2.5 以降で S3 互換ストレージシステムをサポートしています。

S3 互換ストレージシステム（例: MinIO）を Iceberg クラスターのストレージとして選択した場合、`StorageCredentialParams` を次のように構成して、統合を成功させます。

```SQL
"aws.s3.enable_ssl" = "false",
"aws.s3.enable_path_style_access" = "true",
"aws.s3.endpoint" = "<s3_endpoint>",
"aws.s3.access_key" = "<iam_user_access_key>",
"aws.s3.secret_key" = "<iam_user_secret_key>"
```

MinIO およびその他の S3 互換システム用の `StorageCredentialParams`:

###### aws.s3.enable_ssl

- 必須: はい
- 説明: SSL 接続を有効にするかどうかを指定します。<br />有効な値: `true` および `false`。 デフォルト値: `true`。

###### aws.s3.enable_path_style_access

- 必須: はい
- 説明: パススタイルアクセスを有効にするかどうかを指定します。<br />有効な値: `true` および `false`。 デフォルト値: `false`。 MinIO の場合、値を `true` に設定する必要があります。<br />パススタイル URL は次の形式を使用します: `https://s3.<region_code>.amazonaws.com/<bucket_name>/<key_name>`。 例: US West (Oregon) リージョンに `DOC-EXAMPLE-BUCKET1` というバケットを作成し、そのバケット内の `alice.jpg` オブジェクトにアクセスしたい場合、次のパススタイル URL を使用できます: `https://s3.us-west-2.amazonaws.com/DOC-EXAMPLE-BUCKET1/alice.jpg`。

###### aws.s3.endpoint

- 必須: はい
- 説明: AWS S3 の代わりに S3 互換ストレージシステムに接続するために使用されるエンドポイント。

###### aws.s3.access_key

- 必須: はい
- 説明: IAM ユーザーのアクセスキー。

###### aws.s3.secret_key

- 必須: はい
- 説明: IAM ユーザーのシークレットキー。

</TabItem>

<TabItem value="AZURE" label="Microsoft Azure Blob Storage" >

##### Microsoft Azure Storage

Iceberg catalog は v3.0 以降で Microsoft Azure Storage をサポートしています。

###### Azure Blob Storage

Iceberg クラスターのストレージとして Blob Storage を選択した場合、次のいずれかの操作を行います。

- 共有キー認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.shared_key" = "<storage_account_shared_key>"
  ```

- SAS トークン認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.blob.storage_account" = "<storage_account_name>",
  "azure.blob.container" = "<container_name>",
  "azure.blob.sas_token" = "<storage_account_SAS_token>"
  ```
- REST カタログで Vended Credential（v4.0以降でサポート）を選択する場合、`StorageCredentialParams` を設定する必要はありません。

Microsoft Azure 用の `StorageCredentialParams`:

###### azure.blob.storage_account

- 必須: はい
- 説明: Blob Storage アカウントのユーザー名。

###### azure.blob.shared_key

- 必須: はい
- 説明: Blob Storage アカウントの共有キー。

###### azure.blob.account_name

- 必須: はい
- 説明: Blob Storage アカウントのユーザー名。

###### azure.blob.container

- 必須: はい
- 説明: データを保存する blob コンテナの名前。

###### azure.blob.sas_token

- 必須: はい
- 説明: Blob Storage アカウントにアクセスするために使用される SAS トークン。

##### Azure Data Lake Storage Gen1

Iceberg クラスターのストレージとして Data Lake Storage Gen1 を選択した場合、次のいずれかの操作を行います。

- マネージドサービスアイデンティティ認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls1.use_managed_service_identity" = "true"
  ```

または:

- サービスプリンシパル認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls1.oauth2_client_id" = "<application_client_id>",
  "azure.adls1.oauth2_credential" = "<application_client_credential>",
  "azure.adls1.oauth2_endpoint" = "<OAuth_2.0_authorization_endpoint_v2>"
  ```

##### Azure Data Lake Storage Gen2

Iceberg クラスターのストレージとして Data Lake Storage Gen2 を選択した場合、次のいずれかの操作を行います。

- マネージドアイデンティティ認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls2.oauth2_use_managed_identity" = "true",
  "azure.adls2.oauth2_tenant_id" = "<service_principal_tenant_id>",
  "azure.adls2.oauth2_client_id" = "<service_client_id>"
  ```

  または:

- 共有キー認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls2.storage_account" = "<storage_account_name>",
  "azure.adls2.shared_key" = "<storage_account_shared_key>"
  ```

  または:

- サービスプリンシパル認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "azure.adls2.oauth2_client_id" = "<service_client_id>",
  "azure.adls2.oauth2_client_secret" = "<service_principal_client_secret>",
  "azure.adls2.oauth2_client_endpoint" = "<service_principal_client_endpoint>"
  ```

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

- REST カタログで Vended Credential（v4.0以降でサポート）を選択する場合、`StorageCredentialParams` を設定する必要はありません。

</TabItem>

<TabItem value="GCS" label="Google GCS" >

##### Google GCS

Iceberg catalog は v3.0 以降で Google GCS をサポートしています。

Iceberg クラスターのストレージとして Google GCS を選択した場合、次のいずれかの操作を行います。

- VM ベースの認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "gcp.gcs.use_compute_engine_service_account" = "true"
  ```

- サービスアカウントベースの認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  ```SQL
  "gcp.gcs.service_account_email" = "<google_service_account_email>",
  "gcp.gcs.service_account_private_key_id" = "<google_service_private_key_id>",
  "gcp.gcs.service_account_private_key" = "<google_service_private_key>"
  ```

- インパーソネーションベースの認証方法を選択するには、`StorageCredentialParams` を次のように構成します。

  - VM インスタンスをサービスアカウントにインパーソネートさせる場合:

    ```SQL
    "gcp.gcs.use_compute_engine_service_account" = "true",
    "gcp.gcs.impersonation_service_account" = "<assumed_google_service_account_email>"
    ```

  - サービスアカウント（仮にメタサービスアカウントと呼ぶ）が別のサービスアカウント（仮にデータサービスアカウントと呼ぶ）にインパーソネートする場合:

    ```SQL
    "gcp.gcs.service_account_email" = "<google_service_account_email>",
    "gcp.gcs.service_account_private_key_id" = "<meta_google_service_account_email>",
    "gcp.gcs.service_account_private_key" = "<meta_google_service_account_email>",
    "gcp.gcs.impersonation_service_account" = "<data_google_service_account_email>"
    ```

- REST カタログで Vended Credential（v4.0以降でサポート）を選択する場合、`StorageCredentialParams` を設定する必要はありません。

  :::note
  Vended Credential を使用する場合、StarRocks は REST カタログから払い出されたトークンで GCS に直接アクセスします。このとき、カタログに設定された `gcp.gcs.impersonation_service_account` は無視されます。
  :::

Google GCS 用の `StorageCredentialParams`:

###### gcp.gcs.service_account_email

- デフォルト値: ""
- 例: "[user@hello.iam.gserviceaccount.com](mailto:user@hello.iam.gserviceaccount.com)"
- 説明: サービスアカウントの作成時に生成された JSON ファイル内のメールアドレス。

###### gcp.gcs.service_account_private_key_id

- デフォルト値: ""
- 例: "61d257bd8479547cb3e04f0b9b6b9ca07af3b7ea"
- 説明: サービスアカウントの作成時に生成された JSON ファイル内のプライベートキー ID。

###### gcp.gcs.service_account_private_key

- デフォルト値: ""
- 例: "-----BEGIN PRIVATE KEY----xxxx-----END PRIVATE KEY-----\n"  
- 説明: サービスアカウントの作成時に生成された JSON ファイル内のプライベートキー。

###### gcp.gcs.impersonation_service_account

- デフォルト値: ""  
- 例: "hello"  
- 説明: インパーソネートしたいサービスアカウント。

</TabItem>

</Tabs>

---

#### MetadataRelatedParams

StarRocks における Iceberg メタデータのキャッシュに関するパラメーターのセットです。このパラメーターセットはオプションです。

v3.3.3 以降、StarRocks は [定期的なメタデータリフレッシュ戦略](#付録-a-定期的なメタデータリフレッシュ戦略) をサポートしています。ほとんどの場合、以下のパラメーターを無視し、そのポリシーパラメーターを調整する必要はありません。これらのパラメーターのデフォルト値は、すぐに使用できるパフォーマンスを提供します。システム変数 [`plan_mode`](../../../sql-reference/System_variable.md#plan_mode) を使用して Iceberg メタデータパースモードを調整できます。

| **パラメーター**                                 | **デフォルト**           | **説明**                                              |
| :-------------------------------------------- | :-------------------- | :----------------------------------------------------------- |
| enable_iceberg_metadata_cache                 | true                  | Iceberg 関連のメタデータ（Table Cache、Partition Name Cache、Manifest 内の Data File Cache および Delete Data File Cache を含む）をキャッシュするかどうか。 |
| iceberg_manifest_cache_with_column_statistics | true                  | 列の統計をキャッシュするかどうか。有効にすると、パーティションソース列、ソートキー列、identifier 列の統計は常にキャッシュされ、その他の列も合計 `iceberg_manifest_cache_statistics_max_columns` 列までキャッシュされます。これにより、キャッシュがウォームな状態でもファイルレベルの min/max プルーニングが機能します。 |
| iceberg_manifest_cache_statistics_max_columns | 100                   | `iceberg_manifest_cache_with_column_statistics` が有効な場合に、Manifest ごとに統計をキャッシュする列の最大数。パーティションソース列、ソートキー列、identifier 列は常にキャッシュされ、残りの枠は、まずメトリクスモードが min/max の上限・下限を書き込む列（`truncate(N)` または `full`）に割り当てられ、その中でも `write.metadata.metrics.column.<col>` で明示的に設定された列が優先されます。その後に `counts` のみの列に割り当てられます。各グループ内では、トップレベルのプリミティブ列にフィールド ID 順に割り当てられ、次に struct 内のプリミティブフィールドに割り当てられます。配列や map 内のフィールドはプルーニングに使えないため、キャッシュされません。統計は列ごとに格納され、データファイル 1 つあたり 1 列につき約 25 バイトです。STRING 列と BINARY 列の 16 文字（バイト）を超える上限・下限は、Iceberg のデフォルトの `truncate(16)` メトリクスモードと同様にキャッシュ内で切り詰められます。プルーニング結果が誤ることはなく、まれにプルーニングされるファイルが少なくなるだけです。`0` に設定するとパーティションソース列、ソートキー列、identifier 列のみをキャッシュします。負の値は `0` として扱われます。 |
| refresh_iceberg_manifest_min_length           | 2 * 1024 * 1024       | Data File Cache のリフレッシュをトリガーする最小の Manifest ファイル長。 |
| iceberg_data_file_cache_memory_usage_ratio    | 0.1                   | Data File Manifest キャッシュの最大メモリ使用率。FE 設定項目 `iceberg_data_file_cache_global_memory_ratio` が `0` より大きい場合は無視されます。v3.5.6 以降でサポートされています。 |
| iceberg_delete_file_cache_memory_usage_ratio  | 0.1                   | Delete File Manifest キャッシュの最大メモリ使用率。FE 設定項目 `iceberg_delete_file_cache_global_memory_ratio` が `0` より大きい場合は無視されます。v3.5.6 以降でサポートされています。 |
| iceberg_table_cache_refresh_interval_sec      | 60                    | Iceberg テーブルキャッシュの非同期更新がトリガーされる間隔（秒単位）。v3.5.7 以降でサポートされています。 |

v3.4 以降、StarRocks は、以下のパラメーターを設定することで、Iceberg メタデータを読み取ることで Iceberg テーブルの統計情報を取得できます。これにより、Iceberg テーブルの統計情報の収集を積極的にトリガーする必要はありません。

| **パラメーター**                                 | **デフォルト**           | **説明**                                                   |
| :-------------------------------------------- | :-------------------- | :----------------------------------------------------------- |
| enable_get_stats_from_external_metadata       | false                 | Iceberg メタデータから統計情報を取得するかどうか。この項目を `true` に設定すると、セッション変数 [`enable_get_stats_from_external_metadata`](../../../sql-reference/System_variable.md#enable_get_stats_from_external_metadata) を通じて、収集する統計情報の種類をさらに制御できます。  |

### 例

以下の例は、使用するメタストアのタイプに応じて、Iceberg クラスターからデータをクエリするための Iceberg catalog `iceberg_catalog_hms` または `iceberg_catalog_glue` を作成します。ストレージタイプに一致するタブを選択してください。

<Tabs groupId="storage">

<TabItem value="AWS" label="AWS S3" default>

#### AWS S3

##### インスタンスプロファイルベースの資格情報を選択した場合

- Iceberg クラスターで Hive metastore を使用する場合、次のようなコマンドを実行します。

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

- Amazon EMR Iceberg クラスターで AWS Glue を使用する場合、次のようなコマンドを実行します。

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

##### 想定ロールベースの資格情報を選択した場合

- Iceberg クラスターで Hive metastore を使用する場合、次のようなコマンドを実行します。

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

- Amazon EMR Iceberg クラスターで AWS Glue を使用する場合、次のようなコマンドを実行します。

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

##### IAM ユーザーベースの資格情報を選択した場合

- Iceberg クラスターで Hive metastore を使用する場合、次のようなコマンドを実行します。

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

- Amazon EMR Iceberg クラスターで AWS Glue を使用する場合、次のようなコマンドを実行します。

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

##### Vended Credential を選択した場合

REST カタログで Vended Credential を選択する場合、次のようなコマンドを実行します。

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

ストレージとして HDFS を使用する場合、次のようなコマンドを実行します。

```SQL
CREATE EXTERNAL CATALOG iceberg_catalog_hms
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083"
);
```

##### HA が有効な HDFS クラスターへのアクセス

対象の HDFS クラスターで HA が有効になっている場合、HA 設定をそのまま `PROPERTIES` に記述できます：

```SQL
CREATE EXTERNAL CATALOG iceberg_catalog_ha
PROPERTIES
(
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://xx.xx.xx.xx:9083",

    "hadoop.security.authentication" = "simple",

    -- HDFS HA 設定
    "dfs.nameservices" = "my_cluster",
    "dfs.ha.namenodes.my_cluster" = "nn1,nn2",
    "dfs.namenode.rpc-address.my_cluster.nn1" = "host1:8020",
    "dfs.namenode.rpc-address.my_cluster.nn2" = "host2:8020",
    "dfs.client.failover.proxy.provider.my_cluster" =
        "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
    "fs.defaultFS" = "hdfs://my_cluster"
);
```

##### 複数の HDFS HA クラスターへの同時アクセス

同一の StarRocks クラスターから、複数の独立した HDFS HA クラスター上にある Iceberg テーブルをクエリしたい場合、HDFS クラスターごとに個別の Catalog を作成し、それぞれに独立した `dfs.nameservices` と HA 関連パラメーターを持たせるだけで構いません。各 Catalog は互いに干渉しません。

```SQL
-- Catalog A：HDFS HA クラスター cluster_a にアクセス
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

-- Catalog B：もう一つの HDFS HA クラスター cluster_b にアクセス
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

#### S3 互換ストレージシステム

MinIO を例として使用します。次のようなコマンドを実行します。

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

- 共有キー認証方法を選択した場合、次のようなコマンドを実行します。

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

- SAS トークン認証方法を選択した場合、次のようなコマンドを実行します。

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

- REST カタログで Vended Credential を選択する場合、次のようなコマンドを実行します。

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

- マネージドサービスアイデンティティ認証方法を選択した場合、次のようなコマンドを実行します。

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

- サービスプリンシパル認証方法を選択した場合、次のようなコマンドを実行します。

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

- マネージド ID 認証方法を選択した場合、次のようなコマンドを実行します。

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

- 共有キー認証方法を選択した場合、次のようなコマンドを実行します。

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

- サービスプリンシパル認証方法を選択した場合、次のようなコマンドを実行します。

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

- ワークロード ID 認証方法を選択した場合、次のようなコマンドを実行します。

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

- REST カタログで Vended Credential を選択する場合、次のようなコマンドを実行します。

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

- VM ベースの認証方法を選択した場合、次のようなコマンドを実行します。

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

- サービスアカウントベースの認証方法を選択した場合、次のようなコマンドを実行します。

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

- インパーソネーションベースの認証方法を選択した場合:

  - VM インスタンスをサービスアカウントにインパーソネートさせる場合、次のようなコマンドを実行します。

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

  - サービスアカウントが別のサービスアカウントにインパーソネートする場合、次のようなコマンドを実行します。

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

  - REST カタログで Vended Credential を選択する場合、次のようなコマンドを実行します。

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

## カタログの使用

### Iceberg catalog の表示

現在の StarRocks クラスター内のすべての catalog をクエリするには、 [SHOW CATALOGS](../../../sql-reference/sql-statements/Catalog/SHOW_CATALOGS.md) を使用できます。

```SQL
SHOW CATALOGS;
```

外部 catalog の作成ステートメントをクエリするには、 [SHOW CREATE CATALOG](../../../sql-reference/sql-statements/Catalog/SHOW_CREATE_CATALOG.md) を使用することもできます。次の例は、Iceberg catalog `iceberg_catalog_glue` の作成ステートメントをクエリします。

```SQL
SHOW CREATE CATALOG iceberg_catalog_glue;
```

---

### Iceberg Catalog とそのデータベースへの切り替え

Iceberg catalog とそのデータベースに切り替えるには、次のいずれかの方法を使用できます。

- 現在のセッションで Iceberg catalog を指定するには [SET CATALOG](../../../sql-reference/sql-statements/Catalog/SET_CATALOG.md) を使用し、次にアクティブなデータベースを指定するには [USE](../../../sql-reference/sql-statements/Database/USE.md) を使用します。

  ```SQL
  -- 現在のセッションで指定された catalog に切り替えます。
  SET CATALOG <catalog_name>
  -- 現在のセッションでアクティブなデータベースを指定します。
  USE <db_name>
  ```

- Iceberg catalog とそのデータベースに直接切り替えるには [USE](../../../sql-reference/sql-statements/Database/USE.md) を使用します。

  ```SQL
  USE <catalog_name>.<db_name>
  ```

---

### Iceberg catalog の削除

外部 catalog を削除するには、 [DROP CATALOG](../../../sql-reference/sql-statements/Catalog/DROP_CATALOG.md) を使用できます。

次の例は、Iceberg catalog `iceberg_catalog_glue` を削除します。

```SQL
DROP Catalog iceberg_catalog_glue;
```

---

### Iceberg テーブルのスキーマを表示

Iceberg テーブルのスキーマを表示するには、次のいずれかの構文を使用できます。

- スキーマを表示

  ```SQL
  DESC[RIBE] <catalog_name>.<database_name>.<table_name>
  ```

- CREATE ステートメントからスキーマと場所を表示

  ```SQL
  SHOW CREATE TABLE <catalog_name>.<database_name>.<table_name>
  ```

---

### Iceberg テーブルをクエリ

1. Iceberg クラスター内のデータベースを表示するには、 [SHOW DATABASES](../../../sql-reference/sql-statements/Database/SHOW_DATABASES.md) を使用します。

   ```SQL
   SHOW DATABASES FROM <catalog_name>
   ```

2. [Iceberg catalog とそのデータベースに切り替え](#switch-to-an-iceberg-catalog-and-a-database-in-it)ます。

3. 指定されたデータベース内の宛先テーブルをクエリするには、 [SELECT](../../../sql-reference/sql-statements/table_bucket_part_index/SELECT/SELECT.md) を使用します。

   ```SQL
   SELECT count(*) FROM <table_name> LIMIT 10
   ```

---

### Iceberg DDL 操作

DDL 操作（CREATE/DROP DATABASE、CREATE/DROP TABLE、CREATE/ALTER VIEW）は、[Iceberg DDL 操作](./DDL.md)を参照してください。

---

### Iceberg DML 操作

DML 操作（INSERT）は、[Iceberg DML 操作](./DML.md)を参照してください。

---

### Iceberg プロシージャ

プロシージャについては、[Iceberg プロシージャ](./procedures.md)を参照してください。

---

### メタデータキャッシュの構成

Iceberg クラスターのメタデータファイルは、AWS S3 や HDFS などのリモートストレージに保存されている場合があります。デフォルトでは、StarRocks はメモリ内に Iceberg メタデータをキャッシュします。クエリを高速化するために、StarRocks はメモリとディスクの両方にメタデータをキャッシュできる 2 レベルのメタデータキャッシングメカニズムを採用しています。初期クエリごとに、StarRocks はその計算結果をキャッシュします。以前のクエリと意味的に等価な後続のクエリが発行された場合、StarRocks は最初にそのキャッシュから要求されたメタデータを取得しようとし、キャッシュでメタデータがヒットしない場合にのみリモートストレージからメタデータを取得します。

StarRocks は、データをキャッシュおよび削除するために最も最近使用されたものを優先する（LRU）アルゴリズムを使用します。基本的なルールは次のとおりです。

- StarRocks は最初にメモリから要求されたメタデータを取得しようとします。メモリでメタデータがヒットしない場合、StarRocks はディスクからメタデータを取得しようとします。StarRocks がディスクから取得したメタデータはメモリにロードされます。ディスクでもメタデータがヒットしない場合、StarRocks はリモートストレージからメタデータを取得し、取得したメタデータをメモリにキャッシュします。
- StarRocks はメモリから削除されたメタデータをディスクに書き込みますが、ディスクから削除されたメタデータは直接破棄します。

v3.3.3 以降、StarRocks は [定期的なメタデータリフレッシュ戦略](#付録-a-定期的なメタデータリフレッシュ戦略) をサポートしています。システム変数 [`plan_mode`](../../../sql-reference/System_variable.md#plan_mode) を使用して Iceberg メタデータキャッシュプランを調整できます。

#### Iceberg メタデータキャッシュに関する FE の設定

##### enable_iceberg_metadata_disk_cache

- 単位: N/A
- デフォルト値: `false`
- 説明: ディスクキャッシュを有効にするかどうかを指定します。

##### iceberg_metadata_cache_disk_path

- 単位: N/A
- デフォルト値: `StarRocksFE.STARROCKS_HOME_DIR + "/caches/iceberg"`
- 説明: ディスク上のキャッシュされたメタデータファイルの保存パス。

##### iceberg_metadata_disk_cache_capacity

- 単位: バイト
- デフォルト値: `2147483648`、2 GB に相当
- 説明: ディスク上で許可されるキャッシュされたメタデータの最大サイズ。

##### iceberg_metadata_memory_cache_capacity

- 単位: バイト
- デフォルト値: `536870912`、512 MB に相当
- 説明: メモリ内で許可されるキャッシュされたメタデータの最大サイズ。

##### iceberg_metadata_memory_cache_expiration_seconds

- 単位: 秒
- デフォルト値: `86500`
- 説明: メモリ内のキャッシュエントリが最後にアクセスされてから期限切れになるまでの時間。

##### iceberg_metadata_disk_cache_expiration_seconds

- 単位: 秒
- デフォルト値: `604800`、1 週間に相当
- 説明: ディスク上のキャッシュエントリが最後にアクセスされてから期限切れになるまでの時間。

##### iceberg_metadata_cache_max_entry_size

- 単位: バイト
- デフォルト値: `8388608`、8 MB に相当
- 説明: キャッシュできるファイルの最大サイズ。このパラメーターの値を超えるサイズのファイルはキャッシュできません。クエリがこれらのファイルを要求する場合、StarRocks はリモートストレージからそれらを取得します。

##### iceberg_data_file_cache_global_memory_ratio

- 単位: N/A
- デフォルト値: `0`
- 説明: すべての Iceberg カタログで共有する 1 つの Data File Manifest キャッシュに使用できる FE JVM ヒープの割合。カタログの数にかかわらず、合計がこの上限に収まります。デフォルトの `0` では、カタログごとに専用のキャッシュを持ち、その上限はカタログプロパティ `iceberg_data_file_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。

##### iceberg_delete_file_cache_global_memory_ratio

- 単位: N/A
- デフォルト値: `0`
- 説明: すべての Iceberg カタログで共有する 1 つの Delete File Manifest キャッシュに使用できる FE JVM ヒープの割合。削除ファイルから構築される削除ファイルインデックスには、同じ割合の別キャッシュが割り当てられます。デフォルトの `0` では、どちらもカタログごとに専用で、その上限はカタログプロパティ `iceberg_delete_file_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。

##### iceberg_partition_cache_global_memory_ratio

- 単位: N/A
- デフォルト値: `0`
- 説明: すべての Iceberg カタログで共有する 1 つのパーティションキャッシュに使用できる FE JVM ヒープの割合。デフォルトの `0` では、カタログごとに専用のキャッシュを持ち、その上限はカタログプロパティ `iceberg_partition_cache_memory_usage_ratio` で決まります。`0` より大きい場合、そのカタログプロパティは無視されます。

##### enable_background_refresh_connector_metadata

- 単位: -
- デフォルト値: true
- 説明: 定期的な Iceberg メタデータキャッシュのリフレッシュを有効にするかどうか。これが有効になると、StarRocks は Iceberg クラスターのメタストア（Hive Metastore または AWS Glue）をポーリングし、頻繁にアクセスされる Iceberg catalog のキャッシュされたメタデータをリフレッシュしてデータの変更を認識します。`true` は Iceberg メタデータキャッシュのリフレッシュを有効にし、`false` はそれを無効にします。

##### background_refresh_metadata_interval_millis

- 単位: ミリ秒
- デフォルト値: 600000
- 説明: 2 つの連続した Iceberg メタデータキャッシュリフレッシュの間隔。- 単位: ミリ秒。

##### background_refresh_metadata_time_secs_since_last_access_sec

- 単位: 秒
- デフォルト値: 86400
- 説明: Iceberg メタデータキャッシュリフレッシュタスクの有効期限。アクセスされた Iceberg catalog に対して、指定された時間を超えてアクセスされていない場合、StarRocks はそのキャッシュされたメタデータのリフレッシュを停止します。アクセスされていない Iceberg catalog に対して、StarRocks はそのキャッシュされたメタデータをリフレッシュしません。

## 付録 A: 定期的なメタデータリフレッシュ戦略

## Appendix A: Periodic Metadata Refresh Strategy

Iceberg は [スナップショット](./iceberg_timetravel.md) をサポートしています。最新のスナップショットでは、最新の結果を得ることができる。したがって、キャッシュされたスナップショットのみがデータの鮮度に影響を与える。その結果、スナップショットを含むキャッシュのリフレッシュ戦略にのみ注意を払う必要がある。

以下のフローチャートは、時間間隔をタイムライン上に示している。

![Timeline for updating and discarding cached metadata](../../../_assets/iceberg_catalog_timeline.png)

## 付録 B: メタデータファイルのパース

- **大量のメタデータに対する分散プラン**

  大量のメタデータを効果的に処理するために、StarRocks は複数の BE および CN ノードを使用して分散アプローチを採用しています。この方法は、現代のクエリエンジンの並列計算能力を活用し、マニフェストファイルの読み取り、解凍、フィルタリングなどのタスクを複数のノードに分散させます。これにより、これらのマニフェストファイルを並列に処理することで、メタデータの取得にかかる時間が大幅に短縮され、ジョブプランニングが迅速化されます。これは、多数のマニフェストファイルを含む大規模なクエリに特に有益であり、単一ポイントのボトルネックを排除し、全体的なクエリ実行効率を向上させます。

- **少量のメタデータに対するローカルプラン**

  小規模なクエリでは、マニフェストファイルの繰り返しの解凍と解析が不要な遅延を引き起こす可能性があるため、異なる戦略が採用されます。StarRocks は、特に Avro ファイルのデシリアライズされたメモリオブジェクトをキャッシュすることで、この問題に対処します。これらのデシリアライズされたファイルをメモリに保存することで、後続のクエリでは解凍と解析の段階をバイパスできます。このキャッシングメカニズムにより、必要なメタデータに直接アクセスでき、取得時間が大幅に短縮されます。その結果、システムはより応答性が高くなり、高いクエリ要求やマテリアライズドビューの書き換えニーズにより適しています。

- **適応型メタデータ取得戦略**（デフォルト）

  StarRocks は、FE および BE/CN ノードの数、CPU コア数、現在のクエリに必要なマニフェストファイルの数など、さまざまな要因に基づいて適切なメタデータ取得方法を自動的に選択するように設計されています。この適応型アプローチにより、メタデータ関連のパラメーターを手動で調整することなく、システムが動的にメタデータ取得を最適化します。これにより、StarRocks はシームレスなエクスペリエンスを提供し、分散プランとローカルプランのバランスを取り、さまざまな条件下で最適なクエリパフォーマンスを実現します。

システム変数 [`plan_mode`](../../../sql-reference/System_variable.md#plan_mode) を使用して Iceberg メタデータキャッシュプランを調整できます。
