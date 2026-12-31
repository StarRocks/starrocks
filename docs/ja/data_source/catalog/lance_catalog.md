---
sidebar_position: 160
displayed_sidebar: docs
description: 読み取り専用の外部 Catalog と Catalog 単位のオブジェクトストレージ認証情報を使用して Lance データセットをクエリします。
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# Lance catalog

<Experimental />

Lance catalog を使用すると、既存の Lance データセットを SQL でクエリできます。読み取り専用で、Linux（x86_64/ARM64）のみをサポートし、macOS/Darwin はサポートしません。FE メタデータ SDK には glibc 2.28 以降が必要です。CentOS 7 向けのビルド済みパッケージを使用する場合、BE/CN ネイティブリーダーには glibc 2.17 以降が必要です。

## Catalog の作成

既存の Lance データセットを含むディレクトリを Warehouse として指定し、Directory Catalog を構成します。Connector は Warehouse 直下とサブディレクトリ内のデータセットを検出し、列の null 許容属性を含むスキーマを Lance から読み取ります。次の例では、Warehouse 直下の `vectors.lance` はテーブル `datasets.vectors` に対応します。

```sql
CREATE EXTERNAL CATALOG lance_data
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "directory",
    "lance.catalog.warehouse" = "s3://example-bucket/datasets/",
    "lance.namespace.root_database" = "datasets",
    "aws.s3.access_key" = "<access-key>",
    "aws.s3.secret_key" = "<secret-key>",
    "aws.s3.region" = "us-east-1"
);

SHOW TABLES FROM lance_data.datasets;
SELECT id FROM lance_data.datasets.vectors WHERE id > 10 LIMIT 20;
```

| プロパティ | 説明 |
| --- | --- |
| `lance.catalog.type` | Catalog の実装。デフォルトは `directory` です。Lance Namespace REST サービスを使用するには `rest` を指定します。 |
| `lance.catalog.warehouse` | 必須。Lance データセットを含むローカル絶対パスまたはオブジェクトストレージ URI。 |
| `lance.namespace.root_database` | Warehouse 直下のデータセットが属する SQL データベースのエイリアス。デフォルトは `default` です。 |
| `lance.namespace.max_depth` | Warehouse のルートを基準とした Namespace の最大階層数。デフォルトは `32`、範囲は `1`～`128` です。 |
| `lance.namespace.max_count` | Warehouse のルートを除く、検出対象の Namespace 数の上限。デフォルトは `10000`、範囲は `1`～`100000` です。 |

`table.<name>.uri`、`table.<name>.schema`、従来の `database` プロパティはサポートされません。Connector は既存のデータセットを一覧表示し、Namespace Manifest の作成や更新は行いません。

一時的な S3 認証情報を使用する場合は、`aws.s3.session_token` も設定します。S3 互換エンドポイントには `aws.s3.endpoint`、`aws.s3.enable_path_style_access`、`aws.s3.enable_ssl` を使用します。

FE と BE の両方でネイティブ認証情報チェーンを使用するには、`aws.s3.use_aws_sdk_default_behavior = true` を設定します。Catalog に明示的に設定する STS ロール引き受け、`aws.s3.use_instance_profile`、`aws.s3.use_web_identity_token_file` はサポートされず、明示的なエラーになります。

## ネストされた Namespace のクエリ

StarRocks は Warehouse のルートから各階層のディレクトリ名を `$` で連結し、Namespace に対応する SQL データベース名として使用します。例えば、`team/project/events.lance` はデータベース `team$project` のテーブル `events` に対応します。SQL ではデータベース名をバッククォートで囲みます。

```sql
SHOW DATABASES FROM lance_data;
SHOW TABLES FROM lance_data.`team$project`;
SELECT * FROM lance_data.`team$project`.events LIMIT 10;
```

StarRocks は各ディレクトリ名を UTF-8 でパーセントエンコードし、ASCII 英数字と `-._~` はそのまま保持します。そのため、`team$project` という名前の単一のディレクトリはデータベース `team%24project` に対応します。`SHOW DATABASES` が返す名前を使用してください。

Namespace の検出時、Connector はディレクトリへのシンボリックリンクをスキップし、`.lance` データセットの内部は探索しません。エンコード後のデータベース名は最大 256 文字です。上限を超えた場合、Namespace 名が大文字と小文字の違いだけで区別される場合、またはルートデータベースの別名と競合する場合はエラーになります。

## Lance Namespace REST Catalog の使用

信頼できる Lance Namespace サービスの HTTP または HTTPS ベース URI を `lance.rest.uri` に指定します。オプションの `lance.rest.token` には `Bearer ` プレフィックスを除いたトークンを指定します。トークンの使用には HTTPS が必要です。FE はこのトークンを Namespace サービスへのリクエストにのみ使用します。FE とワーカーノードには別途ストレージへのアクセスを設定してください。

```sql
CREATE EXTERNAL CATALOG lance_rest
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "rest",
    "lance.rest.uri" = "https://namespace.example.org",
    "lance.rest.token" = "<bearer-token>",
    "lance.namespace.root" = "tenant",
    "lance.catalog.warehouse" = "s3://example-bucket/datasets/",
    "aws.s3.use_aws_sdk_default_behavior" = "true"
);

SHOW DATABASES FROM lance_rest;
SHOW TABLES FROM lance_rest.`team$project`;
SELECT * FROM lance_rest.`team$project`.events LIMIT 10;
```

`lance.namespace.root` で起点となる Namespace を指定し、階層を `$` で区切ります。省略するとサービスのルートが使用されます。この例では `tenant/team/project` は SQL データベース `team$project` に対応します。ルートデータベースの別名と検出上限は選択した Namespace を基準に適用されます。REST の区切り文字 `$` を含む名前はサポートされません。

サービスは Namespace 一覧、テーブル一覧、およびテーブルの詳細情報を提供する必要があります。データセットは `lance.catalog.warehouse` の配下に配置します。宣言のみのテーブル、サービスがバージョンを管理するテーブル、ストレージオプションを含む応答は拒否されます。サービスがバージョンを返した場合はそのバージョンを使用し、省略した場合はスキーマの読み取り時にバージョンを固定します。`FOR VERSION AS OF` と `lance.fe.snapshot_cache.enabled` は Directory Catalog でのみサポートされます。

## Azure Data Lake Storage Gen2

ストレージアカウントを含むデータセット URI と、データセットファイルの読み取りおよび一覧表示権限を持つ SAS トークンを使用します。

```sql
CREATE EXTERNAL CATALOG lance_azure
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "directory",
    "lance.catalog.warehouse" = "abfss://data@exampleaccount.dfs.core.windows.net/datasets/",
    "lance.namespace.root_database" = "datasets",
    "azure.adls2.storage_account" = "exampleaccount",
    "azure.adls2.sas_token" = "<sas-token>"
);

SELECT id, count(*)
FROM lance_azure.datasets.events
GROUP BY id;
```

Azure 共有キー、標準の ADLS2 マネージド ID、ADLS2 サービスプリンシパルの認証情報もサポートされます。FE と BE の両方のホストからストレージにアクセスできる必要があります。マネージド ID を使用する場合は、両方のホストで利用可能にしてください。サービスプリンシパル認証では、現在 Azure パブリッククラウドのログイン機関が必要です。ワークロード ID のトークンファイル、カスタム Azure ストレージエンドポイント、Catalog の認証情報を使用するアカウント指定のない `az://` URI はサポートされません。サポートされない構成や一致しない構成は、Catalog の認証情報を黙って破棄するのではなくエラーになります。

SAS トークンと一時的な S3 認証情報は静的な Catalog 構成です。Connector はリモートの認証情報サービスから取得したり更新したりしません。新しいクエリを開始する前に、期限が近い認証情報を置き換えてください。SQL 述語やデータセット URI のクエリ文字列に認証情報を含めないでください。

## クエリの動作と制限

- Warehouse に複数の Lance データセットを配置すると、結合、集計、フィルター、射影を使用してクエリできます。スキーマはテーブルの解決時に読み取られるため、Catalog のプロパティで管理する必要はありません。
- 各テーブルスキャンは、データセットのすべての Fragment を含む単一の Scan Range を使用します。Fragment 単位の並列スキャンと Lance への述語プッシュダウンは未実装です。StarRocks がデコード後の行に対して SQL 述語を評価します。
- 列プルーニングでは、射影列と述語に必要な列を読み取ります。
- `enable_count_star_optimization` が有効な場合、フィルターやグループ化がなく、列の値を必要としない `COUNT(*)` と `COUNT(1)` のスキャンでは、Lance の空の射影を使用します。行数はスキャナーから取得し、削除済みの行を除外します。Manifest の合計行数では置き換えません。`COUNT(nullable_column)` や、述語、Runtime Filter、その他の式で列の値が必要なスキャンでは、通常どおりデータ列を読み取ります。空の射影でも、ストレージ I/O がゼロになるとは限りません。
- Arrow の Large String と Large Binary がサポートされ、型はデータセットのスキーマから推論されます。符号なし整数はオーバーフローしないように拡張されます。対応は `uint8` → `SMALLINT`、`uint16` → `INT`、`uint32` → `BIGINT`、`uint64` → `DECIMAL(20,0)` です。
- `enable_decimal_v3=false` の場合、decimal スキーマは DecimalV2 の範囲（整数部 18 桁、小数部 9 桁まで）に収まる必要があります。`uint64` を含む、この範囲を超えるスキーマはスキャン前に拒否されます。値の全範囲を保持するには DecimalV3 を使用してください。
- 読み取り処理はスカラー値、日付、タイムスタンプ、リスト、構造体をサポートします。日付とタイムスタンプは、Unix エポック以前の小数値を含めて UTC セマンティクスを保持します。サポートされないスキーマ変換は行を破棄せず、クエリを失敗させます。
- Catalog は読み取り専用です。ローカルファイル URI は、FE とスキャンを実行する BE の両方で同じパスからアクセスできる必要があります。

自己結合を含め、同一クエリ内で同じテーブルを参照する場合は一貫したデータセットのバージョンを使用します。そのバージョンが利用できなくなると、クエリは失敗します。デフォルトでは後続のクエリで新しいバージョンを検出します。

### FE で Directory のスナップショットを再利用する

カタログプロパティ `lance.fe.snapshot_cache.enabled` を `true` にすると、スキーマ、場所、バージョンをクエリ間で再利用できます。デフォルトは無効です。テーブル一覧はクエリごとに取得します。キャッシュは FE とカタログごとに独立しています。

`lance.fe.snapshot_cache.refresh_interval_sec`（デフォルト 60 秒）を過ぎた後の読み取りでは、既存のバージョンを返しながら非同期更新を開始します。`lance.fe.snapshot_cache.ttl_sec`（デフォルト 600 秒）を過ぎると再読み込みが必要です。TTL は更新間隔より長く、バージョンの保持期間より短くしてください。推定容量の上限は `lance.fe.snapshot_cache.max_bytes`（デフォルト 268435456 バイト）です。

`REFRESH EXTERNAL TABLE lance_data.datasets.vectors` は後続のクエリのためにテーブル全体を更新します。実行中のクエリは元のバージョンを保持します。キャッシュの有効期間中は、同じ場所にデータセットを再作成しないでください。

## インデックスの確認

`SHOW INDEX` で Lance データセットの論理インデックスを確認できます。

```sql
SHOW INDEX FROM lance_data.datasets.vectors;
```

各行に論理インデックスの名前、列、種類が表示されます。`Comment` 列には物理セグメント数が表示されます。ユーザーインデックスがない場合、結果は空になります。クエリでインデックスが実際に使用されるかどうかは実行計画で確認してください。

## バージョンまたはタグを指定した読み取り

`FOR VERSION AS OF` で正の整数のバージョン番号、または大文字と小文字を区別するタグを指定します。StarRocks は選択したスナップショットからスキーマとデータを読み取ります。次の例では、バージョン 3 とタグ `stable` が指すバージョンをそれぞれ読み取ります。

```sql
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 3;
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'stable';
```

同一クエリ内でバージョンを指定せずに同じテーブルを参照すると、同じ最新スナップショットを使用します。各タグはクエリごとに 1 回だけ解決されます。同じテーブルの異なるバージョンを結合できます。タグやバージョンが存在しない場合、クエリは失敗します。タイムスタンプやバージョン範囲の指定はサポートされていません。

### 名前付きブランチの読み取り

`FOR VERSION AS OF 'branch:dev'` を使用すると、`dev` ブランチの最新スナップショットを読み取れます。`@3` を追加すると、そのブランチのバージョン 3 を読み取れます。テーブル名とアクセス権限は変わりません。

```sql
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'branch:dev';
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'branch:dev@3';
```

ブランチ名は大文字と小文字を区別します。Lance のタグ名に `:` は使用できず、ブランチ名に `@` は使用できません。ブランチやバージョンが存在しない場合、クエリは失敗します。ブランチごとにバージョン履歴が独立しているため、異なるブランチの同じバージョン番号が異なるデータを指すことがあります。

## STRUCT のフィールドのプルーニング

`profile` が NULL を許容しない `STRUCT` で、複合型のプルーニングが有効な場合、次のクエリでは Lance に `profile.city` と `profile.age` のみを要求します。フィルターは StarRocks で評価します。

```sql
EXPLAIN VERBOSE
SELECT p.profile.city
FROM lance_data.datasets.profiles AS p
WHERE p.profile.age >= 18;
```

スキャン計画の `Pruned type` で、オプティマイザーが保持したフィールドを確認できます。読み取り時のプルーニングは NULL を許容しない構造体の直下のフィールドが対象です。NULL と配列の境界を保持するため、NULL を許容する構造体、配列、および選択された複合型の子フィールドは全体を読み取ります。

## デプロイ

Lance は**デフォルトで無効**です。サポート対象の Linux ホストで、Lance を有効にした FE と BE/CN パッケージをビルドしてデプロイしてください。

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

Linux 上でカスタムの依存パッケージを使用する場合は、`StarRocksLance_ROOT` を設定します。`--without-connector-lance` で Lance を無効にできます。インストールの詳細は、ソースツリーの `thirdparty/README.md` を参照してください。
