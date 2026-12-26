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

既存の Lance データセットを含むディレクトリを Warehouse として指定し、Directory Catalog を構成します。Connector は Warehouse 直下のデータセットを検出し、列の null 許容属性を含むスキーマを Lance 形式から読み取ります。例えば、次の Warehouse 内の `vectors.lance` はテーブル `vectors` に対応します。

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
| `lance.catalog.type` | Catalog の実装。デフォルトは `directory` です。`rest` は将来の対応用に予約されており、現在は拒否されます。 |
| `lance.catalog.warehouse` | 必須。Lance データセットを含むローカル絶対パスまたはオブジェクトストレージ URI。 |
| `lance.namespace.root_database` | Warehouse のルートに対応する SQL データベース名。デフォルトは `default` です。サブディレクトリではなくエイリアスです。 |

`table.<name>.uri`、`table.<name>.schema`、従来の `database` プロパティはサポートされません。この Directory 実装では、ネストされた Namespace は公開されません。Connector は既存のデータセットを一覧表示し、Namespace Manifest の作成や更新は行いません。

一時的な S3 認証情報を使用する場合は、`aws.s3.session_token` も設定します。S3 互換エンドポイントには `aws.s3.endpoint`、`aws.s3.enable_path_style_access`、`aws.s3.enable_ssl` を使用します。

FE と BE の両方でネイティブ認証情報チェーンを使用するには、`aws.s3.use_aws_sdk_default_behavior = true` を設定します。Catalog に明示的に設定する STS ロール引き受け、`aws.s3.use_instance_profile`、`aws.s3.use_web_identity_token_file` はサポートされず、明示的なエラーになります。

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
- 各テーブルスキャンは、データセットのすべての Fragment を含む単一の Scan Range を使用します。
- 列プルーニングでは、射影列と述語に必要な列を読み取ります。`COUNT(*)` は、スカラー列がある場合にそのうちの 1 列を保持します。
- Arrow の Large String と Large Binary がサポートされ、型はデータセットのスキーマから推論されます。符号なし整数はオーバーフローしないように拡張されます。対応は `uint8` → `SMALLINT`、`uint16` → `INT`、`uint32` → `BIGINT`、`uint64` → `DECIMAL(20,0)` です。
- `enable_decimal_v3=false` の場合、decimal スキーマは DecimalV2 の範囲（整数部 18 桁、小数部 9 桁まで）に収まる必要があります。`uint64` を含む、この範囲を超えるスキーマはスキャン前に拒否されます。値の全範囲を保持するには DecimalV3 を使用してください。
- 読み取り処理はスカラー値、日付、タイムスタンプ、リストをサポートします。日付とタイムスタンプは、Unix エポック以前の小数値を含めて UTC セマンティクスを保持します。サポートされないスキーマ変換は行を破棄せず、クエリを失敗させます。
- Catalog は読み取り専用です。ローカルファイル URI は、FE とスキャンを実行する BE の両方で同じパスからアクセスできる必要があります。

自己結合を含め、同一クエリ内で同じテーブルを参照する場合は一貫したデータセットのバージョンを使用します。そのバージョンが利用できなくなると、クエリは失敗します。後続のクエリでは新しいバージョンを検出します。

### 述語のプッシュダウン

データセットのバージョンが固定されている場合、StarRocks はデコード前の行の絞り込みを Lance に要求できます。たとえば、`WHERE id > 10 AND label LIKE 'a%'` で `id` が `INT` 型の場合、Lance は `id > 10` を適用できます。StarRocks は `LIMIT` を適用する前に、返された行に対して両方の条件を再評価します。

対象となるのは、最上位のスカラー列に対する `IS NULL` と `IS NOT NULL`、同じ型のブール定数または整数定数との比較、およびこれらの定数を最大 256 個含む `IN` と `NOT IN` です。型を拡張した符号なし整数フィールドにも対応するため、`SMALLINT`、`INT`、`BIGINT` の定数の範囲は、それぞれ 0–255、0–65535、0–4294967295 です。文字列比較などの他の式は StarRocks が評価します。

FE がフィルターを送信すると、`EXPLAIN VERBOSE` に `LANCE FILTER: requested` と表示されます。ネイティブの絞り込みには StarRocksLance 0.1.4 が必要です。0.1.2 では、BE がデコード後に述語全体を評価します。

### 結合時のランタイムフィルター

`enable_join_runtime_filter_push_down` が有効な場合、BE はバージョンを固定した Lance スキャンを開くときに、すでに利用可能な結合フィルターと FE の述語を組み合わせます。フィルターの到着を待つことはありません。スキャンに行数制限がプッシュダウンされている場合は、この最適化をスキップします。

ブール列と整数列の小さな値集合は、正確な値がわかる場合に `IN` 条件に変換できます。ブロードキャスト結合とレプリケーション結合では、完全なビットセットから値を取得できます。Bloom Filter からは整数の上下限のみを使用します。上記の定数の範囲も適用されます。ネイティブ Reader が条件を適用できない場合も、StarRocks は元の述語と結合フィルターを評価します。

## デプロイ

Lance は**デフォルトで無効**です。サポート対象の Linux ホストで、Lance を有効にした FE と BE/CN パッケージをビルドしてデプロイしてください。

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

Linux 上でカスタムの依存パッケージを使用する場合は、`StarRocksLance_ROOT` を設定します。`--without-connector-lance` で Lance を無効にできます。インストールの詳細は、ソースツリーの `thirdparty/README.md` を参照してください。
