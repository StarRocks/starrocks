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
- FE は、選択したデータセットバージョンの Fragment ごとに 1 つの Scan Range を作成します。StarRocks はこれらを利用可能な BE または CN に分散します。Fragment が 1 つの場合は 1 ノードでスキャンし、空のデータセットでは Scan Range を作成しません。
- `EXPLAIN` の `Lance fragments` で Fragment 数を確認し、クエリプロファイルで実際にデータを読み取ったノードを確認できます。テーブルスキャンに使用するノード数の上限は Fragment 数です。
- StarRocks はデコード後の行に対して SQL 述語を評価します。Lance への述語プッシュダウンはサポートされていません。
- 列プルーニングでは、射影列と述語に必要な列を読み取ります。`COUNT(*)` は、スカラー列がある場合にそのうちの 1 列を保持します。
- Arrow の Large String と Large Binary がサポートされ、型はデータセットのスキーマから推論されます。符号なし整数はオーバーフローしないように拡張されます。対応は `uint8` → `SMALLINT`、`uint16` → `INT`、`uint32` → `BIGINT`、`uint64` → `DECIMAL(20,0)` です。
- `enable_decimal_v3=false` の場合、decimal スキーマは DecimalV2 の範囲（整数部 18 桁、小数部 9 桁まで）に収まる必要があります。`uint64` を含む、この範囲を超えるスキーマはスキャン前に拒否されます。値の全範囲を保持するには DecimalV3 を使用してください。
- 読み取り処理はスカラー値、日付、タイムスタンプ、リストをサポートします。日付とタイムスタンプは、Unix エポック以前の小数値を含めて UTC セマンティクスを保持します。サポートされないスキーマ変換は行を破棄せず、クエリを失敗させます。
- Catalog は読み取り専用です。ローカルファイル URI を使用する場合、FE とスキャンに参加できるすべての BE または CN が同じパスで同じファイルにアクセスできる必要があります。

自己結合を含め、同一クエリ内で同じテーブルを参照する場合は一貫したデータセットのバージョンを使用します。そのバージョンが利用できなくなると、クエリは失敗します。後続のクエリでは新しいバージョンを検出します。

### テーブル統計情報の収集

StarRocks は統計情報を収集するときに Lance テーブルを非パーティションテーブルとして扱います。次の例では、結合に使用する列の統計情報を収集します。

```sql
ANALYZE TABLE lance_data.datasets.vectors(id);
```

オプティマイザは収集した列統計情報を結合のコスト推定に使用できます。メタデータから行数を推定する場合、クエリに固定したバージョンの各フラグメントについて、削除済みの行を除いた行数を合計します。行数が不明な場合はデフォルトの推定値を使用します。同じテーブルの各バージョンで列統計情報を共有するため、データが大きく変化した後は `ANALYZE TABLE` を再実行してください。

### LIMIT でスキャン量を削減する

```sql
EXPLAIN SELECT id FROM lance_data.datasets.vectors LIMIT 10;
```

フィルターのないスキャンでは、固定バージョンのマニフェストから先頭のフラグメントに十分な有効行があると確認できる場合、StarRocks は残りのフラグメントをスキップできます。この場合、`EXPLAIN` に `Lance fragments after limit` が表示されます。削除行数が不明な場合や、述語または実行時フィルターがある場合、この削減は行われません。

StarRocksLance 0.1.5 では、フィルターのないリーダーはスキャンの上限に達すると読み取りを停止できます。プロファイルの `LanceReaderLimitsApplied` はこの最適化を使用したリーダーの数です。StarRocks は全ワーカーの結果に最終的な SQL の行数制限を適用します。

## デプロイ

アップグレード時には、すべての BE と CN のネイティブリーダーを更新してから FE を更新してください。旧バージョンのリーダーは Fragment 単位の Scan Range を拒否します。新バージョンのリーダーは、旧バージョンの FE が送信するデータセット全体のスキャンも処理できます。

Lance は**デフォルトで無効**です。サポート対象の Linux ホストで、Lance を有効にした FE と BE/CN パッケージをビルドしてデプロイしてください。

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

Linux 上でカスタムの依存パッケージを使用する場合は、`StarRocksLance_ROOT` を設定します。`--without-connector-lance` で Lance を無効にできます。インストールの詳細は、ソースツリーの `thirdparty/README.md` を参照してください。
