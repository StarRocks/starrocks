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

## ベクトルインデックスの検索

近似スコアを唯一のソートキーとし、取得する行数を指定します。次の例では、NULL を許容しない 2 次元の `ARRAY<FLOAT>` 列に作成済みの L2 インデックスを使用します。

```sql
SELECT id, approx_l2_distance(embedding, [1.0, 2.0]) AS score
FROM lance_data.datasets.vectors
ORDER BY score ASC LIMIT 10;
```

コサインまたは内積のインデックスには、それぞれ `approx_cosine_similarity` または `approx_inner_product` を降順で使用します。クエリベクトルには、インデックスのベクトルと次元が一致する定数を指定します。

`EXPLAIN` に `Lance ANN` が表示される場合、各 Scan Range は 1 つのインデックスセグメントから最大 `LIMIT + OFFSET` 件の候補を取得します。StarRocks は候補のスコアを再計算し、全体のソート、オフセット、行数制限を適用します。結果は近似値で、並列度はセグメント数によって決まります。

この最適化には、一致するインデックスが 1 つだけ存在し、そのセグメントが選択したバージョンの全 Fragment を重複なくカバーする必要があります。フィルター、複数のソートキー、NULL を許容するベクトル列、またはインデックスの未適用部分がある場合は通常のスキャンを使用します。FE を更新する前に、すべてのワーカーのネイティブリーダーをベクトル検索対応版に更新してください。

### VECTOR_SEARCH の使用

`VECTOR_SEARCH` は、元のテーブルの全列と計算された `_score` 列を返します。検索対象は `_score` という列を持たない Lance テーブルに限られます。表示順は外側の `ORDER BY` で指定します。

```sql
SELECT v.id, v._score
FROM VECTOR_SEARCH(
    table => 'lance_data.datasets.vectors',
    vector_column => 'embedding',
    query_vector => [1.0, 2.0],
    metric => 'l2',
    top_k => 10,
    offset => 5,
    candidate_k => 40,
    options => '{"lance.nprobes":8,"lance.refine_factor":2}'
) AS v
ORDER BY v._score;
```

- `table`、`vector_column`、`query_vector`、`metric`、`top_k` は必須です。クエリベクトルには `ARRAY<FLOAT>` 列と次元数が一致する 1 ～ 4096 個の数値の配列リテラルを指定します。`l2` はユークリッド距離の二乗の昇順、`cosine` と `dot` は類似度の降順で順位を決めます。
- `offset` のデフォルトは 0 です。全体の順位から指定した行数をスキップし、最大 `top_k` 行を返します。`candidate_k` はインデックスセグメントごとの候補数の上限で、デフォルト値と最小値は `top_k + offset` です。上記の例では、各セグメントから最大 40 行を取得し、全体で 6 位から 15 位の行を返します。
- オプションの JSON 文字列 `options` はこの検索にのみ適用されます。`lance.nprobes` は探索するパーティション数、`lance.refine_factor` は SDK が再評価する候補数の倍率です。どちらも正の整数で、インデックスの使用時にのみ有効です。
- `filter => id > 100` などの述語を指定すると、**全体**の上位 `candidate_k` 行を絞り込んでから、オフセットと行数制限を適用します。除外された候補は補充されません。`prefilter => TRUE` を指定すると、通常のスキャンで絞り込んだ後に順位を決めます。外側の `WHERE` は関数が返した行に適用されます。

## デプロイ

アップグレード時には、すべての BE と CN のネイティブリーダーを更新してから FE を更新してください。旧バージョンのリーダーは Fragment 単位の Scan Range を拒否します。新バージョンのリーダーは、旧バージョンの FE が送信するデータセット全体のスキャンも処理できます。

Lance は**デフォルトで無効**です。サポート対象の Linux ホストで、Lance を有効にした FE と BE/CN パッケージをビルドしてデプロイしてください。

```bash
./thirdparty/build-thirdparty.sh -j2 lance
WITH_CONNECTOR_LANCE=ON ./build.sh --fe --be
```

Linux 上でカスタムの依存パッケージを使用する場合は、`StarRocksLance_ROOT` を設定します。`WITH_CONNECTOR_LANCE=OFF` で Lance を無効にできます。インストールの詳細は、ソースツリーの `thirdparty/README.md` を参照してください。
