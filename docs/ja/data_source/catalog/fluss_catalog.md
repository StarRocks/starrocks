---
sidebar_position: 110
displayed_sidebar: docs
description: "Fluss catalog を使用して Apache Fluss テーブルのデータをクエリします。"
products: [oss, enterprise, cloud, anywhere]
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# Fluss catalog

<Experimental />

Fluss catalog は、データを StarRocks にロードせずに Apache Fluss テーブルをクエリできる External Catalog です。

## 使用上の注意

現在のバージョンでは：

- DataLake が有効で、lake storage として Apache Paimon を使用するテーブルに対する通常のクエリは、lake snapshot とその後の Fluss ログを読み取ります（Union read）。lake snapshot がまだない場合は、DataLake が無効なテーブルと同様に Fluss のみから読み取ります。
- Fluss のみから読み取る場合、ログテーブルは保持されているログを、主キーテーブルは現在の行を読み取ります。BE は tablet server 上で各バケットの最新の KV 状態をスキャンします。各バケットは、そのスキャンを開始した時点の状態で読み取られます。lake storage が Paimon 以外の主キーテーブルは、常にこの方法で読み取られます。この方法では Fluss が現在保持しているデータのみが返されます。`table.kv.ttl` によって期限切れになった行や、自動パーティションの期限切れ（`table.auto-partition.num-retention`）によって削除されたパーティションは、lake にまだ残っていても返されません。
- DataLake が有効で、lake storage が Paimon 以外のログテーブルに対する通常のクエリは、lake に最初の snapshot ができるまで Fluss のみから読み取ります。その後は、Fluss のみの読み取りでは lake 内の行が欠けるため、クエリは失敗します。`$rt` を使用すると、lake snapshot より後の Fluss ログを読み取れます。
- `$lake` と `$rt` は、DataLake が有効なログテーブルにのみ使用できます。`$lake` と Union read には lake storage として Paimon が必要です。`$rt` は任意の lake storage で使用でき、lake snapshot を必要としません。

## Fluss catalog の作成

### 構文

```SQL
CREATE EXTERNAL CATALOG <catalog_name>
[COMMENT <comment>]
PROPERTIES
(
    "type" = "fluss",
    "bootstrap.servers" = "<fluss_bootstrap_server>",
    "fluss.option.<fluss_client_option>" = "<value>",
    "table.datalake.paimon.<paimon_option>" = "<value>"
);
```

### パラメータ

#### catalog_name

Fluss catalog の名前。命名規則は次のとおりです。

- 名前には英字、数字（0-9）、およびアンダースコア（_）を使用でき、英字で始める必要があります。
- 名前では大文字と小文字が区別され、長さは 1023 文字以下である必要があります。

#### comment

Fluss catalog の説明。このパラメータはオプションです。

#### PROPERTIES

| パラメータ | 必須 | 説明 |
| --- | --- | --- |
| `type` | はい | データソースの種類。値を `fluss` に設定します。 |
| `bootstrap.servers` | はい | StarRocks が Fluss への接続に使用するアドレス。例: `fluss-host:9123`。 |
| `fluss.option.<fluss_client_option>` | いいえ | Fluss クライアントオプション。`fluss.option.` プレフィックスを削除すると、対応する Fluss クライアント設定キーになります。たとえば、`fluss.option.client.security.protocol` は `client.security.protocol` を設定します。 |
| `table.datalake.paimon.<paimon_option>` | いいえ | StarRocks が Paimon を介して Fluss テーブルの lake storage にアクセスするためのオプション。 |

### 例

次の例では、Paimon filesystem metastore と S3 storage を使用する Fluss catalog を作成します。

```SQL
CREATE EXTERNAL CATALOG fluss_catalog
PROPERTIES
(
    "type" = "fluss",
    "bootstrap.servers" = "fluss-host:9123",

    -- オプション。Fluss クライアント認証が有効な場合に設定します。
    "fluss.option.client.security.protocol" = "SASL",
    "fluss.option.client.security.sasl.mechanism" = "PLAIN",
    "fluss.option.client.security.sasl.username" = "<fluss_user>",
    "fluss.option.client.security.sasl.password" = "<fluss_password>",

    -- Paimon lake storage.
    "table.datalake.paimon.metastore" = "filesystem",
    "table.datalake.paimon.warehouse" = "s3://bucket/path",
    "table.datalake.paimon.s3.endpoint" = "https://s3.<region>.amazonaws.com",
    "table.datalake.paimon.s3.access-key" = "<access_key>",
    "table.datalake.paimon.s3.secret-key" = "<secret_key>"

    -- Alibaba Cloud OSS を使用する場合は、上記の S3 warehouse と
    -- プロパティを次の設定に置き換えます。
    -- "table.datalake.paimon.warehouse" = "oss://<bucket>/<path>",
    -- "table.datalake.paimon.fs.oss.endpoint" = "oss-cn-hangzhou.aliyuncs.com",
    -- "table.datalake.paimon.fs.oss.accessKeyId" = "<access_key_id>",
    -- "table.datalake.paimon.fs.oss.accessKeySecret" = "<access_key_secret>"
);
```

## Fluss catalog の表示

[SHOW CATALOGS](../../sql-reference/sql-statements/Catalog/SHOW_CATALOGS.md) を使用して、現在の StarRocks クラスター内のすべての catalog を表示できます。

```SQL
SHOW CATALOGS;
```

[SHOW CREATE CATALOG](../../sql-reference/sql-statements/Catalog/SHOW_CREATE_CATALOG.md) を使用して、External Catalog の作成ステートメントを表示することもできます。

```SQL
SHOW CREATE CATALOG fluss_catalog;
```

## Fluss catalog の削除

[DROP CATALOG](../../sql-reference/sql-statements/Catalog/DROP_CATALOG.md) を使用して External Catalog を削除できます。

```SQL
DROP CATALOG fluss_catalog;
```

## Fluss テーブルのスキーマの表示

次のいずれかの構文を使用して Fluss テーブルのスキーマを表示できます。

- スキーマの表示

  ```SQL
  DESC[RIBE] <catalog_name>.<database_name>.<table_name>;
  ```

- CREATE ステートメントからスキーマと場所を表示

  ```SQL
  SHOW CREATE TABLE <catalog_name>.<database_name>.<table_name>;
  ```

## Fluss テーブルのクエリ

1. [SHOW DATABASES](../../sql-reference/sql-statements/Database/SHOW_DATABASES.md) を使用して Fluss 内のデータベースを表示します。

   ```SQL
   SHOW DATABASES FROM <catalog_name>;
   ```

2. [SET CATALOG](../../sql-reference/sql-statements/Catalog/SET_CATALOG.md) を使用して、現在のセッションを Fluss catalog に切り替えます。

   ```SQL
   SET CATALOG <catalog_name>;
   ```

   次に、[USE](../../sql-reference/sql-statements/Database/USE.md) を使用して現在のデータベースを指定します。

   ```SQL
   USE <db_name>;
   ```

   Fluss catalog 内の現在のデータベースを直接指定することもできます。

   ```SQL
   USE <catalog_name>.<db_name>;
   ```

3. [SELECT](../../sql-reference/sql-statements/table_bucket_part_index/SELECT/SELECT.md) を使用して Fluss テーブルをクエリします。

   ```SQL
   -- 通常のクエリ: lake storage が Paimon で lake snapshot がある場合は Union read（lake の履歴データと Fluss のリアルタイムデータ）。それ以外の場合は「使用上の注意」を参照してください。
   SELECT * FROM <table_name>;

   -- Lake read: lake の履歴データのみ。
   SELECT * FROM <table_name>$lake;

   -- Real-time read: lake snapshot 以降の Fluss ログ。
   SELECT * FROM <table_name>$rt;
   ```
