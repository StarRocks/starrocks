---
sidebar_position: 70
displayed_sidebar: docs
description: "StarRocks v3.0 以降の JDBC catalog で、JDBC データソースからデータをインジェストせずにクエリおよび変換ロード。"
toc_max_heading_level: 4
products: [oss, enterprise, cloud, anywhere]
---

import Beta from '../../_assets/commonMarkdown/_beta.mdx'

# JDBC catalog

<Beta />

StarRocks は v3.0 以降で JDBC catalog をサポートしています。

JDBC catalog は、データを取り込むことなく、JDBC を通じてアクセスされるデータソースからデータをクエリすることを可能にする一種の external catalog です。

また、JDBC catalog を使用して、JDBC データソースからデータを直接変換してロードすることもできます。[INSERT INTO](../../sql-reference/sql-statements/loading_unloading/INSERT.md) を使用します。

JDBC catalog は v3.0 から MySQL と PostgreSQL を、v3.2.9 と v3.3.1 から Oracle と SQLServer を、v3.3.0 から ClickHouse (実験的) をサポートしています。さらに、JDBC catalog は DM (達夢/Dameng) もサポートしています。

## 前提条件

- StarRocks クラスター内の FEs と BEs または CNs が、`driver_url` パラメーターで指定されたダウンロード URL から JDBC ドライバーをダウンロードできること。
- 各 BE または CN ノードの **$BE_HOME/bin/start_be.sh** ファイル内の `JAVA_HOME` が、JRE 環境のパスではなく JDK 環境のパスとして適切に設定されていること。例えば、`export JAVA_HOME = <JDK_absolute_path>` と設定できます。この設定をスクリプトの先頭に追加し、BE または CN を再起動して設定を有効にする必要があります。

## JDBC catalog の作成

### 構文

```SQL
CREATE EXTERNAL CATALOG <catalog_name>
[COMMENT <comment>]
PROPERTIES ("key"="value", ...)
```

### パラメーター

#### `catalog_name`

JDBC catalog の名前。命名規則は以下の通りです：

- 名前には文字、数字 (0-9)、アンダースコア (_) を含めることができます。文字で始める必要があります。
- 名前は大文字と小文字を区別し、長さは 1023 文字を超えることはできません。

#### `comment`

JDBC catalog の説明。このパラメーターはオプションです。

#### `PROPERTIES`

JDBC catalog のプロパティ。`PROPERTIES` には以下のパラメーターを含める必要があります：

| **Parameter**     | **Description**                                                     |
| ----------------- | ------------------------------------------------------------ |
| type              | リソースのタイプ。値を `jdbc` に設定します。           |
| user              | ターゲットデータベースに接続するために使用されるユーザー名。 |
| password          | ターゲットデータベースに接続するために使用されるパスワード。 |
| jdbc_uri          | JDBC ドライバーがターゲットデータベースに接続するために使用する URI。MySQL の場合、URI は `"jdbc:mysql://ip:port"` 形式です。PostgreSQL の場合、URI は `"jdbc:postgresql://ip:port/db_name"` 形式です。詳細は [PostgreSQL](https://jdbc.postgresql.org/documentation/head/connect.html) を参照してください。PostgreSQL の場合、SSL は `sslmode` で指定してください（例: `sslmode=require`）。`sslmode` を指定しない場合、FE が使用する PostgreSQL JDBC ドライバーは `ssl` に `true` または `false` しか受け付けず、それ以外の値（`ssl=prefer` など）を指定すると `Invalid ssl value` エラーで接続に失敗します。 |
| driver_url        | JDBC ドライバー JAR パッケージのダウンロード URL。HTTP URL またはファイル URL がサポートされます。例えば、`https://repo1.maven.org/maven2/org/postgresql/postgresql/42.3.3/postgresql-42.3.3.jar` や `file:///home/disk1/postgresql-42.3.3.jar` です。<br />**注意**<br />JDBC ドライバーを FE と BE または CN ノードの同じパスに配置し、`driver_url` をそのパスに設定することもできます。この場合、`file:///<path>/to/the/driver` 形式でなければなりません。 |
| driver_class      | JDBC ドライバーのクラス名。一般的なデータベースエンジンの JDBC ドライバークラス名は以下の通りです：<ul><li>MySQL: `com.mysql.jdbc.Driver` (MySQL v5.x およびそれ以前) および `com.mysql.cj.jdbc.Driver` (MySQL v6.x およびそれ以降)</li><li>PostgreSQL: `org.postgresql.Driver`</li><li>Oracle: `oracle.jdbc.driver.OracleDriver`</li><li>DM (達夢): `dm.jdbc.driver.DmDriver`</li></ul> |
| schema_resolver   | (オプション) 使用するスキーマリゾルバーを明示的に指定します。有効な値：`postgresql`、`mysql`、`oracle`、`sqlserver`、`clickhouse`、`dameng`。ドライバークラス名から自動検出できない非標準の JDBC ドライバーを使用する場合にこのパラメーターを使用します。指定しない場合、StarRocks は `driver_class` パラメーターに基づいて適切なリゾルバーを自動検出します。このパラメーターは v4.2 以降でサポートされています。 |

#### オプションの Oracle プロパティ

`driver_class` が Oracle に設定されている場合、以下のオプションのプロパティを設定できます：

| **パラメータ**                  | **デフォルト** | **説明**                                                                                                      |
| ------------------------------ | ----------- | ------------------------------------------------------------------------------------------------------------- |
| oracle.number.default-scale    | 6           | Oracle の `NUMBER` メタデータに明示的な精度とスケールが指定されていない場合に設定します。有効な範囲：`0`～`38`。             |
| oracle.temporal.to-datetime    | false       | Oracle の `DATE`、`TIMESTAMP`、および `TIMESTAMP WITH LOCAL TIME ZONE` のマッピングを制御します。この設定が `true` に設定されている場合、これらのデータ型は StarRocks の `DATETIME` 型にマッピングされます。そうでない場合、`DATE` は `DATE` のままとなり、`TIMESTAMP` および `TIMESTAMP WITH LOCAL TIME ZONE` は `VARCHAR(64)` にマッピングされます。 |
| oracle.timestamptz.to-datetime | false       | Oracle の `TIMESTAMP WITH TIME ZONE` のマッピングを制御します。`true` に設定されている場合、StarRocksの `DATETIME` 型にマッピングされます。それ以外の場合は、 `VARCHAR(64)` にマッピングされます。 |

#### オプションの DM プロパティ

`driver_class` が DM (達夢/Dameng) に設定されている場合、以下のオプションプロパティを設定できます：

| **パラメーター**                  | **デフォルト** | **説明**                                                                                                  |
| -------------------------------- | ------------- | --------------------------------------------------------------------------------------------------------- |
| dameng.number.default-scale      | 6             | DM の `NUMBER`/`DECIMAL` カラムが精度とスケールなしで宣言されている場合に使用されるデフォルトのスケール。有効範囲：`0`～`38`。 |
| dameng.timestamptz.to-datetime   | false         | DM の `TIMESTAMP WITH TIME ZONE` のマッピングを制御します。`true` に設定すると StarRocks の `DATETIME` 型（タイムゾーンオフセットは無視）にマッピングされ、それ以外の場合は `VARCHAR(64)` にマッピングされます。 |

**タイプマッピング**: DM の `DATE` は StarRocks の `DATE` 型に、`TIME` は `TIME` に、`TIMESTAMP` は `DATETIME` に、`INTERVAL`/`TIME WITH TIME ZONE` は `VARCHAR(64)` にマッピングされます。

#### オプションの行数キャッシュプロパティ

StarRocks は JDBC データソースのテーブルごとの行数をキャッシュし、クエリプランニング時のブロッキングを回避します。これらのプロパティを使用して、カタログごとにキャッシュの動作を調整できます。設定しない場合は、グローバル FE 設定値が使用されます。

| **パラメータ**                       | **デフォルト** | **説明**                                                                                                              |
| ----------------------------------- | ------------ | --------------------------------------------------------------------------------------------------------------------- |
| jdbc_row_count_cache_refresh_sec    | 600          | バックグラウンド更新間隔（秒）。この間隔を過ぎると、古いキャッシュ値を即座に返しながらバックグラウンドで非同期に再読み込みします。 |
| jdbc_row_count_cache_expire_sec     | 1200         | 強制削除 TTL（秒）。この期間内にアクセスされなかったキャッシュエントリは削除されます。`jdbc_row_count_cache_refresh_sec` より大きい値を設定してください。 |
| jdbc_row_count_cache_max_size       | 10000        | このカタログの行数キャッシュの最大テーブルエントリ数。                                                                    |

> **注意**
>
> FEs は JDBC catalog 作成時に JDBC ドライバー JAR パッケージをダウンロードし、BEs または CNs は最初のクエリ時に JDBC ドライバー JAR パッケージをダウンロードします。ダウンロードにかかる時間はネットワークの状況によって異なります。

### 例

以下の例では、5 つの異なる JDBC catalog を作成します。

```SQL
-- PostgresSQL
CREATE EXTERNAL CATALOG jdbc0
PROPERTIES
(
    "type"="jdbc", 
    "user"="postgres",
    "password"="changeme",
    "jdbc_uri"="jdbc:postgresql://127.0.0.1:5432/jdbc_test",
    "driver_url"="https://repo1.maven.org/maven2/org/postgresql/postgresql/42.3.3/postgresql-42.3.3.jar",
    "driver_class"="org.postgresql.Driver"
);
-- MySQL
CREATE EXTERNAL CATALOG jdbc1
PROPERTIES
(
    "type"="jdbc",
    "user"="root",
    "password"="changeme",
    "jdbc_uri"="jdbc:mysql://127.0.0.1:3306",
    "driver_url"="https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.28/mysql-connector-java-8.0.28.jar",
    "driver_class"="com.mysql.cj.jdbc.Driver"
);
-- Oracle
CREATE EXTERNAL CATALOG jdbc2
PROPERTIES
(
    "type"="jdbc",
    "user"="root",
    "password"="changeme",
    "jdbc_uri"="jdbc:oracle:thin:@127.0.0.1:1521:ORCL",
    "driver_url"="https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc10/19.18.0.0/ojdbc10-19.18.0.0.jar",
    "driver_class"="oracle.jdbc.driver.OracleDriver"
);
-- Oracle (with Oracle-specific optional properties)
CREATE EXTERNAL CATALOG jdbc2_ext
PROPERTIES
(
    "type"="jdbc",
    "user"="root",
    "password"="changeme",
    "jdbc_uri"="jdbc:oracle:thin:@127.0.0.1:1521/ORCLPDB1",
    "driver_url"="https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc10/19.18.0.0/ojdbc10-19.18.0.0.jar",
    "driver_class"="oracle.jdbc.driver.OracleDriver",
    "oracle.number.default-scale"="6",
    "oracle.temporal.to-datetime"="true",
    "oracle.timestamptz.to-datetime"="true"
);
-- SQL Server
CREATE EXTERNAL CATALOG jdbc3
PROPERTIES
(
    "type"="jdbc",
    "user"="root",
    "password"="changeme",
    "jdbc_uri"="jdbc:sqlserver://127.0.0.1:1433;databaseName=MyDatabase;",
    "driver_url"="https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar",
    "driver_class"="com.microsoft.sqlserver.jdbc.SQLServerDriver"
);
-- ClickHouse
CREATE EXTERNAL CATALOG jdbc4
PROPERTIES
(
    "type"="jdbc",
    "user"="default",
    "jdbc_uri"="jdbc:clickhouse://127.0.0.1:8443",
    "driver_url"="https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.4.6/clickhouse-jdbc-0.4.6.jar",
    "driver_class"="com.clickhouse.jdbc.ClickHouseDriver"
);
-- DM (達夢/Dameng)
CREATE EXTERNAL CATALOG jdbc6
PROPERTIES
(
    "type"="jdbc",
    "user"="SYSDBA",
    "password"="changeme",
    "jdbc_uri"="jdbc:dm://127.0.0.1:5236",
    "driver_url"="https://repo1.maven.org/maven2/com/dameng/DmJdbcDriver18/8.1.3.140/DmJdbcDriver18-8.1.3.140.jar",
    "driver_class"="dm.jdbc.driver.DmDriver"
);
-- DM (DM 固有のオプションプロパティ付き)
CREATE EXTERNAL CATALOG jdbc6_ext
PROPERTIES
(
    "type"="jdbc",
    "user"="SYSDBA",
    "password"="changeme",
    "jdbc_uri"="jdbc:dm://127.0.0.1:5236",
    "driver_url"="https://repo1.maven.org/maven2/com/dameng/DmJdbcDriver18/8.1.3.140/DmJdbcDriver18-8.1.3.140.jar",
    "driver_class"="dm.jdbc.driver.DmDriver",
    "dameng.number.default-scale"="6",
    "dameng.timestamptz.to-datetime"="false"
);
-- 非標準ドライバーに schema_resolver を使用
CREATE EXTERNAL CATALOG jdbc5
PROPERTIES
(
    "type"="jdbc",
    "user"="postgres",
    "password"="changeme",
    "jdbc_uri"="jdbc:postgresql://127.0.0.1:5432/mydb",
    "driver_url"="file:///path/to/custom-postgresql-driver.jar",
    "driver_class"="com.custom.PostgresDriver",
    "schema_resolver"="postgresql"
);
```

## JDBC catalog の表示

現在の StarRocks クラスター内のすべての catalog をクエリするには、[SHOW CATALOGS](../../sql-reference/sql-statements/Catalog/SHOW_CATALOGS.md) を使用します。

```SQL
SHOW CATALOGS;
```

また、external catalog の作成ステートメントをクエリするには、[SHOW CREATE CATALOG](../../sql-reference/sql-statements/Catalog/SHOW_CREATE_CATALOG.md) を使用します。以下の例では、`jdbc0` という名前の JDBC catalog の作成ステートメントをクエリします。

```SQL
SHOW CREATE CATALOG jdbc0;
```

## JDBC catalog の削除

JDBC catalog を削除するには、[DROP CATALOG](../../sql-reference/sql-statements/Catalog/DROP_CATALOG.md) を使用します。

以下の例では、`jdbc0` という名前の JDBC catalog を削除します。

```SQL
DROP Catalog jdbc0;
```

## JDBC catalog のテーブルをクエリする

1. JDBC 互換クラスター内のデータベースを表示するには、[SHOW DATABASES](../../sql-reference/sql-statements/Database/SHOW_DATABASES.md) を使用します。

   ```SQL
   SHOW DATABASES FROM <catalog_name>;
   ```

2. 現在のセッションで目的の catalog に切り替えるには、[SET CATALOG](../../sql-reference/sql-statements/Catalog/SET_CATALOG.md) を使用します。

    ```SQL
    SET CATALOG <catalog_name>;
    ```

    次に、現在のセッションでアクティブなデータベースを指定するには、[USE](../../sql-reference/sql-statements/Database/USE.md) を使用します。

    ```SQL
    USE <db_name>;
    ```

    または、目的の catalog 内でアクティブなデータベースを直接指定するには、[USE](../../sql-reference/sql-statements/Database/USE.md) を使用します。

    ```SQL
    USE <catalog_name>.<db_name>;
    ```

3. 指定されたデータベース内の目的のテーブルをクエリするには、[SELECT](../../sql-reference/sql-statements/table_bucket_part_index/SELECT/SELECT.md) を使用します。

   ```SQL
   SELECT * FROM <table_name>;
   ```

## ネイティブ SQL で JDBC データをクエリする

v4.1 以降、StarRocks は [`native_query`](../../sql-reference/sql-functions/table-functions/native_query.md) テーブル関数を使用して、データベースネイティブの `SELECT` 文で JDBC データをクエリできます。

ソースデータベース側の Join、事前にフィルタリングしたサブクエリ、またはベンダー固有の SQL 構文など、単一の external table クエリでは表現できない SQL をソースデータベースで実行する必要がある場合に `native_query` を使用できます。StarRocks はパススルークエリの結果を通常のリレーションとして公開するため、StarRocks 側でさらにフィルター、Join、集計、射影を適用できます。

構文、制限事項、例については、[`native_query`](../../sql-reference/sql-functions/table-functions/native_query.md) を参照してください。

## FAQ

「Malformed database URL, failed to parse the main URL sections」というエラーが発生した場合はどうすればよいですか？

このようなエラーが発生した場合、`jdbc_uri` に渡した URI が無効です。渡した URI を確認し、有効であることを確認してください。詳細については、このトピックの「[PROPERTIES](#properties)」セクションのパラメーター説明を参照してください。
