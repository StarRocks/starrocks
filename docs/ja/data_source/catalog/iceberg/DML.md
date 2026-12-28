---
sidebar_position: 60
displayed_sidebar: docs
description: "StarRocks Iceberg Catalog のテーブルへのデータ挿入を含む DML 操作。"
toc_max_heading_level: 5
keywords: ['iceberg', 'dml', 'insert', 'sink data', 'overwrite']
products: [oss, enterprise, cloud, anywhere]
---

# Iceberg DML 操作

このドキュメントでは、StarRocksにおけるIcebergカタログのデータ操作言語（DML）操作について説明します。これには、Icebergテーブルへのデータ挿入が含まれます。

DML操作を実行するには、適切な権限が必要です。権限の詳細については、[権限](../../../administration/user_privs/authorization/privilege_item.md)を参照してください。

---

## INSERT

Icebergテーブルにデータを挿入します。この機能はv3.1以降でサポートされています。

StarRocksの内部テーブルと同様に、Icebergテーブルに対して [INSERT](../../../administration/user_privs/authorization/privilege_item.md#table) 権限を持っている場合、 [INSERT](../../../sql-reference/sql-statements/loading_unloading/INSERT.md) ステートメントを使用して、StarRocksテーブルのデータをそのIcebergテーブルにシンクできます（現在、Parquet形式のIcebergテーブルのみがサポートされています）。

Parquet データファイルでは、StarRocks は Iceberg テーブルプロパティ `write.parquet.page-size-bytes`、`write.parquet.dict-size-bytes`、`write.parquet.row-group-size-bytes` を適用します。各値は 0 より大きく 2,147,483,647 バイト以下の整数である必要があり、無効な値の場合は書き込みが失敗します。プロパティを設定しない場合、ライターのデフォルト値（データページと辞書ページはそれぞれ 1 MiB、行グループは 128 MiB）が使用されます。これらのプロパティは位置削除ファイルには適用されません。

Parquet データファイルでは、Iceberg テーブルプロパティ `write.parquet.compression-level` に整数を指定して、選択した圧縮コーデックのレベルを制御できます。指定できる範囲は ZSTD が -131072～22、GZIP が -1～9、Brotli が 0～11 です。その他のコーデックではレベルを明示的に指定できません。無効な値の場合は書き込みが失敗します。このプロパティを設定しない場合、Parquet ライターは選択したコーデックのデフォルトレベルを使用します。このレベルは位置削除ファイルには適用されません。

Parquet データファイルでは、Iceberg の列単位圧縮プロパティ `write.parquet.compression-codec.column.<col>` および `write.parquet.compression-level.column.<col>` も適用されます。有効なコーデックは `zstd`、`brotli`、`lz4`、`gzip`、`snappy`、`uncompressed` です。上書きしていない列はテーブルのコーデックとレベルを維持します。無効なコーデックまたはレベルを指定すると書き込みが失敗します。これらのプロパティは位置削除ファイルには適用されません。列がコーデックだけを上書きしレベルを指定しない場合、`write.parquet.compression-level` は列のコーデックがテーブルのコーデックと一致するときにだけ適用され、一致しない場合は上書きしたコーデックのデフォルトレベルが使われます。`items.element` や `attrs.value` のようなネストした Iceberg 名は、Parquet のリーフパス `items.list.element` および `attrs.key_value.value` に変換されます。

:::caution

v4.2.1 以降、StarRocks はセッションタイムゾーンに基づいて、Iceberg の `timestamptz`（`TIMESTAMP WITH TIME ZONE`）列およびパーティション変換を UTC にエンコードして書き込みます。StarRocks は `timestamptz` をオフセットなしの `DATETIME` として表現するため、夏時間（DST）終了の重複時間帯で同じローカル時刻に対応する異なる UTC インスタント（例: `America/New_York` の `2026-11-01 05:30Z` と `06:30Z`）は `INSERT ... SELECT` 時に同一のローカル `DATETIME` として実体化され、早い方の時刻として書き込まれます。DST 終了をまたいで厳密に元の時刻を保持する必要がある場合は `time_zone = 'UTC'` を設定してください。この動作を含むバージョンへローリングアップグレードする際は、FE ノードより先に BE ノードをアップグレードしてください。そうでない場合、アップグレード後の FE が古い BE に `__iceberg_transform_timestamptz_identity` を送信し、`timestamptz` でパーティション分割された Iceberg テーブルへの書き込みが失敗します。以前のバージョン向けの回避策として書き込みクエリで `CONVERT_TZ(..., 'UTC')` を手動で適用している場合は、二重のタイムゾーン変換を防ぐためアップグレード後にその回避策を削除してください。

:::

### 構文

```SQL
INSERT {INTO | OVERWRITE} <table_name>
[ (column_name [, ...]) ]
{ VALUES ( { expression | DEFAULT } [, ...] ) [, ...] | query }

-- 指定されたパーティションにデータをシンクする場合、次の構文を使用します。
INSERT {INTO | OVERWRITE} <table_name>
PARTITION (par_col1=<value> [, par_col2=<value>...])
{ VALUES ( { expression | DEFAULT } [, ...] ) [, ...] | query }
```

:::note

パーティション列は `NULL` 値を許可します。パーティション値が `NULL` の行は、パーティション値が `NULL` のパーティションに書き込まれます。

:::

### パラメーター

#### INTO

StarRocks テーブルのデータを Iceberg テーブルに追加します。

#### OVERWRITE

StarRocks テーブルのデータで Iceberg テーブルの既存のデータを上書きします。新しいデータが書き込まれたパーティションのみが上書きされ、その他のパーティションは保持されます。この動作は変数 `dynamic_overwrite` に依存せず、この変数は Iceberg テーブルには影響しません。非パーティションテーブルの場合、既存のすべてのデータが置き換えられます。クエリが行を返さない場合、非パーティションテーブルであってもデータは上書きされません。

#### column_name

データをロードしたい宛先列の名前。1 つ以上の列を指定できます。複数の列を指定する場合、カンマ (`,`) で区切ります。Iceberg テーブルに実際に存在する列のみを指定できます。また、指定した宛先列には Iceberg テーブルのパーティション列を含める必要があります。指定した宛先列は、StarRocks テーブルの列と順番に 1 対 1 でマッピングされます。宛先列名が何であっても関係ありません。宛先列が指定されていない場合、データは Iceberg テーブルのすべての列にロードされます。StarRocks テーブルの非パーティション列が Iceberg テーブルの任意の列にマッピングできない場合、StarRocks は Iceberg テーブル列にデフォルト値 `NULL` を書き込みます。INSERT ステートメントに含まれるクエリステートメントの戻り列タイプが宛先列のデータタイプと異なる場合、StarRocks は不一致の列に対して暗黙の変換を行います。変換が失敗した場合、構文解析エラーが返されます。

#### expression

宛先列に値を割り当てる式。

#### DEFAULT

宛先列にデフォルト値を割り当てます。

#### query

Iceberg テーブルにロードされるクエリストートメントの結果。StarRocks がサポートする任意の SQL ステートメントである可能性があります。

#### PARTITION

データをロードしたいパーティション。Iceberg テーブルのすべてのパーティション列をこのプロパティで指定する必要があります。このプロパティで指定するパーティション列は、テーブル作成ステートメントで定義したパーティション列と異なる順序であってもかまいません。Iceberg テーブルのパーティション仕様に identity 以外の変換（例: `day()` や `bucket()`）が含まれる場合、PARTITION 句はサポートされていません。このプロパティを指定する場合、`column_name` プロパティを指定することはできません。

### 例

1. `partition_tbl_1` テーブルに 3 行のデータを挿入します。

   ```SQL
   INSERT INTO partition_tbl_1
   VALUES
       ("buy", 1, "2023-09-01"),
       ("sell", 2, "2023-09-02"),
       ("buy", 3, "2023-09-03");
   ```

2. 簡単な計算を含む SELECT クエリの結果を `partition_tbl_1` テーブルに挿入します。

   ```SQL
   INSERT INTO partition_tbl_1 (id, action, dt) SELECT 1+1, 'buy', '2023-09-03';
   ```

3. `partition_tbl_1` テーブルからデータを読み取る SELECT クエリの結果を同じテーブルに挿入します。

   ```SQL
   INSERT INTO partition_tbl_1 SELECT 'buy', 1, date_add(dt, INTERVAL 2 DAY)
   FROM partition_tbl_1
   WHERE id=1;
   ```

4. `partition_tbl_2` テーブルの `dt='2023-09-01'` と `id=1` の 2 つの条件を満たすパーティションに SELECT クエリの結果を挿入します。

   ```SQL
   INSERT INTO partition_tbl_2 SELECT 'order', 1, '2023-09-01';
   ```

   または

   ```SQL
   INSERT INTO partition_tbl_2 partition(dt='2023-09-01',id=1) SELECT 'order';
   ```

5. `dt='2023-09-01'` と `id=1` の 2 つの条件を満たす `partition_tbl_1` テーブルのパーティション内のすべての `action` 列の値を `close` で上書きします。

   ```SQL
   INSERT OVERWRITE partition_tbl_1 SELECT 'close', 1, '2023-09-01';
   ```

   または

   ```SQL
   INSERT OVERWRITE partition_tbl_1 partition(dt='2023-09-01',id=1) SELECT 'close';
   ```

### Parquet データページバージョン

Parquet データファイルでは、Iceberg テーブルプロパティ `write.parquet.page-version` に `v1` または `v2` を指定できます（大文字と小文字は区別されません）。未設定の場合、StarRocks は DataPage V1 を書き込みます。無効な値の場合は書き込みが失敗します。データファイルのスキーマに BOOLEAN カラムが含まれる場合（配列、マップ、構造体内にネストされている場合も含む）、StarRocks リーダーが RLE エンコードされた値を現在デコードできないため、DataPage V2 の書き込みは拒否されます。このプロパティは位置削除ファイルには適用されません。Parquet のデータページバージョンと Iceberg のテーブルフォーマットバージョンは別の設定です。

### Parquet 辞書エンコーディング

Parquet データファイルでは、Iceberg テーブルプロパティ `write.parquet.dict-encoding-enabled.column.<col>` に `true` または `false` を指定できます（大文字と小文字は区別されません）。未設定の場合、StarRocks は辞書エンコーディングを使用します（辞書が大きくなりすぎると PLAIN にフォールバックします）。無効な値の場合は書き込みが失敗します。このプロパティは位置削除ファイルには適用されません。`items.element` のようなネストした Iceberg 名は、Parquet のリーフパス `items.list.element` に変換されます。

### Parquet 値エンコーディング

Parquet データファイルでは、StarRocks 固有のテーブルプロパティ `write.parquet.encoding.column.<col>` で、辞書を使わない場合の値エンコーディングを列ごとに指定できます。使用できる値は `PLAIN`、`DELTA_BINARY_PACKED`、`DELTA_LENGTH_BYTE_ARRAY`、`DELTA_BYTE_ARRAY`、`BYTE_STREAM_SPLIT` です（大文字と小文字は区別されません）。このプロパティを設定すると、その列の辞書エンコーディングは無効になります。Arrow は辞書がオフのときだけ指定したエンコーディングを適用するためです。無効なエンコーディング名、またはその列の Parquet 物理型と互換性のないエンコーディングを指定すると、書き込みは失敗します。未設定の場合、StarRocks は辞書エンコーディングを維持し、フォールバックは PLAIN です。このプロパティは位置削除ファイルには適用されません。他のエンジンはこのプロパティを無視します。`items.element` のようなネストした Iceberg 名は、Parquet のリーフパス `items.list.element` に変換されます。

### Parquet ページ行数上限

Parquet データファイルでは、Iceberg テーブルプロパティ `write.parquet.page-row-limit` に正の整数を指定できます。ページは、この行数または `write.parquet.page-size-bytes` のうち先に達した方で閉じられます。無効な値の場合は書き込みが失敗します。未設定の場合、ライターのデフォルトである 20,000 行が使用されます。このプロパティは位置削除ファイルには適用されません。

## DELETE

指定された条件に基づいて Iceberg テーブルからデータを削除するには、DELETE ステートメントを使用できます。この機能は StarRocks v4.1 以降でサポートされています。`WITH` 句、`USING` 句、および `FOR VERSION AS OF` は v4.2 以降でサポートされています。WHERE 句は必須であり、PARTITION 句はサポートされていません。

### 構文

```SQL
[WITH <with_query> [, ...]]
DELETE FROM <table_name> [FOR VERSION AS OF <branch_name>]
[USING <relation> [, ...]]
WHERE <condition>
```

### パラメーター

- `table_name`: データを削除する Iceberg テーブルの名前。使用可能な形式：
  - 完全修飾名：`catalog_name.database_name.table_name`
  - データベース修飾名（catalog 設定後）：`database_name.table_name`
  - テーブル名のみ（catalog とデータベースの設定後）：`table_name`

- `branch_name`: 行を削除するブランチ。ブランチから行を読み取り、変更をそのブランチにコミットします。タグではなくブランチである必要があります。

- `relation`: `condition` でターゲットテーブルと結合するテーブルまたはサブクエリ。ターゲットの行がそれらの複数の行と一致しても、削除は 1 回だけです。

- `with_query`: `condition` で参照できる共通テーブル式 (CTE)。

- `condition`: 削除する行を識別する条件。以下を含めることができます：
  - 比較演算子：`=`、`!=`、`>`、`<`、`>=`、`<=`、`<>`
  - 論理演算子：`AND`、`OR`、`NOT`
  - `IN` および `NOT IN` 句
  - `BETWEEN` および `LIKE` 演算子
  - `IS NULL` および `IS NOT NULL`
  - `IN` または `EXISTS` を含むサブクエリ

### 例

#### 基本的な DELETE 操作

単純な条件で行を削除する：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE id = 3;
```

#### IN および NOT IN を使用した DELETE

IN 句を使用して複数の行を削除する：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE id IN (18, 20, 22);
DELETE FROM iceberg_catalog.db.table1 WHERE id NOT IN (100, 101, 102);
```

#### 論理演算子を使用した DELETE

複数の条件を組み合わせる：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE age > 30 AND salary < 70000;
DELETE FROM iceberg_catalog.db.table1 WHERE status = 'inactive' OR last_login < '2023-01-01';
```

#### パターン一致を使用した DELETE

LIKE を使用したパターンベースの削除：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE name LIKE 'A%';
DELETE FROM iceberg_catalog.db.table1 WHERE email LIKE '%@example.com';
```

#### 範囲条件を使用した DELETE

BETWEEN を使用した範囲ベースの削除：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE age BETWEEN 30 AND 40;
DELETE FROM iceberg_catalog.db.table1 WHERE created_date BETWEEN '2023-01-01' AND '2023-12-31';
```

#### NULL チェックを使用した DELETE

NULL 値を含む行または NULL 値を含まない行を削除する：

```SQL
DELETE FROM iceberg_catalog.db.table1 WHERE name IS NULL;
DELETE FROM iceberg_catalog.db.table1 WHERE email IS NULL AND phone IS NULL;
DELETE FROM iceberg_catalog.db.table1 WHERE age IS NOT NULL;
```

#### サブクエリを使用した DELETE

削除する行を識別するためにサブクエリを使用する：

```SQL
-- IN サブクエリを使用した DELETE
DELETE FROM iceberg_catalog.db.table1 WHERE id IN (SELECT id FROM temp_table WHERE expired = true);

-- EXISTS サブクエリを使用した DELETE
DELETE FROM iceberg_catalog.db.table1 t1 WHERE EXISTS (SELECT user_id FROM inactive_users t2 WHERE t2.user_id = t1.user_id);
```

## UPDATE

指定された条件に基づいて Iceberg テーブルの行を更新するには、UPDATE ステートメントを使用できます。この機能は v4.2 以降でサポートされています。

UPDATE は Iceberg V2 の **Merge-On-Read** モデルで実装しています。各 UPDATE は、古い行をマークする position delete ファイルと、更新後の行を含む新しいデータファイルを、単一の Iceberg スナップショットで原子的にコミットします。読み取り側は常に UPDATE 前または UPDATE 後の状態のみを観測し、中間状態を観測することはありません。書き込み結果は Spark などの他の Iceberg 対応エンジンとも相互運用可能です。

### 構文

```SQL
[WITH <with_query> [, ...]]
UPDATE <table_name> [FOR VERSION AS OF <branch_name>]
SET <column_name> = <expression> [, <column_name> = <expression> ...]
WHERE <condition>
```

### パラメーター

- `table_name`: 更新対象の Iceberg テーブル名。使用可能な形式：
  - 完全修飾名：`catalog_name.database_name.table_name`
  - データベース修飾名（catalog 設定後）：`database_name.table_name`
  - テーブル名のみ（catalog とデータベース設定後）：`table_name`

- `column_name = expression`: 更新対象列と新しい値。式は同一行の他の列、およびほかのサポートされている任意のスカラー関数を参照できます。

- `branch_name`: 更新するブランチ。ブランチから行を読み取り、変更をそのブランチにコミットします。タグではなくブランチである必要があります。

- `with_query`: `condition` で参照できる共通テーブル式 (CTE)。

- `condition`: 更新する行を識別する述語。サポートされる演算子は `DELETE` と同じです（比較演算子、論理演算子、`IN` / `NOT IN`、`BETWEEN`、`LIKE`、`IS NULL` / `IS NOT NULL`、`IN` / `EXISTS` サブクエリ）。

### 使用上の注意

- **format-version 2** の Iceberg テーブルのみサポートされます。V1、V3、V4 テーブルへの UPDATE は解析時に拒否されます。
- フルテーブル更新を防ぐため、`WHERE` 句は **必須** です。
- パーティション列は更新できません。 パーティション割り当てを変更する必要がある場合は、`INSERT OVERWRITE` を使用してください。
- 隠しメタデータ列 `_file` および `_pos` は `SET` で代入できません。
- Iceberg テーブルへの UPDATE では、`FROM` 句は使用できません。
- Iceberg V2 には列のデフォルト値セマンティクスが存在しないため、`DEFAULT` 値はサポートされていません（initial-default / write-default は V3 の機能です）。
- 既存の Iceberg sink と同様に、Parquet 形式の Iceberg テーブルのみサポートされます。
- 並行 UPDATE は **直列化可能（serializable）分離** で実行されます。コミット時、StarRocks は読み取りスナップショットに対してデータファイルを再検証し、並行書き込みと衝突した場合、UPDATE はサイレントに上書きせずに失敗します。

### 例

#### 基本的な UPDATE 操作

リテラル値で 1 つの列を更新する：

```SQL
UPDATE iceberg_catalog.db.table1 SET status = 'inactive' WHERE id = 3;
```

#### 複数列の更新

1 つのステートメントで複数の列を更新する：

```SQL
UPDATE iceberg_catalog.db.table1
SET status = 'archived', archived_at = '2026-05-21'
WHERE last_login < '2024-01-01';
```

#### 式を使用した UPDATE

新しい値は、行の既存列から計算できます：

```SQL
UPDATE iceberg_catalog.db.table1
SET salary = salary * 1.05
WHERE department = 'engineering';
```

#### IN および論理演算子を使用した UPDATE

```SQL
UPDATE iceberg_catalog.db.table1
SET status = 'flagged'
WHERE id IN (18, 20, 22);

UPDATE iceberg_catalog.db.table1
SET status = 'inactive'
WHERE age > 60 OR last_login IS NULL;
```

#### WHERE 句にサブクエリを含む UPDATE

```SQL
UPDATE iceberg_catalog.db.orders
SET state = 'cancelled'
WHERE customer_id IN (SELECT id FROM inactive_customers);
```

#### NULL への設定

```SQL
UPDATE iceberg_catalog.db.table1
SET email = NULL
WHERE email_verified = false;
```

### モニタリング指標

Iceberg テーブルに対する各 UPDATE ステートメントは、以下の FE 側指標を更新します。これらは既存の `iceberg_write_*` および `iceberg_delete_*` と同じ `iceberg_*` 名前空間を共有し、標準の FE メトリクスエンドポイントから取得できます。

| 指標 | 単位 | ラベル | 説明 |
| --- | --- | --- | --- |
| `iceberg_update_total` | 件数 | `status`（`success`、`failed`）、`reason`（`none`、`timeout`、`oom`、`access_denied`、`unknown`） | Iceberg テーブルを対象とする UPDATE タスク総数。各タスク終了時に 1 ずつ加算されます。 |
| `iceberg_update_duration_ms_total` | ミリ秒 | — | Iceberg UPDATE タスクの累積実行時間。 |
| `iceberg_update_rows` | 行 | — | Iceberg UPDATE が影響を与えた行の総数（生成されるファイル数に関係なく、1 行は 1 回のみカウントされます）。 |
| `iceberg_update_bytes` | バイト | `file_type`（`data`、`position_delete`） | Iceberg UPDATE が書き込んだ総バイト数。新規データファイルと position delete ファイルを別々に集計します。 |
| `iceberg_update_files` | 件数 | `file_type`（`data`、`position_delete`） | Iceberg UPDATE が書き込んだファイル総数。新規データファイルと position delete ファイルを別々に集計します。 |

## MERGE INTO

MERGE INTO ステートメントを使用すると、ソースリレーションの各行がターゲットテーブルと一致するかどうかに基づいて、Iceberg テーブルの行の更新・削除・挿入を単一の原子的なステートメントで条件付きに実行できます。この機能は v4.2 以降でサポートされています。

MERGE INTO は UPDATE と同じ Iceberg V2 の **Merge-On-Read** コミットパスを再利用します。更新または削除された一致行は position delete ファイルを生成し、更新された行と新しく挿入された行は新しいデータファイルを生成し、それらすべてが単一の Iceberg スナップショットで一緒にコミットされます。読み取り側は常に MERGE 前または MERGE 後の状態のみを観測し、中間状態を観測することはありません。書き込み結果は Spark などの他の Iceberg 対応エンジンとも相互運用可能です。

### 構文

```SQL
MERGE INTO <target_table> [FOR VERSION AS OF <branch_name>] [ [AS] <target_alias> ]
USING <source_relation> [ [AS] <source_alias> ]
ON <merge_condition>
[ WHEN MATCHED [ AND <condition> ] THEN { UPDATE SET <column_name> = <expression> [, ...] | DELETE } ]
[ ... ]
[ WHEN NOT MATCHED [ AND <condition> ] THEN { INSERT (<column_name> [, ...]) VALUES (<expression> [, ...]) | INSERT * } ]
[ ... ]
```

### パラメーター

- `target_table`: 変更対象の Iceberg テーブル。使用可能な形式：
  - 完全修飾名：`catalog_name.database_name.table_name`
  - データベース修飾名（catalog 設定後）：`database_name.table_name`
  - テーブル名のみ（catalog とデータベース設定後）：`table_name`

- `branch_name`: マージ先のブランチ。ブランチからターゲット行を読み取り、変更をそのブランチにコミットします。タグではなくブランチである必要があります。

- `source_relation`: merge を駆動するデータソース。テーブル、ビュー、または括弧で囲まれたサブクエリを指定できます。`ON` 条件または `WHEN` 句がその列を参照する場合は、エイリアスを付けてください。

- `merge_condition`: ターゲット行とソース行が一致するかどうかを判定する `ON` 述語。通常はキー列でターゲットとソースを結合します。

- `WHEN MATCHED [AND <condition>] THEN ...`: ソース行に一致するターゲット行に適用されます。アクションは `UPDATE SET`（列挙した列を書き換える）または `DELETE`（一致行を削除する）のいずれかです。複数の `WHEN MATCHED` 句を記述でき、それぞれに任意の `AND <condition>` を付けられます。ある行に対しては、条件が成立する最初の句が適用されます。

- `WHEN NOT MATCHED [AND <condition>] THEN ...`: どのターゲット行にも一致しないソース行に適用されます。アクションは新しい行の挿入で、明示的な列と値のリスト（`INSERT (...) VALUES (...)`）、または `INSERT *`（同名のソース列から各ターゲット列にマッピングする）を使用します。

### 使用上の注意

- **format-version 2** の Iceberg テーブルのみサポートされます。V1、V3、V4 テーブル、または非 Iceberg テーブル（ネイティブ OLAP テーブルなど）への MERGE INTO は解析時に拒否されます。
- 少なくとも 1 つの `WHEN` 句が必要です。
- 各ターゲット行は **最大 1 つ** のソース行にのみ一致できます。あるターゲット行が複数のソース行に一致した場合、あいまいな変更を適用する代わりに、ステートメントは実行時に失敗します。必要に応じて、事前にソースを重複排除または集約してください。
- `WHEN MATCHED ... THEN UPDATE` 句ではパーティション列を更新できません。
- 隠しメタデータ列 `_file` および `_pos` は `UPDATE SET` で代入できず、`INSERT` の対象にもできません。
- Iceberg V2 には列のデフォルト値セマンティクスが存在しないため、`DEFAULT` 値はサポートされていません。
- `INSERT (...) VALUES (...)` では、値の数が列挙した列の数と一致する必要があり、同じ列を複数回列挙することはできません。
- 無条件の `WHEN MATCHED` 句は `WHEN MATCHED` 句の最後になければならず、無条件の `WHEN NOT MATCHED` 句は `WHEN NOT MATCHED` 句の最後になければなりません。
- `INSERT *` は、ソースを名前で参照できることを要求します。明示的なエイリアス、または素のテーブル（この場合はテーブル名が使用されます）のいずれかです。ソースがサブクエリの場合は、明示的なエイリアスが必要です。
- 既存の Iceberg sink と同様に、Parquet 形式の Iceberg テーブルのみサポートされます。

### 例

以下の例は、`id`、`name`、`age`、`salary` 列を持つ Iceberg テーブル `iceberg_catalog.db.t_merge` を対象とします。

#### Upsert（一致行を UPDATE、新しい行を INSERT）

最も一般的な MERGE パターンでは、既に存在する行を更新し、存在しない行を挿入します：

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING source_updates AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET name = s.name, age = s.age, salary = s.salary
WHEN NOT MATCHED THEN INSERT (id, name, age, salary) VALUES (s.id, s.name, s.age, s.salary);
```

#### 一致行のみを UPDATE

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING (SELECT 3 AS id, 'UPDATED' AS name, 75000 AS salary) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET name = s.name, salary = s.salary;
```

#### 一致行を DELETE

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING (SELECT 2 AS id) AS s
ON t.id = s.id
WHEN MATCHED THEN DELETE;
```

#### 一致しない行を INSERT

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING (SELECT 10 AS id, 'Frank' AS name, 40 AS age, 80000 AS salary) AS s
ON t.id = s.id
WHEN NOT MATCHED THEN INSERT (id, name, age, salary) VALUES (s.id, s.name, s.age, s.salary);
```

#### 条件付き句

`WHEN` 句に `AND <condition>` を追加すると、行ごとにアクションを選択できます。一般的なユースケースは変更ストリーム（CDC）の適用です。ソース `t_changes` は各行を更新・削除・挿入のいずれかとしてマークする `op` 列を持ち、1 つの MERGE ステートメントでこの 3 種類すべてを振り分けます：

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING iceberg_catalog.db.t_changes AS s
ON t.id = s.id
WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
WHEN MATCHED AND s.op = 'UPDATE' THEN UPDATE SET name = s.name, age = s.age, salary = s.salary
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT (id, name, age, salary) VALUES (s.id, s.name, s.age, s.salary);
```

#### INSERT *

ソースがターゲットと同名の列を公開している場合、`INSERT *` は列を列挙せずにすべてのターゲット列を挿入します。ソースは名前で参照できる必要があり、サブクエリのソースにはエイリアスが必要です：

```SQL
MERGE INTO iceberg_catalog.db.t_merge AS t
USING source_new_rows AS s
ON t.id = s.id
WHEN NOT MATCHED THEN INSERT *;
```

### モニタリング指標

Iceberg テーブルに実際に書き込む MERGE INTO ステートメントは、コミット後に以下の FE 側指標を更新します。ファイルを生成しない no-op MERGE（たとえば空のソース、または一致・非一致のすべての行がフィルターされてどのアクションも適用されない場合）はコミットされずにスキップされ、これらのカウンターは増加しません。これらは既存の `iceberg_write_*`、`iceberg_delete_*`、`iceberg_update_*` と同じ `iceberg_*` 名前空間を共有し、標準の FE メトリクスエンドポイントから取得できます。

| 指標 | 単位 | ラベル | 説明 |
| --- | --- | --- | --- |
| `iceberg_merge_total` | 件数 | `status`（`success`、`failed`）、`reason`（`none`、`timeout`、`oom`、`access_denied`、`unknown`） | Iceberg テーブルを対象とする MERGE INTO タスク総数。各タスク終了時に 1 ずつ加算されます。 |
| `iceberg_merge_duration_ms_total` | ミリ秒 | — | Iceberg MERGE INTO タスクの累積実行時間。 |
| `iceberg_merge_rows` | 行 | `file_type`（`data`、`position_delete`） | Iceberg MERGE INTO が処理した行の総数を、ファイル種別ごとに集計します。`position_delete` は UPDATE または DELETE によって命中したターゲット行（position delete として追加される）をカウントし、`data` は書き込まれたデータ行（更新された行と挿入された行）をカウントします。 |
| `iceberg_merge_bytes` | バイト | `file_type`（`data`、`position_delete`） | Iceberg MERGE INTO が書き込んだ総バイト数。新規データファイルと position delete ファイルを別々に集計します。 |
| `iceberg_merge_files` | 件数 | `file_type`（`data`、`position_delete`） | Iceberg MERGE INTO が書き込んだファイル総数。新規データファイルと position delete ファイルを別々に集計します。 |

## TRUNCATE

Iceberg テーブルからすべてのデータを迅速に削除するには、TRUNCATE TABLE ステートメントを使用できます。Iceberg テーブルでは、特定のパーティションの切り捨て（`TRUNCATE TABLE ... PARTITION`）はサポートされていません。

### 構文

```SQL
TRUNCATE TABLE <table_name>
```

### パラメーター

- `table_name`: データを削除する Iceberg テーブルの名前。次の形式が使用できます：
  - 完全修飾名：`catalog_name.database_name.table_name`
  - データベース修飾名（catalog 設定後）：`database_name.table_name`
  - テーブル名のみ（catalog とデータベースの設定後）：`table_name`

### 例

#### 例 1: 完全修飾名を使用してテーブルを truncate

```SQL
TRUNCATE TABLE iceberg_catalog.my_db.my_table;
```

#### 例 2: catalog 設定後にテーブルを truncate

```SQL
SET CATALOG iceberg_catalog;
TRUNCATE TABLE my_db.my_table;
```

#### 例 3: catalog とデータベースの設定後にテーブルを truncate

```SQL
SET CATALOG iceberg_catalog;
USE my_db;
TRUNCATE TABLE my_table;
```

---
