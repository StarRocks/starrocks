---
displayed_sidebar: docs
description: "既存テーブルの名前変更、コメント修正、パーティション・タブレット修正を行います。"
products: [oss, enterprise, cloud, anywhere]
---

# ALTER TABLE

import Beta from '../../../_assets/commonMarkdown/_beta.mdx'

## 説明

ALTER TABLE は既存のテーブルを修正します。以下を含みます:

- [テーブル、パーティション、ロールアップ、または列の名前変更](#テーブルの名前を変更する)
- [テーブルコメントの修正](#テーブルコメントの修正-v31-以降)
- [パーティションの修正（パーティションの追加/削除とパーティション属性の修正）](#パーティションの変更)
- [Tablet サイズの調整](#tablet-サイズの調整)
- [バケッティング方法とバケット数の修正](#バケッティング方法とバケット数の修正-v32-以降)
- [列の変更（列の追加/削除、列順の変更、列コメントの変更）](#列の変更列の追加削除列順の変更列コメントの変更)
- [ロールアップの作成/削除](#ロールアップの作成)
- [インデックスの作成/削除](#インデックスの作成)
- [テーブルプロパティの修正](#テーブルプロパティの修正)
- [アトミックスワップ](#一時パーティションを使用して現在のパーティションを置き換える)
- [手動データバージョンコンパクション](#手動コンパクション-v31-以降)
- [主キー永続性インデックスの削除](#主キー永続性インデックスの削除-v339-以降)

:::tip
この操作には、対象テーブルに対する ALTER 権限が必要です。
:::

## 構文

```SQL
ALTER TABLE [<db_name>.]<tbl_name>
alter_clause1[, alter_clause2, ...]
```

`alter_clause` には次の操作が含まれます: 名前変更、コメント、パーティション、バケット、列、ロールアップ、インデックス、テーブルプロパティ、スワップ、コンパクション。

- 名前変更: テーブル、ロールアップ、パーティション、または列の名前を変更します（**v3.3.2 以降でサポート**）。
- コメント: テーブルコメントを修正します（**v3.1 以降でサポート**）。
- パーティション: パーティションプロパティを修正、パーティションを削除、またはパーティションを追加します。
- バケット: バケッティング方法とバケット数を修正します。
- 列: 列の追加、削除、並び替え、列のタイプの変更、コメントの変更
- ロールアップ: ロールアップを作成または削除します。
- インデックス: インデックスを修正します。
- スワップ: 2つのテーブルをアトミックに交換します。
- コンパクション: ロードされたデータのバージョンをマージするために手動でコンパクションを実行します（**v3.1 以降でサポート**）。
- 永続性インデックスの削除: 共有データクラスタの主キーテーブルの永続性インデックスを削除します（**v3.3.9 以降でサポート**）。

## 制限と使用上の注意

- パーティション、列、ロールアップに対する操作は、1つの ALTER TABLE ステートメントで実行できません。
- 1つのテーブルには、同時に1つのスキーマ変更操作しか実行できません。1つのテーブルに対して同時に2つのスキーマ変更コマンドを実行することはできません。
- バケット、列、ロールアップに対する操作は非同期操作です。タスクが送信された後、成功メッセージが即座に返されます。進捗を確認するには [SHOW ALTER TABLE](SHOW_ALTER.md) コマンドを実行し、操作をキャンセルするには [CANCEL ALTER TABLE](CANCEL_ALTER_TABLE.md) コマンドを実行できます。
- 名前変更、コメント、パーティション、インデックス、スワップに対する操作は同期操作であり、コマンドの返り値は実行が完了したことを示します。

### 名前変更

名前変更は、テーブル名、ロールアップ、およびパーティション名の修正をサポートします。

#### テーブルの名前を変更する

```sql
ALTER TABLE <tbl_name> RENAME <new_tbl_name>
```

#### ロールアップの名前を変更する

```sql
ALTER TABLE [<db_name>.]<tbl_name>
RENAME ROLLUP <old_rollup_name> <new_rollup_name>
```

#### パーティションの名前を変更する

```sql
ALTER TABLE [<db_name>.]<tbl_name>
RENAME PARTITION <old_partition_name> <new_partition_name>
```

#### 列の名前を変更する

v3.3.2 以降、StarRocks は列の名前変更をサポートしています。

```sql
ALTER TABLE [<db_name>.]<tbl_name>
RENAME COLUMN <old_col_name> [ TO ] <new_col_name>
```

:::note

- 列 A を B に名前変更した後、新しい列 A を追加することはサポートされていません。
- 名前が変更された列に基づいて構築されたマテリアライズドビューは効果を持ちません。新しい名前の列に基づいて再構築する必要があります。

:::

### テーブルコメントの修正 (v3.1 以降)

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name> COMMENT = "<new table comment>";
```

### パーティションの変更

#### パーティションの追加

レンジパーティションまたはリストパーティションを追加する際は、必ずそれぞれの構文を厳格に遵守する必要があります。

:::note
- 式パーティションの追加はサポートされていません。
- 注意：`PARTITION BY date_trunc(column)` および `PARTITION BY time_slice(column)` は、表現形式が式パーティションであるにもかかわらず、レンジパーティションとして扱われます。したがって、このようなパーティション方法を使用するテーブルに新しいパーティションを追加する際は、以下のレンジパーティションの構文を使用できます。
:::

構文：

- レンジパーティション

    ```SQL
    ALTER TABLE
        ADD { single_range_partition | multi_range_partitions } [distribution_desc] ["key"="value"];

    single_range_partition ::=
        PARTITION [IF NOT EXISTS] <partition_name> VALUES partition_key_desc

    partition_key_desc ::=
        { LESS THAN { MAXVALUE | value_list }
        | [ value_list , value_list ) } -- [ は左閉区間を表します。

    value_list ::=
        ( <value> [, ...] )

    multi_range_partitions ::=
        { PARTITIONS START ("<start_date_value>") END ("<end_date_value>") EVERY ( INTERVAL <N> <time_unit> )
        | PARTITIONS START ("<start_integer_value>") END ("<end_integer_value>") EVERY ( <granularity> ) } -- START と END で指定されたパーティション列の値が整数であっても、パーティション列の値はダブルクォートで囲む必要があります。ただし、EVERY 節の間隔値はダブルクォートで囲む必要はありません。
    ```

- リストパーティション

    ```SQL
    ALTER TABLE
        ADD PARTITION <partition_name> VALUES IN (value_list) [distribution_desc] ["key"="value"];

    value_list ::=
        value_item [, ...]

    value_item ::=
        { <value> | ( <value> [, ...] ) }
    ```

パラメータ:

- パーティション関連のパラメータ:

  - レンジパーティションの場合、単一のレンジパーティション（`single_range_partition`）またはバッチで複数のレンジパーティション（`multi_range_partitions`）を追加できます。
  - リストパーティションの場合、単一のリストパーティションのみ追加できます。

- `distribution_desc`:

   新しいパーティションのバケット数を個別に設定できますが、バケッティング方法を個別に設定することはできません。

- `"key"="value"`:

   新しいパーティションのプロパティを設定できます。詳細は [CREATE TABLE](CREATE_TABLE.md#properties) を参照してください。

例:

- レンジパーティション

  - テーブル作成時にパーティション列が `event_day` と指定されている場合、例えば `PARTITION BY RANGE(event_day)`、テーブル作成後に新しいパーティションを追加する必要がある場合、次のように実行できます:

    ```sql
    ALTER TABLE site_access ADD PARTITION p4 VALUES LESS THAN ("2020-04-30");
    ```

  - テーブル作成時にパーティション列が `datekey` と指定されている場合、例えば `PARTITION BY RANGE (datekey)`、テーブル作成後にバッチで複数のパーティションを追加する必要がある場合、次のように実行できます:

    ```sql
    ALTER TABLE site_access
        ADD PARTITIONS START ("2021-01-05") END ("2021-01-10") EVERY (INTERVAL 1 DAY);
    ```

- リストパーティション

  - テーブル作成時に単一のパーティション列が指定されている場合、例えば `PARTITION BY LIST (city)`、テーブル作成後に新しいパーティションを追加する必要がある場合、次のように実行できます:

    ```sql
    ALTER TABLE t_recharge_detail2
    ADD PARTITION pCalifornia VALUES IN ("Los Angeles","San Francisco","San Diego");
    ```

  - テーブル作成時に複数のパーティション列が指定されている場合、例えば `PARTITION BY LIST (dt,city)`、テーブル作成後に新しいパーティションを追加する必要がある場合、次のように実行できます:

    ```sql
    ALTER TABLE t_recharge_detail4 
    ADD PARTITION p202204_California VALUES IN
    (
        ("2022-04-01", "Los Angeles"),
        ("2022-04-01", "San Francisco"),
        ("2022-04-02", "Los Angeles"),
        ("2022-04-02", "San Francisco")
    );
    ```

#### パーティションの削除

- 単一のパーティションを削除する:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PARTITION [ IF EXISTS ] <partition_name> [ FORCE ]
```

- バッチでパーティションを削除する (v3.4.0 以降でサポート):

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PARTITIONS [ IF EXISTS ]  { partition_name_list | multi_range_partitions } [ FORCE ]

partition_name_list ::= ( <partition_name> [, ... ] )

multi_range_partitions ::=
    { START ("<start_date_value>") END ("<end_date_value>") EVERY ( INTERVAL <N> <time_unit> )
    | START ("<start_integer_value>") END ("<end_integer_value>") EVERY ( <granularity> ) } -- パーティション列の値が整数であっても、ダブルクォートで囲む必要があります。ただし、EVERY 節の間隔値はダブルクォートで囲む必要はありません。
```

  `multi_range_partitions` の注意事項:

  - これはレンジパーティション化にのみ適用されます。
  - 関与するパラメータは [ADD PARTITION(S)](#add-partitions) のものと一致しています。
  - 単一のパーティションキーを持つパーティションのみをサポートします。

- 共通パーティション式を使用してパーティションを削除する (v3.5.0 以降でサポート):

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PARTITIONS WHERE <expr>
```

v3.5.0 以降、StarRocks は共通パーティション式を使用したパーティションの削除をサポートしています。削除するパーティションをフィルタリングするために WHERE 句を指定できます。
- 式で宣言されたパーティションが削除されます。式の条件を満たすパーティションはバッチで削除されます。注意して進めてください。
- 式にはパーティション列と定数のみを含めることができます。非パーティション列はサポートされていません。
- 共通パーティション式はリストパーティションとレンジパーティションに異なる方法で適用されます:
  - リストパーティションを持つテーブルの場合、StarRocks は共通パーティション式でフィルタリングされたパーティションの削除をサポートします。
  - レンジパーティションを持つテーブルの場合、StarRocks は FE のパーティションプルーニング機能を使用してパーティションをフィルタリングおよび削除することしかできません。パーティションプルーニングによってサポートされていない述語に対応するパーティションはフィルタリングおよび削除できません。

例:

```sql
-- 過去3か月より前のデータを削除します。列 `dt` はテーブルのパーティション列です。
ALTER TABLE t1 DROP PARTITIONS WHERE dt < CURRENT_DATE() - INTERVAL 3 MONTH;
```

:::note

- パーティション化されたテーブルには少なくとも1つのパーティションを保持してください。
- FORCE が指定されていない場合、指定された期間内（デフォルトで1日）に [RECOVER](../backup_restore/RECOVER.md) コマンドを使用して削除されたパーティションを復元できます。
- FORCE が指定されている場合、パーティションは未完了の操作があるかどうかに関係なく直接削除され、復元できません。したがって、一般的にはこの操作は推奨されません。

:::

#### 一時パーティションの追加

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name> 
ADD TEMPORARY PARTITION [IF NOT EXISTS] <partition_name>
{ single_range_partition | multi_range_partitions | list_partitions }
[DISTRIBUTED BY HASH (k1[,k2 ...]) [BUCKETS num]]

-- single_range_partition および multi_range_partitions の詳細については、このページ内の「パーティションの追加」セクションを参照してください。

list_partitions::= 
    PARTITION <partition_name> VALUES IN (value_list)

value_list ::=
    value_item [, ...]

value_item ::=
    { <value> | ( <value> [, ...] ) }
```

#### 一時パーティションを使用して現在のパーティションを置き換える

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
REPLACE PARTITION <partition_name>
partition_desc ["key"="value"]
WITH TEMPORARY PARTITION
partition_desc ["key"="value"]
[PROPERTIES ("key"="value", ...)]
```

#### 一時パーティションの削除

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP TEMPORARY PARTITION <partition_name>
```

#### パーティションプロパティの修正

**構文**

```sql
ALTER TABLE [<db_name>.]<tbl_name>
MODIFY PARTITION { <partition_name> | ( <partition1_name> [, <partition2_name> ...] ) | (*) }
SET ("key" = "value", ...);
```

**使用方法**

- パーティションの次のプロパティを修正できます:

  - 記憶媒体
  - storage_cooldown_ttl または storage_cooldown_time
  - replication_num

- テーブルにパーティションが1つしかない場合、パーティション名はテーブル名と同じです。テーブルが複数のパーティションに分割されている場合、`(*)` を使用してすべてのパーティションのプロパティを修正することができ、より便利です。

- 修正後のパーティションプロパティを表示するには、`SHOW PARTITIONS FROM <tbl_name>` を実行します。

### バケッティング方法とバケット数の修正 (v3.2 以降)

構文:

```SQL
ALTER TABLE [<db_name>.]<table_name>
[ partition_names ]
[ distribution_desc ]

partition_names ::= 
    (PARTITION | PARTITIONS) ( <partition_name> [, <partition_name> ...] )

distribution_desc ::=
    DISTRIBUTED BY RANDOM [ BUCKETS <num> ] |
    DISTRIBUTED BY HASH ( <column_name> [, <column_name> ...] ) [ [ DEFAULT ] BUCKETS <num> ]
```

例:

例えば、元のテーブルは重複キーテーブルで、ハッシュバケッティングが使用され、バケット数は StarRocks によって自動的に設定されています。

```SQL
CREATE TABLE IF NOT EXISTS details (
    event_time DATETIME NOT NULL COMMENT "datetime of event",
    event_type INT NOT NULL COMMENT "type of event",
    user_id INT COMMENT "id of user",
    device_code INT COMMENT "device code",
    channel INT COMMENT ""
)
DUPLICATE KEY(event_time, event_type)
PARTITION BY date_trunc('day', event_time)
DISTRIBUTED BY HASH(user_id);

-- 数日分のデータを挿入
INSERT INTO details (event_time, event_type, user_id, device_code, channel) VALUES
-- 11月26日のデータ
('2023-11-26 08:00:00', 1, 101, 12345, 2),
('2023-11-26 09:15:00', 2, 102, 54321, 3),
('2023-11-26 10:30:00', 1, 103, 98765, 1),
-- 11月27日のデータ
('2023-11-27 08:30:00', 1, 104, 11111, 2),
('2023-11-27 09:45:00', 2, 105, 22222, 3),
('2023-11-27 11:00:00', 1, 106, 33333, 1),
-- 11月28日のデータ
('2023-11-28 08:00:00', 1, 107, 44444, 2),
('2023-11-28 09:15:00', 2, 108, 55555, 3),
('2023-11-28 10:30:00', 1, 109, 66666, 1);
```

#### バケッティング方法のみを修正する

> **注意**
>
> - 修正はテーブル内のすべてのパーティションに適用され、特定のパーティションのみに適用することはできません。
> - バケッティング方法のみを修正する場合でも、コマンド内で `BUCKETS <num>` を使用してバケット数を指定する必要があります。`BUCKETS <num>` が指定されていない場合、バケット数は StarRocks によって自動的に決定されます。

- バケッティング方法をハッシュバケッティングからランダムバケッティングに変更し、バケット数は StarRocks によって自動的に設定されます。

  ```SQL
  ALTER TABLE details DISTRIBUTED BY RANDOM;
  ```

- ハッシュバケッティングのキーを `event_time, event_type` から `user_id, event_time` に変更します。バケット数は StarRocks によって自動的に設定されます。

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id, event_time);
  ```

#### バケット数のみを修正する

> **注意**
>
> バケット数のみを修正する場合でも、バケッティング方法をコマンド内で指定する必要があります。例えば、`HASH(user_id)` です。

- 既存のハッシュバケッティング列を同じ順序で指定し、テーブル全体のバケット数を 10 に変更します。ジョブは既存のパーティションを 10 バケットで書き換えます。ジョブが `FINISHED` になると、テーブルのデフォルトのバケット数が 10 に設定されます。ジョブ完了後に作成が始まり、テーブルのデフォルトの分散設定を使うパーティションには、10 バケットが適用されます。

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id) BUCKETS 10;
  ```

  オフラインでバケット数を変更するジョブは、一部のパーティションを書き換え、他のパーティションをスキップして完了することがあります。同時ロードがあると、ジョブがパーティションをスキップする場合があります。`SHOW ALTER TABLE OPTIMIZE` ではジョブの状態が `FINISHED` になります。テーブルに対していずれかの権限を持つユーザーは、`Msg` でスキップされた各パーティションとその理由を確認できます。スキップされたパーティションは元のデータとバケット数を保持します。置き換えられるパーティションがない場合、ジョブの状態は `CANCELLED` になり、テーブルは元のデフォルトのバケット数を保持します。

- テーブルのデフォルトのバケット数を、**既存パーティションのバケット数を変更せずに**、StarRocksによる自動設定から 10 に変更します（v3.5.8 および v4.0.1 以降でサポート）。

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id) DEFAULT BUCKETS 10;
  ```

  > **注意**
  >
  > `partition_names` と `DEFAULT` を同時に指定することはできません。


- `PARTITIONS` を指定すると、指定したパーティションのバケット数だけが 15 に変更されます。新しいパーティションには引き続きテーブルの既存のデフォルトのバケット数が適用されます。

  ```SQL
  ALTER TABLE details PARTITIONS (p20231127, p20231128) DISTRIBUTED BY HASH(user_id) BUCKETS 15 ;
  ```

  > **注意**
  >
  > パーティション名は `SHOW PARTITIONS FROM <table_name>;` を実行して確認できます。

#### バケッティング方法とバケット数の両方を修正する

> **注意**
>
> 修正はテーブル内のすべてのパーティションに適用され、特定のパーティションのみに適用することはできません。

- バケッティング方法をハッシュバケッティングからランダムバケッティングに変更し、バケット数を StarRocks によって自動的に設定されるものから 10 に変更します。

   ```SQL
   ALTER TABLE details DISTRIBUTED BY RANDOM BUCKETS 10;
   ```

- ハッシュバケッティングのキーを変更し、バケット数を StarRocks によって自動的に設定されるものから 10 に変更します。ハッシュバケッティングに使用されるキーは、元の `event_time, event_type` から `user_id, event_time` に変更されます。バケット数は StarRocks によって自動的に設定されるものから 10 に変更されます。

  ```SQL
  ALTER TABLE details DISTRIBUTED BY HASH(user_id, event_time) BUCKETS 10;
  ```

### Tablet サイズの調整

StarRocks は v4.1 以降、Tablet の分割（SPLIT）および結合（MERGE）をサポートしており、Tablet サイズを動的に管理できます。これにより、データスキューに対処するための適応的な仕組みが提供されます。

SPLIT の構文：

```SQL
ALTER TABLE <table_name> SPLIT { TABLET | TABLETS }
    [ 
        { PARTITION (<partition_name>) |  PARTITIONS (<partition_name1>, <partition_name2>, ...) } 
    ｜
        { (<tablet_id>) | (<tablet_id1>, <tablet_id2>, <tablet_id3>, ...) }
    ]
[PROPERTIES (
    "tablet_reshard_target_size"="<target_size>")
]
```

MERGE の構文：

```SQL
ALTER TABLE <table_name> MERGE { TABLET | TABLETS }
    [
        { PARTITION (<partition_name>) | PARTITIONS (<partition_name1>, <partition_name2>, ...) }
    ｜
        { (<tablet_id1>, <tablet_id2>, ...) | (<tablet_id1>, <tablet_id2>, ...) (<tablet_id3>, <tablet_id4>, ...) ... }
    ]
[PROPERTIES (
    "tablet_reshard_target_size"="<target_size>")
]
```

パラメータ：

- `tablet_reshard_target_size`：SPLIT または MERGE 実行後の Tablet の目標サイズ。デフォルト値：同じ名前のテーブルプロパティ `tablet_reshard_target_size` が設定されている場合はその値、それ以外の場合は FE 設定 `tablet_reshard_target_size`（デフォルト：10 GB）。バックグラウンドの自動分割と自動マージも同じデフォルト値を使用します。以下ではこれを「テーブルの目標サイズ」と呼びます。Tablet ID を明示的に指定している場合は、このパラメータを指定する必要はありません。

  Tablet ID を指定しない手動 SPLIT では、目標サイズに正の値が必要です。FE 設定 `tablet_reshard_target_size` が `0` の場合は、テーブルプロパティ `tablet_reshard_target_size` が設定されていても、`PROPERTIES` で正の値を指定してください。指定しないと、`Invalid tablet_reshard_target_size: 0` というエラーになります。以下の 1.5 倍の分割しきい値は、目標サイズが正の値の場合にのみ適用されます。

  - SPLIT が実行される条件：
    - Tablet のサイズが `tablet_reshard_target_size` の 1.5 倍（すなわち `ceil(1.5 × tablet_reshard_target_size)`）**以上**であること。デフォルトの 10 GB の場合、Tablet が 15 GB に達した時点で分割されます。このしきい値は、バックグラウンドの自動分割と手動で実行する `ALTER TABLE ... SPLIT` の両方に適用されます。自動分割ではテーブルの目標サイズを使用し、手動 SPLIT では `PROPERTIES` で指定した値を使用します（指定しない場合はテーブルの目標サイズを使用します）。Tablet ID を指定した場合も同様で、しきい値未満の Tablet は分割されません。条件を満たす Tablet が 1 つもない場合、ステートメントは `No tablets need to split in table ...` というエラーになります。
    - 現在 SPLIT または MERGE を実行中の Tablet 数が、FE 設定 `tablet_reshard_max_parallel_tablets`（デフォルト：10240）未満であること。

  - また、Tablet が属するマテリアライズドインデックスの Tablet 数が、ウェアハウスのコンピュートノード数（`tablet_reshard_max_split_count` により上限が課されるため、この設定を小さくするとより早く停止します）を下回り、かつインデックスのデータ量がその数とテーブルの目標サイズの積を下回っている間は、上記のしきい値に達する前に分割されます。空いているスロットは、上記のしきい値で分割されない Tablet に 1 つずつ割り当てられ、そのたびに現在の分割数で割った 1 つあたりのサイズが最も大きい Tablet が分割されます。ただし、分割後の各 Tablet が `tablet_reshard_min_split_size` 以上であり、1 つの Tablet の分割数が 1 回の分割の上限を超えない場合に限ります。たとえば `tablet_reshard_min_split_size` がデフォルトの 2 GB の場合、Tablet が 1 つだけのインデックスは、その Tablet が 4 GB に達した時点で分割されます。またコンピュートノードが 3 台の場合、Tablet が 2 個になったインデックスは、そのうち 1 つが 4 GB に達した時点で分割されて 3 個になります。これにより、作成直後のパーティションがクラスター全体の書き込み並列度により早く到達できます。このルールは、バックグラウンドの自動分割と、Tablet ID も `tablet_reshard_target_size` も指定しない手動 SPLIT に適用されます。いずれかを指定するとこのルールは無効になり、上記のしきい値のみで判定されます。`tablet_reshard_min_split_size` をテーブルの目標サイズ以上に設定すると、そのテーブルではこのルールが無効になります。クラスター全体で無効にするには、`tablet_reshard_min_split_size` を FE 設定 `tablet_reshard_target_size` 以上、かつ各テーブルに設定されたテーブルプロパティ `tablet_reshard_target_size` 以上に設定します。

  - MERGE を実行するには、FE 設定 `tablet_reshard_enable_tablet_merge` を `true` に設定する必要があります（デフォルト：`false`）。無効の場合、Tablet は自動的にマージされず、`ALTER TABLE ... MERGE` も拒否されます。有効にした場合、MERGE は次のように動作します：
    - 自動マージは、マテリアライズドインデックス内のいずれかの隣接する 2 つの Tablet の合計サイズが `tablet_reshard_target_size` の 80%（すなわち `ceil(0.8 × tablet_reshard_target_size)`）を**下回る**と実行されます。この判定にはテーブルの目標サイズを使用します。デフォルトの 10 GB の場合、隣接する 2 つの Tablet の合計が 8 GB 未満になった時点でマージされます。
    - 自動マージと、Tablet ID を指定しない手動 MERGE は、同じ方法でマージ対象の Tablet を選択します。手動 MERGE では `PROPERTIES` で指定した値を使用します（指定しない場合はテーブルの目標サイズを使用します）。マージ対象となるのは `ceil(0.8 × tablet_reshard_target_size)` 未満の Tablet のみです。隣接するこれらの Tablet はレンジ順にグループ化され、各グループの合計サイズは `tablet_reshard_target_size` を超えません。間にこれより大きい Tablet がある場合、グループはそこで区切られます。マージによって、マテリアライズドインデックスの Tablet 数が並列度の下限を下回ることはありません。この下限は、ウェアハウスのコンピュートノード数（`tablet_reshard_max_split_count` を上限とし、2 以上）です。マージできる Tablet が 1 つもない場合、手動のステートメントは `No tablets need to merge in table ...` というエラーになります。
    - Tablet ID を指定した手動 MERGE は、Tablet のサイズや並列度の下限を確認せず、指定したグループをそのままマージします。各グループは、同じパーティションかつ同じマテリアライズドインデックス内の、連続する 2 つ以上の Tablet で構成する必要があります。
    - 自動マージと手動 MERGE のいずれも、他の Tablet とデータファイルを共有しなくなった Tablet のみをマージします。SPLIT で生成された Tablet は、コンパクションで書き換えられるまで元の Tablet のデータファイルを共有するため、再びマージする前に、そのパーティションに対して `ALTER TABLE ... COMPACT` を実行してください。
    - いずれの場合も、現在 SPLIT または MERGE を実行中の Tablet 数が、FE 設定 `tablet_reshard_max_parallel_tablets`（デフォルト：10240）未満である必要があります。

:::note

`ORDER BY` が主キーと異なるレンジ分散の主キーテーブルでは、**MERGE はサポートされません**。この種のテーブルは主キー空間のレンジで行をルーティングする一方、Segment はソートキー順に配置されるため、マージ時に、複数のソースが共有する Segment 内のある行がどのソース Tablet に属しているかを判定できません。`ALTER TABLE ... MERGE TABLETS` とサイズに基づく自動マージはいずれも拒否され、`Merge tablet is not supported on a range-distributed primary key table whose ORDER BY differs from the primary key` というエラーになります。

SPLIT は影響を受けません。また `ORDER BY` が主キーと同じ主キーテーブルは、これまでどおり MERGE できます。

:::

v4.2.1 以降、共有データクラスターのレンジ分散テーブルでは、対象の物理パーティションが重ならなければ、同じテーブルの分割ジョブと結合ジョブを並行して実行できます。同じ物理パーティションを対象とするジョブは、異なるマテリアライズドインデックスを操作する場合でも競合します。異なるパーティションへの並行ロードで起動する事前分割ジョブにも、このルールが適用されます。

ジョブが完了または中止されると、その対象の物理パーティションで新しい分割や結合を実行できます。実行中の分割ジョブまたは結合ジョブがある間、テーブルは `TABLET_RESHARD` 状態を維持します。v4.2.1 以降、この状態でも、パーティション（一時パーティションを含む）の追加、削除、置換、パーティションの TRUNCATE、パーティションプロパティの変更、テーブル・パーティション・ロールアップ・列の名前変更、テーブルコメントの変更、および他のテーブルとの SWAP は実行できます。分割中または結合中のパーティション（一時パーティションを除く）は `DROP PARTITION ... FORCE` でのみ削除でき、削除後は復元できません。スキーマ変更などその他の ALTER TABLE ステートメントは、ジョブが終了するまで拒否されます。ジョブの状態は `information_schema.tablet_reshard_jobs` で確認できます。実行中のすべての分割ジョブと結合ジョブが完了または中止されると、テーブルは `NORMAL` 状態に戻ります。

処理に参加するすべての FE が、この並行実行ポリシーをサポートしている必要があります。古い FE バージョンへロールバックする前に、すべての分割ジョブと結合ジョブが完了または中止されるまで待ってください。

詳しい例については、[Tablet の分割または結合](#tablet-の分割または結合)を参照してください。

### 列の変更（列の追加/削除、列順の変更、列コメントの変更）

#### ネイティブ GEO 列（実験的）

FE で [`enable_experimental_geo_table`](../../../administration/configuration/FE_parameters/stats_storage.md#enable_experimental_geo_table)
を有効にすると、内部の永続 OLAP `DUPLICATE KEY` および `AGGREGATE KEY` テーブルに、`NULL` を許容する
`GEOGRAPHY` または `GEOMETRY('CRS')` の値列のみを `ADD COLUMN` または `ADD COLUMN (...)` で追加できます。
`AFTER` を使用でき、デフォルト値は省略するか `DEFAULT NULL` を指定します。
既存の行で追加した列を読み取ると、SQL の `NULL` が返されます。
一時テーブルでは `ALTER TABLE` はサポートされません。

`AGGREGATE KEY` テーブルの GEO 値列には、`REPLACE` または `REPLACE_IF_NOT_NULL` を指定します。
`CREATE TABLE` では `REPLACE` 列を `NOT NULL` と宣言できます。`ADD COLUMN` では既存行に SQL の `NULL` が返るため、追加する列は NULL 許容と宣言する必要があります。
`MODIFY COLUMN` では既存の集約方式を維持してください。`REPLACE_IF_NOT_NULL` の列は、作成時と変更時に通常の規則に従って NULL 許容になります。

`DROP COLUMN`、`RENAME COLUMN`、列の並べ替えには、テーブルタイプごとの通常の規則が適用されます。
`MODIFY COLUMN` では、GEO 列の位置やコメントを変更したり、既存の `NOT NULL` の GEO 列で NULL を許容するように変更したりできます。
型と CRS を含む GEO 記述子全体を維持してください。`MODIFY COLUMN` で列定義全体を指定する場合、`NULL` を明示した場合も、
NULL 許容性の指定を省略した場合も、列は NULL を許容します。`NOT NULL` を維持するには、明示的に指定し、デフォルト値を省略します。
`DEFAULT NULL` は NULL 許容列でのみ指定できます。NULL 許容の GEO 列を `NOT NULL` に変更することや、型変換、記述子の変更は
サポートされません。CRS 識別子の大文字と小文字は区別されませんが、
`EPSG:3857` と `EPSG:03857` は異なる CRS です。

#### 指定されたインデックスの指定された位置に列を追加する

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD COLUMN [IF NOT EXISTS] column_name column_type [KEY | agg_type] [DEFAULT "default_value"]
[AFTER column_name|FIRST]
[TO rollup_index_name]
[PROPERTIES ("key"="value", ...)]
```

注意:

1. 集計テーブルに値列を追加する場合、`agg_type` を指定する必要があります。
2. 重複キーテーブルのような非集計テーブルにキー列を追加する場合、`KEY` キーワードを指定する必要があります。集計テーブルでは、`agg_type` も `KEY` も指定されていない列は曖昧であるため拒否されます。キー列を作成するとテーブルの集計キーが変わり、既存データが書き換えられるためです。FE 設定項目 `allow_implicit_key_column_in_agg_add_column` を `true` に設定すると、以前のバージョンの動作に戻り、その列はキー列として作成されます。
3. 基本インデックスに既に存在する列をロールアップに追加することはできません。（必要に応じてロールアップを再作成できます。）
4. 共有データクラスタの Range 分散テーブルでは、Range ソートキーに加わるキー列の追加が、重複キー（Duplicate Key）テーブル、集計（Aggregate）テーブル、およびユニークキー（Unique Key）テーブルで v4.2 以降サポートされます。この操作はオンラインの書き換えをトリガーし、追加するキー列には定数の `DEFAULT` 値を指定する必要があります。主キー（Primary Key）テーブル、またはロールアップや同期マテリアライズドビューを持つテーブルではサポートされません。

`IF NOT EXISTS` を指定すると、StarRocks は大文字と小文字を区別せずに列名を比較し、対象インデックスに既に存在する列をスキップします。既存の列の型、デフォルト値、位置は変更されません。この句を指定しない場合、基本インデックスに既に存在する列を追加すると、従来どおりエラーになります。

括弧内の列リストでは、各列を個別に確認し、既存の列をスキップして存在しない列を追加します。同じ ALTER TABLE 文内で先に追加された列にも適用されます。各 ADD COLUMN 句に `IF NOT EXISTS` を個別に指定する必要があります。文のすべての列がスキップされ、文に他の句がない場合、その文は何も変更しません。`PROPERTIES` は適用されず、スキーマ変更タスクも作成されません。

文は通常の構文、列定義、対象インデックス、権限のチェックを引き続き満たす必要があり、`AFTER` で指定する列も存在する必要があります。スキップされた列は現在の位置のままです。`FIRST` や `AFTER` によって移動されることはなく、テーブルのキー列と値列の順序もチェックされません。たとえば重複キーテーブルでは、`v1` が存在しない場合、値列をキー列より前に配置できないため `ADD COLUMN IF NOT EXISTS v1 INT FIRST` はエラーになりますが、`v1` が既に存在する場合は何も変更せずに成功します。`IF NOT EXISTS` を指定しても、同じテーブルでスキーマ変更を同時に実行することはできません。進行中の変更が完了してから再実行してください。

`IF NOT EXISTS` は StarRocks ネイティブテーブルでのみサポートされます。

```sql
ALTER TABLE site_access ADD COLUMN IF NOT EXISTS new_col INT DEFAULT "0";
ALTER TABLE site_access ADD COLUMN IF NOT EXISTS (new_col INT DEFAULT "0", another_col INT DEFAULT "1");
```

#### 指定されたインデックスに複数の列を追加する

構文:

- 複数の列を追加する

  ```sql
  ALTER TABLE [<db_name>.]<tbl_name>
  ADD COLUMN [IF NOT EXISTS] (column_name1 column_type [KEY | agg_type] DEFAULT "default_value", ...)
  [TO rollup_index_name]
  [PROPERTIES ("key"="value", ...)]
  ```

- 複数の列を追加し、追加された列の位置を `AFTER` を使用して指定する

  ```sql
  ALTER TABLE [<db_name>.]<tbl_name>
  ADD COLUMN [IF NOT EXISTS] column_name1 column_type [KEY | agg_type] DEFAULT "default_value" AFTER column_name,
  ADD COLUMN [IF NOT EXISTS] column_name2 column_type [KEY | agg_type] DEFAULT "default_value" AFTER column_name
  [, ...]
  [TO rollup_index_name]
  [PROPERTIES ("key"="value", ...)]
  ```

注意:

1. 集計テーブルに値列を追加する場合、`agg_type` を指定する必要があります。

2. 非集計テーブルにキー列を追加する場合、`KEY` キーワードを指定する必要があります。集計テーブルでは、`agg_type` も `KEY` も指定されていない列は曖昧であるため拒否されます。FE 設定項目 `allow_implicit_key_column_in_agg_add_column` を `true` に設定すると、以前のバージョンの動作に戻ります。

3. 基本インデックスに既に存在する列をロールアップに追加することはできません。（必要に応じて別のロールアップを作成できます。）

4. 共有データクラスタの Range 分散テーブルでは、Range ソートキーに加わるキー列の追加が、重複キー（Duplicate Key）テーブル、集計（Aggregate）テーブル、およびユニークキー（Unique Key）テーブルで v4.2 以降サポートされます。この操作はオンラインの書き換えをトリガーし、追加するキー列には定数の `DEFAULT` 値を指定する必要があります。主キー（Primary Key）テーブル、またはロールアップや同期マテリアライズドビューを持つテーブルではサポートされません。

#### 生成列を追加する (v3.1 以降)

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD COLUMN [IF NOT EXISTS] col_name data_type [NULL] AS generation_expr [COMMENT 'string']
```

生成列を追加し、その式を指定できます。[生成列](../generated_columns.md) は、式の結果を事前に計算して保存するために使用でき、同じ複雑な式を持つクエリを大幅に高速化します。v3.1 以降、StarRocks は生成列をサポートしています。

#### 指定されたインデックスから列を削除する

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP COLUMN column_name
[FROM rollup_index_name];
```

注意:

1. パーティション列を削除することはできません。
2. 列が基本インデックスから削除された場合、ロールアップに含まれている場合も削除されます。
3. 共有データクラスタの Range 分散テーブルでは、キー列（Range ソートキー列）の削除が、重複キー（Duplicate Key）テーブルと集計（Aggregate）テーブル（集計テーブルは `REPLACE` または `REPLACE_IF_NOT_NULL` の値列が存在しない場合のみ）で v4.2 以降サポートされます。この操作はオンラインの書き換えをトリガーしてデータを再ソートし、集計テーブルでは縮小されたキーで再集計します。主キー（Primary Key）テーブルまたはユニークキー（Unique Key）テーブル、インデックスを持つ列（先にそのインデックスを削除してください）、またはロールアップや同期マテリアライズドビューを持つテーブルではサポートされません。

#### 列の型、位置、コメント、その他のプロパティを変更する

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
MODIFY COLUMN <column_name> 
[ column_type [ KEY | agg_type ] ] [ NULL | NOT NULL ] 
[ DEFAULT "<default_value>"] [ COMMENT "<new_column_comment>" ]
[ AFTER <column_name> | FIRST ]
[ FROM rollup_index_name ]
[ PROPERTIES ("key"="value", ...) ]
```

注意:

1. 集計モデルで値列を修正する場合、`agg_type` を指定する必要があります。
2. 非集計モデルでキー列を修正する場合、`KEY` キーワードを指定する必要があります。
3. データ型、デフォルト値、NULL 許容性、および位置を変更する場合は、ステートメント内でカラムの完全な定義を指定する必要があります。
4. カラムのコメントのみを変更する場合は——`MODIFY COLUMN <column_name> COMMENT 「<new_column_comment>」` の構文でも、コメントのみが異なる完全な列定義でも——メタデータのみが変更され、スキーマ変更タスクは開始されません。これは主キー列、キー列、および通常の列に適用されます。完全な定義がカラムの他の属性も変更する場合は、通常通りスキーマ変更タスクが開始されます。
5. パーティション列は修正できません。
6. 現在サポートされている変換の種類（精度の損失はユーザーが保証します）:

   - TINYINT/SMALLINT/INT/BIGINT を TINYINT/SMALLINT/INT/BIGINT/DOUBLE に変換します。
   - TINYINT/SMALLINT/INT/BIGINT/LARGEINT/FLOAT/DOUBLE/DECIMAL を VARCHAR に変換します。VARCHAR は最大長の修正をサポートします。
   - VARCHAR を TINYINT/SMALLINT/INT/BIGINT/LARGEINT/FLOAT/DOUBLE に変換します。
   - VARCHAR を DATE に変換します（現在、6つの形式をサポートしています: "%Y-%m-%d", "%y-%m-%d", "%Y%m%d", "%y%m%d", "%Y/%m/%d", "%y/%m/%d"）。
   - DATETIME を DATE に変換します（年-月-日情報のみが保持されます。例: `2019-12-09 21:47:05` `<-->` `2019-12-09`）。
   - DATE を DATETIME に変換します（時、分、秒をゼロに設定します。例: `2019-12-09` `<-->` `2019-12-09 00:00:00`）。
   - FLOAT を DOUBLE に変換します。
   - INT を DATE に変換します（INT データの変換に失敗した場合、元のデータはそのままです）。

7. NULL から NOT NULL への変換はサポートされていません。
8. 単一のMODIFY COLUMN句で複数のプロパティを変更できます。ただし、一部のプロパティの組み合わせはサポートされていません。

#### 指定されたインデックスの列を再配置する

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ORDER BY (column_name1, column_name2, ...)
[FROM rollup_index_name]
[PROPERTIES ("key"="value", ...)]
```

注意:

- インデックス内のすべての列を記述する必要があります。
- 値列はキー列の後にリストされます。

#### ソートキーの修正

v3.0 以降、主キーテーブルのソートキーを修正できます。v3.3 では、このサポートが重複キーテーブル、集計テーブル、およびユニークキーテーブルに拡張されました。

重複キーテーブルおよび主キーテーブルのソートキーは、任意のソート列の組み合わせにすることができます。集計テーブルおよびユニークキーテーブルのソートキーは、すべてのキー列を含む必要がありますが、列の順序はキー列と同じである必要はありません。

構文:

```SQL
ALTER TABLE [<db_name>.]<table_name>
[ order_desc ]

order_desc ::=
    ORDER BY <column_name> [, <column_name> ...]
```

例: 主キーテーブルのソートキーを修正する。

例えば、元のテーブルは主キーテーブルで、ソートキーと主キーが結合されており、`dt, order_id` です。

```SQL
create table orders (
    dt date NOT NULL,
    order_id bigint NOT NULL,
    user_id int NOT NULL,
    merchant_id int NOT NULL,
    good_id int NOT NULL,
    good_name string NOT NULL,
    price int NOT NULL,
    cnt int NOT NULL,
    revenue int NOT NULL,
    state tinyint NOT NULL
) PRIMARY KEY (dt, order_id)
PARTITION BY date_trunc('day', dt)
DISTRIBUTED BY HASH(order_id);
```

ソートキーを主キーから分離し、ソートキーを `dt, revenue, state` に修正します。

```SQL
ALTER TABLE orders ORDER BY (dt, revenue, state);
```

#### STRUCT 列を修正してフィールドを追加または削除する

<Beta />

v3.2.10 および v3.3.2 以降、StarRocks は STRUCT 列を修正してフィールドを追加または削除することをサポートしています。これはネストされたフィールドや ARRAY タイプ内のフィールドに適用されます。

構文:

```sql
-- フィールドを追加する
ALTER TABLE [<db_name>.]<tbl_name> MODIFY COLUMN <column_name>
ADD FIELD field_path field_desc

-- フィールドを削除する
ALTER TABLE [<db_name>.]<tbl_name> MODIFY COLUMN <column_name>
DROP FIELD field_path

field_path ::= [ { <field_name>. | [*]. } [ ... ] ]<field_name>

  -- ここで `[*]` は全体として事前定義されたシンボルであり、ARRAY タイプ内にネストされた STRUCT タイプのフィールドを追加または削除する際に、ARRAY フィールド内のすべての要素を表します。
  -- 詳細な情報は、`field_path` のパラメータ説明と例を参照してください。

field_desc ::= <field_type> [ AFTER <prior_field_name> | FIRST ]
```

パラメータ:

- `field_path`: 追加または削除するフィールド。これは単純なフィールド名であり、トップディメンションフィールドを示します。例えば、`new_field_name` や、ネストされたフィールドを表すカラムアクセスパスで、例えば `lv1_k1.lv2_k2.[*].new_field_name` です。
- `[*]`: STRUCT タイプが ARRAY タイプ内にネストされている場合、`[*]` は ARRAY フィールド内のすべての要素を表します。これは、ARRAY フィールドの下にネストされたすべての STRUCT 要素にフィールドを追加または削除するために使用されます。
- `prior_field_name`: 新しく追加されたフィールドの前にあるフィールド。AFTER キーワードと組み合わせて新しいフィールドの順序を指定するために使用されます。FIRST キーワードが使用される場合、このパラメータを指定する必要はありません。新しいフィールドが最初のフィールドであることを示します。`prior_field_name` のディメンションは `field_path`（具体的には、`new_field_name` の前の部分、つまり `level1_k1.level2_k2.[*]`）によって決定され、明示的に指定する必要はありません。

`field_path` の例:

- STRUCT 列内にネストされた STRUCT フィールドのサブフィールドを追加または削除する。

  例えば、`fx stuct<c1 int, c2 struct <v1 int, v2 int>>` という列があるとします。`c2` の下に `v3` フィールドを追加する構文は次のとおりです:

  ```SQL
  ALTER TABLE tbl MODIFY COLUMN fx ADD FIELD c2.v3 INT
  ```

  この操作の後、列は `fx stuct<c1 int, c2 struct <v1 int, v2 int, v3 int>>` になります。

- ARRAY フィールド内にネストされたすべての STRUCT フィールドにサブフィールドを追加または削除する。

  例えば、`fx struct<c1 int, c2 array<struct <v1 int, v2 int>>>` という列があるとします。フィールド `c2` は ARRAY タイプで、2つのフィールド `v1` と `v2` を持つ STRUCT を含んでいます。ネストされた STRUCT に `v3` フィールドを追加する構文は次のとおりです:

  ```SQL
  ALTER TABLE tbl MODIFY COLUMN fx ADD FIELD c2.[*].v3 INT
  ```

  この操作の後、列は `fx struct<c1 int, c2 array<struct <v1 int, v2 int, v3 int>>>` になります。

詳細な使用方法については、[Example - Column -14](#column) を参照してください。

:::note

- 現在、この機能は共有なしクラスタでのみサポートされています。
- テーブルには `fast_schema_evolution` プロパティが有効である必要があります。
- STRUCT タイプ内の MAP サブフィールドの値タイプを変更することはサポートされていません。値タイプが ARRAY、STRUCT、または MAP のいずれであっても同様です。
- 新しく追加されたフィールドにはデフォルト値や Nullable などの属性を指定することはできません。デフォルトで Nullable であり、デフォルト値は null です。
- この機能を使用した後、この機能をサポートしていないバージョンにクラスタを直接ダウングレードすることはできません。

:::

### ロールアップの修正

#### ロールアップの作成

構文:

```SQL
ALTER TABLE [<db_name>.]<tbl_name> 
ADD ROLLUP rollup_name (column_name1, column_name2, ...)
[ORDER BY (column_name1, column_name2, ...)]
[FROM from_index_name]
[PROPERTIES ("key"="value", ...)]
```

PROPERTIES: タイムアウト時間を設定することをサポートしています。デフォルトのタイムアウト時間は1日です。

`ORDER BY`: ベーステーブルのソートキーとは異なる、ロールアップ独自のソートキーを定義します。共有データクラスタの Range 分散テーブルでのみサポートされます（v4.2 以降）。ロールアップの先頭ソートキー列でフィルタまたは集計を行うクエリがロールアップで処理されるようになります。以下の制限があります。

- テーブルは重複キー（Duplicate Key）テーブル、集計（Aggregate）テーブル、またはユニークキー（Unique Key）テーブルである必要があります。主キー（Primary Key）テーブルはサポートされません。
- v4.2.1 以降、`colocate_with` を設定したテーブルでロールアップを作成できます。このようなテーブルでは、ロールアップの `ORDER BY` は、コロケーション対象の列を同じ順序・同じ型のまま先頭に含む必要があります。
- ロールアップのソートキーに含まれる列は削除できず、その型も変更できません。許可される変更は、高速スキーマ進化（Fast Schema Evolution）で適用される、VARCHAR 列の長さだけを増やす変更（列の位置やその他の属性を同時に変更しないもの）に限られます。この種のロールアップでは `ORDER BY ... FROM <rollup>` はサポートされません。
- この種のロールアップは複数追加できます。各 `ALTER TABLE` 文で 1 つのロールアップを追加します（複数追加するには文を分けて実行してください）。ロールアップは常にベースインデックスから作成され、`FROM <別のロールアップ>` はサポートされません。

例:

```SQL
ALTER TABLE [<db_name>.]<tbl_name> 
ADD ROLLUP r1(col1,col2) from r0;
```

例: 共有データクラスタの Range 分散テーブルに、独立したソートキーを持つロールアップを作成します。

```SQL
ALTER TABLE example_db.my_table
ADD ROLLUP r_reorder (k1, k2, v1) ORDER BY (k2, k1);
```

#### バッチでロールアップを作成する

構文:

```SQL
ALTER TABLE [<db_name>.]<tbl_name>
ADD ROLLUP [rollup_name (column_name1, column_name2, ...)
[FROM from_index_name]
[PROPERTIES ("key"="value", ...)],...];
```

例:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD ROLLUP r1(col1,col2) from r0, r2(col3,col4) from r0;
```

注意:

1. `from_index_name` が指定されていない場合、デフォルトでベースインデックスから作成されます。
2. ロールアップテーブルの列は、`from_index` に存在する列でなければなりません。
3. プロパティでは、ストレージ形式を指定できます。詳細は CREATE TABLE を参照してください。

#### ロールアップの削除

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP ROLLUP rollup_name [PROPERTIES ("key"="value", ...)];
```

例:

```sql
ALTER TABLE [<db_name>.]<tbl_name> DROP ROLLUP r1;
```

#### バッチでロールアップを削除する

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP ROLLUP [rollup_name [PROPERTIES ("key"="value", ...)],...];
```

例:

```sql
ALTER TABLE [<db_name>.]<tbl_name> DROP ROLLUP r1, r2;
```

注意: ベースインデックスを削除することはできません。

### インデックスの修正

次のインデックスを作成または削除できます:
- [Bitmap index](../../../table_design/indexes/Bitmap_index.md)
- [N-Gram bloom filter index](../../../table_design/indexes/Ngram_Bloom_Filter_Index.md)
- [Full-Text inverted index](../../../table_design/indexes/inverted_index.md)
- [Vector index](../../../table_design/indexes/vector_index.md)

#### インデックスの作成

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
ADD INDEX index_name (column) [USING { BITMAP | NGRAMBF | GIN | VECTOR } ] [COMMENT '<comment>']
```

これらのインデックスの作成に関する詳細な指示と例については、上記の対応するチュートリアルを参照してください。

#### インデックスの削除

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP INDEX index_name;
```

### テーブルプロパティの修正

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
SET ("key" = "value")
```

現在、StarRocks は次のテーブルプロパティの修正をサポートしています:

- `replication_num`
- `default.replication_num`
- `default.storage_medium`
- 動的パーティション化関連のプロパティ
- `enable_persistent_index`
- `bloom_filter_columns`
- `colocate_with`
- `bucket_size` (v3.2 以降でサポート)
- `base_compaction_forbidden_time_ranges` (v3.2.13 以降でサポート)
- `enable_statistic_auto_collect`
- `tablet_reshard_target_size` (Range 分散テーブルのみ。`""` に設定すると削除されます)。[Tablet サイズの調整](#tablet-サイズの調整) を参照してください。v4.2.1 以降でサポートされています。

以下のプロパティは、テーブルの内部バイナリログ（Binlog）を制御します。Binlog はshared-nothing クラスターの Duplicate Key テーブルでのみサポートされます。これらのプロパティでは、CDC による変更の購読や MySQL からのデータの取り込みは設定できません。

- `binlog_enable` は Binlog を有効にするかどうかを指定します。デフォルトは `false` です。
- `binlog_ttl_second` は Binlog の保持期間を秒単位で指定します。
- `binlog_max_size` は Tablet ごとの保持容量のしきい値をバイト単位で指定します。Binlog ファイルと、それらが参照する Rowset のサイズが含まれます。

保持期間と保持容量のデフォルト値は、それぞれ同名の FE 設定項目から取得されます。`SHOW CREATE TABLE` でテーブルの設定を確認できます。

:::note

- ほとんどの場合、一度に1つのプロパティのみを修正することが許可されています。これらのプロパティが同じプレフィックスを持つ場合にのみ、一度に複数のプロパティを修正することができます。現在、`dynamic_partition.` と `binlog_` のみがサポートされています。
- 上記の列に対する操作にマージすることによってプロパティを修正することもできます。詳細は [以下の例](#examples) を参照してください。

:::

### スワップ

スワップは2つのテーブルをアトミックに交換することをサポートします。

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
SWAP WITH <tbl_name>;
```

:::note
- OLAP テーブル間のユニークキーと外部キーの制約は、スワップ中に検証され、スワップされる2つのテーブルの制約が一致していることを確認します。不一致が検出された場合、エラーが返されます。不一致が検出されない場合、ユニークキーと外部キーの制約は自動的にスワップされます。
- スワップされるテーブルに依存するマテリアライズドビューは自動的に非アクティブに設定され、そのユニークキーと外部キーの制約は削除され、利用できなくなります。
:::

### 手動コンパクション (v3.1 以降)

StarRocks は、ロードされたデータの異なるバージョンをマージするためにコンパクションメカニズムを使用します。この機能は、小さなファイルを大きなファイルに結合することができ、クエリパフォーマンスを効果的に向上させます。

v3.1 以前は、コンパクションは2つの方法で実行されていました:

- システムによる自動コンパクション: コンパクションは BE レベルでバックグラウンドで実行されます。ユーザーはコンパクションのためにデータベースやテーブルを指定することはできません。
- ユーザーは HTTP インターフェースを呼び出してコンパクションを実行できます。

v3.1 以降、StarRocks はユーザーが SQL コマンドを実行して手動でコンパクションを実行できる SQL インターフェースを提供します。特定のテーブルまたはパーティションを選択してコンパクションを実行することができます。これにより、コンパクションプロセスに対する柔軟性と制御が向上します。

共有データクラスタは v3.3.0 以降でこの機能をサポートしています。

共有データの主キーテーブルに対する Base Compaction は v4.1.4 からサポートされています。`ALTER TABLE ... COMPACT` で手動 Compaction を要求でき、`BASE` キーワードの追加は不要です。v4.1.7 以降の `lake_pk_compaction_base_enable_delete_trigger` は自動トリガーだけを制御し、`false` にしても手動要求には影響しません。手動要求は 2 つの削除しきい値も回避します。削除行がないタブレットは通常の Compaction 選択にフォールバックします。要求は非同期で、1 回でタブレット全体がマージされるとは限りません。[主キーテーブルの Base Compaction](../../../administration/management/compaction.md#primary-key-base-compaction)を参照してください。

> **注意**
>
> [`base_compaction_forbidden_time_ranges`](./CREATE_TABLE.md#ベースコンパクションの禁止) の v3.2.13 での対応は、共有なしの非主キーテーブルが対象です。4.1 系列では、共有データテーブルにこのプロパティを設定できません。共有データの自動 Base Compaction の時間帯と最小間隔の制限は v4.2 からサポートされています。手動の `ALTER TABLE ... COMPACT` はこれらの制限を回避します。

構文:

```SQL
ALTER TABLE <tbl_name> [ BASE | CUMULATIVE ] COMPACT [ <partition_name> | ( <partition1_name> [, <partition2_name> ...] ) ]
```

つまり:

```SQL
-- テーブル全体でコンパクションを実行します。
ALTER TABLE <tbl_name> COMPACT

-- 単一のパーティションでコンパクションを実行します。
ALTER TABLE <tbl_name> COMPACT <partition_name>

-- 複数のパーティションでコンパクションを実行します。
ALTER TABLE <tbl_name> COMPACT (<partition1_name>[,<partition2_name>,...])

-- 累積コンパクションを実行します。
ALTER TABLE <tbl_name> CUMULATIVE COMPACT (<partition1_name>[,<partition2_name>,...])

-- ベースコンパクションを実行します。
ALTER TABLE <tbl_name> BASE COMPACT (<partition1_name>[,<partition2_name>,...])
```

共有なしクラスタでは、`information_schema.be_compactions` で Compaction の結果を確認できます。共有データクラスタでは、`SHOW PROC '/compactions'` でタスク状態、`information_schema.be_cloud_native_compactions` でタブレットの実行詳細を確認します。[Compaction タスクの表示](../../../administration/management/compaction.md#compaction-タスクの表示)を参照してください。

### 主キー永続性インデックスの削除 (v3.3.9 以降)

構文:

```sql
ALTER TABLE [<db_name>.]<tbl_name>
DROP PERSISTENT INDEX ON TABLETS(<tablet_id>[, <tablet_id>, ...]);
```
> **注意**
>
> StarRocks は、共有データクラスタのクラウドネイティブな主キーテーブルの永続性インデックスの削除のみをサポートしています。

## 例

### テーブル

1. テーブルのデフォルトのレプリカ数を修正します。これは新しく追加されたパーティションのデフォルトのレプリカ数として使用されます。

    ```sql
    ALTER TABLE example_db.my_table
    SET ("default.replication_num" = "2");
    ```

2. 単一パーティションテーブルの実際のレプリカ数を修正します。

    ```sql
    ALTER TABLE example_db.my_table
    SET ("replication_num" = "3");
    ```

3. レプリカ間のデータ書き込みとレプリケーションモードを修正します。

    ```sql
    ALTER TABLE example_db.my_table
    SET ("replicated_storage" = "false");
    ```

   この例では、レプリカ間のデータ書き込みとレプリケーションモードを「リーダーレスレプリケーション」に設定します。これは、データがプライマリとセカンダリのレプリカを区別せずに同時に複数のレプリカに書き込まれることを意味します。詳細については、[CREATE TABLE](CREATE_TABLE.md) の `replicated_storage` パラメータを参照してください。

### パーティション

1. パーティションを追加し、デフォルトのバケッティングモードを使用します。既存のパーティションは [MIN, 2013-01-01) です。追加されるパーティションは [2013-01-01, 2014-01-01) です。

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES LESS THAN ("2014-01-01");
    ```

2. パーティションを追加し、新しいバケット数を使用します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES LESS THAN ("2015-01-01")
    DISTRIBUTED BY HASH(k1);
    ```

3. パーティションを追加し、新しいレプリカ数を使用します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES LESS THAN ("2015-01-01")
    ("replication_num"="1");
    ```

4. パーティションのレプリカ数を修正します。

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY PARTITION p1 SET("replication_num"="1");
    ```

5. 指定されたパーティションのレプリカ数をバッチで修正します。

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY PARTITION (p1, p2, p4) SET("replication_num"="1");
    ```

6. すべてのパーティションの記憶媒体をバッチで修正します。

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY PARTITION (*) SET("storage_medium"="HDD");
    ```

7. パーティションを削除します。

    ```sql
    ALTER TABLE example_db.my_table
    DROP PARTITION p1;
    ```

8. 上限と下限を持つパーティションを追加します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD PARTITION p1 VALUES [("2014-01-01"), ("2014-02-01"));
    ```

### ロールアップ

1. ベースインデックス (k1,k2,k3,v1,v2) に基づいてロールアップ `example_rollup_index` を作成します。カラムベースのストレージが使用されます。

    ```sql
    ALTER TABLE example_db.my_table
    ADD ROLLUP example_rollup_index(k1, k3, v1, v2)
    PROPERTIES("storage_type"="column");
    ```

2. `example_rollup_index(k1,k3,v1,v2)` に基づいてロールアップ `example_rollup_index2` を作成します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD ROLLUP example_rollup_index2 (k1, v1)
    FROM example_rollup_index;
    ```

3. ベースインデックス (k1, k2, k3, v1) に基づいてロールアップ `example_rollup_index3` を作成します。ロールアップのタイムアウト時間は1時間に設定されています。

    ```sql
    ALTER TABLE example_db.my_table
    ADD ROLLUP example_rollup_index3(k1, k3, v1)
    PROPERTIES("storage_type"="column", "timeout" = "3600");
    ```

4. ロールアップ `example_rollup_index2` を削除します。

    ```sql
    ALTER TABLE example_db.my_table
    DROP ROLLUP example_rollup_index2;
    ```

### 列

1. `example_rollup_index` の `col1` 列の後にキー列 `new_col`（非集計列）を追加します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT KEY DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

2. `example_rollup_index` の `col1` 列の後に値列 `new_col`（非集計列）を追加します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

3. `example_rollup_index` の `col1` 列の後にキー列 `new_col`（集計列）を追加します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT KEY DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

4. `example_rollup_index` の `col1` 列の後に値列 `new_col SUM`（集計列）を追加します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN new_col INT SUM DEFAULT "0" AFTER col1
    TO example_rollup_index;
    ```

5. `example_rollup_index` に複数の列を追加します（集計）。

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN (col1 INT DEFAULT "1", col2 FLOAT SUM DEFAULT "2.3")
    TO example_rollup_index;
    ```

6. `example_rollup_index` に複数の列を追加し、`AFTER` を使用して追加された列の位置を指定します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN col1 INT DEFAULT "1" AFTER `k1`,
    ADD COLUMN col2 FLOAT SUM AFTER `v2`
    TO example_rollup_index;
    ```

7. `example_rollup_index` から列を削除します。

    ```sql
    ALTER TABLE example_db.my_table
    DROP COLUMN col2
    FROM example_rollup_index;
    ```

8. ベースインデックスの `col1` の列タイプを BIGINT に修正し、`col2` の後に配置します。

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY COLUMN col1 BIGINT DEFAULT "1" AFTER col2;
    ```

9. ベースインデックスの `val1` 列の最大長を 32 から 64 に修正します。

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY COLUMN val1 VARCHAR(64) REPLACE DEFAULT "abc";
    ```

10. `example_rollup_index` の列を再配置します。元の列の順序は k1, k2, k3, v1, v2 です。

    ```sql
    ALTER TABLE example_db.my_table
    ORDER BY (k3,k1,k2,v2,v1)
    FROM example_rollup_index;
    ```

11. 一度に2つの操作（ADD COLUMN と ORDER BY）を実行します。

    ```sql
    ALTER TABLE example_db.my_table
    ADD COLUMN v2 INT MAX DEFAULT "0" AFTER k2 TO example_rollup_index,
    ORDER BY (k3,k1,k2,v2,v1) FROM example_rollup_index;
    ```

12. テーブルのブルームフィルター列を修正します。

     ```sql
     ALTER TABLE example_db.my_table
     SET ("bloom_filter_columns"="k1,k2,k3");
     ```

     この操作は、上記の列操作にマージすることもできます（複数の句の構文がわずかに異なることに注意してください）。

     ```sql
     ALTER TABLE example_db.my_table
     DROP COLUMN col2
     PROPERTIES ("bloom_filter_columns"="k1,k2,k3");
     ```

13. 単一のステートメントで複数の列のデータタイプを修正します。

    ```sql
    ALTER TABLE example_db.my_table
    MODIFY COLUMN k1 VARCHAR(100) KEY NOT NULL,
    MODIFY COLUMN v2 DOUBLE DEFAULT "1" AFTER v1;
    ```

14. STRUCT 型データのフィールドを追加および削除します。

    **前提条件**: テーブルを作成し、1行のデータを挿入します。

    ```sql
    CREATE TABLE struct_test(
        c0 INT,
        c1 STRUCT<v1 INT, v2 STRUCT<v4 INT, v5 INT>, v3 INT>,
        c2 STRUCT<v1 INT, v2 ARRAY<STRUCT<v3 INT, v4 STRUCT<v5 INT, v6 INT>>>>
    )
    DUPLICATE KEY(c0)
    DISTRIBUTED BY HASH(`c0`) BUCKETS 1
    PROPERTIES (
        "fast_schema_evolution" = "true"
    );
    INSERT INTO struct_test VALUES (
        1, 
        ROW(1, ROW(2, 3), 4), 
        ROW(5, [ROW(6, ROW(7, 8)), ROW(9, ROW(10, 11))])
    );
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v4":2,"v5":3},"v3":4}
    c2: {"v1":5,"v2":[{"v3":6,"v4":{"v5":7,"v6":8}},{"v3":9,"v4":{"v5":10,"v6":11}}]}
    ```

    - STRUCT 型の列に新しいフィールドを追加します。

    ```sql
    ALTER TABLE struct_test MODIFY COLUMN c1 ADD FIELD v4 INT AFTER v2;
    ```

    ```plain
    mysql> SELECT * FROM struct_test\G
    *************************** 1. row ***************************
    c0: 1
    c1: {"v1":1,"v2":{"v4":2,"v5":3},"v4":null,"v3":4}
    c2: {"v1":5,"v2":[{"v3":6,"v4":{"v5":7,"v6":8}},{"v3":9,"v4":{"v5":10,"v6":11}}]}
    ```

    - ネストされた STRUCT 型に新しいフィールドを追加します。

```sql
ALTER TABLE struct_test MODIFY COLUMN c1 ADD FIELD v2.v6 INT FIRST;
```

```plain
mysql> SELECT * FROM struct_test\G
*************************** 1. row ***************************
c0: 1
c1: {"v1":1,"v2":{"v6":null,"v4":2,"v5":3},"v4":null,"v3":4}
c2: {"v1":5,"v2":[{"v3":6,"v4":{"v5":7,"v6":8}},{"v3":9,"v4":{"v5":10,"v6":11}}]}
```

- 配列内の STRUCT 型に新しいフィールドを追加します。

```sql
ALTER TABLE struct_test MODIFY COLUMN c2 ADD FIELD v2.[*].v7 INT AFTER v3;
```

```plain
mysql> SELECT * FROM struct_test\G
*************************** 1. row ***************************
c0: 1
c1: {"v1":1,"v2":{"v6":null,"v4":2,"v5":3},"v4":null,"v3":4}
c2: {"v1":5,"v2":[{"v3":6,"v7":null,"v4":{"v5":7,"v6":8}},{"v3":9,"v7":null,"v4":{"v5":10,"v6":11}}]}
```

- STRUCT 型の列からフィールドを削除します。

```sql
ALTER TABLE struct_test MODIFY COLUMN c1 DROP FIELD v3;
```

```plain
mysql> SELECT * FROM struct_test\G
*************************** 1. row ***************************
c0: 1
c1: {"v1":1,"v2":{"v6":null,"v4":2,"v5":3},"v4":null}
c2: {"v1":5,"v2":[{"v3":6,"v7":null,"v4":{"v5":7,"v6":8}},{"v3":9,"v7":null,"v4":{"v5":10,"v6":11}}]}
```

- ネストされた STRUCT 型からフィールドを削除します。

```sql
ALTER TABLE struct_test MODIFY COLUMN c1 DROP FIELD v2.v4;
```

```plain
mysql> SELECT * FROM struct_test\G
*************************** 1. row ***************************
c0: 1
c1: {"v1":1,"v2":{"v6":null,"v5":3},"v4":null}
c2: {"v1":5,"v2":[{"v3":6,"v7":null,"v4":{"v5":7,"v6":8}},{"v3":9,"v7":null,"v4":{"v5":10,"v6":11}}]}
```

- 配列内の STRUCT 型からフィールドを削除します。

```sql
ALTER TABLE struct_test MODIFY COLUMN c2 DROP FIELD v2.[*].v3;
```

```plain
mysql> SELECT * FROM struct_test\G
*************************** 1. row ***************************
c0: 1
c1: {"v1":1,"v2":{"v6":null,"v5":3},"v4":null}
c2: {"v1":5,"v2":[{"v7":null,"v4":{"v5":7,"v6":8}},{"v7":null,"v4":{"v5":10,"v6":11}}]}
```

### テーブルプロパティ

1. テーブルのコロケートプロパティを修正します。

     ```sql
     ALTER TABLE example_db.my_table
     SET ("colocate_with" = "t1");
     ```

2. テーブルの動的パーティションプロパティを修正します。

     ```sql
     ALTER TABLE example_db.my_table
     SET ("dynamic_partition.enable" = "false");
     ```

     動的パーティションプロパティが設定されていないテーブルに動的パーティションプロパティを追加する必要がある場合、すべての動的パーティションプロパティを指定する必要があります。

     ```sql
     ALTER TABLE example_db.my_table
     SET (
         "dynamic_partition.enable" = "true",
         "dynamic_partition.time_unit" = "DAY",
         "dynamic_partition.end" = "3",
         "dynamic_partition.prefix" = "p",
         "dynamic_partition.buckets" = "32"
         );
     ```

3. テーブルの記憶媒体プロパティを修正します。

     ```sql
     ALTER TABLE example_db.my_table SET("default.storage_medium"="SSD");
     ```

### 名前変更

1. `table1` を `table2` に名前変更します。

    ```sql
    ALTER TABLE table1 RENAME table2;
    ```

2. `example_table` のロールアップ `rollup1` を `rollup2` に名前変更します。

    ```sql
    ALTER TABLE example_table RENAME ROLLUP rollup1 rollup2;
    ```

3. `example_table` のパーティション `p1` を `p2` に名前変更します。

    ```sql
    ALTER TABLE example_table RENAME PARTITION p1 p2;
    ```

### インデックス

1. `table1` の `siteid` 列にビットマップインデックスを作成します。

    ```sql
    ALTER TABLE table1
    ADD INDEX index_1 (siteid) USING BITMAP COMMENT 'site_id_bitmap';
    ```

2. `table1` の `siteid` 列のビットマップインデックスを削除します。

    ```sql
    ALTER TABLE table1
    DROP INDEX index_1;
    ```

### スワップ

`table1` と `table2` のアトミックスワップ。

```sql
ALTER TABLE table1 SWAP WITH table2
```

### 手動コンパクション

```sql
CREATE TABLE compaction_test( 
    event_day DATE,
    pv BIGINT)
DUPLICATE KEY(event_day)
PARTITION BY date_trunc('month', event_day)
DISTRIBUTED BY HASH(event_day) BUCKETS 8
PROPERTIES("replication_num" = "3");

INSERT INTO compaction_test VALUES
('2023-02-14', 2),
('2033-03-01',2);
{'label':'insert_734648fa-c878-11ed-90d6-00163e0dcbfc', 'status':'VISIBLE', 'txnId':'5008'}

INSERT INTO compaction_test VALUES
('2023-02-14', 2),('2033-03-01',2);
{'label':'insert_85c95c1b-c878-11ed-90d6-00163e0dcbfc', 'status':'VISIBLE', 'txnId':'5009'}

ALTER TABLE compaction_test COMPACT;

ALTER TABLE compaction_test COMPACT p203303;

ALTER TABLE compaction_test COMPACT (p202302,p203303);

ALTER TABLE compaction_test CUMULATIVE COMPACT (p202302,p203303);

ALTER TABLE compaction_test BASE COMPACT (p202302,p203303);
```

### 主キー永続性インデックスの削除

共有データクラスタの主キーテーブル `db1.test_tbl` のタブレット `100` と `101` の永続性インデックスを削除します。

```sql
ALTER TABLE db1.test_tbl DROP PERSISTENT INDEX ON TABLETS (100, 101);
```

### Tablet の分割または結合

- 表内にあるすべての条件を満たすタブレットを、テーブルの目標サイズ (デフォルトは 10 GB) に従って分割する。

```SQL
ALTER TABLE table1 SPLIT TABLETS;
```

- パーティション内にあるすべての条件を満たすタブレットを分割する。

```SQL
ALTER TABLE table1 SPLIT TABLETS
PARTITION (p1);
```

- ID ごとに特定のタブレットを分割する。

```SQL
ALTER TABLE table1 SPLIT TABLETS
(9588955, 9588956, 9588957);
```

- 表内にあるすべての条件を満たすタブレットを、2 GB を目標サイズとして結合する。

```SQL
ALTER TABLE table1 MERGE TABLETS
PROPERTIES (
    "tablet_reshard_target_size"="2147483648");
```

- パーティション内にあるすべての条件を満たすタブレットを結合する。

```SQL
ALTER TABLE table1 MERGE TABLETS
PARTITIONS (p1, p2, p3)
PROPERTIES (
    "tablet_reshard_target_size"="2147483648");
```

- ID ごとに特定のタブレットを結合する。

```SQL
ALTER TABLE table1 MERGE TABLETS
(9588955, 9588956, 9588957)
(9588958, 9588959);
```

## 参考文献

- [CREATE TABLE](CREATE_TABLE.md)
- [SHOW CREATE TABLE](SHOW_CREATE_TABLE.md)
- [SHOW TABLES](SHOW_TABLES.md)
- [SHOW ALTER TABLE](SHOW_ALTER.md)
- [DROP TABLE](DROP_TABLE.md)
