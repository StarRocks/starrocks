---
displayed_sidebar: docs
description: "非同期マテリアライズドビューの名前変更、リフレッシュ戦略、ステータス、プロパティを変更します。"
products: [oss, enterprise, cloud, anywhere]
---

# ALTER MATERIALIZED VIEW

## 説明

このSQLステートメントは以下のことができます:

- 非同期マテリアライズドビューの名前を変更します。
- 非同期マテリアライズドビューのリフレッシュ戦略を変更します。
- 非同期マテリアライズドビューのステータスをアクティブまたは非アクティブに変更します。
- 2つの非同期マテリアライズドビュー間でのアトミックスワップを実行します。
- Range 分散の非同期マテリアライズドビューのソートキーを、再作成せずにオンラインで変更します（v4.2 以降でサポート）。
- 非同期マテリアライズドビューのプロパティを変更します。

  このSQLステートメントを使用して、以下のプロパティを変更できます:

  - `bloom_filter_columns`
  - `partition_ttl_number`
  - `partition_refresh_number`
  - `partition_refresh_strategy`
  - `enable_mv_mirror_base_partition`（単方向のみ：`false` から `true` への有効化のみサポート）
  - `resource_group`
  - `auto_refresh_partitions_limit`
  - `excluded_trigger_tables`
  - `mv_rewrite_staleness_second`
  - `unique_constraints`
  - `foreign_key_constraints`
  - `colocate_with`
  - `excluded_refresh_tables`
  - `file_bundling`（共有データクラスタのみ、v4.2.1 以降でサポート）
  - すべてのセッション変数関連のプロパティ。セッション変数については、[System variables](../../System_variable.md)を参照してください。

:::tip

- この操作には、対象のマテリアライズドビューに対するALTER権限が必要です。[GRANT](../account-management/GRANT.md)の指示に従って、この権限を付与できます。
- ALTER MATERIALIZED VIEWは、マテリアライズドビューの構築に使用されるクエリステートメントを直接変更することをサポートしていません。新しいマテリアライズドビューを構築し、ALTER MATERIALIZED VIEW SWAP WITHを使用して元のものと交換できます。

:::

## 構文

```SQL
ALTER MATERIALIZED VIEW [db_name.]<mv_name> 
    { RENAME [db_name.]<new_mv_name> 
    | REFRESH <new_refresh_scheme_desc> 
    | ACTIVE | INACTIVE 
    | SWAP WITH [db_name.]<mv2_name>
    | ORDER BY (<column_name> [, <column_name> ...])
    | SET ( "<key>" = "<value>"[,...]) }
```

## パラメータ

| **パラメータ**          | **必須**    | **説明**                                                      |
| ----------------------- | ------------ | ------------------------------------------------------------ |
| mv_name                 | yes          | 変更するマテリアライズドビューの名前。                        |
| new_refresh_scheme_desc | no           | 新しいリフレッシュ戦略。詳細は[SQL Reference - CREATE MATERIALIZED VIEW - Parameters](CREATE_MATERIALIZED_VIEW.md#parameters)を参照してください。 |
| new_mv_name             | no           | マテリアライズドビューの新しい名前。                          |
| ACTIVE                  | no           | マテリアライズドビューのステータスをアクティブに設定します。StarRocksは、ベーステーブルが変更された場合（例: 削除され再作成された場合）、元のメタデータが変更されたベーステーブルと一致しない状況を防ぐために、マテリアライズドビューを自動的に非アクティブに設定します。非アクティブなマテリアライズドビューはクエリアクセラレーションやクエリの書き換えには使用できません。ベーステーブルを変更した後、このSQLを使用してマテリアライズドビューをアクティブにできます。マテリアライズドビューをアクティブにできない場合（例: パーティション列のマッピングをベーステーブルから再構築できなくなった場合）、このステートメントはエラーを返し、マテリアライズドビューは非アクティブのままになります。 |
| INACTIVE                | no           | マテリアライズドビューのステータスを非アクティブに設定します。非アクティブな非同期マテリアライズドビューはリフレッシュできませんが、テーブルとしてクエリすることはできます。 |
| SWAP WITH               | no           | 必要な整合性チェックの後、他の非同期マテリアライズドビューとアトミック交換を実行します。 |
| ORDER BY                | no           | マテリアライズドビューのソートキーを、指定した列にオンラインで変更します（再作成不要）。共有データクラスターの Range 分散の非同期マテリアライズドビューでのみサポートされます（v4.2 以降）。`colocate_with` が設定されたマテリアライズドビューでは、新しいソートキーは、コロケーション対象の列を同じ順序・同じ型のまま先頭に含む必要があります。`colocate_with` でコロケーショングループのみを指定していて、新しいソートキーの列数がコロケーション対象の列数より多い場合、このプロパティはコロケーション対象の列を明示する形式 `<colocation_group>:<colocated_column>[,<colocated_column>]` に書き換えられ、以後 `SHOW CREATE MATERIALIZED VIEW` にはこの形式が表示されます。指定する列はマテリアライズドビューの出力列である必要があります。重複キー（Duplicate Key）マテリアライズドビューではソートキーは任意の列のサブセットにできます。集計（Aggregate）およびユニークキー（Unique Key）マテリアライズドビューではソートキーはすべてのキー列で構成される必要があります。変更中はマテリアライズドビューのリフレッシュが一時停止され、完了時に自動的に再開されます。変更中もマテリアライズドビューはクエリ可能で、新しいソート順序は切り替え時にアトミックに反映されます。 |
| key                     | no           | 変更するプロパティの名前。詳細は[SQL Reference - CREATE MATERIALIZED VIEW - Parameters](CREATE_MATERIALIZED_VIEW.md#parameters)を参照してください。<br />**注意**<br />マテリアライズドビューのセッション変数関連のプロパティを変更する場合は、プロパティに`session.`プレフィックスを追加する必要があります。例: `session.insert_timeout`。非セッションプロパティの場合、プレフィックスを指定する必要はありません。例: `mv_rewrite_staleness_second`。 |
| value                   | no           | 変更するプロパティの値。                                      |

## 例

例1: マテリアライズドビューの名前を変更します。

```SQL
ALTER MATERIALIZED VIEW lo_mv1 RENAME lo_mv1_new_name;
```

例2: マテリアライズドビューのリフレッシュ間隔を変更します。

```SQL
ALTER MATERIALIZED VIEW lo_mv2 REFRESH SCHEDULE EVERY(INTERVAL 1 DAY);
```

例3: マテリアライズドビューのリフレッシュタスクのタイムアウト期間を1時間（デフォルト）に変更します。

```SQL
ALTER MATERIALIZED VIEW mv1 SET ("session.insert_timeout" = "3600");
```

例4: マテリアライズドビューのステータスをアクティブに変更します。

```SQL
ALTER MATERIALIZED VIEW order_mv ACTIVE;
```

例5: マテリアライズドビュー `order_mv` と `order_mv1` の間でアトミック交換を実行します。

```SQL
ALTER MATERIALIZED VIEW order_mv SWAP WITH order_mv1;
```

例6: マテリアライズドビューのリフレッシュプロセスのプロファイルを有効にします。この機能はデフォルトで有効です。

```SQL
ALTER MATERIALIZED VIEW mv1 SET ("session.enable_profile" = "true");
```

例7: マテリアライズドビューのリフレッシュプロセスでの中間結果のスピリングを有効にし、スピリングのモードを`force`に設定します。中間結果のスピリングはv3.1以降デフォルトで有効です。

```SQL
-- マテリアライズドビューのリフレッシュ中にスピリングを有効にします。
ALTER MATERIALIZED VIEW mv1 SET ("session.enable_spill" = "true");
-- spill_modeをforceに設定します（デフォルト値はautoです）。
ALTER MATERIALIZED VIEW mv1 SET ("session.spill_mode" = "force");
```

例8: 外部テーブルや複数のジョインを含むクエリステートメントがある場合、マテリアライズドビューのオプティマイザのタイムアウト期間を30秒（v3.3以降のデフォルト）に変更します。

```SQL
ALTER MATERIALIZED VIEW mv1 SET ("session.new_planner_optimize_timeout" = "30000");
```

例9: マテリアライズドビューのクエリの書き換えの古さの時間を600秒に変更します。

```SQL
ALTER MATERIALIZED VIEW mv1 SET ("mv_rewrite_staleness_second" = "600");
```

例10: マテリアライズドビューのブルームフィルターインデックスを変更します。

```SQL
ALTER MATERIALIZED VIEW mv1 SET ("bloom_filter_columns" = "col1, col2");
```

例11: Range 分散マテリアライズドビューのソートキーを `(k2, k1)` にオンラインで変更します（v4.2 以降）。

```SQL
ALTER MATERIALIZED VIEW order_mv ORDER BY (k2, k1);
```

例12: 共有データクラスタのマテリアライズドビューでファイルバンドリングを有効にします（v4.2.1 以降）。このステートメントで設定できるプロパティは `file_bundling` のみです。変更は非同期ジョブとして実行され、進捗は [SHOW ALTER TABLE COLUMN](../table_bucket_part_index/SHOW_ALTER.md) で確認できます。`file_bundling` の変更に関する制限はテーブルと同じです。[CREATE TABLE](../table_bucket_part_index/CREATE_TABLE.md) の `file_bundling` プロパティを参照してください。

```SQL
ALTER MATERIALIZED VIEW order_mv SET ("file_bundling" = "true");
```

例13: `date_trunc`（日以上）の PCT Range パーティションマテリアライズドビューでベーステーブルのパーティション境界ミラーリングを有効にします。一度有効にすると、`ALTER MATERIALIZED VIEW` で無効化することはできません。

```SQL
ALTER MATERIALIZED VIEW mv1 SET ("enable_mv_mirror_base_partition" = "true");
```
