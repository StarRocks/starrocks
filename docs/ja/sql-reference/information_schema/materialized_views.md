---
displayed_sidebar: docs
description: "materialized_viewsはすべてのマテリアライズドビューに関する情報を提供します。"
products: [oss, enterprise, cloud, anywhere]
---

# materialized_views

`materialized_views` は、すべてのマテリアライズドビューに関する情報を提供します。

`materialized_views` には次のフィールドが含まれています:

| **Field**                            | **Description**                                              |
| ------------------------------------ | ------------------------------------------------------------ |
| MATERIALIZED_VIEW_ID                 | マテリアライズドビューの ID。                                |
| TABLE_SCHEMA                         | マテリアライズドビューが存在するデータベース。               |
| TABLE_NAME                           | マテリアライズドビューの名前。                               |
| REFRESH_TYPE                         | マテリアライズドビューのリフレッシュタイプ。有効な値: `SYNC` (同期マテリアライズドビュー) および `ASYNC` (非同期マテリアライズドビュー。リフレッシュのトリガー方法に関係なく)。値が `SYNC` の場合、リフレッシュに関連するすべてのフィールドは空です。非同期マテリアライズドビューのリフレッシュ方法については `REFRESH_TRIGGER` と `REFRESH_POLICY` を参照してください。 |
| IS_ACTIVE                            | マテリアライズドビューがアクティブかどうかを示します。 非アクティブなマテリアライズドビューはリフレッシュまたはクエリできません。同期マテリアライズドビューは、定義が変更された場合、またはベーステーブルの現在のスキーマでは定義を解析できなくなった場合に非アクティブになります。詳細は [CREATE MATERIALIZED VIEW](../sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW.md#schema-changes-and-availability) を参照してください。 |
| INACTIVE_REASON                      | マテリアライズドビューが非アクティブである理由。同期マテリアライズドビューの例: `the type of column mv_x changed from INT to BIGINT; rebuild the materialized view`。 |
| PARTITION_TYPE                       | マテリアライズドビューのパーティショニング戦略のタイプ。     |
| TASK_ID                              | マテリアライズドビューをリフレッシュするタスクの ID。        |
| TASK_NAME                            | マテリアライズドビューをリフレッシュするタスクの名前。       |
| LAST_REFRESH_START_TIME              | 最新のリフレッシュタスクの開始時間。                         |
| LAST_REFRESH_FINISHED_TIME           | 最新のリフレッシュタスクの終了時間。                         |
| LAST_REFRESH_DURATION                | 最新のリフレッシュの実時間（秒）。最後のタスク実行の終了時刻から最初のタスク実行の処理開始時刻を引いた値。そのジョブの `materialized_view_refresh_jobs.DURATION_TIME` と一致します。 |
| LAST_REFRESH_STATE                   | 最新のリフレッシュタスクの状態。                             |
| LAST_REFRESH_FORCE_REFRESH           | 最新のリフレッシュタスクが強制リフレッシュであったかどうかを示します。 |
| LAST_REFRESH_START_PARTITION         | 最新のリフレッシュタスクの開始パーティション。               |
| LAST_REFRESH_END_PARTITION           | 最新のリフレッシュタスクの終了パーティション。               |
| LAST_REFRESH_BASE_REFRESH_PARTITIONS | 最新のリフレッシュタスクに関与したベーステーブルのパーティション。 |
| LAST_REFRESH_MV_REFRESH_PARTITIONS   | 最新のリフレッシュタスクでリフレッシュされたマテリアライズドビューパーティション。 |
| LAST_REFRESH_ERROR_CODE              | 最新のリフレッシュタスクのエラーコード。                     |
| LAST_REFRESH_ERROR_MESSAGE           | 最新のリフレッシュタスクのエラーメッセージ。                 |
| TABLE_ROWS                           | マテリアライズドビュー内のデータ行数（おおよそのバックグラウンド統計に基づく）。 |
| MATERIALIZED_VIEW_DEFINITION         | マテリアライズドビューの SQL 定義。                          |
| EXTRA_MESSAGE                        | マテリアライズドビューの追加メッセージ。                     |
| QUERY_REWRITE_STATUS                 | マテリアライズドビューのクエリリライトステータス。           |
| CREATOR                              | マテリアライズドビューの作成者。                             |
| LAST_REFRESH_PROCESS_TIME            | 最新のリフレッシュタスクの処理時間。                         |
| LAST_REFRESH_JOB_ID                  | 最新のリフレッシュタスクのジョブ ID。                        |
| LAST_REFRESH_TIME                    | ベーステーブルの更新がマテリアライズドビューに反映されている最新の時間。 |
| WAREHOUSE                            | 非同期マテリアライズドビューがリフレッシュタスクに使用するウェアハウスの名前。ストレージ・コンピュート一体型モードの場合、または同期 (rollup) マテリアライズドビューの場合は空です。 |
| REFRESH_MODE                         | 非同期マテリアライズドビューに設定されたリフレッシュモード。有効な値: `PCT` (パーティション変更追跡。変更されたパーティションのみをリフレッシュ)、`INCREMENTAL` (インクリメンタルビューメンテナンス)。同期マテリアライズドビューの場合は空です。 |
| REFRESH_TRIGGER                      | リフレッシュがトリガーされる方法。有効な値: `NONE` (同期マテリアライズドビュー)、`MANUAL` (REFRESH MATERIALIZED VIEW 経由のみ)、`SCHEDULED` (EVERY 間隔による定期実行)、`ON_BASE_TABLE_CHANGE` (ベーステーブルのロードまたは変更時に自動実行)。 |
| REFRESH_POLICY                       | 人間が読めるリフレッシュポリシー。有効な値: `NONE`、`MANUAL`、`ON_BASE_TABLE_CHANGE`、または `START("yyyy-MM-dd HH:mm:ss") EVERY(INTERVAL n unit)` のようなスケジュール (`START` 句は開始時刻が定義されている場合にのみ含まれます)。 |
| RESOURCE_GROUP                       | マテリアライズドビューのリフレッシュタスクに使用されるリソースグループ (マテリアライズドビューの `resource_group` プロパティから)。設定されていない場合は `default_mv_wg` がデフォルトです。 |
| QUERY_REWRITE_STATUS_REASON          | `QUERY_REWRITE_STATUS` の理由。有効な値: `OK`、`MV_INACTIVE`、`QUERY_REWRITE_DISABLED`、`UNSUPPORTED_DEFINITION`、`UNKNOWN`。 |
| LAST_FRESHNESS_CONFIRMED_AT          | 最後に成功した更新の開始時刻。更新全体（そのすべてのタスク実行）が完了した時点で記録されます。ベーステーブルに変更がなく更新不要と確認された場合も新鮮さが確認されます。マテリアライズドビューはこの時点のベーステーブルのデータを反映します。`LAST_REFRESH_TIME`（ベーステーブルのデータバージョン時刻）とは異なり、これは実時刻です。最初の更新が成功するまで、および同期マテリアライズドビューの場合は `NULL`。パーティション範囲を指定した REFRESH（部分更新）では値は進みません。 |
| BASE_TABLE_REFRESH_VERSION_TIMES     | 各ベーステーブルのデータバージョン時刻を、ベーステーブルの `catalog.database.table` 名から観測された最新のデータバージョン時刻へのマッピングとして JSON オブジェクトで示します。これは `LAST_REFRESH_TIME`（それらの単一の最大値）の背後にあるテーブルごとの内訳です。外部/データレイクのベーステーブルはパーティションのソース更新時刻を、OLAP（内部）ベーステーブルは可視バージョンのコミット時刻を報告します。記録された時刻を持つベーステーブルがない場合は `{}` です。本列はリフレッシュが成功した場合にのみ進みます（失敗またはスキップされたリフレッシュでは変化しません）。精度は 1 秒であり、同一秒内に発生した書き込みとリフレッシュは区別できません。 |
