---
sidebar_position: 30
displayed_sidebar: docs
description: "FE 設定パラメーター：統計情報収集とストレージに関連する設定項目。"
sidebar_label: "統計とストレージ"
products: [oss, enterprise, cloud, anywhere]
---

# FE 設定 - 統計とストレージ

import FEConfigMethod from '../../../_assets/commonMarkdown/FE_config_method.mdx'

import AdminSetFrontendNote from '../../../_assets/commonMarkdown/FE_config_note.mdx'

import StaticFEConfigNote from '../../../_assets/commonMarkdown/StaticFE_config_note.mdx'

<FEConfigMethod />

## FE 設定項目の表示

FE の起動後、MySQL クライアントで ADMIN SHOW FRONTEND CONFIG コマンドを実行して、パラメーター設定を確認できます。特定のパラメーターの設定をクエリするには、次のコマンドを実行します。

```SQL
ADMIN SHOW FRONTEND CONFIG [LIKE "pattern"];
```

返されるフィールドの詳細な説明については、[`ADMIN SHOW CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SHOW_CONFIG.md) を参照してください。

:::note
クラスター管理関連コマンドを実行するには、管理者権限が必要です。
:::

## FE パラメーターの設定

### FE 動的パラメーターの設定

[`ADMIN SET FRONTEND CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SET_CONFIG.md) を使用して、FE 動的パラメーターの設定を構成または変更できます。

```SQL
ADMIN SET FRONTEND CONFIG ("key" = "value");
```

<AdminSetFrontendNote />

### FE 静的パラメーターの設定

<StaticFEConfigNote />

---

このトピックでは、以下の種類のFE構成について紹介します：
- [統計レポート](#統計レポート)
- [ストレージ](#ストレージ)

## 統計レポート

### `enable_collect_warehouse_metrics`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `true` に設定されている場合、システムはウェアハウスごとのメトリックを収集してエクスポートします。これを有効にすると、ウェアハウスレベルのメトリック (スロット/使用量/可用性) がメトリック出力に追加され、メトリックのカーディナリティと収集オーバーヘッドが増加します。ウェアハウス固有のメトリックを省略し、CPU/ネットワークと監視ストレージコストを削減するには無効にします。
- 導入時期：v3.5.0

### `enable_http_detail_metrics`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：true の場合、HTTP サーバーは詳細な HTTP ワーカーメトリック (特に `HTTP_WORKER_PENDING_TASKS_NUM` ゲージ) を計算して公開します。これを有効にすると、サーバーは Netty ワーカーエクゼキューターを反復処理し、各 `NioEventLoop` で `pendingTasks()` を呼び出して保留中のタスクカウントを合計します。無効の場合、ゲージはコストを回避するために 0 を返します。この追加の収集は CPU およびレイテンシーに敏感である可能性があるため、デバッグまたは詳細な調査のためにのみ有効にしてください。
- 導入時期：v3.2.3

### `proc_profile_collect_time_s`

- デフォルト：120
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：単一プロセスプロファイル収集の期間 (秒単位)。`proc_profile_cpu_enable` または `proc_profile_mem_enable` が `true` に設定されている場合、AsyncProfiler が起動し、コレクタースレッドはこの期間だけスリープし、その後プロファイラーが停止してプロファイルが書き込まれます。値が大きいほどサンプルカバレッジとファイルサイズは増加しますが、プロファイラーの実行時間が長くなり、その後の収集が遅れます。値が小さいほどオーバーヘッドは減少しますが、不十分なサンプルが生成される可能性があります。`proc_profile_file_retained_days` や `proc_profile_file_retained_size_bytes` などの保持設定とこの値が一致していることを確認してください。
- 導入時期：v3.2.12

### `low_cardinality_dict_cache_max_bytes`

- デフォルト：1073741824
- タイプ：Long
- 単位：バイト
- 変更可能：Yes
- 説明：低基数グローバル辞書キャッシュ（`CacheDictManager`）の最大合計サイズ（バイト単位）。このキャッシュはエントリ数ではなくキャッシュされた辞書の合計バイトサイズで上限が設定されるため、メモリ使用量が直接制限されます（各辞書は最大約 1 MB）。上限に達すると、価値の低い辞書が退避され、影響を受ける列は再収集されるまで非辞書クエリプランにフォールバックします。変更は 1 回の設定リフレッシュサイクル内でライブキャッシュに適用されます。現在追跡されているサイズは `low_cardinality_dict_cache_bytes` メトリクスとしてエクスポートされます。
- 導入時期：v4.2.0

### `dict_collect_max_tablets`

- デフォルト：50000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：低カーディナリティのグローバル辞書を収集できるテーブルの最大 tablet 数です。辞書を収集する `[_META_]` MetaScan は、クエリが読むパーティションに関係なく常にテーブル全体を読むため、その計画（tablet の位置取得、スキャン範囲の構築）と実行のコストは tablet 数に応じて増加します。tablet 数がこの値を超えるテーブルでは辞書は収集されず、その文字列列では低カーディナリティ最適化がスキップされます。キャッシュ済みで有効な辞書は引き続き使用されます。最適化のみに影響し、正しさには影響しません。`0` または負の値に設定すると制限を無効にします。
- 導入時期：v4.2.3

### `enable_dict_thrash_guard`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：グローバル辞書スラッシングガード（thrash guard）を有効にするかどうかを指定します。「ローリング」低基数列——瞬間的な異なる値の数は辞書のしきい値を下回り続けるものの、値の集合が回転し続ける列（例：日次パーティションで毎日新しい値がロードされる列）——は基数ブラックリストに引っかかりませんが、ロードのたびに現在のグローバル辞書に存在しない値が導入され、辞書が無効化されます。無効化のたびにテーブル全体の辞書の再収集が発生し、IO を浪費し、存算分離クラスタでは segment メタデータキャッシュロックを激しく競合させます。このガードを有効にすると、StarRocks は各列の辞書が `dict_thrash_guard_window_sec` 以内に無効化される回数をカウントします。ある列が `dict_thrash_guard_threshold` 回の無効化に達すると、StarRocks はその列のグローバル辞書の収集を禁止します。この禁止は即座に有効になり、テーブルの `no_dict_columns` プロパティとして永続化されるため、FE の再起動や Leader のフェイルオーバー後も保持されます。列の辞書収集を再度有効にするには、`ALTER TABLE ... ENABLE DICTIONARY (column)` を実行します。
- 導入時期：v4.1.6

### `dict_thrash_guard_window_sec`

- デフォルト：60
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：グローバル辞書スラッシングガードが列の辞書の無効化回数をカウントする時間ウィンドウの長さ（秒）です。`enable_dict_thrash_guard` が `true` の場合にのみ有効です。
- 導入時期：v4.1.6

### `dict_thrash_guard_threshold`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：`dict_thrash_guard_window_sec` の時間ウィンドウ内で、グローバル辞書スラッシングガードが列のグローバル辞書の収集を禁止する無効化回数のしきい値です。`0` に設定すると、ガードを有効にしたまま回数チェックを無効にできます（どの列も自動的に禁止されません）。`enable_dict_thrash_guard` が `true` の場合にのみ有効です。
- 導入時期：v4.1.6


### `min_max_stats_collect_interval_sec`

- デフォルト：60
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：同一列に対する 2 回の min/max 統計収集の最小間隔です。min/max 統計（`min()`/`max()` の定数畳み込みや圧縮 group-by キーの構築に使用）は、各 segment の zone-map メタデータを読む `[_META_]` MetaScan によりオンデマンドで収集されます。スロットリングしないと、頻繁にロードされる列はロードのたびに再スキャンし、グローバル辞書の再収集と同様に segment メタデータキャッシュを競合させます。間隔内では min/max 最適化は再収集ではなくスキップされます——古い値が返されることはないため、最適化のみに影響し、正しさには影響しません。`0` に設定するとスロットリングを無効にします。
- 導入時期：v4.0.17, v4.1.7

### `min_max_stats_collect_max_tablets`

- デフォルト：50000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：min/max 統計を収集できるテーブルの最大 tablet 数です。min/max 統計を収集する `[_META_]` MetaScan は常にテーブル全体を読むため、その計画（tablet の位置取得、スキャン範囲の構築）と実行のコストは tablet 数に応じて増加します。tablet 数がこの値を超えるテーブルでは min/max 統計は収集されず、それに依存する最適化（`min()`/`max()` の定数畳み込み、圧縮 group-by キー）はそのテーブルではスキップされます。テーブルの現在のデータバージョンに対してキャッシュ済みの値は引き続き使用されます。スキップはキャッシュされないため、制限を引き上げるか無効にすると、`min_max_stats_collect_interval_sec` が許可する次回の収集から反映されます。最適化のみに影響し、正しさには影響しません。`0` または負の値に設定すると制限を無効にします。
- 導入時期：v4.2.1

### `enable_external_predicate_columns_collection`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クエリ最適化時に外部（非ネイティブ）テーブルの述語列使用状況（WHERE/JOIN/GROUP BY で使用される列）を記録するかどうかを指定します。StarRocks はこの使用状況情報を利用して、幅の広い外部テーブルで ANALYZE が統計情報を収集する列の範囲を絞り込みます。無効にすると外部テーブルの述語列は記録されなくなり、ANALYZE はすべての列の統計情報を収集するようフォールバックします。
- 導入時期：v4.1.4

### `enable_external_subfield_statistics_auto_collection`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：外部テーブルの STRUCT サブフィールドパス（例：`s.a`）の統計情報を自動的に収集するかどうかを指定します。有効にすると、クエリでフィルターや JOIN に使用されるパスが述語列として記録され、`ANALYZE TABLE ... PREDICATE COLUMNS` はテーブルごとに最大 16 個のパスを収集し、クエリはスキャンがフィルターまたは射影するパスの収集をトリガーできます。VARIANT パスは `enable_external_variant_path_statistics` も有効な場合にのみこの方法で収集されます。この項目の設定にかかわらず、明示的な `ANALYZE TABLE t (s.a)` で収集した統計情報はオプティマイザーで使用されます。
- 導入時期：-

### `enable_external_variant_path_statistics`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：外部テーブルの VARIANT パス（例：`v.a`）の統計情報を許可するかどうかを指定します。有効にすると、明示的な `ANALYZE TABLE t (v.a)` がそのパスの統計情報を収集し、オプティマイザーはそのパスを読むスキャンでそれを使用します。`enable_external_subfield_statistics_auto_collection` も有効な場合、クエリがその収集をトリガーできます。VARIANT パスの収集では読み込む各行の VARIANT 値全体をデコードするため、通常の列や STRUCT サブフィールドの収集よりはるかにコストがかかります。
- 導入時期：-

### `statistic_external_predicate_columns_ttl_hours`

- デフォルト：168
- タイプ：Long
- 単位：Hours
- 変更可能：Yes
- 説明：記録された外部テーブルの述語列使用状況の有効期限 (TTL) です。`last_used` がこの値より古いエントリは、定期的な vacuum ジョブによって削除されます。vacuum を無効にするには負の値 (例: -1) を設定します。外部テーブルの ANALYZE は内部テーブルよりもはるかに低い頻度で実行されるため、デフォルトは 1 週間になっています。内部テーブルのデフォルトである 24 時間のような短い TTL では、2 回の収集の間に使用状況情報が削除されてしまいます。
- 導入時期：v4.1.4

### `statistic_external_predicate_columns_cache_ttl_sec`

- デフォルト：300
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：外部テーブルの述語列クエリ (自動 ANALYZE の列選択時など) に応答するためのインメモリキャッシュの TTL です。値を小さくすると新しく記録された使用状況がより早く反映されますが、基盤となるストレージテーブルへのクエリ負荷が増加します。値を大きくするとその負荷は減りますが、データが古くなります。
- 導入時期：v4.1.4

### `enable_temporary_table_statistic_collect`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：分析ジョブが一時テーブルの統計情報を収集するかどうかを指定します。この項目は、分析ジョブ定義から構築される収集ジョブ、つまり自動分析ジョブと CREATE ANALYZE で作成されたジョブに適用されます。`false` に設定すると、それらのジョブを構築する際に一時テーブルはスキップされ、一時テーブル以外のテーブルのみが分析されます。単発の `ANALYZE TABLE` ステートメントはこの項目の影響を受けず、一時テーブルの統計情報を収集します。短命な一時テーブルの収集コストがその統計情報の価値を上回る場合は、`false` に設定してください。
- 導入時期：v3.4.0

## ストレージ

### `allow_implicit_key_column_in_agg_add_column`

- デフォルト：false（v4.2.0 より前のバージョン：true）
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：集計テーブルに対する `ALTER TABLE ... ADD COLUMN` で、新しいカラムに集計関数も `KEY` キーワードも指定されていない場合に、そのカラムをキーカラムとして作成するかどうか。このような文は曖昧であり、キーカラムを作成するとテーブルの集計キーが変わり、既存データが書き換えられます。`false` の場合、この文は拒否され、エラーメッセージに両方の指定方法が示されます。`true` に設定すると、以前のバージョンの動作に戻り、そのカラムはキーカラムとして作成されます。この項目は動的に変更できますが、`WITH PERSISTENT` を指定しない限り再起動後は保持されません。v4.2.0 以降、デフォルト値は `true` から `false` に変更されました。
- 導入時期：v4.1.6

### `alter_table_timeout_second`

- デフォルト：86400
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：スキーマ変更操作 (ALTER TABLE) のタイムアウト期間。
- 導入時期：-

### `enable_concurrent_add_partition_during_alter`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`true` の場合、パーティション作成（手動の `ALTER TABLE ... ADD PARTITION`、ロード中の自動作成、および動的パーティションスケジューラ）は、安全であることが証明されているメタデータのみの ALTER 操作（現在は存算分離モードの ADD/DROP INDEX ファストパスジョブ、および fast schema evolution の一時的な `UPDATING_META` 状態）と並行して実行できます。DDL を拒否したり ALTER ジョブをキャンセルしたりしません。また、最適化ジョブは開始前にテーブルのすべてのレプリカが健全になるまで待機し、これはレプリカ修復が完了するまで続く場合があります。この待機中もパーティションの作成が許可されます。`false` に設定すると、従来の排他的な動作に戻ります。この設定はパーティション作成のみを緩和し、その他のすべての ALTER ジョブと `ADD PARTITION` 以外のすべての DDL は従来の状態チェックを維持します。
- 導入時期：v4.2.0

### `capacity_used_percent_high_water`

- デフォルト：0.75
- タイプ：double
- 単位：Fraction (0.0–1.0)
- 変更可能：Yes
- 説明：バックエンド負荷スコアを計算する際に使用されるディスク容量使用率 (総容量に対する割合) の高水位しきい値。`BackendLoadStatistic.calcSore` は `capacity_used_percent_high_water` を使用して `LoadScore.capacityCoefficient` を設定します。バックエンドの使用率が 0.5 未満の場合、係数は 0.5 になります。使用率が `capacity_used_percent_high_water` を超える場合、係数は 1.0 になります。それ以外の場合、係数は使用率に応じて線形に推移します (2 * usedPercent - 0.5)。係数が 1.0 の場合、負荷スコアは完全に容量比率によって決定されます。値が低いほどレプリカ数の重みが増加します。この値を調整すると、バランサーがディスク使用率の高いバックエンドにペナルティを課す積極性が変わります。
- 導入時期：v3.2.0

### `catalog_trash_expire_second`

- デフォルト：86400
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：データベース、テーブル、またはパーティションが削除された後にメタデータが保持される最長期間。この期間が経過すると、データは削除され、RECOVER コマンドで回復することはできません。
- 導入時期：-

### `catalog_recycle_bin_erase_min_latency_ms`

- デフォルト：600000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：データベース、テーブル、またはパーティションが削除された際にメタデータが消去されるまでの最小遅延時間（ミリ秒単位）。これにより、削除ログよりも先に消去ログが書き込まれることを回避します。
- 導入時期：-

### `catalog_recycle_bin_erase_max_operations_per_cycle`

- デフォルト：500
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：リサイクルビンからデータベース、テーブル、またはパーティションを実際に削除する操作における、1 サイクルあたりの最大消去回数。消去操作はロックを保持するため、1 バッチのサイズが大きくなりすぎないようにしてください。
- 導入時期：-

### `catalog_recycle_bin_erase_fail_retry_interval_ms`

- デフォルト：60000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：リサイクルビン内の削除操作が失敗した場合の再試行間隔（ミリ秒単位）。
- 導入時期：-

### `enable_catalog_recycle_bin_batch_erase_partition`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：リサイクルビンが 1 サイクルで消去するパーティションの消去ログを、リサイクルビンのロックを保持せずに一括で書き込むかどうか。`false` に設定すると、各パーティションの消去ログはロックを保持したまま個別に書き込まれ、完了を待機するため、パーティションをリサイクルビンに入れる操作（INSERT OVERWRITE やマテリアライズドビューのリフレッシュなど）がサイクルの間ブロックされる可能性があります。`true` に設定すると、1 サイクル分の消去ログはまとめて送信され、ロックの外で完了を待機します。書き込まれるログはどちらの場合も同じです。
- 導入時期：-

### `check_consistency_default_timeout_second`

- デフォルト：600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：レプリカの一貫性チェックのタイムアウト期間。タブレットのサイズに基づいてこのパラメーターを設定できます。
- 導入時期：-

### `consistency_check_cooldown_time_second`

- デフォルト：24 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：同じタブレットの一貫性チェック間で必要な最小間隔 (秒単位) を制御します。タブレット選択中、タブレットは `tablet.getLastCheckTime()` が `(currentTimeMillis - consistency_check_cooldown_time_second * 1000)` 未満の場合にのみ適格と見なされます。デフォルト値 (24 * 3600) は、バックエンドのディスク I/O を減らすために、タブレットごとに約 1 日に 1 回のチェックを強制します。この値を減らすとチェック頻度とリソース使用量が増加し、増やすと不整合の検出が遅れる代わりに I/O が減少します。この値は、インデックスのタブレットリストからクールダウンしたタブレットをフィルタリングする際にグローバルに適用されます。
- 導入時期：v3.5.5

### `consistency_check_end_time`

- デフォルト："4"
- タイプ：String
- 単位：Hour of day (0-23)
- 変更可能：No
- 説明：ConsistencyChecker の作業ウィンドウの終了時間 (時、0-23) を指定します。値はシステムタイムゾーンの SimpleDateFormat("HH") で解析され、0-23 (1 桁または 2 桁) として受け入れられます。StarRocks はこれを `consistency_check_start_time` とともに使用して、一貫性チェックジョブをスケジュールして追加する時期を決定します。`consistency_check_start_time` が `consistency_check_end_time` より大きい場合、ウィンドウは深夜をまたぎます (たとえば、デフォルトは `consistency_check_start_time` = "23" から `consistency_check_end_time` = "4")。`consistency_check_start_time` が `consistency_check_end_time` と等しい場合、チェッカーは実行されません。解析に失敗すると FE の起動がエラーをログに記録して終了するため、有効な時刻文字列を指定してください。
- 導入時期：v3.2.0

### `consistency_check_start_time`

- デフォルト："23"
- タイプ：String
- 単位：Hour of day (00-23)
- 変更可能：No
- 説明：ConsistencyChecker の作業ウィンドウの開始時間 (時、00-23) を指定します。値はシステムタイムゾーンの SimpleDateFormat("HH") で解析され、0-23 (1 桁または 2 桁) として受け入れられます。StarRocks はこれを `consistency_check_end_time` とともに使用して、一貫性チェックジョブをスケジュールして追加する時期を決定します。`consistency_check_start_time` が `consistency_check_end_time` より大きい場合、ウィンドウは深夜をまたぎます (たとえば、デフォルトは `consistency_check_start_time` = "23" から `consistency_check_end_time` = "4")。`consistency_check_start_time` が `consistency_check_end_time` と等しい場合、チェッカーは実行されません。解析に失敗すると FE の起動がエラーをログに記録して終了するため、有効な時刻文字列を指定してください。
- 導入時期：v3.2.0

### `consistency_tablet_meta_check_interval_ms`

- デフォルト：2 * 3600 * 1000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：ConsistencyChecker が `TabletInvertedIndex` と `LocalMetastore` の間の完全なタブレットメタの一貫性スキャンを実行するために使用する間隔 (ミリ秒)。`runAfterCatalogReady` のデーモンは、`現在の時間 - lastTabletMetaCheckTime` がこの値を超えたときに checkTabletMetaConsistency をトリガーします。無効なタブレットが最初に検出された場合、その `toBeCleanedTime` は `now + (consistency_tablet_meta_check_interval_ms / 2)` に設定されるため、実際の削除は後続のスキャンまで遅延されます。この値を増やすとスキャン頻度と負荷が減少し (クリーンアップが遅くなる)、減らすと古いタブレットの検出と削除が高速化されます (オーバーヘッドが増加する)。
- 導入時期：v3.2.0

### `default_replication_num`

- デフォルト：3
- タイプ：Short
- 単位：-
- 変更可能：Yes
- 説明：StarRocks でテーブルを作成する際に、各データパーティションのレプリカのデフォルト数を設定します。この設定は、CREATE TABLE DDL で `replication_num=x` を指定することで、テーブル作成時に上書きできます。
- 導入時期：-

### `enable_auto_tablet_distribution`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：バケット数を自動的に設定するかどうか。
  - このパラメーターが `TRUE` に設定されている場合、テーブルを作成したりパーティションを追加したりする際にバケット数を指定する必要はありません。StarRocks は自動的にバケット数を決定します。
  - このパラメーターが `FALSE` に設定されている場合、テーブルを作成したりパーティションを追加したりする際にバケット数を手動で指定する必要があります。テーブルに新しいパーティションを追加する際にバケット数を指定しない場合、新しいパーティションはテーブル作成時に設定されたバケット数を継承します。ただし、新しいパーティションにバケット数を手動で指定することもできます。
- 導入時期：v2.5.7

### `enable_experimental_rowstore`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ハイブリッド行指向・列指向ストレージ機能を有効にするかどうか。
- 導入時期：v3.2.3

### `enable_experimental_geo_table`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：分離された shared-nothing と shared-data のテストクラスターで、ネイティブ GEO 列を含むテーブルの実験的な作成を有効にします。各 FE の起動前に `fe.conf` で設定します。無効化すると新規作成は拒否されますが、再起動時には既存の GEO メタデータを復元できます。GEOMETRY の CRS 識別子は ASCII の大文字で保存されます（例：`EpSg:03857` は `EPSG:03857`、`Local:City` は `LOCAL:CITY`）。混在バージョンでの運用とダウングレードの互換性は未確認です。

### `enable_fast_schema_evolution`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：StarRocks クラスター内のすべてのテーブルでFast Schema Evolutionを有効にするかどうか。有効な値は `TRUE` と `FALSE` (デフォルト) です。Fast Schema Evolutionを有効にすると、スキーマ変更の速度が向上し、列の追加または削除時のリソース使用量が削減されます。
- 導入時期：v3.2.0

> **NOTE**
>
> - StarRocks Shared-data クラスターは v3.3.0 以降でこのパラメーターをサポートしています。
> - 特定のテーブルのFast Schema Evolutionを設定する必要がある場合 (特定のテーブルのFast Schema Evolutionを無効にするなど) は、テーブル作成時にテーブルプロパティ `fast_schema_evolution` を設定できます。

### `enable_online_optimize_table`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：最適化ジョブ作成時に StarRocks が非ブロッキングのオンライン最適化パスを使用するかどうかを制御します。`enable_online_optimize_table` が true で、ターゲットテーブルが互換性チェックを満たす場合 (パーティション/キー/ソート指定なし、分散が `RandomDistributionDesc` でない、バケッティング方法とバケットキーを変更しない、ストレージタイプが `COLUMN_WITH_ROW` でない、レプリケートストレージが有効、テーブルがクラウドネイティブテーブルまたはマテリアライズドビューでない)、プランナーは書き込みをブロックせずに最適化を実行するために `OnlineOptimizeJobV2` を作成します。false の場合、または互換性条件が失敗した場合、StarRocks は `OptimizeJobV2` にフォールバックします。これは、最適化中に書き込み操作をブロックする可能性があります。オンライン最適化パスは `enable_new_publish_mechanism` をサポートしていません。`enable_new_publish_mechanism` も true の場合、互換性チェックを満たす最適化ジョブの作成はエラーで失敗します。この場合は、`enable_new_publish_mechanism` または `enable_online_optimize_table` を false に設定してください。
- 導入時期：v3.3.3, v3.4.0, v3.5.0

### `enable_strict_storage_medium_check`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ユーザーがテーブルを作成する際に、FE が BE のストレージメディアを厳密にチェックするかどうか。このパラメーターが `TRUE` に設定されている場合、FE はユーザーがテーブルを作成する際に BE のストレージメディアをチェックし、BE のストレージメディアが CREATE TABLE ステートメントで指定された `storage_medium` パラメーターと異なる場合、エラーを返します。例えば、CREATE TABLE ステートメントで指定されたストレージメディアが SSD であるのに、BE の実際のストレージメディアが HDD である場合、テーブル作成は失敗します。このパラメーターが `FALSE` の場合、FE はユーザーがテーブルを作成する際に BE のストレージメディアをチェックしません。
- 導入時期：-

### `max_bucket_number_per_partition`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：パーティション内に作成できるバケットの最大数。
- 導入時期：v3.3.2

### `max_column_number_per_table`

- デフォルト：10000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：テーブル内に作成できる列の最大数。
- 導入時期：v3.3.2

### `max_dynamic_partition_num`

- デフォルト：500
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：動的パーティションテーブルの分析または作成時に一度に作成できる最大パーティション数を制限します。動的パーティションプロパティ検証中、`systemtask_runs_max_history_number` は予想されるパーティション (終了オフセット + 履歴パーティション番号) を計算し、合計が `max_dynamic_partition_num` を超える場合、DDL エラーをスローします。正当に大きなパーティション範囲を予想する場合にのみこの値を増やしてください。増やすとより多くのパーティションを作成できますが、メタデータサイズ、スケジューリング作業、および運用上の複雑さが増加する可能性があります。
- 導入時期：v3.2.0

### `max_partition_number_per_table`

- デフォルト：100000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：テーブル内に作成できるパーティションの最大数。
- 導入時期：v3.3.2

### `max_task_consecutive_fail_count`

- デフォルト：10
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：タスクが自動的に停止されるまでに発生する可能性のある連続失敗の最大数。`TaskSource.MV.equals(task.getSource())` が `true` で `max_task_consecutive_fail_count` が 0 より大きい場合、タスクの連続失敗カウンターが `max_task_consecutive_fail_count` に達するか超えると、タスクは TaskManager を介して停止され、マテリアライズドビュータスクの場合はマテリアライズドビューが非アクティブ化されます。停止と再アクティブ化の方法を示す例外がスローされます (例: `ALTER MATERIALIZED VIEW <mv_name> ACTIVE`)。自動停止を無効にするには、この項目を 0 または負の値に設定します。
- 導入時期：-

### `partition_recycle_retention_period_secs`

- デフォルト：1800
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：INSERT OVERWRITE、マテリアライズドビュー更新操作、またはパーティション TTL（`partition_live_number`、`partition_ttl`、`partition_retention_condition`）によって削除されたパーティションのメタデータ保持時間。このようなメタデータは、RECOVER の実行によって回復できないことに注意してください。
- 導入時期：v3.5.9

### `recover_with_empty_tablet`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：失われたまたは破損したタブレットレプリカを空のレプリカに置き換えるかどうか。タブレットレプリカが失われたり破損したりした場合、このタブレットまたは他の健全なタブレットのデータクエリは失敗する可能性があります。失われたまたは破損したタブレットレプリカを空のタブレットに置き換えることで、クエリは引き続き実行できます。ただし、データが失われているため、結果が正しくない可能性があります。デフォルト値は `FALSE` で、失われたまたは破損したタブレットレプリカは空のレプリカに置き換えられず、クエリは失敗します。
- 導入時期：-

### `storage_usage_hard_limit_percent`

- デフォルト：95
- Alias: `storage_flood_stage_usage_percent`
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：BE ディレクトリのストレージ使用率のハードリミット。BE ストレージディレクトリのストレージ使用率 (パーセンテージ) がこの値を超え、残りのストレージスペースが `storage_usage_hard_limit_reserve_bytes` 未満の場合、ロードおよび復元ジョブは拒否されます。この設定を有効にするには、BE 設定項目 `storage_flood_stage_usage_percent` と合わせてこの項目を設定する必要があります。
- 導入時期：-

### `storage_usage_hard_limit_reserve_bytes`

- デフォルト：100 * 1024 * 1024 * 1024
- Alias: `storage_flood_stage_left_capacity_bytes`
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：BE ディレクトリの残りストレージスペースのハードリミット。BE ストレージディレクトリの残りストレージスペースがこの値未満で、ストレージ使用率 (パーセンテージ) が `storage_usage_hard_limit_percent` を超える場合、ロードおよび復元ジョブは拒否されます。この設定を有効にするには、BE 設定項目 `storage_flood_stage_left_capacity_bytes` と合わせてこの項目を設定する必要があります。
- 導入時期：-

### `storage_usage_soft_limit_percent`

- デフォルト：90
- Alias: `storage_high_watermark_usage_percent`
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：BE ディレクトリのストレージ使用率のソフトリミット。BE ストレージディレクトリのストレージ使用率 (パーセンテージ) がこの値を超え、残りのストレージスペースが `storage_usage_soft_limit_reserve_bytes` 未満の場合、タブレットは このディレクトリにクローンできません。
- 導入時期：-

### `storage_usage_soft_limit_reserve_bytes`

- デフォルト：200 * 1024 * 1024 * 1024
- Alias: `storage_min_left_capacity_bytes`
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：BE ディレクトリの残りストレージスペースのソフトリミット。BE ストレージディレクトリの残りストレージスペースがこの値未満で、ストレージ使用率 (パーセンテージ) が `storage_usage_soft_limit_percent` を超える場合、タブレットはこのディレクトリにクローンできません。
- 導入時期：-

### `tablet_checker_lock_time_per_cycle_ms`

- デフォルト：1000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：テーブルロックを解放して再取得するまでの、タブレットチェッカーがサイクルごとにロックを保持する最大時間。100 未満の値は 100 として扱われます。
- 導入時期：v3.5.9, v4.0.2

### `tablet_create_timeout_second`

- デフォルト：10
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：タブレット作成のタイムアウト期間。v3.1 以降、デフォルト値は 1 から 10 に変更されました。
- 導入時期：-

### `tablet_delete_timeout_second`

- デフォルト：2
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：タブレット削除のタイムアウト期間。
- 導入時期：-

### `tablet_sched_balance_load_disk_safe_threshold`

- デフォルト：0.5
- Alias: `balance_load_disk_safe_threshold`
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：BE のディスク使用量がバランスしているかどうかを判断するためのパーセンテージしきい値。すべての BE のディスク使用量がこの値よりも低い場合、バランスしていると見なされます。ディスク使用量がこの値よりも大きく、最高と最低の BE ディスク使用量の差が 10% を超える場合、ディスク使用量はバランスしていないと見なされ、タブレットの再バランシングがトリガーされます。
- 導入時期：-

### `tablet_sched_balance_load_score_threshold`

- デフォルト：0.1
- Alias: `balance_load_score_threshold`
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：BE の負荷がバランスしているかどうかを判断するためのパーセンテージしきい値。BE の負荷がすべての BE の平均負荷よりも低く、その差がこの値よりも大きい場合、その BE は低負荷状態にあります。逆に、BE の負荷が平均負荷よりも高く、その差がこの値よりも大きい場合、その BE は高負荷状態にあります。
- 導入時期：-

### `tablet_sched_be_down_tolerate_time_s`

- デフォルト：900
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：スケジューラが BE ノードを非アクティブのままにする最大期間。この時間しきい値に達すると、その BE ノード上のタブレットは他のアクティブな BE ノードに移行されます。
- 導入時期：v2.5.7

### `tablet_sched_disable_balance`

- デフォルト：false
- Alias: `disable_balance`
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：タブレットバランシングを無効にするかどうか。`TRUE` はタブレットバランシングが無効になっていることを示します。`FALSE` はタブレットバランシングが有効になっていることを示します。
- 導入時期：-

### `tablet_sched_disable_colocate_balance`

- デフォルト：false
- Alias: `disable_colocate_balance`
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：コロケーションテーブルのレプリカバランシングを無効にするかどうか。`TRUE` はレプリカバランシングが無効になっていることを示します。`FALSE` はレプリカバランシングが有効になっていることを示します。
- 導入時期：-

### `tablet_sched_max_balancing_tablets`

- デフォルト：500
- Alias: `max_balancing_tablets`
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：同時にバランスできるタブレットの最大数。この値を超えると、タブレットの再バランシングはスキップされます。
- 導入時期：-

### `tablet_sched_max_clone_task_timeout_sec`

- デフォルト：2 * 60 * 60
- Alias: `max_clone_task_timeout_sec`
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：タブレットのクローン作成の最大タイムアウト期間。
- 導入時期：-

### `tablet_sched_max_not_being_scheduled_interval_ms`

- デフォルト：15 * 60 * 1000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：タブレットクローンタスクがスケジュールされている場合、このパラメーターで指定された時間の間タブレットがスケジュールされていない場合、StarRocks はそのタブレットに高い優先度を与え、できるだけ早くスケジュールします。
- 導入時期：-

### `tablet_sched_max_scheduling_tablets`

- デフォルト：10000
- Alias: `max_scheduling_tablets`
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：同時にスケジュールできるタブレットの最大数。この値を超えると、タブレットのバランシングと修復チェックはスキップされます。
- 導入時期：-

### `tablet_sched_min_clone_task_timeout_sec`

- デフォルト：3 * 60
- Alias: `min_clone_task_timeout_sec`
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：タブレットのクローン作成の最小タイムアウト期間。
- 導入時期：-

### `tablet_sched_num_based_balance_threshold_ratio`

- デフォルト：0.5
- Alias: -
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：数ベースのバランシングはディスクサイズバランスを損なう可能性がありますが、ディスク間の最大ギャップは `tablet_sched_num_based_balance_threshold_ratio` * `tablet_sched_balance_load_score_threshold` を超えることはできません。クラスター内に A から B へ、そして B から A へと常にバランシングしているタブレットがある場合、この値を減らしてください。タブレットの分散をよりバランスさせたい場合、この値を増やしてください。
- 導入時期：- 3.1

### `tablet_sched_repair_delay_factor_second`

- デフォルト：60
- Alias: `tablet_repair_delay_factor_second`
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：レプリカが修復される間隔 (秒単位)。
- 導入時期：-

### `tablet_sched_slot_num_per_path`

- デフォルト：8
- Alias: `schedule_slot_num_per_path`
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：BE ストレージディレクトリで同時に実行できるタブレット関連タスクの最大数。v2.5 以降、このパラメーターのデフォルト値は `4` から `8` に変更されました。
- 導入時期：-

### `tablet_sched_storage_cooldown_second`

- デフォルト：-1
- Alias: `storage_cooldown_second`
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：テーブル作成時からの自動冷却の遅延時間。デフォルト値 `-1` は自動冷却が無効になっていることを指定します。自動冷却を有効にするには、このパラメーターを `-1` より大きい値に設定します。
- 導入時期：-

### `tablet_stat_update_interval_second`

- デフォルト：300
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：FE が各 BE からタブレット統計を取得する時間間隔。
- 導入時期：-

### `enable_range_distribution`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：テーブルを `DISTRIBUTED BY` 句なしで作成する場合に、Range-based Distribution セマンティクスをデフォルトのテーブル分散方法として使用するかどうか。この設定は共有データモードでのみ有効であり、共有なしモードでは効果がありません。`false` に設定すると、このデフォルト動作が無効になり、そのようなテーブルは代わりに従来のデフォルト分散動作を使用します（PRIMARY KEY テーブルはデフォルトで hash、DUPLICATE KEY テーブルは random となり、AGGREGATE KEY または UNIQUE KEY テーブルは明示的な `DISTRIBUTED BY` 句が必要です）。`DISTRIBUTED BY` 句なしで作成されたマテリアライズドビューにはさらに `enable_mv_range_distribution` が必要です。
- 導入時期：v4.1.0

### `enable_mv_range_distribution`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：非同期マテリアライズドビューを `DISTRIBUTED BY` 句なしで作成する場合に、Range-based Distribution セマンティクスをデフォルトの分散方法として使用するかどうか。この設定はテーブルには影響しません。この設定と `enable_range_distribution` の両方が `true` で、かつ共有データモードである場合にのみ、デフォルトで Range-based Distribution セマンティクスが選択されます。それ以外の場合、テーブルが range 分散になる環境であっても、マテリアライズドビューは従来のデフォルト分散動作（増分維持されるマテリアライズドビューはキー列による hash、それ以外は random）を使用します。
- 導入時期：v4.2.0

### `tablet_reshard_max_parallel_tablets`

- デフォルト：10240
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：並行して分割または結合できるタブレット数の最大値。
- 導入時期：v4.1.0

### `tablet_reshard_target_size`

- デフォルト：10737418240 (10 GB)
- タイプ：Int
- 単位：Bytes
- 変更可能：Yes
- 説明：SPLIT または MERGE 操作後のタブレットのターゲットサイズ。この値が正の値の場合、同じ名前のテーブルプロパティ `tablet_reshard_target_size` を設定した Range 分散テーブルでは、この値の代わりにそのプロパティが使用されます。対象は、自動分割と自動結合、ターゲットサイズを指定しない SPLIT および MERGE ステートメント、タブレットの事前分割、オンライン Range Rewrite と Rollup です。`0` に設定すると、このテーブルプロパティを設定したテーブルも含め、すべてのテーブルでサイズに基づくタブレットの自動分割と自動結合が無効になります。共有データクラスタでこの値を `0` にしてオンライン Range Rewrite を実行すると、各最新ベースインデックスの現在のタブレット数を要求数として使用し、既存の境界を再利用せず、新しいソートキースペースで境界を再計算します。サンプリングで十分な数の異なる境界を生成できない場合、実際のタブレット数は少なくなることがあります。
- 導入時期：v4.1.0

### `tablet_reshard_max_split_count`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：古いタブレットを分割できる新しいタブレットの最大数。
- 導入時期：v4.1.0

### `tablet_reshard_orderby_max_split_count`

- デフォルト：2
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：分割が完全な UNSHARE 再書き込みを伴う場合、つまり `ORDER BY` キーが主キーと異なる range 分散 PRIMARY KEY テーブルの場合に、1 つのソースタブレットが分割される新しいタブレットの最大数。この種の分割では親の共有セグメントを range でフィルタできないため、すべての子タブレットが丸ごと書き直され、ファンアウトが大きいほど読み取りの増幅が倍増します。さらに `tablet_reshard_max_split_count` によって制限されます。`1` 以下の値ではこの追加の制限が無効になります。
- 導入時期：v4.2.0

### `tablet_reshard_orderby_max_split_tablets_per_job`

- デフォルト：0
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：分割が完全な UNSHARE 再書き込みを伴う場合に、1 つの分割ジョブが**分割**できるソースタブレットの最大数。最大のタブレットが優先的に選択されます。これが制限するのは分割のファンアウトであり、再書き込み量ではない点に注意してください。分割されなかった兄弟タブレットも置き換え後のインデックスでは identical タブレットとなり、UNSHARE コンパクションはパーティション単位で実行されるため、それらも書き直されます。`0` 以下の値はウェアハウスのコンピュートノード数を意味します。
- 導入時期：v4.2.0

### `tablet_reshard_orderby_split_interval_second`

- デフォルト：180
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：分割が完全な UNSHARE 再書き込みを伴うテーブルについて、直前の tablet reshard ジョブが完了してから自動分割が再度トリガーされるまでの待機期間。コンパクションスロットが占有されている間に蓄積した小さなファイルを size-tiered コンパクションが処理するための時間を確保します。`0` 以下の値では待機が無効になります。この間隔は直前のジョブが保持されている間しか適用できない点に注意してください（保持期間は `tablet_reshard_history_job_keep_max_ms` を参照）。
- 導入時期：v4.2.0

### `tablet_reshard_min_split_size`

- デフォルト：2147483648 (2 GB)
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：タブレットのプリスプリットで生成されるタブレットの最小サイズ。この値は、自動分割がインデックスを広げる際に生成するタブレットの最小サイズでもあります。マテリアライズドインデックスのタブレット数が、ウェアハウスのコンピュートノード数（`tablet_reshard_max_split_count` により上限が課されます）を下回り、かつインデックスのデータ量がその数とテーブルのターゲットサイズ（テーブルプロパティ `tablet_reshard_target_size` が設定されている場合はその値、それ以外は FE 設定 `tablet_reshard_target_size`）の積を下回っている間、サイズベースの分割の対象にならないタブレットを 1 つずつ追加で分割します。そのたびに、現在の分割数で割った 1 つあたりのサイズが最も大きいタブレットを分割し、インデックスのタブレットがスロットごとに 1 つになるか、どのタブレットをさらに分割してもこの値より小さいタブレットが生じるようになるまで続けます。1 つのタブレットの分割数は、1 回の分割で許される数を超えません。したがってこの値を大きくすると当該分割も遅くなり、あるテーブルのターゲットサイズ以上に設定するとそのテーブルでは当該動作は無効になり、サイズベースの分割のみが残ります。また、プリスプリット時のコンピュートノード数へのアライメントを制限し、ノード数の多いクラスターで小さなロードが多数の極小タブレットに分割されないようにします。`tablet_reshard_target_size` 以下にする必要があります。
- 導入時期：v4.1.0

### `tablet_reshard_history_job_keep_max_ms`

- デフォルト：259200000 (72 hours)
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：完了したタブレット SPLIT/MERGE ジョブの保持期間。vacuum は最近完了したジョブを参照して削除してはならないバージョンを判断するため、この値の方が小さい場合でも、完了したジョブは少なくとも `lake_autovacuum_grace_period_minutes` の間、かつ full vacuum のメタデータ有効期限（デフォルトは 2 日）以上保持されます。
- 導入時期：v4.1.0

### `tablet_reshard_colocate_checker_membership_batch_size`

- デフォルト：1000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：共有データクラスタにおいて、range-colocate チェッカーが 1 回の `getShardInfo` メンバーシップ読み取りバッチ RPC で StarOS に送信するタブレットの最大数。`1` 未満の値は `1` として扱われます。
- 導入時期：v4.1.3

### `tablet_reshard_colocate_checker_convergence_batch_size`

- デフォルト：64
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：range-colocate チェッカーが 1 回の `queryShardGroupStable` 配置収束バッチ RPC で StarOS に送信する PACK シャードグループの最大数。各グループの安定性チェックはサーバー側で計算されるため、バッチを小さくすると RPC 1 回あたりのレイテンシを抑えられ、完全な結果は複数回の呼び出しにわたって組み立てられます。`1` 未満の値は `1` として扱われます。
- 導入時期：v4.1.3

### `tablet_reshard_colocate_checker_convergence_cache_ttl_ms`

- デフォルト：1000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：range-colocate チェッカーの配置収束ネガティブキャッシュの TTL。このウィンドウ内では、StarOS が直前に「未収束」と報告した PACK シャードグループは再問い合わせされず、そのグループが移行中である間の 1 ティックあたりの `queryShardGroupStable` 負荷を抑えます。キャッシュされるのは未収束の結果のみであるため、古いエントリはグループが安定状態に切り替わるのを最大このウィンドウ分だけ遅らせるだけで、早すぎる切り替えを引き起こすことはありません。`0` 以下の値はキャッシュを無効にします。
- 導入時期：v4.1.3

### `enable_tablet_pre_split_for_insert_from_files`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`INSERT INTO ... SELECT FROM FILES()` 形式の取り込みに対して、サンプリングベースのタブレット事前分割（Sample-Based Tablet Pre-Split）を有効にするかどうか。v4.1.0 で GA となり既定で有効。クラスタ全体で無効化するには `false` に設定します。事前分割が実行されるには、セッション変数 `enable_tablet_pre_split` も `true` である必要があります。
- 導入時期：v4.1.0

### `enable_tablet_pre_split_for_broker_load`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：Broker Load に対してサンプリングベースのタブレット事前分割を有効にするかどうか。v4.1.0 で GA となり既定で有効。クラスタ全体で無効化するには `false` に設定します。事前分割が実行されるには、セッション変数 `enable_tablet_pre_split` も `true` である必要があります。
- 導入時期：v4.1.0

### `enable_tablet_pre_split_for_insert_from_table`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`INSERT INTO ... SELECT FROM <table>` 形式の取り込みに対して、サンプリングベースのタブレット事前分割を有効にするかどうか。ソースには内部 OLAP テーブルのほか、Hive、Iceberg、Paimon、Delta Lake、Hudi、JDBC、Elasticsearch など External Catalog のテーブルを指定できます。ビューはソースとしてサポートされません。外部ソースのサイズをテーブル統計から見積もれない場合、その取り込みは事前分割をスキップします。自動 Range パーティションのターゲットをサポートし、明示的に指定された通常／一時パーティション、および static／dynamic の両方の `INSERT OVERWRITE` を含みます。`INSERT INTO` と static `INSERT OVERWRITE` では手動 Range パーティションのターゲットもサポートします。`INSERT INTO` は既存の空パーティションを、上書きは置き換え用の一時パーティションを分割し、いずれもパーティションは一切作成しません。内部テーブルのソースを `PARTITION (...)` で限定している場合は、それらのパーティションだけからサンプリングします。クエリが単一の内部テーブルだけを対象とし、集計、結合、集合演算を含まない非増分の非同期マテリアライズドビューのリフレッシュも、同じ方法でサンプリングされます。v4.1.0 で GA となり既定で有効。クラスタ全体で無効化するには `false` に設定します。事前分割が実行されるには、セッション変数 `enable_tablet_pre_split` も `true` である必要があります。ロールバックする場合は `false` に設定してください。以降の INSERT-from-table 取り込みは即座に事前分割をスキップします。
- 導入時期：v4.1.0

### `enable_tablet_pre_split_for_mv_refresh`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：Range 分散の増分マテリアライズドビュー（incremental materialized view）のリフレッシュに対して、サンプリングベースのタブレット事前分割を有効にするかどうか。この種のビューは隠し row-id 列をキーとし、その値域が事前に分かっているため、境界はサンプリングではなく導出によって求められ、データは一切読み取られません。クラスタ全体で無効化するには `false` に設定します。事前分割が実行されるには、セッション変数 `enable_tablet_pre_split` も `true` である必要があります。
- 導入時期：v4.2.0

### `tablet_pre_split_pre_submit_timeout_seconds`

- デフォルト：300
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割における「提出前フェーズ」（サンプリング + 境界プランニング + reshard ジョブの構築）の壁時計予算。超過するとコーディネーターは事前分割をスキップし、取り込みは元の単一タブレット経路で続行されます。デフォルト 300 秒：データ階層サンプラーは大規模データセット／低速なオブジェクトストレージでは数十秒かかることがあり（テストでは ~40GB の多数ファイル Parquet 取り込みのサンプリングに約 78 秒）、この予算は主に大規模な取り込みに影響します ── まさに事前分割の恩恵を受ける取り込みです。小規模な取り込みはいずれにせよ 1 秒未満でサンプリングが完了します。サンプリング中、取り込みは最大でこの時間だけ `PENDING` にとどまるため、取り込み自体のタイムアウトより小さい値に設定してください。
- 導入時期：v4.1.0

### `tablet_pre_split_post_submit_wait_seconds`

- デフォルト：300
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割のコーディネーターが、受理済み reshard ジョブを待機する最長時間。Broker Load と動的上書きとして実行される `INSERT OVERWRITE` はジョブの新しいタブレットレイアウトが導入されるまでのみ待機し、その他の取り込みはジョブが `FINISHED` に到達するまで待機します。いずれも同期的に待機し、タイムアウト時は **中止せずに継続実行** します — 取り込みはその時点で可視のタブレットレイアウトに対してプランされます（デーモンがまだ遷移していなければ元の単一タブレットレイアウト、待機放棄後にデーモンがレースで完了した場合は部分的／完全に分割後のレイアウトとなり得ます）。`tablet_pre_split_post_submit_hard_cap` カウンタがタイムアウトを記録します。テスト用の厳格な `runPreSplit` ラッパーはタイムアウト時に `PreSplitPostSubmitTimeoutException` を送出して呼び出し元の取り込みを中止します。Broker Load では、待機は broker pending task がファイル一覧を解決した後、`beginTxn` が `T_load` を開く前に行われます — 1 テーブルあたり最大この秒数だけ `pending_load_task_scheduler` のスレッドを占有しますので、事前分割可能なテーブルを対象とする Broker Load が並行して多数走る環境では `max_broker_load_job_concurrency` を適切に設定してください。**運用上の注意：** 待機中も Broker Load は `SHOW LOAD` 上 `PENDING` として報告され、Load 自身の `timeoutSecond` の対象となります — 通常運用における最小の Broker Load タイムアウトより十分小さい値に設定してください。
- 導入時期：v4.1.0

### `tablet_pre_split_sample_byte_limit`

- デフォルト：16777216 (16 MiB)
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割の data-tier リザーバーサンプラーが FE 側の累積バッファに保持できるソフトバイト上限。累積値がこの上限を超えるとサンプラーは読み取りを停止します。最初の 1 行は常に採用されるため、サイズ超過の単一行でも空でないサンプルが得られます。
- 導入時期：v4.1.0

### `tablet_pre_split_data_tier_scan_byte_limit`

- デフォルト：4294967296 (4 GiB)
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割の data tier が、Broker Load または `INSERT INTO ... SELECT FROM FILES()` の取り込みでスキャンするソースファイルのバイト数のソフト上限。入力がこれを超える場合はすべてのファイルではなく一部のファイルからサンプリングするため、入力量が増えてもサンプリング時間が伸びなくなります。ただし、パーティション列がパスではなくファイルのデータから取られる場合、またはパス由来と定数由来のパーティション列が混在する場合は、サブセットではパーティション全体を取りこぼすおそれがあるため、引き続きすべてのファイルをスキャンします。ファイルはパス順に並べ、等しいバイト間隔で選ぶため、大きいファイルほど選ばれやすくなります。パーティション列がファイルパスから取られる場合（`COLUMNS FROM PATH` または `columns_from_path`）、各パーティションにはバイト数に比例して上限が配分され、少なくとも 1 ファイルが選ばれます（パーティション数が `tablet_pre_split_data_tier_max_scan_files` より多い場合を除く）。各パーティションのデータ量は、そのパーティションの全ファイルのバイト数から求めます。ファイル単位で選ぶため、1 ファイルが上限より大きい場合などはスキャン量が上限を超えることがあります。タブレット数は引き続き入力全体から決まります。`0` を指定するとすべてのファイルをスキャンします。

### `tablet_pre_split_data_tier_min_scan_files`

- デフォルト：64
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割の data tier が取り込みファイルの一部だけをサンプリングする場合に（`tablet_pre_split_data_tier_scan_byte_limit` を参照）、最低限スキャンするファイル数。個々のファイルが大きい場合や、各ファイルがソートキーの狭い範囲しか含まない場合でも、サンプルが十分な数の独立したファイルにまたがるようにします。パーティション列がファイルパスから取られる場合、この下限はバイト数に比例して各パーティションに配分されます。この下限を満たすために、スキャン量が `tablet_pre_split_data_tier_scan_byte_limit` を超えることがあります。ただし、スキャン量がその 4 倍に達した時点で下限のためのファイル追加は止まるため、ファイルが大きくてもスキャン時間が何倍にも膨らむことはありません。`tablet_pre_split_data_tier_max_scan_files` が正の値の場合はこの下限より優先されます。

### `tablet_pre_split_data_tier_max_scan_files`

- デフォルト：512
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割の data tier が取り込みファイルの一部だけをサンプリングする場合に（`tablet_pre_split_data_tier_scan_byte_limit` を参照）、スキャンするファイル数の上限。サブセットの各ファイルはデータを読む前にメタデータの問い合わせを 1 回必要とするため、上限がないと小さいファイルが大量にあるサブセットでは問い合わせだけで数分かかることがあります。パーティション列がファイルパスから取られる場合、この上限はバイト数に比例して各パーティションに配分されます。各パーティションには引き続き少なくとも 1 ファイルが選ばれるため、最大でパーティション数と同じ数だけ上限を超えることがあります。パーティション数が上限より多い場合は、データ量の多いパーティションだけを、それぞれ 1 ファイルずつサンプリングします。この上限は `tablet_pre_split_data_tier_min_scan_files` より優先されます。`0` または負の値を指定すると上限はなくなります。

### `tablet_pre_split_meta_tier_overlap_threshold`

- デフォルト：0.3
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割の meta tier（Parquet/ORC の row-group メタデータ）が境界を計算する際に許容される重なり率の最大値。この閾値を超えると、最小値でソートした累積行数が単調でなくなるため、meta tier は data tier（行サンプリング）にフォールバックします。
- 導入時期：v4.1.0

### `tablet_pre_split_meta_tier_footer_read_parallelism`

- デフォルト：16
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割の meta tier がファイルベースのロードソース（`FILES()` または Broker Load）から並行して読み取る Parquet/ORC フッターの数。フッターの読み取りはファイルごとに独立しており、サンプラーは集約した統計情報をソートするため、並行化は事前分割フックの実時間を短縮するだけです（各フッターはリモートへの 1 往復であり、ファイル数の多いソースではこれを直列に数百回繰り返すことになります）。`1` に設定すると並行化を無効化します。
- 導入時期：v4.1.0

### `tablet_pre_split_max_partitions_per_load`

- デフォルト：32
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：1 回のサンプリングベースのタブレット事前分割で対象とする予測パーティション数の上限。サンプリングによる取り込みでは、上限を超えた予測パーティション（データ量が最も少ないもの。data tier が一部のファイルだけをサンプリングし、かつパーティション値がファイルパスから取られる場合はバイト数、それ以外はサンプル数で判断）は破棄され、ランタイムの自動パーティション作成にフォールバックして事前分割は行われません。多パーティション取り込みでフック実行時間が暴走するのを防ぎます。Row ID がリフレッシュクエリで計算されるフィンガープリントである増分マテリアライズドビューのリフレッシュでは、書き込み先の一時パーティションは事前分割の前に作成済みです。条件を満たすパーティションのうちパーティション名の順に上限までが事前分割され、残りは作成時の 1 つのタブレットのままになります。各パーティションの取り分は、引き続きリフレッシュが書き込むすべてのパーティションをもとに計算されます。0 または負値を指定するとこの上限は無効化されます。
- 導入時期：v4.1.0

### `tablet_pre_split_target_size`

- デフォルト：0
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：サンプリングベースのタブレット事前分割が取り込みの分割数を決める際に基準とするタブレットサイズ。既定値 `0` は `tablet_reshard_target_size` を継承します。FE 設定 `tablet_reshard_target_size` が正の値の場合、同じ名前のテーブルプロパティを設定した Range 分散テーブルは、そのプロパティを基準に事前分割されます。優先順位は、テーブルプロパティ `tablet_reshard_target_size`、この値（`0` より大きい場合）、FE 設定 `tablet_reshard_target_size` の順です。この値を小さくすると、クラスタ内の他のタブレットを小さくすることなく、その取り込みの書き込み並列度だけを上げられます。バックグラウンドのタブレット分割／マージデーモンは引き続き `tablet_reshard_target_size` を基準に判定するため、取り込み完了後に細かくなったタブレットをまとめ直します。これは新規の Range 分散パーティション（たとえば `INSERT OVERWRITE` の置き換えパーティション）に書き込む取り込みで特に重要です。そうしたパーティションは全域をカバーする単一タブレットから始まるため、そのままでは 1 つの BE ノードだけが書き込むことになります。推定データ量が、有効な目標タブレットサイズと `tablet_reshard_min_split_size` のうち小さい方の 2 倍というしきい値を下回る場合、サンプリングによる事前分割は行われず、取り込みはそのまま続行されます。まず取り込み全体で判定し、続いて非パーティションテーブルでは data tier のサンプリング後にベースインデックスの推定データ量で、パーティションテーブルでは対象パーティションごとの推定データ量で判定します。推定データ量 0 はサイズ不明を意味し、スキップの理由にはなりません。`INSERT INTO ... SELECT` が読み取る内部テーブルのサイズ統計に最新の取り込みがまだ反映されていない場合も、しきい値は適用されません。

#### サンプリングベースのタブレット事前分割のロールバック

ダウングレード前あるいは本番環境でのロールバック時に、安全に本機能を無効化する手順：

1. 4 つの事前分割フラグをすべて `false` に設定します：`enable_tablet_pre_split_for_insert_from_files`、`enable_tablet_pre_split_for_broker_load`、`enable_tablet_pre_split_for_insert_from_table`、`enable_tablet_pre_split_for_mv_refresh`。新規取り込みは即座に事前分割をスキップします。
2. 事前分割が作成した進行中の reshard ジョブがすべて終わるのを待ちます。次のクエリで状況を確認します。

   ```SQL
   SELECT DB_NAME, TABLE_NAME, JOB_TYPE, JOB_STATE
   FROM information_schema.tablet_reshard_jobs
   WHERE JOB_STATE NOT IN ('FINISHED', 'ABORTED');
   ```

   このクエリが 1 行も返さなくなればロールバックは完了です。終了状態は `FINISHED` と `ABORTED` だけで、`PENDING`、`PREPARING`、`RUNNING`、`CLEANING`、`ABORTING` のいずれかにあるジョブはまだ実行中です。
3. ダウングレードを実施します。基盤となる External-Boundaries Tablet Split は事前分割フィーチャーフラグとは独立しており、事前分割のオン／オフに関わらず利用可能です。

#### マルチパーティション版サンプリングベースのタブレット事前分割の動作上の注意（P2-a）

マルチパーティション経路は、サンプリングベースのタブレット事前分割を「1 つのステートメントで複数のパーティションをターゲットにする取り込み」へと拡張するものです。運用上の留意事項は 3 点：

- **Broker Load — 起動した取り込み自身への非対称性。** マルチパーティション事前分割フックは `BrokerLoadJob.createLoadingTask` から発火しますが、これは `task.prepare()` が当時のカタログ状態に対して sink プランを構築した **後** です。したがって Broker Load 経路では、事前作成されたパーティションと分割後のタブレットレイアウトは、同じテーブルへの **後続** の取り込みからしか見えません — フックを起動した Broker Load 自身は元のレイアウトのまま走り、対象となるパーティションは BE ランタイムの自動パーティション作成を使います。INSERT-from-FILES（`StatementPlanner.plan()` の前にフックが発火）はこの非対称性の影響を受けず、起動した取り込み自身が恩恵を受けます。
- **後続 INSERT 失敗時の事前作成パーティションの残留。** 事前作成は成功したが、起動した INSERT がそれ以外の理由（FILES のスキーマ不一致、BE クラッシュ、取り込みタイムアウト等）で失敗した場合、空の事前作成パーティションがカタログに残ります。これは `ALTER TABLE ADD PARTITION` のセマンティクスと同じで、ALTER も後続失敗時にパーティションを残します。残留を気にする運用者は `ALTER TABLE ... DROP PARTITION` で手動削除できますが、空パーティションのコストは低く、次の取り込みリトライで再利用されます。
- **手動 Range パーティションのターゲット。** ユーザーが RANGE パーティションを宣言したテーブルでは、事前分割はパーティションを作成しません。サンプリングした各行は、そのレンジを含む既存パーティションに割り当てられ、どの宣言済みレンジにも含まれない値は計画から除外されます。分割対象は、まだ空でタブレットが 1 つだけのパーティションに限られます。典型的には `ALTER TABLE ... ADD PARTITION` で追加した直後のパーティションです。ターゲットパーティションがすべてデータを保持している取り込みは、ソースをサンプリングせずに事前分割をスキップします。static `INSERT OVERWRITE` では、指定したパーティションを置き換える新しい一時パーティションを分割します。手動パーティションテーブルの dynamic `INSERT OVERWRITE`、LIST パーティション、式パーティションは対象外です。

#### 本番デプロイのガイダンス

本番クラスタでは `enable_execute_script_on_frontend = false` に設定してください。サンプリングベースのタブレット事前分割は FE 側のスクリプト実行に依存する SQL インタフェースを持たず、本番経路ではコネクタ + プランナーを介して直接サンプリングします。`enable_execute_script_on_frontend = true` のまま運用しても、事前分割の機能が追加で得られることはなく、FE の攻撃面が広がるだけです。本番クラスタの安全な既定値は無効化です。
