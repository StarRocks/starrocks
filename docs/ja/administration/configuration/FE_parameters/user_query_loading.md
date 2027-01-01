---
sidebar_position: 20
displayed_sidebar: docs
description: "FE 設定パラメーター：認証、クエリ実行、データロードに関連する設定項目。"
sidebar_label: "認証、クエリ、およびロード"
products: [oss, enterprise, cloud, anywhere]
---

# FE 設定 - 認証、クエリ、およびロード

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
- [ユーザー、ロール、権限](#ユーザーロール権限)
- [クエリ](#クエリエンジン)
- [ロードとアンロード](#ロードとアンロード)

## ユーザー、ロール、権限

### `authorization_enable_query_profile_access_check`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：キャッシュされた query profile の読み取りを制限するかどうか。`true` に設定すると、SHOW PROFILELIST、ANALYZE PROFILE、`get_query_profile` 関数、`/api/profile` および `/api/query/progress` HTTP エンドポイント、ならびに `/query` および `/query_profile` Web UI ページは、そのクエリを実行したユーザー、または SYSTEM レベルの OPERATE 権限を持つユーザーにのみ profile を返します。ユーザーが記録されていない profile（例：EXPORT ジョブや Stream Load）は、OPERATE 権限を持つ場合のみ読み取れます。`/api/query_detail` および `/api/v2/query_detail` エンドポイントはすべてのクエリを一覧に含めますが、同じルールに従って `profile` フィールド、およびその profile から生成された `explain` フィールドを省略します。`authorization_enable_admin_user_protection` も有効な場合、`root` が実行したクエリの profile は `root` 自身のみが読み取れます。`false`（デフォルト）の場合、認証済みのすべてのユーザーがすべての profile を読み取れます。これは以前のバージョンと同じ動作です。各 FE は自身が保持する profile に対してのみこのチェックを行います。クラスター全体でアクセスを制限するには、すべての FE をこの項目をサポートするバージョンにアップグレードした後、各 FE の `fe.conf` にこの項目を設定してください。有効にする際は、さらに次の 2 点に注意してください。1 つは、権限判定に呼び出し元の識別情報が必要なため `/api/query/progress` が匿名リクエストを受け付けなくなり、このエンドポイントを匿名でポーリングしていた処理が `401` を受け取るようになることです。もう 1 つは、`query_id` に対応する profile がセッションの接続先 FE にキャッシュされていない場合、`get_query_profile()` に OPERATE 権限が必要になることです。他の FE から profile を取得する RPC は呼び出し元の識別情報を持たず対向側で認可できないため、このチェックが有効な間、FE をまたぐ取得は OPERATE 権限を持つユーザーに限られます。
- 導入時期：v4.1

### `enable_new_load_job_privilege_check`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ロードジョブをロード先テーブルに対する権限に従って表示するかどうか。`true`（デフォルト）の場合、`information_schema.loads`、`load_tracking_logs`、`routine_load_jobs`、`stream_loads`、SHOW LOAD、SHOW STREAM LOAD、SHOW ROUTINE LOAD とそれらの SHOW PROC ノード、および `/api/{db}/_load_info` HTTP エンドポイントは、ジョブのすべてのロード先テーブルに対して少なくとも 1 つの権限を持つユーザー、または OPERATE 権限を持つユーザーにのみジョブを表示し、拒否された行、エラーログの URL、エラーメッセージ、プロパティは、すべてのロード先テーブルに対して SELECT 権限を持つユーザーにのみ表示します。`false` に設定すると、FE を再起動せずにこの動作を元に戻せます。上記の各箇所はそれぞれ以前の権限チェックに戻ります。つまり、4 つの `information_schema` ビュー、SHOW LOAD、SHOW PROC は権限をチェックせず、SHOW STREAM LOAD と SHOW ROUTINE LOAD はロード先テーブルの INSERT 権限を、`/api/{db}/_load_info` はデータベース内の INSERT 権限を要求し、いずれもすべてのフィールドを表示します。このとき、ロードジョブの拒否された行とエラーログの URL は、ロード先テーブルの SELECT 権限を持たないユーザーにも再び公開されます。エラーログのファイル名に含まれるランダムな部分は、この項目の影響を受けません。
- 導入時期：v4.2.1

### `enable_task_info_mask_credential`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：true の場合、StarRocks は `information_schema.tasks` および `information_schema.task_runs` で返される前に、タスク SQL 定義から資格情報を編集します。これは、DEFINITION 列に SqlCredentialRedactor.redact を適用することで行われます。`information_schema.task_runs` では、定義がタスク実行ステータスから来るか、空の場合にタスク定義ルックアップから来るかに関係なく、同じ編集が適用されます。完了したタスク実行を `_statistics_.task_run_history` にアーカイブする前にも同じ編集が適用されるため、履歴テーブルに資格情報が平文で保存されることはありません。false の場合、生のタスク定義が返され、そのままアーカイブされます (資格情報が公開される可能性があります)。マスキングは CPU/文字列処理作業であり、タスクまたは `task_runs` の数が大きい場合は時間がかかる場合があります。非編集定義が必要であり、セキュリティリスクを受け入れる場合にのみ無効にしてください。
- 導入時期：v3.5.6

### `privilege_max_role_depth`

- デフォルト：16
- タイプ：Int
- Unit:
- 変更可能：Yes
- 説明：ロールの最大ロール深度 (継承レベル)。
- 導入時期：v3.0.0

### `privilege_max_total_roles_per_user`

- デフォルト：64
- タイプ：Int
- Unit:
- 変更可能：Yes
- 説明：ユーザーが持つことができるロールの最大数（付与されたロールを通じて継承されるロールを含む）。この制限は、ロールをユーザーに付与する際にチェックされます。
- 導入時期：v3.0.0

### `ranger_hive_catalog_prefix_enabled`

- デフォルト：false
- タイプ：Boolean
- Unit: -
- 変更可能：Yes
- 説明：Ranger Hive Service (`ranger.plugin.hive.service.name`) を使用する External Catalog のプロパティ `ranger.plugin.hive.catalog_prefix.enabled` のデフォルト値。有効値が `true` の場合、StarRocks は Ranger に送る `database` リソースとして素のデータベース名ではなく `<catalog_name><separator><database_name>` を使用し、1 つの Ranger Hive Service を共有する複数の Catalog が同名のデータベースで衝突しないようにします。Catalog 側でこのプロパティを明示的に設定した場合はそちらが優先されます。変更は、それを受け取ったすべての FE で即時に有効になります。
- 導入時期：v4.2

### `ranger_hive_catalog_prefix_separator`

- デフォルト：_
- タイプ：String
- Unit: -
- 変更可能：Yes
- 説明：`ranger_hive_catalog_prefix_enabled` (または Catalog プロパティ `ranger.plugin.hive.catalog_prefix.enabled`) が `true` の場合に、Catalog 名とデータベース名の間に挿入する区切り文字。1 つの Ranger Hive Service を共有するすべての Catalog で同じ区切り文字を使う必要があるため、この項目はグローバルにのみ設定できます。
- 導入時期：v4.2

## クエリエンジン

### `brpc_send_plan_fragment_timeout_ms`

- デフォルト：60000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：プランフラグメントを送信する前に BRPC TalkTimeoutController に適用されるタイムアウト (ミリ秒単位)。`BackendServiceClient.sendPlanFragmentAsync` は、バックエンド `execPlanFragmentAsync` を呼び出す前にこの値を設定します。これは、BRPC がアイドル接続を接続プールから借りる際や送信を実行する際に待機する期間を管理します。超過した場合、RPC は失敗し、メソッドの再試行ロジックをトリガーする可能性があります。競合時に迅速に失敗させるにはこれを低く設定し、一時的なプール枯渇や低速ネットワークを許容するには高く設定します。注意: 非常に大きな値は、失敗検出を遅延させ、要求スレッドをブロックする可能性があります。
- 導入時期：v3.3.11, v3.4.1, v3.5.0

### `connector_partition_summary_max_partitions`

- デフォルト：200000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：外部テーブルの 1 列について、FE が統計情報キャッシュに保持するパーティションごとの統計情報（各パーティションの行数、NULL 数、NDV、値の範囲）の分析済みパーティション数の上限です。パーティションフィルタが選択する行数の推定に使用されます。1 パーティションあたり列ごとに約 48 バイトを使用します。分析済みパーティション数がこの値を超える列では、推定はテーブル全体の統計情報にフォールバックします。パーティション列を値ごとにマージできないテーブルに適用され、マージできるテーブルについては `connector_partition_summary_mergeable_max_partitions` を参照してください。`0` はパーティションごとの統計情報を無効にします。変更は、その後に読み込まれる統計情報に適用されます。
- 導入時期：v26.4

### `connector_partition_summary_mergeable_max_partitions`

- デフォルト：20000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：`connector_partition_summary_max_partitions` と同じ上限で、パーティション列のパーティションごとの統計情報をその列の値ごとにマージできるテーブル（Iceberg テーブルの identity パーティション列）に適用されます。上限を超えると、その列は値ごとに 1 エントリを保持し、同じ値のすべてのパーティション（例：複数の日付にまたがる 1 テナント）が 1 エントリにマージされます。そのため、その列に対するフィルタは引き続き分析済みの行数から推定され、他のテーブルより低い上限で FE のメモリと計画時間を節約できます。マージは統計情報の読み込み時にバックグラウンドで行われます。値の数が上限を超える列、または他のパーティション列に対するフィルタは、テーブル全体の統計情報にフォールバックします。`0` はこれらのテーブルのパーティションごとの統計情報を無効にします。変更は、その後に読み込まれる統計情報に適用されます。
- 導入時期：v26.4

### `connector_partition_summary_load_timeout_second`

- デフォルト：60
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明：外部テーブルの列のパーティションごとの統計情報（`connector_partition_summary_max_partitions` を参照）を統計情報キャッシュに読み込むクエリのタイムアウト。これらのクエリはすべてのテーブルの統計情報キャッシュを読み込むスレッド上で実行されるため、停止したクエリは他のテーブルの統計情報を遅らせます。読み込みがタイムアウトした列はテーブル全体の統計情報を保持します。`<= 0` は `statistic_collect_query_timeout` を使用します。
- 導入時期：v26.4

### `connector_table_analyze_scan_bytes_cap`

- デフォルト：2147483648（2 GB）
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：外部テーブル（Iceberg および Delta Lake）の統計情報収集における主要なスキャンごとのバイト予算です。(パーティション, 列) ごとの各統計スキャンは、開いた split のバイトサイズを累積し、この予算に達すると早期に停止します（ソフト上限：最後の split は予算を超過する場合があります）。これにより、過大な単一パーティションや非パーティションテーブルは、失敗やタイムアウトの代わりに、上限付きの劣化サンプルとして収集されます。`0` 以下の値はこの次元が無制限であることを意味します。1 パーティションは列ごとに独立したスキャンを実行するため、収集する列数に合わせて調整してください。このパラメータと `connector_table_analyze_scan_files_cap`、`connector_table_analyze_scan_rows_cap` をすべて `0` 以下に設定すると、上限付きコスト収集が完全に無効化され、フルスキャンにフォールバックします。`ANALYZE TABLE ... PROPERTIES("scan_bytes_cap" = "...")` によりステートメント単位で上書きできます。
- 導入時期：v4.1

### `connector_table_analyze_scan_files_cap`

- デフォルト：1000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：外部テーブル（Iceberg および Delta Lake）の統計情報収集における副次的なスキャンごとのファイル数予算です。統計スキャンは、この数のファイルを開いた時点で早期に停止し、非常に多数の小さなファイルで構成されるパーティションの収集コストを抑えます。`0` 以下の値はこの次元が無制限であることを意味します。`ANALYZE TABLE ... PROPERTIES("scan_files_cap" = "...")` によりステートメント単位で上書きできます。
- 導入時期：v4.1

### `connector_table_analyze_scan_rows_cap`

- デフォルト：10000000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：外部テーブル（Iceberg および Delta Lake）の統計情報収集における補助的なスキャンごとの推定行数予算です。統計スキャンは、スキャンした推定行数がこの予算に達した時点で早期に停止します。split ごとの行数は推定しかできない（レコード数はファイル単位で記録され、split 単位ではない）ため、これは主要な制御ではなく補助的なソフト予算です。デフォルト値は `connector_table_query_trigger_analyze_small_table_rows` と揃えられています。`0` 以下の値はこの次元が無制限であることを意味します。`ANALYZE TABLE ... PROPERTIES("scan_rows_cap" = "...")` によりステートメント単位で上書きできます。
- 導入時期：v4.1

### `connector_table_analyze_query_timeout`

- デフォルト：360
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明：外部テーブルの統計情報収集クエリ 1 本あたりの最大実行時間です。統計収集は (パーティション, 列グループ) ごとにクエリを発行し、各クエリは上記のスキャン予算の範囲で 1 パーティションを読み取って固定サイズのスケッチを生成するため、通常は 1 秒未満で返ります。この上限がない場合、各クエリは収集ジョブ全体の予算である `statistic_collect_query_timeout` の残り時間をそのまま引き継ぐため、過負荷の BE に詰まったクエリ 1 本が予算を使い切り、それ以降のパーティションがまったく収集されなくなる可能性があります。コールドストレージや遠隔のオブジェクトストレージで、制限付きスキャンでも時間がかかる場合はこの値を大きくしてください。`0` 以下の値は個別の上限を無効にし、クエリが再びジョブの残り予算全体を使用できるようになります。実際に適用されるタイムアウトは、常にこの値とジョブの残り予算のうち小さい方です。
- 導入時期：v4.1

### `connector_table_analyze_min_column_coverage_ratio`

- デフォルト：0.5
- タイプ：Double
- 変更可能：Yes
- 説明：ある列の統計情報を記録するために必要な最低カバレッジ、すなわち外部テーブルの統計情報収集が要求したパーティションのうち実際に収集できた割合の下限です。途中で打ち切られた収集（一部のクエリが許容されてスキップされた場合や、ジョブが途中で失敗した場合）でも、読み取れたパーティションの行は書き込まれ、いくつのパーティションを要求したかも記録されるため、読み取り側は正しくスケールできます。しかしカバレッジが一定を下回ると、それは割に合わなくなります。行数は収集できたパーティションから外挿できますが、NDV は外挿されません。そして NDV こそ、結合カーディナリティ推定が最も敏感に反応する入力です。パーティションの 20 分の 1 しか収集できていない列は、実際の約 20 分の 1 の NDV を事実として optimizer に渡すことになります。この比率を下回る列にはメタデータを記録せず、optimizer はコネクタ自身のテーブルメタデータにフォールバックします。正確な行数と NDV なし、つまり自信を持った誤った値ではなくデフォルトの選択率が使われます。テーブル全体ではなく収集が要求した分を分母として測るため、サンプリングであるというだけでカバレッジ不足とは判定されません。`0` 以下の値は、収集できた分をそのまま記録します。
- 導入時期：v4.2.0

### `connector_table_analyze_partitions_per_query`

- デフォルト：16
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：外部テーブル（Iceberg）の統計情報収集クエリの 1 回のスキャンで収集する小さなパーティションの最大数です。小さなパーティションは、メタデータ上の行数、ファイル数、データサイズの合計がスキャン上限（`connector_table_analyze_scan_rows_cap`、`connector_table_analyze_scan_files_cap`、`connector_table_analyze_scan_bytes_cap`）に収まる限り、パーティションごとにグループ化して 1 本のクエリでまとめて収集されます。これにより、小さなパーティションが多いテーブルの収集クエリ数が減ります。`statistic_collect_parallel` を使い切るために、1 本のクエリがこのようなスキャンを複数まとめる場合もあります。`1` を指定すると、パーティションごとに 1 本のクエリで収集します。
- 導入時期：-

### `connector_table_analyze_collect_sql_shape`

- デフォルト：agg
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：外部テーブルの統計情報収集クエリの SQL 形式です。`agg` はすべての列の統計情報を 1 回の集計で計算し、その結果を列ごとの行に変換するため、BE の CPU 使用量が少なくなります。`cte` はデータを 1 回スキャンし、共有したスキャン上で列ごとに集計を実行します。有効な値：`agg` と `cte`。
- 導入時期：-

### `connector_table_analyze_branch_pipeline_dop_limit`

- デフォルト：4
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：複数のスキャン分岐を持つ外部テーブルの統計情報収集クエリ（1 つのタスクを列で分割したもの、または複数のパーティションをまとめたもの）に割り当てる `pipeline_dop` の上限です。このようなクエリの並列度は `min(この値, max(1, statistic_collect_parallel / branch_count))` です。単一スキャンのクエリは設定された並列度をそのまま使用します。この上限により、分岐数が少ない場合に各分岐へ過大な `pipeline_dop` が割り当てられるのを防ぎつつ、分岐が少ないときの並列度を適切に引き上げます。`1` 未満の値は `1` として扱われます。
- 導入時期：-

### `connector_table_analyze_sample_enumeration_ratio`

- デフォルト：100
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：外部テーブル（Iceberg および Delta Lake）の統計情報スキャンがスキャン上限（`connector_table_analyze_scan_rows_cap`、`connector_table_analyze_scan_files_cap`、`connector_table_analyze_scan_bytes_cap`）で打ち切られる場合に列挙するファイル数の上限を、`connector_table_analyze_scan_files_cap` の倍数で指定します。このようなスキャンは、範囲内のすべてのファイルからファイルパスのハッシュで読み取るファイルを選ぶため、すべてのファイルを列挙する必要があります。ファイル数上限のこの倍数まで列挙すると、FE は列挙を停止し、それまでに列挙したファイルの中から選びます。これにより、ファイル数が非常に多いテーブルでも FE の計画処理の負荷が抑えられます。上限はファイル数上限に連動するため、ファイル数上限を変更しても、列挙したファイルのうち読み取る割合は変わりません。`0` 以下の値、またはファイル数上限が設定されていない場合は無制限です。
- 導入時期：-

### `connector_table_analyze_sample_outlier_budget_ratio`

- デフォルト：0.05
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：外部テーブルの ANALYZE SAMPLE が、他より大幅に大きいパーティションを読み取るために追加できる読み取り量の、サンプリング読み取り量に対する割合です。これらのパーティションと、パーティション列の NULL 値を含むパーティションは独立した層となります。NULL 値を含むパーティションは常に読み取られ、各パーティションの読み取り量はクエリごとのスキャン上限に制限されます。テーブルの行数、NULL 数、NDV はコネクタのメタデータにあるパーティションサイズに基づいて層別に推定されます。`0` を指定すると層別サンプリングを無効にします。
- 導入時期：-

### `connector_table_analyze_dropped_partition_stats_cleanup_interval_second`

- デフォルト：3600
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明：Leader FE が、統計情報収集とは独立して、外部テーブルで削除されたパーティションの列統計情報を定期的に削除する間隔です。収集終了時のクリーンアップでは、テーブルの最後の収集より後に削除されたパーティションや、その時点でまだ `connector_table_analyze_dropped_partition_stats_grace_second` の保持期間内にあったパーティションが残ります。定期クリーンアップは、1 回あたり限られた数のテーブルに同じルールを適用します。対象は最後に FULL 収集で統計情報を収集した列のみで、サンプリング収集の列は次回の収集時にクリーンアップされます。保留中または実行中の収集があるテーブルはスキップされます。`0` 以下の値は定期クリーンアップを無効にします。`connector_table_analyze_dropped_partition_stats_grace_second` が `0` 以下の場合も定期クリーンアップは無効です。
- 導入時期：v4.2.1

### `connector_table_analyze_dropped_partition_stats_grace_second`

- デフォルト：86400
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明：外部テーブルで既に存在しないパーティションの列統計情報を保持する期間です。統計情報収集が成功して終了するたびに、テーブルの現在のパーティション一覧に含まれないパーティションについて、その統計行の最終書き込みからこの値より長く経過していれば、その統計情報を削除します。このクリーンアップがない場合、削除されたパーティション（例えば Iceberg で期限切れまたは削除されたパーティション）の統計情報がテーブルの行数、NDV、min/max に引き続き反映されます。保持期間は、並行する収集ジョブが書き込んだばかりで、現在の収集ジョブのパーティション一覧にはまだ含まれていないパーティションを保護します。`0` 以下の値はクリーンアップを無効にします。
- 導入時期：v4.2.1

### `connector_table_analyze_memory_backoff_budget_second`

- デフォルト：300
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明：外部テーブルの統計情報収集ジョブ 1 件が、BE のメモリ解放を待つために費やせる合計時間です。BE プロセス全体のメモリ超過によって収集クエリが拒否された場合、その不足は他の処理が原因で自然に解消するため、失敗したパーティションとして数えるのではなく、一定時間待ってから再試行します。ただしこれは短いスパイクに限って成立します。メモリ不足が継続している場合はすべてのクエリが拒否されるため、この上限がないとジョブは `statistic_collect_query_timeout` の予算全体をスリープに費やし、その間 `connector_table_query_trigger_analyze_max_running_task_num` のスロットを 1 つ占有し続けます。統計は何も収集されず、他のテーブルの収集も妨げられます。予算を使い切るとジョブは待機をやめ、失敗は再試行が導入される前と同様に `statistic_full_statistics_failure_tolerance_ratio` にカウントされ、クラスタが回復した後に再度トリガーできるよう早めに終了します。`0` 以下の値は待機時間を無制限にし、`statistic_collect_query_timeout` のみで制限されます。
- 導入時期：v4.2.0

### `connector_table_query_trigger_analyze_failure_backoff_max_second`

- デフォルト：1800
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明：クエリによってトリガーされる analyze が失敗し続けているテーブルを、再試行するまで最大どれだけ放置するかを指定します。失敗した収集はメタデータをまったくコミットしないため、収集しようとしていた統計は欠けたままとなり、次のクエリが再び収集を要求します。するとスケジューラは 1 tick 後、つまり `connector_table_query_trigger_task_schedule_interval` 秒ごとに同じジョブを実行し、失敗が続く限りこれが繰り返されます。上記の interval 系の設定はこれを防げません。それらは失敗したジョブが書き込まなかったメタデータと比較しているためです。連続して失敗するたびに放置時間は 2 倍になり、1 分から始まってこの上限で止まります。収集が 1 回成功すればリセットされます。手動の `ANALYZE` が抑制されることはありません。`0` 以下の値はバックオフを無効にし、スケジュールの tick ごとに再試行する動作に戻します。
- 導入時期：v4.2.0

### `connector_table_query_trigger_analyze_large_table_interval`

- デフォルト：12 * 3600
- タイプ：Int
- 単位：Second
- 変更可能：Yes
- 説明：大規模テーブルのクエリトリガー ANALYZE タスクの間隔。
- 導入時期：v3.4.0

### `connector_table_query_trigger_analyze_max_pending_task_num`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE で保留状態にあるクエリトリガー ANALYZE タスクの最大数。
- 導入時期：v3.4.0

### `connector_table_query_trigger_analyze_max_running_task_num`

- デフォルト：2
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE で実行状態にあるクエリトリガー ANALYZE タスクの最大数。
- 導入時期：v3.4.0

### `connector_table_query_trigger_analyze_small_table_interval`

- デフォルト：2 * 3600
- タイプ：Int
- 単位：Second
- 変更可能：Yes
- 説明：小規模テーブルのクエリトリガー ANALYZE タスクの間隔。
- 導入時期：v3.4.0

### `connector_table_query_trigger_analyze_small_table_rows`

- デフォルト：10000000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：クエリトリガー ANALYZE タスクのテーブルが小規模テーブルであるかどうかを判断するためのしきい値。
- 導入時期：v3.4.0

### `connector_table_query_trigger_task_schedule_interval`

- デフォルト：30
- タイプ：Int
- 単位：Second
- 変更可能：Yes
- 説明：スケジューラースレッドがクエリトリガーバックグラウンドタスクをスケジュールする間隔。この項目は v3.4.0 で導入された `connector_table_query_trigger_analyze_schedule_interval` を置き換えるものです。ここで、バックグラウンドタスクとは v3.4 の `ANALYZE` タスクと、v3.4 以降の低カーディナリティ列の辞書収集タスクを指します。
- 導入時期：v3.4.2

### `enable_connector_query_trigger_extend_sample`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クエリトリガーの `ANALYZE` タスクが、サンプリング収集される外部テーブル（パーティション数が `statistic_sample_collect_partition_size` を超えるテーブル）の列統計情報を段階的に補完するかどうか。有効にすると、各タスクは統計情報がまだないパーティションを最大 `statistic_sample_collect_partition_size` 個収集し、収集済みパーティションの統計情報は保持します。これは、すべてのパーティション、または `connector_table_query_trigger_max_sample_partitions` 個のパーティションがカバーされるまで続きます。統計情報の経過時間が `connector_table_query_trigger_analyze_small_table_interval` または `connector_table_query_trigger_analyze_large_table_interval` に達すると、収集後に変更されたパーティションを優先して更新します。無効にすると、テーブルは一度だけサンプリングされ、その後は上記の間隔でのみ再サンプリングされます。
- 導入時期：-

### `connector_table_query_trigger_max_sample_partitions`

- デフォルト：3000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：クエリトリガーの `ANALYZE` タスクがパーティションを追加していくことでカバーする、サンプリング収集される外部テーブルのパーティションの最大数。残りのパーティションの統計情報は、収集済みのパーティションから推定されます。0 以下の値は無制限を示します。`enable_connector_query_trigger_extend_sample` が `true` の場合にのみ有効です。
- 導入時期：-

### `enable_connector_query_trigger_histogram`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クエリが外部テーブル列のヒストグラム（最頻値とバケット）をバックグラウンドで収集するかどうか。Iceberg、Delta Lake テーブルに対するクエリが、フィルタまたは Join に使う列の統計情報を読み取り、その列にヒストグラムがないか、ヒストグラムが `connector_query_trigger_histogram_interval` より古い場合、Leader FE はその列に対して `ANALYZE TABLE ... UPDATE HISTOGRAM` と同じ収集をバックグラウンドで実行します。列統計情報が既にある列のみが対象で、identity パーティション列、ほぼ一意な列（`connector_query_trigger_histogram_max_ndv_ratio` を参照）、および Lake Formation Catalog のテーブルはスキップされます。セッション変数 `enable_query_trigger_analyze` も有効である必要があります。
- 導入時期：-

### `connector_query_trigger_histogram_max_columns`

- デフォルト：4
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：1 回のクエリトリガーヒストグラム収集で、1 つのテーブルについて収集する列の最大数。異なる値の数と行数の比が最も低い列から収集します。
- 導入時期：-

### `connector_query_trigger_histogram_max_ndv_ratio`

- デフォルト：0.1
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：異なる値の数がテーブル行数のこの割合を超える列は、クエリトリガーヒストグラム収集の対象外です。最頻値がそれぞれ約 1 行しか持たないためです。
- 導入時期：-

### `connector_query_trigger_histogram_interval`

- デフォルト：86400
- タイプ：Long
- 単位：Second
- 変更可能：Yes
- 説明：クエリトリガーヒストグラムを保持し、その後クエリが再収集するまでの時間。
- 導入時期：-

### `connector_query_trigger_histogram_max_running_task_num`

- デフォルト：2
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：Leader FE で同時に実行されるクエリトリガーヒストグラム収集タスクの最大数。これらのタスクは専用のキューを使用し、`connector_table_query_trigger_analyze_max_running_task_num` の枠を使用しません。
- 導入時期：-

### `connector_query_trigger_histogram_max_pending_task_num`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE 上でクエリトリガーヒストグラム収集を待つテーブルの最大数。
- 導入時期：-

### `create_table_max_serial_replicas`

- デフォルト：128
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：シリアルに作成するレプリカの最大数。実際のレプリカ数がこの値を超えると、レプリカは並行して作成されます。テーブル作成に時間がかかりすぎる場合は、この値を減らしてみてください。
- 導入時期：-

### `default_mv_partition_refresh_number`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビューの更新が複数のパーティションを伴う場合、このパラメーターは、デフォルトで 1 つのバッチで更新されるパーティションの数を制御します。
バージョン 3.3.0 以降、システムはデフォルトで一度に 1 つのパーティションを更新して、潜在的なメモリ不足 (OOM) の問題を回避します。以前のバージョンでは、デフォルトですべてのパーティションが一度に更新され、メモリ枯渇やタスク障害につながる可能性がありました。ただし、マテリアライズドビューの更新が多数のパーティションを伴う場合、一度に 1 つのパーティションのみを更新すると、スケジューリングのオーバーヘッドが過剰になり、全体の更新時間が長くなり、大量の更新レコードが生成される可能性があることに注意してください。そのような場合は、更新効率を向上させ、スケジューリングコストを削減するために、このパラメーターを適切に調整することをお勧めします。
- 導入時期：v3.3.0

### `default_mv_refresh_immediate`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：非同期マテリアライズドビューの作成後すぐに更新するかどうか。この項目が `true` に設定されている場合、新しく作成されたマテリアライズドビューはすぐに更新されます。
- 導入時期：v3.2.3

### `default_mv_refresh_mode`

- デフォルト：pct
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：非推奨で、効果はありません。`refresh_mode` プロパティを指定せずに作成したマテリアライズドビューは、この値にかかわらず `PCT` を使用し、`PCT` と表示されます。増分マテリアライズドビューを作成するには、プロパティで `refresh_mode` を指定してください。有効な値は引き続き `pct` と `incremental`（大文字と小文字を区別しません）で、既存の設定は引き続き受け付けられます。
- 導入時期：v4.1

### `dynamic_partition_check_interval_seconds`

- デフォルト：600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：新しいデータがチェックされる間隔。新しいデータが検出された場合、StarRocks は自動的にデータ用のパーティションを作成します。
- 導入時期：-

### `dynamic_partition_enable`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：動的パーティショニング機能を有効にするかどうか。この機能が有効になっている場合、StarRocks は新しいデータ用のパーティションを動的に作成し、期限切れのパーティションを自動的に削除してデータの鮮度を保証します。
- 導入時期：-

### `enable_active_materialized_view_schema_strict_check`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：非アクティブなマテリアライズドビューをアクティブ化するときに、データ型の長さの一貫性を厳密にチェックするかどうか。この項目が `false` に設定されている場合、基底テーブルでデータ型の長さが変更されても、マテリアライズドビューのアクティブ化は影響を受けません。
- 導入時期：v3.3.4

### `mv_fast_schema_change_mode`

- デフォルト: strict
- タイプ: String
- 単位: -
- 可変: はい
- 説明: マテリアライズドビュー (MV) の高速スキーマ進化 (FSE) の動作を制御します。有効な値は次のとおりです: `strict` (デフォルト) - `isSupportFastSchemaEvolutionInDanger` が true の場合にのみ FSE を許可し、影響を受けるパーティションエントリをバージョンマップからクリアします。 `force` - `isSupportFastSchemaEvolutionInDanger` が false の場合でも FSE を許可し、影響を受けるパーティションエントリをクリアしてリフレッシュ時に再計算をトリガーします。 `force_no_clear` - `isSupportFastSchemaEvolutionInDanger` が false の場合でも FSE を許可しますが、パーティションエントリはクリアしません。
- 導入バージョン: v4.1.0

### `enable_auto_collect_array_ndv`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ARRAY 型の NDV 情報の自動収集を有効にするかどうか。
- 導入時期：v4.0

### `enable_backup_materialized_view`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：非同期マテリアライズドビューを名前で指定しない場合（データベース全体のバックアップ、または `ON (ALL MATERIALIZED VIEWS)` の使用時）に、BACKUP が非同期マテリアライズドビューを含めるかどうか。この項目が `false` に設定されている場合、StarRocks はそれらをスキップし、`ON (ALL MATERIALIZED VIEWS)` では何もバックアップされません。名前で指定した非同期マテリアライズドビューは、この項目に関係なくバックアップされます。この項目は RESTORE には影響しません。
- 導入時期：v3.2.0

### `enable_collect_full_statistic`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：自動完全統計収集を有効にするかどうか。この機能はデフォルトで有効になっています。
- 導入時期：-

### `enable_colocate_mv_index`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：同期マテリアライズドビューを作成するときに、同期マテリアライズドビューインデックスを基底テーブルとコロケートすることをサポートするかどうか。この項目が `true` に設定されている場合、タブレットシンクは同期マテリアライズドビューの書き込みパフォーマンスを高速化します。
- 導入時期：v3.2.0

### `enable_decimal_v3`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：DECIMAL V3 データ型をサポートするかどうか。
- 導入時期：-

### `enable_experimental_mv`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：非同期マテリアライズドビュー機能を有効にするかどうか。TRUE はこの機能が有効であることを示します。v2.5.2 以降、この機能はデフォルトで有効になっています。v2.5.2 以前のバージョンでは、この機能はデフォルトで無効になっています。
- 導入時期：v2.4

### `enable_local_replica_selection`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クエリのためにローカルレプリカを選択するかどうか。ローカルレプリカはネットワーク転送コストを削減します。このパラメーターが TRUE に設定されている場合、CBO は現在の FE と同じ IP アドレスを持つ BE 上のタブレットレプリカを優先的に選択します。このパラメーターが `FALSE` に設定されている場合、ローカルレプリカと非ローカルレプリカの両方を選択できます。
- 導入時期：-

### `enable_manual_collect_array_ndv`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ARRAY 型の NDV 情報の手動収集を有効にするかどうか。
- 導入時期：v4.0

### `enable_materialized_view`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビューの作成を有効にするかどうか。
- 導入時期：-

### `enable_materialized_view_external_table_precise_refresh`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：基底テーブルが外部 (クラウドネイティブではない) テーブルである場合に、マテリアライズドビューの更新のための内部最適化を有効にするには、この項目を `true` に設定します。有効にすると、マテリアライズドビューの更新プロセッサは候補パーティションを計算し、すべてのパーティションではなく影響を受ける基底テーブルパーティションのみを更新し、I/O と更新コストを削減します。外部テーブルの完全パーティション更新を強制するには `false` に設定します。
- 導入時期：v3.2.9

### `enable_materialized_view_metrics_collect`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：非同期マテリアライズドビューの監視メトリックをデフォルトで収集するかどうか。
- 導入時期：v3.1.11, v3.2.5

### `enable_materialized_view_spill`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：マテリアライズドビュー更新タスクの途中結果スピルを有効にするかどうか。
- 導入時期：v3.1.1

### `enable_materialized_view_text_based_rewrite`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：デフォルトでテキストベースのクエリ書き換えを有効にするかどうか。この項目が `true` に設定されている場合、システムは非同期マテリアライズドビューの作成中に抽象構文ツリーを構築します。
- 導入時期：v3.2.5

### `enable_mv_automatic_active_check`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：スキーマ変更または基底テーブル (ビュー) の削除と再作成によって非アクティブになった非同期マテリアライズドビューを、システムが自動的にチェックして再アクティブ化する機能を有効にするかどうか。この機能は、ユーザーが手動で非アクティブに設定したマテリアライズドビューを再アクティブ化しないことに注意してください。
- 導入時期：v3.1.6

### `enable_mv_automatic_inactive_by_base_table_changes`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：基底テーブル (ビュー) が削除された場合、スキーマ変更が行われた場合、またはビューが再定義された場合に、それに基づく非同期マテリアライズドビューを非アクティブに設定するかどうか。基底テーブルの名前変更または SWAP、および基底マテリアライズドビューの名前変更では、この項目の値に関係なく、それに基づくマテリアライズドビューは常に非アクティブに設定されます。
- 導入時期：v3.3.10, v3.4.1, v3.5.0

### `enable_mv_automatic_repairing_for_broken_base_tables`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `true` に設定されている場合、StarRocks は、基底外部テーブルが削除され再作成されたり、テーブル識別子が変更されたりした場合に、マテリアライズドビューの基底テーブルメタデータを自動的に修復しようとします。修復フローは、マテリアライズドビューの基底テーブル情報を更新し、外部テーブルパーティションのパーティションレベルの修復情報を収集し、`autoRefreshPartitionsLimit` を尊重しながら非同期自動更新マテリアライズドビューのパーティション更新決定を駆動することができます。現在、自動修復は Hive 外部テーブルをサポートしています。サポートされていないテーブルタイプでは、マテリアライズドビューが非アクティブに設定され、修復例外が発生します。パーティション情報収集は非ブロッキングであり、失敗はログに記録されます。
- 導入時期：v3.3.19, v3.4.8, v3.5.6

### `enable_predicate_columns_collection`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：述語列収集を有効にするかどうか。無効にすると、クエリオプティマイゼーション中に述語列は記録されません。
- 導入時期：-

### `push_down_non_grouped_aggregate_below_union`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：物理プランにおいて、GROUP BY を持たない集約を Union の下にプッシュダウンするかどうか。
- 導入時期：-

### `enable_query_queue_v2`

- デフォルト：true
- タイプ：boolean
- 単位：-
- 変更可能：No
- 説明：true の場合、FE のスロットベースクエリスケジューラを Query Queue V2 に切り替えます。このフラグはスロットマネージャーとトラッカー (例: `BaseSlotManager.isEnableQueryQueueV2` と `SlotTracker#createSlotSelectionStrategy`) によって読み取られ、レガシー戦略ではなく `SlotSelectionStrategyV2` を選択します。`query_queue_v2_xxx` 構成オプションと `QueryQueueOptions` は、このフラグが有効な場合にのみ有効になります。v4.1 以降、デフォルト値は `false` から `true` に変更されました。
- 導入時期：v3.3.4, v3.4.0, v3.5.0

### `enable_sql_blacklist`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：SQL クエリのブラックリストチェックを有効にするかどうか。この機能が有効になっている場合、ブラックリスト内のクエリは実行できません。
- 導入時期：-

### `enable_statistic_collect`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：CBO の統計情報を収集するかどうか。この機能はデフォルトで有効になっています。
- 導入時期：-

### `enable_statistic_collect_on_first_load`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：データロード操作によってトリガーされる自動統計収集とメンテナンスを制御します。これには以下が含まれます。
  - データがパーティションに最初にロードされたとき (パーティションバージョンが 2 のとき) の統計収集。
  - マルチパーティションテーブルの空のパーティションにデータがロードされたときの統計収集。
  - INSERT OVERWRITE 操作の統計コピーと更新。

  **統計収集タイプの決定ポリシー:**
  
  - INSERT OVERWRITE の場合: `deltaRatio = |targetRows - sourceRows| / (sourceRows + 1)`
    - `deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load` (デフォルト: 0.1) の場合、統計収集は実行されません。既存の統計のみがコピーされます。
    - それ以外の場合、`targetRows > statistic_sample_collect_rows` (デフォルト: 200000) の場合、SAMPLE 統計収集が使用されます。
    - それ以外の場合、FULL 統計収集が使用されます。
  
  - INSERT による最初のロードの場合: `deltaRatio = loadRows / (totalRows + 1)`。`totalRows` は、最初のロードの候補となる論理パーティションの FE 行数の合計です。候補はコミットバージョンが 2 の物理パーティションから選択されます。
    - `loadRows` を取得できない場合、または `loadRows <= 0` の場合、統計収集は実行されません。
    - `deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load` (デフォルト: 0.1) の場合、統計収集は実行されません。
    - それ以外の場合、`loadRows > statistic_sample_collect_rows` (デフォルト: 200000) の場合は SAMPLE 統計収集を使用します。
    - それ以外の場合は FULL 統計収集を使用します。

  - `enable_statistic_collect_on_update` が有効な UPDATE の場合: `deltaRatio = loadRows / (totalRows + 1)`。`totalRows` はテーブル統計の正の行数を使用し、それ以外の場合は今回更新したパーティションの FE 行数の合計を使用します。
    - `deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load` (デフォルト: 0.1) の場合、統計収集は実行されません。
    - それ以外の場合、`loadRows > statistic_sample_collect_rows` (デフォルト: 200000) の場合、SAMPLE 統計収集が使用されます。
    - それ以外の場合、FULL 統計収集が使用されます。
  
  **同期動作:**
  
  - DML ステートメント (INSERT INTO/INSERT OVERWRITE) の場合: テーブルロックを使用した同期モード。ロード操作は統計収集が完了するまで待機します (最大 `semi_sync_collect_statistic_await_seconds` まで)。
  - 統計情報を既に持つマテリアライズドビューの増分リフレッシュの場合: テーブルロックを使用した非同期モード。統計収集はバックグラウンドで実行され、リフレッシュをブロックしません。その他のマテリアライズドビューのリフレッシュは、DML ステートメントと同様に待機します。
  - ストリームロードとブローカーロードの場合: ロックなしの非同期モード。統計収集はバックグラウンドで実行され、ロード操作をブロックしません。
  
  :::note
  この設定を無効にすると、ロードトリガー統計操作がすべて防止されます。これには INSERT OVERWRITE の統計メンテナンスも含まれ、テーブルに統計が不足する可能性があります。新しいテーブルが頻繁に作成され、データが頻繁にロードされる場合、この機能を有効にするとメモリと CPU のオーバーヘッドが増加します。
  :::

- 導入時期：v3.1

### `enable_statistic_collect_on_update`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：UPDATE ステートメントが自動統計収集をトリガーできるかどうかを制御します。有効にすると、テーブルデータを変更する UPDATE 操作は、`enable_statistic_collect_on_first_load` によって制御される同じインジェストベースの統計フレームワークを通じて統計収集をスケジュールする可能性があります。この設定を無効にすると、UPDATE ステートメントの統計収集はスキップされますが、ロードトリガー統計収集の動作は変更されません。
- 導入時期：v3.5.11, v4.0.4

### `enable_sync_statistics_load`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クエリが実行前にすべての統計情報がロードされるまで待機するかどうかを制御します。有効にすると、クエリが統計情報が完全にロードされていないテーブル/カラムを参照する場合、クエリは統計情報のロードが完了するまで待機してから処理を進めます。これにより、クエリオプティマイザーがより良いプラン生成のために最新の統計情報にアクセスできるようになりますが、統計情報のロードに時間がかかる場合はクエリのレイテンシが増加する可能性があります。無効にすると、クエリは統計情報のロードを待たずに処理を進めますが、統計情報が欠如または古い場合は最適でないプランになる可能性があります。
- 導入時期：-

### `sync_statistics_load_timeout_ms`

- デフォルト：5000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：統計情報を同期的に待機するタイムアウト（`enable_sync_statistics_load` が有効な場合）。この時間内に統計情報が利用できない場合、クエリは統計情報なしで処理を進めますが、最適でないプランになる可能性があります。クラスターのパフォーマンスとワークロードの特性に基づいて、この値を適切な時間に設定してください。
- 導入時期：v4.2.0

### `sync_statistics_load_per_query_budget_ms`

- デフォルト：-1
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：`enable_sync_statistics_load` が有効な場合に、1 つのクエリが統計情報を同期的に待機する合計予算。`-1` は `sync_statistics_load_timeout_ms` を合計予算として使用します。`0` は統計情報の同期待機を無効にします。正の値は明示的な合計予算を設定します。個々の統計情報待機は引き続き `sync_statistics_load_timeout_ms` によって制限され、予算を使い切ると、クエリは利用できない統計情報なしで処理を続行します。
- 導入時期：v4.2.0

### `enable_udf`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：UDF を有効にするかどうか。
- 導入時期：-

### `enable_virtual_columns`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ネイティブテーブルで `_tablet_id_` などの仮想カラムを提供するかどうか。仮想カラムはクエリ実行時に計算される読み取り専用のメタデータカラムで、格納されません。`false` に設定すると、仮想カラムを参照するクエリはカラムを解決できずにエラーとなります。詳細は [仮想カラム](../../../table_design/virtual_columns.md) を参照してください。
- 導入時期：v4.2.0

### `expr_children_limit`

- デフォルト：10000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：式で許可される子式の最大数。
- 導入時期：-

### `delta_lake_scan_stats_planning_budget_ms`

- デフォルト：500
- タイプ：Long
- 単位：ミリ秒
- 変更可能：Yes
- 説明：1 つの Delta Lake スキャンが、そのバージョンのパーティションサマリー（読み取られた最新バージョンの add-file から FE がバックグラウンドで構築）で行数を数えるのに使用できる計画時間。サマリーがまだない間は、テーブルに ANALYZE 統計がない場合に、統計（行数。セッション変数 `enable_delta_lake_column_statistics` が有効な場合は集約された列統計も含む）のためにスナップショットの add-file を読み取るのにも使用されます。ファイルはストリームとして読み取られ、集約結果のみが保持され、ファイルリストは保持されません。実際の収集が予算の 1.5 倍を超えると中止し、スキャンはデフォルトの統計で計画されます。予算は読み取るファイルとバッチの間でチェックされ、1 回の読み取りの途中では中断されません。メタデータキャッシュにまだない checkpoint やログファイルは先に全体が読み取られるため、1 回の遅い読み取りが予算を超える場合があります。`-1` などの負の値は時間制限なしを意味します。`0` でこの統計を無効にします。
- 導入時期：-

### `iceberg_scan_stats_planning_budget_ms`

- デフォルト：500
- タイプ：Long
- 単位：ミリ秒
- 変更可能：Yes
- 説明：1 つの Iceberg スキャンがテーブルメタデータから行数を数えるのに使用できる計画時間。パーティションサマリー上で数える場合は manifest を読み取りません。判定するパーティション数とパーティション述語数から予測した時間が予算を超える場合は開始せず、実際に予算の 1.5 倍を超えると中止し、スキャンは manifest リストで数えます。manifest リスト上で数える場合、予測が予算を超えるとパーティション述語はオプティマイザの推定に任されます。`0` では manifest リストのみで数え、`-1` などの負の値は時間制限なしを意味します。
- 導入時期：-

### `connector_metadata_summary_build_queue_size`

- デフォルト：256
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：スレッドを待つことができるメタデータサマリー構築の数。これを超えるリクエストは破棄され、後のクエリが再度リクエストします。
- 導入時期：-

### `connector_metadata_summary_build_threads`

- デフォルト：2
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：外部テーブルのメタデータサマリー（Iceberg スナップショット、Paimon スナップショット、または Delta Lake バージョンのパーティションサマリーで、スキャンの行数を数えるために使用）をバックグラウンドで構築するスレッド数。スキャンをプランニングするスレッドや ANALYZE とは別です。
- 導入時期：-

### `connector_metadata_summary_memory_ratio`

- デフォルト：0.05
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：この FE のすべての外部テーブルのメタデータサマリーが、推定サイズ（パーティションあたり数百バイト）の合計で使用できる FE ヒープの割合の上限。これを超えると最も長く使われていないサマリーが破棄されます。サマリーはメモリにのみ保持され、FE の再起動後に再構築されます。
- 導入時期：-

### `connector_metadata_summary_max_data_files_per_build`

- デフォルト：10000000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：1 つの外部テーブルのメタデータサマリーを 1 回構築する際に読み取れるファイルエントリ数の上限。Iceberg と Paimon では manifest のファイルエントリ（データファイルと削除ファイル、manifest で削除済みとされたものを含む）で、manifest を読み取る前に manifest list から数えます。Delta Lake ではそのバージョンの add ファイルで、読み取りながら数えます。数える前に読み取られる内容はこの上限の対象外です：Delta Lake のログは先に再生され、ファイル数を持たない manifest list（Iceberg v1）では manifest の有効なエントリのみを数えます。これを超えるテーブルはサマリーが構築されず、1 時間は再試行されません（この上限を引き上げると直ちに再試行されます）。そのスキャンはサマリーなしで推定されます。`<= 0` は上限なしを意味します。
- 導入時期：-

### `connector_metadata_summary_max_partitions_per_table`

- デフォルト：200000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：1 つの外部テーブル（Hive、Iceberg、Paimon、Delta Lake）のメタデータサマリーが保持するパーティション数の上限。これより多いパーティションがある場合、値の大きいパーティション（時間でパーティション化されている場合は最新のもの）を保持し、残りのパーティションは 1 つのパーティション列の値によって最大 1024 個の範囲にまとめ、範囲ごとの行数を記録します。その列は最初のパーティション列です。Iceberg テーブルでは、パーティション変換が順序を保つ最初の列です。Hive テーブルでは、まとめられたパーティションのうち最大 1000 個を均等にサンプリングして読み取り、残りは近くのサンプルの平均行数として推定します。
- 導入時期：-

### `paimon_scan_stats_planning_budget_ms`

- デフォルト：500
- タイプ：Long
- 単位：ミリ秒
- 変更可能：Yes
- 説明：1 つの Paimon スキャンが、そのスナップショットのパーティションサマリー（読み取られた最新スナップショットのパーティションエントリから FE がバックグラウンドで構築。まだない間はスナップショットの総レコード数を使用）で行数を数え、メタデータから行数が得られない場合に行数のために split を計画するのに使用できる計画時間。split の計画は中断されません。予算の 1.5 倍を超えて完了した結果は破棄され、スキャンはデフォルトの統計で計画されます。`-1` などの負の値は時間制限なしを意味します。`0` でこの統計を無効にします。
- 導入時期：-

### `enable_hive_partition_summary`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：Hive パーティションテーブルのパーティションサマリーをバックグラウンドで保持し、オプティマイザがそれを使ってスキャンの行数を数えるかどうか。サマリーの更新頻度は `hive_partition_summary_refresh_interval_sec` で制御します。
- 導入時期：-

### `hive_partition_summary_refresh_interval_sec`

- デフォルト：600
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明：Hive パーティションテーブルのパーティションサマリーを、そのテーブルへのクエリがバックグラウンドで更新させるまで使用する時間。サマリーは metastore が各パーティションに記録した行数を保持し、オプティマイザはそれを使ってスキャンの行数を数えます。`enable_hive_partition_summary` が `true` の場合にのみ有効です。Hive metastore にはテーブルのバージョンがないため、テーブルの変更は更新後に反映されます。更新ではパーティション名を一覧し、新しいパーティションと、直近 1 日以内に作成された最大 1000 個のパーティションのみを読み取ります。すべてのパーティションは 1 日に 1 回読み直されます。データファイルは読み取りません。行数が記録されていないパーティションを持つテーブルは、この方法では数えられません。
- 導入時期：-

### `histogram_batch_insert_buffer_size`

- デフォルト：20971520
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：ヒストグラム統計のバッチ挿入でバッファリングする SQL 文の最大サイズ。このパラメータは StarRocks テーブルと外部テーブルの両方に適用されます。バッファサイズがこの値を超える場合、StarRocks は複数列の挿入を複数の文に分割します。1 行がこの制限を超える場合、その行は単独で挿入されます。
- 導入時期：v4.2.0

### `histogram_buckets_size`

- デフォルト：64
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：ヒストグラムのデフォルトのバケット数。
- 導入時期：-

### `histogram_max_sample_row_count`

- デフォルト：10000000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：ヒストグラムで収集する最大行数。
- 導入時期：-

### `histogram_mcv_size`

- デフォルト：100
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：ヒストグラムの最頻値 (MCV) の数。
- 導入時期：-

### `histogram_sample_ratio`

- デフォルト：0.1
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：ヒストグラムのサンプリング比率。
- 導入時期：-

### `http_request_allow_private_in_allowlist`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`http_request` 関数が、許可リスト（`http_request_ip_allowlist` または `http_request_host_allowlist_regexp`）に含まれるプライベート IP アドレス（例: `10.0.0.0/8` や `192.168.0.0/16` のアドレス）にアクセスできるかどうか。セキュリティレベル `2` および `3` で有効です。
- 導入時期：v4.2.0

### `http_request_host_allowlist_regexp`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：`http_request` 関数がアクセスできるホスト名の正規表現。複数の式はカンマで区切ります（例: `api\.example\.com,.*\.trusted\.org`）。セキュリティレベル `3` では、関数はこれらの式のいずれかに一致するホスト、または IP アドレスが `http_request_ip_allowlist` に含まれるホストにのみアクセスできます。
- 導入時期：v4.2.0

### `http_request_ip_allowlist`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：`http_request` 関数がアクセスできる IPv4 アドレス。複数のアドレスはカンマで区切ります（例: `203.0.113.1,198.51.100.10`）。各項目は有効な IPv4 アドレスである必要があり、そうでない場合は設定に失敗します。セキュリティレベル `3` では、関数はこれらのアドレスと、`http_request_host_allowlist_regexp` に一致するホストにのみアクセスできます。
- 導入時期：v4.2.0

### `http_request_security_level`

- デフォルト：3
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：`http_request` 関数の SSRF（サーバーサイドリクエストフォージェリ）保護レベル。有効な値: `1`（TRUSTED）は、プライベート IP アドレスへのリクエストを含むすべてのリクエストを許可します。`2`（PUBLIC）は、プライベート IP アドレスをブロックし、すべてのパブリックホストを許可します。`3`（RESTRICTED）は、`http_request_ip_allowlist` と `http_request_host_allowlist_regexp` で設定された許可リストのホストのみを許可します。`4`（PARANOID）は、すべてのリクエストをブロックします。詳細は [http_request](../../../sql-reference/sql-functions/scalar-functions/http_request.md#security-configuration) を参照してください。
- 導入時期：v4.2.0

### `http_request_ssl_verification_required`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`http_request` 関数で SSL 証明書とホスト名の検証を強制するかどうか。`true` の場合、ユーザーは検証を無効にできず、関数の `ssl_verify` パラメーターを `false` に設定するとエラーレスポンスが返されます。
- 導入時期：v4.2.0

### `http_slow_request_threshold_ms`

- デフォルト：5000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：HTTP リクエストの応答時間がこのパラメーターで指定された値を超えると、そのリクエストを追跡するためのログが生成されます。
- 導入時期：v2.5.15, v3.1.5

### `lock_checker_enable_deadlock_check`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：有効にすると、LockChecker スレッドは ThreadMXBean.findDeadlockedThreads() を使用して JVM レベルのデッドロック検出を実行し、問題のあるスレッドのスタックトレースをログに記録します。このチェックは LockChecker デーモン内で実行され (その頻度は `lock_checker_interval_second` で制御されます)、詳細なスタック情報をログに書き込みます。これは CPU および I/O を集中的に行う可能性があります。このオプションは、ライブまたは再現可能なデッドロック問題のトラブルシューティングにのみ有効にしてください。通常の操作で有効のままにすると、オーバーヘッドとログのボリュームが増加する可能性があります。
- 導入時期：v3.2.0

### `low_cardinality_threshold`

- デフォルト：255
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：低カーディナリティ辞書のしきい値。
- 導入時期：v3.5.0

### `materialized_view_min_refresh_interval`

- デフォルト：60
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：非同期マテリアライズドビューのスケジュールで許可される最小更新間隔 (秒単位)。マテリアライズドビューが時間ベースの間隔で作成された場合、その間隔は秒に変換され、この値以上でなければなりません。そうでない場合、CREATE/ALTER 操作は DDL エラーで失敗します。この値が 0 より大きい場合、チェックが強制されます。TaskManager の過剰なスケジューリングと、頻繁すぎる更新による FE のメモリ/CPU 使用率の高さを防ぐため、制限を無効にするには 0 または負の値に設定します。この項目は `EVENT_TRIGGERED` の更新には適用されません。
- 導入時期：v3.3.0, v3.4.0, v3.5.0

### `materialized_view_refresh_ascending`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `true` に設定されている場合、マテリアライズドビューのパーティション更新は昇順のパーティションキー順 (最も古いものから最も新しいものへ) でパーティションを反復処理します。`false` (デフォルト) に設定されている場合、システムは降順 (最も新しいものから最も古いものへ) で反復処理します。StarRocks は、パーティション更新制限が適用される場合に処理するパーティションを選択し、後続の TaskRun 実行の次の開始/終了パーティション境界を計算するために、リストパーティションおよび範囲パーティションのマテリアライズドビュー更新ロジックの両方でこの項目を使用します。この項目を変更すると、最初に更新されるパーティションと、次のパーティション範囲がどのように導出されるかが変わります。範囲パーティションのマテリアライズドビューの場合、スケジューラは新しい開始/終了を検証し、変更によって繰り返される境界 (デッドループ) が作成される場合はエラーを発生させるため、この項目は注意して設定してください。
- 導入時期：v3.3.1, v3.4.0, v3.5.0

### `max_allowed_in_element_num_of_delete`

- デフォルト：10000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：DELETE ステートメントの IN 述語で許可される要素の最大数。
- 導入時期：-

### `max_create_table_timeout_second`

- デフォルト：600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：テーブル作成の最大タイムアウト期間。
- 導入時期：-

### `max_distribution_pruner_recursion_depth`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：パーティションプルーナーによって許可される最大再帰深度。再帰深度を増やすと、より多くの要素をプルーニングできますが、CPU 消費量も増加します。
- 導入時期：-

### `max_partitions_in_one_batch`

- デフォルト：4096
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：複数のパーティションを一括作成する際に作成できる最大パーティション数。
- 導入時期：-

### `max_planner_scalar_rewrite_num`

- デフォルト：100000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：オプティマイザがスカラー演算子を書き換えできる最大回数。
- 導入時期：-

### `max_query_queue_history_slots_number`

- デフォルト：0
- タイプ：Int
- 単位：Slots
- 変更可能：Yes
- 説明：監視および可観測性のために、クエリキューごとに保持される最近解放された (履歴) 割り当てスロットの数を制御します。`max_query_queue_history_slots_number` が `> 0` の値に設定されている場合、BaseSlotTracker は、その数の最も最近解放された LogicalSlot エントリをメモリ内キューに保持し、制限を超えると最も古いエントリを削除します。これを有効にすると、getSlots() にこれらの履歴エントリ (最新のものが最初) が含まれるようになり、BaseSlotTracker はより豊富な ExtraMessage データのために ConnectContext にスロットを登録しようとすることができ、LogicalSlot.ConnectContextListener はクエリ完了メタデータを履歴スロットにアタッチできます。`max_query_queue_history_slots_number` が `<= 0` の場合、履歴メカニズムは無効になります (余分なメモリは使用されません)。可観測性とメモリオーバーヘッドのバランスを取るために、適切な値を使用してください。
- 導入時期：v3.5.0

### `max_query_retry_time`

- デフォルト：2
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE でのクエリ再試行の最大数。
- 導入時期：-

### `max_running_rollup_job_num_per_table`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：テーブルに対して並行して実行できるロールアップジョブの最大数。
- 導入時期：-

### `max_scalar_operator_flat_children`

- Default：10000
- Type：Int
- Unit：-
- 変更可能：Yes
- Description：ScalarOperator のフラットな子の最大数。オプティマイザが過剰なメモリを使用するのを防ぐために、この制限を設定できます。
- 導入時期：-

### `max_scalar_operator_optimize_depth`

- Default：256
- Type：Int
- Unit：-
- 変更可能：Yes
- 説明：ScalarOperator 最適化が適用できる最大深度。
- 導入時期：-

### `minmax_n_max_size`

- デフォルト：10000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：[`min_n` および `max_n`](../../../sql-reference/sql-functions/aggregate-functions/min_n_max_n.md) 関数の `n` の最大値。これより大きい `n` を指定したクエリはエラーになります。
- 導入時期：v4.2.0

### `mv_active_checker_interval_seconds`

- デフォルト：60
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：バックグラウンドの `active_checker` スレッドが有効な場合、システムは定期的に、スキーマ変更または基底テーブル (ビュー) の再構築によって非アクティブになったマテリアライズドビューを検出して自動的に再アクティブ化します。このパラメーターは、チェッカー スレッドのスケジューリング間隔を秒単位で制御します。デフォルト値はシステム定義です。
- 導入時期：v3.1.6

### `mv_rewrite_consider_data_layout_mode`

- デフォルト：`enable`
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：最適なマテリアライズドビューを選択する際に、マテリアライズドビューの書き換えで基底テーブルのデータレイアウトを考慮するかどうかを制御します。有効な値:
  - `disable`: 候補マテリアライズドビューを選択する際に、データレイアウト基準を使用しない。
  - `enable`: クエリがレイアウトを意識していると認識された場合にのみ、データレイアウト基準を使用する。
  - `force`: 最適なマテリアライズドビューを選択する際に、常にデータレイアウト基準を適用する。
  この項目を変更すると、`BestMvSelector` の動作に影響し、物理的なレイアウトが計画の正確性やパフォーマンスに影響するかどうかに応じて、書き換えの適用範囲を改善または拡大することができます。
- 導入時期：-

### `publish_version_interval_ms`

- デフォルト：10
- タイプ：Int
- 単位：Milliseconds
- 変更可能：No
- 説明：リリース検証タスクが発行される時間間隔。
- 導入時期：-

### `query_queue_slots_estimator_strategy`

- デフォルト：PBE
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：`enable_query_queue_v2` が true の場合に、キューベースクエリに使用されるスロット推定戦略を選択します。有効な値は `PBE` (並行性ベース、デフォルト)、`MBE` (メモリコストベース)、`CBE` (CPU コストベース) です。PBE はスキャン並行性(ワーカー数を上限)からクエリのスロットを推定します。OLAP テーブルでは剪定後に残ったスキャン範囲数を使うため、非常に小さいクエリのみワーカー数を下回ります。connector/外部スキャンは単一スロットではなくフルパラレルスキャン(ワーカー数)として扱われます。MBE はクエリのメモリコストを `query_queue_v2_mem_bytes_per_slot` で割ってスロットを推定します。CBE は計画 CPU コストを `query_queue_v2_cpu_costs_per_slot` で割ってスロットを推定します。MBE と CBE のクエリごとのスロットは、さらに `number_of_workers * max(1, pipeline_dop / 2)` で上限が設定されます。後方互換性のため、レガシー値 `MAX` と `MIN` は引き続き受け入れられ、デフォルトの推定器として扱われます。それ以外の値は構成検証で拒否されます。
- 導入時期：v3.5.0

### `query_queue_v2_concurrency_level`

- デフォルト：4
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：デフォルトレベル `4` を基準とした容量レベルとして解釈されます。デフォルト (PBE) および CPU コストベース (CBE) の推定器では、システムの総クエリスロットは `number_of_workers * cores_per_worker * (query_queue_v2_concurrency_level / 4)` (BackendResourceStat から派生) として計算されます。メモリコストベース (MBE) の推定器では、総スロットは代わりにウェアハウスのメモリ予算から導出されます。設定値が非正の場合、`4` として扱われます。totalSlots は少なくとも `number_of_workers` になるようにクランプされます。この値を増やすと totalSlots (したがって同時クエリ容量) が増加します。デフォルト `4` では、総容量は `number_of_workers * cores_per_worker` に等しくなります。クラスターに必要な並行性に比例して設定してください。
- 導入時期：v3.3.4, v3.4.0, v3.5.0

### `query_queue_v2_cpu_costs_per_slot`

- デフォルト：1000000000
- タイプ：Long
- 単位：planner CPU cost units
- 変更可能：Yes
- 説明：CPU コストベースの推定器 (CBE) が計画 CPU コストからクエリの必要スロット数を推定するために使用するスロットごとの CPU コストしきい値。スケジューラーはスロットを `ceil(plan_cpu_costs / query_queue_v2_cpu_costs_per_slot)` として計算し、結果を `[1, min(totalSlots, number_of_workers * max(1, pipeline_dop / 2))]` の範囲にクランプします。非正の値は `1` に正規化されます。この値を増やすと、クエリごとに割り当てられるスロットが減少し (より少ない、より大きなスロットのクエリを優先)、減らすとクエリごとのスロットが増加します。
- 導入時期：v3.3.4, v3.4.0, v3.5.0

### `query_queue_v2_mem_bytes_per_slot`

- デフォルト：0
- タイプ：Long
- 単位：バイト
- 変更可能：Yes
- 説明：メモリコストベースの推定器 (MBE) が使用するスロットごとのメモリターゲット。`query_queue_slots_estimator_strategy` が `MBE` の場合、総スロットはウェアハウスのメモリ予算から導出され、クエリのスロットはその総メモリコストをこの値で割って推定され、`number_of_workers * max(1, pipeline_dop / 2)` で上限が設定されます。非正の場合、Query Queue V2 はコアあたりの平均ワーカーメモリを使用します。
- 導入時期：-

### `query_queue_v2_num_rows_per_slot`

- デフォルト：4096
- タイプ：Int
- 単位：Rows
- 変更可能：Yes
- 説明：Query Queue V2 の既存のシリアライズ / デバッグ出力との後方互換性のために保持されています。PBE、MBE、CBE のスロット推定器では使用されなくなりました。
- 導入時期：v3.3.4, v3.4.0, v3.5.0

### `query_queue_v2_schedule_strategy`

- デフォルト：SWRR
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：Query Queue V2 が保留中のクエリを並べ替えるために使用するスケジューリングポリシーを選択します。サポートされている値 (大文字と小文字を区別しない) は `SWRR` (Smooth Weighted Round Robin) - デフォルトで、公平な重み付き共有が必要な混合/ハイブリッドワークロードに適しています - と `SJF` (Short Job First + Aging) - 短いジョブを優先し、エージングを使用してスタベーションを回避します。値は大文字と小文字を区別しない enum ルックアップで解析されます。認識されない値はエラーとしてログに記録され、デフォルトポリシーが使用されます。この設定は Query Queue V2 が有効な場合にのみ動作に影響し、`query_queue_v2_concurrency_level` などの V2 サイジング設定と相互作用します。
- 導入時期：v3.3.12, v3.4.2, v3.5.0

### `semi_sync_collect_statistic_await_seconds`

- デフォルト：30
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：DML 操作 (INSERT INTO および INSERT OVERWRITE ステートメント) 中の半同期統計収集の最大待機時間。ストリームロード、ブローカーロード、および統計情報を既に持つマテリアライズドビューの増分リフレッシュは非同期モードを使用するため、この設定の影響を受けません。統計収集時間がこの値を超えると、ロード操作は収集完了を待たずに続行します。この設定は `enable_statistic_collect_on_first_load` と連携して機能します。
- 導入時期：v3.1

### `slow_query_analyze_threshold`

- デフォルト：5
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：クエリフィードバックの分析をトリガーするクエリの実行時間しきい値。
- 導入時期：v3.4.0

### `statistic_analyze_status_keep_second`

- デフォルト：3 * 24 * 3600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：収集タスクの履歴を保持する期間。デフォルト値は 3 日間です。
- 導入時期：-

### `statistic_auto_analyze_end_time`

- デフォルト：23:59:59
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：自動収集の終了時刻。値の範囲: `00:00:00` - `23:59:59`。開始時刻と終了時刻は秒単位で扱われ、どちらも収集期間に含まれます。例えば、終了時刻が `17:00:00` の場合、`17:00:00` の 1 秒間が終わるまで収集できます。開始時刻が終了時刻より遅い場合、収集期間は午前 0 時をまたぎます。
- 導入時期：-

### `statistic_auto_analyze_start_time`

- デフォルト：00:00:00
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：自動収集の開始時刻。値の範囲: `00:00:00` - `23:59:59`。開始時刻と終了時刻は秒単位で扱われ、どちらも収集期間に含まれます。例えば、終了時刻が `17:00:00` の場合、`17:00:00` の 1 秒間が終わるまで収集できます。開始時刻が終了時刻より遅い場合、収集期間は午前 0 時をまたぎます。
- 導入時期：-

### `statistic_auto_collect_ratio`

- デフォルト：0.8
- タイプ：Double
- 単位：-
- 変更可能：Yes
- 説明：自動収集の統計が健全であるかどうかを判断するためのしきい値。統計の健全性がこのしきい値よりも低い場合、自動収集がトリガーされます。
- 導入時期：-

### `statistic_auto_collect_small_table_rows`

- デフォルト：10000000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：自動収集中に、外部データソース (Hive、Iceberg、Hudi) のテーブルが小さいテーブルであるかどうかを判断するためのしきい値。テーブルの行数がこの値より少ない場合、そのテーブルは小さいテーブルと見なされます。
- 導入時期：v3.2

### `statistic_cache_columns`

- デフォルト：100000
- タイプ：Long
- 単位：-
- 変更可能：No
- 説明：統計テーブルにキャッシュできる行数。
- 導入時期：-

### `statistic_cache_thread_pool_size`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：統計キャッシュを更新するために使用されるスレッドプールのサイズ。
- 導入時期：-

### `enable_statistic_cache_metrics`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：`CachedStatisticStorage` が保持する統計キャッシュ（列、テーブル、パーティション、ヒストグラム、コネクタ、およびマルチカラム統計）で統計記録を有効にするかどうか。
- 導入時期：v4.2.0

### `statistic_collect_interval_sec`

- デフォルト：5 * 60
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：自動収集中にデータ更新をチェックする間隔。
- 導入時期：-

### `statistic_max_full_collect_data_size`

- デフォルト：100 * 1024 * 1024 * 1024
- タイプ：Long
- 単位：bytes
- 変更可能：Yes
- 説明：統計の自動収集のデータサイズしきい値。合計サイズがこの値を超えると、完全収集ではなくサンプリング収集が実行されます。
- 導入時期：-

### `statistic_sample_collect_rows`

- デフォルト：200000
- タイプ：Long
- 単位：-
- 変更可能：Yes
- 説明：ロードトリガー統計操作中に SAMPLE 統計収集と FULL 統計収集のどちらかを決定するための行数しきい値。ロードまたは変更された行数がこのしきい値 (デフォルト 200,000) を超える場合、SAMPLE 統計収集が使用されます。そうでない場合、FULL 統計収集が使用されます。この設定は、`enable_statistic_collect_on_first_load` および `statistic_sample_collect_ratio_threshold_of_first_load` と連携して機能します。
- 導入時期：-

### `statistic_update_interval_sec`

- デフォルト：24 * 60 * 60
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：統計情報のキャッシュが更新される間隔。
- 導入時期：-


### `enable_external_stats_lazy_refresh_on_replay`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：統計情報ジャーナルのリプレイ時に、Follower（および再起動リカバリ）が Connector（外部テーブル）統計情報キャッシュをどのようにリフレッシュするかを制御します。`true` の場合、ジャーナルに永続化されたテーブル UUID でキャッシュを無効化し、次回クエリ時に遅延ロードします。これにより、リプレイ中の外部テーブルメタデータ解決（`MetadataMgr.getTable`）を回避できます。この解決は Hive Metastore やオブジェクトストレージが遅い場合にジャーナルリプレイスレッドをブロックする可能性があります。`false`（デフォルト）の場合は従来の積極的なリフレッシュを使用し、既存の動作を維持します。この UUID が永続化される前に書き込まれた統計情報ジャーナルは、この設定に関係なく常に積極的なリフレッシュにフォールバックします。

### `statistics_large_string_column_merge_threshold`

- デフォルト：0
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：デフォルトでは無効（`0`）。正の値を設定すると、統計情報の収集中、宣言長がこのしきい値を超える文字列カラム (`VARCHAR` / `CHAR`) の統計情報を収集するために、専用の SQL が単独で生成され、他のカラムとはまとめて収集されません。サンプリング統計と全量統計のいずれもこの方針に従います。これは単一統計 SQL の Exchange 段階のメモリピークを抑え、長い文字列カラムが他のカラムと併合された際に集約オペレーターの状態をさらに増幅させることを防ぐためです。`0` のままにすると、すべてのカラムは従来の併合バッチ収集経路で収集されます。なお、`STRING` は内部的に最大長の `VARCHAR` として表現されるため、この設定を正のしきい値で有効化すると、`STRING` カラムも単独の SQL に分離される可能性があります。
- 導入時期：-

### `task_check_interval_second`

- デフォルト：60
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：タスクバックグラウンドジョブの実行間隔。GlobalStateMgr はこの値を使用して `doTaskBackgroundJob()` を呼び出す TaskCleaner FrontendDaemon をスケジュールします。この値はデーモン間隔をミリ秒単位で設定するために 1000 倍されます。値を減らすとバックグラウンドメンテナンス (タスククリーンアップ、チェック) の実行頻度が高まり、反応が速くなりますが、CPU/IO オーバーヘッドが増加します。値を増やすとオーバーヘッドが減少しますが、クリーンアップと古いタスクの検出が遅れます。この値を調整して、メンテナンスの応答性とリソース使用量のバランスを取ります。
- 導入時期：v3.2.0

### `task_min_schedule_interval_s`

- デフォルト：10
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：SQL レイヤーによってチェックされるタスクスケジュールの最小許容スケジュール間隔 (秒単位)。タスクが送信されると、TaskAnalyzer はスケジュール期間を秒に変換し、期間が `task_min_schedule_interval_s` より小さい場合、`ERR_INVALID_PARAMETER` で送信を拒否します。これにより、頻繁すぎる実行タスクの作成が防止され、スケジューラーが高頻度タスクから保護されます。スケジュールに明示的な開始時間がない場合、TaskAnalyzer は開始時間を現在のエポック秒に設定します。
- 導入時期：v3.3.0, v3.4.0, v3.5.0

### `task_runs_dispatch_interval_ms`

- デフォルト：1000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：Leader FE が実行中の TaskRun の完了を確認し、待機中の TaskRun を開始する間隔です。`ADMIN SET FRONTEND CONFIG` で変更でき、FE の再起動は不要です。新しい間隔は現在のディスパッチ周期が終わった後に有効になります。値を小さくすると待機中の TaskRun の開始と完了状態の更新が速くなりますが、FE の CPU 使用量が増えます。値を大きくするとオーバーヘッドは減りますが、開始が遅れます。負の値は `1000` として扱います。`0` は `1` として扱います。
- 導入時期：-

### `task_runs_timeout_second`

- デフォルト：4 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：TaskRun のデフォルトの実行タイムアウト (秒単位)。この項目は TaskRun 実行の基準タイムアウトとして使用されます。タスク実行のプロパティに、正の整数値を持つセッション変数 `query_timeout` または `insert_timeout` が含まれている場合、実行時はそのセッションタイムアウトと `task_runs_timeout_second` のうち大きい方の値を使用します。その後、実質的なタイムアウトは、設定された `task_runs_ttl_second` および `task_ttl_second` を超えないように制限されます。タスク実行の最大実行時間を制限するには、この項目を設定します。非常に大きな値は、タスク/タスク実行の TTL 設定によって切り捨てられる可能性があります。
- 導入時期：-

## ロードとアンロード

### `auto_partition_wait_alter_finish_timeout_ms`

- デフォルト：5000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：共有データクラスタで、自動パーティション作成が `FINISHED_REWRITING` 状態のスキーマ変更ジョブの完了を待つ最大時間。自動パーティション作成は競合するスキーマ変更ジョブをキャンセルしますが、`FINISHED_REWRITING` 状態のジョブはデータの書き換えを終えており自然に完了するため、その完了を待ちます。実際の待機時間はリクエストタイムアウトの半分を上限とします。`0` を指定すると待機せず、自動パーティション作成は直ちに失敗します。
- 導入時期：v4.2.0

### `broker_load_default_timeout_second`

- デフォルト：14400
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：Broker Load ジョブのタイムアウト期間。
- 導入時期：-

### `desired_max_waiting_jobs`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE での保留中のジョブの最大数。この数は、テーブル作成、ロード、スキーマ変更ジョブなど、すべてのジョブを指します。FE での保留中のジョブの数がこの値に達すると、FE は新しいロード要求を拒否します。このパラメーターは、非同期ロードにのみ有効です。v2.5 以降、デフォルト値は 100 から 1024 に変更されました。
- 導入時期：-

### `disable_load_job`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クラスターでエラーが発生した場合にロードを無効にするかどうか。これにより、クラスターエラーによる損失を防ぎます。デフォルト値は `FALSE` で、ロードが無効になっていないことを示します。`TRUE` はロードが無効になっており、クラスターが読み取り専用状態であることを示します。
- 導入時期：-

### `empty_load_as_error`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：データがロードされない場合にエラーメッセージ「すべてのパーティションにロードデータがありません」を返すかどうか。有効な値:
  - `true`: データがロードされない場合、システムは失敗メッセージを表示し、エラー「すべてのパーティションにロードデータがありません」を返します。
  - `false`: データがロードされない場合、システムは成功メッセージを表示し、エラーではなく OK を返します。
- 導入時期：-

### `enable_file_bundling`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クラウドネイティブテーブルのファイルバンドル最適化を有効にするかどうか。v4.2.1 以降は、共有データクラスタの非同期マテリアライズドビューにも適用されます。この機能が有効 ( `true` に設定) の場合、システムはロード、コンパクション、または公開操作によって生成されたデータファイルを自動的にバンドルし、それによって外部ストレージシステムへの高頻度アクセスによって発生する API コストを削減します。この動作は、CREATE TABLE プロパティ `file_bundling` を使用してテーブルレベルで、または CREATE MATERIALIZED VIEW プロパティ `file_bundling` を使用してマテリアライズドビューレベルで制御することもできます。詳細な手順については、CREATE TABLE を参照してください。
- 導入時期：v4.0

### `enable_pipeline_routine_load`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：Routine Load タスクをパイプラインエンジンで実行するかどうか。有効にすると、各タスクは割り当てられた BE 上でインプロセス実行されます（その BE が Kafka/Pulsar からデータを消費します）。従来の非パイプラインエンジンではありません。`false`（デフォルト）の場合、Routine Load は従来の実行パスを使用し、動作は従来と同一です。すべての BE ノードがパイプラインロードをサポートするバージョンにアップグレードされた後にのみ有効にしてください。一部の BE が古いバージョンのままで有効にすると、ロードが暗黙的に 0 行でコミットされる可能性があります(古い BE はパイプラインのスキャン範囲を無視します)。
- 導入時期：v4.2.0

### `enable_pipeline_stream_load`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：従来の同期 Stream Load を、従来の非パイプラインエンジンではなくパイプラインエンジンで実行するかどうか。`false`（デフォルト）の場合、Stream Load は従来の実行パスを使用し、動作は従来と同一です。（Routine Load には `enable_pipeline_routine_load` を使用してください。）すべての BE ノードがパイプラインロードをサポートするバージョンにアップグレードされた後にのみ有効にしてください。一部の BE が古いバージョンのままで有効にすると、ロードが暗黙的に 0 行でコミットされる可能性があります(古い BE はパイプラインのスキャン範囲を無視します)。
- 導入時期：v4.2.0

### `enable_routine_load_lag_metrics`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ルーチンロード Kafka パーティションオフセットラグメトリックを収集するかどうか。この項目を `true` に設定すると、Kafka API が呼び出されてパーティションの最新オフセットが取得されることに注意してください。
- 導入時期：-

### `enable_sync_publish`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ロードトランザクションの公開フェーズで適用タスクを同期的に実行するかどうか。このパラメーターは主キーテーブルにのみ適用されます。有効な値:
  - `TRUE` (デフォルト): 適用タスクはロードトランザクションの公開フェーズで同期的に実行されます。これは、適用タスクが完了し、ロードされたデータが実際にクエリ可能になった後にのみ、ロードトランザクションが成功として報告されることを意味します。タスクが一度に大量のデータをロードしたり、頻繁にデータをロードしたりする場合、このパラメーターを `true` に設定するとクエリパフォーマンスと安定性が向上しますが、ロードレイテンシーが増加する可能性があります。
  - `FALSE`: 適用タスクはロードトランザクションの公開フェーズで非同期的に実行されます。これは、適用タスクが送信された後にロードトランザクションが成功として報告されますが、ロードされたデータはすぐにクエリできないことを意味します。この場合、同時クエリは適用タスクが完了するかタイムアウトするまで待機してから続行する必要があります。タスクが一度に大量のデータをロードしたり、頻繁にデータをロードしたりしたりする場合、このパラメーターを `false` に設定すると、クエリパフォーマンスと安定性に影響する可能性があります。
- 導入時期：v3.2.0

### `export_checker_interval_second`

- デフォルト：5
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：ロードジョブがスケジュールされる時間間隔。
- 導入時期：-

### `export_max_bytes_per_be_per_task`

- デフォルト：268435456
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：単一の BE から単一のデータアンロードタスクによってエクスポートできる最大データ量。
- 導入時期：-

### `export_running_job_num_limit`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：並行して実行できるデータエクスポートタスクの最大数。
- 導入時期：-

### `export_task_default_timeout_second`

- デフォルト：2 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：データエクスポートタスクのタイムアウト期間。
- 導入時期：-

### `export_task_pool_size`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：アンロードタスクのスレッドプールのサイズ。
- 導入時期：-

### `external_table_commit_timeout_ms`

- デフォルト：10000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：StarRocks 外部テーブルへの書き込みトランザクションをコミット (公開) するためのタイムアウト期間。デフォルト値 `10000` は 10 秒のタイムアウト期間を示します。
- 導入時期：-

### `finish_transaction_default_lock_timeout_ms`

- デフォルト：1000
- タイプ：Int
- 単位：MilliSeconds
- 変更可能：Yes
- 説明：トランザクション完了中の db およびテーブルロック取得のデフォルトタイムアウト。
- 導入時期：v4.0.0, v3.5.8

### `history_job_keep_max_num`

- デフォルト：10000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE がメモリに保持し、SHOW ALTER TABLE に表示する、完了またはキャンセルされた ALTER ジョブの最大数。スキーマ変更ジョブと最適化ジョブは 1 つの上限を共有し、ロールアップジョブには別の上限が適用されます。上限を超えると、`history_job_keep_max_second` で設定された保持期間内であっても、完了時刻が早いジョブから順に削除されます。実行中のロードがジョブの変更前のスキーマをまだ使用している可能性がある間、または共有データクラスターでクラスタースナップショットがジョブをまだ必要とする間は、そのジョブは保持されます。そのため、ジョブ数が一時的に上限を超えることがあります。`0` 以下の値を指定すると、この上限は無効になります。
- 導入時期：-

### `history_job_keep_max_second`

- デフォルト：7 * 24 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：スキーマ変更ジョブなど、履歴ジョブが保持できる最大期間。
- 導入時期：-

### `insert_load_default_timeout_second`

- デフォルト：3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：非推奨。この項目は INSERT ステートメントのタイムアウトを制御しません。代わりにセッション変数 `insert_timeout` を使用してください。
- 導入時期：-

### `label_clean_interval_second`

- デフォルト：4 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：ラベルがクリーンアップされる時間間隔。単位: 秒。履歴ラベルがタイムリーにクリーンアップされるように、短い時間間隔を指定することをお勧めします。値は 0 より大きい必要があります。0 以下の値は、`ADMIN SET FRONTEND CONFIG` でも FE 起動時の `fe.conf` 読み込みでも拒否されます。
- 導入時期：-

### `label_keep_max_num`

- デフォルト：1000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：一定期間内に保持できるロードジョブの最大数。この数を超えると、履歴ジョブの情報は削除されます。
- 導入時期：-

### `label_keep_max_second`

- デフォルト：3 * 24 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：完了し、FINISHED または CANCELLED 状態にあるロードジョブのラベルを保持する最大期間 (秒単位)。デフォルト値は 3 日間です。この期間が経過すると、ラベルは削除されます。このパラメーターはすべてのタイプのロードジョブに適用されます。値が大きすぎると大量のメモリを消費します。
- 導入時期：-

### `load_checker_interval_second`

- デフォルト：5
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：ロードジョブがローリングベースで処理される時間間隔。
- 導入時期：-

### `load_parallel_instance_num`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：ブローカーおよびストリームロードの単一ホストで作成される並行ロードフラグメントインスタンスの数を制御します。LoadPlanner は、セッションがアダプティブシンク DOP を有効にしない限り、この値をホストごとの並行度として使用します。セッション変数 `enable_adaptive_sink_dop` が true の場合、セッションの `sink_degree_of_parallelism` がこの設定を上書きします。シャッフルが必要な場合、この値はフラグメント並行実行 (スキャンフラグメントおよびシンクフラグメント並行実行インスタンス) に適用されます。シャッフルが不要な場合、シンクパイプライン DOP として使用されます。注: ローカルファイルからのロードは、ローカルディスク競合を避けるため、単一インスタンスに強制されます (パイプライン DOP = 1、並行実行 = 1)。この数を増やすと、ホストごとの並行性とスループットが向上しますが、CPU、メモリ、I/O 競合が増加する可能性があります。
- 導入時期：v3.2.0

### `load_straggler_wait_second`

- デフォルト：300
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：BE レプリカが許容できる最大ロード遅延。この値を超えると、他のレプリカからデータをクローンするクローニングが実行されます。
- 導入時期：-

### `loads_history_retained_days`

- デフォルト：30
- タイプ：Int
- 単位：Days
- 変更可能：Yes
- 説明：内部 `_statistics_.loads_history` テーブルにロード履歴を保持する日数。この値はテーブル作成時にテーブルプロパティ `partition_live_number` を設定するために使用され、`TableKeeper` (最小値 1 にクランプ) に渡されて、保持する日次パーティションの数を決定します。この値を増減すると、完了したロードジョブが日次パーティションに保持される期間が調整されます。新しいテーブルの作成とキーパーのプルーニング動作に影響しますが、過去のパーティションを自動的に再作成することはありません。`LoadsHistorySyncer` は、ロード履歴のライフサイクルを管理する際にこの保持に依存します。その同期頻度は `loads_history_sync_interval_second` によって制御されます。
- 導入時期：v3.3.6, v3.4.0, v3.5.0

### `loads_history_sync_interval_second`

- デフォルト：60
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：LoadsHistorySyncer が `information_schema.loads` から内部 `_statistics_.loads_history` テーブルに完了したロードジョブを定期的に同期する間隔 (秒単位)。この値は、FrontendDaemon の間隔を設定するためにコンストラクターで 1000 倍されます。シンカーは最初の実行をスキップし (テーブル作成を許可するため)、1 分以上前に完了したロードのみをインポートします。値が小さいと DML とエクゼキュータの負荷が増加し、値が大きいと履歴ロードレコードの可用性が遅延します。ターゲットテーブルの保持/パーティショニング動作については `loads_history_retained_days` を参照してください。
- 導入時期：v3.3.6, v3.4.0, v3.5.0

### `max_broker_load_job_concurrency`

- デフォルト：5
- Alias: `async_load_task_pool_size`
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：StarRocks クラスター内で許可される同時 Broker Load ジョブの最大数。このパラメーターは Broker Load にのみ有効です。このパラメーターの値は、`max_running_txn_num_per_db` の値よりも小さくなければなりません。v2.5 以降、デフォルト値は `10` から `5` に変更されました。
- 導入時期：-

### `max_get_loads_result_count`

- デフォルト：10000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：BE または CN が `information_schema.loads` をスキャンする際に、FE が 1 回のレスポンスで返すロードレコードの最大数。スキャンが一致するレコード数がこの値を超える場合、FE は 1 ページとカーソルを返し、BE または CN はすべてのレコードを読み終わるまで次のページを要求します。クエリ結果には影響せず、1 回のスキャンの背後にある RPC ラウンドトリップの回数のみが変わります。ページはジョブ境界で区切られるため、1 つのロードジョブの行が 2 つのページに分割されることはなく、1 ページがこの値をわずかに超えることがあります。この値を大きくするとラウンドトリップは減りますが各レスポンスが大きくなり、BE 側 RPC クライアントのメッセージサイズ上限を超えるリスクがあります。小さくすると各レスポンスのサイズを抑えられますが、ラウンドトリップが増えます。ページングは BE または CN がカーソルを送信できる新しいバージョンの場合にのみ適用され、それより古い場合は引き続き 1 回のレスポンスで結果全体を受け取ります。
- 導入時期：-

### `max_load_timeout_second`

- デフォルト：259200
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：ロードジョブに許可される最大タイムアウト期間。この制限を超えると、ロードジョブは失敗します。この制限はすべての種類のロードジョブに適用されます。
- 導入時期：-

### `max_routine_load_batch_size`

- デフォルト：4294967296
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：ルーチンロードタスクでロードできる最大データ量。
- 導入時期：-

### `max_routine_load_task_concurrent_num`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：各ルーチンロードジョブの同時実行タスクの最大数。
- 導入時期：-

### `max_routine_load_task_num_per_be`

- デフォルト：16
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：各 BE での同時ルーチンロードタスクの最大数。v3.1.0 以降、このパラメーターのデフォルト値は 5 から 16 に増加され、BE 静的パラメーター `routine_load_thread_pool_size` (非推奨) の値以下である必要はなくなりました。
- 導入時期：-

### `max_running_txn_num_per_db`

- デフォルト：1000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：StarRocks クラスター内の各データベースで実行できるロードトランザクションの最大数。デフォルト値は `1000` です。v3.1 以降、デフォルト値は `100` から `1000` に変更されました。データベースで実行されているロードトランザクションの実際の数がこのパラメーターの値を超えると、新しいロード要求は処理されません。同期ロードジョブの新しい要求は拒否され、非同期ロードジョブの新しい要求はキューに配置されます。この値を増やすことはシステム負荷を増加させるため、お勧めしません。
- 導入時期：-

### `max_stream_load_timeout_second`

- デフォルト：259200
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：Stream Load ジョブに許可される最大タイムアウト期間。
- 導入時期：-

### `max_tolerable_backend_down_num`

- デフォルト：0
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：許可される BE ノードの最大障害数。この数を超えると、ルーチンロードジョブは自動的に回復できません。
- 導入時期：-

### `min_bytes_per_broker_scanner`

- デフォルト：67108864
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：Broker Load インスタンスによって処理できる最小データ量。
- 導入時期：-

### `min_load_timeout_second`

- デフォルト：1
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：ロードジョブに許可される最小タイムアウト期間。この制限はすべての種類のロードジョブに適用されます。
- 導入時期：-

### `min_routine_load_lag_for_metrics`

- デフォルト：10000
- タイプ：INT
- 単位：-
- 変更可能：Yes
- 説明：監視メトリックに表示されるルーチンロードジョブの最小オフセットラグ。オフセットラグがこの値よりも大きいルーチンロードジョブがメトリックに表示されます。
- 導入時期：-

### `period_of_auto_resume_min`

- デフォルト：5
- タイプ：Int
- 単位：Minutes
- 変更可能：Yes
- 説明：ルーチンロードジョブが自動的に回復される間隔。
- 導入時期：-

### `pipe_max_consecutive_failed_task_executions`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：パイプで連続して失敗できるタスク実行回数の上限。連続して失敗したタスク実行回数がこの値を超えると、パイプは `ERROR` 状態になり、再開されるまでデータのロードを停止します。失敗したタスクの再試行は、それぞれ 1 回の実行として数えられます。タスクがファイルのロードに成功したとき、および `ALTER PIPE <pipe_name> RESUME` または `ALTER PIPE <pipe_name> { RETRY ALL | RETRY FILE '<file_name>' }` を実行したときに、カウントはリセットされます。失敗したタスクは最大 5 回再試行されます。この項目を 5 より大きい値に設定すると、再試行後も失敗するタスクは打ち切られます。そのファイルは `ERROR` としてマークされ、`RETRY` で再度ロードでき、パイプは次のファイルのロードに進みます。
- 導入時期：v4.2.1

### `prepared_transaction_default_timeout_second`

- デフォルト：86400
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：準備されたトランザクションのデフォルトのタイムアウト期間。
- 導入時期：-

### `rejected_records_retained_days`

- デフォルト：7
- タイプ：Int
- 単位：Days
- 変更可能：Yes
- 説明：内部システムテーブル `_statistics_.rejected_records` に保持する日次パーティション数。値は `TableKeeper` に渡され（最小 1 にクランプされます）、各 keeper ティックでターゲットテーブルの `partition_live_number` プロパティに反映されます。拒否された行の履歴をデフォルトの 1 週間より長く保持したい場合（監査または長めの再取り込みウィンドウ用）や、ストレージ予算が厳しい場合にこの値を調整します。この値は新しい日次パーティションと keeper の TTL 調整にのみ影響し、すでに削除されたパーティションを復元することはありません。
- 導入時期：v4.2.0

### `routine_load_default_execution_mode`

- デフォルト：classic
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：ジョブプロパティ `execution_mode` を設定していない新しい Kafka ルーチンロードジョブの実行モード。有効な値：`coordinated` と `classic`。`coordinated` モードでは、ジョブの各ラウンドが新しいデータのあるパーティションを 1 つのトランザクションでロードし、複数のノードで実行して FE がコミットします。`classic` モードでは、ジョブの各タスクが 1 つの BE で一部のパーティションをロードします。この値を変更しても既存のジョブには影響しません。このパラメーターより前に作成されたジョブは `classic` モードで実行されます。
- 導入時期：-

### `routine_load_max_backoff_interval_second`

- デフォルト：60
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：`coordinated` モードのルーチンロードジョブが連続してラウンドに失敗した後、再試行までの待機時間の上限。待機時間は 1 秒から失敗ごとに倍になり、ラウンドが成功するとリセットされます。失敗したラウンドがすべてタイムアウトである間（オブジェクトストレージが遅いときなど）は、待機時間は 1 秒とジョブの `max_consume_duration` のうち長いほう以下になり、タイムアウトしたラウンドごとに以降のラウンドの消費時間が半分になります。これはラウンドが再び成功するまで続きます。次のラウンドは、この待機時間とジョブの `load_interval` のうち長いほうが経過した後に開始されます。
- 導入時期：v4.2.1

### `routine_load_task_consume_second`

- デフォルト：15
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：クラスター内の各ルーチンロードタスクがデータを消費する最大時間。v3.1.0 以降、ルーチンロードジョブは `job_properties` に新しいパラメーター `task_consume_second` をサポートしています。このパラメーターはルーチンロードジョブ内の個々のロードタスクに適用され、より柔軟です。
- 導入時期：-

### `routine_load_task_timeout_second`

- デフォルト：60
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：クラスター内の各ルーチンロードタスクのタイムアウト期間。v3.1.0 以降、ルーチンロードジョブは `job_properties` に新しいパラメーター `task_timeout_second` をサポートしています。このパラメーターはルーチンロードジョブ内の個々のロードタスクに適用され、より柔軟です。
- 導入時期：-

### `routine_load_unstable_threshold_second`

- デフォルト：3600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：ルーチンロードジョブ内のいずれかのタスクが遅延した場合に、ルーチンロードジョブが UNSTABLE 状態に設定されます。具体的には、消費されているメッセージのタイムスタンプと現在時刻の差がこのしきい値を超え、データソースに未消費のメッセージが存在する場合です。
- 導入時期：-

### `spark_dpp_version`

- デフォルト：1.0.0
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：使用される Spark Dynamic Partition Pruning (DPP) のバージョン。
- 導入時期：-

### `spark_home_default_dir`

- デフォルト：`StarRocksFE.STARROCKS_HOME_DIR` + "/lib/spark2x"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Spark クライアントのルートディレクトリ。
- 導入時期：-

### `spark_launcher_log_dir`

- デフォルト：`sys_log_dir` + "/spark_launcher_log"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Spark ログファイルを格納するディレクトリ。
- 導入時期：-

### `spark_load_default_timeout_second`

- デフォルト：86400
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：各 Spark Load ジョブのタイムアウト期間。
- 導入時期：-

### `spark_load_submit_timeout_second`

- デフォルト：300
- タイプ：long
- 単位：Seconds
- 変更可能：No
- 説明：Spark アプリケーションの送信後、YARN 応答を待機する最大時間 (秒単位)。`SparkLauncherMonitor.LogMonitor` はこの値をミリ秒に変換し、ジョブが UNKNOWN/CONNECTED/SUBMITTED 状態のままこのタイムアウトを超えると、監視を停止し、Spark ランチャープロセスを強制終了します。`SparkLoadJob` はこの設定をデフォルトとして読み取り、`LoadStmt.SPARK_LOAD_SUBMIT_TIMEOUT` プロパティを使用してロードごとのオーバーライドを許可します。YARN キューイングの遅延に対応するのに十分な大きさに設定してください。低く設定しすぎると、正当にキューに入れられたジョブが中止される可能性があり、高く設定しすぎると、障害処理とリソースクリーンアップが遅れる可能性があります。
- 導入時期：v3.2.0

### `spark_resource_path`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Spark 依存関係パッケージのルートディレクトリ。
- 導入時期：-

### `stream_load_default_timeout_second`

- デフォルト：600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：各 Stream Load ジョブのデフォルトのタイムアウト期間。
- 導入時期：-

### `stream_load_max_txn_num_per_be`

- デフォルト：-1
- タイプ：Int
- 単位：Transactions
- 変更可能：Yes
- 説明：単一の BE (バックエンド) ホストから受け入れられる同時ストリームロードトランザクションの数を制限します。非負の整数に設定されている場合、FrontendServiceImpl は BE (クライアント IP 別) の現在のトランザクション数をチェックし、数がこの制限を `>=` 超える場合、新しいストリームロード開始要求を拒否します。値が `< 0` の場合、制限は無効になります (無制限)。このチェックはストリームロード開始時に発生し、超過すると `streamload txn num per be exceeds limit` エラーが発生する可能性があります。関連する実行時動作では、`stream_load_default_timeout_second` を使用して要求タイムアウトのフォールバックが行われます。
- 導入時期：v3.3.0, v3.4.0, v3.5.0

### `stream_load_task_keep_max_num`

- デフォルト：1000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：StreamLoadMgr がメモリに保持する Stream Load タスクの最大数 (すべてのデータベースにわたるグローバル)。追跡されたタスク (`idToStreamLoadTask`) の数がこのしきい値を超えると、StreamLoadMgr はまず `cleanSyncStreamLoadTasks()` を呼び出して完了した同期ストリームロードタスクを削除します。サイズがまだこのしきい値の半分より大きい場合、`cleanOldStreamLoadTasks(true)` を呼び出して古いまたは完了したタスクを強制的に削除します。メモリにさらにタスク履歴を保持するにはこの値を増やし、メモリ使用量を減らしてクリーンアップをより積極的するには減らします。この値はインメモリ保持のみを制御し、永続化/再生されたタスクには影響しません。
- 導入時期：v3.2.0

### `stream_load_task_keep_max_second`

- デフォルト：3 * 24 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：完了またはキャンセルされた Stream Load タスクの保持ウィンドウ。タスクが最終状態に達し、その終了タイムスタンプがこのしきい値 (`currentMs - endTimeMs > stream_load_task_keep_max_second * 1000`) より古い場合、`StreamLoadMgr.cleanOldStreamLoadTasks` による削除の対象となり、永続化された状態のロード時に破棄されます。`StreamLoadTask` と `StreamLoadMultiStmtTask` の両方に適用されます。合計タスク数が `stream_load_task_keep_max_num` を超える場合、クリーンアップが早期にトリガーされる可能性があります (同期タスクは `cleanSyncStreamLoadTasks` によって優先されます)。履歴/デバッグ可能性とメモリ使用量のバランスを取るためにこれを設定します。
- 導入時期：v3.2.0

### `stream_load_redirect_scheme`

- デフォルト：http
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：FE が Stream Load クライアントに返す HTTP 307 リダイレクトの `Location` ヘッダーで使用される URI スキーム。クライアントを BE/CN ノードに誘導します。デフォルトの `http` は従来の動作を維持します。`https` に設定すると、クライアントを TLS エンドポイント（例：BE/CN HTTP サーバーの前段で TLS を終端するサイドカーやリバースプロキシ）にリダイレクトでき、BE/CN HTTP サーバー自体が TLS を提供しなくても Stream Load のデータ経路を暗号化できます。`http` と `https` のみ（大文字小文字を区別しない）が有効で、それ以外または空の値は無効として扱われ、FE は `http` + BE の実際の `be_http_port` にフォールバックします（スキームとポートがまとめて降格するため、平文 `http` でカスタム TLS ポートが使用されることはありません）。このパラメータは変更可能で、リダイレクトごとに適用され、FE の再起動は不要です。このパラメータは Stream Load のリダイレクトにのみ影響し、FE リーダーのリダイレクトには影響しません。通常は `stream_load_redirect_port` と併用します。
- 導入時期：-

### `stream_load_redirect_port`

- デフォルト：0
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE が Stream Load クライアントに返す HTTP 307 リダイレクトの `Location` ヘッダーで使用されるポート。デフォルトの `0` は、FE が BE の実際の `be_http_port` を使用することを意味します（従来の動作）。`1`〜`65535` の範囲の有効な TCP ポートを設定すると、TLS を終端して BE/CN HTTP ポートに転送するサイドカー/プロキシのポートにクライアントをリダイレクトできます。範囲外の値（負の値または `65535` を超える値）は無効として扱われ、FE はスキームとポートをまとめて `http` + BE の実際の `be_http_port` にフォールバックします（そのため、明文の BE ポートに対して HTTPS を送信することはありません）。通常は `stream_load_redirect_scheme = https` と併用します。
- 導入時期：-

### `stream_load_redirect_honor_forwarded_proto`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`true` に設定すると、入力リクエストに `X-Forwarded-Proto` ヘッダーが存在する場合、FE はそのヘッダーから Stream Load リダイレクトのスキームを導出し、リクエストごとに `stream_load_redirect_scheme` を上書きします。これによりリダイレクトは「スキーム保持」になります。TLS 終端プロキシ（`X-Forwarded-Proto: https` を設定）経由で HTTPS により FE に到達したクライアントは `https` にリダイレクトされ、平文クライアントは `http` にリダイレクトされるため、クラスター全体の設定なしに両者が共存できます。`false`（デフォルト）の場合、またはヘッダーが存在しない場合は、従来どおり `stream_load_redirect_scheme` が使用されます（完全な後方互換）。`http`/`https`（大文字小文字を区別しない）のみが有効で、カンマ区切りのチェーンの場合は最も左（元のクライアント）の値が使用されます。ポートの解決ロジックは変更されません。
- 導入時期：-

### `transaction_clean_interval_second`

- デフォルト：30
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：完了したトランザクションがクリーンアップされる時間間隔。単位: 秒。完了したトランザクションがタイムリーにクリーンアップされるように、短い時間間隔を指定することをお勧めします。
- 導入時期：-

### `transaction_stream_load_coordinator_cache_capacity`

- デフォルト：4096
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：トランザクションラベルからコーディネーターノードへのマッピングを格納するキャッシュの容量。
- 導入時期：-

### `transaction_stream_load_coordinator_cache_expire_seconds`

- デフォルト：900
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：キャッシュ内のコーディネーターマッピングを削除するまでの時間 (TTL)。
- 導入時期：-

### `yarn_client_path`

- デフォルト：`StarRocksFE.STARROCKS_HOME_DIR` + "/lib/yarn-client/hadoop/bin/yarn"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Yarn クライアントパッケージのルートディレクトリ。
- 導入時期：-

### `yarn_config_dir`

- デフォルト：`StarRocksFE.STARROCKS_HOME_DIR` + "/lib/yarn-config"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Yarn 設定ファイルを格納するディレクトリ。
- 導入時期：-
