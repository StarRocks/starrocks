---
displayed_sidebar: docs
hide_table_of_contents: true
description: "Alphabetical s"
products: [oss, enterprise, cloud, anywhere]
---

# メトリクス s

## `scheduled_tablet_num`

- 単位: カウント
- タイプ: 瞬間
- 説明: リーダー FE の tablet スケジューラーがスケジュール中の tablet の数。つまり、Pending 状態と Running 状態の tablet の合計で、BALANCE タイプと REPAIR タイプの両方を含みます。リーダー以外の FE では `0` になります。

## `schema_change_mem_bytes`

- 単位: バイト
- 説明: スキーマ変更に使用されるメモリ。

## `segment_flush_queue_count`

- 単位: カウント
- 説明: セグメントフラッシュスレッドプール内のキューに入れられたタスクの数。

## `segment_metadata_mem_bytes`

- 単位: バイト
- 説明: セグメントメタデータが使用するメモリ。

## `segment_read`

- 単位: カウント
- 説明: セグメント読み取りの総数。

## `segment_replicate_queue_count`

- 単位: カウント
- 説明: セグメントレプリケートスレッドプール内のキューに入れられたタスク数。

## `segment_zonemap_mem_bytes`

- 単位: バイト
- 説明: セグメントゾーンマップが使用するメモリ。

## `short_key_index_mem_bytes`

- 単位: バイト
- 説明: ショートキーインデックスが使用するメモリ。

## `small_file_cache_count`

- 単位: カウント
- 説明: 小さなファイルキャッシュの数。

## `sort_key_sampling_data_page_fallback_total`

- 単位: カウント
- 説明: データページからのソートキーサンプリングがセグメントを諦め、そのセグメントの粗い `[min, max]` 範囲にフォールバックした累計回数。想定外のスキーマ、セグメント自身のスキーマと一致しない `sort_key_idxes`、ページ読み取りの失敗、行数の不足、セグメントが宣言する境界の外側にあるサンプルなどが原因です。サンプリングは fail-open のため分割が失敗することはありませんが、値の上昇は Tablet 分割と範囲分割 Compaction が意図より粗い境界で動作していることを意味します。

## `sort_key_sampling_data_page_latency`

- 単位: us
- 説明: 1 セグメントのソートキーをデータページからサンプリングするのに要した時間。bvar のレイテンシ系列（平均、パーセンタイル、最大、qps、カウント）として公開されます。サンプル予算チェックを通過したすべての試行を対象とし、その後フォールバックした試行も含むため、fail-open を繰り返す遅い Tablet もここで見えます。

## `sort_key_sampling_data_page_segments_total`

- 単位: カウント
- 説明: サンプリングがデータページ経路を選択したセグメントの累計数。サンプリングの形状が確定した後、最初の読み取りの前に加算されるため、その後の読み取りが失敗してフォールバックしたセグメントも計上されます。このカウンタの目的は、無償の Short Key Index 経路が「使われなかった」ことを示すことです。実際に支払った I/O は `sort_key_sampling_read_bytes_total` を参照してください。

## `sort_key_sampling_read_bytes_total`

- 単位: バイト
- 説明: ソートキーのサンプリング中にセグメントのデータページから読み取った圧縮バイト数の累計。ページリーダー自身の計測値から加算されるため、実際に発生した転送のみを数え、後にフォールバックした試行の分も含みます。分割点サンプリングの I/O コストを監視するための指標です。

## `sort_key_sampling_rowsets_opened_total`

- 単位: カウント
- 説明: サンプリングのためにセグメントファイルを開いた Rowset の累計数。この open は、その Rowset の少なくとも 1 つのセグメントがゼロでないサンプル予算を持つことを条件とするため、実際にサンプリングを試みた場合のみ増加します。`sort_key_sampling_samples_total` と併せて読んでください。Rowset を開いたのにサンプルが公開されない場合、サンプル予算が読み取り対象のセグメントに届いていないことを意味します。

## `sort_key_sampling_samples_total`

- 単位: カウント
- 説明: いずれかの経路で公開されたソートキーサンプルの累計数。この値が増えているのに `sort_key_sampling_data_page_segments_total` が増えていない場合、サンプルは無償の Short Key Index 経路から得られています。

## `sort_key_sampling_short_key_index_fallback_total`

- 単位: カウント
- 説明: Short Key Index サンプリング経路に入ったうえでセグメントを諦めた累計回数。形状がセグメント自身の行数と相互検証できない、インデックスエントリをデコードできない、サンプルが順序を崩しているかセグメントの宣言する境界の外側にある、といった場合です。諦めてもそのセグメントのサンプリングが終わるわけではありません。データページ予算が割り当てられていれば次はデータページサンプリングに進み、予算が 0 か、そちらでも何も得られなかった場合にのみ粗い `[min, max]` 範囲に戻ります。この指標が数え**ない**ケースが 2 つあります。インデックスブロックが 2 個未満のセグメントは、この指標を増やさずに経路を抜け、行粒度でサンプリングされます。また、スキーマの Short Key Index がソートキー全体をエンコードできない場合（例えば VARCHAR のソートキー）はこの経路に入らないため、そうしたテーブルではこの指標は 0 のままで、該当セグメントは `sort_key_sampling_data_page_segments_total` に現れます。

## `sort_key_sampling_short_key_index_latency`

- 単位: us
- 説明: 1 セグメントのソートキーを Short Key Index からサンプリングするのに要した時間。bvar のレイテンシ系列（平均、パーセンタイル、最大、qps、カウント）として公開されます。この経路はデータページを一切読まないため、値は `sort_key_sampling_data_page_latency` を大きく下回るはずです。

## `spill_parked_with_uncovered_reason_total`

- 単位: カウント
- 説明: pipeline driver がスピル待ちでパークされたが、宣言された待機理由がどのウェイクアップ購読にもカバーされていなかった回数。健全なシステムでは常に 0 です。0 以外の値は、パークされた driver を起こすものが存在しないこと（ウェイクアップテーブルの欠陥。クエリはキャンセルされるまで停止する可能性があります）を意味するため、アラートの対象とすべきです。発生のたびに BE ログへレート制限付きの WARNING も出力されます。

## `snmp`

- 単位: -
- 説明: `/proc/net/snmp`によって返されるメトリクス。

## `staros_shard_info_fallback_cache_entries`

- 単位: カウント
- タイプ: 瞬時値
- 説明: 共有データモード専用。この BE が StarMgr に問い合わせた後に保持している、自身の所有していない tablet のストレージロケーションの数 (BE 設定項目 `lake_shard_info_cache_ttl_sec` を参照)。これらのエントリは `lake_tablet_location_handoff_entries` で数えられるエントリと 16 MiB の LRU キャッシュを共有します。エントリは TTL が切れるまで使用され、キャッシュに空きが必要なときに追い出されるため、この値はまだ使用できるエントリ数ではなく、キャッシュの使用状況を表します。

## `staros_shard_info_fallback_cache_hits_total`

- 単位: カウント
- タイプ: 累積
- 説明: 共有データモード専用。この BE が、自身の所有していない tablet のストレージロケーションを、以前に StarMgr に問い合わせて保持していたロケーション (BE 設定項目 `lake_shard_info_cache_ttl_sec` を参照) で解決し、再度問い合わせなかった回数。1 回の増加は StarMgr への GetShard RPC を 1 回省いたことを意味します。`starrocks_be_staros_shard_info_fallback_total` と合わせると、キャッシュのヒット率は `hits / (hits + fallback)` です。

## `starrocks_be_build_info`

- 単位: -
- タイプ: 瞬間
- ラベル: `version`、`commit_hash`
- 説明: BEノードのビルド情報。メトリクスの値は常に `1` です。

## `starrocks_be_clone_task_copy_bytes`

- 単位: バイト
- タイプ: 累積
- 説明: BEノードのクローンタスクによってコピーされた合計ファイルサイズ。INTER_NODEとINTRA_NODEの両方のタイプを含む。

## `starrocks_be_clone_task_copy_duration_ms`

- 単位: ミリ秒
- タイプ: 累積
- 説明: BEノードのクローンタスクによって消費されたコピーの合計時間。INTER_NODEとINTRA_NODEの両方のタイプを含む。

## `starrocks_be_exec_state_report_active_threads`

- 単位: カウント
- タイプ: 瞬間
- 説明: フラグメントインスタンスの実行ステータスを報告するスレッドプールで実行中のタスクの数。

## `starrocks_be_exec_state_report_queue_count`

- 単位: カウント
- タイプ: 瞬間
- 説明: フラグメントインスタンスの実行ステータスを報告するスレッドプールでキューに入れられているタスクの数（最大1000）。

## `starrocks_be_exec_state_report_running_threads`

- 単位: カウント
- タイプ: 瞬間
- 説明: フラグメントインスタンスの実行ステータスを報告するスレッドプールのスレッド数（最小1、最大2）。

## `starrocks_be_exec_state_report_threadpool_size`

- 単位: カウント
- タイプ: 瞬間
- 説明: フラグメントインスタンスの実行ステータスを報告するスレッドプールの最大スレッド数（デフォルトは2）。

## `starrocks_be_files_scan_num_bytes_read`

- 単位: バイト
- 説明: 外部ストレージから読み取られた合計バイト数。ラベル: `file_format`, `scan_type`。

## `starrocks_be_files_scan_num_files_read`

- 単位: カウント
- 説明: 外部ストレージから読み取られたファイルの数（CSV、Parquet、ORC、JSON、Avro）。ラベル: `file_format`, `scan_type`。

## `starrocks_be_files_scan_num_raw_rows_read`

- 単位: カウント
- 説明: 形式検証と述語フィルタリングの前に外部ストレージから読み取られた合計生行数。ラベル: `file_format`, `scan_type`。

## `starrocks_be_files_scan_num_rows_return`

- 単位: カウント
- 説明: 述語フィルタリング後に返された行数。ラベル: `file_format`, `scan_type`。

## `starrocks_be_files_scan_num_valid_rows_read`

- 単位: カウント
- 説明: 読み取られた有効な行数（無効な形式の行を除く）。ラベル: `file_format`, `scan_type`。

## `starrocks_be_flat_json_access_hit_total`

- 単位: カウント
- タイプ: 累積値
- 説明: スキャン時に観測された flat JSON サブカラムアクセスのヒット回数の累計。単一スキャンの `flat_json_hits` と `merge_json_hits` 統計から集計。

## `starrocks_be_flat_json_access_miss_total`

- 単位: カウント
- タイプ: 累積値
- 説明: スキャン時に観測された flat JSON サブカラムアクセスのミス回数の累計。単一スキャンの `dynamic_json_hits` 統計から集計（flat サブカラムとして物化されていないパス）。

## `starrocks_be_flat_json_cast_duration_ns_total`

- 単位: ナノ秒
- タイプ: 累積値
- 説明: スキャン時に flat JSON サブカラム値の型変換に費やした累積時間。

## `starrocks_be_flat_json_compaction_mixed_inputs_total`

- 単位: カウント
- タイプ: 累積値
- 説明: 入力セグメントの一部がフラット JSON、残りが完全な JSON である JSON 列を、コンパクションがフラット JSON セグメントのレイアウト（すべてのサブカラムを JSON 型）で読み取った回数。`enable_compaction_flat_json_mixed_inputs` を参照してください。

## `starrocks_be_flat_json_compaction_plain_fallback_total`

- 単位: カウント
- タイプ: 累積値
- 説明: バッファ済みの入力が `compaction_memory_limit_per_worker` の 8 分の 1（同時に書き込まれる JSON 列で等分）を超えたが、書き出しに使える単一のフラットレイアウトがなかったため、出力を完全な JSON として書き出したフラット JSON コンパクションの回数。

## `starrocks_be_flat_json_compaction_schema_change_total`

- 単位: カウント
- タイプ: 累積値
- 説明: コンパクション中に入力の flat JSON スキーマが前のものと異なり、`HyperJsonTransformer` が再初期化された回数。値が高い場合はコンパクション対象のセグメント間でスキーマが頻繁に変化していることを示す。

## `starrocks_be_flat_json_compaction_streaming_total`

- 単位: カウント
- タイプ: 累積値
- 説明: `starrocks_be_flat_json_compaction_total` に計上されるフラット JSON コンパクションのうち、出力セグメント全体をバッファせず入力を受け取り次第書き出した回数。バッファ済みの入力が `compaction_memory_limit_per_worker` の 8 分の 1（同時に書き込まれる JSON 列で等分）を超え、そのすべてが同じフラットレイアウトを持つ場合に発生します。

## `starrocks_be_flat_json_compaction_total`

- 単位: カウント
- タイプ: 累積値
- 説明: `FlatJsonColumnCompactor` が JSON カラムをフラット化したコンパクション呼び出しの総回数。

## `starrocks_be_flat_json_flatten_duration_ns_total`

- 単位: ナノ秒
- タイプ: 累積値
- 説明: スキャン時に JSON をフラット化するのに費やした累積時間。

## `starrocks_be_flat_json_merge_duration_ns_total`

- 単位: ナノ秒
- タイプ: 累積値
- 説明: スキャン時に flat JSON サブカラムを完全な JSON に結合し直すのに費やした累積時間。

## `starrocks_be_flat_json_paths_discovered_total`

- 単位: カウント
- タイプ: 累積値
- 説明: flat JSON セグメント書き込み中に `JsonPathDeriver` が検出した JSON パスの総数。

## `starrocks_be_flat_json_paths_extracted_total`

- 単位: カウント
- タイプ: 累積値
- 説明: `FlatJsonColumnWriter` がサブカラムとして物化した JSON パスの総数（合成の null / remain カラムを含む）。

## `starrocks_be_flat_json_segment_write_total`

- 単位: カウント
- タイプ: 累積値
- 説明: flat JSON カラム抽出を伴うセグメント書き込みの総回数。

## `starrocks_be_flat_json_write_rows_total`

- 単位: カウント
- タイプ: 累積値
- 説明: `FlatJsonColumnWriter` に追加された行数（`append()` 時点でカウント、実際のフラット化の前）。

## `starrocks_be_lake_tablet_metadata_get_not_found_total`

- 単位: カウント
- タイプ: 累積値
- 説明: 共有データモード専用。Lake tablet metadata をリモートストレージから読み取り、`NotFound` が返された試行の総数。tablet の metadata は個別の metadata ファイルか bundle metadata ファイルのいずれか一方にのみ存在し、両方に存在することはありません。いずれの読み取りもカウント対象で、vacuum が発行する bundle 読み取りも含まれます。失敗したフォールバック読み取りはそれぞれ個別にカウントされます。キャッシュミスおよび読み取り成功時には、このメトリクスは増加しません。レプリケーションでのソースクラスタ metadata の読み取り、およびリストアでのスナップショット metadata の読み取りはカウントされません。

## `starrocks_be_mem_pool_mem_limit_bytes`

- 単位: バイト
- タイプ: 瞬間
- 説明: 各メモリプールのメモリ制限（バイト単位）。

## `starrocks_be_mem_pool_mem_usage_bytes`

- 単位: バイト
- タイプ: 瞬間
- 説明: 各メモリプールで現在使用されている合計メモリ（バイト単位）。

## `starrocks_be_mem_pool_mem_usage_ratio`

- 単位: -
- タイプ: 瞬間
- 説明: メモリプールのメモリ使用量とメモリプールのメモリ制限の比率。

## `starrocks_be_mem_pool_workgroup_count`

- 単位: カウント
- タイプ: 瞬間値
- 説明: 各メモリプールに割り当てられたリソースグループの数。

## `starrocks_be_pipe_connector_scan_expected_worker_threads`

- 単位: カウント
- タイプ: 瞬間値
- 説明: 外部テーブル用 Scan エグゼキューターが現在実行すべきワーカースレッド数で、すべてのリソースグループの合計です。設定変更やリソースグループの変更が即座に反映されるため、`starrocks_be_pipe_connector_scan_worker_threads` と比較することで定員を満たしているかを判断できます。

## `starrocks_be_pipe_connector_scan_worker_threads`

- 単位: カウント
- タイプ: 瞬間値
- 説明: 外部テーブル用 Scan エグゼキューターで実際に生存しているワーカースレッド数で、すべてのリソースグループの合計です。`starrocks_be_pipe_connector_scan_expected_worker_threads` を下回る場合、ワーカーが失われたまま補充されておらず、設定値より少ない Scan タスクしか消費できていないことを意味します。上回るのは正常かつ一時的で、縮小されたエグゼキューターのワーカーは次に起こされたときに初めて終了するためです。

## `starrocks_be_pipe_prepare_pool_queue_len`

- 単位: カウント
- タイプ: 瞬間値
- 説明: パイプライン準備スレッドプールタスクキューの長さの瞬間値。

## `starrocks_be_pipe_scan_expected_worker_threads`

- 単位: カウント
- タイプ: 瞬間値
- 説明: 内部テーブル用 Scan エグゼキューターが現在実行すべきワーカースレッド数で、すべてのリソースグループの合計です。設定変更やリソースグループの変更が即座に反映されるため、`starrocks_be_pipe_scan_worker_threads` と比較することで定員を満たしているかを判断できます。

## `starrocks_be_pipe_scan_worker_threads`

- 単位: カウント
- タイプ: 瞬間値
- 説明: 内部テーブル用 Scan エグゼキューターで実際に生存しているワーカースレッド数で、すべてのリソースグループの合計です。`starrocks_be_pipe_scan_expected_worker_threads` を下回る場合、ワーカーが失われたまま補充されておらず、設定値より少ない Scan タスクしか消費できていないことを意味します。上回るのは正常かつ一時的で、縮小されたエグゼキューターのワーカーは次に起こされたときに初めて終了するためです。

## `starrocks_be_priority_exec_state_report_active_threads`

- 単位: カウント
- タイプ: 瞬間値
- 説明: Fragmentインスタンスの最終実行状態を報告するスレッドプールで実行されているタスクの数。

## `starrocks_be_priority_exec_state_report_queue_count`

- 単位: カウント
- タイプ: 瞬間値
- 説明: Fragmentインスタンスの最終実行ステータスを報告するスレッドプールでキューに入れられたタスクの数（最大2147483647）。

## `starrocks_be_priority_exec_state_report_running_threads`

- 単位: カウント
- タイプ: 瞬間値
- 説明: Fragmentインスタンスの最終実行ステータスを報告するスレッドプールのスレッド数（最小1、最大2）。

## `starrocks_be_priority_exec_state_report_threadpool_size`

- 単位: カウント
- タイプ: 瞬間値
- 説明: Fragmentインスタンスの最終実行ステータスを報告するスレッドプールの最大スレッド数（デフォルトは2）。

## `starrocks_be_resource_group_cpu_limit_ratio`

- 単位: -
- タイプ: 瞬間値
- 説明: リソースグループのCPUクォータ比率の瞬間値。

## `starrocks_be_resource_group_cpu_use_ratio`

- 単位: -
- タイプ: 平均
- 説明: リソースグループが使用したCPU時間とすべてのリソースグループのCPU時間の比率。

## `starrocks_be_resource_group_mem_inuse_bytes`

- 単位: バイト
- タイプ: 瞬間値
- 説明: リソースグループのメモリ使用量の瞬間値。

## `starrocks_be_resource_group_mem_limit_bytes`

- 単位: バイト
- タイプ: 瞬間値
- 説明: リソースグループのメモリクォータの瞬間値。

## `starrocks_be_segment_file_not_found_total`

- 単位: カウント
- 説明: セグメントオープン中にセグメントファイルが見つからなかった（ファイルが見つからない）合計回数。継続的に増加する値は、データ損失またはストレージの不整合を示している可能性があります。

## `starrocks_be_staros_shard_info_fallback_total`

- 単位: カウント
- タイプ: 累積
- 説明: 共有データモード専用。BE の StarOSWorker が、ローカルキャッシュに必要な shard 情報が存在しない（クエリ／コンパクション／lake 操作がその shard を参照する前に、FE から当該 BE へ shard がプッシュされていない）ために、starmgr に対して実際に発行した RPC（`g_starlet->get_shard_info()`）の総数。starlet の ready チェックが通過し、RPC が実際にディスパッチされた場合のみカウントされます。starlet が未 ready のタイムアウトは含まれません。正常時はほぼゼロに近い値となることが期待されます。継続的または増加傾向のレートは、FE 側のタスク／ノード選択がまだ shard を保持していない BE に処理をスケジュールしている、あるいは FE 側からの shard プッシュの伝搬が遅延していることを示す強いシグナルです。推奨アラート: BE ごとの 5 分間ウィンドウでのレートが高い場合。`file_bundling` が有効なテーブルへのロードを調整するノードでは、これらの RPC の大半が tablet ストレージロケーションの引き渡しによって省かれ、その回数は `lake_tablet_location_handoff_hits_total` に計上されます。引き渡しのヒット率は `hits / (hits + fallback)` です。どのノードでも、`lake_shard_info_cache_ttl_sec` 以内に同じ tablet を再び参照した場合は、最初の RPC の後に保持したロケーションで応答し、その回数は `staros_shard_info_fallback_cache_hits_total` に計上されます。

## `starrocks_be_staros_shard_info_fallback_failed_total`

- 単位: カウント
- タイプ: 累積
- 説明: 共有データモード専用。`starrocks_be_staros_shard_info_fallback_total` のうち、starmgr RPC が非 OK ステータスを返したサブセット。`failed_total / fallback_total` の比率を用いることで、starmgr の一時的なエラーと、正常に成功したフォールバックを区別してアラートを設定できます。

## `starrocks_be_staros_shard_count`

- 単位: カウント
- タイプ: 瞬時値
- 説明: 共有データモード専用。現在この BE の StarOSWorker に割り当てられている shard 数（worker のローカル shard テーブルのサイズ）。値は `StarOSWorker::add_shard` および `StarOSWorker::remove_shard` の内部で同期的に書き込まれ（mutation 時に push される方式）、メトリクス取得時に再計算されるわけではありません。したがって取得される値は、直近に発生した shard テーブルの変更結果を反映します。BE シャットダウン時に gauge はリセットされず、次回の mutation が発生するまで前回の値を保持します。BE 間の shard 分布バランスを観測したり、FE 側の配置結果との乖離を検出するために利用できます。

## `starrocks_fe_alter_duration_ms`

- 単位: ミリ秒
- タイプ: サマリー
- ラベル: `execution_mode` (`fse`、`legacy_fse`、または `rewrite`)、`is_leader`
- 説明: ALTER TABLE の変更を適用するのにかかった時間 (ミリ秒)。ステートメント単位。報告するのは Leader FE (`is_leader="true"`) のみです。0.75、0.95、0.98、0.99、0.999 の分位値と `_sum`、`_count` を含みます。`execution_mode` ラベルは変更の適用方法を示します。
  - `fse`: 現行の Fast Schema Evolution (FSE) で、ステートメント実行中に即座に完了します。
  - `legacy_fse`: 旧来の FSE パスで、バックグラウンドで実行され通常はるかに遅くなります。`cloud_native_fast_schema_evolution_v2` が無効な共有データ (shared-data) クラスターでのみ発生します (デフォルトは有効で、その場合は `fse`)。
  - `rewrite`: 変更のためにテーブルデータを物理的に書き換える必要があった場合 (例: 列の型変更) を示し、これもバックグラウンドで実行されます。

## `starrocks_fe_alter_operation_total`

- 単位: カウント
- タイプ: 累積
- ラベル: `type` (`add_column`、`drop_column`、または `modify_column`)、`is_leader`
- 説明: ALTER TABLE の列操作の回数を、タイプ別に集計します。1 つのステートメントに複数の操作を含めることができ (例: `ADD COLUMN a, DROP COLUMN b`)、それぞれがタイプ別に個別にカウントされます。列名の変更、列順の変更、コメントのみの変更はカウントされません。報告するのは Leader FE (`is_leader="true"`) のみです。

## `starrocks_fe_backup_snapshot_clean_failed`

- 単位: 個
- タイプ: 累積
- 説明: バックアップスナップショットの削除に失敗した合計回数。TTL による自動クリーンアップと DROP SNAPSHOT の両方を含みます。

## `starrocks_fe_backup_snapshot_clean_success`

- 単位: 個
- タイプ: 累積
- 説明: リポジトリから削除されたバックアップスナップショットの合計数。TTL による自動クリーンアップと DROP SNAPSHOT の両方を含みます。

## `starrocks_fe_build_info`

- 単位: -
- タイプ: 瞬間
- ラベル: `version`、`commit_hash`
- 説明: FEノードのビルド情報。メトリクスの値は常に `1` です。

## `starrocks_fe_clone_task_copy_bytes`

- 単位: バイト
- タイプ: 累積
- 説明: クラスター内のクローンタスクによってコピーされたファイルの合計サイズ（INTER_NODEタイプとINTRA_NODEタイプの両方を含む）。

## `starrocks_fe_clone_task_copy_duration_ms`

- 単位: ミリ秒
- タイプ: 累積
- 説明: クラスター内のクローンタスクによって消費されたコピーの合計時間（INTER_NODEタイプとINTRA_NODEタイプの両方を含む）。

## `starrocks_fe_clone_task_success`

- 単位: カウント
- タイプ: 累積
- 説明: クラスター内で正常に実行されたクローンタスクの数。

## `starrocks_fe_clone_task_total`

- 単位: カウント
- タイプ: 累積
- 説明: クラスター内のクローンタスクの総数。

## `starrocks_fe_last_finished_job_timestamp`

- 単位: ms
- タイプ: 瞬間
- 説明: 特定のウェアハウスにおける最後のクエリまたはロードの終了時間を示します。シェアードナッシングクラスターの場合、この項目はデフォルトのウェアハウスのみを監視します。

## `starrocks_fe_max_journal_replay_lag`

- 単位: カウント
- タイプ: 瞬間
- 説明: 稼動中の Follower または Observer FE のうち、Leader に追いつくために再生が必要なメタデータジャーナルの最大数。Leader FE のみが報告します (`is_leader="true"`)。Leader は自身のジャーナル書き込み位置と、ハートビートで受け取る他の各ノードの再生済みジャーナル ID の両方を知る唯一のノードであるためです。稼動していない FE ノードは除外されます。最後に報告されたジャーナル ID が最後に成功したハートビートの値で止まるためです。そのようなノードは `SHOW FRONTENDS` の `Alive` 列で検出してください。他のすべてのノードが追いついている場合、他に稼動中の FE ノードがない場合、および単一 FE クラスターの場合は `0` を返します。値が大きい、または継続的に増加している場合は、少なくとも 1 つのノードでメタデータの再生が遅れていることを意味し、そのノードは古いメタデータを提供し、`meta_delay_toleration_second` を超えるとクエリを Leader に転送します。

## `starrocks_fe_memory_usage`

- 単位: バイト
- タイプ: 瞬時値（Gauge）
- ラベル: `module`、`className`
- 説明: FE が最後に推定したメモリ使用量をモジュール別、クラス別に示します。`sys.fe_memory_usage` をクエリするか、FE のローカルホストから `/api/memory_usage` にアクセスすると、FE は必要に応じてメモリ使用量を推定します。キャッシュされた結果を再利用する場合もあります。
  - 初回の推定が完了するまで、このメトリクスは出力されません。`/metrics` をスクレイプしても、新たな推定は行われません。
  - このメトリクスと [`starrocks_fe_object_count`](./i-p.md#object_count) のサンプリング時刻は異なる場合があります。オブジェクト数が変化しても、メモリ使用量の推定値は変わらないことがあります。

## `starrocks_fe_meta_log_count`

- 単位: カウント
- タイプ: 瞬間
- 説明: チェックポイントなしの編集ログの数。`100000` の範囲内の値は妥当と見なされます。

## `starrocks_fe_publish_version_daemon_loop_total`

- 単位: カウント
- タイプ: 累積
- 説明: このFEノードでの `publish-version-daemon` ループ実行の総数。

以下のメトリクスは、トランザクションの異なるフェーズにおけるレイテンシ分布を提供する `summary` タイプのメトリクスです。これらのメトリクスは、リーダーFEノードによってのみ報告されます。

各メトリクスには以下の出力が含まれます。

- **クォンタイル**: 異なるパーセンタイル境界でのレイテンシ値。これらは `quantile` ラベルを介して公開され、`0.75`、`0.95`、`0.98`、`0.99`、および `0.999` の値を持つことができます。
- **`<metric_name>_sum`**: このフェーズで費やされた累積時間の合計。例: `starrocks_fe_txn_total_latency_ms_sum`。
- **`<metric_name>_count`**: このフェーズで記録されたトランザクションの総数。例: `starrocks_fe_txn_total_latency_ms_count`。

すべてのトランザクションメトリクスは以下のラベルを共有します。

- `type`: トランザクションをロードジョブのソースタイプ（例: `all`、`stream_load`、`routine_load`）で分類します。これにより、トランザクション全体のパフォーマンスと特定のロードタイプのパフォーマンスの両方を監視できます。報告されるグループはFEパラメータで設定できます。[`txn_latency_metric_report_groups`](../../../configuration/FE_parameters/FE_parameters.md#txn_latency_metric_report_groups)。
- `is_leader`: 報告元のFEノードがリーダーであるかどうかを示します。リーダーFE (`is_leader="true"`) のみが実際のメトリクス値を報告します。フォロワーは `is_leader="false"` となり、データは報告しません。

## `starrocks_fe_query_resource_group`

- 単位: カウント
- タイプ: 累積
- 説明: 特定のリソースグループで実行されたクエリの総数を示します。

## `starrocks_fe_query_resource_group`

- 単位: カウント
- タイプ: 累積
- 説明: 各リソースグループのクエリ数。

## `starrocks_fe_query_resource_group_err`

- 単位: カウント
- タイプ: 累積
- 説明: 特定のリソースグループで失敗したクエリの数を示します。

## `starrocks_fe_query_resource_group_err`

- 単位: カウント
- タイプ: 累積
- 説明: 各リソースグループの不正なクエリ数。

## `starrocks_fe_query_resource_group_latency`

- 単位: ms
- タイプ: 累積
- 説明: 特定のリソースグループ下のクエリのレイテンシ統計を示します。

## `starrocks_fe_query_resource_group_latency`

- 単位: 秒
- タイプ: 平均
- 説明: 各リソースグループのクエリレイテンシパーセンタイル。

## `starrocks_fe_routine_load_error_rows`

- 単位: カウント
- 説明: すべてのルーチンロードジョブによるデータロード中に発生したエラー行の総数。

## `starrocks_fe_routine_load_jobs`

- 単位: カウント
- 説明: 異なる状態にあるルーチンロードジョブの総数。例:

  ```plaintext
  starrocks_fe_routine_load_jobs{state="NEED_SCHEDULE"} 0
  starrocks_fe_routine_load_jobs{state="RUNNING"} 1
  starrocks_fe_routine_load_jobs{state="PAUSED"} 0
  starrocks_fe_routine_load_jobs{state="STOPPED"} 0
  starrocks_fe_routine_load_jobs{state="CANCELLED"} 1
  starrocks_fe_routine_load_jobs{state="UNSTABLE"} 0
  ```

## `starrocks_fe_routine_load_max_lag_of_partition`

- 単位: -
- 説明: 各ルーチンロードジョブのKafkaパーティションオフセットラグの最大値。これは、FE設定 `enable_routine_load_lag_metrics` が `true` に設定され、オフセットラグがFE設定 `min_routine_load_lag_for_metrics` 以上の場合にのみ収集されます。デフォルトでは、`enable_routine_load_lag_metrics` は `false` であり、`min_routine_load_lag_for_metrics` は `10000` です。

## `starrocks_fe_routine_load_max_lag_time_of_partition`

- 単位: 秒
- 説明: 各ルーチンロードジョブのKafkaパーティションオフセットタイムスタンプラグの最大値。これは、FE設定 `enable_routine_load_lag_time_metrics` が `true` に設定されている場合にのみ収集されます。デフォルトでは、`enable_routine_load_lag_time_metrics` は `false` です。

## `starrocks_fe_routine_load_paused`

- 単位: カウント
- 説明: ルーチンロードジョブが一時停止された総回数。

## `starrocks_fe_routine_load_receive_bytes`

- 単位: バイト
- 説明: すべてのルーチンロードジョブによってロードされたデータの総量。

## `starrocks_fe_routine_load_rows`

- 単位: カウント
- 説明: すべてのルーチンロードジョブによってロードされた行の総数。

## `starrocks_fe_safe_mode`

- 単位: -
- タイプ: 瞬間
- 説明: セーフモードが有効になっているかどうかを示します。有効な値: `0` (無効) および `1` (有効)。セーフモードが有効な場合、クラスターはロードリクエストを受け入れなくなります。

## `starrocks_fe_scheduled_pending_tablet_num`

- 単位: カウント
- タイプ: 瞬間
- 説明: FEによってスケジュールされた、BALANCEタイプとREPAIRタイプの両方を含む、保留状態のクローンタスクの数。

## `starrocks_fe_scheduled_running_tablet_num`

- 単位: カウント
- タイプ: 瞬間
- 説明: FEによってスケジュールされた、BALANCEタイプとREPAIRタイプの両方を含む、実行状態のクローンタスクの数。

## `starrocks_fe_slow_lock_held_time_ms`

- 単位: ミリ秒
- タイプ: サマリー
- 説明: スローロックが検出された際のロック保持時間 (ミリ秒単位) を追跡するヒストグラム。このメトリックは、ロック待機時間が `slow_lock_threshold_ms` 設定パラメータを超えたときに更新されます。スローロックイベントが検出された際、すべてのロック所有者の中で最大のロック保持時間を追跡します。各メトリックには、分位値 (0.75, 0.95, 0.98, 0.99, 0.999)、`_sum`、および `_count` の出力が含まれます。注: このメトリックは、待機時間がしきい値を超えると更新されますが、所有者が操作を完了してロックを解放するまで保持時間が増加し続ける可能性があるため、高い競合下での正確なロック保持時間を反映しない場合があります。ただし、デッドロックが発生した場合でもこのメトリックは更新されます。

## `starrocks_fe_slow_lock_wait_time_ms`

- 単位: ミリ秒
- タイプ: サマリー
- 説明: スローロックが検出された際のロック待機時間 (ミリ秒単位) を追跡するヒストグラム。このメトリックは、ロック待機時間が `slow_lock_threshold_ms` 設定パラメータを超えたときに更新されます。ロック競合シナリオにおいて、スレッドがロックを取得するためにどれだけ長く待機するかを正確に追跡します。各メトリックには、分位値 (0.75, 0.95, 0.98, 0.99, 0.999)、`_sum`、および `_count` の出力が含まれます。このメトリックは正確な待機時間測定を提供します。注: このメトリックはデッドロックが発生した場合には更新できないため、デッドロック状況の検出には使用できません。

## `starrocks_fe_sql_block_hit_count`

- 単位: カウント
- 説明: ブラックリストに登録されたSQLがインターセプトされた回数。

## `starrocks_fe_sync_stats_load_budget_exhausted_total`

- 単位: カウント
- タイプ: 累積
- ラベル: なし
- 説明: スコープ付きの同期統計情報待機が、クエリ単位の統計情報待機予算を使い切ったため継続できなかった回数、または残り予算のタイムアウトに達した回数の合計。クエリ単位の予算スコープなしで実行される単発の待機は、このメトリックには含まれません。

## `starrocks_fe_starmgr_meta_sync_registered_shard_kept_total`

- 単位: カウント
- タイプ: 累積
- 説明: 共有データモード専用。StarMgr のメタデータ同期で、未使用に見えるものの、タブレットが FE に登録されたままのため保持されたシャードの数。シャードグループにこのようなシャードが 1 つでもある場合、その同期ではグループ内のシャードは削除されません。タブレットが登録されているシャードのみをカウントし、同じシャードも同期で保持されるたびに再度カウントします。通常の値は `0` です。増加し続ける場合は、FE ログで `Skip deleting` を確認してください。

## `starrocks_fe_statistics_cache_entries`

- 単位: カウント
- タイプ: ゲージ
- ラベル: `cache` — 統計情報キャッシュの名前: `table_stats`、`column_stats`、`partition_stats`、`connector_table_stats`、`histogram_stats`、`connector_histogram_stats`、または `multi_column_stats`。
- 説明: 対象の統計情報キャッシュ（Caffeine ベース）に現在保持されているおおよそのエントリ数。キャッシュごとの最大値は FE 設定 `statistic_cache_columns` で制御されます。FE 設定 `enable_statistic_cache_metrics` が `true` に設定されている場合にのみ登録・公開されます。

## `starrocks_fe_statistics_cache_eviction_count`

- 単位: カウント
- タイプ: 累積
- ラベル: `cache` — 取り得る値は `starrocks_fe_statistics_cache_entries` を参照してください。
- 説明: 対象の統計情報キャッシュから（サイズまたは有効期限により）退避されたエントリの累積数。キャッシュサイズに対してこの値が継続的に増加する場合は、`statistic_cache_columns` の引き上げを検討してください。FE 設定 `enable_statistic_cache_metrics` が `true` に設定されている場合にのみ登録・公開されます。

## `starrocks_fe_statistics_cache_hit_count`

- 単位: カウント
- タイプ: 累積
- ラベル: `cache` — 取り得る値は `starrocks_fe_statistics_cache_entries` を参照してください。
- 説明: 統計情報キャッシュから提供されたルックアップの累積数。`starrocks_fe_statistics_cache_miss_count` と合わせてキャッシュヒット率を算出できます。FE 設定 `enable_statistic_cache_metrics` が `true` に設定されている場合にのみ登録・公開されます。

## `starrocks_fe_statistics_cache_load_failure_count`

- 単位: カウント
- タイプ: 累積
- ラベル: `cache` — 取り得る値は `starrocks_fe_statistics_cache_entries` を参照してください。
- 説明: Caffeine ローダーが例外で完了したため失敗した統計情報キャッシュロードの累積数。欠落している統計情報行は空の結果としてキャッシュされ、ロード失敗ではなくロード成功としてカウントされます。値が 0 以外で増加し続ける場合、統計情報テーブルの読み取りでエラーが発生していることを示します。FE 設定 `enable_statistic_cache_metrics` が `true` に設定されている場合にのみ登録・公開されます。

## `starrocks_fe_statistics_cache_load_success_count`

- 単位: カウント
- タイプ: 累積
- ラベル: `cache` — 取り得る値は `starrocks_fe_statistics_cache_entries` を参照してください。
- 説明: 成功した統計情報キャッシュのロードの累積数。FE 設定 `enable_statistic_cache_metrics` が `true` に設定されている場合にのみ登録・公開されます。

## `starrocks_fe_statistics_cache_miss_count`

- 単位: カウント
- タイプ: 累積
- ラベル: `cache` — 取り得る値は `starrocks_fe_statistics_cache_entries` を参照してください。
- 説明: キャッシュに見つからずロードをトリガーした統計情報キャッシュのルックアップの累積数。FE 設定 `enable_statistic_cache_metrics` が `true` に設定されている場合にのみ登録・公開されます。

## `starrocks_fe_tablet_pre_split_eligibility_skipped`

- 単位: カウント
- タイプ: 累積
- ラベル: `reason`。スキップの理由で、値は下の表のとおりです。表中のサンプリング対象列とは、ターゲットテーブルのパーティション列とソートキー列を指します。
- 説明: サンプリングベースのタブレット事前分割が、サンプラーの失敗以外の理由でスキップされた回数を、理由別に集計した累計値。ほとんどの理由はサンプラーの起動前に記録されますが、パーティション単位の理由と `input_too_small` はサンプリング後にも記録されることがあります。運用者はこのカウンタを参照することで「事前分割が実行されていない」原因を、どの eligibility 分岐に起因するか一目で判別できます。マルチパーティション経路では、grouper とパーティション単位の再解決から出るパーティション単位のスキップ理由も同じカウンタで記録します。導出ティアのスキップも `tablet_pre_split_sampler_failed` ではなく本カウンタに記録されます：導出ティアはデータを一切読まないためサンプラーが起動することはなく、`derivation_failed` も同様です。サンプラーが起動した後で読み取れないと判明した Broker Load のソースも、`unsupported_load_source` として本カウンタに記録されます。

どの取り込みでも記録されうる値：

| `reason` | 記録される条件 |
| --- | --- |
| `disabled_by_config` | 取り込み種別に対応する FE パラメータ `enable_tablet_pre_split_for_*` が無効。 |
| `disabled_by_session` | セッションで `enable_tablet_pre_split` が `false` に設定されている。 |
| `not_range_distribution` | ターゲットテーブルが Range 分散ではない。 |
| `table_not_normal` | ターゲットテーブルが NORMAL 状態ではない（ALTER 実行中など）。 |
| `unsupported_sort_key` | 可視 index にソートキーがない、またはソートキーにスカラー型でない列がある。 |
| `has_materialized_view_or_rollup` | 可視のロールアップまたは同期マテリアライズドビューをベースインデックスと一緒に分割できない（タブレットが 1 つではない、またはソートキーが空かスカラー型でない列を含む）。 |
| `metadata_not_resolved` | パーティションまたはそのベースインデックスが見つからない。通常は取り込み中に ALTER が実行されたため。 |
| `multiple_base_index_tablets` | パーティションのベースインデックスに既に複数のタブレットがある。同じパーティションへの再取り込みでよく起きる。 |
| `partition_not_empty` | パーティションに既にデータがある。 |
| `source_missing_sampled_column` | サンプリング対象列に対応するソース列またはリテラルが取り込みにない（`FILES()` のファイルにその列がない、INSERT のターゲット列リストが省略している、Broker Load がデフォルト値のない NOT NULL 列を取り込まないなど）。 |
| `unsupported_sampled_projection` | サンプリング対象列が、サンプラーで再現できない式（`from_unixtime(ts)` や NULL など）、型のプッシュダウンで別の列の型として読み取られる `FILES()` の列、または名前にバッククォートを含むソース列から供給される。Broker Load では次の場合にも記録される：サンプリング対象列を `SET` 式が計算する、または読み取る、あるサンプリング対象列をある `data_desc` は取り込み、別の `data_desc` はデフォルト値で埋める、サンプリング対象列を取り込まず、かつ取り込みが部分更新である、またはその列が自動インクリメント列である、`now()` などの式をデフォルト値に持つ、デフォルト値のない NULL 許容のパーティション列である。 |
| `unsupported_generated_column` | サンプリング対象列が、サンプラーで値を計算できない生成列。列名と具体的な理由は FE ログに記録される。 |
| `unsupported_source_shape` | INSERT の事前分割が有効（セッション変数 `enable_tablet_pre_split` が有効で、FE パラメータ `enable_tablet_pre_split_for_insert_from_files` と `enable_tablet_pre_split_for_insert_from_table` の少なくとも一方が有効）でターゲットテーブルも条件を満たすが、サンプラーが INSERT のクエリを読み取れない。非パーティションテーブルまたは手動 Range パーティションのテーブルへの通常の INSERT では、書き込み先となり得るパーティションのうち少なくとも 1 つにデータがなく、タブレットが 1 つであることも条件となる。非パーティションテーブルへの INSERT OVERWRITE では、その一時パーティションがこの条件を満たす必要がある。満たさない場合は、ここではなく該当するパーティションの理由（`partition_not_empty` など）として記録される。事前分割がもともと対象としない文は記録されない：手動 List パーティションのテーブルや、式に対して手動で Range パーティションを作成したテーブルへの INSERT、非パーティションテーブルでパーティションを指定した通常の INSERT、ターゲット列リストが生成列ではないソートキー列を省略している INSERT。サンプラーが読み取れるのは `FILES()` または 1 つのテーブルを直接読む単純な単一の SELECT だけで、UNION、JOIN、CTE、FROM 句のサブクエリ、DISTINCT、GROUP BY、HAVING、ORDER BY、LIMIT などを含むクエリや、全体を括弧で囲んだクエリはここに記録される。マテリアライズドビューのリフレッシュで実行される INSERT OVERWRITE も同じ規則で記録される（増分マテリアライズドビューを除く）。`INSERT ... VALUES`、FROM のない SELECT、およびこれらだけで構成されたサブクエリや集合演算（UNION ALL など）は記録されない。FROM 句で CTE を読むクエリは、CTE の行がすべてこうした行であっても記録される。 |
| `unsupported_load_filter` | Broker Load の `WHERE` 句を、サンプリング時に取り込みと同じように評価できない（`SET` で計算される列やデフォルト値で埋められる列を参照している、`SET` 式も読み取る列を参照している、DATE・DATETIME・バイナリのリテラル（`DATE '2026-01-01'` など）を含む、サンプリング時に別の型として読み戻される型（DECIMALV2 など）への `CAST` を含む、`enable_large_in_predicate` が有効なとき `IN` リストの値の数が、取り込みを投入したセッションまたは内部のサンプリングクエリの `large_in_predicate_threshold` に達する（サンプリングクエリはグローバル値を使い、warehouse または `root` ユーザーに別の設定があればそれに従う）、いずれかの `data_desc` の `WHERE` 句が BOOLEAN 式ではない、結果が現在時刻やセッション設定に依存する（`current_date()` や `upper()` の呼び出し、TIME 値の日付への変換、`=`、`!=`、`IN` による文字列と数値の比較、文字列と DECIMAL または浮動小数点値の比較、DECIMAL 値の算術演算、STRUCT 値の読み取り）など）。 |
| `unsupported_load_source` | サンプラーが Broker Load のソースを取り込みと同じように読み取れない。サンプリング開始前に記録されるケース：同じテーブルにパーティションを指定しない `data_desc` と指定する `data_desc` が混在する。`data_tier` がサンプリングクエリを準備するときに記録されるケース：Broker 経由でファイルを読み取る、`data_desc` に `FORMAT AS` がない、形式が Parquet・ORC・CSV 以外である、ファイルの拡張子により宣言と異なる形式で読み取られる、各 `data_desc` の形式・`COLUMNS FROM PATH`・CSV オプションが一致しない、またはサンプリングで読み取る Parquet・ORC 列の大文字・小文字の表記が `data_desc` ごとに異なる、`COLUMNS FROM PATH` の列名にカンマが含まれる、または先頭か末尾に空白がある、ファイルパスを `FILES()` にそのまま渡せない（カンマ、`*`、`?` を含むなど）、`WITH BROKER` のプロパティに、`FILES()` が読み取るファイル・行・列を決めるために使うオプションと同じ名前（大文字・小文字を問わない。`path`、`format`、`list_files_only` など）のものがある、または大文字・小文字だけが異なる名前のプロパティが二つある、ソートキー列または生成列のソートキーが参照する列をファイルパスから取り、かつ一部のファイルだけをサンプリングする（各パーティションが値を 1 つだけ列挙するリストパーティション化されたテーブルのパーティション列は除く）、あるサンプリングクエリが読み取るソートキー列とパーティション列がすべてファイルパスから取る値かデフォルト値で、ファイルから読み取る列が一つもない（`WHERE` 句だけが読み取る列は数えない）、取り込みがファイルから読み取る列の名前にバッククォートが含まれる、サンプリングで使う列の型（DECIMALV2 など）が SQL の表記から読み戻すと別の型になる。`data_tier` は、`meta_tier` が Parquet・ORC の row-group 統計からサンプリングできない取り込み（`WHERE` 句がある、Broker 経由で読み取る、ソートキー列をファイルパスまたはデフォルト値から取るなど）にのみ使われ、`meta_tier` でサンプリングされる取り込みではこれらの理由は記録されない。 |
| `input_too_small` | 推定データ量がしきい値を下回る。しきい値は `tablet_reshard_min_split_size` と事前分割の目標タブレットサイズ（`tablet_pre_split_target_size` を参照）のうち小さい方の 2 倍。この場合は事前分割を行わず、取り込みはそのまま続行される。まずサンプリング前に、取り込み全体の推定データ量で判定する。非パーティションテーブルでは、data tier がサンプリングした後にベースインデックスの推定データ量でもう一度判定する。パーティションテーブルでは対象パーティションごとの推定データ量で判定し（文でパーティションを明示した場合も同様）、しきい値を下回るパーティションだけ事前分割を行わない。推定データ量 0 はサイズ不明を意味し、しきい値を下回るとは判定しない。`INSERT INTO ... SELECT` が内部テーブルを読み取る場合、そのテーブルのサイズ統計に最新の取り込みがまだ反映されていなければ、しきい値による判定は行わない。分割点を導出するマテリアライズドビューのリフレッシュは判定の対象外。 |

1 回の取り込みで複数のパーティションに書き込む場合に、パーティション単位で記録される値：

| `reason` | 記録される条件 |
| --- | --- |
| `unsupported_partition_column_type` | パーティション列の型をサンプリングできない（STRUCT、ARRAY など）。 |
| `invalid_partition_value` | サンプリングしたパーティション値から有効なパーティションを作れない（NOT NULL 列の NULL、パースできない日付など）。 |
| `grouper_empty` | パーティションごとにグループ化する際、すべてのサンプル行が破棄された。 |
| `no_matching_partition` | 手動 Range パーティションのテーブルで、サンプリングした値が取り込みの書き込み先となるどのレンジにも含まれない。その値は破棄され、新しいパーティションは作成されない。 |
| `stale_catalog_state` | サンプリング後、事前分割の前にパーティションが消えた（並行する DROP や REPLACE など）。 |
| `partition_not_eligible_post_create` | 事前作成後にパーティションが条件を満たさなくなった。通常は既にデータがあるか、複数のタブレットを持つため。 |

導出ティアで記録される値。導出ティアは Range 分散の増分マテリアライズドビューのリフレッシュで使われ、分割点をサンプリングではなく導出で求めます：

| `reason` | 記録される条件 |
| --- | --- |
| `materialized_view_target` | ビューが増分マテリアライズドビューで、導出ティアがそのキーを決められない（可視インデックスが複数ある、ソートキーが隠し row-id 列だけではない、row id がフィンガープリントではなくキー値を順に符号化したものである）。マテリアライズドビューへの取り込みが、そのビュー自身のリフレッシュでない場合にも記録される。 |
| `row_id_span_too_small` | 推定出力が小さすぎて、row-id の範囲を均等に分割できない。または、リフレッシュが上書きする各パーティションで、`tablet_reshard_min_split_size` のサイズのタブレット 2 つ分に満たない。複数のパーティションを上書きするリフレッシュで、推定出力に必要なタブレット数がパーティション数以下の場合にも記録される。 |
| `estimate_unavailable` | 利用できる出力サイズの見積もりがなく、タブレット数を決められない。テーブル統計のない External Catalog のテーブルからの INSERT でも記録される。 |
| `multiple_temporary_partitions` | Row ID がストレージエンジンによって生成されるビューに対して、リフレッシュが複数の置き換えパーティションに書き込む。各パーティションの Row ID は値の範囲のごく一部に収まるため、分割するとほとんどのタブレットが空になる。機能を有効にしてもこれは変わらない。 |
| `derivation_failed` | 分割点の導出に失敗した、または導出した分割点が検証に通らなかった。 |
| `stale_catalog_state` | 分割点を導出してからジョブを構築するまでの間に、マテリアライズドビューの可視 index が変化した。 |
| `submit_failed` | 導出した分割点から、受理される reshard ジョブを作れなかった。 |

## `starrocks_fe_tablet_pre_split_sampler_invocations`

- 単位: カウント
- タイプ: 累積
- 説明: サンプリングベースのタブレット事前分割が駆動したサンプラー起動の累計回数。eligibility を通過した呼び出しごとに、本番サンプラーパイプラインがサンプル取得を開始した時点でインクリメントされます。

## `starrocks_fe_tablet_pre_split_sampler_failed`

- 単位: カウント
- タイプ: 累積
- ラベル: `reason` — eligibility 通過後の失敗カテゴリ（小文字化された `SkipReason`）。`sample_failed`（サンプラー実行が例外）、`timeout_pre_submit`（サンプリング + プランニング + 構築フェーズが `tablet_pre_split_pre_submit_timeout_seconds` を超過）、`submit_failed`（`TabletReshardJobMgr` が受理を拒否 — サンプリングティアのみ。導出ティアでの同じ拒否は、サンプラーが起動していないため `tablet_pre_split_eligibility_skipped` に記録されます）、`pre_create_failed`（マルチパーティション経路：ターゲットパーティションの事前作成中に `LocalMetastore.addPartitions` が例外を送出 — その 1 パーティションは結合提出から外され、BE ランタイムの自動パーティション作成にフォールバックします。同じ取り込みの他のパーティションは継続し、`tablet_pre_split_sampler_failed{reason=pre_create_failed}` にも同時に記録されます）のいずれか。
- 説明: サンプラーが起動したものの、受理された reshard ジョブを生成できなかった回数を、理由別に集計した累計値。`tablet_pre_split_eligibility_skipped`（サンプラーの失敗以外の理由によるスキップ。サンプリング前、サンプリング後、導出ティアのいずれでも記録される）や `tablet_pre_split_tier_used`（成功したティアを記録）とは別物です。meta-tier → data-tier のフォールバック自体は失敗ではなく、`tablet_pre_split_tier_used{tier=data_tier}` で追跡されます。

## `starrocks_fe_tablet_pre_split_tier_used`

- 単位: カウント
- タイプ: 累積
- ラベル: `tier` — `meta_tier`（Parquet/ORC の row-group 統計から境界を計算。行データは読まない）、`data_tier`（FILES サブクエリで実際に取得した行サンプルから境界を計算。data-tier の直接起動と meta-tier → data-tier のフォールバックの両方を含む）、または `derived_tier`（ソートキー自身の値域について分かっていることから境界を計算。ファイル統計も行サンプルも使わず、何も読み取らない。ソートキーが隠し row-id 列で、その値の分布がデータではなく id の生成方法から決まる場合に使われる）。
- 説明: サンプリングベースのタブレット事前分割について、境界を生成したティア別の起動回数。

## `starrocks_fe_tablet_pre_split_boundaries_planned`

- 単位: カウント
- タイプ: ヒストグラム
- 説明: 1 回の起動でプランナーが生成した境界タプルの数。`effectiveTabletCount - 1` に等しい（K タブレットへの分割には K-1 個のカットポイントが必要）。

## `starrocks_fe_tablet_pre_split_partitions_total`

- 単位: カウント
- タイプ: 累積
- 説明: マルチパーティション経路（P2-a）のカウンタ。サンプリングベースのタブレット事前分割コーディネーターが集計した予測ターゲットパーティション数の合計 — grouper を通過した `PartitionSamples` エントリごとに 1 ずつインクリメント。`tablet_pre_split_partitions_capped` と `tablet_pre_split_pre_create{result=...}` 系統と合わせると、1 回のマルチパーティション起動が実際に何パーティションを扱ったかを把握できます。単一パーティション経路では 0 のままです。

## `starrocks_fe_tablet_pre_split_partitions_capped`

- 単位: カウント
- タイプ: 累積
- 説明: マルチパーティション経路のカウンタ。1 回の取り込みあたりのパーティション数が `tablet_pre_split_max_partitions_per_load` を超えたために事前分割されなかったパーティション数。サンプリングによる取り込みでは、grouper はデータ量の多い予測パーティション（data tier が一部のファイルだけをサンプリングし、かつパーティション値がファイルパスから取られる場合はバイト数、それ以外はサンプル数で判断）を残し、少ないものを切り捨てます。破棄されたパーティションは BE ランタイムの自動パーティション作成にフォールバックし、事前分割は行われません。Row ID がリフレッシュクエリで計算されるフィンガープリントである増分マテリアライズドビューのリフレッシュでは、条件を満たすパーティションのうちパーティション名の順で上限を超えたものがカウントされます。これらは作成済みで、1 つのタブレットのままです。継続的に非ゼロの場合は上限が効いているサインなので、`tablet_pre_split_max_partitions_per_load` を引き上げるか、取り込みのパーティション基数を下げることを検討してください。

## `starrocks_fe_tablet_pre_split_pre_create`

- 単位: カウント
- タイプ: 累積
- ラベル: `result` — `succeeded`（`LocalMetastore.addPartitions` が正常終了 — パーティションが作成された、または黙って重複排除された）、`failed`（`addPartitions` が例外を送出。例：並行 ALTER、journal 書き込み失敗。該当パーティションは BE ランタイムの自動パーティション作成にフォールバックし、同時に `tablet_pre_split_sampler_failed{reason=pre_create_failed}` にも記録される）、`already_exists`（事前作成時にカタログ内にパーティションが既に存在する — 並行ローダー競合。コーディネーターは既存パーティションを再利用する）。
- 説明: マルチパーティション経路（P2-a）のカウンタ。コーディネーターが `LocalMetastore.addPartitions` 経由で発行したパーティション事前作成試行回数を、結果別に集計した累計値。試行総数 = 3 つのラベルの合計。単一パーティション経路では 0 のままです。

## `starrocks_fe_tablet_pre_split_pre_submit_wait_ms`

- 単位: ミリ秒
- タイプ: ヒストグラム
- 説明: サンプリングベースのタブレット事前分割の提出前フェーズ（サンプリング + プランニング + reshard ジョブの構築）に費やした壁時計時間。`tablet_pre_split_pre_submit_timeout_seconds` で上限が設定されます。

## `starrocks_fe_tablet_pre_split_post_submit_wait_ms`

- 単位: ミリ秒
- タイプ: ヒストグラム
- 説明: 受理されたサンプリングベースのタブレット事前分割 reshard ジョブをコーディネーターが待機した壁時計時間で、待機の結果を問わず記録されます。Broker Load と動的上書きとして実行される `INSERT OVERWRITE` はジョブの新しいタブレットレイアウトが導入されるまでのみ待機し、その他の取り込みは `FINISHED` まで待機します。すべての本番取り込み種別で更新されます — INSERT-from-FILES と INSERT-from-table（いずれも `InsertPreSplitHook` 経由、`StmtExecutor` で `StatementPlanner.plan` が取り込みトランザクションを開く前に呼ばれる）、Broker Load（`BrokerLoadPreSplitHook` 経由、`BrokerLoadJob.createLoadingTask` で `beginTxn` が `T_load` を開く前に呼ばれる）、および Range 分散の増分マテリアライズドビューのリフレッシュ（`InsertPreSplitHook` 経由、上書きの置き換えパーティションに対して）で、いずれも共有の `PreSplitFlow` を通じて同期待機します。テスト用の `runPreSplit` 同期待機ラッパーでも更新されます。待機が成功した場合、トリガーとなった取り込み自身が分割後のタブレットレイアウトに対してプランされます。

## `starrocks_fe_tablet_pre_split_post_submit_hard_cap`

- 単位: カウント
- タイプ: 累積
- 説明: サンプリングベースのタブレット事前分割で post-submit ハードキャップが発火した累計回数。受理された reshard ジョブが `tablet_pre_split_post_submit_wait_seconds` 以内に取り込みの待機対象（`FINISHED`、Broker Load と動的上書きとして実行される `INSERT OVERWRITE` では新しいタブレットレイアウトの導入）に到達しなかったときにインクリメントされます。すべての本番取り込み種別でタイムアウト時に発火します — INSERT-from-FILES、INSERT-from-table、Broker Load、および Range 分散の増分マテリアライズドビューのリフレッシュ（いずれも共有の `PreSplitFlow` を通じて同期待機）。テスト用の `runPreSplit` 同期待機ラッパーでも発火します。取り込みはこのとき**中止せずに継続実行**し、その時点で可視のタブレットレイアウトに対してプランされます（デーモンがまだ遷移していなければ元の単一タブレットレイアウト、待機放棄後にデーモンがレースで完了した場合は部分的／完全に分割後のレイアウト）。取り込み自体は中止されないため、`tablet_pre_split_load_abort` はインクリメントされません。

  この待機がタイムアウトすると、取り込みはその時点で可視のタブレットレイアウトを使用するため、書き込みの並列度が下がることがあります。置き換え用のデータが可視になると、`INSERT OVERWRITE` と増分マテリアライズドビューのリフレッシュは、reshard ジョブの進行中にパーティションを置き換えられます。

## `starrocks_fe_tablet_pre_split_load_abort`

- 単位: カウント
- タイプ: 累積
- 説明: サンプリングベースのタブレット事前分割が、受理された reshard ジョブの `FINISHED` 到達を期限内に確認できなかったために中止された取り込みトランザクションの累計回数。`tablet_pre_split_post_submit_hard_cap` の兄弟カウンタ。本番の取り込み経路は post-submit タイムアウト時に取り込みを中止せず、その時点で可視のレイアウトに対して継続実行するため、このカウンタは現状の本番環境では 0 のままです。厳格な `runPreSplit` ラッパー（テスト、または将来「タイムアウト＝中止」を選択する呼び出し元）を使った場合にのみ発火します。

## `starrocks_fe_tablet_reshard_job_total`

- 単位: カウント
- タイプ: 累積
- ラベル: `type`（`split` または `merge`）
- 説明: `TabletReshardJobMgr` が受理したタブレット reshard ジョブの累計数。ジョブがキューに入り journal に書き込まれた時点でインクリメントされます。自動 reshard（タブレットの分割とマージ）と、サンプリングベースのタブレット事前分割が提出したジョブの両方を含みます。状態別のジョブ数は、`job="tablet_reshard"`、`type`、`state` のラベルを持つ汎用の `job` ゲージからも取得できます。このカウンタをインクリメントするのは Leader FE のみで、フォロワーでは 0 のままです。また FE の再起動やリーダー切り替え後は 0 から再開します。

## `starrocks_fe_tablet_reshard_job_finished`

- 単位: カウント
- タイプ: 累積
- ラベル: `type`（`split` または `merge`）
- 説明: `FINISHED` に到達したタブレット reshard ジョブの累計数。`tablet_reshard_job_total` と比較することで、受理されたジョブのうちどれだけが完了したかが分かります。このカウンタをインクリメントするのは Leader FE のみです。

## `starrocks_fe_tablet_reshard_job_aborted`

- 単位: カウント
- タイプ: 累積
- ラベル: `type`（`split` または `merge`）
- 説明: `ABORTED` で終了したタブレット reshard ジョブの累計数。ジョブが中止できるのはトランザクションのコミット前だけです。コミット後はロールバック経路がないため、それ以降の失敗は中止ではなく再試行され、ここには計上されません。そのケースは `tablet_reshard_publish_failed` で検出してください。このカウンタをインクリメントするのは Leader FE のみです。

## `starrocks_fe_tablet_reshard_publish_failed`

- 単位: カウント
- タイプ: 累積
- 説明: 失敗して再試行される reshard publish 試行の累計数。試行ごとに 1 ずつインクリメントされます。reshard のトランザクションは publish 時点で既にコミット済みなので、publish が失敗すると成功するまで指数バックオフ（1 秒から倍増、上限 30 秒）で再試行されます。ジョブは `RUNNING` のままで中止されないため、ジョブが詰まっている間も `tablet_reshard_job_aborted` は平坦なままです。したがってアラートはこのカウンタを対象にしてください。30 秒の上限に達した後も、失敗し続けるパーティションは 1 分あたり約 2 回このカウンタを動かすため、`increase(starrocks_fe_tablet_reshard_publish_failed[5m]) > 0` で最初の失敗から 1 分程度で詰まりを検出できます。各失敗の理由は `information_schema.tablet_reshard_jobs` の `ERROR_MESSAGE` 列と `fe.warn.log` に記録されます。このカウンタをインクリメントするのは Leader FE のみです。

## `starrocks_fe_tablet_reshard_parallel_tablets`

- 単位: カウント
- タイプ: 瞬間
- 説明: 未完了のすべての reshard ジョブにおいて現在 reshard 中のタブレット数、すなわちリアルタイムの reshard 並列度。Leader 以外の FE ノードは `0` を報告します。

## `starrocks_fe_tablet_max_compaction_score`

- 単位: カウント
- タイプ: 瞬間
- 説明: 各BEノードにおける最高のコンパクションスコアを示します。これは `tablet_base_max_compaction_score` と `tablet_cumulative_max_compaction_score` のうち大きい方の値です。主キーテーブルのコンパクションスコア (`tablet_update_max_compaction_score`) は含まれません。

## `starrocks_fe_tablet_num`

- 単位: カウント
- タイプ: 瞬間的
- 説明: 各BEノード上のタブレット数を示します。

## `starrocks_fe_txn_max_committed_pending_publish_ms`

- 単位: ms
- タイプ: 瞬間的
- 説明: 現在 `COMMITTED` 状態にあり `VISIBLE` への発行を待っているトランザクションのうち、最も長く滞留しているものの待機時間（ミリ秒）。つまり、コミット済みでまだ発行されていない最も古いトランザクションの経過時間です。トランザクション完了後に記録される概要（summary）メトリックである `starrocks_fe_txn_publish_*` とは異なり、これは現在の最悪ケースの待機時間をリアルタイムに示すゲージ（gauge）です。この値は `db` ラベルによってデータベースごとに、かつ Leader FE ノード（`is_leader="true"`）のみが報告します。発行待ちのコミット済みトランザクションがない場合は `0` を返します。値が高い、または継続的に増加している場合、バージョンの発行が停止しているか、コミットに遅れていることを示します。

## `starrocks_fe_txn_publish_ack_latency_ms`

- 単位: ms
- タイプ: 概要
- 説明: トランザクションが`VISIBLE`としてマークされたときの、`ready-to-finish`時間から最終的な`finish`時間までの最終確認レイテンシ。このメトリックには、トランザクションが完了準備ができた後の最終確認ステップが含まれます。

## `starrocks_fe_txn_publish_can_finish_latency_ms`

- 単位: ms
- タイプ: 概要
- 説明: `publish`タスクの完了から`canTxnFinish()`が最初にtrueを返す瞬間までのレイテンシで、`publish version finish`時間から`ready-to-finish`時間までで測定されます。

## `starrocks_fe_txn_publish_execute_latency_ms`

- 単位: ms
- タイプ: 概要
- 説明: `publish`タスクのアクティブな実行時間で、タスクが選択されてから完了するまでです。このメトリックは、トランザクションの変更を可視化するために実際に費やされた時間を表します。

## `starrocks_fe_txn_publish_latency_ms`

- 単位: ms
- タイプ: 概要
- 説明: `publish`フェーズのレイテンシで、`commit`時間から`finish`時間までです。これは、コミットされたトランザクションがクエリに対して可視になるまでの期間です。`schedule`、`execute`、`can_finish`、および`ack`のサブフェーズの合計です。

## `starrocks_fe_txn_publish_schedule_latency_ms`

- 単位: ms
- タイプ: 概要
- 説明: トランザクションがコミットされてから公開されるのを待つ時間で、`commit`時間から公開タスクが選択されるまで測定されます。このメトリックは、`publish`パイプラインにおけるスケジューリング遅延またはキューイング時間を反映します。

## `starrocks_fe_txn_total_latency_ms`

- 単位: ms
- タイプ: 概要
- 説明: トランザクションが完了するまでの合計レイテンシで、`prepare`時間から`finish`時間まで測定されます。このメトリックは、トランザクションの完全なエンドツーエンドの期間を表します。

## `starrocks_fe_txn_write_latency_ms`

- 単位: ms
- タイプ: 概要
- 説明: トランザクションの`write`フェーズのレイテンシで、`prepare`時間から`commit`時間までです。このメトリックは、トランザクションが公開準備が整う前のデータ書き込みおよび準備段階のパフォーマンスを分離します。

## `starrocks_fe_unfinished_backup_job`

- 単位: カウント
- タイプ: 瞬間的
- 説明: 特定のウェアハウスで実行中のBACKUPタスクの数を示します。共有なしクラスターの場合、この項目はデフォルトのウェアハウスのみを監視します。共有データクラスターの場合、この値は常に`0`です。

## `starrocks_fe_unfinished_query`

- 単位: カウント
- タイプ: 瞬間的
- 説明: 特定のウェアハウスで現在実行中のクエリの数を示します。共有なしクラスターの場合、この項目はデフォルトのウェアハウスのみを監視します。

## `starrocks_fe_unfinished_restore_job`

- 単位: カウント
- タイプ: 瞬間的
- 説明: 特定のウェアハウスで実行中のRESTOREタスクの数を示します。共有なしクラスターの場合、この項目はデフォルトのウェアハウスのみを監視します。共有データクラスターの場合、この値は常に`0`です。

## `storage_page_cache_mem_bytes`

- 単位: バイト
- 説明: ストレージページキャッシュによって使用されるメモリ。

## `stream_load`

- 単位: -
- 説明: ロードされた行の合計と受信バイト数。

## `stream_load_pipe_count`

- 単位: カウント
- 説明: 現在実行中のストリームロードタスクの数。

## `streaming_load_bytes`

- 単位: バイト
- 説明: ストリームロードによってロードされた合計バイト数。

## `streaming_load_current_processing`

- 単位: カウント
- 説明: 現在実行中のStream Loadタスクの数。

## `streaming_load_duration_ms`

- 単位: ms
- 説明: Stream Loadに費やされた合計時間。

## `streaming_load_requests_total`

- 単位: カウント
- 説明: Stream Loadリクエストの合計数。

##### SPLIT
