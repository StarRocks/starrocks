---
sidebar_position: 10
displayed_sidebar: docs
description: "BE 設定パラメーター：ログ、サーバー設定、メタデータ管理に関連する設定項目。"
sidebar_label: "ログ、サーバー、およびメタデータ"
products: [oss, enterprise, cloud, anywhere]
---

import BEConfigMethod from '../../../_assets/commonMarkdown/BE_config_method.mdx'

import CNConfigMethod from '../../../_assets/commonMarkdown/CN_config_method.mdx'

import PostBEConfig from '../../../_assets/commonMarkdown/BE_dynamic_note.mdx'

import StaticBEConfigNote from '../../../_assets/commonMarkdown/StaticBE_config_note.mdx'

# BE 設定 - ログ、サーバー、およびメタデータ

<BEConfigMethod />

<CNConfigMethod />

## BE の設定項目を表示する

次のコマンドを使用して BE の設定項目を表示できます。

```SQL
SELECT * FROM information_schema.be_configs [WHERE NAME LIKE "%<name_pattern>%"]
```

## BE パラメータを設定する

<PostBEConfig />

<StaticBEConfigNote />

---

このトピックでは、以下の種類のBE構成について紹介します：
- [ログ](#ログ)
- [サーバー](#サーバー)
- [メタデータとクラスター管理](#メタデータとクラスター管理)

## ログ

### diagnose_stack_trace_interval_ms

- デフォルト: 1800000 (30 minutes)
- タイプ: long
- 単位: Milliseconds
- 変更可能: Yes
- 説明: DiagnoseDaemon が `STACK_TRACE` リクエストに対して行う連続したスタックトレース診断の最小時間間隔を制御します。診断リクエストが到着したとき、最後の収集が `diagnose_stack_trace_interval_ms` ミリ秒未満であれば、デーモンはスタックトレースの収集およびログ出力をスキップします。頻繁なスタックダンプによる CPU 負荷やログ量を減らすためにこの値を大きくし、短期間の問題をデバッグするためにより頻繁なトレースを取得したい場合（例えば TabletsChannel::add_chunk が長時間ブロックするロードのフェイルポイントシミュレーションなど）には値を小さくしてください。
- 導入バージョン: v3.5.0

### lake_compact_slow_log_ms

- デフォルト: 5000
- タイプ: Int
- 単位: Milliseconds
- 変更可能: はい
- 説明: Lake Compaction の詳細な Profile スローログを出力するための実行時間しきい値です。通常の Compaction Attempt または並列 Compaction Subtask の完了後、その Attempt または Subtask の実行時間がこの値以上の場合にのみ、StarRocks はタスク識別子、ステータス、完全な JSON Profile を含む INFO ログを出力します。`0` に設定すると、完了したすべての Attempt または Subtask が記録されます。INFO ログの量を減らすには、この値を大きくします。
- 導入バージョン: v4.2.0

### log_buffer_level

- デフォルト: 空の文字列
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: ログをフラッシュするための戦略。デフォルト値は、ログがメモリにバッファリングされることを示します。有効な値は `-1` と `0` です。`-1` は、ログがメモリにバッファリングされないことを示します。
- 導入バージョン: -

### sys_log_dir

- デフォルト: `${STARROCKS_HOME}/log`
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: システムログ (INFO、WARNING、ERROR、FATAL を含む) を保存するディレクトリ。
- 導入バージョン: -

### sys_log_level

- デフォルト: INFO
- タイプ: String
- 単位: -
- 変更可能: はい (v3.3.0、v3.2.7、v3.1.12 から)
- 説明: システムログエントリが分類される重大度レベル。 有効な値: INFO、WARNING、ERROR、FATAL。起動時に設定ファイルの値がこれらのいずれでもない場合、その値がログに報告され INFO が使用されるため、無効な値によって BE のログ機能が失われることはありません。実行時に無効な値を設定した場合は拒否されてエラーが返り、現在有効なレベルは変更されません。この項目は v3.3.0、v3.2.7、v3.1.12 以降、動的設定に変更されました。ただし、実行時の変更によって有効なログレベルが変わるのは、v3.1.12 から v3.1.13、v3.2.7 から v3.2.8、v3.3.0、および v4.0.16 と v4.1.6 以降のみです。その他のバージョンでは、この項目を実行時に変更できますが、有効なログレベルは変わりません。
- 導入バージョン: -

### sys_log_roll_mode

- デフォルト: SIZE-MB-1024
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: システムログがログロールに分割されるモード。有効な値には `TIME-DAY`、`TIME-HOUR`、および `SIZE-MB-` サイズが含まれます。デフォルト値は、各ロールが 1 GB であるログロールに分割されることを示します。設定値を解析できない場合、その値がログに報告されデフォルト値が使用されます。
- 導入バージョン: -

### sys_log_roll_num

- デフォルト: 10
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: 保持するログロールの数。
- 導入バージョン: -

### sys_log_timezone

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: ログプレフィックスにタイムゾーン情報を表示するかどうか。`true` はタイムゾーン情報を表示することを示し、`false` は表示しないことを示します。
- 導入バージョン: -

### sys_log_verbose_level

- デフォルト: 10
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: 印刷するログのレベル。この設定項目は、コード内で VLOG で開始されたログの出力を制御するために使用されます。
- 導入バージョン: -

### sys_log_verbose_modules

- デフォルト: 
- タイプ: Strings
- 単位: -
- 変更可能: いいえ
- 説明: VLOGログを出力するファイル名（拡張子を除く）またはファイル名のワイルドカードを指定します。複数のファイル名はカンマで区切ることができます。たとえば、この設定項目を `storage_engine,tablet_manager` に設定すると、StarRocks は storage_engine.cpp および tablet_manager.cpp ファイルの VLOG ログを出力します。ワイルドカードも使用可能で、`*` に設定するとすべてのファイルの VLOG ログを出力します。VLOG ログの出力レベルは `sys_log_verbose_level` パラメータで制御されます。
- 導入バージョン: -

## サーバー

### abort_on_large_memory_allocation

- デフォルト: false
- タイプ: Boolean
- 単位: N/A
- 変更可能: Yes
- 説明: 単一の割り当て要求が設定された large-allocation 閾値を超えた場合（g_large_memory_alloc_failure_threshold > 0 かつ 要求サイズ > 閾値）、プロセスがどのように応答するかを制御します。true の場合、こうした大きな割り当てが検出されると直ちに std::abort() を呼び出して（ハードクラッシュ）終了します。false の場合は割り当てがブロックされ、アロケータは失敗（nullptr または ENOMEM）を返すため、呼び出し元がエラーを処理できます。このチェックは TRY_CATCH_BAD_ALLOC パスでラップされていない割り当てに対してのみ有効です（mem hook は bad-alloc を捕捉している場合に別のフローを使用します）。予期しない巨大な割り当ての fail-fast デバッグ目的で有効にしてください。運用環境では、過大な割り当て試行で即時プロセス中断を望む場合を除き無効のままにしてください。
- 導入バージョン: 3.4.3, 3.5.0, 4.0.0

### arrow_flight_port

- デフォルト: -1
- タイプ: Int
- 単位: Port
- 変更可能: いいえ
- 説明: BE の Arrow Flight SQL サーバー用の TCP ポート。Arrow Flight サービスを無効化するには `-1` に設定します。macOS 以外のビルドでは、BE は起動時に Arrow Flight SQL Server を呼び出します。ポートが利用できない場合、サーバーの起動は失敗し BE プロセスは終了します。設定されたポートは HeartBeat Payload で FE に報告されます。BE を起動する前に `be.conf` でこの値を設定してください。
- 導入バージョン: v3.4.0, v3.5.0

### be_exit_after_disk_write_hang_second

- デフォルト: 60
- タイプ: Int
- 単位: 秒
- 変更可能: いいえ
- 説明: ディスクがハングした後、BE が終了するまでの待機時間。
- 導入バージョン: -

### be_http_num_workers

- デフォルト: 48
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: HTTP サーバーが使用するスレッドの数。
- 導入バージョン: -

### be_http_port

- デフォルト: 8040
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: BE HTTP サーバーポート。
- 導入バージョン: -

### enable_http_auth

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 導入時期: v4.1.3
- 説明: true の場合、ほとんどの外部 BE HTTP エンドポイントで HTTP Basic 認証が必要になります。資格情報は Thrift `checkAuth` RPC で FE Leader に転送されて検証され、ユーザー名/パスワードは FE 側の認証システム（LDAP / security integration を含む）を正としています。次のエンドポイントは常に除外されます：
  - トークン認証の内部転送（FE/BE 間の tablet clone と load エラーファイル取得に使用）: `/api/_tablet/_download`、`/api/_download_load`。これらは各自の token チェックで保護されており、`enable_http_auth=true` を有効にしても `enable_token_check=false` の影響を補うことはできません。
  - ハンドラ内でロードラベル + テーブル権限から認証する Stream Load / transaction エンドポイント: `/api/{db}/{table}/_stream_load`、`/api/transaction/{txn_op}`、`/api/transaction/load`。

  特権エンドポイントでは追加でセッション内に**有効化された** SYSTEM レベル RBAC 権限（`OPERATE` / `NODE`）が必要です。付与済みでデフォルトに設定されていない場合は `SET DEFAULT ROLE <roles> TO <user>;` または `activate_all_roles_on_login=true` を利用してください。LDAP / security integration のグループ → ロールマッピングは自動的に有効化されます。

### enable_stop_be_action

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 導入時期: v4.2.0
- 説明: BE プロセスをシャットダウンする BE `/api/_stop_be` HTTP エンドポイントを有効にするかどうか。`false` の場合、このエンドポイントへのリクエストは HTTP 403 で拒否され、BE プロセスは終了しません。このパラメータを反映するには BE の再起動が必要です。

### be_port

- デフォルト: 9060
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: BE の thrift サーバーポートで、FEs からのリクエストを受け取るために使用されます。
- 導入バージョン: -

### brpc_failed_channel_reset_interval_s

- デフォルト: 10
- タイプ: Int
- 単位: 秒
- 変更可能: はい
- 説明: BE がキャッシュされた bRPC stub を確認し、接続が失敗した stub をリセットする間隔。bRPC は失敗した接続が解放されるまで数秒ごとにヘルスチェックを行い、到達不能なアドレス（Kubernetes で再起動された BE Pod の古い IP アドレスなど）に対しては、チェックのたびに `Fail to wait EPOLLOUT` をログに出力します。stub をリセットすると失敗した接続が解放され、stub は次の RPC で新しい接続を確立します。`0` 以下の値を指定すると、このチェックは無効になります。
- 導入バージョン: v4.2.0

### brpc_max_body_size

- デフォルト: 2147483648
- タイプ: Int
- 単位: バイト
- 変更可能: いいえ
- 説明: bRPC の最大ボディサイズ。
- 導入バージョン: -

### brpc_max_connection_pool_size

- デフォルト: 100
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: クライアントがリモートサーバーエンドポイントごとにキャッシュするアイドル接続の数。`brpc_connection_type` が `"pooled"` の場合にのみ有効です。これはアイドル接続キャッシュの容量であり、接続数の上限ではありません。利用可能なアイドル接続がない場合は常に新しい接続が作成され、接続を返却する際にプールがすでにこの数を保持していればその接続は閉じられます。単一のピアに対する処理中の RPC のピーク数よりも小さい値を設定すると、超過分の接続が繰り返し作成・切断され、短命接続のように振る舞ってエフェメラルポートを消費するため、そのピーク数以上に設定してください。値を大きくすると、ファイルディスクリプタの数とアイドル接続が保持するメモリが増加します。`0` 以下の値は接続の再利用を無効にし、`"pooled"` は `"short"` と同じ動作になります。値の変更は即座に反映され、それ以降に返却される接続にのみ影響します。
- 導入バージョン: v4.2.0

### brpc_max_connections_per_server

- デフォルト: 1
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: クライアントが各リモートサーバーエンドポイントごとに保持する永続的な bRPC 接続の最大数。各エンドポイントについて `BrpcStubCache` は `_stubs` ベクタをこのサイズに予約した `StubPool` を作成します。最初のアクセス時には制限に達するまで新しい stub が作成され、その後は既存の stub がラウンドロビン方式で返されます。この値を増やすとエンドポイントごとの並列性が高まり（単一チャネルでの競合が減る）、その代わりにファイルディスクリプタ、メモリ、チャネルが増えます。
- 導入バージョン: v3.2.0

### brpc_num_threads

- デフォルト: -1
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: bRPC の bthreads の数。値 `-1` は CPU スレッドと同じ数を示します。
- 導入バージョン: -

### brpc_port

- デフォルト: 8060
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: BE bRPC ポートで、bRPC のネットワーク統計を表示するために使用されます。
- 導入バージョン: -

### brpc_stub_expire_s

- デフォルト: 3600
- タイプ: Int
- 単位: Seconds
- 変更可能: Yes
- 説明: BRPC stub キャッシュの有効期限。デフォルトは60分です。
- 導入バージョン: -

### brpc_stub_selection_policy

- デフォルト: round_robin
- タイプ: String
- 単位: -
- 変更可能: はい
- 説明: リモート BE への bRPC 接続が複数ある場合（`brpc_max_connections_per_server` を参照）、Exchange が各 RPC を送信する接続の選び方。有効な値:
  - `round_robin`: Exchange チャネルのすべての RPC を、そのチャネルの作成時に割り当てられた接続で送信します。各チャネルにはラウンドロビン方式で接続が割り当てられます。
  - `least_loaded`: 各 RPC を、リモート BE への接続のうち処理中の RPC 数とバイト数が最も少ない接続で送信し、すべての接続がビジー状態の場合は `brpc_max_connections_per_server` に達するまで新しい接続を作成します。`brpc_connection_type` が `single` で、かつ `brpc_max_connections_per_server` が 1 より大きい場合にのみ有効です。それ以外の場合は `round_robin` として動作します。なお、`least_loaded` では Exchange チャネルは特定の接続に固定されず、1 つのチャネルが使用する接続数は `brpc_max_stubs_per_exchange_channel` で制限されます。同時に実行される大規模なクエリの数とこの上限の積が `brpc_max_connections_per_server` に達すると、それらのクエリがすべての接続を占有し、小規模なクエリは負荷の低い接続を見つけられず、`round_robin` の場合より遅くなることがあります。

  変更は、その後に開始するクエリに適用されます。
- 導入バージョン: -

### brpc_max_stubs_per_exchange_channel

- デフォルト: 2
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: `brpc_stub_selection_policy` が `least_loaded` で有効な場合に、1 つの Exchange チャネルが RPC の送信に使用するリモート BE への bRPC 接続の最大数。チャネルはまず自身が使用している接続のうちアイドル状態のものを使用し、自身の接続がすべてビジー状態の場合にのみリモート BE への接続を追加で取得します。この数に達した後は、自身の接続のうち最も負荷の低いものを使用します。これにより、大規模なクエリの Exchange は少数の接続のみを使用し、残りの接続は小規模なクエリのために空けておかれます。`0` は制限なしを意味します。この場合、各 RPC はリモート BE への接続のうち最も負荷の低いものに送信され、大規模なクエリの Exchange はすべての接続に分散されます。変更は、その後に開始するクエリに適用されます。
- 導入バージョン: -

### compress_rowbatches

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: BE 間の RPC で行バッチを圧縮するかどうかを制御するブール値です。`true` は行バッチを圧縮することを示し、`false` は圧縮しないことを示します。
- 導入バージョン: -

### delete_worker_count_normal_priority

- デフォルト: 2
- タイプ: Int
- 単位: Threads
- 変更可能: No
- 説明: BE エージェント上で delete (REALTIME_PUSH with DELETE) タスクを処理するために割り当てられる通常優先度のワーカースレッド数。起動時にこの値は delete_worker_count_high_priority に加算されて DeleteTaskWorkerPool のサイズ決定に使われます（agent_server.cpp を参照）。プールは最初の delete_worker_count_high_priority スレッドを HIGH 優先度として割り当て、残りを NORMAL とします。通常優先度スレッドは標準の delete タスクを処理し、全体の削除スループットに寄与します。並行削除容量を上げるには増やしてください（CPU/IO 使用量が増加します）。リソース競合を減らすには減らしてください。
- 導入バージョン: v3.2.0

### enable_https

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: No
- 説明: この項目が `true` に設定されると、BE の bRPC サーバは TLS を使用するように構成されます: `ServerOptions.ssl_options` は BE 起動時に `ssl_certificate_path` と `ssl_private_key_path` で指定された証明書と秘密鍵で設定されます。これにより受信 bRPC 接続に対して HTTPS/TLS が有効になり、クライアントは TLS を用いて接続する必要があります。証明書および鍵ファイルが存在し、BE プロセスからアクセス可能であり、bRPC/SSL の要件に合致していることを確認してください。
- 導入バージョン: v4.0.0

### enable_jemalloc_memory_tracker

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: No
- 説明: この項目が `true` に設定されていると、BE はバックグラウンドスレッド（jemalloc_tracker_daemon）を起動し、jemalloc の統計を1秒ごとにポーリングして、jemalloc の "stats.metadata" 値で RuntimeEnv の jemalloc メタデータ MemTracker を更新します。これにより jemalloc のメタデータ消費が StarRocks プロセスのメモリ集計に含まれ、jemalloc 内部により使用されるメモリの過小報告を防ぎます。トラッカーは macOS 以外のビルド（#ifndef __APPLE__）でのみコンパイル/起動され、"jemalloc_tracker_daemon" という名前のデーモンスレッドとして動作します。この設定は起動時の振る舞いや MemTracker の状態を維持するスレッドに影響するため、変更には再起動が必要です。jemalloc を使用していない場合、または jemalloc のトラッキングを別途意図的に管理している場合のみ無効にし、それ以外は正確なメモリ集計と割り当て保護を維持するために有効のままにしてください。
- 導入バージョン: v3.2.12

### enable_jvm_memory_tracker

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: Yes
- 説明: JVM が使用するメモリを BE のメモリ上限（`mem_limit`）に含めるかどうか。JVM のヒープメモリと非ヒープメモリ（Metaspace やコードキャッシュなど）は JVM 自身が BE のメモリアロケータを経由せずにマッピングするため、通常はカウントされません。この項目が `true` の場合、BE は JVM メトリクスを収集するたびに（`enable_metric_calculator` が `true` の場合は 15 秒ごと）、`process` トラッカーの下にある `jvm` メモリトラッカーを JVM のコミット済みヒープメモリと非ヒープメモリの合計に設定します。`jvm` トラッカーは `/mem_tracker` ページに表示されます。この項目を `false` に変更すると、次の収集で `jvm` トラッカーは 0 にリセットされます。この項目は `enable_jvm_metrics` が `true` の場合にのみ有効です。BE プロセス内で JVM が作成されるまでは、`jvm` トラッカーの値は 0 です。
- 導入バージョン: -

### enable_jvm_metrics

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: No
- 説明: BE で JVM のメモリメトリクスを収集するかどうか。メトリクスは、ヒープと非ヒープのメモリを表す `jvm_heap_size_bytes` と `jvm_non_heap_size_bytes`、およびメモリプールを表す `jvm_young_size_bytes`、`jvm_survivor_size_bytes`、`jvm_old_size_bytes`、`jvm_perm_size_bytes`（Metaspace）です。各メトリクスの `type` ラベルは `used`、`committed`、`max`、`peak_used`、`peak_max` のいずれかです。この項目を有効にしても JVM は起動しません。HDFS へのアクセス、JNI ベースのリーダー、Java UDF など Java を使用する機能が BE プロセス内で JVM を作成した後に、BE はこれらのメトリクスの収集を開始します。それまではメトリクスの値は 0 です。`enable_metric_calculator` が `true` の場合、メトリクスは 15 秒ごとに更新されます。`enable_jvm_memory_tracker` が `true` の場合、更新のたびに JVM のメモリも BE のメモリ上限に含められます。詳しくは `enable_jvm_memory_tracker` を参照してください。`JAVA_HOME` が設定されていない場合、これらのメトリクスは登録されません。`max` または `peak_max` が -1 の場合、そのメモリプールには上限が定義されていないことを意味します。デフォルトの G1 ガベージコレクタでは、`jvm_young_size_bytes` と `jvm_survivor_size_bytes`（Eden 領域と Survivor 領域）がこれに該当し、`MaxMetaspaceSize` が設定されていない場合は `jvm_perm_size_bytes`（Metaspace）も該当します。メモリプールのメトリクスは、Serial、Parallel、G1 ガベージコレクタを使用している場合にのみ値が設定されます。システムレベルのメトリクス収集は `enable_system_metrics` を使用して制御してください。
- 導入バージョン: v4.0.0

### get_pindex_worker_count

- デフォルト: 0
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: UpdateManager の "get_pindex" スレッドプールのワーカースレッド数を設定します。このプールは永続インデックスデータをロード／取得するために使用され（主キー表の rowset 適用時に使用）、実行時の設定更新はプールの最大スレッド数を調整します：`>0` の場合はその値が適用され、0 の場合はランタイムコールバックが CPU コア数（`CpuInfo::num_cores()`）を使用します。初期化時にはプールの最大スレッド数は max(get_pindex_worker_count, max_apply_thread_cnt * 2) として計算され、ここで max_apply_thread_cnt は apply-thread プールの最大値です。pindex ロードの並列度を上げるには増やし、同時実行性とメモリ／CPU 使用量を減らすには減らしてください。
- 導入バージョン: v3.2.0

### heartbeat_service_port

- デフォルト: 9050
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: BE ハートビートサービスポートで、FEs からのハートビートを受け取るために使用されます。
- 導入バージョン: -

### heartbeat_service_thread_count

- デフォルト: 1
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: BE ハートビートサービスのスレッド数。
- 導入バージョン: -

### jemalloc_conf

- デフォルト: `percpu_arena:percpu,oversize_threshold:134217728,muzzy_decay_ms:5000,dirty_decay_ms:5000,metadata_thp:auto,background_thread:true,prof:true,prof_active:false`
- タイプ: string
- 単位: -
- 変更可能: はい (一部のオプションのみ。v4.0.16 および v4.1.6 以降。v4.1.3 および v4.1.4 ではいいえ)
- 説明: BE が通常モードで起動する際に `bin/start_backend.sh` が `JEMALLOC_CONF` 環境変数としてエクスポートする jemalloc のランタイムオプションです。環境変数 `JEMALLOC_CONF` が既に設定されている場合、および BE が `--jemalloc_debug` または `--check_mem_leak` で起動された場合 (これらのモードは独自のオプションを強制します) は、この項目は無視されます。jemalloc は BE が設定を解析する前に `JEMALLOC_CONF` を読み込むため、この項目を実行時に変更しても、jemalloc 自身が初期化後の変更を許可しているオプション、すなわち `dirty_decay_ms`、`muzzy_decay_ms`、`prof_active` のみが再適用されます。それ以外のオプションの追加、削除、変更はエラーになり設定値はロールバックされるため、それらのオプションを変更するには BE の再起動が必要です。`prof_active` は BE が `prof:true` で起動されている場合にのみ変更できます。`dirty_decay_ms` または `muzzy_decay_ms` に `0` を設定すると未使用のページがすべて同期的にパージされるため変更に時間がかかることがあり、`-1` を設定するとパージが無効になります。
- 導入バージョン: v4.0.16, v4.1.3

### large_memory_alloc_report_threshold

- デフォルト: 1073741824
- タイプ: Int
- 単位: Bytes
- 変更可能: Yes
- 説明: 単一の割り当て要求がこのバイト数を超えた場合、BE は query ID、fragment instance ID、要求サイズ、および割り当て箇所のスタックトレースを含む WARNING ログを出力します。`0` 以下を設定するとレポートは無効になります。閾値の判定はすべての割り当て経路で実行されますが、単なる比較であるためコストは無視できます。一方でレポート自体は高価で、スタックトレースの取得とシンボル化を行い、ロギングロックを取得します。そのため、通常の割り当てでも超えてしまうほど低い閾値を設定すると、ログが大量に出力されプロセス全体が遅くなります。想定外のメモリ増加の原因を特定する場合にのみ一時的に下げ、その後は元に戻してください。このデフォルト値は BE の設定が読み込まれた後に適用されるため、それより前のプロセス起動中に行われた割り当てはレポートされません。
- 導入バージョン: v4.2.0

### local_library_dir

- デフォルト: `${UDF_RUNTIME_DIR}`
- タイプ: string
- 単位: -
- 変更可能: No
- 説明: BE 上のローカルディレクトリで、UDF（ユーザー定義関数）ライブラリが配置され、Python UDF ワーカープロセスが動作する場所です。StarRocks は HDFS からこのパスへ UDF ライブラリをコピーし、各ワーカー用の Unix ドメインソケットを `<local_library_dir>/pyworker_<pid>` に作成し、Python ワーカープロセスを exec する前にこのディレクトリへ chdir します。ディレクトリは存在し、BE プロセスが書き込み可能であり、Unix ドメインソケットをサポートするファイルシステム（つまりローカルファイルシステム）上にある必要があります。この設定はランタイムで変更不可能なため、起動前に設定し、各 BE 上で十分な権限とディスク容量を確保してください。
- 導入バージョン: v3.2.0

### mem_limit

- デフォルト: 90%
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: BE プロセスのメモリ上限。パーセンテージ ("80%") または物理的な制限 ("100G") として設定できます。デフォルト値はサーバーのメモリサイズの 90% です。BE は `mem_limit` の 90% をプロセスメモリトラッカーのメモリ制限として使用するため、デフォルトではサーバーのメモリサイズの 81% になります。同じサーバーで他のメモリ集約型サービスと一緒に StarRocks をデプロイしたい場合、このパラメータを設定する必要があります。
- 導入バージョン: -

### memory_urgent_level

- デフォルト: 85
- タイプ: long
- 単位: Percentage (0-100)
- 変更可能: はい
- 説明: プロセスのメモリ上限に対するパーセンテージで表現される緊急メモリ水位。プロセスのメモリ使用量が `(limit * memory_urgent_level / 100)` を超えると、BE は即時のメモリ回収をトリガーします。これによりデータキャッシュと共有データのメタデータキャッシュの縮小、update キャッシュの追い出しが行われ、persistent/lake の MemTable は「満杯」と見なされて早期にフラッシュ／コンパクションされます。コードではこの設定が `memory_high_level` より大きく、`memory_high_level` は `1` 以上かつ `100` 以下であることを検証します。値を低くするとより積極的で早期の回収（頻繁なキャッシュ追い出しとフラッシュ）を招きます。値を高くすると回収が遅れ、100 に近すぎると OOM のリスクが高まります。`memory_high_level` および Data Cache 関連の自動調整設定と合わせてチューニングしてください。
- 導入バージョン: v3.2.0

### net_use_ipv6_when_priority_networks_empty

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: `priority_networks` が指定されていない場合に IPv6 アドレスを優先的に使用するかどうかを制御するブール値です。`true` は、ノードをホストするサーバーが IPv4 と IPv6 の両方のアドレスを持ち、`priority_networks` が指定されていない場合に、システムが IPv6 アドレスを優先的に使用することを許可することを示します。
- 導入バージョン: v3.3.0

### num_cores

- デフォルト: 0
- タイプ: Int
- 単位: Cores
- 変更可能: No
- 説明: StarRocks が CPU に依存する判断（スレッドプールのサイズ設定やランタイムスケジューリングなど）で使用する CPU コア数を制御します。値が 0 の場合は自動検出が有効になり、StarRocks は /proc/cpuinfo を読み取り、利用可能な全コアを使用します。正の整数 (> 0) に設定すると、その値が CpuInfo::init 内で検出されたコア数を上書きして有効なコア数になります。Docker コンテナ内で実行している場合 (つまり、ファイル `/.dockerenv` が存在する場合)、自動検出されたコア数は cgroup の cpuset や CPU クォータ設定によってさらに制限されます。そのようなコンテナ外では、cgroup 制限は読み取られません。この設定は起動時にのみ適用され、変更するにはサーバーの再起動が必要です。
- 導入バージョン: v3.2.0

### plugin_path

- デフォルト: `${STARROCKS_HOME}/plugin`
- タイプ: string
- 単位: Path
- 変更可能: No
- 説明: StarRocks が外部プラグイン（動的ライブラリ、コネクタアーティファクト、UDF バイナリなど）をロードするファイルシステム上のディレクトリ。`plugin_path` は BE プロセスからアクセス可能なディレクトリ（読み取りおよび実行権限）を指し、プラグインがロードされる前に存在している必要があります。テストコード（be/src/testutil/init_config.h）は起動時にこのディレクトリを作成します。`plugin_path` を変更した場合は、新しいパスを反映させるためにプロセスを再起動する必要があります。所有権が正しいこと、プラグインファイルがプラットフォームのネイティブなバイナリ拡張子（例：Linux の .so）を使用していることを確認してください。
- 導入バージョン: v3.2.0

### priority_networks

- デフォルト: 空の文字列
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: 複数の IP アドレスを持つサーバーの選択戦略を宣言します。注意すべき点は、このパラメータで指定されたリストと一致する IP アドレスは最大で 1 つでなければなりません。このパラメータの値は、CIDR 表記でセミコロン (;) で区切られたエントリからなるリストです。例: `10.10.10.0/24`。このリストのエントリと一致する IP アドレスがない場合、サーバーの利用可能な IP アドレスがランダムに選択されます。v3.3.0 から、StarRocks は IPv6 に基づくデプロイをサポートしています。サーバーが IPv4 と IPv6 の両方のアドレスを持っている場合、このパラメータが指定されていない場合、システムはデフォルトで IPv4 アドレスを使用します。この動作を変更するには、`net_use_ipv6_when_priority_networks_empty` を `true` に設定します。
- 導入バージョン: -

### process_force_exit_after_crash_handler_hang_second

- デフォルト: 0
- タイプ: Int
- 単位: 秒
- 変更可能: いいえ
- 説明: 致命的シグナル (クラッシュ) ハンドラーがハングした場合 (例: コアダンプ前のリソース解放中に発生する jemalloc デッドロック)、この秒数が経過するとプロセスを強制終了し、オーケストレーターが再起動できるようにします。クラッシュフラグは先に設定されるため、この猶予期間中も FE は `SHUTDOWN` ハートビートを受け取り続けます。この設定はクラッシュ中のプロセスが生存し続ける時間の上限のみを制限します。デフォルトでは無効 (`0`) であり、アップグレード後も既存のクラッシュおよびコアダンプの動作を変更しません。有効にするには、環境に応じた正の値を設定してノードを再起動してください。この値は起動時に一度だけ読み込まれ、正の値の場合にのみウォッチドッグスレッドが起動されます。`0` 以下の値ではこのウォッチドッグは無効のままになります。
- 導入バージョン: v4.0.15, v4.1.5

### enable_rpc_compress_overflow_skip

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: シリアライズされた chunk のサイズが圧縮コーデックの最大入力サイズを超えた場合の動作を制御します。`true`（デフォルト）に設定すると、StarRocks は警告ログを記録して圧縮をスキップし、非圧縮のままデータを送信します。`false` に設定すると、StarRocks は `InternalError` を返して RPC を中断します。
- 導入バージョン: v4.2.0

### enable_threadpool_catch_task_exception

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 動的に変更可能: はい
- 説明: ThreadPool のワーカースレッドが、タスクがスローした例外を飲み込んで次のタスクの実行を続けるかどうかを指定します。`false`（デフォルト）に設定すると、タスク本体を囲む catch 句が存在しないため、タスクからエスケープした例外はハンドラーを見つけられず、スローされた地点で BE プロセスを終了させます。`true` に設定すると、例外は ERROR レベルでログに記録され、プロセス全体のメトリクス [`threadpool_task_exception_total`](../../management/monitoring/metric_details/t-z.md#threadpool_task_exception_total) が加算され、ワーカースレッドは次のタスクに進むため、プロセスは存続します。ただし、ワーカースレッドが存続することはタスクが例外安全であることを意味しません。タスクが `DeferOp` またはデストラクターから完了を通知し、結果を記録する文がスキップされた場合、未設定の `Status` は OK として読み取られるため、待機側はそのタスクを成功と見なします。この場合、障害はエラーではなく誤った結果を生成します。クラッシュループを緩和する必要がある場合にのみ `true` に設定し、該当する障害がサイレントになることを想定してください。
- 導入バージョン: v4.1.6

### ssl_private_key_path

- デフォルト: An empty string
- タイプ: String
- 単位: -
- 変更可能: No
- 説明: BE の brpc サーバがデフォルト証明書のプライベートキーとして使用する TLS/SSL プライベートキー（PEM）のファイルシステムパス。`enable_https` が `true` に設定されていると、プロセス起動時に `brpc::ServerOptions::ssl_options().default_cert.private_key` がこのパスに設定されます。ファイルは BE プロセスからアクセス可能であり、`ssl_certificate_path` で指定した証明書と一致している必要があります。この値が設定されていないか、ファイルが存在しないまたはアクセスできない場合、HTTPS は構成されず bRPC サーバが起動に失敗する可能性があります。このファイルは制限付きのファイルシステム権限（例: 600）で保護してください。
- 導入バージョン: v4.0.0

### thrift_client_retry_interval_ms

- デフォルト: 100
- タイプ: Int
- 単位: ミリ秒
- 変更可能: はい
- 説明: BE の Thrift RPC における再試行間隔の基準値です。再試行前の待機時間には、ジッター付きの指数バックオフを使用します。待機時間は 0 から `min(1000, base * 2^retry_index)` ミリ秒までの範囲から一様な確率で選ばれます。`base` はこの設定値を [0, 1000] の範囲に収めた値で、`retry_index` は 0 から始まる再試行番号です。設定値は RPC ごとに一度だけ読み取られ、途中で変更しても実行中の RPC には反映されません。0 以下に設定すると待機しません。最後の試行が失敗した後も待機しません。
- 導入バージョン: -

### thrift_connect_timeout_seconds

- デフォルト: 3
- タイプ: Int
- 単位: Seconds
- 変更可能: No
- 説明: Thrift クライアントを作成する際に使用される接続タイムアウト（秒）。ClientCacheHelper::_create_client はこの値に 1000 を掛けて ThriftClientImpl::set_conn_timeout() に渡すため、BE クライアントキャッシュによってオープンされる新しい Thrift 接続の TCP/接続ハンドシェイクのタイムアウトを制御します。この設定は接続確立にのみ影響し、送受信タイムアウトは別途設定されます。非常に小さい値は高レイテンシのネットワークで誤検知による接続失敗を引き起こす可能性があり、大きすぎる値は到達不能なピアの検出を遅らせます。
- 導入バージョン: v3.2.0

### thrift_max_frame_size

- デフォルト: 16384000
- タイプ: Int
- 単位: Bytes
- 変更可能: はい
- 説明: BE Thrift 層が単一の `TFramedTransport` フレームに許可する最大フレームサイズ（バイト）。この値は thrift の `TConfiguration` に対応し、クライアント側の（デ）シリアライズ経路と受信 RPC を受け付けるサーバ側トランスポートの両方に適用されます。この制限は `TFramedTransport` が使用され、かつトランスポートが `TConfiguration` を付けて作成される場合にのみ有効です。BE Thrift サーバはデフォルトで `THREADED` モードで `TBufferedTransport` を使用し、`NON_BLOCKING` サーバ経路も既定の `TTransportFactory` を使用するため、この設定は既定のサーバ接続には適用されません。`thrift_max_message_size` と競合する場合は、小さい方の値が使用されます。この設定は動的設定のため、実行時の変更は変更後に確立された接続にのみ有効で、既に確立されている接続は作成時の値を維持し、全接続に反映させるには再接続が必要になる場合があります。
- 導入バージョン: -

### thrift_max_message_size

- デフォルト: 1073741824
- タイプ: Int
- 単位: Bytes
- 変更可能: はい
- 説明: BE Thrift 層が単一の RPC メッセージに許可する最大メッセージサイズ（バイト）。thrift 0.16 以降、`TTransport` はメッセージごとに消費されたバイト数をカウントすることでこの制限（thrift 自身のデフォルトは 100 MB）を強制します。この値は thrift の `TConfiguration` に対応し、クライアント側の（デ）シリアライズ経路と受信 RPC を受け付けるサーバ側トランスポートの両方に適用されます。特に、列数が多くバケット数も多いワイドテーブルを作成すると、単一の `BackendService.submit_tasks` メッセージが 100 MB を超える可能性があります。制限が小さすぎると、サーバは `TTransportException("MaxMessageSize reached")` をスローして接続を閉じ、FE 側では "Socket is closed by peer" / "Broken pipe" として現れ、`CREATE TABLE` が失敗します。この設定は動的設定のため、実行時の変更は変更後に確立された接続にのみ有効で、既に確立されている接続は作成時の値を維持するため、失敗したリクエストを解除するために制限を引き上げても、進行中の接続ではなく後続の接続に適用されます。設定可能な最大値は 2 GB（`INT32_MAX`）です。
- 導入バージョン: -

### thrift_max_recursion_depth

- デフォルト: 64
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: BE Thrift 層がメッセージを（デ）シリアライズする際に許可するネスト構造の最大深さ。この値は thrift の `TConfiguration` に対応し、クライアント側の経路と受信 RPC を受け付けるサーバ側トランスポートの両方に適用されます。この設定は動的設定のため、実行時の変更は変更後に確立された接続にのみ有効で、既に確立されている接続は作成時の値を維持します。
- 導入バージョン: -

### thrift_port

- デフォルト: 0
- タイプ: Int
- 単位: -
- 変更可能: No
- 説明: 内部の Thrift ベースの BackendService を公開するために使用するポート。プロセスが Compute Node として動作しており、この項目が非ゼロに設定されている場合、`be_port` をオーバーライドして Thrift サーバはこの値にバインドします。そうでない場合は `be_port` が使用されます。この設定は非推奨です — 非ゼロの `thrift_port` を設定すると、代わりに `be_port` を使用するよう警告がログに記録されます。
- 導入バージョン: v3.2.0

### thrift_rpc_connection_max_valid_time_ms

- デフォルト: 5000
- タイプ: Int
- 単位: Milliseconds
- 変更可能: いいえ
- 説明: Thrift RPC 接続の最大有効時間。コネクションプールにこの値以上存在すると、コネクションは閉じられます。この値は FE 設定 `thrift_client_timeout_ms` と一致するように設定する必要があります。
- 導入バージョン: -

### thrift_rpc_max_body_size

- デフォルト: 0
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: RPC の文字列ボディの最大サイズ。`0` は無制限であることを示す。
- 導入バージョン: -

### thrift_rpc_strict_mode

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: Thrift の Strict 実行モードが有効かどうか。Thrift の Strict モードについては、[Thrift Binary protocol encoding](https://github.com/apache/thrift/blob/master/doc/specs/thrift-binary-protocol.md) を参照してください。
- 導入バージョン: -

### thrift_rpc_timeout_ms

- デフォルト: 5000
- タイプ: Int
- 単位: ミリ秒
- 変更可能: はい
- 説明: thrift RPC のタイムアウト。
- 導入バージョン: -

### stream_load_thrift_rpc_timeout_ms

- デフォルト: 60000
- タイプ: Int
- 単位: ミリ秒
- 変更可能: はい
- 説明: BE の stream load およびトランザクションコミット呼び出しで使用される Thrift RPC 接続の最大有効時間（ミリ秒）。StarRocks はこの値を FE へ送るリクエストの `thrift_rpc_timeout_ms` として設定します（stream load のプランニング、loadTxnBegin/loadTxnPrepare/loadTxnCommit、および getLoadTxnStatus で使用されます）。接続がこの値より長くコネクションプールに留まっている場合は閉じられます。リクエストごとのタイムアウト（`ctx->timeout_second`）が指定されている場合、BE は RPC タイムアウトを rpc_timeout_ms = max(ctx*1000/4, min(ctx*1000/2, stream_load_thrift_rpc_timeout_ms)) として計算するため、実効 RPC タイムアウトはコンテキストとこの設定の両方によって制限されます。タイムアウトの不一致を避けるため、FE の `thrift_client_timeout_ms` と一致させてください。旧名称 `txn_commit_rpc_timeout_ms` は後方互換のエイリアスとして引き続き使用できます。
- 導入バージョン: v3.2.0

### transaction_apply_thread_pool_num_min

- デフォルト: 0
- タイプ: Int
- 単位: Threads
- 変更可能: Yes
- 説明: BE の UpdateManager にある "update_apply" スレッドプール（主キーテーブルの rowset を適用するプール）の最小スレッド数を設定します。値が 0 の場合は固定の最小値が無効（下限なし）となります。`transaction_apply_worker_count` も 0 のときはプールの最大スレッド数はデフォルトで CPU コア数になり、実効的なワーカー数は CPU コア数と等しくなります。トランザクション適用時のベースラインの並行度を保証するために増やすことができますが、あまり高く設定すると CPU 競合が増える可能性があります。変更は update_config HTTP ハンドラを通じてランタイムで適用されます（apply スレッドプールの update_min_threads を呼び出します）。
- 導入バージョン: v3.2.11

### transaction_publish_version_thread_pool_num_min

- デフォルト: 0
- タイプ: Int
- 単位: Threads
- 変更可能: Yes
- 説明: AgentServer の "publish_version" 動的スレッドプール（トランザクションバージョンの公開 / TTaskType::PUBLISH_VERSION タスクの処理に使用）で確保される最小スレッド数を設定します。起動時、プールは min = max(config value, MIN_TRANSACTION_PUBLISH_WORKER_COUNT) (MIN_TRANSACTION_PUBLISH_WORKER_COUNT = 1) で作成されるため、デフォルトの 0 は最小で 1 スレッドになります。ランタイムでこの値を変更すると更新コールバックが呼び出され ThreadPool::update_min_threads を実行し、プールの保証最小数を増減します（ただし強制される最小値 1 を下回りません）。transaction_publish_version_worker_count（最大スレッド）および transaction_publish_version_thread_pool_idle_time_ms（アイドルタイムアウト）と調整してください。
- 導入バージョン: v3.2.11

### ssl_certificate_path

- デフォルト: 空の文字列
- タイプ: String
- 単位: -
- 変更可能: No
- 説明: `enable_https` が true のときに BE の brpc サーバが使用する TLS/SSL 証明書ファイル（PEM）への絶対パス。BE 起動時にこの値は `brpc::ServerOptions::ssl_options().default_cert.certificate` にコピーされます。対応する秘密鍵は必ず `ssl_private_key_path` に設定してください。必要に応じてサーバ証明書および中間証明書を PEM 形式（証明書チェーン）で提供してください。ファイルは StarRocks BE プロセスから読み取り可能でなければならず、起動時にのみ適用されます。`enable_https` が有効でこの値が未設定または無効な場合、brpc の TLS 設定が失敗しサーバが正しく起動できない可能性があります。
- 導入バージョン: v4.0.0

## メタデータとクラスター管理

### cluster_id

- デフォルト: -1
- タイプ: Int
- 単位: N/A
- 変更可能: No
- 説明: この StarRocks backend のグローバルクラスタ識別子。起動時に StorageEngine は config::cluster_id を実効クラスタ ID として読み取り、すべての data root パスが同じクラスタ ID を含んでいることを検証します（StorageEngine::_check_all_root_path_cluster_id を参照）。値が -1 の場合は「未設定」を意味し、エンジンは既存のデータディレクトリまたはマスターのハートビートから実効 ID を導出することがあります。非負の ID が設定されている場合、設定された ID とデータディレクトリに格納されている ID の不一致は起動時の検証に失敗を引き起こします（Status::Corruption）。一部の root に ID が欠けており、エンジンが ID の書き込みを許可されている場合（options.need_write_cluster_id）、それらの root に実効 ID を永続化します。この設定は不変であるため、変更するには異なる設定でプロセスを再起動する必要があります。
- 導入バージョン: 3.2.0

### consistency_max_memory_limit

- デフォルト: 10G
- タイプ: String
- 単位: -
- 変更可能: No
- 説明: CONSISTENCY メモリトラッカー用のメモリサイズ指定。
- 導入バージョン: v3.2.0

### retry_apply_interval_second

- デフォルト: 30
- タイプ: Int
- 単位: Seconds
- 変更可能: Yes
- 説明: 失敗した tablet apply 操作の再試行をスケジュールする際に使用される基本間隔（秒）。サブミッション失敗後の再試行を直接スケジュールするために使用されるほか、バックオフの基礎乗数としても使用されます：次の再試行遅延は min(600, `retry_apply_interval_second` * failed_attempts) として計算されます。コードはまた累積再試行時間（等差数列の和）を計算するために `retry_apply_interval_second` を使用し、その値を `retry_apply_timeout_second` と比較して再試行を継続するか判断します。`enable_retry_apply` が true の場合にのみ有効です。この値を増やすと個々の再試行遅延および累積の再試行時間が長くなり、減らすと再試行がより頻繁になり `retry_apply_timeout_second` に達する前に試行回数が増える可能性があります。
- 導入バージョン: v3.2.9

### update_schema_worker_count

- デフォルト: 3
- タイプ: Int
- 単位: Threads
- 変更可能: No
- 説明: BE の "update_schema" 動的 ThreadPool で TTaskType::UPDATE_SCHEMA タスクを処理するワーカースレッドの最大数を設定します。ThreadPool は起動時に agent_server 内で作成され、最小 0 スレッド（アイドル時にゼロまでスケールダウン可能）、最大はこの設定値と等しくなります。プールはデフォルトのアイドルタイムアウトと事実上無制限のキューを使用します。より多くの同時スキーマ更新タスクを許可するにはこの値を増やします（CPU とメモリ使用量が増加します）。並列スキーマ操作を制限したい場合は値を下げます。このオプションはランタイムで変更できないため、変更には BE の再起動が必要です。
- 導入バージョン: 3.2.3

### update_tablet_meta_info_worker_count

- デフォルト: 1
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: BE が tablet のメタデータ更新タスクを処理する動的スレッドプールの最大ワーカースレッド数を設定します。スレッドプールは起動時に作成され、最小 0 スレッド（アイドル時にゼロまでスケールダウン可能）、最大はこの設定値（最小 1 にクランプ）となります。ランタイムでこの値を変更するとスレッドプールの最大スレッド数が更新されます。並列度を上げたい場合は値を増やし、制限したい場合は下げてください。
- 導入バージョン: v4.1.0, v4.0.6, v3.5.13
