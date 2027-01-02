---
displayed_sidebar: docs
description: "StarRocks クエリプロファイルから出力される演算子別メトリクスの権威ある参照情報。"
keywords: ['profile', 'query', 'metric']
sidebar_position: 80
products: [oss, enterprise, cloud, anywhere]
---

# クエリプロファイルメトリクス

> によって出力される生メトリクスの権威ある参照情報**StarRocks クエリプロファイル**（オペレーター別にグループ化）。\
> 用語集としてご利用ください。トラブルシューティングのガイダンスについては**query_profile_tuning_recipes.md**をご参照ください。

### サマリーメトリクス

クエリ実行に関する基本情報：

| メトリクス | 説明 |
|--------|-------------|
| Total | クエリで消費された合計時間。Planning、Executing、Profiling フェーズの所要時間を含む。 |
| Query State | クエリの状態。Finished、Error、Running などの状態がある。 |
| Query ID | クエリの一意識別子。 |
| Start Time | クエリ開始時のタイムスタンプ。 |
| End Time | クエリ終了時のタイムスタンプ。 |
| Total | クエリの合計所要時間。 |
| Query Type | クエリの種類。 |
| Query State | クエリの現在の状態。 |
| StarRocks Version | 使用している StarRocks のバージョン。 |
| User | クエリを実行したユーザー。 |
| Default Db | クエリに使用されたデフォルトデータベース。 |
| Sql Statement | 実行された SQL 文。 |
| Variables | クエリに使用された重要な変数。 |
| NonDefaultSessionVariables | クエリに使用された非デフォルトのセッション変数。 |
| Collect Profile Time | プロファイルの収集にかかった時間。 |
| IsProfileAsync | プロファイル収集が非同期であったかどうかを示す。 |

### プランナーメトリクス

プランナーの包括的な概要を提供します。通常、プランナーに費やされた合計時間が 10ms 未満であれば、問題はありません。

特定のシナリオでは、プランナーにより多くの時間が必要になる場合があります：

1. 複雑なクエリでは、最適な実行計画を確保するために、解析と最適化に追加の時間が必要になる場合があります。
2. マテリアライズドビューが多数存在すると、クエリの書き換えに必要な時間が増加する可能性があります。
3. 複数の同時クエリがシステムリソースを使い果たし、クエリキューが使用される場合、`Pending` の時間が長くなる可能性があります。
4. 外部テーブルを含むクエリでは、外部メタデータサーバーとの通信に追加の時間がかかる場合があります。

例：

```
     - -- Parser[1] 0
     - -- Total[1] 3ms
     -     -- Analyzer[1] 0
     -         -- Lock[1] 0
     -         -- AnalyzeDatabase[1] 0
     -         -- AnalyzeTemporaryTable[1] 0
     -         -- AnalyzeTable[1] 0
     -     -- Transformer[1] 0
     -     -- Optimizer[1] 1ms
     -         -- MVPreprocess[1] 0
     -         -- MVTextRewrite[1] 0
     -         -- RuleBaseOptimize[1] 0
     -         -- CostBaseOptimize[1] 0
     -         -- PhysicalRewrite[1] 0
     -         -- DynamicRewrite[1] 0
     -         -- PlanValidate[1] 0
     -             -- InputDependenciesChecker[1] 0
     -             -- TypeChecker[1] 0
     -             -- CTEUniqueChecker[1] 0
     -             -- ColumnReuseChecker[1] 0
     -     -- ExecPlanBuild[1] 0
     - -- Pending[1] 0
     - -- Prepare[1] 0
     - -- Deploy[1] 2ms
     -     -- DeployLockInternalTime[1] 2ms
     -         -- DeploySerializeConcurrencyTime[2] 0
     -         -- DeployStageByStageTime[6] 0
     -         -- DeployWaitTime[6] 1ms
     -             -- DeployAsyncSendTime[2] 0
     - DeployDataSize: 10916
    Reason:
```

Iceberg クエリの場合、`Planner` セクションの `ICEBERG.ScanMetrics` に、スキャンごとの以下のフィールドが表示されます。

| フィールド | 説明 |
|------------|------|
| `ScannedDataManifests` | スキャンしたデータマニフェストの数。キャッシュにヒットしたマニフェストも含みます。 |
| `CachedDataManifests` | FE のマニフェストエントリキャッシュから取得したデータマニフェストの数。 |
| `CachedDataFileEntries` | これらのキャッシュ済みマニフェストに含まれる、ファイル単位のプルーニング前のデータファイルメタデータエントリ数。 |
| `ResultDataFiles` | ファイル単位のプルーニング後にスキャン対象となったデータファイルの数。 |

同じマニフェストやファイルを複数回スキャンする場合は、スキャンごとにカウントします。

### 実行概要メトリクス

高レベルの実行統計：

| メトリクス | 説明 | 目安 |
|--------|-------------|---------------|
| FrontendProfileMergeTime | FE 側のプロファイル処理時間 | 10ms 未満が正常 |
| QueryAllocatedMemoryUsage | ノード全体で割り当てられたメモリの合計 | |
| QueryDeallocatedMemoryUsage | ノード全体で解放されたメモリの合計 | |
| QueryPeakMemoryUsagePerNode | ノードごとの最大ピークメモリ | 容量の 80% 未満が正常 |
| QuerySumMemoryUsage | ノード全体のピークメモリの合計 | |
| QueryExecutionWallTime | 実行のウォールタイム | |
| QueryCumulativeCpuTime | ノード全体の合計 CPU 時間 | `walltime * totalCpuCores` と比較 |
| QueryCumulativeOperatorTime | オペレーターの合計実行時間 | オペレーター時間割合の分母 |
| QueryCumulativeNetworkTime | Exchange ノードの合計ネットワーク時間 | |
| QueryCumulativeScanTime | Scan ノードの合計 IO 時間 | |
| QueryPeakScheduleTime | パイプラインの最大スケジュール時間 | 単純なクエリでは 1s 未満が正常 |
| QuerySpillBytes | ディスクにスピルされたデータ | 1GB 未満が正常 |

### テーブルごとのスキャン統計

マージされたクエリプロファイルには `PerTableScanStats` サマリーが付加されており、テーブルおよびバックエンドホスト別にスキャン作業を分解します。これは、アイソモーフィックマージがホストレベルの情報を統合する前に、インスタンスごとのプロファイルツリーを走査することで構築され、スキャンオペレーターが `UniqueMetrics` に公開する `RowsRead`、`BytesRead`、`RawRowsRead` カウンターと、`Database` および `Table` の情報文字列を集計します。キーはデータベース名で修飾されるため、異なるデータベース内の同名テーブル（例：`db1.orders` と `db2.orders`）は別々のバケットに保持されます。BE がスキャンに対してデータベースを報告しない場合は、テーブル名のみがフォールバックとして使用されます。BE ノード間のデータスキューを発見し、クエリのスキャンコストを支配しているテーブルを特定するのに役立ちます。

構造：

```
PerTableScanStats
  TableNum / ScanRows / ScanBytes / RawScanRows   -- query-wide totals
  Table: <database>.<table>                       -- bare <table> if database absent
    HostNum / ScanRows / ScanBytes / RawScanRows  -- per-table totals
    Host: <host:port>
      ScanRows / ScanBytes / RawScanRows          -- per (table, host)
```

| メトリクス | 説明 |
|--------|-------------|
| TableNum | スキャンされた異なるテーブルの数（トップレベルのみ） |
| HostNum | このテーブルをスキャンした BE ホストの数（テーブルレベルのみ） |
| ScanRows | フィルタリング後に読み取られた行数（スコープ別に集計） |
| ScanBytes | フィルタリング後に読み取られたバイト数（スコープ別に集計、すべてのコネクターで報告されるわけではない） |
| RawScanRows | 述語フィルタリング前に読み取られた生の行数（スコープ別に集計） |

### フラグメントメトリクス

フラグメントレベルの実行詳細：

| メトリクス | 説明 |
|--------|-------------|
| InstanceNum | FragmentInstance の数 |
| InstanceIds | すべての FragmentInstance の ID |
| BackendNum | 参加している BE の数 |
| BackendAddresses | BE のアドレス |
| FragmentInstancePrepareTime | フラグメントの Prepare フェーズの所要時間 |
| InstanceAllocatedMemoryUsage | インスタンスに割り当てられたメモリの合計 |
| InstanceDeallocatedMemoryUsage | インスタンスで解放されたメモリの合計 |
| InstancePeakMemoryUsage | インスタンス全体のピークメモリ |

### パイプラインメトリクス

パイプラインの実行詳細と関係：

![profile_pipeline_time_relationship](../../_assets/Profile/profile_pipeline_time_relationship.jpeg)

主な関係：

- DriverTotalTime = ActiveTime + PendingTime + ScheduleTime
- ActiveTime = ∑ OperatorTotalTime + OverheadTime
- PendingTime = InputEmptyTime + OutputFullTime + PreconditionBlockTime + PendingFinishTime
- InputEmptyTime = FirstInputEmptyTime + FollowupInputEmptyTime

| メトリクス | 説明 |
|--------|-------------|
| DegreeOfParallelism | パイプライン実行の並列度。 |
| TotalDegreeOfParallelism | 並列度の合計。同じパイプラインが複数のマシンで実行される場合があるため、この項目はすべての値を集計する。 |
| DriverPrepareTime | Prepare フェーズにかかった時間。このメトリクスは DriverTotalTime に含まれない。 |
| DriverTotalTime | パイプラインの合計実行時間。Prepare フェーズに費やされた時間を除く。 |
| ActiveTime | パイプラインの実行時間。各オペレーターの実行時間と、has_output、need_input などのメソッド呼び出しに費やされた時間などのフレームワーク全体のオーバーヘッドを含む。 |
| PendingTime | さまざまな理由でパイプラインのスケジューリングがブロックされた時間。 |
| InputEmptyTime | 入力キューが空のためにパイプラインがブロックされた時間。 |
| FirstInputEmptyTime | 入力キューが空のためにパイプラインが最初にブロックされた時間。最初のブロック時間は主にパイプラインの依存関係によって引き起こされるため、個別に計算される。 |
| FollowupInputEmptyTime | 入力キューが空のためにパイプラインがその後ブロックされた時間。 |
| OutputFullTime | 出力キューが満杯のためにパイプラインがブロックされた時間。 |
| PreconditionBlockTime | 依存関係が満たされていないためにパイプラインがブロックされた時間。 |
| PendingFinishTime | 非同期タスクの完了を待機してパイプラインがブロックされた時間。 |
| ScheduleTime | パイプラインのスケジューリング時間。レディキューへの投入から実行スケジューリングまでの時間。 |
| BlockByInputEmpty | InputEmpty によってパイプラインがブロックされた回数。 |
| BlockByOutputFull | OutputFull によってパイプラインがブロックされた回数。 |
| BlockByPrecondition | 前提条件が満たされていないためにパイプラインがブロックされた回数。 |

### オペレーターメトリクス

| メトリクス | 説明 |
|--------|-------------|
| PrepareTime | 準備に費やされた時間。 |
| OperatorTotalTime | オペレーターが消費した合計時間。次の式を満たす：OperatorTotalTime = PullTotalTime + PushTotalTime + SetFinishingTime + SetFinishedTime + CloseTime。準備に費やされた時間は除く。 |
| PullTotalTime | オペレーターが push_chunk の実行に費やした合計時間。 |
| PushTotalTime | オペレーターが pull_chunk の実行に費やした合計時間。 |
| SetFinishingTime | オペレーターが set_finishing の実行に費やした合計時間。 |
| SetFinishedTime | オペレーターが set_finished の実行に費やした合計時間。 |
| PushRowNum | オペレーターへの入力行の累積数。 |
| PullRowNum | オペレーターからの出力行の累積数。 |
| JoinRuntimeFilterEvaluate | Join Runtime Filter が評価された回数。 |
| JoinRuntimeFilterHashTime | Join Runtime Filter のハッシュ計算に費やされた時間。 |
| JoinRuntimeFilterInputRows | Join Runtime Filter への入力行数。 |
| JoinRuntimeFilterOutputRows | Join Runtime Filter からの出力行数。 |
| JoinRuntimeFilterTime | Join Runtime Filter に費やされた時間。 |
| LowMemoryModeByMemoryUsage | クエリのメモリ使用量がスピルのしきい値に近づいたため、オペレーターが低メモリモードに入った回数。このメトリックとその他の `LowMemoryMode` メトリックは、スピルが有効で、かつこのモードに入った場合にのみ表示される。 |
| LowMemoryModeByReservation | メモリ使用量が、メモリ上限からスピル用に予約されたメモリ（`LowMemoryModeReservedBytes` を参照）を差し引いた値を超えたため、オペレーターが低メモリモードに入った回数。 |
| LowMemoryModeByReserveFailure | 次の入力のためのメモリを予約できなかったため、オペレーターが低メモリモードに入った回数。 |
| LowMemoryModeByRevocableLimit | 回収可能なメモリが `spill_revocable_max_bytes` を超えたため、オペレーターが低メモリモードに入った回数。 |
| LowMemoryModeReservedBytes | オペレーターが低メモリモードに入った時点で、その BE または CN 上のすべてのクエリがスピル用に予約していたメモリの合計。同じクエリのうち、まだデータを処理していないオペレーターの分は含まない。 |

### スキャンオペレーター

#### OLAP スキャンオペレーター

OLAP_SCANオペレーターは、StarRocksネイティブテーブルからデータを読み取る役割を担っています。

| メトリック | 説明 |
|--------|-------------|
| Table | テーブル名。 |
| Rollup | マテリアライズドビュー名。マテリアライズドビューがヒットしない場合は、テーブル名と同等です。 |
| SharedScan | enable_shared_scanセッション変数が有効かどうか。 |
| TabletCount | タブレット数。 |
| MorselsCount | モーセル数。モーセルは基本的なIO実行単位です。 |
| PushdownPredicates | プッシュダウン述語の数。 |
| Predicates | 述語式。 |
| BytesRead | 読み取ったデータのサイズ。 |
| CompressedBytesRead | ディスクから読み取った圧縮データのサイズ。 |
| UncompressedBytesRead | ディスクから読み取った非圧縮データのサイズ。 |
| RowsRead | 読み取った行数（述語フィルタリング後）。 |
| RawRowsRead | 読み取った生の行数（述語フィルタリング前）。 |
| ReadPagesNum | 読み取ったページ数。 |
| CachedPagesNum | キャッシュされたページ数。 |
| ChunkBufferCapacity | チャンクバッファの容量。 |
| DefaultChunkBufferCapacity | チャンクバッファのデフォルト容量。 |
| PeakChunkBufferMemoryUsage | チャンクバッファのピークメモリ使用量。 |
| PeakChunkBufferSize | チャンクバッファのピークサイズ。 |
| PrepareChunkSourceTime | チャンクソースの準備に費やした時間。 |
| ScanTime | 累積スキャン時間。スキャン操作は非同期I/Oスレッドプールで完了します。 |
| IOTaskExecTime | IOタスクの実行時間。 |
| IOTaskWaitTime | IOタスクの送信成功からスケジュール実行までの待機時間。 |
| SubmitTaskCount | IOタスクが送信された回数。 |
| SubmitTaskTime | タスク送信に費やした時間。 |
| PeakIOTasks | IOタスクのピーク数。 |
| PeakScanTaskQueueSize | IOタスクキューのピークサイズ。 |

#### コネクタースキャンオペレーター

OLAP_SCANオペレーターに似ていますが、Iceberg/Hive/Hudi/Deltaなどの外部テーブルのスキャンに使用されます。

| メトリック | 説明 |
|--------|-------------|
| DataSourceType | データソースの種類。HiveDataSource、ESDataSourceなどがあります。 |
| Table | テーブル名。 |
| TabletCount | タブレット数。 |
| MorselsCount | モーセル数。lake のグループスキャンでは、ルートクリップタスクと生成された I/O 子タスクを含みます。 |
| RangeClipTasks | 正常にオープンされた lake のグループルート範囲クリップタスク数。`DataSource` 配下に表示されます。検証済みルートごとに 1 回だけカウントし、行を返さないルートや物理行 ID 子タスクのみを生成するルートも含みます。子タスク、セグメントの読み取り、Reader の再オープンでは増加しません。v4.2.1 以降でサポートされています。 |
| Predicates | 述語式。 |
| PredicatesPartition | パーティションに適用される述語式。 |
| SharedScan | `enable_shared_scan`セッション変数が有効かどうか。 |
| ChunkBufferCapacity | チャンクバッファの容量。 |
| DefaultChunkBufferCapacity | チャンクバッファのデフォルト容量。 |
| PeakChunkBufferMemoryUsage | チャンクバッファのピークメモリ使用量。 |
| PeakChunkBufferSize | チャンクバッファのピークサイズ。 |
| PrepareChunkSourceTime | チャンクソースの準備にかかった時間。 |
| ScanTime | スキャンの累積時間。スキャン操作は非同期I/Oスレッドプールで完了します。 |
| IOTaskExecTime | I/Oタスクの実行時間。 |
| IOTaskWaitTime | IOタスクの送信成功からスケジュール実行までの待機時間。 |
| SubmitTaskCount | IOタスクが送信された回数。 |
| SubmitTaskTime | タスクの送信にかかった時間。 |
| PeakIOTasks | IOタスクのピーク数。 |
| PeakScanTaskQueueSize | IOタスクキューのピークサイズ。 |
| RuntimeFilterEvalTime | Parquetリーダー内でデコード済みの行に対してJoin Runtime Filterを評価するのにかかった時間。 |
| RuntimeFilterInputRows | ParquetリーダーのJoin Runtime Filter評価に入力された行数。 |
| RuntimeFilterOutputRows | ParquetリーダーのJoin Runtime Filter評価を通過した行数。`RuntimeFilterInputRows` との差が大きいほど、Lazy列がマテリアライズされる前に多くの行がフィルタリングされたことを意味します。 |
| ScanRangesPrunedByPartitionValue | identity パーティション値が述語または到着済みの Join Runtime Filter で除外されたため、読み取り前にスキップされた Scan Range の数。 |
| ScanRangesPrunedByFileStats | Iceberg Manifest のファイルレベルの min/max 値から、述語または到着済みの Runtime Filter（Join または Top-N）を満たす行が存在しないと判断されたため、データファイルを開く前にスキップされた Scan Range の数。Parquet および ORC ファイルのみが対象です。v4.2.1 以降でサポートされています。 |
| PaimonFSAppIOCount | Paimonファイルシステムアダプターが受け取った有効な読み取り試行回数。順次読み取り、位置指定読み取り、非同期読み取りの合計です。 |
| PaimonFSAppIOBytes | Paimonファイルシステムアダプター境界で正常に返された読み取りバイト数。 |
| PaimonFSAppIOTime | Paimonファイルシステムアダプター境界での読み取りのエンドツーエンド時間。 |
| PaimonFSIOCount | Data CacheおよびShared Buffered Input Streamより下層のファイルシステム読み取り回数。リモートオブジェクトストレージのRPC回数と一致するとは限りません。 |
| PaimonFSIOBytes | Paimon Native Scanの下層ファイルシステム読み取りで正常に返されたバイト数。 |
| PaimonFSIOTime | Paimon Native Scanの下層ファイルシステム読み取りに費やした時間。 |
| PaimonFSSequentialReadCount | Paimonファイルシステムアダプターの順次読み取り試行回数。 |
| PaimonFSSequentialReadBytes | 順次読み取りで正常に返されたバイト数。 |
| PaimonFSSequentialReadTime | 順次読み取りに費やした時間。 |
| PaimonFSPositionalReadCount | Paimonファイルシステムアダプターの位置指定読み取り試行回数。 |
| PaimonFSPositionalReadBytes | 位置指定読み取りで正常に返されたバイト数。 |
| PaimonFSPositionalReadTime | 位置指定読み取りに費やした時間。 |
| PaimonFSAsyncReadCount | Paimonファイルシステムアダプターの非同期読み取り試行回数。 |
| PaimonFSAsyncReadBytes | 非同期読み取りで正常に返されたバイト数。 |
| PaimonFSAsyncReadTime | 非同期読み取りに費やした時間。 |

### エクスチェンジオペレーター

エクスチェンジオペレーターは、BEノード間でデータを転送する役割を担っています。エクスチェンジ操作にはGATHER/BROADCAST/SHUFFLEなど複数の種類があります。

エクスチェンジオペレーターがクエリのボトルネックになりうる典型的なシナリオ：

1. ブロードキャストジョイン：小さなテーブルに適した方法です。ただし、オプティマイザーが最適でないクエリプランを選択した例外的なケースでは、ネットワーク帯域幅が大幅に増加する可能性があります。
2. シャッフル集計/ジョイン：大きなテーブルをシャッフルすると、ネットワーク帯域幅が大幅に増加する可能性があります。

#### エクスチェンジシンクオペレーター

| メトリック | 説明 |
|--------|-------------|
| ChannelNum | チャネル数。通常、チャネル数は受信者数と同じです。 |
| DestFragments | 宛先FragmentInstanceIDのリスト。 |
| DestID | 宛先ノードID。 |
| PartType | データ分散モード。UNPARTITIONED、RANDOM、HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED、および ADAPTIVE_HASH_PARTITIONED が含まれます。 |
| SerializeChunkTime | チャンクのシリアライズにかかった時間。 |
| SerializedBytes | シリアライズされたデータのサイズ。 |
| ShuffleChunkAppendCounter | PartType が HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED、または ADAPTIVE_HASH_PARTITIONED の場合のチャンクアペンド操作の回数。 |
| ShuffleChunkAppendTime | PartType が HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED、または ADAPTIVE_HASH_PARTITIONED の場合のチャンクアペンド操作にかかった時間。 |
| ShuffleHashTime | PartType が HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED、または ADAPTIVE_HASH_PARTITIONED の場合のハッシュ計算にかかった時間。 |
| RequestSent | 送信されたデータパケット数。 |
| RequestUnsent | 未送信のデータパケット数。ショートサーキットロジックがある場合にゼロ以外になります。それ以外はゼロです。 |
| BytesSent | 送信されたデータのサイズ。 |
| BytesUnsent | 未送信データのサイズ。ショートサーキットロジックがある場合にゼロ以外になります。それ以外はゼロです。 |
| BytesPassThrough | 宛先ノードが現在のノードである場合、データはネットワーク経由で転送されません。これをパススルーデータと呼びます。このメトリックはそのパススルーデータのサイズを示します。パススルーは`enable_exchange_pass_through`によって制御されます。 |
| PassThroughBufferPeakMemoryUsage | パススルーバッファのピークメモリ使用量。 |
| ShuffleChunkBufferNum | PartType が HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED、または ADAPTIVE_HASH_PARTITIONED の場合に、Sink が宛先の Pipeline Driver ごとにデータをバッファリングするために割り当てた Partial Chunk の数。Partial Chunk が解放されて再割り当てされると、宛先 Driver の数を超えます。 |
| ShuffleChunkBufferPeakMemoryUsage | これらの Partial Chunk が保持するメモリのピーク値。Partial Chunk はいっぱいになってから送信されるため、宛先が多く、DOP が高く、行が広い場合は Sink の入力全体に近づくことがあります。BE 設定項目 `exchange_sink_buffer_flush_threshold_bytes` によって制限されます。 |
| ShuffleBufferFlushCount | Partial Chunk のメモリが `exchange_sink_buffer_flush_threshold_bytes` を超え、いっぱいになる前に送信された回数。 |
| ShuffleBufferFlushRows | この早期送信で送信された行数。 |
| ShuffleBufferReleasedChunks | 早期送信の後、残りのメモリが `exchange_sink_buffer_flush_threshold_bytes` の半分を超えていたために解放された Partial Chunk の数。 |
| PeakSerializedChunkBytes | シリアライズ後（圧縮前）の Chunk サイズの最大値。 |
| PeakRequestBytes | ネットワーク経由で送信された単一リクエストのサイズの最大値（圧縮される場合は圧縮後のサイズ）。`BytesSent / RequestSent` がリクエストの平均サイズです。パススルーデータは含まれません。v4.2.1 以降でサポートされています。 |
| SinkBufferPeakMemoryUsage | Sink Buffer で送信待ちまたは送信中のリクエストが使用するメモリのピーク値。 |
| SinkBufferMemoryLimit | Sink Buffer のメモリ上限。デフォルトは `sink_buffer_mem_limit_per_driver` × 宛先の数です。上限に達すると、リクエストが完了するまで Sink はデータの受け入れを停止します。 |
| SinkBufferPeakInFlightRpcNum | 同時に実行中の RPC 数のピーク値。 |
| SinkBufferPeakRequestNum | Sink Buffer で送信待ちまたは送信中のリクエスト数のピーク値。 |
| PeakConnectionInFlightRpcNum | この Exchange が RPC を送信した時点で、その bRPC 接続上ですでに実行中だった RPC 数のピーク値。実行中の RPC は、このクエリのものか、他のクエリまたはロードのものです。`brpc_connection_type` が `single`（デフォルト）の場合、これらの RPC はこの送信と同じ接続を共有するため、送信を遅らせることがあります。`pooled` または `short` モードでは、各 RPC がそれぞれの接続を使用するため、この値は前に並んでいる RPC ではなく、宛先の負荷を示します。 |
| PeakConnectionInFlightBytes | この Exchange が RPC を送信した時点で、その接続上ですでに実行中だった RPC（リクエストと attachment）の合計サイズのピーク値。`BytesSent / RequestSent` や `PeakRequestBytes` と比較すると、小さいリクエストがはるかに大きいリクエストの後ろで待たされたかどうかを判断できます。RPC はレスポンスを受け取るまで実行中と見なされるため、受信側に到達したもののバックプレッシャーによりレスポンスが保留されているデータも含まれます。`pooled` および `short` モードでの意味は `PeakConnectionInFlightRpcNum` と同じです。 |
| CompressTime | 圧縮時間。 |
| CompressedInputBytes | 実際に圧縮器へ入力されたシリアライズ済み（圧縮前）データのサイズ。アダプティブ圧縮戦略によってスキップされた chunk は含まれません。`CompressedInputBytes / CompressedBytes` が圧縮率であり、`SerializedBytes - CompressedInputBytes` が圧縮されなかったデータのサイズです。 |
| CompressedBytes | 圧縮データのサイズ。実際に圧縮された chunk のみが対象です。 |
| OverallThroughput | スループット率。 |
| NetworkTime | データパケット転送にかかった時間（受信後の処理時間を除く）。 |
| NetworkBandwidth | 推定ネットワーク帯域幅。 |
| WaitTime | `BufferFullTime` と `PendingFinishTime` の合計。 |
| BufferFullTime | 送信側バッファが満杯だった時間の記録済み累計。`WaitTime` の子メトリック。 |
| PendingFinishTime | シンクバッファが終了処理を開始してからプロファイル更新時点までの経過時間。終了処理の開始前はゼロ。`WaitTime` の子メトリックであり、Pipeline レベルの同名メトリックとは別に計測されます。 |
| OverallTime | 転送プロセス全体の合計時間。つまり、最初のデータパケットの送信から最後のデータパケットの正常受信確認までの時間。 |
| RpcAvgTime | RPCの平均時間。 |
| RpcCount | RPCの総数。 |
| SkewRebalancePassCount | スキューパーティションリバランサーが `connector_sink_skew_rebalance_min_data_processed` を超えた後に実際に実行したリバランスパスの回数。PartType が ADAPTIVE_HASH_PARTITIONED かつ ChannelNum > 1 の場合にのみ出力されます。 |
| SkewRebalanceSpreadEvents | リバランサーがホットな論理パーティションに追加のダウンストリームタスクを割り当てた回数。均一なワークロードでは 0 のままになります。PartType が ADAPTIVE_HASH_PARTITIONED かつ ChannelNum > 1 の場合にのみ出力されます。 |
| SkewRebalanceBackpressureSkipped | ダウンストリームのバックプレッシャーゲート（ビジーな宛先が輻輳していない、または候補ターゲットがすべて輻輳している）により分散が抑制されたリバランスパス回数。PartType が ADAPTIVE_HASH_PARTITIONED かつ ChannelNum > 1 の場合にのみ出力されます。 |
| SkewRebalanceBackpressureEarlyTriggers | `connector_sink_skew_rebalance_min_data_processed` に達する前に、宛先ごとの `SinkBuffer` 連続輻輳によって早期トリガーされたリバランスパス回数。PartType が ADAPTIVE_HASH_PARTITIONED かつ ChannelNum > 1 の場合にのみ出力されます。 |
| SkewRebalanceMaxAssignedTasks | 単一の論理パーティションに割り当てられたダウンストリームタスクの最大数。分散が発生していない場合は 1 です。PartType が ADAPTIVE_HASH_PARTITIONED かつ ChannelNum > 1 の場合にのみ出力されます。 |
| SkewRebalanceSpreadPartitionCount | 複数のダウンストリームタスクに分散された一意の論理パーティション数。PartType が ADAPTIVE_HASH_PARTITIONED かつ ChannelNum > 1 の場合にのみ出力されます。 |
| SkewRebalanceDataProcessed | BE 内で共有されるリバランサーがすべてのローカルシンクドライバから観測した累積データ量（バイト単位）。PartType が ADAPTIVE_HASH_PARTITIONED かつ ChannelNum > 1 の場合にのみ出力されます。 |

#### エクスチェンジソースオペレーター

| メトリック | 説明 |
|--------|-------------|
| RequestReceived | 受信したデータパケットのサイズ。 |
| BytesReceived | 受信したデータのサイズ。 |
| DecompressChunkTime | チャンクの解凍にかかった時間。 |
| DeserializeChunkTime | チャンクのデシリアライズにかかった時間。 |
| ClosureBlockCount | ブロックされたクロージャの数。 |
| ClosureBlockTime | クロージャのブロック時間。 |
| ReceiverProcessTotalTime | 受信側の処理にかかった合計時間。 |
| WaitLockTime | ロック待機時間。 |

### 集計オペレーター

**メトリックリスト**

| メトリック | 説明 |
|--------|-------------|
| `GroupingKeys` | `GROUP BY`列。 |
| `AggregateFunctions` | 集計関数の計算にかかった時間。 |
| `AggComputeTime` | AggregateFunctions + Group Byの時間。 |
| `ChunkBufferPeakMem` | チャンクバッファのピークメモリ使用量。 |
| `ChunkBufferPeakSize` | チャンクバッファのピークサイズ。 |
| `ExprComputeTime` | 式計算の時間。 |
| `ExprReleaseTime` | 式解放の時間。 |
| `GetResultsTime` | 集計結果の抽出にかかった時間。 |
| `HashTableSize` | ハッシュテーブルのサイズ。 |
| `HashTableMemoryUsage` | ハッシュテーブルのメモリサイズ。 |
| `HashTableHandOffCount` | `force_preaggregation` モードで、128 MB を超え集計効果が低いハッシュテーブルが、拡張せずに部分的に集計された結果を下流に送った回数。 |
| `LimitedMemoryBudget` | 事前集計オペレーターが低メモリモードに入った後、各オペレーターのハッシュテーブルが使用できるメモリ。これを超えると、結果が下流に送られ、ハッシュテーブルが再構築される。 |
| `InputRowCount` | 入力行数。 |
| `AutoGrowChunkCount` | Autoモードにおいて、すべてのグループがハッシュテーブルに収まると推定され、ハッシュテーブルを拡張するために集計された Chunk の数。BE 設定項目 `streaming_agg_auto_grow_max_bytes` を参照してください。 |
| `PassThroughRowCount` | Autoモードにおいて、集計率が低くストリーミングモードへ劣化した後にストリーミングモードで処理されたデータ行数。 |
| `ResultAggAppendTime` | 集計結果列の追加にかかった時間。 |
| `ResultGroupByAppendTime` | Group By列の追加にかかった時間。 |
| `ResultIteratorTime` | ハッシュテーブルの反復にかかった時間。 |
| `StreamingTime` | ストリーミングモードでの処理時間。 |

### ジョインオペレーター

**メトリックリスト**

| メトリック | 説明 |
|--------|-------------|
| `DistributionMode` | 分散タイプ。BROADCAST、PARTITIONED、COLOCATEなどが含まれます。 |
| `JoinPredicates` | ジョイン述語。 |
| `JoinType` | ジョインタイプ。 |
| `BuildBuckets` | ハッシュテーブルのバケット数。 |
| `BuildKeysPerBucket` | ハッシュテーブルの各バケットあたりのキー数。 |
| `BuildConjunctEvaluateTime` | ビルドフェーズ中の結合評価にかかった時間。 |
| `BuildHashTableTime` | ハッシュテーブルの構築にかかった時間。 |
| `ProbeConjunctEvaluateTime` | プローブフェーズ中の結合評価にかかった時間。 |
| `SearchHashTableTimer` | ハッシュテーブルの検索にかかった時間。 |
| `CopyRightTableChunkTime` | 右テーブルからチャンクをコピーするのにかかった時間。 |
| `OutputBuildColumnTime` | ビルド側の列を出力するのにかかった時間。 |
| `OutputProbeColumnTime` | プローブ側の列を出力するのにかかった時間。 |
| `HashTableMemoryUsage` | ハッシュテーブルのメモリ使用量。 |
| `RuntimeFilterBuildTime` | ランタイムフィルターの構築にかかった時間。 |
| `RuntimeFilterNum` | ランタイムフィルターの数。 |

### ウィンドウ関数オペレーター

| メトリック | 説明 |
|--------|-------------|
| `ProcessMode` | 実行モード。2つの部分を含みます：最初の部分はMaterializingとStreaming、2番目の部分はCumulative、RemovableCumulative、ByDefinitionです。 |
| `ComputeTime` | ウィンドウ関数の計算にかかった時間。 |
| `PartitionKeys` | パーティション列。 |
| `AggregateFunctions` | 集計関数。 |
| `ColumnResizeTime` | 列のリサイズにかかった時間。 |
| `PartitionSearchTime` | パーティション境界の検索にかかった時間。 |
| `PeerGroupSearchTime` | ピアグループ境界の検索にかかった時間。ウィンドウタイプが`RANGE`の場合にのみ意味があります。 |
| `PeakBufferedRows` | バッファ内の行数のピーク値。 |
| `RemoveUnusedRowsCount` | 未使用バッファが削除された回数。 |
| `RemoveUnusedTotalRows` | 未使用バッファから削除された行の総数。 |

### ソートオペレーター

| メトリック | 説明 |
|--------|-------------|
| `SortKeys` | ソートキー。 |
| `SortType` | クエリ結果のソート方法：完全ソートまたは上位N件のソート。 |
| `MaxBufferedBytes` | バッファリングされたデータのピークサイズ。 |
| `MaxBufferedRows` | バッファリングされた行数のピーク値。 |
| `NumSortedRuns` | ソート済みランの数。 |
| `BuildingTime` | ソート中に内部データ構造を維持するのにかかった時間。 |
| `MergingTime` | ソート中にソート済みランをマージするのにかかった時間。 |
| `SortingTime` | ソートにかかった時間。 |
| `OutputTime` | 出力ソート済みシーケンスの構築にかかった時間。 |

### マージオペレーター

| メトリック | 説明 | レベル |
|--------|-------------|-------|
| `Limit` | リミット。 | プライマリ |
| `Offset` | オフセット。 | プライマリ |
| `StreamingBatchSize` | ストリーミングモードでマージを実行する際の1回のマージ操作あたりの処理データサイズ。 | プライマリ |
| `LateMaterializationMaxBufferChunkNum` | 遅延マテリアライゼーションが有効な場合のバッファ内チャンクの最大数。 | プライマリ |
| `OverallStageCount` | 全ステージの合計実行回数。 | プライマリ |
| `OverallStageTime` | 各ステージの合計実行時間。 | プライマリ |
| `1-InitStageCount` | Initステージの実行回数。 | セカンダリ |
| `2-PrepareStageCount` | Prepareステージの実行回数。 | セカンダリ |
| `3-ProcessStageCount` | Processステージの実行回数。 | セカンダリ |
| `4-SplitChunkStageCount` | SplitChunkステージの実行回数。 | セカンダリ |
| `5-FetchChunkStageCount` | FetchChunkステージの実行回数。 | セカンダリ |
| `6-PendingStageCount` | Pendingステージの実行回数。 | セカンダリ |
| `7-FinishedStageCount` | Finishedステージの実行回数。 | セカンダリ |
| `1-InitStageTime` | Initステージの実行時間。 | セカンダリ |
| `2-PrepareStageTime` | Prepareステージの実行時間。 | セカンダリ |
| `3-ProcessStageTime` | Processステージの実行時間。 | セカンダリ |
| `4-SplitChunkStageTime` | Splitステージにかかった時間。 | セカンダリ |
| `5-FetchChunkStageTime` | Fetchステージにかかった時間。 | セカンダリ |
| `6-PendingStageTime` | Pendingステージにかかった時間。 | セカンダリ |
| `7-FinishedStageTime` | Finishedステージにかかった時間。 | セカンダリ |
| `LateMaterializationGenerateOrdinalTime` | 遅延マテリアライゼーション中に序数列を生成するのにかかった時間。 | ターシャリ |
| `SortedRunProviderTime` | Processステージ中にプロバイダーからデータを取得するのにかかった時間。 | ターシャリ |

### テーブル関数オペレーター

| メトリック | 説明 |
|--------|-------------|
| `TableFunctionExecTime` | テーブル関数の計算時間。 |
| `TableFunctionExecCount` | テーブル関数の実行回数。 |

### プロジェクトオペレーター

Project Operatorは`SELECT <expr>`の実行を担当します。クエリに高コストな式が含まれている場合、このオペレーターは大幅な時間を要することがあります。

| メトリック | 説明 |
|--------|-------------|
| `ExprComputeTime` | 式の計算時間。 |
| `CommonSubExprComputeTime` | 共通部分式の計算時間。 |

### AI Project Operator

AI Project はモデルを非同期で呼び出します。Source Operator は `UniqueMetrics` に次の固定カウンターを公開します。各 Driver は自身の終了済みタスクのみを報告し、Profile の更新では累積値を置き換えます。

| メトリクス | 単位 | 説明 |
|------------|------|------|
| `AITaskCount` | タスク | 成功、行レベルの失敗、キャンセルを含む終了済み Dispatcher タスク数。SQL NULL 行とタスク送信前の拒否は含みません。 |
| `AIRequestCount` | リクエスト | 再試行を含む、HTTP クライアントが受け付けた送信数。拒否された送信は含みません。 |
| `AIRetryCount` | リクエスト | HTTP クライアントが受け付けた再試行の送信数。 |
| `AITimeoutCount` | イベント | 受け付けたリクエストについて Dispatcher が記録したタイムアウトイベント数。 |
| `AIErrorCount` | タスク | サニタイズされた行レベルの失敗で終了したタスク数。ライフサイクルによるキャンセルは含みません。 |
| `AIHttpTime` | 時間 | HTTP 送信からトランスポートコールバックまでの累積時間。再試行の待機、レスポンス解析、完了キューの待機は含みません。 |
| `AIPromptTokens` | トークン | プロバイダーが有効な値として報告した入力トークン数の合計。 |
| `AICompletionTokens` | トークン | プロバイダーが有効な値として報告した出力トークン数の合計。 |
| `AITotalTokens` | トークン | プロバイダーが報告した合計トークン数の合計。入力と出力から補完しません。 |
| `AIPromptUsageCount` | レスポンス | 明示的なゼロを含め、有効な入力トークン数を報告した解析済みレスポンス数。 |
| `AICompletionUsageCount` | レスポンス | 明示的なゼロを含め、有効な出力トークン数を報告した解析済みレスポンス数。 |
| `AITotalUsageCount` | レスポンス | 明示的なゼロを含め、有効な合計トークン数を報告した解析済みレスポンス数。 |

`AIHttpTime` を含むすべてのカウンターは Driver 間で合計されます。リクエストは並行して実行されるため、累積 HTTP 時間はクエリの実経過時間を超える場合があります。統計はタスク終了時に公開され、実行中のタスクはまだ含まれません。

AI カウンターは Profile の飽和加算を明示的に使用し、合計が符号付き 64 ビット整数の上限に達すると、その値を維持してオーバーフローを防ぎます。Profile のマージに参加するすべての BE と FE が、このオプションの戦略をサポートする必要があります。ローリングアップグレード中、旧ノードはこの戦略を無視して従来のマージ動作を維持します。他のカウンターの集計方針は変更されません。

トークン値と対応する UsageCount がともにゼロの場合、消費量がゼロではなく**未報告**を意味します。UsageCount が正でも全レスポンスを網羅するとは限りません。欠落、不正、未解析の使用量はフィールドごとに除外されます。これらは観測済みの実行統計であり、トークン推定や厳密な課金台帳ではありません。Query Statistics と Audit は既存の転送・失敗処理を使用し、Profile の有効化に依存しません。プロンプト、レスポンス本文、認証情報、モデル識別子は含みません。

### LocalExchange Operator

| メトリック | 説明 |
|--------|-------------|
| Type | ローカルエクスチェンジのタイプ。`Passthrough`、`Partition`、`Broadcast`を含む。 |
| `ShuffleNum` | シャッフルの回数。このメトリックは`Type`が`Partition`の場合にのみ有効です。 |
| `LocalExchangePeakMemoryUsage` | ピークメモリ使用量。 |
| `LocalExchangePeakBufferSize` | バッファのピークサイズ。 |
| `LocalExchangePeakBufferMemoryUsage` | バッファのピークメモリ使用量。 |
| `LocalExchangePeakBufferChunkNum` | バッファ内のチャンクのピーク数。 |
| `LocalExchangePeakBufferRowNum` | バッファ内の行のピーク数。 |
| `LocalExchangePeakBufferBytes` | バッファ内のデータのピークサイズ。 |
| `LocalExchangePeakBufferChunkSize` | バッファ内のチャンクのピークサイズ。 |
| `LocalExchangePeakBufferChunkRowNum` | バッファ内のチャンクあたりの行のピーク数。 |
| `LocalExchangePeakBufferChunkBytes` | バッファ内のチャンクあたりのデータのピークサイズ。 |
| `FileShuffleAssignedKeys` | このオペレーターが Sink ドライバーに割り当てたデータファイル（またはそのセグメント）の数。1 つのパーティションを複数の Sink ドライバーに分散して書き込む Iceberg V2 の UPDATE および MERGE INTO ステートメントにのみ適用されます。 |
| `FileShuffleUnassignedRows` | 割り当て済みのデータファイルまたはセグメントが多すぎるため、代わりにハッシュ値で Sink ドライバーに振り分けられた更新行または削除行の数。 |

### OlapTableSink Operator

OlapTableSink Operatorは`INSERT INTO <table>`操作の実行を担当します。

:::tip

- `OlapTableSink`の`PushChunkNum`メトリックのMaxとMinの値の差が大きい場合、上流オペレーターにデータスキューが発生していることを示しており、ロードパフォーマンスのボトルネックにつながる可能性があります。
- `RpcClientSideTime`は`RpcServerSideTime`にネットワーク転送時間とRPCフレームワーク処理時間を加えたものです。`RpcClientSideTime`と`RpcServerSideTime`の間に大きな差がある場合は、圧縮を有効にして転送時間を短縮することを検討してください。
:::

| メトリック | 説明 |
|--------|-------------|
| `IndexNum` | 宛先テーブルに作成された同期マテリアライズドビューの数。 |
| `ReplicatedStorage` | Single Leader Replicationが有効かどうか。 |
| `TxnID` | ロードトランザクションのID。 |
| `RowsRead` | 上流オペレーターから読み取られた行数。 |
| `RowsFiltered` | データ品質が不十分なためにフィルタリングされた行数。 |
| `RowsReturned` | 宛先テーブルに書き込まれた行数。 |
| `RpcClientSideTime` | クライアント側で記録されたロードの合計RPC時間消費。 |
| `RpcServerSideTime` | サーバー側で記録されたロードの合計RPC時間消費。 |
| `PrepareDataTime` | データ形式変換およびデータ品質チェックを含む、データ準備フェーズの合計時間消費。 |
| `SendDataTime` | データのシリアライズと圧縮、および送信キューへのタスク送信にかかる時間を含む、データ送信のローカル時間消費。 |
| `RawInputBytes` | シリアライズに渡されたチャンクデータのメモリ上のサイズ。 |
| `SerializedBytes` | 圧縮前のシリアライズされたチャンクデータのサイズ。`load_transmission_compression_type`のデフォルトは`NO_COMPRESSION`であるため、通常はネットワークに送信されるバイト数と一致します。 |
| `CompressedInputBytes` | 実際に圧縮器へ入力されたシリアライズ済み（圧縮前）データのサイズ。圧縮が無効な場合や、入力が RPC 圧縮のサイズ上限を超えてスキップされたチャンクは含まれません。 |
| `CompressedBytes` | 圧縮データのサイズ。実際に圧縮されたチャンクのみが対象のため、デフォルトの`NO_COMPRESSION`ではこのメトリックと`CompressedInputBytes`はいずれも`0`になります。`CompressedInputBytes / CompressedBytes`が圧縮率であり、`SerializedBytes - CompressedInputBytes`が圧縮されなかったデータのサイズです。 |

### スピルメトリクス

クエリがメモリ上限を超えると、スピル可能なオペレーターは中間結果をローカルディスクまたはリモートストレージに書き出します。これらのオペレーターはいずれも、自身のプロファイル内に同じカウンターグループ `SpillStatistics` を出力します。対象となるのは、スピル可能な集計および DISTINCT オペレーター、ハッシュジョインとネステッドループジョインの build / probe オペレーター、そしてソートオペレーターです。

どのカウンターが非ゼロになるかは、オペレーターが使用する 3 種類のライターのいずれかによって決まります。

- **ソートライター**：`GROUP BY` 式でソートするブロッキング集計オペレーターおよびブロッキング `DISTINCT` オペレーターと、`ORDER BY` 式でソートするソートオペレーターが使用します。MemTable はソートされた後、1 つのソート済み block group として書き出され、一定数たまると再度マージされます。コンパクションの段階を持つのはこのライターだけです。`SortChunkTime` と `MaterializeChunkTime` が非ゼロになるのはここだけであり、`CompactTime`、`CompactMergeTime`、`CompactCount`、`CompactBlockCount`、`CompactBytesRead`、`CompactBytesWritten` も同様です。ただし後者は block compaction が有効な場合に限られ、現時点ではブロッキング集計オペレーターとソートオペレーターが該当します。
- **パーティションライター**：ハッシュジョインの build / probe オペレーターと、パーティション単位の集計および `DISTINCT` オペレーターが使用します。行はハッシュでパーティション分割され、パーティションごとに書き出されます。コンパクションの段階はありません。MemTable の上限を超えたパーティションは 2 つに分割され、その処理は `FlushTime` ではなく `SplitPartitionTime` に計上されます。`ShuffleTime`、`SplitPartitionTime`、`PartitionWriterPeakMemoryBytes`、および `SkewMemTable*` 系のカウンターが非ゼロになるのはここだけです。
- **非ソートライター**：ネステッドループジョインの build / probe オペレーターが使用します。MemTable はそのまま書き出され、ソートもパーティション分割もコンパクションも行われません。

`FlushMemTableTime` は最初の書き出しを計測するもので、ソートライターと非ソートライターが報告します。パーティションライターにはこの段階がないため、値は 0 のままです。

#### カウンターの階層

```text
SpillStatistics
├── AppendDataTime
├── RowsSpilled
├── FlushTime
│   ├── FlushMemTableTime
│   └── CompactTime
│       └── CompactMergeTime
├── WriteIOTime
│   ├── LocalWriteIOTime
│   └── RemoteWriteIOTime
├── RowsRestored
├── RestoreTime
├── ReadIOTime
│   ├── LocalReadIOTime
│   └── RemoteReadIOTime
├── BytesFlush
│   ├── BytesFlushToLocalDisk
│   └── BytesFlushToRemoteStorage
├── BytesRestore
│   ├── BytesRestoreFromLocalDisk
│   └── BytesRestoreFromRemoteStorage
├── SerializeTime
├── DeserializeTime
├── MemTablePeakMemoryBytes
├── InputStreamPeakMemoryBytes
├── SortChunkTime
├── MaterializeChunkTime
├── ShuffleTime
├── SplitPartitionTime
├── PartitionWriterPeakMemoryBytes
├── RowsRestoreFromMemTable
├── BytesRestoreFromMemTable
├── BlockCount
│   ├── LocalBlockCount
│   └── RemoteBlockCount
├── ReadIOCount
│   ├── LocalReadIOCount
│   └── RemoteReadIOCount
├── CompactCount
├── CompactBlockCount
├── CompactBytesRead
├── CompactBytesWritten
├── FlushIOTaskCount
├── PeakFlushIOTaskCount
├── RestoreIOTaskCount
├── PeakRestoreIOTaskCount
├── MemTableFinalizeTime
├── FlushIOTaskYieldCount
├── RestoreIOTaskYieldCount
└── SkewMemTableCount / SkewMemTableSkewRatio / SkewMemTableMergeTime /
    SkewMemTableInputRows / SkewMemTableOutputRows /
    SkewMemTableInputBytes / SkewMemTableOutputBytes
```

この階層における親子関係が「含む」を意味するのは、説明にそう書かれている場合だけです。階層上は兄弟でも時間的には重なるカウンターがいくつかあります。同じ処理が複数のカウンターに計上されるためです。詳細は [カウンター同士の重なり](#カウンター同士の重なり) を参照してください。

:::note
クエリのスピルにおいて、`WriteIOTime`、`ReadIOTime`、`BytesFlush`、`BytesRestore`、`BlockCount`、`ReadIOCount` はグループ化のための行です。値は常に block の配置先に対応する `Local...` または `Remote...` の子カウンターに計上され、親の行は `0` のままです。合計を見る場合は子カウンターを参照してください。
:::

#### データの受け取り

これらのカウンターはオペレーター自身のスレッドに計上されるため、オペレーターの処理時間に含まれます。

| メトリック | 説明 | ライター |
|--------|-------------|------|
| `AppendDataTime` | チャンクをスピラーに受け取る時間。メモリ上の MemTable への追加と、パーティション経路では各パーティションへの行の振り分けを含みます。 | 共通 |
| `RowsSpilled` | スピラーが受け取った行数。 | 共通 |
| `ShuffleTime` | 各行の所属パーティションを計算し、対応するパーティションの MemTable へコピーする時間。`AppendDataTime` に含まれます。 | パーティション |
| `SortChunkTime` | 満杯になった MemTable をソートキーで並べ替える時間。フラッシュの契機で、フラッシュタスクの投入前に計上されます。 | ソート |
| `MaterializeChunkTime` | ソートで得た permutation からソート済みチャンクを組み立て直す時間。`SortChunkTime` と同じタイミングで計上されます。 | ソート |
| `MemTablePeakMemoryBytes` | MemTable が使用したメモリのピーク。 | 共通 |
| `PartitionWriterPeakMemoryBytes` | パーティションライターが全パーティション合計で使用したメモリのピーク。 | パーティション |
| `SkewMemTableCount` | 単一の GROUP BY 値が偏って多いためにマージされた MemTable の数。オペレーターがスキュー用のコンパクターを提供している場合に限ります。 | パーティション |
| `SkewMemTableSkewRatio` | そのマージで削減された MemTable バイト数の割合。観測された最小値が記録されます。 | パーティション |
| `SkewMemTableMergeTime` | 偏った MemTable をマージする時間。 | パーティション |
| `SkewMemTableInputRows` / `SkewMemTableOutputRows` | スキューマージ前後の行数。 | パーティション |
| `SkewMemTableInputBytes` / `SkewMemTableOutputBytes` | スキューマージ前後の MemTable バイト数。 | パーティション |

#### データの書き出し

これらのカウンターはスピル I/O スレッドに計上されます。非同期に実行されるためオペレーターの処理時間には直接加算されず、オペレーターが空き MemTable を待たされたときにクエリを遅くします。

| メトリック | 説明 | ライター |
|--------|-------------|------|
| `FlushTime` | フラッシュタスク全体の時間。ソートライターでは `FlushMemTableTime` と `CompactTime` の合計、非ソートライターでは `FlushMemTableTime` そのもの、パーティションライターでは満杯になったパーティションを 1 つずつ書き出す時間であり、サブステージはありません。 | 共通 |
| `FlushMemTableTime` | 1 つの MemTable を新しい block group として書き出す時間。 | ソート・非ソート |
| `CompactTime` | 複数のソート済み block group を 1 つにマージする時間。block compaction が無効な場合や、block group 数がマージのしきい値に達しない場合は 0 になります。 | ソート |
| `CompactMergeTime` | マージそのものの時間。ソートキーの比較とマージ後のチャンクの組み立てです。 | ソート |
| `MemTableFinalizeTime` | MemTable 自身のシリアライズループの時間。ソートライターと非ソートライターでは `FlushMemTableTime` の内側、パーティションライターでは `FlushTime` の直下で実行されます。 | 共通 |
| `SerializeTime` | 書き出し前にチャンクをシリアライズする時間。 | 共通 |
| `WriteIOTime` | block への追加とフラッシュに要した時間。`LocalWriteIOTime` と `RemoteWriteIOTime` の子カウンターを参照してください。 | 共通 |
| `BytesFlush` | 書き出したバイト数。`BytesFlushToLocalDisk` と `BytesFlushToRemoteStorage` の子カウンターを参照してください。 | 共通 |
| `BlockCount` | 確保した block の数。`LocalBlockCount` と `RemoteBlockCount` の子カウンターを参照してください。 | 共通 |
| `FlushIOTaskCount` | 投入されたフラッシュ I/O タスクの数。 | 共通 |
| `PeakFlushIOTaskCount` | 同時に実行されたフラッシュタスク数のピーク。 | 共通 |
| `FlushIOTaskYieldCount` | フラッシュタスクがタイムスライスを使い切り、続きを実行するために再投入された回数。 | 共通 |
| `SplitPartitionTime` | MemTable の上限を超えたパーティションを分割する時間。対象パーティションの読み戻しと、分割後の 2 つの書き出しを含みます。`FlushTime` には含まれません。 | パーティション |

#### コンパクション

| メトリック | 説明 | ライター |
|--------|-------------|------|
| `CompactCount` | コンパクションの実行回数。 | ソート |
| `CompactBlockCount` | それらの実行が取り込んだ **block group** の数。名前が紛らわしいですが、block ではなく block group を数えます。 | ソート |
| `CompactBytesRead` | コンパクションが読み戻したバイト数。`BytesRestore` の一部です。 | ソート |
| `CompactBytesWritten` | コンパクションが書き直したバイト数。`BytesFlush` の一部です。 | ソート |

#### データの読み戻し

| メトリック | 説明 | ライター |
|--------|-------------|------|
| `RestoreTime` | プリフェッチバッファから次のチャンクを取り出し、次のプリフェッチを開始する時間。オペレーター自身のスレッドに計上されます。 | 共通 |
| `RowsRestored` | オペレーターに返された行数。 | 共通 |
| `DeserializeTime` | block から読み戻したチャンクをデシリアライズする時間。 | 共通 |
| `ReadIOTime` | block の読み取りに要した時間。`LocalReadIOTime` と `RemoteReadIOTime` の子カウンターを参照してください。 | 共通 |
| `ReadIOCount` | 読み取り操作の回数。`LocalReadIOCount` と `RemoteReadIOCount` の子カウンターを参照してください。 | 共通 |
| `BytesRestore` | 読み戻したバイト数。`BytesRestoreFromLocalDisk` と `BytesRestoreFromRemoteStorage` の子カウンターを参照してください。 | 共通 |
| `InputStreamPeakMemoryBytes` | プリフェッチ済みでまだ消費されていないチャンクが使用したメモリのピーク。 | 共通 |
| `RestoreIOTaskCount` | 投入されたリストア I/O タスクの数。 | 共通 |
| `PeakRestoreIOTaskCount` | 同時に実行されたリストアタスク数のピーク。 | 共通 |
| `RestoreIOTaskYieldCount` | リストアタスクがタイムスライスを使い切り、続きを実行するために再投入された回数。 | 共通 |
| `RowsRestoreFromMemTable` / `BytesRestoreFromMemTable` | メモリ上に残ったままのパーティションから直接行を返すケース向けに用意されたカウンター。現在の実装では更新されないため、常に `0` です。 | パーティション |

#### カウンター同士の重なり

同じ処理を対象とするカウンターがいくつかあるため、単純に足し合わせると二重計上になります。

- `MemTableFinalizeTime` は、その MemTable を書き出す際の `SerializeTime` と書き込み I/O をすでに含んでいます。追加のコストではなく、ステージの区切りです。
- `SerializeTime`、`WriteIOTime`、`BytesFlush` は、最初の書き出しとコンパクションによる書き直しの両方を計上します。`BytesFlush` のうちコンパクション分が `CompactBytesWritten` です。
- `DeserializeTime`、`ReadIOTime`、`ReadIOCount`、`BytesRestore` はリストアとコンパクションで共有されます。コンパクションも同じ経路で入力を読み戻すためです。`BytesRestore` のうちコンパクション分が `CompactBytesRead` であり、これを差し引いた分がリストア自身の読み取り量です。
- `CompactMergeTime` は `DeserializeTime` や `ReadIOTime` と重なり**ません**。マージはプリフェッチ済みの入力バッファからチャンクを受け取るだけであり、そのバッファを満たす読み取り I/O とデシリアライズは別に計時されています。

#### カウンターの読み方

1. **まず `FlushTime` を見ます。** スピルがクエリのボトルネックになっている場合、`FlushTime` はこのグループで最大の値になることが多く、上流オペレーターの待ち時間もこれに近い値になります。

2. **`FlushTime` を 2 つのステージに分解します**（ソートライターのみ）:
   `FlushTime` = `FlushMemTableTime` + `CompactTime`

   - `FlushMemTableTime` が大半を占める場合、コストは最初の書き出しにあります。`SerializeTime` と `LocalWriteIOTime` / `RemoteWriteIOTime` を比べてシリアライズによる CPU 負荷かデバイスの遅さかを見分け、`BytesFlush` でデータ量を確認します。テーブルの列が多い場合や、列の大半が NULL の場合は、シリアライズ側が大きくなりがちです。
   - `CompactTime` が大半を占める場合、ソート済み block group が次々にマージのしきい値に達し、同じデータが繰り返し書き直されています。`CompactCount` が実行回数、`CompactBlockCount` がそこで取り込まれた block group の数です。`CompactBytesRead` / `CompactBytesWritten` を `BytesRestore` / `BytesFlush` と比べると、コンパクションによる書き込み増幅が分かります。両者が近いほど、I/O の大半が処理を進めるためではなく書き直しに費やされています。

3. **`CompactTime` の中の `CompactMergeTime` を見ます。** これはマージそのものなので、その比率からコンパクションのどこで詰まっているかが分かります。

   - 比率が高い場合、マージが CPU バウンドです。ソート列が多い、チャンクが大きい、一度にマージする本数が多いといった要因で、キー比較とチャンク組み立てのコストが増えます。
   - 比率が低い場合、マージは入力または出力を待っています。`CompactTime` の残りは読み取り側（`ReadIOTime`、`DeserializeTime`）か書き込み側（`SerializeTime`、`WriteIOTime`）にあり、これらのカウンターで判別できます。

4. **並行度の頭打ちを確認します。** `PeakFlushIOTaskCount` と `PeakRestoreIOTaskCount` は同時に実行された I/O タスク数を示します。`FlushIOTaskYieldCount` が大きい場合、フラッシュタスクがタイムスライスを使い切って再投入を繰り返しています。

5. **重なり合うカウンターを足し合わせないでください。** このグループを `FlushTime` の内訳として扱う前に、[カウンター同士の重なり](#カウンター同士の重なり) を確認してください。
