---
displayed_sidebar: docs
description: "BE 設定パラメーター：共有データクラスタ、データレイク統合、その他の設定項目。"
sidebar_label: "共有データ、データレイク、その他"
products: [oss, enterprise, cloud, anywhere]
---

import BEConfigMethod from '../../../_assets/commonMarkdown/BE_config_method.mdx'

import CNConfigMethod from '../../../_assets/commonMarkdown/CN_config_method.mdx'

import PostBEConfig from '../../../_assets/commonMarkdown/BE_dynamic_note.mdx'

import StaticBEConfigNote from '../../../_assets/commonMarkdown/StaticBE_config_note.mdx'

# BE 設定 - 共有データ、データレイク、その他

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
- [共有データ](#共有データ)
- [データレイク](#データレイク)
- [その他](#その他)

## 共有データ

### cloud_native_pk_index_rebuild_files_threshold

- デフォルト: 50
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: クラウドネイティブ主キーインデックスのリビルド時に許容される最大 Segment ファイル数。リビルドが必要なファイル数がこの閾値を超えた場合、StarRocks はメモリ内の MemTable を即座にフラッシュし、リプレイが必要な Segment 数を削減します。`0` に設定するとこの早期フラッシュ戦略は無効になります。
- 導入バージョン: -

### cloud_native_pk_index_rebuild_rows_threshold

- デフォルト: 10000000
- タイプ: Long
- 単位: 行
- 変更可能: Yes
- 説明: クラウドネイティブ主キーインデックスのリビルド時に許容される最大行数。リビルドが必要な行数がこの閾値を超えた場合、StarRocks はメモリ内の MemTable を即座にフラッシュし、インデックス再構築のコストを削減します。`0` に設定するとこの早期フラッシュ戦略は無効になります。`cloud_native_pk_index_rebuild_files_threshold` と連携して動作し、いずれかの閾値を超えるとフラッシュがトリガーされます。この行数には Segment の行数に加えて del ファイルに記録された tombstone（削除）行数が含まれるため、少数の大きな del ファイルを生成する削除の多いワークロードもこの閾値に計上されます。行数を記録していない旧バージョンで書き込まれた del ファイルは 0 として計上されます。
- 導入バージョン: -

### download_buffer_size

- デフォルト: 4194304
- タイプ: Int
- 単位: Bytes
- 変更可能: Yes
- 説明: スナップショットファイルをダウンロードする際に使用されるメモリ内コピー用バッファのサイズ（バイト）。SnapshotLoader::download はこの値を fs::copy に対してリモートの sequential file からローカルの writable file へ読み込む際の 1 回あたりのチャンクサイズとして渡します。帯域幅の大きいリンクでは、より大きな値にすることで syscall/IO オーバーヘッドが減りスループットが向上する可能性があります。小さい値はアクティブな転送ごとのピークメモリ使用量を削減します。注意: このパラメータはストリームごとのバッファサイズを制御するものであり、ダウンロードスレッド数を制御するものではありません — 総メモリ消費量 = download_buffer_size * number_of_concurrent_downloads です。
- 導入バージョン: v3.2.13

### graceful_exit_wait_for_frontend_heartbeat

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: Yes
- 説明: グレースフルシャットダウンを完了する前に、少なくとも1件のフロントエンドからの heartbeat 応答で SHUTDOWN 状態が返されるのを待つかどうかを決定します。有効にすると、heartbeat RPC を介して SHUTDOWN の確認が返されるまでグレースフルシャットダウン処理は継続され、フロントエンドが通常の2回のハートビート間隔内で終了状態を検出するための十分な時間を確保します。
- 導入バージョン: v3.4.5

### lake_compaction_hold_input_segments

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで、コンパクションタスクが入力 Segment オブジェクトを自身の Rowset インスタンス上でタスク終了まで保持するかどうか。保持により、垂直コンパクションのカラムグループごとのパスはメタデータキャッシュ経由で再ロードする代わりにそれらを再利用します。保持しない場合、メタデータキャッシュが全入力 Segment を保持できないとき（`lake_segment_metadata_cache_limit_percent` が小さい、またはノード上のタブレットが多い場合）、各パスが全入力 Segment を再ロード・再パースします。このコストは CPU バウンドでカラム数に比例し、ワイドテーブルのコンパクションを一桁遅くしたり、メモリ制限超過の再試行を繰り返して失敗させたりすることがあります。保持中、タスクは入力 Segment と delete vector を共有メタデータキャッシュに書き込みません。入力はコンパクション完了直後に削除されるため、キャッシュしても他のタブレットのエントリを追い出すだけだからです。メモリコストは実行中タスクごとに入力 Segment メタデータ一式で、コンパクションタスクのメモリトラッカーに計上され、タスクとともに解放されます。`false` に設定すると、共有メタデータキャッシュ経由で Segment を再利用し、そのキャッシュに入力を書き込む以前の動作に戻ります。
- 導入バージョン: v4.2

### enable_compaction_parallel_merge_init

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: コンパクションタスクの merge iterator が入力を並列にプリフィルするかどうか。マージは行を出力する前に、すべての入力からチャンクを 1 つずつ読み取る必要があります。デフォルトではこれらの最初の読み取りは順番に実行されるため、入力数の多いタスクは出力を開始する前に入力ごとに 1 回の読み取りラウンドトリップを支払うことになります。有効にすると、最初の読み取りは並列に発行され、元の順序でコミットされるため、マージ結果はシリアル実行時と同一に保たれます。コンパクションの読み取りがオブジェクトストレージに到達する共有データクラスタでの使用を推奨します。
- 導入バージョン: v4.2.1

### compaction_parallel_merge_init_threads

- デフォルト: 16
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: 単一のコンパクションマージが同時に発行できるプリフィル読み取りの最大数で、compaction_parallel_merge_init_pool_threads を上限とします。読み取りは共有のプリフィルスレッドプール（compaction_parallel_merge_init_pool_threads を参照）で実行され、各読み取りは同じプール上で入力の最初のチャンクのデコードも行います。enable_compaction_parallel_merge_init が有効な場合にのみ効果があります。
- 導入バージョン: v4.2.1

### compaction_parallel_merge_init_pool_threads

- デフォルト: 64
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: ノード上で同時実行されるすべてのコンパクションタスクの並列マージプリフィル読み取りを実行する共有プールのスレッド数です。compaction_parallel_merge_init_threads の上限にもなります。デフォルト値はタスクごとの同時発行上限より大きく、同時実行するタスクが互いの性能を薄め合わないようになっています。アイドルスレッドは 10 秒後に回収されるため、アイドル状態のノードにこの余裕分のコストは発生しません。読み取りのデコードもこのプールで行われるため、値を大きくすると IO の同時実行数だけでなく CPU とメモリの使用量も増加します。
- 導入バージョン: v4.2.1

### enable_lake_compaction_range_split

- デフォルト: true（v4.2.0: false）
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで、並列コンパクションが入力をソートキーの範囲で分割するかどうか。`true` に設定すると、並列コンパクションの各サブタスクは、すべての入力 Rowset のうち 1 つのソートキー範囲に含まれるデータを読み取り、サブタスク全体で Segment が互いに重ならない 1 つの Rowset を書き出します。範囲分割は、すべての入力 Segment がソートキーの上下限を記録している場合にのみ適用されます。それ以外の場合、または `false` に設定した場合、並列コンパクションは Rowset 単位でグループ化するか、大きな Rowset を Segment のインデックスで分割し、サブタスクの出力は互いに重なることがあります。タブレットあたりのサブタスクの最大数は、テーブルプロパティ `lake_compaction_max_parallel` で設定します。v4.2.0 ではデフォルト値は `false` で、v4.2.1 以降は `true` に変更されました。
- 導入バージョン: v4.2

### lake_compaction_stream_buffer_size_bytes

- デフォルト: 1048576
- タイプ: Int
- 単位: バイト
- 変更可能: はい
- 説明: 共有データクラスタでのクラウドネイティブテーブルコンパクションのためのリーダーのリモート I/O バッファサイズ。デフォルト値は 1MB です。この値を増やすことでコンパクションプロセスを加速できます。
- 導入バージョン: v3.2.3

### lake_dump_tablet_metadata_per_request_memory_limit_bytes

- デフォルト: 268435456
- タイプ: Long
- 単位: バイト
- 変更可能: はい
- 説明: CN が 1 件の `/api/cloudnative/dump_tablet_metadata` リクエストを同期処理するときの追跡対象メモリ予算です。バイト単位の厳密な上限ではなく、標準の MemTracker の集計粒度を使用します。メタデータの検査、機密フィールドのマスキング、JSON シリアライズを対象としますが、CN のメタデータキャッシュに既に格納されているメタデータと非同期 HTTP 出力バッファは対象外です。各リクエストは受付時に取得した値を使用します。この値が `0` 以下の場合、新しいリクエストは fail-closed で拒否されます。
- 導入バージョン: v4.1.7

### lake_dump_tablet_metadata_per_request_json_size_limit_bytes

- デフォルト: 33554432
- タイプ: Long
- 単位: バイト
- 変更可能: はい
- 説明: 1 件の `/api/cloudnative/dump_tablet_metadata` リクエストが返す完全な JSON レスポンスの最大バイト数です。HTTP 出力バッファへ渡す前にサイズを検査します。各リクエストは受付時に取得した値を使用します。この値が `0` 以下の場合、新しいリクエストは fail-closed で拒否されます。
- 導入バージョン: v4.1.7

### lake_dump_tablet_metadata_max_concurrency

- デフォルト: 1
- タイプ: Int
- 単位: リクエスト
- 変更可能: はい
- 説明: 1 台の CN で同時に受け付ける `/api/cloudnative/dump_tablet_metadata` リクエスト数の上限です。各リクエストは HTTP request が解放されるまで 1 スロットを使用します。値を増やすと新しいリクエストに直ちに反映されます。値を減らしても受付済みのリクエストはキャンセルされず、アクティブ数が新しい上限未満になるまで新しいリクエストは拒否されます。この値が `0` 以下の場合、新しいリクエストは fail-closed で拒否されます。
- 導入バージョン: v4.1.7

### lake_enable_del_file_crc_check

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタの主キーテーブルの削除ファイル (`.del`) を、トランザクションの publish または主キーインデックスの再構築時に読み戻す際、そのメタデータに記録された CRC32C で検証するかどうか。不一致が検出された場合、誤った主キーを削除する代わりに、破損エラーで操作が失敗します。このチェックサムが導入される前に書き込まれた削除ファイルはチェックサムを持たず、常に受け入れられるため、この項目は旧バージョンで書き込まれたデータには影響しません。チェックサムの書き込みはこの項目では制御されず、この項目は検証のみを制御します。
- 導入バージョン: v4.1.5

### lake_enable_pk_preserve_txn_delete_order

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタの主キーテーブルにおいて、1 つのトランザクション内での UPSERT と DELETE の順序を保持するかどうか。1 つのロードトランザクションに同一キーの `DELETE` とそれ以降の再 `UPSERT` が含まれる場合、有効にすると再 UPSERT が優先されます（共有なしクラスタの動作と一致）。デフォルトで有効です。ダウングレードの安全性のため、この修正をサポートしない BE バージョンにロールバックする（または混在クラスタで実行する）前に `false` に設定してください。有効にすると、この修正をサポートしないバージョンにロールバックした BE が誤って解釈しうるオンディスクメタデータをロードが永続化し、主キーの重複を引き起こす可能性があります。無効の場合、DELETE は従来の動作（トランザクション内のすべての UPSERT の後に適用）にフォールバックします。1 つのロードで同じキーを DELETE してから再度 UPSERT し、その DELETE と UPSERT が別々にフラッシュされる場合（大量データのロードなど）、そのキーは最終的に削除され、UPSERT は失われます。ソートキー（`ORDER BY`）が主キーと異なる主キーテーブルでは、この設定にかかわらず常に順序が保持されます。
- 導入バージョン: v4.1.4

### lake_enable_protobuf_file_checksum

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタの Tablet メタデータおよびトランザクションログファイルを、Adler-32 チェックサム付きで書き込むかどうか。これにより、これらのファイルの破損を読み取り時に検出できます。この項目の設定にかかわらず、読み取り側はチェックサムが存在する場合は常に自動的に検出して検証します。この項目は書き込み形式のみを制御します。クラスタが、チェックサム形式に対応していないバージョンへダウングレードされる可能性がある場合にのみ、この項目を `false` に設定してください。ローリングアップグレードまたはダウングレードの期間中、古い BE または CN は旧来のリーダーを使用するため、新形式で書き込まれたファイルを解析できません。
- 導入バージョン: v4.1.3

### lake_replication_enable_light_schema_change

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: Yes
- 説明: 互換性のある軽量な列追加・削除によって異なるスキーマを持つ有効な Rowset を含む、共有データクラスタ間のレプリケーションスナップショットを許可します。コピー元とコピー先の現在のスキーマは論理的に一致している必要があります。追加するスカラー列はデフォルト値または NULL を使用できる通常の値列に限ります。キー列、ソート列、型、生成列、ネスト列の UID、外部インデックス、バンドルファイル、共有または範囲 Tablet の変更はサポートされません。無効の場合、履歴スキーマを参照する有効な Rowset を含むスナップショットは拒否されます。削除済みと検証された列は Segment footer のメタデータから除去されますが、データページは書き換えられません。各レプリケーションタスクの開始時に設定値が固定されます。
- トップレベルの JSON および ARRAY 値列の削除もサポートします。これらの列を追加または再追加する場合は NULL を許容し、デフォルト値を設定しないか NULL を指定する必要があります。追加または再追加する ARRAY 列の要素はスカラー型に限ります。要素型の変更、ネストした UID の再マッピング、MAP および STRUCT 列の追加・削除はサポートしません。
- 導入バージョン: v4.2.1

**コピー先のすべての CN** がこの機能をサポートしてから有効にしてください。正規化されたレプリケーショントランザクションはコピー先スキーマを記録し、公開前にスキーマが変更された場合は公開に失敗します。この設定を無効にしても、記録済みのトランザクションのリプレイ動作は変わりません。旧バージョンの CN はこれらのログを安全にリプレイできません。ダウングレード前に保留中の正規化トランザクションを完了または中止してください。設定を無効にするだけで安全にダウングレードできるとは限りません。

### lake_enable_publish_partial_meta

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: File Bundling を有効にした共有データテーブルの Publish で、アグリゲーターが受け取れなかった可能性のある各 Tablet の結果を保持するかどうか。リクエスト到着から Publish の RPC タイムアウトに 3 秒を加えた時間を過ぎて完了した Tablet、またはリトライの Publish で処理された Tablet は、その結果をオブジェクトストレージではなく、そのノードのローカル Data Cache に保持します。以降、そのノードでのリトライはトランザクションを再適用せずにこの結果を読み取るため、遅いパーティションのリトライのたびに、完了済みの Tablet が再実行されることはありません。これらのエントリは他の Data Cache のデータと同様に退避されます。Data Cache が有効な場合にのみ機能します。すべての BE ノードと CN ノードで同じ値を設定してください。
- 導入バージョン: v4.2.1

### lake_enable_txn_vlog_group

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタの Schema Change Publish で、複数ステートメントからなるトランザクションを、ステートメント順のロググループとして独立した `{tablet}_{version}.group.vlog` ファイルに書き込むかどうか。従来の単一ログは `{tablet}_{version}.vlog` ファイルを使用します。この項目の設定にかかわらず、本バージョンの読み取り側は従来の単一ログ形式と新しいステートメントグループ形式の両方に対応します。デフォルトの `true` では、各ステートメントが自身のスキーマ、セグメント、書き換えメタデータ、削除位置を保持するため、同一トランザクション内で DELETE の後に INSERT を実行しても、部分更新メタデータの不一致により Shadow Publish が失敗することはありません。`false` に設定すると、従来のログをマージする書き込み処理に戻り、この既知の問題も再び発生します。この項目を変更しても、既に書き込まれたバージョン付きトランザクションログは変換されません。

  グループ形式の読み取りに対応していないバージョンの CN は、ステートメントグループを読み取れません。この項目が存在しない、またはデフォルトが `false` の以前のバージョンからアップグレードする場合は、アップグレードした各 CN を起動する前に `cn.conf` で `lake_enable_txn_vlog_group = false` を設定し、Publish、リプレイ、またはクリーンアップを実行する可能性のあるすべての CN のアップグレードが完了するまで `false` のままにしてください。これには、バックグラウンドのワーカーノードや、交換用ノードに使用するイメージも含まれます。その後、以下の手順で有効にしてください。以前のバージョンがグループ形式を読み取れない場合、この手順は必須です。旧バージョンの CN が残っている状態でグループ形式の書き込みを有効にすると、コミット済みトランザクションのステートメントがエラーなく失われる可能性があります。グループの書き込み側が一部のソースログを削除した後、旧 CN が残りのソースログだけでリトライして不完全な従来形式のログを書き込み、リプレイではグループファイルよりもそのログが優先されるためです。

  有効化と無効化のどちらの場合も、切り替える前に関連する Schema Change と複数ステートメントの Publish 処理を一時停止し、実行中のリクエストが完了するのを待ち、すべての対象 CN の設定を同じ値に更新してから処理を再開してください。この項目は読み取り機能の対応状況をネゴシエーションせず、クラスタ全体でのアトミックな切り替えも提供しません。

  `false` に設定すると、それ以降のグループ形式での書き込みのみが停止します。既存のグループ形式のログは変換、消費、または削除されません。グループ形式の読み取りに対応していないバージョンにダウングレードする前に、すべての対象ストレージルートの `txnlog` ディレクトリを一覧し、`*.group.vlog` ファイルが一つも残っていないことを確認してください。有効な従来形式のログと共存する未使用のグループファイルも対象です。旧バージョンの Tablet クリーンアップもこれらのファイルを走査しますが、デコードできません。ALTER が `FINISHED` になったこと、トランザクションが `VISIBLE` になったこと、または通常の Vacuum が完了したことだけでは、ファイルが残っていないとは確認できません。File Bundling が有効な場合、リプレイが成功してもこれらのログは保持され、通常の Vacuum もバージョン付きログを回収しません。残っている場合は、安全なクリーンアップが完了するまでグループ形式を読み取れるバージョンを使用し続けてください。この項目を無効にするだけでは、安全にダウングレードできません。
- 導入バージョン: v4.2.1

### lake_pk_compaction_max_input_rowsets

- デフォルト: 500
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタでの主キーテーブルコンパクションタスクで許可される最大入力 rowset 数。このパラメータのデフォルト値は v3.2.4 および v3.1.10 以降 `5` から `1000` に、v3.3.1 および v3.2.9 以降 `500` に変更されました。主キーテーブルのためのサイズ階層型コンパクションポリシーが有効になった後 (`enable_pk_size_tiered_compaction_strategy` を `true` に設定することで)、StarRocks は各コンパクションの rowset 数を制限して書き込み増幅を減らす必要がなくなります。したがって、このパラメータのデフォルト値は増加しました。
- 導入バージョン: v3.1.8, v3.2.3

### lake_pk_compaction_max_rowsets_per_level

- デフォルト: 20
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタの主キーテーブルで、あるサイズレベルのコンパクション待ちの rowset がこの数に達すると、そのレベルのスコアが最高でなくてもマージされます。サイズ階層型コンパクションポリシーは各ラウンドでスコアが最も高いレベルのみをマージします。ロードが継続している間は、最新の小さな rowset のレベルが毎回最高スコアとなるため、より大きな rowset（以前のコンパクションの出力や中規模のロード）からなるレベルは増え続けます。その結果、クエリが読み取る segment 数が増え、コンパクションの完了直後にコンパクションスコアのスパイクとして現れます。選択されていないレベルのコンパクション待ちの rowset がこの数に達し、かつそれらが選択済みの rowset と同じコンパクションタスクに収まる場合、そのレベルはそのコンパクションタスクでマージされます。`0` に設定するとこの動作は無効になります。
- 導入バージョン: v4.2.1

### lake_pk_compaction_base_enable_delete_trigger

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データの主キータブレットに対する自動 Compaction で、削除率または削除行数がしきい値に達したときに Base Compaction を選択できるかどうか。このスイッチは削除量による自動 Base Compaction だけを制御し、通常の Cumulative Compaction には影響しません。継続的な更新や削除がある大きなタブレットでは、絶対削除行数のしきい値に頻繁に達し、データが繰り返し書き換えられる可能性があるため、デフォルトでは無効です。手動の `ALTER TABLE ... COMPACT` はこのスイッチと 2 つの削除しきい値を回避します。削除行がなければ通常の Compaction 選択にフォールバックします。自動と手動のいずれも、1 回でタブレット全体がマージされるとは限りません。[主キーテーブルの Base Compaction](../../management/compaction.md#primary-key-base-compaction)を参照してください。
- 導入バージョン: v4.1.7

### lake_pk_compaction_base_delete_ratio_threshold

- デフォルト: 0.5
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: 共有データの主キータブレットで、削除量による自動 Base Compaction の選択を判定する 2 つのしきい値の一方です。現在のすべての Rowset の合計削除率 `sum(num_dels) / sum(num_rows)` がこの値に達するか、合計削除行数が `lake_pk_compaction_base_delete_rows_threshold` に達すると選択対象になります。v4.1.4～v4.1.6 は両方のしきい値を直接確認します。v4.1.7 以降は `lake_pk_compaction_base_enable_delete_trigger = true` も必要です。手動の `ALTER TABLE ... COMPACT` は両方のしきい値を回避します。しきい値に達しても FE による即時スケジュールは保証されません。[自動トリガー](../../management/compaction.md#automatic-base-compaction)を参照してください。
- 導入バージョン: v4.1.4

### lake_pk_compaction_base_delete_rows_threshold

- デフォルト: 10000000
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データの主キータブレットで、削除量による自動 Base Compaction を選択する絶対行数のしきい値です。`lake_pk_compaction_base_delete_ratio_threshold` と OR 条件で組み合わせます。削除行数はタブレット内の現在のすべての Rowset の `sum(num_dels)` です。v4.1.4～v4.1.6 はこのしきい値を直接確認します。v4.1.7 以降は `lake_pk_compaction_base_enable_delete_trigger = true` も必要です。手動要求はこのしきい値を回避します。全体の削除率が低くても Delete Vector の削除マークが多い場合を補います。値を大きくすると自動 Base Compaction の頻度が下がり、小さくすると削除データ回収の選択対象に早くなります。[自動トリガー](../../management/compaction.md#automatic-base-compaction)を参照してください。
- 導入バージョン: v4.1.4

### enable_lake_pk_compaction_score_gate

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタにおける主キーテーブルのサイズ階層型コンパクション「スコアゲート」のマスタースイッチ。デフォルトで有効な場合、価値の低い疎な中間層のコンパクションをスキップします。選択された層のコンパクションスコアが `lake_pk_compaction_min_level_score` を下回り、かつ以下のいずれの例外条件も発動しない場合、その層はコンパクションされず、わずかなファイル数の削減のために大量のベースデータを書き換えることを回避します。`false` に設定すると、ゲート全体を 1 つのスイッチで無効化できます。この場合、選択された各層は無条件にコンパクションされ (ゲート導入前の動作)、以下のしきい値パラメータは効果を持ちません。
- 導入バージョン: v4.2

### lake_pk_compaction_min_level_score

- デフォルト: 2.0
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: 主キーテーブルのコンパクションスコアゲートのスコアしきい値 (`enable_lake_pk_compaction_score_gate` を参照)。サイズ階層型セレクタが選択した層の合計コンパクションスコアがこの値を下回り、かつ例外条件が一つも発動しない場合、そのコンパクションをスキップします。rowset ごとのスコアは `io_count * 1MB / read_bytes` で、層全体で合計されます。小さい rowset や重複した rowset が多い層はスコアが高く (有用なコンパクション)、大きく重複のない rowset が少数の層はスコアが低くなります (ほぼ純粋なベース書き換え)。`0` に設定するとゲートは無効になります。層のスコアは常に `0` 以上だからです。
- 導入バージョン: v4.2

### lake_pk_compaction_min_benefit_cost_ratio

- デフォルト: 0.005
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: 主キーテーブルのコンパクションスコアゲートの例外条件の一つ。しきい値を下回る層を依然としてコンパクションするために必要な最小の利益/コスト比 (書き換え 1 MB あたりに削減される segment 数)。この利益には削除ベクトル (delvec) のクリーンアップ圧力も含まれます (`lake_pk_compaction_delvec_benefit_weight` を参照)。`0` に設定するとこの例外が無効になり、`lake_pk_compaction_min_level_score` のみが適用されます。
- 導入バージョン: v4.2

### lake_pk_compaction_emergency_score

- デフォルト: 50.0
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: 主キーテーブルのコンパクションスコアゲートの例外条件の一つ。タブレット全体の読み取り圧力スコア (すべての rowset スコアの合計) がこの値に達すると、選択された層が `lake_pk_compaction_min_level_score` を下回っていてもコンパクションが実行され、読み取り増幅の大きいホットなタブレットが枯渇しないようにします。`0` に設定するとこの例外が無効になります。
- 導入バージョン: v4.2

### lake_pk_compaction_delvec_benefit_weight

- デフォルト: 12.0
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: `lake_pk_compaction_min_benefit_cost_ratio` で使用される利益/コスト比において、層の削除圧力を segment 換算の利益単位に変換する重み。計算式は `benefit = real_benefit_segments + delete_ratio * input_segments * weight` です。値が大きいほど削除ベクトルのクリーンアップに積極的になり、値が小さいほど書き込み増幅の削減を優先します。`0` に設定すると削除分の寄与がなくなり、この比は segment 数の利益のみを反映します。
- 導入バージョン: v4.2

### lake_pk_compaction_size_overflow_ratio

- デフォルト: 2.0
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: 主キーテーブルのコンパクションスコアゲートの例外条件の一つ。しきい値を下回る層の合計バイト数が `ratio * largest_rowset_bytes * size_tiered_level_multiple` (つまり自然な次階層への昇格目標の `ratio` 倍) を超えると、長期的な中間層の蓄積を抑えるためにコンパクションが強制されます。デフォルトの `2.0` は、強制マージの前に自然な昇格しきい値の 2 倍まで許容することを意味します。`0` に設定するとこの例外が無効になり、サイズの上限がなくなります。
- 導入バージョン: v4.2

### lake_pk_partial_update_use_segment_cache

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタの主キーテーブルの publish が、必要な基底セグメントを毎回開き直す代わりに、セグメントメタデータキャッシュ経由で読み取るかどうか。行モードの部分更新と条件更新の両方が対象で、どちらも同じセグメントから古い値を読み直します。セグメントを開くにはフッターを解析し、テーブルスキーマの列ごとにカラムリーダーを構築する必要があるため、列数の多いテーブルでは、高頻度の部分更新が publish のたびに同じ基底セグメントに対してこのコストを繰り返し支払うことになります。キャッシュ経由で読み取ると、後続の publish が既に開かれたセグメントを再利用できます。JSON、ARRAY、MAP、STRUCT 列、または `zstd_compression_columns` で有効にした列を含むテーブルでは、列数に基づく推定がネストされたメタデータや圧縮辞書を考慮していないため、従来のオープン経路を使用します。既存のセグメントに辞書が残る可能性があるため、辞書の書き込みを無効にしても、これらのテーブルはキャッシュを使用しません。キャッシュは、その tablet の基底セグメントが Segment メタデータキャッシュ（容量は `lake_segment_metadata_cache_limit_percent` で決まります）に収まり、各セグメントの推定サイズが 1 つのキャッシュシャードの容量を超えない場合にのみ使用されます。1 回の publish 単位ではなく tablet 全体で判断するのは、連続する publish がそのうちの異なる部分集合を読み取るためです。それを超える場合、キャッシュへの追加は追加と同じ速さで既存のエントリを追い出すことになるため、従来の動作に戻ります。この項目を `false` に設定すると、常にセグメントを開き直します。
- 導入バージョン: v4.2

### enable_lake_prepared_split_pre_refinement

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: Prepared Physical Split Lake スキャン（セッション変数 `enable_lake_prepared_physical_split_scan` を参照）が、シードのページプルーニングがまだ実行中の間に、プルーニングされていない Segment 範囲をカバーする追加の Coarse-range morsel を発行するかどうか。これにより、リファインされた範囲が確定するまで、本来アイドル状態のドライバーをビジー状態に保ちます。無効にしてもデータが失われることはありません（Coarse Range は常に Refined Range が差し引く対象のスーパーセットです）。早期の並列性を、冗長な Coarse スキャンの削減と引き換えにするだけです。
- 導入バージョン: v4.2

### lake_prepared_split_max_splitted_scan_rows

- デフォルト: 262144
- タイプ: Int
- 単位: 行
- 変更可能: はい
- 説明: Prepared Physical Split Lake スキャンが有効な場合（セッション変数 `enable_lake_prepared_physical_split_scan` を参照）にのみ適用される `splitted_scan_rows`（Split Morsel ごとにスキャンされる行数）の上限。実際の上限は `min(tablet_internal_parallel_max_splitted_scan_rows, 本パラメータ)` であるため、Split Morsel をより細かく（大きなタブレットを、アイドル状態のドライバーを埋めるより多くのサブレンジ morsel に分割）することしかできず、粗くすることはありません。共有データクラスタでのみ有効です。
- 導入バージョン: v4.2

### lake_put_txn_log_timeout_guard_ms

- デフォルト: -1
- タイプ: Int64
- 単位: ミリ秒
- 変更可能: はい
- 説明: 共有データクラスタでオブジェクトストレージにトランザクションログを書き込む際（`put_txn_log` および `put_combined_txn_log` パス）のタイムアウトガードのしきい値。トランザクションログの書き込みがこの値より長くかかった場合、StarRocks は遅いスレッドのスタックトレースを BE ログにダンプし、オブジェクトストレージへの書き込みが遅い原因の診断に役立てます。デフォルトでは無効（`0` 以下でこのガードを無効化）。有効にするには `4000`（4 秒）などの正の値を設定します。
- 導入バージョン: -

### lake_rows_mapper_read_parallelism

- デフォルト: 32
- タイプ: Int
- 単位: sub-chunk 数
- 変更可能: はい
- 説明: 共有データクラスタでの主キーテーブル軽量コンパクション publish 時、`RowsMapperIterator` が `.lcrm`（lake compaction rows-mapper）ファイルを読む際に in-flight で保持する sub-chunk 読み取りの最大数。各 sub-chunk のサイズは `lake_rows_mapper_sub_chunk_bytes` で制御され、segment 境界をまたぎません。イテレータは PK index 実行スレッドプールに最大この数の並行読み取りを投入し、リモート読み取りを呼び出し側の per-segment 処理とパイプライン化します。メモリ上限は `lake_rows_mapper_read_parallelism * lake_rows_mapper_sub_chunk_bytes`。`1` に設定するとパイプライン化を無効にし、逐次読み取りにフォールバックします。

### lake_rows_mapper_sub_chunk_bytes

- デフォルト: 4194304
- タイプ: Int
- 単位: バイト
- 変更可能: はい
- 説明: 共有データクラスタでの主キーテーブル軽量コンパクション publish 時、`RowsMapperIterator` のパイプライン化された `.lcrm` 読み取りにおける sub-chunk の粒度。各出力 segment は `ceil(segment_bytes / lake_rows_mapper_sub_chunk_bytes)` 個の sub-chunk に分割され、独立してパイプライン化されます。値を小さくするほど、少数の大きな出力 segment で達成可能な並列度が上がりますが、その代わりに範囲読み取りが増え、consume 時に追加の memcpy が発生します。デフォルトは 4 MiB で、starcache のディスク層 block サイズと一致させています。

### lake_scan_parallel_segment_open

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタのクエリスキャンで、タブレットのすべての Rowset の Segment を Rowset ごとに順番に開くのではなく、Segment ロードスレッドプール上で Segment ごとに 1 タスクとして一度に開き、各 Rowset のイテレータを並列に構築するかどうか。クエリスキャンにのみ適用されます。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。ロード、コンパクション、その他の読み取りは引き続き `enable_load_segment_parallel` に従います。フッターが Segment メタデータキャッシュですでに開かれている Segment は、タスクを使わずにそのまま使用されます。クエリプロファイルでは、これらは `TabletPrepareCachedSegments` に、フッターの読み取りはその他の `TabletPrepare*` カウンタに報告されます。
- 導入バージョン: v4.2.1

### lake_scan_warm_index

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
<<<<<<< StarRocks
- 説明: 共有データクラスタのクエリスキャン（分割の有無を問わない）が Tablet の Segment を開いた後、次に読むインデックスページを非同期でウォームアップするかどうか。対象は各 Segment の短キーインデックス、述語列の zone map、bloom filter、bitmap インデックスのルートページ、`MATCH` 述語（またはパーサーを指定しないインデックス上の任意の述語）が使用する列の全文転置インデックス（`"imp_lib" = "builtin"`）のルートページ、読み取り列の ordinal index のルートページです。データページがすべて辞書エンコードされている読み取り列については、その辞書ページもウォームアップします。メタデータのみの高速パスで ADD INDEX により追加された bitmap インデックスと bloom filter インデックスは、インデックスデルタグループ（Index Delta Group、IDG）の独立した `.idx` ファイルに格納されます。述語列にこのようなインデックスがあり、述語がそれを利用できる場合、スキャンは各 Segment の `.idx` ファイルのフッターをまとめてウォームアップし、それらのフッターを読み取った後、フッターが指すインデックスのルートページをウォームアップします。同様に、等値述語と `IN` 述語の bitmap インデックス検索では、すべての値の辞書ページをまとめて要求し、続いて選択したすべての bitmap のページをまとめて要求してから読み取ります。複数の語を含む `MATCH` 述語の全文転置インデックス検索も、すべての語について同様に要求します。これらの `.idx` ファイルのフッターを除き、スキャンはウォームアップの完了を待たず、失敗した場合は通常どおり読み取ります。Segment メタデータフィルター（`enable_lake_segment_metadata_filter`）によってスキャン対象から除外された Segment はウォームアップしません。この項目はクエリにのみ適用され、リモート I/O スケジューラー（`remote_io_scheduler_enable`）が有効な場合にのみ効果があります。`lake_scan_parallel_segment_open` とは独立しています。ウォームアップの状況はクエリプロファイルの `TabletPrepareIndexWarmSegments`、`TabletPrepareIndexWarmRanges`、`TabletPrepareIndexWarmBlocks`、`TabletPrepareIndexWarmSkipped`、`TabletPrepareIndexWarmPrunedSegments` に、bitmap インデックスと全文転置インデックスのページ要求状況は `BitmapIndexPrefetchPages` と `BitmapIndexPrefetchBlocks` に記録されます。
- 導入バージョン: v4.2.1
=======
- 説明: 共有データクラスタのクエリスキャン（分割の有無を問わない）が Tablet の Segment を開いた後、次に読むインデックスページを非同期でウォームアップするかどうか。対象は各 Segment の短キーインデックス、述語列の zone map、bloom filter、bitmap インデックスのルートページ、`MATCH` 述語（またはパーサーを指定しないインデックス上の任意の述語）が使用する列の全文転置インデックス（`"imp_lib" = "builtin"`）のルートページ、読み取り列の ordinal index のルートページです。データページがすべて辞書エンコードされている読み取り列については、その辞書ページもウォームアップします。メタデータのみの高速パスで ADD INDEX により追加された bitmap インデックスと bloom filter インデックスは、インデックスデルタグループ（Index Delta Group、IDG）の独立した `.idx` ファイルに格納されます。述語列にこのようなインデックスがあり、述語がそれを利用できる場合、スキャンは各 Segment の `.idx` ファイルのフッターをまとめてウォームアップし、それらのフッターを読み取った後、フッターが指すインデックスのルートページをウォームアップします。同様に、等値述語と `IN` 述語の bitmap インデックス検索では、すべての値の辞書ページをまとめて要求し、続いて選択したすべての bitmap のページをまとめて要求してから読み取ります。複数の語を含む `MATCH` 述語の全文転置インデックス検索も、すべての語について同様に要求します。グローバル遅延マテリアライゼーションの行ルックアップも同様に、対象となるすべての Segment について、ルックアップ列の ordinal index のルートページと辞書ページを要求し、続いて対象行を含むページを要求してから、各 Segment を読み取ります。これらの `.idx` ファイルのフッターを除き、スキャンはウォームアップの完了を待たず、失敗した場合は通常どおり読み取ります。Segment メタデータフィルター（`enable_lake_segment_metadata_filter`）によってスキャン対象から除外された Segment はウォームアップしません。この項目はクエリにのみ適用され、リモート I/O スケジューラー（`remote_io_scheduler_enable`）が有効な場合にのみ効果があります。`lake_scan_parallel_segment_open` とは独立しています。ウォームアップの状況はクエリプロファイルの `TabletPrepareIndexWarmSegments`、`TabletPrepareIndexWarmRanges`、`TabletPrepareIndexWarmBlocks`、`TabletPrepareIndexWarmSkipped`、`TabletPrepareIndexWarmPrunedSegments` に、bitmap インデックスと全文転置インデックスのページ要求状況は `BitmapIndexPrefetchPages` と `BitmapIndexPrefetchBlocks` に記録されます。
>>>>>>> celerdata-enterprise

### lake_scan_read_ahead_max_blocks

- デフォルト: 2048
- タイプ: Long
- 単位: -
- 変更可能: はい
- 説明: BE/CN 上のすべてのクエリスキャンが合計で、先読みとして取得を要求し、まだ読んでいない状態で保持できるキャッシュブロック数。`remote_prefetch_window_blocks` により各 Segment が先読みするブロックと、`lake_scan_read_ahead_segments` により早めに開始した Segment のブロックを含みます。先読み中の Segment はこの上限を均等に分け合い、各 Segment が保持できるのは上限を先読み中の Segment 数で割った数（最低 1 ブロック）までです。そのため、後から開始したスキャンも自分の分を確保できます。自分の分より多く保持している Segment は、超過分を読み終えるまで先読みを要求しません。この数に達すると、Segment はそれ以上先読みを要求せず、Tablet スキャンも次の Segment を早めに開始しません。該当するデータは読む時点で取得されます。直後に読むブロックは常に取得されます。ブロックはアトミックに予約されるため、スキャンが並行しても合計がこの値を超えることはありません。`0` は無制限を意味します。メトリクス `lake_scan_read_ahead_blocks`、`lake_scan_read_ahead_windows`、`lake_scan_read_ahead_capped_total` が、現在の合計、上限を分け合う Segment 数、上限が先読みを抑えた回数を示します。
- 導入バージョン: v4.2.1

### lake_scan_read_ahead_segments

- デフォルト: 16
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: リモート IO スケジューラーが有効な場合、Tablet の Segment を順番に読む lake クエリスキャン（Tablet が複数のスキャンタスクに分割されていない場合）は、現在の Segment が自身のブロックをすべて要求し終えると、現在の Segment を読みながら後続の Segment の先頭ブロックの取得を開始します。先読みする Segment はこの値までです。それらが要求済みで未読のブロックの合計が `remote_prefetch_window_blocks` 個のキャッシュブロック未満のときにのみ次の Segment の先読みを開始するため、最後に開始した Segment によって合計がウィンドウの約 2 倍に達することがあります。`0` を指定すると無効になり、各 Segment は自分の順番が来たときに先読みを開始します。最後に開始した Segment が要求したページがすべてキャッシュ済みの場合、後で読む Segment が再びリモートからの取得を必要とするまで、後続の Segment の先読みは開始しません。分割スキャン、取り込み、Compaction には影響しません。クエリプロファイルの SegmentReadAheadStarted に記録されます。
- 導入バージョン: v4.2.1

### lake_segment_metadata_cache_limit_percent

- デフォルト: 10
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタにおける Segment メタデータキャッシュの容量で、BE プロセスメモリ上限に対する割合（パーセント）で指定します。このキャッシュは、オープン済みの Segment（フッター、インデックス、カラムリーダー）、delete vector、および Tablet スキーマを保持します。Tablet メタデータキャッシュ（`lake_tablet_metadata_cache_limit_percent` を参照）とは独立しているため、大量の Segment をロードしても Tablet メタデータやトランザクションログが追い出されることはありません。0–100 の範囲外の値は 0 または 100 として扱われます。`0` に設定するとこのキャッシュを無効にします。この項目は `lake_tablet_metadata_cache_limit_percent` とともに `lake_metadata_cache_limit` を置き換えます。この値はキャッシュ容量の上限であり、BE プロセスのメモリが逼迫するとキャッシュはこの値より小さく縮小されます（`lake_tablet_metadata_cache_min_limit` を参照）。
- 導入バージョン: v4.2.1

### lake_segment_metadata_cache_min_limit

- デフォルト: 1073741824
- タイプ: Long
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタにおいて、メモリ逼迫時に Segment メタデータキャッシュがメモリを解放する際（`lake_tablet_metadata_cache_min_limit` を参照）の容量の下限。この値が `lake_segment_metadata_cache_limit_percent` で設定された容量より大きい場合、キャッシュはその容量のまま縮小しません。
- 導入バージョン: v4.2.1

### lake_shard_info_cache_ttl_sec

- デフォルト: 60
- タイプ: Int
- 単位: 秒
- 変更可能: はい
- 説明: 共有データクラスタで、BE または CN が自身の所有していない tablet のストレージロケーションを保持する時間。保持している間に同じ tablet に再びアクセスしても、StarMgr への問い合わせは発生しません。ノードが保持するロケーションは 2 種類あります。1 つ目は、ノード自身が StarMgr に問い合わせて得たものです。他のノードに割り当てられた tablet のファイルを読み書きするときに問い合わせが発生し、その回数は `starrocks_be_staros_shard_info_fallback_total` に計上されます。たとえば、1 回のロードで複数のノードが同じ tablet に書き込む場合や、Vacuum がパーティション内のすべての tablet のメタデータを読み取る場合です。このロケーションで応答した回数は `staros_shard_info_fallback_cache_hits_total` に計上されます。2 つ目は、tablet を所有するノードから引き渡されたものです。`file_bundling` が有効なテーブルへのロードでは、所有ノードがトランザクションログとともにロケーションを返し、ロードを調整するノードはそれを使って各パーティションの combined txn log を問い合わせなしで書き込みます。このロケーションで応答した回数は `lake_tablet_location_handoff_hits_total` に計上されます。tablet を所有するノードには StarMgr からストレージボリュームの更新がプッシュされますが、保持されたロケーションは期限が切れるまで更新されません。そのため、この項目は、こうしたノードが古いストレージボリューム設定 (ローテーション済みの認証情報など) を使い続ける最長時間も決めます。保持されるロケーションにはストレージボリュームの認証情報が含まれます。`0` に設定すると 2 種類とも無効になり、引き渡しも保持も行われず、毎回 StarMgr に問い合わせます。
- 導入バージョン: v4.2.0

### lake_tablet_metadata_cache_limit_percent

- デフォルト: 5
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタにおける Tablet メタデータキャッシュの容量で、BE プロセスメモリ上限に対する割合（パーセント）で指定します。このキャッシュは Tablet メタデータとトランザクションログを保持します。Segment メタデータキャッシュ（`lake_segment_metadata_cache_limit_percent` を参照）とは独立しているため、大量の Segment をロードしてもこれらが追い出されることはありません。0–100 の範囲外の値は 0 または 100 として扱われます。`0` に設定するとこのキャッシュを無効にします。この項目は `lake_segment_metadata_cache_limit_percent` とともに `lake_metadata_cache_limit` を置き換えます。この値はキャッシュ容量の上限であり、BE プロセスのメモリが逼迫するとキャッシュはこの値より小さく縮小されます（`lake_tablet_metadata_cache_min_limit` を参照）。
- 導入バージョン: v4.2.1

### lake_tablet_metadata_cache_min_limit

- デフォルト: 1073741824
- タイプ: Long
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタにおける Tablet メタデータキャッシュの容量の下限。BE プロセスのメモリ使用量が `memory_high_level` を超えると、Tablet メタデータキャッシュと Segment メタデータキャッシュは容量を現在の使用量より小さくし、最も長く使われていないエントリを追い出します。解放するメモリ量は、各キャッシュの使用量が下限（この項目と `lake_segment_metadata_cache_min_limit`）を超えている分に比例して両キャッシュに配分されます。`memory_high_level` を超えた分は約 50 秒かけて段階的に解放されます。使用量が `memory_urgent_level` も超えた場合は、`memory_urgent_level` を超えた分が即座に解放されます。使用量が `memory_high_level` を下回ると、容量は約 200 秒かけて `lake_tablet_metadata_cache_limit_percent` と `lake_segment_metadata_cache_limit_percent` で設定された値まで段階的に戻ります。チェックは 10 秒ごとに行われます。この値が `lake_tablet_metadata_cache_limit_percent` で設定された容量より大きい場合、キャッシュはその容量のまま縮小しません。
- 導入バージョン: v4.2.1

### lake_vacuum_enable_task_timeout

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: Vacuum タスクがリクエストに含まれるタイムアウト (`VacuumRequest.timeout_ms`) に従い、経過した時点で自身を中止するかどうか。`false` に設定すると、FE 呼び出し側がどれだけ待つかに関係なく、Vacuum タスクは常に完了まで実行されます。

### lake_vacuum_min_batch_delete_size

- デフォルト: 200
- タイプ: Int64
- 単位: ファイル数
- 変更可能: はい
- 説明: 共有データクラスタにおいて、Vacuum が単一の `DeleteObjects` リクエストにまとめる古いファイルの数。バッチを大きくすると、呼び出しごとの HTTP / 認証 / 署名オーバーヘッドが摊销され、オブジェクトストレージの prefix 単位リクエストレートへの圧力も軽減されますが、一回あたりの latency が上がり、瞬間的なエラーで retry した際の replay コストも増えます。AWS S3 では `DeleteObjects` のサーバー処理時間が batch size にほとんど依存しないため、AWS S3 ユーザーはこの値をプロトコル上限の `1000` までさらに引き上げることを推奨します。

### loop_count_wait_fragments_finish

- デフォルト: 2
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: BE/CN プロセスが終了する際に待機するループ回数。各ループは固定間隔の 10 秒です。ループ待機を無効にするには `0` に設定できます。v3.4 以降、この項目は変更可能になり、デフォルト値は `0` から `2` に変更されました。
- 導入バージョン: v2.5

### paimon_native_parquet_cache_hole_size_limit

- デフォルト: 1048576
- タイプ: Long
- 単位: Bytes
- 変更可能: Yes
- 説明: Paimon native reader が 2 つの必要な Parquet 読み取り範囲を 1 回の読み取りに統合する際に許容する最大の間隔。値を大きくするとリクエスト数は減りますが読み取りの増幅が大きくなります。デフォルト値は StarRocks ネイティブ Parquet reader が使用する `io_coalesce_read_max_distance_size` と同じです。paimon-cpp 自体のデフォルト値はこれよりはるかに小さく、オブジェクトストレージ上で多数の小さなリクエストを発生させます。
- 導入バージョン: v4.2.0

### primary_key_index_memory_high_percent

- デフォルト: 75
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: 共有データクラスタで、バックグラウンドスレッドが主キーインデックスキャッシュを定期的に縮小する目標値で、キャッシュ容量に対するパーセンテージで指定します。キャッシュ容量は更新関連のメモリの上限と同じです（`update_memory_limit_percent` を参照）。使用量がこの割合を超えている場合は、使用中でない主キーインデックスを最も長く使われていないものから順に追い出し、この割合以内に収めます。使用中の主キーインデックスは追い出されません。`primary_key_index_memory_urgent_percent` より小さい値を設定してください。
- 導入バージョン: -

### primary_key_index_memory_middle_percent

- デフォルト: 50
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: 共有データクラスタで主キーテーブルの Publish がメモリ制限を超えて失敗した場合に、主キーインデックスキャッシュを縮小する目標値で、キャッシュ容量に対するパーセンテージで指定します。使用中でない主キーインデックスを追い出して使用量をこの割合以内に収め、再試行される Publish のためにメモリを確保します。`primary_key_index_memory_high_percent` より小さい値を設定してください。
- 導入バージョン: -

### primary_key_index_memory_urgent_percent

- デフォルト: 85
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: 共有データクラスタにおける主キーインデックスキャッシュの使用量の上限で、キャッシュ容量に対するパーセンテージで指定します。各 Publish の終了時（メモリ制限超過で失敗した場合を除く）に確認され、使用量がこの割合を超えている場合は、使用中でない主キーインデックスを最も長く使われていないものから順に追い出し、この割合以内に収めます。バックグラウンドスレッドが `primary_key_index_memory_high_percent` まで縮小するよりも速くキャッシュが増えた場合の歯止めとなるため、その値より大きい値を設定してください。
- 導入バージョン: -

### remote_io_scheduler_enable

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: 共有データクラスタでリモート I/O スケジューラを有効にするかどうか。有効にすると、Data Cache にヒットせずにオブジェクトストレージへ発行される GET リクエストは、CN ごとに 1 つのスケジューラで待機し、重みに従って許可されます。クエリ、ロード、Compaction、その他のバックグラウンドタスク、クエリの先読みは `remote_read_query_weight`、`remote_read_load_weight`、`remote_read_compaction_weight`、`remote_read_background_weight`、`remote_read_prefetch_weight` に従ってオブジェクトストレージの読み取り能力を分け合います。クエリ同士はリソースグループの `cpu_weight` に従って分け合い、同じリソースグループ内では読み取り量が多いクエリほど割り当てが減るため、大きなスキャンは新しい小さなクエリに譲ります。クエリのスキャンは、これから読むページのキャッシュブロックも先読みします（`remote_prefetch_window_blocks` を参照）。スケジューラには `datacache_enable` と `starlet_use_star_cache` の両方が `true` である必要があります。そうでない場合、CN は警告ログを出力し、スケジューラが無効な場合と同じように読み取ります。有効な間は、`io_coalesce_lake_read_enable` が起動時に `false` に設定され、`starlet_fs_read_prefetch_enable` は設定値を変えずに強制的に無効になります。これらを動的に有効にする操作は拒否されます。設定ファイルは変更されないため、スケジューラを無効にして CN を再起動すると両方とも元に戻ります。スケジューラのパラメータに不正な値がある場合、CN は起動を拒否します。スケジューラの `remote_read_*` パラメータは動的に変更できます。実行中のスケジューラには新しい値がすぐに適用され、不正な値は拒否されて元の値が維持されます。
- 導入バージョン: v4.2.1

### remote_prefetch_late_read_ahead_ratio

- デフォルト: 0.5
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: 遅延マテリアライゼーションでは、述語を満たす行のためだけに読む列は、それらの行が確定した後にチャンクごとに取得されます。Segment Reader の 4 番目のチャンク以降、それらの行が範囲内のページのうちこの割合以上に触れた場合、これらの列は述語列と同様に先読みされるようになります。1 より大きい値では切り替わりません。変更は以降に開かれる Segment Reader に反映されます。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### lake_compaction_prefetch_window_blocks

- デフォルト: 32
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 実験用。lake compaction タスクが入力セグメント全体で先読みして Data Cache に格納する目標ブロック数です。ワーカーのメモリ上限が設定されている場合、予算はその 8 分の 1 に制限され、物理入力セグメント数で割って切り捨てられます。ただし、各セグメントは少なくとも 1 ブロックを先読みするため、セグメント数が予算より多い入力では各セグメントが 1 ブロックずつ先読みし、合計が予算とメモリ上限を超えます。0 で無効になります。remote I/O scheduler、テーブルのキャッシュ、対象の compaction モードのキャッシュ書き込みを有効にする必要があります。対象のスカラーページは COMPACTION ワークロードを使用します。
- 導入バージョン: v4.2.1

### remote_prefetch_window_blocks

- デフォルト: 128
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: クエリの Segment Reader が、消費中の位置より先に要求する Data Cache ブロックの最大数。キュー中、取得中、取得済みで未読のブロックを含みます。Reader がどこまで先行するかを制限するもので、ブロックをいつ取得するかはスケジューラが決めます。ロードなどのその他のバックグラウンド読み取りは先読みしません。Compaction の先読みは `lake_compaction_prefetch_window_blocks` で制御します。クエリの Segment Reader は、読み取り開始時に、先読みする列について最初に要求するブロック（最大でこのパラメータの数）と、遅延マテリアライズする各列の最初のページのいずれも取得が不要な場合（すでにキャッシュにある場合、またはキューが満杯のためリモート I/O スケジューラが先読みを拒否した場合）、Segment 全体がキャッシュ済みとみなして先読みしません。このような Reader の数はクエリプロファイルの RemotePrefetchIdleWindows に記録されます。`0` で先読みを無効にします。変更は以降に開かれる Segment Reader に反映されます。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_adaptive_limit

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: リモート I/O スケジューラが、実行中の GET リクエスト数を `remote_read_io_threads` 以下で、オブジェクトストレージへの経路が処理できる量に合わせるかどうか。収まらないリクエストはネットワークではなくスケジューラで待機し、重みに従って次に実行するものが決まります。`false` の場合、実行中のリクエストは最大 `remote_read_io_threads` 個です。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_adaptive_min_inflight

- デフォルト: 16
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 適応的な上限の最小値で、スケジューラが負荷のないリクエストのレイテンシを測定する際に一時的に保持する同時実行数でもあります。正の値である必要があります。`remote_io_scheduler_enable` と `remote_read_adaptive_limit` の両方が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_background_weight

- デフォルト: 1
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: すべてが待機している場合の、Compaction 以外のバックグラウンドタスクによるオブジェクトストレージ読み取りの割り当て。`remote_read_query_weight`、`remote_read_load_weight`、`remote_read_compaction_weight`、`remote_read_prefetch_weight` に対する相対値です。正の値である必要があります。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_compaction_weight

- デフォルト: 1
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: すべてが待機している場合の、Compaction によるオブジェクトストレージ読み取りの割り当て。`remote_read_query_weight`、`remote_read_load_weight`、`remote_read_background_weight`、`remote_read_prefetch_weight` に対する相対値です。正の値である必要があります。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_io_threads

- デフォルト: 0
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: スケジュールされた GET リクエストを発行するスレッド数。CN 上で実行中の GET リクエスト数の上限になります。`0` の場合、共有データのスキャンスレッド数、つまり `pipeline_connector_scan_thread_num_per_cpu` と CPU コア数の積になります。負の値は指定できません。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。`0` の場合、スレッド数は `pipeline_connector_scan_thread_num_per_cpu` の動的な変更にも追従します。スケジューラの実行中は、スレッド数が 1 未満になる値は拒否されます。値を小さくしても実行中の GET リクエストはキャンセルされず、新しいリクエストは実行中の数が新しい値を下回るまで待機します。
- 導入バージョン: v4.2.1

### remote_read_load_weight

- デフォルト: 5
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: すべてが待機している場合の、ロードによるオブジェクトストレージ読み取りの割り当て。Publish、主キーインデックス、削除ファイル、ロードのスピルを含みます。`remote_read_query_weight`、`remote_read_compaction_weight`、`remote_read_background_weight`、`remote_read_prefetch_weight` に対する相対値です。正の値である必要があります。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_max_queued

- デフォルト: 65536
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: CN のリモート I/O スケジューラで待機するリクエスト数の上限。待機中のリクエストがこの数に達すると、新しい先読みリクエストは拒否され、そのブロックは読み取り側が実際に読む時点で読み取られます。クエリやタスクが待っている読み取りは拒否されません。値を小さくしても待機中のリクエストは取り消されず、待機数が新しい値を下回るまで新しい先読みは拒否されます。正の値である必要があります。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_prefetch_weight

- デフォルト: 5
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: すべてが待機している場合の、クエリスキャンの先読み（これから読むデータを前もって取得する読み取り）によるオブジェクトストレージ読み取りの割り当て。`remote_read_query_weight`、`remote_read_load_weight`、`remote_read_compaction_weight`、`remote_read_background_weight` に対する相対値です。クエリの先読みはそのクエリのリソースグループに属し、クエリが待ち始めたブロックは再び `remote_read_query_weight` の割り当てでスケジュールされます。デフォルトの重みでは、クエリが読み取りを待っている間、先読みが使う GET リクエストは最大 5/14 です。Compaction の先読みは含まれず、`remote_read_compaction_weight` に従います。正の値である必要があります。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_query_weight

- デフォルト: 9
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: すべてが待機している場合の、クエリによるオブジェクトストレージ読み取りの割り当て。`remote_read_load_weight`、`remote_read_compaction_weight`、`remote_read_background_weight`、`remote_read_prefetch_weight` に対する相対値です。正の値である必要があります。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_retain_prefetched_bytes

- デフォルト: 2147483648
- タイプ: Int
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタで、ノードがメモリ上に保持する Segment ファイルの先読み済み Block の合計サイズの上限。リモート I/O スケジューラ（`remote_io_scheduler_enable`）がクエリのスキャンのために先読みした Block は、読み取り完了後もスキャンがその Block を対象としている間はメモリ上に保持され、スキャンは Data Cache から読み直す代わりにメモリから Page をコピーします。Block は引き続き Data Cache にも書き込まれます。メモリ上に保持した Block の合計がこの値に達すると、それ以降に完了した Block は保持されません。`0` に設定するとこの機能は無効になります。リモート I/O スケジューラが無効な場合、この項目は効果がありません。保持の対象は上書きされることのない Segment ファイルのみで、メタデータなどその他のファイルは保持されません。このメモリはプロセスに計上され、どのクエリにも計上されません。値を大きくすると、その後に完了した Block から適用されます。値を小さくすると、合計が新しい値を下回るまで新しい Block は保持されず、保持済みの Block は、次に読み取られた時点で合計がまだ新しい値を超えていれば読み取り後に解放され、スキャンの対象外になったときにも解放されます。バックグラウンドでの追い出しは行われません。負の値は指定できません。リモート I/O スケジューラが有効な場合、負の値が設定されていると CN は起動を拒否し、負の値への動的な変更は拒否されます。
- 導入バージョン: v4.2.1

### remote_read_skip_contended_cache_writes

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで、キャッシュディスクが混雑しているときに、リモート IO スケジューラーが取得したブロックの Data Cache への書き込みを省略できるかどうか。混雑とは、250 ms ごとのサンプリングで 2 回連続して、ディスク使用率が 90% 以上かつ読み取りがサービス時間の 20% 以上を占める状態を指します。対象は大規模なクエリスキャンの後半で取得されたブロックのみで、さらにそのブロックが `remote_read_retain_prefetched_bytes` の範囲でメモリに保持され、読み取り側にメモリから提供される場合に限ります。書き込みを省略したブロックを後で読み取る場合は、オブジェクトストレージから再取得します。キャッシュディスクがネットワークより遅く、後続のスキャンが直前のスキャンでキャッシュしたブロックを読み戻す場合に効果があります。`remote_io_scheduler_enable` が `false` の場合、または `remote_read_retain_prefetched_bytes` が `0` の場合は効果がありません。変更はその後に取得されるブロックに反映されます。
- 導入バージョン: v4.2.1

### remote_read_weight_decay_ios

- デフォルト: 1024
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 読み取りに応じてクエリのリソースグループ内の割り当てが減る速さ。クエリまたはバックグラウンドタスクが読む n 番目のキャッシュブロックの重みは `max(remote_read_weight_decay_min, 2^(-n / remote_read_weight_decay_ios))` で、大きなスキャンは同じリソースグループの新しいクエリにますます譲ります。`0` で減衰を無効にします。負の値は指定できません。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### remote_read_weight_decay_min

- デフォルト: 0.03125
- タイプ: Double
- 単位: -
- 変更可能: はい
- 説明: `remote_read_weight_decay_ios` によって下がる重みの最小値。0 より大きく 1 以下である必要があります。`remote_io_scheduler_enable` が `true` の場合にのみ有効です。
- 導入バージョン: v4.2.1

### s3_multipart_equal_part_size

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: S3 または S3 互換オブジェクトストレージへのマルチパートアップロードで、最後のパートを除くすべてのパートをまったく同じサイズにするかどうか。Cloudflare R2 など一部の S3 互換オブジェクトストレージは、最後以外のパートのサイズが揃っていないマルチパートアップロードを `InvalidPart: All non-trailing parts must have the same length` エラーで拒否します。このようなストレージを使用する場合はこの項目を有効にしてください。有効にすると、最後のパートを除く各パートは設定されたパートサイズと正確に一致します。共有データクラスタの starlet アップロードでは `starlet_fslib_s3_min_upload_part_size`、BE のその他のバッファ付き S3 アップロードでは `experimental_s3_min_upload_part_size` がパートサイズになります。デフォルトの `false` は従来の動作を維持し、バッファがパートサイズに達するたびにバッファ全体を 1 つのパートとしてアップロードするため、パートサイズはばらつきます。Parquet、ORC、CSV のファイルライターが書き込むファイル（`INSERT INTO FILES` や Hive、Iceberg Sink によるファイルなど）は、生成されるたびにパート単位でアップロードされるため、この項目の影響を受けません。変更はその後に開始されたアップロードに反映されます。S3 では 1 回のアップロードあたり最大 10,000 パートまでのため、同じサイズのパートでアップロードするオブジェクトはパートサイズの 10,000 倍を超えられません。starlet のデフォルトの 5 MiB パートでは約 48.8 GiB です。より大きなオブジェクトを書き込む場合はパートサイズを大きくしてください。
- 導入バージョン: v4.2.0

### starlet_filesystem_instance_cache_capacity

- デフォルト: 10000
- タイプ: Int
- 単位: 秒
- 変更可能: はい
- 説明: starlet filesystem インスタンスのキャッシュ容量。
- 導入バージョン: v3.2.16, v3.3.11, v3.4.1

### starlet_filesystem_instance_cache_ttl_sec

- デフォルト: 86400
- タイプ: Int
- 単位: 秒
- 変更可能: はい
- 説明: starlet filesystem インスタンス キャッシュの有効期限。
- 導入バージョン: v3.3.15, 3.4.5

### starlet_fslib_azure_storage_max_single_part_size

- デフォルト: 104857600
- タイプ: Int64
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタにおいて、Azure Blob Storage または ADLS Gen2 に書き込むオブジェクトがこのサイズを超える場合、単一のアップロードリクエストではなくマルチパートアップロードを使用します。Azure の 2 つのファイルシステムがこの項目を共有します。マルチパートに切り替わるまで、出力ストリームごとに最大このサイズまでメモリにバッファリングされるため、値を大きくするとメモリ使用量が増加し、同時実行される出力ストリーム数に比例して増加します。マルチパートを完全に回避しようとして値を大きくしすぎると、オブジェクトストレージの単一リクエストのアップロード上限を超えた場合にアップロードがそのまま失敗し、バックエンド自身のエラーが返されることがあります。変更は進行中のアップロードにも反映されます。値は 0 より大きい必要があり、0 以下の値は拒否されます。有効な値は、BE のコマンドラインで渡された対応する `--fslib_*` gflag を上書きします。BE 起動時に拒否された値は適用されず、BE は以前に有効だった値を保持して警告ログを出力するため、この項目が表示する値が実際に有効な値と異なる場合があります。
- 導入バージョン: v4.1.5, v4.2

### starlet_fslib_azure_storage_min_upload_part_size

- デフォルト: 5242880
- タイプ: Int64
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタにおいて、Azure Blob Storage または ADLS Gen2 へのマルチパートアップロードで使用するブロックサイズです。Azure の 2 つのファイルシステムがこの項目を共有します。ブロックのアップロードまで、出力ストリームごとに最大このサイズまでメモリにバッファリングされるため、値を大きくするとメモリ使用量が増加し、同時実行される出力ストリーム数に比例して増加します。値を小さくしすぎるとリクエスト数が増加し、ストレージサービスのブロック数上限を超える可能性があります。変更は進行中のアップロードにも反映されます。値は 0 より大きい必要があり、0 以下の値は拒否されます。有効な値は、BE のコマンドラインで渡された対応する `--fslib_*` gflag を上書きします。BE 起動時に拒否された値は適用されず、BE は以前に有効だった値を保持して警告ログを出力するため、この項目が表示する値が実際に有効な値と異なる場合があります。
- 導入バージョン: v4.1.5, v4.2

### starlet_fslib_gcs_max_single_part_size

- デフォルト: 104857600
- タイプ: Int64
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタにおいて、Google Cloud Storage に書き込むオブジェクトがこのサイズを超える場合、単一の Insert リクエストではなくストリーミングアップロードを使用します。ストリーミングに切り替わるまで、出力ストリームごとに最大このサイズまでメモリにバッファリングされるため、値を大きくするとメモリ使用量が増加し、同時実行される出力ストリーム数に比例して増加します。ストリーミングアップロードを完全に回避しようとして値を大きくしすぎると、オブジェクトストレージの単一リクエストのアップロード上限を超えた場合にアップロードがそのまま失敗し、バックエンド自身のエラーが返されることがあります。変更は進行中のアップロードにも反映されます。値は 0 より大きい必要があり、0 以下の値は拒否されます。有効な値は、BE のコマンドラインで渡された対応する `--fslib_*` gflag を上書きします。BE 起動時に拒否された値は適用されず、BE は以前に有効だった値を保持して警告ログを出力するため、この項目が表示する値が実際に有効な値と異なる場合があります。
- 導入バージョン: v4.1.5, v4.2

### starlet_fslib_s3_max_single_part_size

- デフォルト: 104857600
- タイプ: Int64
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタにおいて、S3 または S3 互換オブジェクトストレージに書き込むオブジェクトがこのサイズを超える場合、単一の `PutObject` リクエストではなくマルチパートアップロードを使用します。マルチパートに切り替わるまで、出力ストリームごとに最大このサイズまでメモリにバッファリングされるため、値を大きくするとメモリ使用量が増加し、同時実行される出力ストリーム数に比例して増加します。マルチパートを完全に回避しようとして値を大きくしすぎると、アップロードがそのまま失敗することもあります。AWS S3 は単一の `PutObject` が 5 GiB を超えるオブジェクトを拒否し、S3 互換オブジェクトストレージの上限はこれと異なる場合があります。変更は進行中のアップロードにも反映されます。値は 0 より大きい必要があり、0 以下の値は拒否されます。有効な値は、BE のコマンドラインで渡された対応する `--fslib_*` gflag を上書きします。BE 起動時に拒否された値は適用されず、BE は以前に有効だった値を保持して警告ログを出力するため、この項目が表示する値が実際に有効な値と異なる場合があります。この項目は共有データクラスタの starlet アップロードを制御するもので、`experimental_s3_*` 項目とは無関係です。
- 導入バージョン: v4.1.5, v4.2

### starlet_fslib_s3_min_upload_part_size

- デフォルト: 5242880
- タイプ: Int64
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データクラスタにおいて、S3 または S3 互換オブジェクトストレージへのマルチパートアップロードで使用するパートサイズです。パートのアップロードまで、出力ストリームごとに最大このサイズまでメモリにバッファリングされるため、値を大きくするとメモリ使用量が増加し、同時実行される出力ストリーム数に比例して増加します。値を小さくしすぎるとリクエスト数が増加し、AWS S3 の 10,000 パート上限を超えたり、最小パートサイズ 5 MB を下回ったりする可能性があります。他の S3 互換ストレージでは制限が異なります。変更は進行中のアップロードにも反映されます。値は 0 より大きい必要があり、0 以下の値は拒否されます。有効な値は、BE のコマンドラインで渡された対応する `--fslib_*` gflag を上書きします。BE 起動時に拒否された値は適用されず、BE は以前に有効だった値を保持して警告ログを出力するため、この項目が表示する値が実際に有効な値と異なる場合があります。この項目は共有データクラスタの starlet アップロードを制御するもので、`experimental_s3_*` 項目とは無関係です。
- 導入バージョン: v4.1.5, v4.2

### starlet_grpc_client_enable_http_proxy

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: 共有データクラスタで、この CN が StarMgr および他の CN に対して開始する gRPC 接続が、CN プロセスの環境変数で設定された HTTP プロキシを経由するかどうか。これらの接続は、tablet 情報の照会（GetShard）、worker ハートビート、tablet レプリカ情報の更新、および CN 間の Data Cache のレプリケーションに使用されます。CN は小文字の `grpc_proxy`、`https_proxy`、`http_proxy` 環境変数からのみプロキシを取得し、小文字の `no_grpc_proxy` または `no_proxy` に記載されたホストに対してのみプロキシをバイパスします。デフォルト値の `false` では、これらの環境変数を無視して直接接続します。そのため、CN プロセスが他の外部通信用のプロキシ設定を継承しており、そのバイパスリストにクラスタノードのアドレスが含まれていない場合でも、クラスタノード間の通信がプロキシに送られることはありません。これらの接続がプロキシを経由する必要がある場合にのみ `true` に設定してください。これは以前のバージョンの動作です。この項目は、オブジェクトストレージへのアクセスなど、CN の他の外部通信には影響しません。CN はこの項目を起動時に一度だけ読み取るため、変更は CN の再起動後にのみ有効になります。FE 側の接続については、FE パラメータ `starmgr_grpc_client_enable_http_proxy` を参照してください。
- 導入バージョン: v4.2.1

### starlet_port

- デフォルト: 9070
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: BE および CN のための追加のエージェントサービスポート。
- 導入バージョン: -

### starlet_star_cache_disk_size_percent

- デフォルト: 80
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: 共有データクラスタで Data Cache が使用できるディスク容量の割合。`datacache_unified_instance_enable` が `false` の場合のみ有効です。
- 導入バージョン: v3.1

### starlet_star_cache_skip_fresh_block_checksum_verification

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: 共有データクラスタで、この CN プロセスが書き込み、その後追い出されていない Data Cache のディスクブロックについて、後続のリクエストが最初にアクセスする際にブロック全体のチェックサム読み取りをスキップするかどうか。この検証はブロック全体をディスクから読み直して、プロセスが書き込んだばかりでまだメモリ上で追跡しているデータを検査するため、新しくキャッシュされたすべてのブロックの初回アクセスでディスク読み取りが 1 回余分に発生します。この項目を `false` に設定すると初回アクセス時にすべてのブロックを検証します。これはキャッシュディスクが保存済みデータを破損させている疑いがある場合にのみ、そのコストに見合います。この項目の設定にかかわらず、プロセスの前回の実行から引き継いだブロックは常に検証されます。現在のプロセスはその書き込みを見ていないためです。この項目は Data Cache の初期化時に一度だけ読み取られます。
- 導入バージョン: v4.2.0

### starlet_star_cache_write_overwrite

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで、Data Cache への書き込みが同じキーで既にキャッシュされているオブジェクトを置き換えるかどうか。この項目が `false` の場合、既存のオブジェクトを保持し、その書き込みは成功として報告されます。これは、書き込むバイト列が既にキャッシュされている内容と同じであるリードスルーのフィル経路に適しています。`true` に設定すると、古い、または破損している疑いのあるブロックを再読み取りで更新できます。Data Cache は書き込みのたびにこの項目を読み取るため、変更はキャッシュを再初期化することなく次の書き込みから有効になります。
- 導入バージョン: v4.2.1

### starlet_starmgr_client_compression_type

- デフォルト: none
- タイプ: String
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで、この CN が StarMgr に送信する worker ハートビートに適用する圧縮方式。このハートビートは CN 上の tablet ごとに 1 エントリを運ぶため、クラスタ内で最大の定期リクエストになります。有効な値: `none` と `zstd`。`zstd` は同じ RPC タイムアウトの予算内でハートビートスレッド上でペイロードを圧縮し、FE が展開します。`none` はハートビートを圧縮せずに送信します。この仕組みを持たない FE は圧縮されたハートビートを破棄するため、CN を切り替える前に FE が展開できる必要があります。先に FE をアップグレードし、その後で CN にこの項目を設定してください。認識できない値は記録された上で `none` にフォールバックし、CN の起動は妨げられません。
- 導入バージョン: v4.2.0

### starlet_use_star_cache

- デフォルト: v3.1 では false、v3.2.3 以降は true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで Data Cache を有効にするかどうか。`true` はこの機能を有効にすることを示し、`false` は無効にすることを示します。デフォルト値は v3.2.3 以降、`false` から `true` に設定されました。
- 導入バージョン: v3.1

### starlet_write_file_with_tag

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスターにおいて、オブジェクトストレージに書き込まれたファイルにオブジェクトストレージタグを付与し、便利なカスタムファイル管理を行うかどうか。
- 導入バージョン: v3.5.3

### table_schema_service_max_retries

- デフォルト: 3
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: Table Schema Service リクエストの最大リトライ回数。
- 導入バージョン: v4.1

## データレイク

### datacache_block_buffer_enable

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: Data Cache の効率を最適化するために Block Buffer を有効にするかどうか。Block Buffer が有効な場合、システムは Data Cache から Block データを読み取り、一時バッファにキャッシュし、頻繁なキャッシュ読み取りによる余分なオーバーヘッドを削減します。
- 導入バージョン: v3.2.0

### datacache_disk_adjust_interval_seconds

- デフォルト: 10
- タイプ: Int
- 単位: 秒
- 変更可能: はい
- 説明: Data Cache の自動容量スケーリングの間隔。定期的に、システムはキャッシュディスクの使用状況をチェックし、必要に応じて自動スケーリングをトリガーします。
- 導入バージョン: v3.3.0

### datacache_disk_idle_seconds_for_expansion

- デフォルト: 180（v4.2.0 以前: 7200）
- タイプ: Int
- 単位: 秒
- 変更可能: はい
- 説明: Data Cache の自動拡張のための最小待機時間。ディスク使用率がこの期間を超えて `datacache_disk_low_level` を下回る場合にのみ、自動スケーリングがトリガーされます。v4.2.1 以降、デフォルト値は `7200` から `180` に変更されました。
- 導入バージョン: v3.3.0

### datacache_disk_size

- デフォルト: 100%
- タイプ: String
- 単位: -
- 変更可能: はい
- 説明: 単一ディスクにキャッシュできるデータの最大量。パーセンテージ (例: `80%`) または物理的な制限 (例: `2T`、`500G`) として設定できます。たとえば、2 つのディスクを使用し、`datacache_disk_size` パラメータの値を `21474836480` (20 GB) に設定した場合、これらの 2 つのディスクに最大 40 GB のデータをキャッシュできます。パーセンテージは、各 `storage_root_path` が存在するディスクの容量に対する割合です。デフォルト値は `100%` です。`enable_datacache_disk_auto_adjust` が `true` (デフォルト) の場合、システムはディスク使用率に基づいて実際のディスクキャッシュ容量を自動調整し、この項目はその容量の上限のみを設定します。`0` はディスクキャッシュを無効にします。
- 導入バージョン: -

### datacache_enable

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: Data Cache を有効にするかどうか。`true` は Data Cache が有効であることを示し、`false` は無効であることを示します。デフォルト値は v3.3 から `true` に変更されました。
- 導入バージョン: -

### datacache_eviction_policy

- デフォルト: slru
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: Data Cache のエビクションポリシー。有効な値: `lru` (最も最近使用されていない) および `slru` (セグメント化された LRU)。
- 導入バージョン: v3.4.0

### datacache_inline_item_count_limit

- デフォルト: 130172
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: Data Cache のインラインキャッシュアイテムの最大数。特に小さいキャッシュブロックの場合、Data Cache はそれらを `inline` モードで保存し、ブロックデータとメタデータをメモリに一緒にキャッシュします。
- 導入バージョン: v3.4.0

### datacache_lru_shard_evict_fallback_enable

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: Data Cache の LRU シャードが補充中、または自身で十分な空きを確保できない場合に、他のシャードのエントリを削除できるかどうか。`false` に設定すると、シャードが自身のエントリのみを削除する動作に戻り、`datacache_lru_shard_refill_low_watermark_percent` と `datacache_lru_shard_refill_high_watermark_percent` は無視されます。
- 導入バージョン: v4.2.1

### datacache_lru_shard_refill_low_watermark_percent

- デフォルト: 50
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: Data Cache の LRU シャードの使用量が容量のこの割合を下回ると、自身のエントリを削除する代わりに最大のシャードから補充され、`datacache_lru_shard_refill_high_watermark_percent` に達するまで続きます。この値は `datacache_lru_shard_refill_high_watermark_percent` を超えてはいけません。両方のパラメータを `0` に設定すると補充は無効になります。
- 導入バージョン: v4.2.1

### datacache_lru_shard_refill_high_watermark_percent

- デフォルト: 70
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: Data Cache の LRU シャードの補充を停止する容量の割合。有効な値: `datacache_lru_shard_refill_low_watermark_percent` から `100`。両方のパラメータを `0` に設定すると補充は無効になります。
- 導入バージョン: v4.2.1

### datacache_mem_size

- デフォルト: 0
- タイプ: String
- 単位: -
- 変更可能: はい
- 説明: メモリにキャッシュできるデータの最大量。パーセンテージ (例: `10%`) または物理的な制限 (例: `10G`、`21474836480`) として設定できます。
- 導入バージョン: -

### datacache_min_disk_quota_for_adjustment

- デフォルト: 10737418240
- タイプ: Int
- 単位: バイト
- 変更可能: はい
- 説明: Data Cache 自動スケーリングのための最小有効容量。システムがキャッシュ容量をこの値未満に調整しようとする場合、キャッシュ容量は直接 `0` に設定され、キャッシュ容量の不足による頻繁なキャッシュの充填と削除によるパフォーマンスの低下を防ぎます。
- 導入バージョン: v3.3.0

### disk_high_level

- デフォルト: 90
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: キャッシュ容量の自動スケーリングをトリガーするディスク使用率 (パーセンテージ) の上限。この値を超えると、システムは Data Cache からキャッシュデータを自動的に削除します。v3.4.0 以降、デフォルト値は `80` から `90` に変更されました。この項目はバージョン4.0以降、`datacache_disk_high_level` から `disk_high_level` に名称変更されました。
- 導入バージョン: v3.3.0

### disk_low_level

- デフォルト: 60
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: キャッシュ容量の自動スケーリングをトリガーするディスク使用率 (パーセンテージ) の下限。ディスク使用率が `datacache_disk_idle_seconds_for_expansion` で指定された期間を超えてこの値を下回り、Data Cache に割り当てられたスペースが完全に利用される場合、システムは上限を増やしてキャッシュ容量を自動的に拡張します。この項目はバージョン4.0以降、`datacache_disk_low_level` から `disk_low_level` に名称変更されました。
- 導入バージョン: v3.3.0

### disk_safe_level

- デフォルト: 80
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: Data Cache のディスク使用率 (パーセンテージ) の安全レベル。Data Cache が自動スケーリングを実行する際、システムはディスク使用率をこの値にできるだけ近づけることを目標にキャッシュ容量を調整します。v3.4.0 以降、デフォルト値は `70` から `80` に変更されました。この項目はバージョン4.0以降、`datacache_disk_safe_level` から `disk_safe_level` に名称変更されました。
- 導入バージョン: v3.3.0

### enable_connector_sink_spill

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 外部テーブルへの書き込み時にスピリングを有効化するかどうか。この機能を有効にすると、メモリ不足時に外部テーブルへの書き込みによって大量の小さなファイルが生成されるのを防ぎます。現在、この機能は Iceberg テーブルへの書き込みのみをサポートしています。
- 導入バージョン: v4.0.0

### enable_datacache_disk_auto_adjust

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: Data Cache ディスク容量の自動スケーリングを有効にするかどうか。これを有効にすると、システムは現在のディスク使用率に基づいてキャッシュ容量を動的に調整します。この項目はバージョン4.0以降、`datacache_auto_adjust_enable` から `enable_datacache_disk_auto_adjust` に名称変更されました。
- 導入バージョン: v3.3.0

### datacache_unified_instance_enable

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: いいえ
- 説明: 共有データクラスタで、internal catalog と external catalog のデータキャッシュを統一された Data Cache インスタンスで管理するかどうか。
- 導入バージョン: v3.4.0

### external_table_clear_corrupted_cache_data

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 外部テーブルのファイル（例: Hive テーブル、Iceberg テーブル）の破損したデータキャッシュをシステムがクリアすることを許可するかどうか。データキャッシュから読み取った内容のデコードに失敗した場合、システムは読み取ったキャッシュブロックを削除し、次回の読み取りではリモートストレージから読み直します。Parquet ファイルでまだ行が返されていない場合、システムはまずデータキャッシュをバイパスしてファイルを再読み取りし、それが成功した場合にのみキャッシュブロックを削除します。この項目は共有データクラスタの内部テーブルには影響しません。内部テーブルは `lake_clear_corrupted_cache_data` で制御されます。
- 導入バージョン: v4.2.0

### jdbc_connection_idle_timeout_ms

- デフォルト: 600000
- タイプ: Int
- 単位: ミリ秒
- 変更可能: いいえ
- 説明: JDBC 接続プール内のアイドル接続が期限切れになるまでの時間。JDBC 接続プール内の接続アイドル時間がこの値を超えると、接続プールは設定項目 `jdbc_minimum_idle_connections` で指定された数を超えるアイドル接続を閉じます。接続プールがこの時間内にどのクエリにも使用されない場合、BE は `jdbc_minimum_idle_connections` で保持されている接続を含む接続プール全体を閉じ、次のクエリで新しく作成します。これにより、削除または変更された JDBC Catalog およびリソースの接続プールが解放されます。
- 導入バージョン: -

### jdbc_connection_pool_size

- デフォルト: 8
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: JDBC 接続プールのサイズ。各 BE ノードで、同じ `jdbc_url` を持つ外部テーブルにアクセスするクエリは同じ接続プールを共有します。
- 導入バージョン: -

### jdbc_minimum_idle_connections

- デフォルト: 1
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: JDBC 接続プール内の最小アイドル接続数。
- 導入バージョン: -

### jdbc_connection_max_lifetime_ms

- デフォルト: 300000
- タイプ: Long
- 単位: ミリ秒
- 変更可能: いいえ
- 説明: JDBC接続プール内の接続の最大有効期間。古い接続を防ぐため、このタイムアウトの前に接続はリサイクルされます。許可される最小値は30000（30秒）です。
- 導入バージョン: -

### jdbc_connection_keepalive_time_ms

- デフォルト: 30000
- タイプ: Long
- 単位: ミリ秒
- 変更可能: いいえ
- 説明: アイドル状態のJDBC接続のキープアライブ間隔。アイドル状態の接続は、古い接続をプロアクティブに検出するために、この間隔でテストされます。0に設定するとキープアライブプロービングを無効にします。有効な場合、>= 30000かつ`jdbc_connection_max_lifetime_ms`より小さい必要があります。無効な有効値はサイレントに無効化されます（0にリセット）。
- 導入バージョン: -

### lake_clear_corrupted_cache_data

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタにおいて、システムが破損したデータキャッシュをクリアすることを許可するかどうか。
- 導入バージョン: v3.4

### lake_pk_index_sst_verify_checksum

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタにおいて、クラウドネイティブ主キーインデックスの sstable を読み取る際（ポイントルックアップおよび Compaction マージ）にブロックの Checksum を検証するかどうか。有効にすると、破損したバイト列（通常は破損したローカルキャッシュのコピーに起因）は Corruption エラーとして確定的に失敗し、破損キャッシュのクリーンアップがトリガーされます。誤って解析されたり、誤ったインデックス値が静かに返されたりすることを防ぎます。なお、破損キャッシュの自動クリーンアップには `lake_clear_corrupted_cache_data` の有効化も必要です。
- 導入バージョン: v4.1

### lake_clear_corrupted_cache_meta

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタにおいて、システムが破損したメタデータキャッシュをクリアすることを許可するかどうか。対象は Tablet メタデータファイルとトランザクションログ（txn log）ファイルのローカルキャッシュです。これらのファイルの読み取りで破損エラーが発生した場合、システムはキャッシュされたコピーを削除し、リモートストレージからファイルを 1 回再読み込みします。
- 導入バージョン: v3.3

### lake_enable_horizontal_compaction_fill_data_cache

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタで horizontal compaction タスクが読み取った入力データをローカルディスクにキャッシュすることを許可するかどうか。horizontal compaction は各入力セグメントを一度だけ読み取り、入力 rowset はタスク終了後すぐに置き換えられるため、そのデータをキャッシュすると主にクエリのホットデータがローカルキャッシュから追い出されます。`true` に設定すると、常にキャッシュする従来の動作に戻ります。
- 導入バージョン: v4.2

### lake_enable_vertical_compaction_fill_data_cache

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: 共有データクラスタでコンパクションタスクがローカルディスクにデータをキャッシュすることを許可するかどうか。
- 導入バージョン: v3.1.7, v3.2.3

### lake_replication_read_buffer_size

- デフォルト: 16777216
- タイプ: Long
- 単位: Bytes
- 変更可能: はい
- 説明: 共有データのクロスクラスタレプリケーション（lake replication）でセグメントファイルをダウンロードする際に使用する読み取りバッファサイズ。この値はリモートファイルの読み取りごとの割り当てサイズを決定し、実際にはこの設定値と 1 MB の大きい方が使用されます。値を大きくすると読み取り回数が減りスループットが向上しますが、並行ダウンロードごとのメモリ使用量が増加します。値を小さくするとメモリ使用量は減りますが I/O 呼び出し回数が増加します。ネットワーク帯域幅、ストレージ I/O 特性、並列レプリケーションスレッド数に応じて調整してください。
- 導入バージョン: v4.1.2

### lake_replication_max_file_copy_retry

- デフォルト: 3
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データのクロスクラスタレプリケーション（lake-to-lake replication）における非セグメントファイル（`.sst`、`.delvec`、`.del`、`.cols`）コピーの最大リトライ回数。各試行でコピー済みファイルサイズがソースと一致するか検証し、オブジェクトストレージの一時的な問題による切り詰められたコピーを検出します。不安定なストレージ上でレプリケーション中にファイル破損が頻発する場合、この値を増やしてください。
- 導入バージョン: v4.1.2

### lake_replication_file_copy_threads

- デフォルト: 16
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: 共有データのクロスクラスタレプリケーション（lake-to-lake replication）でファイルごとのコピーに使用する CN 全体の専用スレッドプールのサイズ。デフォルト値は、CPU コア数に関係なく、同時コピータスク数とその読み取りバッファを制限します。`0` は `cpu_cores * 4` を意味し、負の値は `-value * cpu_cores` を意味します。このプールは起動時に一度だけ作成されるため、サイズ変更には CN の再起動が必要です。
- 導入バージョン: v4.1.2

### lake_replication_max_parallel_files_per_tablet

- デフォルト: 4
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データのクロスクラスタレプリケーション（lake-to-lake replication）で、1 つの tablet に対して同時にコピーするファイルの最大数。すべての tablet が CN 全体の `lake_replication_file_copy_threads` プールを共有するため、この設定により 1 つの tablet がプールを占有することを防ぎます。値が `1` 以下の場合、各 tablet 内のファイルコピーは直列化されます。
- 導入バージョン: v4.1.4

### lake_replication_parallel_copy_min_file_count

- デフォルト: 2
- タイプ: Int
- 単位: -
- 変更可能: はい
- 説明: 共有データのクロスクラスタレプリケーション（lake-to-lake replication）で、tablet 内のファイルを並列にコピーするために必要な最小ファイル数。このパラメータを `0` に設定すると専用ファイルコピープールが無効になり、呼び出し元のレプリケーションタスクでファイルコピーが実行されます。
- 導入バージョン: v4.1.2

### lake_service_max_concurrency

- デフォルト: 0
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: 共有データクラスタにおける RPC リクエストの最大同時実行数。このしきい値に達すると、受信リクエストは拒否されます。この項目が `0` に設定されている場合、同時実行数に制限はありません。
- 導入バージョン: -

### query_max_memory_limit_percent

- デフォルト: 90
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: クエリプールが使用できる最大メモリ。プロセスメモリ制限のパーセンテージとして表されます。
- 導入バージョン: v3.1.0

### rocksdb_max_write_buffer_memory_bytes

- デフォルト: 1073741824
- タイプ: Int64
- 単位: -
- 変更可能: No
- 説明: RocksDB の meta 用 write buffer の最大サイズです。デフォルトは 1GB です。
- 導入バージョン: v3.5.0

### rocksdb_write_buffer_memory_percent

- デフォルト: 5
- タイプ: Int64
- 単位: -
- 変更可能: No
- 説明: RocksDB の meta 用 write buffer に割り当てるメモリの割合です。デフォルトはシステムメモリの 5% です。ただし、これに加えて、最終的に算出される write buffer メモリのサイズは 64MB 未満にならず、1G を超えません（rocksdb_max_write_buffer_memory_bytes）。
- 導入バージョン: v3.5.0

##### lake_balance_tablets_threshold

- デフォルト: 0.15
- タイプ: Double
- 単位: -
- 変更可能: Yes
- 説明: 共有データクラスタでのワーカー間の tablet バランスを判断するためにシステムが使用するしきい値。アンバランスファクターは次のように計算されます: `f = (MAX(tablets) - MIN(tablets)) / AVERAGE(tablets)`。ファクターが `lake_balance_tablets_threshold` を超える場合、tablet バランスがトリガーされます。この項目は `lake_enable_balance_tablets_between_workers` が `true` に設定されている場合にのみ有効です。
- 導入バージョン: v3.3.4

## その他

### default_mv_resource_group_concurrency_limit

- デフォルト: 0
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: リソースグループ `default_mv_wg` のマテリアライズドビューリフレッシュタスクの最大同時実行数 (BE ノードごと)。デフォルト値 `0` は制限がないことを示します。非推奨: v3.4 以降、FE が `default_mv_wg` を永続化して BE に送信するため、この項目は効果がありません。代わりに `ALTER RESOURCE GROUP default_mv_wg WITH (...)` を使用してください。
- 導入バージョン: v3.1

### default_mv_resource_group_cpu_limit

- デフォルト: 1
- タイプ: Int
- 単位: -
- 変更可能: いいえ
- 説明: リソースグループ `default_mv_wg` のマテリアライズドビューリフレッシュタスクで使用できる最大 CPU コア数 (BE ノードごと)。非推奨: v3.4 以降、FE が `default_mv_wg` を永続化して BE に送信するため、この項目は効果がありません。代わりに `ALTER RESOURCE GROUP default_mv_wg WITH (...)` を使用してください。
- 導入バージョン: v3.1

### default_mv_resource_group_memory_limit

- デフォルト: 0.8
- タイプ: Double
- 単位: 
- 変更可能: いいえ
- 説明: リソースグループ `default_mv_wg` のマテリアライズドビューリフレッシュタスクで使用できる最大メモリ比率 (BE ノードごと)。デフォルト値はメモリの 80% を示します。非推奨: v3.4 以降、FE が `default_mv_wg` を永続化して BE に送信するため、この項目は効果がありません。代わりに `ALTER RESOURCE GROUP default_mv_wg WITH (...)` を使用してください。
- 導入バージョン: v3.1

### default_mv_resource_group_spill_mem_limit_threshold

- デフォルト: 0.8
- タイプ: Double
- 単位: -
- 変更可能: いいえ
- 説明: リソースグループ `default_mv_wg` のマテリアライズドビューリフレッシュタスクで中間結果のスピリングをトリガーする前のメモリ使用量のしきい値。デフォルト値はメモリの 80% を示します。非推奨: v3.4 以降、FE が `default_mv_wg` を永続化して BE に送信するため、この項目は効果がありません。代わりに `ALTER RESOURCE GROUP default_mv_wg WITH (...)` を使用してください。
- 導入バージョン: v3.1

### enable_resolve_hostname_to_ip_in_load_error_url

- デフォルト: false
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: `error_urls` デバッグのために、オペレーターがFEハートビートからの元のホスト名を使用するか、環境要件に基づいてIPアドレスへの解決を強制するかを選択できるようにするかどうか。
  - `true`: ホスト名をIPアドレスに変換します。
  - `false` (デフォルト): エラーURLに元のホスト名を保持します。
- 導入バージョン: v4.0.1

### enable_retry_apply

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: Yes
- 説明: 有効な場合、再試行可能と分類される Tablet の apply 失敗（例えば一時的なメモリ制限エラー）は直ちにタブレットをエラーにマークするのではなく、再試行のために再スケジュールされます。TabletUpdates の再試行経路は次の試行を現在の失敗回数に `retry_apply_interval_second` を乗じてスケジュールし、最大 600s にクランプするため、連続する失敗に伴ってバックオフが大きくなります。明示的に再試行不可なエラー（例えば corruption）は再試行をバイパスして apply プロセスを直ちにエラー状態にします。再試行は全体のタイムアウト／終了条件に達するまで続き、その後 apply はエラー状態になります。これをオフにすると、失敗した apply タスクの自動再スケジュールが無効になり、失敗した apply は再試行なしでエラー状態に移行します。
- 導入バージョン: v3.2.9

### enable_token_check

- デフォルト: true
- タイプ: Boolean
- 単位: -
- 変更可能: はい
- 説明: トークンチェックを有効にするかどうかを制御するブール値。`true` はトークンチェックを有効にすることを示し、`false` は無効にすることを示します。
- 導入バージョン: -

### load_replica_status_check_interval_ms_on_failure

- デフォルト: 2000
- タイプ: Int
- 単位: ミリ秒
- 変更可能: はい
- 説明: 最後のチェック RPC が失敗した場合に、セカンダリレプリカがプライマリレプリカに対して状態を確認する間隔。
- 導入バージョン: 3.5.1

### load_replica_status_check_interval_ms_on_success

- デフォルト: 15000
- タイプ: Int
- 単位: ミリ秒
- 変更可能: はい
- 説明: 最後のチェック RPC が成功した場合に、セカンダリレプリカがプライマリレプリカに対して状態を確認する間隔。
- 導入バージョン: 3.5.1

### max_length_for_bitmap_function

- デフォルト: 1000000
- タイプ: Int
- 単位: バイト
- 変更可能: いいえ
- 説明: ビットマップ関数の入力値の最大長。
- 導入バージョン: -

### max_length_for_to_base64

- デフォルト: 200000
- タイプ: Int
- 単位: バイト
- 変更可能: いいえ
- 説明: to_base64() 関数の入力値の最大長。
- 導入バージョン: -

### memory_high_level

- デフォルト: 75
- タイプ: Long
- 単位: Percent
- 変更可能: Yes
- 説明: プロセスのメモリ上限に対する割合で表されるハイウォーターメモリ閾値。総メモリ使用量がこの割合を超えると、BE はメモリ圧力を緩和するために徐々にメモリを解放し始めます（現在はデータキャッシュと更新キャッシュの追い出し、および共有データのメタデータキャッシュの縮小で実施）。モニタはこの値を用いて memory_high = mem_limit * memory_high_level / 100 を計算し、消費量が `>` memory_high の場合は GC アドバイザに導かれた制御されたエビクションを行います；消費量が別の設定である memory_urgent_level を超えると、より攻撃的な即時削減が行われます。この値は閾値超過時に一部のメモリ集約的な操作（例えば primary-key preload）を無効化するかどうかの判断にも使われます。memory_urgent_level と合わせた検証を満たす必要があります（memory_urgent_level `>` memory_high_level、memory_high_level `>=` 1、memory_urgent_level `<=` 100）。
- 導入バージョン: v3.2.0

### olap_string_max_length

- デフォルト: 1048576
- タイプ: Int
- 単位: バイト
- 変更可能: はい
- 説明: `repeat` や `concat` などの BE 文字列関数が、各結果のサイズを制限するために使用する文字列の最大長です。デフォルトは 1 MiB です。結果がこの上限を超えると、これらの関数は `NULL` を返します。上限は文字数ではなくバイト数で計算されます。
- 導入バージョン: -

### report_exec_rpc_request_retry_num

- デフォルト: 10
- タイプ: Int
- 単位: -
- 変更可能: Yes
- 説明: FE に exec RPC リクエストを報告する際の RPC リクエストの再試行回数です。デフォルト値は 10 で、fragment instance finish RPC の場合に限り失敗した際に最大10回再試行されます。Report exec RPC request は load job にとって重要で、もしある fragment instance の finish 報告が失敗すると、load job はタイムアウトするまでハングする可能性があります。
- 導入バージョン: -

### sleep_one_second

- デフォルト: 1
- タイプ: Int
- 単位: Seconds
- 変更可能: No
- 説明: マスターアドレス/ハートビートがまだ利用できない場合や短いリトライ/バックオフが必要な場合に、BE エージェントのワーカースレッドが 1 秒間の一時停止として使用する小さなグローバルスリープ間隔（秒）。コードベースではいくつかのレポートワーカープール（例: ReportDiskStateTaskWorkerPool、ReportOlapTableTaskWorkerPool、ReportWorkgroupTaskWorkerPool）から参照され、ビジーウェイトを避けてリトライ中の CPU 消費を低減します。この値を増やすとリトライ頻度とマスターへの応答性が遅くなり、減らすとポーリング率と CPU 使用率が上がります。応答性とリソース使用のトレードオフを意識してのみ調整してください。
- 導入バージョン: v3.2.0

### small_file_dir

- デフォルト: `${STARROCKS_HOME}/lib/small_file/`
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: ファイルマネージャーによってダウンロードされたファイルを保存するために使用されるディレクトリ。
- 導入バージョン: -

### upload_buffer_size

- デフォルト: 4194304
- タイプ: Int
- 単位: Bytes
- 変更可能: Yes
- 説明: スナップショットファイルをリモートストレージ（broker や直接 FileSystem）へアップロードする際のファイルコピー操作で使用するバッファサイズ（バイト単位）。アップロード経路（snapshot_loader.cpp）では、この値が各アップロードストリームの読み書きチャンクサイズとして fs::copy に渡されます。デフォルトは 4 MiB です。高レイテンシや高帯域のリンクではこの値を増やすことでスループットが向上することがありますが、同時アップロードごとのメモリ使用量が増加します。値を小さくするとストリームごとのメモリは減少しますが転送効率が落ちる可能性があります。upload_worker_count や利用可能な全体メモリと合わせて調整してください。
- 導入バージョン: 3.2.13

### user_function_dir

- デフォルト: `${STARROCKS_HOME}/lib/udf`
- タイプ: String
- 単位: -
- 変更可能: いいえ
- 説明: ユーザー定義関数 (UDF) を保存するために使用されるディレクトリ。
- 導入バージョン: -
