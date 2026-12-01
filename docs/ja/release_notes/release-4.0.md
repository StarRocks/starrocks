---
displayed_sidebar: docs
description: "StarRocks 4.0 リリースノート: DECIMAL256、File Bundling、マルチテーブル書き込みトランザクション、Iceberg compaction。"
products: [oss]
---

# StarRocks バージョン 4.0

:::warning
**ダウングレードに関する注意事項**

<<<<<<< HEAD
- StarRocks を v4.0 にアップグレードした後、v3.5.0 および v3.5.1 にダウングレードしないでください。そうするとメタデータの非互換性が発生し、FE がクラッシュする可能性があります。これらの問題を回避するには、クラスタを v3.5.2 以降にダウングレードする必要があります。

- クラスターを v4.0.3 から v3.5.2～v3.5.10 にダウングレードする前に、以下のステートメントを実行してください。
=======
- StarRocks を v4.0 にアップグレードした後、v3.5.0 および v3.5.1 に直接ダウングレードしNOTでください。直接ダウングレードすると、メタデータの非互換性や FE のクラッシュを引き起こします。これらの問題を回避するには、v3.5.2 以降にクラスターをダウングレードする必要があります。
- クラスターを v4.0.2 から v4.0.1、v4.0.0、v3.5.2～v3.5.10 にダウングレードする前に、次のステートメントを実行してください。
>>>>>>> 2d9d412 ([Doc] Add release notes for StarRocks v4.0.18 (#82266))

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=false;
  ```

<<<<<<< HEAD
:::

## 4.0.10
=======
  クラスターを v4.0.2 以降に再度アップグレードした後、次のステートメントを実行してください。

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=true;
  ```
:::

## 4.0.18 {/* #4018 */}

リリース日：2026 年 11 月 13 日

### 改善 {/* #improvements */}

- ベースバージョンのメタデータをデリートベクターローダーにキャッシュし、メタキャッシュがヒットした際には `TabletMetadataPB` のディープコピーをスキップすることで、共有データ Primary Key Compaction におけるメタデータコピーを削減しました。[#71905](https://github.com/StarRocks/starrocks/pull/71905) [#73071](https://github.com/StarRocks/starrocks/pull/73071)
- StarMgr および Starlet を v4.0.10 にアップグレードしました。[#81507](https://github.com/StarRocks/starrocks/pull/81507)
- CVE-2026-59739、CVE-2026-59969、CVE-2026-79993 に対応するため、FE の ZooKeeper 依存関係を 3.9.6 にアップグレードしました。[#81292](https://github.com/StarRocks/starrocks/pull/81292)
- バッファリングされたパススルーチャンクが、クエリおよびプロセスメモリに計上されるようになりました。[#80910](https://github.com/StarRocks/starrocks/pull/80910)
- Lake Compaction の読み取りバッファが、ワーカーごとのメモリ予算によって制限されるようになりました。[#80229](https://github.com/StarRocks/starrocks/pull/80229)
- バッチ処理された `getShardInfo` 呼び出しごとのシャード数が制限されるようになりました。[#81197](https://github.com/StarRocks/starrocks/pull/81197)
- Primary Key Compaction におけるレベル `-1` の rowset 選択が制限されるようになりました。[#80471](https://github.com/StarRocks/starrocks/pull/80471)

### バグ修正 {/* #bug-fixes */}

以下の問題が修正されました。

- パススルーエクスチェンジが、受信側がキャンセルされた後もチャンクの追加を続けてしまう問題、および `PassThroughChannel` における解放後使用（use-after-free）の問題を修正しました。[#76603](https://github.com/StarRocks/starrocks/pull/76603) [#77088](https://github.com/StarRocks/starrocks/pull/77088)
- 再利用される CTE が複数存在するクエリで、強制インライン化の上限に達した際に `no executable plan for this sql` で失敗する問題、および 2 つの名前で 1 つの列を出力する強制再利用 CTE が BE をクラッシュさせる可能性がある問題を修正しました。[#77018](https://github.com/StarRocks/starrocks/pull/77018) [#80158](https://github.com/StarRocks/starrocks/pull/80158)
- `DISTINCT` が破棄する列を基準に並べ替える `SELECT DISTINCT` が拒否されるようになりました。[#77217](https://github.com/StarRocks/starrocks/pull/77217)
- パーティションプルーニングの問題：推論されたパーティション述語によるプルーニング時に NULL パーティションが削除されてしまう問題、およびパーティションキーに対する `IS NULL` が、型の最小値より下ではなく最小値そのもので検索されてしまう問題を修正しました。[#77596](https://github.com/StarRocks/starrocks/pull/77596) [#79257](https://github.com/StarRocks/starrocks/pull/79257)
- 親タプルを持たないスロットでのプランナー障害、TopN フィルターが列を持たないスロットをプローブする際の order-by ヒントに関する問題、スカラーシャトルにおける未登録の辞書演算子に関する問題、および `VARBINARY` 列に対する等価フィルターに関する問題を修正しました。[#78050](https://github.com/StarRocks/starrocks/pull/78050) [#78527](https://github.com/StarRocks/starrocks/pull/78527) [#79310](https://github.com/StarRocks/starrocks/pull/79310) [#81310](https://github.com/StarRocks/starrocks/pull/81310)
- グローバル辞書の問題：高速スキーマ変更後に辞書が無効化されない問題、派生辞書が誤って畳み込まれる問題、緩和された辞書が符号付きバイト順でマージされる問題、および skew join v2 が shuffle exchange を置き換えた際にグローバル辞書の式が失われる問題を修正しました。[#78599](https://github.com/StarRocks/starrocks/pull/78599) [#78633](https://github.com/StarRocks/starrocks/pull/78633) [#78659](https://github.com/StarRocks/starrocks/pull/78659) [#78672](https://github.com/StarRocks/starrocks/pull/78672)
- 範囲外のベクトル検索クエリベクトルにおける BE の異常終了、`PERCENTILE` 値に対する `DISTINCT` 集計における異常終了、`INT64_MAX` を超える JSON 数値における異常終了、および保持できないほど大きい `array_generate` 範囲における異常終了を修正しました。これらは現在、拒否されるか、異常終了することなく処理されます。[#78658](https://github.com/StarRocks/starrocks/pull/78658) [#78795](https://github.com/StarRocks/starrocks/pull/78795) [#78969](https://github.com/StarRocks/starrocks/pull/78969) [#80205](https://github.com/StarRocks/starrocks/pull/80205)
- `EXCEPT`/`INTERSECT` とハッシュジョインの入力との間でドライバーのパーティショニングが整合していなかった問題、送信側ですでに整合済みの Bucket Shuffle Join の入力が再パーティショニングされてしまう問題、およびバケットプロパティがパイプラインソースのパーティションタイプと共に伝播されない問題を修正しました。[#78920](https://github.com/StarRocks/starrocks/pull/78920) [#79769](https://github.com/StarRocks/starrocks/pull/79769) [#80099](https://github.com/StarRocks/starrocks/pull/80099)
- ベクトルインデックスの rowset が負の `data_disk_size` を報告した際に、Compaction が SIGFPE でクラッシュする問題を修正しました。[#78959](https://github.com/StarRocks/starrocks/pull/78959)
- 両辺を比較しない ASOF ジョインの時間条件が拒否されるようになりました。[#79049](https://github.com/StarRocks/starrocks/pull/79049)
- skew-join salt テーブルの `generate_series` 引数の順序が誤っていた問題を修正しました。[#79268](https://github.com/StarRocks/starrocks/pull/79268)
- スピルに関する問題：スピルの追加またはパーティション分割が失敗した際にデータが失われる問題、スピルチャネルがクローズされた際にキューに入っていたスピルデータタスクが実行されてしまう問題、スピラーのフラッシュ all コールバックが 2 回実行される可能性がある問題、およびスピル可能な集計ソースが解放済みのスピラーに対して保護されていなかった問題を修正しました。[#79457](https://github.com/StarRocks/starrocks/pull/79457) [#80252](https://github.com/StarRocks/starrocks/pull/80252) [#81134](https://github.com/StarRocks/starrocks/pull/81134) [#81199](https://github.com/StarRocks/starrocks/pull/81199)
- `GROUP BY` のチェックにおいて、集計関数の構造体フィールドが拒否されてしまう問題を修正しました。[#79649](https://github.com/StarRocks/starrocks/pull/79649)
- 状態をラップできなかった Java UDAF のマージが、失敗する代わりに NULL を返してしまう問題を修正しました。[#80098](https://github.com/StarRocks/starrocks/pull/80098)
- Flat JSON に関する問題：Compaction が読み取りレイアウトを導出する際にスカラー型の flat JSON サブカラムを保持せず、すべての Compaction が flat JSON を完全な JSON にマージし直してしまう問題、およびパス導出用のトライが無制限であったため、キー名がデータとなっている JSON のロードが遅くメモリを大量に消費していた問題を修正しました。[#80295](https://github.com/StarRocks/starrocks/pull/80295) [#80316](https://github.com/StarRocks/starrocks/pull/80316)
- `append_selective_to` に関するアサーションが、誤った列サイズの選択と比較していた問題を修正しました。[#80324](https://github.com/StarRocks/starrocks/pull/80324)
- `tokenize()` が、定数引数に対して入力行ごとに 1 行ではなく、1 行のみを返してしまう問題を修正しました。[#80337](https://github.com/StarRocks/starrocks/pull/80337)
- `task_run_history` にアーカイブされたタスク実行定義内の認証情報がマスクされるようになりました。[#80447](https://github.com/StarRocks/starrocks/pull/80447)
- 単一列の LIST パーティション列における `MIN` と `MAX` が、パーティション定義から読み取られており、どの行にも存在しない値を返す可能性がありました。これまでの結果は誤っていたため、アップグレード後に結果が変わります。[#80558](https://github.com/StarRocks/starrocks/pull/80558)
- スキャン述語ビルダーが、スキャンされた列に対する唯一のコンジャンクト（例：`WHERE b > 'X' OR c NOT IN ('Y', NULL)`）を畳み込んでしまった際に、クエリが失敗するか BE がクラッシュする問題を修正しました。[#80572](https://github.com/StarRocks/starrocks/pull/80572)
- Iceberg REST catalog のユーザーエージェントが `NodeMgr` なしで構築されるようになり、チェックポイントスレッドでの NPE が修正されました。[#80660](https://github.com/StarRocks/starrocks/pull/80660)
- `map_agg` に decimal 型のキーを指定すると BE が異常終了する問題を修正しました。[#80673](https://github.com/StarRocks/starrocks/pull/80673)
- 定数の JSON または VARIANT 値を MAP にキャストすると 1 行の列が返されてしまい、その結果、`count()` のような集計が誤った値を返したり、それに対するフィルターが BE を異常終了させたりする可能性がありました。これまでの結果は誤っていたため、アップグレード後に結果が変わります。[#80679](https://github.com/StarRocks/starrocks/pull/80679)
- JSON のサブフィールドプルーニングを有効にした状態（デフォルト）では、フラットな JSON 列に対する `j->'$'` 上の関数が、すべての行で NULL を返していました。以前の結果は誤りだったため、アップグレード後に結果が変わります。[#80772](https://github.com/StarRocks/starrocks/pull/80772)
- brpc の future タイムアウトの契約が壊れており、開始直後にすべての EXPORT がキャンセルされていました。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- agg-state コンビネータがバッチ破棄を行う際のメモリリークと、min/max ランタイムフィルターの境界値に対するデータレースの問題です。[#81054](https://github.com/StarRocks/starrocks/pull/81054) [#81138](https://github.com/StarRocks/starrocks/pull/81138)
- Iceberg に関する問題：等価削除がパーティションにスコープされていなかった問題、複数の読み取り正確性に関する問題（未知の変換、ORC フィールド ID、昇格された境界値、未知の型、デフォルト値）、後続の読み取り問題（`SHOW CREATE TABLE` における未知の変換、`TIME`／`TIMESTAMPTZ` のデフォルト値、欠落した構造体のサブフィールド、デフォルト列に対するフィルター）、パーティション進化があるテーブルでの読み取りおよび挿入、書き込みデフォルトを持たない列が NULL として書き込まれない問題です。[#81139](https://github.com/StarRocks/starrocks/pull/81139) [#81257](https://github.com/StarRocks/starrocks/pull/81257) [#81311](https://github.com/StarRocks/starrocks/pull/81311) [#81401](https://github.com/StarRocks/starrocks/pull/81401) [#81362](https://github.com/StarRocks/starrocks/pull/81362)
- マテリアライズドビュー（MV）のリフレッシュに関する問題：削除されたベースパーティションの影響を受ける MV パーティションが、後続のリフレッシュバッチに含まれる場合や部分リフレッシュ範囲外に該当する場合にリフレッシュされていませんでした。また、MV のバージョンマップがリセットされた後（例：非アクティブ化、ベーステーブルの再作成、`REFRESH ON_CHANGE` など）、空になったベースパーティションに対応する MV パーティションがリフレッシュされていませんでした。このような MV は古い行を保持し続ける可能性がありますが、次回のリフレッシュで修正されます。[#81187](https://github.com/StarRocks/starrocks/pull/81187) [#81192](https://github.com/StarRocks/starrocks/pull/81192)
- 共有データの主キー復旧に関する問題：同じパブリッシュ内の他のルックアップが、復旧によって破棄された Delete Vector をまだ読み取ってしまう問題、主キーの不整合発生時にマルチステートメントトランザクションのバッチ適用が復旧されない問題、Compaction によって継承された del ファイルが復旧後に再生される問題です。これらにより、1 つのキーに対して 2 つの有効な行が残ってしまう可能性がありました。[#81204](https://github.com/StarRocks/starrocks/pull/81204) [#81206](https://github.com/StarRocks/starrocks/pull/81206) [#81250](https://github.com/StarRocks/starrocks/pull/81250)
- `bool_or` は、集計のスピルが強制された場合など、マージ時に中間列内の NULL を処理していませんでした。[#81237](https://github.com/StarRocks/starrocks/pull/81237)
- Trino の `TIMESTAMP WITH TIME ZONE` リテラルのタイムゾーンの方向が逆になっていました。以前の結果は誤りだったため、アップグレード後に結果が変わります。[#81256](https://github.com/StarRocks/starrocks/pull/81256)
- アクティベーションが失敗した際に `Can not active materialized view` メッセージが失われていました。[#81258](https://github.com/StarRocks/starrocks/pull/81258)
- `CAST` によるダブルまたはフロートから `DECIMAL` への変換で、aarch64 と x86 で異なる末尾桁が返されていました。aarch64 での結果はアップグレード後に変わります。[#81261](https://github.com/StarRocks/starrocks/pull/81261)
- `convert_tz` は、結果が `DATETIME` の範囲を超えた場合に無効な値を返していました。現在は NULL を返すようになったため、アップグレード後に結果が変わります。[#81264](https://github.com/StarRocks/starrocks/pull/81264)
- 共有データの schema change がインデックスを入れ替えた際に、`lastSchemaUpdateTime` の更新が遅すぎたため、並行クエリの再プランニングが失敗していました。[#81363](https://github.com/StarRocks/starrocks/pull/81363)
- Ranger サービス定義において、`SELECT` をビューおよびマテリアライズドビューに付与できませんでした。[#81400](https://github.com/StarRocks/starrocks/pull/81400)
- `UnionToValuesRule` は、ユニオンをマージする際に値の出力順序を無視していました。[#81420](https://github.com/StarRocks/starrocks/pull/81420)

## 4.0.17 {/* #4017 */}

リリース日：2026 年 10 月 24 日

### 動作の変更 {/* #behavior-changes */}

- 資格情報の値は、BE の `/varz` エンドポイント、`information_schema.be_configs`、FE の `ADMIN SHOW FRONTEND CONFIG` 出力および `/variable` エンドポイント、BE の HTTP リクエストログ、BE の `/api/update_config`、BE の `/api/_set_config`、`ADMIN SET FRONTEND CONFIG` によって返される値において、マスクされるようになりました。[#80040](https://github.com/StarRocks/starrocks/pull/80040) [#80097](https://github.com/StarRocks/starrocks/pull/80097) [#80203](https://github.com/StarRocks/starrocks/pull/80203) [#80280](https://github.com/StarRocks/starrocks/pull/80280) [#80444](https://github.com/StarRocks/starrocks/pull/80444) [#80492](https://github.com/StarRocks/starrocks/pull/80492)
- 機密性の高いクエリパラメータは、HTTP レイヤーがログに記録するリクエスト URI に書き込まれなくなり、リクエスト URI はそれを処理するアクションと同じクエリパーサーによってサニタイズされるようになりました。[#80515](https://github.com/StarRocks/starrocks/pull/80515) [#80461](https://github.com/StarRocks/starrocks/pull/80461)
- FE の Web コンソールに表示される値（共有テーブルレンダラー、`/query`、`/system`、および管理者またはホストから提供される値）は HTML エンコードされるようになり、`/system` ページは生の proc パスを参照するようになりました。[#80565](https://github.com/StarRocks/starrocks/pull/80565) [#80582](https://github.com/StarRocks/starrocks/pull/80582) [#80639](https://github.com/StarRocks/starrocks/pull/80639) [#80648](https://github.com/StarRocks/starrocks/pull/80648) [#80656](https://github.com/StarRocks/starrocks/pull/80656)
- FE の `/dump`、`/dump_starmgr`、`/service_id` エンドポイントは、管理者チェックを適用するようになりました。[#80701](https://github.com/StarRocks/starrocks/pull/80701) [#80749](https://github.com/StarRocks/starrocks/pull/80749)
- `lookup_string` は、呼び出し元の ID で内部クエリを実行し、SQL インジェクションを防ぐために引数をエスケープするようになりました。[#79959](https://github.com/StarRocks/starrocks/pull/79959) [#79991](https://github.com/StarRocks/starrocks/pull/79991)
- tablet メタデータダンプエンドポイント `/api/cloudnative/dump_tablet_metadata` は、選択された CN のローカルキャッシュに既に存在するメタデータに限定されるようになりました。[#78449](https://github.com/StarRocks/starrocks/pull/78449)
- BE 設定 `spill_max_dir_bytes_ratio` のデフォルト値が `0.8` から `0.5` に引き下げられ、`storage_root_path` と共有されるディスクへのスピルは、ディスク容量の 50% に制限されるようになりました。[#80189](https://github.com/StarRocks/starrocks/pull/80189)
- 明示的な `CAST(x AS CHAR(N))` は、MySQL と一致するように、結果を最初の `N` 文字に切り詰めるようになりました。[#75909](https://github.com/StarRocks/starrocks/pull/75909)
- `yearweek(str_to_date('0000-01-00', '%Y-%m-%d'))` や月または日が 0 である同様の入力は、ASAN／デバッグビルドで BE をクラッシュさせる代わりに、`NULL` を返すようになりました。[#78358](https://github.com/StarRocks/starrocks/pull/78358)
- `SHOW` 文士、`LIMIT` のオフセットが結果の末尾を超えている場合、行を返さなくなりました。[#79764](https://github.com/StarRocks/starrocks/pull/79764)
- `SHOW ALTER TABLE OPTIMIZE ... ORDER BY` は、`SHOW ALTER TABLE COLUMN` の列ではなく、自身の結果の列に対して列を解決するようになりました。[#79687](https://github.com/StarRocks/starrocks/pull/79687)
- proc ディレクトリに基づく `SHOW` 文は、各行の幅が列ヘッダーと一致するかをチェックするようになりました。[#79619](https://github.com/StarRocks/starrocks/pull/79619)
- `sys.fe_memory_usage` は、空のマップを読み取る代わりに、クエリ実行時にメモリ使用量を収集することで値を取得するようになりました。[#79809](https://github.com/StarRocks/starrocks/pull/79809)
- `COM_STMT_CLOSE` は、ステートメント ID をリトルエンディアン順で読み取るようになり、クローズされた prepared statement が保持されたままになる代わりに、接続から解放されるようになりました。[#79860](https://github.com/StarRocks/starrocks/pull/79860)
- `SET_VAR` ヒントを通じて設定された `custom_query_id` が監査ログに記録されるようになりました。[#79871](https://github.com/StarRocks/starrocks/pull/79871)
- `NOT` では NGRAMBF プッシュダウンが無効化されたため、`NOT LIKE` が述語を満たすページを除外しなくなりました。[#79243](https://github.com/StarRocks/starrocks/pull/79243)
- トランザクション Stream Load エンドポイントは、非ブール値の `partial_update` ヘッダーを `false` として扱う代わりに、拒否するようになりました。[#79350](https://github.com/StarRocks/starrocks/pull/79350)
- 非正の `compact_threads` の値は、CN をクラッシュさせる代わりに拒否されるようになりました。[#79641](https://github.com/StarRocks/starrocks/pull/79641)
- 主キーの tablet を削除しても、`primary_key_table_error_state_total` が増加しなくなりました。[#79558](https://github.com/StarRocks/starrocks/pull/79558)
- `enable_short_circuit` を使用した場合、`IN` のリストに同じキーが繰り返し現れるポイントルックアップで、行が 1 回だけ返されるようになりました。[#80318](https://github.com/StarRocks/starrocks/pull/80318)
- サポートされていない型のブルームフィルター列は、schema change が後で失敗する代わりに、列の型が変更された時点で拒否されるようになりました。[#80871](https://github.com/StarRocks/starrocks/pull/80871)
- 分析ジョブは、1 つのテーブルが失敗した時点でそのラウンドを終了する代わりに、残りのテーブルの収集を継続するようになりました。[#81028](https://github.com/StarRocks/starrocks/pull/81028)
- マテリアライズドビュー（MV）の動作変更：`lastRefreshTime` はリプレイ時に再計算されるのではなく、ログに記録されるようになりました。バージョンマップの修復が物理パーティション ID のルックアップによってスキップされなくなりました。リストパーティションのドリフトは、実際のテーブルと比較されるようになりました。削除されたベースパーティションより長く存在している MV パーティションがリフレッシュされるようになりました。レガシーな MV タスクの `postRun` はリフレッシュ時に無視されるようになりました。適応型パーティションリフレッシュが cloud ネイティブテーブルをサポートするようになりました。[#78467](https://github.com/StarRocks/starrocks/pull/78467) [#78469](https://github.com/StarRocks/starrocks/pull/78469) [#78470](https://github.com/StarRocks/starrocks/pull/78470) [#79057](https://github.com/StarRocks/starrocks/pull/79057) [#79943](https://github.com/StarRocks/starrocks/pull/79943) [#80270](https://github.com/StarRocks/starrocks/pull/80270)
- インラインサービスアカウントキーを使用した GCS Broker Load が、gcs-connector 3.x で動作するようになりました。[#78649](https://github.com/StarRocks/starrocks/pull/78649)
- 失敗した複数テーブルトランザクションの stream load コミットが、エラーを正しく報告するようになりました。[#80351](https://github.com/StarRocks/starrocks/pull/80351)
- LDAP グループプロバイダーは、FE 再起動後や Active Directory がリファラルを返した場合でも使用可能な状態を維持します。[#80361](https://github.com/StarRocks/starrocks/pull/80361)
- 壊れた Ranger 監査設定が catalog アクセスを失敗させなくなり、Solr 監査に必要な ZooKeeper クラスが FE に同梱されるようになりました。[#81075](https://github.com/StarRocks/starrocks/pull/81075) [#77294](https://github.com/StarRocks/starrocks/pull/77294)
- スタンドアロンのベクトルインデックスファイルが、rowset 移行時にコピーされるようになりました。[#80391](https://github.com/StarRocks/starrocks/pull/80391)
- `datacache_block_buffer_enable` が `false` の場合にピアキャッシュデータが出力にコピーされるようになり、メモリキャッシュの空き領域への書き込みが、エビクト確率にかかわらず受け入れられるようになりました。[#80438](https://github.com/StarRocks/starrocks/pull/80438) [#80542](https://github.com/StarRocks/starrocks/pull/80542)
- 32,767 を超えるソースが存在する場合でも、主キーテーブルの Compaction が行ソースマスクをオーバーフローさせなくなりました。[#80472](https://github.com/StarRocks/starrocks/pull/80472)
- 内部統計 DML が独自のコンテキストをバインドするようになったため、external catalog セッション内の `DROP STATS` が `Unknown database '_statistics_'` を報告しなくなりました。[#80473](https://github.com/StarRocks/starrocks/pull/80473)
- ドライバーとオペレーターがインスタンス化される前にドライバー容量が予約されるようになったため、制限を超えるフラグメントはそれらを割り当てる前に拒否されます。[#80495](https://github.com/StarRocks/starrocks/pull/80495)
- 可視な DELETE トランザクションが適用されたときに `hasDelete` が復元されるようになりました。[#80592](https://github.com/StarRocks/starrocks/pull/80592)
- FE の brpc クライアントが `com.starrocks:jprotobuf-rpc-core` を使用するようになったため、`OutOfMemoryError` がイベントループをデッドのままにすることがなくなり、`exec_plan_fragment` リクエストがタイムアウトいっぱいまで待機することもなくなりました。[#80684](https://github.com/StarRocks/starrocks/pull/80684)
- 互いに依存する負荷の高い式が、プッシュダウンされなくなりました。[#80710](https://github.com/StarRocks/starrocks/pull/80710)
- `/greplog` が、年を接頭辞に持つ glog エントリをサポートするようになりました。[#80990](https://github.com/StarRocks/starrocks/pull/80990)

### 改善 {/* #improvements-1 */}

- テーブルごとに自動統計収集を無効にできるようになりました。[#81027](https://github.com/StarRocks/starrocks/pull/81027)
- フラグメントのプランが、all 件のインスタンスリクエストに対して1回だけシリアライズされるようになりました。[#80716](https://github.com/StarRocks/starrocks/pull/80716)

### バグ修正 {/* #bug-fixes-1 */}

以下の問題が修正されました：

- マテリアライズドビューのリフレッシュに関する問題：Paimon のパーティションキャッシュがテーブルを区別していなかったため、MV リフレッシュが複数のテーブルにまたがる場合に誤った結果が返されていました。[#61763](https://github.com/StarRocks/starrocks/pull/61763)
- MV のバージョンマップ、ベーステーブルのパーティション変動、バッチ化されたリフレッシュ、非アクティブ化ジャーナリング、タスクスケジューリング、ロックタイムアウト、共有データのベースパーティションバージョン、`TRUE` の透過的な書き換え、アーカイブされたタスク実行履歴に関するマテリアライズドビューの問題。[#79945](https://github.com/StarRocks/starrocks/pull/79945) [#80893](https://github.com/StarRocks/starrocks/pull/80893) [#80944](https://github.com/StarRocks/starrocks/pull/80944) [#81030](https://github.com/StarRocks/starrocks/pull/81030) [#81033](https://github.com/StarRocks/starrocks/pull/81033) [#81034](https://github.com/StarRocks/starrocks/pull/81034) [#81036](https://github.com/StarRocks/starrocks/pull/81036) [#81088](https://github.com/StarRocks/starrocks/pull/81088)
- MV の書き換えによって集計関数がプロジェクションに残されたため、クエリが `Vectorized engine does not support the operator, node_type: 0` で失敗することがありました。[#79611](https://github.com/StarRocks/starrocks/pull/79611)
- プランナー、`ALTER VIEW`、`INSERT OVERWRITE`、MV リフレッシュ、その他の FE メタデータパスにおけるメタデータロックの競合とギャップ。[#80784](https://github.com/StarRocks/starrocks/pull/80784) [#80786](https://github.com/StarRocks/starrocks/pull/80786) [#80891](https://github.com/StarRocks/starrocks/pull/80891) [#80892](https://github.com/StarRocks/starrocks/pull/80892) [#80943](https://github.com/StarRocks/starrocks/pull/80943) [#81037](https://github.com/StarRocks/starrocks/pull/81037)
- データベース全体の読み取りロックが原因で、Ranger 認可が有効な場合に `information_schema.views` クエリが失敗していました。[#78344](https://github.com/StarRocks/starrocks/pull/78344)
- 主キーテーブルの列チェックが、生成列を考慮できていませんでした。[#69054](https://github.com/StarRocks/starrocks/pull/69054)
- Iceberg の問題：Decimal のマニフェスト境界値が、最小長の2の補数形式でエンコードされるようになりました。SQL ダイアレクトが Trino の場合にタイムトラベルが維持されるようになりました。テーブルキャッシュのリフレッシュが同時に発生する無効化を上書きしなくなりました。メタデータキャッシュのエグゼキューターと REST catalog がシャットダウン時にクローズされるようになりました。また、リスト処理中に削除されたネストされた REST ネームスペースがスキップされるようになりました。[#78456](https://github.com/StarRocks/starrocks/pull/78456) [#79171](https://github.com/StarRocks/starrocks/pull/79171) [#79968](https://github.com/StarRocks/starrocks/pull/79968) [#80598](https://github.com/StarRocks/starrocks/pull/80598) [#80712](https://github.com/StarRocks/starrocks/pull/80712) [#80846](https://github.com/StarRocks/starrocks/pull/80846)
- Hive の問題：`INSERT` がソース行を見逃さなくなり、`SELECT *` がリソースマッピングの Hive 列をドロップしなくなりました。[#81032](https://github.com/StarRocks/starrocks/pull/81032)
- Parquet、ORC、CSV の読み取りパスにおけるデータ駆動型のメモリ割り当てが、クエリのメモリ上限によって制限されるようになりました。[#78573](https://github.com/StarRocks/starrocks/pull/78573)
- スキーマ解決、推論、ライター、リーダーにおける Parquet ネスト型のエッジケース、および符号なし `char` を持つプラットフォームにおける ORC の `TINYINT` min/max 統計。[#80085](https://github.com/StarRocks/starrocks/pull/80085) [#81086](https://github.com/StarRocks/starrocks/pull/81086)
- `enclose` または `escape` が設定されている場合に、CSV ファイルがバイト範囲に分割されなくなりました。[#80386](https://github.com/StarRocks/starrocks/pull/80386)
- `INSERT INTO FILES` が、CSV へのアンロード時に重複する出力列名を許可するようになりました。[#79897](https://github.com/StarRocks/starrocks/pull/79897)
- `INSERT OVERWRITE` が、コミット時にソースパーティションが存在しない場合、明確なエラーを報告するようになりました。[#79902](https://github.com/StarRocks/starrocks/pull/79902)
- JSON の拡張列が共有 catalog テーブルに登録されなくなりました。これにより、`INSERT ... SELECT` や MV リフレッシュ中に BE がクラッシュしたり catalog の状態が破損したりすることがなくなりました。[#78611](https://github.com/StarRocks/starrocks/pull/78611)
- 共有データの txn ログ読み取りで破損が検出された場合、破損したローカルキャッシュがドロップされるようになりました。[#78733](https://github.com/StarRocks/starrocks/pull/78733)
- GTID とパーティションバージョンエポックが、leader FE でのみ生成されるようになりました。[#78799](https://github.com/StarRocks/starrocks/pull/78799)
- リモート読み取り失敗後の共有バッファの再利用、およびキャッシュエビクション時のファイルシステム接続。[#79965](https://github.com/StarRocks/starrocks/pull/79965) [#80087](https://github.com/StarRocks/starrocks/pull/80087)
- BE または CN のクラッシュおよびハング：キャンセルされたスピル可能なハッシュジョインプローブ、BE が終了できなくなるキャンセルされたロードスピルマージタスク、NULL のみの定数グループ化キーを伴う `CUBE`、BE 起動失敗時の `MemSpaceMonitor`、`convert_hash_set_to_chunk` の読み取りオーバーフロー、32ビットバイナリオフセットを超えて増大するハッシュジョインパーティション、ローカル交換で失われたシンクのウェイクアップ、主キーの `get_compaction_status` の競合、およびリークした `MultiGet` インデックスブロックイテレーター。[#79085](https://github.com/StarRocks/starrocks/pull/79085) [#79360](https://github.com/StarRocks/starrocks/pull/79360) [#79499](https://github.com/StarRocks/starrocks/pull/79499) [#79691](https://github.com/StarRocks/starrocks/pull/79691) [#80709](https://github.com/StarRocks/starrocks/pull/80709) [#80489](https://github.com/StarRocks/starrocks/pull/80489) [#80547](https://github.com/StarRocks/starrocks/pull/80547) [#80167](https://github.com/StarRocks/starrocks/pull/80167) [#79380](https://github.com/StarRocks/starrocks/pull/79380)
- `EvHttpServer` が、シャットダウン時に無関係なファイルディスクリプタをクローズしていました。[#79699](https://github.com/StarRocks/starrocks/pull/79699)
- メモリテーブルが、行数の上限に対して受信した行のみをカウントするようになりました。[#79705](https://github.com/StarRocks/starrocks/pull/79705)
- `QueryCumulativeCpuTime` と `QuerySpillBytes` が、フラグメントインスタンスごとに1回だけカウントされていました。[#79774](https://github.com/StarRocks/starrocks/pull/79774)
- 主キーの重複排除書き換えが、他の集計関数をドロップしなくなりました。[#79895](https://github.com/StarRocks/starrocks/pull/79895)
- 外部ジョインは変換され、NULL の棄却、`LIMIT`、top-n、ウィンドウ、`ASOF` ジョイン、およびジョイン順序の再構成が存在する場合でも、フィルタとジョイン述語が正しく保持されるようになりました。[#79974](https://github.com/StarRocks/starrocks/pull/79974) [#80303](https://github.com/StarRocks/starrocks/pull/80303) [#80510](https://github.com/StarRocks/starrocks/pull/80510) [#80511](https://github.com/StarRocks/starrocks/pull/80511)
- NULL を通過させるランタイムフィルタが、null 化されたグルーピングキー上の `RepeatNode` の下にプッシュされなくなりました。[#80051](https://github.com/StarRocks/starrocks/pull/80051)
- ウィンドウ関数のエラーが、分析結果チャンクが公開される前にチェックされるようになりました。[#81022](https://github.com/StarRocks/starrocks/pull/81022)
- ジョインおよび範囲述語のカーディナリティ推定。[#80242](https://github.com/StarRocks/starrocks/pull/80242)
- 統計情報の問題: ロードされなかった、または失敗した統計情報が統計情報なしとしてキャッシュされなくなり、クリーニングが必要なテーブルがない場合に `AnalyzeMgr.clearStalePartitionStats` が `IllegalStateException` をスローしなくなり、コネクタクエリによってトリガーされる分析が実行中タスクをリークしなくなりました。[#80236](https://github.com/StarRocks/starrocks/pull/80236) [#80265](https://github.com/StarRocks/starrocks/pull/80265) [#80329](https://github.com/StarRocks/starrocks/pull/80329)
- 完了したトランザクションは `finalStatusTransactionStateDeque` に一度だけエンキューされるようになり、0 行のコミットがテーブル全体をロード済み行としてカウントしなくなりました。[#79988](https://github.com/StarRocks/starrocks/pull/79988) [#80182](https://github.com/StarRocks/starrocks/pull/80182)
- `LIMIT` を伴う `information_schema.columns` が、クエリ対象の catalog から回答されるようになりました。[#80448](https://github.com/StarRocks/starrocks/pull/80448)
- id を指定しない `CANCEL ALTER TABLE ROLLUP` が、all ロールアップジョブをキャンセルするようになりました。[#80450](https://github.com/StarRocks/starrocks/pull/80450)
- brpc の future タイムアウトの契約が復元されました。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- 主キーインデックスキャッシュが `update_memory_limit_percent` によって正しくリサイズされるようになりました。[#81067](https://github.com/StarRocks/starrocks/pull/81067)
- StarOS および starlet を v4.0.9 にアップグレードしました。[#80376](https://github.com/StarRocks/starrocks/pull/80376)
- ZooKeeper のバージョンの競合を修正しました。[#79718](https://github.com/StarRocks/starrocks/pull/79718)
- 依存関係のバージョンアップにより修正されたセキュリティ脆弱性: ZooKeeper を 3.8.7 および 3.9.6 に、ブローカーの Tomcat を 9.0.121 に、BouncyCastle を 1.86 に、jackson を 2.21.7 に、zstd-jni を 1.5.7-15 に、parquet を 1.18.1 に、lz4-java を 1.11.4 に更新しました。[#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#80248](https://github.com/StarRocks/starrocks/pull/80248) [#80319](https://github.com/StarRocks/starrocks/pull/80319)

## 4.0.16 {/* #4016 */}

リリース日: 2026年9月30日

### 動作変更 {/* #behavior-changes-1 */}

- AWS SDK 用のデフォルトの HTTP クライアントが Poco から SDK 自身のクライアントに戻されました: `enable_poco_client_for_aws_sdk` のデフォルトは `false` になりました。以前の動作に戻すには `true` に設定してください。[#78375](https://github.com/StarRocks/starrocks/pull/78375)
- jemalloc の専用オーバーサイズアリーナがデフォルトで有効になり、大きなアロケーションが呼び出し元スレッドの CPU ごとのアリーナに配置されなくなりました。これにより大きなバッファの再利用性が向上し、断片化が減少するとともに、BE と CN のメモリがアリーナ間でどのように分散されるかが変わります。[#78396](https://github.com/StarRocks/starrocks/pull/78396)
- 結合トランザクションログが完全に書き込まれていない共有データトランザクションは、コミットされてからパブリッシュが永久に `txn log list does not contain txn log of tablet` で失敗し続けるのではなく、コミット時点で拒否されるようになりました。`replication_num` が共有データの書き込みクォーラムを弱めることはなくなりました。[#78162](https://github.com/StarRocks/starrocks/pull/78162)
- 共有データパーティションは、バッチパブリッシュの中間バージョンを経由せず、最終バージョンへ直接進むようになったため、tablet メタデータオブジェクトを持たない中間バージョンをクエリが要求することがなくなりました。これは以前 `The specified key does not exist` として表面化していました。[#79175](https://github.com/StarRocks/starrocks/pull/79175)
- 失敗し続ける共有データのパブリッシュは、試行のたびに `previous publish version task has not finished` メッセージを出力するのではなく、バックオフして再試行のロギングをスロットリングするようになりました。これは障害発生時に FE リーダーの CPU とログ量を圧迫する可能性がありました。[#79299](https://github.com/StarRocks/starrocks/pull/79299)
- ユーザーエラーによってキャンセルされた共有データのロードは、派生した `AsyncDeltaWriter has been closed` ではなく、そのエラー自体を報告するようになりました。[#78632](https://github.com/StarRocks/starrocks/pull/78632)
- HDFS ファイルは、クローズされる前に `hsync` されなくなりました。`hsync` は、既に別の変更で修正済みのクラッシュに対する回避策であり、クローズのたびに各 DataNode レプリカに対して `fsync()` を強制していました。[#78864](https://github.com/StarRocks/starrocks/pull/78864)
- NULL の数を過少に報告する Parquet `null_count` が、デコードおよびプルーニング時にそのまま鵜呑みにされなくなりました。古いバージョンの parquet-mr で書き込まれたファイルは、以前は破損した値を返したり行を失ったりしていました。[#78329](https://github.com/StarRocks/starrocks/pull/78329)
- `!=`、`NOT IN`、`IS NOT NULL` のリストパーティションプルーニングは、値のリストに `NULL` が含まれているという理由だけで、複数値パーティションを破棄しなくなりました。このようなテーブルに対するクエリ（ジョインキーに対して `IS NOT NULL` を導出するジョインを含む）は、以前は失われていた非 null 行を返すようになりました。[#78946](https://github.com/StarRocks/starrocks/pull/78946)
- バッチ DDL は、正当な `DATE` の値である年 `0000` から始まる日付範囲パーティションを構築できるようになりました。このような文は以前 `the range of the partition is invalid` で失敗していました。[#78746](https://github.com/StarRocks/starrocks/pull/78746)
- シリアライズされた日時パーティション境界は、マイクロ秒を保持するようになりました。以前は演算子の優先順位の誤りにより、シフトされた値ではなくシフト量に小数秒が加算され、境界が破損してメタデータのリプレイがブロックされる可能性がありました。[#78922](https://github.com/StarRocks/starrocks/pull/78922)
- `max_partitions_in_one_batch` とパーティション数の上限は、手元のリクエストがこれから作成しようとしているパーティションをカウントするようになりました。過大なバッチは、受け入れられた後に次のバッチで失敗するのではなく、事前に拒否されるようになりました。[#79379](https://github.com/StarRocks/starrocks/pull/79379)
- ストリーミング集計のチューニングは、`HAVING` の後に残った行数ではなく、group-by のカーディナリティによって駆動されるようになり、`HAVING` 句でほとんどのグループをフィルタで除外するクエリでも、ローカルの事前集計が失われなくなりました。[#79064](https://github.com/StarRocks/starrocks/pull/79064)
- 監査ログの行は、外部 Iceberg または Hive テーブル、`FILES()` テーブル関数を対象とする DML、および非同期マテリアライズドビューのリフレッシュについて、`scanBytes`、`scanRows`、`returnRows`、`cpuCostNs`、`memCostBytes` を保持するようになりました。これらのフィールドは以前 `0` を報告していました。[#74072](https://github.com/StarRocks/starrocks/pull/74072) [#74954](https://github.com/StarRocks/starrocks/pull/74954)
- `information_schema.materialized_views` および `SHOW MATERIALIZED VIEWS` を埋める際に発行される内部クエリは、`statistic_collect_query_timeout`（デフォルト1時間）ではなく、外側のステートメントの `query_timeout` によって制限されるようになり、このようなステートメントが自身のタイムアウトをはるかに超えてハングすることがなくなりました。[#77585](https://github.com/StarRocks/starrocks/pull/77585)
- SQL のブラックリスト検証は、マッチング中にグローバル読み取りロックを保持しなくなったため、コストの高いパターンや同時実行される `ADD`/`DELETE SQLBLACKLIST` が、SQL のエントリポイントですべてのクエリを停止させることがなくなりました。[#78476](https://github.com/StarRocks/starrocks/pull/78476)
- `paimon.option.cache-enabled = false` が Paimon のメタデータキャッシュを再び無効化します。[#78271](https://github.com/StarRocks/starrocks/pull/78271)
- Paimon の catalog に対するバックグラウンドのメタデータリフレッシュは、サイクルごとにウェアハウス全体を列挙して再ロードするのではなく、最近アクセスされ、かつ変更があったテーブルのみを対象にするようになりました。StarRocks が一度もクエリしていないテーブルはリフレッシュされなくなりました。[#78057](https://github.com/StarRocks/starrocks/pull/78057)
- Paimon テーブルの `VARCHAR` カラムは、誤った長さではなく、Paimon スキーマで宣言されている長さを報告するようになりました。[#68383](https://github.com/StarRocks/starrocks/pull/68383)
- Iceberg REST catalog に対する `ALTER TABLE ... RENAME` が、`NullPointerException` で失敗しなくなりました。[#76498](https://github.com/StarRocks/starrocks/pull/76498)
- `DECIMAL` パーティションフィールドを持つ、または null の `timestamptz` パーティション値を持つ Iceberg テーブルの `$partitions` メタデータテーブルの読み取りが、`NullPointerException` で失敗しなくなりました。[#77742](https://github.com/StarRocks/starrocks/pull/77742)
- 多数の古いパーティションを持つテーブルが、統計情報の健全性を `1.0` 付近に固定して報告することがなくなり、本来トリガーされるべき場合に自動ANALYZEがトリガーされるようになりました。以前は健全と見なされていたテーブルが、再分析される場合があります。[#76927](https://github.com/StarRocks/starrocks/pull/76927)
- `#` のような特殊文字を名前に含むカラムが、低基数辞書収集クエリを `ParsingException` で失敗させなくなりました。生成されるエイリアスは引用符で囲まれます。[#77132](https://github.com/StarRocks/starrocks/pull/77132)
- group-by キーで別の `GROUPING SETS` 集計とジョインされた `GROUPING SETS` 集計が、プランニング時に `no executable plan for this sql` で失敗しなくなりました。[#77296](https://github.com/StarRocks/starrocks/pull/77296)
- `encode_sort_key` は、単一の格納要素をすべての行バッファに書き込む代わりに、定数引数を行ごとに1回展開するようになりました。[#77847](https://github.com/StarRocks/starrocks/pull/77847)
- Leader FE に転送された文は、AST から再構築された形式ではなく、元の SQL テキストを監査ログとクエリプロファイルに保持するようになりました。[#77982](https://github.com/StarRocks/starrocks/pull/77982)
- FE ごとの24ビットカウンターをラップする接続 ID が、既存の接続と衝突しなくなりました。以前はこの衝突により古いセッションが隠され、グローバルおよびユーザーごとの接続カウントがずれていました。[#78217](https://github.com/StarRocks/starrocks/pull/78217)
- tablet スキーマに存在しない列があっても、述語のプッシュダウン中に BE が異常終了しなくなりました。該当する述語は単にプッシュダウンされません。[#79234](https://github.com/StarRocks/starrocks/pull/79234)
- `OlapTableSink` の初期化が失敗した場合、部分的に初期化された sink が完全なクローズ処理を経由しなくなりました。これにより、作成されなかった状態を参照して BE が異常終了することがなくなりました。代わりに元の初期化エラーが返されます。[#79370](https://github.com/StarRocks/starrocks/pull/79370)
- ショートキーインデックスページのジオメトリが32ビットオーバーフローなしで検証されるようになり、破損したページフッターがラップしてヒープの範囲外書き込みを引き起こす代わりに拒否されるようになりました。[#79048](https://github.com/StarRocks/starrocks/pull/79048)
- TLS ハンドシェイクがタイムアウトした HTTPS リクエストが、接続済みとして扱われ同じソケットで再試行されることがなくなりました。スタックしたリクエストは、`connect_timeout` に加えて2回の受信タイムアウトではなく、約1回のタイムアウト後に失敗するようになりました。[#79369](https://github.com/StarRocks/starrocks/pull/79369)
- 低基数列に対して `ARRAY` または `STRUCT` を返す式が、辞書 ID を操作するように書き換えられなくなりました。これにより、フラグメント準備時に BE がクラッシュすることがなくなりました。[#78488](https://github.com/StarRocks/starrocks/pull/78488)
- FE の再起動後、共有なしクラスタで `starrocks_fe_max_tablet_compaction_score` が正しく報告されるようになりました。アクティブな `get_tablets_info` レスポンスは、最大の tablet Compaction スコアを含むようになりました。[#78496](https://github.com/StarRocks/starrocks/pull/78496)
- FE の機能ログファイルは、一般的なログディレクトリではなく `feature_log_dir` の下に書き込まれるようになりました。[#77221](https://github.com/StarRocks/starrocks/pull/77221)
- 末尾に改行のない最終行の `be.conf` と `fe.conf` のエントリが、黙って破棄されるのではなく読み込まれるようになりました。[#78065](https://github.com/StarRocks/starrocks/pull/78065)

### 改善項目 {/* #improvements-2 */}

- マテリアライズドビューの Fast Schema Evolution をサポートしました。[#67915](https://github.com/StarRocks/starrocks/pull/67915)
- グルーピングセットのプッシュダウンルールを、`MAX`、`MIN`、`SUM` に加えて `AVG` と `COUNT` にも拡張し、3段階を超える `ROLLUP`、`CUBE`、`GROUPING SETS` クエリを高速化しました。[#77832](https://github.com/StarRocks/starrocks/pull/77832)
- レイクセグメントメタデータキャッシュの前段にあったプロセス全体のロックを削除し、シャード化された LRU キャッシュに独自のロック処理を任せるようにしました。[#78260](https://github.com/StarRocks/starrocks/pull/78260)
- Compaction とレプリケーションは、rowset を `compaction_inputs` にアーカイブする際、一度も読み取られない `delete_predicate` を破棄するようになり、共有データクラスタにおける tablet メタデータの肥大化を発生源で削減します。[#76870](https://github.com/StarRocks/starrocks/pull/76870)
- all のスピル可能な Operator 全体でのスピルアクティビティを集計し、ローカルストレージとリモートストレージのバックエンド別に内訳を示すサーバーレベルのスピルメトリクスを追加しました。[#71827](https://github.com/StarRocks/starrocks/pull/71827)
- リーダー FE のゲージ `max_journal_replay_lag` を追加しました。これは、最も遅れている Follower または Observer が、再生済みジャーナル ID の点でリーダーからどれだけ遅れているかを報告します。[#78382](https://github.com/StarRocks/starrocks/pull/78382)
- BE または CN が起動時に使用した jemalloc のランタイムオプションが、`jemalloc_conf` 設定項目から参照できるようになり、`dirty_decay_ms` や `muzzy_decay_ms` などの可変オプションは、再起動せずにランタイムで変更できるようになりました。[#75344](https://github.com/StarRocks/starrocks/pull/75344) [#78333](https://github.com/StarRocks/starrocks/pull/78333)
- jemalloc の可観測性を拡張しました：dirty および muzzy ページのメトリクスを追加し、メタデータの合計を extent メタデータと rtree に分解し、`stats.mapped` と `stats.retained` を `be.INFO` にダンプできるようにし、`/memz` が jemalloc 独自の統計オプションを受け取れるようにしました。これにより、arena ごとのセクションと extent サイズクラスの内訳を稼働中の BE から参照できるようになりました。[#78159](https://github.com/StarRocks/starrocks/pull/78159) [#78225](https://github.com/StarRocks/starrocks/pull/78225) [#78320](https://github.com/StarRocks/starrocks/pull/78320) [#79090](https://github.com/StarRocks/starrocks/pull/79090)
- arm64 では、64K 版に加えて4K ページの jemalloc バリアントがビルドされ、ランタイムで選択されるようになりました。これにより、一般的な4K ページのカーネル上で64K ページ粒度によるメモリオーバーヘッドを回避できます。jemalloc ライブラリは、ランタイムでのシンボリックリンク操作ではなく、`LD_LIBRARY_PATH` を通じて選択される専用ディレクトリに配置されるようになりました。[#77886](https://github.com/StarRocks/starrocks/pull/77886) [#67667](https://github.com/StarRocks/starrocks/pull/67667)

### バグ修正 {/* #bug-fixes-2 */}

以下の問題が修正されました：

- `SHOW PROFILELIST`、`ANALYZE PROFILE`、`get_query_profile()`、`/api/profile` は、他のユーザーの SQL テキストやプランを含む、キャッシュされたすべてのプロファイルを、認証済みの任意のユーザーに返していました。新しい FE 設定 `authorization_enable_query_profile_access_check` は、キャッシュされたプロファイルを、クエリを実行したユーザーと `SYSTEM OPERATE` の保有者のみに制限します。[#79375](https://github.com/StarRocks/starrocks/pull/79375)
- Ranger モードにおいて、列権限チェックが外部テーブル上のビューおよびマテリアライズドビューを正しく処理していませんでした。[#56316](https://github.com/StarRocks/starrocks/pull/56316)
- セキュリティ脆弱性（CVE）に対応しました：Apache Ranger を2.9.0 に、Bouncy Castle を1.85 に、Apache HttpClient5 を5.6.4 に、HttpCore を5.4.3 に、Netty を4.1.137.Final に、ZooKeeper を3.8.7 および3.9.6 に、ブローカーの Tomcat を9.0.121 に、その commons-lang3 を3.20.0 にアップグレードし、all の `io.grpc` アーティファクトを `grpc-bom` に揃えました。テストスコープの jar は、java-extensions のリーダーライブラリディレクトリには含まれなくなりました。[#79331](https://github.com/StarRocks/starrocks/pull/79331) [#79538](https://github.com/StarRocks/starrocks/pull/79538) [#77753](https://github.com/StarRocks/starrocks/pull/77753) [#78287](https://github.com/StarRocks/starrocks/pull/78287) [#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#77748](https://github.com/StarRocks/starrocks/pull/77748) [#77171](https://github.com/StarRocks/starrocks/pull/77171) [#77752](https://github.com/StarRocks/starrocks/pull/77752)
- StarOS、starlet、starcache を v4.0.8 にアップグレードしました。[#79478](https://github.com/StarRocks/starrocks/pull/79478) [#77717](https://github.com/StarRocks/starrocks/pull/77717)
- `CREATE TABLE AS SELECT` all の、認可チェック、`INSERT` プランニング、ビュー展開、権限チェック、`inspect_mv_refresh_info`、`FILES()` スキーマ推論が、FE メタデータロックを保持したまま外部 catalog とのラウンドトリップを行っていました。そのため、メタストアが遅い場合、同じロックを待つすべての DDL が停止していました。これらの呼び出しは、ロックの外側で行われるようになりました。[#79319](https://github.com/StarRocks/starrocks/pull/79319) [#79226](https://github.com/StarRocks/starrocks/pull/79226) [#78772](https://github.com/StarRocks/starrocks/pull/78772)
- `PlannerMetaLocker` は、`lock()` が途中で失敗した場合に、一度もロックに成功していないメタデータのロックを解除していました。[#74041](https://github.com/StarRocks/starrocks/pull/74041)
- `FULL OUTER JOIN ... USING (c1, c2, ...)` は誤った値を返していました：最初の `USING` 列は正しい値でしたが、それ以降の列はすべて前の列の値を保持していました。同じクエリに `ORDER BY <ordinal>` を追加すると、`IndexOutOfBoundsException` で失敗していました。[#79298](https://github.com/StarRocks/starrocks/pull/79298)
- `GROUPING SETS`、`ROLLUP`、または `CUBE` が union に書き換えられた際、`HAVING` 述語が失われ、本来フィルタリングされるべき行がクエリ結果に含まれていました。[#79415](https://github.com/StarRocks/starrocks/pull/79415)
- `GROUP BY ROLLUP(a, b, a)`、および1つのセット内で同じ列を2回指定した `CUBE` または `GROUPING SETS` は、同じキーを2回持つグルーピングセットを生成していました。[#78261](https://github.com/StarRocks/starrocks/pull/78261)
- 集計キーテーブルの上にある集計を削除すると、ストレージ層に到達する前にクエリの `LIMIT` が失われ、BE がテーブル全体を読み取っていました。[#79414](https://github.com/StarRocks/starrocks/pull/79414)
- `OR` ジョインを union に分割すると、union の出力列と最初の分岐が列 ID 順に並べられる一方、他の分岐は projection マップの反復順に従っていたため、分岐同士が一貫性のない順序になっていました。[#79473](https://github.com/StarRocks/starrocks/pull/79473)
- スキュージョインの書き換えが、外部ジョインの保存側を複製していたため、1つの入力行が複数回返されることがあり、結果が実行ごとに変動していました。この場合、ソルティングは現在スキップされるようになりました。[#79168](https://github.com/StarRocks/starrocks/pull/79168)
- 分岐の一部のみがビットマップインデックスでカバーされている `OR` の下にある述語が、そのビットマップ範囲が適用された後に消去され、`(a = 1 AND b = 2) OR (a = 2 AND b = 3)` が `(a = 1, b = 3)` に一致するような誤検出を生じさせていました。[#76275](https://github.com/StarRocks/starrocks/pull/76275)
- `OR` サブツリー内の述語のみが読み取る列が、GIN の転置インデックスフィルタリング後に読み取りセットからプルーニングされていたため、残った述語が一度も読み取られていない列に対して評価されていました。[#77659](https://github.com/StarRocks/starrocks/pull/77659)
- ガード条件が、収集サイクルが完了したことのみを確認し、その RPC が成功したことを確認していなかったため、可視バージョンをまったくカバーしていない tablet の行数から、述語を含まない `COUNT(*)` が畳み込まれる場合がありました。[#77190](https://github.com/StarRocks/starrocks/pull/77190)
- ウィンドウ集計上の `SELECT DISTINCT` は、ウィンドウの下での distinct プッシュダウン後、projection 内の列が削除されたまま残っていました。[#77218](https://github.com/StarRocks/starrocks/pull/77218)
- 集計ウィンドウとランキング関連ウィンドウが同じソートグループに属していない場合に、ランキングウィンドウの事前集計が適用されていました。[#77068](https://github.com/StarRocks/starrocks/pull/77068)
- `bitmap_union_count()` のような常に非 null の集計関数に対するウィンドウは宣言された非 null 性を失っており、その結果、それに対する `DISTINCT` や `GROUP BY` が `error nullablel column` で失敗していました。[#79009](https://github.com/StarRocks/starrocks/pull/79009)
- `FOLLOWING` オフセットから始まる分析フレームが、現在の行をドロップしていました。[#77342](https://github.com/StarRocks/starrocks/pull/77342)
- ウィンドウの `PARTITION BY` 句または `ORDER BY` 句内のサブクエリが、`slot type shouldn't be invalid` でプランニングに失敗していました。[#77087](https://github.com/StarRocks/starrocks/pull/77087)
- `Analytor::prepare()` は関数リストを最後の最後にしか埋めていなかったため、途中でエラーが発生するとデストラクタが空のベクタの末尾を超えて読み取ってしまい、BE がクラッシュしていました。[#77758](https://github.com/StarRocks/starrocks/pull/77758)
- マージフェーズの集計が、既に置換済みの定数引数を再度追加してしまい、それ以降のすべての定数引数が 1 スロットずつ右にずれていました。[#77069](https://github.com/StarRocks/starrocks/pull/77069)
- decimal の配列に対する `count()` が `INVALID` という結果タイプを生成し、`slot type shouldn't be invalid` で失敗していました。[#77092](https://github.com/StarRocks/starrocks/pull/77092)
- 複数カラムの `count(DISTINCT)` のために構築された `if()` が decimal 型を失っていたため、BE は `DECIMAL(-1,-1)` と型付けされた式を受け取り、アボートしていました。[#77346](https://github.com/StarRocks/starrocks/pull/77346)
- 共通プラン融合が `_if` コンビネータのフォールバックチェックをスキップしており、`GROUP BY` ルールが式の一部の子にしか適用されなかったため、`SELECT max(s) LIKE s FROM t` が `Invalid plan` で失敗していました。[#77099](https://github.com/StarRocks/starrocks/pull/77099)
- オプティマイザが解析後に引数を定数に畳み込んだ際、`corr`、`covar_pop`、`covar_samp` が BE をクラッシュさせていました。[#77216](https://github.com/StarRocks/starrocks/pull/77216)
- `percentile_cont` のマージが、値ではなく位置ごとに枯渇を追跡していたため、BE がアボートする可能性がありました。[#77261](https://github.com/StarRocks/starrocks/pull/77261)
- グローバル辞書が集計ステートカラムに使用され、そのサブフィールドがプルーニングされたことで、いずれの場合も失敗したダウンキャストにより BE がアボートしていました。[#77096](https://github.com/StarRocks/starrocks/pull/77096) [#77901](https://github.com/StarRocks/starrocks/pull/77901)
- JSON サブフィールド集計テーブルに対する集計が、未加工の `NullPointerException` で失敗していました。これは、合成されたサブフィールドカラムに集計タイプが存在しないためです。[#77952](https://github.com/StarRocks/starrocks/pull/77952)
- `CTEAnchor` は、その子が値オペレータである場合にプルーニングされず、`MultiCastPlanFragment don't support return result` として現れていました。[#64491](https://github.com/StarRocks/starrocks/pull/64491)
- プランの複製が、あらゆる `LogicalLimit` に対して `ClassCastException` をスローしていました。これは複製処理が limit を集合オペレータとして扱っていたためです。[#77692](https://github.com/StarRocks/starrocks/pull/77692)
- UKFK 制約はジョイン並べ替え中に条件付きで収集されていたため、`enable_ukfk_join_reorder` が `NullPointerException` で失敗する可能性がありました。[#77197](https://github.com/StarRocks/starrocks/pull/77197)
- colocate テーブルに対するクエリのプランニングが `Cannot invoke "PhysicalPropertySet.equals(Object)" because "enforcedProperty" is null` で失敗する可能性がありました。これは、オプティマイザの実行中に colocate グループの安定性が再評価されていたためです。[#77091](https://github.com/StarRocks/starrocks/pull/77091)
- colocate の `UNION`、`EXCEPT`、または `INTERSECT` がハングする可能性がありました。これは、ローカルシャッフルできないソースを持つブランチが、グループ化された exchange なしで colocate 実行グループに留まっていたためです。[#77025](https://github.com/StarRocks/starrocks/pull/77025)
- 非正のランキング述語が TopN にプッシュダウンされたことで、BE がアボートしていました。[#77445](https://github.com/StarRocks/starrocks/pull/77445)
- 並列ストリーミング distinct インスタンス間で共有されるグローバル limit が、結果を誤って切り詰めていました。[#77086](https://github.com/StarRocks/starrocks/pull/77086)
- `DeferProjectAfterTopNRule` はスキャンのアクセスパスをカラム ID ではなくカラム名で照合していたため、リネームされたカラムがサブフィールドプルーニングを失っていました。[#77987](https://github.com/StarRocks/starrocks/pull/77987)
- OLAP スキャンの複合型は、BE がアクセスパスによってプルーニングしていない場合でも縮小されていたため、後続のオペレータが BE が実体化していない型からカラムを構築していました。[#77894](https://github.com/StarRocks/starrocks/pull/77894)
- 述語式の再利用によってスキャンから取り出された不要なサブフィールドスロットがドロップされず、BE がアボートしていました。[#77456](https://github.com/StarRocks/starrocks/pull/77456)
- `PruneComplexTypeUtil` は、複合カラムに対する `CASE WHEN` のように記述できない単一の式に遭遇すると、ステートメント内のすべてのカラムに対して複合型サブフィールドプルーニングを無効化していました。このフォールバックは、現在それを引き起こした式のみに限定されるようになりました。[#79181](https://github.com/StarRocks/starrocks/pull/79181)
- スキャンの重い式の結果カラムがスロットの非 null 性に正規化されておらず、BE がクラッシュしていました。[#77242](https://github.com/StarRocks/starrocks/pull/77242)
- クエリキャッシュが、`SortNode` が生成した `TOPN_FILTER` の下で構築されたエントリを提供してしまう可能性があり、そのダイジェストはスキャンスキーマ、ASOF ジョインの時間条件、ジョイン述語の共通部分式、ANN 検索仕様をカバーしていなかったため、無関係なクエリ同士が衝突する可能性がありました。[#77404](https://github.com/StarRocks/starrocks/pull/77404) [#77559](https://github.com/StarRocks/starrocks/pull/77559) [#77563](https://github.com/StarRocks/starrocks/pull/77563) [#77565](https://github.com/StarRocks/starrocks/pull/77565) [#77586](https://github.com/StarRocks/starrocks/pull/77586)
- クエリキャッシュは、パーティション化されたハッシュジョインのためにレーンを再利用した際に BE をクラッシュさせ、レーンのジョインのビルド側が空の場合にハングしていました。[#77564](https://github.com/StarRocks/starrocks/pull/77564) [#77571](https://github.com/StarRocks/starrocks/pull/77571)
- 部分的に書き換えられたビューベースのマテリアライズドビューの書き換えがスキャンをそのインライン化されたプランに戻した際、ビュースキャンの projection がドロップされていました。[#77613](https://github.com/StarRocks/starrocks/pull/77613)
- Paimon ベーステーブルに対するマテリアライズドビューのリフレッシュが、パーティション述語がプッシュダウンされていなかったためにフルスキャンを実行していました。[#61813](https://github.com/StarRocks/starrocks/pull/61813)
- マテリアライズドビューが `partition_retention_condition` を持つ場合、`REFRESH MATERIALIZED VIEW ... FORCE` が何もリフレッシュしないままサイレントに終了していました。[#77671](https://github.com/StarRocks/starrocks/pull/77671)
- カラムの min/max 統計キャッシュが、パーティションまたはスキーマの DDL によって無効化されていなかったため、古いエントリが無期限に提供される可能性がありました。[#77441](https://github.com/StarRocks/starrocks/pull/77441)
- 外部テーブルのバックグラウンド自動 ANALYZE が、catalog 名、データベース名、テーブル名によってエンコードされた `table_uuid` の主キーが BE の制限を超える場合に `primary key size exceed the limit` で失敗する可能性がありました。現在、`table_uuid` はハッシュ化されるようになりました。[#75735](https://github.com/StarRocks/starrocks/pull/75735)
- `CancelableAnalyzeTask.cancel()` は、その状態をアトミックな compare-and-set なしで読み書きしていたため、複数の呼び出し元によって同時に獲得される可能性がありました。[#78593](https://github.com/StarRocks/starrocks/pull/78593)
- Hive ファミリーのカタログは、メタストアまたは AWS Glue がカラム統計の読み取り権限を拒否した際に完全に失敗していましたが、現在は空の統計情報にデグレードするようになりました。Glue のカラム統計リクエストにも `catalogId` が付与されるようになったため、クロスアカウントのデプロイメントは設定された catalog から統計情報を読み取ります。[#78455](https://github.com/StarRocks/starrocks/pull/78455) [#78461](https://github.com/StarRocks/starrocks/pull/78461)
- Elasticsearch 外部テーブルと Elasticsearch カタログは、バージョン 8 または 9 を実行しているクラスターを `Unsupported/Unknown ES Cluster version` で完全に拒否しており、また同時実行されるクエリが互いのリクエスト URL パラメータを上書きしてしまい、`Column 'id' cannot be resolved` のような無関係な解析エラーとして現れていました。[#78267](https://github.com/StarRocks/starrocks/pull/78267) [#79391](https://github.com/StarRocks/starrocks/pull/79391)
- Paimon テーブルの `DECIMAL` カラムに対する述語が、カラムの Paimon `DecimalType` ではなく StarRocks 型ファミリーのデフォルトの精度とスケールを使って変換されていたため、リテラルが値を表現できませんでした。[#78760](https://github.com/StarRocks/starrocks/pull/78760)
- コネクタビュー内のテーブル参照は、Iceberg ビューメタデータに `default-catalog` が記録されていない場合や、ビュー本体が CTE を参照している場合に、誤って修飾されていました。[#77887](https://github.com/StarRocks/starrocks/pull/77887)
- ストレージからメタデータファイルが欠落している Iceberg テーブルは、`DROP TABLE IF EXISTS ... FORCE` を使ってもドロップできませんでした。[#77786](https://github.com/StarRocks/starrocks/pull/77786)
- Iceberg テーブルに対する `ALTER TABLE ... EXECUTE rewrite_data_files() WHERE <filter>` は、フィルターがパーティション境界と一致しない場合、行をサイレントにドロップしていました。[#77797](https://github.com/StarRocks/starrocks/pull/77797)
- エンドポイントが完全な URL として設定されている場合、Hadoop 設定のキーにスキームが埋め込まれていたため、Azure Blob の資格情報の検索が失敗していました。現在、エンドポイントはファイルシステムの authority に正規化されるようになりました。[#78241](https://github.com/StarRocks/starrocks/pull/78241)
- オブジェクトストレージリクエスト用に計算された送受信タイムアウトが、プールされた Poco セッションが再利用された際にドロップされていたため、接続タイムアウトのみが適用されていました。[#78361](https://github.com/StarRocks/starrocks/pull/78361)
- Parquet の `DECIMAL` カラムを `FIXED_LEN_BYTE_ARRAY` として保存し、コネクタ経由のスキャンでクエリすると、破損した値が返され、同じクエリの実行間で非決定的に行がサイレントにドロップされることがありました。[#78685](https://github.com/StarRocks/starrocks/pull/78685)
- 破損した `DELTA_BINARY_PACKED` ページヘッダーが返されるのではなくスローされ、`Status` は例外型ではないため、何もそれをキャッチしませんでした。[#77446](https://github.com/StarRocks/starrocks/pull/77446)
- Parquet デコーダーのスクラッチバッファがスタック上の可変長配列としてサイズ指定されていたため、大きなデータページでオーバーフローする可能性がありました。[#77616](https://github.com/StarRocks/starrocks/pull/77616)
- `'[0].value.url'` のような配列インデックスを持つ JSON パスは、配列がインデックスより短いすべての行に対して C++ 例外をスローし、大規模スキャンをスタックアンワインダー内のロック渋滞に変えていました。現在はインデックスが範囲チェックされます。[#78569](https://github.com/StarRocks/starrocks/pull/78569)
- セグメント間でフラット JSON スキーマが異なる場合、`JsonColumn::append` が範囲外を読み取り、行をサイレントに失っていました。[#77090](https://github.com/StarRocks/starrocks/pull/77090)
- セット演算がキーをデシリアライズする際に JSON キー列が再構築されず、BE が異常終了していました。[#77215](https://github.com/StarRocks/starrocks/pull/77215)
- 共有データモードでの Flat JSON 垂直コンパクションは、マージャーが前回の結果列を保持し、ルートメタデータがその子要素を考慮していなかったため、必要以上にメモリを使用していました。[#77682](https://github.com/StarRocks/starrocks/pull/77682)
- ネストされた `array_map` と `array_sort` のラムダは、内側のラムダによって持ち上げられた共通部分式がそれを定義したスコープを抜け出してしまうため、`Input dependency cols check failed` または `Expr evaluate meet error: slot_id N not found` を使用すると計画の作成または評価に失敗していました。[#78645](https://github.com/StarRocks/starrocks/pull/78645) [#78769](https://github.com/StarRocks/starrocks/pull/78769) [#78915](https://github.com/StarRocks/starrocks/pull/78915)
- `array_sort` のラムダコンパレータがソートを範囲外に導く可能性があり、そのコンパレータ検証がドライバー間で 1 つのエラー `Status` を共有していたため、二重解放が発生する可能性がありました。[#77687](https://github.com/StarRocks/starrocks/pull/77687) [#78314](https://github.com/StarRocks/starrocks/pull/78314)
- `unnest` と `multi_unnest` は配列オフセットを符号付き 32 ビット整数として読み取っていたため、`2^31` 以上のオフセットが負の値として返され、BE がクラッシュしていました。[#78480](https://github.com/StarRocks/starrocks/pull/78480) [#78479](https://github.com/StarRocks/starrocks/pull/78479)
- 入力が切り詰められた UTF-8 のリードバイトで終わっている場合、`substr`、`left`、`lpad`、`rpad`、`translate` は隣接する行からのバイトを返し、`locate` は値の終端を超えて検索していました。[#78722](https://github.com/StarRocks/starrocks/pull/78722)
- `strpos` は `INT32_MIN` インスタンス引数に対して範囲外のインデックスアクセスを行っていました。[#77260](https://github.com/StarRocks/starrocks/pull/77260)
- `timestampdiff(MONTH, ...)`、`timestampdiff(YEAR, ...)`、`months_diff`、`years_diff` は、両方の引数が同じ月または年に収まり、2 番目の引数がより早い場合に、`0` の代わりに `-1` を返していました。[#79037](https://github.com/StarRocks/starrocks/pull/79037)
- `DateValue::weekday()` は範囲外のユリウス値に対して負のインデックスを返していたため、`trunc_to_week()` がそのルックアップテーブルの先頭より前を読み取っていました。[#77310](https://github.com/StarRocks/starrocks/pull/77310)
- Teradata および Joda の日時パーサーが入力文字列の終端を超えて読み取っていたため、BE が異常終了していました。[#77098](https://github.com/StarRocks/starrocks/pull/77098)
- `generate_series` は `generate_series(0, -2147483648, -1)` のような表現不可能なステップ数でクラッシュしていました。[#77103](https://github.com/StarRocks/starrocks/pull/77103)
- BE をクラッシュさせる `tokenize` と `ngram_search` への定数引数は、現在は拒否されるようになりました。[#77102](https://github.com/StarRocks/starrocks/pull/77102)
- キーの数が子要素の数から推測されていたため、`EXPLAIN` は複数のキーを持つ `dictionary_get` 呼び出しに対して誤った辞書キー数を表示していました。[#78706](https://github.com/StarRocks/starrocks/pull/78706)
- `ARRAY`、`MAP`、または `STRUCT` 列を降順ソートすると、ランソートとランマージのフェーズが互いに逆の NULL 規則を適用していたため、NULL の配置が一貫していませんでした。[#77679](https://github.com/StarRocks/starrocks/pull/77679)
- `EXCEPT` と `INTERSECT` は、シリアル化バッファのサイズをチャンク内で最も幅の広い行に基づいて決定していたため、1 つの巨大な行がメモリプールに数百ギガバイトを要求することがありました。この場合、現在はキーが行ごとにシリアル化されます。[#77821](https://github.com/StarRocks/starrocks/pull/77821)
- ネステッドループジョインが空のチャンクに対して結合条件を評価し、その NULL 対応アンチジョインは結合されたチャンクに一致する行がない場合にプローブ行を失っていたため、マルチ BE クラスタでは `NOT IN` クエリが行をサイレントにドロップしていました。[#77344](https://github.com/StarRocks/starrocks/pull/77344) [#77970](https://github.com/StarRocks/starrocks/pull/77970)
- セグメントが文字列列をグローバル辞書 ID に強制エンコードする必要がある場合、BE は `_switch_context` 内で出力スキーマの終端を超えて読み取っていました。[#77660](https://github.com/StarRocks/starrocks/pull/77660)
- 1 つの文で通常の列と生成列の両方を追加する `ALTER TABLE` は、既にデータを持つテーブルに対して BE を強制終了させていました。[#77436](https://github.com/StarRocks/starrocks/pull/77436)
- 集計テーブルに対する `ALTER TABLE ... ADD COLUMN` は、集計関数も `KEY` キーワードも指定されていない場合にキー列をサイレントに作成し、テーブルが集計する粒度を変更していました。このような文は現在、曖昧であるとして拒否されます。[#78359](https://github.com/StarRocks/starrocks/pull/78359)
- 空の引数リストを持つ `PARTITION BY RANGE(<partition-function>())` は、構文エラーではなく生の `IndexOutOfBoundsException` を発生させていました。[#75080](https://github.com/StarRocks/starrocks/pull/75080)
- プロパティキーが元の大文字小文字のまま BE に到達していたため、`USING GIN("IMP_LIB" = "builtin")` は `CREATE TABLE` によって受け入れられ、その後すべての `INSERT` を `Can not get inverted imp type` で壊していました。[#77818](https://github.com/StarRocks/starrocks/pull/77818)
- チェックされていない `StatusOr` のアンラップが回復可能なエラーをパイプラインに漏れ出す例外に変えてしまい、子式のエラーが伝播されるのではなく BE を異常終了させ、Thrift プロセッサから漏れ出た例外が BE を異常終了させていました。[#77052](https://github.com/StarRocks/starrocks/pull/77052) [#77442](https://github.com/StarRocks/starrocks/pull/77442) [#78805](https://github.com/StarRocks/starrocks/pull/78805)
- `GroupedExecutionSinkOperator::push_chunk` はローカルエクスチェンジャーから返されたステータスを握りつぶしていたため、スピル失敗とクローズされたエクスチェンジャーの状態が報告されませんでした。[#77737](https://github.com/StarRocks/starrocks/pull/77737)
- `SystemMetrics::update()` はスレッド間で `getline()` バッファを共有しており、二重解放を引き起こす可能性がありました。[#71040](https://github.com/StarRocks/starrocks/pull/71040)
- `malloc_usable_size` がスレッド固有データの完全なフェッチを実行していたため、BE と CN が無関係なスタックで jemalloc 内でクラッシュすることがありました。また、ヒーププロファイルのトグルが `prof.thread_active_init` を書き込み、`has_enable_heap_profile()` がブール値の `prof.active` ノードを `int` に読み込んでいたため、プロファイリングが無効であると報告され、後続のプロファイルが破損していました。[#77625](https://github.com/StarRocks/starrocks/pull/77625) [#78384](https://github.com/StarRocks/starrocks/pull/78384) [#78820](https://github.com/StarRocks/starrocks/pull/78820)
- `toString` バインディングがゲッターではなくメソッドとして登録されていたため、スクリプトの外部オブジェクトに対する `System.print()` はオブジェクトのテキストの代わりに `instance of <Class>` を表示していました。[#78877](https://github.com/StarRocks/starrocks/pull/78877)
- `ALTER SYSTEM DROP FOLLOWER` または `DROP OBSERVER` でドロップされた FE は決して終了せず、永久に選挙を保持するゾンビになっていました。[#78215](https://github.com/StarRocks/starrocks/pull/78215)
- `TabletInvertedIndex.markTabletsForceDelete()` はインデックス書き込みロックを保持したまま tablet バックエンド ID を解決しており、これがレプリカ削除に対して FE をデッドロックさせる可能性がありました。[#78102](https://github.com/StarRocks/starrocks/pull/78102)
- tablet スケジューラは、記憶媒体を報告しないディスクに対して `NullPointerException` をスローしていました。[#76966](https://github.com/StarRocks/starrocks/pull/76966)
- 自動増分マップの削除は停止している BE と CN を待機していたため、登録済みのノードがダウンしている場合、操作は 60 秒のタイムアウトいっぱいブロックされていました。[#78561](https://github.com/StarRocks/starrocks/pull/78561)
- マテリアライズドビューのプラン コンテキストが独自のスレッドプール上で構築される場合に発生する、オプティマイザがクエリ ID を持たない場合、`PrepareCollectMetaTask` は `NullPointerException` をスローしていました。[#77051](https://github.com/StarRocks/starrocks/pull/77051)
- 依存関係グラフからトランザクションを削除する際、その先行トランザクションがまだ存在しているとグラフが破損し、同じテーブルに対する後続のトランザクションが依存エッジを失う可能性がありました。[#78077](https://github.com/StarRocks/starrocks/pull/78077)
- 3 つの FE パスが、解決済みのアドレスではなく生のコンピュートノードのホスト名を BE に送信していたため、コンピュートノードが自分でピアのホスト名を解決することになり、コンテナ化されたデプロイメントで DNS サーバーを溢れさせる可能性がありました。[#78390](https://github.com/StarRocks/starrocks/pull/78390)
- `getLoads` RPC は単一のメッセージですべてのロードレコードを返していたため、ビジーなクラスタではリーダーログが `FE RPC failure ... MaxMessageSize reached` で埋め尽くされ、`loads_history` アーカイブがロールバックして永久に行を失っていました。この RPC は現在、ジョブ ID でページング化されています。[#78898](https://github.com/StarRocks/starrocks/pull/78898)
- 保留中のキュー、実行中のマップ、メモリ内履歴、アーカイブ済み履歴の間を移行するタスク実行が、`task_runs` の読み取り中に 2 回報告されることがありました。[#79438](https://github.com/StarRocks/starrocks/pull/79438)
- `SHOW ALTER TABLE ROLLUP` と `SHOW ALTER MATERIALIZED VIEW` は `WHERE`、`ORDER BY`、`LIMIT` を受け付けていましたが無視しており、`SHOW ALTER TABLE COLUMN` のみが適用していました。`FinishedTime` は `SHOW ALTER TABLE ROLLUP` 述語でも受け付けられます。[#79281](https://github.com/StarRocks/starrocks/pull/79281) [#79498](https://github.com/StarRocks/starrocks/pull/79498)
- クライアントの切断がワーカーではなく XNIO の I/O スレッド上でインラインに処理されていたため、実行中のクエリを kill するとイベントループがブロックされていました。[#77590](https://github.com/StarRocks/starrocks/pull/77590)
- SQL のブラックリストを読み込む際、ルールごとに不変のスナップショットを再構築してソートしており、これはルール数に対して二次オーダーとなり、FE の起動時とチェックポイント時に毎回実行されていました。[#78752](https://github.com/StarRocks/starrocks/pull/78752)
- `AsyncTaskQueue` は、コンシューマースレッドが割り込まれた後に `getOutputs()` と `tryGetOutputs()` の間でビジースピンしていました。これは割り込みが `hasMoreOutput` をクリアせずに握りつぶされていたためです。[#79297](https://github.com/StarRocks/starrocks/pull/79297)
- `TableKeeper` は JRE 上に存在しない `jdk.jshell` 例外タイプを宣言していたため、このクラスへのリフレクションが `NoClassDefFoundError` で失敗していました。[#79520](https://github.com/StarRocks/starrocks/pull/79520)
- マルチテーブルトランザクションの Stream Load インターフェースを介して式に基づくパーティション化されたテーブルにロードする場合、BE がパーティションを作成する必要があるたびにコミット時に失敗し、`automatic create partition failed. error: txn ... not exist` が発生していました。[#78790](https://github.com/StarRocks/starrocks/pull/78790)
- 完了したマージコミットロードが、`information_schema.loads` 内でマージウィンドウの進行状況を完全ではなく一部しか報告しないことがありました。[#78723](https://github.com/StarRocks/starrocks/pull/78723)
- 非 UTF-8 バイトを保持する `VARCHAR` 列があると、protobuf が tablet のライター open RPC のたびに辞書の単語ごとに `invalid UTF-8 data` 警告をログ出力していました。[#78657](https://github.com/StarRocks/starrocks/pull/78657)
- Data Cache の読み取りカウンターが中間クエリ統計から欠落していたため、監査ログのフィールド `CacheHitRatio` と FE のキャッシュヒット率メトリクスが共有データモードで過小報告されていました。[#77696](https://github.com/StarRocks/starrocks/pull/77696)
- 結合トランザクションログモードでは、自身のストリーム終端が早く到達したコーディネーターが、ロードがキャンセルされた際にトランザクションログコレクターを無期限に待機することがあり、またファイルバンドリングが書き込みをスキップする Compaction トランザクションログがキャッシュされていませんでした。[#79389](https://github.com/StarRocks/starrocks/pull/79389) [#77578](https://github.com/StarRocks/starrocks/pull/77578)
- 主キーインデックスの SST Compaction または delvec ページのチェックサムで破損が検出された場合、破損したローカルキャッシュコピーがリトライのたびに再読み込みされていたため、エントリがたまたま退避されるまで操作は同じように失敗し続けていました。現在では破損したエントリは破棄され、読み取りが再試行されます。[#77481](https://github.com/StarRocks/starrocks/pull/77481) [#78086](https://github.com/StarRocks/starrocks/pull/78086)
- コピーに退化した部分更新の書き換えが、ソースの暗号化メタデータを失わせてしまい、どのリーダーも開くことができず Compaction でも書き換えられないセグメントが残っていました。[#79053](https://github.com/StarRocks/starrocks/pull/79053)
- `shutdown_staros_worker()` がグローバルワーカーを解放した後、進行中のロードが StarOS バックエンドのファイルシステムに到達すると、グレースフルシャットダウン中に CN が SIGSEGV でクラッシュすることがありました。[#79058](https://github.com/StarRocks/starrocks/pull/79058)
- `AsyncFlushOutputStream::close()` はストリーム自身のミューテックスを保持したままプロミスを完了させていたため、ウェイターがストリームを破棄した後、I/O スレッドが解放済みメモリ上の futex を起こしていました。[#79182](https://github.com/StarRocks/starrocks/pull/79182)
- スナップショットで保護されているパーティションとスナップショット後の物理パーティションが同じシャードグループを共有している場合、StarMgr のメタデータ同期によってスナップショットのシャードが削除されてしまうことがあり、スナップショットの復元が安全でなくなり、tablet のエラーが欠落として現れる可能性がありました。リサイクルビンによってすでに削除されたシャードグループも、メタ同期の際には無視されるようになりました。[#78800](https://github.com/StarRocks/starrocks/pull/78800) [#76604](https://github.com/StarRocks/starrocks/pull/76604)
- バンドルされた tablet メタデータリーダーは、バンドルされたパーティション内には存在しない tablet ごとのオブジェクトを探し、回避可能な HTTP 404 を最初に受け取っていました。これはパーティションマーカーがプロデューサーとリーダーで異なるキーを使用していたためです。`NotFound` lake tablet のメタデータ読み取り用の BE カウンターが追加されました。[#78466](https://github.com/StarRocks/starrocks/pull/78466) [#78451](https://github.com/StarRocks/starrocks/pull/78451)
- クラスター内で最も高い Compaction スコアを持つ共有データパーティションが、候補が最大 tablet スコアでソートされていなかったために、スケジューリングのラウンドごとに受理されながらも決して開始されないことがありました。また `compact_threads` の実行時変更によって、リミッターが縮小された際にトークンが失われることもありました。[#77482](https://github.com/StarRocks/starrocks/pull/77482) [#78087](https://github.com/StarRocks/starrocks/pull/78087)
- 保留中のオンライン書き換えジョブの再生がテーブル状態の予約を復元していなかったため、FE のフェイルオーバー後に lake の alter ジョブが停止したままになることがありました。[#78517](https://github.com/StarRocks/starrocks/pull/78517)
- 遅延ロードされたインデックスによってセグメントのメモリ使用量が増加した後も、Rowset メタデータキャッシュエントリが初期チャージを保持し続けていたため、キャッシュがそのフットプリントを過小報告していました。[#77893](https://github.com/StarRocks/starrocks/pull/77893)
- 主キー Compaction が、圧縮後のディスクサイズとまだロードされていない Rowset メタデータから読み取りチャンクサイズを推定していました。[#78192](https://github.com/StarRocks/starrocks/pull/78192)
- `Tablet::get_average_row_size()` は、マップが宣言されている契約に反して、`_meta_lock` を保持せずに `_rs_version_map` を走査していました。[#79250](https://github.com/StarRocks/starrocks/pull/79250)
- 読み取りスキーマに複合型の列が含まれ、述語評価のために並べ替えられた場合、`CACHE SELECT` が CN をクラッシュさせることがありました。[#77245](https://github.com/StarRocks/starrocks/pull/77245)
- `pipe_driver_queue_len` メトリクスは、v3.5.0 以降 BE の `/metrics` 出力から欠落していました。[#77890](https://github.com/StarRocks/starrocks/pull/77890)
- プロファイル辞書には BE が出力する内容と一致しないスペルミスのある `ZoneMapIndexFiter` キーが含まれており、またスキャンの `SampleTime` カウンターは経過時間ではなくブロック数を報告していました。[#78728](https://github.com/StarRocks/starrocks/pull/78728) [#78732](https://github.com/StarRocks/starrocks/pull/78732)
- `BinaryColumnBase::replicate` は合計サイズを計算する際に 32 ビット整数をオーバーフローさせ、BE がクラッシュしていました。[#77545](https://github.com/StarRocks/starrocks/pull/77545)
- `JAVA_OPTS_FOR_JDK_11` と `JAVA_OPTS_FOR_JDK_9_AND_LATER` に関する警告は、これらの変数が `JAVA_OPTS` を完全に上書きすること、そしてこれらのサポートが将来削除されることを十分に伝えていませんでした。[#78328](https://github.com/StarRocks/starrocks/pull/78328)
- `sys_log_level` の実行時変更は設定には書き込まれるものの、この項目は可変と文書化されているにもかかわらず、実際には適用されませんでした。[#79200](https://github.com/StarRocks/starrocks/pull/79200)
- `paimon-reader` は管理対象の `libthrift` のバージョンを継承していませんでした。[#78747](https://github.com/StarRocks/starrocks/pull/78747)

## 4.0.14 {/* #4014 */}

リリース日：2026 年 8 月 11 日

### 動作の変更 {/* #behavior-changes-2 */}

- Iceberg または Hive テーブルへの `INSERT` における静的パーティション句は、対象列リストが指定されている場合でも検証されるようになりました。テーブルのパーティション列ではない列を指定する句は、黙って無視されるのではなく、明確なエラーで拒否されます。これまで受け付けられていたすべての `INSERT` の形式は引き続き受け付けられます。[#76659](https://github.com/StarRocks/starrocks/pull/76659)
- `ARRAY` と `MAP` のコンストラクタは、単一チャンクをフラット化した結果がアドレス可能なバイト数の上限を超える場合、破損した値を黙って返すのではなく `CapacityLimitExceed` エラーで失敗するようになりました。これまでは破損した値が `CREATE TABLE AS SELECT`、`INSERT`、またはマテリアライズドビューのリフレッシュによって永続化される可能性がありました。影響を受けるクエリでは、`chunk_size` を減らすか、コンストラクタの式を分割してください。[#76419](https://github.com/StarRocks/starrocks/pull/76419)
- 除数が定数でない除算式（例：`10 DIV c`）は、単調であるとは見なされなくなりました。これにより、述語を満たす行を誤って除去してしまう安全でない Zone Map プルーニングが防止されます。このような式でフィルタリングするクエリは、以前のバージョンよりも多くの行を返す場合がありますが、以前の結果は誤りでした。`c DIV 10` のような単調な形式では、引き続きプルーニングの恩恵を受けられます。[#76744](https://github.com/StarRocks/starrocks/pull/76744)
- GIN の転置インデックスを持つ列において、`NOT MATCH` は値が `NULL` である行をもはや返さなくなり、これにより SQL の三値論理と整合するようになりました。以前の動作に依存していたクエリは、返す行数が少なくなります。[#75578](https://github.com/StarRocks/starrocks/pull/75578)
- `"compression" = "zstd"` の下で、フラット JSON のサブ列、および `ARRAY`、`MAP`、`STRUCT` 列の合成された null とオフセットのサブ列が圧縮されるようになりました。これらは以前は生のページとして書き込まれており、ZSTD のテーブルが同じテーブルを LZ4 で圧縮した場合よりもディスク上で大きくなることがありました。影響を受けるのはアップグレード後に書き込まれたセグメントのみであるため、既存のテーブルはセグメントが書き換えられるにつれて徐々に縮小していきます。[#76949](https://github.com/StarRocks/starrocks/pull/76949)
- Iceberg のパーティションキャッシュは、新しい catalog プロパティ `iceberg_partition_cache_memory_usage_ratio`（デフォルト `0.1`）によって、エントリ数ではなくメモリによって制限されるようになり、そのフットプリントは `/api/memory_usage` と分単位のメモリログに報告されます。メモリが逼迫している状況では、キャッシュが保持するエントリ数が以前より少なくなる場合があります。以前のフットプリントに戻すには、比率を上げてください。[#76165](https://github.com/StarRocks/starrocks/pull/76165)
- FE のメモリ推定では、サンプリングされたキー、値、要素だけでなく、マップやコレクションの内部オーバーヘッド（エントリごとのノードと裏付けテーブル）もカウントされるようになりました。そのため、Iceberg のメタデータキャッシュなどの重み制限付きキャッシュは、同じ `*_memory_usage_ratio` に対して実際のフットプリントを報告し、より早く退避するようになります。これにより FE のメモリ使用量は減少しますが、キャッシュミスが増加する可能性があります。[#75971](https://github.com/StarRocks/starrocks/pull/75971)
- キープアライブ GC が、`close_scanner` を呼び出さずに停止した Spark または Flink コネクターのリーダーによって取り残された期限切れの外部スキャンコンテキストを回収する際、対応するパイプラインフラグメントがキャンセルされるようになりました。バッファされたスキャン用メモリは、`query_timeout` まで固定され続けるのではなく、`keep_alive_min` に加えて GC の 1 間隔以内に解放されます。[#76535](https://github.com/StarRocks/starrocks/pull/76535)
- Leader FE に転送されたステートメントの監査ログは、Leader によって解決されたリレーションを記録するようになったため、`QueriedRelations` には CTE 参照を除いた完全修飾テーブル名が保持され、Leader がログに記録する内容と一致します。Follower がローカル収集にフォールバックするのは、ステートメントがローカルで実行された場合、またはローリングアップグレード中など Leader がリストを返さなかった場合のみです。[#76387](https://github.com/StarRocks/starrocks/pull/76387)
- `Operation` の `SHOW ALTER TABLE OPTIMIZE` カラムは、`com.starrocks.sql.ast.OptimizeClause@b5dc069` のような内部オブジェクトアドレスではなく、optimize 操作の可読な説明を表示するようになりました。[#75948](https://github.com/StarRocks/starrocks/pull/75948)

### 改善 {/* #improvements-3 */}

- Paimon テーブルにおける複合型（`ARRAY`、`MAP`、`STRUCT`）をサポートしました。これまでこれらのカラムをクエリすると BE がクラッシュすることがありました。[#66784](https://github.com/StarRocks/starrocks/pull/66784)
- `information_schema.materialized_views` と `SHOW MATERIALIZED VIEWS` に `LAST_REFRESH_TIME` カラムを追加しました。これは `mv_rewrite_staleness_second` チェックで使用されるデータ鮮度のタイムスタンプを報告するもので、既存の `LAST_REFRESH_FINISHED_TIME`（リフレッシュジョブの実行が完了した時刻）とは異なります。[#71642](https://github.com/StarRocks/starrocks/pull/71642)
- 可変の BE 設定項目 `object_storage_client_cache_size`（デフォルト `8`）を追加しました。これは S3 および Azure Blob クライアントキャッシュのハードコードされた容量を置き換えるものです。[#75851](https://github.com/StarRocks/starrocks/pull/75851)
- `INSERT ... SELECT` によってトリガーされるファイルシステムベースの外部テーブルのメタデータリフレッシュは、FE 内部のメタデータロックを保持したまま実行されなくなりました。そのため、リモートメタデータへのアクセスが遅延しても、同じパス上の無関係な処理が停止することがなくなりました。[#73391](https://github.com/StarRocks/starrocks/pull/73391)
- マルチステートメント（複数テーブル）トランザクション Stream Load は、各テーブルを順番にディスパッチして待機するのではなく、all ごとのテーブルチャネルを先にすべてディスパッチしてから待機するようになりました。これにより、1 つのラベルの下で多数のテーブルに書き込む CDC パイプラインのコミット時間が短縮されます。[#76715](https://github.com/StarRocks/starrocks/pull/76715)
- `INSERT OVERWRITE` のコードパス全体にわたり、各フェーズで保持されるテーブルレベルのロックを緩和または短縮することで、ロック競合を削減しました。[#75828](https://github.com/StarRocks/starrocks/pull/75828)
- ラージカラムの容量制限に関するエラーメッセージに、ドライバーアドレスやオペレーターチェーンなどの内部診断情報が埋め込まれなくなり、共有ステータス文字列中の `Capaticy` のタイプミスが修正されました。[#76303](https://github.com/StarRocks/starrocks/pull/76303)
- 共有データモードの Primary Key publish は、`op_write.seg_delvecs` に含まれるセグメントごとの delete vector を正しく適用するようになりました。これにより、このバージョンを実行する BE は当該メタデータを正しく消費するようになり、重複した主キー行が残ったままになることがなくなりました。[#76474](https://github.com/StarRocks/starrocks/pull/76474)
- セキュリティ脆弱性（CVE）に対応しました：Thrift を 0.24.0 に、Netty を 4.1.136.Final にアップグレードし、PostgreSQL JDBC ドライバーを 42.7.12 に引き上げ、修正版と一緒に出荷されていた脆弱な推移的依存関係、具体的には `bcprov-jdk15on`、サポート終了となった OkHttp 2.x 系列、`avro-ipc`（jQuery 1.4.2 をバンドル）、および Jetty のクライアントとセキュリティ jar を削除しました。[#76922](https://github.com/StarRocks/starrocks/pull/76922) [#76555](https://github.com/StarRocks/starrocks/pull/76555) [#76783](https://github.com/StarRocks/starrocks/pull/76783) [#76097](https://github.com/StarRocks/starrocks/pull/76097) [#76270](https://github.com/StarRocks/starrocks/pull/76270)

### バグ修正 {/* #bug-fixes-3 */}

以下の問題が修正されました：

- Query Cache が不完全な per-tablet の結果を保存し、その後のクエリに提供することで、誤った結果を返すことがありました。[#77066](https://github.com/StarRocks/starrocks/pull/77066) [#77404](https://github.com/StarRocks/starrocks/pull/77404)
- `bucket()` でパーティション化された Iceberg テーブルに対する `COUNT(DISTINCT)` は、`enable_bucket_aware_execution_on_lake` が有効で `GROUP BY` のリストがバケットカラムのスーパーセットである場合、過大なカウントを返していました。[#76601](https://github.com/StarRocks/starrocks/pull/76601)
- JSON のサブフィールドプッシュダウンは、同一カラムの 2 つのサブフィールドキーが大文字小文字のみ異なる場合（例えば `get_json_string(c, 'Campaign')` と `get_json_string(c, 'campaign')`）、誤った結果を返していました。これは生成されたカラム名が大文字小文字を区別せずに解決されるためです。このような衝突は現在プッシュダウンから除外されています。[#76594](https://github.com/StarRocks/starrocks/pull/76594) [#76593](https://github.com/StarRocks/starrocks/pull/76593)
- 整数入力に対する `array_difference` は、`BIGINT` の結果型に拡張する前に、32 ビットの入力型で各隣接差分を計算していたため、`INT` の範囲外の差分がオーバーフローして誤った値を返していました。[#76569](https://github.com/StarRocks/starrocks/pull/76569)
- `STRUCT` カラム全体を `ROLLUP`、`CUBE`、または `GROUPING SETS` と一緒に集計すると、プラン作成時に `StructType SlotRef must have an non-empty usedStructFiledPos` で失敗していました。[#76804](https://github.com/StarRocks/starrocks/pull/76804)
- オプティマイザで論理ウィンドウオペレーターを再構築すると、`inputIsBinary` フラグが失われ、ランキングウィンドウの事前集計によって選択されたバイナリ入力のマージ動作が失われていました。[#77058](https://github.com/StarRocks/starrocks/pull/77058)
- PARTITION の TOP-N ノードの partition-by カラムが、ノードより下流ですでにデコードされていた辞書スロットに書き換えられていたため、クエリが `Expr evaluate meet error: slot_id N not found` で失敗することがありました。[#75956](https://github.com/StarRocks/starrocks/pull/75956)
- `col > X AND col < X` のような矛盾するレンジ述語が空の値集合に縮約され、同じカラムがカラム間ジョイン述語でも参照されていた場合、`EXPLAIN` を含むクエリプランニングが `IllegalStateException` で中断していました。[#75011](https://github.com/StarRocks/starrocks/pull/75011)
- 非 null 定数の `ELSE` 句を持つマルチブランチの `CASE` に対する集計がジョインの下へのプッシュダウンの対象として検討された場合、プランニングが中断していました。[#75037](https://github.com/StarRocks/starrocks/pull/75037)
- `ALTER VIEW` によって作成され得る、定義が循環を形成するビューからの選択は、`StackOverflowError` によって引き起こされる不明瞭な `Unknown error` で失敗していました。循環定義は現在検出され、報告されるようになりました。[#75033](https://github.com/StarRocks/starrocks/pull/75033)
- `GROUP BY ROLLUP`、`CUBE`、`GROUPING SETS` のグルーピングキーカラムが解析時に non-nullable として報告され、Arrow Flight SQL クライアントに対して不正な結果スキーマが生成されていました。[#76149](https://github.com/StarRocks/starrocks/pull/76149)
- 最初の引数が型なしの `NULL` リテラルである場合、`array_contains` と `array_position` が `class com.starrocks.type.NullType cannot be cast to class com.starrocks.type.ArrayType` で失敗していました。[#76970](https://github.com/StarRocks/starrocks/pull/76970)
- 16 を超える選言を持つ `OR` 述語の場合、カラムのマージされた null 比率は、オペランドの null 比率の平均値ではなく、常に `1` と推定されていたため、基数推定が歪んでいました。[#75864](https://github.com/StarRocks/starrocks/pull/75864)
- グローバルな `sql_mode` に `ERROR_IF_OVERFLOW` が含まれる場合、値が all `NULL` であるカラムのカラム統計のロードが失敗していました。これは、保存されている空の最小値／最大値文字列をそのカラム型にキャストできなかったためです。[#76684](https://github.com/StarRocks/starrocks/pull/76684)
- FE のスキャンレンジヒープ安全性チェックが、スキャンノードごとではなく物理パーティションごとに 1 回実行されていたため、数万個の物理パーティションを持つテーブルでは、プラン作成の試行ごとに数分の FE CPU を消費していました。[#76978](https://github.com/StarRocks/starrocks/pull/76978)
- `CAST(json_col->'$.x' AS char)` のようなワイルドカード `CHAR` カラムに対する述語は、ゼロパディングにそのカラムの宣言された長さ `-1` が使用されていたため、`std::length_error` をスローしていました。[#77444](https://github.com/StarRocks/starrocks/pull/77444)
- スキャン述語が `array_map` のラムダを通じて引き上げられる際、書き換え処理がラムダ本体に入り込んでしまうため、BE がクラッシュしていました。[#76380](https://github.com/StarRocks/starrocks/pull/76380)
- 別のコンシューマーが入力配列を完全にマテリアライズされた状態に保っている場合、`UNNEST` の `STRUCT` 出力が、BE が入力配列に対してマテリアライズする要素型よりも狭くプルーニングされることがありました。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- `__iceberg_transform_truncate` または `__iceberg_transform_bucket` を解析すると、共有の組み込み関数オブジェクトがその場で変更され、最初に解析されたクエリの精度とスケールでそのワイルドカード decimal シグネチャが刻まれてしまっていました。[#76777](https://github.com/StarRocks/starrocks/pull/76777)
- 同期マテリアライズドビューまたは rollup の同じベースカラムに対する 2 つの集計（例えば `min(c)` と `max(c)`）を含むクエリの書き換えは、コスト推定の段階で `missing statistic of col: ... mv_min_c` で失敗していました。[#75528](https://github.com/StarRocks/starrocks/pull/75528)
- マテリアライズドビューの Iceberg ベーステーブルに対して `rollback_to_snapshot` が実行された後、負の staleness 値が `mv_rewrite_staleness_second` の許容範囲内として受け入れられてしまうため、マテリアライズドビューが古い結果を返すことがありました。[#75924](https://github.com/StarRocks/starrocks/pull/75924)
- `mv_rewrite_staleness_second` が設定され `query_rewrite_consistency = checked` である場合、最近コミットされた 1 つのパーティションに対する連鎖的な部分リフレッシュが、別のパーティションが許容範囲を大きく超えて遅延している間も、マテリアライズドビュー全体の鮮度を更新し続けてしまっていました。staleness の基準は、現在ではビューが最後に鮮度を確認された時刻になりました。[#76758](https://github.com/StarRocks/starrocks/pull/76758)
- パーティション化されていない Delta Lake または Kudu テーブルに定義されたマテリアライズドビューは、リフレッシュが成功した後でもクエリの書き換えに使用されることがありませんでした。[#76359](https://github.com/StarRocks/starrocks/pull/76359)
- FE の Iceberg マニフェストデータファイルキャッシュは、読み取り側の完全性チェックには合格しつつも、有効なデータファイルが欠落しているキャッシュ済みのファイルセットを提供することがあり、その結果スキャンプランニングが静かにそのファイルを無視し、クエリが不完全な結果を返していました。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- パーティションフィールドが削除された後、Iceberg V1 テーブルに対するクエリが失敗していました。これは、削除された V1 パーティションフィールドが void transform としてスペック内に保持され続け、ソースカラムの名前を保持していたためです。[#75149](https://github.com/StarRocks/starrocks/pull/75149)
- OAuth2 クライアント認証情報で設定された Iceberg REST catalog は、バックグラウンドのトークンリフレッシュがリトライ回数の上限を使い果たすと、その catalog が再作成されるまですべてのリクエストが失敗していました。catalog は現在、セッションを再構築してリクエストを 1 回だけ再試行するようになり、再構築は 60 秒あたり最大 1 回に制限されています。`jwt` セキュリティまたは静的トークンを使用する catalog は影響を受けません。[#76457](https://github.com/StarRocks/starrocks/pull/76457)
- クエリのキャンセル時に発生する、実行スレッドがまだ消費している最中に Iceberg の incremental scan-range イテレーターをクローズする処理は、安全ではありませんでした。[#75953](https://github.com/StarRocks/starrocks/pull/75953)
- gcs-connector 3.x の設定キーが変更されたため、GCS 向けの Iceberg REST catalog の発行済み認証情報が無視され、FE のメタデータ読み取りが `403 Forbidden` で失敗していました。[#75979](https://github.com/StarRocks/starrocks/pull/75979)
- `getTable()` のフォールバックが読み取りタイムアウト後に再接続せず同じ Thrift コネクションを再利用していたため、Hive catalog 内のテーブルをクエリすると `out of sequence response` に続いて `Unknown table` で断続的に失敗していました。[#76456](https://github.com/StarRocks/starrocks/pull/76456)
- `CASE` 式に対する比較など変換できない Paimon 述語があると、変換可能な連言部分を残さずに連言全体が破棄されていました。[#66038](https://github.com/StarRocks/starrocks/pull/66038)
- Parquet のカラムインデックスの min/max デコーダーに `BOOLEAN` のケースが存在しなかったため、`BOOLEAN` カラムは Parquet ファイルにおけるページレベルの述語プッシュダウンから除外されていました。[#74752](https://github.com/StarRocks/starrocks/pull/74752)
- `enable_spill = true` で実行されるストリーミング事前集計において、シンクがメモリ制限モードにダウングレードした際にラッチされるメモリ予算が一度しか計算されず `0` に固定され得たため、メモリ不足になることがありました。[#76702](https://github.com/StarRocks/starrocks/pull/76702)
- データロードパスとカラムモードの部分更新パスで、`ARRAY` または文字列カラムがアドレス可能なサイズを超えるチャンクを構築することがあり、その結果オフセットが所属するはずのバッファを正しく記述しなくなっていました。両パスとも現在ではチャンク容量に上限を設けてチェックするようになりました。[#77163](https://github.com/StarRocks/starrocks/pull/77163)
- Parquet ファイルに存在しないカラムは、制限されたチャンクサイズではなく Arrow バッチ全体のサイズに合わせて null でパディングされていたため、複数のチャンクにまたがって処理されたバッチが1つのチャンク内でカラム長が不揃いになりクラッシュしていました。[#75981](https://github.com/StarRocks/starrocks/pull/75981)
- `DECOMMISSION` 状態のレプリカがロードのプライマリレプリカとして選出されることがありました。このレプリカはロードが実行中であっても削除される可能性が最も高いため、書き込みクォーラムが単一レプリカの障害を吸収するのではなく、ロード全体が `Fail to get tablet ...` で失敗していました。他に正常な候補が存在しない場合を除き、このようなレプリカは現在スキップされるようになりました。[#77035](https://github.com/StarRocks/starrocks/pull/77035)
- `LoadChunkSpiller` が未同期の null チェックを初期化フラグとして使用していたため、競合する memtable フラッシュスレッドが serde がまだ準備できていないスピラーを使用することがあり、ロードのスピル中に BE がクラッシュしていました。[#76098](https://github.com/StarRocks/starrocks/pull/76098)
- バッファの拡張をまたぐ複数文字の CSV 区切り文字が原因で、CSV リーダーでヒープの use-after-free が発生していました。これは `FILES()` テーブル関数、Broker Load、および Hive テキストコネクタを通じて到達可能でした。[#76718](https://github.com/StarRocks/starrocks/pull/76718)
- データ品質のエラーメッセージが無制限の生の JSON ポインタから構築されていたため、不正な形式の JSON をロードするとヒープバッファオーバーフローで BE がクラッシュしていました。[#76752](https://github.com/StarRocks/starrocks/pull/76752)
- シンクの `close_wait` が冪等でなかったため、`jaeger_endpoint` を通じてトレーシングが有効な状態でロードをキャンセルすると、SIGSEGV で BE または CN がクラッシュしていました。[#76869](https://github.com/StarRocks/starrocks/pull/76869)
- abort パスがテーブル関数テーブルには存在しないデータベースを検索しようとしたため、失敗した `INSERT INTO FILES()` を中断すると NPE が握りつぶされていました。[#75983](https://github.com/StarRocks/starrocks/pull/75983)
- 対象テーブルがテーブルの書き込みロックを取得する前に解決されていたため、`INSERT OVERWRITE` のガーベジコレクションが、すでに削除済みのテーブルに対する失敗状態変更をジャーナルに記録することがありました。[#77212](https://github.com/StarRocks/starrocks/pull/77212)
- `SHOW CREATE ROUTINE LOAD` が `jsonpaths` の値をダブルクォートのエスケープなしで出力していたため、パースもリプレイもできない DDL が生成されていました。[#75755](https://github.com/StarRocks/starrocks/pull/75755)
- ファイルバンドリングを伴う主キーテーブルにおいて、集約パブリッシュを再試行すると、メタデータキャッシュにのみ存在するバージョンをリモートストレージに問い合わせることがあり、宙に浮いた `prev_garbage_version` が残ることがありました。新しいベースバージョンを計算する際には、現在では永続的なメタデータが読み取られるようになりました。[#75904](https://github.com/StarRocks/starrocks/pull/75904)
- 共有データのパブリッシュが、tablet ページが欠落したバンドル tablet メタデータファイルを書き込むことがあり、パーティションのパブリッシュが `can not find tablet ... from shared tablet metadata` で永続的にスタックしていました。このようなファイルは現在拒否されるため、障害は一時的なものにとどまり再試行可能になります。[#76850](https://github.com/StarRocks/starrocks/pull/76850)
- `SparseRangeIterator::has_more()` が null セーフでなく、一時的な lake セグメントロードの失敗が再試行可能なエラーとして表面化されずに握りつぶされていたため、空の tablet の物理分割スキャンで CN がクラッシュしていました。[#75985](https://github.com/StarRocks/starrocks/pull/75985)
- 古い FE バージョンが `gram_num` プロパティなしで永続化していたレガシーな NGRAMBF インデックスを持つマテリアライズドビューのセグメントを構築する際に、CN がクラッシュしていました。[#76989](https://github.com/StarRocks/starrocks/pull/76989)
- 集計 `IN` ランタイムフィルターのビルドサイドが定数カラムの場合、BE がクラッシュしていました。[#74941](https://github.com/StarRocks/starrocks/pull/74941)
- スピル可能なハッシュジョインのビルドオペレータの `set_finishing` が、ランタイム状態がすでにキャンセルされている場合でもスピル開始パスを実行していたため、クエリをキャンセルすると use-after-free が発生することがありました。[#76633](https://github.com/StarRocks/starrocks/pull/76633)
- 放棄されたパイプラインドライバーのグローバルランタイムフィルタータイマーのスケジュールが解除されないままになっていたため、シャットダウン中に BE または CN が `std::bad_weak_ptr` で中断することがありました。[#76252](https://github.com/StarRocks/starrocks/pull/76252)
- bRPC スタブキャッシュクリーンアップのタイマータスクがスケジュール解除されても削除されなかったため、メモリがリークしていました。[#75973](https://github.com/StarRocks/starrocks/pull/75973)
- クエリの `ConnectContext`、およびそれが参照する `ExecPlan` オブジェクトグラフ全体が、プール化されたクエリデプロイワーカーのスレッドローカルにピン留めされたままになっていました。[#76366](https://github.com/StarRocks/starrocks/pull/76366)
- `PipeObservable::defer_notify_sink()` がシンクイベントではなくソースイベントを発行していたため、`OUTPUT_FULL` でブロックされているドライバーが、無関係なイベントが到着するまでブロックされたままになることがありました。[#76782](https://github.com/StarRocks/starrocks/pull/76782)
- `ThreadPool` タスクによってスローされた例外がデフォルトで握りつぶされ、そのタスクは完了済みとしてカウントされ続けていました。[#76863](https://github.com/StarRocks/starrocks/pull/76863)
- 致命的シグナルハンドラがシグナルを再送出する前に停止した場合、BE はクラッシュフラグが設定されたまま動作を続け、そのため `SHUTDOWN` を FE に報告し続けていました。現在ではプロセスが強制的に終了するようになりました。[#76491](https://github.com/StarRocks/starrocks/pull/76491)
- catalog の削除処理では、読み取りロックの下でその存在を確認し、別の書き込みロックの下で削除していたため、同じ catalog に対する2つの同時削除が両方ともチェックを通過することがありました。[#76778](https://github.com/StarRocks/starrocks/pull/76778)
- JDK 21 でその private コンストラクタが削除されたため、Java UDF は JDK 21 以降で `NoSuchMethodException: java.nio.DirectByteBuffer.(long,int)` により失敗していました。[#75666](https://github.com/StarRocks/starrocks/pull/75666)
- ロードバランサーの背後では、別の FE に転送される `CreatePreparedStatement` または `ClosePreparedStatement` が、Flight SQL のアクションタイプではなく protobuf メッセージ名を運んでいたため、プリペアドステートメントで開くすべての ADBC クライアントが失敗していました。[#76310](https://github.com/StarRocks/starrocks/pull/76310)
- Arrow の LZ4 および ZSTD IPC コーデックが、Arrow Flight SQL サービスの FE クラスパスに存在していませんでした。[#76921](https://github.com/StarRocks/starrocks/pull/76921)

## 4.0.13 {/* #4013 */}

リリース日：2026年7月16日

### 動作の変更 {/* #behavior-changes-3 */}

- 定数オペランド（FE で畳み込み済み）を持つ `LIKE` 述語のエスケープ処理は、現在 MySQL 8 と一致するようになりました： `SELECT 'a\\b' LIKE 'a\\\\b'` は `1` を返し、`SELECT 'a\\b' LIKE 'a\\b'` は `0` を返します。以前の非 MySQL のエスケープ仕様に依存していたクエリは、異なる結果を返すようになります。[#74814](https://github.com/StarRocks/starrocks/pull/74814)
- `SHOW [FULL] FUNCTIONS` は、UDF の Properties カラムに `isolation` プロパティ（`shared` または `isolated`）を常に含めるようになったため、関数を再作成しなくてもそのプロパティが設定されているかどうかを確認できるようになりました。[#75255](https://github.com/StarRocks/starrocks/pull/75255)
- 発行済み認証情報を持つ Iceberg REST catalog は、再びテーブルのメタデータキャッシュを使用するようになりました。これは、すべての `getTable()` を REST catalog に送信し AWS Lake Formation の `Rate exceeded` の失敗を引き起こしていた、以前のキャッシュバイパスを元に戻すものです。キャッシュされたテーブルは、現在ではリフレッシュサイクルのたびに認証情報を更新するようになり、さらに REST catalog のテーブルキャッシュの有効期限は3000秒に制限されるようになりました。[#75431](https://github.com/StarRocks/starrocks/pull/75431)

### 改善項目 {/* #improvements-4 */}

- 共有データの tablet メタデータおよびトランザクションログにチェックサム保護を追加しました。[#74924](https://github.com/StarRocks/starrocks/pull/74924)
- `FRONTEND_STREAMING` ロードに対して、トランザクションログとファイルバンドリングを組み合わせた機能をサポートしました。[#74460](https://github.com/StarRocks/starrocks/pull/74460)
- 共有データのスキーマ変更ジョブのロックをテーブルにスコープし、ロック競合を低減しました。[#75087](https://github.com/StarRocks/starrocks/pull/75087)
- バッチ tablet の強制削除マーキングは、tablet ごとに1回ではなく、バッチごとに1回だけ `TabletInvertedIndex` の書き込みロックを取得するようになりました。[#75616](https://github.com/StarRocks/starrocks/pull/75616)
- コミット済みトランザクションの最大 pending-publish 時間に関する FE メトリクスを追加しました。[#75025](https://github.com/StarRocks/starrocks/pull/75025)
- ウィンドウオペレーター処理における列アップグレード用のメモリ制限チェックを追加しました。[#75821](https://github.com/StarRocks/starrocks/pull/75821)
- 配列列のオフセットのみの読み取りパスにおける不要な行単位のシークを削除しました。[#75861](https://github.com/StarRocks/starrocks/pull/75861)
- Iceberg テーブルのフォアグラウンド行数推定は、すべてのデータファイルを列挙することなく、マニフェストメタデータから計算されるようになりました。[#75280](https://github.com/StarRocks/starrocks/pull/75280)
- セキュリティ脆弱性（CVE）に対応しました：Hadoop の推移的依存関係から脆弱な `org.jline:jline`（jline-remote-telnet）を除外し、jackson-databind を 2.21.4 にアップグレードしました。[#75066](https://github.com/StarRocks/starrocks/pull/75066) [#75373](https://github.com/StarRocks/starrocks/pull/75373)

### バグ修正 {/* #bug-fixes-4 */}

以下の問題が修正されました：

- インクリメンタルなスキャンレンジのスケジューリングでは、デプロイ済みのフラグメントインスタンスを再利用する際に、ドライバーごとに異なるレイアウトが再計算されることがあり、その結果スキャンレンジの一部が消費されずに残り、行が失われることがありました（例えば Hive からの INSERT）。[#74674](https://github.com/StarRocks/starrocks/pull/74674)
- `FILES()` または Broker Load 経由で読み込まれた Parquet ファイル内の ARRAY/MAP/STRUCT にネストされた INT96 タイムスタンプは、セッションタイムゾーンへの変換が行われず、タイムゾーンオフセット分ずれた値が返されていました（トップレベルの INT96 列は正しい値でした）。[#74868](https://github.com/StarRocks/starrocks/pull/74868)
- 監査ログには `SELECT INTO OUTFILE` のエクスポート行数が記録されていませんでした。[#74467](https://github.com/StarRocks/starrocks/pull/74467)
- 厳密なキャストにおいて、NULL 行の基礎データからオーバーフローエラーが発生することがありましたが、これは無視されるべきものでした。[#74903](https://github.com/StarRocks/starrocks/pull/74903)
- `parse_json` は、不正な入力を処理する際に `ALLOW_THROW_EXCEPTION` の設定を尊重していませんでした。[#74976](https://github.com/StarRocks/starrocks/pull/74976)
- 初回ロード時の統計情報収集は、グローバルで無効化されていてもテーブルごとに有効化することができませんでした。明示的に設定されたテーブルプロパティが、グローバル設定 `enable_statistic_collect_on_first_load` より優先されるようになりました。[#74794](https://github.com/StarRocks/starrocks/pull/74794)
- 共有データテーブルでの部分列更新は、tablet のスキーマがトランザクションのスキーマと乖離した場合に、BE をクラッシュさせたり、データを静かに破損させたりすることがありました。[#74005](https://github.com/StarRocks/starrocks/pull/74005)
- 予期しない BE プロセスの再起動。[#74424](https://github.com/StarRocks/starrocks/pull/74424)
- 幅やバケット数が0の場合に、Iceberg の `truncate`/`bucket` パーティション変換で BE がクラッシュ（SIGFPE）する問題。[#74998](https://github.com/StarRocks/starrocks/pull/74998)
- `FragmentContext::set_final_status` における null の `driver_executor` による BE クラッシュ。[#75030](https://github.com/StarRocks/starrocks/pull/75030)
- トランザクション開始と autovacuum の間の競合により、まだ必要なトランザクションログが削除されることがあり、パーティションの publish が永久にスタックしてしまう問題（「Both txn_log and corresponding tablet_meta missing」）。[#74906](https://github.com/StarRocks/starrocks/pull/74906)
- `avg(DISTINCT x)` が誤って sum/count のマテリアライズドビューを使用するように書き換えられ、誤った結果を返していました。[#75071](https://github.com/StarRocks/starrocks/pull/75071)
- TopN RANK ソートの境界バグにより、誤った結果が生成されることがありました。[#75045](https://github.com/StarRocks/starrocks/pull/75045)
- デリミターが空の場合、`split` / `split_part` / `str_to_map` が不正な UTF-8 入力に対して範囲外読み取りを行うことがありました。[#75068](https://github.com/StarRocks/starrocks/pull/75068)
- 存在しない列を `ALTER TABLE ... MODIFY COLUMN ... AFTER` した場合、明確なエラーメッセージが返されるようになりました。[#75073](https://github.com/StarRocks/starrocks/pull/75073)
- 型の最小値を -1 で割った余りを計算する際に、`mod()` / `pmod()` で BE がクラッシュ（SIGFPE）する問題。[#74980](https://github.com/StarRocks/starrocks/pull/74980)
- `bar()` は、負または巨大な幅が指定された場合にメモリを際限なく増加させていました（DoS の可能性）。このような入力は、エラーとして拒否されるようになりました。[#75143](https://github.com/StarRocks/starrocks/pull/75143)
- マルチステートメントの stream load タスクが削除された際に、トランザクション状態のコールバックが登録解除されていませんでした。[#75188](https://github.com/StarRocks/starrocks/pull/75188)
- スピルパーティションのソート中にクエリがキャンセルされた場合のクラッシュ。[#75140](https://github.com/StarRocks/starrocks/pull/75140)
- テーブル関数の実行中にクエリのメモリ制限が適用されていませんでした。[#75179](https://github.com/StarRocks/starrocks/pull/75179)
- `floor` または `ceil` という名前の列を選択すると、構文解析時に ClassCastException が発生して失敗していました。[#75241](https://github.com/StarRocks/starrocks/pull/75241)
- 下流で前のチャンクが変更された場合に、`OrderedPartitionExchanger` で heap-use-after-free が発生する問題。[#75279](https://github.com/StarRocks/starrocks/pull/75279)
- FE のメタデータロックに関する3つの正確性に関わる競合状態。[#74968](https://github.com/StarRocks/starrocks/pull/74968)
- ロードのスピル処理において、スピルメトリクスを記録する際に欠落したクエリコンテキストを参照してしまうことがありました。[#75236](https://github.com/StarRocks/starrocks/pull/75236)
- 階層型名前空間が無効なストレージアカウントで ADLS2 の `ListPaths` を使用すると、CN のクラッシュと vacuum の失敗が発生していました。[#75166](https://github.com/StarRocks/starrocks/pull/75166)
- BE/CN の JVM メトリクスが無効な Prometheus の `# TYPE` 行を出力していました。[#75240](https://github.com/StarRocks/starrocks/pull/75240)
- JIT コード生成が LARGEINT リテラルを64ビットに切り詰めてしまい、誤った結果を生成していました。[#75137](https://github.com/StarRocks/starrocks/pull/75137)
- 外部 Iceberg テーブルに対する組み合わされた ALTER TABLE が、すでにキューに入っているアクションを再実行していました。[#74036](https://github.com/StarRocks/starrocks/pull/74036)
- ビルド側の列の null 許容性の不一致によって発生する nested-loop join のクラッシュ。[#75343](https://github.com/StarRocks/starrocks/pull/75343)
- Iceberg マニフェストの列統計は、過剰な FE メモリ使用を避けるために選択的にキャッシュされるようになりました。[#75395](https://github.com/StarRocks/starrocks/pull/75395)
- `addPhysicalPartition` は1回の呼び出しで物理パーティションを1つしか作成できず、ランダム分散テーブルの物理パーティションのバックフィルが非常に遅くなっていました。[#75430](https://github.com/StarRocks/starrocks/pull/75430)
- `information_schema.task_runs` 述語ルックアップにおける SQL インジェクションの脆弱性。[#75520](https://github.com/StarRocks/starrocks/pull/75520)
- 1 つのクエリ内で複数の UNNEST 呼び出しが同じ配列列を参照した場合に BE がクラッシュ（SIGSEGV）する問題。[#75012](https://github.com/StarRocks/starrocks/pull/75012)
- exchange ノードをまたぐネストされた辞書エンコード式の変換が誤っていた問題。[#75246](https://github.com/StarRocks/starrocks/pull/75246)
- オプティマイザが式を複製した際に join スキューヒントが失われていた問題。[#68964](https://github.com/StarRocks/starrocks/pull/68964)
- ビューが参照するテーブルの収集時に CTE 参照がスキップされていなかった問題。[#74813](https://github.com/StarRocks/starrocks/pull/74813)
- 構造体フィールド名が有効な JSON パスでない場合に `CAST(json AS STRUCT<...>)` で BE が中断する問題。[#75355](https://github.com/StarRocks/starrocks/pull/75355)
- 一時的な Parquet 辞書コード列が実行プランの上位レイヤーに漏れる可能性があった問題。[#74452](https://github.com/StarRocks/starrocks/pull/74452)
- ソート列削除の最適化によって結果が不正になる問題。[#74983](https://github.com/StarRocks/starrocks/pull/74983)
- UNNEST の結果である構造体タイプが、入力配列要素のタイプと一貫した形で絞り込まれていなかった問題。[#75445](https://github.com/StarRocks/starrocks/pull/75445)
- FE の EOS キャンセルと BE のステージ 2 デプロイの間で競合が発生し、正常に完了したクエリがキャンセル扱いになる可能性があった問題。[#75009](https://github.com/StarRocks/starrocks/pull/75009)
- join の並べ替え（reorder）プルーニングにより、述語がまだ参照している列が削除される可能性があった問題。[#74791](https://github.com/StarRocks/starrocks/pull/74791)
- メタデータイメージのダンプが一部のデータベースロックの取得に失敗した際にグローバルメタデータロックが解放されず、以降のメタデータ操作がブロックされる問題。[#75488](https://github.com/StarRocks/starrocks/pull/75488)
- `StringSearch::_pattern` が初期化されないまま残り、`split_debug_symbol` のログ出力が不正になっていた問題。[#75614](https://github.com/StarRocks/starrocks/pull/75614)
- 単一文字ワイルドカード `_` を使用した `LIKE` が、GIN の転置インデックスを持つ列に対して誤った結果を返していた問題。[#75551](https://github.com/StarRocks/starrocks/pull/75551)
- 共有データの主キーインデックス再構築中に、segment-iterator ベクトルの位置がずれる可能性があった問題。[#74887](https://github.com/StarRocks/starrocks/pull/74887)
- ファイルバンドルが有効な場合、孤立したバンドルセグメントが共有としてフラグ付けされなかったため、vacuum が他の tablet からまだ参照されているバンドルファイルを削除してしまい、その後の publish が「Object ... does not exist」で失敗する問題。[#75689](https://github.com/StarRocks/starrocks/pull/75689)
- `histogram()` が正でないバケット数を指定した場合にクラッシュしていた問題。現在はエラーを返すよう修正。[#75041](https://github.com/StarRocks/starrocks/pull/75041)
- flat-JSON 列が NOT NULL から nullable に変更された際に `JsonMergeIterator` で CHECK 失敗による Compaction クラッシュが発生する問題。[#75680](https://github.com/StarRocks/starrocks/pull/75680)
- join チューニングガイドが join を再構築した際に、共通の述語オペレーターが失われていた問題。[#75773](https://github.com/StarRocks/starrocks/pull/75773)
- `OptExpression` 内の不変の入力リストに起因する `ApplyTuningGuideRule` での `UnsupportedOperationException`。[#70785](https://github.com/StarRocks/starrocks/pull/70785)
- `SHOW PARTITIONS` および `partitions_meta` が、共有データテーブルにおいて物理パーティションごとの数ではなく論理パーティションのバケット数を報告していた問題。[#75734](https://github.com/StarRocks/starrocks/pull/75734)
- `NLJoinProbeOperator::pull_chunk` 内のメモリ割り当て例外により、クエリが失敗する代わりに BE がクラッシュしていた問題。[#75788](https://github.com/StarRocks/starrocks/pull/75788)
- `SHOW CREATE ROUTINE LOAD` が最初のロードプロパティ句の前に余分なカンマを出力し、出力が実行不能になっていた問題。[#75522](https://github.com/StarRocks/starrocks/pull/75522)
- CTAS（`CREATE TABLE AS SELECT`）が `ENGINE` 句を受け付けず、CTAS を Unified catalog にすることができなかった問題。[#75771](https://github.com/StarRocks/starrocks/pull/75771)
- null-safe-equal（`<=>`）join 条件に対する OR 述語が `UNION ALL` に誤って書き換えられ、誤った結果が返されていた問題。[#75038](https://github.com/StarRocks/starrocks/pull/75038)
- サブパーティションを持つテーブルに対するクエリキャッシュの正規化でクラッシュが発生する問題。[#75789](https://github.com/StarRocks/starrocks/pull/75789)
- `array_map` / `transform` が、all の非 null 入力配列が空の場合に NULL 行を欠落させていた問題。[#75141](https://github.com/StarRocks/starrocks/pull/75141)
- 長さ 0 のキャプチャグループに対して `regexp_extract_all` が無限ループに陥っていた問題。[#75798](https://github.com/StarRocks/starrocks/pull/75798)
- 名前に `.` を含むキーに対して flat-JSON サブフィールド読み取りが NULL を返していた問題。述語がプッシュダウンされた場合、行が暗黙的に失われることもあった。[#75583](https://github.com/StarRocks/starrocks/pull/75583)
- UNNEST 出力の構造体サブフィールドが、入力配列自体のアクセスグループではなく出力自体のアクセスグループによってプルーニングされ、まだ必要なサブフィールドが削除されてしまう可能性があった問題。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- FE の Iceberg マニフェストデータファイルキャッシュが不完全なファイルセットを提供する可能性があり、スキャンプランニングからデータファイルが暗黙的に欠落し、クエリ結果が過小にカウントされる問題。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- INSERT のコミット後に Iceberg テーブルのメタデータキャッシュが無効化されず、その後のクエリが最新のスナップショットを見逃す可能性があった問題。[#67230](https://github.com/StarRocks/starrocks/pull/67230)

## 4.0.12 {/* #4012 */}

リリース日：2026 年 6 月 25 日

### 動作の変更 {/* #behavior-changes-4 */}

- `isAdjustedToUTC=false`（タイムゾーン非依存）で書き込まれた Parquet ファイルから INT64 タイムスタンプを読み込む際、`SELECT FROM FILES()` および broker/stream LOAD は、値をセッションのタイムゾーンオフセットでシフトしなくなりました。このようなタイムスタンプは、Trino、Spark、Impala と一貫性を保つため、ウォールクロック値としてそのまま読み込まれるようになりました。以前は、セッションのタイムゾーンが UTC でない場合に値がずれる問題がありました。[#73674](https://github.com/StarRocks/starrocks/pull/73674)
- CTAS（`CREATE TABLE AS SELECT`）は、ソース側に明示的なユーザー指定の長さ（catalog 列参照、`CAST AS VARCHAR(N)`、または文字列リテラル）がある場合、`VARCHAR(1048576)` に広げるのではなく、宣言された `VARCHAR(N)` の長さをそのまま保持するようになりました。これにより、長さ制約を強制できる状態が維持され、DDL が dbt のスキーマ契約と整合します。マテリアライズドビューのマテリアライゼーションは、従来通り列を拡張します。[#73498](https://github.com/StarRocks/starrocks/pull/73498)
- Paimon コネクタは、スキャン分割の計算時に常にデフォルト値を使用するのではなく、セッション変数 `connector_max_split_size` を考慮するようになりました。そのため、この値を調整することで Paimon のスキャン並行性に影響を与えられるようになりました。[#71756](https://github.com/StarRocks/starrocks/pull/71756)

### 改善 {/* #improvements-5 */}

- 定数入力に対する変換を定数評価時に畳み込むことで、`base64_to_bitmap` を最適化しました。[#74684](https://github.com/StarRocks/starrocks/pull/74684)
- `ngram_search` が非定数のニードル（検索語を定数だけでなく列式として指定可能）をサポートするようになりました。[#74675](https://github.com/StarRocks/starrocks/pull/74675)
- Arrow から JSON へのコンバーターが `LARGE_LIST` 型と `FIXED_SIZE_LIST` 型をサポートするようになりました。[#73714](https://github.com/StarRocks/starrocks/pull/73714)
- 統計情報収集時にワイド文字列列を分離してメモリ負荷を軽減するオプトインオプションを追加しました。[#73258](https://github.com/StarRocks/starrocks/pull/73258)
- `information_schema.COLUMNS` が `DATETIME_PRECISION` フィールドにデータを設定するようになりました。[#74623](https://github.com/StarRocks/starrocks/pull/74623)
- 同時実行性を向上させるため、`InformationSchemaDataSource` と `FrontendServiceImpl` におけるデータベース読み取りロックをテーブル単位の集中ロックに緩和しました。[#73936](https://github.com/StarRocks/starrocks/pull/73936) [#73913](https://github.com/StarRocks/starrocks/pull/73913)
- 共有なしクラスタにおいて、データベース書き込みロックをテーブル単位の集中書き込みロックに縮小し、レプリカの行数更新をテーブルロックの範囲に限定しました。[#74523](https://github.com/StarRocks/starrocks/pull/74523) [#74521](https://github.com/StarRocks/starrocks/pull/74521)
- 競合を減らすため、ルーチンロードのブローカー RPC をジョブ単位の書き込みロックの外に移動しました。[#73591](https://github.com/StarRocks/starrocks/pull/73591)
- JDBC カタログのメタデータアクセスを高速化するため、JDBC `REMARKS` の取得を `getTable()` のホットパスから遅延させました。[#73488](https://github.com/StarRocks/starrocks/pull/73488)
- `information_schema.tables_config` クエリで `table_name` 述語をプッシュダウンするようにしました。[#73210](https://github.com/StarRocks/starrocks/pull/73210)
- `BackendLoadStatistic` において、単一メディアの BE ではレプリカ単位のスキャンをスキップするようにしました。[#73555](https://github.com/StarRocks/starrocks/pull/73555)
- 接続の固着を防ぐため、MySQL チャネルの結果送信パスに書き込みタイムアウトを追加しました。[#73646](https://github.com/StarRocks/starrocks/pull/73646)
- catalog のごみ箱サイズのゲージメトリクスを追加しました。[#74440](https://github.com/StarRocks/starrocks/pull/74440)
- バキュームのバッチサイズとリトライ回数のメトリクスを追加し、リトライストームを減らすために lake バキュームのリトライバックオフに非相関ジッターを追加しました。[#74112](https://github.com/StarRocks/starrocks/pull/74112) [#74108](https://github.com/StarRocks/starrocks/pull/74108)
- セキュリティ脆弱性（CVE）に対応するため、サードパーティの依存関係をアップグレードしました：Netty を 4.1.135.Final、Tomcat を 9.0.118、Thrift を 0.23.0 に更新。[#74668](https://github.com/StarRocks/starrocks/pull/74668) [#73797](https://github.com/StarRocks/starrocks/pull/73797) [#73625](https://github.com/StarRocks/starrocks/pull/73625)

### バグ修正 {/* #bug-fixes-5 */}

以下の問題が修正されました：

- マルチステートメントトランザクションの Stream Load が正常にコミットされているにもかかわらず、`information_schema.loads` と `SHOW STREAM LOAD` で永久に `PREPARING` と表示される問題。[#74386](https://github.com/StarRocks/starrocks/pull/74386)
- ロード時刻が BE/FE 間の thrift 境界をまたいでナイーブなウォールクロック文字列としてやり取りされていたため、セッションタイムゾーンが Asia/Shanghai と異なるクラスタで `information_schema.loads` から行が暗黙的に欠落する問題。[#73365](https://github.com/StarRocks/starrocks/pull/73365)
- 単位の不一致により、明示的トランザクションの `COMMIT` がデータベース書き込みロックを秒単位ではなく `query_timeout` ミリ秒しか待たない問題。[#73549](https://github.com/StarRocks/starrocks/pull/73549)
- `current_timestamp` / `now()` 列のデフォルト値が `ALTER TABLE ... ADD COLUMN` の後に固定リテラルとして表示され、FE の再起動や編集ログのリプレイで失われる可能性があった問題。[#73455](https://github.com/StarRocks/starrocks/pull/73455)
- `OPERATE ON SYSTEM` 権限なしで `sys.fe_memory_usage` / `sys.fe_locks` をクエリすると、明確なアクセス拒否エラーの代わりに誤解を招く RPC 失敗メッセージが返される問題。[#73567](https://github.com/StarRocks/starrocks/pull/73567)
- キーごとの自動 Hive パーティション統計リフレッシュが、パーティション数の多いテーブルで Hive Metastore に過負荷をかける可能性があった問題。[#73563](https://github.com/StarRocks/starrocks/pull/73563)
- schema change 中に GTID を読み取る際のヌルポインタの問題。[#74855](https://github.com/StarRocks/starrocks/pull/74855)
- distinct 集計をプッシュダウンした後、空の分析オペレーターがプルーニングされない問題。[#74810](https://github.com/StarRocks/starrocks/pull/74810)
- ゼロ行数がパーティション統計を破損させる可能性があった問題。[#74801](https://github.com/StarRocks/starrocks/pull/74801)
- ベクトルインデックスの書き換えが共有テーブルスキーマを汚染する可能性があった問題。[#74785](https://github.com/StarRocks/starrocks/pull/74785)
- 並列プロファイル収集時の `IllegalStateException` を、Tracer を fork 対応にすることで修正しました。[#74746](https://github.com/StarRocks/starrocks/pull/74746)
- FE 呼び出し元のタイムアウトが経過しても BE のバキュームタスクが中断されない問題。[#74694](https://github.com/StarRocks/starrocks/pull/74694)
- `ChunksPartitioner` におけるパーティションコンシューマーのエラーが伝播されずに失われる問題。[#74693](https://github.com/StarRocks/starrocks/pull/74693)
- `blockingAddTabletCtxToScheduler` におけるロックの不整合。[#74596](https://github.com/StarRocks/starrocks/pull/74596)
- `azure_adls2_oauth2_client_endpoint` 設定フィールド名のタイプミス。[#74581](https://github.com/StarRocks/starrocks/pull/74581)
- 見逃されたオペレーター状態遷移について、パイプラインオブザーバーに通知されない問題。[#74557](https://github.com/StarRocks/starrocks/pull/74557)
- 保持境界のメタデータが失われた場合に、報告されるバキュームウォーターマークが誤っていた問題。[#74429](https://github.com/StarRocks/starrocks/pull/74429)
- `updateSchemaBackendId` 中の `MaterializedIndexMeta` に対するデータ競合。[#74412](https://github.com/StarRocks/starrocks/pull/74412)
- 非主キーレプリカが永続的なバージョンホールで固着する可能性があった問題を修正し、現在は自己修復するようになりました。[#74408](https://github.com/StarRocks/starrocks/pull/74408)
- JIT コンパイルが失敗した際の `LLVMContext` の use-after-free の問題。[#74396](https://github.com/StarRocks/starrocks/pull/74396)
- `ADMIN SHOW REPLICA STATUS` のレプリカ欠落行における列の不一致。[#74393](https://github.com/StarRocks/starrocks/pull/74393)
- float と int の WHEN および結果型が混在する `CASE WHEN` に対して、無効な JIT IR が生成される問題。[#74382](https://github.com/StarRocks/starrocks/pull/74382)
- クラスタスナップショットが失敗し続けると、`CatalogRecycleBin` が固着する問題。[#74379](https://github.com/StarRocks/starrocks/pull/74379)
- 同一の明示的トランザクション内で以前に変更されたテーブルを対象とする部分更新が、明確なエラーで拒否されるようになりました。[#74344](https://github.com/StarRocks/starrocks/pull/74344)
- 不変パーティションの更新がトランザクションのコンピュートリソースを使用していませんでした。[#74316](https://github.com/StarRocks/starrocks/pull/74316)
- パーティションジョインによって発生し得る境界外エラー。[#74315](https://github.com/StarRocks/starrocks/pull/74315)
- データベースレベルの UDF が、FE フォロワーにおいてリネーム後のターゲットデータベースに復元されていませんでした。[#74313](https://github.com/StarRocks/starrocks/pull/74313)
- ルートでない複合述語が `NotPushDown` ではなく `EOF` を返していました。[#74218](https://github.com/StarRocks/starrocks/pull/74218)
- routine load の `origStmt` を永続化する際、テーブル名がバッククォートで囲まれていませんでした。[#74188](https://github.com/StarRocks/starrocks/pull/74188)
- assert-num-rows におけるアサーション名検索エラー。[#74178](https://github.com/StarRocks/starrocks/pull/74178)
- 集計処理で型が一致しない集計関数が使用されていました。[#74159](https://github.com/StarRocks/starrocks/pull/74159)
- 強制終了されたタスク実行がアーカイブされず、セッションプレフィックス付きのタスク実行のタイムアウトが尊重されていませんでした。[#74146](https://github.com/StarRocks/starrocks/pull/74146)
- `RENAME` と `SWAP`（テーブルおよびマテリアライズドビュー向け）は、同時変更による問題を回避するためにデータベースの書き込みロックを取得するようになりました。[#74100](https://github.com/StarRocks/starrocks/pull/74100)
- 主キーテーブルのマルチステートメントトランザクションで op_writes をバッチ処理する際、複合 rowset の統計情報が合算されていませんでした。[#74059](https://github.com/StarRocks/starrocks/pull/74059)
- 重複排除集計のソースが完了した際にシンクへ通知されていませんでした。[#74055](https://github.com/StarRocks/starrocks/pull/74055)
- `_statistics_` が削除された際に `pipe_file_list` が再作成されていませんでした。[#73970](https://github.com/StarRocks/starrocks/pull/73970)
- `TabletInvertedIndex.deleteTablets` のクラッシュを、空の入力をスキップする高速パスによって修正しました。[#73955](https://github.com/StarRocks/starrocks/pull/73955)
- タスク manager がタスク実行に対して不正な編集ログを書き込む可能性がありました。[#73882](https://github.com/StarRocks/starrocks/pull/73882)
- データディレクトリのロードスレッドにおける `set_thread_name` の競合状態。[#73862](https://github.com/StarRocks/starrocks/pull/73862)
- `TabletSinkSender::_send_chunk_by_node` における競合状態。[#73820](https://github.com/StarRocks/starrocks/pull/73820)
- `OlapTableSink` におけるメモリ会計の誤り。[#73807](https://github.com/StarRocks/starrocks/pull/73807)
- コネクタの読み込みバイト数の統計が誤っていました。[#73799](https://github.com/StarRocks/starrocks/pull/73799)
- `BACKUP ON (ALL FUNCTION)` / `(ALL EXTERNAL CATALOGS)` の失敗。[#73790](https://github.com/StarRocks/starrocks/pull/73790)
- all の値が null の場合、`NullableColumnUnaryFunction` が小数スケールを失っていました。[#73789](https://github.com/StarRocks/starrocks/pull/73789)
- サブライターに追加操作がない場合に発生する FlatJSON のクラッシュ。[#73730](https://github.com/StarRocks/starrocks/pull/73730)
- broker load 中に `LargeList` / `FixedSizeList` を JSON 列に変換できませんでした。[#73718](https://github.com/StarRocks/starrocks/pull/73718)
- JSON ロード中にネスト型の部分追加が失敗していました。[#73715](https://github.com/StarRocks/starrocks/pull/73715)
- パーティションが同時に削除された際に `StatisticsCalcUtils` で発生する NPE。[#73711](https://github.com/StarRocks/starrocks/pull/73711)
- `RuntimeProfileParser` において小数値のユニットカウンターが解析されていませんでした。[#73683](https://github.com/StarRocks/starrocks/pull/73683)
- ネストされたマテリアライズドビューのリフレッシュ中に発生する NPE。[#73644](https://github.com/StarRocks/starrocks/pull/73644)
- lake の `publish_log_version` においてマルチステートメントトランザクションが正しく処理されていませんでした。[#73423](https://github.com/StarRocks/starrocks/pull/73423)
- 空の `ALTER TABLE` 句が拒否されるようになり、`OPTIMIZE` のリプレイが改善されました。[#73352](https://github.com/StarRocks/starrocks/pull/73352)
- Iceberg のメタデータエントリがピン留めされた場合のディスクキャッシュのオーバーフロー。[#71651](https://github.com/StarRocks/starrocks/pull/71651)

## 4.0.11 {/* #4011 */}

リリース日：2026年6月5日

### 動作の変更 {/* #behavior-changes-5 */}

- `get_json_string` および他の `get_json_*` 関数は、`ALLOW_THROW_EXCEPTION` 配下で暗黙の VARCHAR から JSON への解析が失敗した場合、NULL ではなく JSON の解析エラーを返すようになりました。デフォルトの動作（モードが無効な場合に NULL を返す）は変更されていません。[#73199](https://github.com/StarRocks/starrocks/pull/73199)
- `pipeline_enable_large_column_checker` がデフォルトで有効になりました。[#72798](https://github.com/StarRocks/starrocks/pull/72798)

### 改善 {/* #improvements-6 */}

- lake の書き込みパスのロードスピルファイルは、各ファイル名にトランザクション ID を組み込んだフラットな単一階層のディレクトリレイアウトを使用するようになり、トランザクション ID ベースのバキュームパスによって回収されます。これにより、大量削除が書き込みのホットパスから外れ、BE のクラッシュによってリークしたスピルファイルをバキュームでクリーンアップできるようになります。[#73064](https://github.com/StarRocks/starrocks/pull/73064)
- SHOW ステートメント（`SHOW GRANTS` や `SHOW WAREHOUSES` など）が明示的なトランザクション内で許可されるようになったため、SHOW を自動的に発行する BI／JDBC クライアントがトランザクションフローを壊さなくなりました。[#72954](https://github.com/StarRocks/starrocks/pull/72954)
- Java UDAF および UDTF が STRUCT の引数と戻り値の型をサポートするようになりました。[#72911](https://github.com/StarRocks/starrocks/pull/72911)
- スカラー Java UDF が STRUCT の引数をサポートするようになりました。[#72620](https://github.com/StarRocks/starrocks/pull/72620)
- Java UDF が DATE および DATETIME タイプをサポートするようになりました。[#72337](https://github.com/StarRocks/starrocks/pull/72337)
- Java UDF がネストされた ARRAY/MAP タイプをサポートするようになりました。[#72283](https://github.com/StarRocks/starrocks/pull/72283)
- FE 設定 `deploy_serialization_min_thread_pool_size` を追加しました。[#72274](https://github.com/StarRocks/starrocks/pull/72274)
- `add_partition_value` の重複排除がヒットした場合に、冗長なパーティションキー式のビルドをスキップするようにしました。[#73156](https://github.com/StarRocks/starrocks/pull/73156)
- `PaimonMetadata#getTableVersionRange` における冗長な `latestSnapshot()` 呼び出しを回避しました。[#72892](https://github.com/StarRocks/starrocks/pull/72892)
- スカラーオペレーターの共通部分式削除において、可換な AND/OR 式の重複を排除しました。[#72823](https://github.com/StarRocks/starrocks/pull/72823)

### バグ修正 {/* #bug-fixes-6 */}

以下の問題が修正されました：

- UDAF キャッシュによって引き起こされるメモリリーク。[#74025](https://github.com/StarRocks/starrocks/pull/74025)
- 集計コンバイン関数における誤った実装。[#74169](https://github.com/StarRocks/starrocks/pull/74169)
- 共有データのコンバイン txn ログモードにおいて、パーティションごとのコーディネータ所有権がすべての送信者の open 時に再記録されず、txn ログが失われる可能性があった問題。[#73962](https://github.com/StarRocks/starrocks/pull/73962)
- カスタムの `LocationProvider` を使用する Iceberg テーブルでの読み取り失敗を、`SerializableTable` 内で `LocationProvider` を遅延初期化することで修正しました。[#73482](https://github.com/StarRocks/starrocks/pull/73482)
- `de.javakaffee` `UnmodifiableCollectionsSerializer` によって引き起こされるシリアライズ失敗を、Java 17 互換バージョンに置き換えることで修正しました。[#73458](https://github.com/StarRocks/starrocks/pull/73458)
- `HdfsFsManager` のコピーエラーメッセージに根本原因が含まれるようになりました。[#73414](https://github.com/StarRocks/starrocks/pull/73414)
- `DeltaWriter::commit()` における `SegmentFlushTask` の並行競合。[#73371](https://github.com/StarRocks/starrocks/pull/73371)
- ソートマージプロバイダーのエラーが失われることなく、フラグメントコンテキストに伝播するようになりました。[#73337](https://github.com/StarRocks/starrocks/pull/73337)
- Hive ビューに対する Ranger の行フィルター/マスキングポリシーがスキップされ、ビューまたはそのベーステーブルに対するポリシーが適用されない問題。[#73265](https://github.com/StarRocks/starrocks/pull/73265)
- セキュリティ脆弱性（CVE）に対応するため、libthrift を 0.23.0 にアップグレードしました。[#73243](https://github.com/StarRocks/starrocks/pull/73243)
- `HttpClient` のインスタンスを再利用することで修正された、FE のファイルディスクリプタリーク。[#73239](https://github.com/StarRocks/starrocks/pull/73239)
- Parquet のブローカーロードエラーに、ファイル/カラム/行のコンテキストが含まれるようになりました。[#73236](https://github.com/StarRocks/starrocks/pull/73236)
- Spark コネクタの外部スキャンにおいて、`col_name` が空の出力スロットに対するスロット検索が失敗する問題。[#73225](https://github.com/StarRocks/starrocks/pull/73225)
- グレースフル終了時における `SinkBuffer` のクラッシュ。[#73202](https://github.com/StarRocks/starrocks/pull/73202)
- クエリキャッシュとローカルシャッフル集計の競合。[#73194](https://github.com/StarRocks/starrocks/pull/73194)
- フラグメントの破棄処理をまたいだ Hive パーティション記述子の use-after-free。[#73176](https://github.com/StarRocks/starrocks/pull/73176)
- `localtime_r` を使用することで修正された、レイクバキューム処理におけるスレッドセーフティの問題。[#73088](https://github.com/StarRocks/starrocks/pull/73088)
- クエリコンテキストの破棄中に発生する `PipelineTimerTask` `doRun` とスケジュール解除の間の競合状態。[#73082](https://github.com/StarRocks/starrocks/pull/73082)
- DB ロックを緩和することで軽減された、読み取り専用のクエリエンジンパスにおけるロック競合。[#73067](https://github.com/StarRocks/starrocks/pull/73067)
- JDBC catalog 内の SQL Server テーブルを用いたマテリアライズドビューのリフレッシュ失敗。[#72962](https://github.com/StarRocks/starrocks/pull/72962)
- `JDBCScanner::_init_jdbc_scanner` における JNI ローカル参照のリーク。[#72913](https://github.com/StarRocks/starrocks/pull/72913)
- パーティション TopN が子の出力カラムを失う可能性があった問題。[#72848](https://github.com/StarRocks/starrocks/pull/72848)
- INSERT OVERWRITE の再プランニング前に `LambdaArgument.transformedOp` をクリアしなかったことによる誤ったプラン。[#72832](https://github.com/StarRocks/starrocks/pull/72832)
- 外部リソースのクリーンアップ中にコーディネータロックが保持されていた問題。[#72830](https://github.com/StarRocks/starrocks/pull/72830)
- `Locker` のロールバックが例外安全になり、ロック解除の順序が修正されました。[#72789](https://github.com/StarRocks/starrocks/pull/72789)
- `ColumnDict.merge` におけるバイト順序の誤りを修正し、符号なしバイト順序を使用するようになりました。[#72778](https://github.com/StarRocks/starrocks/pull/72778)
- 一時的な `std::string` へのフォーマット時に発生するスタックバッファオーバーフロー。[#72728](https://github.com/StarRocks/starrocks/pull/72728)
- 小さな LIMIT での集計スピルを無効にする際に、HAVING 句がチェックされるようになりました。[#72705](https://github.com/StarRocks/starrocks/pull/72705)
- runtime_filter ワーカーのドレイン時に、転送された RPC を join することで発生していたハング。[#72626](https://github.com/StarRocks/starrocks/pull/72626)
- 外部結合上のマテリアライズドビューにおける、遅延実体化スロットの NULL 許容性の誤り。[#72621](https://github.com/StarRocks/starrocks/pull/72621)
- 通常の rowset コミットを適用する際に `merge_condition` が保持されていなかった問題。[#72542](https://github.com/StarRocks/starrocks/pull/72542)
- クローン処理中の `TabletScheduler` / `TabletSchedCtx` ホットパスにおけるロック競合を、DB ロックの緩和によって軽減しました。[#72475](https://github.com/StarRocks/starrocks/pull/72475)
- `Locker` が部分的なインテンシブロックの取得をロールバックしていなかった問題。[#72423](https://github.com/StarRocks/starrocks/pull/72423)
- spillable なハッシュジョインプローブのクラッシュ。[#72397](https://github.com/StarRocks/starrocks/pull/72397)
- JOIN USING トランスフォーマーで、COALESCE の子要素が共通の型にキャストされるようになりました。[#72338](https://github.com/StarRocks/starrocks/pull/72338)
- 単一テーブルの proc ディレクトリに対して DB READ ロックが広範囲に保持されていた問題を修正し、テーブル単位のロックに緩和しました。[#72334](https://github.com/StarRocks/starrocks/pull/72334)
- マテリアライズドビューのプランコンテキストをキャッシュする際のメモリリーク。[#72300](https://github.com/StarRocks/starrocks/pull/72300)
- FSE-v2 が共有データの sorted schema change に対してスキーマを設定していませんでした。[#72235](https://github.com/StarRocks/starrocks/pull/72235)
- `ConsistencyChecker` が定期スキャン中に DB READ ロックを広範囲に保持していた問題を修正し、テーブル単位の READ ロックに緩和しました。[#72218](https://github.com/StarRocks/starrocks/pull/72218)
- `information_schema.warehouse_queries` をクエリした際に BE がクラッシュする問題。[#72019](https://github.com/StarRocks/starrocks/pull/72019)
- CRLF 形式の CSV 入力で、末尾の `\r` が閉じ enclose の前で取り除かれていませんでした。[#71866](https://github.com/StarRocks/starrocks/pull/71866)
- external catalog をクエリした際に、Paimon の主キー列が誤って非 NULL 許容としてマークされていました。[#71660](https://github.com/StarRocks/starrocks/pull/71660)
- URI が既に末尾のスラッシュで終わっている場合、JDBC URL の構築時に余分な二重スラッシュが生成され、ClickHouse のような厳格なドライバが動作しなくなる問題。[#70992](https://github.com/StarRocks/starrocks/pull/70992)

## 4.0.10 {/* #4010 */}
>>>>>>> 2d9d412 ([Doc] Add release notes for StarRocks v4.0.18 (#82266))

リリース日：2026年5月9日

### 動作の変更 {/* #behavior-changes-6 */}

- `INSERT INTO FILES` が生成するエラーメッセージ内でクラウドストレージの認証情報がマスクされるようになり、エラーログや `SHOW LOAD` の出力でシークレットが誤って露出することを防止します。[#71245](https://github.com/StarRocks/starrocks/pull/71245)
- StarRocks は、catalog 内の insert-only ACID の Hive テーブルに対するクエリを許可しなくなりました。以前は、INSERT の OVERWRITE 操作が認識されていなかったため、このようなクエリが実際に可視である行数よりも多くの行を黙って返す可能性がありました。影響を受けるテーブルは、誤った結果の代わりに明示的なエラーを返すようになりました。[#71460](https://github.com/StarRocks/starrocks/pull/71460)

### 改善項目 {/* #improvements-7 */}

- Iceberg の `PartitionData` 構築に Avro スキーマキャッシュを追加し、パーティション数の多いテーブルでのパーティションロード時に発生していた冗長な Jackson `ObjectMapper` の割り当てを削減しました。[#72215](https://github.com/StarRocks/starrocks/pull/72215)
- 呼び出しのたびにテーブル ID マップを再構築しないよう `CatalogRecycleBin.getAdjustedRecycleTimestamp` を最適化し、リサイクルビンのクリーンアップおよび tablet スケジューリングのオーバーヘッドを削減しました。[#72128](https://github.com/StarRocks/starrocks/pull/72128)
- `OlapTableSink.createLocation` は共有データモードで tablet の位置情報の検索をバッチ処理するようになり、以前はプランナーのクリティカルセクションを停滞させていた tablet ごとの StarOS RPC が不要になりました。[#72041](https://github.com/StarRocks/starrocks/pull/72041)
- Java UDAF のインスタンスはクエリごとに1回だけロードおよび初期化され、パイプラインドライバインスタンス間で再利用されるようになりました。これにより、高 `pipeline_dop` 時に発生していたドライバ準備の線形的なオーバーヘッドが解消されました。[#72038](https://github.com/StarRocks/starrocks/pull/72038)
- ローカルキャッシュがミスしたために StarOS ワーカーが `starmgr` からシャード情報を取得するフォールバック動作に入った際を追跡するため、BE メトリクス `starrocks_be_staros_shard_info_fallback_total` と `starrocks_be_staros_shard_info_fallback_failed_total` を追加しました。[#71620](https://github.com/StarRocks/starrocks/pull/71620)
- ファイルバンドルの書き込みでは、tablet ローカルのアグリゲータが優先して使用されるようになり、バンドルされた tablet メタデータパスでノードをまたいだシャード情報の検索が不要になりました。[#71613](https://github.com/StarRocks/starrocks/pull/71613)
- 監査ログのエントリに、各クエリで参照されたテーブルおよびビューが含まれるようになりました。[#71596](https://github.com/StarRocks/starrocks/pull/71596)
- `INSERT INTO FILES` の CSV エクスポートで、フィールドのクォートやエスケープを制御するための `csv.enclose` および `csv.escape` プロパティがサポートされるようになりました。[#71589](https://github.com/StarRocks/starrocks/pull/71589)
- DN パターンによる LDAP ダイレクトバインド認証を追加し、シングルテナントの LDAP 環境で管理者検索アカウントが不要になりました。[#71559](https://github.com/StarRocks/starrocks/pull/71559)
- 共有データクラスタ向けに `starrocks_fe_tablet_num` メトリクスを追加し、共有なしのメトリクスセットと一致させました。[#71444](https://github.com/StarRocks/starrocks/pull/71444)
- `star_mgr_meta_sync_interval_sec` は `ADMIN SET FRONTEND CONFIG` 経由でランタイムに変更可能になりました。新しい間隔は FE の再起動なしに次の同期サイクルで有効になります。[#71675](https://github.com/StarRocks/starrocks/pull/71675)

### バグ修正 {/* #bug-fixes-7 */}

以下の問題が修正されました：

- 共有データの combined txn log モードにおける競合状態で、INSERT をパーティションごとのコーディネータディスパッチに分配する処理により、正当な txn ログが孤立とみなされて破棄され、トランザクションが非 VISIBLE 状態のまま固まる問題。[#72237](https://github.com/StarRocks/starrocks/pull/72237)
- 共有データの combined txn log モードにおいて、`_incremental_open_node_channel` チャネルが txn ログを黙って破棄してしまう問題。従来の「sender_id == 0 が all ログを収集する」というルールが、増分チャネルには適用されていませんでした。[#71992](https://github.com/StarRocks/starrocks/pull/71992)
- プロファイルのシリアライズ中に別のスレッドがカウンタの最小値／最大値をリセットした場合、`RuntimeProfile::to_thrift()` が `std::bad_optional_access` によって BE をクラッシュさせる可能性があった問題。[#72904](https://github.com/StarRocks/starrocks/pull/72904)
- 片側が空の値を提供した場合に、flat JSON のマージ結果に不整合が生じる問題。[#72973](https://github.com/StarRocks/starrocks/pull/72973)
- ユーザーが `PROPERTIES` 内で明示的に `format-version` を指定した場合、Iceberg テーブルに対する `CREATE TABLE` が「Multiple entries with same key: format-version」で失敗する問題。[#72828](https://github.com/StarRocks/starrocks/pull/72828)
- 単一テーブルのクリティカルな処理全体にわたって DB 全体の READ ロックを保持していた `CompactionScheduler.startCompaction` のロックスコープ。これにより、同一データベース内の他のテーブルに対する同時実行の DDL がブロックされていました。DB に対する IS と対象テーブルに対する READ の組み合わせに変更しました。[#72178](https://github.com/StarRocks/starrocks/pull/72178)
- `StarMgrMetaSyncer.syncTableMetaInternal` と `syncTableColocationInfo` が外部の StarOS RPC をまたいで DB の READ/WRITE ロックを保持し、各 RPC の実行中、データベース内のすべてのテーブルに対する CREATE/DROP/ALTER/RENAME をフリーズさせていた問題。[#72108](https://github.com/StarRocks/starrocks/pull/72108)
- `StarMgrMetaSyncer.getAllPartitionShardGroupId` が all の cloud ネイティブテーブルおよび物理パーティションの全件反復処理の間、DB の READ ロックを保持していたため、大規模なカタログにおいて DB 書き込みロックを待つ FE スレッドが停滞していた問題。[#71614](https://github.com/StarRocks/starrocks/pull/71614)
- `getTableNamesViewWithLock` における冗長な DB READ ロック。基盤となる `nameToTable` は `ConcurrentHashMap` であるため、外側のロックは正確性の向上なしに競合を増やすだけでした。[#72042](https://github.com/StarRocks/starrocks/pull/72042)
- 読み取り専用の `/api/{db}/{table}/_count` REST エンドポイントにおいて、`proximateRowCount()` の計算には不要であった DB WRITE ロック。[#72053](https://github.com/StarRocks/starrocks/pull/72053)
- tablet の分割、schema change、および対応する公開処理を伴わずに `nextVersion` を進めることで予約される alter ジョブなどの操作によって生じたパーティションバージョンのギャップが原因となる、バッチ公開のデッドロック。[#71483](https://github.com/StarRocks/starrocks/pull/71483)
- キャッシュが満杯の状態でローセットメタデータの LRU キャッシュをウォームアップする際に、共有なしモードでデッドロックが発生する問題。[#71459](https://github.com/StarRocks/starrocks/pull/71459)
- コンシューマー登録と完了シグナリングの順序が不適切なため、`PipelineTimerTask` が `waitUtilFinished` のまま停止する可能性がある問題。[#72058](https://github.com/StarRocks/starrocks/pull/72058)
- `ConnectorSinkPassthroughExchanger::accept` における競合状態により、`_writer_count` でのベクターの範囲外アクセスが発生し、BE が SIGSEGV でクラッシュする問題。[#71848](https://github.com/StarRocks/starrocks/pull/71848)
- 一時的な `shared_ptr` の破棄によって引き起こされる `LoadChannel::get_load_replica_status` での use-after-free 問題。[#71843](https://github.com/StarRocks/starrocks/pull/71843)
- 非同期 RPC クロージャ処理における参照カウントのインクリメント漏れによって引き起こされる、Information Schema シンクでの use-after-free 問題。[#71513](https://github.com/StarRocks/starrocks/pull/71513)
- decimal 値の幅の処理が不適切なために発生する `reverse(DecimalV3)` での BE クラッシュ。[#71834](https://github.com/StarRocks/starrocks/pull/71834)
- `UNNEST` が生成した列の定義式に ARRAY 型が含まれており、それが後続のグローバル辞書生成と互換性がないために発生する BE クラッシュ。[#72027](https://github.com/StarRocks/starrocks/pull/72027)
- `bucket(4, region)` のような無効な変換引数の順序で Iceberg 外部テーブルを作成した際に FE で NPE が発生する問題。FE は現在、通常のアナライザーエラーを返すようになりました。[#71917](https://github.com/StarRocks/starrocks/pull/71917)
- テーブルに対する最初のクエリが統計情報を要求しない場合（たとえば `SELECT *`）に、Iceberg マニフェストデータファイルキャッシュのエントリに列統計情報が欠落する問題。[#71913](https://github.com/StarRocks/starrocks/pull/71913)
- テーブルが `bucket(col, N)` でパーティション化されている場合、`PruneHDFSScanColumnRule` がプレースホルダーのマテリアライズ列を挿入するため、Iceberg の min/max 最適化が暗黙的にスキップされる問題。[#71863](https://github.com/StarRocks/starrocks/pull/71863)
- `Table.getId()` が同一性ではなく比較されており、コネクタテーブル ID はプラン再構築のたびに変化し得るため、`AggregateJoinPushDownRule` が Iceberg ベーステーブル上のマテリアライズドビューの書き換えに失敗する問題。[#71856](https://github.com/StarRocks/starrocks/pull/71856)
- メタストアが、ファイルシステム上にすでに存在しない場所を持つパーティションをリストした場合に、INSERT OVERWRITE が Hive 動的パーティションへの処理に失敗する問題。現在ではコミット前に不足しているパーティションディレクトリが作成されるようになりました。[#71810](https://github.com/StarRocks/starrocks/pull/71810)
- Arrow が辞書型の列（配列、構造体、マップにネストされた辞書を含む）を返した場合に Parquet スキャナーで障害（`Illegal converting from arrow type(dictionary) ...`）が発生する問題。[#71855](https://github.com/StarRocks/starrocks/pull/71855)
- `ColocatedBackendSelector.Assignment` の増分バッチをまたいで以前のバッチの古いスキャン範囲が残存し、ファイルが再デプロイ・再スキャンされてしまう問題。[#71789](https://github.com/StarRocks/starrocks/pull/71789)
- Exchange のシャッフル列をプルーニングした後に `PruneShuffleColumnRule` が Join の `outputProperty` を更新せず、後続のディストリビューションが誤った結果になる問題。[#72003](https://github.com/StarRocks/starrocks/pull/72003)
- マルチステージのマテリアライズドビュー書き換えの第1段階で `PushDownJoinOnExpressionToChildProject` が無効化された際に、プロジェクトノードが欠落していることによって生じるシャッフルディストリビューションの不整合。[#71075](https://github.com/StarRocks/starrocks/pull/71075)
- 述語の正規化によって同一のスカラーサブクエリのプレースホルダーが複数回出現してしまい、`ReplaceSubqueryRewriteRule` に `Apply` の添付が重複する問題。[#71155](https://github.com/StarRocks/starrocks/pull/71155)
- `EventScheduler` における短絡処理の問題で、完了した join probe がパイプラインの完了状態への遷移を妨げる可能性がある問題。[#71740](https://github.com/StarRocks/starrocks/pull/71740)
- `aws.s3.iam_role_arn` 経由で設定された AWS assume-role が JNI スキャナー（RCFile / Avro / SequenceFile / Hudi）に適用されず、S3 403 エラーが発生する問題。[#71422](https://github.com/StarRocks/starrocks/pull/71422)
- 日付リテラルが Oracle の NLS フォーマットと一致しないために、Oracle JDBC の述語プッシュダウンが無効な SQL を生成する問題。リテラルは現在 `date '...'` として出力されるようになりました。[#71412](https://github.com/StarRocks/starrocks/pull/71412)
- 共有データモードにおいて、フォロワー FE が DDL をリーダーに転送し、FE ジャーナルのリプレイのみを待機することで StarMgr ジャーナルを見逃し、テーブル作成直後のクエリで「no queryable replica」エラーが発生する問題。[#71263](https://github.com/StarRocks/starrocks/pull/71263)
- 主キーテーブルの tablet に対する `get_tablet_stats` が、セグメントごとに `get_del_vec_in_meta()` 経由で `TabletMetadata` 全体を繰り返しリロードしてしまう問題。[#71672](https://github.com/StarRocks/starrocks/pull/71672)
- 実際のスキーマではなくプレースホルダー名が出力されるため、空の結果セットが `r` という列名を返してしまう Arrow Flight の問題。[#71534](https://github.com/StarRocks/starrocks/pull/71534)
- CLONE スレッドプールのサイズ変更時に、`parallel_clone_task_per_path` の更新にストアパス数が含まれない問題。[#71484](https://github.com/StarRocks/starrocks/pull/71484)
- リソースグループのユーザークラシファイアが、`CREATE USER` では許可されている数字で始まるユーザー名を拒否してしまう問題。クラシファイアは現在、`CREATE USER` と同じ検証ルールを使用するようになりました。[#71470](https://github.com/StarRocks/starrocks/pull/71470)
- `isRegistered()` が false の場合に `HttpServerHandler.channelInactive` が `unregisterConnection` をスキップし、早期に失敗したリクエストに対する接続マップエントリがリークする問題。[#72006](https://github.com/StarRocks/starrocks/pull/72006)
- Java UDF の JNI 呼び出し（`NewObject`、`NewArray`、`NewStringUTF` など）が例外や null の戻り値をチェックしておらず、サイレントな失敗や未定義の動作を引き起こす問題。[#71734](https://github.com/StarRocks/starrocks/pull/71734)
- `be_tablets.DATA_SIZE` が、ローセットの列データバイト数ではなく `total_disk_size`（ローセット埋め込みインデックスや lake PK tablet の永続性インデックスを含む）を報告する問題。[#70735](https://github.com/StarRocks/starrocks/pull/70735)
- 削除すべきシャードが存在しない場合でも `StarMgrMetaSyncer` が「Failed to batch drop tablets」という警告を出力してしまう問題。[#72209](https://github.com/StarRocks/starrocks/pull/72209)
- CVE-2026-42198（pgjdbc）および CVE-2026-5598（BouncyCastle）：`org.postgresql:postgresql` を 42.7.11 に、BouncyCastle を 1.84 にアップグレードしました。[#72797](https://github.com/StarRocks/starrocks/pull/72797)
- netty の CVE：netty を 4.1.133.Final にアップグレードしました。[#72905](https://github.com/StarRocks/starrocks/pull/72905)
- broker の netty / jetty / awssdk / jackson の依存関係をアップグレードすることで、broker の CVE を解消しました。[#72184](https://github.com/StarRocks/starrocks/pull/72184)
- 以前の jetty-http バージョンに存在する既知の CVE に対処するため、jetty-http を 9.4.58.v20250814 にアップグレードしました。[#71762](https://github.com/StarRocks/starrocks/pull/71762)
- jetty 9.x は EOL となっており、アップストリームでの修正も公開されていないため、ビルドのブロックを解除するために CVE-2026-2332 を一時的にマスクしました。[#71914](https://github.com/StarRocks/starrocks/pull/71914)

## 4.0.9 {/* #409 */}

リリース日：2026年4月16日

### 動作の変更 {/* #behavior-changes-7 */}

- VARBINARY 列がネスト型（ARRAY、MAP、または STRUCT）の内部に存在する場合、StarRocks は現在、MySQL の結果セット内でその値をバイナリ形式で正しくエンコードするようになりました。以前は生のバイト列がそのまま出力されており、null バイトや印字不可能な文字に対してテキストプロトコルのパースが壊れる可能性がありました。この変更は、ネスト型内の VARBINARY データを処理する下流のクライアントやツールに影響する可能性があります。[#71346](https://github.com/StarRocks/starrocks/pull/71346)
- Routine Load ジョブは現在、主キーサイズ制限を超過する行などの、リトライ不可能なエラーが発生した場合に自動的に一時停止するようになりました。以前は、そのようなエラーが FE のトランザクションステータスハンドラーによってリトライ不可能なものとして認識されていなかったため、ジョブが無限にリトライされていました。[#71161](https://github.com/StarRocks/starrocks/pull/71161)
- `SHOW CREATE TABLE` および `DESC` ステートメントで、Paimon 外部テーブルの主キー列が表示されるようになりました。[#70535](https://github.com/StarRocks/starrocks/pull/70535)
- クラウドネイティブな tablet メタデータ取得操作（`get_tablet_stats` や `get_tablet_metadatas` など）は、共有の `UPDATE_TABLET_META_INFO` プールではなく専用のスレッドプールを使用するようになりました。これにより、メタデータ取得の競合が修復やその他のタスクに影響を与えることを防ぎます。新しいスレッドプールのサイズは、新しい BE パラメータで設定可能です。[#70492](https://github.com/StarRocks/starrocks/pull/70492)

### 改善 {/* #improvements-8 */}

- MySQL プロトコルのレスポンスにおける VARBINARY 値のエンコーディング動作を制御するセッション変数を追加し、クライアント接続でのバイナリ結果エンコーディングをきめ細かく制御できるようにしました。[#71415](https://github.com/StarRocks/starrocks/pull/71415)
- クラスタスナップショットに `snapshot_meta.json` マーカーファイルを追加し、スナップショット復元前の整合性検証をサポートするようにしました。[#71209](https://github.com/StarRocks/starrocks/pull/71209)
- `WarehouseManager` 内で暗黙的に無視されていた例外に対する警告ログを追加し、サイレント障害の可観測性を向上させました。[#71215](https://github.com/StarRocks/starrocks/pull/71215)
- Iceberg メタデータテーブルクエリ向けのメトリクスを追加し、パフォーマンスの監視と診断をサポートするようにしました。[#70825](https://github.com/StarRocks/starrocks/pull/70825)
- `regexp_replace()` 関数が FE のクエリプランニング中に定数畳み込みをサポートするようになり、定数文字列引数を持つクエリのプランニングオーバーヘッドが削減されました。[#70804](https://github.com/StarRocks/starrocks/pull/70804)
- Iceberg のタイムトラベルクエリ向けにカテゴリ分けされたメトリクスを追加し、監視とパフォーマンス分析を改善しました。[#70788](https://github.com/StarRocks/starrocks/pull/70788)
- 更新 Compaction が一時停止した際のログ出力を追加し、Compaction のライフサイクルの可視性を向上させました。[#70538](https://github.com/StarRocks/starrocks/pull/70538)
- `SHOW COLUMNS` が PostgreSQL 外部テーブルの列コメントを返すようになりました。[#70520](https://github.com/StarRocks/starrocks/pull/70520)
- クエリが例外に遭遇した際にクエリ実行プランをダンプする機能を追加し、実行時障害の診断性を向上させました。[#70387](https://github.com/StarRocks/starrocks/pull/70387)
- DDL 操作中の tablet 削除がバッチ化されるようになり、tablet メタデータに対する書き込みロックの競合が軽減されました。[#70052](https://github.com/StarRocks/starrocks/pull/70052)
- エラー状態で停止し、通常の手段では削除できなくなった同期マテリアライズドビューに対する Force Drop 復旧メカニズムを追加しました。[#70029](https://github.com/StarRocks/starrocks/pull/70029)

### バグ修正 {/* #bug-fixes-8 */}

以下の問題を修正しました：

- プロファイルの `START_TIME` と `END_TIME` がセッションのタイムゾーンで表示されない問題。[#71429](https://github.com/StarRocks/starrocks/pull/71429)
- CASE-WHEN/IF 式を処理する際に `PushDownAggregateRewriter` で発生する共有オブジェクトの変更バグで、誤ったクエリ結果を引き起こす可能性がありました。[#71309](https://github.com/StarRocks/starrocks/pull/71309)
- スレッド作成が失敗した際に `ThreadPool::do_submit` でトリガーされる use-after-free バグ。[#71276](https://github.com/StarRocks/starrocks/pull/71276)
- `information_schema.tables` が等価述語内の特殊文字を適切にエスケープせず、誤った結果を引き起こす問題。[#71273](https://github.com/StarRocks/starrocks/pull/71273)
- マテリアライズドビューが非アクティブになった後もスケジューラが動作し続ける問題。[#71265](https://github.com/StarRocks/starrocks/pull/71265)
- 並行する ALTER ジョブ間で `UpdateTabletSchemaTask` のタスクシグネチャが衝突し、スキーマ更新タスクがスキップされる可能性があった問題を修正しました。[#71242](https://github.com/StarRocks/starrocks/pull/71242)
- MCV（Most Common Values）エントリのみを含むヒストグラムで行数推定が NaN 値を生成する問題。[#71241](https://github.com/StarRocks/starrocks/pull/71241)
- AWS SDK 統合における AWS S3 Transfer Manager への依存関係の欠落。[#71230](https://github.com/StarRocks/starrocks/pull/71230)
- `TaskManager` スケジューラのコールバックが現在のノードが Leader であるかを確認しておらず、Follower ノードでタスクが重複実行される可能性があった問題。[#71156](https://github.com/StarRocks/starrocks/pull/71156)
- Leader に転送されたリクエストの完了後に `ConnectContext` 情報がクリアされない、スレッドローカルコンテキストの汚染問題。[#71141](https://github.com/StarRocks/starrocks/pull/71141)
- ショートサーキットのポイントルックアップでパーティション述語が欠落し、誤ったクエリ結果を引き起こす問題。[#71124](https://github.com/StarRocks/starrocks/pull/71124)
- Stream Load または Broker Load 時に生成列を解析する際、生成列の式が参照する列がロードスキーマに存在しない場合に発生する NullPointerException。[#71116](https://github.com/StarRocks/starrocks/pull/71116)
- 並列セグメントおよび rowset ロードのエラー処理パスにおける use-after-free バグ。[#71083](https://github.com/StarRocks/starrocks/pull/71083)
- 同一のパブリッシュバッチ内で Compaction の前に書き込み操作が実行された場合、delvec の孤立エントリが残る問題。[#71049](https://github.com/StarRocks/starrocks/pull/71049)
- クエリの進捗を内部的に確認する際、HTTP ループバック経由のクエリが `current_queries` の結果に表示される問題。[#71032](https://github.com/StarRocks/starrocks/pull/71032)
- CVE-2026-33870 および CVE-2026-33871。[#71017](https://github.com/StarRocks/starrocks/pull/71017)
- `SharedDataStorageVolumeMgr` における読み取りロックのリーク。[#70987](https://github.com/StarRocks/starrocks/pull/70987)
- `locate()` 関数の入力列と結果列が BinaryColumns 内で同じ NullColumn 参照を共有し、誤った結果を引き起こす問題。[#70957](https://github.com/StarRocks/starrocks/pull/70957)
- share-nothing モードでの ALTER 操作中に、安全な tablet 削除チェックが誤って適用される問題。[#70934](https://github.com/StarRocks/starrocks/pull/70934)
- `_all_global_rf_ready_or_timeout` における競合状態により、グローバルランタイムフィルターが正しく適用されない可能性があった問題。[#70920](https://github.com/StarRocks/starrocks/pull/70920)
- `ACCUMULATED` メトリクスマクロにおける int32 オーバーフローで、メトリクス値が静かにオーバーフローする問題。[#70889](https://github.com/StarRocks/starrocks/pull/70889)
- 辞書エンコードされたマージ GROUP BY クエリにおける誤った集計結果。[#70866](https://github.com/StarRocks/starrocks/pull/70866)
- CVE-2025-54920。[#70862](https://github.com/StarRocks/starrocks/pull/70862)
- `set_finishing` 時のハッシュテーブルの状態処理が誤っていたことに起因する、集計スピルにおける潜在的なデータ損失の問題。[#70851](https://github.com/StarRocks/starrocks/pull/70851)
- `proxy_pass_request_body` が無効な場合に `content-length` ヘッダーがリセットされない問題。[#70821](https://github.com/StarRocks/starrocks/pull/70821)
- ロード操作のスプリルディレクトリが `DeltaWriter::close()` 時ではなくオブジェクトデストラクタでクリーンアップされており、スピルデータが早期に削除される可能性があった問題。[#70778](https://github.com/StarRocks/starrocks/pull/70778)
- `FILES()` からの `INSERT INTO ... BY NAME` が、部分的なカラムセットのスキーマを正しくプッシュダウンしていなかった問題。[#70774](https://github.com/StarRocks/starrocks/pull/70774)
- コネクタのスキャンノードがクエリ再試行時にスキャン範囲のソースをリセットせず、再試行時に誤った結果を引き起こしていた問題。[#70762](https://github.com/StarRocks/starrocks/pull/70762)
- A→B→A の形式でのディスク再マイグレーション中に発生する GC レースにより、主キーモデルの tablet で rowset メタデータが失われる可能性があった問題。[#70727](https://github.com/StarRocks/starrocks/pull/70727)
- クエリスコープのウェアハウスヒントが `ConnectContext` で `ComputeResource` オブジェクトをリークし、同じ接続上の後続クエリに影響を及ぼす可能性があった問題。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- `MySqlScanNode` と `JDBCScanNode` 内の冗長な結合条件が、`VectorizedInPredicate` タイプの不一致に関連する BE エラーを引き起こしていた問題。[#70694](https://github.com/StarRocks/starrocks/pull/70694)
- Ubuntu ランタイム環境において `libssl-dev` への依存が欠落していた問題。[#70688](https://github.com/StarRocks/starrocks/pull/70688)
- 読み取り時に Iceberg のマニフェストキャッシュの完全性が検証されておらず、キャッシュが部分的にしか格納されていない場合に誤ったスキャン結果が生じていた問題。[#70675](https://github.com/StarRocks/starrocks/pull/70675)
- `_tablet_multi_get_rpc` 内のクロージャ参照が重複しており、use-after-free を引き起こす可能性があった問題。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- Iceberg の `ManifestReader` において、マニフェストキャッシュの書き込みが部分的になり、不完全なキャッシュエントリと誤ったスキャン動作を引き起こす可能性があった問題。[#70652](https://github.com/StarRocks/starrocks/pull/70652)
- null リテラル要素を含む配列を処理する際に `array_map()` でクラッシュが発生していた問題。[#70629](https://github.com/StarRocks/starrocks/pull/70629)
- 大きな入力を処理する際に `to_base64()` 関数でスタックオーバーフローが発生していた問題。[#70623](https://github.com/StarRocks/starrocks/pull/70623)
- `FILES()` からの `INSERT INTO ... BY NAME` が、名前ベースのマッピングではなく位置ベースのカラムマッピングを使用しており、データが誤ったカラムに書き込まれていた問題。[#70622](https://github.com/StarRocks/starrocks/pull/70622)
- `FILES()` から推論されたスキーマに `NOT NULL` 制約が誤ってプッシュダウンされ、NULL 許容カラムに対するロードが失敗していた問題。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- 正確な外部マテリアライズドビューのリフレッシュが、Iceberg 類似のコネクタに対して正しくフォールバックしていなかった問題。[#70589](https://github.com/StarRocks/starrocks/pull/70589)
- 部分的な tablet スキーマを構築する際の `num_short_key_columns` の不一致により、データ読み取りエラーが発生する可能性があった問題。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- `MaskMergeIterator` において子イテレータが尽きた場合に BE がクラッシュしていた問題。[#70539](https://github.com/StarRocks/starrocks/pull/70539)
- マテリアライズドビューのリフレッシュジョブが、対応する Iceberg スナップショットが失効しているパーティションを繰り返しリフレッシュしていた問題。[#70523](https://github.com/StarRocks/starrocks/pull/70523)
- starlet の設定パラメータを設定できなかった問題。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- ロックフリーのマテリアライズドビュー書き換えパスが誤ってライブメタデータにフォールバックし、一貫性のない書き換え動作を引き起こしていた問題。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- `JoinHashTable::merge_ht` において、式ベースのジョインキーカラムに対してダミー行がスキップされておらず、誤ったジョイン結果を引き起こしていた問題。[#70465](https://github.com/StarRocks/starrocks/pull/70465)
- `InformationFunction` 内の等価比較が誤っており、特定のクエリで誤った結果を生成する可能性があった問題。[#70464](https://github.com/StarRocks/starrocks/pull/70464)
- `__iceberg_transform_bucket` 内部関数におけるカラムタイプの不一致。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- Iceberg のスナップショットタイムスタンプが単調増加でない場合に、Iceberg マテリアライズドビューのリフレッシュが失敗していた問題。[#70382](https://github.com/StarRocks/starrocks/pull/70382)
- ユーザー認証情報が監査ログおよび SQL のマスキング出力に露出していた問題。[#70360](https://github.com/StarRocks/starrocks/pull/70360)
- 物理分割が有効な状態で空の tablet をスキャンした際に CN がクラッシュしていた問題。[#70281](https://github.com/StarRocks/starrocks/pull/70281)
- クエリ最適化中に冗長な CAST が削除された後、VARCHAR カラムの長さが保持されていなかった問題。[#70269](https://github.com/StarRocks/starrocks/pull/70269)
- brpc 接続の再試行ロジックがラップされた `NoSuchElementException` を正しく処理しておらず、再試行後に接続失敗を引き起こしていた問題。[#70203](https://github.com/StarRocks/starrocks/pull/70203)
- 統計情報推定時に外部結合カラムの null 割合が保持されず、最適でないクエリプランにつながっていた問題。[#70144](https://github.com/StarRocks/starrocks/pull/70144)
- ポーラースレッド上で実行されるコネクタシンク操作におけるメモリトラッカーのリーク。[#70121](https://github.com/StarRocks/starrocks/pull/70121)

## 4.0.8 {/* #408 */}

リリース日：2026年3月25日

### 動作の変更 {/* #behavior-changes-8 */}

- `sql_mode` の処理を改善：`DIVISION_BY_ZERO` または `FAIL_PARSE_DATE` モードが設定されている場合、`str_to_date`/`str2date` におけるゼロ除算および日付解析の失敗は、サイレントに無視されるのではなく、エラーを返すようになりました。[#70004](https://github.com/StarRocks/starrocks/pull/70004)
- `sql_mode` が `FORBID_INVALID_DATE` に設定されている場合、`INSERT VALUES` 句内の無効な日付がバイパスされるのではなく、正しく拒否されるようになりました。[#69803](https://github.com/StarRocks/starrocks/pull/69803)
- 式パーティションの生成列は、`DESC` および `SHOW CREATE TABLE` の出力から非表示になりました。[#69793](https://github.com/StarRocks/starrocks/pull/69793)
- クライアント ID が監査ログに含まれなくなりました。[#69383](https://github.com/StarRocks/starrocks/pull/69383)

### 改善 {/* #improvements-9 */}

- ローカル交換バッファサイズを `dop * local_exchange_buffer_mem_limit_per_driver` に制限するための設定項目 `local_exchange_buffer_mem_limit_per_driver` を追加しました。[#70393](https://github.com/StarRocks/starrocks/pull/70393)
- `check_missing_files` において、バージョンをまたいでファイル存在確認の結果をキャッシュし、冗長なストレージ I/O を削減しました。[#70364](https://github.com/StarRocks/starrocks/pull/70364)
- `desc_hint_split_range` が 0 以下に設定されている場合に、降順 TopN ランタイムフィルターの分割と逆方向スキャン範囲を無効化できるようにしました。[#70307](https://github.com/StarRocks/starrocks/pull/70307)
- Trino ダイアレクトの `INSERT` ステートメントにおいて `EXPLAIN` と `EXPLAIN ANALYZE` のサポートを追加しました。[#70174](https://github.com/StarRocks/starrocks/pull/70174)
- position delete が存在する場合の Iceberg 読み取りパフォーマンスを最適化しました。[#69717](https://github.com/StarRocks/starrocks/pull/69717)
- マテリアライズドビューの選択精度を向上させるため、分散キーに基づくマテリアライズドビューのベストセレクター戦略を最適化しました。[#69679](https://github.com/StarRocks/starrocks/pull/69679)

### バグ修正 {/* #bug-fixes-9 */}

以下の問題が修正されました：

- サポートされていない cast 操作に対して JDBC MySQL のプッシュダウンが失敗する問題。[#70415](https://github.com/StarRocks/starrocks/pull/70415)
- マテリアライズドビューのリフレッシュ時に型の不一致が発生する問題。マテリアライズドビューのリフレッシュ時にパーティション型を強制するための `mv_refresh_force_partition_type` 設定を追加しました。[#70381](https://github.com/StarRocks/starrocks/pull/70381)
- バックアップからの復元時に `dataVersion` が正しく設定されない問題。[#70373](https://github.com/StarRocks/starrocks/pull/70373)
- マテリアライズドビューのリフレッシュタスクでパーティション名が重複する問題。[#70354](https://github.com/StarRocks/starrocks/pull/70354)
- プレースホルダー引数ではなく文字列連結を使用したことによる、SLF4J パラメータ化ログの不正な出力。[#70330](https://github.com/StarRocks/starrocks/pull/70330)
- Hive テーブル作成時にコメントが設定されない問題。[#70318](https://github.com/StarRocks/starrocks/pull/70318)
- `FileSystemExpirationChecker` が低速な HDFS のクローズ操作でブロックされる問題。[#70311](https://github.com/StarRocks/starrocks/pull/70311)
- `OlapTableSink` において、異なるパーティション間で分散列の検証が適用されない問題。[#70310](https://github.com/StarRocks/starrocks/pull/70310)
- double 型の加算がオーバーフローした際に、エラーではなく INF を生成する定数畳み込みの問題。[#70309](https://github.com/StarRocks/starrocks/pull/70309)
- Iceberg テーブル作成時のタイプミスにより、フィールド `comment` の代わりに `common` が使用される問題。[#70267](https://github.com/StarRocks/starrocks/pull/70267)
- 一部のシナリオで root ユーザーが all の Ranger 権限チェックをバイパスできない問題。[#70254](https://github.com/StarRocks/starrocks/pull/70254)
- データ取り込み中に `query_pool` のメモリトラッカーが負の値になる問題。[#70228](https://github.com/StarRocks/starrocks/pull/70228)
- `OutOfMemoryException` により `AuditEventProcessor` スレッドが終了する問題。[#70206](https://github.com/StarRocks/starrocks/pull/70206)
- `SplitTopNRule` がパーティションプルーニングを正しく適用しない問題。[#70154](https://github.com/StarRocks/starrocks/pull/70154)
- schema change の publish 中に `cal_new_base_version` で範囲外アクセスが発生する問題。[#70132](https://github.com/StarRocks/starrocks/pull/70132)
- マテリアライズドビューの書き換えにおいて、ベーステーブルから削除されたパーティションが無視される問題。[#70130](https://github.com/StarRocks/starrocks/pull/70130)
- 境界比較における型の不一致によって予期しないパーティション述語プルーニングが発生する問題。[#70097](https://github.com/StarRocks/starrocks/pull/70097)
- BE ランタイムにおいて `str_to_date` がマイクロ秒精度を失う問題。[#70068](https://github.com/StarRocks/starrocks/pull/70068)
- `set_callback_function` でジョインのスピル処理がクラッシュする問題。[#70030](https://github.com/StarRocks/starrocks/pull/70030)
- `gcs-connector` をバージョン 3.0.13 にアップグレードした後、Broker Load の GCS 認証が失敗する問題。[#70012](https://github.com/StarRocks/starrocks/pull/70012)
- bthread コンテキストから呼び出された際に `DeltaWriter::close()` で DCHECK が失敗する問題。[#69960](https://github.com/StarRocks/starrocks/pull/69960)
- `AsyncDeltaWriter` のクローズ／終了ライフサイクルにおける use-after-free の競合状態。[#69940](https://github.com/StarRocks/starrocks/pull/69940)
- 書き込みトランザクションの編集ログエントリが欠落する競合状態の問題。[#69899](https://github.com/StarRocks/starrocks/pull/69899)
- 既知の CVE 脆弱性。[#69863](https://github.com/StarRocks/starrocks/pull/69863)
- `changeCatalogDb` において Follower FE がジャーナルのリプレイを待機しない問題。[#69834](https://github.com/StarRocks/starrocks/pull/69834)
- バックスラッシュのエスケープシーケンスを含む場合の `LIKE` パターンマッチングの不具合。[#69775](https://github.com/StarRocks/starrocks/pull/69775)
- パーティション列の名前変更後に式解析が失敗する問題。[#69771](https://github.com/StarRocks/starrocks/pull/69771)
- `AsyncDeltaWriter::close` における use-after-free クラッシュ。[#69770](https://github.com/StarRocks/starrocks/pull/69770)
- ローカルパーティション TopN 実行時のクラッシュ。[#69752](https://github.com/StarRocks/starrocks/pull/69752)
- `Partition.hasStorageData` に起因する `PartitionColumnMinMaxRewriteRule` の不正な動作。[#69751](https://github.com/StarRocks/starrocks/pull/69751)
- ファイルシンクの出力ファイル名における CSV 圧縮サフィックスの重複。[#69749](https://github.com/StarRocks/starrocks/pull/69749)
- `lake_capture_tablet_and_rowsets` が実験的な設定フラグの背後に制限されていない問題。[#69748](https://github.com/StarRocks/starrocks/pull/69748)
- シャドウパーティションにおけるパーティションの最小値プルーニングが不正確な問題。[#69641](https://github.com/StarRocks/starrocks/pull/69641)
- メソッドパラメータがジェネリック型を使用している場合に Java UDTF/UDAF がクラッシュする問題。[#69197](https://github.com/StarRocks/starrocks/pull/69197)
- クエリプランニング後にクエリ単位のメタデータが解放されず、同時クエリ実行時に FE の OOM が発生する。[#68444](https://github.com/StarRocks/starrocks/pull/68444)
- クエリスコープのウェアハウスヒントが `ComputeResource` において `ConnectContext` にリークする。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- ロックフリーのマテリアライズドビュー書き換えが、誤って最新のメタデータにフォールバックする。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- `_tablet_multi_get_rpc` でクロージャ参照が重複している。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- `ReplaceColumnRefRewriter` における無限再帰。[#66974](https://github.com/StarRocks/starrocks/pull/66974)
- `NOT NULL` 制約が `FILES()` テーブル関数のスキーマに誤ってプッシュダウンされる。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- 部分 tablet スキーマにおける `num_short_key_columns` の不一致。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- 共有データクラスタにおける `COLUMN_UPSERT_MODE` のチェックサムエラー。[#65320](https://github.com/StarRocks/starrocks/pull/65320)
- `__iceberg_transform_bucket` の列タイプの不一致。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- Starlet の設定項目が有効にならない。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- 部分更新で列モードから行モードに切り替える際に、DCG データが正しく読み込まれない。[#61529](https://github.com/StarRocks/starrocks/pull/61529)

## 4.0.7 {/* #407 */}

リリース日：2026年3月12日

### 動作の変更 {/* #behavior-change */}

- Iceberg ビューに基づくマテリアライズドビューの作成を禁止した。[#69471](https://github.com/StarRocks/starrocks/pull/69471)
- マルチステートメント Stream Load トランザクションの動作における不整合を修正した。[#68542](https://github.com/StarRocks/starrocks/pull/68542)

### 改善 {/* #improvements-10 */}

- Publish フェーズにおける `LakePersistentIndex` の詳細なトレースカウンターを追加した。[#69640](https://github.com/StarRocks/starrocks/pull/69640)
- `LakePersistentIndex` において、再構築される行数がしきい値を超えた場合に早期フラッシュをトリガーするようにした。[#69698](https://github.com/StarRocks/starrocks/pull/69698)
- `meta_tool` に `dump_lake_persistent_index_sst` 操作を追加した。[#69682](https://github.com/StarRocks/starrocks/pull/69682)
- `REPAIR TABLE` の機能と `SHOW TABLET` のステータス表示を改善した。[#69656](https://github.com/StarRocks/starrocks/pull/69656)
- cloud 内部テーブルに対して `ADMIN SHOW TABLET STATUS` をサポートした。[#69616](https://github.com/StarRocks/starrocks/pull/69616)
- `hadoop-client` を 3.4.2 から 3.4.3 にアップグレードした。[#69503](https://github.com/StarRocks/starrocks/pull/69503)
- デシリアライズの不一致が発生した場合のクラッシュを防止した。[#69481](https://github.com/StarRocks/starrocks/pull/69481)
- `information_schema.loads` をクエリする際に、述語を FE にプッシュダウンするようにした。[#69472](https://github.com/StarRocks/starrocks/pull/69472)
- マテリアライズドビューのリフレッシュ TaskRun で表示される SQL を最適化した。[#69437](https://github.com/StarRocks/starrocks/pull/69437)
- vended credentials が有効な場合に `CachingIcebergCatalog` でのキャッシュをバイパスするようにした。[#69434](https://github.com/StarRocks/starrocks/pull/69434)
- ロック競合を減らすため、`canTxnFinished` でタイムアウト付きの `tryLock` を使用するようにした。[#69427](https://github.com/StarRocks/starrocks/pull/69427)
- グローバルな読み取り専用変数 `@@run_mode` を追加した。[#69247](https://github.com/StarRocks/starrocks/pull/69247)
- `DeltaLakeMetastore` において、キャッシュエントリの重みを推定するために Estimator を使用するようにした。[#69244](https://github.com/StarRocks/starrocks/pull/69244)
- AWS Glue の `GetDatabases` API に対するリソース共有タイプのサポートを追加した。[#69056](https://github.com/StarRocks/starrocks/pull/69056)
- `convert_tz` を含むスカラーサブクエリから範囲述語を抽出するようにした。[#69055](https://github.com/StarRocks/starrocks/pull/69055)
- ByteBuffer Estimator を追加した。[#69042](https://github.com/StarRocks/starrocks/pull/69042)
- 共有データクラスタにおける Lake DeltaWriter の高速キャンセルをサポートした。[#68877](https://github.com/StarRocks/starrocks/pull/68877)
- ランダム分散テーブルに物理パーティションを追加するインターフェースをサポートした。[#68503](https://github.com/StarRocks/starrocks/pull/68503)
- SQL トランザクションをセッション変数 `enable_sql_transaction`（デフォルト：true）で制御するようにした。[#63535](https://github.com/StarRocks/starrocks/pull/63535)
- 外部テーブルをクエリする際のパーティションスキャン数の上限を追加した。[#68480](https://github.com/StarRocks/starrocks/pull/68480)

### バグ修正 {/* #bug-fixes-10 */}

以下の問題を修正しました：

- リソースがビジー状態のときにメトリクス `g_publish_version_failed_tasks` の値が不正になる問題。[#69526](https://github.com/StarRocks/starrocks/pull/69526)
- スナップショットの有効期限が切れている場合に `IcebergCatalog.getPartitionLastUpdatedTime` で発生する NPE。[#68925](https://github.com/StarRocks/starrocks/pull/68925)
- bthread コンテキストから呼び出された際に `DeltaWriter::close()` で発生する DCHECK 失敗。[#70057](https://github.com/StarRocks/starrocks/pull/70057)
- 複数の use-after-free 問題。[#69968](https://github.com/StarRocks/starrocks/pull/69968)
- AsyncDeltaWriter のクローズ/完了のライフサイクルにおける use-after-free レース。[#69961](https://github.com/StarRocks/starrocks/pull/69961)
- PK SST テーブルの破損キャッシュがクリアされない問題。[#69693](https://github.com/StarRocks/starrocks/pull/69693)
- `AsyncFlushOutputStream` の use-after-free 問題。[#69688](https://github.com/StarRocks/starrocks/pull/69688)
- `disableRecoverPartitionWithSameName` における保持クロックのリセット問題と不完全なスキャン。[#69677](https://github.com/StarRocks/starrocks/pull/69677)
- デシリアライズ後の `StreamLoadMultiStmtTask.cancelAfterRestart` で発生する NPE。[#69662](https://github.com/StarRocks/starrocks/pull/69662)
- `SchemaBeTabletsScanner` のロジックの誤りによって生じる不要な RPC とメタデータクエリ。[#69645](https://github.com/StarRocks/starrocks/pull/69645)
- グレースフル終了によって、異なるトランザクションが同じバージョンを publish してしまう問題。[#69639](https://github.com/StarRocks/starrocks/pull/69639)
- Primary Key Index に、すでに Compaction された rowset を指す古いエントリが含まれている場合に `TabletUpdates::get_column_values` が SIGSEGV でクラッシュする問題。[#69617](https://github.com/StarRocks/starrocks/pull/69617)
- `KILL ANALYZE` が `ANALYZE TABLE` タスクの停止に失敗する問題。[#69592](https://github.com/StarRocks/starrocks/pull/69592)
- RowGroupWriter の all 例外がキャッチされないことによる予期しない動作。[#69568](https://github.com/StarRocks/starrocks/pull/69568)
- マテリアライズドビューの warehouse を変更した後の TaskRun warehouse 表示の問題。[#69567](https://github.com/StarRocks/starrocks/pull/69567)
- 集計テーブルおよびユニークキーテーブルで schema change を実行した後、ソートキーに新たに追加されたキー列が含まれない問題。[#69529](https://github.com/StarRocks/starrocks/pull/69529)
- `isInternalCancelError` が `equals` を使用することに起因する問題。[#69523](https://github.com/StarRocks/starrocks/pull/69523)
- `ALTER MATERIALIZED VIEW` 後に発生する TaskManager のスケジューリングバグ。[#69504](https://github.com/StarRocks/starrocks/pull/69504)
- `ParquetFileWriter::close` の all 例外がキャッチされないことにより、パイプラインがブロックまたはクラッシュする問題。[#69492](https://github.com/StarRocks/starrocks/pull/69492)
- パーティション化されたテーブルに対するマテリアライズドビューの強制リフレッシュのバグ。[#69488](https://github.com/StarRocks/starrocks/pull/69488)
- 一部の writer がデータのフラッシュに失敗した際に誤ったステータスが返される問題。[#69473](https://github.com/StarRocks/starrocks/pull/69473)
- Primary Key の tablet がゴミ箱に移動された際に rowset ファイルが削除される問題。[#69438](https://github.com/StarRocks/starrocks/pull/69438)
- 自動パーティションの範囲が既存のマージ済みパーティションに囲まれている場合の INSERT の失敗。[#69429](https://github.com/StarRocks/starrocks/pull/69429)
- FE の leader と follower 間でのマテリアライズドビューの tablet メタデータの不整合。[#69428](https://github.com/StarRocks/starrocks/pull/69428)
- function フィールドに関連する並行性バグ。[#69315](https://github.com/StarRocks/starrocks/pull/69315)
- `computeMinActiveTxnId` において rollup handler のアクティブなトランザクション ID が考慮されていないことによるデータの早期削除。[#69285](https://github.com/StarRocks/starrocks/pull/69285)
- 並行する SWAP の後に名前ベースのテーブル検索によって `addPartitions` でロックリークが発生する問題。[#69284](https://github.com/StarRocks/starrocks/pull/69284)
- `DROP FUNCTION IF EXISTS` が `ifExists` フラグを無視する問題。[#69216](https://github.com/StarRocks/starrocks/pull/69216)
- TypeParser 内で `CAST(... AS SIGNED)` の場合、StarRocks と MySQL 互換構文との間で動作が一致しない問題。[#69181](https://github.com/StarRocks/starrocks/pull/69181)
- クエリテーブルのコピーにおける大文字小文字を区別しないパーティション検索の問題。[#69173](https://github.com/StarRocks/starrocks/pull/69173)
- MIN/MAX の統計書き換えが失敗した場合に集計関数が欠落する問題。[#69149](https://github.com/StarRocks/starrocks/pull/69149)
- CVE-2025-67721。[#69138](https://github.com/StarRocks/starrocks/pull/69138)
- 同期マテリアライズドビューにおけるすべて NULL 値の処理バグ。[#69136](https://github.com/StarRocks/starrocks/pull/69136)
- 共有可変状態によって、マテリアライズドビューの書き換えでプロジェクションが失われる問題。[#69063](https://github.com/StarRocks/starrocks/pull/69063)
- Iceberg キャッシュの Weigher の推定が不正確な問題。[#69058](https://github.com/StarRocks/starrocks/pull/69058)
- 定数のサブクエリに関する `FULL OUTER JOIN USING` の問題。[#69028](https://github.com/StarRocks/starrocks/pull/69028)
- 重複した定数に対する `DISTINCT ORDER BY` のエイリアス解決の問題。[#69014](https://github.com/StarRocks/starrocks/pull/69014)
- リロード時にマテリアライズドビューが external catalog にアクセスする際の問題。[#68926](https://github.com/StarRocks/starrocks/pull/68926)
- Iceberg の `getPartitions` で発生する NPE。[#68907](https://github.com/StarRocks/starrocks/pull/68907)
- コンテナが Azure ABFS/WASB FileSystem のキャッシュキーに適切に含まれていなかった問題。[#68901](https://github.com/StarRocks/starrocks/pull/68901)
- 共有データクラスタで `CHAR` 列の長さを変更した後にクエリ結果が誤りになる問題。[#68808](https://github.com/StarRocks/starrocks/pull/68808)
- LDAP 認証におけるユーザー名の大文字・小文字を区別しない問題。[#67966](https://github.com/StarRocks/starrocks/pull/67966)
- テーブルに `storage_cooldown_ttl` を追加した後、パーティションを作成できない問題。[#60290](https://github.com/StarRocks/starrocks/pull/60290)

## 4.0.6 {/* #406 */}

リリース日：2026 年 2 月 14 日

### 改善項目 {/* #improvements-11 */}

- Iceberg テーブル作成時に、括弧を使った Partition Transforms をサポート（例：`PARTITION BY (bucket(k1, 3))`）。[#68945](https://github.com/StarRocks/starrocks/pull/68945)
- Iceberg テーブルのパーティション列が列リストの末尾に配置されなければならないという制限を撤廃し、任意の位置に定義できるようにしました。[#68340](https://github.com/StarRocks/starrocks/pull/68340)
- Iceberg テーブルシンクにホストレベルのソートを導入し、システム変数 `connector_sink_sort_scope`（デフォルト：FILE）で制御することで、データレイアウトを最適化し、読み取りパフォーマンスを向上させました。[#68121](https://github.com/StarRocks/starrocks/pull/68121)
- Iceberg のパーティション変換関数（例：`bucket`、`truncate`）で引数の数が正しくない場合のエラーメッセージを改善しました。[#68349](https://github.com/StarRocks/starrocks/pull/68349)
- Iceberg テーブルにおける異なるファイルフォーマット（ORC/Parquet）と圧縮コーデックのサポートを改善するため、テーブルプロパティの処理をリファクタリングしました。[#68588](https://github.com/StarRocks/starrocks/pull/68588)
- きめ細かい制御を可能にするため、テーブルレベルのクエリタイムアウト設定 `table_query_timeout` を追加しました（優先順位：セッション `>` テーブル `>` クラスタ）。[#67547](https://github.com/StarRocks/starrocks/pull/67547)
- 自動スナップショットのステータスとスケジュールを確認するための `ADMIN SHOW AUTOMATED CLUSTER SNAPSHOT` ステートメントをサポートしました。[#68455](https://github.com/StarRocks/starrocks/pull/68455)
- `SHOW CREATE VIEW` において、ユーザー定義のオリジナルの SQL をコメント付きで表示できるようにサポートしました。[#68040](https://github.com/StarRocks/starrocks/pull/68040)
- 観測性を向上させるため、Merge Commit が有効化された Stream Load タスクを `information_schema.loads` に公開しました。[#67879](https://github.com/StarRocks/starrocks/pull/67879)
- FE メモリ推定ユーティリティ API `/api/memory_usage` を導入しました。[#68287](https://github.com/StarRocks/starrocks/pull/68287)
- パーティションのリサイクル中に `CatalogRecycleBin` に出力される不要なログを削減しました。[#68533](https://github.com/StarRocks/starrocks/pull/68533)
- ベーステーブルで Swap/Drop/Replace Partition 操作が行われた場合に、関連する非同期マテリアライズドビューのリフレッシュをトリガーするようにしました。[#68430](https://github.com/StarRocks/starrocks/pull/68430)
- `count distinct` 系の集計関数で `VARBINARY` タイプをサポートしました。[#68442](https://github.com/StarRocks/starrocks/pull/68442)
- スキュー検出を改善するため、意味的に安全な式（例：`cast(k as bigint) + 10`）にヒストグラムの MCV を伝播するよう式の統計情報を強化しました。[#68292](https://github.com/StarRocks/starrocks/pull/68292)

### バグ修正 {/* #bug-fixes-11 */}

以下の問題が修正されました：

- Skew Join V2 の ランタイムフィルターで発生し得るクラッシュ。[#67611](https://github.com/StarRocks/starrocks/pull/67611)
- 低基数書き換えによって生じるジョイン述語のタイプ不一致（例：INT = VARCHAR）。[#68568](https://github.com/StarRocks/starrocks/pull/68568)
- クエリキューの割り当て時間および保留タイムアウトのロジックにおける問題。[#65802](https://github.com/StarRocks/starrocks/pull/65802)
- schema change 後の Flat JSON 拡張列における `unique_id` の競合。[#68279](https://github.com/StarRocks/starrocks/pull/68279)
- `OlapTableSink.complete()` における同時パーティションアクセスの問題。[#68853](https://github.com/StarRocks/starrocks/pull/68853)
- 手動でダウンロードしたクラスタスナップショットを復元する際のメタデータ追跡が不正確になる問題。[#68368](https://github.com/StarRocks/starrocks/pull/68368)
- リポジトリのロケーションが `/` で終わる場合、バックアップパスにスラッシュが二重に含まれる問題。[#68764](https://github.com/StarRocks/starrocks/pull/68764)
- `SHOW CREATE CATALOG` の出力で OBS の AK/SK 認証情報がマスクされていなかった問題。[#65462](https://github.com/StarRocks/starrocks/pull/65462)

## 4.0.5 {/* #405 */}

リリース日：2026 年 2 月 3 日

### 改善項目 {/* #improvements-12 */}

- Paimon のバージョンを 1.3.1 に引き上げました。[#67098](https://github.com/StarRocks/starrocks/pull/67098)
- 冗長な計算を削減するため、DP 統計推定における欠落していた最適化を復元しました。[#67852](https://github.com/StarRocks/starrocks/pull/67852)
- コストの高い候補プランをより早期にスキップするよう、DP ジョイン並び替えにおけるプルーニングを改善しました。[#67828](https://github.com/StarRocks/starrocks/pull/67828)
- オブジェクト割り当てを削減するため、JoinReorderDP のパーティション列挙を最適化し、アトム数の上限（62 以下）を追加しました。[#67643](https://github.com/StarRocks/starrocks/pull/67643)
- DP ジョイン並び替えのプルーニングを最適化し、ストリーム操作のオーバーヘッドを削減するため、BitSet にチェックを追加しました。[#67644](https://github.com/StarRocks/starrocks/pull/67644)
- CPU オーバーヘッドを削減するため、DP 統計推定中の述語列統計収集をスキップするようにしました。[#67663](https://github.com/StarRocks/starrocks/pull/67663)
- `Statistics` オブジェクトの繰り返し構築を回避するため、相関ジョインの行数推定を最適化しました。[#67773](https://github.com/StarRocks/starrocks/pull/67773)
- `Statistics.getUsedColumns` におけるメモリ割り当てを削減しました。[#67786](https://github.com/StarRocks/starrocks/pull/67786)
- 行数のみが更新される場合、冗長な `Statistics` マップのコピーを回避しました。[#67777](https://github.com/StarRocks/starrocks/pull/67777)
- オーバーヘッドを削減するため、クエリに集計が存在しない場合は集計プッシュダウンロジックをスキップするようにしました。[#67603](https://github.com/StarRocks/starrocks/pull/67603)
- ウィンドウ上の COUNT DISTINCT を改善し、複数の重複排除集計の融合をサポートし、CTE 生成を最適化しました。[#67453](https://github.com/StarRocks/starrocks/pull/67453)
- Trino ダイアレクトで `map_agg` 関数をサポートしました。[#66673](https://github.com/StarRocks/starrocks/pull/66673)
- 共有データクラスタにおける RPC 呼び出しを削減するため、物理プランニング時に LakeTablet のロケーション情報をバッチ取得できるようになりました。[#67325](https://github.com/StarRocks/starrocks/pull/67325)
- 並行性を向上させるため、共有なしクラスタの Publish Version トランザクション用にスレッドプールを追加しました。[#67797](https://github.com/StarRocks/starrocks/pull/67797)
- データベースレベルのロックをテーブルレベルのロックに置き換えることで、LocalMetastore のロック粒度を最適化しました。[#67658](https://github.com/StarRocks/starrocks/pull/67658)
- MergeCommitTask のライフサイクル管理をリファクタリングし、タスクのキャンセルをサポートするようにしました。[#67425](https://github.com/StarRocks/starrocks/pull/67425)
- 自動クラスタスナップショットの間隔設定をサポートしました。[#67525](https://github.com/StarRocks/starrocks/pull/67525)
- MemTrackerManager 内の未使用の `mem_pool` エントリを自動的にクリーンアップするようにしました。[#67347](https://github.com/StarRocks/starrocks/pull/67347)
- ウェアハウスのアイドルチェック中は `information_schema` クエリを無視するようにしました。[#67958](https://github.com/StarRocks/starrocks/pull/67958)
- データ分布に基づいて Iceberg テーブルシンクのグローバルシャッフルを動的に有効化できるようになりました。[#67442](https://github.com/StarRocks/starrocks/pull/67442)
- コネクタシンクモジュールの Profile メトリクスを追加しました。[#67761](https://github.com/StarRocks/starrocks/pull/67761)
- Profile におけるロードスピルメトリクスの収集と表示を改善し、ローカル I/O とリモート I/O を区別できるようにしました。[#67527](https://github.com/StarRocks/starrocks/pull/67527)
- 警告ログが繰り返されるのを防ぐため、Async-Profiler のログレベルを Error に変更しました。[#67297](https://github.com/StarRocks/starrocks/pull/67297)
- BE のシャットダウン時に Starlet へ通知し、SHUTDOWN ステータスを StarMgr に報告するようにしました。[#67461](https://github.com/StarRocks/starrocks/pull/67461)

### バグ修正 {/* #bug-fixes-12 */}

以下の問題が修正されました：

- ハイフン（`-`）を含む正当なシンプルパスがサポートされていない問題。[#67988](https://github.com/StarRocks/starrocks/pull/67988)
- JSON 型が関わるグループ化キーで集計プッシュダウンが発生した場合のランタイムエラー。[#68142](https://github.com/StarRocks/starrocks/pull/68142)
- JSON のパス書き換えルールが、パーティション述語で参照されているパーティション列を誤ってプルーニングしてしまう問題。[#67986](https://github.com/StarRocks/starrocks/pull/67986)
- 統計情報を使用したシンプルな集計の書き換え時に発生する型不一致の問題。[#67829](https://github.com/StarRocks/starrocks/pull/67829)
- パーティション結合における潜在的な heap-buffer-overflow。[#67435](https://github.com/StarRocks/starrocks/pull/67435)
- 重い式をプッシュダウンする際に重複した `slot_ids` が生成される問題。[#67477](https://github.com/StarRocks/starrocks/pull/67477)
- 事前条件チェックが不足していることによる、ExecutionDAG フラグメント接続でのゼロ除算エラー。[#67918](https://github.com/StarRocks/starrocks/pull/67918)
- 単一 BE に対するフラグメント並列準備処理に起因する潜在的な問題。[#67798](https://github.com/StarRocks/starrocks/pull/67798)
- RawValuesSourceOperator の `set_finished` メソッドが欠落しているために Operator が異常終了する問題。[#67609](https://github.com/StarRocks/starrocks/pull/67609)
- カラムアグリゲータでサポートされていない DECIMAL256 型（精度 > 38）が原因の BE クラッシュ。[#68134](https://github.com/StarRocks/starrocks/pull/68134)
- リクエストに `schema_key` を含めることで、共有データクラスタが DELETE 操作に対する Fast Schema Evolution v2 をサポートしていない問題。[#67456](https://github.com/StarRocks/starrocks/pull/67456)
- 共有データクラスタが同期マテリアライズドビューおよび従来の schema change に対する Fast Schema Evolution v2 をサポートしていない問題。[#67443](https://github.com/StarRocks/starrocks/pull/67443)
- FE のダウングレード中にファイルバンドリングが無効になっている場合、Vacuum が誤ってファイルを削除する可能性がある問題。[#67849](https://github.com/StarRocks/starrocks/pull/67849)
- MySQLReadListener での正常終了処理が正しくない問題。[#67917](https://github.com/StarRocks/starrocks/pull/67917)

## 4.0.4 {/* #404 */}

リリース日：2026年1月16日

### 改善 {/* #improvements-13 */}

- クエリスケジューリングのパフォーマンスを向上させるため、Operator と Driver に対する並列準備処理、および単一ノードでのバッチフラグメントデプロイをサポートしました。[#63956](https://github.com/StarRocks/starrocks/pull/63956)
- 大規模なパーティションテーブルに対して、遅延評価を用いて `deltaRows` の計算を最適化しました。[#66381](https://github.com/StarRocks/starrocks/pull/66381)
- 逐次イテレーションを用いて Flat JSON の処理を最適化し、パス導出を改善しました。[#66941](https://github.com/StarRocks/starrocks/pull/66941) [#66850](https://github.com/StarRocks/starrocks/pull/66850)
- グループ実行時のメモリ使用量を削減するため、Spill Operator のメモリをより早く解放できるようにしました。[#66669](https://github.com/StarRocks/starrocks/pull/66669)
- 文字列比較のオーバーヘッドを削減するためロジックを最適化しました。[#66570](https://github.com/StarRocks/starrocks/pull/66570)
- `GroupByCountDistinctDataSkewEliminateRule` と `SkewJoinOptimizeRule` におけるスキュー検出を改善し、ヒストグラムおよび NULL ベースの戦略をサポートしました。[#66640](https://github.com/StarRocks/starrocks/pull/66640) [#67100](https://github.com/StarRocks/starrocks/pull/67100)
- Move セマンティクスを使用して Chunk 内の Column 所有権管理を強化し、Copy-On-Write のオーバーヘッドを削減しました。[#66805](https://github.com/StarRocks/starrocks/pull/66805)
- 共有データクラスタ向けに、FE の `TableSchemaService` を追加し、`MetaScanNode` を更新して Fast Schema Evolution v2 のスキーマ取得をサポートしました。[#66142](https://github.com/StarRocks/starrocks/pull/66142) [#66970](https://github.com/StarRocks/starrocks/pull/66970)
- リソース分離を向上させるため、マルチウェアハウスの Backend リソース統計と並行性（DOP）計算をサポートしました。[#66632](https://github.com/StarRocks/starrocks/pull/66632)
- StarRocks セッション変数 `connector_huge_file_size` を介した Iceberg の分割サイズの設定をサポートしました。[#67044](https://github.com/StarRocks/starrocks/pull/67044)
- `QueryDumpDeserializer` でラベル形式の統計情報をサポートしました。[#66656](https://github.com/StarRocks/starrocks/pull/66656)
- 共有データクラスタで Full Vacuum を無効化できるように、FE 設定 `lake_enable_fullvacuum`（デフォルト：`false`）を追加しました。[#63859](https://github.com/StarRocks/starrocks/pull/63859)
- lz4 依存関係を v1.10.0 にアップグレードしました。[#67045](https://github.com/StarRocks/starrocks/pull/67045)
- 行数が 0 の場合のサンプル型基数推定に対するフォールバックロジックを追加しました。[#65599](https://github.com/StarRocks/starrocks/pull/65599)
- `array_sort` におけるラムダコンパレータの Strict Weak Ordering プロパティを検証しました。[#66951](https://github.com/StarRocks/starrocks/pull/66951)
- 外部テーブルメタデータ（Delta/Hive/Hudi/Iceberg）の取得に失敗した際のエラーメッセージを最適化し、根本原因を表示するようにしました。[#66916](https://github.com/StarRocks/starrocks/pull/66916)
- クエリのタイムアウト時に Pipeline のステータスをダンプし、FE で `TIMEOUT` ステートによりキャンセルすることをサポートしました。[#66540](https://github.com/StarRocks/starrocks/pull/66540)
- SQL ブラックリストのエラーメッセージに一致したルールのインデックスを表示するようにしました。[#66618](https://github.com/StarRocks/starrocks/pull/66618)
- `EXPLAIN` の出力における列統計情報にラベルを追加しました。[#65899](https://github.com/StarRocks/starrocks/pull/65899)
- 正常にクエリが完了した場合（例：LIMIT に到達した場合）の「cancel fragment」ログを除外するようにしました。[#66506](https://github.com/StarRocks/starrocks/pull/66506)
- ウェアハウスがサスペンドされている場合の Backend ハートビート失敗ログを削減しました。[#66733](https://github.com/StarRocks/starrocks/pull/66733)
- `ALTER STORAGE VOLUME` 構文で `IF EXISTS` をサポートしました。[#66691](https://github.com/StarRocks/starrocks/pull/66691)

### バグ修正 {/* #bug-fix */}

以下の問題が修正されました：

- `withLocalShuffle` の欠落により、低基数最適化下で `DISTINCT` と `GROUP BY` の結果が誤っていた問題。[#66768](https://github.com/StarRocks/starrocks/pull/66768)
- ラムダ式を伴う JSON v2 関数の書き換えエラー。[#66550](https://github.com/StarRocks/starrocks/pull/66550)
- 相関サブクエリ内の Null-aware Left Anti Join における Partition Join の誤った適用。[#67038](https://github.com/StarRocks/starrocks/pull/67038)
- Meta Scan の書き換えルールにおける行数計算の誤り。[#66852](https://github.com/StarRocks/starrocks/pull/66852)
- 統計情報による Meta Scan の書き換え時に、Union Node の Nullable プロパティが一致していなかった問題。[#67051](https://github.com/StarRocks/starrocks/pull/67051)
- `PARTITION BY` と `ORDER BY` が欠落している場合の Ranking window 関数の最適化ロジックによる BE クラッシュ。[#67094](https://github.com/StarRocks/starrocks/pull/67094)
- ウィンドウ関数を伴う Group Execution Join での潜在的な誤った結果。[#66441](https://github.com/StarRocks/starrocks/pull/66441)
- 特定のフィルタ条件下での `PartitionColumnMinMaxRewriteRule` の誤った結果。[#66356](https://github.com/StarRocks/starrocks/pull/66356)
- 集計後の Union 操作における Nullable プロパティの推定誤り。[#65429](https://github.com/StarRocks/starrocks/pull/65429)
- 圧縮パラメータ処理時の `percentile_approx_weighted` のクラッシュ。[#64838](https://github.com/StarRocks/starrocks/pull/64838)
- 大きな文字列エンコーディングでのスピル時のクラッシュ。[#61495](https://github.com/StarRocks/starrocks/pull/61495)
- ローカル TopN のプッシュダウン時に `set_collector` を複数回呼び出すことで発生するクラッシュ。[#66199](https://github.com/StarRocks/starrocks/pull/66199)
- LowCardinality の書き換えロジックにおける依存関係推定エラー。[#66795](https://github.com/StarRocks/starrocks/pull/66795)
- Rowset のコミット失敗時に Rowset ID がリークする問題。[#66301](https://github.com/StarRocks/starrocks/pull/66301)
- Metacache のロック競合。[#66637](https://github.com/StarRocks/starrocks/pull/66637)
- 列モードの部分更新を条件付き更新と併用した場合の取り込み失敗。[#66139](https://github.com/StarRocks/starrocks/pull/66139)
- ALTER 操作中の Tablet 削除によって発生する並行インポートの失敗。[#65396](https://github.com/StarRocks/starrocks/pull/65396)
- RocksDB のイテレーションタイムアウトによる Tablet メタデータのロードエラー。[#65146](https://github.com/StarRocks/starrocks/pull/65146)
- 共有データクラスタでテーブル作成および Schema Change 時に圧縮設定が適用されていなかった問題。[#65673](https://github.com/StarRocks/starrocks/pull/65673)
- アップグレード時の Delete Vector CRC32 互換性の問題。[#65442](https://github.com/StarRocks/starrocks/pull/65442)
- クローンタスク失敗後のファイルクリーンアップにおけるステータスチェックロジックのエラー。[#65709](https://github.com/StarRocks/starrocks/pull/65709)
- `INSERT OVERWRITE` 後の統計収集ロジックの異常。[#65327](https://github.com/StarRocks/starrocks/pull/65327) [#65298](https://github.com/StarRocks/starrocks/pull/65298) [#65225](https://github.com/StarRocks/starrocks/pull/65225)
- FE 再起動後に外部キー制約が失われる問題。[#66474](https://github.com/StarRocks/starrocks/pull/66474)
- Warehouse 削除後のメタデータ取得エラー。[#66436](https://github.com/StarRocks/starrocks/pull/66436)
- 高選択性フィルター使用時の Audit Log スキャン統計が不正確になる問題。[#66280](https://github.com/StarRocks/starrocks/pull/66280)
- クエリエラー率メトリクスの計算ロジックが誤っている問題。[#65891](https://github.com/StarRocks/starrocks/pull/65891)
- タスク終了時に MySQL 接続がリークする可能性がある問題。[#66829](https://github.com/StarRocks/starrocks/pull/66829)
- SIGSEGV クラッシュ発生時に BE ステータスが即座に更新されない問題。[#66212](https://github.com/StarRocks/starrocks/pull/66212)
- LDAP ユーザーログイン時の NPE。[#65843](https://github.com/StarRocks/starrocks/pull/65843)
- HTTP SQL リクエストでユーザーを切り替える際のエラーログが不正確な問題。[#65371](https://github.com/StarRocks/starrocks/pull/65371)
- TCP 接続の再利用時に HTTP コンテキストがリークする問題。[#65203](https://github.com/StarRocks/starrocks/pull/65203)
- Follower から転送されたクエリで Profile ログの QueryDetail が欠落する問題。[#64395](https://github.com/StarRocks/starrocks/pull/64395)
- Audit ログで Prepare/Execute の詳細が欠落する問題。[#65448](https://github.com/StarRocks/starrocks/pull/65448)
- HyperLogLog のメモリ割り当て失敗によるクラッシュ。[#66747](https://github.com/StarRocks/starrocks/pull/66747)
- `trim` 関数のメモリ予約に関する問題。[#66477](https://github.com/StarRocks/starrocks/pull/66477) [#66428](https://github.com/StarRocks/starrocks/pull/66428)
- CVE-2025-66566 および CVE-2025-12183。[#66453](https://github.com/StarRocks/starrocks/pull/66453) [#66362](https://github.com/StarRocks/starrocks/pull/66362) [#67053](https://github.com/StarRocks/starrocks/pull/67053)
- Exec Group のドライバー送信における競合状態。[#66099](https://github.com/StarRocks/starrocks/pull/66099)
- Pipeline のカウントダウンにおける use-after-free のリスク。[#65940](https://github.com/StarRocks/starrocks/pull/65940)
- キューがクローズする際に `MemoryScratchSinkOperator` がハングする問題。[#66041](https://github.com/StarRocks/starrocks/pull/66041)
- ファイルシステムキャッシュのキー衝突問題。[#65823](https://github.com/StarRocks/starrocks/pull/65823)
- `SHOW PROC '/compactions'` でのサブタスク数が誤っている問題。[#67209](https://github.com/StarRocks/starrocks/pull/67209)
- Query Profile API で統一された JSON 形式が返されない問題。[#67077](https://github.com/StarRocks/starrocks/pull/67077)
- マテリアライズドビューのチェックに影響する `getTable` の例外処理が不適切な問題。[#67224](https://github.com/StarRocks/starrocks/pull/67224)
- 内部テーブルと cloud ネイティブテーブルで `DESC` ステートメントから出力される `Extra` 列の内容に一貫性がない問題。[#67238](https://github.com/StarRocks/starrocks/pull/67238)
- シングルノードデプロイメントにおける競合状態。[#67215](https://github.com/StarRocks/starrocks/pull/67215)
- サードパーティライブラリからのログ漏洩。[#67129](https://github.com/StarRocks/starrocks/pull/67129)
- 認証失敗を引き起こす REST Catalog 認証ロジックの誤り。[#66861](https://github.com/StarRocks/starrocks/pull/66861)

## 4.0.3 {/* #403 */}

リリース日：2025年12月25日

<<<<<<< HEAD
### 改善点
=======
### 動作の変更 {/* #behavior-changes-9 */}

- これまで、FE の設定項目 `max_scalar_operator_flat_children`（デフォルト `10000`）は、`CASE WHEN` によって構築された式のノード数のみを制限していました。現在は、オプティマイザが書き換えるすべてのスカラー式を対象として制限するようになり、ノード数はキャッシュされた値を再利用するのではなく、書き換えのたびに再計算されます。その結果、アップグレード後に、ビュー、CTE、またはサブクエリのインライン化によって式のツリーが拡大した場合、以前は実行できていたクエリが解析フェーズで `Expression too complex. Current nodes: N, Limit: M.` により拒否されることがあります。式を簡略化するか、動的に変更可能な `max_scalar_operator_flat_children` の値を増やしてください。[#66324](https://github.com/StarRocks/starrocks/pull/66324)

### 改善 {/* #improvements-14 */}
>>>>>>> 2d9d412 ([Doc] Add release notes for StarRocks v4.0.18 (#82266))

- STRUCT データ型に対する `ORDER BY` 句をサポート [#66035](https://github.com/StarRocks/starrocks/pull/66035)
- プロパティ付きの Iceberg ビューの作成、および `SHOW CREATE VIEW` の出力でのプロパティ表示をサポート。[#65938](https://github.com/StarRocks/starrocks/pull/65938)
- `ALTER TABLE ADD/DROP PARTITION COLUMN` を使用した Iceberg テーブルのパーティション仕様の変更をサポート。[#65922](https://github.com/StarRocks/starrocks/pull/65922)
- 最適化オプション付きで、フレーム付きウィンドウ（例：`ORDER BY`/`PARTITION BY`）に対する `COUNT/SUM/AVG(DISTINCT)` 集計をサポート。[#65815](https://github.com/StarRocks/starrocks/pull/65815)
- 単一文字の区切り文字に対して `memchr` を使用することで、CSV 解析のパフォーマンスを最適化。[#63715](https://github.com/StarRocks/starrocks/pull/63715)
- ネットワークオーバーヘッドを削減するため、Partial TopN を事前集計フェーズにプッシュダウンするオプティマイザルールを追加。[#61497](https://github.com/StarRocks/starrocks/pull/61497)
- Data Cache 監視の強化
  - メモリ／ディスクのクォータと使用量に関する新しいメトリクスを追加。[#66168](https://github.com/StarRocks/starrocks/pull/66168)
  - `api/datacache/stat` HTTP エンドポイントに Page Cache の統計情報を追加。[#66240](https://github.com/StarRocks/starrocks/pull/66240)
  - 内部テーブルのヒット率統計を追加しました。[#66198](https://github.com/StarRocks/starrocks/pull/66198)
- OOM シナリオでの高速なメモリ解放をサポートするように Sort および Aggregation オペレーターを最適化しました。[#66157](https://github.com/StarRocks/starrocks/pull/66157)
- CN がオンデマンドで特定のスキーマを取得できるように、共有データクラスタの FE に `TableSchemaService` を追加しました。[#66142](https://github.com/StarRocks/starrocks/pull/66142)
- 依存する all の取り込みジョブが完了するまで履歴スキーマを保持するように Fast Schema Evolution を最適化しました。[#65799](https://github.com/StarRocks/starrocks/pull/65799)
- all パーティションがフィルタリングされないように、NULL パーティション値を適切に処理するように `filterPartitionsByTTL` を強化しました。[#65923](https://github.com/StarRocks/starrocks/pull/65923)
- リセット時に関連する MemPool をクリアするように `FusedMultiDistinctState` を最適化しました。[#66073](https://github.com/StarRocks/starrocks/pull/66073)
- Iceberg REST Catalog における `ICEBERG_CATALOG_SECURITY` プロパティのチェックを大文字小文字を区別しないようにしました。[#66028](https://github.com/StarRocks/starrocks/pull/66028)
- 共有データクラスタで StarOS Service ID を取得するための HTTP エンドポイント `GET /service_id` を追加しました。[#65816](https://github.com/StarRocks/starrocks/pull/65816)
- Kafka コンシューマー設定において、非推奨の `metadata.broker.list` を `bootstrap.servers` に置き換えました。[#65437](https://github.com/StarRocks/starrocks/pull/65437)
- Full Vacuum Daemon を無効化できるように FE 設定 `lake_enable_fullvacuum`（デフォルト：false）を追加しました。[#66685](https://github.com/StarRocks/starrocks/pull/66685)
- lz4 ライブラリを v1.10.0 に更新しました。[#67080](https://github.com/StarRocks/starrocks/pull/67080)

### バグ修正 {/* #bug-fixes-13 */}

以下の問題が修正されました：

- バッチ Publish 中に `latest_cached_tablet_metadata` によってバージョンが誤ってスキップされる可能性がある問題。[#66558](https://github.com/StarRocks/starrocks/pull/66558)
- 共有なしクラスタで実行する際、`CatalogRecycleBin` における `ClusterSnapshot` の相対チェックによって発生する可能性のある潜在的な問題。[#66501](https://github.com/StarRocks/starrocks/pull/66501)
- Spill 操作中に複雑なデータ型（ARRAY/MAP/STRUCT）を Iceberg テーブルに書き込む際に BE がクラッシュする問題。[#66209](https://github.com/StarRocks/starrocks/pull/66209)
- ライターの初期化または初回の書き込みが失敗した場合に Connector Chunk Sink がハングする可能性がある問題。[#65951](https://github.com/StarRocks/starrocks/pull/65951)
- `PartitionChunkWriter` の初期化失敗がクローズ時のヌルポインタ参照を引き起こす Connector Chunk Sink のバグ。[#66097](https://github.com/StarRocks/starrocks/pull/66097)
- 存在しないシステム変数を設定した際に、エラーを報告せずに暗黙的に成功してしまう問題。[#66022](https://github.com/StarRocks/starrocks/pull/66022)
- Data Cache が破損している場合にバンドルメタデータの解析が失敗する問題。[#66021](https://github.com/StarRocks/starrocks/pull/66021)
- 結果が空の場合、MetaScan がカウント列に対して 0 ではなく NULL を返す問題。[#66010](https://github.com/StarRocks/starrocks/pull/66010)
- 以前のバージョンで作成されたリソースグループに対して、`SHOW VERBOSE RESOURCE GROUP ALL` が `default_mem_pool` ではなく NULL を表示する問題。[#65982](https://github.com/StarRocks/starrocks/pull/65982)
- `flat_json` テーブル設定を無効にした後、クエリ実行中に `RuntimeException` が発生する問題。[#65921](https://github.com/StarRocks/starrocks/pull/65921)
- Schema Change 後に `min`/`max` の統計情報を MetaScan に書き換えることで、共有データクラスタにおいてタイプの不一致が発生する問題。[#65911](https://github.com/StarRocks/starrocks/pull/65911)
- `PARTITION BY` と `ORDER BY` が欠落している場合に、ランキングウィンドウの最適化によって BE がクラッシュする問題。[#67093](https://github.com/StarRocks/starrocks/pull/67093)
- ランタイムフィルターをマージする際の `can_use_bf` チェックが不正確であり、誤った結果やクラッシュを引き起こす可能性がある問題。[#67062](https://github.com/StarRocks/starrocks/pull/67062)
- ネストされた OR 述語にランタイムビットセットフィルターをプッシュダウンすると、誤った結果が生じる問題。[#67061](https://github.com/StarRocks/starrocks/pull/67061)
- DeltaWriter が完了した後の書き込みまたはフラッシュ操作によって発生する潜在的なデータ競合およびデータ損失の問題。[#66966](https://github.com/StarRocks/starrocks/pull/66966)
- 単純な集計を MetaScan に書き換える際、nullable プロパティの不一致によって発生する実行エラー。[#67068](https://github.com/StarRocks/starrocks/pull/67068)
- MetaScan の書き換えルールにおける行数計算が不正確な問題。[#66967](https://github.com/StarRocks/starrocks/pull/66967)
- キャッシュされた tablet メタデータの不整合により、バッチ Publish 中にバージョンが誤ってスキップされる可能性がある問題。[#66575](https://github.com/StarRocks/starrocks/pull/66575)
- HyperLogLog 操作におけるメモリ割り当て失敗時のエラー処理が不適切な問題。[#66827](https://github.com/StarRocks/starrocks/pull/66827)

## 4.0.2 {/* #402 */}

リリース日：2025年12月4日

### 新機能 {/* #new-features */}

- 新しいリソースグループ属性 `mem_pool` を導入しました。これにより、複数のリソースグループが同じメモリプールを共有し、そのプールに対して共同のメモリ制限を適用できるようになります。この機能は後方互換性があります。`mem_pool` が指定されていない場合は `default_mem_pool` が使用されます。[#64112](https://github.com/StarRocks/starrocks/pull/64112)

### 改善 {/* #improvements-15 */}

- File Bundling 有効化後の Vacuum 中におけるリモートストレージへのアクセスを削減しました。[#65793](https://github.com/StarRocks/starrocks/pull/65793)
- File Bundling 機能が最新の tablet メタデータをキャッシュするようになりました。[#65640](https://github.com/StarRocks/starrocks/pull/65640)
- 長い文字列のシナリオにおける安全性と安定性を改善しました。[#65433](https://github.com/StarRocks/starrocks/pull/65433) [#65148](https://github.com/StarRocks/starrocks/pull/65148)
- パフォーマンス低下を回避するために `SplitTopNAggregateRule` のロジックを最適化しました。[#65478](https://github.com/StarRocks/starrocks/pull/65478)
- Iceberg/DeltaLake のテーブル統計情報収集戦略を他の外部データソースにも適用し、単一テーブルの場合に統計情報を収集しないようにしました。[#65430](https://github.com/StarRocks/starrocks/pull/65430)
- Data Cache の HTTP API `api/datacache/app_stat` に Page Cache メトリクスを追加しました。[#65341](https://github.com/StarRocks/starrocks/pull/65341)
- 単一の大きな ORC ファイルを並行してスキャンできるように、ORC ファイルの分割をサポートしました。[#65188](https://github.com/StarRocks/starrocks/pull/65188)
- オプティマイザにおいて、IF 述語の選択性推定を追加しました。[#64962](https://github.com/StarRocks/starrocks/pull/64962)
- FE において、`DATE` 型および `DATETIME` 型に対する `hour`、`minute`、`second` の定数評価をサポートしました。[#64953](https://github.com/StarRocks/starrocks/pull/64953)
- 単純な集計を MetaScan に書き換える機能をデフォルトで有効にしました。[#64698](https://github.com/StarRocks/starrocks/pull/64698)
- 共有データクラスタにおける複数レプリカの割り当て処理を改善し、信頼性を向上させました。[#64245](https://github.com/StarRocks/starrocks/pull/64245)
- 監査ログとメトリクスにキャッシュヒット率を公開するようにしました。[#63964](https://github.com/StarRocks/starrocks/pull/63964)
- HyperLogLog またはサンプリングを使用してヒストグラムのバケットごとの重複排除カウントを推定し、述語とジョインに対するより正確な NDV を提供するようにしました。[#58516](https://github.com/StarRocks/starrocks/pull/58516)
- SQL 標準のセマンティクスで FULL OUTER JOIN USING をサポートしました。[#65122](https://github.com/StarRocks/starrocks/pull/65122)
- 診断のために、オプティマイザがタイムアウトした際にメモリ情報を出力するようにしました。[#65206](https://github.com/StarRocks/starrocks/pull/65206)

### バグ修正 {/* #bug-fixes-14 */}

以下の問題を修正しました：

- DECIMAL56 `mod` に関連する問題。[#65795](https://github.com/StarRocks/starrocks/pull/65795)
- Iceberg のスキャン範囲処理に関連する問題。[#65658](https://github.com/StarRocks/starrocks/pull/65658)
- 一時パーティションおよびランダムバケットに対する MetaScan の書き換えに関する問題。[#65617](https://github.com/StarRocks/starrocks/pull/65617)
- 透過的なマテリアライズドビューの書き換え後に `JsonPathRewriteRule` が誤ったテーブルを使用する問題。[#65597](https://github.com/StarRocks/starrocks/pull/65597)
- `partition_retention_condition` が生成列を参照している場合に、マテリアライズドビューのリフレッシュが失敗する問題。[#65575](https://github.com/StarRocks/starrocks/pull/65575)
- Iceberg の最小値／最大値の型に関する問題。[#65551](https://github.com/StarRocks/starrocks/pull/65551)
- `enable_evaluate_schema_scan_rule` が `true` に設定されている場合に、異なるデータベース間で `information_schema.tables` と `views` に対してクエリを実行する際の問題。[#65533](https://github.com/StarRocks/starrocks/pull/65533)
- JSON 配列比較における整数オーバーフロー。[#64981](https://github.com/StarRocks/starrocks/pull/64981)
- MySQL Reader が SSL をサポートしていない問題。[#65291](https://github.com/StarRocks/starrocks/pull/65291)
- SVE ビルドの非互換性に起因する ARM ビルドの問題。[#65268](https://github.com/StarRocks/starrocks/pull/65268)
- バケット化された Iceberg テーブルに対して、バケットを意識した実行に基づくクエリがスタックする可能性がある問題。[#65261](https://github.com/StarRocks/starrocks/pull/65261)
- OLAP テーブルスキャンにおけるメモリ制限チェックの欠如によるエラー伝播とメモリ安全性の問題を堅牢化しました。[#65131](https://github.com/StarRocks/starrocks/pull/65131)

### 動作の変更 {/* #behavior-changes-10 */}

- マテリアライズドビューが非アクティブ化された場合、システムはその依存するマテリアライズドビューを再帰的に非アクティブ化します。[#65317](https://github.com/StarRocks/starrocks/pull/65317)
- SHOW CREATE の出力を生成する際に、元のマテリアライズドビューのクエリ SQL（コメントやフォーマットを含む）を使用するようにしました。[#64318](https://github.com/StarRocks/starrocks/pull/64318)

## 4.0.1 {/* #401 */}

リリース日：2025年11月17日

### 改善 {/* #improvements-16 */}

- 既知の変数のみを処理するように、TaskRun のセッション変数処理を最適化しました。[#64150](https://github.com/StarRocks/starrocks/pull/64150)
- デフォルトでメタデータから Iceberg および Delta Lake テーブルの統計情報を収集できるようにしました。[#64140](https://github.com/StarRocks/starrocks/pull/64140)
- bucket および truncate パーティション変換を使用した Iceberg テーブルの統計情報収集をサポートしました。[#64122](https://github.com/StarRocks/starrocks/pull/64122)
- デバッグのために、FE の `/proc` プロファイルを検査できるようにしました。[#63954](https://github.com/StarRocks/starrocks/pull/63954)
- Iceberg REST catalog に対する OAuth2 および JWT 認証のサポートを強化しました。[#63882](https://github.com/StarRocks/starrocks/pull/63882)
- tablet バンドルのメタデータ検証と復旧処理を改善しました。[#63949](https://github.com/StarRocks/starrocks/pull/63949)
- スキャン範囲のメモリ推定ロジックを改善しました。[#64158](https://github.com/StarRocks/starrocks/pull/64158)

### バグ修正 {/* #bug-fixes-15 */}

以下の問題が修正されました：

- バンドルタブレットの公開時にトランザクションログが削除されていました。[#64030](https://github.com/StarRocks/starrocks/pull/64030)
- ジョインアルゴリズムが、ジョイン後にソートプロパティがリセットされないため、ソートプロパティを保証できませんでした。[#64086](https://github.com/StarRocks/starrocks/pull/64086)
- 透過的なマテリアライズドビューの書き換えに関連する問題。[#63962](https://github.com/StarRocks/starrocks/pull/63962)

### 動作の変更 {/* #behavior-changes-11 */}

- Iceberg Catalog にプロパティ `enable_iceberg_table_cache` を追加し、オプションで Iceberg テーブルのキャッシュを無効化して常に最新のデータを読み取れるようにしました。[#64082](https://github.com/StarRocks/starrocks/pull/64082)
- プランニング前に外部テーブルをリフレッシュすることで、`INSERT ... SELECT` が最新のメタデータを読み取るようにしました。[#64026](https://github.com/StarRocks/starrocks/pull/64026)
- ロックテーブルのスロット数を256に増やし、スローロックのログに `rid` を追加しました。[#63945](https://github.com/StarRocks/starrocks/pull/63945)
- イベントベースのスケジューリングとの非互換性のため、一時的に `shared_scan` を無効化しました。[#63543](https://github.com/StarRocks/starrocks/pull/63543)
- デフォルトの Hive Catalog のキャッシュ TTL を24時間に変更し、未使用のパラメータを削除しました。[#63459](https://github.com/StarRocks/starrocks/pull/63459)
- セッション変数と挿入される列数に基づいて Partial Update モードを自動的に判定するようにしました。[#62091](https://github.com/StarRocks/starrocks/pull/62091)

## 4.0.0 {/* #400 */}

リリース日：2025年10月17日

### データレイク分析 {/* #data-lake-analytics */}

- BE メタデータ向けの Page Cache と Data Cache を統合し、スケーリングのための適応的な戦略を採用しました。[#61640](https://github.com/StarRocks/starrocks/issues/61640)
- Iceberg 統計のメタデータファイル解析を最適化し、繰り返しの解析を回避しました。[#59955](https://github.com/StarRocks/starrocks/pull/59955)
- Iceberg メタデータに対する COUNT/MIN/MAX クエリを最適化し、データファイルスキャンを効率的にスキップすることで、大規模なパーティションテーブルでの集計クエリパフォーマンスを大幅に向上させ、リソース消費を削減しました。[#60385](https://github.com/StarRocks/starrocks/pull/60385)
- プロシージャ `rewrite_data_files` を介した Iceberg テーブルの Compaction をサポートします。
- 隠しパーティションを持つ Iceberg テーブルの作成、書き込み、読み取りを含むサポートを追加しました。[#58914](https://github.com/StarRocks/starrocks/issues/58914)
- Iceberg テーブルの作成時にソートキーの設定をサポートします。
- Iceberg テーブルのシンクパフォーマンスを最適化します。
  - Iceberg Sink は、メモリ使用量を最適化し小さいファイルの問題に対処するため、大きな Operator のディスクへのスピル、グローバルシャッフル、ローカルソートをサポートします。[#61963](https://github.com/StarRocks/starrocks/pull/61963)
  - Iceberg Sink は、書き込み効率を向上させるため、Spill Partition Writer に基づくローカルソートを最適化します。[#62096](https://github.com/StarRocks/starrocks/pull/62096)
  - Iceberg Sink は、小さいファイルをさらに削減するため、パーティションのグローバルシャッフルをサポートします。[#62123](https://github.com/StarRocks/starrocks/pull/62123)
- バケット化されたテーブルの同時実行性と分散能力を向上させるため、Iceberg テーブルのバケット認識実行を強化しました。[#61756](https://github.com/StarRocks/starrocks/pull/61756)
- Paimon catalog で TIME データタイプをサポートします。[#58292](https://github.com/StarRocks/starrocks/pull/58292)
- Iceberg のバージョンを1.10.0にアップグレードしました。[#63667](https://github.com/StarRocks/starrocks/pull/63667)

### セキュリティと認証 {/* #security-and-authentication */}

- JWT 認証と Iceberg REST Catalog を使用するシナリオでは、StarRocks が REST Session Catalog を介してユーザーのログイン情報を Iceberg にパススルーし、その後のデータアクセス認証に利用できるようにサポートしました。[#59611](https://github.com/StarRocks/starrocks/pull/59611) [#58850](https://github.com/StarRocks/starrocks/pull/58850)
- Iceberg catalog の vended credentials をサポートします。
- Group Provider を介して取得した外部グループへの StarRocks 内部ロールの付与をサポートします。[#63385](https://github.com/StarRocks/starrocks/pull/63385) [#63258](https://github.com/StarRocks/starrocks/pull/63258)
- 外部テーブルのリフレッシュ権限を制御するため、REFRESH 権限を追加しました。[#63385](https://github.com/StarRocks/starrocks/pull/62636)

### ストレージの最適化とクラスタ管理 {/* #storage-optimization-and-cluster-management */}

- 共有データクラスタの cloud-native テーブル向けに、ロード、Compaction、または Publish 操作によって生成されたデータファイルを自動的にバンドルし、外部ストレージシステムへの高頻度アクセスによる API コストを削減する File Bundling 最適化を導入しました。File Bundling は v4.0 以降で作成されたテーブルに対してデフォルトで有効です。[#58316](https://github.com/StarRocks/starrocks/issues/58316)
- INSERT、UPDATE、および DELETE 操作のアトミックな送信をユーザーが制御できるようにする Multi-Table Write-Write Transaction をサポートします。このトランザクションは Stream Load および INSERT INTO インターフェースをサポートし、ETL やリアルタイム書き込みシナリオにおけるテーブル間の一貫性を効果的に保証します。[#61362](https://github.com/StarRocks/starrocks/issues/61362)
- Routine Load 向けに Kafka 4.0 をサポートします。
- 共有なしクラスタの主キーテーブルにおける全文転置インデックスをサポートします。
- 集計テーブルの集計キーの変更をサポートします。[#62253](https://github.com/StarRocks/starrocks/issues/62253)
- catalog、データベース、テーブル、ビュー、マテリアライズドビューの名前における大文字・小文字を区別しない処理の有効化をサポートします。[#61136](https://github.com/StarRocks/starrocks/pull/61136)
- 共有データクラスタにおけるコンピュートノードのブラックリスト登録をサポートします。[#60830](https://github.com/StarRocks/starrocks/pull/60830)
- グローバル接続 ID をサポートします。[#57256](https://github.com/StarRocks/starrocks/pull/57276)
- Information Schema に `recyclebin_catalogs` メタデータビューを追加し、復元可能な削除済みメタデータを表示できるようにしました。[#51007](https://github.com/StarRocks/starrocks/pull/51007)

### クエリとパフォーマンスの改善 {/* #query-and-performance-improvement */}

- DECIMAL256 データ型をサポートし、精度の上限を 38 ビットから 76 ビットに拡張しました。256 ビットのストレージにより、高精度の金融・科学計算シナリオへの適応性が向上し、非常に大規模な集計や高次演算における DECIMAL128 の精度オーバーフロー問題を効果的に軽減します。[#59645](https://github.com/StarRocks/starrocks/issues/59645)
- 基本演算子のパフォーマンスを改善しました。[#61691](https://github.com/StarRocks/starrocks/issues/61691) [#61632](https://github.com/StarRocks/starrocks/pull/61632) [#62585](https://github.com/StarRocks/starrocks/pull/62585) [#61405](https://github.com/StarRocks/starrocks/pull/61405)  [#61429](https://github.com/StarRocks/starrocks/pull/61429)
- JOIN と AGG 演算子のパフォーマンスを最適化しました。[#61691](https://github.com/StarRocks/starrocks/issues/61691)
- [プレビュー] SQL Plan Manager を導入し、クエリプランをクエリにバインドできるようにしました。これにより、システム状態の変化（主にデータ更新や統計情報の更新）によるクエリプランの変化を防ぎ、クエリパフォーマンスを安定させます。[#56310](https://github.com/StarRocks/starrocks/issues/56310)
- Partition-wise Spillable Aggregate/Distinct 演算子を導入し、ソート集計に基づく従来の Spill 実装を置き換えました。これにより、複雑で高基数の GROUP BY シナリオにおける集計パフォーマンスが大幅に向上し、読み書きのオーバーヘッドが削減されます。[#60216](https://github.com/StarRocks/starrocks/pull/60216)
- Flat JSON V2：
  - テーブルレベルでの Flat JSON の設定をサポートします。[#57379](https://github.com/StarRocks/starrocks/pull/57379)
  - JSON の列指向ストレージを強化しました。V1 の仕組みを維持しながら、ページおよびセグメントレベルのインデックス（ZoneMaps、ブルームフィルター）、後期実体化を伴う述語プッシュダウン、辞書エンコーディング、低基数のグローバル辞書との統合を追加し、実行効率を大幅に向上させました。[#60953](https://github.com/StarRocks/starrocks/issues/60953)
- STRING データ型向けに、適応型の ZoneMap インデックス作成戦略をサポートします。[#61960](https://github.com/StarRocks/starrocks/issues/61960)
- クエリの可観測性を強化：
  - EXPLAIN ANALYZE の出力を最適化し、グループ別および演算子別に実行メトリクスを表示することで、可読性を向上させました。[#63326](https://github.com/StarRocks/starrocks/pull/63326)
  - `QueryDetailActionV2` と `QueryProfileActionV2` が JSON 形式をサポートするようになり、FE 間のクエリ機能が強化されました。[#63235](https://github.com/StarRocks/starrocks/pull/63235)
  - all FE 間で Query Profile 情報を取得することをサポートします。[#61345](https://github.com/StarRocks/starrocks/pull/61345)
  - SHOW PROCESSLIST 文で Catalog、Query ID、その他の情報を表示します。[#62552](https://github.com/StarRocks/starrocks/pull/62552)
  - クエリキューおよびプロセスの監視を強化し、Running／Pending ステータスの表示をサポートしました。[#62261](https://github.com/StarRocks/starrocks/pull/62261)
- マテリアライズドビューの書き換えで、元のテーブルの分散キーとソートキーを考慮することで、最適なマテリアライズドビューの選択を改善しました。[#62830](https://github.com/StarRocks/starrocks/pull/62830)

### 関数と SQL 構文 {/* #functions-and-sql-syntax */}

- 以下の関数を追加しました：
  - `bitmap_hash64` [#56913](https://github.com/StarRocks/starrocks/pull/56913)
  - `bool_or` [#57414 ](https://github.com/StarRocks/starrocks/pull/57414)
  - `strpos` [#57278](https://github.com/StarRocks/starrocks/pull/57287)
  - `to_datetime` と `to_datetime_ntz` [#60637](https://github.com/StarRocks/starrocks/pull/60637)
  - `regexp_count` [#57182](https://github.com/StarRocks/starrocks/pull/57182)
  - `tokenize` [#58965](https://github.com/StarRocks/starrocks/pull/58965)
  - `format_bytes` [#61535](https://github.com/StarRocks/starrocks/pull/61535)
  - `encode_sort_key` [#61781](https://github.com/StarRocks/starrocks/pull/61781)
  - `column_size` と `column_compressed_size`  [#62481](https://github.com/StarRocks/starrocks/pull/62481)
- 以下の構文拡張を提供します：
  - CREATE ANALYZE FULL TABLE で IF NOT EXISTS キーワードをサポートします。[#59789](https://github.com/StarRocks/starrocks/pull/59789)
  - SELECT で EXCLUDE 句をサポートします。[#57411](https://github.com/StarRocks/starrocks/pull/57411/files)
  - 集計関数で FILTER 句をサポートし、条件付き集計の可読性と実行効率を向上させました。[#58937](https://github.com/StarRocks/starrocks/pull/58937)

### 動作の変更 {/* #behavior-changes-12 */}

- マテリアライズドビューのパラメータ `auto_partition_refresh_number` のロジックを調整し、自動リフレッシュか手動リフレッシュかにかかわらず、リフレッシュするパーティション数を制限するようにしました。[#62301](https://github.com/StarRocks/starrocks/pull/62301)
- Flat JSON がデフォルトで有効になりました。[#62097](https://github.com/StarRocks/starrocks/pull/62097)
- システム変数 `enable_materialized_view_agg_pushdown_rewrite` のデフォルト値が `true` に設定され、マテリアライズドビューのクエリ書き換えにおける集計プッシュダウンがデフォルトで有効になることを示します。[#60976](https://github.com/StarRocks/starrocks/pull/60976)
- `information_schema.materialized_views` 内の一部の列のタイプを変更し、対応するデータとの整合性を高めました。[#60054](https://github.com/StarRocks/starrocks/pull/60054)
- 区切り文字が一致しない場合、`split_part` 関数は NULL を返します。[#56967](https://github.com/StarRocks/starrocks/pull/56967)
- CTAS/CREATE MATERIALIZED VIEW で固定長の CHAR を STRING に置き換え、列長の誤った推定を回避することで、マテリアライズドビューのリフレッシュ失敗を防止します。 [#63114](https://github.com/StarRocks/starrocks/pull/63114) [#62476](https://github.com/StarRocks/starrocks/pull/62476)
- Data Cache 関連の設定を簡素化しました。 [#61640](https://github.com/StarRocks/starrocks/issues/61640)
  - `datacache_mem_size` と `datacache_disk_size` が有効になりました。
  - `storage_page_cache_limit`、`block_cache_mem_size`、`block_cache_disk_size` は非推奨になりました。
- Hive と Iceberg のメタデータキャッシュに使用されるメモリリソースを制限するため、新しい catalog プロパティ（Hive 用の `remote_file_cache_memory_ratio`、Iceberg 用の `iceberg_data_file_cache_memory_usage_ratio` と `iceberg_delete_file_cache_memory_usage_ratio`）を追加し、デフォルト値を `0.1`（10%）に設定しました。メタデータキャッシュの TTL を24時間に調整しました。 [#63459](https://github.com/StarRocks/starrocks/pull/63459) [#63373](https://github.com/StarRocks/starrocks/pull/63373) [#61966](https://github.com/StarRocks/starrocks/pull/61966) [#62288](https://github.com/StarRocks/starrocks/pull/62288)
- SHOW DATA DISTRIBUTION は、同じバケットシーケンス番号を持つ all マテリアライズドインデックスの統計情報をマージしなくなりました。マテリアライズドインデックスレベルでのデータ分布のみを表示します。 [#59656](https://github.com/StarRocks/starrocks/pull/59656)
- パフォーマンスとリソース使用率を改善するため、自動バケットテーブルのデフォルトバケットサイズを4GBから1GBに変更しました。 [#63168](https://github.com/StarRocks/starrocks/pull/63168)
- システムは、対応するセッション変数と INSERT ステートメント内の列数に基づいて Partial Update モードを決定します。 [#62091](https://github.com/StarRocks/starrocks/pull/62091)
- Information Schema の `fe_tablet_schedules` ビューを最適化しました。 [#62073](https://github.com/StarRocks/starrocks/pull/62073) [#59813](https://github.com/StarRocks/starrocks/pull/59813)
  - `TABLET_STATUS` 列を `SCHEDULE_REASON` に、`CLONE_SRC` 列を `SRC_BE_ID` に、`CLONE_DEST` 列を `DEST_BE_ID` に名前変更しました。
  - `CREATE_TIME`、`SCHEDULE_TIME`、`FINISH_TIME` 列のデータ型を `DOUBLE` から `DATETIME` に変更しました。
- 一部の FE メトリクスに `is_leader` ラベルが追加されました。 [#63004](https://github.com/StarRocks/starrocks/pull/63004)
- Microsoft Azure Blob Storage および Data Lake Storage Gen 2 をオブジェクトストレージとして使用する共有データクラスタは、v4.0 にアップグレードした後、Data Cache の失敗が発生します。システムは自動的にキャッシュを再読み込みします。
