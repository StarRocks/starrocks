---
displayed_sidebar: docs
description: "StarRocks 4.0 リリースノート：DECIMAL256 型、共有データクラスタ向け File Bundling、Multi-Table Write-Write Transactions、Iceberg compaction および隠し..."
---

# StarRocks バージョン 4.0

:::warning
**ダウングレードに関する注意事項**

- StarRocks を v4.0 にアップグレードした後、v3.5.0 と v3.5.1 に直接ダウングレードすることは NOT です。これを行うとメタデータの非互換性と FE のクラッシュを引き起こします。これらの問題を防ぐため、クラスターは v3.5.2 以降にダウングレードする必要があります。
- クラスターを v4.0.2 から v4.0.1、v4.0.0、v3.5.2~v3.5.10 にダウングレードする前に、次のステートメントを実行してください。

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=false;
  ```

  クラスターを v4.0.2 以降に再度アップグレードした後、次のステートメントを実行してください。

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=true;
  ```
:::

## 4.0.18 {/* #4018 */}

リリース日：2026年11月13日

### 改善項目 {/* #improvements */}

- delete vector loader にベースバージョンのメタデータをキャッシュし、metacache がヒットした場合に `TabletMetadataPB` のディープコピーをスキップすることで、共有データモードの主キー compaction におけるメタデータのコピーを削減しました。[#71905](https://github.com/StarRocks/starrocks/pull/71905) [#73071](https://github.com/StarRocks/starrocks/pull/73071)
- StarMgr と Starlet を v4.0.10 にアップグレードしました。[#81507](https://github.com/StarRocks/starrocks/pull/81507)
- CVE-2026-59739、CVE-2026-59969、CVE-2026-79993 対応のため、FE の ZooKeeper 依存関係を 3.9.6 にアップグレードしました。[#81292](https://github.com/StarRocks/starrocks/pull/81292)
- バッファリングされたパススルーチャンクが、クエリおよびプロセスのメモリとしてカウントされるようになりました。[#80910](https://github.com/StarRocks/starrocks/pull/80910)
- レイクの compaction 読み取りバッファが、ワーカーごとのメモリ予算によって制限されるようになりました。[#80229](https://github.com/StarRocks/starrocks/pull/80229)
- バッチ化された `getShardInfo` 呼び出しあたりのシャード数が制限されるようになりました。[#81197](https://github.com/StarRocks/starrocks/pull/81197)
- 主キー compaction におけるレベル `-1` の rowset 選択が制限されるようになりました。[#80471](https://github.com/StarRocks/starrocks/pull/80471)

### バグ修正 {/* #bug-fixes */}

以下の問題が修正されました。

- パススルー exchange が、レシーバーがキャンセルされた後もチャンクを追加し続ける問題、および `PassThroughChannel` に対する use-after-free の問題を修正しました。[#76603](https://github.com/StarRocks/starrocks/pull/76603) [#77088](https://github.com/StarRocks/starrocks/pull/77088)
- 再利用される CTE が複数あるクエリで、強制インライン化の上限に達した際に `no executable plan for this sql` で失敗する問題、および2つの名前で1つの列を出力する強制再利用 CTE が BE をクラッシュさせる可能性がある問題を修正しました。[#77018](https://github.com/StarRocks/starrocks/pull/77018) [#80158](https://github.com/StarRocks/starrocks/pull/80158)
- `DISTINCT` がドロップする列を基準に `SELECT DISTINCT` で並べ替えようとすると、現在は拒否されるようになりました。[#77217](https://github.com/StarRocks/starrocks/pull/77217)
- パーティションプルーニングの問題：推定されたパーティション述語によるプルーニングで NULL パーティションが削除される問題、およびパーティションキーに対する `IS NULL` が、型の最小値未満ではなく最小値として検索される問題を修正しました。[#77596](https://github.com/StarRocks/starrocks/pull/77596) [#79257](https://github.com/StarRocks/starrocks/pull/79257)
- 親タプルを持たないスロットでのプランナー障害、TopN フィルターが列を持たないスロットを調べる際の order-by ヒントに関する障害、スカラーシャトル内の未登録辞書オペレータに関する障害、および `VARBINARY` 列に対する等価フィルターに関する障害を修正しました。[#78050](https://github.com/StarRocks/starrocks/pull/78050) [#78527](https://github.com/StarRocks/starrocks/pull/78527) [#79310](https://github.com/StarRocks/starrocks/pull/79310) [#81310](https://github.com/StarRocks/starrocks/pull/81310)
- グローバル辞書の問題：高速スキーマ変更後に辞書が無効化されなかった問題、派生辞書が誤って畳み込まれていた問題、緩和された辞書が符号付きバイト順でマージされていた問題、および skew join v2 がシャッフル exchange を置き換えた際にグローバル辞書式が失われていた問題を修正しました。[#78599](https://github.com/StarRocks/starrocks/pull/78599) [#78633](https://github.com/StarRocks/starrocks/pull/78633) [#78659](https://github.com/StarRocks/starrocks/pull/78659) [#78672](https://github.com/StarRocks/starrocks/pull/78672)
- 範囲外のベクトル検索クエリベクトルに対する BE の異常終了、`PERCENTILE` 値に対する `DISTINCT` 集計での異常終了、`INT64_MAX` を超える JSON 番号での異常終了、および保持できないほど大きい `array_generate` 範囲での異常終了を修正しました。これらは現在、拒否されるか異常終了せずに処理されるようになりました。[#78658](https://github.com/StarRocks/starrocks/pull/78658) [#78795](https://github.com/StarRocks/starrocks/pull/78795) [#78969](https://github.com/StarRocks/starrocks/pull/78969) [#80205](https://github.com/StarRocks/starrocks/pull/80205)
- ドライバーのパーティショニングが `EXCEPT`／`INTERSECT` とハッシュジョイン入力間で整合していなかった問題、送信側ですでに整合済みのバケットシャッフルジョイン入力が再パーティション化されていた問題、およびバケットプロパティがパイプラインソースのパーティションタイプとともに引き継がれていなかった問題を修正しました。[#78920](https://github.com/StarRocks/starrocks/pull/78920) [#79769](https://github.com/StarRocks/starrocks/pull/79769) [#80099](https://github.com/StarRocks/starrocks/pull/80099)
- ベクトルインデックスの rowset が負の `data_disk_size` を報告した際に Compaction が SIGFPE でクラッシュする問題を修正しました。[#78959](https://github.com/StarRocks/starrocks/pull/78959)
- ASOF ジョインで、両側を比較しない時間的条件が指定された場合、現在は拒否されるようになりました。[#79049](https://github.com/StarRocks/starrocks/pull/79049)
- skew-join salt テーブルの `generate_series` 引数の順序が誤っていた問題を修正しました。[#79268](https://github.com/StarRocks/starrocks/pull/79268)
- スピルに関する問題：失敗したスピルの追記やパーティション分割が失われる問題、スピルチャネルがクローズされた際にキューに入ったスピルデータタスクが実行される問題、spiller の flush-all コールバックが2回実行される可能性がある問題、および spillable な集計ソースが解放済みの spiller に対する保護を行っていなかった問題を修正しました。[#79457](https://github.com/StarRocks/starrocks/pull/79457) [#80252](https://github.com/StarRocks/starrocks/pull/80252) [#81134](https://github.com/StarRocks/starrocks/pull/81134) [#81199](https://github.com/StarRocks/starrocks/pull/81199)
- `GROUP BY` チェックにおいて、集計の struct フィールドが拒否されていた問題を修正しました。[#79649](https://github.com/StarRocks/starrocks/pull/79649)
- 状態をラップできなかった Java UDAF のマージが、失敗する代わりに NULL を返していた問題を修正しました。[#80098](https://github.com/StarRocks/starrocks/pull/80098)
- Flat JSON に関する問題：compaction が読み取りレイアウトを導出する際にスカラーのフラット JSON サブ列を保持していなかったため、すべての compaction でフラット JSON が完全な JSON にマージされてしまう問題、およびパス導出用の trie が制限なく肥大化し、キー名がデータとなっている JSON のロードが遅くメモリを大量に消費する問題を修正しました。[#80295](https://github.com/StarRocks/starrocks/pull/80295) [#80316](https://github.com/StarRocks/starrocks/pull/80316)
- `append_selective_to` に関するアサーションで、誤った列サイズの選択と比較していた問題を修正しました。[#80324](https://github.com/StarRocks/starrocks/pull/80324)
- `tokenize()` が、入力行ごとに1行を返すべきところ、定数引数に対して1行のみを返していた問題を修正しました。[#80337](https://github.com/StarRocks/starrocks/pull/80337)
- `task_run_history` にアーカイブされたタスク実行定義内の認証情報が、現在はマスクされるようになりました。[#80447](https://github.com/StarRocks/starrocks/pull/80447)
- 単一列の LIST パーティション列に対する `MIN` と `MAX` が、パーティション定義から読み取られており、どの行にも存在しない値を返す可能性がある問題を修正しました。以前の結果は誤っていたため、アップグレード後に結果が変わります。[#80558](https://github.com/StarRocks/starrocks/pull/80558)
- スキャン述語ビルダーが、スキャン対象列の唯一の結合条件（例：`WHERE b > 'X' OR c NOT IN ('Y', NULL)`）を畳み込んでしまった際に、クエリが失敗したり BE がクラッシュしたりする問題を修正しました。[#80572](https://github.com/StarRocks/starrocks/pull/80572)
- Iceberg REST catalog のユーザーエージェントが `NodeMgr` なしで構築されるようになり、チェックポイントスレッドでの NPE が修正されました。[#80660](https://github.com/StarRocks/starrocks/pull/80660)
- decimal キーを使用した `map_agg` が BE を異常終了させる問題を修正しました。[#80673](https://github.com/StarRocks/starrocks/pull/80673)
- 定数の JSON または VARIANT 値を MAP にキャストすると1行の列が返されてしまい、`count()` のようなそれに対する集計が誤った値を返したり、それに対するフィルターが BE を異常終了させたりする可能性がある問題を修正しました。以前の結果は誤っていたため、アップグレード後に結果が変わります。[#80679](https://github.com/StarRocks/starrocks/pull/80679)
- JSON サブフィールドプルーニングがオン（デフォルト）の場合、フラットな JSON 列に対する `j->'$'` 上の関数は、すべての行で NULL を返していました。以前の結果は誤っていたため、アップグレード後に結果が変わります。[#80772](https://github.com/StarRocks/starrocks/pull/80772)
- brpc の future タイムアウトの契約が壊れており、開始直後にすべての EXPORT がキャンセルされていました。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- agg-state コンビネータがバッチ破棄を行う際のメモリリーク、および min/max ランタイムフィルタの境界値におけるデータ競合がありました。[#81054](https://github.com/StarRocks/starrocks/pull/81054) [#81138](https://github.com/StarRocks/starrocks/pull/81138)
- Iceberg に関する問題：等価削除（equality deletes）がパーティションに正しくスコープされていなかった問題、複数の読み取り正確性に関する問題（未知の変換、ORC フィールド ID、昇格された境界値、未知の型、デフォルト値）、後続の読み取り問題（`SHOW CREATE TABLE` における未知の変換、`TIME`/`TIMESTAMPTZ` のデフォルト値、構造体サブフィールドの欠落、デフォルト列に対するフィルタ）、パーティション進化を伴うテーブルでの読み取りと挿入、および書き込みデフォルトを持たない列が NULL として書き込まれていなかった問題。[#81139](https://github.com/StarRocks/starrocks/pull/81139) [#81257](https://github.com/StarRocks/starrocks/pull/81257) [#81311](https://github.com/StarRocks/starrocks/pull/81311) [#81401](https://github.com/StarRocks/starrocks/pull/81401) [#81362](https://github.com/StarRocks/starrocks/pull/81362)
- マテリアライズドビュー（MV）のリフレッシュに関する問題：削除されたベースパーティションの影響を受けた MV パーティションが、後のリフレッシュバッチに含まれる場合や部分リフレッシュ範囲外になる場合にリフレッシュされていなかった問題、また MV のバージョンマップがリセットされた後（例えば非アクティブ化、ベーステーブルの再作成、または `REFRESH ON_CHANGE` によって）、空になったベースパーティションに対応する MV パーティションがリフレッシュされていなかった問題。このような MV は古い行を保持し続ける可能性がありましたが、次回のリフレッシュで修正されます。[#81187](https://github.com/StarRocks/starrocks/pull/81187) [#81192](https://github.com/StarRocks/starrocks/pull/81192)
- 共有データの主キー復旧に関する問題：同一パブリッシュ内の他のルックアップが、復旧によって破棄された削除ベクトルを依然として読み取っていた問題、複数ステートメントトランザクションのバッチ適用が主キーの不整合時に復旧されていなかった問題、および Compaction によって引き継がれた del ファイルが復旧後に再生されていた問題。これらにより、1 つのキーに対して 2 つの有効な行が残る可能性がありました。[#81204](https://github.com/StarRocks/starrocks/pull/81204) [#81206](https://github.com/StarRocks/starrocks/pull/81206) [#81250](https://github.com/StarRocks/starrocks/pull/81250)
- `bool_or` は、例えば集計のスピルが強制された場合などに、マージ時に中間列内の NULL を処理していませんでした。[#81237](https://github.com/StarRocks/starrocks/pull/81237)
- Trino の `TIMESTAMP WITH TIME ZONE` リテラルのタイムゾーンの方向が逆になっていました。以前の結果は誤っていたため、アップグレード後に結果が変わります。[#81256](https://github.com/StarRocks/starrocks/pull/81256)
- アクティブ化が失敗した際に `Can not active materialized view` メッセージが失われていました。[#81258](https://github.com/StarRocks/starrocks/pull/81258)
- double または float から `DECIMAL` への `CAST` は、aarch64 と x86 で末尾の桁が異なる結果を返していました。aarch64 での結果はアップグレード後に変わります。[#81261](https://github.com/StarRocks/starrocks/pull/81261)
- `convert_tz` は、結果が `DATETIME` の範囲を超えた場合に無効な値を返していました。現在は NULL を返すようになったため、アップグレード後に結果が変わります。[#81264](https://github.com/StarRocks/starrocks/pull/81264)
- 共有データの schema change がインデックスを入れ替えた際、`lastSchemaUpdateTime` の更新が遅すぎたため、並行クエリの再プランニングが失敗していました。[#81363](https://github.com/StarRocks/starrocks/pull/81363)
- `SELECT` は、Ranger サービス定義においてビューおよびマテリアライズドビューに対して付与できませんでした。[#81400](https://github.com/StarRocks/starrocks/pull/81400)
- `UnionToValuesRule` は、UNION をマージする際に値の出力順序を無視していました。[#81420](https://github.com/StarRocks/starrocks/pull/81420)

## 4.0.17 {/* #4017 */}

リリース日：2026 年 10 月 24 日

### 動作の変更 {/* #behavior-changes */}

- 認証情報の値は、BE の `/varz` エンドポイント、`information_schema.be_configs`、FE の `ADMIN SHOW FRONTEND CONFIG` 出力および `/variable` エンドポイント、BE の HTTP リクエストログ、さらに BE の `/api/update_config`、BE の `/api/_set_config`、`ADMIN SET FRONTEND CONFIG` がエコーバックする値において、マスクされるようになりました。[#80040](https://github.com/StarRocks/starrocks/pull/80040) [#80097](https://github.com/StarRocks/starrocks/pull/80097) [#80203](https://github.com/StarRocks/starrocks/pull/80203) [#80280](https://github.com/StarRocks/starrocks/pull/80280) [#80444](https://github.com/StarRocks/starrocks/pull/80444) [#80492](https://github.com/StarRocks/starrocks/pull/80492)
- 機密性のあるクエリパラメータは、HTTP レイヤーがログに記録するリクエスト URI に書き込まれなくなり、リクエスト URI はそれを処理するアクションと同じクエリパーサーでサニタイズされるようになりました。[#80515](https://github.com/StarRocks/starrocks/pull/80515) [#80461](https://github.com/StarRocks/starrocks/pull/80461)
- FE の Web コンソール（共有テーブルレンダラー、`/query`、`/system`、および管理者やホストが提供する値）に表示される値は、HTML エンコードされるようになり、`/system` ページは生の proc パスを参照するようになりました。[#80565](https://github.com/StarRocks/starrocks/pull/80565) [#80582](https://github.com/StarRocks/starrocks/pull/80582) [#80639](https://github.com/StarRocks/starrocks/pull/80639) [#80648](https://github.com/StarRocks/starrocks/pull/80648) [#80656](https://github.com/StarRocks/starrocks/pull/80656)
- FE の `/dump`、`/dump_starmgr`、`/service_id` エンドポイントは、管理者チェックを適用するようになりました。[#80701](https://github.com/StarRocks/starrocks/pull/80701) [#80749](https://github.com/StarRocks/starrocks/pull/80749)
- `lookup_string` は、SQL インジェクションを防ぐために、呼び出し元の ID で内部クエリを実行し、引数をエスケープするようになりました。[#79959](https://github.com/StarRocks/starrocks/pull/79959) [#79991](https://github.com/StarRocks/starrocks/pull/79991)
- tablet メタデータダンプエンドポイント `/api/cloudnative/dump_tablet_metadata` は、選択された CN のローカルキャッシュにすでに存在するメタデータに限定されるようになりました。[#78449](https://github.com/StarRocks/starrocks/pull/78449)
- BE 設定 `spill_max_dir_bytes_ratio` のデフォルト値が `0.8` から `0.5` に引き下げられ、`storage_root_path` と共有されるディスク上のスピルがディスク容量の 50% に制限されるようになりました。[#80189](https://github.com/StarRocks/starrocks/pull/80189)
- 明示的な `CAST(x AS CHAR(N))` は、MySQL と一致するように、結果を最初の `N` 文字に切り詰めるようになりました。[#75909](https://github.com/StarRocks/starrocks/pull/75909)
- `yearweek(str_to_date('0000-01-00', '%Y-%m-%d'))` および月または日がゼロである類似の入力は、ASAN/デバッグビルドで BE をクラッシュさせる代わりに `NULL` を返すようになりました。[#78358](https://github.com/StarRocks/starrocks/pull/78358)
- `LIMIT` オフセットが結果の末尾を超えている `SHOW` ステートメントは、行を返さなくなりました。[#79764](https://github.com/StarRocks/starrocks/pull/79764)
- `SHOW ALTER TABLE OPTIMIZE ... ORDER BY` は、`SHOW ALTER TABLE COLUMN` の列ではなく、自身の結果の列に対して列を解決するようになりました。[#79687](https://github.com/StarRocks/starrocks/pull/79687)
- proc ディレクトリに裏付けられた `SHOW` ステートメントは、各行の幅が列ヘッダーと一致することを確認するようになりました。[#79619](https://github.com/StarRocks/starrocks/pull/79619)
- `sys.fe_memory_usage` は、クエリ時に空のマップを読み取る代わりに、メモリ使用量を収集して埋められるようになりました。[#79809](https://github.com/StarRocks/starrocks/pull/79809)
- `COM_STMT_CLOSE` は、ステートメント ID をリトルエンディアン順で読み取るようになったため、クローズされたプリペアドステートメントは保持されるのではなく、接続から解放されるようになりました。[#79860](https://github.com/StarRocks/starrocks/pull/79860)
- `SET_VAR` ヒントを通じて設定された `custom_query_id` は、監査ログに記録されるようになりました。[#79871](https://github.com/StarRocks/starrocks/pull/79871)
- `NOT` では NGRAMBF プッシュダウンが無効化されたため、`NOT LIKE` は述語を満たすページをもはや除外しなくなりました。[#79243](https://github.com/StarRocks/starrocks/pull/79243)
- トランザクション Stream Load エンドポイントは、非 boolean の `partial_update` ヘッダーを `false` として扱う代わりに、拒否するようになりました。[#79350](https://github.com/StarRocks/starrocks/pull/79350)
- 非正の `compact_threads` 値は、CN をクラッシュさせる代わりに拒否されるようになりました。[#79641](https://github.com/StarRocks/starrocks/pull/79641)
- 主キーの tablet を削除しても、`primary_key_table_error_state_total` が増加しなくなりました。[#79558](https://github.com/StarRocks/starrocks/pull/79558)
- `enable_short_circuit` の場合、`IN` リストがキーを繰り返すポイントルックアップは、行を 1 回だけ返すようになりました。[#80318](https://github.com/StarRocks/starrocks/pull/80318)
- サポートされていない型のブルームフィルター列は、後で schema change を失敗させる代わりに、列の型が変更された時点で拒否されるようになりました。[#80871](https://github.com/StarRocks/starrocks/pull/80871)
- analyze ジョブは、1 つのテーブルが失敗した時点でそのラウンドを終了する代わりに、残りのテーブルの収集を続けるようになりました。[#81028](https://github.com/StarRocks/starrocks/pull/81028)
- マテリアライズドビュー（MV）の動作変更：`lastRefreshTime` はリプレイ時に再計算されるのではなくログに記録されるようになり、バージョンマップの修復が物理パーティション ID のルックアップによってスキップされなくなり、リストパーティションのずれが実テーブルと比較されるようになり、削除されたベースパーティションより長く存続した MV パーティションがリフレッシュされるようになり、レガシーな MV タスク `postRun` はリフレッシュ中に無視されるようになり、適応的パーティションリフレッシュが cloud ネイティブテーブルをサポートするようになりました。[#78467](https://github.com/StarRocks/starrocks/pull/78467) [#78469](https://github.com/StarRocks/starrocks/pull/78469) [#78470](https://github.com/StarRocks/starrocks/pull/78470) [#79057](https://github.com/StarRocks/starrocks/pull/79057) [#79943](https://github.com/StarRocks/starrocks/pull/79943) [#80270](https://github.com/StarRocks/starrocks/pull/80270)
- インラインサービスアカウントキーを使用した GCS Broker Load が、gcs-connector 3.x で動作するようになりました。[#78649](https://github.com/StarRocks/starrocks/pull/78649)
- 失敗したマルチテーブルトランザクションの stream load のコミットが、正しくエラーを報告するようになりました。[#80351](https://github.com/StarRocks/starrocks/pull/80351)
- LDAP グループプロバイダーは、FE の再起動後や Active Directory がリファラルを返した場合でも使用可能な状態を維持します。[#80361](https://github.com/StarRocks/starrocks/pull/80361)
- Ranger の監査設定が壊れていても catalog のアクセスが失敗しなくなり、Solr の監査に必要な ZooKeeper クラスが FE に同梱されるようになりました。[#81075](https://github.com/StarRocks/starrocks/pull/81075) [#77294](https://github.com/StarRocks/starrocks/pull/77294)
- 独立したベクトルインデックスファイルが、rowset の移行時にコピーされるようになりました。[#80391](https://github.com/StarRocks/starrocks/pull/80391)
- `datacache_block_buffer_enable` が `false` の場合にピアキャッシュデータが出力にコピーされるようになり、メモリキャッシュの書き込みが空き領域に対して行われる場合はエビクト確率に関係なく受け入れられるようになりました。[#80438](https://github.com/StarRocks/starrocks/pull/80438) [#80542](https://github.com/StarRocks/starrocks/pull/80542)
- ソースが 32,767 を超える場合でも、主キーテーブルの Compaction が行ソースマスクをオーバーフローさせなくなりました。[#80472](https://github.com/StarRocks/starrocks/pull/80472)
- 内部統計の DML が独自のコンテキストをバインドするようになったため、external catalog セッション内の `DROP STATS` が `Unknown database '_statistics_'` を報告しなくなりました。[#80473](https://github.com/StarRocks/starrocks/pull/80473)
- ドライバと Operator がインスタンス化される前にドライバの容量が予約されるようになったため、制限を超えるフラグメントは割り当てが行われる前に拒否されるようになりました。[#80495](https://github.com/StarRocks/starrocks/pull/80495)
- 表示可能な DELETE トランザクションが適用された際に `hasDelete` が復元されるようになりました。[#80592](https://github.com/StarRocks/starrocks/pull/80592)
- FE の brpc クライアントが `com.starrocks:jprotobuf-rpc-core` を使用するようになったため、`OutOfMemoryError` によってイベントループが停止したままになったり、`exec_plan_fragment` リクエストがタイムアウトいっぱいまで待たされたりすることがなくなりました。[#80684](https://github.com/StarRocks/starrocks/pull/80684)
- 互いに依存する重い式がプッシュダウンされなくなりました。[#80710](https://github.com/StarRocks/starrocks/pull/80710)
- `/greplog` が、年を先頭に含む glog エントリをサポートするようになりました。[#80990](https://github.com/StarRocks/starrocks/pull/80990)

### 改善 {/* #improvements-1 */}

- テーブルごとに自動統計収集をオプトアウトできるようになりました。[#81027](https://github.com/StarRocks/starrocks/pull/81027)
- フラグメントのプランは、その all インスタンスリクエストに対して1度だけシリアライズされるようになりました。[#80716](https://github.com/StarRocks/starrocks/pull/80716)

### バグ修正 {/* #bug-fixes-1 */}

以下の問題が修正されました：

- マテリアライズドビューのリフレッシュに関する問題：Paimon のパーティションキャッシュがテーブルを区別していなかったため、MV のリフレッシュが複数のテーブルにまたがる場合に誤った結果が生じていました。[#61763](https://github.com/StarRocks/starrocks/pull/61763)
- MV バージョンマップ、ベーステーブルのパーティション変動、バッチリフレッシュ、非アクティブ化のジャーナリング、タスクスケジューリング、ロックタイムアウト、共有データのベースパーティションバージョン、`TRUE` の透過的な書き換え、アーカイブされたタスク実行履歴に関するマテリアライズドビューの問題。[#79945](https://github.com/StarRocks/starrocks/pull/79945) [#80893](https://github.com/StarRocks/starrocks/pull/80893) [#80944](https://github.com/StarRocks/starrocks/pull/80944) [#81030](https://github.com/StarRocks/starrocks/pull/81030) [#81033](https://github.com/StarRocks/starrocks/pull/81033) [#81034](https://github.com/StarRocks/starrocks/pull/81034) [#81036](https://github.com/StarRocks/starrocks/pull/81036) [#81088](https://github.com/StarRocks/starrocks/pull/81088)
- MV の書き換えによって集計がプロジェクションに残されてしまい、`Vectorized engine does not support the operator, node_type: 0` でクエリが失敗することがありました。[#79611](https://github.com/StarRocks/starrocks/pull/79611)
- プランナー、`ALTER VIEW`、`INSERT OVERWRITE`、MV リフレッシュ、その他の FE メタデータパスにおけるメタデータロックの競合と抜け漏れ。[#80784](https://github.com/StarRocks/starrocks/pull/80784) [#80786](https://github.com/StarRocks/starrocks/pull/80786) [#80891](https://github.com/StarRocks/starrocks/pull/80891) [#80892](https://github.com/StarRocks/starrocks/pull/80892) [#80943](https://github.com/StarRocks/starrocks/pull/80943) [#81037](https://github.com/StarRocks/starrocks/pull/81037)
- Ranger 認可が有効な場合、データベース全体の読み取りロックが原因で `information_schema.views` クエリが失敗していました。[#78344](https://github.com/StarRocks/starrocks/pull/78344)
- 主キーテーブルの列チェックが、生成列を考慮できていませんでした。[#69054](https://github.com/StarRocks/starrocks/pull/69054)
- Iceberg の問題：decimal のマニフェスト境界が最小長の2の補数形式でエンコードされるようになった、SQL のダイアレクトが Trino の場合に time travel が維持されるようになった、テーブルキャッシュのリフレッシュが同時発生する無効化を上書きしなくなった、メタデータキャッシュのエグゼキューターと REST catalog がシャットダウン時にクローズされるようになった、リスト中に削除されたネストされた REST ネームスペースがスキップされるようになった。[#78456](https://github.com/StarRocks/starrocks/pull/78456) [#79171](https://github.com/StarRocks/starrocks/pull/79171) [#79968](https://github.com/StarRocks/starrocks/pull/79968) [#80598](https://github.com/StarRocks/starrocks/pull/80598) [#80712](https://github.com/StarRocks/starrocks/pull/80712) [#80846](https://github.com/StarRocks/starrocks/pull/80846)
- Hive の問題：`INSERT` がソース行を見逃さなくなり、`SELECT *` がリソースマッピングの Hive 列を削除しなくなりました。[#81032](https://github.com/StarRocks/starrocks/pull/81032)
- Parquet、ORC、CSV の読み取りパスにおけるデータ駆動型の割り当てが、クエリのメモリ制限によって制限されるようになりました。[#78573](https://github.com/StarRocks/starrocks/pull/78573)
- Parquet のネスト型に関するスキーマ解決、推論、ライター、リーダーのエッジケース、および符号なし `char` を持つプラットフォームにおける ORC の `TINYINT` 最小／最大統計。[#80085](https://github.com/StarRocks/starrocks/pull/80085) [#81086](https://github.com/StarRocks/starrocks/pull/81086)
- `enclose` または `escape` が設定されている場合、CSV ファイルがバイト範囲に分割されなくなりました。[#80386](https://github.com/StarRocks/starrocks/pull/80386)
- `INSERT INTO FILES` が、CSV へのアンロード時に出力列名の重複を許可するようになりました。[#79897](https://github.com/StarRocks/starrocks/pull/79897)
- `INSERT OVERWRITE` が、コミット時にソースパーティションが存在しない場合に明確なエラーを報告するようになりました。[#79902](https://github.com/StarRocks/starrocks/pull/79902)
- JSON の拡張列が、共有 catalog テーブルに登録されなくなりました。これにより `INSERT ... SELECT` や MV リフレッシュ中に BE がクラッシュし、catalog の状態が破損することがありました。[#78611](https://github.com/StarRocks/starrocks/pull/78611)
- 共有データの txn ログ読み取りで破損が検出された場合に、破損したローカルキャッシュが破棄されるようになりました。[#78733](https://github.com/StarRocks/starrocks/pull/78733)
- GTID とパーティションバージョンのエポックが、leader FE でのみ生成されるようになりました。[#78799](https://github.com/StarRocks/starrocks/pull/78799)
- リモート読み取り失敗後の共有バッファの再利用、およびキャッシュエビクション時のファイルシステム接続。[#79965](https://github.com/StarRocks/starrocks/pull/79965) [#80087](https://github.com/StarRocks/starrocks/pull/80087)
- BE または CN のクラッシュおよびハング：キャンセルされたスピル可能なハッシュジョインのプローブ、BE が終了できなくなるキャンセルされたロードスピルのマージタスク、null のみの定数グループ化キーを持つ `CUBE`、BE 起動失敗時の `MemSpaceMonitor`、`convert_hash_set_to_chunk` の読み取りオーバーフロー、32ビットのバイナリオフセットを超えるハッシュジョインパーティション、ローカル交換で失われた sink のウェイクアップ、主キーの `get_compaction_status` の競合、リークした `MultiGet` インデックスブロックイテレーター。[#79085](https://github.com/StarRocks/starrocks/pull/79085) [#79360](https://github.com/StarRocks/starrocks/pull/79360) [#79499](https://github.com/StarRocks/starrocks/pull/79499) [#79691](https://github.com/StarRocks/starrocks/pull/79691) [#80709](https://github.com/StarRocks/starrocks/pull/80709) [#80489](https://github.com/StarRocks/starrocks/pull/80489) [#80547](https://github.com/StarRocks/starrocks/pull/80547) [#80167](https://github.com/StarRocks/starrocks/pull/80167) [#79380](https://github.com/StarRocks/starrocks/pull/79380)
- `EvHttpServer` が、シャットダウン時に無関係なファイルディスクリプタをクローズしていました。[#79699](https://github.com/StarRocks/starrocks/pull/79699)
- メモリテーブルが、行数制限に対して受け取った行のみをカウントするようになりました。[#79705](https://github.com/StarRocks/starrocks/pull/79705)
- `QueryCumulativeCpuTime` と `QuerySpillBytes` が、フラグメントインスタンスごとに1回だけカウントされていました。[#79774](https://github.com/StarRocks/starrocks/pull/79774)
- 主キーの distinct 書き換えが、他の集計を削除しなくなりました。[#79895](https://github.com/StarRocks/starrocks/pull/79895)
- 外部ジョインは変換され、NULL 拒否、`LIMIT`、top-n、ウィンドウ、`ASOF` ジョイン、ジョイン並べ替えが存在する場合でも、フィルタとジョイン述語が正しく保持されます。[#79974](https://github.com/StarRocks/starrocks/pull/79974) [#80303](https://github.com/StarRocks/starrocks/pull/80303) [#80510](https://github.com/StarRocks/starrocks/pull/80510) [#80511](https://github.com/StarRocks/starrocks/pull/80511)
- NULL を通過するランタイムフィルタは、null化されたグルーピングキーに対して `RepeatNode` の下にプッシュされなくなりました。[#80051](https://github.com/StarRocks/starrocks/pull/80051)
- ウィンドウ関数のエラーは、分析結果のチャンクが公開される前にチェックされるようになりました。[#81022](https://github.com/StarRocks/starrocks/pull/81022)
- ジョインおよびレンジ述語の基数推定。[#80242](https://github.com/StarRocks/starrocks/pull/80242)
- 統計情報の問題：未ロードまたは失敗した統計情報が統計情報なしとしてキャッシュされなくなり、クリーニングが必要なテーブルがない場合に `AnalyzeMgr.clearStalePartitionStats` が `IllegalStateException` をスローしなくなり、コネクタのクエリによってトリガーされる分析が実行中のタスクをリークしなくなりました。[#80236](https://github.com/StarRocks/starrocks/pull/80236) [#80265](https://github.com/StarRocks/starrocks/pull/80265) [#80329](https://github.com/StarRocks/starrocks/pull/80329)
- 完了したトランザクションは `finalStatusTransactionStateDeque` に1回だけキューイングされるようになり、0行のコミットがテーブル全体をロードされた行としてカウントしなくなりました。[#79988](https://github.com/StarRocks/starrocks/pull/79988) [#80182](https://github.com/StarRocks/starrocks/pull/80182)
- `LIMIT` を伴う `information_schema.columns` は、クエリ対象の catalog から回答されるようになりました。[#80448](https://github.com/StarRocks/starrocks/pull/80448)
- ID を伴わない `CANCEL ALTER TABLE ROLLUP` は、all のロールアップジョブをキャンセルするようになりました。[#80450](https://github.com/StarRocks/starrocks/pull/80450)
- brpc future のタイムアウト契約が復元されました。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- プライマリインデックスキャッシュは、`update_memory_limit_percent` によって正しくリサイズされるようになりました。[#81067](https://github.com/StarRocks/starrocks/pull/81067)
- StarOS と starlet を v4.0.9 にアップグレードしました。[#80376](https://github.com/StarRocks/starrocks/pull/80376)
- ZooKeeper のバージョン競合を修正しました。[#79718](https://github.com/StarRocks/starrocks/pull/79718)
- 依存関係のバージョンアップによって修正されたセキュリティ脆弱性：ZooKeeper を 3.8.7 および 3.9.6 に、ブローカーの Tomcat を 9.0.121 に、BouncyCastle を 1.86 に、jackson を 2.21.7 に、zstd-jni を 1.5.7-15 に、parquet を 1.18.1 に、lz4-java を 1.11.4 にそれぞれ更新しました。[#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#80248](https://github.com/StarRocks/starrocks/pull/80248) [#80319](https://github.com/StarRocks/starrocks/pull/80319)

## 4.0.16 {/* #4016 */}

リリース日：2026年9月30日

### 動作の変更 {/* #behavior-changes-1 */}

- AWS SDK のデフォルトの HTTP クライアントが Poco から SDK 独自のクライアントに戻されました：`enable_poco_client_for_aws_sdk` のデフォルトは `false` になりました。以前の動作を復元するには `true` に設定してください。[#78375](https://github.com/StarRocks/starrocks/pull/78375)
- jemalloc の専用オーバーサイズアリーナがデフォルトで有効になったため、大きなアロケーションが呼び出し元スレッドの CPU ごとのアリーナに配置されなくなりました。これにより大きなバッファの再利用が改善され、断片化が減少し、BE および CN のメモリがアリーナ間でどのように分散されるかが変わります。[#78396](https://github.com/StarRocks/starrocks/pull/78396)
- 結合トランザクションログが完全に書き込まれていない共有データトランザクションは、コミットしてから `txn log list does not contain txn log of tablet` で永久にパブリッシュに失敗する代わりに、コミット時点で拒否されるようになりました。`replication_num` は共有データの書き込みクォーラムを弱めなくなりました。[#78162](https://github.com/StarRocks/starrocks/pull/78162)
- 共有データパーティションは、バッチパブリッシュの中間バージョンを経由せずに直接最終バージョンに進むようになったため、クエリが tablet メタデータオブジェクトを持たない中間バージョンを要求することがなくなりました。これは `The specified key does not exist` として表面化していました。[#79175](https://github.com/StarRocks/starrocks/pull/79175)
- 失敗し続ける共有データパブリッシュは、試行のたびに `previous publish version task has not finished` メッセージを出力する代わりに、バックオフしてリトライのログ出力をスロットリングするようになりました。これにより、障害発生時に FE リーダーの CPU とログ量を圧迫することがなくなりました。[#79299](https://github.com/StarRocks/starrocks/pull/79299)
- ユーザーエラーによってキャンセルされた共有データのロードは、派生した `AsyncDeltaWriter has been closed` ではなく、そのエラー自体を報告するようになりました。[#78632](https://github.com/StarRocks/starrocks/pull/78632)
- HDFS ファイルはクローズされる前に `hsync` されなくなりました。この `hsync` は、別の変更によってすでに修正されていたクラッシュを回避するための回避策であり、クローズのたびに各 DataNode レプリカに対して `fsync()` を強制していました。[#78864](https://github.com/StarRocks/starrocks/pull/78864)
- NULL を過少に報告する Parquet の `null_count` は、デコードおよびプルーニング時にそのまま信用されなくなりました。古いバージョンの parquet-mr によって書き込まれたファイルは、以前は破損した値を返したり行をドロップしたりしていました。[#78329](https://github.com/StarRocks/starrocks/pull/78329)
- `!=`、`NOT IN`、`IS NOT NULL` のリストパーティションプルーニングは、値のリストに `NULL` も含まれているという理由だけでマルチバリューパーティションを破棄しなくなりました。そのようなテーブルに対するクエリ（ジョインキー上で `IS NOT NULL` を導出するジョインを含む）は、以前は失われていた非 null の行を返すようになりました。[#78946](https://github.com/StarRocks/starrocks/pull/78946)
- バッチ DDL は、正当な `DATE` の値である年 `0000` から始まる日付レンジパーティションを構築できるようになりました。そのようなステートメントは以前は `the range of the partition is invalid` で失敗していました。[#78746](https://github.com/StarRocks/starrocks/pull/78746)
- シリアライズされた日時パーティション境界は、マイクロ秒を保持するようになりました。以前は演算子優先順位のエラーにより、小数秒がシフト後の値ではなくシフト距離に加算されており、境界が破損してメタデータの再生がブロックされる可能性がありました。[#78922](https://github.com/StarRocks/starrocks/pull/78922)
- `max_partitions_in_one_batch` およびパーティション数の上限は、手元のリクエストがこれから作成しようとしているパーティションをカウントするようになりました。過大なバッチは、受け入れられたあとに後続のバッチだけが失敗する代わりに、事前に拒否されるようになりました。[#79379](https://github.com/StarRocks/starrocks/pull/79379)
- ストリーミング集計のチューニングは、`HAVING` の後に残った行数ではなく、group-by の基数によって駆動されるようになりました。そのため、`HAVING` 句がほとんどのグループをフィルタリングで除外するクエリでも、ローカルの事前集計が失われなくなりました。[#79064](https://github.com/StarRocks/starrocks/pull/79064)
- 外部 Iceberg テーブルまたは Hive テーブル、あるいは `FILES()` テーブル関数を対象とする DML、および非同期マテリアライズドビューのリフレッシュについて、監査ログの行に `scanBytes`、`scanRows`、`returnRows`、`cpuCostNs`、`memCostBytes` が含まれるようになりました。これらのフィールドは以前は `0` を報告していました。[#74072](https://github.com/StarRocks/starrocks/pull/74072) [#74954](https://github.com/StarRocks/starrocks/pull/74954)
- `information_schema.materialized_views` および `SHOW MATERIALIZED VIEWS` を埋める際に発行される内部クエリは、`statistic_collect_query_timeout`（デフォルトは1時間）ではなく、外側のステートメントの `query_timeout` によって制限されるようになりました。そのため、そのようなステートメントが自身のタイムアウトを大幅に超えてハングすることがなくなりました。[#77585](https://github.com/StarRocks/starrocks/pull/77585)
- SQL のブラックリスト検証は、マッチング中にグローバル読み取りロックを保持しなくなったため、コストの高いパターンや同時実行される `ADD`/`DELETE SQLBLACKLIST` が、SQL のエントリポイントですべてのクエリを停止させることがなくなりました。[#78476](https://github.com/StarRocks/starrocks/pull/78476)
- `paimon.option.cache-enabled = false` は再び Paimon のメタデータキャッシュを無効化します。[#78271](https://github.com/StarRocks/starrocks/pull/78271)
- Paimon catalog に対するバックグラウンドのメタデータリフレッシュは、サイクルごとにウェアハウス全体を列挙して再ロードする代わりに、最近アクセスされ、かつ変更があったテーブルのみを対象とするようになりました。StarRocks が一度もクエリしたことのないテーブルはリフレッシュされなくなりました。[#78057](https://github.com/StarRocks/starrocks/pull/78057)
- Paimon テーブルの `VARCHAR` 列は、不正な長さではなく、Paimon スキーマで宣言された長さを報告するようになりました。[#68383](https://github.com/StarRocks/starrocks/pull/68383)
- Iceberg REST catalog に対する `ALTER TABLE ... RENAME` が、`NullPointerException` で失敗しなくなりました。[#76498](https://github.com/StarRocks/starrocks/pull/76498)
- `DECIMAL` パーティションフィールドを持つ、または null の `timestamptz` パーティション値を持つ Iceberg テーブルの `$partitions` メタデータテーブルを読み取る際に、`NullPointerException` で失敗しなくなりました。[#77742](https://github.com/StarRocks/starrocks/pull/77742)
- 多数の古いパーティションを持つテーブルが、統計情報の健全性を `1.0` 付近に固定されたまま報告することがなくなり、本来トリガーされるべきときに自動 ANALYZE がトリガーされるようになりました。以前は健全と見なされていたテーブルが、再分析される場合があります。[#76927](https://github.com/StarRocks/starrocks/pull/76927)
- `#` のような特殊文字を名前に含む列は、`ParsingException` によって低基数辞書収集クエリを失敗させなくなりました。生成されるエイリアスは引用符で囲まれます。[#77132](https://github.com/StarRocks/starrocks/pull/77132)
- group-by キーで別の `GROUPING SETS` 集計とジョインされた場合、プランニング時に `no executable plan for this sql` で失敗しなくなりました。[#77296](https://github.com/StarRocks/starrocks/pull/77296)
- `encode_sort_key` は、単一の格納された要素をすべての行バッファに書き込む代わりに、定数引数を行ごとに1回展開するようになりました。[#77847](https://github.com/StarRocks/starrocks/pull/77847)
- Leader FE に転送されたステートメントは、AST から再構築された形式ではなく、監査ログとクエリプロファイルに元の SQL テキストを保持するようになりました。[#77982](https://github.com/StarRocks/starrocks/pull/77982)
- FE ごとの24ビットカウンターをラップする接続 ID が、アクティブな接続と衝突しなくなりました。以前はこの衝突により古いセッションが隠蔽され、グローバルおよびユーザーごとの接続カウントがずれていました。[#78217](https://github.com/StarRocks/starrocks/pull/78217)
- tablet スキーマに存在しない列があっても、述語のプッシュダウン中に BE が異常終了しなくなりました。その述語は単にプッシュダウンされません。[#79234](https://github.com/StarRocks/starrocks/pull/79234)
- `OlapTableSink` の初期化に失敗した場合、部分的に初期化されたシンクが完全なクローズ処理を通らなくなりました。以前は作成されたことのない状態を参照して BE が異常終了する可能性がありました。代わりに元の初期化エラーが返されます。[#79370](https://github.com/StarRocks/starrocks/pull/79370)
- ショートキーインデックスページのジオメトリが32ビットオーバーフローなしで検証されるようになりました。これにより、破損したページフッターはラップしてヒープ範囲外書き込みを引き起こす代わりに、拒否されるようになりました。[#79048](https://github.com/StarRocks/starrocks/pull/79048)
- TLS ハンドシェイクがタイムアウトした HTTPS リクエストが、接続済みとみなされて同じソケットで再試行されることがなくなりました。停滞したリクエストは、`connect_timeout` に加えて2回の受信タイムアウトを待つのではなく、約1回のタイムアウト後に失敗するようになりました。[#79369](https://github.com/StarRocks/starrocks/pull/79369)
- 低基数列に対して `ARRAY` または `STRUCT` を返す式が、辞書 ID を操作するように書き換えられなくなりました。以前はフラグメント準備時に BE がクラッシュしていました。[#78488](https://github.com/StarRocks/starrocks/pull/78488)
- `starrocks_fe_max_tablet_compaction_score` は、FE 再起動後も共有なしクラスタ上で正しく報告されるようになりました。アクティブな `get_tablets_info` レスポンスは、最大の tablet コンパクションスコアを持つようになりました。[#78496](https://github.com/StarRocks/starrocks/pull/78496)
- FE の機能ログファイルは、一般ログディレクトリではなく `feature_log_dir` の下に書き込まれるようになりました。[#77221](https://github.com/StarRocks/starrocks/pull/77221)
- 末尾に改行のない最終行の `be.conf` および `fe.conf` エントリが、黙って破棄されるのではなく読み取られるようになりました。[#78065](https://github.com/StarRocks/starrocks/pull/78065)

### 改善 {/* #improvements-2 */}

- マテリアライズドビューの Fast Schema Evolution をサポートしました。[#67915](https://github.com/StarRocks/starrocks/pull/67915)
- グルーピングセットのプッシュダウンルールを、`MAX`、`MIN`、`SUM` に加えて `AVG` と `COUNT` にも拡張しました。これにより、3階層を超える `ROLLUP`、`CUBE`、`GROUPING SETS` クエリが高速化されます。[#77832](https://github.com/StarRocks/starrocks/pull/77832)
- レイクセグメントメタデータキャッシュの前段にあったプロセス全体のロックを削除し、シャード化された LRU キャッシュ自身にロック処理を任せるようにしました。[#78260](https://github.com/StarRocks/starrocks/pull/78260)
- Compaction とレプリケーションは、rowset を `compaction_inputs` にアーカイブする際、決して読み取られない `delete_predicate` を破棄するようになりました。これにより、共有データクラスタにおける tablet メタデータの肥大化を発生源で回収できます。[#76870](https://github.com/StarRocks/starrocks/pull/76870)
- all のスピル可能なオペレーター全体のスピル活動を集計するサーバーレベルのスピルメトリクスを追加し、ローカルおよびリモートのストレージバックエンド別に内訳を表示できるようにしました。[#71827](https://github.com/StarRocks/starrocks/pull/71827)
- リーダー FE のゲージ `max_journal_replay_lag` を追加しました。これは、最も遅れている follower または observer が、再生済みジャーナル ID の観点でリーダーにどれだけ遅れているかを報告します。[#78382](https://github.com/StarRocks/starrocks/pull/78382)
- BE または CN の起動時に指定された jemalloc のランタイムオプションが、`jemalloc_conf` 設定項目を通じて参照できるようになり、`dirty_decay_ms` や `muzzy_decay_ms` などの可変オプションは、再起動なしでランタイム中に変更できるようになりました。[#75344](https://github.com/StarRocks/starrocks/pull/75344) [#78333](https://github.com/StarRocks/starrocks/pull/78333)
- jemalloc の可観測性を拡張しました。dirty および muzzy ページのメトリクスを追加し、メタデータ合計を extent メタデータと rtree に分解し、`be.INFO` に `stats.mapped` と `stats.retained` をダンプするようにし、`/memz` が jemalloc 自身の統計オプションを受け取れるようにして、稼働中の BE からアリーナごとのセクションと extent サイズクラス別の内訳に到達できるようにしました。[#78159](https://github.com/StarRocks/starrocks/pull/78159) [#78225](https://github.com/StarRocks/starrocks/pull/78225) [#78320](https://github.com/StarRocks/starrocks/pull/78320) [#79090](https://github.com/StarRocks/starrocks/pull/79090)
- arm64 では、64K ページ版に加えて4K ページ版の jemalloc も構築され、ランタイムで選択されるようになりました。これにより、一般的な4K ページカーネル上で64K ページ粒度によるメモリオーバーヘッドを回避できます。jemalloc ライブラリは、ランタイムでのシンボリックリンク操作ではなく、`LD_LIBRARY_PATH` を通じて選択される専用ディレクトリに配置されるようになりました。[#77886](https://github.com/StarRocks/starrocks/pull/77886) [#67667](https://github.com/StarRocks/starrocks/pull/67667)

### バグ修正 {/* #bug-fixes-2 */}

以下の問題が修正されました：

- `SHOW PROFILELIST`、`ANALYZE PROFILE`、`get_query_profile()`、`/api/profile` は、他のユーザーの SQL テキストやプランを含む、キャッシュされたすべてのプロファイルを認証済みの任意のユーザーに返していました。新しい FE 設定 `authorization_enable_query_profile_access_check` により、キャッシュされたプロファイルはそのクエリを実行したユーザーと `SYSTEM OPERATE` の保有者に限定されるようになりました。[#79375](https://github.com/StarRocks/starrocks/pull/79375)
- Ranger モードでは、列の権限チェックが外部テーブル上のビューおよびマテリアライズドビューを正しく処理していませんでした。[#56316](https://github.com/StarRocks/starrocks/pull/56316)
- セキュリティ脆弱性（CVE）に対応しました：Apache Ranger を2.9.0に、Bouncy Castle を1.85に、Apache HttpClient5を5.6.4に、HttpCore を5.4.3に、Netty を4.1.137.Final に、ZooKeeper を3.8.7および3.9.6に、ブローカーの Tomcat を9.0.121に、その commons-lang3を3.20.0にアップグレードし、all の `io.grpc` 成果物を `grpc-bom` に揃えました。テストスコープの jar は java-extensions リーダーライブラリディレクトリに同梱されなくなりました。[#79331](https://github.com/StarRocks/starrocks/pull/79331) [#79538](https://github.com/StarRocks/starrocks/pull/79538) [#77753](https://github.com/StarRocks/starrocks/pull/77753) [#78287](https://github.com/StarRocks/starrocks/pull/78287) [#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#77748](https://github.com/StarRocks/starrocks/pull/77748) [#77171](https://github.com/StarRocks/starrocks/pull/77171) [#77752](https://github.com/StarRocks/starrocks/pull/77752)
- StarOS、starlet、starcache を v4.0.8にアップグレードしました。[#79478](https://github.com/StarRocks/starrocks/pull/79478) [#77717](https://github.com/StarRocks/starrocks/pull/77717)
- `CREATE TABLE AS SELECT` all の認可チェック、`INSERT` プランニング、ビュー展開、権限チェック、`inspect_mv_refresh_info`、`FILES()` スキーマ推論は、FE メタデータロックを保持したまま外部 catalog とのラウンドトリップを行っていたため、メタストアが遅い場合、同じロックを待つすべての DDL が停滞していました。これらの呼び出しは、現在ロックの外側で行われるようになりました。[#79319](https://github.com/StarRocks/starrocks/pull/79319) [#79226](https://github.com/StarRocks/starrocks/pull/79226) [#78772](https://github.com/StarRocks/starrocks/pull/78772)
- `PlannerMetaLocker` は、`lock()` が途中で失敗した場合に、実際にはロックに成功していなかったメタデータのロックを解除していました。[#74041](https://github.com/StarRocks/starrocks/pull/74041)
- `FULL OUTER JOIN ... USING (c1, c2, ...)` は誤った値を返していました：最初の `USING` 列は正しいものの、それ以降の列はすべて前の列の値を引き継いでいました。同じクエリに `ORDER BY <ordinal>` を追加すると、`IndexOutOfBoundsException` で失敗していました。[#79298](https://github.com/StarRocks/starrocks/pull/79298)
- `GROUPING SETS`、`ROLLUP`、または `CUBE` が union に書き換えられた際に `HAVING` 述語が失われ、本来フィルタリングされるべき行がクエリ結果に含まれていました。[#79415](https://github.com/StarRocks/starrocks/pull/79415)
- `GROUP BY ROLLUP(a, b, a)`、および1つのセット内で列を2回指定する `CUBE` または `GROUPING SETS` は、同じキーを2回含むグルーピングセットを生成していました。[#78261](https://github.com/StarRocks/starrocks/pull/78261)
- 集計キーテーブルの上の集計を削除すると、ストレージ層に到達する前にクエリの `LIMIT` が失われ、BE がテーブル全体を読み取っていました。[#79414](https://github.com/StarRocks/starrocks/pull/79414)
- `OR` ジョインを union に分割すると、ブランチの整合性が取れていませんでした。これは、union の出力列と最初のブランチが列 ID 順に並んでいたのに対し、他のブランチは projection map の反復順に従っていたためです。[#79473](https://github.com/StarRocks/starrocks/pull/79473)
- skew-join の書き換えは外部ジョインの保持側を複製していたため、1つの入力行が複数回返されることがあり、実行ごとに結果が変わっていました。この場合、ソルティングはスキップされるようになりました。[#79168](https://github.com/StarRocks/starrocks/pull/79168)
- `OR` の下にあり、そのブランチがビットマップインデックスで部分的にしかカバーされていなかった述語は、ビットマップ範囲が適用された時点で消去されていました。これにより、`(a = 1 AND b = 2) OR (a = 2 AND b = 3)` が `(a = 1, b = 3)` にマッチするような誤検知が発生していました。[#76275](https://github.com/StarRocks/starrocks/pull/76275)
- `OR` サブツリー内の述語でのみ読み取られていた列が、GIN 転置インデックスフィルタリングの後に読み取りセットからプルーニングされてしまい、残った述語が決して読み取られない列に対して評価されていました。[#77659](https://github.com/StarRocks/starrocks/pull/77659)
- 述語なしの `COUNT(*)` が、可視バージョンを一度もカバーしていない tablet の行数から畳み込まれることがありました。これは、ガードが収集サイクルの完了のみを確認しており、その RPC が成功したかどうかを確認していなかったためです。[#77190](https://github.com/StarRocks/starrocks/pull/77190)
- ウィンドウ集計の上にある `SELECT DISTINCT` では、ウィンドウの下での distinct プッシュダウンの後、projection 内の列が欠落していました。[#77218](https://github.com/StarRocks/starrocks/pull/77218)
- ランキングウィンドウの事前集計は、集計ウィンドウとランク関連ウィンドウが同じソートグループに属していない場合にも適用されていました。[#77068](https://github.com/StarRocks/starrocks/pull/77068)
- `bitmap_union_count()` のような常に非NULLの集計に対するウィンドウがその宣言されたNULL許容性を失っていたため、その上での `DISTINCT` や `GROUP BY` が `error nullablel column` で失敗していました。[#79009](https://github.com/StarRocks/starrocks/pull/79009)
- `FOLLOWING` オフセットから開始する分析フレームが現在の行を除外していました。[#77342](https://github.com/StarRocks/starrocks/pull/77342)
- ウィンドウの `PARTITION BY` または `ORDER BY` 句内のサブクエリが `slot type shouldn't be invalid` でプランニングに失敗していました。[#77087](https://github.com/StarRocks/starrocks/pull/77087)
- `Analytor::prepare()` が関数リストを最後の最後にしか埋めていなかったため、途中でエラーが発生するとデストラクタが空のベクタの終端を超えて読み取り、BE がクラッシュしていました。[#77758](https://github.com/StarRocks/starrocks/pull/77758)
- マージフェーズの集計が、すでに置き換え済みの定数引数を再度追加していたため、後続のすべての定数引数が 1 つ右にずれていました。[#77069](https://github.com/StarRocks/starrocks/pull/77069)
- decimal の配列に対する `count()` が `INVALID` という結果タイプを生成し、`slot type shouldn't be invalid` で失敗していました。[#77092](https://github.com/StarRocks/starrocks/pull/77092)
- 複数カラムの `count(DISTINCT)` 用に構築された `if()` が decimal タイプを失っていたため、BE が `DECIMAL(-1,-1)` 型の式を受け取り、異常終了していました。[#77346](https://github.com/StarRocks/starrocks/pull/77346)
- 共通プランの融合が `_if` コンビネータのフォールバックチェックをスキップし、`GROUP BY` ルールが式の一部の子にのみ適用されていたため、`SELECT max(s) LIKE s FROM t` が `Invalid plan` で失敗していました。[#77099](https://github.com/StarRocks/starrocks/pull/77099)
- オプティマイザが解析後に引数を定数に畳み込んだ際、`corr`、`covar_pop`、`covar_samp` が BE をクラッシュさせていました。[#77216](https://github.com/StarRocks/starrocks/pull/77216)
- `percentile_cont` のマージが値ではなく位置によって枯渇を追跡していたため、BE が異常終了する可能性がありました。[#77261](https://github.com/StarRocks/starrocks/pull/77261)
- 集計状態カラムにグローバル辞書が使用され、そのサブフィールドが刈り取られていたため、どちらも down-cast 失敗時に BE を異常終了させていました。[#77096](https://github.com/StarRocks/starrocks/pull/77096) [#77901](https://github.com/StarRocks/starrocks/pull/77901)
- 集計テーブル上の JSON サブフィールド集計が、合成されたサブフィールドカラムに集計タイプが存在しないために、未加工の `NullPointerException` で失敗していました。[#77952](https://github.com/StarRocks/starrocks/pull/77952)
- `CTEAnchor` は、その子が値オペレータである場合に刈り取られておらず、これが `MultiCastPlanFragment don't support return result` として表面化していました。[#64491](https://github.com/StarRocks/starrocks/pull/64491)
- 複製処理がリミットをセットオペレータとして扱っていたため、プランの複製がすべての `LogicalLimit` で `ClassCastException` をスローしていました。[#77692](https://github.com/StarRocks/starrocks/pull/77692)
- UKFK 制約がジョインの並べ替え中に条件付きで収集されていたため、`enable_ukfk_join_reorder` が `NullPointerException` で失敗する可能性がありました。[#77197](https://github.com/StarRocks/starrocks/pull/77197)
- オプティマイザの実行中に colocate グループの安定性が再評価されていたため、colocate テーブルに対するクエリのプランニングが `Cannot invoke "PhysicalPropertySet.equals(Object)" because "enforcedProperty" is null` で失敗する可能性がありました。[#77091](https://github.com/StarRocks/starrocks/pull/77091)
- ローカルシャッフルできないソースを持つブランチが、グループ化された交換を伴わずに colocate 実行グループ内に残っていたため、colocate の `UNION`、`EXCEPT`、または `INTERSECT` がハングする可能性がありました。[#77025](https://github.com/StarRocks/starrocks/pull/77025)
- 非正のランキング述語が TopN にプッシュされ、BE が異常終了していました。[#77445](https://github.com/StarRocks/starrocks/pull/77445)
- 並列ストリーミング distinct インスタンス間で共有されるグローバルリミットが、結果を不正に切り詰めていました。[#77086](https://github.com/StarRocks/starrocks/pull/77086)
- `DeferProjectAfterTopNRule` がスキャンのアクセスパスをカラム ID ではなくカラム名で照合していたため、リネームされたカラムがそのサブフィールドの刈り取りを失っていました。[#77987](https://github.com/StarRocks/starrocks/pull/77987)
- OLAP スキャンの複合タイプが、BE がアクセスパスによって刈り取っていない場合でも狭められていたため、後続のオペレータが BE が一度も実体化していない型からカラムを構築していました。[#77894](https://github.com/StarRocks/starrocks/pull/77894)
- 述語式の再利用によってスキャンから取り出された未使用のサブフィールドスロットがドロップされていなかったため、BE が異常終了していました。[#77456](https://github.com/StarRocks/starrocks/pull/77456)
- `PruneComplexTypeUtil` は、複合カラムに対する `CASE WHEN` のような、記述できない単一の式に遭遇すると、ステートメント内のすべてのカラムについて複合タイプのサブフィールド刈り取りを無効化していました。このフォールバックは、原因となった式のみに限定されるようになりました。[#79181](https://github.com/StarRocks/starrocks/pull/79181)
- スキャンの重い式の結果カラムがスロットの NULL 許容性に正規化されていなかったため、BE がクラッシュしていました。[#77242](https://github.com/StarRocks/starrocks/pull/77242)
- Query Cache が、`SortNode` が生成した `TOPN_FILTER` の下で構築されたエントリを提供する可能性があり、そのダイジェストがスキャンスキーマ、ASOF ジョインの時間条件、ジョイン述語の共通部分式、または ANN 検索仕様をカバーしていなかったため、無関係なクエリ同士が衝突する可能性がありました。[#77404](https://github.com/StarRocks/starrocks/pull/77404) [#77559](https://github.com/StarRocks/starrocks/pull/77559) [#77563](https://github.com/StarRocks/starrocks/pull/77563) [#77565](https://github.com/StarRocks/starrocks/pull/77565) [#77586](https://github.com/StarRocks/starrocks/pull/77586)
- Query Cache は、パーティション化されたハッシュジョインのためにレーンを再利用した際に BE をクラッシュさせ、レーンのジョインのビルド側が空の場合にハングしていました。[#77564](https://github.com/StarRocks/starrocks/pull/77564) [#77571](https://github.com/StarRocks/starrocks/pull/77571)
- 部分的に書き換えられたビューベースのマテリアライズドビュー書き換えがスキャンをインライン展開されたプランに戻した際、ビュースキャンのプロジェクションがドロップされていました。[#77613](https://github.com/StarRocks/starrocks/pull/77613)
- パーティション述語がプッシュダウンされていなかったため、Paimon ベーステーブルに対するマテリアライズドビューのリフレッシュがフルスキャンを実行していました。[#61813](https://github.com/StarRocks/starrocks/pull/61813)
- マテリアライズドビューが `partition_retention_condition` を持つ場合、`REFRESH MATERIALIZED VIEW ... FORCE` は何もリフレッシュせずに黙って成功していました。[#77671](https://github.com/StarRocks/starrocks/pull/77671)
- カラムの最小値 / 最大値統計キャッシュが、パーティションまたはスキーマの DDL によって無効化されていなかったため、古いエントリが無期限に提供される可能性がありました。[#77441](https://github.com/StarRocks/starrocks/pull/77441)
- catalog、データベース、テーブルの名前によってエンコードされた `table_uuid` の主キーが BE の制限を超える場合、外部テーブルのバックグラウンド自動 ANALYZE が `primary key size exceed the limit` で失敗する可能性がありました。`table_uuid` は現在ハッシュ化されるようになりました。[#75735](https://github.com/StarRocks/starrocks/pull/75735)
- `CancelableAnalyzeTask.cancel()` は、アトミックな比較・設定（compare-and-set）を使わずに状態の読み書きを行っていたため、複数の呼び出し元によって獲得される可能性がありました。[#78593](https://github.com/StarRocks/starrocks/pull/78593)
- メタストアまたは AWS Glue がカラム統計情報の読み取り権限を拒否した場合、Hive ファミリの catalog は完全に失敗していましたが、現在は空の統計情報に縮退するようになりました。Glue のカラム統計情報リクエストも `catalogId` を伴うようになったため、クロスアカウントのデプロイメントでは設定された catalog から統計情報を読み取ります。[#78455](https://github.com/StarRocks/starrocks/pull/78455) [#78461](https://github.com/StarRocks/starrocks/pull/78461)
- Elasticsearch 外部テーブルおよび Elasticsearch catalog は、バージョン 8 または 9 を実行しているクラスタを `Unsupported/Unknown ES Cluster version` で拒否しており、また並行クエリが互いのリクエスト URL パラメータを上書きする可能性があり、これが `Column 'id' cannot be resolved` のような無関係な解析エラーとして表面化していました。[#78267](https://github.com/StarRocks/starrocks/pull/78267) [#79391](https://github.com/StarRocks/starrocks/pull/79391)
- Paimon テーブルの `DECIMAL` カラムに対する述語が、カラムの Paimon `DecimalType` ではなく StarRocks タイプファミリのデフォルトの精度とスケールを使用して変換されていたため、リテラルが値を表現できませんでした。[#78760](https://github.com/StarRocks/starrocks/pull/78760)
- Iceberg ビューのメタデータに `default-catalog` が記録されていない場合、およびビュー本体が CTE を参照している場合に、コネクタビュー内のテーブル参照が不正に修飾されていました。[#77887](https://github.com/StarRocks/starrocks/pull/77887)
- ストレージからメタデータファイルが欠落している Iceberg テーブルは、`DROP TABLE IF EXISTS ... FORCE` を使ってもドロップできませんでした。[#77786](https://github.com/StarRocks/starrocks/pull/77786)
- フィルタがパーティション境界と一致しない場合、Iceberg テーブルに対する `ALTER TABLE ... EXECUTE rewrite_data_files() WHERE <filter>` が黙って行を削除していました。[#77797](https://github.com/StarRocks/starrocks/pull/77797)
- エンドポイントが完全な URL として設定されている場合、Hadoop 設定キーにスキームが埋め込まれていたため、Azure Blob の認証情報の検索が失敗していました。エンドポイントは現在、ファイルシステムのオーソリティに正規化されるようになりました。[#78241](https://github.com/StarRocks/starrocks/pull/78241)
- プールされた Poco セッションが再利用された際、オブジェクトストレージリクエスト用に計算された送受信タイムアウトが破棄されていたため、接続タイムアウトのみが適用されていました。[#78361](https://github.com/StarRocks/starrocks/pull/78361)
- コネクタスキャンを通じて `FIXED_LEN_BYTE_ARRAY` として保存された Parquet の `DECIMAL` 列をクエリすると、破損した値が返され、同じクエリの実行ごとに非決定的に行が静かに失われる可能性がありました。[#78685](https://github.com/StarRocks/starrocks/pull/78685)
- 破損した `DELTA_BINARY_PACKED` ページヘッダーは返されずにスローされ、`Status` は例外タイプではないため何もキャッチしませんでした。[#77446](https://github.com/StarRocks/starrocks/pull/77446)
- Parquet デコーダーのスクラッチバッファはスタック上の可変長配列としてサイズ指定されており、大きなデータページによってオーバーフローする可能性がありました。[#77616](https://github.com/StarRocks/starrocks/pull/77616)
- `'[0].value.url'` のような配列インデックスを持つ JSON パスは、配列がインデックスより短い行ごとに C++ 例外をスローし、大規模スキャンをスタックアンワインダー内のロック渋滞に変えていました。現在はインデックスが境界チェックされるようになりました。[#78569](https://github.com/StarRocks/starrocks/pull/78569)
- セグメント間でフラット JSON スキーマが異なる場合、`JsonColumn::append` は範囲外を読み取り、静かに行を失っていました。[#77090](https://github.com/StarRocks/starrocks/pull/77090)
- セット操作がそのキーをデシリアライズした際に JSON キー列が再構築されておらず、BE が異常終了していました。[#77215](https://github.com/StarRocks/starrocks/pull/77215)
- 共有データモードでの Flat JSON 垂直コンパクションは、マージャーが前回の結果列を保持し続け、ルートメタデータがその子要素を考慮していなかったため、必要以上にメモリを消費していました。[#77682](https://github.com/StarRocks/starrocks/pull/77682)
- ネストされた `array_map` と `array_sort` ラムダは、内側のラムダによって引き上げられた共通部分式がそれを定義したスコープを抜け出してしまうため、`Input dependency cols check failed` または `Expr evaluate meet error: slot_id N not found` でプランニングまたは評価に失敗していました。[#78645](https://github.com/StarRocks/starrocks/pull/78645) [#78769](https://github.com/StarRocks/starrocks/pull/78769) [#78915](https://github.com/StarRocks/starrocks/pull/78915)
- `array_sort` のラムダコンパレータがソートを範囲外に導く可能性があり、そのコンパレータ検証は複数のドライバー間で1つのエラー `Status` を共有していたため、二重解放が発生する可能性がありました。[#77687](https://github.com/StarRocks/starrocks/pull/77687) [#78314](https://github.com/StarRocks/starrocks/pull/78314)
- `unnest` と `multi_unnest` は配列オフセットを符号付き32ビット整数として読み取っていたため、`2^31` 以上のオフセットは負の値として返され、BE がクラッシュしていました。[#78480](https://github.com/StarRocks/starrocks/pull/78480) [#78479](https://github.com/StarRocks/starrocks/pull/78479)
- 入力が切り詰められた UTF-8 のリードバイトで終わっている場合、`substr`、`left`、`lpad`、`rpad`、`translate` は隣接する行からバイトを返し、`locate` は値の末尾を超えて検索していました。[#78722](https://github.com/StarRocks/starrocks/pull/78722)
- `strpos` は `INT32_MIN` インスタンス引数に対して範囲外のインデックスアクセスを行っていました。[#77260](https://github.com/StarRocks/starrocks/pull/77260)
- 両方の引数が同じ月または年に該当し、2番目の引数が先の日付である場合、`timestampdiff(MONTH, ...)`、`timestampdiff(YEAR, ...)`、`months_diff`、`years_diff` は `0` ではなく `-1` を返していました。[#79037](https://github.com/StarRocks/starrocks/pull/79037)
- `DateValue::weekday()` は範囲外のユリウス値に対して負のインデックスを返していたため、`trunc_to_week()` はルックアップテーブルの先頭より前を読み取っていました。[#77310](https://github.com/StarRocks/starrocks/pull/77310)
- Teradata と Joda の datetime パーサーは入力文字列の末尾を超えて読み取っており、BE が異常終了していました。[#77098](https://github.com/StarRocks/starrocks/pull/77098)
- `generate_series` は `generate_series(0, -2147483648, -1)` のような表現できないステップ数でクラッシュしていました。[#77103](https://github.com/StarRocks/starrocks/pull/77103)
- BE をクラッシュさせる `tokenize` および `ngram_search` への定数引数は、現在拒否されるようになりました。[#77102](https://github.com/StarRocks/starrocks/pull/77102)
- `EXPLAIN` は複数のキーを持つ `dictionary_get` 呼び出しで誤った数の辞書キーを出力していました。これは、キー数が子要素の数から推測されていたためです。[#78706](https://github.com/StarRocks/starrocks/pull/78706)
- `ARRAY`、`MAP`、または `STRUCT` 列の降順ソートでは、ランソートフェーズとランマージフェーズが互いに逆の NULL 規則を適用していたため、NULL の配置が一貫していませんでした。[#77679](https://github.com/StarRocks/starrocks/pull/77679)
- `EXCEPT` と `INTERSECT` はチャンク内の最も幅広い行からシリアライズバッファのサイズを決定していたため、1つの肥大化した行がメモリプールに対して数百ギガバイトを要求する可能性がありました。この場合、キーは現在、行ごとにシリアライズされるようになりました。[#77821](https://github.com/StarRocks/starrocks/pull/77821)
- ネステッドループジョインが空のチャンクに対して条件式を評価しており、その NULL を意識したアンチジョインは、結合されたチャンクに一致する行がない場合にプローブ行を失っていました。そのため、`NOT IN` クエリはマルチ BE クラスタ上で静かに行を失っていました。[#77344](https://github.com/StarRocks/starrocks/pull/77344) [#77970](https://github.com/StarRocks/starrocks/pull/77970)
- セグメントが文字列列をグローバル辞書 ID に強制エンコードする必要がある場合、BE は `_switch_context` で出力スキーマの末尾を超えて読み取っていました。[#77660](https://github.com/StarRocks/starrocks/pull/77660)
- 1つの文で通常の列と生成列を追加する `ALTER TABLE` は、すでにデータが存在するテーブルで BE を停止させていました。[#77436](https://github.com/StarRocks/starrocks/pull/77436)
- 集計テーブルに対する `ALTER TABLE ... ADD COLUMN` は、集計関数も `KEY` キーワードも指定されていない場合に静かにキー列を作成し、テーブルが集計する粒度を変更していました。このような文は現在、曖昧であるとして拒否されるようになりました。[#78359](https://github.com/StarRocks/starrocks/pull/78359)
- 空の引数リストを持つ `PARTITION BY RANGE(<partition-function>())` は、パースエラーではなく生の `IndexOutOfBoundsException` を発生させていました。[#75080](https://github.com/StarRocks/starrocks/pull/75080)
- `USING GIN("IMP_LIB" = "builtin")` は `CREATE TABLE` によって受理された後、プロパティキーが元の大文字小文字のまま BE に到達していたため、`Can not get inverted imp type` を含むすべての `INSERT` を破壊していました。[#77818](https://github.com/StarRocks/starrocks/pull/77818)
- チェックされていない `StatusOr` のアンラップが回復可能なエラーをパイプラインに漏れ出す例外に変えていた問題、子式のエラーが伝播されずに BE を異常終了させていた問題、Thrift プロセッサから漏れ出す例外が BE を異常終了させていた問題がありました。[#77052](https://github.com/StarRocks/starrocks/pull/77052) [#77442](https://github.com/StarRocks/starrocks/pull/77442) [#78805](https://github.com/StarRocks/starrocks/pull/78805)
- `GroupedExecutionSinkOperator::push_chunk` はローカルエクスチェンジャーが返すステータスを飲み込んでしまい、スピル失敗とエクスチェンジャーのクローズ状態が報告されませんでした。[#77737](https://github.com/StarRocks/starrocks/pull/77737)
- `SystemMetrics::update()` はスレッド間で `getline()` バッファを共有しており、二重解放が発生する可能性がありました。[#71040](https://github.com/StarRocks/starrocks/pull/71040)
- `malloc_usable_size` がフルのスレッド固有データ取得を実行していたため、BE と CN は無関係なスタックで jemalloc 内部でクラッシュすることがありました。また、ヒーププロファイルの切り替えが `prof.thread_active_init` を書き込み、`has_enable_heap_profile()` がブール値の `prof.active` ノードを `int` に読み取っていたため、プロファイリングが無効と報告され、後続のプロファイルが破損していました。[#77625](https://github.com/StarRocks/starrocks/pull/77625) [#78384](https://github.com/StarRocks/starrocks/pull/78384) [#78820](https://github.com/StarRocks/starrocks/pull/78820)
- `toString` バインディングがゲッターではなくメソッドとして登録されていたため、スクリプトの外部オブジェクトに対する `System.print()` はオブジェクトのテキストではなく `instance of <Class>` を出力していました。[#78877](https://github.com/StarRocks/starrocks/pull/78877)
- `ALTER SYSTEM DROP FOLLOWER` または `DROP OBSERVER` でドロップされた FE が終了せず、永久に選挙を保持し続けるゾンビとなっていました。[#78215](https://github.com/StarRocks/starrocks/pull/78215)
- `TabletInvertedIndex.markTabletsForceDelete()` はインデックス書き込みロックを保持したまま tablet バックエンド ID を解決していたため、レプリカの削除に対して FE がデッドロックする可能性がありました。[#78102](https://github.com/StarRocks/starrocks/pull/78102)
- tablet スケジューラーは、記憶媒体が報告されないディスクに対して `NullPointerException` をスローしていました。[#76966](https://github.com/StarRocks/starrocks/pull/76966)
- 自動増分マップの削除は、停止している BE と CN を待機していたため、登録済みノードがダウンしているたびに、60秒のタイムアウト全体で処理がブロックされていました。[#78561](https://github.com/StarRocks/starrocks/pull/78561)
- オプティマイザにクエリ ID がない場合（マテリアライズドビューのプランコンテキストが独自のスレッドプール上で構築される場合に発生します）、`PrepareCollectMetaTask` は `NullPointerException` をスローしていました。[#77051](https://github.com/StarRocks/starrocks/pull/77051)
- トランザクションの前任者がまだ存在する状態で依存関係グラフからそのトランザクションを削除すると、グラフが破損し、同じテーブルに対する後続のトランザクションが依存関係のエッジを失う可能性がありました。[#78077](https://github.com/StarRocks/starrocks/pull/78077)
- 3つの FE パスが、解決済みのアドレスの代わりに生のコンピュートノードホスト名を BE に送信していたため、コンピュートノードが自ら相手のホスト名を解決することになり、コンテナ化されたデプロイメントで DNS サーバーが過負荷になる可能性がありました。[#78390](https://github.com/StarRocks/starrocks/pull/78390)
- `getLoads` RPC はすべてのロードレコードを1つのメッセージで返していたため、ビジーなクラスタではリーダーログが `FE RPC failure ... MaxMessageSize reached` で埋め尽くされ、`loads_history` アーカイブがロールバックして行を永久に失っていました。この RPC は現在、ジョブ ID でページングされるようになりました。[#78898](https://github.com/StarRocks/starrocks/pull/78898)
- `task_runs` が読み取られている間に、保留キュー、実行中マップ、インメモリ履歴、アーカイブ履歴の間を移行したタスク実行は、二重に報告される可能性がありました。[#79438](https://github.com/StarRocks/starrocks/pull/79438)
- `SHOW ALTER TABLE ROLLUP` と `SHOW ALTER MATERIALIZED VIEW` は `WHERE`、`ORDER BY`、`LIMIT` を受け付けてから無視しており、適用していたのは `SHOW ALTER TABLE COLUMN` のみでした。`FinishedTime` は `SHOW ALTER TABLE ROLLUP` 述語でも受け付けられます。[#79281](https://github.com/StarRocks/starrocks/pull/79281) [#79498](https://github.com/StarRocks/starrocks/pull/79498)
- クライアントの切断が、ワーカーではなく XNIO の I/O スレッド上でインラインに処理されていたため、実行中のクエリを kill するとイベントループがブロックされていました。[#77590](https://github.com/StarRocks/starrocks/pull/77590)
- SQL のブラックリストをロードする際、不変のスナップショットをルールごとに毎回再構築してソートしており、これはルール数に対して二乗のオーダーになるもので、FE の起動時およびチェックポイント時に毎回実行されていました。[#78752](https://github.com/StarRocks/starrocks/pull/78752)
- `AsyncTaskQueue` は、コンシューマースレッドが割り込まれた後、`getOutputs()` と `tryGetOutputs()` の間でビジースピンしていました。これは割り込みが `hasMoreOutput` をクリアせずに握りつぶされていたためです。[#79297](https://github.com/StarRocks/starrocks/pull/79297)
- `TableKeeper` は JRE 上に存在しない `jdk.jshell` 例外タイプを宣言していたため、このクラスに対するリフレクションが `NoClassDefFoundError` で失敗していました。[#79520](https://github.com/StarRocks/starrocks/pull/79520)
- マルチテーブルトランザクションの Stream Load インターフェースを介して式に基づくパーティション化されたテーブルにロードする際、BE がパーティションを作成する必要がある場合は常にコミット時に `automatic create partition failed. error: txn ... not exist` で失敗していました。[#78790](https://github.com/StarRocks/starrocks/pull/78790)
- 完了した merge-commit ロードが、`information_schema.loads` においてマージウィンドウの進捗が完全ではないと報告する場合がありました。[#78723](https://github.com/StarRocks/starrocks/pull/78723)
- 非 UTF-8 バイトを保持する `VARCHAR` 列があると、tablet の writer open RPC のたびに辞書の単語ごとに protobuf が `invalid UTF-8 data` の警告を1回ログ出力していました。[#78657](https://github.com/StarRocks/starrocks/pull/78657)
- 中間クエリ統計から Data Cache の読み取りカウンターが欠落していたため、監査ログのフィールド `CacheHitRatio` と FE のキャッシュヒット率メトリクスが、共有データモードで過小報告されていました。[#77696](https://github.com/StarRocks/starrocks/pull/77696)
- 結合トランザクションログモードでは、自身のストリーム終端が早く到着したコーディネーターが、ロードがキャンセルされた際にトランザクションログコレクターを無期限に待機してしまう場合があり、また、ファイルバンドリングが書き込みをスキップする Compaction のトランザクションログがキャッシュされていませんでした。[#79389](https://github.com/StarRocks/starrocks/pull/79389) [#77578](https://github.com/StarRocks/starrocks/pull/77578)
- 主キーインデックスの SST Compaction または delvec ページのチェックサムが破損に遭遇した場合、破損したローカルキャッシュのコピーが再試行のたびに再読み込みされていたため、エントリがたまたま退避されるまで同じ失敗が繰り返されていました。現在では、破損したエントリは破棄され、読み取りが再試行されます。[#77481](https://github.com/StarRocks/starrocks/pull/77481) [#78086](https://github.com/StarRocks/starrocks/pull/78086)
- コピーに縮退した部分更新の書き換えが、ソースの暗号化メタデータを失わせ、どのリーダーも開けず Compaction も書き換えできないセグメントを残していました。[#79053](https://github.com/StarRocks/starrocks/pull/79053)
- `shutdown_staros_worker()` がグローバルワーカーを解放した後、処理中のロードが StarOS 対応のファイルシステムに到達した場合、CN がグレースフルシャットダウン中に SIGSEGV でクラッシュする可能性がありました。[#79058](https://github.com/StarRocks/starrocks/pull/79058)
- `AsyncFlushOutputStream::close()` は、ストリーム自身のミューテックスをまだ保持したままプロミスを満たしていたため、待機側がストリームを破棄した後に、I/O スレッドが解放済みメモリ上の futex を起床させていました。[#79182](https://github.com/StarRocks/starrocks/pull/79182)
- シャードグループを共有するスナップショット保護済みおよびスナップショット後の物理パーティションは、StarMgr のメタデータ同期によってスナップショットのシャードが削除される可能性があり、これによりスナップショットの復元が安全でなくなり、tablet のエラーが欠落する形で表面化する可能性がありました。リサイクルビンによって既に削除されたシャードグループも、メタデータ同期中は無視されるようになりました。[#78800](https://github.com/StarRocks/starrocks/pull/78800) [#76604](https://github.com/StarRocks/starrocks/pull/76604)
- バンドルされた tablet のメタデータリーダーは、バンドルされたパーティションには存在しない tablet ごとのオブジェクトを探索しており、パーティションマーカーがプロデューサーとリーダーで異なるキーになっていたため、回避可能な HTTP 404 を先に受け取っていました。`NotFound` の lake tablet メタデータ読み取り用の BE カウンターが追加されました。[#78466](https://github.com/StarRocks/starrocks/pull/78466) [#78451](https://github.com/StarRocks/starrocks/pull/78451)
- 候補が最大 tablet スコアでソートされていなかったため、クラスタ内で最も高い Compaction スコアを持つ共有データパーティションが、スケジューリングのラウンドごとに受理されても一度も開始されない場合がありました。また、`compact_threads` の実行時変更は、リミッターが縮小するとトークンを失っていました。[#77482](https://github.com/StarRocks/starrocks/pull/77482) [#78087](https://github.com/StarRocks/starrocks/pull/78087)
- 保留中のオンライン書き換えジョブをリプレイしてもそのテーブル状態の予約が復元されなかったため、FE のフェイルオーバー後に lake alter ジョブがスタックする場合がありました。[#78517](https://github.com/StarRocks/starrocks/pull/78517)
- 遅延ロードされたインデックスによってセグメントのメモリ使用量が増加した後も、rowset メタデータキャッシュのエントリが初期のチャージを保持し続けていたため、キャッシュがそのフットプリントを過小報告していました。[#77893](https://github.com/StarRocks/starrocks/pull/77893)
- 主キーの Compaction は、圧縮後のディスクサイズと、ロードされていない rowset メタデータから読み取りチャンクサイズを見積もっていました。[#78192](https://github.com/StarRocks/starrocks/pull/78192)
- `Tablet::get_average_row_size()` は、マップが宣言されている契約に反して `_meta_lock` を保持せずに `_rs_version_map` を走査していました。[#79250](https://github.com/StarRocks/starrocks/pull/79250)
- `CACHE SELECT` は、読み取りスキーマに複合型の列が含まれ、述語評価のために順序が入れ替えられた場合に CN をクラッシュさせる可能性がありました。[#77245](https://github.com/StarRocks/starrocks/pull/77245)
- `pipe_driver_queue_len` メトリクスは、v3.5.0 以降 BE の `/metrics` 出力から欠落していました。[#77890](https://github.com/StarRocks/starrocks/pull/77890)
- プロファイル辞書には、BE が出力する内容と一致しないスペルミスのある `ZoneMapIndexFiter` キーが含まれていたほか、スキャンの `SampleTime` カウンターが経過時間ではなくブロック数を報告していました。[#78728](https://github.com/StarRocks/starrocks/pull/78728) [#78732](https://github.com/StarRocks/starrocks/pull/78732)
- `BinaryColumnBase::replicate` は合計サイズを計算する際に32ビット整数をオーバーフローさせ、これにより BE がクラッシュしていました。[#77545](https://github.com/StarRocks/starrocks/pull/77545)
- `JAVA_OPTS_FOR_JDK_11` と `JAVA_OPTS_FOR_JDK_9_AND_LATER` に関する警告は、これらの変数が `JAVA_OPTS` を完全に上書きすること、またこれらのサポートが削除される予定であることを十分に伝えていませんでした。[#78328](https://github.com/StarRocks/starrocks/pull/78328)
- この項目は可変であると文書化されているにもかかわらず、`sys_log_level` の実行時変更は設定に書き込まれるものの、決して適用されていませんでした。[#79200](https://github.com/StarRocks/starrocks/pull/79200)
- `paimon-reader` は、管理対象の `libthrift` のバージョンを継承していませんでした。[#78747](https://github.com/StarRocks/starrocks/pull/78747)

## 4.0.14 {/* #4014 */}

リリース日：2026年8月11日

### 動作の変更 {/* #behavior-changes-2 */}

- Iceberg または Hive テーブルへの `INSERT` における静的パーティション句は、対象列リストが指定されている場合でも検証されるようになりました。テーブルのパーティション列ではない列を指定する句は、黙って無視される代わりに、明確なエラーとともに拒否されます。以前に受け入れられていた `INSERT` の形はすべて引き続き受け入れられます。[#76659](https://github.com/StarRocks/starrocks/pull/76659)
- `ARRAY` と `MAP` のコンストラクタは、単一のチャンクのフラット化された結果がアドレス可能なバイト制限を超えた場合、`CREATE TABLE AS SELECT`、`INSERT`、またはマテリアライズドビューのリフレッシュが永続化し得る破損した値を黙って返す代わりに、`CapacityLimitExceed` エラーで失敗するようになりました。影響を受けるクエリについては、`chunk_size` を減らすか、コンストラクタ式を分割してください。[#76419](https://github.com/StarRocks/starrocks/pull/76419)
- 除数が定数でない除算式（例：`10 DIV c`）は、もはや単調とは見なされなくなり、これにより、述語を満たす行を削除してしまう安全ではない Zone Map のプルーニングが停止します。このような式でフィルタリングするクエリは、以前のバージョンよりも多くの行を返す場合があります。以前の結果は誤っていました。`c DIV 10` のような単調な形式は、引き続きプルーニングの恩恵を受けます。[#76744](https://github.com/StarRocks/starrocks/pull/76744)
- GIN の転置インデックスを持つ列において、`NOT MATCH` は値が `NULL` である行をもはや返さなくなり、これにより SQL の三値論理と整合するようになりました。以前の動作に依存していたクエリは、より少ない行数を返します。[#75578](https://github.com/StarRocks/starrocks/pull/75578)
- `"compression" = "zstd"` の下では、フラット JSON のサブ列、および `ARRAY`、`MAP`、`STRUCT` 列の合成された null とオフセットのサブ列が、現在は圧縮されるようになりました。これらは以前は生のページとして書き込まれていたため、ZSTD のテーブルが LZ4 で圧縮された同じテーブルよりもディスク上で大きくなる場合がありました。影響を受けるのはアップグレード後に書き込まれたセグメントのみであるため、既存のテーブルはセグメントが書き直されるにつれて徐々に縮小します。[#76949](https://github.com/StarRocks/starrocks/pull/76949)
- Iceberg のパーティションキャッシュは、エントリ数ではなくメモリによって制限されるようになりました。これは、新しい catalog プロパティ `iceberg_partition_cache_memory_usage_ratio`（デフォルトは `0.1`）によるもので、そのフットプリントは `/api/memory_usage` および分単位のメモリログに報告されます。メモリ逼迫時には、キャッシュが以前より少ないエントリしか保持しない場合があります。以前のフットプリントに戻すには、比率を上げてください。[#76165](https://github.com/StarRocks/starrocks/pull/76165)
- FE のメモリ見積もりは、サンプリングされたキー、値、要素だけでなく、マップやコレクションの内部オーバーヘッド（エントリごとのノードおよび裏側のテーブル）も計上するようになりました。そのため、Iceberg のメタデータキャッシュのような重み制限付きキャッシュは、実際のフットプリントを正確に報告し、同じ `*_memory_usage_ratio` に対してより早く退避するようになり、これにより FE のメモリ使用量は低下しますが、キャッシュミスが増加する可能性があります。[#75971](https://github.com/StarRocks/starrocks/pull/75971)
- `close_scanner` を呼び出さずに終了した Spark または Flink コネクタのリーダーによって残された、期限切れの外部スキャンコンテキストを keep-alive の GC が回収する際、現在では対応するパイプラインフラグメントをキャンセルするようになりました。バッファリングされたスキャンメモリは、`query_timeout` まで固定されたままになる代わりに、`keep_alive_min` に GC の間隔を1回加えた時間内に解放されます。[#76535](https://github.com/StarRocks/starrocks/pull/76535)
- Leader FE に転送されたステートメントの監査ログには、現在は Leader によって解決された関係が記録されるようになり、これにより `QueriedRelations` には CTE 参照を除いた完全修飾テーブル名が保持され、Leader がログに記録する内容と一致するようになります。Follower は、ステートメントがローカルで実行された場合、または Leader がリストを返さなかった場合（例えばローリングアップグレード中など）にのみ、ローカルでの収集にフォールバックします。[#76387](https://github.com/StarRocks/starrocks/pull/76387)
- `SHOW ALTER TABLE OPTIMIZE` の `Operation` 列には、`com.starrocks.sql.ast.OptimizeClause@b5dc069` のような内部オブジェクトアドレスではなく、最適化操作の読みやすい説明が表示されるようになりました。[#75948](https://github.com/StarRocks/starrocks/pull/75948)

### 改善 {/* #improvements-3 */}

- Paimon テーブルで複合型（`ARRAY`、`MAP`、`STRUCT`）をサポートしました。これまでは、こうした列をクエリすると BE がクラッシュすることがありました。[#66784](https://github.com/StarRocks/starrocks/pull/66784)
- `information_schema.materialized_views` と `SHOW MATERIALIZED VIEWS` に `LAST_REFRESH_TIME` 列を追加しました。この列は `mv_rewrite_staleness_second` チェックで使用されるデータ鮮度のタイムスタンプを報告するもので、既存の `LAST_REFRESH_FINISHED_TIME`（リフレッシュジョブの実行が終了した時刻）とは異なります。[#71642](https://github.com/StarRocks/starrocks/pull/71642)
- S3 および Azure Blob クライアントキャッシュのハードコードされた容量を置き換える、可変 BE 設定項目 `object_storage_client_cache_size`（デフォルト `8`）を追加しました。[#75851](https://github.com/StarRocks/starrocks/pull/75851)
- `INSERT ... SELECT` によってトリガーされるファイルシステムバックの外部テーブルのメタデータリフレッシュは、FE の内部メタデータロックが保持されている間は実行されなくなりました。これにより、リモートメタデータへのアクセスが遅い場合でも、同じパス上の無関係な処理が停止しなくなりました。[#73391](https://github.com/StarRocks/starrocks/pull/73391)
- マルチステートメント（複数テーブル）トランザクションの Stream Load は、各テーブルを順番にディスパッチして待機するのではなく、テーブルごとの all チャンネルをすべてディスパッチしてから待機するようになりました。これにより、1 つのラベルの下で多数のテーブルに書き込む CDC パイプラインのコミット時間が短縮されます。[#76715](https://github.com/StarRocks/starrocks/pull/76715)
- 各フェーズで保持されるテーブルレベルのロックを緩和または短縮することで、`INSERT OVERWRITE` のコードパス全体でのロック競合を軽減しました。[#75828](https://github.com/StarRocks/starrocks/pull/75828)
- 大規模な列の容量制限に関するエラーメッセージに、ドライバーアドレスやオペレーターチェーンなどの内部診断情報が埋め込まれなくなり、共有ステータス文字列内の `Capaticy` のタイプミスも修正されました。[#76303](https://github.com/StarRocks/starrocks/pull/76303)
- 共有データの主キーパブリッシュは、`op_write.seg_delvecs` に含まれるセグメント単位の削除ベクトルを適用するようになったため、このバージョンで実行される BE はこのメタデータを正しく消費し、重複した主キー行を残さなくなりました。[#76474](https://github.com/StarRocks/starrocks/pull/76474)
- セキュリティ脆弱性（CVE）に対処しました。Thrift を 0.24.0 に、Netty を 4.1.136.Final にアップグレードし、PostgreSQL JDBC ドライバーを 42.7.12 に引き上げ、修正版と一緒に出荷されていた脆弱な推移的依存関係（具体的には `bcprov-jdk15on`、サポート終了となった OkHttp 2.x 系列、`avro-ipc`（jQuery 1.4.2 をバンドル）、および Jetty のクライアントとセキュリティ用 jar）を削除しました。[#76922](https://github.com/StarRocks/starrocks/pull/76922) [#76555](https://github.com/StarRocks/starrocks/pull/76555) [#76783](https://github.com/StarRocks/starrocks/pull/76783) [#76097](https://github.com/StarRocks/starrocks/pull/76097) [#76270](https://github.com/StarRocks/starrocks/pull/76270)

### バグ修正 {/* #bug-fixes-3 */}

以下の問題が修正されました：

- クエリキャッシュが不完全な tablet 単位の結果を保存し、それを後続のクエリに提供することで、誤った結果を返す場合がありました。[#77066](https://github.com/StarRocks/starrocks/pull/77066) [#77404](https://github.com/StarRocks/starrocks/pull/77404)
- `bucket()` でパーティション化された Iceberg テーブルに対する `COUNT(DISTINCT)` は、`enable_bucket_aware_execution_on_lake` が有効で `GROUP BY` のリストがバケット列のスーパーセットである場合、カウントが過大になっていました。[#76601](https://github.com/StarRocks/starrocks/pull/76601)
- JSON のサブフィールドプッシュダウンは、生成される列名が大文字小文字を区別せずに解決されるため、同じ列の 2 つのサブフィールドキーが大文字小文字のみ異なる場合（例えば `get_json_string(c, 'Campaign')` と `get_json_string(c, 'campaign')`）に誤った結果を返していました。このような衝突は、現在ではプッシュダウンから除外されるようになりました。[#76594](https://github.com/StarRocks/starrocks/pull/76594) [#76593](https://github.com/StarRocks/starrocks/pull/76593)
- 整数入力に対する `array_difference` は、`BIGINT` 結果タイプに拡張する前に、各隣接する差分を 32 ビットの入力タイプで計算していたため、`INT` の範囲外の差分がオーバーフローし、誤った値を返していました。[#76569](https://github.com/StarRocks/starrocks/pull/76569)
- `STRUCT` 列全体を `ROLLUP`、`CUBE`、または `GROUPING SETS` と一緒に集計すると、プラン作成時に `StructType SlotRef must have an non-empty usedStructFiledPos` で失敗していました。[#76804](https://github.com/StarRocks/starrocks/pull/76804)
- オプティマイザで論理ウィンドウオペレーターを再構築すると `inputIsBinary` フラグが失われ、ランキングウィンドウの事前集計によって選択されたバイナリ入力のマージ動作が失われていました。[#77058](https://github.com/StarRocks/starrocks/pull/77058)
- PARTITION TOP-N ノードのパーティション分割列が、そのノードの下ですでにデコードされていた辞書スロットに書き換えられていたため、クエリが `Expr evaluate meet error: slot_id N not found` で失敗することがありました。[#75956](https://github.com/StarRocks/starrocks/pull/75956)
- `col > X AND col < X` のような矛盾するレンジ述語が空の値集合に縮退し、かつ同じ列が列同士のジョイン述語でも参照されている場合、`EXPLAIN` を含むクエリプランニングが `IllegalStateException` で中断していました。[#75011](https://github.com/StarRocks/starrocks/pull/75011)
- 非 null の定数 `ELSE` 句を持つマルチブランチの `CASE` に対する集計がジョインの下へのプッシュダウンの対象として検討された際、プランニングが中断していました。[#75037](https://github.com/StarRocks/starrocks/pull/75037)
- `ALTER VIEW` によって作成され得る、定義が循環を形成するビューからの選択は、`StackOverflowError` が原因で不明瞭な `Unknown error` により失敗していました。現在では循環定義が検出され、報告されるようになりました。[#75033](https://github.com/StarRocks/starrocks/pull/75033)
- `GROUP BY ROLLUP`、`CUBE`、`GROUPING SETS` のグルーピングキー列が解析時に非 null 許容として報告されており、Arrow Flight SQL クライアントに対して誤った結果スキーマが生成されていました。[#76149](https://github.com/StarRocks/starrocks/pull/76149)
- 最初の引数が型付けされていない `NULL` リテラルの場合、`array_contains` と `array_position` が `class com.starrocks.type.NullType cannot be cast to class com.starrocks.type.ArrayType` で失敗していました。[#76970](https://github.com/StarRocks/starrocks/pull/76970)
- 16 を超える論理和（disjunct）を持つ `OR` 述語において、マージされた列の null 割合は、オペランドの null 割合の平均ではなく、常に `1` と推定されており、カーディナリティ推定が歪んでいました。[#75864](https://github.com/StarRocks/starrocks/pull/75864)
- グローバルな `sql_mode` に `ERROR_IF_OVERFLOW` が含まれる場合、値が all `NULL` である列の列統計情報のロードが失敗していました。これは、保存された空の最小値／最大値の文字列を列タイプにキャストできなかったためです。[#76684](https://github.com/StarRocks/starrocks/pull/76684)
- FE のスキャン範囲ヒープセーフティチェックが、スキャンノードごとに 1 回ではなく、物理パーティションごとに 1 回実行されていたため、数万の物理パーティションを持つテーブルではプラン作成の試行ごとに FE の CPU を数分間消費していました。[#76978](https://github.com/StarRocks/starrocks/pull/76978)
- ワイルドカードの `CHAR` 列（例えば `CAST(json_col->'$.x' AS char)`）に対する述語は、列の宣言長である `-1` がゼロパディングに使用されていたため、`std::length_error` をスローしていました。[#77444](https://github.com/StarRocks/starrocks/pull/77444)
- 書き換え処理がラムダ本体に入り込んでいたため、スキャン述語が `array_map` ラムダを通じて引き上げられる際に BE がクラッシュしていました。[#76380](https://github.com/StarRocks/starrocks/pull/76380)
- 別のコンシューマーが入力配列を完全に実体化された状態で保持している場合、`UNNEST` の `STRUCT` 出力が、BE が入力配列に対して実体化する要素タイプよりも狭くプルーニングされることがありました。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- `__iceberg_transform_truncate` または `__iceberg_transform_bucket` を解析すると、共有の組み込み関数オブジェクトがその場で変更され、ワイルドカードの decimal シグネチャに最初に解析されたクエリの精度とスケールが刻印されていました。[#76777](https://github.com/StarRocks/starrocks/pull/76777)
- 同期マテリアライズドビューまたはロールアップの同じベース列に対して、`min(c)` と `max(c)` のような 2 つの集計を持つクエリを書き換えると、コスト推定時に `missing statistic of col: ... mv_min_c` で失敗していました。[#75528](https://github.com/StarRocks/starrocks/pull/75528)
- 負の鮮度が `mv_rewrite_staleness_second` の許容範囲内として受け入れられていたため、Iceberg ベーステーブルに対して `rollback_to_snapshot` を実行した後、マテリアライズドビューが古い結果を提供することがありました。[#75924](https://github.com/StarRocks/starrocks/pull/75924)
- `mv_rewrite_staleness_second` が設定され、`query_rewrite_consistency = checked` である場合、最近コミットされた 1 つのパーティションの連鎖的な部分リフレッシュが、別のパーティションが許容範囲を大きく超えて遅延している間にも、マテリアライズドビュー全体の鮮度を更新し続けていました。現在では、鮮度のベースラインはビューが最後に鮮度を確認された時刻になりました。[#76758](https://github.com/StarRocks/starrocks/pull/76758)
- パーティション化されていない Delta Lake または Kudu テーブルで定義されたマテリアライズドビューは、リフレッシュが成功した後でも、クエリの書き換えに使用されることがありませんでした。[#76359](https://github.com/StarRocks/starrocks/pull/76359)
- FE の Iceberg マニフェストデータファイルキャッシュは、読み取り側の完全性チェックには合格しつつも、生きているデータファイルが欠落したキャッシュ済みファイルセットを提供することがあり、スキャンプランニングがそのファイルを黙って除外してしまい、クエリが不完全な結果を返していました。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- 削除された V1 パーティションフィールドは void 変換として仕様内に保持され、ソース列の名前を保持し続けるため、パーティションフィールドが削除された後に Iceberg V1 テーブルに対するクエリが失敗していました。[#75149](https://github.com/StarRocks/starrocks/pull/75149)
- OAuth2 クライアント認証情報で構成された Iceberg REST catalog は、バックグラウンドのトークンリフレッシュが再試行回数の上限に達すると、catalog が再作成されるまですべてのリクエストで失敗していました。現在では catalog がセッションを再構築し、リクエストを 1 回再試行するようになりました（再構築は 60 秒あたり最大 1 回まで）。`jwt` セキュリティまたは静的トークンを使用するカタログには影響しません。[#76457](https://github.com/StarRocks/starrocks/pull/76457)
- エグゼキュータースレッドがまだ消費している最中に Iceberg のインクリメンタルスキャン範囲イテレーターをクローズすることは安全ではありませんでした。これはクエリがキャンセルされた際に発生します。[#75953](https://github.com/StarRocks/starrocks/pull/75953)
- gcs-connector 3.x の設定キーが名称変更されたため、GCS の Iceberg REST catalog の提供された認証情報が無視され、FE メタデータの読み取りが `403 Forbidden` で失敗していました。[#75979](https://github.com/StarRocks/starrocks/pull/75979)
- `getTable()` のフォールバックが読み取りタイムアウト後に再接続せずに同じ Thrift 接続を再利用していたため、Hive catalog 内のテーブルへのクエリが間欠的に `out of sequence response`、続いて `Unknown table` で失敗していました。[#76456](https://github.com/StarRocks/starrocks/pull/76456)
- `CASE` 式に対する比較など、変換できない Paimon 述語があると、変換可能な連言を保持する代わりに連言全体が破棄されていました。[#66038](https://github.com/StarRocks/starrocks/pull/66038)
- Parquet 列インデックスの最小値／最大値デコーダに `BOOLEAN` のケースがなかったため、`BOOLEAN` 列が Parquet ファイルのページレベル述語プッシュダウンから除外されていました。[#74752](https://github.com/StarRocks/starrocks/pull/74752)
- シンクが限定メモリモードにダウングレードした際にラッチされるメモリ予算が一度しか計算されず、`0` に固定されてしまうことがあったため、`enable_spill = true` で実行されているストリーミング事前集計がメモリ不足になる可能性がありました。[#76702](https://github.com/StarRocks/starrocks/pull/76702)
- データロードパスおよびカラムモードの部分更新パスが、`ARRAY` または文字列列がアドレス可能なサイズを超えるチャンクを構築する可能性があり、オフセットが属するはずのバッファを正しく記述しなくなっていました。両方のパスで現在はチャンク容量を制限し、チェックするようになりました。[#77163](https://github.com/StarRocks/starrocks/pull/77163)
- Parquet ファイルから欠落している列が、制限されたチャンクサイズではなく Arrow バッチ全体のサイズに対してヌルパディングされていたため、複数のチャンクにまたがって処理されたバッチが 1 つのチャンク内で列長が不一致となり、クラッシュしていました。[#75981](https://github.com/StarRocks/starrocks/pull/75981)
- `DECOMMISSION` 状態のレプリカがロードのプライマリレプリカとして選出される可能性がありました。これはロード実行中に削除される可能性が最も高いレプリカであるため、書き込みクォーラムが単一レプリカの障害を吸収する代わりに、ロード全体が `Fail to get tablet ...` で失敗していました。現在では、他に健全な候補が存在しない限り、このようなレプリカはスキップされます。[#77035](https://github.com/StarRocks/starrocks/pull/77035)
- `LoadChunkSpiller` が初期化フラグとして非同期のヌルチェックを使用していたため、競合するメムテーブルフラッシュスレッドが serde がまだ準備できていないスピラーを使用してしまい、ロードのスピル中に BE がクラッシュしていました。[#76098](https://github.com/StarRocks/starrocks/pull/76098)
- バッファ拡張をまたぐ複数文字の CSV 区切り文字が、CSV リーダーにおいてヒープの use-after-free を引き起こしていました。これは `FILES()` テーブル関数、Broker Load、および Hive テキストコネクタを通じて到達可能でした。[#76718](https://github.com/StarRocks/starrocks/pull/76718)
- データ品質のエラーメッセージが無制限の生の JSON ポインタから構築されていたため、不正な形式の JSON をロードすると、ヒープバッファオーバーフローで BE がクラッシュしていました。[#76752](https://github.com/StarRocks/starrocks/pull/76752)
- シンクの `close_wait` が冪等でなかったため、`jaeger_endpoint` を通じてトレーシングが有効な状態でロードをキャンセルすると、BE または CN が SIGSEGV でクラッシュしていました。[#76869](https://github.com/StarRocks/starrocks/pull/76869)
- 中断パスがテーブル関数テーブルには存在しないデータベースを検索していたため、失敗した `INSERT INTO FILES()` を中断すると、握り潰された NPE がスローされていました。[#75983](https://github.com/StarRocks/starrocks/pull/75983)
- ターゲットテーブルがテーブル書き込みロックを取得する前に解決されていたため、`INSERT OVERWRITE` のガーベジコレクションが、既に削除されたテーブルに対する失敗状態の変更をジャーナルに記録してしまうことがありました。[#77212](https://github.com/StarRocks/starrocks/pull/77212)
- `SHOW CREATE ROUTINE LOAD` が `jsonpaths` の値をその二重引用符をエスケープせずに出力していたため、解析もリプレイもできない DDL が生成されていました。[#75755](https://github.com/StarRocks/starrocks/pull/75755)
- ファイルバンドリングを使用した主キーテーブルにおいて、集計パブリッシュの再試行がメタデータキャッシュにのみ存在するバージョンをリモートストレージに対して探索し、ダングリングした `prev_garbage_version` を残してしまうことがありました。現在では、新しいベースバージョンを計算する際に永続性メタデータが読み取られます。[#75904](https://github.com/StarRocks/starrocks/pull/75904)
- 共有データパブリッシュが、tablet ページが欠落しているバンドル tablet メタデータファイルを書き込んでしまうことがあり、これによりパーティションのパブリッシュが `can not find tablet ... from shared tablet metadata` で永続的に行き詰まっていました。このようなファイルは現在では拒否されるため、障害は一時的なものにとどまり、再試行可能になります。[#76850](https://github.com/StarRocks/starrocks/pull/76850)
- `SparseRangeIterator::has_more()` が null セーフでなく、一時的なレイクセグメントロードの失敗が再試行可能なエラーとして表面化されずに握り潰されていたため、空の tablet の物理分割スキャンで CN がクラッシュしていました。[#75985](https://github.com/StarRocks/starrocks/pull/75985)
- 古い FE バージョンが `gram_num` プロパティなしで永続化していたレガシーな NGRAMBF インデックスを持つマテリアライズドビューのセグメントを構築する際に、CN がクラッシュしていました。[#76989](https://github.com/StarRocks/starrocks/pull/76989)
- 集計 `IN` ランタイムフィルターのビルド側が定数列である場合、BE がクラッシュしていました。[#74941](https://github.com/StarRocks/starrocks/pull/74941)
- その `set_finishing` がランタイム状態が既にキャンセルされている場合でもスピル開始パスを実行していたため、クエリをキャンセルすると、スピル可能なハッシュジョインのビルドオペレータで use-after-free が発生する可能性がありました。[#76633](https://github.com/StarRocks/starrocks/pull/76633)
- 放棄されたパイプラインドライバのグローバルランタイムフィルタータイマーがスケジュール解除されないままになっていたため、BE または CN がシャットダウン中に `std::bad_weak_ptr` で異常終了することがありました。[#76252](https://github.com/StarRocks/starrocks/pull/76252)
- bRPC スタブキャッシュのクリーンアップタイマータスクがスケジュール解除されてもそのまま削除されなかったため、メモリがリークしていました。[#75973](https://github.com/StarRocks/starrocks/pull/75973)
- クエリの `ConnectContext` が、それが参照する `ExecPlan` オブジェクトグラフ全体とともに、プールされたクエリデプロイワーカーのスレッドローカルに固定されたままになっていました。[#76366](https://github.com/StarRocks/starrocks/pull/76366)
- `PipeObservable::defer_notify_sink()` がシンクイベントではなくソースイベントを発行していたため、`OUTPUT_FULL` でブロックされたドライバが無関係なイベントが到着するまでブロックされたままになることがありました。[#76782](https://github.com/StarRocks/starrocks/pull/76782)
- `ThreadPool` タスクによってスローされた例外がデフォルトで握り潰され、そのタスクは完了したものとしてカウントされ続けていました。[#76863](https://github.com/StarRocks/starrocks/pull/76863)
- 致命的シグナルハンドラがシグナルを再発行する前に停止すると、BE はクラッシュフラグが設定されたまま実行を続け、そのため FE に `SHUTDOWN` を報告し続けていました。現在ではプロセスが強制終了されます。[#76491](https://github.com/StarRocks/starrocks/pull/76491)
- catalog の削除処理が、読み取りロック下でその存在を確認し、別の書き込みロック下で削除していたため、同じ catalog に対する同時並行の 2 つの削除操作が両方ともチェックを通過してしまうことがありました。[#76778](https://github.com/StarRocks/starrocks/pull/76778)
- JDK 21 ではそのプライベートコンストラクタが削除されたため、JDK 21 以降で Java UDF が `NoSuchMethodException: java.nio.DirectByteBuffer.(long,int)` で失敗していました。[#75666](https://github.com/StarRocks/starrocks/pull/75666)
- ロードバランサーの背後で、プリペアドステートメントを使用して開くすべての ADBC クライアントが失敗していました。これは、別の FE に転送される `CreatePreparedStatement` または `ClosePreparedStatement` が、Flight SQL のアクションタイプではなく protobuf のメッセージ名を伝えていたためです。[#76310](https://github.com/StarRocks/starrocks/pull/76310)
- Arrow Flight SQL サービスの FE クラスパスに、Arrow の LZ4 および ZSTD IPC コーデックが欠落していました。[#76921](https://github.com/StarRocks/starrocks/pull/76921)

## 4.0.13 {/* #4013 */}

リリース日：2026 年 7 月 16 日

### 動作の変更 {/* #behavior-changes-3 */}

- 定数オペランド（FE 上で畳み込まれた）を持つ `LIKE` 述語のエスケープ処理が、MySQL 8 に一致するようになりました：`SELECT 'a\\b' LIKE 'a\\\\b'` は `1` を返し、`SELECT 'a\\b' LIKE 'a\\b'` は `0` を返します。以前の非 MySQL のエスケープセマンティクスに依存していたクエリは異なる結果を返すようになります。[#74814](https://github.com/StarRocks/starrocks/pull/74814)
- `SHOW [FULL] FUNCTIONS` は、UDF の Properties 列に `isolation` プロパティ（`shared` または `isolated`）を常に含めるようになったため、ユーザーは関数を再作成することなくこのプロパティが設定されているかどうかを確認できます。[#75255](https://github.com/StarRocks/starrocks/pull/75255)
- 提供された認証情報を持つ Iceberg REST catalog が再びテーブルメタデータキャッシュを使用するようになり、すべての `getTable()` を REST catalog に送信して AWS Lake Formation の `Rate exceeded` 障害を引き起こしていた以前のキャッシュバイパスが元に戻されました。キャッシュされたテーブルは現在、各更新サイクルごとに認証情報を更新し、さらに REST catalog のテーブルキャッシュの有効期限は 3000 秒に上限が設定されます。[#75431](https://github.com/StarRocks/starrocks/pull/75431)

### 改善 {/* #improvements-4 */}

- 共有データ tablet メタデータおよびトランザクションログにチェックサム保護を追加しました。[#74924](https://github.com/StarRocks/starrocks/pull/74924)
- `FRONTEND_STREAMING` ロードに対して、トランザクションログとファイルバンドリングの組み合わせをサポートしました。[#74460](https://github.com/StarRocks/starrocks/pull/74460)
- 共有データのスキーマ変更ジョブのロックをテーブルに限定し、ロック競合を削減しました。[#75087](https://github.com/StarRocks/starrocks/pull/75087)
- バッチ tablet の強制削除マーキングで、`TabletInvertedIndex` 書き込みロックを tablet ごとではなく、バッチごとに1回取得するようになりました。[#75616](https://github.com/StarRocks/starrocks/pull/75616)
- コミット済みトランザクションの最大 publish 保留時間を示す FE メトリクスを追加しました。[#75025](https://github.com/StarRocks/starrocks/pull/75025)
- ウィンドウオペレータ処理での列のアップグレードに対して、メモリ上限チェックを追加しました。[#75821](https://github.com/StarRocks/starrocks/pull/75821)
- 配列列のオフセットのみ読み取るパスにおける不要な行単位のシークを削除しました。[#75861](https://github.com/StarRocks/starrocks/pull/75861)
- Iceberg テーブルのフォアグラウンド行数推定は、すべてのデータファイルを列挙することなく、マニフェストメタデータから計算されるようになりました。[#75280](https://github.com/StarRocks/starrocks/pull/75280)
- セキュリティ脆弱性（CVE）に対応しました：Hadoop の推移的依存関係から脆弱な `org.jline:jline`（jline-remote-telnet）を除外し、jackson-databind を 2.21.4 にアップグレードしました。[#75066](https://github.com/StarRocks/starrocks/pull/75066) [#75373](https://github.com/StarRocks/starrocks/pull/75373)

### バグ修正 {/* #bug-fixes-4 */}

以下の問題が修正されました：

- デプロイ済みのフラグメントインスタンスを再利用する際に、インクリメンタルスキャン範囲スケジューリングが異なる driver 単位のレイアウトを再計算してしまい、一部のスキャン範囲が未消費のまま残り、行が失われることがありました（例：Hive からの INSERT）。[#74674](https://github.com/StarRocks/starrocks/pull/74674)
- `FILES()` または Broker Load 経由で読み込まれた Parquet ファイル内の ARRAY/MAP/STRUCT にネストされた INT96 タイムスタンプでセッションタイムゾーン変換が行われず、タイムゾーンオフセット分ずれた値が返されていました（トップレベルの INT96 列は正しい値でした）。[#74868](https://github.com/StarRocks/starrocks/pull/74868)
- 監査ログに `SELECT INTO OUTFILE` のエクスポート行数が記録されていませんでした。[#74467](https://github.com/StarRocks/starrocks/pull/74467)
- 厳密なキャストにおいて、本来無視されるべき NULL 行の基礎データからオーバーフローエラーが発生することがありました。[#74903](https://github.com/StarRocks/starrocks/pull/74903)
- `parse_json` が無効な入力を処理する際に `ALLOW_THROW_EXCEPTION` の設定を尊重していませんでした。[#74976](https://github.com/StarRocks/starrocks/pull/74976)
- グローバルでは無効化されている初回ロード統計情報の収集をテーブル単位で有効化できませんでした。明示的に設定されたテーブルプロパティが、グローバル設定 `enable_statistic_collect_on_first_load` よりも優先されるようになりました。[#74794](https://github.com/StarRocks/starrocks/pull/74794)
- tablet のスキーマがトランザクションのスキーマと乖離した場合、共有データテーブルでの部分列更新が BE をクラッシュさせたり、データをサイレントに破損させたりすることがありました。[#74005](https://github.com/StarRocks/starrocks/pull/74005)
- 予期しない BE プロセスの再起動。[#74424](https://github.com/StarRocks/starrocks/pull/74424)
- 幅またはバケット数がゼロの場合に、Iceberg の `truncate`/`bucket` パーティション変換で BE クラッシュ（SIGFPE）が発生していました。[#74998](https://github.com/StarRocks/starrocks/pull/74998)
- `FragmentContext::set_final_status` 内の null の `driver_executor` に起因する BE クラッシュ。[#75030](https://github.com/StarRocks/starrocks/pull/75030)
- トランザクション開始と autovacuum の間の競合により、まだ必要なトランザクションログが削除され、パーティションの publish が永久にブロックされることがありました（「Both txn_log and corresponding tablet_meta missing」）。[#74906](https://github.com/StarRocks/starrocks/pull/74906)
- `avg(DISTINCT x)` が sum/count マテリアライズドビューを使用するように誤って書き換えられ、誤った結果が返されていました。[#75071](https://github.com/StarRocks/starrocks/pull/75071)
- TopN RANK ソートの境界バグにより、誤った結果が生成されることがありました。[#75045](https://github.com/StarRocks/starrocks/pull/75045)
- 空の区切り文字を指定した `split` / `split_part` / `str_to_map` が、無効な UTF-8 入力に対して境界外読み取りを行うことがありました。[#75068](https://github.com/StarRocks/starrocks/pull/75068)
- `ALTER TABLE ... MODIFY COLUMN ... AFTER` で存在しない列を指定した場合、明確なエラーメッセージが返されるようになりました。[#75073](https://github.com/StarRocks/starrocks/pull/75073)
- 型の最小値を -1 で剰余演算する際に、`mod()` / `pmod()` で BE クラッシュ（SIGFPE）が発生していました。[#74980](https://github.com/StarRocks/starrocks/pull/74980)
- `bar()` が負の値または巨大な幅を指定された場合にメモリが際限なく増加していました（潜在的な DoS）。このような入力は、現在はエラーで拒否されます。[#75143](https://github.com/StarRocks/starrocks/pull/75143)
- 複数ステートメントの stream load タスクが削除された際に、トランザクション状態のコールバックが登録解除されていませんでした。[#75188](https://github.com/StarRocks/starrocks/pull/75188)
- スピルパーティションのソート中にクエリがキャンセルされた場合のクラッシュ。[#75140](https://github.com/StarRocks/starrocks/pull/75140)
- テーブル関数の実行中、クエリのメモリ上限が適用されていませんでした。[#75179](https://github.com/StarRocks/starrocks/pull/75179)
- `floor` または `ceil` という名前の列を選択すると、パース時に ClassCastException で失敗していました。[#75241](https://github.com/StarRocks/starrocks/pull/75241)
- 直前のチャンクが後段で変更された場合に、`OrderedPartitionExchanger` で heap-use-after-free が発生していました。[#75279](https://github.com/StarRocks/starrocks/pull/75279)
- FE メタデータロックの正確性に関する3つの競合。[#74968](https://github.com/StarRocks/starrocks/pull/74968)
- スピルメトリクスの記録時に、ロードのスピルが存在しないクエリコンテキストを参照してしまうことがありました。[#75236](https://github.com/StarRocks/starrocks/pull/75236)
- 階層型名前空間を持たないストレージアカウントでの ADLS2 `ListPaths` により、CN クラッシュや vacuum の失敗が発生していました。[#75166](https://github.com/StarRocks/starrocks/pull/75166)
- BE/CN の JVM メトリクスが無効な Prometheus の `# TYPE` 行を出力していました。[#75240](https://github.com/StarRocks/starrocks/pull/75240)
- JIT コード生成で LARGEINT リテラルが64ビットに切り詰められ、誤った結果が生成されていました。[#75137](https://github.com/StarRocks/starrocks/pull/75137)
- 外部 Iceberg テーブルに対する結合された ALTER TABLE が、既にキューに入っているアクションを再実行していました。[#74036](https://github.com/StarRocks/starrocks/pull/74036)
- ビルド側の列の nullability 不一致に起因する nested-loop join のクラッシュ。[#75343](https://github.com/StarRocks/starrocks/pull/75343)
- FE のメモリ使用量が過大になるのを避けるため、Iceberg のマニフェスト列統計情報を選択的にキャッシュするようになりました。[#75395](https://github.com/StarRocks/starrocks/pull/75395)
- `addPhysicalPartition` が1回の呼び出しで物理パーティションを1つしか作成できず、ランダム分散テーブルの物理パーティションのバックフィルが非常に遅くなっていました。[#75430](https://github.com/StarRocks/starrocks/pull/75430)
- `information_schema.task_runs` 述語ルックアップにおける SQL インジェクションの脆弱性。[#75520](https://github.com/StarRocks/starrocks/pull/75520)
- 1つのクエリ内で複数の UNNEST 呼び出しが同じ配列列を参照した場合に発生する BE クラッシュ（SIGSEGV）。[#75012](https://github.com/StarRocks/starrocks/pull/75012)
- exchange ノードをまたぐネストした辞書エンコード式の変換が不正だった問題。[#75246](https://github.com/StarRocks/starrocks/pull/75246)
- オプティマイザが式を複製した際に join skew ヒントが失われる問題。[#68964](https://github.com/StarRocks/starrocks/pull/68964)
- ビューが参照するテーブルを収集する際に CTE 参照をスキップしていなかった問題。[#74813](https://github.com/StarRocks/starrocks/pull/74813)
- 構造体フィールド名が有効な JSON パスでない場合に `CAST(json AS STRUCT<...>)` で BE が異常終了する問題。[#75355](https://github.com/StarRocks/starrocks/pull/75355)
- 一時的な Parquet 辞書コード列が実行プランの上位層に漏れる可能性があった問題。[#74452](https://github.com/StarRocks/starrocks/pull/74452)
- ソート列削除の最適化によって結果が不正になる問題。[#74983](https://github.com/StarRocks/starrocks/pull/74983)
- UNNEST の結果である構造体タイプが、入力配列の要素タイプと一貫した形で絞り込まれていなかった問題。[#75445](https://github.com/StarRocks/starrocks/pull/75445)
- FE の EOS キャンセルと BE のステージ2デプロイの間で競合が発生し、正常に完了したクエリがキャンセル扱いになる可能性があった問題。[#75009](https://github.com/StarRocks/starrocks/pull/75009)
- ジョイン並べ替えのプルーニングによって、述語がまだ参照している列が削除される可能性があった問題。[#74791](https://github.com/StarRocks/starrocks/pull/74791)
- メタデータイメージのダンプが一部のデータベースロックの取得に失敗した際にグローバルメタデータロックが解放されず、後続のメタデータ操作がブロックされる問題。[#75488](https://github.com/StarRocks/starrocks/pull/75488)
- `StringSearch::_pattern` が初期化されないままになっており、`split_debug_symbol` のログ出力が不正だった問題。[#75614](https://github.com/StarRocks/starrocks/pull/75614)
- `LIKE` に単一文字ワイルドカード `_` を使用すると、GIN 転置インデックスを持つ列で誤った結果が返される問題。[#75551](https://github.com/StarRocks/starrocks/pull/75551)
- 共有データの主キーインデックス再構築中に、セグメントイテレータのベクトルの位置がずれる可能性があった問題。[#74887](https://github.com/StarRocks/starrocks/pull/74887)
- ファイルバンドリングが有効な場合、孤立したバンドルセグメントが共有としてフラグ付けされていなかったため、vacuum が兄弟タブレットがまだ参照しているバンドルファイルを削除してしまい、後続の publish が「Object ... does not exist」というエラーで失敗する問題。[#75689](https://github.com/StarRocks/starrocks/pull/75689)
- `histogram()` がバケット数が正でない場合にクラッシュしていた問題を修正し、現在はエラーを返すようになりました。[#75041](https://github.com/StarRocks/starrocks/pull/75041)
- フラット JSON 列が NOT NULL から nullable に変更された際に発生する Compaction のクラッシュ（`JsonMergeIterator` の CHECK 失敗）。[#75680](https://github.com/StarRocks/starrocks/pull/75680)
- ジョインチューニングガイドがジョインを再構築した際に、共通の述語オペレータが失われる問題。[#75773](https://github.com/StarRocks/starrocks/pull/75773)
- `OptExpression` 内の不変な inputs リストに起因する `ApplyTuningGuideRule` の `UnsupportedOperationException`。[#70785](https://github.com/StarRocks/starrocks/pull/70785)
- `SHOW PARTITIONS` と `partitions_meta` が、共有データテーブルにおいて物理パーティションごとの数ではなく、論理パーティションのバケット数を報告していた問題。[#75734](https://github.com/StarRocks/starrocks/pull/75734)
- `NLJoinProbeOperator::pull_chunk` 内のメモリ割り当て例外によって、クエリを失敗させる代わりに BE がクラッシュしていた問題。[#75788](https://github.com/StarRocks/starrocks/pull/75788)
- `SHOW CREATE ROUTINE LOAD` が最初のロードプロパティ句の前に余分なカンマを出力し、出力が実行不可能になっていた問題。[#75522](https://github.com/StarRocks/starrocks/pull/75522)
- CTAS（`CREATE TABLE AS SELECT`）が `ENGINE` 句を受け付けず、CTAS を Unified catalog にすることができなかった問題。[#75771](https://github.com/StarRocks/starrocks/pull/75771)
- null セーフ等価（`<=>`）ジョイン条件に対する OR 述語が誤って `UNION ALL` に書き換えられ、誤った結果を返す問題。[#75038](https://github.com/StarRocks/starrocks/pull/75038)
- サブパーティションを持つテーブルに対するクエリキャッシュの正規化処理でクラッシュが発生する問題。[#75789](https://github.com/StarRocks/starrocks/pull/75789)
- `array_map` / `transform` が、all の非 null 入力配列が空の場合に NULL 行を欠落させていた問題。[#75141](https://github.com/StarRocks/starrocks/pull/75141)
- `regexp_extract_all` が長さゼロのキャプチャグループで無限ループに陥る問題。[#75798](https://github.com/StarRocks/starrocks/pull/75798)
- フラット JSON のサブフィールド読み取りで、名前に `.` を含むキーに対して NULL が返される問題。これにより、述語がプッシュダウンされた際にサイレントな行欠落が発生する可能性もありました。[#75583](https://github.com/StarRocks/starrocks/pull/75583)
- UNNEST の出力構造体のサブフィールドが、入力配列側ではなく出力自身のアクセスグループによってプルーニングされてしまい、まだ必要なサブフィールドがプルーニングされる可能性があった問題。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- FE の Iceberg マニフェストデータファイルキャッシュが不完全なファイルセットを返す可能性があり、スキャン計画からデータファイルがサイレントに欠落し、クエリ結果が過少カウントされる問題。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- INSERT のコミット後に Iceberg テーブルメタデータキャッシュが無効化されず、後続のクエリが最新のスナップショットを見逃す可能性があった問題。[#67230](https://github.com/StarRocks/starrocks/pull/67230)

## 4.0.12 {/* #4012 */}

リリース日：2026年6月25日

### 動作の変更 {/* #behavior-changes-4 */}

- `isAdjustedToUTC=false`（タイムゾーン非依存）で書き込まれた Parquet ファイルから INT64 タイムスタンプを読み取る際、`SELECT FROM FILES()` および broker/stream の LOAD は、セッションタイムゾーンのオフセットによって値をシフトしなくなりました。このようなタイムスタンプは、Trino、Spark、および Impala と一貫性を保つ形で壁時計時刻として読み取られるようになりました。以前は、セッションタイムゾーンが UTC でない場合に値がずれていました。[#73674](https://github.com/StarRocks/starrocks/pull/73674)
- CTAS（`CREATE TABLE AS SELECT`）は、ソース側に明示的なユーザー指定の長さ（catalog 列参照、`CAST AS VARCHAR(N)`、または文字列リテラル）がある場合、`VARCHAR(1048576)` に広げるのではなく、宣言された `VARCHAR(N)` の長さを維持するようになりました。これにより、長さ制約を強制可能な状態に保ち、DDL を dbt のスキーマ契約と整合させます。マテリアライズドビューのマテリアライゼーションは、以前と同様に列を広げます。[#73498](https://github.com/StarRocks/starrocks/pull/73498)
- Paimon コネクタは、スキャン分割を計算する際に、常にデフォルト値を使用するのではなく、セッション変数 `connector_max_split_size` を考慮するようになりました。そのため、この変数を調整することで Paimon のスキャン並行性に影響を与えられるようになりました。[#71756](https://github.com/StarRocks/starrocks/pull/71756)

### 改善 {/* #improvements-5 */}

- 定数入力に対して定数評価時に変換を畳み込むことで、`base64_to_bitmap` を最適化しました。[#74684](https://github.com/StarRocks/starrocks/pull/74684)
- `ngram_search` が非定数 needle をサポートするようになりました（検索語が定数だけでなくカラム式も指定できます）。[#74675](https://github.com/StarRocks/starrocks/pull/74675)
- Arrow-to-JSON コンバーターが `LARGE_LIST` 型と `FIXED_SIZE_LIST` 型をサポートするようになりました。[#73714](https://github.com/StarRocks/starrocks/pull/73714)
- 統計情報収集時にメモリ負荷を軽減するため、幅の広い文字列カラムを分離するオプトインオプションを追加しました。[#73258](https://github.com/StarRocks/starrocks/pull/73258)
- `information_schema.COLUMNS` が `DATETIME_PRECISION` フィールドに値を設定するようになりました。[#74623](https://github.com/StarRocks/starrocks/pull/74623)
- 同時実行性を向上させるため、`InformationSchemaDataSource` と `FrontendServiceImpl` でデータベース読み取りロックをテーブル単位のインテンシブロックに緩和しました。[#73936](https://github.com/StarRocks/starrocks/pull/73936) [#73913](https://github.com/StarRocks/starrocks/pull/73913)
- 共有なしクラスタ向けにデータベース書き込みロックをテーブル単位のインテンシブ書き込みロックに限定し、レプリカの行数更新をテーブルロックのスコープに限定しました。[#74523](https://github.com/StarRocks/starrocks/pull/74523) [#74521](https://github.com/StarRocks/starrocks/pull/74521)
- 競合を減らすため、routine load のブローカー RPC をジョブ単位の書き込みロックの外に移動しました。[#73591](https://github.com/StarRocks/starrocks/pull/73591)
- JDBC カタログのメタデータアクセスを高速化するため、JDBC の `REMARKS` の取得を `getTable()` のホットパスから遅延実行するようにしました。[#73488](https://github.com/StarRocks/starrocks/pull/73488)
- `information_schema.tables_config` クエリに対して `table_name` 述語をプッシュダウンするようにしました。[#73210](https://github.com/StarRocks/starrocks/pull/73210)
- `BackendLoadStatistic` において、単一メディアの BE ではレプリカごとのスキャンをスキップするようにしました。[#73555](https://github.com/StarRocks/starrocks/pull/73555)
- MySQL チャンネルの結果送信パスに書き込みタイムアウトを追加し、接続がスタックするのを防ぐようにしました。[#73646](https://github.com/StarRocks/starrocks/pull/73646)
- catalog のリサイクルビンサイズのゲージメトリクスを追加しました。[#74440](https://github.com/StarRocks/starrocks/pull/74440)
- vacuum のバッチサイズとリトライ回数のメトリクスを追加し、リトライの集中を減らすため lake vacuum のリトライバックオフに非相関ジッターを追加しました。[#74112](https://github.com/StarRocks/starrocks/pull/74112) [#74108](https://github.com/StarRocks/starrocks/pull/74108)
- セキュリティ脆弱性（CVE）に対応するため、サードパーティ依存関係をアップグレードしました：Netty を 4.1.135.Final に、Tomcat を 9.0.118 に、Thrift を 0.23.0 にアップグレードしました。[#74668](https://github.com/StarRocks/starrocks/pull/74668) [#73797](https://github.com/StarRocks/starrocks/pull/73797) [#73625](https://github.com/StarRocks/starrocks/pull/73625)

### バグ修正 {/* #bug-fixes-5 */}

次の問題が修正されました：

- マルチステートメントトランザクションの stream load が正常にコミットされたにもかかわらず、`information_schema.loads` と `SHOW STREAM LOAD` で `PREPARING` と表示され続けてしまう問題。[#74386](https://github.com/StarRocks/starrocks/pull/74386)
- セッションタイムゾーンが Asia/Shanghai と異なるクラスタで、ロード時刻が BE/FE の thrift 境界をまたいでナイーブなウォールクロック文字列としてやり取りされていたため、`information_schema.loads` から行が暗黙に欠落していた問題。[#73365](https://github.com/StarRocks/starrocks/pull/73365)
- 明示的なトランザクションの `COMMIT` が、単位の不一致によりデータベース書き込みロックを秒単位ではなく `query_timeout` ミリ秒しか待たなかった問題。[#73549](https://github.com/StarRocks/starrocks/pull/73549)
- `current_timestamp` / `now()` カラムのデフォルト値が `ALTER TABLE ... ADD COLUMN` の後に固定されたリテラルとして表示され、FE の再起動や edit-log のリプレイをまたいで失われることがあった問題。[#73455](https://github.com/StarRocks/starrocks/pull/73455)
- `OPERATE ON SYSTEM` 権限なしで `sys.fe_memory_usage` / `sys.fe_locks` にクエリを実行すると、明確なアクセス拒否エラーではなく誤解を招く RPC 失敗メッセージが返されていた問題。[#73567](https://github.com/StarRocks/starrocks/pull/73567)
- キーごとの自動 Hive パーティション統計リフレッシュにより、パーティション数の多いテーブルで Hive Metastore に過負荷がかかることがあった問題。[#73563](https://github.com/StarRocks/starrocks/pull/73563)
- schema change 中に GTID を読み取る際のヌルポインタの問題。[#74855](https://github.com/StarRocks/starrocks/pull/74855)
- 重複排除集計をプッシュダウンした後、空の分析オペレータがプルーニングされなかった問題。[#74810](https://github.com/StarRocks/starrocks/pull/74810)
- 行数が0の場合にパーティション統計情報が破損することがあった問題。[#74801](https://github.com/StarRocks/starrocks/pull/74801)
- ベクトルインデックスの書き換えが共有テーブルスキーマを汚染することがあった問題。[#74785](https://github.com/StarRocks/starrocks/pull/74785)
- 並列プロファイル収集時に `IllegalStateException` が発生していた問題を、Tracer を fork 対応にすることで修正しました。[#74746](https://github.com/StarRocks/starrocks/pull/74746)
- 呼び出し元の FE のタイムアウトが経過しても BE の vacuum タスクが中止されなかった問題。[#74694](https://github.com/StarRocks/starrocks/pull/74694)
- `ChunksPartitioner` でのパーティションコンシューマーエラーが伝播されずに失われていた問題。[#74693](https://github.com/StarRocks/starrocks/pull/74693)
- `blockingAddTabletCtxToScheduler` におけるロックの不整合。[#74596](https://github.com/StarRocks/starrocks/pull/74596)
- `azure_adls2_oauth2_client_endpoint` 設定フィールド名のタイプミス。[#74581](https://github.com/StarRocks/starrocks/pull/74581)
- 見逃されたオペレータの状態遷移についてパイプラインオブザーバーに通知されていなかった問題。[#74557](https://github.com/StarRocks/starrocks/pull/74557)
- 保持境界のメタデータが失われている場合に、報告される vacuum ウォーターマークが誤っていた問題。[#74429](https://github.com/StarRocks/starrocks/pull/74429)
- `updateSchemaBackendId` 中の `MaterializedIndexMeta` に関するデータ競合。[#74412](https://github.com/StarRocks/starrocks/pull/74412)
- 非主キーのレプリカが永続的なバージョンホールでスタックすることがあった問題。現在は自己修復するようになりました。[#74408](https://github.com/StarRocks/starrocks/pull/74408)
- JIT コンパイルが失敗した際の `LLVMContext` の use-after-free の問題。[#74396](https://github.com/StarRocks/starrocks/pull/74396)
- `ADMIN SHOW REPLICA STATUS` の欠落レプリカ行におけるカラムの不一致。[#74393](https://github.com/StarRocks/starrocks/pull/74393)
- float と int が混在する WHEN と結果の型を持つ `CASE WHEN` に対して無効な JIT IR が生成されていた問題。[#74382](https://github.com/StarRocks/starrocks/pull/74382)
- クラスタスナップショットが失敗し続けると `CatalogRecycleBin` が固まってしまっていた問題。[#74379](https://github.com/StarRocks/starrocks/pull/74379)
- 同一の明示的なトランザクション内で以前に変更されたテーブルを対象とする部分更新が、明確なエラーで拒否されるようになりました。[#74344](https://github.com/StarRocks/starrocks/pull/74344)
- 不変パーティションの更新がトランザクションのコンピュートリソースを使用していませんでした。[#74316](https://github.com/StarRocks/starrocks/pull/74316)
- パーティションジョインによって発生し得る境界外エラー。[#74315](https://github.com/StarRocks/starrocks/pull/74315)
- FE フォロワーにおいて、データベースレベルの UDF がリネーム後のターゲットデータベースに復元されていませんでした。[#74313](https://github.com/StarRocks/starrocks/pull/74313)
- 非ルートの複合述語が `NotPushDown` ではなく `EOF` を返していました。[#74218](https://github.com/StarRocks/starrocks/pull/74218)
- routine load の `origStmt` を永続化する際、テーブル名がバッククォートで囲まれていませんでした。[#74188](https://github.com/StarRocks/starrocks/pull/74188)
- assert-num-rows におけるアサーション名のルックアップエラー。[#74178](https://github.com/StarRocks/starrocks/pull/74178)
- 集計処理において型が一致しない集計関数が使用されていました。[#74159](https://github.com/StarRocks/starrocks/pull/74159)
- 強制終了されたタスク実行がアーカイブされず、セッションプレフィックス付きのタスク実行タイムアウトが尊重されていませんでした。[#74146](https://github.com/StarRocks/starrocks/pull/74146)
- `RENAME` と `SWAP`（テーブルおよびマテリアライズドビュー向け）は、同時変更による問題を回避するためにデータベースの書き込みロックを取得するようになりました。[#74100](https://github.com/StarRocks/starrocks/pull/74100)
- 主キーテーブルのマルチステートメントトランザクションで op_writes をバッチ処理する際、複合ロウセットの統計が合算されていませんでした。[#74059](https://github.com/StarRocks/starrocks/pull/74059)
- 重複排除集計のソースが完了した際、シンクに通知されていませんでした。[#74055](https://github.com/StarRocks/starrocks/pull/74055)
- `_statistics_` を削除した際に `pipe_file_list` が再作成されていませんでした。[#73970](https://github.com/StarRocks/starrocks/pull/73970)
- `TabletInvertedIndex.deleteTablets` でのクラッシュを、空の入力をスキップする高速パスによって修正しました。[#73955](https://github.com/StarRocks/starrocks/pull/73955)
- タスク manager が、タスク実行に対して不正な編集ログを書き込む可能性がありました。[#73882](https://github.com/StarRocks/starrocks/pull/73882)
- データディレクトリのロードスレッドにおける `set_thread_name` の競合。[#73862](https://github.com/StarRocks/starrocks/pull/73862)
- `TabletSinkSender::_send_chunk_by_node` における競合状態。[#73820](https://github.com/StarRocks/starrocks/pull/73820)
- `OlapTableSink` でのメモリ会計の誤り。[#73807](https://github.com/StarRocks/starrocks/pull/73807)
- コネクタの読み取りバイト数統計が不正でした。[#73799](https://github.com/StarRocks/starrocks/pull/73799)
- `BACKUP ON (ALL FUNCTION)` / `(ALL EXTERNAL CATALOGS)` の失敗。[#73790](https://github.com/StarRocks/starrocks/pull/73790)
- all の値が null の場合に `NullableColumnUnaryFunction` が小数点以下の桁数（scale）を失っていました。[#73789](https://github.com/StarRocks/starrocks/pull/73789)
- サブライターに追記がない場合に発生する FlatJSON のクラッシュ。[#73730](https://github.com/StarRocks/starrocks/pull/73730)
- broker load 中に `LargeList` / `FixedSizeList` を JSON 列に変換できませんでした。[#73718](https://github.com/StarRocks/starrocks/pull/73718)
- JSON ロード中にネスト型の部分追記が失敗していました。[#73715](https://github.com/StarRocks/starrocks/pull/73715)
- パーティションが同時に削除された場合に `StatisticsCalcUtils` で発生する NPE。[#73711](https://github.com/StarRocks/starrocks/pull/73711)
- `RuntimeProfileParser` において、小数値の単位カウンターが解析されていませんでした。[#73683](https://github.com/StarRocks/starrocks/pull/73683)
- ネストされたマテリアライズドビューのリフレッシュ中に発生する NPE。[#73644](https://github.com/StarRocks/starrocks/pull/73644)
- lake の `publish_log_version` において、マルチステートメントトランザクションが正しく処理されていませんでした。[#73423](https://github.com/StarRocks/starrocks/pull/73423)
- 空の `ALTER TABLE` 句が拒否されるようになり、`OPTIMIZE` のリプレイが改善されました。[#73352](https://github.com/StarRocks/starrocks/pull/73352)
- Iceberg メタデータエントリがピン留めされた際のディスクキャッシュのオーバーフロー。[#71651](https://github.com/StarRocks/starrocks/pull/71651)

## 4.0.11 {/* #4011 */}

リリース日：2026 年 6 月 5 日

### 動作の変更 {/* #behavior-changes-5 */}

- `get_json_string` および他の `get_json_*` 関数は、`ALLOW_THROW_EXCEPTION` のもとで暗黙の VARCHAR から JSON への解析が失敗した場合、NULL ではなく JSON の解析エラーを返すようになりました。デフォルトの動作（モードが無効な場合に NULL を返す）は変更されていません。[#73199](https://github.com/StarRocks/starrocks/pull/73199)
- `pipeline_enable_large_column_checker` がデフォルトで有効になりました。[#72798](https://github.com/StarRocks/starrocks/pull/72798)

### 改善 {/* #improvements-6 */}

- lake の書き込みパスにおけるロードのスピルファイルは、トランザクション ID をファイル名に埋め込んだフラットな単一階層のディレクトリ構成を使用するようになり、トランザクション ID ベースの vacuum パスによって回収されるようになりました。これにより、一括削除処理が書き込みのホットパスから切り離され、vacuum によって BE のクラッシュで漏れたスピルファイルをクリーンアップできるようになりました。[#73064](https://github.com/StarRocks/starrocks/pull/73064)
- SHOW 文（`SHOW GRANTS` や `SHOW WAREHOUSES` など）が明示的なトランザクション内で許可されるようになったため、SHOW を自動的に発行する BI/JDBC クライアントがトランザクションフローを壊すことがなくなりました。[#72954](https://github.com/StarRocks/starrocks/pull/72954)
- Java UDAF および UDTF が STRUCT の引数と戻り値の型をサポートするようになりました。[#72911](https://github.com/StarRocks/starrocks/pull/72911)
- スカラー Java UDF が STRUCT 引数をサポートするようになりました。[#72620](https://github.com/StarRocks/starrocks/pull/72620)
- Java UDF が DATE および DATETIME タイプをサポートするようになりました。[#72337](https://github.com/StarRocks/starrocks/pull/72337)
- Java UDF が ARRAY/MAP のネスト型をサポートするようになりました。[#72283](https://github.com/StarRocks/starrocks/pull/72283)
- FE 設定 `deploy_serialization_min_thread_pool_size` を追加しました。[#72274](https://github.com/StarRocks/starrocks/pull/72274)
- `add_partition_value` の重複排除がヒットした場合に、冗長なパーティションキー式のビルドをスキップするようにしました。[#73156](https://github.com/StarRocks/starrocks/pull/73156)
- `PaimonMetadata#getTableVersionRange` における `latestSnapshot()` の冗長な呼び出しを回避しました。[#72892](https://github.com/StarRocks/starrocks/pull/72892)
- スカラーオペレーターの共通部分式除去において、可換な AND/OR 式の重複を排除しました。[#72823](https://github.com/StarRocks/starrocks/pull/72823)

### バグ修正 {/* #bug-fixes-6 */}

以下の問題が修正されました：

- UDAF キャッシュによって引き起こされるメモリリーク。[#74025](https://github.com/StarRocks/starrocks/pull/74025)
- 集計コンバイン関数における不正な実装。[#74169](https://github.com/StarRocks/starrocks/pull/74169)
- 共有データのコンバイントランザクションログモードにおいて、パーティションごとのコーディネータークレームが各送信者のオープン時に再記録されず、トランザクションログが失われる可能性があった問題。[#73962](https://github.com/StarRocks/starrocks/pull/73962)
- カスタム `LocationProvider` を使用する Iceberg テーブルでの読み取り失敗。`SerializableTable` 内で `LocationProvider` を遅延初期化することで修正しました。[#73482](https://github.com/StarRocks/starrocks/pull/73482)
- `de.javakaffee` `UnmodifiableCollectionsSerializer` によって引き起こされるシリアライゼーション失敗。Java 17 互換バージョンに置き換えて修正しました。[#73458](https://github.com/StarRocks/starrocks/pull/73458)
- `HdfsFsManager` のコピーエラーメッセージに、根本原因が含まれるようになりました。[#73414](https://github.com/StarRocks/starrocks/pull/73414)
- `DeltaWriter::commit()` における `SegmentFlushTask` の並行競合状態。[#73371](https://github.com/StarRocks/starrocks/pull/73371)
- ソートマージプロバイダーのエラーが失われることなく、フラグメントコンテキストに伝播されるようになりました。[#73337](https://github.com/StarRocks/starrocks/pull/73337)
- Hive ビューに対する Ranger の行フィルター／マスキングポリシーがスキップされ、ビューまたはそのベーステーブルに対するポリシーが適用されない問題。[#73265](https://github.com/StarRocks/starrocks/pull/73265)
- セキュリティ脆弱性（CVE）に対処するため、libthrift を 0.23.0 にアップグレードしました。[#73243](https://github.com/StarRocks/starrocks/pull/73243)
- `HttpClient` インスタンスを再利用することで修正した、FE のファイルディスクリプタリーク。[#73239](https://github.com/StarRocks/starrocks/pull/73239)
- Parquet のブローカーロードエラーに、ファイル／列／行のコンテキストが含まれるようになりました。[#73236](https://github.com/StarRocks/starrocks/pull/73236)
- Spark コネクタの外部スキャンにおいて、空の `col_name` を持つ出力スロットに対するスロット検索の失敗。[#73225](https://github.com/StarRocks/starrocks/pull/73225)
- グレースフルエグジット中の `SinkBuffer` におけるクラッシュ。[#73202](https://github.com/StarRocks/starrocks/pull/73202)
- Query Cache がローカルシャッフル集計と競合する問題。[#73194](https://github.com/StarRocks/starrocks/pull/73194)
- フラグメントの終了処理をまたいだ Hive パーティションディスクリプタの use-after-free。[#73176](https://github.com/StarRocks/starrocks/pull/73176)
- `localtime_r` を使用することで修正した、lake vacuum におけるスレッドセーフティの問題。[#73088](https://github.com/StarRocks/starrocks/pull/73088)
- クエリコンテキストの破棄中における `PipelineTimerTask` `doRun` とスケジュール解除との間の競合状態。[#73082](https://github.com/StarRocks/starrocks/pull/73082)
- DB ロックを緩和することで低減した、読み取り専用クエリエンジンパスにおけるロック競合。[#73067](https://github.com/StarRocks/starrocks/pull/73067)
- JDBC catalog 内の SQL Server テーブルを用いたマテリアライズドビューのリフレッシュ失敗。[#72962](https://github.com/StarRocks/starrocks/pull/72962)
- `JDBCScanner::_init_jdbc_scanner` における JNI のローカル参照リーク。[#72913](https://github.com/StarRocks/starrocks/pull/72913)
- パーティション TopN が子の出力列を失う可能性があった問題。[#72848](https://github.com/StarRocks/starrocks/pull/72848)
- INSERT OVERWRITE の再プランニング前に `LambdaArgument.transformedOp` がクリアされていなかったことによる不正なプラン。[#72832](https://github.com/StarRocks/starrocks/pull/72832)
- 外部リソースのクリーンアップ中にコーディネーターロックが保持されていた問題。[#72830](https://github.com/StarRocks/starrocks/pull/72830)
- `Locker` のロールバックが例外安全になり、アンロック順序が修正されました。[#72789](https://github.com/StarRocks/starrocks/pull/72789)
- `ColumnDict.merge` における不正なバイトオーダー。符号なしバイトオーダーを使用するようになりました。[#72778](https://github.com/StarRocks/starrocks/pull/72778)
- 一時的な `std::string` へのフォーマット時に発生するスタックバッファオーバーフロー。[#72728](https://github.com/StarRocks/starrocks/pull/72728)
- 小さな LIMIT に対して集計のスピルを無効化する際に、HAVING 句がチェックされるようになりました。[#72705](https://github.com/StarRocks/starrocks/pull/72705)
- runtime_filter ワーカーのドレイン時に、転送された RPC をジョインすることで発生していたハング。[#72626](https://github.com/StarRocks/starrocks/pull/72626)
- 外部結合に対するマテリアライズドビューにおける、不正な遅延実体化スロットの null 許容性。[#72621](https://github.com/StarRocks/starrocks/pull/72621)
- 通常のロウセットコミットを適用した際に、`merge_condition` が保持されていなかった問題。[#72542](https://github.com/StarRocks/starrocks/pull/72542)
- DB ロックを緩和することで低減した、クローン中の `TabletScheduler` / `TabletSchedCtx` ホットパスにおけるロック競合。[#72475](https://github.com/StarRocks/starrocks/pull/72475)
- `Locker` が、部分的な集中ロック取得をロールバックしていなかった問題。[#72423](https://github.com/StarRocks/starrocks/pull/72423)
- スピル可能なハッシュジョインプローブのクラッシュ。[#72397](https://github.com/StarRocks/starrocks/pull/72397)
- COALESCE の子要素が JOIN USING トランスフォーマーで共通タイプにキャストされるようになりました。[#72338](https://github.com/StarRocks/starrocks/pull/72338)
- 単一テーブルの proc ディレクトリに対して DB READ ロックが広範囲に保持されていた問題を修正し、テーブル単位に緩和しました。[#72334](https://github.com/StarRocks/starrocks/pull/72334)
- マテリアライズドビューのプランコンテキストをキャッシュする際のメモリリーク。[#72300](https://github.com/StarRocks/starrocks/pull/72300)
- FSE-v2 が共有データのソート済み schema change にスキーマを設定していなかった問題。[#72235](https://github.com/StarRocks/starrocks/pull/72235)
- `ConsistencyChecker` が定期スキャン中に DB READ ロックを広範囲に保持していた問題を修正し、テーブル単位の READ に緩和しました。[#72218](https://github.com/StarRocks/starrocks/pull/72218)
- `information_schema.warehouse_queries` をクエリした際の BE クラッシュ。[#72019](https://github.com/StarRocks/starrocks/pull/72019)
- CRLF CSV 入力において、末尾の `\r` が閉じ囲み文字の前で除去されていなかった問題。[#71866](https://github.com/StarRocks/starrocks/pull/71866)
- external catalog をクエリした際に、Paimon の主キー列が誤って非 NULL 許容としてマークされていた問題。[#71660](https://github.com/StarRocks/starrocks/pull/71660)
- URI がすでにスラッシュで終わっている場合に JDBC URL を構築する際に冗長な二重スラッシュが作成され、ClickHouse のような厳格なドライバーで問題が発生していた不具合。[#70992](https://github.com/StarRocks/starrocks/pull/70992)

## 4.0.10 {/* #4010 */}

リリース日：2026年5月9日

### 動作の変更 {/* #behavior-changes-6 */}

- `INSERT INTO FILES` によって生成されるエラーメッセージ内でクラウドストレージの認証情報がマスクされるようになり、エラーログや `SHOW LOAD` の出力でシークレットが誤って露出することを防止します。[#71245](https://github.com/StarRocks/starrocks/pull/71245)
- StarRocks は、Hive の catalog における挿入専用の ACID Hive テーブルへのクエリを許可しなくなりました。これまでは、INSERT の OVERWRITE 操作が認識されていなかったため、このようなクエリが実際に可視である行数よりも多くの行を黙って返す場合がありました。影響を受けるテーブルは、誤った結果の代わりに明示的なエラーを返すようになりました。[#71460](https://github.com/StarRocks/starrocks/pull/71460)

### 改善 {/* #improvements-7 */}

- 多数のパーティションを持つテーブルのパーティションロード中に発生する冗長な Jackson `ObjectMapper` のアロケーションを削減するため、Iceberg の `PartitionData` 構築に Avro スキーマキャッシュを追加しました。[#72215](https://github.com/StarRocks/starrocks/pull/72215)
- `CatalogRecycleBin.getAdjustedRecycleTimestamp` を最適化し、呼び出しのたびにテーブル ID マップを再構築しないようにしたことで、ごみ箱のクリーンアップと tablet のスケジューリングオーバーヘッドを削減しました。[#72128](https://github.com/StarRocks/starrocks/pull/72128)
- `OlapTableSink.createLocation` は共有データモードで tablet のロケーション検索をバッチ処理するようになり、これまでプランナーのクリティカルセクションを停滞させていた tablet 単位の StarOS RPC を削除しました。[#72041](https://github.com/StarRocks/starrocks/pull/72041)
- Java UDAF インスタンスはクエリごとに一度だけロードおよび初期化され、パイプラインドライバーのインスタンス間で再利用されるようになり、高 `pipeline_dop` 時のドライバー準備にかかる線形のオーバーヘッドを削減しました。[#72038](https://github.com/StarRocks/starrocks/pull/72038)
- ローカルキャッシュがミスしたために StarOS ワーカーが `starmgr` からシャード情報を取得するフォールバックを行ったタイミングを追跡するため、BE メトリクス `starrocks_be_staros_shard_info_fallback_total` と `starrocks_be_staros_shard_info_fallback_failed_total` を追加しました。[#71620](https://github.com/StarRocks/starrocks/pull/71620)
- ファイルバンドルの書き込みは、tablet ローカルのアグリゲーターを優先的に使用するようになり、バンドルされた tablet メタデータパスでノード間のシャード情報検索が不要になりました。[#71613](https://github.com/StarRocks/starrocks/pull/71613)
- 監査ログのエントリに、各クエリで参照されたクエリ対象のテーブルとビューが含まれるようになりました。[#71596](https://github.com/StarRocks/starrocks/pull/71596)
- `INSERT INTO FILES` の CSV エクスポートが、フィールドの引用符付けとエスケープを制御する `csv.enclose` および `csv.escape` プロパティをサポートするようになりました。[#71589](https://github.com/StarRocks/starrocks/pull/71589)
- DN パターンによる LDAP 直接バインド認証を追加し、シングルテナントの LDAP 構成において管理者用の検索アカウントが不要になりました。[#71559](https://github.com/StarRocks/starrocks/pull/71559)
- 共有データクラスタ向けに `starrocks_fe_tablet_num` メトリクスを追加し、共有なしのメトリクスセットと一致させました。[#71444](https://github.com/StarRocks/starrocks/pull/71444)
- `star_mgr_meta_sync_interval_sec` は `ADMIN SET FRONTEND CONFIG` を通じて実行時に変更可能になりました。新しい間隔は FE の再起動なしに次回の同期サイクルで有効になります。[#71675](https://github.com/StarRocks/starrocks/pull/71675)

### バグ修正 {/* #bug-fixes-7 */}

以下の問題が修正されました：

- 共有データの結合トランザクションログモードにおいて、パーティション単位のコーディネーターディスパッチへの INSERT が、正当なトランザクションログを孤立したものとして誤分類し破棄してしまうことがあり、トランザクションが非 VISIBLE 状態のまま固着するレースコンディション。[#72237](https://github.com/StarRocks/starrocks/pull/72237)
- 共有データの結合トランザクションログモードにおいて、`_incremental_open_node_channel` チャネルが、従来の「sender_id == 0 が all ログを収集する」というルールがインクリメンタルチャネルに適用されなかったために、トランザクションログを黙って破棄してしまう問題。[#71992](https://github.com/StarRocks/starrocks/pull/71992)
- プロファイルのシリアライズ中に別のスレッドがカウンターの最小値／最大値をリセットした場合、`RuntimeProfile::to_thrift()` が `std::bad_optional_access` で BE をクラッシュさせることがあった問題。[#72904](https://github.com/StarRocks/starrocks/pull/72904)
- 片側が空の値を提供した場合に、フラット JSON のマージ結果に不整合が生じる問題。[#72973](https://github.com/StarRocks/starrocks/pull/72973)
- ユーザーが `PROPERTIES` 内で `format-version` を明示的に指定した場合、Iceberg テーブルに対する `CREATE TABLE` が「Multiple entries with same key: format-version」で失敗していた問題。[#72828](https://github.com/StarRocks/starrocks/pull/72828)
- `CompactionScheduler.startCompaction` のロックスコープが、単一テーブルのクリティカルな処理全体にわたって DB 全体の READ ロックを保持しており、同じデータベース内の他のテーブルに対する並行 DDL をブロックしていた問題。DB 上の IS と対象テーブル上の READ の組み合わせに切り替えました。[#72178](https://github.com/StarRocks/starrocks/pull/72178)
- `StarMgrMetaSyncer.syncTableMetaInternal` および `syncTableColocationInfo` が外部の StarOS RPC をまたいで DB READ / WRITE ロックを保持しており、各 RPC の実行中、データベース内のすべてのテーブルに対する CREATE / DROP / ALTER / RENAME をフリーズさせていた問題。[#72108](https://github.com/StarRocks/starrocks/pull/72108)
- `StarMgrMetaSyncer.getAllPartitionShardGroupId` が、all の cloud 内部テーブルと物理パーティションの全件走査に対して DB READ ロックを保持しており、大規模なカタログにおいて DB の書き込みロックを待つ FE スレッドを停滞させていた問題。[#71614](https://github.com/StarRocks/starrocks/pull/71614)
- `getTableNamesViewWithLock` における冗長な DB READ ロック。基盤となる `nameToTable` は `ConcurrentHashMap` であるため、外側のロックは正確性の向上なしに競合を増やすだけでした。[#72042](https://github.com/StarRocks/starrocks/pull/72042)
- 読み取り専用の `/api/{db}/{table}/_count` REST エンドポイントにおける DB WRITE ロックが、`proximateRowCount()` を計算する上で不要だった問題。[#72053](https://github.com/StarRocks/starrocks/pull/72053)
- tablet の分割、schema change、および alter ジョブなどの操作が、対応する publish を伴わずに `nextVersion` を進めることで予約していたことによるパーティションバージョンのギャップが原因のバッチ公開デッドロック。[#71483](https://github.com/StarRocks/starrocks/pull/71483)
- キャッシュがフルの状態でロウセットメタデータの LRU キャッシュをウォームアップする際、共有なしモードでデッドロックが発生する問題。[#71459](https://github.com/StarRocks/starrocks/pull/71459)
- コンシューマー登録と完了シグナリングの順序が不適切なため、`PipelineTimerTask` が `waitUtilFinished` のまま固まったままになる可能性がある問題。[#72058](https://github.com/StarRocks/starrocks/pull/72058)
- `ConnectorSinkPassthroughExchanger::accept` における競合状態が原因で、`_writer_count` への範囲外ベクターアクセスにより BE が SIGSEGV でクラッシュする問題。[#71848](https://github.com/StarRocks/starrocks/pull/71848)
- 一時的な `shared_ptr` の破棄が原因で `LoadChannel::get_load_replica_status` に use-after-free が発生する問題。[#71843](https://github.com/StarRocks/starrocks/pull/71843)
- 非同期 RPC クロージャ処理における参照カウントの増加漏れが原因で、information schema シンクに use-after-free が発生する問題。[#71513](https://github.com/StarRocks/starrocks/pull/71513)
- decimal 値の幅の処理が不適切なため、`reverse(DecimalV3)` で BE がクラッシュする問題。[#71834](https://github.com/StarRocks/starrocks/pull/71834)
- `UNNEST` が、define-expression に ARRAY 型を持つ列を生成した場合に、下流のグローバル辞書生成と非互換となり BE がクラッシュする問題。[#72027](https://github.com/StarRocks/starrocks/pull/72027)
- `bucket(4, region)` のような無効な transform 引数順序で Iceberg 外部テーブルを作成した際に FE で NPE が発生する問題。FE は現在、通常のアナライザーエラーを返すようになりました。[#71917](https://github.com/StarRocks/starrocks/pull/71917)
- テーブルに対する最初のクエリが統計情報を要求しなかった場合（例えば `SELECT *`）、Iceberg マニフェストデータファイルキャッシュエントリに列統計情報が欠落する問題。[#71913](https://github.com/StarRocks/starrocks/pull/71913)
- テーブルが `bucket(col, N)` でパーティション化されている場合に、`PruneHDFSScanColumnRule` がプレースホルダーの実体化列を注入するため、Iceberg の min/max 最適化が暗黙的にスキップされる問題。[#71863](https://github.com/StarRocks/starrocks/pull/71863)
- `Table.getId()` が識別子ではなく値として比較されるため、Iceberg ベーステーブル上のマテリアライズドビューの書き換えに `AggregateJoinPushDownRule` が失敗する問題。コネクタテーブル ID はプランの再構築のたびに変化する可能性があります。[#71856](https://github.com/StarRocks/starrocks/pull/71856)
- メタストアがファイルシステム上に存在しない場所を持つパーティションを列挙した場合に、INSERT OVERWRITE を Hive 動的パーティションに失敗する問題。欠落しているパーティションディレクトリは、現在はコミット前に作成されるようになりました。[#71810](https://github.com/StarRocks/starrocks/pull/71810)
- Arrow が辞書型の列（配列、構造体、マップにネストされた辞書を含む）を返した場合に、Parquet スキャナーが失敗する（`Illegal converting from arrow type(dictionary) ...`）問題。[#71855](https://github.com/StarRocks/starrocks/pull/71855)
- `ColocatedBackendSelector.Assignment` の増分バッチ間で以前のバッチの古いスキャン範囲が残留し、ファイルが再デプロイおよび再スキャンされる問題。[#71789](https://github.com/StarRocks/starrocks/pull/71789)
- Exchange のシャッフル列をプルーニングした後に `PruneShuffleColumnRule` が Join の `outputProperty` を更新せず、下流の分散が不正になる問題。[#72003](https://github.com/StarRocks/starrocks/pull/72003)
- マルチステージのマテリアライズドビュー書き換えの第一段階で `PushDownJoinOnExpressionToChildProject` が無効化された際に、プロジェクトノードの欠落によりシャッフル分散が不正になる問題。[#71075](https://github.com/StarRocks/starrocks/pull/71075)
- 述語の正規化により同一のスカラーサブクエリのプレースホルダーが複数回出現した場合に、`ReplaceSubqueryRewriteRule` 内で `Apply` のアタッチメントが重複する問題。[#71155](https://github.com/StarRocks/starrocks/pull/71155)
- `EventScheduler` における短絡処理の問題で、完了した join プローブがパイプラインの完了状態への遷移を妨げる可能性がある問題。[#71740](https://github.com/StarRocks/starrocks/pull/71740)
- `aws.s3.iam_role_arn` 経由で設定された AWS assume-role が JNI スキャナー（RCFile / Avro / SequenceFile / Hudi）に適用されず、S3 の 403 エラーが発生する問題。[#71422](https://github.com/StarRocks/starrocks/pull/71422)
- 日付リテラルが Oracle の NLS フォーマットと一致しないため、Oracle JDBC の述語プッシュダウンが無効な SQL を生成する問題。リテラルは現在 `date '...'` として出力されるようになりました。[#71412](https://github.com/StarRocks/starrocks/pull/71412)
- 共有データモードにおいて、follower FE が DDL を leader に転送し、FE ジャーナルのリプレイのみを待機することで StarMgr ジャーナルを見逃し、テーブル作成直後のクエリに対して「no queryable replica」エラーが発生する問題。[#71263](https://github.com/StarRocks/starrocks/pull/71263)
- Primary Key tablet 向けの `get_tablet_stats` が、各セグメントごとに `get_del_vec_in_meta()` を通じて `TabletMetadata` 全体を繰り返しリロードする問題。[#71672](https://github.com/StarRocks/starrocks/pull/71672)
- 実際のスキーマではなくプレースホルダー名が出力されるため、空の結果セットが `r` という列名を返す Arrow Flight の問題。[#71534](https://github.com/StarRocks/starrocks/pull/71534)
- CLONE スレッドプールのリサイズ時に、`parallel_clone_task_per_path` の更新がストアパス数を含んでいない問題。[#71484](https://github.com/StarRocks/starrocks/pull/71484)
- リソースグループのユーザークラシファイアが、`CREATE USER` では許可されていた数字始まりのユーザー名を拒否する問題。クラシファイアは現在、`CREATE USER` と同じ検証ルールを使用するようになりました。[#71470](https://github.com/StarRocks/starrocks/pull/71470)
- `isRegistered()` が false の場合に `HttpServerHandler.channelInactive` が `unregisterConnection` をスキップし、早期に失敗したリクエストに対する接続マップエントリがリークする問題。[#72006](https://github.com/StarRocks/starrocks/pull/72006)
- Java UDF の JNI 呼び出し（`NewObject`、`NewArray`、`NewStringUTF` など）が例外や null 戻り値をチェックせず、サイレントな失敗や未定義の動作を引き起こす問題。[#71734](https://github.com/StarRocks/starrocks/pull/71734)
- `be_tablets.DATA_SIZE` が、ロウセットの列データバイト数ではなく `total_disk_size`（ロウセット埋め込みインデックスおよび lake PK tablet の永続性 PK インデックスを含む）を報告する問題。[#70735](https://github.com/StarRocks/starrocks/pull/70735)
- 削除すべきシャードがない場合でも `StarMgrMetaSyncer` が「Failed to batch drop tablets」という警告を出力してしまう問題。[#72209](https://github.com/StarRocks/starrocks/pull/72209)
- CVE-2026-42198（pgjdbc）および CVE-2026-5598（BouncyCastle）：`org.postgresql:postgresql` を 42.7.11 に、BouncyCastle を 1.84 にアップグレードしました。[#72797](https://github.com/StarRocks/starrocks/pull/72797)
- netty の CVE：netty を 4.1.133.Final にアップグレードしました。[#72905](https://github.com/StarRocks/starrocks/pull/72905)
- broker 内の netty / jetty / awssdk / jackson の依存関係をアップグレードすることで broker の CVE をクリーンアップしました。[#72184](https://github.com/StarRocks/starrocks/pull/72184)
- 以前の jetty-http バージョンにおける既知の CVE に対応するため、jetty-http を 9.4.58.v20250814 にアップグレードしました。[#71762](https://github.com/StarRocks/starrocks/pull/71762)
- jetty 9.x が EOL であり、上流からの修正が公開されていないため、ビルドのブロックを解除するために CVE-2026-2332 を一時的にマスクしました。[#71914](https://github.com/StarRocks/starrocks/pull/71914)

## 4.0.9 {/* #409 */}

リリース日：2026 年 4 月 16 日

### 動作の変更 {/* #behavior-changes-7 */}

- VARBINARY 列がネスト型（ARRAY、MAP、または STRUCT）内に現れる場合、StarRocks は現在、MySQL の結果セットにおいて値を正しくバイナリ形式でエンコードするようになりました。以前は、生のバイト列が直接出力されていたため、null バイトや印字不可能な文字に対してテキストプロトコルの解析が壊れる可能性がありました。この変更は、ネスト型内の VARBINARY データを処理する下流のクライアントやツールに影響を与える可能性があります。[#71346](https://github.com/StarRocks/starrocks/pull/71346)
- Routine Load ジョブは、Primary Key サイズ制限を超過させる行などの、リトライ不可能なエラーが発生した場合に自動的に一時停止するようになりました。以前は、このようなエラーが FE のトランザクションステータスハンドラーによってリトライ不可能として認識されなかったため、ジョブは無限にリトライを続けていました。[#71161](https://github.com/StarRocks/starrocks/pull/71161)
- `SHOW CREATE TABLE` 文と `DESC` 文は、現在 Paimon 外部テーブルの Primary Key 列を表示するようになりました。[#70535](https://github.com/StarRocks/starrocks/pull/70535)
- クラウドネイティブ tablet のメタデータ取得操作（`get_tablet_stats` や `get_tablet_metadatas` など）は、共有の `UPDATE_TABLET_META_INFO` プールではなく、専用のスレッドプールを使用するようになりました。これにより、メタデータ取得の競合が修復やその他のタスクに影響を与えることを防ぎます。新しいスレッドプールのサイズは新しい BE パラメータで設定可能です。[#70492](https://github.com/StarRocks/starrocks/pull/70492)

### 改善 {/* #improvements-8 */}

- MySQL プロトコルのレスポンスにおける VARBINARY 値のエンコーディング動作を制御するセッション変数を追加し、クライアント接続でのバイナリ結果のエンコーディングをきめ細かく制御できるようにしました。[#71415](https://github.com/StarRocks/starrocks/pull/71415)
- クラスタスナップショットに `snapshot_meta.json` マーカーファイルを追加し、スナップショット復元前の整合性検証をサポートしました。[#71209](https://github.com/StarRocks/starrocks/pull/71209)
- `WarehouseManager` 内で静かに握りつぶされていた例外に対する警告ログを追加し、サイレント障害の可観測性を向上させました。[#71215](https://github.com/StarRocks/starrocks/pull/71215)
- パフォーマンスの監視と診断をサポートするため、Iceberg メタデータテーブルクエリのメトリクスを追加しました。[#70825](https://github.com/StarRocks/starrocks/pull/70825)
- `regexp_replace()` 関数が FE のクエリプランニング中に定数畳み込みをサポートするようになり、定数文字列引数を持つクエリのプランニングオーバーヘッドを削減しました。[#70804](https://github.com/StarRocks/starrocks/pull/70804)
- Iceberg のタイムトラベルクエリに対するカテゴリ別メトリクスを追加し、監視とパフォーマンス分析を改善しました。[#70788](https://github.com/StarRocks/starrocks/pull/70788)
- update compaction が一時停止した際のログ出力を追加し、Compaction のライフサイクルの可視性を向上させました。[#70538](https://github.com/StarRocks/starrocks/pull/70538)
- `SHOW COLUMNS` が PostgreSQL 外部テーブルの列コメントを返すようになりました。[#70520](https://github.com/StarRocks/starrocks/pull/70520)
- クエリで例外が発生した際にクエリ実行プランをダンプする機能を追加し、ランタイム障害の診断性を向上させました。[#70387](https://github.com/StarRocks/starrocks/pull/70387)
- DDL 操作中の tablet 削除がバッチ処理されるようになり、tablet メタデータへの書き込みロックの競合を削減しました。[#70052](https://github.com/StarRocks/starrocks/pull/70052)
- エラー状態で停止し、通常の方法ではドロップできない同期マテリアライズドビューに対する Force Drop 復旧メカニズムを追加しました。[#70029](https://github.com/StarRocks/starrocks/pull/70029)

### バグ修正 {/* #bug-fixes-8 */}

以下の問題が修正されました：

- プロファイルの `START_TIME` と `END_TIME` がセッションのタイムゾーンで表示されない問題。[#71429](https://github.com/StarRocks/starrocks/pull/71429)
- CASE-WHEN/IF 式を処理する際に `PushDownAggregateRewriter` で発生する共有オブジェクトの変更バグで、クエリ結果が不正になる可能性がありました。[#71309](https://github.com/StarRocks/starrocks/pull/71309)
- スレッド作成に失敗した際にトリガーされる `ThreadPool::do_submit` の use-after-free バグ。[#71276](https://github.com/StarRocks/starrocks/pull/71276)
- `information_schema.tables` が等価述語内の特殊文字を適切にエスケープせず、不正な結果を引き起こす問題。[#71273](https://github.com/StarRocks/starrocks/pull/71273)
- マテリアライズドビューが非アクティブになった後もマテリアライズドビューのスケジューラが実行を続ける問題。[#71265](https://github.com/StarRocks/starrocks/pull/71265)
- 同時実行される ALTER ジョブ間で `UpdateTabletSchemaTask` のタスクシグネチャが衝突し、スキーマ更新タスクがスキップされる可能性があった問題を修正しました。[#71242](https://github.com/StarRocks/starrocks/pull/71242)
- MCV（最頻値）エントリのみを含むヒストグラムで行数推定が NaN 値を生成する問題。[#71241](https://github.com/StarRocks/starrocks/pull/71241)
- AWS SDK 統合における AWS S3 Transfer Manager への依存関係の欠落。[#71230](https://github.com/StarRocks/starrocks/pull/71230)
- `TaskManager` スケジューラのコールバックが現在のノードが Leader かどうかを確認しておらず、Follower ノードでタスクが重複実行される可能性があった問題。[#71156](https://github.com/StarRocks/starrocks/pull/71156)
- Leader 転送リクエストの完了後に `ConnectContext` 情報がクリアされない、スレッドローカルコンテキストの汚染問題。[#71141](https://github.com/StarRocks/starrocks/pull/71141)
- ショートサーキットのポイントルックアップでパーティション述語が欠落し、不正なクエリ結果を引き起こす問題。[#71124](https://github.com/StarRocks/starrocks/pull/71124)
- 生成列の式が参照する列がロードスキーマに存在しない場合に、Stream Load または Broker Load 中に生成列を解析する際に発生する NullPointerException。[#71116](https://github.com/StarRocks/starrocks/pull/71116)
- 並列セグメントおよび rowset ロードのエラー処理パスにおける use-after-free バグ。[#71083](https://github.com/StarRocks/starrocks/pull/71083)
- 同一の publish バッチ内で書き込み操作が Compaction より先に行われた場合に、delvec の孤立エントリが残る問題。[#71049](https://github.com/StarRocks/starrocks/pull/71049)
- 内部でクエリの進捗を確認する際に、HTTP ループバック経由のクエリが `current_queries` の結果に表示される問題。[#71032](https://github.com/StarRocks/starrocks/pull/71032)
- CVE-2026-33870 および CVE-2026-33871。[#71017](https://github.com/StarRocks/starrocks/pull/71017)
- `SharedDataStorageVolumeMgr` における読み取りロックのリーク。[#70987](https://github.com/StarRocks/starrocks/pull/70987)
- `locate()` 関数の入力列と結果列が BinaryColumn 内で同じ NullColumn 参照を共有し、不正な結果を引き起こす問題。[#70957](https://github.com/StarRocks/starrocks/pull/70957)
- 共有なしモードでの ALTER 操作中に、安全な tablet 削除チェックが誤って適用される問題。[#70934](https://github.com/StarRocks/starrocks/pull/70934)
- `_all_global_rf_ready_or_timeout` における競合状態により、グローバルランタイムフィルターが正しく適用されない可能性があった問題。[#70920](https://github.com/StarRocks/starrocks/pull/70920)
- `ACCUMULATED` メトリクスマクロにおける int32 オーバーフローにより、メトリクス値が静かにオーバーフローする問題。[#70889](https://github.com/StarRocks/starrocks/pull/70889)
- 辞書エンコードされた merge GROUP BY クエリにおける集計結果の不正。[#70866](https://github.com/StarRocks/starrocks/pull/70866)
- CVE-2025-54920。[#70862](https://github.com/StarRocks/starrocks/pull/70862)
- `set_finishing` 中にハッシュテーブルの状態処理が不正であることが原因で発生する、集計スピルにおける潜在的なデータ損失の問題。[#70851](https://github.com/StarRocks/starrocks/pull/70851)
- `proxy_pass_request_body` が無効化されている場合に `content-length` ヘッダーがリセットされない問題。[#70821](https://github.com/StarRocks/starrocks/pull/70821)
- spill ディレクトリがロード操作の `DeltaWriter::close()` 中ではなくオブジェクトデストラクタでクリーンアップされており、spill データが早期に削除される可能性があった問題。[#70778](https://github.com/StarRocks/starrocks/pull/70778)
- `FILES()` からの `INSERT INTO ... BY NAME` が部分カラムセットのスキーマを正しくプッシュダウンしていなかった問題。[#70774](https://github.com/StarRocks/starrocks/pull/70774)
- コネクタのスキャンノードがクエリのリトライ時にスキャン範囲のソースをリセットしておらず、リトライ時に誤った結果が返される問題。[#70762](https://github.com/StarRocks/starrocks/pull/70762)
- A→B→A の形式でのディスク再マイグレーション中に GC レースが発生し、主キーモデルのタブレットでロウセットのメタデータが失われる可能性があった問題。[#70727](https://github.com/StarRocks/starrocks/pull/70727)
- クエリスコープのウェアハウスヒントが `ConnectContext` 内で `ComputeResource` オブジェクトをリークし、同一接続上の後続クエリに影響を与える可能性があった問題。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- `MySqlScanNode` と `JDBCScanNode` 内の冗長な結合条件（conjunct）が原因で、`VectorizedInPredicate` のタイプ不一致に関連する BE エラーが発生していた問題。[#70694](https://github.com/StarRocks/starrocks/pull/70694)
- Ubuntu ランタイム環境で `libssl-dev` の依存関係が欠落していた問題。[#70688](https://github.com/StarRocks/starrocks/pull/70688)
- Iceberg マニフェストキャッシュの完全性が読み取り時に検証されておらず、キャッシュが部分的にしか構築されていない場合に誤ったスキャン結果が返される問題。[#70675](https://github.com/StarRocks/starrocks/pull/70675)
- `_tablet_multi_get_rpc` 内の重複したクロージャ参照により、use-after-free が発生する可能性があった問題。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- Iceberg `ManifestReader` での部分的なマニフェストキャッシュ書き込みにより、キャッシュエントリが不完全になり、誤ったスキャン動作を引き起こす可能性があった問題。[#70652](https://github.com/StarRocks/starrocks/pull/70652)
- null リテラル要素を含む配列を処理する際に `array_map()` でクラッシュが発生していた問題。[#70629](https://github.com/StarRocks/starrocks/pull/70629)
- 大きな入力を処理する際に `to_base64()` 関数でスタックオーバーフローが発生していた問題。[#70623](https://github.com/StarRocks/starrocks/pull/70623)
- `FILES()` からの `INSERT INTO ... BY NAME` が名前ベースのマッピングではなく位置ベースのカラムマッピングを使用しており、データが誤ったカラムに書き込まれる問題。[#70622](https://github.com/StarRocks/starrocks/pull/70622)
- `NOT NULL` 制約が `FILES()` から推論されたスキーマに誤ってプッシュダウンされ、nullable カラムのロードが失敗する問題。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- Iceberg 系コネクタに対して、正確な外部マテリアライズドビューのリフレッシュが正しくフォールバックしていなかった問題。[#70589](https://github.com/StarRocks/starrocks/pull/70589)
- 部分的な tablet スキーマを構築する際の `num_short_key_columns` の不一致により、データ読み取りエラーが発生する可能性があった問題。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- `MaskMergeIterator` で子イテレータが使い果たされた際に BE がクラッシュしていた問題。[#70539](https://github.com/StarRocks/starrocks/pull/70539)
- 対応する Iceberg スナップショットが期限切れとなったパーティションを、マテリアライズドビューのリフレッシュジョブが繰り返しリフレッシュしていた問題。[#70523](https://github.com/StarRocks/starrocks/pull/70523)
- starlet の設定パラメータを設定できなかった問題。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- ロックフリーのマテリアライズドビュー書き換えパスが誤ってライブメタデータにフォールバックし、書き換え動作に一貫性がなくなる問題。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- `JoinHashTable::merge_ht` において、式ベースのジョインキーカラムに対してダミー行がスキップされず、誤ったジョイン結果が生じる問題。[#70465](https://github.com/StarRocks/starrocks/pull/70465)
- `InformationFunction` での等価比較が誤っており、特定のクエリで誤った結果が生じる可能性があった問題。[#70464](https://github.com/StarRocks/starrocks/pull/70464)
- `__iceberg_transform_bucket` の内部関数でカラムタイプの不一致が発生していた問題。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- Iceberg のスナップショットタイムスタンプが非単調（non-monotonic）である場合に、Iceberg マテリアライズドビューのリフレッシュが失敗していた問題。[#70382](https://github.com/StarRocks/starrocks/pull/70382)
- ユーザー認証情報が監査ログおよび SQL のリダクション出力に露出していた問題。[#70360](https://github.com/StarRocks/starrocks/pull/70360)
- 物理分割が有効な状態で空の tablet をスキャンした際に CN がクラッシュしていた問題。[#70281](https://github.com/StarRocks/starrocks/pull/70281)
- クエリ最適化中に冗長な CAST が除去された後、VARCHAR のカラム長が保持されない問題。[#70269](https://github.com/StarRocks/starrocks/pull/70269)
- brpc の接続リトライロジックがラップされた `NoSuchElementException` を正しく処理できず、リトライ試行後に接続失敗が発生する問題。[#70203](https://github.com/StarRocks/starrocks/pull/70203)
- 統計情報の推定時に外部ジョインカラムの null 比率が保持されておらず、最適でないクエリプランにつながる問題。[#70144](https://github.com/StarRocks/starrocks/pull/70144)
- poller スレッドで実行されるコネクタの sink 操作におけるメモリトラッカーのリーク。[#70121](https://github.com/StarRocks/starrocks/pull/70121)

## 4.0.8 {/* #408 */}

リリース日：2026 年 3 月 25 日

### 動作の変更 {/* #behavior-changes-8 */}

- `sql_mode` の処理を改善：`DIVISION_BY_ZERO` または `FAIL_PARSE_DATE` モードが設定されている場合、`str_to_date`/`str2date` でのゼロ除算および日付解析の失敗は、サイレントに無視されるのではなくエラーを返すようになりました。[#70004](https://github.com/StarRocks/starrocks/pull/70004)
- `sql_mode` が `FORBID_INVALID_DATE` に設定されている場合、`INSERT VALUES` 句内の無効な日付は、バイパスされるのではなく正しく拒否されるようになりました。[#69803](https://github.com/StarRocks/starrocks/pull/69803)
- 式パーティションの生成列は、`DESC` および `SHOW CREATE TABLE` の出力から非表示になりました。[#69793](https://github.com/StarRocks/starrocks/pull/69793)
- クライアント ID は監査ログに含まれなくなりました。[#69383](https://github.com/StarRocks/starrocks/pull/69383)

### 改善項目 {/* #improvements-9 */}

- ローカル交換バッファのサイズを `dop * local_exchange_buffer_mem_limit_per_driver` に制限するための設定項目 `local_exchange_buffer_mem_limit_per_driver` を追加しました。[#70393](https://github.com/StarRocks/starrocks/pull/70393)
- 冗長なストレージ I/O を削減するため、`check_missing_files` 内でバージョンをまたいだファイル存在チェック結果をキャッシュするようにしました。[#70364](https://github.com/StarRocks/starrocks/pull/70364)
- `desc_hint_split_range` が 0 以下に設定されている場合に、降順 TopN ランタイムフィルターのスプリットおよび逆スキャン範囲を無効化できるようにしました。[#70307](https://github.com/StarRocks/starrocks/pull/70307)
- Trino 方言の `INSERT` 文に対して、`EXPLAIN` および `EXPLAIN ANALYZE` のサポートを追加しました。[#70174](https://github.com/StarRocks/starrocks/pull/70174)
- position delete が存在する場合の Iceberg の読み取りパフォーマンスを最適化しました。[#69717](https://github.com/StarRocks/starrocks/pull/69717)
- 分散キーに基づくマテリアライズドビューのベストセレクター戦略を最適化し、マテリアライズドビューの選択精度を向上させました。[#69679](https://github.com/StarRocks/starrocks/pull/69679)

### バグ修正 {/* #bug-fixes-9 */}

以下の問題を修正しました：

- サポートされていないキャスト操作で JDBC MySQL のプッシュダウンが失敗する問題。[#70415](https://github.com/StarRocks/starrocks/pull/70415)
- マテリアライズドビューのリフレッシュ時の型不一致の問題。マテリアライズドビューのリフレッシュでパーティションタイプを強制するための `mv_refresh_force_partition_type` 設定を追加しました。[#70381](https://github.com/StarRocks/starrocks/pull/70381)
- バックアップからの復元時に `dataVersion` が正しく設定されない問題。[#70373](https://github.com/StarRocks/starrocks/pull/70373)
- マテリアライズドビューのリフレッシュタスクでパーティション名が重複する問題。[#70354](https://github.com/StarRocks/starrocks/pull/70354)
- プレースホルダー引数の代わりに文字列連結を使用した、SLF4J のパラメータ化ログ出力が不正になる問題。[#70330](https://github.com/StarRocks/starrocks/pull/70330)
- Hive テーブル作成時にコメントが設定されない問題。[#70318](https://github.com/StarRocks/starrocks/pull/70318)
- `FileSystemExpirationChecker` が低速な HDFS クローズ操作でブロックされる問題。[#70311](https://github.com/StarRocks/starrocks/pull/70311)
- `OlapTableSink` において、異なるパーティション間で distribute 列の検証が適用されない問題。[#70310](https://github.com/StarRocks/starrocks/pull/70310)
- double 型の加算がオーバーフローした際に、定数畳み込みがエラーではなく INF を生成してしまう問題。[#70309](https://github.com/StarRocks/starrocks/pull/70309)
- Iceberg テーブル作成時のタイプミス：フィールド `comment` の代わりに `common` が使用されていた問題。[#70267](https://github.com/StarRocks/starrocks/pull/70267)
- 一部のシナリオで、Root ユーザーが all の Ranger 権限チェックをバイパスできない問題。[#70254](https://github.com/StarRocks/starrocks/pull/70254)
- データ取り込み中に `query_pool` のメモリトラッカーが負の値になる問題。[#70228](https://github.com/StarRocks/starrocks/pull/70228)
- `OutOfMemoryException` により `AuditEventProcessor` スレッドが終了してしまう問題。[#70206](https://github.com/StarRocks/starrocks/pull/70206)
- `SplitTopNRule` がパーティションプルーニングを正しく適用しない問題。[#70154](https://github.com/StarRocks/starrocks/pull/70154)
- schema change の publish 中に `cal_new_base_version` で範囲外アクセスが発生する問題。[#70132](https://github.com/StarRocks/starrocks/pull/70132)
- マテリアライズドビューの書き換えで、ベーステーブルから削除されたパーティションが無視されてしまう問題。[#70130](https://github.com/StarRocks/starrocks/pull/70130)
- 境界比較における型の不一致により、意図しないパーティション述語プルーニングが発生する問題。[#70097](https://github.com/StarRocks/starrocks/pull/70097)
- BE ランタイムにおいて `str_to_date` がマイクロ秒精度を失う問題。[#70068](https://github.com/StarRocks/starrocks/pull/70068)
- `set_callback_function` でジョインのスピルプロセスがクラッシュする問題。[#70030](https://github.com/StarRocks/starrocks/pull/70030)
- `gcs-connector` をバージョン 3.0.13 にアップグレードした後、Broker Load の GCS 認証が失敗する問題。[#70012](https://github.com/StarRocks/starrocks/pull/70012)
- bthread コンテキストから呼び出された際に `DeltaWriter::close()` で DCHECK が失敗する問題。[#69960](https://github.com/StarRocks/starrocks/pull/69960)
- `AsyncDeltaWriter` のクローズ/終了ライフサイクルにおける use-after-free の競合状態。[#69940](https://github.com/StarRocks/starrocks/pull/69940)
- 競合状態により、書き込みトランザクションの編集ログエントリが欠落する問題。[#69899](https://github.com/StarRocks/starrocks/pull/69899)
- 既知の CVE 脆弱性。[#69863](https://github.com/StarRocks/starrocks/pull/69863)
- `changeCatalogDb` において Follower FE がジャーナルのリプレイを待機しない問題。[#69834](https://github.com/StarRocks/starrocks/pull/69834)
- バックスラッシュのエスケープシーケンスを含む `LIKE` のパターンマッチングが不正になる問題。[#69775](https://github.com/StarRocks/starrocks/pull/69775)
- パーティション列の名前変更後に式解析が失敗する問題。[#69771](https://github.com/StarRocks/starrocks/pull/69771)
- `AsyncDeltaWriter::close` における use-after-free クラッシュ。[#69770](https://github.com/StarRocks/starrocks/pull/69770)
- ローカルパーティション TopN 実行時のクラッシュ。[#69752](https://github.com/StarRocks/starrocks/pull/69752)
- `Partition.hasStorageData` によって引き起こされる `PartitionColumnMinMaxRewriteRule` の不正な動作。[#69751](https://github.com/StarRocks/starrocks/pull/69751)
- ファイルシンクの出力ファイル名で CSV 圧縮サフィックスが重複する問題。[#69749](https://github.com/StarRocks/starrocks/pull/69749)
- `lake_capture_tablet_and_rowsets` が実験的な設定フラグによってゲートされていない問題。[#69748](https://github.com/StarRocks/starrocks/pull/69748)
- シャドウパーティションにおけるパーティション最小値プルーニングが不正になる問題。[#69641](https://github.com/StarRocks/starrocks/pull/69641)
- メソッドのパラメータがジェネリック型を使用している場合に、Java の UDTF/UDAF がクラッシュする問題。[#69197](https://github.com/StarRocks/starrocks/pull/69197)
- クエリプランニング後にクエリごとのメタデータが解放されず、同時クエリ実行時に FE の OOM が発生する。[#68444](https://github.com/StarRocks/starrocks/pull/68444)
- `ConnectContext` 内でクエリスコープのウェアハウスヒントが `ComputeResource` をリークする。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- ロックフリーのマテリアライズドビュー書き換えが誤ってライブメタデータにフォールバックする。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- `_tablet_multi_get_rpc` 内で重複したクロージャ参照が発生する。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- `ReplaceColumnRefRewriter` における無限再帰。[#66974](https://github.com/StarRocks/starrocks/pull/66974)
- `NOT NULL` 制約が誤って `FILES()` テーブル関数スキーマにプッシュダウンされる。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- 部分 tablet スキーマにおける `num_short_key_columns` の不一致。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- 共有データクラスタにおける `COLUMN_UPSERT_MODE` のチェックサムエラー。[#65320](https://github.com/StarRocks/starrocks/pull/65320)
- `__iceberg_transform_bucket` の列タイプの不一致。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- Starlet の設定項目が有効にならない。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- 部分更新で列モードから行モードに切り替える際、DCG データが正しく読み込まれない。[#61529](https://github.com/StarRocks/starrocks/pull/61529)

## 4.0.7 {/* #407 */}

リリース日：2026 年 3 月 12 日

### 動作の変更 {/* #behavior-change */}

- Iceberg ビューに基づくマテリアライズドビューの作成を禁止するように変更。[#69471](https://github.com/StarRocks/starrocks/pull/69471)
- 複数ステートメントの Stream Load トランザクション動作における不整合を修正。[#68542](https://github.com/StarRocks/starrocks/pull/68542)

### 改善 {/* #improvements-10 */}

- Publish フェーズにおける `LakePersistentIndex` のきめ細かいトレースカウンターを追加。[#69640](https://github.com/StarRocks/starrocks/pull/69640)
- 再構築される行数がしきい値を超えた場合、`LakePersistentIndex` で早期フラッシュをトリガーするようにした。[#69698](https://github.com/StarRocks/starrocks/pull/69698)
- `meta_tool` に `dump_lake_persistent_index_sst` 操作を追加。[#69682](https://github.com/StarRocks/starrocks/pull/69682)
- `REPAIR TABLE` 機能および `SHOW TABLET` のステータス表示を改善。[#69656](https://github.com/StarRocks/starrocks/pull/69656)
- cloud 内部テーブルに対して `ADMIN SHOW TABLET STATUS` をサポート。[#69616](https://github.com/StarRocks/starrocks/pull/69616)
- `hadoop-client` を 3.4.2 から 3.4.3 にアップグレード。[#69503](https://github.com/StarRocks/starrocks/pull/69503)
- デシリアライズの不一致が発生した際のクラッシュを防止。[#69481](https://github.com/StarRocks/starrocks/pull/69481)
- `information_schema.loads` をクエリする際に述語を FE にプッシュダウンするようにした。[#69472](https://github.com/StarRocks/starrocks/pull/69472)
- マテリアライズドビューのリフレッシュ TaskRun で表示される SQL を最適化。[#69437](https://github.com/StarRocks/starrocks/pull/69437)
- vended credentials が有効な場合、`CachingIcebergCatalog` でのキャッシュをバイパスするようにした。[#69434](https://github.com/StarRocks/starrocks/pull/69434)
- ロック競合を減らすため、`canTxnFinished` でタイムアウト付きの `tryLock` を使用するようにした。[#69427](https://github.com/StarRocks/starrocks/pull/69427)
- グローバルな読み取り専用変数 `@@run_mode` を追加。[#69247](https://github.com/StarRocks/starrocks/pull/69247)
- `DeltaLakeMetastore` でキャッシュエントリの重みを推定するために Estimator を使用するようにした。[#69244](https://github.com/StarRocks/starrocks/pull/69244)
- AWS Glue `GetDatabases` API に対するリソース共有タイプのサポートを追加。[#69056](https://github.com/StarRocks/starrocks/pull/69056)
- `convert_tz` を含むスカラーサブクエリから範囲述語を抽出するようにした。[#69055](https://github.com/StarRocks/starrocks/pull/69055)
- ByteBuffer Estimator を追加。[#69042](https://github.com/StarRocks/starrocks/pull/69042)
- 共有データクラスタにおける Lake DeltaWriter の高速キャンセルをサポート。[#68877](https://github.com/StarRocks/starrocks/pull/68877)
- ランダム分散テーブルに物理パーティションを追加するインターフェースをサポート。[#68503](https://github.com/StarRocks/starrocks/pull/68503)
- セッション変数 `enable_sql_transaction`（デフォルト：true）の背後で SQL トランザクションを制御するようにした。[#63535](https://github.com/StarRocks/starrocks/pull/63535)
- 外部テーブルをクエリする際のパーティションスキャン数の上限を追加。[#68480](https://github.com/StarRocks/starrocks/pull/68480)

### バグ修正 {/* #bug-fixes-10 */}

以下の問題が修正されました：

- リソースがビジー状態の場合にメトリック `g_publish_version_failed_tasks` の値が正しくない問題。[#69526](https://github.com/StarRocks/starrocks/pull/69526)
- スナップショットの有効期限が切れた場合に `IcebergCatalog.getPartitionLastUpdatedTime` で NPE が発生する問題。[#68925](https://github.com/StarRocks/starrocks/pull/68925)
- bthread コンテキストから呼び出された際に `DeltaWriter::close()` で DCHECK が失敗する問題。[#70057](https://github.com/StarRocks/starrocks/pull/70057)
- 複数の use-after-free の問題。[#69968](https://github.com/StarRocks/starrocks/pull/69968)
- AsyncDeltaWriter のクローズ/終了ライフサイクルにおける use-after-free のレース問題。[#69961](https://github.com/StarRocks/starrocks/pull/69961)
- PK SST テーブルの破損したキャッシュがクリアされない問題。[#69693](https://github.com/StarRocks/starrocks/pull/69693)
- `AsyncFlushOutputStream` の use-after-free の問題。[#69688](https://github.com/StarRocks/starrocks/pull/69688)
- `disableRecoverPartitionWithSameName` における保持クロックのリセット問題と不完全なスキャン。[#69677](https://github.com/StarRocks/starrocks/pull/69677)
- デシリアライズ後に `StreamLoadMultiStmtTask.cancelAfterRestart` で NPE が発生する問題。[#69662](https://github.com/StarRocks/starrocks/pull/69662)
- `SchemaBeTabletsScanner` のロジックが誤っていたために発生していた不要な RPC とメタデータクエリ。[#69645](https://github.com/StarRocks/starrocks/pull/69645)
- 正常終了処理によって、異なるトランザクションが同じバージョンをパブリッシュしてしまう問題。[#69639](https://github.com/StarRocks/starrocks/pull/69639)
- 主キーインデックスに、コンパクション済みの rowset を指す古いエントリが含まれている場合に `TabletUpdates::get_column_values` が SIGSEGV でクラッシュする問題。[#69617](https://github.com/StarRocks/starrocks/pull/69617)
- `KILL ANALYZE` が `ANALYZE TABLE` タスクを停止できない問題。[#69592](https://github.com/StarRocks/starrocks/pull/69592)
- RowGroupWriter の all 例外がキャッチされないために発生する予期しない動作。[#69568](https://github.com/StarRocks/starrocks/pull/69568)
- マテリアライズドビューの warehouse を変更した後の TaskRun の warehouse 表示の問題。[#69567](https://github.com/StarRocks/starrocks/pull/69567)
- 集計テーブルおよびユニークキーテーブルに対する schema change の後、ソートキーに新しく追加されたキー列が含まれない問題。[#69529](https://github.com/StarRocks/starrocks/pull/69529)
- `isInternalCancelError` が `equals` を使用することで発生する問題。[#69523](https://github.com/StarRocks/starrocks/pull/69523)
- `ALTER MATERIALIZED VIEW` 後の TaskManager スケジューリングのバグ。[#69504](https://github.com/StarRocks/starrocks/pull/69504)
- `ParquetFileWriter::close` の all 例外がキャッチされないために、パイプラインがブロックされるかクラッシュする問題。[#69492](https://github.com/StarRocks/starrocks/pull/69492)
- パーティション化されたテーブルに対するマテリアライズドビューの強制リフレッシュのバグ。[#69488](https://github.com/StarRocks/starrocks/pull/69488)
- 特定のライターがデータのフラッシュに失敗した際に誤ったステータスが返される問題。[#69473](https://github.com/StarRocks/starrocks/pull/69473)
- 主キーの tablet がゴミ箱に移動された際に rowset ファイルが削除されてしまう問題。[#69438](https://github.com/StarRocks/starrocks/pull/69438)
- 自動パーティションの範囲が既存のマージ済みパーティションに囲まれている場合の INSERT の失敗。[#69429](https://github.com/StarRocks/starrocks/pull/69429)
- FE の Leader と Follower の間でのマテリアライズドビューの tablet メタ情報の不整合。[#69428](https://github.com/StarRocks/starrocks/pull/69428)
- function フィールドに関連する並行処理のバグ。[#69315](https://github.com/StarRocks/starrocks/pull/69315)
- `computeMinActiveTxnId` において rollup ハンドラーのアクティブなトランザクション ID が考慮されていないために発生するデータの早期削除。[#69285](https://github.com/StarRocks/starrocks/pull/69285)
- 並行する SWAP の後に名前ベースのテーブル検索によって `addPartitions` で発生するロックリーク。[#69284](https://github.com/StarRocks/starrocks/pull/69284)
- `DROP FUNCTION IF EXISTS` が `ifExists` フラグを無視する問題。[#69216](https://github.com/StarRocks/starrocks/pull/69216)
- TypeParser で `CAST(... AS SIGNED)` の場合における StarRocks と MySQL 互換構文との間の動作の不整合。[#69181](https://github.com/StarRocks/starrocks/pull/69181)
- クエリテーブルコピーにおける大文字小文字を区別しないパーティション検索の問題。[#69173](https://github.com/StarRocks/starrocks/pull/69173)
- MIN/MAX の統計情報の書き換えが失敗した際に集計関数が欠落する問題。[#69149](https://github.com/StarRocks/starrocks/pull/69149)
- CVE-2025-67721。[#69138](https://github.com/StarRocks/starrocks/pull/69138)
- 同期マテリアライズドビューにおける全値が NULL の場合の処理のバグ。[#69136](https://github.com/StarRocks/starrocks/pull/69136)
- 共有された可変状態が原因でマテリアライズドビューの書き換えにおいて投影が失われる問題。[#69063](https://github.com/StarRocks/starrocks/pull/69063)
- Iceberg キャッシュの Weigher の見積もりが不正確な問題。[#69058](https://github.com/StarRocks/starrocks/pull/69058)
- 定数サブクエリに関する `FULL OUTER JOIN USING` の問題。[#69028](https://github.com/StarRocks/starrocks/pull/69028)
- 重複した定数に対する `DISTINCT ORDER BY` のエイリアス解決の問題。[#69014](https://github.com/StarRocks/starrocks/pull/69014)
- マテリアライズドビューがリロード時に external catalog にアクセスする際の問題。[#68926](https://github.com/StarRocks/starrocks/pull/68926)
- Iceberg の `getPartitions` における NPE。[#68907](https://github.com/StarRocks/starrocks/pull/68907)
- コンテナが Azure ABFS/WASB FileSystem のキャッシュキーに正しく含まれていなかった問題。[#68901](https://github.com/StarRocks/starrocks/pull/68901)
- 共有データクラスタで `CHAR` 列の長さを変更した後にクエリ結果が誤って返される問題。[#68808](https://github.com/StarRocks/starrocks/pull/68808)
- LDAP 認証におけるユーザー名の大文字小文字を区別しない問題。[#67966](https://github.com/StarRocks/starrocks/pull/67966)
- テーブルに `storage_cooldown_ttl` を追加した後、パーティションを作成できない問題。[#60290](https://github.com/StarRocks/starrocks/pull/60290)

## 4.0.6 {/* #406 */}

リリース日：2026年2月14日

### 改善項目 {/* #improvements-11 */}

- Iceberg テーブル作成時に括弧付きの Partition Transform をサポート（例：`PARTITION BY (bucket(k1, 3))`）。[#68945](https://github.com/StarRocks/starrocks/pull/68945)
- Iceberg テーブルのパーティション列を列リストの末尾に配置しなければならないという制限を撤廃し、任意の位置に定義できるようにしました。[#68340](https://github.com/StarRocks/starrocks/pull/68340)
- Iceberg テーブルシンクにホストレベルのソート機能を導入し、システム変数 `connector_sink_sort_scope`（デフォルト：FILE）で制御することで、読み取りパフォーマンス向上のためのデータレイアウトを整理できるようにしました。[#68121](https://github.com/StarRocks/starrocks/pull/68121)
- Iceberg パーティション変換関数（例：`bucket`、`truncate`）の引数の数が不正な場合のエラーメッセージを改善しました。[#68349](https://github.com/StarRocks/starrocks/pull/68349)
- Iceberg テーブルにおける各種ファイルフォーマット（ORC/Parquet）と圧縮コーデックのサポートを改善するため、テーブルプロパティの処理をリファクタリングしました。[#68588](https://github.com/StarRocks/starrocks/pull/68588)
- きめ細かい制御を可能にするテーブルレベルのクエリタイムアウト設定 `table_query_timeout` を追加しました（優先順位：セッション `>` テーブル `>` クラスタ）。[#67547](https://github.com/StarRocks/starrocks/pull/67547)
- 自動スナップショットのステータスとスケジュールを確認するための `ADMIN SHOW AUTOMATED CLUSTER SNAPSHOT` 文をサポートしました。[#68455](https://github.com/StarRocks/starrocks/pull/68455)
- `SHOW CREATE VIEW` において、コメント付きの元のユーザー定義 SQL を表示できるようにしました。[#68040](https://github.com/StarRocks/starrocks/pull/68040)
- 観測性向上のため、Merge Commit が有効な Stream Load タスクを `information_schema.loads` に公開しました。[#67879](https://github.com/StarRocks/starrocks/pull/67879)
- FE メモリ推定ユーティリティ API `/api/memory_usage` を導入しました。[#68287](https://github.com/StarRocks/starrocks/pull/68287)
- パーティション回収時の `CatalogRecycleBin` における不要なログ出力を削減しました。[#68533](https://github.com/StarRocks/starrocks/pull/68533)
- ベーステーブルが Swap/Drop/Replace Partition 操作を行った際に、関連する非同期マテリアライズドビューのリフレッシュをトリガーするようにしました。[#68430](https://github.com/StarRocks/starrocks/pull/68430)
- `count distinct` のような集計関数に対して `VARBINARY` タイプをサポートしました。[#68442](https://github.com/StarRocks/starrocks/pull/68442)
- 偏り検出を改善するため、意味的に安全な式（例：`cast(k as bigint) + 10`）に対してヒストグラムの MCV を伝播するよう式の統計情報を強化しました。[#68292](https://github.com/StarRocks/starrocks/pull/68292)

### バグ修正 {/* #bug-fixes-11 */}

以下の問題が修正されました：

- Skew Join V2 ランタイムフィルターで発生する可能性のあるクラッシュ。[#67611](https://github.com/StarRocks/starrocks/pull/67611)
- 低基数書き換えによって引き起こされるジョイン述語のタイプ不一致（例：INT = VARCHAR）。[#68568](https://github.com/StarRocks/starrocks/pull/68568)
- クエリキューの割り当て時間および保留タイムアウトロジックの問題。[#65802](https://github.com/StarRocks/starrocks/pull/65802)
- schema change 後の Flat JSON 拡張列における `unique_id` の競合。[#68279](https://github.com/StarRocks/starrocks/pull/68279)
- `OlapTableSink.complete()` における同時パーティションアクセスの問題。[#68853](https://github.com/StarRocks/starrocks/pull/68853)
- 手動でダウンロードしたクラスタスナップショットを復元する際のメタデータ追跡の不具合。[#68368](https://github.com/StarRocks/starrocks/pull/68368)
- リポジトリの場所が `/` で終わる場合、バックアップパスにスラッシュが二重になる問題。[#68764](https://github.com/StarRocks/starrocks/pull/68764)
- `SHOW CREATE CATALOG` の出力において、OBS の AK/SK 認証情報がマスクされていない問題。[#65462](https://github.com/StarRocks/starrocks/pull/65462)

## 4.0.5 {/* #405 */}

リリース日：2026年2月3日

### 改善項目 {/* #improvements-12 */}

- Paimon のバージョンを 1.3.1 に更新しました。[#67098](https://github.com/StarRocks/starrocks/pull/67098)
- 冗長な計算を削減するため、DP 統計情報推定における欠落していた最適化を復元しました。[#67852](https://github.com/StarRocks/starrocks/pull/67852)
- コストの高い候補プランをより早期にスキップできるよう、DP Join 並べ替えのプルーニングを改善しました。[#67828](https://github.com/StarRocks/starrocks/pull/67828)
- JoinReorderDP のパーティション列挙を最適化してオブジェクト割り当てを削減し、アトム数の上限（62以下）を追加しました。[#67643](https://github.com/StarRocks/starrocks/pull/67643)
- DP ジョイン並べ替えのプルーニングを最適化し、ストリーム操作のオーバーヘッドを削減するために BitSet へのチェックを追加しました。[#67644](https://github.com/StarRocks/starrocks/pull/67644)
- CPU オーバーヘッドを削減するため、DP 統計情報推定時に述語列の統計情報収集をスキップするようにしました。[#67663](https://github.com/StarRocks/starrocks/pull/67663)
- `Statistics` オブジェクトの繰り返し構築を回避するため、相関ジョインの行数推定を最適化しました。[#67773](https://github.com/StarRocks/starrocks/pull/67773)
- `Statistics.getUsedColumns` におけるメモリ割り当てを削減しました。[#67786](https://github.com/StarRocks/starrocks/pull/67786)
- 行数のみが更新される場合、冗長な `Statistics` マップコピーを回避しました。[#67777](https://github.com/StarRocks/starrocks/pull/67777)
- クエリ内に集計が存在しない場合は集計プッシュダウンロジックをスキップし、オーバーヘッドを削減しました。[#67603](https://github.com/StarRocks/starrocks/pull/67603)
- ウィンドウ上での COUNT DISTINCT を改善し、融合された複数 DISTINCT 集計のサポートを追加し、CTE 生成を最適化しました。[#67453](https://github.com/StarRocks/starrocks/pull/67453)
- Trino ダイアレクトで `map_agg` 関数をサポートしました。[#66673](https://github.com/StarRocks/starrocks/pull/66673)
- 共有データクラスタにおける RPC 呼び出しを削減するため、物理プランニング時に LakeTablet のロケーション情報をバッチ取得する機能をサポートしました。[#67325](https://github.com/StarRocks/starrocks/pull/67325)
- 共有なしクラスタでの同時実行性を向上させるため、Publish Version トランザクション用のスレッドプールを追加しました。[#67797](https://github.com/StarRocks/starrocks/pull/67797)
- データベースレベルのロックをテーブルレベルのロックに置き換えることで、LocalMetastore のロック粒度を最適化しました。[#67658](https://github.com/StarRocks/starrocks/pull/67658)
- MergeCommitTask のライフサイクル管理をリファクタリングし、タスクキャンセルのサポートを追加しました。[#67425](https://github.com/StarRocks/starrocks/pull/67425)
- 自動クラスタスナップショットの間隔指定をサポートしました。[#67525](https://github.com/StarRocks/starrocks/pull/67525)
- MemTrackerManager 内の未使用の `mem_pool` エントリを自動的にクリーンアップしました。[#67347](https://github.com/StarRocks/starrocks/pull/67347)
- ウェアハウスのアイドルチェック中に `information_schema` クエリを無視するようにしました。[#67958](https://github.com/StarRocks/starrocks/pull/67958)
- データ分布に基づいて、Iceberg テーブルシンクにグローバルシャッフルを動的に有効化する機能をサポートしました。[#67442](https://github.com/StarRocks/starrocks/pull/67442)
- コネクタシンクモジュール用の Profile メトリクスを追加しました。[#67761](https://github.com/StarRocks/starrocks/pull/67761)
- Profile におけるロードスピルメトリクスの収集と表示を改善し、ローカル I/O とリモート I/O を区別できるようにしました。[#67527](https://github.com/StarRocks/starrocks/pull/67527)
- 警告ログの繰り返しを避けるため、Async-Profiler のログレベルを Error に変更しました。[#67297](https://github.com/StarRocks/starrocks/pull/67297)
- BE のシャットダウン時に Starlet に通知し、StarMgr へ SHUTDOWN ステータスを報告するようにしました。[#67461](https://github.com/StarRocks/starrocks/pull/67461)

### バグ修正 {/* #bug-fixes-12 */}

以下の問題が修正されました：

- ハイフン（`-`）を含む正当な単純パスをサポートしていなかった問題。[#67988](https://github.com/StarRocks/starrocks/pull/67988)
- JSON 型を含むグルーピングキーで集計プッシュダウンが発生した際のランタイムエラー。[#68142](https://github.com/StarRocks/starrocks/pull/68142)
- JSON パス書き換えルールが、パーティション述語で参照されるパーティション列を誤ってプルーニングしてしまう問題。[#67986](https://github.com/StarRocks/starrocks/pull/67986)
- 統計情報を使用して単純な集計を書き換える際の型の不一致の問題。[#67829](https://github.com/StarRocks/starrocks/pull/67829)
- パーティションジョインにおける潜在的な heap-buffer-overflow。[#67435](https://github.com/StarRocks/starrocks/pull/67435)
- 重い式をプッシュダウンする際に重複した `slot_ids` が導入される問題。[#67477](https://github.com/StarRocks/starrocks/pull/67477)
- 事前条件チェックの不足により、ExecutionDAG のフラグメント接続でゼロ除算エラーが発生する問題。[#67918](https://github.com/StarRocks/starrocks/pull/67918)
- 単一 BE に対するフラグメント並列準備によって発生し得る潜在的な問題。[#67798](https://github.com/StarRocks/starrocks/pull/67798)
- RawValuesSourceOperator に `set_finished` メソッドが不足しているため、Operator が正しく終了しない問題。[#67609](https://github.com/StarRocks/starrocks/pull/67609)
- 列アグリゲータでサポートされていない DECIMAL256 型（精度 > 38）が原因で BE がクラッシュする問題。[#68134](https://github.com/StarRocks/starrocks/pull/68134)
- 共有データクラスタが、リクエストに `schema_key` を含めることで DELETE 操作に対する Fast Schema Evolution v2 をサポートしていない問題。[#67456](https://github.com/StarRocks/starrocks/pull/67456)
- 共有データクラスタが、同期マテリアライズドビューおよび従来の schema change に対する Fast Schema Evolution v2 をサポートしていない問題。[#67443](https://github.com/StarRocks/starrocks/pull/67443)
- FE のダウングレード中にファイルバンドリングが無効化されている場合、Vacuum が誤ってファイルを削除してしまうことがある問題。[#67849](https://github.com/StarRocks/starrocks/pull/67849)
- MySQLReadListener における不正な正常終了処理。[#67917](https://github.com/StarRocks/starrocks/pull/67917)

## 4.0.4 {/* #404 */}

リリース日：2026年1月16日

### 改善 {/* #improvements-13 */}

- Operator と Driver の並列準備、およびクエリスケジューリングのパフォーマンスを向上させるための単一ノードバッチフラグメントデプロイメントをサポートしました。[#63956](https://github.com/StarRocks/starrocks/pull/63956)
- 大規模パーティションテーブルに対する遅延評価を用いて `deltaRows` の計算を最適化しました。[#66381](https://github.com/StarRocks/starrocks/pull/66381)
- 順次イテレーションを用いて Flat JSON の処理を最適化し、パス導出を改善しました。[#66941](https://github.com/StarRocks/starrocks/pull/66941) [#66850](https://github.com/StarRocks/starrocks/pull/66850)
- グループ実行時のメモリ使用量を削減するため、Spill Operator のメモリをより早く解放する機能をサポートしました。[#66669](https://github.com/StarRocks/starrocks/pull/66669)
- 文字列比較のオーバーヘッドを削減するためロジックを最適化しました。[#66570](https://github.com/StarRocks/starrocks/pull/66570)
- `GroupByCountDistinctDataSkewEliminateRule` と `SkewJoinOptimizeRule` におけるスキュー検出を改善し、ヒストグラムおよび NULL ベースの戦略をサポートしました。[#66640](https://github.com/StarRocks/starrocks/pull/66640) [#67100](https://github.com/StarRocks/starrocks/pull/67100)
- Move セマンティクスを使用して Chunk 内の Column 所有権管理を強化し、Copy-On-Write のオーバーヘッドを削減しました。[#66805](https://github.com/StarRocks/starrocks/pull/66805)
- 共有データクラスタ向けに、FE の `TableSchemaService` を追加し、`MetaScanNode` を更新して Fast Schema Evolution v2 のスキーマ取得をサポートしました。[#66142](https://github.com/StarRocks/starrocks/pull/66142) [#66970](https://github.com/StarRocks/starrocks/pull/66970)
- マルチウェアハウスの Backend リソース統計と並列度（DOP）計算をサポートし、リソース分離を改善しました。[#66632](https://github.com/StarRocks/starrocks/pull/66632)
- StarRocks セッション変数 `connector_huge_file_size` を介した Iceberg のスプリットサイズの設定をサポートしました。[#67044](https://github.com/StarRocks/starrocks/pull/67044)
- `QueryDumpDeserializer` でラベル形式の統計情報をサポートしました。[#66656](https://github.com/StarRocks/starrocks/pull/66656)
- 共有データクラスタで Full Vacuum を無効化できるようにする FE 設定 `lake_enable_fullvacuum`（デフォルト：`false`）を追加しました。[#63859](https://github.com/StarRocks/starrocks/pull/63859)
- lz4 の依存関係を v1.10.0 にアップグレードしました。[#67045](https://github.com/StarRocks/starrocks/pull/67045)
- 行数が 0 の場合のサンプル型カーディナリティ推定にフォールバックロジックを追加しました。[#65599](https://github.com/StarRocks/starrocks/pull/65599)
- `array_sort` のラムダ比較関数における Strict Weak Ordering プロパティを検証しました。[#66951](https://github.com/StarRocks/starrocks/pull/66951)
- 外部テーブルのメタデータ（Delta/Hive/Hudi/Iceberg）の取得に失敗した際のエラーメッセージを最適化し、根本原因を表示するようにしました。[#66916](https://github.com/StarRocks/starrocks/pull/66916)
- クエリタイムアウト時にパイプラインの状態をダンプし、FE の `TIMEOUT` 状態でキャンセルする機能をサポートしました。[#66540](https://github.com/StarRocks/starrocks/pull/66540)
- SQL ブラックリストのエラーメッセージに一致したルールのインデックスを表示するようにしました。[#66618](https://github.com/StarRocks/starrocks/pull/66618)
- `EXPLAIN` の出力における列統計にラベルを追加しました。[#65899](https://github.com/StarRocks/starrocks/pull/65899)
- 通常のクエリ完了時（例：LIMIT に達した場合）の「cancel fragment」ログを除外するようにしました。[#66506](https://github.com/StarRocks/starrocks/pull/66506)
- ウェアハウスが一時停止されている場合の Backend ハートビート失敗ログを削減しました。[#66733](https://github.com/StarRocks/starrocks/pull/66733)
- `ALTER STORAGE VOLUME` 構文で `IF EXISTS` をサポートしました。[#66691](https://github.com/StarRocks/starrocks/pull/66691)

### バグ修正 {/* #bug-fix */}

以下の問題が修正されました：

- 低基数最適化において `withLocalShuffle` が欠落しているために `DISTINCT` と `GROUP BY` の結果が誤っていた問題。[#66768](https://github.com/StarRocks/starrocks/pull/66768)
- ラムダ式を伴う JSON v2 関数の書き換えエラー。[#66550](https://github.com/StarRocks/starrocks/pull/66550)
- 相関サブクエリ内の Null-aware Left Anti Join において Partition Join が誤って適用されていた問題。[#67038](https://github.com/StarRocks/starrocks/pull/67038)
- Meta Scan 書き換えルールにおける行数計算の誤り。[#66852](https://github.com/StarRocks/starrocks/pull/66852)
- 統計情報に基づいて Meta Scan を書き換える際に、Union ノードで Nullable プロパティが一致しない問題。[#67051](https://github.com/StarRocks/starrocks/pull/67051)
- `PARTITION BY` と `ORDER BY` が欠落している場合の Ranking ウィンドウ関数の最適化ロジックによる BE クラッシュ。[#67094](https://github.com/StarRocks/starrocks/pull/67094)
- ウィンドウ関数を伴う Group Execution Join で誤った結果が返される可能性があった問題。[#66441](https://github.com/StarRocks/starrocks/pull/66441)
- 特定のフィルタ条件下での `PartitionColumnMinMaxRewriteRule` の結果が誤っていた問題。[#66356](https://github.com/StarRocks/starrocks/pull/66356)
- 集計後の Union 操作における Nullable プロパティの推定誤り。[#65429](https://github.com/StarRocks/starrocks/pull/65429)
- 圧縮パラメータ処理時の `percentile_approx_weighted` のクラッシュ。[#64838](https://github.com/StarRocks/starrocks/pull/64838)
- 大きな文字列エンコーディングでのスピル時のクラッシュ。[#61495](https://github.com/StarRocks/starrocks/pull/61495)
- ローカル TopN のプッシュダウン時に `set_collector` を複数回呼び出すことで発生するクラッシュ。[#66199](https://github.com/StarRocks/starrocks/pull/66199)
- LowCardinality 書き換えロジックにおける依存関係推定の誤り。[#66795](https://github.com/StarRocks/starrocks/pull/66795)
- Rowset のコミット失敗時に Rowset ID がリークする問題。[#66301](https://github.com/StarRocks/starrocks/pull/66301)
- Metacache のロック競合。[#66637](https://github.com/StarRocks/starrocks/pull/66637)
- 条件付き更新とともに列モードの部分更新を使用した場合のインジェスト失敗。[#66139](https://github.com/StarRocks/starrocks/pull/66139)
- ALTER 操作中の Tablet 削除によって発生する並行インポートの失敗。[#65396](https://github.com/StarRocks/starrocks/pull/65396)
- RocksDB のイテレーションタイムアウトによる Tablet メタデータロードエラー。[#65146](https://github.com/StarRocks/starrocks/pull/65146)
- 共有データクラスタでのテーブル作成および Schema Change 時に圧縮設定が適用されていなかった問題。[#65673](https://github.com/StarRocks/starrocks/pull/65673)
- アップグレード時の Delete Vector CRC32 互換性の問題。[#65442](https://github.com/StarRocks/starrocks/pull/65442)
- クローンタスク失敗後のファイルクリーンアップにおけるステータスチェックロジックの誤り。[#65709](https://github.com/StarRocks/starrocks/pull/65709)
- `INSERT OVERWRITE` 後の統計情報収集ロジックの異常。[#65327](https://github.com/StarRocks/starrocks/pull/65327) [#65298](https://github.com/StarRocks/starrocks/pull/65298) [#65225](https://github.com/StarRocks/starrocks/pull/65225)
- FE 再起動後に外部キー制約が失われる問題。[#66474](https://github.com/StarRocks/starrocks/pull/66474)
- Warehouse 削除後のメタデータ取得エラー。[#66436](https://github.com/StarRocks/starrocks/pull/66436)
- 高選択性フィルター使用時の Audit Log スキャン統計情報が不正確になる問題。[#66280](https://github.com/StarRocks/starrocks/pull/66280)
- クエリエラー率のメトリクス計算ロジックが誤っている問題。[#65891](https://github.com/StarRocks/starrocks/pull/65891)
- タスク終了時に発生しうる MySQL コネクションリーク。[#66829](https://github.com/StarRocks/starrocks/pull/66829)
- SIGSEGV クラッシュ発生時に BE ステータスが即座に更新されない問題。[#66212](https://github.com/StarRocks/starrocks/pull/66212)
- LDAP ユーザーログイン時の NPE。[#65843](https://github.com/StarRocks/starrocks/pull/65843)
- HTTP SQL リクエストでユーザーを切り替えた際のエラーログが不正確になる問題。[#65371](https://github.com/StarRocks/starrocks/pull/65371)
- TCP コネクション再利用時に HTTP コンテキストがリークする問題。[#65203](https://github.com/StarRocks/starrocks/pull/65203)
- Follower から転送されたクエリの Profile ログに QueryDetail が欠落する問題。[#64395](https://github.com/StarRocks/starrocks/pull/64395)
- Audit ログに Prepare/Execute の詳細情報が欠落する問題。[#65448](https://github.com/StarRocks/starrocks/pull/65448)
- HyperLogLog のメモリ割り当て失敗によるクラッシュ。[#66747](https://github.com/StarRocks/starrocks/pull/66747)
- `trim` 関数のメモリ予約に関する問題。[#66477](https://github.com/StarRocks/starrocks/pull/66477) [#66428](https://github.com/StarRocks/starrocks/pull/66428)
- CVE-2025-66566 および CVE-2025-12183。[#66453](https://github.com/StarRocks/starrocks/pull/66453) [#66362](https://github.com/StarRocks/starrocks/pull/66362) [#67053](https://github.com/StarRocks/starrocks/pull/67053)
- Exec Group ドライバの送信時における競合状態（レースコンディション）。[#66099](https://github.com/StarRocks/starrocks/pull/66099)
- Pipeline のカウントダウンにおける use-after-free のリスク。[#65940](https://github.com/StarRocks/starrocks/pull/65940)
- キューがクローズされる際に `MemoryScratchSinkOperator` がハングする問題。[#66041](https://github.com/StarRocks/starrocks/pull/66041)
- ファイルシステムキャッシュのキー衝突に関する問題。[#65823](https://github.com/StarRocks/starrocks/pull/65823)
- `SHOW PROC '/compactions'` でのサブタスク数が誤っている問題。[#67209](https://github.com/StarRocks/starrocks/pull/67209)
- Query Profile API で統一された JSON 形式が返されない問題。[#67077](https://github.com/StarRocks/starrocks/pull/67077)
- マテリアライズドビューのチェックに影響する `getTable` の例外処理が不適切な問題。[#67224](https://github.com/StarRocks/starrocks/pull/67224)
- 内部テーブルと cloud ネイティブテーブルに対する `DESC` ステートメントからの `Extra` 列の出力が一致しない問題。[#67238](https://github.com/StarRocks/starrocks/pull/67238)
- 単一ノードデプロイメントにおける競合状態（レースコンディション）。[#67215](https://github.com/StarRocks/starrocks/pull/67215)
- サードパーティライブラリからのログ漏洩。[#67129](https://github.com/StarRocks/starrocks/pull/67129)
- REST Catalog の認証ロジックが不正確で認証失敗を引き起こす問題。[#66861](https://github.com/StarRocks/starrocks/pull/66861)

## 4.0.3 {/* #403 */}

リリース日：2025年12月25日

### 動作の変更 {/* #behavior-changes-9 */}

- これまで、FE 設定項目 `max_scalar_operator_flat_children`（デフォルトは `10000`）は、`CASE WHEN` によって構築された式のノード数のみを制限していました。現在は、オプティマイザが書き換えるすべてのスカラー式を制限するようになり、ノード数はキャッシュされた値を再利用するのではなく、書き換えのたびに再計算されます。その結果、アップグレード後は、以前は実行できていたクエリが、ビュー、CTE、またはサブクエリのインライン化によって式ツリーが拡張される場合に、解析フェーズで `Expression too complex. Current nodes: N, Limit: M.` というエラーで拒否されることがあります。式を簡略化するか、動的に変更可能な `max_scalar_operator_flat_children` を増やしてください。[#66324](https://github.com/StarRocks/starrocks/pull/66324)

### 改善項目 {/* #improvements-14 */}

- STRUCT データ型に対する `ORDER BY` 句をサポート [#66035](https://github.com/StarRocks/starrocks/pull/66035)
- プロパティ付きの Iceberg ビューの作成、および `SHOW CREATE VIEW` の出力でのプロパティの表示をサポート。[#65938](https://github.com/StarRocks/starrocks/pull/65938)
- `ALTER TABLE ADD/DROP PARTITION COLUMN` を使用した Iceberg テーブルのパーティション仕様の変更をサポート。[#65922](https://github.com/StarRocks/starrocks/pull/65922)
- 最適化オプション付きで、フレーム付きウィンドウ（例：`ORDER BY`/`PARTITION BY`）に対する `COUNT/SUM/AVG(DISTINCT)` 集計をサポート。[#65815](https://github.com/StarRocks/starrocks/pull/65815)
- 単一文字の区切り文字に対して `memchr` を使用することで、CSV の解析パフォーマンスを最適化しました。[#63715](https://github.com/StarRocks/starrocks/pull/63715)
- ネットワークオーバーヘッドを削減するため、Partial TopN を事前集計フェーズにプッシュダウンするオプティマイザルールを追加しました。[#61497](https://github.com/StarRocks/starrocks/pull/61497)
- Data Cache の監視機能を強化
  - メモリ/ディスクのクォータおよび使用状況に関する新しいメトリクスを追加しました。[#66168](https://github.com/StarRocks/starrocks/pull/66168)
  - `api/datacache/stat` HTTP エンドポイントに Page Cache の統計情報を追加しました。[#66240](https://github.com/StarRocks/starrocks/pull/66240)
  - 内部テーブルのヒット率統計を追加しました。[#66198](https://github.com/StarRocks/starrocks/pull/66198)
- OOM シナリオでの迅速なメモリ解放をサポートするように、Sort オペレーターと Aggregation オペレーターを最適化しました。[#66157](https://github.com/StarRocks/starrocks/pull/66157)
- 共有データクラスタの FE に `TableSchemaService` を追加し、CN がオンデマンドで特定のスキーマを取得できるようにしました。[#66142](https://github.com/StarRocks/starrocks/pull/66142)
- Fast Schema Evolution を最適化し、all に依存する取り込みジョブが完了するまで履歴スキーマを保持するようにしました。[#65799](https://github.com/StarRocks/starrocks/pull/65799)
- `filterPartitionsByTTL` を強化し、NULL パーティション値を適切に処理することで、all パーティションがフィルタリングされてしまうのを防ぐようにしました。[#65923](https://github.com/StarRocks/starrocks/pull/65923)
- `FusedMultiDistinctState` をリセット時に関連する MemPool をクリアするように最適化しました。[#66073](https://github.com/StarRocks/starrocks/pull/66073)
- Iceberg REST Catalog において、`ICEBERG_CATALOG_SECURITY` プロパティのチェックを大文字・小文字を区別しないようにしました。[#66028](https://github.com/StarRocks/starrocks/pull/66028)
- 共有データクラスタで StarOS Service ID を取得するための HTTP エンドポイント `GET /service_id` を追加しました。[#65816](https://github.com/StarRocks/starrocks/pull/65816)
- Kafka コンシューマー設定において、非推奨の `metadata.broker.list` を `bootstrap.servers` に置き換えました。[#65437](https://github.com/StarRocks/starrocks/pull/65437)
- Full Vacuum Daemon を無効化できるようにする FE 設定 `lake_enable_fullvacuum`（デフォルト：false）を追加しました。[#66685](https://github.com/StarRocks/starrocks/pull/66685)
- lz4 ライブラリを v1.10.0 に更新しました。[#67080](https://github.com/StarRocks/starrocks/pull/67080)

### バグ修正 {/* #bug-fixes-13 */}

以下の問題が修正されました：

- `latest_cached_tablet_metadata` によって、バッチ Publish 中にバージョンが誤ってスキップされる可能性がある問題。[#66558](https://github.com/StarRocks/starrocks/pull/66558)
- 共有なしクラスタで実行する場合に、`CatalogRecycleBin` 内の `ClusterSnapshot` 相対チェックに起因する潜在的な問題。[#66501](https://github.com/StarRocks/starrocks/pull/66501)
- Spill 操作中に複雑なデータタイプ（ARRAY / MAP / STRUCT）を Iceberg テーブルに書き込む際に BE がクラッシュする問題。[#66209](https://github.com/StarRocks/starrocks/pull/66209)
- ライターの初期化または初回の書き込みが失敗した場合に、Connector Chunk Sink がハングする可能性がある問題。[#65951](https://github.com/StarRocks/starrocks/pull/65951)
- `PartitionChunkWriter` の初期化失敗によって、クローズ時にヌルポインタ参照が発生する Connector Chunk Sink のバグ。[#66097](https://github.com/StarRocks/starrocks/pull/66097)
- 存在しないシステム変数を設定した場合、エラーを報告せずに黙って成功してしまう問題。[#66022](https://github.com/StarRocks/starrocks/pull/66022)
- Data Cache が破損している場合に、バンドルメタデータの解析が失敗する問題。[#66021](https://github.com/StarRocks/starrocks/pull/66021)
- 結果が空の場合、MetaScan がカウント列に対して 0 ではなく NULL を返す問題。[#66010](https://github.com/StarRocks/starrocks/pull/66010)
- 以前のバージョンで作成されたリソースグループに対し、`SHOW VERBOSE RESOURCE GROUP ALL` が `default_mem_pool` ではなく NULL を表示する問題。[#65982](https://github.com/StarRocks/starrocks/pull/65982)
- `flat_json` テーブル設定を無効化した後、クエリ実行中に `RuntimeException` が発生する問題。[#65921](https://github.com/StarRocks/starrocks/pull/65921)
- Schema Change の後に `min` / `max` 統計情報を MetaScan に書き換えることによって生じる、共有データクラスタでのタイプ不一致の問題。[#65911](https://github.com/StarRocks/starrocks/pull/65911)
- `PARTITION BY` と `ORDER BY` が欠落している場合に、ランキングウィンドウの最適化によって BE がクラッシュする問題。[#67093](https://github.com/StarRocks/starrocks/pull/67093)
- ランタイムフィルターのマージ時における `can_use_bf` チェックの誤りによって、誤った結果やクラッシュが発生する可能性がある問題。[#67062](https://github.com/StarRocks/starrocks/pull/67062)
- ネストされた OR 述語にランタイムビットセットフィルターをプッシュダウンすると、誤った結果が生じる問題。[#67061](https://github.com/StarRocks/starrocks/pull/67061)
- DeltaWriter の完了後に書き込みまたはフラッシュ操作が行われることによって生じる、潜在的なデータレースおよびデータ損失の問題。[#66966](https://github.com/StarRocks/starrocks/pull/66966)
- 単純な集計を MetaScan に書き換える際に、nullable プロパティの不一致により実行エラーが発生する問題。[#67068](https://github.com/StarRocks/starrocks/pull/67068)
- MetaScan 書き換えルールにおける行数計算の誤り。[#66967](https://github.com/StarRocks/starrocks/pull/66967)
- キャッシュされた tablet メタデータの不整合により、バッチ Publish 中にバージョンが誤ってスキップされる可能性がある問題。[#66575](https://github.com/StarRocks/starrocks/pull/66575)
- HyperLogLog 操作におけるメモリ割り当て失敗時のエラー処理が不適切な問題。[#66827](https://github.com/StarRocks/starrocks/pull/66827)

## 4.0.2 {/* #402 */}

リリース日：2025年12月4日

### 新機能 {/* #new-features */}

- 新しいリソースグループ属性 `mem_pool` を導入しました。これにより、複数のリソースグループが同じメモリプールを共有し、そのプールに対して共同のメモリ制限を適用できるようになります。この機能は下位互換性があります。`mem_pool` が指定されていない場合は `default_mem_pool` が使用されます。[#64112](https://github.com/StarRocks/starrocks/pull/64112)

### 改善 {/* #improvements-15 */}

- File Bundling 有効化後の Vacuum 実行時におけるリモートストレージへのアクセスを削減しました。[#65793](https://github.com/StarRocks/starrocks/pull/65793)
- File Bundling 機能が最新の tablet メタデータをキャッシュするようになりました。[#65640](https://github.com/StarRocks/starrocks/pull/65640)
- 長い文字列を扱うシナリオにおける安全性と安定性を改善しました。[#65433](https://github.com/StarRocks/starrocks/pull/65433) [#65148](https://github.com/StarRocks/starrocks/pull/65148)
- パフォーマンスリグレッションを回避するために `SplitTopNAggregateRule` のロジックを最適化しました。[#65478](https://github.com/StarRocks/starrocks/pull/65478)
- テーブルが単一テーブルの場合に統計情報の収集を回避するため、Iceberg/DeltaLake テーブル統計収集戦略を他の外部データソースにも適用しました。[#65430](https://github.com/StarRocks/starrocks/pull/65430)
- Data Cache HTTP API `api/datacache/app_stat` に Page Cache のメトリクスを追加しました。[#65341](https://github.com/StarRocks/starrocks/pull/65341)
- 単一の大きな ORC ファイルの並列スキャンを可能にする ORC ファイル分割をサポートしました。[#65188](https://github.com/StarRocks/starrocks/pull/65188)
- オプティマイザにおいて IF 述語の選択性推定を追加しました。[#64962](https://github.com/StarRocks/starrocks/pull/64962)
- FE において `DATE` 型と `DATETIME` 型に対する `hour`、`minute`、`second` の定数評価をサポートしました。[#64953](https://github.com/StarRocks/starrocks/pull/64953)
- 単純な集計から MetaScan への書き換えをデフォルトで有効にしました。[#64698](https://github.com/StarRocks/starrocks/pull/64698)
- 信頼性向上のため、共有データクラスタにおける複数レプリカ割り当て処理を改善しました。[#64245](https://github.com/StarRocks/starrocks/pull/64245)
- 監査ログとメトリクスにキャッシュヒット率を公開しました。[#63964](https://github.com/StarRocks/starrocks/pull/63964)
- 述語とジョインに対してより正確な NDV を提供するため、HyperLogLog またはサンプリングを使用してヒストグラムのバケットごとの重複排除カウントを推定するようにしました。[#58516](https://github.com/StarRocks/starrocks/pull/58516)
- SQL 標準のセマンティクスで FULL OUTER JOIN USING をサポートしました。[#65122](https://github.com/StarRocks/starrocks/pull/65122)
- 診断のため、オプティマイザがタイムアウトした際にメモリ情報を出力するようにしました。[#65206](https://github.com/StarRocks/starrocks/pull/65206)

### バグ修正 {/* #bug-fixes-14 */}

以下の問題が修正されました：

- DECIMAL56 `mod` 関連の問題。[#65795](https://github.com/StarRocks/starrocks/pull/65795)
- Iceberg のスキャン範囲処理に関する問題。[#65658](https://github.com/StarRocks/starrocks/pull/65658)
- 一時パーティションおよびランダムバケットにおける MetaScan の書き換えに関する問題。[#65617](https://github.com/StarRocks/starrocks/pull/65617)
- 透過的なマテリアライズドビューの書き換え後に `JsonPathRewriteRule` が誤ったテーブルを使用する問題。[#65597](https://github.com/StarRocks/starrocks/pull/65597)
- `partition_retention_condition` が生成列を参照している場合のマテリアライズドビューのリフレッシュ失敗。[#65575](https://github.com/StarRocks/starrocks/pull/65575)
- Iceberg の最小値/最大値の型に関する問題。[#65551](https://github.com/StarRocks/starrocks/pull/65551)
- `enable_evaluate_schema_scan_rule` が `true` に設定されている場合、異なるデータベース間で `information_schema.tables` と `views` に対するクエリに関する問題。[#65533](https://github.com/StarRocks/starrocks/pull/65533)
- JSON 配列比較における整数オーバーフロー。[#64981](https://github.com/StarRocks/starrocks/pull/64981)
- MySQL Reader が SSL をサポートしていない問題。[#65291](https://github.com/StarRocks/starrocks/pull/65291)
- SVE ビルドの非互換性により発生する ARM ビルドの問題。[#65268](https://github.com/StarRocks/starrocks/pull/65268)
- バケット化された Iceberg テーブルに対して、バケット認識実行に基づくクエリがスタックする可能性がある問題。[#65261](https://github.com/StarRocks/starrocks/pull/65261)
- OLAP テーブルスキャンにおけるメモリ制限チェックの欠如に対する、堅牢なエラー伝播とメモリ安全性の問題。[#65131](https://github.com/StarRocks/starrocks/pull/65131)

### 動作の変更 {/* #behavior-changes-10 */}

- マテリアライズドビューが非アクティブ化されると、システムはその依存マテリアライズドビューを再帰的に非アクティブ化します。[#65317](https://github.com/StarRocks/starrocks/pull/65317)
- SHOW CREATE の出力を生成する際に、元のマテリアライズドビュークエリの SQL（コメント／フォーマットを含む）を使用するようにしました。[#64318](https://github.com/StarRocks/starrocks/pull/64318)

## 4.0.1 {/* #401 */}

リリース日：2025 年 11 月 17 日

### 改善 {/* #improvements-16 */}

- 既知の変数のみを処理するように、TaskRun のセッション変数処理を最適化しました。[#64150](https://github.com/StarRocks/starrocks/pull/64150)
- デフォルトで、メタデータから Iceberg および Delta Lake テーブルの統計情報を収集することをサポートしました。[#64140](https://github.com/StarRocks/starrocks/pull/64140)
- バケットおよび truncate パーティション変換を持つ Iceberg テーブルの統計情報収集をサポートしました。[#64122](https://github.com/StarRocks/starrocks/pull/64122)
- デバッグのため、FE の `/proc` プロファイルを検査することをサポートしました。[#63954](https://github.com/StarRocks/starrocks/pull/63954)
- Iceberg REST カタログに対する OAuth2 および JWT 認証のサポートを強化しました。[#63882](https://github.com/StarRocks/starrocks/pull/63882)
- バンドル tablet のメタデータ検証とリカバリ処理を改善しました。[#63949](https://github.com/StarRocks/starrocks/pull/63949)
- スキャン範囲のメモリ推定ロジックを改善しました。[#64158](https://github.com/StarRocks/starrocks/pull/64158)

### バグ修正 {/* #bug-fixes-15 */}

以下の問題が修正されました：

- バンドルタブレットの公開時にトランザクションログが削除される問題を修正しました。[#64030](https://github.com/StarRocks/starrocks/pull/64030)
- ジョイン後にソートプロパティがリセットされないため、ジョインアルゴリズムがソートプロパティを保証できない問題を修正しました。[#64086](https://github.com/StarRocks/starrocks/pull/64086)
- トランスペアレントなマテリアライズドビューの書き換えに関する問題を修正しました。[#63962](https://github.com/StarRocks/starrocks/pull/63962)

### 動作の変更 {/* #behavior-changes-11 */}

- Iceberg Catalog にプロパティ `enable_iceberg_table_cache` を追加し、Iceberg テーブルキャッシュをオプションで無効化して常に最新データを読み取れるようにしました。[#64082](https://github.com/StarRocks/starrocks/pull/64082)
- プランニング前に外部テーブルをリフレッシュすることで、`INSERT ... SELECT` が常に最新のメタデータを読み取るようにしました。[#64026](https://github.com/StarRocks/starrocks/pull/64026)
- ロックテーブルのスロット数を256に増やし、スローロックログに `rid` を追加しました。[#63945](https://github.com/StarRocks/starrocks/pull/63945)
- イベントベースのスケジューリングとの非互換性のため、`shared_scan` を一時的に無効化しました。[#63543](https://github.com/StarRocks/starrocks/pull/63543)
- デフォルトの Hive Catalog キャッシュの TTL を24時間に変更し、未使用のパラメータを削除しました。[#63459](https://github.com/StarRocks/starrocks/pull/63459)
- セッション変数と挿入される列数に基づいて Partial Update モードを自動的に決定するようにしました。[#62091](https://github.com/StarRocks/starrocks/pull/62091)

## 4.0.0 {/* #400 */}

リリース日：2025年10月17日

### データレイク分析 {/* #data-lake-analytics */}

- BE メタデータ向けに Page Cache と Data Cache を統合し、スケーリングのための適応戦略を採用しました。[#61640](https://github.com/StarRocks/starrocks/issues/61640)
- Iceberg 統計情報のメタデータファイル解析を最適化し、繰り返しの解析を回避しました。[#59955](https://github.com/StarRocks/starrocks/pull/59955)
- Iceberg メタデータに対する COUNT/MIN/MAX クエリを最適化し、データファイルスキャンを効率的にスキップすることで、大規模なパーティションテーブルでの集計クエリパフォーマンスを大幅に改善し、リソース消費を削減しました。[#60385](https://github.com/StarRocks/starrocks/pull/60385)
- プロシージャ `rewrite_data_files` を介した Iceberg テーブルの Compaction をサポートします。
- 隠しパーティションを持つ Iceberg テーブルの作成、書き込み、読み取りをサポートします。[#58914](https://github.com/StarRocks/starrocks/issues/58914)
- Iceberg テーブル作成時にソートキーの設定をサポートします。
- Iceberg テーブルのシンクパフォーマンスを最適化しました。
  - Iceberg Sink は、メモリ使用量を最適化し小さいファイルの問題に対処するため、大きなオペレーターのスピル、グローバルシャッフル、ローカルソートをサポートします。[#61963](https://github.com/StarRocks/starrocks/pull/61963)
  - Iceberg Sink は、書き込み効率を向上させるため、Spill Partition Writer に基づくローカルソートを最適化しました。[#62096](https://github.com/StarRocks/starrocks/pull/62096)
  - Iceberg Sink は、小さいファイルをさらに削減するため、パーティションに対するグローバルシャッフルをサポートします。[#62123](https://github.com/StarRocks/starrocks/pull/62123)
- バケット化されたテーブルの同時実行性と分散能力を向上させるため、Iceberg テーブルのバケット認識実行を強化しました。[#61756](https://github.com/StarRocks/starrocks/pull/61756)
- Paimon catalog で TIME データタイプをサポートします。[#58292](https://github.com/StarRocks/starrocks/pull/58292)
- Iceberg のバージョンを1.10.0にアップグレードしました。[#63667](https://github.com/StarRocks/starrocks/pull/63667)

### セキュリティと認証 {/* #security-and-authentication */}

- JWT 認証と Iceberg REST Catalog を使用するシナリオでは、StarRocks が REST Session Catalog を介してユーザーのログイン情報を Iceberg にパススルーすることをサポートし、その後のデータアクセス認証に使用できるようになりました。[#59611](https://github.com/StarRocks/starrocks/pull/59611) [#58850](https://github.com/StarRocks/starrocks/pull/58850)
- Iceberg catalog 向けの vended credentials をサポートします。
- Group Provider 経由で取得した外部グループに StarRocks の内部ロールを付与することをサポートします。[#63385](https://github.com/StarRocks/starrocks/pull/63385) [#63258](https://github.com/StarRocks/starrocks/pull/63258)
- 外部テーブルに REFRESH 権限を追加し、リフレッシュの権限を制御できるようにしました。[#63385](https://github.com/StarRocks/starrocks/pull/62636)

### ストレージ最適化とクラスタ管理 {/* #storage-optimization-and-cluster-management */}

- 共有データクラスタの cloud 内部テーブル向けに File Bundling 最適化を導入し、ロード、Compaction、または Publish 操作によって生成されたデータファイルを自動的にバンドルすることで、外部ストレージシステムへの高頻度アクセスによる API コストを削減しました。File Bundling は v4.0 以降で作成されたテーブルでデフォルトで有効になります。[#58316](https://github.com/StarRocks/starrocks/issues/58316)
- INSERT、UPDATE、DELETE 操作の原子的なコミットをユーザーが制御できるようにする Multi-Table Write-Write Transaction をサポートします。このトランザクションは Stream Load と INSERT の INTO インターフェースをサポートし、ETL およびリアルタイム書き込みシナリオにおけるクロステーブルの一貫性を効果的に保証します。[#61362](https://github.com/StarRocks/starrocks/issues/61362)
- Routine Load 向けに Kafka 4.0 をサポートします。
- 共有なしクラスタの主キーテーブルにおける全文転置インデックスをサポートします。
- 集計テーブルの集計キーの変更をサポートします。[#62253](https://github.com/StarRocks/starrocks/issues/62253)
- catalog、データベース、テーブル、ビュー、マテリアライズドビューの名前に対する大文字小文字を区別しない処理の有効化をサポートします。[#61136](https://github.com/StarRocks/starrocks/pull/61136)
- 共有データクラスタにおけるコンピュートノードのブラックリスト登録をサポートします。[#60830](https://github.com/StarRocks/starrocks/pull/60830)
- グローバル接続 ID をサポートします。[#57256](https://github.com/StarRocks/starrocks/pull/57276)
- Information Schema に `recyclebin_catalogs` メタデータビューを追加し、復元可能な削除済みメタデータを表示できるようにしました。[#51007](https://github.com/StarRocks/starrocks/pull/51007)

### クエリとパフォーマンスの改善 {/* #query-and-performance-improvement */}

- DECIMAL256 データ型をサポートし、精度の上限を 38 ビットから 76 ビットに拡張しました。256 ビットのストレージにより、高精度な金融・科学計算シナリオへの適応性が向上し、超大規模な集計や高次演算における DECIMAL128 の精度オーバーフロー問題を効果的に緩和します。[#59645](https://github.com/StarRocks/starrocks/issues/59645)
- 基本演算子のパフォーマンスを改善しました。[#61691](https://github.com/StarRocks/starrocks/issues/61691) [#61632](https://github.com/StarRocks/starrocks/pull/61632) [#62585](https://github.com/StarRocks/starrocks/pull/62585) [#61405](https://github.com/StarRocks/starrocks/pull/61405)  [#61429](https://github.com/StarRocks/starrocks/pull/61429)
- JOIN および AGG 演算子のパフォーマンスを最適化しました。[#61691](https://github.com/StarRocks/starrocks/issues/61691)
- 【プレビュー】SQL Plan Manager を導入し、ユーザーがクエリプランをクエリにバインドできるようにしました。これにより、システム状態の変化（主にデータ更新や統計更新）によってクエリプランが変わることを防ぎ、クエリパフォーマンスを安定させます。[#56310](https://github.com/StarRocks/starrocks/issues/56310)
- パーティション単位でスピル可能な集計／重複排除演算子を導入し、ソート済み集計に基づく従来の Spill 実装を置き換えました。これにより、複雑かつ高基数の GROUP BY シナリオにおける集計パフォーマンスが大幅に向上し、読み書きのオーバーヘッドが削減されます。[#60216](https://github.com/StarRocks/starrocks/pull/60216)
- Flat JSON V2：
  - テーブルレベルでの Flat JSON の設定をサポートします。[#57379](https://github.com/StarRocks/starrocks/pull/57379)
  - JSON の列指向ストレージを強化し、V1 のメカニズムを維持しつつ、ページレベルおよびセグメントレベルのインデックス（ZoneMap、ブルームフィルター）、後期実体化を伴う述語プッシュダウン、辞書エンコーディング、低基数のグローバル辞書との統合を追加することで、実行効率を大幅に向上させました。[#60953](https://github.com/StarRocks/starrocks/issues/60953)
- STRING データ型向けに、適応型の ZoneMap インデックス作成戦略をサポートします。[#61960](https://github.com/StarRocks/starrocks/issues/61960)
- クエリの可観測性を強化：
  - EXPLAIN ANALYZE の出力を最適化し、グループごと、演算子ごとに実行メトリクスを表示することで可読性を向上させました。[#63326](https://github.com/StarRocks/starrocks/pull/63326)
  - `QueryDetailActionV2` と `QueryProfileActionV2` が JSON 形式をサポートするようになり、FE をまたいだクエリ機能が強化されました。[#63235](https://github.com/StarRocks/starrocks/pull/63235)
  - all の FE 間で Query Profile 情報を取得できるようになりました。[#61345](https://github.com/StarRocks/starrocks/pull/61345)
  - SHOW PROCESSLIST ステートメントに Catalog、Query ID などの情報が表示されるようになりました。[#62552](https://github.com/StarRocks/starrocks/pull/62552)
  - クエリキューおよびプロセスの監視を強化し、Running/Pending ステータスの表示をサポートしました。[#62261](https://github.com/StarRocks/starrocks/pull/62261)
- マテリアライズドビューの書き換えにおいて、元のテーブルの分散キーとソートキーを考慮するようになり、最適なマテリアライズドビューの選択精度が向上しました。[#62830](https://github.com/StarRocks/starrocks/pull/62830)

### 関数と SQL の構文 {/* #functions-and-sql-syntax */}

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
  - CREATE ANALYZE FULL TABLE において IF NOT EXISTS キーワードをサポートします。[#59789](https://github.com/StarRocks/starrocks/pull/59789)
  - SELECT において EXCLUDE 句をサポートします。[#57411](https://github.com/StarRocks/starrocks/pull/57411/files)
  - 集計関数における FILTER 句をサポートし、条件付き集計の可読性と実行効率を向上させました。[#58937](https://github.com/StarRocks/starrocks/pull/58937)

### 動作の変更 {/* #behavior-changes-12 */}

- マテリアライズドビューのパラメータ `auto_partition_refresh_number` のロジックを調整し、自動リフレッシュか手動リフレッシュかにかかわらず、リフレッシュするパーティション数を制限するようにしました。[#62301](https://github.com/StarRocks/starrocks/pull/62301)
- Flat JSON がデフォルトで有効になりました。[#62097](https://github.com/StarRocks/starrocks/pull/62097)
- システム変数 `enable_materialized_view_agg_pushdown_rewrite` のデフォルト値が `true` に設定され、マテリアライズドビューのクエリ書き換えにおける集計プッシュダウンがデフォルトで有効になることを示します。[#60976](https://github.com/StarRocks/starrocks/pull/60976)
- `information_schema.materialized_views` 内の一部の列のタイプを変更し、対応するデータとの整合性を高めました。[#60054](https://github.com/StarRocks/starrocks/pull/60054)
- 区切り文字が一致しない場合、`split_part` 関数は NULL を返すようになりました。[#56967](https://github.com/StarRocks/starrocks/pull/56967)
- CTAS/CREATE MATERIALIZED VIEW で固定長の CHAR を STRING に置き換え、列長の誤った推論を回避することで、マテリアライズドビューのリフレッシュ失敗を防止します。 [#63114](https://github.com/StarRocks/starrocks/pull/63114) [#62476](https://github.com/StarRocks/starrocks/pull/62476)
- Data Cache 関連の設定を簡素化しました。 [#61640](https://github.com/StarRocks/starrocks/issues/61640)
  - `datacache_mem_size` と `datacache_disk_size` が有効になりました。
  - `storage_page_cache_limit`、`block_cache_mem_size`、`block_cache_disk_size` は非推奨になりました。
- Hive と Iceberg のメタデータキャッシュに使用されるメモリリソースを制限するため、新しい catalog プロパティ（Hive 用の `remote_file_cache_memory_ratio`、Iceberg 用の `iceberg_data_file_cache_memory_usage_ratio` と `iceberg_delete_file_cache_memory_usage_ratio`）を追加し、デフォルト値を `0.1`（10%）に設定しました。メタデータキャッシュの TTL を24時間に調整しました。 [#63459](https://github.com/StarRocks/starrocks/pull/63459) [#63373](https://github.com/StarRocks/starrocks/pull/63373) [#61966](https://github.com/StarRocks/starrocks/pull/61966) [#62288](https://github.com/StarRocks/starrocks/pull/62288)
- SHOW DATA DISTRIBUTION は、同じバケットシーケンス番号を持つ all のマテリアライズドインデックスの統計情報をマージしなくなりました。マテリアライズドインデックスレベルでのデータ分布のみを表示します。 [#59656](https://github.com/StarRocks/starrocks/pull/59656)
- パフォーマンスとリソース利用率を向上させるため、自動バケットテーブルのデフォルトバケットサイズを4GBから1GBに変更しました。 [#63168](https://github.com/StarRocks/starrocks/pull/63168)
- システムは、対応するセッション変数と INSERT 文内の列数に基づいて、Partial Update モードを決定します。 [#62091](https://github.com/StarRocks/starrocks/pull/62091)
- Information Schema 内の `fe_tablet_schedules` ビューを最適化しました。 [#62073](https://github.com/StarRocks/starrocks/pull/62073) [#59813](https://github.com/StarRocks/starrocks/pull/59813)
  - `TABLET_STATUS` 列の名前を `SCHEDULE_REASON` に、`CLONE_SRC` 列の名前を `SRC_BE_ID` に、`CLONE_DEST` 列の名前を `DEST_BE_ID` に変更しました。
  - `CREATE_TIME`、`SCHEDULE_TIME`、`FINISH_TIME` 列のデータ型を `DOUBLE` から `DATETIME` に変更しました。
- 一部の FE メトリクスに `is_leader` ラベルを追加しました。 [#63004](https://github.com/StarRocks/starrocks/pull/63004)
- Microsoft Azure Blob Storage および Data Lake Storage Gen 2 をオブジェクトストレージとして使用する共有データクラスタは、v4.0 へのアップグレード後に Data Cache 失敗が発生します。システムは自動的にキャッシュを再ロードします。
