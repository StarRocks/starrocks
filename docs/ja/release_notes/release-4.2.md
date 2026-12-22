---
displayed_sidebar: docs
description: "StarRocks 4.2 リリースノート：共有データクラスタにおけるデフォルトのレンジ分散、共有データベクトルインデックス、AI 関数、ネイティブ GEO 型、Iceberg MERGE INTO。"
products: [oss]
---

# StarRocks バージョン 4.2

:::warning
**アップグレードに関する注意事項**

- FE は JDK 21 を推奨します。JDK 17 は引き続きサポートされていますが非推奨であり、JDK 17 で起動すると FE は警告を出力します。**fe.conf** 内の `JAVA_OPTS_FOR_JDK_*` 変数は読み込まれなくなりました。アップグレードする前に、その中の JVM オプションを `JAVA_OPTS` に移動してください。
- CentOS 7 ビルドは廃止され、Rocky Linux 9 ビルドに置き換えられました。`starrocks/artifacts-centos7` の代わりに `starrocks/artifacts-rocky9` を使用してください。Rocky Linux 9 のバイナリには glibc 2.34 以降が必要であるため、EL7 および EL8 ディストリビューション、CentOS 8、Alibaba Cloud Linux 3、Kylin OS V10、Amazon Linux 2 など、それより古い glibc を使用しているオペレーティングシステムでは実行できません。

**ダウングレードに関する注意事項**

- StarRocks を v4.2 にアップグレードした後は、v4.1.9 以降のバージョンにのみダウングレードできます。v4.1.9 より前の v4.1 バージョンにダウングレードすることは NOT でください。
- BE の設定項目 `enable_binary_plain_delta_offset` を `true`（デフォルトは `false`）に設定している場合、delta-offset エンコーディングで書き込まれたセグメントは v4.2 より前のバージョンへダウングレードした後は読み取れなくなります。ダウングレードする予定がなくなるまでは `false` のままにしてください。
:::

## 4.2.1 {/* #421 */}

リリース日：2026年12月16日

### 動作の変更 {/* #behavior-changes */}

- BE 設定項目 `remote_io_scheduler_enable` のデフォルト値が `true`（以前は `false`）に変更されたため、Data Cache と StarCache が有効な共有データノードではリモート I/O スケジューラがデフォルトで有効になります。これを無効にするには、起動時に `remote_io_scheduler_enable` を `false` に設定してください。[#85927](https://github.com/StarRocks/starrocks/pull/85927)
- ポリゴンオーバーレイ（`ST_Union`、`ST_Difference`、`ST_SymDifference`、`ST_Intersection`）の座標数、推定作業量、出力座標に対する関数ごとの制限、および `ST_SimplifyPreserveTopology` の作業量制限が削除されました。以前は `exceeds coordinate limit`、`exceeds coordinate/work limit`、または `exceeds work limit` エラーで失敗していた呼び出しが、現在は実行され結果を返すようになりました。ポリゴンオーバーレイの入力サイズに対する 256 KiB の制限は維持されます。[#86469](https://github.com/StarRocks/starrocks/pull/86469) [#85765](https://github.com/StarRocks/starrocks/pull/85765)

### 改善 {/* #improvements */}

- `NOT IN`、不等号、アンダースコアワイルドカードを含む `LIKE`、日付のみの UTC キャスト、`FROM_UNIXTIME` 時間範囲述語に対する Iceberg ファイルプルーニングを改善しました。[#85385](https://github.com/StarRocks/starrocks/pull/85385) [#85387](https://github.com/StarRocks/starrocks/pull/85387) [#85388](https://github.com/StarRocks/starrocks/pull/85388) [#85389](https://github.com/StarRocks/starrocks/pull/85389) [#85390](https://github.com/StarRocks/starrocks/pull/85390) [#85391](https://github.com/StarRocks/starrocks/pull/85391) [#85400](https://github.com/StarRocks/starrocks/pull/85400)
- Iceberg スキャン行数と統計の推定を改善しました：`ANALYZE` 統計がない小規模スナップショットに対するファイルレベルの統計、パーティションごとの `ANALYZE` 行数、ファイル粒度での削除ファイル、パーティションスキャン統計、プランニング時間の予算、そしてより均等に分散された `ANALYZE` サンプルです。[#85856](https://github.com/StarRocks/starrocks/pull/85856) [#85885](https://github.com/StarRocks/starrocks/pull/85885) [#85886](https://github.com/StarRocks/starrocks/pull/85886) [#86135](https://github.com/StarRocks/starrocks/pull/86135) [#86178](https://github.com/StarRocks/starrocks/pull/86178) [#86182](https://github.com/StarRocks/starrocks/pull/86182) [#86258](https://github.com/StarRocks/starrocks/pull/86258) [#86292](https://github.com/StarRocks/starrocks/pull/86292) [#86300](https://github.com/StarRocks/starrocks/pull/86300) [#86322](https://github.com/StarRocks/starrocks/pull/86322) [#86338](https://github.com/StarRocks/starrocks/pull/86338) [#86134](https://github.com/StarRocks/starrocks/pull/86134)
- Iceberg および Hive のメタデータオーバーヘッドを削減：クエリ内での Iceberg ビューメタデータの再利用、固定幅のマニフェスト統計エンコーディング、単一のキャッシュされたデータマニフェストに対する並列プランニングのバイパス、クエリ間での Iceberg プランニングプールの公平な共有、および Hive メタストアのパーティションリクエストの分割と再試行の共有。[#85393](https://github.com/StarRocks/starrocks/pull/85393) [#85397](https://github.com/StarRocks/starrocks/pull/85397) [#85399](https://github.com/StarRocks/starrocks/pull/85399) [#85611](https://github.com/StarRocks/starrocks/pull/85611) [#85804](https://github.com/StarRocks/starrocks/pull/85804)
- Hive、Hudi、Fluss、Paimon のパーティションは、パーティション式と関数のプリイメージによってプルーニングできるようになりました。[#86843](https://github.com/StarRocks/starrocks/pull/86843)
- 内部ビュー、非同期および同期マテリアライズドビュー、非 GEO 結果を持つ SQL UDF、生成列、および `CREATE PIPE` でネストされた GEO 式が許可されるようになりました。また、FE における SQL のネイティブ GEO タイプの解析とレンダリング、およびネイティブ GEO tablet スキーマ入力の検証も追加されました。[#85300](https://github.com/StarRocks/starrocks/pull/85300) [#85818](https://github.com/StarRocks/starrocks/pull/85818) [#86192](https://github.com/StarRocks/starrocks/pull/86192) [#86280](https://github.com/StarRocks/starrocks/pull/86280) [#86399](https://github.com/StarRocks/starrocks/pull/86399) [#86447](https://github.com/StarRocks/starrocks/pull/86447) [#86494](https://github.com/StarRocks/starrocks/pull/86494) [#86661](https://github.com/StarRocks/starrocks/pull/86661)
- `GEOGRAPHY` 上の `ST_Length` のポリゴン構築をスキップしました。[#85284](https://github.com/StarRocks/starrocks/pull/85284)
- paimon-cpp を 0.4.0 にアップグレードし、そのネイティブリーダー機能を有効化するとともに、Linux ビルドで Paimon Lumina をデフォルトで有効にしました。[#85296](https://github.com/StarRocks/starrocks/pull/85296) [#86015](https://github.com/StarRocks/starrocks/pull/86015) [#86269](https://github.com/StarRocks/starrocks/pull/86269)
- 共有データの主キーテーブルにおいて、行モードでの柔軟な部分更新をサポートします（実験的機能、デフォルトでは無効）。また、チャネルを使用しないトランザクション Stream Load でもサポートします。[#85324](https://github.com/StarRocks/starrocks/pull/85324) [#86089](https://github.com/StarRocks/starrocks/pull/86089)
- 共有データ主キーインデックスの sstables のインデックスブロックをプレフィックス圧縮するオプションと、大規模な共有データ主キーインデックス Compaction 出力のブルームフィルタービット数に関する BE 設定項目を追加しました。[#86803](https://github.com/StarRocks/starrocks/pull/86803) [#86805](https://github.com/StarRocks/starrocks/pull/86805)
- テーブルごとに tablet の書き込みログを有効にする機能をサポートしました。[#86837](https://github.com/StarRocks/starrocks/pull/86837)
- Kafka Routine Load 用の調整実行モードを追加しました。[#86091](https://github.com/StarRocks/starrocks/pull/86091)
- tablet の事前分割を Broker Load および `FILES()` ロード向けに改善しました：事前分割は列マッピングと `WHERE` 句を経由するようになり、Broker Load は事前分割レイアウトのみを待機してリシャードジョブの完了を待たなくなり、`FILES()` の事前分割はロードが保持する行数に基づいてサイズが決定され、小規模なロードでは事前分割がスキップされるようになりました。また、事前分割サンプラーがクエリを読み取れないレンジテーブルの `INSERT` 文もカウントするようになりました。[#86007](https://github.com/StarRocks/starrocks/pull/86007) [#86286](https://github.com/StarRocks/starrocks/pull/86286) [#86372](https://github.com/StarRocks/starrocks/pull/86372) [#85821](https://github.com/StarRocks/starrocks/pull/85821)
- スキャンおよびクエリパフォーマンスの改善：より広い ARM64 64 ビット列比較による Top-N バッチフィルタリング、シュレッドされたリーフとは異なる整数型または 10 進型の述語によるロウグループのスキップ、大きなデータページ内の null フラグのタッチされたブロックのみのデコード、キー範囲内に行がないセグメントの他の列のスキップ、レイク tablet の分割時にセグメントメタデータフィルターによって除外されたセグメントを開かないこと、交換シャッフルおよびパーティション化されたランタイムフィルター用のインライン化された xxh3 列ハッシュ、そしてどのゾーンマップでもフィルタリングできない述語をゾーンマップツリーから除外すること。 [#82131](https://github.com/StarRocks/starrocks/pull/82131) [#85256](https://github.com/StarRocks/starrocks/pull/85256) [#85629](https://github.com/StarRocks/starrocks/pull/85629) [#85710](https://github.com/StarRocks/starrocks/pull/85710) [#85843](https://github.com/StarRocks/starrocks/pull/85843) [#85857](https://github.com/StarRocks/starrocks/pull/85857) [#86551](https://github.com/StarRocks/starrocks/pull/86551)
- テキスト検索とコールドスキャンのパフォーマンスを改善：OR で接続された `MATCH` 述語は転置インデックスで処理され、辞書を持たない列に対する `MATCH` では低基数の書き換えが維持され、コールドレイクスキャンの読み取り対象列の辞書ページ、またはゾーンマップで除外されなかったセグメントの辞書ページがウォームアップされます。[#86206](https://github.com/StarRocks/starrocks/pull/86206) [#86730](https://github.com/StarRocks/starrocks/pull/86730) [#86577](https://github.com/StarRocks/starrocks/pull/86577) [#86872](https://github.com/StarRocks/starrocks/pull/86872)
- `VARIANT` から `ARRAY<STRUCT>` へのキャスト時に、要素およびフィールドごとのメタデータ辞書がコピーされなくなりました。[#86639](https://github.com/StarRocks/starrocks/pull/86639)
- オブジェクトストレージ接続が 1 つの DNS キャッシュを共有するようになり、オブジェクトストレージの高速リトライトークンの上限が設定可能になりました。 [#85283](https://github.com/StarRocks/starrocks/pull/85283) [#85849](https://github.com/StarRocks/starrocks/pull/85849)
- Vectorscan の Teddy が短い値に対応するよう修正されました。 [#86547](https://github.com/StarRocks/starrocks/pull/86547)
- FE リーダーの正常な移行が設定可能になり、リーダーでない FE ではパーティションの RPC が拒否されるようになりました。BE はリーダーに追従します。[#86154](https://github.com/StarRocks/starrocks/pull/86154) [#86480](https://github.com/StarRocks/starrocks/pull/86480)
- プロファイルとログのオーバーヘッドを削減：lake scan で未使用機能のランタイムプロファイルカウンターが遅延作成されるようになり、tablet の拡張カラムパスごとに警告がログに記録されることがなくなりました。 [#86839](https://github.com/StarRocks/starrocks/pull/86839) [#86090](https://github.com/StarRocks/starrocks/pull/86090)

### セキュリティ {/* #security */}

- `_statistics_.rejected_records` 行アクセスポリシーを修正し、テーブルに対して `SELECT` 権限を持つユーザーが、`SELECT` できないテーブルの拒否された行を読み取れないようにしました。[#86092](https://github.com/StarRocks/starrocks/pull/86092)
- [CVE-2026-111497] サードパーティの brotli を 1.2.1 にアップグレードしました。[#85435](https://github.com/StarRocks/starrocks/pull/85435)
- [CVE-2026-110879] jackson を 2.21.8 にアップグレードしました。[#86491](https://github.com/StarRocks/starrocks/pull/86491)
- [CVE-2026-134841] [CVE-2026-134842] [CVE-2026-134843] [CVE-2026-134844] [CVE-2026-134845] [CVE-2026-134848] [CVE-2026-100252] [CVE-2026-100300] [CVE-2026-100302] [CVE-2026-115448] [CVE-2026-109395] [CVE-2026-116539] [CVE-2026-116541] postgresql（pgjdbc）を 42.7.15 に、zookeeper を 3.9.7 および 3.8.8 に、compress-lzf を 1.2.0 に、netty-tcnative を 2.0.84.Final にそれぞれバンプしました。[#86731](https://github.com/StarRocks/starrocks/pull/86731)

### バグ修正 {/* #bug-fixes */}

以下の問題が修正されました：

- Flat JSON と JSON のパス書き換えに関する問題：整数と倍精度浮動小数点数が混在するパス、負の整数、2^63 の倍精度浮動小数点数、トップレベルの JSON `null`、空のオブジェクトと欠落しているキー、サブツリー、JSON 祖先サブカラム内に格納されたサブフィールドにおいて、値が誤っている、または失われる問題。`json_length` が、存在しないフラット JSON パスプレフィックスに対して 0 ではなく NULL を返す問題。テーブルのフラット JSON 設定が Compaction、schema change、部分更新パスで無視される、またはフラット JSON が無効な状態でのリロード時に失われる問題。1 つのパスが 2 つの型で読み取られることによるプランニングエラーやクラッシュ、非常に深いパス、`CHAR` アクセスパス型、および `REPLACE_IF_NOT_NULL` カラムに関する問題。`UNION` 分岐における統計情報、プルーニング、サブフィールドのプッシュダウンの欠落。上記の誤った値や失われた値について、これまで返されていた値は誤りであり、アップグレード後はこれらの結果が変化します。[#85332](https://github.com/StarRocks/starrocks/pull/85332) [#85334](https://github.com/StarRocks/starrocks/pull/85334) [#85342](https://github.com/StarRocks/starrocks/pull/85342) [#85343](https://github.com/StarRocks/starrocks/pull/85343) [#85347](https://github.com/StarRocks/starrocks/pull/85347) [#85348](https://github.com/StarRocks/starrocks/pull/85348) [#85349](https://github.com/StarRocks/starrocks/pull/85349) [#85353](https://github.com/StarRocks/starrocks/pull/85353) [#85355](https://github.com/StarRocks/starrocks/pull/85355) [#85356](https://github.com/StarRocks/starrocks/pull/85356) [#85360](https://github.com/StarRocks/starrocks/pull/85360) [#85361](https://github.com/StarRocks/starrocks/pull/85361) [#85364](https://github.com/StarRocks/starrocks/pull/85364) [#85370](https://github.com/StarRocks/starrocks/pull/85370) [#85371](https://github.com/StarRocks/starrocks/pull/85371) [#85373](https://github.com/StarRocks/starrocks/pull/85373) [#85376](https://github.com/StarRocks/starrocks/pull/85376) [#85377](https://github.com/StarRocks/starrocks/pull/85377) [#85378](https://github.com/StarRocks/starrocks/pull/85378) [#85379](https://github.com/StarRocks/starrocks/pull/85379) [#86093](https://github.com/StarRocks/starrocks/pull/86093) [#86403](https://github.com/StarRocks/starrocks/pull/86403)
- JSON 列がフラット化されなかった理由を、黙って処理するのではなくレポートするようになりました。[#85363](https://github.com/StarRocks/starrocks/pull/85363)
- 以下のケースでクエリ結果やプランが誤っている可能性があり、アップグレード後に結果が変わります：同じ列に対する自己比較がレンジと一致した場合にフィルターが削除される、`sum(x + c)`（`DECIMAL256` を含む）でキャストが削除される、`avg(DISTINCT)` が非重複排除のペアとしてプッシュダウンされる、`TABLET` または未プルーニングの `PARTITION` 句でスキャンが絞り込まれる場合に `COUNT(*)` がテーブル行数に畳み込まれる、パイプラインごとの top-n 制限が出力範囲として扱われる、`BOOLEAN` へのキャストがキャストチェーンから削減される、クエリキャッシュのダイジェストにローカル集計制限が含まれない、`PIVOT` のグルーピングおよびメジャー処理、セミジョインの見積もり、スキュージョインの書き換え、min/max ランタイムフィルター範囲における `NaN`、2回目のキャストをまたいだ定数 `MAP` または `STRUCT` の値、`BINARY` と `VARBINARY` の定数がバイトではなく値で比較される、低基数の辞書列。[#84202](https://github.com/StarRocks/starrocks/pull/84202) [#84261](https://github.com/StarRocks/starrocks/pull/84261) [#85374](https://github.com/StarRocks/starrocks/pull/85374) [#85415](https://github.com/StarRocks/starrocks/pull/85415) [#85617](https://github.com/StarRocks/starrocks/pull/85617) [#85616](https://github.com/StarRocks/starrocks/pull/85616) [#85719](https://github.com/StarRocks/starrocks/pull/85719) [#85730](https://github.com/StarRocks/starrocks/pull/85730) [#85732](https://github.com/StarRocks/starrocks/pull/85732) [#85750](https://github.com/StarRocks/starrocks/pull/85750) [#85822](https://github.com/StarRocks/starrocks/pull/85822) [#86028](https://github.com/StarRocks/starrocks/pull/86028) [#86029](https://github.com/StarRocks/starrocks/pull/86029) [#86274](https://github.com/StarRocks/starrocks/pull/86274) [#86402](https://github.com/StarRocks/starrocks/pull/86402) [#86435](https://github.com/StarRocks/starrocks/pull/86435) [#86467](https://github.com/StarRocks/starrocks/pull/86467) [#86502](https://github.com/StarRocks/starrocks/pull/86502) [#86512](https://github.com/StarRocks/starrocks/pull/86512) [#86515](https://github.com/StarRocks/starrocks/pull/86515) [#86520](https://github.com/StarRocks/starrocks/pull/86520) [#86594](https://github.com/StarRocks/starrocks/pull/86594) [#86669](https://github.com/StarRocks/starrocks/pull/86669)
- 現在、正しく受理または拒否されるようになったクエリ：select リストにおけるマップリテラル、ユーザー変数、複数列の `IN` サブクエリ、集計クエリの `HAVING` と `ORDER BY`；`GROUP_CONCAT` と `STRING_AGG` に対する `FILTER (WHERE ...)`；`DECIMAL256` オペランドを伴う `DIV`；可変長引数または `VARIANT` 引数を伴う `max_by`、`min_by`、`max_n`、`min_n`；NULL 許容列に対する `INSERT ... VALUES` 内の `DEFAULT`；空の配列およびマップリテラルの宣言型；`url_decode` における小文字と大文字混在の16進数。無効な文は明確なエラーとともに拒否されるようになりました：引数が2つない二項演算子の関数形式、`UNION`、`INTERSECT`、`EXCEPT` を介した相関サブクエリ、`FROM` 句のない `SELECT *`、`GROUP BY CUBE ()` と `ROLLUP ()`、空のラムダ本体、列でないウィンドウスキュー列、distinct-over-window の書き換えが処理できない複数引数の `DISTINCT` 集計。[#84303](https://github.com/StarRocks/starrocks/pull/84303) [#86126](https://github.com/StarRocks/starrocks/pull/86126) [#86127](https://github.com/StarRocks/starrocks/pull/86127) [#86259](https://github.com/StarRocks/starrocks/pull/86259) [#86038](https://github.com/StarRocks/starrocks/pull/86038) [#86040](https://github.com/StarRocks/starrocks/pull/86040) [#86331](https://github.com/StarRocks/starrocks/pull/86331) [#86757](https://github.com/StarRocks/starrocks/pull/86757) [#85945](https://github.com/StarRocks/starrocks/pull/85945) [#85381](https://github.com/StarRocks/starrocks/pull/85381) [#85392](https://github.com/StarRocks/starrocks/pull/85392) [#85720](https://github.com/StarRocks/starrocks/pull/85720) [#85722](https://github.com/StarRocks/starrocks/pull/85722) [#86400](https://github.com/StarRocks/starrocks/pull/86400) [#86401](https://github.com/StarRocks/starrocks/pull/86401) [#86113](https://github.com/StarRocks/starrocks/pull/86113) [#86360](https://github.com/StarRocks/starrocks/pull/86360) [#86362](https://github.com/StarRocks/starrocks/pull/86362) [#86260](https://github.com/StarRocks/starrocks/pull/86260) [#86544](https://github.com/StarRocks/starrocks/pull/86544) [#85790](https://github.com/StarRocks/starrocks/pull/85790) [#86111](https://github.com/StarRocks/starrocks/pull/86111)
- `VARIANT` の `TIME` 値が JSON テキストとして出力されず、ソートまたはスピルを行うコネクタシンクが `TIME` と `VARIANT` でクラッシュしていました。[#85037](https://github.com/StarRocks/starrocks/pull/85037) [#86682](https://github.com/StarRocks/starrocks/pull/86682)
- ビュー用に保存された SQL、EXPLAIN の LOGICAL、および SPM ベースラインで、日付リテラルの `DATE` / `DATETIME` キーワード、`NULL` を含むマップリテラル型、コレクションの添字、算術演算・比較演算・`NOT` オペランドのグルーピングが失われ、グローバル SPM ベースラインのテキストがエスケープされていませんでした。[#85986](https://github.com/StarRocks/starrocks/pull/85986) [#86005](https://github.com/StarRocks/starrocks/pull/86005) [#86499](https://github.com/StarRocks/starrocks/pull/86499) [#86501](https://github.com/StarRocks/starrocks/pull/86501) [#86562](https://github.com/StarRocks/starrocks/pull/86562) [#86667](https://github.com/StarRocks/starrocks/pull/86667) [#86798](https://github.com/StarRocks/starrocks/pull/86798)
- Iceberg の問題：`ALTER` コミット状態が不明な場合にキャッシュされたテーブルが削除されない、同時に公開されたマニフェストキャッシュエントリの消失、ネストされた名前空間に対する `ANALYZE` 統計情報、パーティションの終端付近での `DATETIME` パーティション述語、行系統列の読み取り、バックグラウンドリフレッシュが自身がリフレッシュ中のテーブルを退避させる、または `ALTER CATALOG` を跨いで登録を失う、再ロードが最新のキャッシュエントリを破棄する、サーバーサイドの prepared statement がテーブルアクセスとしてカウントされない、外部での期限切れまたは drop-and-recreate 後に読み取りが失敗する、`NULL` 定数が Iceberg にプッシュダウンされる、複数列パーティションフィルターまたは古い transform-partition 仕様の下でファイル統計から回答されるメタデータ `count`/`min`/`max` と `GROUP BY`、統合 catalog における等価削除、`remove_orphan_files` によって孤立ファイルとして扱われる隠しパス。上記のメタデータ `count`/`min`/`max` と `GROUP BY` クエリの以前の結果は誤りであり、アップグレード後にこれらの結果は変わります。[#84769](https://github.com/StarRocks/starrocks/pull/84769) [#85396](https://github.com/StarRocks/starrocks/pull/85396) [#85398](https://github.com/StarRocks/starrocks/pull/85398) [#85403](https://github.com/StarRocks/starrocks/pull/85403) [#85568](https://github.com/StarRocks/starrocks/pull/85568) [#85810](https://github.com/StarRocks/starrocks/pull/85810) [#85855](https://github.com/StarRocks/starrocks/pull/85855) [#85811](https://github.com/StarRocks/starrocks/pull/85811) [#85812](https://github.com/StarRocks/starrocks/pull/85812) [#85870](https://github.com/StarRocks/starrocks/pull/85870) [#86334](https://github.com/StarRocks/starrocks/pull/86334) [#86339](https://github.com/StarRocks/starrocks/pull/86339) [#86816](https://github.com/StarRocks/starrocks/pull/86816) [#86293](https://github.com/StarRocks/starrocks/pull/86293) [#86299](https://github.com/StarRocks/starrocks/pull/86299) [#86323](https://github.com/StarRocks/starrocks/pull/86323) [#85450](https://github.com/StarRocks/starrocks/pull/85450)
- 外部 catalog および統計情報の問題：古い Hive パーティションキャッシュエントリが1つずつ再ロードされる、Hive のタイムスタンプパーティション値がマイクロ秒にゼロパディングされない、デフォルトデータベースのチェックが失敗すると Glue メタストアクライアントが使用不能になる、トリガーされた `ANALYZE` が最新と判断した外部テーブルの重複チェック、1つが完了しても次にトリガーされた `ANALYZE` が開始しない、述語統計情報収集で収集不可能な列が選択される、パーティション式と Hive 関数述語の選択性が二重にカウントされる。[#85614](https://github.com/StarRocks/starrocks/pull/85614) [#86824](https://github.com/StarRocks/starrocks/pull/86824) [#86578](https://github.com/StarRocks/starrocks/pull/86578) [#85612](https://github.com/StarRocks/starrocks/pull/85612) [#85813](https://github.com/StarRocks/starrocks/pull/85813) [#85395](https://github.com/StarRocks/starrocks/pull/85395) [#86850](https://github.com/StarRocks/starrocks/pull/86850) [#86894](https://github.com/StarRocks/starrocks/pull/86894)
- マテリアライズドビューに関する問題：ジャーナルリプレイ後の同期 MV 定義、リストアおよびリカバー、依存関係の順序で MV を再構築してテーブルの関連 MV セットを復元する `RESTORE`、テーブルヒントを伴うクエリに対するテキストマッチの書き換え、`date_trunc` の書き換え範囲、リフレッシュが適用できず拒否される `session.*` プロパティ値、キャンセルされたバッチリフレッシュが未スケジュールのバッチとして報告される、ANN クエリの書き換えと ANN 候補としてカウントされる `OFFSET`、保存された同期 MV 定義におけるリテラルのみの引数、一度も変更していない external catalog を削除してしまうキャンセルされた `RESTORE`。要求より少ない行数を返すことがあった `OFFSET` を伴う ANN クエリの以前の結果は誤りであり、アップグレード後にこれらの結果は変わります。[#82421](https://github.com/StarRocks/starrocks/pull/82421) [#85432](https://github.com/StarRocks/starrocks/pull/85432) [#86648](https://github.com/StarRocks/starrocks/pull/86648) [#86030](https://github.com/StarRocks/starrocks/pull/86030) [#85408](https://github.com/StarRocks/starrocks/pull/85408) [#86273](https://github.com/StarRocks/starrocks/pull/86273) [#86647](https://github.com/StarRocks/starrocks/pull/86647) [#86696](https://github.com/StarRocks/starrocks/pull/86696) [#86732](https://github.com/StarRocks/starrocks/pull/86732) [#86671](https://github.com/StarRocks/starrocks/pull/86671)
- 共有データおよびストレージの問題：キャンセルされた lake `ADD INDEX` の高速パスのファイルが削除されない、一時ファイルを削除できない場合にストレージボリュームのアクセスチェックが通過してしまう、オフラインのリバケット処理がデフォルトのバケット数を適用せずに `FINISHED` を報告する、tablet の作成と tablet のメタデータスキーマ変換エラーが失われるか処理が中断される、削除された lake コンパクションのベクトルインデックスがクリーンアップされない、入力 rowset が all によって置き換えられたコンパクションが削除されない、セグメントイテレーターが再利用される際の古い転置インデックススキャン状態、tablet のリシャード中に `INSERT OVERWRITE` がブロックされる、lake Primary Key の publish で事前構築された sstable を取り込んだ後の自動増分列の削除、辞書ページ境界で行が欠落する組み込みの GIN プレフィックス一致、プレスプリット用のサンプリング時に文字列ソートキーの正確なバイトが保持されない、サイズが過大なコンパクション読み取りバッファー。行の欠落を引き起こしていた組み込みの GIN プレフィックス一致（`MATCH 'prefix%'`）の以前の結果は誤りであり、アップグレード後にこれらの結果は変わります。[#84557](https://github.com/StarRocks/starrocks/pull/84557) [#85102](https://github.com/StarRocks/starrocks/pull/85102) [#85760](https://github.com/StarRocks/starrocks/pull/85760) [#85770](https://github.com/StarRocks/starrocks/pull/85770) [#85742](https://github.com/StarRocks/starrocks/pull/85742) [#86148](https://github.com/StarRocks/starrocks/pull/86148) [#86369](https://github.com/StarRocks/starrocks/pull/86369) [#86375](https://github.com/StarRocks/starrocks/pull/86375) [#86530](https://github.com/StarRocks/starrocks/pull/86530) [#86641](https://github.com/StarRocks/starrocks/pull/86641) [#86873](https://github.com/StarRocks/starrocks/pull/86873) [#86204](https://github.com/StarRocks/starrocks/pull/86204) [#85851](https://github.com/StarRocks/starrocks/pull/85851)
- BE および FE の安定性に関する問題：OOM で MySQL NIO スレッドが終了した際の FE ゾンビ状態、exchange receiver がフラグメントの破棄後にチャンクメタデータを構築する際の use-after-free、クエリキャンセル原因・フラグメント最終ステータス・`BufferControlBlock`・`QueryStatistics` に関するデータ競合、スレッドプールのシャットダウンがキュー内のタスクを黙って破棄する（Primary Key インデックスコンパクションプールや rows mapper の読み取りを含む）、古い Chunk 列ポインタテーブル、最後の split ソースが閉じる際に兄弟 scan driver の起動を忘れる、BE の起動失敗時に静的デストラクタが実行される、`WarehouseComputeResourceProvider` における NPE、ロードプランニングでテーブルロックを保持したままの DNS スタール、sysfs 非対応の Linux での CPU キャッシュサイズ検出、`USE_STAROS` を伴わないリモート I/O 設定の更新、BE と CN のエントリポイントが `SIGTERM` を `starrocks_be` に転送しない問題。[#85297](https://github.com/StarRocks/starrocks/pull/85297) [#86032](https://github.com/StarRocks/starrocks/pull/86032) [#85406](https://github.com/StarRocks/starrocks/pull/85406) [#85650](https://github.com/StarRocks/starrocks/pull/85650) [#85414](https://github.com/StarRocks/starrocks/pull/85414) [#86034](https://github.com/StarRocks/starrocks/pull/86034) [#86326](https://github.com/StarRocks/starrocks/pull/86326) [#84842](https://github.com/StarRocks/starrocks/pull/84842) [#86187](https://github.com/StarRocks/starrocks/pull/86187) [#85579](https://github.com/StarRocks/starrocks/pull/85579) [#86180](https://github.com/StarRocks/starrocks/pull/86180) [#86650](https://github.com/StarRocks/starrocks/pull/86650) [#85554](https://github.com/StarRocks/starrocks/pull/85554) [#85461](https://github.com/StarRocks/starrocks/pull/85461) [#86383](https://github.com/StarRocks/starrocks/pull/86383) [#86454](https://github.com/StarRocks/starrocks/pull/86454) [#86173](https://github.com/StarRocks/starrocks/pull/86173) [#83698](https://github.com/StarRocks/starrocks/pull/83698)
- 文とトランザクション：単位変換でオーバーフローするデータ量の値が拒否されるようになりました、タスク実行が作成者のグループを解決するようになりました、中断された明示的トランザクションのロードジョブが終了され、その中断が `COMMIT` または `ROLLBACK` で報告されるようになりました、コーディネーターバックエンドの古いプロセスのトランザクションが中断されるようになりました。[#82385](https://github.com/StarRocks/starrocks/pull/82385) [#82801](https://github.com/StarRocks/starrocks/pull/82801) [#85850](https://github.com/StarRocks/starrocks/pull/85850) [#85888](https://github.com/StarRocks/starrocks/pull/85888)
- 行ごとに使用される Hyperscan データベースが SIMD ターゲット機能でコンパイルされるようになりました。[#86546](https://github.com/StarRocks/starrocks/pull/86546)

## 4.2.0 {/* #420 */}

リリース日：2026年11月27日

### 動作の変更 {/* #behavior-changes-1 */}

- 共有データクラスタでは、`DISTRIBUTED BY` 句を指定せずに作成されたテーブルのデフォルトの分散方式として、レンジ分散が使用されるようになり、その tablet は自動的に分割・マージされます。FE の設定項目 `enable_range_distribution` のデフォルトは `true` となり、共有データクラスタでのみ有効になります。以前は、このような Primary Key テーブルはハッシュ分散を使用し、このような重複キーテーブルはランダムバケット法を使用し、集計テーブルおよびユニークキーテーブルでは明示的な `DISTRIBUTED BY` 句が必要でした。非同期マテリアライズドビューは、新しい FE 設定項目 `enable_mv_range_distribution`（デフォルト `false`）も `true` に設定されない限り、以前のデフォルトを維持します。テーブルについて以前の動作に戻すには、`enable_range_distribution` を `false` に設定してください。[#76543](https://github.com/StarRocks/starrocks/pull/76543) [#78230](https://github.com/StarRocks/starrocks/pull/78230)
- 共有データクラスタの主キーテーブルは、cloud ネイティブの永続性インデックスのみをサポートします。`LOCAL` 永続性インデックスを使用する既存のテーブルは、アップグレード後に FE がそのメタデータをロードする際に cloud ネイティブの永続性インデックスに切り替えられます。[#75940](https://github.com/StarRocks/starrocks/pull/75940) [#76260](https://github.com/StarRocks/starrocks/pull/76260) [#76327](https://github.com/StarRocks/starrocks/pull/76327)
- セッション変数 `enable_global_late_materialization` のデフォルトが `true` になり、対象となるクエリにグローバルな後期実体化が適用されるようになりました。[#70412](https://github.com/StarRocks/starrocks/pull/70412)
- セッション変数 `plan_mode` のデフォルトが `auto` から `local` に変更され、デフォルトで Iceberg のスキャン範囲が FE 上でプランニングされるようになりました。以前の動作に戻すには、`auto` に設定してください。[#73851](https://github.com/StarRocks/starrocks/pull/73851)
- セッション変数 `blacklist_backup_routing` のデフォルトが `CIRCULAR` から `TABLET_HASH` に変更されました。コンピュートノードが利用できない場合、その tablet は残りのノードに均等に分散され、各 tablet はクエリ間で同じバックアップノードに割り当てられるため、そのデータキャッシュは 1 つのノードでのみウォームアップされます。[#81723](https://github.com/StarRocks/starrocks/pull/81723)
- 集計テーブルに対する `ALTER TABLE ... ADD COLUMN` は、新しい列が集計関数も `KEY` キーワードも指定していない場合、拒否されるようになりました。以前は、このような列はキー列として暗黙的に追加され、テーブルの集計粒度が変わってしまっていました。以前の動作に戻すには、FE 設定項目 `allow_implicit_key_column_in_agg_add_column` を `true` に設定してください。[#79102](https://github.com/StarRocks/starrocks/pull/79102)
- `_tablet_id_` や `_row_id_` など、仮想列用に予約された名前は、テーブルの列名として使用できなくなりました。以前は、このような列は作成できても、クエリすることはできませんでした。[#78090](https://github.com/StarRocks/starrocks/pull/78090)
- external catalog に対する `SHOW DATABASES FROM <catalog>` は、`SET CATALOG` と同様に、その catalog に対する権限を必要とするようになりました。[#81414](https://github.com/StarRocks/starrocks/pull/81414)
- Hive のテキストテーブル（OpenCSVSerde および LazySimpleSerDe）の読み取りは、引用符文字、`ESCAPED BY`、テキスト形式の MAP 値、行分割について Hive のセマンティクスに従うようになりました。影響を受けるデータに対するクエリ結果は、以前のバージョンと異なる場合があります。[#75595](https://github.com/StarRocks/starrocks/pull/75595)
- セッション変数 `avro_use_jni_reader` のデフォルトは `false` であり、Hive などの external catalog 内の Avro データは、JNI リーダーではなくネイティブの Avro リーダーで読み取られます。v4.1.1 および以降の v4.1 パッチリリースでは、デフォルトは `true` です。ネイティブ Avro リーダーは `null`、`deflate`、`snappy` のコーデックのみをサポートします。`bzip2` など他のコーデックで圧縮された Avro データについては、`avro_use_jni_reader` を `true` に設定してください。[#73615](https://github.com/StarRocks/starrocks/pull/73615)
- Iceberg の `uuid` 列は、16 バイトの `VARBINARY` 値ではなく、`VARCHAR(36)` にマッピングされ、`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` のような正規の UUID 文字列を返すようになりました。たとえば `FILES()` によって Parquet ファイルのスキーマが推論される場合、UUID 論理タイプを持つ `FIXED_LEN_BYTE_ARRAY` 列は `VARCHAR(36)` として推論され、論理タイプを持たない `FIXED_LEN_BYTE_ARRAY` 列は `VARCHAR` ではなく `VARBINARY` として推論されます。[#70479](https://github.com/StarRocks/starrocks/pull/70479)
- 新しいセッション変数 `paimon_reader_mode` のデフォルト値 `AUTO` により、StarRocks が生データファイルとして直接読み取れない Paimon のスプリットは、互換性がある場合、JNI リーダーの代わりにネイティブの C++ リーダー（paimon-cpp）で読み取られるようになりました。互換性のないスプリットは引き続き JNI リーダーを使用します。`paimon_reader_mode` を `JNI` に設定すると JNI リーダーを強制でき、`NATIVE` に設定すると paimon-cpp を必須にできます。[#78189](https://github.com/StarRocks/starrocks/pull/78189) [#78563](https://github.com/StarRocks/starrocks/pull/78563) [#79856](https://github.com/StarRocks/starrocks/pull/79856)
- 共有データクラスタでは、水平 Compaction はデフォルトで入力データをデータキャッシュに書き込まなくなり、クエリが使用するデータが退避されるのを防ぎます。以前の動作に戻すには、BE 設定項目 `lake_enable_horizontal_compaction_fill_data_cache` を `true` に設定してください。[#76859](https://github.com/StarRocks/starrocks/pull/76859)
- レガシーな `ai_query` 関数は削除されました。`ai_complete` など、AI プロバイダーに基づく AI 関数を使用してください。BE 設定項目 `llm_cache_size`、`llm_max_concurrent_queries`、`llm_max_queue_size` は削除されました。[#81607](https://github.com/StarRocks/starrocks/pull/81607)
- FE 設定項目 `history_job_keep_max_num` のデフォルト値が `1000` から `10000` に引き上げられました。[#80583](https://github.com/StarRocks/starrocks/pull/80583)
- FE は JDK 21 を推奨するようになり、JDK 17 で起動すると警告を出力します。`JAVA_OPTS_FOR_JDK_*` 変数は読み込まれなくなりました。代わりに `JAVA_OPTS` を使用してください。[#76058](https://github.com/StarRocks/starrocks/pull/76058) [#78352](https://github.com/StarRocks/starrocks/pull/78352)

### 共有データアーキテクチャ {/* #shared-data-architecture */}

- **デフォルトでのレンジ分散、および DDL サポートの拡大**

  レンジ分散が共有データクラスタのデフォルトの分散方式になり（動作の変更を参照）、レンジ分散テーブルはより多くの DDL 操作をサポートするようになりました：キー列やソートキー列の変更、キー列の追加・削除、整数のソートキー列の拡大、独立したソートキーを持つ `ADD ROLLUP`、複数のロールアップ、同期マテリアライズドビュー、インクリメンタルマテリアライズドビューのための RANGE 分散、オンラインの `ALTER MATERIALIZED VIEW ... ORDER BY` です。データをレンジ分散に移行することも可能で、分割境界は主キーインデックスから導出できます。[#75067](https://github.com/StarRocks/starrocks/pull/75067) [#76047](https://github.com/StarRocks/starrocks/pull/76047) [#76717](https://github.com/StarRocks/starrocks/pull/76717) [#75618](https://github.com/StarRocks/starrocks/pull/75618) [#76473](https://github.com/StarRocks/starrocks/pull/76473) [#81071](https://github.com/StarRocks/starrocks/pull/81071) [#77214](https://github.com/StarRocks/starrocks/pull/77214) [#75928](https://github.com/StarRocks/starrocks/pull/75928) [#77360](https://github.com/StarRocks/starrocks/pull/77360) [#77654](https://github.com/StarRocks/starrocks/pull/77654)

- **単一 tablet への複数ノード書き込み**

  複数のコンピュートノードが、1 回のロードで同じ tablet に書き込めるようになり、それぞれが生成する部分トランザクションログはコミット時にマージされます。コンピュートノードよりも tablet 数が少ないパーティションへのロードが、1 つのノードにボトルネックすることがなくなりました。セッション変数 `lake_multi_node_tablet_write_mode` がこの動作を制御し、デフォルトは `auto` です。実行時に作成されたパーティションや自動バケットのサブパーティションも、書き込みをコンピュートノード間に分散します。[#79378](https://github.com/StarRocks/starrocks/pull/79378) [#79507](https://github.com/StarRocks/starrocks/pull/79507) [#79892](https://github.com/StarRocks/starrocks/pull/79892)

- **大規模かつ偏った tablet の並列スキャン**

  大規模な tablet は、複数のスキャンオペレーターによって並列にスキャンできるようになり、偏った大規模な tablet は自動的にスキャンオペレーター間で分割されます。[#76364](https://github.com/StarRocks/starrocks/pull/76364) [#76353](https://github.com/StarRocks/starrocks/pull/76353) [#76415](https://github.com/StarRocks/starrocks/pull/76415) [#76450](https://github.com/StarRocks/starrocks/pull/76450)

- サンプルベースの tablet 事前分割が、インクリメンタルマテリアライズドビューのリフレッシュ対象パーティションにも適用されるようになり、ロードプロファイルに事前分割フェーズが表示されるようになりました。[#78041](https://github.com/StarRocks/starrocks/pull/78041) [#78020](https://github.com/StarRocks/starrocks/pull/78020)

- cloud ネイティブテーブルに対する軽量な tablet 作成をサポートし、テーブルプロパティ `light_weight_tablet_creation` と FE 設定項目 `lake_enable_light_weight_tablet_creation`（デフォルト `false`）で制御されます。これにより、新しいパーティション、schema change、ロールアップの tablet を作成する際に、初期の tablet メタデータをオブジェクトストレージに書き込むことをスキップします。[#73422](https://github.com/StarRocks/starrocks/pull/73422) [#73845](https://github.com/StarRocks/starrocks/pull/73845) [#74132](https://github.com/StarRocks/starrocks/pull/74132)

- cloud ネイティブテーブル（レンジ分散テーブルを含む）に対するインデックスの追加・削除の高速パス（Index Delta Group）をサポートします。[#71689](https://github.com/StarRocks/starrocks/pull/71689) [#75791](https://github.com/StarRocks/starrocks/pull/75791)

- FE が主導する、境界を持つインクリメンタルな vacuum ラウンドをサポートします。[#76848](https://github.com/StarRocks/starrocks/pull/76848) [#81558](https://github.com/StarRocks/starrocks/pull/81558) [#81571](https://github.com/StarRocks/starrocks/pull/81571)

- 共有データクラスタにおけるベース Compaction の時間ウィンドウと間隔をサポートし、Compaction スコアがゼロの tablet に対する自動 Compaction をスキップします。[#79900](https://github.com/StarRocks/starrocks/pull/79900) [#80549](https://github.com/StarRocks/starrocks/pull/80549)

- メタデータのみの schema change の実行中における `ADD PARTITION` をサポートします。[#74658](https://github.com/StarRocks/starrocks/pull/74658)

- publish でスタックしている alter ジョブをキャンセルする `CANCEL ALTER TABLE ... FORCE` をサポートします。[#73828](https://github.com/StarRocks/starrocks/pull/73828)

- クエリが必要とする tablet のメタデータバージョンが vacuum 済みである場合、クエリは再プランニングされて再試行されます。[#79227](https://github.com/StarRocks/starrocks/pull/79227)

- cloud ネイティブテーブルの `datacache.enable` プロパティを動的に変更することをサポートします。[#69011](https://github.com/StarRocks/starrocks/pull/69011)

- 仮想列 `_tablet_id_`、`_row_id_`、`_segment_id_` をサポートします。[#66214](https://github.com/StarRocks/starrocks/pull/66214) [#68938](https://github.com/StarRocks/starrocks/pull/68938)

- ストレージボリュームの AWS web identity 認証情報の永続化をサポートします。[#77638](https://github.com/StarRocks/starrocks/pull/77638)

- 共有データクラスタにおける主キーインデックスキャッシュのメモリ内訳とロード数が追加されました。[#80676](https://github.com/StarRocks/starrocks/pull/80676)

- FE 設定項目 `lake_autovacuum_parallel_partitions` を動的に変更できるようになり、vacuum はパーティション間で公平にスケジュールされるようになりました。[#75763](https://github.com/StarRocks/starrocks/pull/75763)

### ベクトル検索 {/* #vector-search */}

- **共有データクラスタにおけるベクトルインデックス**

  共有データクラスタがベクトルインデックスをサポートするようになりました。ベクトルインデックスはテーブルの warehouse 内で非同期に構築され、その構築は Compaction の前後でスケジュールされます。既存のテーブルに `ALTER TABLE ... ADD INDEX` でベクトルインデックスを追加できます。ベクトルインデックスには FE 設定項目 `enable_experimental_vector` が不要になり、この項目は削除されました。[#72073](https://github.com/StarRocks/starrocks/pull/72073) [#72076](https://github.com/StarRocks/starrocks/pull/72076) [#72070](https://github.com/StarRocks/starrocks/pull/72070) [#74212](https://github.com/StarRocks/starrocks/pull/74212) [#75865](https://github.com/StarRocks/starrocks/pull/75865) [#72926](https://github.com/StarRocks/starrocks/pull/72926) [#75542](https://github.com/StarRocks/starrocks/pull/75542) [#77004](https://github.com/StarRocks/starrocks/pull/77004)

- **フィルタ付きベクトル検索**

  フィルタ述語を伴うベクトル検索のための事前フィルタ戦略をサポートし、インデックスにプッシュダウンできない述語を伴う ANN 検索をサポートします。[#74715](https://github.com/StarRocks/starrocks/pull/74715) [#78094](https://github.com/StarRocks/starrocks/pull/78094)

- **HNSW 量子化とチューニング**

  HNSW インデックス向けの SQ4、SQ8、PQ 量子化、適応型の `ef_search`、およびユーザーが制御可能な ANN リファインオプションをサポートします。[#73276](https://github.com/StarRocks/starrocks/pull/73276) [#72999](https://github.com/StarRocks/starrocks/pull/72999) [#74533](https://github.com/StarRocks/starrocks/pull/74533)

- 内積距離を使用するベクトルインデックスをサポートします。[#77614](https://github.com/StarRocks/starrocks/pull/77614)

- `CAST(? AS ARRAY<FLOAT>)` を介したプリペアドステートメントでのベクトル検索をサポートします。[#73585](https://github.com/StarRocks/starrocks/pull/73585)

- HNSW ベクトルクエリ向けのグローバルな後期実体化をサポートします。[#73584](https://github.com/StarRocks/starrocks/pull/73584)

- TTL エビクションとキャッシュミス時の非同期ロードを備えたベクトルインデックスキャッシュを追加しました。[#73508](https://github.com/StarRocks/starrocks/pull/73508) [#77349](https://github.com/StarRocks/starrocks/pull/77349) [#77416](https://github.com/StarRocks/starrocks/pull/77416)

- クエリプロファイルにベクトルインデックスの統計情報を追加し、`information_schema.partitions_meta` 内で非同期ベクトルインデックスのビルド済みバージョンを公開します。[#77353](https://github.com/StarRocks/starrocks/pull/77353) [#74359](https://github.com/StarRocks/starrocks/pull/74359)

### AI 関数 {/* #ai-functions */}

- **SQL 管理の AI プロバイダー**

  `chat`、`embedding`、`rerank` タイプの AI プロバイダー向けに `CREATE`、`ALTER`、`DROP`、`SHOW`、`DESC`、`SET DEFAULT` をサポートします。API キーは `SHOW` および `DESC` の出力や監査ログでマスクされます。[#79008](https://github.com/StarRocks/starrocks/pull/79008) [#79066](https://github.com/StarRocks/starrocks/pull/79066)

- **AI 関数**

  AI プロバイダーに対して非同期に実行される `ai_complete` と `ai_embed`、およびテキスト関数 `ai_sentiment`、`ai_classify`、`ai_extract`、`ai_fix_grammar`、`ai_redact`、`ai_translate`、`ai_similarity`、`ai_summarize`、`ai_filter` を追加しました。[#76816](https://github.com/StarRocks/starrocks/pull/76816) [#78807](https://github.com/StarRocks/starrocks/pull/78807) [#81415](https://github.com/StarRocks/starrocks/pull/81415)

- **マルチモーダル入力**

  読み取り専用の `FILE` タイプを追加しました。Paimon の `BLOB` 列は `FILE` として読み込まれ、`ai_complete` と `ai_embed` は `FILE` 入力を受け付けます。[#79390](https://github.com/StarRocks/starrocks/pull/79390) [#80350](https://github.com/StarRocks/starrocks/pull/80350)

- AI 関数および AI プロバイダーに対する権限をサポートします。[#79328](https://github.com/StarRocks/starrocks/pull/79328)

- クエリプロファイルと監査ログに AI 実行統計情報を追加しました。[#78880](https://github.com/StarRocks/starrocks/pull/78880)

- AI 呼び出し回数を減らすため、Top-N を AI 関数のプロジェクションの下までプッシュダウンします。[#78779](https://github.com/StarRocks/starrocks/pull/78779)

### 地理空間分析 {/* #geospatial-analytics */}

- **ネイティブな GEOMETRY および GEOGRAPHY タイプ**

  ネイティブな `GEOMETRY` および `GEOGRAPHY` タイプを追加しました。Iceberg テーブル内のスカラーおよびネストされた地理空間列をクエリでき、MySQL プロトコル経由で値を WKB として返し、SRID 4326 と 3857 の間で変換できます。[#78916](https://github.com/StarRocks/starrocks/pull/78916) [#78999](https://github.com/StarRocks/starrocks/pull/78999) [#79005](https://github.com/StarRocks/starrocks/pull/79005) [#79043](https://github.com/StarRocks/starrocks/pull/79043) [#79642](https://github.com/StarRocks/starrocks/pull/79642) [#79723](https://github.com/StarRocks/starrocks/pull/79723) [#79110](https://github.com/StarRocks/starrocks/pull/79110) [#83357](https://github.com/StarRocks/starrocks/pull/83357) [#83472](https://github.com/StarRocks/starrocks/pull/83472) [#83617](https://github.com/StarRocks/starrocks/pull/83617) [#83063](https://github.com/StarRocks/starrocks/pull/83063) [#79035](https://github.com/StarRocks/starrocks/pull/79035) [#79999](https://github.com/StarRocks/starrocks/pull/79999)

- **空間関数と H3 関数**

  WKT および WKB のコンストラクターとシリアライザー、包含述語（`ST_Contains`、`ST_Within`、`ST_Covers`、`ST_CoveredBy` など）、距離述語、測定関数とプロパティ関数、`ST_Intersection`、`ST_Buffer`、`ST_SimplifyPreserveTopology` を含むポリゴンオーバーレイ関数、`ST_CoverageSimplify` ウィンドウ関数、および H3 関数を追加しました。[#79439](https://github.com/StarRocks/starrocks/pull/79439) [#79525](https://github.com/StarRocks/starrocks/pull/79525) [#79730](https://github.com/StarRocks/starrocks/pull/79730) [#79786](https://github.com/StarRocks/starrocks/pull/79786) [#79808](https://github.com/StarRocks/starrocks/pull/79808) [#79903](https://github.com/StarRocks/starrocks/pull/79903) [#79964](https://github.com/StarRocks/starrocks/pull/79964) [#80052](https://github.com/StarRocks/starrocks/pull/80052) [#80055](https://github.com/StarRocks/starrocks/pull/80055) [#80058](https://github.com/StarRocks/starrocks/pull/80058) [#80064](https://github.com/StarRocks/starrocks/pull/80064) [#80073](https://github.com/StarRocks/starrocks/pull/80073) [#80037](https://github.com/StarRocks/starrocks/pull/80037)

### データレイク分析 {/* #data-lake-analytics */}

- **Iceberg の UPDATE と MERGE INTO**

  Iceberg テーブルで `UPDATE` と `MERGE INTO` をサポートし、Iceberg ブランチで `DELETE`、`UPDATE`、`MERGE INTO` をサポートします。[#72884](https://github.com/StarRocks/starrocks/pull/72884) [#73203](https://github.com/StarRocks/starrocks/pull/73203) [#72064](https://github.com/StarRocks/starrocks/pull/72064) [#73707](https://github.com/StarRocks/starrocks/pull/73707) [#74725](https://github.com/StarRocks/starrocks/pull/74725) [#81554](https://github.com/StarRocks/starrocks/pull/81554)

- **Iceberg メタデータテーブルとテーブルメンテナンス**

  `$properties`、`$entries`、all-snapshots のメタデータテーブル、`add_equality_delete_files` プロシージャ、`ALTER TABLE ... REPLACE PARTITION COLUMN`、および Iceberg v3 テーブルへのデフォルト値付きの `NOT NULL` 列の追加をサポートします。Iceberg ライブラリを 1.11.0 にアップグレードしました。[#68504](https://github.com/StarRocks/starrocks/pull/68504) [#81551](https://github.com/StarRocks/starrocks/pull/81551) [#81129](https://github.com/StarRocks/starrocks/pull/81129) [#70508](https://github.com/StarRocks/starrocks/pull/70508) [#81670](https://github.com/StarRocks/starrocks/pull/81670) [#81550](https://github.com/StarRocks/starrocks/pull/81550) [#79870](https://github.com/StarRocks/starrocks/pull/79870)

- **Iceberg における Shredded VARIANT**

  Iceberg の Parquet ファイル内の shredded VARIANT 列の読み取りをサポートし、型付きパスでの読み取り、サブフィールドプルーニング、shredded Parquet 統計情報に基づく述語プッシュダウンに対応します。[#69884](https://github.com/StarRocks/starrocks/pull/69884) [#71077](https://github.com/StarRocks/starrocks/pull/71077) [#71741](https://github.com/StarRocks/starrocks/pull/71741) [#71315](https://github.com/StarRocks/starrocks/pull/71315) [#70291](https://github.com/StarRocks/starrocks/pull/70291)

- **ネイティブ Paimon リーダー**

  Paimon テーブル向けのネイティブ C++ リーダー（paimon-cpp）を追加しました。互換性のある split では `AUTO` モードが現在このリーダーを優先的に使用します（動作の変更を参照）。`DATE` と `DECIMAL` の述語プッシュダウンにも対応します。また、Paimon の VARIANT タイプ、Paimon の deletion vector v2、Paimon テーブルに対する `TRUNCATE` もサポートします。Paimon ライブラリを 2.0.0 にアップグレードしました。[#76898](https://github.com/StarRocks/starrocks/pull/76898) [#78189](https://github.com/StarRocks/starrocks/pull/78189) [#78563](https://github.com/StarRocks/starrocks/pull/78563) [#79129](https://github.com/StarRocks/starrocks/pull/79129) [#79856](https://github.com/StarRocks/starrocks/pull/79856) [#78074](https://github.com/StarRocks/starrocks/pull/78074) [#78124](https://github.com/StarRocks/starrocks/pull/78124) [#72249](https://github.com/StarRocks/starrocks/pull/72249) [#67559](https://github.com/StarRocks/starrocks/pull/67559) [#79390](https://github.com/StarRocks/starrocks/pull/79390)

- **Apache Fluss catalog**

  Fluss catalog を通じて Apache Fluss テーブルの読み取りをサポートします。`table.datalake.enabled` が `true` に設定されていて、レイクハウスストレージとして Paimon を使用しているテーブルのみサポートされます。[#72424](https://github.com/StarRocks/starrocks/pull/72424) [#81503](https://github.com/StarRocks/starrocks/pull/81503)

- ベンチマーク catalog を追加しました。これはクエリ実行時に TPC-H、TPC-DS、SSB のデータを生成する組み込みの catalog で、データをロードせずにこれらのスキーマをクエリできます。[#68269](https://github.com/StarRocks/starrocks/pull/68269) [#68376](https://github.com/StarRocks/starrocks/pull/68376)

- JDBC catalog でのネイティブクエリをサポートし、JDBC catalog に `schema_resolver` プロパティを追加しました。[#72005](https://github.com/StarRocks/starrocks/pull/72005) [#68682](https://github.com/StarRocks/starrocks/pull/68682)

- Iceberg JDBC catalog でカスタムの catalog 名をサポートします。[#75966](https://github.com/StarRocks/starrocks/pull/75966)

- ODPS catalog の自動および手動でのメタデータリフレッシュをサポートします。[#69954](https://github.com/StarRocks/starrocks/pull/69954)

- Hive テーブルシンクのグローバルシャッフルをサポートします。[#74121](https://github.com/StarRocks/starrocks/pull/74121)

- 統合 catalog で `TRUNCATE` と `ALTER TABLE` をサポートします。[#77749](https://github.com/StarRocks/starrocks/pull/77749)

- 行レベルフィルタリングのために join のランタイムフィルターを Parquet リーダーの下にプッシュダウンし、Parquet デコードの CPU コストを削減しました。[#77467](https://github.com/StarRocks/starrocks/pull/77467) [#73288](https://github.com/StarRocks/starrocks/pull/73288) [#81535](https://github.com/StarRocks/starrocks/pull/81535)

- 多数のファイルを含む Iceberg テーブルのスキャンをプランニングする際の FE CPU 使用率を削減。[#81709](https://github.com/StarRocks/starrocks/pull/81709)

- 外部テーブルの統計情報収集が、ビジー状態の BE に対して耐性を持つようになり、実行をまたいで再開でき、収集済みの行から推定できるようになりました。[#81526](https://github.com/StarRocks/starrocks/pull/81526)

- 外部ファイルのデータキャッシュエントリが破損している場合、そのエントリは破棄され、ファイルはリモートストレージから再度読み込まれます。[#81555](https://github.com/StarRocks/starrocks/pull/81555)

- 均等サイズの S3 マルチパートアップロード用に、BE 設定項目 `s3_multipart_equal_part_size`（デフォルト `false`）を追加。[#80377](https://github.com/StarRocks/starrocks/pull/80377)

- Delta Kernel を 4.3 にアップグレード。[#75535](https://github.com/StarRocks/starrocks/pull/75535)

### データロードとストレージ {/* #loading-and-storage */}

- Stream Load で Apache Arrow 形式をサポート。[#74593](https://github.com/StarRocks/starrocks/pull/74593)
- Debezium の JSON データのロードをサポート。[#71537](https://github.com/StarRocks/starrocks/pull/71537)
- 圧縮された JSON ファイルのロードをサポート。[#61786](https://github.com/StarRocks/starrocks/pull/61786)
- Stream Load と Routine Load をパイプラインエンジン上で実行することをサポートし、FE 設定項目 `enable_pipeline_stream_load` と `enable_pipeline_routine_load`（いずれもデフォルト `false`）で制御します。[#76201](https://github.com/StarRocks/starrocks/pull/76201)
- 拒否されたレコードをシステムテーブルに書き込むことをサポートし、BE 設定項目 `enable_rejected_record_sync`（デフォルト `false`）で制御します。[#71761](https://github.com/StarRocks/starrocks/pull/71761)
- 大きな文字列列や JSON 列に対して、共有辞書を用いた列単位の ZSTD 圧縮をサポート。[#76871](https://github.com/StarRocks/starrocks/pull/76871)
- 英語パーサーを使用する組み込みの GIN 転置インデックス向けに `lower_case` プロパティをサポート。デフォルトの `true` では大文字小文字を区別しないマッチングが維持されます。大文字小文字を区別するマッチングにするには `false` に設定してください。[#75202](https://github.com/StarRocks/starrocks/pull/75202)
- 文字列列向けにデルタオフセットページエンコーディングを追加しました。これは絶対オフセットよりも圧縮率が高くなります。BE 設定項目 `enable_binary_plain_delta_offset` で制御され、デフォルトでは無効です（ダウングレードに関する注意事項を参照）。[#74574](https://github.com/StarRocks/starrocks/pull/74574) [#84586](https://github.com/StarRocks/starrocks/pull/84586)
- `information_schema.loads` の時刻列がミリ秒精度になりました。[#73740](https://github.com/StarRocks/starrocks/pull/73740)

### クエリエンジン {/* #query-engine */}

- グローバルな後期実体化がデフォルトで有効になり（動作変更を参照）、アダプティブな戦略を採用し、ネイティブスキャンをサポートするようになりました。[#70412](https://github.com/StarRocks/starrocks/pull/70412) [#70618](https://github.com/StarRocks/starrocks/pull/70618) [#69753](https://github.com/StarRocks/starrocks/pull/69753)
- 同一のジョインにおいて NULL の偏りと最頻値の偏りの両方を検出。[#78350](https://github.com/StarRocks/starrocks/pull/78350)
- `[merge_sort]` ウィンドウヒントと、偏ったパーティションキーを持つウィンドウ関数に対してマージソートを使用するオプティマイザルールを追加。[#76903](https://github.com/StarRocks/starrocks/pull/76903) [#76905](https://github.com/StarRocks/starrocks/pull/76905)
- ランタイムフィルターを改善：ランタイムフィルターワーカーが BE ごとに複数のスレッド上で動作するようになり、グローバルなランタイムフィルターは失われる代わりに all にデグレードするようになり、ランタイムフィルターを横方向にプッシュできるようになり、単調なランタイムフィルター式がインデックスを使用できるようになりました。[#81669](https://github.com/StarRocks/starrocks/pull/81669) [#81671](https://github.com/StarRocks/starrocks/pull/81671) [#81539](https://github.com/StarRocks/starrocks/pull/81539) [#76720](https://github.com/StarRocks/starrocks/pull/76720)
- CTE の実体化ヒントをサポートし、最適化バリアとして `materialize()` 関数を追加。[#70802](https://github.com/StarRocks/starrocks/pull/70802) [#71808](https://github.com/StarRocks/starrocks/pull/71808)
- ETL 実行モードでのクエリキューをサポート。[#69522](https://github.com/StarRocks/starrocks/pull/69522)
- `date_trunc` 述語に対するゾーンマッププルーニングをサポート。[#79021](https://github.com/StarRocks/starrocks/pull/79021)
- カスケード集計により `ROLLUP` レベルを計算。[#81525](https://github.com/StarRocks/starrocks/pull/81525)
- NULL を考慮したヒストグラム、述語を介した MCV の伝播、より多くの関数やオペレーターに対する統計情報により、基数推定を改善。[#78865](https://github.com/StarRocks/starrocks/pull/78865) [#73452](https://github.com/StarRocks/starrocks/pull/73452) [#73489](https://github.com/StarRocks/starrocks/pull/73489) [#75812](https://github.com/StarRocks/starrocks/pull/75812) [#77415](https://github.com/StarRocks/starrocks/pull/77415) [#79230](https://github.com/StarRocks/starrocks/pull/79230) [#77850](https://github.com/StarRocks/starrocks/pull/77850) [#80858](https://github.com/StarRocks/starrocks/pull/80858)
- 低基数最適化を `array_agg`、構造体、`UNION ALL`、CTE に拡張。[#68842](https://github.com/StarRocks/starrocks/pull/68842) [#66713](https://github.com/StarRocks/starrocks/pull/66713) [#67359](https://github.com/StarRocks/starrocks/pull/67359) [#71169](https://github.com/StarRocks/starrocks/pull/71169) [#72781](https://github.com/StarRocks/starrocks/pull/72781)
- クエリダンプで、外部 Iceberg テーブルおよび Hive テーブル、列の最小値/最大値統計、ヒストグラム、低基数辞書をリプレイ用にキャプチャできるようになりました。[#76936](https://github.com/StarRocks/starrocks/pull/76936) [#77002](https://github.com/StarRocks/starrocks/pull/77002) [#76432](https://github.com/StarRocks/starrocks/pull/76432) [#76941](https://github.com/StarRocks/starrocks/pull/76941)
- NEON と CRC32C アクセラレーションにより ARM64 上でのパフォーマンスを改善し、圧縮ライブラリをアップグレード。[#78737](https://github.com/StarRocks/starrocks/pull/78737) [#79031](https://github.com/StarRocks/starrocks/pull/79031) [#78457](https://github.com/StarRocks/starrocks/pull/78457) [#78566](https://github.com/StarRocks/starrocks/pull/78566) [#73486](https://github.com/StarRocks/starrocks/pull/73486)
- SQL Plan Manager と Plan Advisor 向けのメトリクスを追加。[#71471](https://github.com/StarRocks/starrocks/pull/71471) [#71468](https://github.com/StarRocks/starrocks/pull/71468)

### 関数と SQL 構文 {/* #functions-and-sql-syntax */}

- 以下の関数を追加しました：
  - `ds_theta_accumulate`、`ds_theta_combine`、`ds_theta_intersect_cond_agg`、`ds_theta_estimate`、および関連する Apache DataSketches Theta スケッチ関数。[#76311](https://github.com/StarRocks/starrocks/pull/76311)
  - `min_n` と `max_n`。[#63807](https://github.com/StarRocks/starrocks/pull/63807)
  - `regexp_position`。[#67252](https://github.com/StarRocks/starrocks/pull/67252)
  - `http_request`：SQL から HTTP または HTTPS リクエストを送信します。リクエストはアローリストによって制限され、プライベートネットワークはデフォルトでブロックされます。[#66206](https://github.com/StarRocks/starrocks/pull/66206)
  - `xx_hash32`、`xx_hash64`、`xx_hash3_32`。[#74445](https://github.com/StarRocks/starrocks/pull/74445)
  - `blake3`：BLAKE3 アルゴリズムを使用して文字列を 256 ビットの16進数文字列にハッシュ化します。[#72801](https://github.com/StarRocks/starrocks/pull/72801)
  - `get_json_scalar` と `is_json_scalar`。[#68815](https://github.com/StarRocks/starrocks/pull/68815) [#66050](https://github.com/StarRocks/starrocks/pull/66050)
  - `materialize`。[#71808](https://github.com/StarRocks/starrocks/pull/71808)
- 以下の関数または構文の拡張を提供します：
  - `GROUP BY ALL` をサポートします。[#70274](https://github.com/StarRocks/starrocks/pull/70274)
  - PostgreSQL スタイルの `::` キャスト省略記法をサポートします。[#72330](https://github.com/StarRocks/starrocks/pull/72330)
  - ウィンドウ関数においてオフセット付きの `RANGE` フレームをサポートします。[#73030](https://github.com/StarRocks/starrocks/pull/73030)
  - `GROUP_CONCAT` の糖衣構文として `STRING_AGG` をサポートします。[#64704](https://github.com/StarRocks/starrocks/pull/64704)
  - MySQL 互換の `TRIM([{BOTH | LEADING | TRAILING}] FROM str)` をサポートします。[#73680](https://github.com/StarRocks/starrocks/pull/73680)
  - スカラー関数における名前付きパラメータをサポートします。[#66344](https://github.com/StarRocks/starrocks/pull/66344)
  - `INTERVAL` 値の乗算・除算、およびタイムスタンプ演算における `QUARTER` 単位をサポートします。[#68407](https://github.com/StarRocks/starrocks/pull/68407) [#75941](https://github.com/StarRocks/starrocks/pull/75941)
  - `MATCH` 式を含む `OR` 条件をサポートします。[#68311](https://github.com/StarRocks/starrocks/pull/68311)
  - `ngram_search` 関数における UTF-8 をサポートします。[#67207](https://github.com/StarRocks/starrocks/pull/67207)
  - VARIANT 文字列の数値型・日時型へのキャスト、および VARIANT 配列に対する `UNNEST` をサポートします。[#79096](https://github.com/StarRocks/starrocks/pull/79096) [#79079](https://github.com/StarRocks/starrocks/pull/79079)
  - `SHOW CREATE FUNCTION` をサポートします。[#73519](https://github.com/StarRocks/starrocks/pull/73519)
  - `SHOW WARNINGS` および `SHOW ERRORS` をサポートします。[#75176](https://github.com/StarRocks/starrocks/pull/75176)
  - 厳密な型チェックのための SQL モード `FORBID_INVALID_IMPLICIT_CAST` を追加しました。[#71998](https://github.com/StarRocks/starrocks/pull/71998)
  - セッション変数 `max_array_length` を追加しました。[#77913](https://github.com/StarRocks/starrocks/pull/77913)
  - `CREATE VIEW` のデフォルトの SQL SECURITY を設定するためのセッション変数 `default_view_sql_security` を追加しました。[#75530](https://github.com/StarRocks/starrocks/pull/75530)
  - Trino ダイアレクトでは、`date()` が Trino のセマンティクスに従うため、それに対する述語にパーティションプルーニングが適用されます。[#69365](https://github.com/StarRocks/starrocks/pull/69365)

### マテリアライズドビュー {/* #materialized-views */}

- `EXPLAIN REFRESH` は、最新状態のマテリアライズドビューにリフレッシュプランが存在しない理由を説明します。[#76952](https://github.com/StarRocks/starrocks/pull/76952)
- ベーステーブルに対するバケットのみの `OPTIMIZE` では、関連するマテリアライズドビューが非アクティブ化されなくなりました。[#70786](https://github.com/StarRocks/starrocks/pull/70786)

### 管理と可観測性 {/* #management--observability */}

- `BACKUP` 向けの `ttl` プロパティをサポートし、`DROP SNAPSHOT` ステートメントを追加しました。[#78092](https://github.com/StarRocks/starrocks/pull/78092)
- `RESTORE` の際にスナップショットファイルの整合性を検証します。[#77732](https://github.com/StarRocks/starrocks/pull/77732)
- 安全なインプレース Leader 降格を伴う `ALTER SYSTEM TRANSFER LEADER` をサポートします。[#75592](https://github.com/StarRocks/starrocks/pull/75592)
- リソースグループ向けの `mem_used_pct_limit` プロパティをサポートします。これはグループのメモリ使用量が上限に達した場合、そのグループのキューに入っているクエリの受け入れを停止します。[#77213](https://github.com/StarRocks/starrocks/pull/77213)
- 複数の BE または CN ノードにおける `ADMIN EXECUTE` をサポートします。[#73339](https://github.com/StarRocks/starrocks/pull/73339)
- 各パーティションの最終更新時刻と最終クエリアクセス時刻を記録し、FE 再起動後も永続化します。[#76637](https://github.com/StarRocks/starrocks/pull/76637) [#77341](https://github.com/StarRocks/starrocks/pull/77341)
- カスタムクエリ ID によるクエリプロファイルの取得、および `last_query_id()` のプロファイル分析をサポートします。[#79108](https://github.com/StarRocks/starrocks/pull/79108) [#64557](https://github.com/StarRocks/starrocks/pull/64557)
- FE プロファイルログ記録のレイテンシしきい値を追加し、クエリプロファイルの可読性とサイズを改善しました。[#69396](https://github.com/StarRocks/starrocks/pull/69396) [#65975](https://github.com/StarRocks/starrocks/pull/65975) [#70388](https://github.com/StarRocks/starrocks/pull/70388) [#80089](https://github.com/StarRocks/starrocks/pull/80089)
- `current_queries` においてプランニング段階のクエリを表示します。[#69351](https://github.com/StarRocks/starrocks/pull/69351)
- マルチステートメントリクエストに対して、ステートメントごとに 1 つの監査ログエントリを書き込みます。[#71194](https://github.com/StarRocks/starrocks/pull/71194)
- サイズによる FE 編集ログのローテーション（`edit_log_roll_bytes`）、FE ログローテーションの設定可能化、および FE メタディレクトリの空きディスクしきい値の設定可能化をサポートします。[#75728](https://github.com/StarRocks/starrocks/pull/75728) [#76760](https://github.com/StarRocks/starrocks/pull/76760) [#78231](https://github.com/StarRocks/starrocks/pull/78231)
- ビルド情報、保持されているジャーナル、および統計情報キャッシュのメトリクスを追加しました。[#77359](https://github.com/StarRocks/starrocks/pull/77359) [#78234](https://github.com/StarRocks/starrocks/pull/78234) [#76044](https://github.com/StarRocks/starrocks/pull/76044)
- 外部 Python UDF ワーカーに接続するための UDF ごとの `service_url`、Python UDF ワーカープロセス用のランチャー、および Java UDF 向けの Arrow 入力をサポートします。[#76466](https://github.com/StarRocks/starrocks/pull/76466) [#80091](https://github.com/StarRocks/starrocks/pull/80091) [#75907](https://github.com/StarRocks/starrocks/pull/75907)
- MySQL 圧縮プロトコル（zlib および zstd）をサポートします。[#80180](https://github.com/StarRocks/starrocks/pull/80180)
- FE と BE 向けに Debian（.deb）パッケージを提供します。[#68821](https://github.com/StarRocks/starrocks/pull/68821)
- `/api/_stop_be` エンドポイントを制御するための BE 設定項目 `enable_stop_be_action` を追加しました。[#74336](https://github.com/StarRocks/starrocks/pull/74336)
- FE 設定項目 `label_clean_interval_second` が動的に変更できるようになりました。[#78926](https://github.com/StarRocks/starrocks/pull/78926)

### セキュリティ {/* #security-1 */}

- セキュリティインテグレーションは、検証済みトークンのクレームからユーザーグループを読み取れるようになり、セキュリティインテグレーションのユーザーは HTTP、Arrow Flight SQL、およびロード RPC 経由で認証できるようになりました。[#80942](https://github.com/StarRocks/starrocks/pull/80942) [#80940](https://github.com/StarRocks/starrocks/pull/80940)
- catalog プロパティ `ranger.plugin.hive.catalog_prefix.enabled` を追加しました。これは Ranger Hive の `database` リソースに catalog 名をプレフィックスとして付与します。[#80545](https://github.com/StarRocks/starrocks/pull/80545)
- ビューおよびマテリアライズドビューに対する EXPORT 権限をサポートします。[#79621](https://github.com/StarRocks/starrocks/pull/79621)
- JSON パーサーのネスト深度に上限を設定しました。[#79530](https://github.com/StarRocks/starrocks/pull/79530)
- OpenSSL を 3.5.7 に、krb5 を 1.21.3 に、protobuf-java を 3.25.9 にアップグレードしました。[#77971](https://github.com/StarRocks/starrocks/pull/77971) [#78565](https://github.com/StarRocks/starrocks/pull/78565)
