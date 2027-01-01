---
sidebar_position: 10
displayed_sidebar: docs
description: "FE 設定パラメーター：ログ、サーバー設定、メタデータ管理に関連する設定項目。"
sidebar_label: "ログ、サーバー、およびメタデータ"
products: [oss, enterprise, cloud, anywhere]
---

# FE 設定 - ログ、サーバー、およびメタデータ

import FEConfigMethod from '../../../_assets/commonMarkdown/FE_config_method.mdx'

import AdminSetFrontendNote from '../../../_assets/commonMarkdown/FE_config_note.mdx'

import StaticFEConfigNote from '../../../_assets/commonMarkdown/StaticFE_config_note.mdx'

import EditionSpecificFEItem from '../../../_assets/commonMarkdown/Edition_Specific_FE_Item.mdx'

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
- [ログ](#ログ)
- [サーバー](#サーバー)
- [メタデータとクラスター管理](#メタデータとクラスター管理)

## ログ

### `audit_loader_batch_max_bytes`

- デフォルト：52428800
- タイプ：Long
- 単位：バイト
- 変更可能：Yes
- 説明： 各 FE 上のバッファ済み監査行 JSON のバイト予算で、配列の角括弧とカンマを含む各ロードの UTF-8 JSON リクエスト本文全体にも適用されます。フラッシュ水位はこの値の半分です。デフォルトの予算は 50 MiB、水位は 25 MiB です。水位は送信のトリガーであり、各バッチの固定サイズではありません。時間条件により、より小さいバッチも送信されます。この予算は FE ヒープ全体の上限ではなく、行オブジェクト、バッチ構築、HTTP エンコードには追加メモリが必要です。下流の処理が追いつかずバッファが満杯になると、超過イベントを破棄してカウントし、FE ログにレート制限付きの警告を出力します。過負荷や継続的なロード失敗での無損失は保証せず、FE 停止時の未送信イベントも失われます。再試行では同じバッチと label を再利用し、FE のトランザクション label 保持期間内で、コミット応答の喪失による重複書き込みを防ぎます。SQL テキストはロード前に UTF-8 で最大 1 MiB に切り詰められます。1183738 バイト未満または 536870912 バイト（512 MiB）を超える設定値は、ローダーがそれぞれの境界値にクランプし、レート制限付きの警告を出力します。この処理は設定値自体を書き換えません。`enable_audit_loader` が有効な場合にのみ有効です。
- 導入時期：v4.2

FE の設定と、BE の JSON 制限 [`streaming_load_max_batch_size_mb`](../BE_parameters/query_loading.md#streaming_load_max_batch_size_mb) は独立しています。組み込み監査ローダーは BE の設定を読み取って自動追従せず、FE も BE の実際の制限に対してこのパラメータを検証しません。BE の値 `100` は、JSON リクエスト本文の上限 100 MiB（`104857600` バイト）を表します。

監査ロードを受信し得るすべての BE/CN について、管理者が設定を手動で連携させる必要があります。配列の角括弧とカンマを含む JSON 本文全体が、受信ノードの制限以内に収まる必要があります。FE の実効予算は、これらのノードで最も小さい JSON 制限以下に設定してください。バッチ予算には角括弧とカンマも含まれるため、JSON の追加部分のために別途余裕を確保する必要はありません。メモリ容量に応じて FE の予算を下げるか、BE の制限を上げてください。FE が設定値を受け付けても、BE がロードを受け付けることは保証しません。

キューはシリアライズ済み行のバイト数を計上し、バッチ選択時にのみ JSON の区切り文字を加算します。1 行のリクエストが実効予算を超える場合、その行を破棄してカウントし、レート制限付きの警告を出力します。選択済みバッチは、すべての試行で同じ予算スナップショットを保持します。新しいイベントの受け入れには最新の予算を適用しますが、選択済み、送信中、再試行中のバッチは変更しません。そのバッチの終了後、次のバッチ選択から新しい予算を適用し、収まる行を小さいバッチに分けてロードします。BE の JSON 制限を下げる前に、以前の予算を使うバッチの終了を待ってください。キューの先頭行が単独でも収まらない場合は、各サイクルでその 1 行だけを破棄し、リクエストを送信せず、試行回数も消費しません。次の先頭行には新しい試行回数が与えられますが、以前の失敗したリクエストによるバックオフ時間は維持されます。

報告された BE の設定値は、次のように確認できます。

```sql
SELECT BE_ID, NAME, VALUE
FROM information_schema.be_configs
WHERE NAME = 'streaming_load_max_batch_size_mb';
```

| FE 設定値（バイト） | FE のフラッシュ水位 | BE の JSON 制限 | 設定の関係 |
| --- | --- | --- | --- |
| `52428800`（50 MiB） | 25 MiB | `100`（100 MiB） | デフォルトのリクエスト予算は BE の JSON 制限より小さい値です。 |
| `209715200`（200 MiB） | 100 MiB | `1024`（1024 MiB） | 手動で両者を拡大した例です。FE ヒープ容量も併せて検討してください。 |

BE の制限を 1024 MiB に上げても、FE の予算、水位、FE の最大値 512 MiB は自動変更されません。BE の制限を下げる場合は、FE の設定と既存のバッファデータも確認してください。BE の制限を上げても、監査ローダーのリクエストタイムアウトや再試行ポリシーは変わりません。

### `audit_loader_load_interval_seconds`

- デフォルト：60
- タイプ：Long
- 単位：秒
- 変更可能：Yes
- 説明： 組み込み監査ローダーが時間に基づいて監査イベントをテーブルへ送信する間隔です。バッファが `audit_loader_batch_max_bytes` の半分に達すると、早期にロードできます。ロード成功後もその水位に達している場合、固定の 5 秒待機を追加せずに次のバッチを処理できます。水位未満では、0 を指定すると 5 秒間隔のポーリングを維持します。負の値は 0 として扱われ、1 日を超える値は 1 日にクランプされ、FE ログにレート制限付きの警告が出力されます。値を小さくすると可視化遅延を下げられますが、ロードトランザクションの頻度は上がります。固定されたバッチに対して、初回と最大 2 回の再試行を合わせて合計 3 回まで試行し、失敗後の次の送信まで 5 秒のバックオフを設けます。3 回すべて失敗した場合、その時点でバッチを破棄し、ログに記録して破棄件数に加算します。初回試行の開始から計測すると、3 回とも即座に失敗する場合は約 10 秒、各リクエストが 10 秒の HTTP タイムアウトに達する場合は約 40 秒です。この目安には、初回試行前の待機、シリアライズ、スケジューリングなどの処理時間を含みません。監査テーブルが未準備の場合はロードを見送り、試行回数を消費しません。`enable_audit_loader` が有効な場合にのみ有効です。
- 導入時期：v4.2

Stream Load の `Publish Timeout` 応答は、バッチがコミット済みであるものの、可視性が確認されていないことを意味します。監査ローダーはこのバッチをバッファから取り除き、再試行せず、バッチ全体を破棄として計上せずに、FE ログに結果を記録します。行数統計の欠落、不正な形式、または矛盾によって、コミット済みのバッチを再試行することはありません。コミット済みのバッチについては、信頼できる報告済みのフィルタリング行数のみをフィルタリング数と破棄数に計上し、それ以外の統計は不明として記録します。

同じバッチのすべての試行で、同一の行と一意の label を使用し、その間に到着したイベントは次のバッチを待ちます。`Label Already Exists` は、返された label が一致し、`ExistingJobStatus` が `FINISHED` の場合にのみ、以前のコミットを確認します。`RUNNING`、状態の欠落、label の不一致では成功と判断しません。重複応答の行数は拒否された今回の要求を示すため、元のバッチの統計は不明として扱います。試行を使い切っても確認できない場合、元のバッチのみをローカルバッファから破棄して計上します。破棄ログの `commit_result_unknown=true` は BE が既にコミットした可能性を示すため、行がテーブルに存在しないことを意味しません。

### `audit_log_delete_age`

- デフォルト：30d
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：監査ログファイルの保持期間。デフォルト値 `30d` は、各監査ログファイルが 30 日間保持できることを指定します。StarRocks は各監査ログファイルをチェックし、30 日以上前に生成されたファイルを削除します。
- 導入時期：-

### `audit_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.audit.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `audit_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `audit_log_delete_age` より古い場合、または最新の `audit_log_delete_count` 個に含まれない場合に削除されます。主に `audit_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `audit_log_dir`

- デフォルト：`StarRocksFE.STARROCKS_HOME_DIR` + "/log"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：監査ログファイルを格納するディレクトリ。
- 導入時期：-

### `audit_log_enable_compress`

- デフォルト：false
- タイプ：Boolean
- 単位：N/A
- 変更可能：No
- 説明：true の場合、生成された Log4j2 設定は、ローテーションされた監査ログファイル名 (fe.audit.log.*) に ".gz" 接尾辞を追加し、Log4j2 がロールオーバー時に圧縮された (.gz) アーカイブ監査ログファイルを生成するようにします。この設定は、FE 起動時に Log4jConfig.initLogging で読み込まれ、監査ログの RollingFile アペンダーに適用されます。アクティブな監査ログではなく、ローテーション/アーカイブされたファイルにのみ影響します。値は起動時に初期化されるため、変更を有効にするには FE の再起動が必要です。監査ログのローテーション設定 (`audit_log_dir`、`audit_log_roll_interval`、`audit_roll_maxsize`、`audit_log_roll_num`) とともに使用します。
- 導入時期：3.2.12

### `audit_log_error_message_max_length`

- デフォルト：1024
- タイプ：Int
- 単位：文字
- 変更可能：Yes
- 説明：ステートメントが失敗した場合に監査ログの `ErrorMessage` フィールドへ記録される最大長です。長さは UTF-16 コードユニットで数えるため、絵文字などの基本多言語面外の文字は 2 としてカウントされます。これを超えるエラーメッセージは切り詰められ、末尾に `... /* truncated, audit_log_error_message_max_length=<value> */` が付きます（この接尾辞は上限に含まれません）。`0` に設定するとエラーメッセージは記録されず、監査レコードにこのフィールドは現れません。エラーメッセージはステートメントを失敗させた値やエラー箇所のトークンを含むため、`enable_sql_desensitize_in_log` が `true` の場合、および `enable_audit_sql` が `false` の場合も記録されません。
- 導入時期：v4.1.6

### `audit_log_json_format`

- デフォルト：false
- タイプ：Boolean
- 単位：N/A
- 変更可能：Yes
- 説明：true の場合、FE 監査イベントは、デフォルトのパイプ区切り "key=value" 文字列ではなく、構造化された JSON (Jackson ObjectMapper が注釈付き AuditEvent フィールドの Map をシリアル化) として出力されます。この設定は、AuditLogBuilder が処理するすべての組み込み監査シンクに影響します。接続監査、クエリ監査、大容量クエリ監査 (イベントが条件を満たす場合、大容量クエリしきい値フィールドが JSON に追加されます)、および低速監査出力です。大容量クエリしきい値および "features" フィールドに注釈が付けられたフィールドは特別に扱われます (通常の監査エントリから除外され、該当する場合、大容量クエリまたは機能ログに含まれます)。これを有効にすると、ログコレクターまたは SIEM のログが機械で解析可能になります。ログ形式が変更されるため、従来のパイプ区切り形式を期待する既存のパーサーを更新する必要がある場合があります。
- 導入時期：3.2.7

### `audit_log_modules`

- デフォルト：`slow_query`, query
- タイプ：String[]
- 単位：-
- 変更可能：No
- 説明：StarRocks が監査ログエントリを生成するモジュール。デフォルトでは、StarRocks は `slow_query` モジュールと `query` モジュールの監査ログを生成します。`connection` モジュールは v3.0 以降でサポートされています。モジュール名をコンマ (,) とスペースで区切ります。
- 導入時期：-

### `audit_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.audit.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `audit_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `audit_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`audit_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `audit_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `audit_log_roll_interval`

- デフォルト：DAY
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks が監査ログエントリをローテーションする時間間隔。有効な値: `DAY` と `HOUR`。
  - このパラメーターが `DAY` に設定されている場合、監査ログファイル名に `yyyyMMdd` 形式のサフィックスが追加されます。
  - このパラメーターが `HOUR` に設定されている場合、監査ログファイル名に `yyyyMMddHH` 形式のサフィックスが追加されます。
- 導入時期：-

### `audit_log_roll_num`

- デフォルト：90
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：`audit_log_roll_interval` パラメーターで指定された各保持期間内に保持できる監査ログファイルの最大数。
- 導入時期：-

### `bdbje_log_level`

- デフォルト：INFO
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks で Berkeley DB Java Edition (BDB JE) が使用するロギングレベルを制御します。BDB 環境の初期化中に BDBEnvironment.initConfigs() は、この値を `com.sleepycat.je` パッケージの Java ロガーと BDB JE 環境ファイルロギングレベル (`EnvironmentConfig.FILE_LOGGING_LEVEL`) に適用します。SEVERE、WARNING、INFO、CONFIG、FINE、FINER、FINEST、ALL、OFF などの標準的な java.util.logging.Level 名を受け入れます。ALL に設定すると、すべてのログメッセージが有効になります。詳細度を上げると、ログのボリュームが増加し、ディスク I/O とパフォーマンスに影響を与える可能性があります。この値は BDB 環境が初期化されるときに読み込まれるため、環境の (再) 初期化後にのみ有効になります。
- 導入時期：v3.2.0

### `big_query_log_delete_age`

- デフォルト：7d
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE の大容量クエリログファイル (`fe.big_query.log.*`) が自動削除されるまでの保持期間を制御します。この値は、Log4j の削除ポリシーに IfLastModified age として渡されます。最終更新時刻がこの値よりも古いローテーションされた大容量クエリログは削除されます。`d` (日)、`h` (時間)、`m` (分)、`s` (秒) などの接尾辞をサポートしています。例: `7d` (7 日間)、`10h` (10 時間)、`60m` (60 分)、`120s` (120 秒)。この項目は `big_query_log_roll_interval` および `big_query_log_roll_num` と連携して、どのファイルを保持またはパージするかを決定します。
- 導入時期：v3.2.0

### `big_query_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.big_query.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `big_query_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `big_query_log_delete_age` より古い場合、または最新の `big_query_log_delete_count` 個に含まれない場合に削除されます。主に `big_query_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `big_query_log_dir`

- デフォルト：`Config.STARROCKS_HOME_DIR + "/log"`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE が大容量クエリダンプログ (`fe.big_query.log.*`) を書き込むディレクトリ。Log4j 設定はこのパスを使用して、`fe.big_query.log` とそのローテーションされたファイル用の RollingFile アペンダーを作成します。ローテーションと保持は、`big_query_log_roll_interval` (時刻ベースのサフィックス)、`log_roll_size_mb` (サイズトリガー)、`big_query_log_roll_num` (最大ファイル数)、および `big_query_log_delete_age` (年齢ベースの削除) によって管理されます。大容量クエリレコードは、`big_query_log_cpu_second_threshold`、`big_query_log_scan_rows_threshold`、または `big_query_log_scan_bytes_threshold` などのユーザー定義のしきい値を超えるクエリに対してログに記録されます。このファイルにログを記録するモジュールを制御するには、`big_query_log_modules` を使用します。
- 導入時期：v3.2.0

### `big_query_log_modules`

- デフォルト：`{"query"}`
- タイプ：String[]
- 単位：-
- 変更可能：No
- 説明：モジュールごとの大容量クエリロギングを有効にするモジュール名サフィックスのリスト。一般的な値は論理コンポーネント名です。たとえば、デフォルトの `query` は `big_query.query` を生成します。
- 導入時期：v3.2.0

### `big_query_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.big_query.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `big_query_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `big_query_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`big_query_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `big_query_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `big_query_log_roll_interval`

- デフォルト：`"DAY"`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：`big_query` ログアペンダーのローリングファイル名の日付コンポーネントを構築するために使用される時間間隔を指定します。有効な値 (大文字と小文字を区別しない) は `DAY` (デフォルト) と `HOUR` です。`DAY` は日次パターン (`"%d{yyyyMMdd}"`) を生成し、`HOUR` は時間別パターン (`"%d{yyyyMMddHH}"`) を生成します。この値は、サイズベースのロールオーバー (`big_query_roll_maxsize`) およびインデックスベースのロールオーバー (`big_query_log_roll_num`) と組み合わせて、RollingFile の filePattern を形成します。無効な値は、ログ設定の生成が失敗し (IOException)、ログの初期化または再構成を妨げる可能性があります。`big_query_log_dir`、`big_query_roll_maxsize`、`big_query_log_roll_num`、および `big_query_log_delete_age` とともに使用します。
- 導入時期：v3.2.0

### `big_query_log_roll_num`

- デフォルト：10
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：`big_query_log_roll_interval` ごとに保持するローテーションされた FE 大容量クエリログファイルの最大数。この値は、`fe.big_query.log` の RollingFile アペンダーの DefaultRolloverStrategy `max` 属性にバインドされます。ログが (時間または `log_roll_size_mb` によって) ロールオーバーすると、StarRocks は `big_query_log_roll_num` 個のインデックス付きファイル (filePattern は時刻サフィックスとインデックスを使用) を保持します。この数よりも古いファイルはロールオーバーによって削除される可能性があり、`big_query_log_delete_age` は最終更新時刻によってさらにファイルを削除できます。
- 導入時期：v3.2.0

### `dump_log_delete_age`

- デフォルト：7d
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：ダンプログファイルの保持期間。デフォルト値 `7d` は、各ダンプログファイルが 7 日間保持できることを指定します。StarRocks は各ダンプログファイルをチェックし、7 日以上前に生成されたファイルを削除します。
- 導入時期：-

### `dump_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.dump.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `dump_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `dump_log_delete_age` より古い場合、または最新の `dump_log_delete_count` 個に含まれない場合に削除されます。主に `dump_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `dump_log_dir`

- デフォルト：`StarRocksFE.STARROCKS_HOME_DIR` + "/log"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：ダンプログファイルを格納するディレクトリ。
- 導入時期：-

### `dump_log_modules`

- デフォルト：query
- タイプ：String[]
- 単位：-
- 変更可能：No
- 説明：StarRocks がダンプログエントリを生成するモジュール。デフォルトでは、StarRocks はクエリモジュールのダンプログを生成します。モジュール名をコンマ (,) とスペースで区切ります。
- 導入時期：-

### `dump_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.dump.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `dump_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `dump_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`dump_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `dump_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `dump_log_roll_interval`

- デフォルト：DAY
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks がダンプログエントリをローテーションする時間間隔。有効な値: `DAY` と `HOUR`。
  - このパラメーターが `DAY` に設定されている場合、ダンプログファイル名に `yyyyMMdd` 形式のサフィックスが追加されます。
  - このパラメーターが `HOUR` に設定されている場合、ダンプログファイル名に `yyyyMMddHH` 形式のサフィックスが追加されます。
- 導入時期：-

### `dump_log_roll_num`

- デフォルト：10
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：`dump_log_roll_interval` パラメーターで指定された各保持期間内に保持できるダンプログファイルの最大数。
- 導入時期：-

### `edit_log_write_slow_log_threshold_ms`

- デフォルト：2000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：JournalWriter が低速な編集ログバッチ書き込みを検出してログに記録するために使用するしきい値 (ミリ秒)。バッチコミット後、バッチ期間がこの値を超えると、JournalWriter はバッチサイズ、期間、現在のジャーナルキューサイズを伴う WARN を出力します (約 2 秒に 1 回にレート制限)。この設定は、FE リーダーでの潜在的な I/O またはレプリケーションの遅延に対するロギング/アラートのみを制御します。コミットまたはロールの動作は変更しません (`edit_log_roll_num` およびコミット関連の設定を参照)。このしきい値に関係なく、メトリック更新は引き続き発生します。
- 導入時期：v3.2.3

### `enable_audit_loader`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：組み込み監査ローダーを有効にするかどうか。有効にすると、FE は監査イベント（クエリと接続）をテーブル `starrocks_audit_db__.starrocks_audit_tbl__` に永続化し、SQL で直接監査データを分析できます。監査データベースとテーブルは機能の有効化後に Leader FE が自動的に作成し、日単位でパーティション化して直近 30 個の日次パーティションを保持します。`ALTER TABLE ... SET ("partition_live_number"="N")` で調整でき、システムはこの変更を上書きしません。テーブルを誤って削除した場合は空のテーブルとして自動的に再作成されます。クラスターに外部の動的 AUDIT プラグイン（auditloader プラグインなど）がインストールされている場合、監査データの二重取り込みを避けるため本機能は無効状態を維持し、外部プラグインのアンインストール後に自動的に復帰します。監査テーブルに NOT NULL カラムを追加しないでください。FE が書き込まないカラムは取り込み時に DEFAULT 値ではなく NULL が設定されるため、すべてのバッチが拒否され、数回のリトライの後に破棄されます。当該カラムを削除すれば、FE を再起動せずに取り込みが復旧します。本機能は `fe.audit.log` から独立しており、共存できます。
- 導入時期：v4.2

### `enable_audit_sql`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：この項目が `true` に設定されている場合、FE 監査サブシステムは、ConnectProcessor によって処理されたステートメントの SQL テキストを FE 監査ログ (`fe.audit.log`) に記録します。格納されたステートメントは、他の制御に従います。暗号化されたステートメントは編集され (`AuditEncryptionChecker`)、`enable_sql_desensitize_in_log` が設定されている場合、機密性の高い資格情報は編集または非機密化される可能性があり、ダイジェストレコーディングは `enable_sql_digest` によって制御されます。`false` に設定されている場合、ConnectProcessor は監査イベントのステートメントテキストを "?" に置き換えます。他の監査フィールド (ユーザー、ホスト、期間、ステータス、`qe_slow_log_ms` を介した低速クエリ検出、およびメトリック) は引き続き記録されます。SQL 監査を有効にすると、フォレンジックとトラブルシューティングの可視性が向上しますが、機密性の高い SQL コンテンツが公開され、ログのボリュームと I/O が増加する可能性があります。無効にすると、監査ログでの完全なステートメントの可視性を失う代わりにプライバシーが向上します。
- 導入時期：-

### `enable_print_load_profile_to_log`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`true` に設定すると、ロード profile（Stream Load、Routine Load、Broker Load、Merge Commit など）が `ProfileManager` にプッシュされる際に、INFO レベルで profile ログ (`fe.profile.log`) にも、query profile log と同じ単一行 JSON 形式で出力されます。これにより、`profile_info_reserved_num` の上限によってロード profile が `ProfileManager` から削除された後でも、ログから復元できます。`fe.log` ではなく profile ログを使うのは、その JSON レイアウトの文字列上限が `sys_log_json_max_string_length` よりもはるかに大きい `sys_log_json_profile_max_string_length` であり、大きなロード profile が切り詰められないためです。このファイルのローテーションと保持は `profile_log_*` パラメータで制御されます。クエリタイプが `Load` の profile のみが出力され、クエリ profile には影響しません。ロード profile は実際に収集された場合（例えば `enable_profile` が有効な場合、またはロードが大規模ロード profile のしきい値を超えた場合）にのみ出力されます。
- 導入時期：-

### `enable_profile_log`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：プロファイルロギングを有効にするかどうか。この機能が有効になっている場合、FE はクエリごとのプロファイルログ (ProfileManager によって生成されたシリアル化された `queryDetail` JSON) をプロファイルログシンクに書き込みます。このロギングは `enable_collect_query_detail_info` も有効になっている場合にのみ実行されます。プロファイルログファイルは `profile_log_dir`、`profile_log_roll_num`、`profile_log_roll_interval` によって管理され、`profile_log_delete_age` ( `7d`、`10h`、`60m`、`120s` などの形式をサポート) に従ってローテーション/削除されます。この機能を無効にすると、プロファイルログの書き込みが停止します (ディスク I/O、圧縮 CPU、ストレージ使用量の削減)。
- 導入時期：v3.2.5

### `enable_qe_slow_log`

- デフォルト：true
- タイプ：Boolean
- 単位：N/A
- 変更可能：Yes
- 説明：有効にすると、FE 組み込み監査プラグイン (AuditLogBuilder) は、測定された実行時間 ("Time" フィールド) が `qe_slow_log_ms` で設定されたしきい値を超えるクエリイベントを低速クエリ監査ログ (AuditLog.getSlowAudit) に書き込みます。無効にすると、これらの低速クエリエントリは抑制されます (通常のクエリおよび接続監査ログは影響を受けません)。低速監査エントリは、グローバルな `audit_log_json_format` 設定 (JSON とプレーン文字列) に従います。このフラグを使用して、通常の監査ロギングとは独立して低速クエリ監査ボリュームの生成を制御します。無効にすると、`qe_slow_log_ms` が低い場合やワークロードが多くの長時間実行クエリを生成する場合にログ I/O を削減できます。
- 導入時期：3.2.11

### `enable_sql_desensitize_in_log`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：この項目が `true` に設定されている場合、システムはログ、クエリ詳細レコード、およびクエリプロファイルに書き込まれる前に機密性の高い SQL コンテンツを置き換えるか隠します。この設定を尊重するコードパスには、ConnectProcessor.formatStmt (監査ログ)、StmtExecutor.addRunningQueryDetail (クエリ詳細)、SimpleExecutor.formatSQL (内部エクゼキュータログ)、および StmtExecutor.buildTopLevelProfile / processProfileAsync (プロファイルの `Summary` セクションに格納される `Sql Statement` および `ExplainPlan` info-string) が含まれます。この機能が有効になっている場合、無効な SQL は固定の非機密化メッセージに置き換えられる可能性があり、資格情報 (ユーザー/パスワード) は隠され、SQL フォーマッターはサニタイズされた表現を生成する必要があります (ダイジェスト形式の出力を有効にすることもできます)。セッション変数 `enable_explain_in_profile` によって追加される `ExplainPlan` フィールドについても、本設定により埋め込まれる `EXPLAIN COSTS` テキストのリテラルが強制的にダイジェスト化されるため、プロファイル内で `Sql Statement` が非機密化されているにもかかわらず `ExplainPlan` が元のリテラルを露出してしまうことを防ぎます。これにより、監査/内部ログおよびプロファイルでの機密リテラルや資格情報の漏洩が減少しますが、ログ、クエリ詳細、およびプロファイルに元の完全な SQL テキストが含まれなくなることになります (これは再生やデバッグに影響する可能性があります)。
- 導入時期：-

### `feature_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.features.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `feature_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `feature_log_delete_age` より古い場合、または最新の `feature_log_delete_count` 個に含まれない場合に削除されます。主に `feature_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `feature_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.features.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `feature_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `feature_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`feature_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `feature_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `internal_log_delete_age`

- デフォルト：7d
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE 内部ログファイル (`internal_log_dir` に書き込まれます) の保持期間を指定します。値は期間文字列です。サポートされている接尾辞: `d` (日)、`h` (時間)、`m` (分)、`s` (秒)。例: `7d` (7 日間)、`10h` (10 時間)、`60m` (60 分)、`120s` (120 秒)。この項目は、RollingFile Delete ポリシーで使用される `<IfLastModified age="..."/>` 述語として log4j 設定に代入されます。最終変更時刻がこの期間よりも古いファイルは、ログのロールオーバー中に削除されます。この値を増やすとディスク領域をより早く解放できます。減らすと内部マテリアライズドビューまたは統計ログをより長く保持できます。
- 導入時期：v3.2.4

### `internal_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.internal.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `internal_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `internal_log_delete_age` より古い場合、または最新の `internal_log_delete_count` 個に含まれない場合に削除されます。主に `internal_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `internal_log_dir`

- デフォルト：`Config.STARROCKS_HOME_DIR` + "/log"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE ロギングサブシステムが内部ログ (`fe.internal.log`) を保存するために使用するディレクトリ。この設定は Log4j 設定に代入され、InternalFile アペンダーが内部/マテリアライズドビュー/統計ログを書き込む場所、および `internal.<module>` の下にあるモジュールごとのロガーがファイルを配置する場所を決定します。ディレクトリが存在し、書き込み可能であり、十分なディスク容量があることを確認してください。このディレクトリ内のファイルのログローテーションと保持は、`log_roll_size_mb`、`internal_log_roll_num`、`internal_log_delete_age`、および `internal_log_roll_interval` によって制御されます。`sys_log_to_console` が有効になっている場合、内部ログはこのディレクトリではなくコンソールに書き込まれることがあります。
- 導入時期：v3.2.4

### `internal_log_json_format`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `true` に設定されている場合、内部統計/監査エントリはコンパクトな JSON オブジェクトとして統計監査ロガーに書き込まれます。JSON には、"executeType" (InternalType: QUERY または DML)、"queryId"、"sql"、および "time" (経過ミリ秒) のキーが含まれます。`false` に設定されている場合、同じ情報は単一のフォーマットされたテキスト行 ("statistic execute: ... | QueryId: [...] | SQL: ...") としてログに記録されます。JSON を有効にすると、機械解析とログプロセッサとの統合が向上しますが、生の SQL テキストがログに含まれるため、機密情報が公開され、ログサイズが増加する可能性があります。
- 導入時期：-

### `internal_log_modules`

- デフォルト：`{"base", "statistic"}`
- タイプ：String[]
- 単位：-
- 変更可能：No
- 説明：専用の内部ロギングを受け取るモジュール識別子のリスト。各エントリ X について、Log4j はレベル INFO と additivity="false" の `internal.<X>` という名前のロガーを作成します。これらのロガーは、内部アペンダー ( `fe.internal.log` に書き込まれます) または `sys_log_to_console` が有効になっている場合はコンソールにルーティングされます。必要に応じて短い名前またはパッケージフラグメントを使用します。正確なロガー名は `internal.` + 構成された文字列になります。内部ログファイルのローテーションと保持は、`internal_log_dir`、`internal_log_roll_num`、`internal_log_delete_age`、`internal_log_roll_interval`、および `log_roll_size_mb` に従います。モジュールを追加すると、実行時メッセージが内部ロガーストリームに分離され、デバッグと監査が容易になります。
- 導入時期：v3.2.4

### `internal_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.internal.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `internal_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `internal_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`internal_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `internal_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `internal_log_roll_interval`

- デフォルト：DAY
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE 内部ログアペンダーの時刻ベースのロール間隔を制御します。受け入れられる値 (大文字と小文字を区別しない) は `HOUR` と `DAY` です。`HOUR` は時間別ファイルパターン (`"%d{yyyyMMddHH}"`) を生成し、`DAY` は日別ファイルパターン (`"%d{yyyyMMdd}"`) を生成します。これらは RollingFile TimeBasedTriggeringPolicy によってローテーションされた `fe.internal.log` ファイルに名前を付けるために使用されます。無効な値は、初期化の失敗 (アクティブな Log4j 設定の構築時に IOException がスローされます) を引き起こします。ロール動作は、`internal_log_dir`、`internal_roll_maxsize` (ソースにタイプミス、おそらく `log_roll_size_mb`)、`internal_log_roll_num`、および `internal_log_delete_age` などの関連設定にも依存します。
- 導入時期：v3.2.4

### `internal_log_roll_num`

- デフォルト：90
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：内部アペンダー (`fe.internal.log`) に対して保持するローテーションされた内部 FE ログファイルの最大数。この値は Log4j DefaultRolloverStrategy の `max` 属性として使用されます。ロールオーバーが発生すると、StarRocks は最大で `internal_log_roll_num` 個のアーカイブファイルを保持し、古いファイルを削除します (`internal_log_delete_age` によって管理されます)。値を小さくするとディスク使用量が減りますが、ログ履歴が短くなります。値を大きくすると、より多くの履歴内部ログが保持されます。この項目は、`internal_log_dir`、`internal_log_roll_interval`、および `internal_roll_maxsize` (ソースにタイプミス、おそらく `log_roll_size_mb`) と連携して機能します。
- 導入時期：v3.2.4

### `lock_blocking_call_validation_mode`

- デフォルト：warn
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：FE がメタデータロックを保持したまま、Hive Metastore、JDBC データソース、Iceberg REST catalog、thrift のピアといった外部システムに接続したときの動作。この場合ロックの保持時間はその外部システムのラウンドトリップ時間となり、同じロックを待つすべての処理がその代償を払います。チェックは FE 自身のコードがネットワークリクエストを発行する直前の層に置かれているため、キャッシュヒットはここに到達せず、報告される違反はすべて実際に送信されたリクエストです。有効な値：`off`（チェックしない）、`warn`（違反した呼び出し元のスタックトレース付きでログに記録し、呼び出しはそのまま続行する）、`error`（その呼び出しを拒否する）。認識できない値は `warn` として扱われます。`lock_target_validation_mode` と異なり、このチェックは正常に動作しているクラスターでも違反を報告します。対象となる呼び出し箇所の移行が進行中であるためです。したがって `warn` はそれらをトランスポートごとに集計できるログに変えるためのものであり、`error` はそのログがクリーンになってから初めて適切になります。`warn` モードでは各違反が `LOCK_INVARIANT_VIOLATION` タグと `kind=blocking_call_under_lock` を付けた 1 行として出力されます。ログ量は `lock_invariant_violation_log_interval_ms` で制御します。
- 導入時期：v4.2.0

### `lock_invariant_violation_log_interval_ms`

- デフォルト：10000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：同一の呼び出し箇所から出力されるロック不変条件違反のログ行の最小間隔。スロットリングはグローバルではなく呼び出し箇所ごとに行われるため、違反頻度の高い箇所が他の箇所をログから締め出すことはありません。調査時には `0` に設定すると、すべての違反がログに出力されます。`lock_target_validation_mode`、`lock_blocking_call_validation_mode`、または `lock_snapshot_copy_validation_mode` が `warn` の場合にのみ有効です。
- 導入時期：v4.2.0

### `lock_snapshot_copy_validation_mode`

- デフォルト：warn
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：スレッドがテーブルの読み取りロックまたは書き込みロックも、そのデータベースの読み取りロックまたは書き込みロックも保持せずに、クエリプランニング用にネイティブテーブルまたはマテリアライズドビューをコピーしたときの FE の動作。コピーはテーブルの現在のパーティションおよびインデックスのメタデータを読み取りますが、DDL、INSERT OVERWRITE、メタデータのリプレイは書き込みロックの下でこれらをその場で変更します。そのため、ロックなしのコピーは `ConcurrentModificationException` でステートメントを失敗させたり、一度も全体として公開されていないメタデータに基づいてプランを作成したりする可能性があります。有効な値：`off`（チェックしない）、`warn`（コピーした呼び出し元のスタックトレース付きで違反をログに記録し、コピーはそのまま続行する）、`error`（そのコピーを拒否する）。認識できない値は `warn` として扱われます。`warn` モードでは各違反が `LOCK_INVARIANT_VIOLATION` タグと `kind=snapshot_copy_without_lock` を付けた 1 行として出力されます。ログ量は `lock_invariant_violation_log_interval_ms` で制御します。
- 導入時期：v4.2.0

### `lock_target_validation_mode`

- デフォルト：warn
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：internal catalog が所有していないオブジェクト（external catalog のデータベースや、プレースホルダーのテーブル ID など）に対してメタデータロックが要求されたときの FE の動作。そのような識別子はロックマネージャーが保護できる対象を何も指しておらず、他のロックと決して競合しないか、同種のすべてのロックと競合するかのいずれかになります。有効な値：`off`（チェックしない）、`warn`（スタックトレース付きで違反をログに記録し、処理はそのまま続行する）、`error`（その処理を拒否する）。認識できない値は `warn` として扱われます。この項目は変更可能なため、クラスターはまず `warn` で運用してログがクリーンであることを確認し、再起動なしで `error` に引き締めることができます。`warn` モードでは各違反が `LOCK_INVARIANT_VIOLATION` というタグを付けた 1 行として出力され、違反した呼び出し元のスタックトレースが付きます。ログ量は `lock_invariant_violation_log_interval_ms` で制御します。
- 導入時期：v4.2.0

### `log_cleaner_audit_log_min_retention_days`

- デフォルト：3
- タイプ：Int
- 単位：Days
- 変更可能：Yes
- 説明：監査ログファイルの最小保持日数。これよりも新しい監査ログファイルは、ディスク使用量が高くても削除されません。これにより、監査ログがコンプライアンスとトラブルシューティングの目的で保持されます。
- 導入時期：-

### `log_cleaner_check_interval_second`

- デフォルト：300
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：ディスク使用量をチェックし、ログをクリーンアップする間隔 (秒単位)。クリーナーは、各ログディレクトリのディスク使用量を定期的にチェックし、必要に応じてクリーンアップをトリガーします。デフォルトは 300 秒 (5 分) です。
- 導入時期：-

### `log_cleaner_disk_usage_target`

- デフォルト：60
- タイプ：Int
- 単位：Percentage
- 変更可能：Yes
- 説明：ログクリーンアップ後の目標ディスク使用量 (パーセンテージ)。ディスク使用量がこのしきい値を下回るまでログクリーンアップが続行されます。クリーナーは、目標に達するまで最も古いログファイルを 1 つずつ削除します。
- 導入時期：-

### `log_cleaner_disk_usage_threshold`

- デフォルト：80
- タイプ：Int
- 単位：Percentage
- 変更可能：Yes
- 説明：ログクリーンアップをトリガーするディスク使用量しきい値 (パーセンテージ)。ディスク使用量がこのしきい値を超えると、ログクリーンアップが開始されます。クリーナーは、設定された各ログディレクトリを独立してチェックし、このしきい値を超えるディレクトリを処理します。
- 導入時期：-

### `log_cleaner_disk_util_based_enable`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：ディスク使用量に基づく自動ログクリーンアップを有効にします。有効にすると、ディスク使用量がしきい値を超えたときにログがクリーンアップされます。ログクリーナーは FE ノードのバックグラウンドデーモンとして実行され、ログファイルの蓄積によるディスク領域の枯渇を防ぐのに役立ちます。
- 導入時期：-

### `log_plan_cancelled_by_crash_be`

- デフォルト：true
- タイプ：boolean
- 単位：-
- 変更可能：Yes
- 説明：BE クラッシュまたは RPC 例外によりクエリがキャンセルされた場合に、クエリ実行計画のロギングを有効にするかどうか。この機能が有効になっている場合、BE クラッシュまたは `RpcException` によりクエリがキャンセルされたときに、StarRocks はクエリ実行計画 ( `TExplainLevel.COSTS` レベル) を WARN エントリとしてログに記録します。ログエントリには QueryId、SQL、および COSTS 計画が含まれ、ExecuteExceptionHandler パスでは例外スタックトレースもログに記録されます。ロギングは `enable_collect_query_detail_info` が有効になっている場合はスキップされます (その場合、計画はクエリ詳細に格納されます)。コードパスでは、クエリ詳細が null であることを検証することでチェックが実行されます。ExecuteExceptionHandler では、計画は最初のリトライ (`retryTime == 0`) のみでログに記録されることに注意してください。これを有効にすると、完全な COSTS 計画が大きくなる可能性があるため、ログのボリュームが増加する可能性があります。
- 導入時期：v3.2.0

### `log_register_and_unregister_query_id`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：FE が QeProcessorImpl からのクエリ登録および登録解除メッセージ (例: `"register query id = {}"` および `"deregister query id = {}"`) をログに記録することを許可するかどうか。ログは、クエリに null 以外の ConnectContext があり、コマンドが `COM_STMT_EXECUTE` でないか、セッション変数 `isAuditExecuteStmt()` が true の場合にのみ出力されます。これらのメッセージはすべてのクエリライフサイクルイベントに対して書き込まれるため、この機能を有効にすると、ログのボリュームが大きくなり、高並行環境ではスループットのボトルネックになる可能性があります。デバッグまたは監査のために有効にし、ロギングのオーバーヘッドを減らしてパフォーマンスを向上させるために無効にします。
- 導入時期：v3.3.0, v3.4.0, v3.5.0

### `log_roll_size_mb`

- デフォルト：1024
- タイプ：Int
- 単位：MB
- 変更可能：No
- 説明：システムログファイルまたは監査ログファイルの最大サイズ。
- 導入時期：-

### `plan_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.plan.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `plan_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `plan_log_delete_age` より古い場合、または最新の `plan_log_delete_count` 個に含まれない場合に削除されます。主に `plan_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `plan_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.plan.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `plan_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `plan_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`plan_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `plan_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `proc_profile_file_retained_days`

- デフォルト：1
- タイプ：Int
- 単位：Days
- 変更可能：Yes
- 説明：`sys_log_dir/proc_profile` 以下に生成されたプロセスプロファイリングファイル (CPU およびメモリ) の保持日数。ProcProfileCollector は、現在時刻から `proc_profile_file_retained_days` 日を差し引いて (yyyyMMdd-HHmmss 形式で) カットオフを計算し、タイムスタンプ部分がそのカットオフよりも辞書順で早いプロファイルファイル (`timePart.compareTo(timeToDelete) < 0` の場合) を削除します。ファイル削除は、`proc_profile_file_retained_size_bytes` によって制御されるサイズベースのカットオフも尊重します。プロファイルファイルは `cpu-profile-` と `mem-profile-` というプレフィックスを使用し、収集後に圧縮されます。
- 導入時期：v3.2.12

### `proc_profile_file_retained_size_bytes`

- デフォルト：2L * 1024 * 1024 * 1024 (2147483648)
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：プロファイルディレクトリ下に保持される、収集された CPU およびメモリプロファイルファイル (`cpu-profile-` および `mem-profile-` というプレフィックスを持つファイル) の合計バイト数の最大値。有効なプロファイルファイルの合計が `proc_profile_file_retained_size_bytes` を超えると、コレクターは、残りの合計サイズが `proc_profile_file_retained_size_bytes` 以下になるまで、最も古いプロファイルファイルを削除します。`proc_profile_file_retained_days` よりも古いファイルもサイズに関係なく削除されます。この設定はプロファイルアーカイブのディスク使用量を制御し、`proc_profile_file_retained_days` と相互作用して削除順序と保持を決定します。
- 導入時期：v3.2.12

### `profile_log_delete_age`

- デフォルト：1d
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE プロファイルログファイルが削除対象となるまでの保持期間を制御します。この値は Log4j の `<IfLastModified age="..."/>` ポリシー (`Log4jConfig` 経由) に注入され、`profile_log_roll_interval` や `profile_log_roll_num` などのローテーション設定と組み合わせて適用されます。サポートされる接尾辞: `d` (日)、`h` (時間)、`m` (分)、`s` (秒)。例: `7d` (7 日間)、`10h` (10 時間)、`60m` (60 分)、`120s` (120 秒)。
- 導入時期：v3.2.5

### `profile_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.profile.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `profile_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `profile_log_delete_age` より古い場合、または最新の `profile_log_delete_count` 個に含まれない場合に削除されます。主に `profile_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `profile_log_dir`

- デフォルト：`Config.STARROCKS_HOME_DIR` + "/log"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE プロファイルログが書き込まれるディレクトリ。Log4jConfig はこの値を使用して、プロファイル関連のアペンダーを配置します (このディレクトリの下に `fe.profile.log` のようなファイルを作成します)。これらのファイルのローテーションと保持は、`profile_log_roll_size_mb`、`profile_log_roll_num`、`profile_log_delete_age` によって管理されます。タイムスタンプのサフィックス形式は `profile_log_roll_interval` (DAY または HOUR をサポート) によって制御されます。デフォルトのディレクトリは `STARROCKS_HOME_DIR` の下にあるため、FE プロセスがこのディレクトリへの書き込みおよびローテーション/削除の権限を持っていることを確認してください。
- 導入時期：v3.2.5


### `profile_log_latency_threshold_ms`

- デフォルト：0
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：`fe.profile.log` に書き込むクエリの最小レイテンシ（ミリ秒）。実行時間がこの値以上の場合にのみ profile を記録します。0 に設定するとすべての profile を記録します（しきい値なし）。正の値に設定すると、遅いクエリのみを記録してログ量を削減できます。
- 導入時期：v4.2.0

### `profile_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.profile.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `profile_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `profile_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`profile_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `profile_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `profile_log_roll_interval`

- デフォルト：DAY
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：プロファイルログファイル名の日付部分を生成するために使用される時間粒度を制御します。有効な値 (大文字と小文字を区別しない) は `HOUR` と `DAY` です。`HOUR` は `"%d{yyyyMMddHH}"` (時間ごとの時間バケット) のパターンを生成し、`DAY` は `"%d{yyyyMMdd}"` (日ごとの時間バケット) を生成します。この値は Log4j 設定で `profile_file_pattern` を計算する際に使用され、ロールオーバーファイル名の時間ベースのコンポーネントのみに影響します。サイズベースのロールオーバーは `profile_log_roll_size_mb` によって引き続き制御され、保持は `profile_log_roll_num` / `profile_log_delete_age` によって制御されます。無効な値は、ロギング初期化中に IOException を引き起こします (エラーメッセージ: `"profile_log_roll_interval config error: <value>"` )。高ボリュームプロファイリングの場合は `HOUR` を選択して 1 時間あたりのファイルサイズを制限するか、日次集計の場合は `DAY` を選択します。
- 導入時期：v3.2.5

### `profile_log_roll_num`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：プロファイルロガーの Log4j DefaultRolloverStrategy が保持するローテーションされたプロファイルログファイルの最大数を指定します。この値は、ロギング XML に `${profile_log_roll_num}` として注入されます (例: `<DefaultRolloverStrategy max="${profile_log_roll_num}" fileIndex="min">`)。ローテーションは `profile_log_roll_size_mb` または `profile_log_roll_interval` によってトリガーされます。ローテーションが発生すると、Log4j は最大でこれらのインデックス付きファイルを保持し、古いインデックスファイルは削除対象となります。ディスク上での実際の保持は、`profile_log_delete_age` と `profile_log_dir` の場所にも影響されます。値が小さいとディスク使用量が減りますが、保持される履歴が制限されます。値が大きいと、より多くの履歴プロファイルログが保持されます。
- 導入時期：v3.2.5

### `profile_log_roll_size_mb`

- デフォルト：1024
- タイプ：Int
- 単位：MB
- 変更可能：No
- 説明：FE プロファイルログファイルのサイズベースのロールオーバーをトリガーするサイズしきい値 (メガバイト単位) を設定します。この値は、`ProfileFile` アペンダーの Log4j RollingFile SizeBasedTriggeringPolicy によって使用されます。プロファイルログが `profile_log_roll_size_mb` を超えると、ローテーションされます。ローテーションは、`profile_log_roll_interval` に達したときに時間によっても発生する可能性があります。いずれかの条件がロールオーバーをトリガーします。`profile_log_roll_num` と `profile_log_delete_age` と組み合わせることで、この項目は保持される履歴プロファイルファイルの数と古いファイルの削除時期を制御します。
- 導入時期：v3.2.5

### `qe_slow_log_ms`

- デフォルト：5000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：クエリが遅いクエリかどうかを判断するために使用されるしきい値。クエリの応答時間がこのしきい値を超えると、**fe.audit.log** に遅いクエリとして記録されます。
- 導入時期：-

### `slow_lock_log_l2_info_interval_ms`

- デフォルト：3000L
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- エイリアス：`slow_lock_log_every_ms`（元の名前。後方互換性のため保持されており、両方の名前は同じパラメータを指します）。
- 説明：**L2** 低速ロックログ層（スタックを含まない完全なロック情報 JSON 行）の最小間隔。低速ロックログは 3 つの層に段階的に低下し、コストの高い順に厳しく絞られます：**L1** = 完全情報 + スタック（`slow_lock_log_l1_stack_interval_ms`）、**L2** = 完全情報、スタックなし（本パラメータ）、**L3** = プレーンテキストの簡易情報（`slow_lock_log_l3_brief_interval_ms`）。1 回の低速ロックイベントでは、現在スロットルが許可する最も詳細な層が出力されます。上位層を選ぶと下位層のウィンドウも消費されるため、総ログ量が最も緩い許可層のレートを超えることはありません。スコープは発信層によって異なります：`LockManager.logSlowLockTrace` では**グローバル**（すべての rid に対する一つの静的ゲート）、`QueryableReentrantReadWriteLock` では**per-instance**（各ロックオブジェクト——例えば各 `RoutineLoadJob`——が独自のゲートを持つ）、レガシー `LockUtils` 経路では**per-Database**。`0`（または負の値）に設定すると L2 ゲートが無効になります（常に許可）。長期的な競合中にログ量を減らすには値を大きく、完全情報の診断頻度を上げるには小さく設定します。
- 導入時期：v3.2.0（`slow_lock_log_every_ms` として）。v4.1 で `slow_lock_log_l2_info_interval_ms` に改名。

### `slow_lock_print_stack`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：低速ロック警告で所有スレッド／現在スレッドのスタックトレースをキャプチャするかどうかのマスタースイッチ。`LockManager.logSlowLockTrace`（所有者ごとの `"stack"` フィールド）と `QueryableReentrantReadWriteLock.getLockInfoToJson`（レガシー db ロック経路および `RoutineLoadJob` の per-job ロックで使われる、所有者／最古 reader／現在スレッドの `"stack"` フィールド）の両方に適用されます。有効にするとロックを保持する正確なスレッドスタックを提供してデバッグに役立ち、無効にすると高並列環境におけるスタックトレースのキャプチャとシリアライズによるログ量・CPU／メモリオーバーヘッドを削減できます。有効時、キャプチャ頻度はさらに `slow_lock_log_l1_stack_interval_ms` によってレート制限されます。
- 導入時期：v3.3.16, v3.4.5, v3.5.1

### `slow_lock_log_l1_stack_interval_ms`

- デフォルト：30000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：低速ロックログイベント間でのスタックトレースキャプチャの最小間隔。`slow_lock_print_stack` が `true` の場合のみ適用されます。スコープは層によって異なります：`LockManager.logSlowLockTrace` では**グローバル**（すべての rid に対する一つの静的ゲート）、`QueryableReentrantReadWriteLock.getLockInfoToJson` では**per-instance**（各ロックオブジェクトが独自のゲートを持つ）。スイッチはオンだが前回のキャプチャからこの間隔が経過していない場合、`"stack"` フィールドは LockManager 経路では `"throttled"` マーカーに置き換えられ、QueryableReentrantReadWriteLock 経路では省略されます。warn ログの残り（rid、owners、waiters、queryId、タイミング情報など）は外側のイベントゲート（`slow_lock_log_l2_info_interval_ms`）が許可する限り通常どおり出力されます。`0`（または負の値）に設定するとレート制限が無効になり、すべての低速ロックイベントでスタックをキャプチャする以前の動作に戻ります。`Thread.getStackTrace` は JVM safepoint を発動し、低速ロックイベントが頻発する大規模クラスタではコストが大きくなります — このゲートは診断ログ自体を抑制せずにそのコストを抑えます。
- 導入時期：v4.1

### `slow_lock_max_waiter_count_to_log`

- デフォルト：30
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：単一の低速ロックログイベントでシリアライズされる waiter エントリの最大数。`LockManager.logSlowLockTrace`（`"waiter"` 配列）と `QueryableReentrantReadWriteLock.getLockInfoToJson`（レガシー db ロック経路および `RoutineLoadJob` の per-job ロックで使われる `"queuedReaders"` / `"queuedWriters"` 配列）の両方に適用されます。実際の waiter 数がこの上限を超えると、最初の N 個の waiter のみが個別に列挙され、残りは配列の末尾に追加される単一のトレーラ `{"omitted": "remain M waiters omitted"}` で集約されます。極度の競合シナリオで Gson シリアライゼーションコストとログ行サイズを抑制しつつ、waiter 総数の診断情報を保持します。`0`（または負の値）に設定すると上限を無効化し、すべての waiter をシリアライズします。
- 導入時期：v4.1

### `slow_lock_log_l3_brief_interval_ms`

- デフォルト：1000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：**L3** 低速ロックログ層（より詳細な層 — L1 の `slow_lock_log_l1_stack_interval_ms`、L2 の `slow_lock_log_l2_info_interval_ms` — がスロットルされたときに出力される、単一のプレーンテキスト warn 行。JSON もスタックもなし）の最小間隔。3 層の中で最も緩い層です。簡易情報は**この間隔ごとに最大 1 回**出力されます：L3 ゲートがまだ閉じているウィンドウ内に到着した低速ロックイベントは抑制されます（行なし）。イベントごとに 1 行を保証するものではなく、持続的な競合下での最大の無音時間を 1 簡易情報間隔以内に抑えるだけです。他の 2 つより小さく設定してください：`slow_lock_log_l3_brief_interval_ms < slow_lock_log_l2_info_interval_ms < slow_lock_log_l1_stack_interval_ms`。`0`（または負の値）に設定すると簡易情報は無制限になり、スロットルされたすべてのイベントが行を残します（オーバーヘッドは予測可能ですが、ストーム時には毎秒多数になる可能性があります）。スコープ規則は他の低速ロックスロットルと同じです（`LockManager` はグローバル、`QueryableReentrantReadWriteLock` は per-instance）。
- 導入時期：v4.1

### `slow_lock_threshold_ms`

- デフォルト：3000L
- タイプ：long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：ロック操作または保持されているロックを「遅い」と分類するために使用されるしきい値 (ミリ秒)。ロックの経過待機時間または保持時間がこの値を超えると、StarRocks は (コンテキストに応じて) 診断ログを出力し、スタックトレースまたは待機者/所有者情報を含め、LockManager ではこの遅延後にデッドロック検出を開始します。これは LockUtils (低速ロックロギング)、QueryableReentrantReadWriteLock (低速リーダーのフィルタリング)、LockManager (デッドロック検出遅延と低速ロックトレース)、LockChecker (定期的な低速ロック検出)、およびその他の呼び出し元 (例: DiskAndTabletLoadReBalancer ロギング) によって使用されます。値を下げると感度とロギング/診断のオーバーヘッドが増加します。0 または負の数に設定すると、初期の待機ベースのデッドロック検出遅延動作が無効になります。`slow_lock_log_l2_info_interval_ms`、`slow_lock_print_stack`、および `slow_lock_stack_trace_reserve_levels` と一緒に調整します。
- 導入時期：3.2.0

### `sys_log_delete_age`

- デフォルト：7d
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：システムログファイルの保持期間。デフォルト値 `7d` は、各システムログファイルが 7 日間保持できることを指定します。StarRocks は各システムログファイルをチェックし、7 日以上前に生成されたファイルを削除します。
- 導入時期：-

### `sys_log_delete_count`

- デフォルト：-1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ディスク上に保持される `fe.log` および `fe.warn.log` のロールされたアーカイブ数の上限（ハードキャップ）。Log4j の `Delete` アクションが `IfAccumulatedFileCount` 条件を用いて適用します。`0` 以下の場合はキャップを無効化します（保持は `sys_log_delete_age` のみで制御）。正の値を設定すると、アーカイブは `sys_log_delete_age` より古い場合、または最新の `sys_log_delete_count` 個に含まれない場合に削除されます。主に `sys_log_roll_file_index = nomax` と併用してディスク使用量を制限するために使用します。
- 導入時期：v4.2.0

### `sys_log_dir`

- デフォルト：`StarRocksFE.STARROCKS_HOME_DIR` + "/log"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：システムログファイルを格納するディレクトリ。
- 導入時期：-

### `sys_log_enable_compress`

- デフォルト：false
- タイプ：boolean
- 単位：-
- 変更可能：No
- 説明：この項目が `true` に設定されている場合、システムはローテーションされたシステムログファイル名に ".gz" 接尾辞を追加し、Log4j が gzip 圧縮されたローテーションされた FE システムログ (例: fe.log.*) を生成するようにします。この値は Log4j 設定生成時 (Log4jConfig.initLogging / generateActiveLog4jXmlConfig) に読み取られ、RollingFile の filePattern で使用される `sys_file_postfix` プロパティを制御します。この機能を有効にすると、保持されるログのディスク使用量は減少しますが、ロールオーバー時の CPU と I/O が増加し、ログファイル名が変更されるため、ログを読み取るツールやスクリプトは .gz ファイルを処理できる必要があります。監査ログは圧縮に別の設定 (`audit_log_enable_compress`) を使用することに注意してください。
- 導入時期：v3.2.12

### `sys_log_format`

- デフォルト："plaintext"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE ログに使用される Log4j レイアウトを選択します。有効な値: `"plaintext"` (デフォルト) と `"json"`。値は大文字と小文字を区別しません。`"plaintext"` は、人間が読めるタイムスタンプ、レベル、スレッド、class.method:line、および WARN/ERROR のスタックトレースを持つ PatternLayout を構成します。`"json"` は JsonTemplateLayout を構成し、ログアグリゲーター (ELK、Splunk) に適した構造化 JSON イベント (UTC タイムスタンプ、レベル、スレッド ID/名、ソースファイル/メソッド/行、メッセージ、例外スタックトレース) を出力します。JSON 出力は、`sys_log_json_max_string_length` および `sys_log_json_profile_max_string_length` の最大文字列長に準拠します。
- 導入時期：v3.2.10

### `sys_log_json_max_string_length`

- デフォルト：1048576
- タイプ：Int
- 単位：Bytes
- 変更可能：No
- 説明：JSON 形式のシステムログに使用される JsonTemplateLayout の "maxStringLength" 値を設定します。`sys_log_format` が `"json"` に設定されている場合、文字列値のフィールド (たとえば "message" や文字列化された例外スタックトレース) は、長さがこの制限を超えると切り捨てられます。この値は、生成された Log4j XML ( `Log4jConfig.generateActiveLog4jXmlConfig()` 内) に注入され、デフォルト、警告、監査、ダンプ、および大容量クエリレイアウトに適用されます。プロファイルレイアウトは別の設定 (`sys_log_json_profile_max_string_length`) を使用します。この値を小さくするとログサイズは減りますが、有用な情報が切り捨てられる可能性があります。
- 導入時期：3.2.11

### `sys_log_json_profile_max_string_length`

- デフォルト：104857600 (100 MB)
- タイプ：Int
- 単位：Bytes
- 変更可能：No
- 説明：`sys_log_format` が "json" の場合、プロファイル (および関連機能) ログアペンダーの JsonTemplateLayout の maxStringLength を設定します。JSON 形式のプロファイルログ内の文字列フィールド値は、このバイト長に切り捨てられます。非文字列フィールドは影響を受けません。この項目は Log4jConfig の `JsonTemplateLayout maxStringLength` に適用され、プレーンテキストロギングが使用されている場合は無視されます。必要な完全なメッセージに対して十分な大きさに保ちますが、値が大きいとログサイズと I/O が増加することに注意してください。
- 導入時期：v3.2.11

### `sys_log_level`

- デフォルト：INFO
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：システムログエントリが分類される重大度レベル。有効な値: `DEBUG`、`INFO`、`WARN`、`ERROR`、および `FATAL`。
- 導入時期：-

### `sys_log_roll_file_index`

- デフォルト：min
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Log4j の `DefaultRolloverStrategy` が `fe.log` および `fe.warn.log` に使用するロールオーバーのファイルインデックス戦略。有効な値は `min`、`max`、`nomax` です。`min` の場合、Log4j は最大 `sys_log_roll_num` 個のアーカイブを保持し、ロールオーバーのたびにインデックスをシフトして最新のアーカイブを最小のインデックスに配置します。`max` の場合、Log4j も最大 `sys_log_roll_num` 個のアーカイブを保持しますが、最新のアーカイブを最大のインデックスに配置します。`nomax` の場合、Log4j はインデックスを単調増加させ、既存のアーカイブをリネームしません。`nomax` は Log4j に `max`（`sys_log_roll_num`）の上限を無視させるため、ディスク使用量を制限するには `sys_log_delete_count` を設定してください。無効な値はログ初期化時に IOException を発生させます。
- 導入時期：v4.2.0

### `sys_log_roll_interval`

- デフォルト：DAY
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks がシステムログエントリをローテーションする時間間隔。有効な値: `DAY` と `HOUR`。
  - このパラメーターが `DAY` に設定されている場合、システムログファイル名に `yyyyMMdd` 形式のサフィックスが追加されます。
  - このパラメーターが `HOUR` に設定されている場合、システムログファイル名に `yyyyMMddHH` 形式のサフィックスが追加されます。
- 導入時期：-

### `sys_log_roll_num`

- デフォルト：10
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：`sys_log_roll_interval` パラメーターで指定された各保持期間内に保持できるシステムログファイルの最大数。
- 導入時期：-

### `sys_log_to_console`

- デフォルト：false (unless the environment variable `SYS_LOG_TO_CONSOLE` is set to "1")
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：この項目が `true` に設定されている場合、システムは Log4j を設定して、すべてのログをファイルベースのアペンダーではなくコンソール (ConsoleErr アペンダー) に送信します。この値はアクティブな Log4j XML 設定を生成する際に読み取られ (ルートロガーおよびモジュールごとのロガーアペンダーの選択に影響します)、プロセス起動時に `SYS_LOG_TO_CONSOLE` 環境変数から取得されます。実行時に変更しても効果はありません。この設定は、stdout/stderr ログ収集がログファイルの書き込みよりも優先されるコンテナ化された環境や CI 環境で一般的に使用されます。
- 導入時期：v3.2.0

### `sys_log_verbose_modules`

- デフォルト：Empty string
- タイプ：String[]
- 単位：-
- 変更可能：No
- 説明：`sys_log_level` で指定されたレベルのログに加えて、StarRocks が DEBUG レベルのシステムログを生成するモジュール。このパラメーターが `com.starrocks.catalog` に設定されている場合、StarRocks はカタログモジュールについても DEBUG レベルのシステムログを生成します。モジュール名をコンマ (,) とスペースで区切ります。
- 導入時期：-

### `sys_log_warn_modules`

- デフォルト：{}
- タイプ：String[]
- 単位：-
- 変更可能：No
- 説明：システムが起動時に WARN レベルのロガーとして設定し、警告アペンダー (SysWF) (`fe.warn.log` ファイル) にルーティングするロガー名またはパッケージプレフィックスのリスト。エントリは生成された Log4j 設定 (org.apache.kafka、org.apache.hudi、org.apache.hadoop.io.compress などの組み込み警告モジュールとともに) に挿入され、`<Logger name="... " level="WARN"><AppenderRef ref="SysWF"/></Logger>` のようなロガー要素を生成します。完全修飾パッケージおよびクラスプレフィックス (例: "com.example.lib") は、通常のログへのノイズの多い INFO/DEBUG 出力を抑制し、警告を個別にキャプチャできるようにするために推奨されます。
- 導入時期：v3.2.13

## サーバー

<EditionSpecificFEItem />

### `arrow_flight_max_header_size`

- デフォルト：32768
- タイプ：Int
- 単位：Bytes
- 変更可能：No
- 説明：Arrow Flight SQL サーバーが受け付けるリクエストヘッダーの合計サイズの上限（バイト）。1 つの gRPC リクエストのすべてのヘッダーを合計して数えます。Arrow Flight SQL セッションの最初のリクエストはクライアントの認証情報をヘッダーで運び、ユーザーの所属グループを列挙した JWT はグループ数に応じて大きくなります。Microsoft Entra ID が 1 つのトークンに入れるグループ ID は最大 200 個で、約 10 KB になります。gRPC のデフォルトの 8 KB では認証が始まる前にこのようなリクエストが拒否されるため、デフォルト値は `http_max_header_size` に合わせています。クライアントがより大きなトークンを送る場合は値を大きくしてください。変更後は FE の再起動が必要です。
- 導入時期：v4.2

### `arrow_flight_ssl_enable`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：FE の Arrow Flight SQL サーバーが TLS（`grpc+tls://`）で提供されるかどうか。FE が Arrow Flight SQL のリクエストを他の FE に転送するときも TLS を使用します。`arrow_flight_ssl_cert_file` と `arrow_flight_ssl_key_file` が必要です。これらが存在しない、読み取れない、秘密鍵が証明書と一致しない、または証明書の有効期限が切れているかまだ有効でない場合、FE は起動しません。BE の Arrow Flight サーバーへの接続は対象外で、平文のままです。クラスターのすべての FE で同じ設定を使用する必要があります。変更後は FE の再起動が必要です。
- 導入時期：-

### `arrow_flight_ssl_cert_file`

- デフォルト：空文字列
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：Arrow Flight SQL サーバーの証明書（チェーン）を含む PEM ファイル。他の FE、およびクエリ結果を取得するクライアントは、FE が公開しているホスト（通常は IP アドレス）で接続するため、証明書はそのホストに対して有効である必要があります。変更後は FE の再起動が必要です。
- 導入時期：-

### `arrow_flight_ssl_key_file`

- デフォルト：空文字列
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：`arrow_flight_ssl_cert_file` の秘密鍵を含む PEM ファイル。暗号化されておらず、PKCS#8（`-----BEGIN PRIVATE KEY-----`）または PKCS#1（`-----BEGIN RSA PRIVATE KEY-----`）形式である必要があります。変更後は FE の再起動が必要です。
- 導入時期：-

### `arrow_flight_ssl_ca_cert_file`

- デフォルト：空文字列
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：信頼する CA 証明書を含む PEM ファイル。FE は、接続先の他の FE を検証するためにこれらを使用します。`arrow_flight_ssl_require_client_auth` が `true` の場合、サーバーはクライアント証明書の検証にも使用します。空の場合は、他の FE の検証に JVM のデフォルトのトラストストアが使用されます。ファイルに PEM 証明書が含まれていない場合、FE は起動しません。変更後は FE の再起動が必要です。
- 導入時期：-

### `arrow_flight_ssl_require_client_auth`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：クライアントに、`arrow_flight_ssl_ca_cert_file` 内のいずれかの CA によって署名された証明書の提示を要求するかどうか（相互 TLS）。FE は他の FE に接続するとき、`arrow_flight_ssl_cert_file` を自身のクライアント証明書として提示するため、その証明書はクライアント認証にも有効である必要があります。変更後は FE の再起動が必要です。
- 導入時期：-

### `brpc_idle_wait_max_time`

- デフォルト：10000
- タイプ：Int
- 単位：ms
- 変更可能：No
- 説明：bRPC クライアントがアイドル状態で待機する最大時間。
- 導入時期：-

### `brpc_inner_reuse_pool`

- デフォルト：true
- タイプ：boolean
- 単位：-
- 変更可能：No
- 説明：下層の BRPC クライアントが接続/チャネルに内部共有再利用プールを使用するかどうかを制御します。StarRocks は BrpcProxy で RpcClientOptions を構築するときに `brpc_inner_reuse_pool` を読み取ります ( `rpcOptions.setInnerResuePool(...)` 経由)。有効な場合 (true)、RPC クライアントは内部プールを再利用して、呼び出しごとの接続作成を減らし、FE-to-BE / LakeService RPC の接続チャーン、メモリ、ファイルディスクリプタの使用量を削減します。無効な場合 (false)、クライアントはより多くの分離されたプールを作成する可能性があります (リソース使用量が増える代わりに並行性分離を向上させます)。この値を変更するには、プロセスを再起動して有効にする必要があります。
- 導入時期：v3.3.11, v3.4.1, v3.5.0

### `brpc_min_evictable_idle_time_ms`

- デフォルト：120000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：No
- 説明：アイドル状態の BRPC 接続が、接続プールで立ち退きの対象になるまでに残っている必要のある時間 (ミリ秒単位)。`BrpcProxy` が使用する RpcClientOptions に適用されます (RpcClientOptions.setMinEvictableIdleTime 経由)。この値を上げるとアイドル接続を長く保持でき (再接続のチャーンを減らす)、下げると未使用のソケットをより速く解放できます (リソース使用量を減らす)。接続の再利用、プールの成長、立ち退きの動作のバランスを取るために、`brpc_connection_pool_size` および `brpc_idle_wait_max_time` とともに調整します。
- 導入時期：v3.3.11, v3.4.1, v3.5.0

### `brpc_reuse_addr`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：true の場合、StarRocks は、brpc RpcClient によって作成されたクライアントソケットにローカルアドレスの再利用を許可するソケットオプションを設定します (RpcClientOptions.setReuseAddress 経由)。これを有効にすると、バインドの失敗が減り、ソケットが閉じられた後にローカルポートの再バインドが高速化され、高レートの接続チャーンや迅速な再起動に役立ちます。false の場合、アドレス/ポートの再利用は無効になり、意図しないポート共有の可能性を減らすことができますが、一時的なバインドエラーが増加する可能性があります。このオプションは、`brpc_connection_pool_size` および `brpc_short_connection` によって設定される接続動作と相互作用します。これは、クライアントソケットを再バインドして再利用できる速度に影響するためです。
- 導入時期：v3.3.11, v3.4.1, v3.5.0

### `cluster_name`

- デフォルト：StarRocks Cluster
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE が属する StarRocks クラスターの名前。クラスター名は Web ページの `Title` に表示されます。
- 導入時期：-

### `dns_cache_ttl_seconds`

- デフォルト：60
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：成功した DNS ルックアップの DNS キャッシュ TTL (Time-To-Live) (秒単位)。これにより、JVM が成功した DNS ルックアップをキャッシュする期間を制御する Java セキュリティプロパティ `networkaddress.cache.ttl` が設定されます。システムが常に情報をキャッシュできるようにするにはこの項目を `-1` に設定し、キャッシュを無効にするには `0` に設定します。これは、Kubernetes デプロイメントや動的 DNS が使用されている場合など、IP アドレスが頻繁に変更される環境で特に役立ちます。さらに FE は、各 BE ノードおよび CN ノードのホスト名について最後に解決した IP アドレスを保持し、リクエストは DNS の応答を待たずにそのアドレスを使用します。保持しているアドレスがこの TTL を過ぎると、FE はバックグラウンドでホスト名を再解決し、解決に失敗した場合は最後に解決できたアドレスを引き続き使用します。`-1` の場合、各ホスト名は一度だけ解決されるため、ノードの IP アドレスが変わっても、FE は再起動するまで古いアドレスを使い続けます。`0` の場合、ホスト名を使用するたびに DNS の応答を待ちます。DNS サーバーの応答が遅い、または到達できない場合はロードとクエリが遅延し、テーブルロックを保持したまま DNS を待つロードは、DDL や Compaction など、そのテーブルに対する他の操作もブロックします。1 回の DNS ルックアップの最大待ち時間は、この項目ではなく OS の DNS リゾルバーによって決まります。Linux では、リゾルバーオプション `timeout`（デフォルト 5 秒）に `attempts`（デフォルト 2 回）を掛けた時間で、`/etc/resolv.conf` に複数のネームサーバーが設定されている場合や、ホスト名に複数の `search` ドメインを付けて問い合わせる場合は、さらに長くなります。この時間を短くするには、FE ホストの `/etc/resolv.conf` でこれらのオプションを小さくします。FE プロセスだけに適用する場合は、**fe.conf** に `RES_OPTIONS="timeout:1 attempts:2"` のような行を追加します。FE の起動スクリプトは、この行を環境変数として FE プロセスに渡します。なお、タイムアウトを短くすると、DNS サーバーの応答が遅い場合に、本来は成功するルックアップも失敗するようになります。
- 導入時期：v3.5.11, v4.0.4

### `enable_http_async_handler`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：システムが HTTP リクエストを非同期で処理することを許可するかどうか。この機能が有効になっている場合、Netty ワーカー スレッドによって受信された HTTP リクエストは、HTTP サーバーのブロックを避けるために、サービスロジック処理のために別のスレッドプールに送信されます。無効になっている場合、Netty ワーカーがサービスロジックを処理します。
- 導入時期：4.0.0

### `enable_http_validate_headers`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：Netty の HttpServerCodec が厳密な HTTP ヘッダー検証を実行するかどうかを制御します。この値は、HttpServer の HTTP パイプラインが初期化されるときに HttpServerCodec に渡されます (UseLocations を参照)。新しい Netty バージョンではより厳密なヘッダー規則が適用されるため (https://github.com/netty/netty/pull/12760)、下位互換性のためにデフォルトは false です。RFC 準拠のヘッダーチェックを強制するには true に設定します。そうすると、レガシークライアントやプロキシからの不正な形式の要求や非準拠の要求が拒否される可能性があります。変更を有効にするには HTTP サーバーの再起動が必要です。
- 導入時期：v3.3.0, v3.4.0, v3.5.0

### `enable_https`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：FE ノードで HTTP サーバーと HTTPS サーバーを同時に有効にするかどうか。
- 導入時期：v4.0

### `frontend_address`

- デフォルト：0.0.0.0
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE ノードの IP アドレス。
- 導入時期：-

### `http_async_threads_num`

- デフォルト：4096
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：非同期 HTTP リクエスト処理用のスレッドプールのサイズ。エイリアスは `max_http_sql_service_task_threads_num` です。
- 導入時期：4.0.0

### `http_backlog_num`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの HTTP サーバーが保持するバックログキューの長さ。
- 導入時期：-

### `http_max_chunk_size`

- デフォルト：8192
- タイプ：Int
- 単位：Bytes
- 変更可能：No
- 説明：FE HTTP サーバーの Netty の HttpServerCodec によって処理される単一の HTTP チャンクの最大許容サイズ (バイト単位) を設定します。これは HttpServerCodec に 3 番目の引数として渡され、チャンク転送またはストリーミング要求/応答中のチャンクの長さを制限します。受信チャンクがこの値を超えると、Netty はフレームが大きすぎるエラー (TooLongFrameException など) を発生させ、要求が拒否される可能性があります。正当な大規模チャンクアップロードの場合はこれを増やし、メモリ圧力を減らしたり、DoS 攻撃の攻撃対象領域を減らしたりするために小さく保ちます。この設定は、`http_max_initial_line_length`、`http_max_header_size`、および `enable_http_validate_headers` とともに使用されます。
- 導入時期：v3.2.0

### `http_max_header_size`

- デフォルト：32768
- タイプ：Int
- 単位：Bytes
- 変更可能：No
- 説明：Netty の `HttpServerCodec` によって解析される HTTP 要求ヘッダーブロックの最大許容サイズ (バイト単位)。StarRocks はこの値を `HttpServerCodec` に渡します ( `Config.http_max_header_size` 経由)。受信要求のヘッダー (名前と値の組み合わせ) がこの制限を超えると、コーデックは要求を拒否し (デコーダー例外)、接続/要求は失敗します。クライアントが非常に大きなヘッダー (大きな Cookie または多くのカスタムヘッダー) を正当に送信する場合にのみ増やしてください。値が大きいほど、接続ごとのメモリ使用量が増加します。`http_max_initial_line_length` および `http_max_chunk_size` と合わせて調整してください。変更には FE の再起動が必要です。
- 導入時期：v3.2.0

### `http_max_initial_line_length`

- デフォルト：4096
- タイプ：Int
- 単位：Bytes
- 変更可能：No
- 説明：HttpServer で使用される Netty `HttpServerCodec` が受け入れる HTTP 初期リクエスト行 (メソッド + リクエストターゲット + HTTP バージョン) の最大許容長 (バイト単位) を設定します。この値は Netty のデコーダーに渡され、この長さよりも長い初期行を持つリクエストは拒否されます (TooLongFrameException)。非常に長いリクエスト URI をサポートする必要がある場合にのみ、これを増やしてください。値が大きいほどメモリ使用量が増加し、不正な形式の/リクエスト乱用のリスクが高まる可能性があります。`http_max_header_size` および `http_max_chunk_size` と合わせて調整してください。
- 導入時期：v3.2.0

### `http_port`

- デフォルト：8030
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの HTTP サーバーがリッスンするポート。
- 導入時期：-

### `enable_http_auth`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 導入時期：v4.1.3
- 説明：true の場合、ほとんどの外部 FE HTTP エンドポイントで HTTP Basic 認証が必要になります。資格情報は `AuthenticationHandler.authenticate()` を介してユーザーストアと照合されるため、LDAP / security integration による認証も MySQL プロトコルと同様に HTTP 経路で機能します。次のエンドポイントは常に除外されます：
  - 公開プローブ / 可観測性：`/api/bootstrap`、`/api/oauth2`。
  - ハンドラ内で IP ホワイトリストまたはトークンで認証する FE 間 / コントロールプレーン経路：`/image`、`/check`、`/journal_id`、`/info`、`/role`、`/static`、`/api/get_small_file`。

  `/dump`、`/dump_starmgr`、`/service_id` は除外されません：この設定にかかわらず、認証済みの管理者のみがアクセスできます。認証には HTTP Basic 認証、または FE Web コンソールへのログインで取得したセッション Cookie を使用できます。次のいずれかを満たすユーザーが管理者として扱われます：ログイン時に有効なロールを通じて SYSTEM レベルの `NODE` 権限を持つ（例：組み込みロール `cluster_admin` をユーザーのデフォルトロールに設定する。`activate_all_roles_on_login` が `true` の場合は付与されている任意のロールが対象）；`root` ユーザーである、または `root` ロールを持つ；`db_admin` ロールと `user_admin` ロールの両方を持つ。

  `/api/_meta_replay_state` も除外されません：この設定にかかわらず、`root` ユーザー、`root` ロールを持つユーザー、または `db_admin` ロールと `user_admin` ロールの両方を持つユーザーによる HTTP Basic 認証が必要です。`NODE` 権限だけではアクセスできません。

  この設定で制御されるその他の特権エンドポイント（`/dump`、`/dump_starmgr`、`/service_id`、`/api/_meta_replay_state` は対象外）では追加でセッション内に**有効化された** SYSTEM レベル RBAC 権限（`OPERATE` / `NODE`）が必要です。付与済みでデフォルトに設定されていないロールを使う場合は `SET DEFAULT ROLE <roles> TO <user>;` を実行するか、グローバル変数 `activate_all_roles_on_login=true` を設定してログイン時に有効化してください。LDAP / security integration のグループ → ロールマッピングは自動的に有効化されます。

### `enable_rest_bearer_authentication`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：MySQL 以外のチャネル（HTTP、Arrow Flight、BE 直結の Stream Load）における Bearer トークン認証のマスタースイッチ。`false` に設定すると、これらのチャネルは `Authorization: Bearer ...` を含むリクエストをすべて HTTP 401 で拒否し、「トークン認証は MySQL プロトコルのみ」という以前の動作に戻ります。Basic 認証と既存の Arrow Flight UUID セッショントークンは影響を受けません。MySQL プロトコルの認証がこのスイッチで制限されることはありません。
- 導入時期：v4.2

### `authentication_chain_accept_jwt_as_password`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：セキュリティインテグレーションのユーザーが、MySQL ログインのパスワード（`mysql_clear_password` プラグイン）として JWT を渡せるようにするかどうか。`true` に設定すると、そのパスワードが JWT の形をしている場合、StarRocks はまずそれをトークンとして `authentication_chain` 上の JWT および OAuth 2.0 セキュリティインテグレーションに渡し、どれも受け入れなかった場合にのみパスワードとして LDAP セキュリティインテグレーションに渡します。これにより、`authentication_openid_connect_client` プラグインを持たない MySQL クライアントでも、LDAP セキュリティインテグレーションと `authentication_chain` を共有する JWT セキュリティインテグレーションでログインできます。`false` の場合、そのようなパスワードはそのまま LDAP セキュリティインテグレーションに渡されます。この設定項目は MySQL プロトコルにのみ適用されます。HTTP と Arrow Flight はトークンを `Bearer` で運ぶため、`Basic` のパスワードがトークンとして扱われることはありません。たまたまトークンの形をしたパスワードは、パスワードの経路に入る前にトークン検証が 1 回拒否されるだけのコストがかかります。認証メトリクスにはそのログインの最終結果だけが計上されます。
- 導入時期：v4.2.1

:::product oss enterprise anywhere
### `initial_root_password_mode`

- デフォルト：empty
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：`root` ユーザーがネイティブ認証を使用していてパスワードを持たない場合に、FE がそのパスワードを設定する方法。Leader FE は接続を受け付ける前にこの設定を適用し、既存のパスワードを置き換えることはありません。すべての FE に同じ値を設定してください。手順については、[root の初期パスワードの設定](../../user_privs/authentication/native_authentication.md#root-の初期パスワードの設定) を参照してください。有効な値：
  - `empty`：FE はパスワードを設定しません。
  - `generate`：FE はランダムなパスワードを生成し、`meta_dir` 内のファイル `initial_root_password` に書き込みます。
  - `hash`：FE は `initial_root_password_hash_file` または `initial_root_password_hash` で指定されたパスワードハッシュを使用します。
- 導入時期：-

### `initial_root_password_hash_file`

- デフォルト：空文字列
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：`root` の初期パスワードのハッシュを保存したファイルのパス。ハッシュの形式は `password()` 関数の戻り値と同じです。`initial_root_password_mode` が `hash` の場合にのみ有効です。この項目と `initial_root_password_hash` は、どちらか一方のみを設定してください。
- 導入時期：-

### `initial_root_password_hash`

- デフォルト：空文字列
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：`root` の初期パスワードのハッシュ。形式は `password()` 関数の戻り値と同じです。`initial_root_password_mode` が `hash` の場合にのみ有効です。この項目と `initial_root_password_hash_file` は、どちらか一方のみを設定してください。`ADMIN SHOW FRONTEND CONFIG` ではこの値がマスクされます。
- 導入時期：-

:::

### `http_web_page_display_hardware`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：true の場合、HTTP インデックスページ (/index) に oshi ライブラリ (CPU、メモリ、プロセス、ディスク、ファイルシステム、ネットワークなど) を介して入力されたハードウェア情報セクションが含まれます。oshi は、システムユーティリティを呼び出したり、間接的にシステムファイルを読み取ったりする場合があります (たとえば、`getent passwd` などのコマンドを実行する可能性があります)。これにより、機密性の高いシステムデータが表面化する可能性があります。より厳格なセキュリティが必要な場合、またはホストでこれらの間接コマンドの実行を回避したい場合は、この設定を false にして、Web UI でのハードウェア詳細の収集と表示を無効にします。
- 導入時期：v3.2.0

### `http_worker_threads_num`

- デフォルト：0
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：HTTP リクエストを処理する HTTP サーバーのワーカー スレッドの数。負の値または 0 の場合、スレッド数は CPU コア数の 2 倍になります。
- 導入時期：v2.5.18, v3.0.10, v3.1.7, v3.2.2

### `https_port`

- デフォルト：8443
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの HTTPS サーバーがリッスンするポート。
- 導入時期：v4.0

### `ssl_keystore_type`

- デフォルト：`""`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE SSL および HTTPS で使用するキーストアタイプ。この値が空の場合、StarRocks は JVM デフォルトのキーストアタイプ、JKS、PKCS12 を自動的に試行します。BCFKS などの他のキーストア形式を使用する場合は、この値を明示的に設定します。
- 導入時期：-

### `ssl_keystore_provider`

- デフォルト：`""`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：SSL キーストアのロードに使用するセキュリティ provider。空のままにすると、JVM が選択した provider を使用します。設定したキーストアタイプを `BCFIPS` などの特定 provider でロードする必要がある場合に設定します。
- 導入時期：-

### `ssl_truststore_type`

- デフォルト：`""`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：MySQL SSL で使用するトラストストアタイプ。この値が空の場合、StarRocks は JVM デフォルトのキーストアタイプ、JKS、PKCS12 を自動的に試行します。BCFKS などの他のトラストストア形式を使用する場合は、この値を明示的に設定します。
- 導入時期：-

### `ssl_truststore_provider`

- デフォルト：`""`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：MySQL SSL トラストストアのロードに使用するセキュリティ provider。空のままにすると、JVM が選択した provider を使用します。設定したトラストストアタイプを `BCFIPS` などの特定 provider でロードする必要がある場合に設定します。
- 導入時期：-

### `ssl_security_provider_class`

- デフォルト：`""`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：StarRocks が SSL キーストアまたはトラストストアをロードする前に登録するセキュリティ provider クラス。必要な provider が JVM によってすでに登録されている場合は空のままにします。
- 導入時期：-

### `ssl_security_provider_name`

- デフォルト：`""`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：期待されるセキュリティ provider 名。この値が設定され、同じ名前の provider がすでに存在する場合、StarRocks はそれを再利用します。StarRocks が `ssl_security_provider_class` を登録する場合、登録された provider 名はこの値と一致する必要があります。
- 導入時期：-

### `ssl_security_provider_path`

- デフォルト：`""`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：セキュリティ provider JAR のパス。複数のパスはシステムのパス区切り文字で区切ることができます。provider クラスがすでに FE classpath で利用可能な場合は空のままにします。
- 導入時期：-

### `max_mysql_service_task_threads_num`

- デフォルト：4096
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの MySQL サーバーがタスクを処理するために実行できる最大スレッド数。
- 導入時期：-

### `max_task_runs_threads_num`

- デフォルト：512
- タイプ：Int
- 単位：Threads
- 変更可能：No
- 説明：タスク実行エグゼキュータースレッドプールの最大スレッド数を制御します。この値は同時タスク実行の上限であり、増やすと並行性が高まりますが、CPU、メモリ、ネットワーク使用量も増加し、減らすとタスク実行のバックログと待ち時間が長くなる可能性があります。この値は、予想される同時スケジュールジョブと利用可能なシステムリソースに応じて調整してください。
- 導入時期：v3.2.0

### `memory_tracker_enable`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：FE のメモリトラッカーを有効にするかどうかを指定します。有効にすると、FE は各モジュールのオブジェクト数を定期的に集計し、オブジェクト数と JVM のメモリ使用量をログに記録します。オブジェクト数は `starrocks_fe_object_count` として、キャッシュされたメモリ使用量の推定値は `starrocks_fe_memory_usage` として出力できます。
- 導入時期：v3.2.4

### `memory_tracker_interval_seconds`

- デフォルト：60
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：`memory_tracker_enable` が `true` の場合に、FE のメモリトラッカーがオブジェクト数を集計し、JVM のメモリ使用量をログに記録する間隔（秒）です。この設定は各モジュールのメモリ使用量の推定頻度には影響しません。
- 導入時期：v3.2.4

### `mysql_nio_backlog_num`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの MySQL サーバーが保持するバックログキューの長さ。
- 導入時期：-

### `mysql_send_packet_timeout_ms`

- デフォルト：60000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：MySQL プロトコルチャネルにおけるパケット単位の書き込みタイムアウト。結果行を送信する際、低速クライアントの TCP 受信バッファが空くまで FE ワーカーが待つ時間を制限します。これを設けないと、ワーカーが `Selector.select()` で無期限にブロックし、クエリが `KILL QUERY` で終了できなくなります。`0` に設定するとタイムアウトを無効化します（従来の無期限待機の動作）。
- 導入時期：v4.1

### `mysql_server_version`

- デフォルト：8.0.33
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：クライアントに返される MySQL サーバーバージョン。このパラメーターを変更すると、以下の状況でバージョン情報に影響します。
  1. `select version();`
  2. ハンドシェイクパケットバージョン
  3. グローバル変数 `version` の値 (`show variables like 'version';`)
- 導入時期：-

### `mysql_service_compression_enabled`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：FE が接続ハンドシェイクで MySQL 圧縮プロトコル (zlib および zstd) を提供するかどうか。圧縮を要求したクライアントのみが圧縮された通信を使用します (例: `mysql --compression-algorithms=zstd` や JDBC `useCompression=true`)。その他のクライアントには影響しません。`false` に設定すると、FE は圧縮を提供しなくなります。変更は新しい接続にのみ適用されます。
- 導入時期：v4.2.0

### `mysql_service_io_threads_num`

- デフォルト：4
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの MySQL サーバーが I/O イベントを処理するために実行できる最大スレッド数。
- 導入時期：-

### `mysql_service_kill_after_disconnect`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：MySQL TCP 接続が閉じられたと検出された場合 (読み取りで EOF) のサーバーによるセッションの処理方法を制御します。`true` に設定されている場合、サーバーはその接続で実行中のクエリを直ちに停止し、即座にクリーンアップを実行します。`false` の場合、サーバーは切断時に実行中のクエリを停止せず、保留中の要求タスクがない場合にのみクリーンアップを実行し、クライアントが切断された後も長時間実行中のクエリを続行できるようにします。注: TCP キープアライブを示唆する簡単なコメントにもかかわらず、このパラメーターは特に切断後の停止動作を管理し、孤立したクエリを終了させるか (信頼性の低い/負荷分散されたクライアントの背後で推奨)、完了させるかを希望するかどうかに応じて設定する必要があります。
- 導入時期：-

### `mysql_service_nio_enable_keep_alive`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：MySQL 接続で TCP Keep-Alive を有効にします。ロードバランサーの背後にある長時間アイドル状態の接続に役立ちます。
- 導入時期：-

### `net_use_ipv6_when_priority_networks_empty`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：`priority_networks` が指定されていない場合に IPv6 アドレスを優先的に使用するかどうかを制御するブール値。`true` は、ノードをホストするサーバーに IPv4 と IPv6 アドレスの両方があり、`priority_networks` が指定されていない場合に、システムが IPv6 アドレスを優先的に使用することを許可することを示します。
- 導入時期：v3.3.0

### `priority_networks`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：複数の IP アドレスを持つサーバーの選択戦略を宣言します。このパラメーターで指定されたリストと一致する IP アドレスは最大 1 つである必要があることに注意してください。このパラメーターの値は、CIDR 表記でセミコロン (;) で区切られたエントリ (例: 10.10.10.0/24) で構成されるリストです。このリストのエントリに一致する IP アドレスがない場合、サーバーの使用可能な IP アドレスがランダムに選択されます。v3.3.0 から、StarRocks は IPv6 に基づくデプロイメントをサポートしています。サーバーに IPv4 と IPv6 アドレスの両方があり、このパラメーターが指定されていない場合、システムはデフォルトで IPv4 アドレスを使用します。`net_use_ipv6_when_priority_networks_empty` を `true` に設定することで、この動作を変更できます。
- 導入時期：-

### `proc_profile_cpu_enable`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `true` に設定されている場合、バックグラウンドの `ProcProfileCollector` は `AsyncProfiler` を使用して CPU プロファイルを収集し、HTML レポートを `sys_log_dir/proc_profile` に書き込みます。各収集実行では、`proc_profile_collect_time_s` で設定された期間 CPU スタックを記録し、Java スタック深度に `proc_profile_jstack_depth` を使用します。生成されたプロファイルは圧縮され、古いファイルは `proc_profile_file_retained_days` および `proc_profile_file_retained_size_bytes` に従ってパージされます。`AsyncProfiler` にはネイティブライブラリ (`libasyncProfiler.so`) が必要です。`/tmp` の noexec 問題を回避するために `one.profiler.extractPath` は `STARROCKS_HOME_DIR/bin` に設定されています。
- 導入時期：v3.2.12

### `qe_max_connection`

- デフォルト：4096
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードへのすべてのユーザーが確立できる最大接続数。v3.1.12 および v3.2.7 以降、デフォルト値が `1024` から `4096` に変更されました。
- 導入時期：-

### `query_port`

- デフォルト：9030
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの MySQL サーバーがリッスンするポート。
- 導入時期：-

### `rpc_port`

- デフォルト：9020
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの Thrift サーバーがリッスンするポート。
- 導入時期：-

### `slow_lock_stack_trace_reserve_levels`

- デフォルト：15
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：StarRocks が遅いロックまたは保持されているロックのロックデバッグ情報をダンプする際に、いくつのスタックトレースフレームをキャプチャして出力するかを制御します。この値は、排他ロック所有者、現在のスレッド、および最古/共有リーダーの JSON を生成する際に `QueryableReentrantReadWriteLock` によって `LogUtil.getStackTraceToJsonArray` に渡されます。この値を増やすと、遅いロックまたはデッドロックの問題の診断に役立つより多くのコンテキストが得られますが、JSON ペイロードが大きくなり、スタックキャプチャの CPU/メモリがわずかに増加します。減らすとオーバーヘッドが減少します。注: この上限は `QueryableReentrantReadWriteLock` のスタックダンプ経路にのみ適用されます。`LockManager` の低速ロック経路は完全なスタック深度をキャプチャし、この値による制限を受けません。リーダーエントリは、低速ロックのみをログに記録する場合、`slow_lock_threshold_ms` によってフィルタリングできます。
- 導入時期：v3.4.0, v3.5.0

### `ssl_cipher_blacklist`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：IANA 名で SSL 暗号スイートをブラックリストに登録するための、正規表現をサポートするコンマ区切りリスト。ホワイトリストとブラックリストの両方が設定されている場合、ブラックリストが優先されます。
- 導入時期：v4.0

### `ssl_cipher_whitelist`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：IANA 名で SSL 暗号スイートをホワイトリストに登録するための、正規表現をサポートするコンマ区切りリスト。ホワイトリストとブラックリストの両方が設定されている場合、ブラックリストが優先されます。
- 導入時期：v4.0

:::product oss enterprise anywhere
### `ssl_named_groups`

- デフォルト：Empty string
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：FE が MySQL プロトコル接続と HTTPS 接続で受け入れる鍵交換グループのコンマ区切りリスト（例：`secp384r1,secp521r1`）。空の場合はデフォルトのグループが使われます。FE の JVM で有効なグループのうち、有限体（ffdhe）グループ以外を指定でき、設定すると FE は DHE 鍵交換を拒否します。それ以外のグループがリストに含まれている場合、またはサーバー証明書の EC 鍵の曲線がリストに含まれていない場合、FE は起動しません。詳細は [FE ノードの TLS 強化](../../user_privs/tls_hardening.md) を参照してください。
- 導入時期：-

:::

### `task_runs_concurrency`

- デフォルト：4
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：同時に実行される TaskRun インスタンスのグローバル制限。`TaskRunScheduler` は、現在の実行数が `task_runs_concurrency` 以上の場合、新しい実行のスケジュールを停止するため、この値はスケジューラー全体で並行 TaskRun 実行を制限します。これは `MVPCTRefreshPartitioner` によって TaskRun ごとのパーティション更新粒度を計算するためにも使用されます。値を増やすと並行性とリソース使用量が増加し、減らすと並行性が減少し、実行ごとのパーティション更新が大きくなります。意図的にスケジューリングを無効にする場合を除き、0 または負の値に設定しないでください。0 (または負の値) は、`TaskRunScheduler` による新しい TaskRun のスケジューリングを事実上妨げます。
- 導入時期：v3.2.0

### `task_runs_queue_length`

- デフォルト：500
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：保留中のキューに保持される保留中の TaskRun 項目の最大数を制限します。`TaskRunManager` は現在の保留中の数をチェックし、有効な保留中の TaskRun の数が `task_runs_queue_length` 以上の場合、新しい送信を拒否します。マージ/承認された TaskRun が追加される前に同じ制限が再チェックされます。メモリとスケジューリングのバックログのバランスをとるためにこの値を調整します。拒否を回避するために、大規模でバースト性の高いワークロードの場合は高く設定し、メモリを制限して保留中のバックログを減らす場合は低く設定します。
- 導入時期：v3.2.0

### `thrift_backlog_num`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：FE ノードの Thrift サーバーが保持するバックログキューの長さ。
- 導入時期：-

### `thrift_client_timeout_ms`

- デフォルト：5000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：No
- 説明：アイドル状態のクライアント接続がタイムアウトするまでの時間。FE の Thrift サーバーは、この時間アイドル状態が続いたクライアント接続をクローズします。そのため FE は、他の FE へのプール接続のアイドル時間がこの値の 80% に達すると、次の使用前に新しい接続に置き換えます。これにより、接続先がすでにクローズした可能性のある接続でリクエストを送信することを避けます。すべての FE で同じ値を設定することを推奨します。
- 導入時期：-

### `thrift_max_frame_size`

- デフォルト：16384000
- タイプ：Int
- 単位：Bytes
- 変更可能：Yes
- 説明：FE のインメモリ Thrift シリアライズ/デシリアライズ（`ConfigurableSerDesFactory`）、送信 Thrift 接続プール（`ThriftConnectionPool`）、および受信 `ThriftServer` ソケットで許可される最大 Thrift フレームサイズ（バイト単位）。`0` または負の値を設定すると、有効な上限は `2147483647`（`Integer.MAX_VALUE`）になります。`ADMIN SET FRONTEND CONFIG` による実行時の変更は、FE を再起動せずに動的に反映されます。
- 導入時期：v3.3.3

### `thrift_max_message_size`

- デフォルト：1073741824
- タイプ：Int
- 単位：Bytes
- 変更可能：Yes
- 説明：FE のインメモリ Thrift デシリアライズ（`ConfigurableSerDesFactory`）、送信 Thrift 接続プールの読み取り（`ThriftConnectionPool`、`TabletCollector` や `TabletStatMgr` など）、および受信 `ThriftServer` リクエスト（BE の `report` RPC など）で受け入れられる最大 Thrift メッセージサイズ（バイト単位）。正の値を設定するとバイト単位の上限が適用され、`0` または負の値（`-1` など）を設定するとメッセージサイズ制限が無効（無制限）になります。`ADMIN SET FRONTEND CONFIG` による変更は、FE を再起動することなく、新規接続および既存のプール接続・持続接続の両方に動的に適用されます。
- 導入時期：v3.3.3

### `thrift_max_recursion_depth`

- デフォルト：64
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：`ConfigurableSerDesFactory`、送信 `ThriftConnectionPool` 接続、および受信 `ThriftServer` 接続における FE の Thrift デシリアライズおよびフィールドスキップ時に許可される最大ネスト再帰深度。`0` または負の値を設定すると、有効な上限は `2147483647`（`Integer.MAX_VALUE`）になります。`ADMIN SET FRONTEND CONFIG` による実行時の変更は、FE を再起動せずに動的に反映されます。
- 導入時期：v3.3.3

### `thrift_rpc_max_body_size`

- デフォルト：-1
- タイプ：Int
- 単位：Bytes
- 変更可能：No
- 説明：サーバーの Thrift プロトコルを構築するときに使用される Thrift RPC メッセージ本文の最大許容サイズ (バイト単位) を制御します ( `ThriftServer` の TBinaryProtocol.Factory に渡されます)。値が `-1` の場合、制限が無効になります (無制限)。正の値を設定すると、上限が適用され、これより大きいメッセージは Thrift レイヤーによって拒否され、メモリ使用量を制限し、サイズ超過の要求や DoS のリスクを軽減するのに役立ちます。正当な要求の拒否を避けるために、予想されるペイロード (大きな構造体やバッチデータ) に十分な大きさに設定してください。
- 導入時期：v3.2.0

### `thrift_server_max_worker_threads`

- デフォルト：4096
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：FE ノードの Thrift サーバーがサポートするワーカー スレッドの最大数。
- 導入時期：-

### `thrift_server_queue_size`

- デフォルト：4096
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：`thrift_server_max_worker_threads` のワーカー スレッドがすべて処理中のときに、ワーカー スレッドの空きを待って待機できる接続の数。この値が制限するのは待機キューが保持できる接続数であり、最終的に処理される接続数ではありません。キューが満杯の状態で到着した接続は、再試行されることなく直ちにクローズされます。また、キューに入ってからの待機時間が `thrift_server_queue_timeout_ms` を超えた接続は、ワーカー スレッドが取り出した時点で処理されずにクローズされます。この 2 つはそれぞれ `starrocks_fe_thrift_server_rejected_connections_total` と `starrocks_fe_thrift_server_expired_connections_total` でカウントされます。
- 導入時期：-

### `thrift_server_queue_timeout_ms`

- デフォルト：0
- タイプ：Long
- 単位：ms
- 変更可能：Yes
- 説明：ワーカー スレッドに取り出されるまで、接続が Thrift サーバーの待機キューに滞留できる最大時間。これを超えて待機した接続は処理されずにクローズされます。呼び出し元がすでに諦めており、処理してもワーカーを占有して、まだ待っている処理を妨げるだけだという前提に基づきます。有効な場合、バースト後にキューが排出されるまでの時間も、キューがどれだけ深くなっていたかにかかわらず上限で抑えます。

  デフォルトの `0` はこのチェックを無効にし、滞留時間にかかわらずすべての接続が処理されます。デフォルトで無効なのは、上記の前提がすべての呼び出し元に当てはまるわけではなく、待機中の接続にはサーバーが読み取れる期限が付いていないためです。呼び出し元が実際に用いる期限は 4 桁の幅があります。FE 内部の通常の RPC は `thrift_rpc_timeout_ms`（10 秒）で諦めますが、Follower から Leader に転送された文はセッションの実行タイムアウトに `thrift_rpc_timeout_ms` を加えた時間まで待機し、`query_timeout` のデフォルトでは約 310 秒、`insert_timeout` のデフォルトでは約 4 時間になります。BE のストリームロードおよびトランザクション コミットの RPC は `stream_load_thrift_rpc_timeout_ms`（60 秒）と、そのロードの `timeout_second` の 4 分の 1 のうち大きい方まで待機します。`query_timeout`、`insert_timeout`、`timeout_second` はいずれもユーザーが設定でき上限もないため、すべてのクラスターにとって安全な固定値は存在しません。回復を早めるほど短いタイムアウトは、まさにそれが緩和しようとしている飽和のさなかに、クライアントがまだ待っている転送済みの文を切断しかねません。

  クラスターごとに、そのクラスターのクライアントが依存する最大の期限を上回る値で有効化してください。値はそのクラスターの `query_timeout` と `insert_timeout` から導出します。破棄された接続は `starrocks_fe_thrift_server_expired_connections_total` でカウントされ、対象ピアを示すレート制限付きの WARN ログが出力されます。`starrocks_fe_thrift_server_queue_wait_ms` はチェックの有効・無効にかかわらずキューの待機時間を報告するので、有効化前の値の見積もりに利用してください。
- 導入時期：v4.1.6

## メタデータとクラスター管理

### `alter_max_worker_queue_size`

- デフォルト：4096
- タイプ：Int
- 単位：Tasks
- 変更可能：No
- 説明：alter サブシステムで使用される内部ワーカー スレッド プール キューの容量を制御します。これは `AlterHandler` で `ThreadPoolManager.newDaemonCacheThreadPool` に `alter_max_worker_threads` とともに渡されます。保留中の alter タスクの数が `alter_max_worker_queue_size` を超えると、新しい送信は拒否され、`RejectedExecutionException` がスローされる可能性があります ( `AlterHandler.handleFinishAlterTask` を参照)。この値を調整して、メモリ使用量と、同時 alter タスクに対して許可するバックログの量のバランスを取ります。
- 導入時期：v3.2.0

### `alter_max_worker_threads`

- デフォルト：4
- タイプ：Int
- 単位：Threads
- 変更可能：No
- 説明：AlterHandler のスレッドプールの最大ワーカー スレッド数を設定します。AlterHandler はこの値を使用してエクゼキューターを構築し、alter 関連のタスクを実行および完了します (例: handleFinishAlterTask 経由で `AlterReplicaTask` を送信)。この値は alter 操作の同時実行を制限します。値を上げると並行性とリソース使用量が増加し、下げると同時 alter が制限され、ボトルネックになる可能性があります。エクゼキューターは `alter_max_worker_queue_size` とともに作成され、ハンドラーのスケジューリングは `alter_scheduler_interval_millisecond` を使用します。
- 導入時期：v3.2.0

### `automated_cluster_snapshot_interval_seconds`

- デフォルト：600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：自動クラスター スナップショット タスクがトリガーされる間隔。
- 導入時期：v3.4.2

### `background_refresh_metadata_interval_millis`

- デフォルト：600000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：外部カタログのキャッシュ済みメタデータを連続してバックグラウンド更新する間隔。各 FE のバックグラウンドタスクは、この間隔で Hive、Iceberg、Delta Lake、Paimon、MaxCompute カタログのキャッシュ済みメタデータを更新し、外部データソースのデータ変更を検知します。これは FE レベルの設定であり、対象となるすべてのカタログに適用されます。間隔はカタログごとに指定できません。更新は `enable_background_refresh_connector_metadata` で有効になります。Hive、Iceberg、Delta Lake、Paimon では、テーブルが最後にアクセスされてから `background_refresh_metadata_time_secs_since_last_access_secs` を超えると、そのテーブルは更新されなくなります。
- 導入時期：v2.5.5

### `background_refresh_metadata_time_secs_since_last_access_secs`

- デフォルト：3600 * 24
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：テーブルが最後にアクセスされてから、StarRocks がそのテーブルのキャッシュ済みメタデータの更新を続ける時間。この打ち切りはテーブルごとに適用されますが、最終アクセス時刻が記録されている場合に限ります。最終アクセス時刻が記録されている Hive、Iceberg、Delta Lake、Paimon のテーブルでは、最終アクセスからの経過時間がこの値を超えると、StarRocks はキャッシュ済みメタデータの更新を停止します。アクセスされていないテーブルは更新されません。同じバックグラウンド更新に参加する MaxCompute カタログは、この打ち切り時間を使いません。
- 導入時期：v2.5.5

### `bdbje_cleaner_threads`

- デフォルト：1
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：StarRocks ジャーナルで使用される Berkeley DB Java Edition (JE) 環境のバックグラウンドクリーナースレッドの数。この値は `BDBEnvironment.initConfigs` で環境初期化中に読み取られ、`Config.bdbje_cleaner_threads` を使用して `EnvironmentConfig.CLEANER_THREADS` に適用されます。これは JE ログクリーニングとスペース再利用の並行性を制御します。値を増やすとクリーニングが高速化される可能性がありますが、追加の CPU とフォアグラウンド操作との I/O 干渉が発生する可能性があります。変更は BDB 環境が (再) 初期化された場合にのみ有効になるため、新しい値を適用するにはフロントエンドの再起動が必要です。
- 導入時期：v3.2.0

### `bdbje_free_disk_size`

- デフォルト：5368709120
- タイプ：Long
- 単位：Bytes
- 変更可能：No
- 説明：Berkeley DB JE（bdb-je）が `meta_dir` のボリュームに確保する空き容量。デフォルト値は 5 GiB で、bdb-je のデフォルト値と同じです。FE は起動時にもこの値をチェックし、ボリュームの空き容量がこの値を下回る場合は起動を拒否します。メタデータのボリュームがほぼ満杯で FE が起動できない場合は、この値を一時的に小さくすると、bdb-je がボリュームを開いて予約済みのファイルを回収できるようになります。bdb-je は内部処理のためにこの空き容量を必要とするため、デフォルト値より大幅に小さい値を設定すると、FE は起動してもメタデータの書き込みを拒否する場合があります。変更は FE の再起動後に有効になります。
- 導入時期：v4.2.0

### `bdbje_heartbeat_timeout_second`

- デフォルト：30
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：StarRocks クラスター内のリーダー、フォロワー、オブザーバー FE 間でハートビートがタイムアウトするまでの時間。
- 導入時期：-

### `bdbje_lock_timeout_second`

- デフォルト：1
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：BDB JE ベースの FE のロックがタイムアウトするまでの時間。
- 導入時期：-

### `bdbje_replay_cost_percent`

- デフォルト：150
- タイプ：Int
- 単位：Percent
- 変更可能：No
- 説明：BDB JE ログからのトランザクションのリプレイとネットワーク復元による同じデータの取得の相対コスト (パーセンテージ) を設定します。この値は基盤となる JE レプリケーションパラメーター `REPLAY_COST_PERCENT` に提供され、通常 `>100` であり、リプレイが通常ネットワーク復元よりも高価であることを示します。システムは、潜在的なリプレイのためにクリーンアップされたログファイルを保持するかどうかを決定する際に、リプレイコストにログサイズを掛けたものとネットワーク復元のコストを比較します。ネットワーク復元の方が効率的であると判断された場合、ファイルは削除されます。値が 0 の場合、このコスト比較に基づく保持は無効になります。`REP_STREAM_TIMEOUT` 内のレプリカまたはアクティブなレプリケーションに必要なログファイルは常に保持されます。
- 導入時期：v3.2.0

### `bdbje_replica_ack_timeout_second`

- デフォルト：10
- タイプ：Int
- 単位：Seconds
- 変更可能：No
- 説明：メタデータがリーダー FE からフォロワー FE に書き込まれるときに、リーダー FE が指定された数のフォロワー FE から ACK メッセージを待機できる最大時間。単位: 秒。大量のメタデータが書き込まれている場合、フォロワー FE がリーダー FE に ACK メッセージを返すまでに長い時間がかかり、ACK タイムアウトが発生する可能性があります。この状況では、メタデータ書き込みが失敗し、FE プロセスが終了します。この状況を防ぐために、このパラメーターの値を増やすことをお勧めします。
- 導入時期：-

### `bdbje_reserved_disk_size`

- デフォルト：512 * 1024 * 1024 (536870912)
- タイプ：Long
- 単位：Bytes
- 変更可能：No
- 説明：Berkeley DB JE が「保護されていない」(削除可能) ログ/データファイルとして予約するバイト数を制限します。StarRocks はこの値を BDBEnvironment の `EnvironmentConfig.RESERVED_DISK` 経由で JE に渡します。JE の組み込みデフォルトは 0 (無制限) です。StarRocks のデフォルト (512 MiB) は、JE が保護されていないファイルに過剰なディスクスペースを予約するのを防ぎつつ、古いファイルを安全にクリーンアップできるようにします。ディスクが制限されているシステムでこの値を調整します。値を減らすと JE はより多くのファイルをより早く解放でき、増やすと JE はより多くの予約スペースを保持できます。変更を有効にするにはプロセスを再起動する必要があります。
- 導入時期：v3.2.0

### `bdbje_reset_election_group`

- デフォルト：false
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：BDBJE レプリケーショングループをリセットするかどうか。このパラメーターが `TRUE` に設定されている場合、FE は BDBJE レプリケーショングループをリセットし (つまり、すべての選挙可能な FE ノードの情報を削除し)、リーダー FE として起動します。リセット後、この FE はクラスター内の唯一のメンバーとなり、他の FE は `ALTER SYSTEM ADD/DROP FOLLOWER/OBSERVER 'xxx'` を使用してこのクラスターに再参加できます。ほとんどのフォロワー FE のデータが破損しているためにリーダー FE を選出できない場合にのみこの設定を使用してください。`reset_election_group` は `metadata_failure_recovery` の代替として使用されます。
- 導入時期：-

### `black_host_connect_failures_within_time`

- デフォルト：5
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：ブラックリストに登録された BE ノードに許可される接続失敗のしきい値。BE ノードが自動的に BE ブラックリストに追加された場合、StarRocks はその接続性を評価し、BE ブラックリストから削除できるかどうかを判断します。`black_host_history_sec` 内で、ブラックリストに登録された BE ノードが `black_host_connect_failures_within_time` で設定されたしきい値よりも少ない接続失敗である場合にのみ、BE ブラックリストから削除できます。
- 導入時期：v3.3.0

### `black_host_history_sec`

- デフォルト：2 * 60
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：BE ブラックリストに登録された BE ノードの過去の接続失敗を保持する期間。BE ノードが自動的に BE ブラックリストに追加された場合、StarRocks はその接続性を評価し、BE ブラックリストから削除できるかどうかを判断します。`black_host_history_sec` 内で、ブラックリストに登録された BE ノードが `black_host_connect_failures_within_time` で設定されたしきい値よりも少ない接続失敗である場合にのみ、BE ブラックリストから削除できます。
- 導入時期：v3.3.0

### `brpc_connection_pool_size`

- デフォルト：16
- タイプ：Int
- 単位：Connections
- 変更可能：No
- 説明：FE の BrpcProxy がエンドポイントごとに使用する BRPC 接続プールの最大数。この値は `setMaxTotoal` および `setMaxIdleSize` を介して RpcClientOptions に適用されるため、各要求はプールから接続を借りる必要があるため、同時発信 BRPC 要求を直接制限します。高並行シナリオでは、要求キューイングを回避するためにこれを増やしてください。増やすとソケットとメモリの使用量が増加し、リモートサーバーの負荷が増加する可能性があります。調整する際には、`brpc_idle_wait_max_time`、`brpc_short_connection`、`brpc_inner_reuse_pool`、`brpc_reuse_addr`、および `brpc_min_evictable_idle_time_ms` などの関連設定を考慮してください。この値を変更することはホットリロード可能ではなく、再起動が必要です。
- 導入時期：v3.2.0

### `brpc_short_connection`

- デフォルト：false
- タイプ：boolean
- 単位：-
- 変更可能：No
- 説明：下層の brpc RpcClient が短命の接続を使用するかどうかを制御します。有効な場合 (`true`)、RpcClientOptions.setShortConnection が設定され、要求完了後に接続が閉じられ、接続設定のオーバーヘッドが増加し、レイテンシーが増加する代わりに、長命のソケットの数が減少します。無効な場合 (`false`、デフォルト)、永続的な接続と接続プールが使用されます。このオプションを有効にすると、接続プール動作に影響するため、`brpc_connection_pool_size`、`brpc_idle_wait_max_time`、`brpc_min_evictable_idle_time_ms`、`brpc_reuse_addr`、および `brpc_inner_reuse_pool` と合わせて検討する必要があります。一般的な高スループットデプロイメントでは無効のままにし、ソケットのライフタイムを制限する必要がある場合や、ネットワークポリシーによって短命の接続が要求される場合にのみ有効にします。
- 導入時期：v3.3.11, v3.4.1, v3.5.0

### `catalog_try_lock_timeout_ms`

- デフォルト：5000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：グローバルロックを取得するためのタイムアウト期間。
- 導入時期：-

### `checkpoint_busy_wait_timeout_seconds`

- デフォルト：3600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：チェックポイントが、もう一方の種類のチェックポイントを実行中の FE を待つ最大時間。FE のチェックポイントには、FE メタデータ (GlobalStateMgr) のチェックポイントと StarMgr のチェックポイントの 2 種類があります。どちらのチェックポイントもメタデータの完全なコピーをメモリにロードするため、1 つの FE が 2 種類のチェックポイントを同時に実行することはありません。チェックポイントを実行できるすべての FE がもう一方の種類のチェックポイントを実行している場合、チェックポイントは待機し、待機中のチェックポイントがいずれかの FE に受け付けられるまで、リーダー FE はもう一方の種類の新しいチェックポイントを開始しません。この時間を超えると、リーダー FE は 2 種類のチェックポイントを分離しなくなり、1 つの FE が両方を同時に実行できます。`0` 以下の値を設定すると、この動作は無効になります。この項目の値にかかわらず、まだイメージに含まれていないメタデータログエントリが待機開始時の 2 倍になり、かつエントリ数が `edit_log_roll_num` の 2 倍、またはサイズが `edit_log_roll_bytes` の 2 倍 (`edit_log_roll_bytes` が 0 より大きい場合) に達すると、チェックポイントは待機をやめます。
- 導入時期：v26.4

### `checkpoint_only_on_leader`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`true` の場合、CheckpointController はリーダー FE のみをチェックポイントワーカーとして選択します。`false` の場合、コントローラーは任意のフロントエンドを選択し、ヒープ使用量が少ないノードを優先します。`false` の場合、ワーカーは最近の失敗時間と `heapUsedPercent` でソートされます (リーダーは無限のヒープ使用量を持つものとして扱われ、選択されないようにします)。クラスターのスナップショットメタデータを必要とする操作の場合、コントローラーはこのフラグに関係なくリーダーの選択を強制します。`true` を有効にすると、チェックポイント作業がリーダーに集中します (単純ですが、リーダーの CPU/メモリとネットワーク負荷が増加します)。`false` のままにすると、負荷の少ない FE にチェックポイント負荷が分散されます。この設定は、ワーカーの選択と、`checkpoint_timeout_seconds` などのタイムアウトや `thrift_rpc_timeout_ms` などの RPC 設定との相互作用に影響します。
- 導入時期：v3.4.0, v3.5.0

### `checkpoint_timeout_seconds`

- デフォルト：24 * 3600
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：リーダーの CheckpointController がチェックポイントワーカーがチェックポイントを完了するのを待つ最大時間 (秒単位)。コントローラーはこの値をナノ秒に変換し、ワーカーの結果キューをポーリングします。このタイムアウト内に成功した完了が受信されない場合、チェックポイントは失敗と見なされ、createImage は失敗を返します。この値を増やすと、長時間実行されるチェックポイントに対応できますが、失敗検出と後続のイメージ伝播が遅れます。値を減らすと、より高速なフェイルオーバー/再試行が発生しますが、低速なワーカーに対して誤ったタイムアウトが発生する可能性があります。この設定は、チェックポイント作成中の `CheckpointController` での待機期間のみを制御し、ワーカーの内部チェックポイント動作は変更しません。
- 導入時期：v3.4.0, v3.5.0

### `db_used_data_quota_update_interval_secs`

- デフォルト：300
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：データベース使用データクォータが更新される間隔。StarRocks は、ストレージ消費量を追跡するために、すべてのデータベースの使用データクォータを定期的に更新します。この値はクォータ強制とメトリック収集に使用されます。過剰なシステム負荷を防ぐため、許容される最小間隔は 30 秒です。30 未満の値は拒否されます。
- 導入時期：-

### `drop_backend_after_decommission`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：BE が停止解除された後に BE を削除するかどうか。`TRUE` は、BE が停止解除された直後に削除されることを示します。`FALSE` は、BE が停止解除された後も削除されないことを示します。
- 導入時期：-

### `edit_log_port`

- デフォルト：9010
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：クラスター内のリーダー、フォロワー、オブザーバー FE 間で通信に使用されるポート。
- 導入時期：-

### `edit_log_roll_bytes`

- デフォルト：0
- タイプ：Long
- 単位：バイト
- 変更可能：Yes
- 説明：前回のロール以降に書き込まれたメタデータログエントリの合計サイズがこの値を超えると、新しいログファイルが作成されます（書き込みバッチごとにチェック）。個々のログエントリが大きいワークロード向けに `edit_log_roll_num` を補完し、FE 再起動時に再生が必要なジャーナル量を件数だけでなくサイズでも制限します。`0`（デフォルト）はサイズベースのトリガーを無効にします。`edit_log_roll_num` は常に適用されます。
- 導入時期：v4.2.0

### `edit_log_roll_num`

- デフォルト：50000
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：メタデータログエントリの最大数。この数に達すると、これらのログエントリ用のログファイルが作成されます。このパラメーターは、ログファイルのサイズを制御するために使用されます。新しいログファイルは BDBJE データベースに書き込まれます。チェックポイントはロール済みのログファイル内のログエントリのみを対象とするため、このパラメーターはメタデータイメージ（チェックポイント）を作成する頻度も決定します。
- 導入時期：-

### `edit_log_type`

- デフォルト：BDB
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：生成できる編集ログの種類。値を `BDB` に設定します。
- 導入時期：-

### `enable_background_refresh_connector_metadata`

- デフォルト：true in v3.0 and later and false in v2.5
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：外部カタログのキャッシュ済みメタデータを定期的にバックグラウンド更新するかどうか。有効にすると、各 FE のバックグラウンドタスクが Hive、Iceberg、Delta Lake、Paimon、MaxCompute カタログのキャッシュ済みメタデータを定期的に更新し、データ変更を検知します。実際の更新動作は各カタログのキャッシュ設定に依存します。Hive のメタデータは Hive Metastore または AWS Glue から読み取ります。Iceberg REST カタログを含む Iceberg カタログは、設定されたカタログサービス（Hive Metastore、AWS Glue、REST、Hadoop、または JDBC）から読み取ります。更新ではテーブルメタデータを再取得し、そのメタデータが変わった場合はキャッシュ済みのマニフェストとデータファイルも更新します。`true` は更新を有効にし、`false` は無効にします。
- 導入時期：v2.5.5

### `refresh_other_fe_dispatch_executor_thread_num`

- デフォルト：4
- タイプ：Integer
- 単位：-
- 変更可能：Yes
- 説明：Connector の書き込みパスから実行される非同期の "refresh other FE" バックグラウンドジョブをスケジュールする、FE グローバルのディスパッチ実行プール内のスレッド数です。これらのスレッドはバックグラウンド更新タスクを起動するだけで、他の FE に対して更新 RPC を直接送信しません。変更は再起動なしで実行中の FE に反映されます。
- 導入時期：-

### `external_table_commit_invalidate_other_fe_timeout_ms`

- デフォルト：3000
- Alias: `iceberg_commit_invalidate_other_fe_timeout_ms`, `hive_commit_invalidate_other_fe_timeout_ms`, `paimon_commit_invalidate_other_fe_timeout_ms`
- タイプ：Int
- 単位：ミリ秒
- 変更可能：Yes
- 説明：外部カタログのテーブルに対する変更が、他の FE がそのテーブルのキャッシュを破棄するのを待つ最大時間です。これにより、ステートメントが返った後はどの FE でクエリしても変更が見えます。待機するステートメントは、Iceberg テーブルでは INSERT、INSERT OVERWRITE、DELETE、UPDATE、MERGE、コンパクション、TRUNCATE TABLE、ALTER TABLE、DROP TABLE、Hive テーブルでは INSERT、INSERT OVERWRITE、TRUNCATE TABLE、DROP TABLE、ALTER TABLE ADD PARTITION、Paimon テーブルでは INSERT、INSERT OVERWRITE、TRUNCATE TABLE、DROP TABLE です。時間内に応答しない FE はバックグラウンド更新に任されます。ローリングアップグレード中は、以前のバージョンの FE はテーブルを更新する（そのためステートメントが最大でこの時間待つことがあります）か、バックグラウンド更新までキャッシュを保持します。0 以下に設定すると待機しません。このパラメータは Alias に記載されたコネクタごとのパラメータを置き換えるもので、それらの旧名で設定しても有効です。
- 導入時期：-

### `refresh_other_fe_rpc_executor_thread_num`

- デフォルト：4
- タイプ：Integer
- 単位：-
- 変更可能：Yes
- 説明： "refresh other FE" の fan-out に使用される、FE グローバルの RPC 実行プール内のスレッド数です。この実行プールにより、同期および非同期の外部テーブル更新フローで他の FE に同時送信される更新 RPC の数が制限されます。変更は再起動なしで実行中の FE に反映されます。
- 導入時期：-

### `enable_collect_query_detail_info`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：クエリのプロファイルを収集するかどうか。このパラメーターが `TRUE` に設定されている場合、システムはクエリのプロファイルを収集します。このパラメーターが `FALSE` に設定されている場合、システムはクエリのプロファイルを収集しません。
- 導入時期：-

### `enable_create_partial_partition_in_batch`

- デフォルト：false
- タイプ：boolean
- 単位：-
- 変更可能：Yes
- 説明：この項目が `false` (デフォルト) に設定されている場合、StarRocks は、バッチ作成された範囲パーティションが標準の時刻単位境界に揃うことを強制します。穴の作成を避けるために、非整列の範囲は拒否されます。この項目を `true` に設定すると、そのアラインメントチェックが無効になり、バッチで部分的な (非標準の) パーティションを作成できるようになります。これにより、ギャップや誤ったパーティション範囲が生成される可能性があります。意図的に部分的なバッチパーティションが必要であり、関連するリスクを受け入れる場合にのみ `true` に設定する必要があります。
- 導入時期：v3.2.0

### `enable_graceful_leader_transfer`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：共有なしクラスタの Leader FE がプロセスを再起動せずに降格できるかどうかを指定します。`false` にすると、FE は `FORCE` の有無にかかわらず `ALTER SYSTEM TRANSFER LEADER` を拒否します。その後 Leader FE がリーダーの役割を失うと、そのプロセスは終了します。設定の変更は FE の再起動なしで反映されます。
- 導入時期：-

### `enable_internal_sql`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：この項目が `true` に設定されている場合、内部コンポーネント (例: SimpleExecutor) によって実行される内部 SQL ステートメントは、内部監査またはログメッセージに保持および書き込まれます ( `enable_sql_desensitize_in_log` が設定されている場合、さらに非機密化できます)。`false` に設定されている場合、内部 SQL テキストは抑制されます。フォーマットコード (SimpleExecutor.formatSQL) は "?" を返し、実際のステートメントは内部監査またはログメッセージに出力されません。この設定は、内部ステートメントの実行セマンティクスを変更しません。プライバシーまたはセキュリティのために内部 SQL のロギングと可視性のみを制御します。
- 導入時期：-

### `enable_legacy_compatibility_for_replication`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：レプリケーションのレガシー互換性を有効にするかどうか。StarRocks は、以前のバージョンと新しいバージョンで異なる動作をする可能性があり、クロスクラスターデータ移行中に問題を引き起こすことがあります。したがって、データ移行前にターゲットクラスターでレガシー互換性を有効にし、データ移行完了後に無効にする必要があります。`true` はこのモードを有効にすることを示します。
- 導入時期：v3.1.10, v3.2.6

### `enable_collect_partition_access_time`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：`SHOW PARTITIONS` および `information_schema.partitions_meta` で、パーティションごとの `LAST_ACCESS_TIME`（パーティションがユーザークエリによって最後にスキャンされた時刻）を収集して公開するかどうかを制御します。無効にすると、アクセス時刻は記録されず、FE 間で集約もされず、`LAST_ACCESS_TIME` 列は `NULL` を表示します。この項目は `LAST_UPDATE_TIME` には影響しません。
- 導入時期：v4.2.0

### `partition_access_time_flush_interval_sec`

- デフォルト：600
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：各 FE が自身で収集したパーティションごとの `LAST_ACCESS_TIME` を、再起動やフェイルオーバーをまたいで永続化するために内部テーブル `_statistics_.partition_access_time` にフラッシュする間隔です。`enable_collect_partition_access_time` が `true` の場合のみ有効です。
- 導入時期：v4.2.0

### `enable_show_materialized_views_include_all_task_runs`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：SHOW MATERIALIZED VIEWS コマンドに TaskRuns が返される方法を制御します。この項目が `false` に設定されている場合、StarRocks はタスクごとに最新の TaskRun のみを返します (互換性のためのレガシー動作)。`true` (デフォルト) に設定されている場合、`TaskManager` は、同じ開始 TaskRun ID を共有する場合 (たとえば、同じジョブに属する場合) にのみ、同じタスクの追加の TaskRun を含めることができ、無関係な重複実行が表示されるのを防ぎながら、1 つのジョブに紐付けられた複数のステータスを表示できます。単一実行の出力を復元したり、デバッグと監視のために複数実行ジョブの履歴を表示したりするには、この項目を `false` に設定します。
- 導入時期：v3.3.0, v3.4.0, v3.5.0

### `enable_statistics_collect_profile`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：統計クエリのプロファイルを生成するかどうか。この項目を `true` に設定すると、StarRocks がシステム統計に関するクエリのクエリプロファイルを生成できるようになります。
- 導入時期：v3.1.5

### `enable_table_name_case_insensitive`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：カタログ名、データベース名、テーブル名、ビュー名、マテリアライズドビュー名の大文字小文字を区別しない処理を有効にするかどうか。この機能はデフォルトで無効であり、これらの名前は大文字小文字を区別します。有効にすると、StarRocks はこれらの名前を小文字で格納し、**クエリと書き込み（DDL/DML）の処理段階で、すべてのカタログ名、データベース名、テーブル名、ビュー名、およびマテリアライズドビュー名を強制的に小文字に変換します**。この機能はクラスター作成時にのみ有効にできます。**明確かつ十分に理解された理由がない限り、この機能は無効のままにすることを強く推奨します**。理由は次のとおりです。
  - **外部テーブルおよび External Catalog が広範囲にわたって使用できなくなる可能性があります。** External Catalog サービスによって、命名規則や大文字小文字の区別に関する規約は異なります。外部スキーマ、データベース、またはテーブルの名前が小文字でない場合、StarRocks は名前を Connector に渡す前に SQL 内の名前を小文字に変換するため、データソースに存在しない名前を検索することになり、クエリは "not found" エラーで失敗します。
  - **クラスター作成後は変更できません。** クラスター起動後、この設定の値をいかなる方法でも変更することはできません。変更しようとするとエラーが発生し、FE は、この設定アイテムの値がクラスターが最初に起動されたときと一致しないことを検出すると、起動に失敗します。
  - すべてのオブジェクト名（アクセス予定のすべての外部データソース内の名前を含む）がすでに小文字である場合にのみ、新しいクラスターでこの機能を有効にしてください。
- 導入時期：v4.0

### `enable_task_history_archive`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：有効にすると、完了したタスク実行レコードは永続的なタスク実行履歴テーブルにアーカイブされ、編集ログに記録されるため、ルックアップ (例: `lookupHistory`、`lookupHistoryByTaskNames`、`lookupLastJobOfTasks`) にアーカイブされた結果が含まれます。アーカイブは FE リーダーによって実行され、単体テスト中 (`FeConstants.runningUnitTest`) はスキップされます。有効にすると、インメモリの有効期限と強制 GC パスはバイパスされ (コードは `removeExpiredRuns` と `forceGC` から早期にリターンします)、保持/削除は `task_runs_ttl_second` と `task_runs_max_history_number` ではなく永続アーカイブによって処理されます。無効にすると、履歴はメモリ内に残り、これらの設定によってプルーニングされます。
- 導入時期：v3.3.1, v3.4.0, v3.5.0

### `enable_task_run_fe_evaluation`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：有効にすると、FE は `TaskRunsSystemTable.supportFeEvaluation` でシステムテーブル `task_runs` のローカル評価を実行します。FE 側の評価は、列と定数を比較する結合等価述語にのみ許可され、列 `QUERY_ID` と `TASK_NAME` に制限されます。これを有効にすると、対象を絞ったルックアップのパフォーマンスが向上し、より広範なスキャンや追加のリモート処理が回避されます。無効にすると、プランナーは `task_runs` の FE 評価をスキップするため、述語のプルーニングが減少し、これらのフィルターのクエリレイテンシーに影響する可能性があります。
- 導入時期：v3.3.13, v3.4.3, v3.5.0

### `enable_wait_for_leader_journal_on_startup`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：起動した直後のフォロワー FE またはオブザーバー FE が、リーダー FE に接続した時点でリーダー FE がコミット済みであったすべてのメタデータ変更を再生するまで待ってから、サービスポートを開くかどうか。共有データクラスターでは、これに StarMgr のメタデータも含まれます。この待機により、その FE で実行されるクエリが、再起動前にすでに可視であったデータを見落とすことを防ぎます。この FE がこれらの変更を受け取る前にリーダー FE が失われた場合、この FE は新しいリーダー FE が選出されるまで待機します。リーダー FE が稼働しているにもかかわらず、この FE がサービスポートを開かない場合にのみ、この項目を `false` に設定してください。たとえば、Kubernetes では、長時間停止していた FE が、これらの変更の再生を完了する前に起動プローブによって繰り返し終了されることがあります。その場合は、まず StarRocksCluster リソースの `startupProbeFailureSeconds` を大きくし、それでも不十分な場合にのみ、この項目を `false` に設定してください。`false` に設定すると、この FE は、メタデータの遅延が `meta_delay_toleration_second` で許容される範囲内になり次第、サービスポートを開きます。これらの変更の再生が完了するまで、この FE で実行されるクエリは、エラーを返さずにデータを見落とす可能性があります。待機中は HTTP ポートと MySQL ポートが閉じています。そのため、この項目は **fe.conf** で設定し、FE を再起動する必要があります。
- 導入時期：v26.3.3, v26.4

### `heartbeat_mgr_blocking_queue_size`

- デフォルト：1024
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：Heartbeat Manager によって実行されるハートビートタスクを格納するブロッキングキューのサイズ。
- 導入時期：-

### `heartbeat_mgr_threads_num`

- デフォルト：8
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：Heartbeat Manager がハートビートタスクを実行するために実行できるスレッド数。
- 導入時期：-

### `ignore_materialized_view_error`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：FE がマテリアライズドビューエラーによって引き起こされたメタデータ例外を無視するかどうか。マテリアライズドビューエラーによって引き起こされたメタデータ例外のために FE の起動に失敗した場合、このパラメーターを `true` に設定して FE が例外を無視できるようにすることができます。
- 導入時期：v2.5.10

### `ignore_meta_check`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：非リーダー FE がリーダー FE からのメタデータギャップを無視するかどうか。値が TRUE の場合、非リーダー FE はリーダー FE からのメタデータギャップを無視し、データ読み取りサービスを継続して提供します。このパラメーターは、リーダー FE を長期間停止した場合でも継続的なデータ読み取りサービスを保証します。値が FALSE の場合、非リーダー FE はリーダー FE からのメタデータギャップを無視せず、データ読み取りサービスの提供を停止します。
- 導入時期：-

### `ignore_task_run_history_replay_error`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：StarRocks が `information_schema.task_runs` の TaskRun 履歴行を逆シリアル化する際、破損または無効な JSON 行は通常、逆シリアル化が警告をログに記録し、RuntimeException をスローします。この項目が `true` に設定されている場合、システムは逆シリアル化エラーをキャッチし、不正な形式のレコードをスキップし、クエリを失敗させるのではなく、残りの行の処理を続行します。これにより、`information_schema.task_runs` クエリは `_statistics_.task_run_history` テーブル内の不正なエントリに対して寛容になります。ただし、これを有効にすると、破損した履歴レコードが明示的なエラーを表面化する代わりにサイレントにドロップされることになります (潜在的なデータ損失)。
- 導入時期：v3.3.3, v3.4.0, v3.5.0

### `image_download_speed_limit_mb_per_second`

- デフォルト：300
- タイプ：Int
- 単位：MB/s
- 変更可能：Yes
- 説明：FE が他の FE からメタデータイメージファイルをダウンロードする際の最大速度。イメージはチェックポイントが完了するたびにダウンロードされます。リーダー FE がイメージを作成した FE からダウンロードし、その後ほかの FE がリーダー FE からダウンロードします。イメージファイルは BDB JE メタデータログと同じディスクに書き込まれるため、ディスクの最大速度で書き込むとメタデータログの書き込みが遅れることがあります。FE が起動時にヘルパーノードからダウンロードするイメージ（新しい FE がクラスターに参加する場合など）には、この制限は適用されません。`0` 以下の値は制限なしを意味します。変更は次回のダウンロードから有効になります。
- 導入時期：v4.2.1

### `image_download_sync_interval_mb`

- デフォルト：100
- タイプ：Int
- 単位：MB
- 変更可能：Yes
- 説明：FE が他の FE からメタデータイメージファイルをダウンロードする際、ダウンロード完了時に一度だけ同期するのではなく、この量のデータを書き込むたびにファイルをディスクに同期します。数 GB のイメージを一度に同期すると、書き込みが終わるまでメタデータディスクがビジー状態になり、同じディスク上のメタデータログの書き込みが待たされます。`0` 以下の値は、ダウンロード完了時に一度だけ同期することを意味します。変更は次回のダウンロードから有効になります。
- 導入時期：v4.2.1

### `leader_activation_drain_timeout_sec`

- デフォルト：180
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：Follower が Leader に昇格する際、ノードが journal の書き込みを開始する前に、メタデータ回放（replay）スレッドが排出されて停止するのを待つタイムアウト時間です。この時間内に回放スレッドが停止しない場合（例えば、回放 applier が取得できないロックで停止している場合）、FE プロセスはクリーンな再起動のために終了されます。replayer がまだ journal エントリを適用している間に Leader として昇格すると、二重適用が発生してメタデータが破損するためです。最新のメタデータへの追随は journal replay 中に別途行われ、このタイムアウトの制約は受けません。
- 導入時期：v4.2.0

### `leader_demotion_drain_timeout_sec`

- デフォルト：180
- タイプ：Int
- 単位：秒
- 変更可能：Yes
- 説明：Leader の降格中に、journal writer を封印（seal）して停止し、進行中の leader WAL 適用が排出されるのを待つために使用されるタイムアウト時間です。この時間内に journal writer を封印できない場合、古い Leader の書き込みが WAL 適用フェンスをすり抜けるのを許す代わりに、降格ステージは失敗し、FE プロセスがクリーンな再起動のために終了されます。降格時に journal writer の封印や進行中の適用の排出に既定値を超える時間が恒常的にかかる場合は、この値を大きくしてください。
- 導入時期：v4.2.0

### `lock_checker_interval_second`

- デフォルト：30
- タイプ：long
- 単位：Seconds
- 変更可能：Yes
- 説明：LockChecker フロントエンドデーモン ("deadlock-checker" という名前) の実行間の間隔 (秒単位)。デーモンはデッドロック検出と低速ロックのスキャンを実行します。設定値はミリ秒でタイマーを設定するために 1000 倍されます。この値を減らすと検出レイテンシーが短くなりますが、スケジューリングと CPU オーバーヘッドが増加します。増やすとオーバーヘッドが減少しますが、検出と低速ロックレポートが遅れます。変更は、デーモンが実行ごとに間隔をリセットするため、実行時に有効になります。この設定は、`lock_checker_enable_deadlock_check` (デッドロックチェックを有効にする) と `slow_lock_threshold_ms` (低速ロックを構成するものを定義する) と相互作用します。
- 導入時期：v3.2.0

### `lock_manager_lock_table_num`

- デフォルト：256
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：Lock Manager がメタデータロックを分散させるハッシュバケット (ロックテーブル) の数です。各リソースはリソース ID によって 1 つのバケットにマッピングされ、各バケットはそれぞれ独自のミューテックスで保護されます。そのため、値を大きくすると、無関係なリソースを操作するロッカー間の競合が減りますが、メモリ使用量がわずかに増えます。この値は Lock Manager の作成時に一度だけ読み取られるため、変更は FE の再起動後にのみ有効になります。v4.1.0、v4.0.1、v3.5.8 以降、デフォルト値は `32` から `256` に変更されました。
- 導入時期：v3.3.0

### `master_sync_policy`

- デフォルト：SYNC
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：リーダー FE がログをディスクにフラッシュするポリシー。このパラメーターは、現在の FE がリーダー FE の場合にのみ有効です。有効な値:
  - `SYNC`: トランザクションがコミットされると、ログエントリが生成され、同時にディスクにフラッシュされます。
  - `NO_SYNC`: トランザクションがコミットされると、ログエントリの生成とフラッシュは同時に発生しません。
  - `WRITE_NO_SYNC`: トランザクションがコミットされると、ログエントリが同時に生成されますが、ディスクにはフラッシュされません。

  フォロワー FE を 1 つだけデプロイしている場合、このパラメーターを `SYNC` に設定することをお勧めします。フォロワー FE を 3 つ以上デプロイしている場合、このパラメーターと `replica_sync_policy` の両方を `WRITE_NO_SYNC` に設定することをお勧めします。

- 導入時期：-

### `max_bdbje_clock_delta_ms`

- デフォルト：5000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：No
- 説明：StarRocks クラスター内のリーダー FE とフォロワーまたはオブザーバー FE 間で許可される最大クロックオフセット。
- 導入時期：-

### `meta_delay_toleration_second`

- デフォルト：300
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：フォロワー FE およびオブザーバー FE のメタデータがリーダー FE のメタデータよりも遅延できる最大期間。単位: 秒。この期間を超えると、非リーダー FE はサービスの提供を停止します。この期間内であっても、起動した直後のフォロワー FE またはオブザーバー FE は、サービスポートを開かないことがあります。詳細については、`enable_wait_for_leader_journal_on_startup` を参照してください。
- 導入時期：-

### `meta_freshness_check_interval_ms`

- デフォルト：1000
- タイプ：Long
- 単位：Milliseconds
- 変更可能：Yes
- 説明：フォロワー FE およびオブザーバー FE が、自身のメタデータが読み取りを提供できるだけ新しいかどうかを再評価する間隔です。判定基準は `meta_delay_toleration_second` です。[10, 5000] の範囲外の値はこの範囲に丸められます。このチェックはメタデータ再生スレッドではなく専用スレッドで実行されます。そのため、1 件のジャーナルの適用に長時間かかっている場合（たとえば再生処理がデータベースロックを待っている場合）でも、ノードは古いメタデータの提供を止めることができます。
- 導入時期：v4.1.6, v4.2

### `metadata_replay_stuck_warn_threshold_second`

- デフォルト：30
- タイプ：Long
- 単位：Seconds
- 変更可能：Yes
- 説明：メタデータジャーナルの適用がこの時間を超えた場合、再生が滞っているものとして再生スレッドのスタックとともに **fe.log** に記録します。これによりメタデータ再生を妨げている処理を特定できます。`0` を設定するとこのログを無効にします。
- 導入時期：v4.1.6, v4.2

### `meta_dir`

- デフォルト：`StarRocksFE.STARROCKS_HOME_DIR` + "/meta"
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：メタデータを格納するディレクトリ。
- 導入時期：-

### `metadata_ignore_image_checksum_error`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：チェックサム検証に失敗したメタデータイメージ（内容がチェックサムと一致しないイメージ、またはチェックサムのない v2 イメージ）を受け入れるかどうか。デフォルトでは、FE は他の FE からこのようなイメージをダウンロードすると拒否し、自身のメタデータディレクトリからこのようなイメージをロードすると起動しません。値が `TRUE` の場合、FE はイメージを受け入れるかロードし、代わりに **fe.log** に警告を出力します。チェックサム検証自体が誤っている場合の復旧にのみ `TRUE` に設定し、復旧後は `FALSE` に戻してください。`TRUE` の間は、ある FE で破損したイメージが他の FE にロードされる可能性があります。
- 導入時期：v4.2.1

### `metadata_ignore_unknown_operation_type`

- デフォルト：false
- タイプ：Boolean
- 単位：-
- 変更可能：Yes
- 説明：未知のログ ID を無視するかどうか。FE がロールバックされた場合、以前のバージョンの FE は一部のログ ID を認識できない可能性があります。値が `TRUE` の場合、FE は未知のログ ID を無視します。値が `FALSE` の場合、FE は終了します。
- 導入時期：-

### `offheap_deflate_buffer_pool_max_bytes`

- デフォルト：128L * 1024 * 1024 (134217728)
- タイプ：Long
- 単位：Bytes
- 変更可能：Yes
- 説明：FE が gzip および zlib 圧縮（たとえば、クエリプロファイルを `ProfileManager` に格納する前の圧縮）のために保持するオフヒープバッファの合計サイズの上限。オフヒープバッファ間で圧縮することで、圧縮中に JVM がガベージコレクションをブロックすることを防ぎます。そうしないと、ヒープにまだ回収可能な領域がある場合でも、メモリ割り当てが `OutOfMemoryError` で失敗することがあります。データサイズに関係なく、進行中の圧縮はそれぞれ 256 KB のバッファを 2 つ使用するため、デフォルト値では同時に 256 個の圧縮が可能です。この上限内で利用可能なバッファがない場合、データは従来どおりヒープ上で圧縮されます。実行時にこの値を小さくすると、バッファが返却される時点で反映されます。`0` に設定するとオフヒープ圧縮が無効になります。すべてのデータはヒープ上で小さなチャンク単位で圧縮され、すでに割り当てられたオフヒープバッファは解放されます。
- 導入時期：v4.2.0

### `profile_info_format`

- デフォルト：default
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：システムが出力するプロファイルの形式。有効な値: `default` と `json`。`default` に設定すると、プロファイルはデフォルトの形式になります。`json` に設定すると、システムはプロファイルを JSON 形式で出力します。
- 導入時期：v2.5

### `replica_ack_policy`

- デフォルト：`SIMPLE_MAJORITY`
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：ログエントリが有効であると見なされるポリシー。デフォルト値 `SIMPLE_MAJORITY` は、ログエントリがフォロワー FE の過半数が ACK メッセージを返した場合に有効であると見なされることを指定します。
- 導入時期：-

### `replica_sync_policy`

- デフォルト：SYNC
- タイプ：String
- 単位：-
- 変更可能：No
- 説明：フォロワー FE がログをディスクにフラッシュするポリシー。このパラメーターは、現在の FE がフォロワー FE の場合にのみ有効です。有効な値:
  - `SYNC`: トランザクションがコミットされると、ログエントリが生成され、同時にディスクにフラッシュされます。
  - `NO_SYNC`: トランザクションがコミットされると、ログエントリの生成とフラッシュは同時に発生しません。
  - `WRITE_NO_SYNC`: トランザクションがコミットされると、ログエントリが同時に生成されますが、ディスクにはフラッシュされません。
- 導入時期：-

### `start_with_incomplete_meta`

- デフォルト：false
- タイプ：boolean
- 単位：-
- 変更可能：No
- 説明：true の場合、FE はイメージデータが存在するが Berkeley DB JE (BDB) ログファイルが欠落または破損している場合に起動を許可します。`MetaHelper.checkMetaDir()` はこのフラグを使用して、対応する BDB ログのないイメージからの起動を防ぐ安全チェックをバイパスします。この方法で起動すると、古いまたは矛盾したメタデータが生成される可能性があり、緊急復旧にのみ使用する必要があります。`RestoreClusterSnapshotMgr` はクラスターのスナップショットを復元する際に一時的にこのフラグを true に設定し、その後ロールバックします。このコンポーネントは復元中に `bdbje_reset_election_group` も切り替えます。通常の操作では有効にしないでください。破損した BDB データから復旧する場合、またはイメージベースのスナップショットを明示的に復元する場合にのみ有効にしてください。
- 導入時期：v3.2.0

### `table_keeper_interval_second`

- デフォルト：30
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：TableKeeper デーモンの実行間の間隔 (秒単位)。TableKeeperDaemon はこの値 (1000 倍) を使用して内部タイマーを設定し、履歴テーブルが存在すること、正しいテーブルプロパティ (レプリケーション番号) があること、パーティション TTL を更新することを保証するキーパータスクを定期的に実行します。デーモンはリーダーノードでのみ作業を実行し、`table_keeper_interval_second` が変更されると `setInterval` を介して実行時間隔を更新します。スケジューリング頻度と負荷を減らすには値を増やし、欠落または古い履歴テーブルへの反応を速くするには値を減らします。
- 導入時期：v3.3.1, v3.4.0, v3.5.0

### `task_runs_ttl_second`

- デフォルト：7 * 24 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：タスク実行履歴の Time-To-Live (TTL) を制御します。この値を小さくすると履歴の保持期間が短くなり、メモリ/ディスク使用量が減ります。値を大きくすると履歴が長く保持されますが、リソース使用量が増加します。予測可能な保持とストレージ動作のために、`task_runs_max_history_number` と `enable_task_history_archive` と一緒に調整してください。
- 導入時期：v3.2.0

### `task_ttl_second`

- デフォルト：24 * 3600
- タイプ：Int
- 単位：Seconds
- 変更可能：Yes
- 説明：タスクの Time-to-live (TTL)。手動タスク (スケジュールが設定されていない場合)、TaskBuilder はこの値を使用してタスクの `expireTime` を計算します (`expireTime = now + task_ttl_second * 1000L`)。TaskRun も、実行のタイムアウトを計算する際にこの値を上限として使用します。実質的な実行タイムアウトは `min(task_runs_timeout_second, task_runs_ttl_second, task_ttl_second)` です。この値を調整すると、手動で作成されたタスクが有効な期間が変更され、タスク実行の最大許容実行時間を間接的に制限できます。
- 導入時期：v3.2.0

### `thrift_rpc_retry_times`

- デフォルト：3
- タイプ：Int
- 単位：-
- 変更可能：Yes
- 説明：Thrift RPC 呼び出しが行う合計試行回数を制御します。この値は `ThriftRPCRequestExecutor` (および `NodeMgr` や `VariableMgr` などの呼び出し元) によって再試行のループカウントとして使用されます。つまり、値 3 は初期試行を含めて最大 3 回の試行を許可します。`TTransportException` の場合、エグゼキューターは接続を再開してこの回数まで再試行します。原因が `SocketTimeoutException` の場合や再開が失敗した場合は再試行しません。各再試行の前に、エグゼキューターはランダムな時間だけ待機してから接続を再開します。待機時間は最初の再試行で 100～200 ミリ秒、以降は再試行ごとに下限と上限がともに倍増し、500～1000 ミリ秒に達するとそれ以上は増えません。これにより、同時に接続を失った複数の呼び出し元が一斉に再接続することを防ぎます。各試行は `thrift_rpc_timeout_ms` で設定された試行ごとのタイムアウトの対象となります。この値を増やすと、一時的な接続障害に対する回復力は向上しますが、全体の RPC レイテンシーとリソース使用量が増加する可能性があります。
- 導入時期：v3.2.0

### `thrift_rpc_strict_mode`

- デフォルト：true
- タイプ：Boolean
- 単位：-
- 変更可能：No
- 説明：Thrift サーバーで使用される TBinaryProtocol の「厳密読み取り」モードを制御します。この値は Thrift サーバーのスタックにある org.apache.thrift.protocol.TBinaryProtocol.Factory に最初の引数として渡され、受信 Thrift メッセージの解析と検証方法に影響します。`true` (デフォルト) の場合、サーバーは厳密な Thrift エンコーディング/バージョンチェックを強制し、設定された `thrift_rpc_max_body_size` 制限を尊重します。`false` の場合、サーバーは非厳密な (レガシー/寛容な) メッセージ形式を受け入れます。これにより、古いクライアントとの互換性は向上する可能性がありますが、一部のプロトコル検証がバイパスされる可能性があります。これは変更不可能であり、相互運用性と解析の安全性に影響するため、稼働中のクラスターでこれを変更する場合は注意してください。
- 導入時期：v3.2.0

### `thrift_rpc_timeout_ms`

- デフォルト：10000
- タイプ：Int
- 単位：Milliseconds
- 変更可能：Yes
- 説明：Thrift RPC 呼び出しのデフォルトのネットワーク/ソケットタイムアウトとして使用されるタイムアウト (ミリ秒単位)。`ThriftConnectionPool` (フロントエンドおよびバックエンドプールで使用) で Thrift クライアントを作成するときに TSocket に渡され、また `ConfigBase`、`LeaderOpExecutor`、`GlobalStateMgr`、`NodeMgr`、`VariableMgr`、`CheckpointWorker` などの場所で RPC 呼び出しのタイムアウトを計算するときに操作の実行タイムアウトに追加されます (例: ExecTimeout*1000 + `thrift_rpc_timeout_ms`)。この値を増やすと、RPC 呼び出しは長いネットワークまたはリモート処理の遅延を許容できます。減らすと、低速なネットワークでのフェイルオーバーが高速化されます。この値を変更すると、Thrift RPC を実行する FE コードパス全体で接続作成と要求の期限に影響します。
- 導入時期：v3.2.0

### `txn_latency_metric_report_groups`

- デフォルト：An empty string
- タイプ：String
- 単位：-
- 変更可能：Yes
- 説明：レポートするトランザクションレイテンシーメトリックグループのコンマ区切りリスト。ロードタイプは監視のために論理グループに分類されます。グループが有効になっている場合、その名前はトランザクションメトリックに「type」ラベルとして追加されます。有効な値: `stream_load`、`routine_load`、`broker_load`、`insert`、および `compaction` (共有データクラスターでのみ利用可能)。例: `"stream_load,routine_load"`。
- 導入時期：v4.0

### `txn_rollback_limit`

- デフォルト：100
- タイプ：Int
- 単位：-
- 変更可能：No
- 説明：ロールバックできるトランザクションの最大数。
- 導入時期：-
