---
displayed_sidebar: docs
description: "StarRocks が提供する多くのシステム変数の設定と変更について説明。"
products: [oss, enterprise, cloud, anywhere]
---

# システム変数


StarRocks は、多くのシステム変数を提供しており、要件に応じて設定や変更が可能です。このセクションでは、StarRocks がサポートする変数について説明します。これらの変数の設定を確認するには、MySQL クライアントで [SHOW VARIABLES](sql-statements/cluster-management/config_vars/SHOW_VARIABLES.md) コマンドを実行します。また、[SET](sql-statements/cluster-management/config_vars/SET.md) コマンドを使用して、変数を動的に設定または変更することもできます。これらの変数は、システム全体でグローバルに、現在のセッションのみで、または単一のクエリ文でのみ有効にすることができます。

StarRocks の変数は、MySQL の変数セットを参照していますが、**一部の変数は MySQL クライアントプロトコルとの互換性のみを持ち、MySQL データベースでは機能しません**。

> **注意**
>
> どのユーザーでも SHOW VARIABLES を実行し、セッションレベルで変数を有効にする権限があります。ただし、SYSTEM レベルの OPERATE 権限を持つユーザーのみが、変数をグローバルに有効にすることができます。グローバルに有効な変数は、現在のセッションとすべての将来のセッションで有効になりますが、他の既存のセッションには影響しません。

## 変数の階層と種類

StarRocks は、グローバル変数、セッション変数、`SET_VAR` ヒントの3種類（レベル）の変数をサポートしています。それらの階層関係は次のとおりです：

* グローバル変数はグローバルレベルで有効であり、セッション変数や `SET_VAR` ヒントによって上書きされることがあります。
* セッション変数は現在のセッションでのみ有効であり、`SET_VAR` ヒントによって上書きされることがあります。
* `SET_VAR` ヒントは、現在のクエリ文でのみ有効です。

## 変数の表示

`SHOW VARIABLES [LIKE 'xxx']` を使用して、すべてまたは一部の変数を表示できます。例：

```SQL
-- システム内のすべての変数を表示。
SHOW VARIABLES;

-- 特定のパターンに一致する変数を表示。
SHOW VARIABLES LIKE '%time_zone%';
```

## 変数の設定

### 変数をグローバルまたは単一のセッションで設定

変数を **グローバルに** または **現在のセッションのみで** 有効に設定できます。グローバルに設定すると、新しい値は現在のセッションとすべての将来のセッションで使用されますが、他の既存のセッションは [REFRESH CONNECTIONS](sql-statements/cluster-management/config_vars/REFRESH_CONNECTIONS.md) を実行するまで元の値を使用します。ただし、以下に示すグローバルにのみ有効な変数は例外で、新しい値はすべてのセッションに即座に反映されます。「現在のセッションのみ」に設定すると、変数は現在のセッションでのみ有効になります。

`SET <var_name> = xxx;` で設定された変数は、現在のセッションでのみ有効です。例：

```SQL
SET query_mem_limit = 137438953472;

SET forward_to_master = true;

SET time_zone = "Asia/Shanghai";
```

`SET GLOBAL <var_name> = xxx;` で設定された変数はグローバルに有効です。例：

```SQL
SET GLOBAL query_mem_limit = 137438953472;
```

以下の変数はグローバルにのみ有効です。単一のセッションで有効にすることはできません。これらの変数には `SET GLOBAL <var_name> = xxx;` を使用する必要があります。単一のセッションでそのような変数を設定しようとすると（`SET <var_name> = xxx;`）、エラーが返されます。

* activate_all_roles_on_login
* character_set_database
* cngroup_low_watermark_cpu_used_permille
* cngroup_low_watermark_running_query_count
* cngroup_resource_usage_fresh_ratio
* cngroup_schedule_mode
* default_rowset_type
* enable_reduce_cast_varchar_expr_sync_type
* enable_reduce_cast_varchar_length_inheritance
* enable_group_level_query_queue
* enable_query_history
* enable_query_queue_load
* enable_query_queue_select
* enable_query_queue_statistic
* enable_table_name_case_insensitive
* enable_tde
* init_connect
* language
* license
* lower_case_table_names
* performance_schema
* query_cache_size
* query_history_keep_seconds
* query_history_load_interval_seconds
* query_queue_concurrency_limit
* query_queue_cpu_used_permille_limit
* query_queue_driver_high_water
* query_queue_driver_low_water
* query_queue_fresh_resource_usage_interval_ms
* query_queue_max_queued_queries
* query_queue_mem_used_pct_limit
* query_queue_pending_timeout_second
* system_time_zone
* version
* version_comment


さらに、変数設定は定数式もサポートしています。例：

```SQL
SET query_mem_limit = 10 * 1024 * 1024 * 1024;
```

```SQL
SET forward_to_master = concat('tr', 'u', 'e');
```

### 単一のクエリ文で変数を設定

特定のクエリに対して変数を設定する必要がある場合があります。`SET_VAR` ヒントを使用することで、単一の文内でのみ有効なセッション変数を設定できます。

StarRocks は、以下の文で `SET_VAR` の使用をサポートしています：

- SELECT
- INSERT (v3.1.12 および v3.2.0 以降)
- UPDATE (v3.1.12 および v3.2.0 以降)
- DELETE (v3.1.12 および v3.2.0 以降)

`SET_VAR` は、上記のキーワードの後にのみ配置され、`/*+...*/` で囲まれます。

例：

```sql
SELECT /*+ SET_VAR(query_mem_limit = 8589934592) */ name FROM people ORDER BY name;

SELECT /*+ SET_VAR(query_timeout = 1) */ sleep(3);

UPDATE /*+ SET_VAR(insert_timeout=100) */ tbl SET c1 = 2 WHERE c1 = 1;

DELETE /*+ SET_VAR(query_mem_limit = 8589934592) */
FROM my_table PARTITION p1
WHERE k1 = 3;

INSERT /*+ SET_VAR(insert_timeout = 86400) */
INTO insert_wiki_edit
    SELECT * FROM FILES(
        "path" = "s3://inserttest/parquet/insert_wiki_edit_append.parquet",
        "format" = "parquet",
        "aws.s3.access_key" = "XXXXXXXXXX",
        "aws.s3.secret_key" = "YYYYYYYYYY",
        "aws.s3.region" = "us-west-2"
);
```

単一の文で複数の変数を設定することもできます。例：

```sql
SELECT /*+ SET_VAR
  (
  query_mem_limit = 515396075520,
  query_timeout=86400,
  batch_size=4096,
  parallel_fragment_exec_instance_num=32
  )
  */ * FROM TABLE;
```

### ユーザーのプロパティとして変数を設定

[ALTER USER](./sql-statements/account-management/ALTER_USER.md) を使用して、セッション変数をユーザーのプロパティとして設定できます。この機能は v3.3.3 からサポートされています。

例：

```SQL
-- ユーザー jack に対してセッション変数 `query_timeout` を `600` に設定。
ALTER USER 'jack' SET PROPERTIES ('session.query_timeout' = '600');
```

## 変数の説明

変数は **アルファベット順** に説明されています。`global` ラベルが付いた変数はグローバルにのみ有効です。他の変数はグローバルまたは単一のセッションで有効にすることができます。

### activate_all_roles_on_login (global)

* **説明**: StarRocks ユーザーが StarRocks クラスタに接続する際に、すべてのロール（デフォルトロールと付与されたロールを含む）を有効にするかどうか。
  * 有効にすると（`true`）、ユーザーのすべてのロールがログイン時にアクティブになります。これは [SET DEFAULT ROLE](sql-statements/account-management/SET_DEFAULT_ROLE.md) で設定されたロールよりも優先されます。
  * 無効にすると（`false`）、SET DEFAULT ROLE で設定されたロールがアクティブになります。
* **デフォルト**: false
* **導入バージョン**: v3.0

セッションで割り当てられたロールをアクティブにしたい場合は、[SET ROLE](sql-statements/account-management/SET_DEFAULT_ROLE.md) コマンドを使用してください。

### ai_topn_pushdown_max_global_limit

* **説明**: 適用条件を満たす AI projection の下でグローバル候補 TopN を使用する SQL `LIMIT` の最大値です。しきい値を超える場合は、フラグメントインスタンスごとにローカル候補 TopN でプルーニングします。`0` はローカルのみのプルーニングを選択し、最適化自体は無効にしません。
* **デフォルト**: 1000
* **データ型**: long
* **範囲**: [0, 9223372036854775807]
* **スコープ**: Session、Global
* **導入バージョン**: v4.2.0

`SET`、`SET GLOBAL`、ステートメント単位の `SET_VAR` ヒントで設定でき、再起動は不要です。戦略の説明と例については、[AI 入力行数の削減](sql-functions/ai-functions/ai_functions.mdx#ai-入力行数の削減) を参照してください。

### ann_params

* **説明**: 近似最近傍（ANN）ベクターインデックス検索のクエリパラメータを指定します。値は、キーと値がともに文字列である JSON オブジェクト文字列です。HNSW は `efsearch`、IVFPQ は `nprobe`、`max_codes`、`scan_table_threshold`、`polysemous_ht`、`range_search_confidence` をサポートします。セッションまたは単一ステートメントに設定できます。例：`SET ann_params = '{"efsearch":"256"}'` または `SET_VAR (ann_params='{"efsearch":"256"}')`。
* **デフォルト**: `""`
* **データ型**: String
* **スコープ**: Session

### array_agg_low_cardinality_optimize

* **説明**: 低カーディナリティの文字列カラムに対する [`array_agg`](sql-functions/array-functions/array_agg.md) に、低カーディナリティ（辞書ベース）最適化を適用するかどうか。`array_low_cardinality_optimize` と `struct_low_cardinality_optimize` も `true` の場合にのみ有効です。
* **デフォルト**: true
* **データ型**: Boolean
* **導入バージョン**: v4.2.0

### array_low_cardinality_optimize

* **スコープ**: Session
* **説明**: オプティマイザが `array<varchar>` カラムを low-cardinality（辞書ベース）のデコードおよび関連最適化の対象として検討するかどうかを制御します。有効にすると、オプティマイザの low-cardinality ルール（例: `DecodeCollector`）は辞書カラムを定義し、型が `varchar` または `array<varchar>` の式に対して辞書デコードを適用することがあります。無効にすると、スカラーの `varchar` カラムのみが対象となり、`array<varchar>` 型はこれらの low-cardinality 最適化によって無視されます。この変数は配列サポートの判定に `DecodeCollector.supportAndEnabledLowCardinality(...)` によって読み取られ、`SessionVariable` の getter/setter を介して公開されます。
* **デフォルト**: `true`
* **タイプ**: boolean
* **導入バージョン**: v3.3.0, v3.4.0, v3.5.0

### auto_increment_increment

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### avro_use_jni_reader

* **スコープ**: Session
* **説明**: Hive などの外部 Catalog にある Avro データをスキャンする際に、JNI ベースの Avro Reader を使用するかどうかを制御します。有効にすると（`true`）、StarRocks は JNI Reader を使用します。無効にすると（`false`）、StarRocks はネイティブ Avro Reader を使用します。現在この変数は主に互換性確保のためのフォールバックとして利用されます。デフォルト値は `false` のため、既定ではネイティブ Avro Reader が使用されます。

  現在の注意点:
  - ネイティブ Avro Reader と JNI Reader は、`CHAR(n)` の挙動について現在は整合しています。この整合は [#73579](https://github.com/StarRocks/starrocks/pull/73579) で反映されており、この点では native と JNI の動作は一致しています。
  - ネイティブ Avro Reader は現在 `null`、`deflate`、`snappy` のみをサポートしており、`bzip2` などその他の codec はサポートしていません。ネイティブ Reader がサポートしていない codec を扱う必要がある場合は、JNI Reader を手動で有効にしてください。
* **デフォルト**: `false`
* **データ型**: boolean
* **導入バージョン**: v4.1.1

### binary_encoding_format

* **スコープ**: Session
* **説明**: StarRocks が MySQL テキスト結果で `BINARY` / `VARBINARY` の値をどのようにエンコードするかを制御します。指定可能な値は `raw`、`hex`、`base64` で、デフォルトは `hex` です。この変数は `binary_encoding_level` と組み合わせて動作します。トップレベルのバイナリ値は MySQL クライアントがそのまま扱える場合がありますが、`ARRAY`、`MAP`、`STRUCT` などのネストした型の中にあるバイナリ値は JSON ライクな文字列として返されるため、表示可能で整った形式を保つには追加のエンコードが必要になることがあります。よりコンパクトな表現が必要な場合は `base64` を、追加エンコードを無効にしたい場合は `raw` を使用します。
* **デフォルト**: `hex`
* **データ型**: String
* **導入バージョン**: v4.1

### binary_encoding_level

* **スコープ**: Session
* **説明**: MySQL テキスト結果でどのバイナリ値をエンコードするかを制御します。指定可能な値は `nested` と `all` で、デフォルトは `nested` です。`nested` は既存互換性のための設定で、`ARRAY`、`MAP`、`STRUCT` などのネストした型の中にあるバイナリ値のみをエンコードし、トップレベルのバイナリ列の挙動は従来のまま維持します。すべてのバイナリ出力を統一した形式にしたい場合は `all` を使用すると、トップレベルのバイナリ値もエンコードされます。`binary_encoding_format = raw` の場合は、ここで `nested` または `all` を指定していても追加のバイナリエンコードは行われないため、ネスト結果の可読性が下がることがあります。
* **デフォルト**: `nested`
* **データ型**: String
* **導入バージョン**: v4.1

### big_query_profile_threshold

* **説明**: 大規模なクエリのしきい値を設定するために使用されます。セッション変数 `enable_profile` が `false` に設定されており、クエリの実行時間が変数 `big_query_profile_threshold` で指定されたしきい値を超えた場合、そのクエリのプロファイルが生成されます。

  注: v3.1.5 から v3.1.7、および v3.2.0 から v3.2.2 では、大規模なクエリのしきい値を設定するために `big_query_profile_second_threshold` を導入しました。v3.1.8、v3.2.3、およびそれ以降のリリースでは、このパラメータは `big_query_profile_threshold` に置き換えられ、より柔軟な設定オプションを提供します。
* **デフォルト**: v3.3.12、v3.4.2、および v3.5.0 以降は `30s`。それ以前のバージョンでは `0` で、この機能は無効です。
* **単位**: 値に時間単位を付けて指定します（例: `30s`、`500ms`、`1m`）。
* **データ型**: 文字列
* **導入バージョン**: v3.1

### blacklist_backup_routing

* **スコープ**: Session
* **説明**: 共有データ（shared-data）モードでは、スキャンに対してプランが優先する compute node が、現在のクエリで利用可能なワーカーに含まれない場合（例：ノードがダウンしている、またはホストの blocklist に載っているなど）、プランナーはバックアップ用の compute node を選ぶ必要があります。この変数は、（プライマリ以外の）候補ノードのうち、バックアップをどのように選ぶかを設定します。`RANDOM` は候補集合から一様乱択でサンプリングします。`CIRCULAR` はプライマリからソート済みの compute node ID のリング上を走査し、最初に見つかった候補ノードを選びます（決定的）。`TABLET_HASH` は tablet とノードのハッシュ（rendezvous hashing）が最大となる候補ノードを選びます。利用できないノードの tablet は他のノードに均等に分散され、同じ tablet はクエリをまたいで常に同じバックアップに送られるため、そのデータは 1 つのバックアップノードにだけキャッシュされます。Colocate スキャンでは、tablet の代わりに Colocation Group とバケットでハッシュを計算するため、グループ内のすべてのテーブルで同じバケットが同じバックアップに送られます。FE 間でも、候補ノードの集合が同じであれば同じ tablet に対して同じバックアップが選ばれます。ロード（例：`INSERT`）が書き込む tablet の compute node が利用できない場合にも、この変数に従ってバックアップが選ばれます。バックアップとして選べるノードは `skip_black_list` にも依存します。デフォルトではホスト blocklist 上のノードは除外されます。`skip_black_list` が `true` の場合、blocklist に載っていても、（例：生存しておりウェアハウスで利用可能など）他の条件を満たせばバックアップとして選ばれることがあります。v4.2.0 以降、デフォルト値は `CIRCULAR` から `TABLET_HASH` に変更されました。
* **デフォルト**: `TABLET_HASH`（v4.2.0 より前のバージョン: `CIRCULAR`）
* **データ型**: String
* **有効な値**: `CIRCULAR`, `RANDOM`, `TABLET_HASH`
* **導入バージョン**: v4.1.1

### broadcast_mem_exceeded_penalty_factor

* **説明**: 各 BE/CN のビルド側の推定サイズがブロードキャストのメモリしきい値を超えた場合に、CPU、メモリ、ネットワークコストへ適用する倍率。`1.0` に設定すると、このペナルティを無効にします。
* **スコープ**: Session, Global
* **デフォルト**: `1000.0`
* **データ型**: Double
* **有効な値**: `[1.0, 1000000.0]` の範囲内の有限数値。この範囲外の値、数値でない値、`NaN`、無限大は拒否されます。
* **導入バージョン**: v4.2.0

`SET`、`SET GLOBAL`、ステートメント単位の `SET_VAR` ヒントで設定できます。例：

```sql
SET broadcast_mem_exceeded_penalty_factor = 10.0;
SET GLOBAL broadcast_mem_exceeded_penalty_factor = 10.0;
```

### broadcast_mem_threshold

* **説明**: オプティマイザがブロードキャストプランにペナルティを適用するビルド側の推定サイズのしきい値。このしきい値は各 BE に送信される推定バイト数に適用され、その値がしきい値を超えるとペナルティを適用します。推定サイズがしきい値と等しい場合はペナルティを適用しません。これはオプティマイザのしきい値であり、実行時のメモリ制限ではありません。`exec_mem_limit` とは独立しており、`broadcast_row_limit` は引き続きブロードキャスト選択の行数チェックを制御します。`0` に設定すると、推定サイズが正のすべてのブロードキャストにペナルティを適用します。
* **スコープ**: Session, Global
* **デフォルト**: `2147483648`（2 GiB）
* **単位**: バイト
* **データ型**: long
* **有効な値**: [0, 9223372036854775807]
* **導入バージョン**: v4.2.0

### catalog

* **説明**: セッションが属するカタログを指定するために使用されます。
* **デフォルト**: default_catalog
* **データ型**: 文字列
* **導入バージョン**: v3.2.4

### cbo_cte_force_reuse_node_count

* **説明**: Common Table Expressions (CTE) に対するオプティマイザのショートカットを制御するセッションスコープの閾値。RelationTransformer.visitCTE 内でプランナは CTE プロデューサーツリーのノード数をカウントします（cteContext.getCteNodeCount）。そのカウントがこの閾値以上かつ閾値が 0 より大きい場合、transformer は CTE の再利用を強制します：プロデューサープランのインライン化／変換をスキップし、事前計算された式マッピング（入力なし）で consume 演算子を構築し、代わりに生成されたカラム参照を使用します。これにより非常に大きな CTE プロデューサーツリーに対するオプティマイザの時間を削減できますが、物理プランの最適性が若干低下する可能性があります。値を `0` に設定すると force-reuse 最適化が無効になります。この変数は SessionVariable に getter/setter があり、セッション単位で適用されます。
* **スコープ**: Session
* **デフォルト**: `2000`
* **タイプ**: int
* **導入バージョン**: v3.5.3

### cbo_cte_reuse

* **説明**: オプティマイザが共通テーブル式（CTE）を再利用して multi-distinct 集計クエリを書き換えることを許可するかを制御します（CBO の CTE 再利用リライト）。有効にすると、プランナー（RewriteMultiDistinctRule）はマルチカラム DISTINCT、スキューした集計、または統計により CTE リライトの方が効率的であると示される場合に CTE ベースのリライトを選択することがあり、`prefer_cte_rewrite` ヒントを尊重します。無効にすると CTE ベースのリライトは許可されず、プランナーは multi-function リライトを試みます。クエリが CTE を必要とする場合（例：マルチカラム DISTINCT や multi-function リライトで扱えない関数など）は、プランナーはユーザーエラーを発生させます。注意：オプティマイザが参照する実際の設定はこのフラグとパイプラインエンジンフラグの論理 AND です — すなわち `isCboCteReuse()` はこの変数と `enablePipelineEngine` の両方を返す必要があるため、`enablePipelineEngine` がオンのときのみ CTE 再利用が有効になります。
* **デフォルト**: `true`
* **タイプ**: Boolean
* **導入バージョン**: `v3.2.0`

### cbo_disabled_rules

* **説明**: 現在のセッションで無効にするオプティマイザルール名のカンマ区切りリスト。各名前は `RuleType` 列挙値に一致する必要があり、無効化できるのは名前が `TF_`（変換ルール）または `GP_`（グループ結合ルール）で始まるルールのみです。セッション変数は `SessionVariable` に格納され（`getCboDisabledRules` / `setCboDisabledRules`）、オプティマイザは `OptimizerOptions.applyDisableRuleFromSessionVariable()` を通じて適用します。同関数はリストを解析し、対応するルールスイッチをクリアしてプランニング時にそれらのルールをスキップします。SET ステートメントを通じて設定された場合、値は検証され、サーバは不明な名前や `TF_`/`GP_` で始まらない名前を明確なエラーメッセージ（例: "Unknown rule name(s): ..." や "Only TF_ ... and GP_ ... can be disabled"）で拒否します。プランナ実行時には不明なルール名は警告とともに無視されます（"Ignoring unknown rule name: ... (may be from different version)" とログに残る）。名前は列挙子識別子と正確に一致する必要があります（大文字小文字を区別）。名前の前後の空白はトリムされ、空のエントリは無視されます。
* **スコープ**: Session
* **デフォルト**: `""` (無効化されたルールなし)
* **データ型**: String
* **導入バージョン**: -

### cbo_enable_low_cardinality_optimize

* **説明**: 低基数最適化を有効にするかどうか。この機能を有効にすると、STRING 列のクエリパフォーマンスが約 3 倍向上します。
* **デフォルト**: true

### cbo_eq_base_type

* **説明**: DECIMAL データと STRING データの間でデータ比較に使用されるデータ型を指定します。デフォルト値は `DECIMAL` であり、VARCHAR も有効な値です。**この変数は `=` および `!=` 比較にのみ有効です。**
* **データ型**: 文字列
* **導入バージョン**: v2.5.14

### cbo_json_v2_dict_opt

* **説明**: JSON v2 のパス書き換えで生成される Flat JSON の文字列サブカラムに対して、低カーディナリティ辞書最適化を有効にするかどうか。有効にすると、オプティマイザはそれらのサブカラムにグローバル辞書を構築・利用し、文字列式、GROUP BY、JOIN などを高速化できます。
* **デフォルト**: true
* **データ型**: Boolean

### cbo_json_v2_rewrite

* **説明**: オプティマイザで JSON v2 のパス書き換えを有効にするかどうか。有効にすると、JSON 関数（`get_json_*` など）を Flat JSON のサブカラムへの直接アクセスに書き換え、述語プッシュダウン、カラムプルーニング、辞書最適化を有効化します。
* **デフォルト**: true
* **データ型**: Boolean

### cbo_max_reorder_node_use_dp

* **説明**: コストベースオプティマイザ（CBO）が DP（動的計画法）join-reorder アルゴリズムを含めるかを制御するセッションスコープの上限です。オプティマイザは join 入力数（MultiJoinNode.atoms.size()）をこの値と比較し、`multiJoinNode.getAtoms().size() <= cbo_max_reorder_node_use_dp` かつ `cbo_enable_dp_join_reorder` が有効な場合にのみ DP reorder を実行または追加します。JoinReorderFactory.createJoinReorderAdaptive（候補アルゴリズムに JoinReorderDP を追加するため）および ReorderJoinRule.transform/rewrite（メモにプランをコピーするときに JoinReorderDP を実行するか決定するため）で使用されます。デフォルト値の 10 は実用的な性能のカットオフを反映しています（コード内コメント: "10 table join reorder takes more than 100ms"）。この設定はオプティマイザの実行時間（DP は高コスト）と大規模な multi-join クエリに対するプラン品質のトレードオフを調整するためにチューニングしてください。`cbo_enable_dp_join_reorder` および 貪欲法の閾値 `cbo_max_reorder_node_use_greedy` と相互作用します。比較は包含比較（`<=`）です。
* **スコープ**: セッション
* **デフォルト**: `10`
* **データタイプ**: long
* **導入バージョン**: `v3.2.0`

### cbo_max_reorder_node_use_exhaustive

* **スコープ**: セッション
* **説明**: CBO における join-reorder アルゴリズム選択の閾値を制御します。オプティマイザはクエリ内の inner/cross join ノードをカウントし、その数がこの値より大きい場合、プランナは transform ベースの（より積極的な）reorder パスを取ります：CTE 統計の収集を強制し、ReorderJoinRule.transform および関連する可換性ルールを呼び出します。カウントがこの値以下の場合、プランナはより安価な join-transformation ルールを適用します（特定の semi/anti-join ケースでは INNER_JOIN_LEFT_ASSCOM_RULE を追加することがあります）。このセッション変数はオプティマイザ（`SPMOptimizer`, `QueryOptimizer`）で参照され、セッションレベルでは `setMaxTransformReorderJoins` を介して設定できます。
* **デフォルト**: `4`
* **データタイプ**: int
* **導入バージョン**: v3.2.0

### cbo_max_reorder_node_use_greedy

* **説明**: コストベースオプティマイザが greedy join-reorder アルゴリズムを検討するマルチジョイン内の結合入力（アトム）の最大数。オプティマイザは候補となるリオーダーアルゴリズムのリストを構築する際にこの制限（`cbo_enable_greedy_join_reorder` と併せて）をチェックします：もし `multiJoinNode.getAtoms().size()` がこの値以下であれば、`JoinReorderGreedy` のインスタンスが追加され実行されます。この変数は `JoinReorderFactory.createJoinReorderAdaptive()` と `ReorderJoinRule` によって、ジョインリオーダー段階での greedy リオーダリングの適用可否を制御するために使用されます。セッションごとに適用され、統計情報が利用可能でかつ greedy が有効な場合に greedy リオーダリングが試行されるかに影響します。多数の結合されたリレーションを含むクエリに対するオプティマイザの時間/複雑度のトレードオフを制御するために調整してください。
* **スコープ**: Session (セッションごとに変更可能)
* **デフォルト**: `16`
* **データタイプ**: long
* **導入バージョン**: v3.4.0, v3.5.0

### cbo_push_down_count_aggregate

* **説明**: `count(*)`/`count(col)` 集約が、既に下方プッシュ可能な `sum`/`max`/`min`/`hll_union`/`bitmap_union`/`percentile_union` と同様に、`PushDownAggregateRule` の Join 配下へのプッシュダウン最適化に参加するかどうかを制御します。有効（デフォルト）の場合、オプティマイザは `count` を `INNER`/`CROSS` Join の片側（Join を跨ぐ count は本質的に直積であり、両側の部分結果の合計からは復元できないため、左側/child-0 側のみ）にある、Join キーのみでグループ化されたより狭い集約へプッシュダウンし、その後既存の `COUNT -> SUM` rollup ロジックで最上位の集約を再構築します。実際に特定のクエリでプッシュダウンが適用されるかどうかは、他のプッシュダウン可能な関数と同様に `cbo_push_down_aggregate_mode` のコストヒューリスティックに依存します。`col` が `CASE WHEN`/`IF()` 分岐に由来する場合、`count(col)` はプッシュダウンされません。これは、`count` にとっては一度も実行されない分岐は `NULL`（`sum` の場合）ではなく `0` に集約される必要があるためです。この変数を無効にすると、`count` を常に Join の上に留める従来の動作に戻ります。
* **スコープ**: Session
* **デフォルト**: `true`
* **データタイプ**: boolean
* **導入バージョン**: v4.2.0

### cbo_use_correlated_predicate_estimate

* **説明**: セッションフラグ。オプティマイザが、複数列にまたがる結合された等価述語の選択率を推定する際に相関を考慮したヒューリスティックを適用するかを制御します。有効（デフォルト）の場合、推定器はプライマリのマルチカラム統計や最も選択的な述語を除く追加列に対して指数減衰重みを適用し、追加述語の乗算的影響を軽減します（重み：追加最大3列に対して 0.5、0.25、0.125）。無効の場合、減衰は適用されず（減衰係数 = 1）、これらの列の完全な選択率を乗算します（より強い独立仮定）。このフラグは StatisticsEstimateUtils.estimateConjunctiveEqualitySelectivity により確認され、マルチカラム統計経路とフォールバック経路の両方で減衰係数を選択するため、CBO が使用するカーディナリティ推定に影響します。
* **スコープ**: Session
* **デフォルト**: `true`
* **タイプ**: boolean
* **導入バージョン**: v3.5.0

### cbo_variant_path_rewrite

* **説明**: Iceberg テーブルへのクエリで、オプティマイザーが定数パスを使う VARIANT パス関数（例: `get_variant_int(v, '$.a.b')`）を、サブフィールドの直接読み取り（`v.a.b`）に書き換えるかどうか。書き換えにより、shredded VARIANT カラムのサブフィールドプルーニングと述語プッシュダウンを利用できます。オブジェクトのフィールド名のみで構成されるパスだけが書き換えられます。
* **デフォルト**: false
* **データ型**: Boolean
* **導入バージョン**: v4.2.0

### character_set_database (global)

* **データ型**: 文字列 StarRocks がサポートする文字セット。UTF8 (`utf8`) のみがサポートされています。
* **デフォルト**: utf8
* **データ型**: 文字列

### collation_server

* **スコープ**: Session
* **説明**: FE がこのセッションに対して MySQL 互換の照合順序動作を提示するために使用するセッションレベルのサーバ照合名。この変数は、FE がクライアントに報告し、`character_set_server` / `collation_connection` / `collation_database` に関連付けられるデフォルトの照合識別子（例: `utf8_general_ci`）を設定します。セッション変数 JSON に永続化されます（SessionVariable#getJsonString / replayFromJson を参照）および変数マネージャーを通じて公開されます（`@VarAttr(name = COLLATION_SERVER)`）、したがって SHOW VARIABLES に表示されセッションごとに変更可能です。値は SessionVariable にプレーンな String として保存され、通常は標準的な MySQL の照合名（例: `utf8_general_ci`, `utf8mb4_unicode_ci`）を保持します。ここでコードは固定列挙型を強制したり追加の検証を行ったりしないため、比較やソートなど照合に敏感な操作の実際の動作は照合名を解釈する下流コンポーネントに依存します。
* **デフォルト**: `utf8_general_ci`
* **データ型**: String
* **導入バージョン**: `v3.2.0`

### computation_fragment_scheduling_policy

* **スコープ**: セッション
* **説明**: 計算フラグメントの実行インスタンスを選択するために使用されるスケジューラポリシーを制御します。有効な値（大文字小文字を区別しない）は次のとおりです:
  * `compute_nodes_only` — フラグメントを compute ノードのみにスケジュールします（デフォルト）。
  * `all_nodes` — compute ノードと従来のバックエンドノードの両方でのスケジューリングを許可します。
  この変数は enum `SessionVariableConstants.ComputationFragmentSchedulingPolicy` によってバックされます。設定されると値は enum に対して検証（大文字化して比較）され、無効な値はエラーを引き起こします（API 経由で設定した場合は `IllegalArgumentException`、SET 文で使用した場合は `SemanticException`）。ゲッターは対応する enum 値を返し、未設定または認識できない場合は `COMPUTE_NODES_ONLY` にフォールバックします。この設定はプラン作成／デプロイ時に FE がフラグメント配置先ノードを選択する方法に影響します。
* **デフォルト**: `COMPUTE_NODES_ONLY`
* **タイプ**: String
* **導入バージョン**: v3.2.7

### connector_io_tasks_per_scan_operator

* **説明**: 外部テーブルクエリ中にスキャンオペレーターによって発行される最大同時 I/O タスク数。値は整数です。現在、StarRocks は外部テーブルをクエリする際に同時 I/O タスクの数を適応的に調整できます。この機能は、デフォルトで有効になっている変数 `enable_connector_adaptive_io_tasks` によって制御されます。
* **デフォルト**: 16
* **データ型**: Int
* **導入バージョン**: v2.5

### connector_scan_use_query_mem_ratio

* **説明**: 外部テーブルをクエリする際に、スキャンオペレーターが使用できるメモリの、クエリメモリ制限に対する最大比率。I/O タスクはファイルを読み取る前に、推定メモリ使用量を予約します。予約できない場合、その I/O タスクは他の I/O タスクがメモリを解放するまで待機します。Parquet および ORC の Native Reader と Paimon の Native Reader では、変数 `enable_connector_adaptive_io_tasks` の設定に関係なくこの制限が適用されます。その他の Reader では、この変数が `true` の場合にのみ適用されます。`0` に設定するとこのチェックは無効になり、I/O タスクの同時実行数はクエリメモリ制限全体に基づいて計算されます。
* **デフォルト**: 0.3
* **データ型**: Double
* **導入バージョン**: v2.5

### connector_sink_compression_codec

* **説明**: Hive テーブルまたは Iceberg テーブルにデータを書き込む際、または Files() でデータをエクスポートする際に使用される圧縮アルゴリズムを指定します。このパラメータは、以下の状況でのみ有効になります：
  * Hive テーブルに `compression_codec` プロパティが存在しない場合。
  * Iceberg テーブルに `write.parquet.compression-codec` プロパティが存在しない場合。
  * `INSERT INTO FILES` に対して `compression` プロパティが設定されていない場合。
* **有効な値**: `uncompressed`, `snappy`, `lz4`, `zstd`, および `gzip`。
* **デフォルト**: uncompressed
* **データ型**: 文字列
* **導入バージョン**: v3.2.3

### connector_sink_shuffle_mode

* **説明**: パーティション化された Iceberg テーブルまたは Hive テーブルにデータを書き込む前に、パーティションカラムでデータをシャッフルするかどうか。シャッフルすると、各パーティションのデータが 1 つのノードで書き込まれるため、生成されるファイルの数が減り、サイズが大きくなります。v4.2.0 以降、この変数は Hive テーブルにも適用されます。有効な値:
  * `force`: 常にシャッフルします。
  * `auto`: 書き込むパーティション数の推定値が 500 以上、または BE ノードと CN ノードの数の 2 倍以上の場合にシャッフルします。
  * `never`: シャッフルしません。
* **デフォルト**: auto
* **データ型**: String
* **導入バージョン**: v4.0.5

### connector_sink_sort_scope

* **説明**: Iceberg テーブルへの書き込み時に、テーブルのソート順に従ってデータをソートする範囲。ソート順が設定された Iceberg テーブルにのみ有効です。有効な値:
  * `none`: ソートしません。
  * `file`: 各ファイル内でソートします。ファイル間でソートキーの範囲が重なるため、ソートキーによるフィルタではファイルをスキップできません。
  * `host`: 各ノードが、自身の書き込むすべてのデータを identity 変換のソートフィールドでソートします。同じ writer が書き込んだファイルはほとんど重ならないため、ソートキーによるフィルタで多くのファイルをスキップできます。異なるノード、または同じノードの異なる writer が書き込んだファイルは重なる場合があります。`file` より多くの CPU とメモリを使用します。
* **デフォルト**: file
* **データ型**: String
* **導入バージョン**: v4.0.6

### connector_sink_target_max_file_size

* **説明**: Hive テーブルまたは Iceberg テーブルにデータを書き込む際、または Files() でデータをエクスポートする際のターゲットファイルの最大サイズを指定します。この制限は厳密ではなく、ベストエフォートで適用されます。
* **単位**: バイト
* **デフォルト**: 1073741824
* **データ型**: Long
* **導入バージョン**: v3.3.0

### count_distinct_column_buckets

* **説明**: グループバイカウントディスティンクトクエリでの COUNT DISTINCT 列のバケット数。この変数は `enable_distinct_column_bucketization` が `true` に設定されている場合にのみ有効です。
* **デフォルト**: 1024
* **導入バージョン**: v2.5

### count_distinct_implementation

* **説明**: `COUNT(DISTINCT expr)` にパラメータが 1 つだけ含まれる場合の関数実装を制御します。使用できる値（大文字と小文字は区別されません）:
  * `default`: `COUNT(DISTINCT expr)` の実装をデフォルトのままにします。オプティマイザは、クエリ形式、統計情報、およびコストに基づいて適切な集計プランを選択します。
  * `multi_count_distinct`: `COUNT(DISTINCT expr)` の実装を `multi_distinct_count` に変更し、正確なカウントを行います。カーディナリティが低い列または中程度の列をカウントする場合、この実装によってシャッフルおよび重複排除のフェーズを 1 つ削減でき、クエリの速度を向上させられる場合があります。ただし、distinct 値を HashSet に保持するため、カーディナリティが高い列を重複排除するとメモリ使用量が過剰になり、OOM が発生する可能性があります。代表的なワークロードで事前に検証せず、この値をグローバルに設定しないでください。
  * `ndv`: `COUNT(DISTINCT expr)` の実装を `ndv(expr)` に変更します。この関数は HyperLogLog を使用するため、メモリ使用量を抑えながら近似結果を返します。
* **デフォルト**: `default`
* **導入バージョン**: v3.3.6、v3.4.0

:::note[`multi_distinct_count` の使用上の注意事項]
`multi_distinct_count()` は正確な結果を返します。

ほとんどのクエリでは、`COUNT(DISTINCT expr)` の使用を推奨します。オプティマイザが適切な集計プランを選択できるように、`count_distinct_implementation` を `default` に設定してください。

カーディナリティが低い列または中程度の列を重複排除する場合は、`multi_distinct_count()` をテストして使用できます。この関数は 2 フェーズの集計を使用するため、シャッフルおよび重複排除のフェーズを 1 つ削減し、パフォーマンスを向上させられる場合があります。ただし、HashSet の状態保持と最終マージによってメモリ使用量が過剰になり、カーディナリティが高い列を重複排除すると OOM が発生する可能性があります。

セッション全体ではなく、特定の `COUNT(DISTINCT expr)` に対してこの実装をテストする場合は、クエリヒントで `count_distinct_implementation` を設定できます。

```SQL
SELECT /*+ SET_VAR(count_distinct_implementation = multi_count_distinct) */
       COUNT(DISTINCT category)
FROM test;
```

この値をヒントで設定した場合、適用対象はパラメータが 1 つの `COUNT(DISTINCT)` のみに限定されます。`COUNT(DISTINCT expr1, expr2)` のような複数列の重複排除式には影響しません。
:::

### custom_query_id (session)

* **説明**: 現在のクエリに外部識別子をバインドするために使用されます。クエリ実行前に `SET SESSION custom_query_id = 'my-query-id';` のように設定できます。クエリ終了後に値はリセットされます。この値は `KILL QUERY 'my-query-id'` に渡すことができます。値は監査ログの `customQueryId` フィールドで確認できます。
* **デフォルト**: ""
* **データタイプ**: String
* **導入バージョン**: v3.4.0

### datacache_sharing_work_period

* **説明**: キャッシュ共有が有効になる期間。各クラスタースケーリング操作の後、キャッシュ共有機能が有効になっている場合、この期間内のリクエストのみが他のノードからキャッシュデータにアクセスしようとします。
* **デフォルト**: 600
* **単位**: Seconds
* **導入バージョン**: v3.5.1

### default_authentication_plugin

* **スコープ**: Session
* **説明**: このセッションのデフォルトの MySQL 認証プラグイン名を指定するセッションスコープの変数です。SessionVariable.defaultAuthenticationPlugin として格納され、サーバーがデフォルトの認証プラグインを告知または使用する必要がある場合（ハンドシェイク時やプラグインが指定されていない場合など）に、StarRocks の MySQL プロトコル互換レイヤーで使用されます。サーバーがサポートする標準的な MySQL 認証プラグイン識別子（例: `mysql_native_password`, `caching_sha2_password`）を受け付けます。この変数はセッション動作にのみ影響し、永続的なユーザーアカウントの認証構成は別途管理されます。関連するセッション変数 `authentication_policy` を参照してください。
* **デフォルト**: `mysql_native_password`
* **データタイプ**: String
* **導入バージョン**: -

### default_rowset_type (global)

コンピューティングノードのストレージエンジンで使用されるデフォルトのストレージ形式を設定するために使用されます。現在サポートされているストレージ形式は `alpha` と `beta` です。

### default_table_compression

* **説明**: テーブルストレージのデフォルト圧縮アルゴリズム。サポートされている圧縮アルゴリズムは `snappy, lz4, zlib, zstd` です。

  CREATE TABLE 文で `compression` プロパティを指定した場合、`compression` で指定された圧縮アルゴリズムが有効になります。

* **デフォルト**: lz4_frame
* **導入バージョン**: v3.0

### default_tmp_storage_engine

* **説明**: セッション変数で、テンポラリテーブル（明示的な `CREATE TEMPORARY TABLE` およびエンジンによって作成される内部/暗黙のテンポラリテーブル）のデフォルトのストレージエンジンを制御します。`SessionVariable.java` に `@VariableMgr.VarAttr` アノテーションで宣言されており、主に MySQL 8.0 互換性のために存在し、MySQL ライクな動作を期待するクライアントやツールがセッションごとに一時テーブルのエンジンを確認または変更できるようにします。この値を変更すると、メモリバックエンドとディスクバックエンドなど、異なるエンジンを尊重するストレージ層でのテンポラリテーブルデータの保存/管理方法に影響します。
* **スコープ**: Session
* **デフォルト**: `InnoDB`
* **データタイプ**: String
* **導入バージョン**: v3.4.2, v3.5.0

### default_view_sql_security

* **説明**: `CREATE VIEW` ステートメントで `SECURITY` 句が指定されていない場合に適用される、デフォルトの SQL SECURITY 特性です。`NONE`（明示的な `SECURITY NONE` 句と同等）はビューを参照する際に実行ユーザーがそのビュー自体に対する `SELECT` 権限を持っていればよく、ビューが参照するテーブルは実行ユーザーに対してチェックされないことを意味します。`INVOKER`（`SECURITY INVOKER` と同等）は実行ユーザーがビューの参照するテーブルに対する `SELECT` 権限も持っている必要があることを意味します。ステートメント内で明示的に指定された `SECURITY NONE` または `SECURITY INVOKER` 句は、常にこの変数より優先されます。この変数は `CREATE VIEW` にのみ影響し、`ALTER VIEW` には影響しません。
* **スコープ**: Session
* **デフォルト**: `NONE`
* **データタイプ**: String
* **有効な値**: `NONE`, `INVOKER`
* **導入バージョン**: v4.2.0

### disable_colocate_join

* **説明**: Colocation Join を有効にするかどうかを制御するために使用されます。デフォルト値は `false` で、機能が有効です。この機能が無効になっている場合、クエリプランニングは Colocation Join を実行しようとしません。
* **デフォルト**: false

### disable_join_reorder

* **スコープ**: Session
* **説明**: コストベースオプティマイザが結合の並べ替え（join reordering）を行うかどうかを制御します。`false`（デフォルト）では、オプティマイザは新しいプランナ経路（`SPMOptimizer` や `QueryOptimizer` に見られる）における論理最適化中に結合並べ替え変換（例：`ReorderJoinRule`、join transformation や outer-join transformation ルール）を適用する場合があります。`true` の場合、結合の並べ替えおよび関連する outer-join reorder ルールはスキップされ、オプティマイザが結合順序を変更することを防ぎます。これは最適化時間を短縮したり、安定／再現可能な結合順序を得たり、CBO の並べ替えが非最適なプランを生成するケースを回避するのに有用です。この設定は `cbo_max_reorder_node`、`cbo_max_reorder_node_use_exhaustive`、`enable_outer_join_reorder` のような他の CBO／セッション制御と相互作用します。
* **デフォルト**: `false`
* **データタイプ**: boolean
* **導入バージョン**: v3.2.0

### disable_spill_to_local_disk

* **説明**: セッションで `true` に設定すると、FE は BE に対してローカルディスクへのスピルを無効にし、代わりにリモートストレージへのスピルに依存するよう指示します（リモートスピルが構成されている場合）。このフラグは `enable_spill` = `true`、`enable_spill_to_remote_storage` = `true`、かつ有効な `spill_storage_volume` が FE によって検出されている場合にのみ意味を持ちます。値は TSpillToRemoteStorageOptions（BE に送信）に `disable_spill_to_local_disk` としてシリアライズされます。リモートスピルが構成されていないか、指定されたストレージボリュームが解決できない場合、この設定は効果を持ちません。注意して使用してください：ローカルディスクへのスピルを無効化するとネットワーク I/O とレイテンシが増加し、信頼性・高性能なリモートストレージを必要とします。
* **スコープ**: Session
* **デフォルト**: false
* **データ型**: boolean
* **導入バージョン**: v3.3.0, v3.4.0, v3.5.0

### div_precision_increment

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### dynamic_overwrite

* **説明**: パーティションテーブルを使用した INSERT OVERWRITE の [Dynamic Overwrite](./sql-statements/loading_unloading/INSERT.md#dynamic-overwrite) セマンティクスを有効にするかどうか。有効な値:
  * `true`: Dynamic Overwrite を有効にします。
  * `false`: Dynamic Overwrite を無効にし、デフォルトのセマンティクスを使用します。
* **デフォルト**: false
* **導入バージョン**: v3.4.0

### dynamic_partition_prune_limit

* **説明**: BE 側の動的パーティションプルーニングで、1 つのパーティションが持つパーティションキーの値の数の上限。FE は各パーティションのパーティションカラムの値の範囲を BE に送信し、BE は実行中にパーティションをプルーニングできます。パーティションキーの値の数がこの上限を超えるパーティションについては、FE は範囲を送信せず、BE はそのパーティションを動的にプルーニングしません。
* **デフォルト**: 4096
* **データ型**: Int
* **導入バージョン**: v4.1.1

### enable_adaptive_sink_dop

* **説明**: データロードの適応並行性を有効にするかどうかを指定します。この機能を有効にすると、システムは INSERT INTO および Broker Load ジョブのロード並行性を自動的に設定し、`pipeline_dop` のメカニズムと同等になります。デフォルトの動作はバージョンによって異なります：
  * v4.2.0 より後のバージョン: デフォルト値は `true` です。永続化されたメタデータにこの変数の値がすでに保存されているクラスタでは、その値が維持されます。たとえば、v2.4 以前からアップグレードされたクラスタでは `false` が維持されます。`SET enable_adaptive_sink_dop = DEFAULT` または `SET GLOBAL enable_adaptive_sink_dop = DEFAULT` を実行すると、クラスタの現在の値が `false` であっても、この変数は `true` に設定されます。
  * v4.2.0 以前: デフォルト値は `false` ですが、新規にデプロイされたクラスタでは初回起動時にこの変数のグローバル値が `true` に設定されます。v2.4 以前からアップグレードされたクラスタでは `false` が維持されます。
* **デフォルト**: true（v4.2.0 以前: false）
* **導入バージョン**: v2.5

### enable_bounded_force_preaggregation

* **説明**: `force_preaggregation` モードのストリーミング事前集計で、ハッシュテーブルが 128 MB を超え集計効果が低い場合、または BE のメモリが逼迫している場合に、部分的に集計された結果を下流に送り、新しいハッシュテーブルを作り直すかどうか。`false` の場合、ハッシュテーブルは事前集計が終わるまで拡張し続けるため、グループキーが分散していると BE がメモリ不足になることがあります。
* **デフォルト**: true
* **タイプ**: Boolean
* **導入バージョン**: -

### enable_bucket_aware_execution_on_lake

* **説明**: データレイク（例：Iceberg テーブル）に対するクエリにおいて、Bucket-aware 実行を有効にするかどうか。この機能を有効にすると、システムはバケット情報を活用してデータシャッフルを削減し、パフォーマンスを向上させることでクエリの実行を最適化します。この最適化は、バケット化されたテーブルにおける Join 操作や集計処理において特に効果的です。
* **デフォルト**: true
* **タイプ**: Boolean
* **導入バージョン**: v4.0

### enable_cbo_based_mv_rewrite
* **説明**: CBO フェーズでマテリアライズドビューの書き換えを有効にするかどうか。これにより、クエリ書き換えの成功率を最大化できます（例：マテリアライズドビューとクエリの結合順序が異なる場合）が、オプティマイザフェーズの実行時間が増加します。
* **デフォルト**: true
* **導入バージョン**: v3.5.5, v4.0.1

### enable_cbo_table_prune

* **説明**: 有効にすると、オプティマイザはメモ最適化中に CBO テーブルプルーニングルール（CboTablePruneRule）を追加して、カーディナリティを保持する結合に対するコストベースのテーブルプルーニングを行います。ルールはオプティマイザ内で条件付きに追加されます（QueryOptimizer.memoOptimize および SPMOptimizer.memoOptimize を参照）— 結合ツリー内の結合ノード数が小さい場合（10 未満の結合ノード）にのみ追加されます。このオプションはルールベースのプルーニング切替 `enable_rbo_table_prune` を補完し、Cost-Based Optimizer が結合処理から不要なテーブルや入力を取り除いてプランと実行の複雑さを軽減できるようにします。プルーニングはプラン形状を変更する可能性があるためデフォルトはオフです。代表的なワークロードで検証してから有効化してください。
* **スコープ**: Session
* **デフォルト**: `false`
* **タイプ**: boolean
* **導入バージョン**: v3.2.0

### enable_color_explain_output

* **スコープ**: Session
* **説明**: テキスト形式の EXPLAIN / PROFILE 出力に ANSI カラーエスケープシーケンスを含めるかどうかを制御します。有効（`true`）のとき、StmtExecutor はセッション設定を explain/profile パイプライン（ExplainAnalyzer への呼び出しを通じて）に渡すため、explain、EXPLAIN ANALYZE、analyze-profile 出力に ANSI 対応端末での可読性を高めるカラー強調表示が含まれます。無効（`false`）のときは ANSI シーケンスなし（プレーンテキスト）で出力され、ログや ANSI をサポートしないクライアント、または出力をファイルにパイプする場合に適しています。これはセッション単位のトグルであり、実行のセマンティクスを変更するものではなく、explain/profile テキストの表示方法のみを変更します。
* **デフォルト**: `true`
* **データタイプ**: boolean
* **導入バージョン**: v3.5.0

### enable_connector_adaptive_io_tasks

* **説明**: 外部テーブルをクエリする際に同時 I/O タスクの数を適応的に調整するかどうか。デフォルト値は `true` です。この機能が有効でない場合、変数 `connector_io_tasks_per_scan_operator` を使用して同時 I/O タスクの数を手動で設定できます。
* **デフォルト**: true
* **導入バージョン**: v2.5

### enable_datacache_async_populate_mode

* **説明**: データキャッシュを非同期モードでポピュレートするかどうか。デフォルトでは、システムは同期モードを使用してデータキャッシュをポピュレートします。つまり、データをクエリしながらキャッシュをポピュレートします。
* **デフォルト**: false
* **導入バージョン**: v3.2.7

### enable_datacache_io_adaptor

* **説明**: Data Cache I/O アダプタを有効にするかどうか。この機能を有効にすると、ディスク I/O 負荷が高い場合にシステムが一部のキャッシュ要求をリモートストレージに自動的にルーティングし、ディスクの負荷を軽減します。
* **デフォルト**: true
* **導入バージョン**: v3.3.0

### enable_datacache_sharing

* **説明**: キャッシュ共有を有効にするかどうか。これを `true` に設定すると、この機能が有効になります。キャッシュ共有は、ネットワークを介して他のノードからキャッシュデータにアクセスすることをサポートするために使用されます。これは、クラスタのスケーリング中にキャッシュが無効になることによって発生するパフォーマンスのジッタを軽減するのに役立ちます。この変数は FE パラメータ `enable_trace_historical_node` が `true` に設定されている場合にのみ有効になります。
* **デフォルト**: true
* **導入バージョン**: v3.5.1

### enable_decimal_cast_precision_check

* **説明**: `DECIMAL(p, s)` への明示的な `CAST` で精度 `p` をチェックするかどうか。有効な場合、桁数が `p` を超えるものの DECIMAL のストレージ型にはまだ収まる値は、ストレージ型の範囲を超える値と同様に NULL になります。SQL モード `ERROR_IF_OVERFLOW` では、代わりにオーバーフローエラーになります。明示的な CAST 内の ARRAY、MAP、STRUCT に含まれる DECIMAL 要素にも適用されます。たとえば `CAST('99999' AS DECIMAL(3, 0))` と `CAST(1234567.89 AS DECIMAL(5, 2))` はどちらも NULL を返します。INSERT やロードで値を列に合わせるための暗黙的な型変換は影響を受けません。桁数が多すぎる値は、引き続き列の範囲チェックで失敗します。`false` に設定すると、従来どおりストレージ型の範囲のみをチェックし、このような CAST は値をそのまま返します。
* **デフォルト**: true
* **データ型**: boolean
* **導入バージョン**: -

### enable_delta_lake_function_predicate_pruning

* **説明**: Delta Lake テーブルの列に関数を適用した述語を、データファイルのスキップに使用するかどうか。StarRocks はこのような述語を列自体の条件に変換します。たとえば `year(dt) = 2024` は `dt >= '2024-01-01' AND dt < '2025-01-01'` に変換され、パーティション値とファイルの列統計情報によってファイルを、Parquet の row group の列統計情報によって row group をスキップできます。対象は `enable_iceberg_function_predicate_pruning` に記載された文字列関数および日付・日時列の関数です。元の述語は引き続き各行に対して評価されます。`false` に設定すると、このようなクエリを従来どおりにプランします。たとえば結果を比較する場合に使用します。
* **デフォルト**: true
* **導入バージョン**: v4.2.1

### enable_distinct_agg_over_window

* **説明**: WINDOW句上の DISTINCT 集約呼び出しを等価な join ベースのプランに変換するオプティマイザのリライトを制御します。有効（`true`、デフォルト）の場合、QueryOptimizer.invoke convertDistinctAggOverWindowToNullSafeEqualJoin は以下を行います:
  * LogicalWindowOperator を含むクエリを検出、
  * project-merge リライトを実行し、論理プロパティを導出、
  * DistinctAggregationOverWindowRule を適用して DISTINCT-OVER-WINDOW パターンを null-safe equality join に変換（プラン形状を変更してさらに push-down や集約最適化を有効にする）、
  * その後 SeparateProjectRule を実行してプロパティを再導出。
  無効（`false`）の場合、オプティマイザはこの変換をスキップし、ウィンドウ上の DISTINCT 集約を変更せずに残します。この設定はセッションスコープで、オプティマイザのリライトフェーズ（QueryOptimizer.convertDistinctAggOverWindowToNullSafeEqualJoin を参照）にのみ影響します。
* **デフォルト**: `true`
* **データタイプ**: boolean
* **導入バージョン**: -

### enable_distinct_column_bucketization

* **説明**: グループバイカウントディスティンクトクエリで COUNT DISTINCT 列のバケット化を有効にするかどうか。クエリ `select a, count(distinct b) from t group by a;` を例にとります。GROUP BY 列 `a` が低基数列で、COUNT DISTINCT 列 `b` が高基数列でデータスキューが激しい場合、パフォーマンスボトルネックが発生します。この状況では、COUNT DISTINCT 列のデータを複数のバケットに分割してデータをバランスさせ、データスキューを防ぐことができます。この変数は、変数 `count_distinct_column_buckets` と一緒に使用する必要があります。

  クエリに `skew` ヒントを追加することで、COUNT DISTINCT 列のバケット化を有効にすることもできます。例：`select a,count(distinct [skew] b) from t group by a;`。

* **デフォルト**: false、つまりこの機能は無効です。
* **導入バージョン**: v2.5

### enable_exchange_sink_buffer_flush

* **説明**: Exchange Sink がシャッフル時に送信前の行をバッファリングするために使用するメモリを制限するかどうか。Exchange Sink は宛先のパイプラインドライバーごとに未満のチャンクを 1 つ保持し、通常はチャンクが満杯になった時点でのみ送信します。この変数が `true` で、1 つのドライバーのこれらのチャンクが BE 設定項目 `exchange_sink_buffer_flush_threshold_bytes` を超えるメモリを保持している場合、直ちに送信されます。`false` に設定すると、そのセッションでは以前の動作に戻ります。
* **デフォルト**: true
* **導入バージョン**: v4.2.0

### enable_fluss_function_predicate_pruning

* **説明**: Fluss テーブルのパーティション列に対する単純な比較ではない述語を、パーティションのプルーニングに使用するかどうか。日付または日時のパーティション列に関数を適用した述語は、列自体の条件に変換されます。たとえば `year(dt) = 2024` は `dt >= '2024-01-01' AND dt < '2025-01-01'` に変換されます。パーティション列のみを参照するその他の決定的な述語、たとえば `substr(category, 1, 1) = 'p'` や `concat(y, m, d) = '20260901'` は、各パーティションの値に対して評価され、確実に偽となる場合にのみそのパーティションをスキップします。元の述語は引き続き各行に対して評価されます。`false` に設定すると、このようなクエリを従来どおりにプランします。たとえば結果を比較する場合に使用します。
* **デフォルト**: true
* **導入バージョン**: v26.3

### enable_force_rule_based_mv_rewrite

* **説明**: オプティマイザのルールベース最適化フェーズで複数テーブルに対するクエリの書き換えを有効にするかどうか。この機能を有効にすると、クエリ書き換えの堅牢性が向上します。ただし、クエリがマテリアライズドビューを見逃した場合、時間消費が増加します。
* **デフォルト**: true
* **導入バージョン**: v3.3.0

### enable_gather_fragment_child_affinity

* **説明**: Gather Fragment（`DataPartition = UNPARTITIONED` の単一インスタンスの結果 Fragment）を、全 BE からのグローバルなラウンドロビンで選択する代わりに、その子 Fragment がすでに使用している BE に配置するかどうか。`labels.location` を使用する共有なしクラスタでは、有効にすると Gather Fragment がクエリの他の部分で使用されていない BE に配置されることを防ぎます。ただし、このパラメータ自体はラベル分離を保証しません。クエリの他の Fragment がラベル範囲外で実行される場合、Gather Fragment もそこで実行される可能性があります。既知のケースには、外部カタログテーブル（Hive や Iceberg など）のスキャン、`LOCALITY` 以外の `choose_execute_instances_mode`、`prefer_compute_node=true`、およびバケットプルーニングを伴う Right/Full Bucket Shuffle Join が含まれます。Gather Fragment に子 Fragment のインスタンスがない場合は、ラウンドロビンにフォールバックします。
* **デフォルト**: false
* **導入バージョン**: v4.2

### enable_gin_filter

* **説明**: クエリ中に[全文逆インデックス](../table_design/indexes/inverted_index.md)を利用するかどうか。
* **デフォルト**: true
* **導入バージョン**: v3.3.0

### enable_global_late_materialization

* **説明**: グローバル遅延マテリアライゼーションを有効にするかどうか。有効にすると、LIMIT を含むクエリ（例: `ORDER BY ... LIMIT`）では、StarRocks はまず結果行の生成に必要なカラムのみを読み取り、LIMIT の適用後に残った行についてのみ他のカラムを読み取ります。大きなテーブルから少数の行を返すクエリで、読み取るデータ量を削減できます。v4.2.0 以降、デフォルト値は `false` から `true` に変更されました。
* **デフォルト**: true（v4.2.0 より前のバージョン: false）
* **データ型**: Boolean
* **導入バージョン**: v4.1.0

### enable_global_late_materialization_cost_based

* **説明**: グローバル遅延マテリアライゼーションを適用するかどうかを、コストに基づいて判断するかどうか。有効にすると、`ORDER BY ... LIMIT` を含むクエリ、または Join の上に LIMIT があるクエリにのみ適用され、さらに遅延するカラムの推定サイズが追加される行 ID カラムより大きいスキャンにのみ適用されます。無効にすると、LIMIT を含むすべてのクエリに適用される可能性があります。`enable_global_late_materialization` が `true` の場合にのみ有効です。
* **デフォルト**: true
* **データ型**: Boolean
* **導入バージョン**: v4.2.0

### enable_global_runtime_filter

グローバルランタイムフィルタ（RF の略）を有効にするかどうか。RF は実行時にデータをフィルタリングします。データフィルタリングは通常、ジョイン段階で発生します。複数テーブルのジョイン中に、述語プッシュダウンなどの最適化を使用してデータをフィルタリングし、ジョインのスキャン行数とシャッフル段階の I/O を削減し、クエリを高速化します。

StarRocks は 2 種類の RF を提供します：ローカル RF とグローバル RF。ローカル RF は Broadcast Hash Join に適しており、グローバル RF は Shuffle Join に適しています。

デフォルト値: `true`、つまりグローバル RF が有効です。この機能が無効になっている場合、グローバル RF は効果を発揮しません。ローカル RF は引き続き機能します。

### enable_group_by_compressed_key

* **説明**: GROUP BY キー列を圧縮するために正確な統計情報を使用するかどうか。有効な値: `true` と `false`。
* **デフォルト**: true
* **導入バージョン**: v4.0

### enable_group_execution

* **説明**: Colocate Group Executionを有効化するかどうか。Colocate Group Executionは物理的なデータ分割を活用する実行パターンであり、固定数のスレッドがそれぞれのデータ範囲を順次処理することで局所性とスループットを向上させます。この機能を有効化するとメモリ使用量を削減できます。
* **デフォルト**: true
* **導入バージョン**: v3.3

### enable_group_level_query_queue (global)

* **説明**: リソースグループレベルの[クエリキュー](../administration/management/resource_management/query_queues.md)を有効にするかどうか。
* **デフォルト**: false、つまりこの機能は無効です。
* **導入バージョン**: v3.1.4

### enable_hive_function_predicate_pruning

* **説明**: Hive または Hudi テーブルの日付または日時の列に関数を適用した述語を、パーティションのプルーニングに使用するかどうか。StarRocks はこのような述語を列自体の条件に変換します。たとえば `year(dt) = 2024` は `dt >= '2024-01-01' AND dt < '2025-01-01'` に変換され、パーティション列ではパーティションをプルーニングし、row group の列統計情報によって row group をスキップできます。対象は `enable_iceberg_function_predicate_pruning` に記載された日付と時刻の関数です。パーティション列のみを参照するその他の決定的な述語、たとえば `concat(y, m, d) = '20260901'` や `p % 2 = 0` は、各パーティションの値に対して評価され、確実に偽となる場合にのみそのパーティションをスキップします。元の述語は引き続き各行に対して評価されます。`false` に設定すると、このようなクエリを従来どおりにプランします。たとえば結果を比較する場合に使用します。
* **デフォルト**: true
* **導入バージョン**: v4.2.1

### enable_iceberg_eq_delete_runtime_filter_pruning

* **説明**: Runtime Filter で Iceberg テーブルの Equality Delete ファイルをスキップできるかどうか。テーブルのパーティション仕様（Partition Spec）が一度も変更されておらず、すべてのパーティションフィールドがクエリで読み取る INT、DATE、または STRING 列の identity 変換である場合に適用されます。この場合、Join がこれらの列に対して生成する Runtime Filter は、除外したパーティションの Equality Delete ファイルをスキップします。`false` に設定すると、すべての Equality Delete ファイルを適用します。たとえば、この変数名を含むエラーでクエリが失敗した場合に使用します。
* **デフォルト**: true
* **導入バージョン**: v4.1.8

### enable_iceberg_function_predicate_pruning

* **説明**: Iceberg テーブルの列に関数を適用した述語を、データファイルのスキップに使用するかどうか。StarRocks はこのような述語を列自体の条件に変換します。たとえば `year(dt) = 2024` は `dt >= '2024-01-01' AND dt < '2025-01-01'` に変換され、列の任意のパーティション変換（`year`、`month`、`day`、`hour`、`truncate`）およびファイルの列統計情報によってファイルをスキップできます。対象は `year()`、`to_date()`、`date()`、`date_trunc()`、`'%Y-%m'` などのゼロ埋め形式の `date_format()`、`datediff()`、`weeks_add()`/`hours_add()`/`minutes_add()`/`seconds_add()` とそれぞれの `_sub` 形式、`year() = ... AND month()/quarter() = ...`、等値比較の `left()`/`substr(s, 1, n)`、および `starts_with()` です。Iceberg のファイルプルーニングでは、セッションのタイムゾーンが UTC や `+05:30` などの固定オフセットである場合、INT または BIGINT 列に対する `CAST(from_unixtime(column) AS DATETIME)` と DATETIME 定数の `=`、`<`、`<=`、`>`、`>=` による比較も対象です。過去にオフセットが変化する名前付きタイムゾーン、入力の型変換、書式やタイムゾーンを指定するオーバーロードは、引き続き行フィルターとして評価されます。元の述語は引き続き各行に対して評価されます。`false` に設定すると、このようなクエリを従来どおりにプランします。たとえば結果を比較する場合に使用します。
* **デフォルト**: true
* **導入バージョン**: v4.2.1

### enable_iceberg_metadata_count

* **説明**: 非推奨であり、効果はありません。既存の `SET` 文が引き続き成功するように、この変数は残されています。Iceberg スキャンは常に、クエリのプランニング中にスナップショットの manifest エントリを読み取らずに、テーブルレベルのメタデータだけから行数を数えます。FE がバックグラウンドで最新スナップショットに対して構築するパーティションサマリー（FE パラメータ `connector_metadata_summary_*` を参照）を使用し、準備ができるまではスナップショットの manifest リストを使用します。各パーティション述語は、すべてのパーティション（または manifest）で全体が保持されるか全体が除外される場合、あるいはパーティションソース列の範囲述語で一部が保持され範囲から推定できる場合はカウントに適用され、それ以外の場合はカウントでは一切使用されず、オプティマイザが推定します。パーティションサマリー上では存続するデータファイルの deletion vector が差し引かれますが、position delete と equality delete ファイルは差し引かれません。列の値分布は ANALYZE 統計から取得し、ない場合はテーブルバージョンが記録する NDV（identity パーティション値、Puffin NDV）のみを使用します。増分読み取りと LIMIT 付きのスキャンではこのカウントは使用されません。これらのスキャンとカウントで答えられないスキャンは、ANALYZE 統計、なければ manifest リストの行数でプランニングされます。
* **スコープ**: セッション
* **デフォルト**: `true`
* **データ型**: boolean

### enable_iceberg_parallel_scan_planning

* **説明**: 複数の Iceberg スキャンを含むクエリで、最初のスキャン範囲を BE に送信する前に、すべてのスキャンのファイルプランニングを同時に開始するかどうか。無効にすると、各スキャンは自分の順番が来たときにファイルをプランニングするため、各スキャンのプランニング時間が積み上がります。Equality Delete ファイルを持つテーブルのスキャンと、スキャン範囲をバッチで送信しないスキャンは影響を受けません。
* **スコープ**: セッション
* **デフォルト**: `true`
* **データ型**: boolean
* **導入バージョン**: -

### enable_iceberg_write_distribution_mode

* **説明**: Iceberg テーブルのプロパティ `write.distribution-mode` が `range` の場合に、INSERT がこのプロパティに従うかどうか。テーブルのソートフィールドがすべて identity 変換を使用し、`connector_sink_sort_scope` が `file` の場合、INSERT は `connector_sink_sort_scope` が `host` のときと同じ方法で書き込みます。さらに `connector_sink_shuffle_mode` が `auto` の場合は、書き込むパーティションが 1 つだけと推定される場合を除き、パーティションカラムでデータをシャッフルします。LIMIT 句を含む INSERT は影響を受けません。ファイル内のみのソートと比べて、書き込みはより多くの CPU とメモリを使用し、パーティションテーブルでは時間が長くなる場合があります。
* **スコープ**: セッション
* **デフォルト**: `false`
* **データ型**: boolean
* **導入バージョン**: -

### enable_incremental_mv

* **説明**: セッションフラグで、サーバーが増分リフレッシュを使用するマテリアライズドビューに対してプランを生成し、インメモリのプランを保持するかを制御します。有効にすると、`MaterializedViewAnalyzer.planMVQuery` はリフレッシュスキームが `IncrementalRefreshSchemeDesc` である create-MV ステートメントに対して処理を行います：ビュークエリの論理・物理プランを構築し、セッションの `enableMVPlanner` フラグを設定します（`setMVPlanner(true)`）。無効にすると、増分リフレッシュ MV のプラン作成はスキップされます。`SessionVariable` の `isEnableIncrementalRefreshMV()` および `setEnableIncrementalRefreshMv(boolean)` からアクセス可能です。
* **スコープ**: セッション（接続ごと）
* **デフォルト**: `false`
* **データ型**: boolean
* **導入バージョン**: v3.2.0

### enable_insert_partial_update

* **説明**：主キーテーブルに対するINSERTステートメントの部分更新を有効化するかどうか。この項目が `true`（デフォルト）に設定されている場合、INSERT ステートメントで指定された列がサブセット（テーブル内のすべての非生成列の数より少ない）であるとき、システムは部分更新を実行し、指定された列のみを更新しながら他の列の既存値を保持します。`false` に設定すると、システムは既存の値を保持する代わりに、指定されていない列に対してデフォルト値を使用します。この機能は、主キーテーブルの特定の列を更新する際に他の列の値に影響を与えない場合に特に有用です。v4.2.1 以降、対象パーティションにこれまで一度もトランザクションがコミットされていない場合、保持すべき既存値が存在しないため、INSERT は未指定の列にデフォルト値を埋める通常の挿入として実行され、部分更新の処理をスキップします。これは未指定の列がすべてそのように埋められる場合（NULL 許容またはデフォルト値があり、AUTO_INCREMENT 列でない）に限られ、INSERT OVERWRITE および明示的トランザクション（`BEGIN ... COMMIT`）内の INSERT には適用されず、部分更新のまま実行されます。他の書き込みが先にそれらのパーティションに到達した場合、その INSERT は自動的に再計画され、部分更新としてもう一度実行されます。
* **デフォルト値**：true
* **導入バージョン**：v3.3.20、v3.4.9、v3.5.8、v4.0.2

### enable_insert_strict

* **説明**: Files() からの INSERT を使用してデータをロードする際に厳密モードを有効にするかどうか。有効な値: `true` および `false`（デフォルト）。厳密モードが有効な場合、システムは資格のある行のみをロードします。不適格な行をフィルタリングし、不適格な行の詳細を返します。詳細は [Strict mode](../loading/strict_mode.md) を参照してください。v3.4.0 より前のバージョンでは、`enable_insert_strict` が `true` に設定されている場合、不適格な行があると INSERT ジョブが失敗します。
* **デフォルト**: true

### max_unknown_string_meta_length (global)

* **説明**: 文字列列の最大長が不明な場合にメタデータで使用するフォールバック長。メタデータの長さが実際より小さいと、一部の BI ツールで空値や切り詰めが発生する可能性があります。`0` 以下は `64` にフォールバックします。有効範囲は `1` ～ `1048576`。
* **デフォルト**: 64
* **データ型**: Int
* **導入バージョン**: v3.5.16, v4.0.9

### enable_reduce_cast_varchar_length_inheritance (global)

* **説明**: `ReduceCastRule` が同一型の `VARCHAR -> VARCHAR` cast を削除する際に、ターゲットの `VARCHAR(N)` 長を保持するかどうかを制御します。これを有効にすると、`CAST(col AS VARCHAR(N))` のような文で prepare と execute の結果セットメタデータを一致させることができます。
* **デフォルト**: false
* **データ型**: Boolean
* **導入バージョン**: v3.5.16, v4.0.9

### enable_reduce_cast_varchar_expr_sync_type (global)

* **説明**: `ReduceCastRule` が同一型の `VARCHAR -> VARCHAR` cast を削除した後、再利用される planner `Expr` の `type` と `originType` を書き換え後の `VARCHAR(N)` に同期するかどうかを制御します。
* **デフォルト**: true
* **データ型**: Boolean
* **導入バージョン**: v3.5.16, v4.0.9

### enable_lake_prepared_physical_split_scan

* **説明**: 共有データクラスタ内のクラウドネイティブ（レイク）テーブルに対して Prepared Physical Split Scan を有効にするかどうか。有効にすると、各セグメントは一度だけプルーニングされ、その Prepared Read State が同一タブレットの Split 子タスク間で共有されるため、大きい、またはデータが偏ったタブレットのスキャンを高速化できます。この最適化はスキャンノードごとに判断され、さらにクラウドネイティブテーブルであることと Query Cache が無効であることを必要とします。共有データクラスタでのみ有効です。
* **デフォルト**: false
* **データ型**: Boolean
* **導入バージョン**: v4.2

### lake_tablet_internal_parallel_skew_split_ratio

* **説明**: Prepared Physical Split scan において、Scan Range 数がすでに Pipeline DOP に達している場合でも、単一の巨大な Lake タブレットを分割できるようにするデータ偏りのしきい値。あるタブレットの行数が、この比率に Driver あたりの理想的な分担（総行数を有効 DOP で割った値）を掛けた値を超えると、そのタブレットは偏ったストラグラーとみなされて分割されます。値が大きいほど分割にはより極端な偏りが必要になり、値が小さいほど積極的に分割します。正の有限な数値である必要があります。`enable_lake_prepared_physical_split_scan` が有効なスキャンにのみ影響し、共有データクラスタでのみ有効です。
* **デフォルト**: 1.5
* **データ型**: Double
* **導入バージョン**: v4.2

### enable_lake_prepared_split_on_dup_table_scan

* **説明**: 同一クエリ内で 2 つ以上の Scan オペレータによってスキャンされるクラウドネイティブ（レイク）テーブル（セルフジョインや、複数回参照されるテーブルなど）に対して、Prepared Physical Split Scan を許可するかどうか。`false`（デフォルト）の場合、そのような重複スキャンは通常のスキャンにフォールバックします。この最適化が Scan ごとに再利用する Prepared Read State を、同一テーブルの兄弟 Scan 間で共有することは安全ではないためです。`true` に設定すると、それらのスキャンを最適化に再度組み込みます。`enable_lake_prepared_physical_split_scan` が有効なスキャンにのみ影響し、共有データクラスタでのみ有効です。
* **デフォルト**: false
* **データ型**: Boolean
* **導入バージョン**: v4.2

### enable_lake_tablet_internal_parallel

* **説明**: 共有データクラスタ内のクラウドネイティブテーブルに対する並列スキャンを有効にするかどうか。
* **デフォルト**: true
* **データ型**: Boolean
* **導入バージョン**: v3.3.0

### enable_list_partition_expression_pruning

* **説明**: リストパーティションを使用する StarRocks テーブルで、パーティション列の式に対する述語をパーティションのプルーニングに使用するかどうか。パーティション列のみを参照する決定的な述語、たとえば `concat(y, m) = '202609'` や `p % 2 = 0` は、各パーティションの値に対して評価され、確実に偽となる場合にのみそのパーティションをスキップします。参照する列に複数の値を持つパーティションはスキップされません。元の述語は引き続き各行に対して評価されます。`false` に設定すると、このようなクエリを従来どおりにプランします。たとえば結果を比較する場合に使用します。
* **デフォルト**: true
* **導入バージョン**: v26.3

### enable_load_profile

* **スコープ**: Session
* **説明**: 有効にすると、FE はロードジョブのランタイムプロファイルの収集を要求し、ロード完了後にロードコーディネータがプロファイルを収集/エクスポートします。ストリームロードの場合、FE は `TQueryOptions.enable_profile = true` を設定し、`stream_load_profile_collect_threshold_second` からの `load_profile_collect_second` をバックエンドに渡します。コーディネータは条件に応じてプロファイル収集を呼び出します（StreamLoadTask.collectProfile() を参照）。実際の振る舞いは、このセッション変数と宛先テーブルのテーブルレベルプロパティ `enable_load_profile` の論理 OR です。収集はさらに `load_profile_collect_interval_second`（FE 側のサンプリング間隔）によって制御され、頻繁な収集を回避します。セッションフラグは `SessionVariable.isEnableLoadProfile()` を介して読み取られ、`setEnableLoadProfile(...)` で接続ごとに設定できます。
* **デフォルト**: `false`
* **データ型**: boolean
* **導入バージョン**: v3.2.0

### enable_local_shuffle_agg

* **説明**: プランナーとコストモデルが、二相／グローバルシャッフル集約の代わりにローカルシャッフルを用いた単一フェーズのローカル集約プラン（Scan -> LocalShuffle -> OnePhaseAgg）を生成することを許可するかを制御します。有効（デフォルト）の場合、オプティマイザとコストモデルは次を行います：
  - Scan と Global Agg の間の SHUFFLE 交換を、単一バックエンド兼コンピュートノードのクラスタでローカルシャッフル + ワンフェーズ集約に置き換えることを許可する（`PruneShuffleDistributionNodeRule` と `EnforceAndCostTask` を参照）、
  - その単一ノードのケースでネットワークコストを無視してワンフェーズプランを優先させる（`CostModel`）。
  置換は `enable_pipeline_engine` が有効でクラスタが単一のバックエンド＋コンピュートノードである場合にのみ検討されます。プランナーは安全でないケース（例：DISTINCT 集約、検出されたデータスキュー、欠落または不明なカラム統計、結合のような複数入力オペレータ、その他のセマンティック制約）ではローカルシャッフル変換を却下します。いくつかのコードパス（INSERT/UPDATE/DELETE のプランナーや MaterializedViewOptimizer）は、一時的にこのセッションフラグを無効化します。これは非クエリシンクや特定のリライトが driver 単位の scan アサインを要求し、ローカルシャッフルでは利用できないためです。
* **スコープ**: セッション
* **デフォルト**: `true`
* **データ型**: boolean
* **導入バージョン**: v3.2.0

### enable_low_cardinality_optimize_for_union_all

* **説明**: UNION ALL に低カーディナリティ最適化を適用するかどうか。有効にすると、StarRocks は UNION ALL の各入力にある低カーディナリティの文字列カラムのグローバル辞書をマージし、UNION ALL の出力カラムを辞書エンコードのまま保持します。マージ後の辞書が FE 設定項目 `low_cardinality_threshold` で設定されたしきい値を超える場合、マージは行われません。
* **デフォルト**: true
* **データ型**: Boolean
* **導入バージョン**: v4.2.0

### enable_materialized_view_agg_pushdown_rewrite

* **説明**: マテリアライズドビュークエリ書き換えのための集計プッシュダウンを有効にするかどうか。`true` に設定されている場合、集計関数はクエリ実行中に Scan Operator にプッシュダウンされ、Join Operator が実行される前にマテリアライズドビューによって書き換えられます。これにより、Join によるデータ拡張が軽減され、クエリパフォーマンスが向上します。この機能のシナリオと制限の詳細については、[Aggregation pushdown](../using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views.md#aggregation-pushdown) を参照してください。
* **デフォルト**: false
* **導入バージョン**: v3.3.0

### enable_materialized_view_for_insert

* **説明**: StarRocks が INSERT INTO SELECT 文でクエリを書き換えることを許可するかどうか。
* **デフォルト**: false、つまりそのようなシナリオでのクエリ書き換えはデフォルトで無効です。
* **導入バージョン**: v2.5.18, v3.0.9, v3.1.7, v3.2.2

### enable_materialized_view_text_match_rewrite

* **説明**: テキストベースのマテリアライズドビュー書き換えを有効にするかどうか。この項目が `true` に設定されている場合、オプティマイザはクエリを既存のマテリアライズドビューと比較します。マテリアライズドビューの定義の抽象構文ツリーがクエリまたはそのサブクエリと一致する場合、クエリは書き換えられます。
* **デフォルト**: true
* **導入バージョン**: v3.2.5, v3.3.0

### enable_materialized_view_union_rewrite

* **説明**: マテリアライズドビューのユニオン書き換えを有効にするかどうか。この項目が `true` に設定されている場合、マテリアライズドビューの述語がクエリの述語を満たさない場合、システムは UNION ALL を使用して述語を補完しようとします。
* **デフォルト**: true
* **導入バージョン**: v2.5.20, v3.1.9, v3.2.7, v3.3.0

### enable_metadata_profile

* **説明**: Iceberg Catalog のメタデータ収集クエリに対して Profile を有効にするかどうか。
* **デフォルト**: true
* **導入バージョン**: v3.3.3

### enable_multicolumn_global_runtime_filter

マルチカラムグローバルランタイムフィルタを有効にするかどうか。デフォルト値: `false`、つまりマルチカラムグローバル RF は無効です。

ジョイン（Broadcast Join および Replicated Join を除く）に複数の等値ジョイン条件がある場合：

* この機能が無効な場合、ローカル RF のみが機能します。
* この機能が有効な場合、マルチカラムグローバル RF が有効になり、パーティション by 句に `multi-column` を含みます。

### enable_mv_planner

* **スコープ**: Session
* **説明**: 有効にすると、現在のセッションに対して Materialized View (MV) planner モードを有効にします。このモードではオプティマイザは以下のように動作します：
  - 通常の join 実装ルール（QueryOptimizer）ではなく、`context.getRuleSet().addRealtimeMVRules()` を通じた MV 固有のルールセットを使用します。
  - stream 実装ルールが適用されることを許可します（`StreamImplementationRule.check` は MV planner がオンのときのみ true を返します）。
  - 論理プラン変換時の scan/operator 構築を変更します（例：RelationTransformer は MV planner が有効な場合、ネイティブテーブル/マテリアライズドビューに対して `LogicalBinlogScanOperator` を選択します）。
  - 一部の標準変換を無効化またはバイパスします（例：`SplitMultiPhaseAggRule.check` は MV planner がオンのとき false を返します）。
  Materialized view のプラン生成コード（MaterializedViewAnalyzer）は MV プランニング作業の前後でこのフラグを設定します（プランニング前に true にし、終了後に false に戻す）ので、主に MV プラン生成とテスト用を意図しています。このセッション変数を設定しても、影響は現在のセッションのオプティマイザ動作にのみ及びます。
* **デフォルト**: `false`
* **データ型**: boolean
* **導入バージョン**: v3.2.0

### enable_not_in_subquery_ignore_null

* **スコープ**: Session
* **説明**: `WHERE <expr> NOT IN (<subquery>)` で `NULL` を無視するかどうか。デフォルトでは、`NOT IN` は SQL 標準に従います。`NULL` との比較結果は不明となるため、行の値またはサブクエリが返す値が `NULL` で、比較対象の他の列に異なるものがない場合、その行は除外されます。`true` に設定すると、`NULL` はどの値とも等しくないものとして扱われます。サブクエリが返す `NULL` は無視され、値が `NULL` の行は返されます。たとえば `1 NOT IN (2, NULL)`（値はサブクエリが返すもの）の場合、デフォルトでは行が除外され、`true` に設定すると行が残ります。この場合、クエリは通常の Left Anti Join として実行され、Broadcast Join だけでなく Shuffle Join も使用できるため、サブクエリが多くの行を返す場合に大幅に高速になる可能性があります。**データに `NULL` が含まれる場合、クエリ結果が変わります。** この変数は、`WHERE` 句で `AND` によって結合された条件としての `NOT IN` サブクエリにのみ適用されます。`SELECT` リストや `OR` 内の `NOT IN`、および値リストを指定した `NOT IN` には適用されません。非同期マテリアライズドビューは、この変数のセッション値もグローバル値も使用しません。代わりに、マテリアライズドビューの作成時にプロパティ `session.enable_not_in_subquery_ignore_null` を設定してください。作成後にこのプロパティを変更することはできません。設定が異なるクエリは、このような `NOT IN` を含むマテリアライズドビューによって書き換えられません。
* **デフォルト**: `false`
* **データ型**: boolean
* **導入バージョン**: -

### enable_paimon_function_predicate_pruning

* **説明**: Paimon テーブルの列に関数を適用した述語を、データのプルーニングに使用するかどうか。日付または日時の列に関数を適用した述語、または文字列列に前方一致の関数を適用した述語は、列自体の条件に変換されます。たとえば `year(dt) = 2024` は `dt >= '2024-01-01' AND dt < '2025-01-01'` に変換され、Paimon はこれによりパーティションとファイルをスキップします。対象は `enable_iceberg_function_predicate_pruning` に記載された文字列関数および日付・日時列の関数です。文字列、整数、または日付型のパーティション列のみを参照するその他の決定的な述語、たとえば `concat(y, m, d) = '20260901'` は、各パーティションの値に対して評価され、確実に偽となる場合にのみそのパーティションの split をスキップします。元の述語は引き続き各行に対して評価されます。`false` に設定すると、このようなクエリを従来どおりにプランします。たとえば結果を比較する場合に使用します。
* **デフォルト**: true
* **導入バージョン**: v26.3

### enable_parallel_merge

* **説明**: ソートの Parallel Merge を有効にするかどうか。この機能を有効にすると、ソートのマージフェーズでマージ操作に複数のスレッドが使用されます。
* **デフォルト**: true
* **導入バージョン**: v3.3

### enable_parquet_reader_bloom_filter

* **デフォルト**: true
* **データ型**: Boolean
* **単位**: -
* **説明**: Parquet ファイルの読み込み時にブルームフィルターの最適化を有効にするかどうか。
  * `true` (デフォルト): Parquet ファイルの読み込み時にブルームフィルタの最適化を有効にする。
  * `false`: Parquet ファイルの読み込み時にブルームフィルターの最適化を有効にしない。
* **導入バージョン**: v3.5.0

### enable_parquet_reader_page_index

* **デフォルト**: true
* **データ型**: Boolean
* **単位**: -
* **説明**: Parquet ファイルの読み込み時にページインデックスの最適化を有効にするかどうか。
  * `true` (デフォルト): Parquet ファイルの読み込み時にページインデックスの最適化を有効にする。
  * `false`: Parquet ファイルの読み込み時にページインデックスの最適化を有効にしない。
* **導入バージョン**: v3.5.0

### enable_partition_hash_join

* **説明**: 適応型 Partition Hash Join を有効にするかどうか。
* **デフォルト**: true
* **導入バージョン**: v3.4

### enable_per_bucket_optimize

* **説明**: バケット化計算を有効化するかどうか。この機能を有効にすると、第 1 段階の集計をバケット順に計算でき、メモリ使用量を削減できます。
* **デフォルト**: true
* **導入バージョン**: v3.0

### enable_phased_scheduler

* **説明**: マルチフェーズスケジューリングを有効にするかどうか。マルチフェーズスケジューリングを有効にすると、フラグメントは依存関係に基づいてスケジューリングされます。例えば、システムはまず Shuffle Join の Build side のフラグメントをスケジュールし、次に Probe side のフラグメントをスケジュールします（注：ステージごとのスケジュールとは異なり、フェーズごとのスケジュールは依然として MPP 実行モード下で実行されます）。マルチフェーズスケジューリングを有効にすると、多数のUNION ALLクエリにおけるメモリ使用量を大幅に削減できます。
* **デフォルト**: false
* **導入バージョン**: v3.3

### enable_pipeline_engine

* **説明**: パイプライン実行エンジンを有効にするかどうかを指定します。`true` は有効を示し、`false` は無効を示します。デフォルト値: `true`。
* **デフォルト**: true

### enable_plan_advisor

* **説明**: 遅いクエリや手動でマークされたクエリに対するクエリフィードバック機能を有効にするかどうか。
* **デフォルト**: true
* **導入バージョン**: v3.4.0

### enable_predicate_reorder

* **スコープ**: Session
* **説明**: 有効にすると、オプティマイザは論理／物理プランの書き換え時に AND（連言）述語に対して Predicate Reorder ルールを適用します。ルールは `Utils.extractConjuncts` を使って連言の各項を抽出し、`DefaultPredicateSelectivityEstimator` で各項の選択性を推定し、推定選択性の昇順（制約の緩いものを先）で項を並べ替えて新しい `CompoundPredicateOperator`（AND）を構成します。オペレータが複数の項を持つ `CompoundPredicateOperator` の場合にのみルールは実行されます。統計は子の `OptExpression` の統計から取得され、`PhysicalOlapScanOperator` の場合は `GlobalStateMgr.getCurrentState().getStatisticStorage()` からカラム統計を取得します。子の統計が欠けておりスキャンが OLAP スキャンでない場合、ルールは並べ替えをスキップします。セッション変数は `SessionVariable.isEnablePredicateReorder()` を通じて公開され、`enablePredicateReorder()` および `disablePredicateReorder()` のヘルパーメソッドがあります。
* **デフォルト**: false
* **データタイプ**: boolean
* **導入バージョン**: v3.2.0

### enable_profile

* **説明**: クエリのプロファイルを分析のために送信するかどうかを指定します。デフォルト値は `false` で、プロファイルは必要ありません。

  デフォルトでは、クエリエラーが BE で発生した場合にのみプロファイルが FE に送信されます。プロファイルの送信はネットワークオーバーヘッドを引き起こし、高い並行性に影響を与えます。

  クエリのプロファイルを分析する必要がある場合、この変数を `true` に設定できます。クエリが完了した後、現在接続されている FE のウェブページ（アドレス：`fe_host:fe_http_port/query`）でプロファイルを表示できます。このページには、その FE にキャッシュされている最新のプロファイルが、FE 設定項目 `profile_info_reserved_num`（デフォルト: 500）で指定された件数まで表示されます。

* **デフォルト**: false

### enable_explain_in_profile

* **スコープ**: Session
* **説明**: この変数が `true` で、かつクエリに対してプロファイルが生成される場合、実行された計画の `EXPLAIN COSTS` テキストがプロファイルの `Summary` セクション内に `ExplainPlan` というキーで埋め込まれます。これにより、稼働中のクラスターにアクセスできない状態で保存済みのプロファイル成果物だけを使ってスロークエリを切り分ける際に、ランタイムメトリクスと並べてオプティマイザーの基数推定、列統計、述語、ランタイムフィルター宣言、および全体の計画コストを確認できます。

  プロファイルに埋め込まれる計画は、他の永続化される SQL 成果物と同じ非機密化制御に従います。`FILES(...)` などに含まれる資格情報リテラルは常に編集され、述語や射影のリテラルは、クラスター全体の FE 設定 `enable_sql_desensitize_in_log` またはセッション変数 `enable_desensitize_explain` のいずれかが有効な場合にダイジェスト形式で表示されます。
* **デフォルト**: false
* **データ型**: boolean

### profile_log_latency_threshold_ms

* **スコープ**: Session
* **説明**: FE が `fe.profile.log` にプロファイルを書き込むための最小クエリレイテンシ（ミリ秒）。実行時間がこの値以上の場合にのみプロファイルを記録します。`-1`（デフォルト）に設定すると、FE 設定の `profile_log_latency_threshold_ms` が使用されます。`0` に設定するとすべてのプロファイルを記録します。正の値（例: `1000`）に設定すると、レイテンシがその値（ミリ秒）以上のクエリのみを記録します。このセッション変数で接続ごとにクラスタ全体の設定を上書きできます。
* **デフォルト**: -1
* **データ型**: long
* **単位**: ミリ秒
* **導入バージョン**: v4.2

### enable_query_cache

* **説明**: Query Cache 機能を有効にするかどうかを指定します。有効な値: true および false。`true` はこの機能を有効にし、`false` はこの機能を無効にします。この機能が有効な場合、[Query Cache](../using_starrocks/caching/query_cache.md#application-scenarios) の適用シナリオで指定された条件を満たすクエリに対してのみ機能します。
* **デフォルト**: false
* **導入バージョン**: v2.5

### enable_query_queue_load (global)

* **説明**: ロードタスクのクエリキューを有効にするためのブール値。
* **デフォルト**: false

### enable_query_queue_select (global)

* **説明**: SELECT クエリのクエリキューを有効にするかどうか。
* **デフォルト**: false

### enable_query_queue_statistic (global)

* **説明**: 統計クエリのクエリキューを有効にするかどうか。
* **デフォルト**: false

### enable_query_tablet_affinity

* **説明**: 同じタブレットに対する複数のクエリを固定レプリカに向けるかどうかを制御するためのブール値。

  クエリするテーブルに多数のタブレットがあるシナリオでは、この機能によりクエリパフォーマンスが大幅に向上します。なぜなら、タブレットのメタ情報とデータがメモリにより迅速にキャッシュされるからです。

  ただし、ホットスポットタブレットがある場合、この機能はクエリパフォーマンスを低下させる可能性があります。なぜなら、クエリを同じ BE に向けるため、高い並行性シナリオで複数の BE のリソースを十分に活用できなくなるからです。

* **デフォルト**: false、つまりシステムは各クエリに対してレプリカを選択します。
* **導入バージョン**: v2.5.6, v3.0.8, v3.1.4, および v3.2.0

### enable_query_trigger_analyze

* **デフォルト**: true
* **タイプ**: Boolean
* **説明**: 外部テーブルに対してクエリトリガー ANALYZE タスクを有効化するかどうか。
* **導入バージョン**: v3.4.0

### enable_rbo_table_prune

* **説明**: セッションで有効にすると、オプティマイザは現在のセッションでカーディナリティを保持する結合に対してルールベース（RBO）によるテーブルプルーニングを適用します。オプティマイザは一連のリライトおよびプルーニングステップ（パーティションプルーニング、project のマージ/分離、`UniquenessBasedTablePruneRule`、結合順序入れ替え、`RboTablePruneRule`）を実行して不要なテーブルスキャンの候補を除去し、結合における走査パーティション/行数を削減します。このオプションを有効にすると、論理ルールのリライト実行中に競合する変換を避けるために結合同値性導出（`context.setEnableJoinEquivalenceDerive(false)`）が無効化されます。プルーニングフローは、`enable_table_prune_on_update` が設定されている場合に UPDATE 文に対して `PrimaryKeyUpdateTableRule` を追加で実行することがあります。ルールは、クエリがプルーニング可能な結合を含む場合にのみ実行されます（`Utils.hasPrunableJoin(tree)` でチェックされます）。
* **スコープ**: Session
* **デフォルト**: `false`
* **タイプ**: boolean
* **導入バージョン**: v3.2.0

### enable_runtime_adaptive_dop

* **スコープ**: Session
* **説明**: セッションで有効にすると、planner と fragment builder はランタイムの adaptive DOP をサポートするパイプライン対応フラグメントに対して、実行時に adaptive degree-of-parallelism を使用するようマークします。このオプションは `enable_pipeline_engine` が true で、かつ（v4.2.1 以降）spill が有効でないときのみ有効になります。`enable_spill` が true の場合、またはステートメント自体が spill を有効にする場合（例：`enable_connector_sink_spill` が有効な状態で Iceberg、Hive、FILES() テーブルに書き込む場合）は、ランタイム adaptive DOP は使用されません。有効にするとフラグメントはプラン構築中に `enableAdaptiveDop()` を呼び出すようになり、ランタイム上の影響があります：join の probe はすべての build フェーズが完了するのを待つ可能性があり（これは `group_execution` の動作と衝突します）、ランタイム adaptive DOP を有効にするとパイプラインレベルの multi-partitioned runtime filters が無効になります（setter は `enablePipelineLevelMultiPartitionedRf` をクリアします）。このフラグはクエリプロファイルに記録され、セッション単位で切り替えることができます。
* **デフォルト**: `false`
* **データ型**: boolean
* **導入バージョン**: v3.2.0

### enable_runtime_filter_scan_range_pruning

* **スコープ**: Session
* **説明**: 外部テーブルスキャンのデータファイルの scan range を BE に送る前に、join の runtime filter によって除外されるファイルを FE がスキップするかどうか。外部テーブルの scan range はバッチで送られます。broadcast join の runtime filter がスキャンに到着すると、BE はあるバッチへの応答でそのフィルターの最小値と最大値を FE に報告し、FE は以降のバッチのうち、その列の値（identity パーティションの値またはファイルの列の上下限）がそれと重ならないファイルをスキップします。フィルターを通過できる値を持たないファイルだけがスキップされるため、クエリ結果は変わりません。Iceberg テーブルの整数、DATE、DATETIME、文字列（VARCHAR）の列に適用されます。`enable_dynamic_prune_scan_range` を `false` に設定しても無効になります。
* **デフォルト**: `true`
* **データ型**: boolean
* **導入バージョン**: v4.2.1

### enable_scan_datacache

* **説明**: Data Cache 機能を有効にするかどうかを指定します。この機能が有効になると、StarRocks は外部ストレージシステムから読み取ったホットデータをブロックにキャッシュし、クエリと分析を加速します。詳細については、[Data Cache](../data_source/data_cache/data_cache.md) を参照してください。バージョン 3.2 より前では、この変数は `enable_scan_block_cache` として名前が付けられていました。
* **デフォルト**: true
* **導入バージョン**: v2.5

### enable_short_circuit

* **説明**: クエリのショートサーキットを有効にするかどうか。デフォルト: `false`。`true` に設定されている場合、クエリが条件を満たすとき（クエリがポイントクエリであるかどうかを評価するための条件）、WHERE 句の条件列がすべての主キー列を含み、WHERE 句の演算子が `=` または `IN` の場合、クエリはショートサーキットを取ります。
* **デフォルト**: false
* **導入バージョン**: v3.2.3

### enable_sleep_function

* **スコープ**: Session、Global
* **説明**: `sleep()` が実際にスリープするかどうか。`false` に設定すると、`sleep(n)` はスリープせずに通常の結果（`true`、引数が `NULL` の場合は `NULL`）をすぐに返します。`WHERE` 句の `sleep()` は行ごとに実行され、クエリ全体の間スキャンスレッドを占有します。アプリケーション経由で注入された SQL がすべての BE のスキャンスレッドを停滞させるのを防ぐため、管理者は `SET GLOBAL enable_sleep_function = false` を実行できます。他のグローバル変数と同様に、新しい値は現在のセッションと新しいセッションにのみ適用されます。既存の接続（アプリケーションの接続プール内の接続など）にも適用するには、[REFRESH CONNECTIONS](sql-statements/cluster-management/config_vars/REFRESH_CONNECTIONS.md) を実行します。すでに実行中のステートメントには影響しません。
* **デフォルト**: `true`
* **データ型**: boolean

### enable_sort_aggregate

* **説明**: ソートされたストリーミングを有効にするかどうかを指定します。`true` はソートされたストリーミングが有効で、データストリーム内のデータをソートします。
* **デフォルト**: false
* **導入バージョン**: v2.5

### enable_spill

* **説明**: 中間結果のスピルを有効にするかどうか。デフォルト: `false`。`true` に設定されている場合、StarRocks はクエリ内の集計、ソート、またはジョインオペレーターを処理する際にメモリ使用量を削減するために中間結果をディスクにスピルします。
* **デフォルト**: false
* **導入バージョン**: v3.0

v4.2.1 以降、集計のスピルが有効な場合、MAP や MAP を含む ARRAY/STRUCT など、ソートできないグループ化キーには、`spill_partitionwise_agg` が `false` でもハッシュ分割による partitionwise スピルが自動的に使用されます。ソート可能なグループ化キーは、引き続きこの設定に従います。

### enable_spill_to_remote_storage

* **説明**: 中間結果をオブジェクトストレージにスピルするかどうか。`true` に設定されている場合、StarRocks はローカルディスクの容量制限に達した後、`spill_storage_volume` で指定されたストレージボリュームに中間結果をスピルします。詳細については、[Spill to object storage](../administration/management/resource_management/spill_to_disk.md#preview-spill-intermediate-result-to-object-storage) を参照してください。
* **デフォルト**: false
* **導入バージョン**: v3.3.0

### enable_spm_rewrite

* **説明**: SQL Plan Manager (SPM) クエリ改写を有効にするかどうか。有効にすると、StarRocks は自動的にクエリを拘束されたクエリプランに改写し、クエリのパフォーマンスと安定性を向上させます。
* **デフォルト**: false

### enable_strict_order_by

* **説明**: ORDER BY で参照される列名が曖昧であるかどうかをチェックするために使用されます。この変数がデフォルト値 `TRUE` に設定されている場合、次のようなクエリパターンに対してエラーが報告されます：クエリの異なる式で重複したエイリアスが使用され、このエイリアスが ORDER BY のソートフィールドでもある場合、例：`select distinct t1.* from tbl1 t1 order by t1.k1;`。このロジックは v2.3 およびそれ以前と同じです。この変数が `FALSE` に設定されている場合、緩やかな重複排除メカニズムが使用され、そのようなクエリを有効な SQL クエリとして処理します。
* **デフォルト**: true
* **導入バージョン**: v2.5.18 および v3.1.7

### enable_sync_materialized_view_rewrite

* **説明**: 同期マテリアライズドビューに基づくクエリの書き換えを有効にするかどうか。
* **デフォルト**: true
* **導入バージョン**: v3.1.11, v3.2.5

### enable_table_prune_on_update

* **説明**: セッションレベルのブールで、オプティマイザが UPDATE 文に対して主キー固有のテーブルプルーニング規則を適用するかどうかを制御します。有効にすると、QueryOptimizer（pruneTables ステージ中）が `PrimaryKeyUpdateTableRule` を呼び出して更新プランを書き換え／プルーニングし、主キー更新パターンに対するプルーニングを改善する可能性があります。このフラグは rule-based/CBO によるテーブルプルーニングが有効な場合にのみ効果があります（`enable_rbo_table_prune` を参照）。デフォルトで無効になっているのは、この変換がデータレイアウトやプランの形状（例：OlapTableSink のバケットシャッフルレイアウト）を変える可能性があり、同時更新時に正確性や性能の後退を引き起こす恐れがあるためです。
* **デフォルト**: `false`
* **データタイプ**: boolean
* **導入バージョン**: v3.2.4

### enable_tablet_internal_parallel

* **説明**: タブレットの適応並列スキャンを有効にするかどうか。この機能を有効にすると、複数のスレッドを使用してタブレットをセグメントごとにスキャンし、スキャンの並行性を高めることができます。
* **デフォルト**: true
* **導入バージョン**: v2.3

### enable_tablet_pre_split

* **説明**: サンプリングベースのタブレット事前分割（Sample-Based Tablet Pre-Split）に対するセッション単位のオプトアウト。FE Config ゲート（`enable_tablet_pre_split_for_*`）を主たるオン／オフスイッチとして機能させるため、既定値は `true` です。特定のセッションの取り込みに干渉させたくない場合は `false` に設定してください。事前分割が実行されるには、対応する Config フラグとこのセッション変数の両方が `true` である必要があります。
* **デフォルト**: true
* **導入バージョン**: v4.1.0

### enable_topn_runtime_filter

* **説明**: TopN Runtime Filter を有効にするかどうか。この機能を有効にすると、ORDER BY LIMIT クエリに対して動的に Runtime Filter が構築され、Scan 段階にプッシュダウンされてフィルタリングに利用されます。
* **デフォルト**: true
* **導入バージョン**: v3.3

### enable_ukfk_opt

* **説明**: Unique-Key / Foreign-Key (UK/FK) に基づく変換と統計の拡張に対するオプティマイザのサポートを有効にします。有効にすると、オプティマイザは `UKFKConstraintsCollector` を実行して一番下から（bottom‑up に）ユニークキーおよび外部キー制約を収集し、それらを計画ノード（OptExpressions）に付加します。収集された制約は `PruneUKFKJoinRule`（結合の UK 側をプルーニングしたり、述語を UK から FK 列へ書き換え、外部結合の場合に IS NULL チェックを追加する）や `PruneUKFKGroupByKeysRule`（UK/FK 関係から導出される冗長な GROUP BY キーを削除する）などの変換ルールで利用されます。収集された UK/FK 情報は `StatisticsCalculator` において UK‑FK ジョインの結合基数推定をより厳密にするためにも使われ、より精密な場合はデフォルトの推定を置き換えることがあります。これらの最適化は宣言されたスキーマ制約に依存し、プランの形状や述語の配置を変更する可能性があるため、デフォルトは保守的に `false` です。
* **デフォルト**: `false`
* **スコープ**: セッション
* **データタイプ**: boolean
* **導入バージョン**: v3.2.4

### enable_union_child_subfield_pushdown

* **説明**: UNION の上位からプッシュダウンするサブフィールド式がない場合でも、各ブランチを走査し、ブランチ内の JSON または複合型のサブフィールド式をプッシュダウンできるようにします。たとえば、ブランチ内の JOIN の上にある JSON 抽出式からスキャンのアクセスパスを生成できます。対応するサブフィールドのプルーニング最適化を有効にする必要があります。`false` に設定すると、このブランチ走査のみ以前の動作に戻ります。UNION の上位からの既存のサブフィールド式のプッシュダウンや、UNION を含まないクエリの最適化は無効になりません。選択されたパスは `EXPLAIN VERBOSE` の `ColumnAccessPath` または `ExtendedColumnAccessPath` で確認できます。
* **デフォルト**: `true`
* **データ型**: Boolean
* **スコープ**: Session

### enable_vector_index_refine

* **説明**: 量子化ベクターインデックスが返した候補について、元のベクトルから正確な距離を再計算し、再順位付けするかどうかを指定します。IVFPQ、および `sq4`、`sq8`、`pq` 量子化器を使用する HNSW インデックスに適用されます。量子化されていない HNSW インデックス（`quantizer = flat`）には影響しません。有効にすると結果の精度が向上する可能性がありますが、I/O と計算コストが増加します。`EXPLAIN` の `Refine: ON/OFF` で有効かどうかを確認できます。
* **デフォルト**: `false`
* **データ型**: Boolean
* **スコープ**: Session
* **導入バージョン**: v4.2.0

### enable_view_based_mv_rewrite

* **説明**: ビューに基づくマテリアライズドビューのクエリ書き換えを有効にするかどうか。この項目が `true` に設定されている場合、ビューは統一されたノードとして使用され、クエリのパフォーマンスを向上させるために自身に対するクエリを書き換えます。この項目が `false` に設定されている場合、システムはビューに対するクエリを物理テーブルまたはマテリアライズドビューに対するクエリに書き換えます。
* **デフォルト**: false
* **導入バージョン**: v3.1.9, v3.2.5, v3.3.0

### enable_wait_dependent_event

* **説明**: パイプラインが、同じフラグメント内で依存するオペレーターの実行が完了するまで待機するかどうか。例えば、Left Join クエリにおいて、この機能が有効になっている場合、Probe side オペレーターは Build side オペレーターの実行が完了するまで待機し、その後実行を開始します。この機能を有効にするとメモリ使用量を削減できますが、クエリの遅延が増加する可能性があります。ただし、CTE で再利用されるクエリの場合、この機能を有効にするとメモリ使用量が増加する可能性があります。
* **デフォルト**: false
* **導入バージョン**: v3.3

### enable_write_hive_external_table

* **説明**: Hive の外部テーブルにデータをシンクすることを許可するかどうか。
* **デフォルト**: false
* **導入バージョン**: v3.2

### event_scheduler

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### forward_to_leader

一部のコマンドがリーダー FE に転送されて実行されるかどうかを指定するために使用されます。エイリアス: `forward_to_master`。デフォルト値は `false` で、リーダー FE に転送されません。StarRocks クラスタには複数の FE があり、そのうちの 1 つがリーダー FE です。通常、ユーザーは任意の FE に接続してフル機能の操作を行うことができます。ただし、一部の情報はリーダー FE にのみ存在します。

SHOW FRONTENDS、SHOW BACKENDS、および SHOW COMPUTE NODES は、この変数に関係なく常にリーダー FE に転送されます。

この変数に影響を受けるコマンドは次のとおりです：

* SHOW BROKER: リーダー FE に転送すると、ユーザーは起動時間と最終ハートビート情報を表示できます。

* SHOW TABLET

* SHOW RESOURCES

* ADMIN SHOW REPLICA DISTRIBUTION

* ADMIN SHOW REPLICA STATUS: リーダー FE に転送すると、ユーザーはリーダー FE のメタデータに保存されているタブレット情報を表示できます。通常、タブレット情報は異なる FE のメタデータで同じであるべきです。エラーが発生した場合、この方法を使用して現在の FE とリーダー FE のメタデータを比較できます。

* ADMIN SHOW TABLET STATUS

* ADMIN SHOW AUTOMATED CLUSTER SNAPSHOT

* Show PROC: リーダー FE に転送すると、ユーザーはメタデータに保存されている PROC 情報を表示できます。これは主にメタデータの比較に使用されます。一部の PROC パス（`/transactions` や `/routine_loads` など）は、この変数に関係なく常にリーダー FE に転送されます。

### global_late_materialization_max_fetch_ops

* **説明**: グローバル遅延マテリアライゼーションがクエリプランに追加できる Fetch オペレーターの最大数。Fetch オペレーターは、遅延したカラムを行 ID で読み取ります。この上限に達すると、残りの遅延カラムはスキャンで直接読み取られます。
* **デフォルト**: 4
* **データ型**: Int
* **導入バージョン**: v4.2.0

### global_late_materialization_max_limit

* **説明**: グローバル遅延マテリアライゼーションの LIMIT のしきい値。遅延したカラムは、LIMIT がこの値より小さいオペレーターの上でのみ読み取られるため、読み取る行数は最大でもこの値になります。クエリにこの値より小さい LIMIT を持つオペレーターがない場合、カラムは遅延されません。
* **デフォルト**: 4096
* **データ型**: Int
* **導入バージョン**: v4.2.0

### group_concat_max_len

* **説明**: [group_concat](sql-functions/string-functions/group_concat.md) 関数によって返される文字列の最大長。
* **デフォルト**: 1024
* **最小値**: 4
* **単位**: 文字
* **データ型**: Long

### group_execution_max_groups

* **説明**: Group Execution で許可されるグループの最大数。分割の粒度を制限し、過剰なグループ数によるスケジューリングのオーバーヘッドを防ぐために使用されます。
* **デフォルト**: 128
* **導入バージョン**: v3.3

### group_execution_min_scan_rows

* **説明**: Group Execution におけるグループごとの最小処理行数。
* **デフォルト**: 5000000
* **導入バージョン**: v3.3

### hash_join_push_down_right_table

* **説明**: ジョインクエリで右テーブルに対するフィルタ条件を使用して左テーブルのデータをフィルタリングできるかどうかを制御するために使用されます。これにより、クエリ中に処理する必要のあるデータ量を削減できます。
* **デフォルト**: `true` は操作が許可され、システムが左テーブルをフィルタリングできるかどうかを決定します。`false` は操作が無効です。デフォルト値は `true` です。

### historical_nodes_min_update_interval

* **説明**: ヒストリカルノード記録の2回の更新の間の最小間隔。クラスタのノードが短期間で頻繁に変更される場合（つまり、この変数で設定された値未満）、いくつかの中間状態は有効なヒストリカルノードスナップショットとして記録されません。ヒストリカルノードは、クラスタのスケーリング中に適切なキャッシュノードを選択するためのキャッシュ共有機能の主な基盤となります。
* **デフォルト**: 600
* **単位**: Seconds
* **導入バージョン**: v3.5.1

### init_connect (global)

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### innodb_read_only

* **説明**: セッションレベルのフラグ（MySQL 互換）で、セッションの InnoDB 読み取り専用モードを示します。この変数は `SessionVariable.java` の Java フィールド `innodbReadOnly` として宣言およびセッションに保存され、`isInnodbReadOnly()` および `setInnodbReadOnly(boolean)` を介してアクセス可能です。SessionVariable クラスはフラグを保持するだけであり、実際の強制（InnoDB テーブルへの書き込み/DDL の防止やトランザクション動作の変更など）は、このセッションフラグを参照すべきトランザクション／ストレージ／認可レイヤー側で実装する必要があります。現在のセッション内で読み取り専用の意図を伝えるために、この変数を使用してください。
* **スコープ**: Session
* **デフォルト**: `true`
* **データ型**: boolean
* **導入バージョン**: v3.2.0

### insert_max_filter_ratio

* **説明**: Files() からの INSERT の最大エラー許容率。データ品質が不十分なためにフィルタリングされるデータレコードの最大比率です。不適格なデータレコードの比率がこのしきい値に達すると、ジョブは失敗します。範囲: [0, 1]。
* **デフォルト**: 0
* **導入バージョン**: v3.4.0

### insert_timeout

* **説明**: INSERT ジョブのタイムアウト時間。単位: 秒。v3.4.0 以降、`insert_timeout` は INSERT に関与する操作（例: UPDATE、DELETE、CTAS、マテリアライズドビューのリフレッシュ、統計収集、PIPE）に適用され、`query_timeout` を置き換えます。
* **デフォルト**: 14400
* **導入バージョン**: v3.4.0

### interactive_timeout

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### io_tasks_per_scan_operator

* **説明**: スキャンオペレーターによって発行される同時 I/O タスクの数。この値を増やすと、HDFS や S3 などのリモートストレージシステムにアクセスする際のレイテンシーが高い場合に役立ちます。ただし、値が大きいとメモリ消費が増加します。
* **デフォルト**: 4
* **データ型**: Int
* **導入バージョン**: v2.5

### jit_level

* **説明**: 式の JIT コンパイルが有効になるレベル。有効な値:
  * `1`: システムはコンパイル可能な式に対して適応的に JIT コンパイルを有効にします。
  * `-1`: JIT コンパイルはすべてのコンパイル可能な非定数式に対して有効です。
  * `0`: JIT コンパイルは無効です。この機能にエラーが発生した場合、手動で無効にすることができます。
* **デフォルト**: 1
* **データ型**: Int
* **導入バージョン**: -

### k_factor

* **説明**: クエリの `LIMIT` にこの値を掛け、各 Segment が返すベクターインデックス候補数を決定します。`1` より大きい値は、複数 Segment の候補をマージした後の再現率を向上させる可能性がありますが、インデックス検索、メモリ、および後続処理のコストが増加します。最終的な候補数は少なくとも `1` に調整されます。
* **デフォルト**: `1`
* **データ型**: Double
* **スコープ**: Session

### lake_bucket_assign_mode

* **説明**: External Catalog（データレイク）内のテーブルに対するクエリにおけるバケット割り当てモード。Colocate または Bucket Shuffle Join のフラグメントにおける External Catalog テーブルのスキャンにのみ適用され、StarRocks の内部テーブル（共有データクラスタのクラウドネイティブテーブルを含む）には影響しません。この変数は、クエリ実行中に Bucket-aware 実行が有効になった際に、バケットがワーカーノードにどのように割り当てられるかを制御します。有効な値:
  * `balance`: ワーカーノードにバケットを均等に割り当て、バランスの取れたワークロードとより良いパフォーマンスを実現します。
  * `elastic`: 一貫性ハッシュを使用してバケットをワーカーノードに割り当て、弾力的な環境においてより良い負荷分散を実現できます。
* **デフォルト**: balance
* **タイプ**: String
* **導入バージョン**: v4.0

### language (global)

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### license (global)

* **説明**: StarRocks のライセンスを表示します。
* **デフォルト**: Apache License 2.0

### load_mem_limit

インポート操作のメモリ制限を指定します。デフォルト値は 0 で、タスクごとの制限は設定されず、インポートは各 BE ノード上のすべてのロードプロセスのメモリ制限（BE 設定項目 `load_process_max_memory_limit_percent` および `load_process_max_memory_limit_bytes`）のみによって制限されます。

クエリとインポートの両方を含む `INSERT` 操作では、クエリ部分のメモリ制限は `query_mem_limit` によって、インポート部分のメモリ制限は `load_mem_limit` によって設定されます。

Broker Load も、ジョブプロパティ `load_mem_limit` が指定されていない場合はこの変数を使用します。Broker Load では、この値はジョブのクエリ部分とインポート部分の両方を制限します。Stream Load は代わりに HTTP ヘッダー `load_mem_limit` を使用します。Routine Load はこの変数を使用しません。

### log_rejected_record_num (v3.1 以降)

ログに記録できる不適格なデータ行の最大数を指定します。有効な値: `0`、`-1`、および任意の非ゼロ正の整数。デフォルト値: `0`。

* 値 `0` は、フィルタリングされたデータ行がログに記録されないことを指定します。
* 値 `-1` は、フィルタリングされたすべてのデータ行がログに記録されることを指定します。
* 非ゼロ正の整数 `n` は、フィルタリングされたデータ行が各 BE で最大 `n` 行までログに記録されることを指定します。

### low_cardinality_optimize_v2

* **スコープ**: Session
* **説明**: 非推奨であり、効果はありません。レガシーな low-cardinality リライト（`AddDecodeNodeForDictStringRule`）は削除され、`cbo_enable_low_cardinality_optimize` が有効な場合、オプティマイザは常に `LowCardinalityRewriteRule` を使用します。既存の `SET` 文が引き続き成功するように、この変数は残されています。
* **デフォルト**: `true`
* **タイプ**: boolean
* **導入バージョン**: v3.3.0, v3.4.0, v3.5.0

### lower_case_table_names (global)

MySQL クライアント互換性のために使用されます。実際の用途はありません。StarRocks のテーブル名は大文字小文字を区別します。

### materialized_view_rewrite_mode (v3.2 以降)

非同期マテリアライズドビューのクエリ書き換えモードを指定します。有効な値:

* `disable`: 非同期マテリアライズドビューの自動クエリ書き換えを無効にします。
* `default`（デフォルト値）: 非同期マテリアライズドビューの自動クエリ書き換えを有効にし、オプティマイザがコストに基づいてクエリをマテリアライズドビューを使用して書き換えるかどうかを決定します。クエリが書き換えられない場合、ベーステーブルのデータを直接スキャンします。
* `default_or_error`: 非同期マテリアライズドビューの自動クエリ書き換えを有効にし、オプティマイザがコストに基づいてクエリをマテリアライズドビューを使用して書き換えるかどうかを決定します。クエリが書き換えられない場合、エラーが返されます。
* `force`: 非同期マテリアライズドビューの自動クエリ書き換えを有効にし、オプティマイザがマテリアライズドビューを使用してクエリを書き換えることを優先します。クエリが書き換えられない場合、ベーステーブルのデータを直接スキャンします。
* `force_or_error`: 非同期マテリアライズドビューの自動クエリ書き換えを有効にし、オプティマイザがマテリアライズドビューを使用してクエリを書き換えることを優先します。クエリが書き換えられない場合、エラーが返されます。

### materialized_view_subquery_text_match_max_count

* **説明**: クエリのサブクエリがマテリアライズドビューの定義と一致するかどうかをシステムがチェックする最大回数を指定します。
* **デフォルト**: 4
* **導入バージョン**: v3.2.5, v3.3.0

### max_allowed_packet

* **説明**: JDBC 接続プール C3P0 との互換性のために使用されます。この変数は、クライアントとサーバー間で送信できるパケットの最大サイズを指定します。
* **デフォルト**: 33554432 (32 MB)。クライアントが "PacketTooBigException" を報告する場合、この値を増やすことができます。
* **単位**: バイト
* **データ型**: Int

### max_array_length

* **スコープ**: Session
* **説明**: 配列関数が生成する配列に含まれる要素の最大数です。関数がこの上限を超える配列を生成した場合、巨大な配列を返す代わりにクエリが失敗します。`0` または負の値を指定すると制限なしになります。この上限は配列を生成するすべての関数を対象としていますが、現時点では [array_agg](sql-functions/array-functions/array_agg.md) のみがチェックします。
* **デフォルト**: 0
* **タイプ**: Long
* **導入バージョン**: v4.2

### max_pipeline_dop

* **スコープ**: Session
* **説明**: パイプラインエンジンの degree-of-parallelism (DOP) に対するセッションごとの上限。動作:
  * `enable_pipeline_engine` が有効で `pipeline_dop` が明示的に設定されていない（0 以下ではない）場合にのみ適用されます。`pipeline_dop` が 0 より大きい場合、この変数は無視され `pipeline_dop` が直接使用されます。
  * `pipeline_dop` が 0 以下（アダプティブ/デフォルトモード）のとき、実際の実行 DOP は min(`max_pipeline_dop`, BackendResourceStat が返すバックエンドのデフォルト DOP) として計算されます。パイプラインの sink に対しては同じロジックで sink のデフォルト DOP が使用されます。
  * `max_pipeline_dop` が 0 以下の場合、追加の上限は適用されずバックエンドのデフォルト DOP が使用されます。
  * 目的: コア数が非常に多いマシンでスケジューリングによる負荷増を回避するため、自動計算された並列度に上限をかけること。
* **デフォルト**: `64`
* **データ型**: int
* **導入バージョン**: v3.2.0

### max_pushdown_conditions_per_column

* **説明**: 列に対してプッシュダウンできる述語の最大数。
* **デフォルト**: -1、`be.conf` ファイルの値が使用されることを示します。この変数が 0 より大きい値に設定されている場合、`be.conf` の値は無視されます。
* **データ型**: Int

### max_scan_key_num

* **説明**: 各クエリによってセグメント化されるスキャンキーの最大数。
* **デフォルト**: -1、`be.conf` ファイルの値が使用されることを示します。この変数が 0 より大きい値に設定されている場合、`be.conf` の値は無視されます。

### metadata_collect_query_timeout

* **説明**: Iceberg Catalog メタデータ収集クエリのタイムアウト時間。
* **単位**: 秒
* **デフォルト**: 60
* **導入バージョン**: v3.3.3

### nested_mv_rewrite_max_level

* **説明**: クエリ書き換えに使用できるネストされたマテリアライズドビューの最大レベル。
* **値の範囲**: [1, +∞)。値 `1` は、ベーステーブルに作成されたマテリアライズドビューのみがクエリ書き換えに使用できることを示します。
* **デフォルト**: 3
* **データ型**: Int

### net_buffer_length

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### net_read_timeout

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### net_write_timeout

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### new_planner_optimize_timeout

* **説明**: クエリオプティマイザのタイムアウト時間。オプティマイザがタイムアウトすると、エラーが返され、クエリが停止され、クエリパフォーマンスに影響を与えます。この変数をクエリに基づいて大きな値に設定するか、StarRocks の技術サポートに連絡してトラブルシューティングを行うことができます。タイムアウトは、クエリにジョインが多すぎる場合に発生することがあります。
* **デフォルト**: 3000
* **単位**: ms

### ngram_search_support_utf8

* **説明**: [`ngram_search`](sql-functions/string-functions/ngram_search.md) および `ngram_search_case_insensitive` が、バイトではなく UTF-8 文字単位で n-gram を計算するかどうか。中国語やキリル文字などの非 ASCII テキストの類似度を正しく計算するには、`true` に設定します。
* **デフォルト**: false
* **データ型**: Boolean
* **導入バージョン**: v4.2.0

### one_tablet_opt_max_tablet_rows

* **説明**: クエリが 1 つの Tablet のみをスキャンする場合、StarRocks は集計を 1 フェーズで実行し、Shuffle を省略して結果を返すことができます。Tablet の行数がこのしきい値を超えると、通常は分散プランを使用します。範囲分散テーブルで範囲キーとソートキーの先頭列が同じ場合、StarRocks はその列のヒストグラムから対象範囲の行数を推定します。推定行数が 1,048,576 行以下で、かつこのしきい値以下であれば、単一 Tablet 最適化を適用できます。利用可能なヒストグラムがない場合は、Tablet 全体の行数で判断します。`-1` に設定すると、行数のチェックを無効にします。
* **デフォルト**: 10000000
* **データ型**: Long
* **導入バージョン**: v4.2

### optimizer_materialized_view_timelimit

* **説明**: マテリアライズドビューの書き換えルールが消費できる最大時間を指定します。しきい値に達すると、このルールはクエリ書き換えに使用されません。
* **デフォルト**: 1000
* **単位**: ms
* **導入バージョン**: v3.1.9, v3.2.5

### orc_use_column_names

* **説明**: StarRocks が Hive から ORC ファイルを読み取る際に列がどのように一致するかを指定するために使用されます。デフォルト値は `false` で、ORC ファイル内の列は Hive テーブル定義内の順序位置に基づいて読み取られます。この変数が `true` に設定されている場合、列は名前に基づいて読み取られます。
* **デフォルト**: false
* **導入バージョン**: v3.1.10

### paimon_global_index_mode

* **説明**: スキャン計画中に Paimon Global Index の述語を評価する場所を制御します。値の大文字と小文字は区別されません。
  * `off`: オプティマイザーによる統計収集を含め、Global Index を無効にします。通常のパーティションおよびファイルのプルーニングは使用できます。
  * `local`: FE 内の Paimon Java SDK を使用し、テーブルの `global-index.enabled` 設定に従います。
  * `auto`: 対応するスカラー BTree インデックスファイル情報を BE/CN に送信して評価し、返された bitmap を Java SDK に渡してデータ分割を生成します。分散評価が利用できない場合や失敗した場合は、bitmap を分割計画に適用する際の失敗も含め、元の述語と同じスナップショットで新しいデータスキャンを計画します。統計収集を含め、SDK による自動インデックス評価は無効になります。
  * `distributed`: `auto` と同じ分散評価パスを使用し、インデックスの検出、検証、実行、結果収集、bitmap の適用で発生したエラーを呼び出し元に返します。利用可能なインデックス述語がないスキャンでは、SDK の自動インデックス評価を無効にした通常のデータ計画を使用します。
* **デフォルト**: auto
* **データ型**: String
* **導入バージョン**: v4.2.1
* **制限**: 分散評価は、互換性のあるキー schema と完全なインデックスカバレッジを持つ、main ブランチの data evolution テーブルのスナップショット読み取りが対象です。最大 4096 シャード、シャードごとのシリアライズ済み bitmap は最大 1 MiB。FE の収集予算はクエリのメモリ制限の 8 分の 1、上限 64 MiB です。シリアライズ済みバイト数と候補行数を保守的に制限します。カバレッジ、予算、行フィルター、列マスキングの検証によって分散評価が拒否される場合があります。`auto` は Global Index によるプルーニングを使わない通常のデータ計画にフォールバックし、`distributed` はエラーを呼び出し元に返します。クエリのキャンセル、外側のタイムアウト、またはフォールバックスキャンの失敗で計画を停止します。
* **診断**: External Trace に `PaimonGlobalIndex.Mode`、`PaimonGlobalIndex.Evaluate`、`PaimonGlobalIndex.ValidateCoverage`、`PaimonGlobalIndex.Result`、`PaimonGlobalIndex.Fallback` を記録します。metadata profile が有効な場合、ネイティブ scanner のインデックスオープン、評価、シリアライズ時間、バイト数、ファイルシステム I/O カウンターを確認できます。

### paimon_reader_mode

* **説明**: Paimon テーブルで使用する Reader を制御します。有効な値は `AUTO`、`JNI`、`NATIVE` で、大文字と小文字は区別されません。

  * `AUTO`: StarRocks が適切な Reader を自動的に選択します。
  * `JNI`: JNI 経由で Paimon Java Reader を使用します。
  * `NATIVE`: 対応可能な場合は StarRocks ファイル Reader を使用し、それ以外は対応可能な paimon-cpp Reader を必要とします。JNI にフォールバックせず、対応できない場合はエラーになります。
  * `paimon_force_jni_reader=true` は `JNI` の選択と同等で、この変数の設定より優先されます。
* **デフォルト**: AUTO
* **データ型**: String
* **導入バージョン**: v4.2

### parallel_exchange_instance_num

上位ノードが実行プランで下位ノードからデータを受け取るために使用するエクスチェンジノードの数を設定するために使用されます。デフォルト値は -1 で、エクスチェンジノードの数は下位ノードの実行インスタンスの数と等しいことを意味します。この変数が 0 より大きく、下位ノードの実行インスタンスの数より小さい場合、エクスチェンジノードの数は設定値と等しくなります。

分散クエリ実行プランでは、上位ノードには通常、下位ノードの実行インスタンスからデータを受け取るための 1 つ以上のエクスチェンジノードがあります。通常、エクスチェンジノードの数は下位ノードの実行インスタンスの数と等しいです。

集計クエリシナリオで、集計後にデータ量が大幅に減少する場合、この変数を小さい値に変更してリソースオーバーヘッドを削減することができます。例として、重複キーテーブルを使用して集計クエリを実行することが挙げられます。

### parallel_fragment_exec_instance_num

各 BE でノードをスキャンするために使用されるインスタンスの数を設定するために使用されます。デフォルト値は 1 です。

この変数は、パイプラインエンジンが無効（`enable_pipeline_engine` が `false`）の場合にのみ有効です。パイプラインエンジンが有効な場合（デフォルト）、StarRocks はこの変数をクエリの並行性の設定に使用しません。代わりに [pipeline_dop](#pipeline_dop) を使用してください。唯一の例外として、`enable_adaptive_sink_dop` が `false` の場合、INSERT INTO、UPDATE、DELETE ジョブのシンク並行性はこの変数の値に設定されます。

クエリプランは通常、一連のスキャン範囲を生成します。このデータは複数の BE ノードに分散されています。BE ノードには 1 つ以上のスキャン範囲があり、デフォルトでは各 BE ノードのスキャン範囲セットは 1 つの実行インスタンスによって処理されます。マシンリソースが十分な場合、この変数を増やして、より多くの実行インスタンスがスキャン範囲を同時に処理できるようにすることで効率を向上させることができます。

スキャンインスタンスの数は、上位レベルの他の実行ノード（集計ノードやジョインノードなど）の数を決定します。したがって、クエリプラン実行全体の並行性を高めます。この変数を変更することで効率を向上させることができますが、値が大きいとマシンリソース（CPU、メモリ、ディスク IO など）が多く消費されます。

### parallel_merge_late_materialization_mode

* **説明**: ソートの Parallel Merge の遅延マテリアライゼーションモード。有効な値：
  * `AUTO`
  * `ALWAYS`
  * `NEVER`
* **デフォルト**: `AUTO`
* **導入バージョン**: v3.3

### partial_update_mode

* **説明**: 部分更新のモードを制御するために使用されます。有効な値:

  * `auto`（デフォルト）: システムは UPDATE 文と関与する列を分析して部分更新のモードを自動的に決定します。
  * `column`: 部分更新にカラムモードを使用します。これは、少数の列と多数の行を含む部分更新に特に適しています。

  詳細については、[UPDATE](sql-statements/table_bucket_part_index/UPDATE.md#partial-updates-in-column-mode-since-v31) を参照してください。
* **デフォルト**: auto
* **導入バージョン**: v3.1

### performance_schema (global)

MySQL JDBC バージョン 8.0.16 以降との互換性のために使用されます。実際の用途はありません。

### phased_scheduler_max_concurrency

* **説明**: フェーズドスケジューラーによるリーフノード フラグメントのスケジューリングにおける並列処理。例えば、デフォルト値は、多数の UNION ALL スキャン クエリにおいて、同時にスケジューリングされるスキャン フラグメントは最大で 2 つまで許可されることを意味します。
* **デフォルト**: 2
* **導入バージョン**: v3.3

### pipeline_dop

* **説明**: パイプラインインスタンスの並行性を指定し、クエリの並行性を調整します。デフォルト値: 0、システムが各パイプラインインスタンスの並行性を自動的に調整することを示します。この変数は、OLAP テーブルへのロードジョブの並列処理も制御します。この変数を 0 より大きい値に設定することもできます。一般的に、物理 CPU コア数の半分の値に設定します。v3.0 以降、StarRocks はクエリの並行性に基づいてこの変数を適応的に調整します。

* **デフォルト**: 0
* **データ型**: Int

### pipeline_profile_level

* **説明**: クエリプロファイルのレベルを制御します。クエリプロファイルには通常、フラグメント、フラグメントインスタンス、パイプライン、パイプラインドライバー、オペレーターの 5 つのレイヤーがあります。異なるレベルはプロファイルの異なる詳細を提供します：

  * 1: デフォルト値。StarRocks はプロファイルを簡略化し、プロファイルのメトリクスを結合してプロファイルレイヤーを減らします。
  * 2: StarRocks はプロファイルのすべてのレイヤーを保持します。このシナリオでは、特に SQL クエリが複雑な場合、プロファイルサイズが大きくなります。この値は推奨されません。

  v3.1.3 以降、レベル 0 はサポートされなくなり、`2` 以外の値はすべて `1` として扱われます。

* **デフォルト**: 1
* **データ型**: Int

### pipeline_sink_dop

* **説明**: Iceberg テーブルおよび Hive テーブルへのデータロード、UPDATE および MERGE INTO による Iceberg テーブルの更新におけるシンクの並列処理、ならびに INSERT INTO FILES() を使用したデータアンロードの並列処理。これらのジョブの同時実行数を調整するために使用されます。デフォルト値：0（システムが自動的に並列処理を調整することを示します）。この変数を 0 より大きい値に設定することも可能です。`pipeline_dop` はこれらのシンクの並列度を制限しません。ただし、この変数が 0 の場合、データをパーティションごとに分散しない UPDATE と MERGE INTO（パーティション化されていない Iceberg テーブルの更新など）は例外です。並列度を制限するには、この変数を設定してください。
* **デフォルト**: 0
* **データ型**: Int

### plan_fragment_num_limit

* **説明**: クエリの実行計画に含まれるフラグメントの最大数です。クエリの計画後、スキャンレンジの列挙とフラグメントのデプロイの前にチェックされ、上限を超えるとクエリはエラーを返します。非常に大きな実行計画（通常、何度も参照され、参照ごとにインライン展開されるビューによって生成されます）は、デプロイ中に FE のメモリを使い果たす可能性があります。`0` に設定すると制限はありません。
* **スコープ**: Session
* **デフォルト**: `2000`
* **データ型**: Int

### plan_mode

* **説明**: Iceberg Catalog のメタデータ取得戦略。詳細は [Iceberg Catalog metadata retrieval strategy](../data_source/catalog/iceberg/iceberg.md#appendix-periodic-metadata-refresh-strategy) を参照してください。有効な値:
  * `auto`: システムが自動的に取得プランを選択します。
  * `local`: FE がローカルで Iceberg manifest ファイルを解析し、解析しながら scan range を段階的に BE に配信します。すべての manifest の解析完了を待つ必要がなく、メモリ使用量と初回レイテンシを削減できます。
  * `distributed`: manifest の解析を複数の BE に分散して並列処理しますが、FE はすべての BE の結果が揃うまで scan range を配信できません。manifest ファイルが多い大規模テーブルでは、メモリ使用量の増大と待ち時間の長期化を招く可能性があります。FE の CPU がボトルネックになっている場合にのみ推奨します。
* **デフォルト**: local（v4.2.0 より `auto` から変更。v3.5 以降、増分 scan range 配信がデフォルトで有効になったため、`local` モードはほとんどのワークロードで `distributed` より低メモリ・低レイテンシで動作します）
* **導入バージョン**: v3.3.3

### populate_datacache_mode

* **説明**: 外部ストレージシステムからデータブロックを読み取る際の Data Cache のポピュレーション動作を指定します。有効な値:
  * `auto`（デフォルト）: システムはポピュレーションルールに基づいてデータを選択的にキャッシュします。
  * `always`: 常にデータをキャッシュします。
  * `never`: データをキャッシュしません。
* **デフォルト**: auto
* **導入バージョン**: v3.3.2

### pq_refine_factor

* **説明**: `enable_vector_index_refine` を有効にしたベクター範囲検索で使用する追加の候補倍率です。`k_factor` の後に適用されます。値を大きくすると、正確な距離による再順位付け前の再現率が向上する可能性がありますが、インデックス検索、I/O、および距離計算のコストが増加します。
* **デフォルト**: `1`
* **データ型**: Double
* **スコープ**: Session

### prefer_compute_node

* **説明**: FEs がクエリ実行プランを CN ノードに配布するかどうかを指定します。この変数は共有なしクラスタでのみ有効です。有効な値:
  * `true`: FEs がクエリ実行プランを CN ノードに配布することを示します。
  * `false`: FEs がクエリ実行プランを CN ノードに配布しないことを示します。

  この変数に関係なく、生存している CN ノードが 1 つでもある場合、外部テーブルのスキャンは CN ノードでのみ実行されます。
* **デフォルト**: false
* **導入バージョン**: v2.4

### query_cache_agg_cardinality_limit

* **説明**: Query Cache における GROUP BY の基数の上限。GROUP BY によって生成される行がこの値を超える場合、Query Cache は有効になりません。デフォルト値: 5000000。`query_cache_entry_max_bytes` または `query_cache_entry_max_rows` が 0 に設定されている場合、関与するタブレットから計算結果が生成されていない場合でもパススルーモードが使用されます。
* **デフォルト**: 5000000
* **データ型**: Long
* **導入バージョン**: v2.5

### query_cache_entry_max_bytes

* **説明**: パススルーモードをトリガーするしきい値。特定のタブレットがアクセスするクエリの計算結果のバイト数または行数が `query_cache_entry_max_bytes` または `query_cache_entry_max_rows` で指定されたしきい値を超えると、クエリはパススルーモードに切り替わります。
* **有効な値**: 0 から 9223372036854775807 まで
* **デフォルト**: 4194304
* **単位**: バイト
* **導入バージョン**: v2.5

### query_cache_entry_max_rows

* **説明**: キャッシュできる行の上限。`query_cache_entry_max_bytes` の説明を参照してください。デフォルト値: 。
* **デフォルト**: 409600
* **導入バージョン**: v2.5

### query_cache_size (global)

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### query_cache_type

JDBC 接続プール C3P0 との互換性のために使用されます。実際の用途はありません。

### query_history_load_interval_seconds (global)

* **説明**: `enable_query_history` が `true` の場合に、FE メモリにバッファされたクエリ履歴を `_statistics_.query_history` テーブルに書き込む間隔。バックグラウンドのタイマーはありません。前回の書き込みからこの間隔が経過した後に SELECT 文が終了したときに、バッファされたクエリ履歴が書き込まれます。負荷の高いクラスタでは、シリアライズされたバッファが 200 MB に達すると、間隔の経過前に書き込まれることもあります。
* **デフォルト**: 900
* **単位**: 秒
* **導入バージョン**: v4.0

### query_mem_limit

* **説明**: 各 BE ノードでのクエリのメモリ制限を設定するために使用されます。デフォルト値は 0 で、制限がないことを意味します。この項目はパイプラインエンジンが有効になった後にのみ有効です。`Memory Exceed Limit` エラーが発生した場合、この変数を増やすことができます。`0` に設定すると、制限が課されないことを示します。
* **デフォルト**: 0
* **単位**: バイト

### query_queue_concurrency_limit (global)

* **説明**: BE 上の同時クエリの上限。`0` より大きい値に設定された場合にのみ有効です。`0` に設定すると、制限が課されないことを示します。
* **デフォルト**: 0
* **データ型**: Int

### query_queue_cpu_used_permille_limit (global)

* **説明**: BE 上の CPU 使用率の上限（CPU 使用率 * 1000）。`0` より大きい値に設定された場合にのみ有効です。`0` に設定すると、制限が課されないことを示します。
* **値の範囲**: [0, 1000]
* **デフォルト**: `0`

### query_queue_max_queued_queries (global)

* **説明**: キュー内のクエリの上限。このしきい値に達すると、受信クエリは拒否されます。`0` より大きい値に設定された場合にのみ有効です。`0` に設定すると、制限が課されないことを示します。
* **デフォルト**: `1024`

### query_queue_mem_used_pct_limit (global)

* **説明**: BE 上のメモリ使用率の上限。`0` より大きい値に設定された場合にのみ有効です。`0` に設定すると、制限が課されないことを示します。Query Queue v1 では、クラスター内のすべての BE および CN ノードに適用されます。Query Queue v2 では、いずれかの稼働中のノードが上限に達している間、新しいクエリは待機します。[メモリアドミッション](../administration/management/resource_management/query_queues.md#メモリアドミッション) を参照してください。
* **値の範囲**: [0, 1]
* **デフォルト**: 0

### query_queue_pending_timeout_second (global)

* **説明**: キュー内の保留中のクエリの最大タイムアウト。このしきい値に達すると、対応するクエリは拒否されます。
* **デフォルト**: 300
* **単位**: 秒

### query_timeout

* **説明**: クエリのタイムアウトを「秒」で設定するために使用されます。この変数は、現在の接続のすべてのクエリ文に影響を与えます。デフォルト値は 300 秒です。v3.4.0以降では、`query_timeout`は INSERT を含む操作（例えば、UPDATE、DELETE、CTAS、マテリアライズドビューの更新、統計情報の収集、PIPE）には適用されません。
* **値の範囲**: [1, 259200]
* **デフォルト**: 300
* **データ型**: Int
* **単位**: 秒

### range_pruner_max_predicate

* **説明**: 範囲パーティションプルーニングに使用できる IN 述語の最大数。デフォルト値: 100。100 より大きい値は、システムがすべてのタブレットをスキャンする可能性があり、クエリパフォーマンスを損なう可能性があります。
* **デフォルト**: 100
* **導入バージョン**: v3.0

### range_scan_execution_mode

* 説明: ネイティブの共有データ型範囲 Colocate テーブルに対する、読み取り専用の単一テーブル集計の実験的な実行モードです。`colocate` は範囲 Colocate 実行を維持します。`parallel` はスキャンの有効な分布を ANY にし、正確な `COUNT DISTINCT` を含む集計を Hash/Gather Exchange でマージします。値は大文字と小文字を区別せず、`auto` はサポートしません。
* スコープ: Session
* デフォルト: `colocate`
* データ型: String
* 有効な値: `colocate`, `parallel`, `grouped`
* **導入バージョン**: v4.2.1

空でない並列スキャンは、少なくとも 2 つの論理パーティションと 2 つの実 Tablet を選択する必要があり、選択した計算リソースに少なくとも 2 つの利用可能な CN が必要です。DISTINCT 修飾子を使う集計では、`COUNT DISTINCT` のみをサポートします。Pipeline 実行と `parallel_fragment_exec_instance_num = 1` が必要です。並列モードはネットワークと集計状態の転送コストを増やし、非所有ノードからのリモート読み取りを増やす可能性があります。高速化や全計算ノードの使用は保証されません。パーティションと Tablet のプルーニングは維持されます。

書き込み/更新、JOIN、集合演算、CTE、サブクエリ、ウィンドウ関数、Grouping Sets、特殊/履歴/メタデータ/キャッシュ統計スキャン、サンプリングやスキャンヒント、MV/Rollup によるソース置換、複数の最終スキャン、Query Cache、段階的スケジューリング、事前準備物理分割スキャン、単一ノードプラン、および非 Pipeline 実行はサポートしません。入力が完全にプルーニングされた場合、通常の空入力集計の動作を維持します。未対応のリクエストは他のセッション設定を変更せずにエラーになります。

`grouped` はセッション限定の実験的な明示オプションです。Tablet の範囲境界から一時的なキー範囲グループを構成し、選択した各パーティションで同じキー範囲を読むスキャンタスクを揃えます。SQL の各集計グループの全入力行を、1 つの CN 上の同じ集計論理ドライバーで処理し、集計前の行をキーで CN 間や CN 内に再分散するシャッフルを省きます。完全なグループ化の証明が保持される場合、フィルター、出力エイリアス、HAVING、最終 ORDER BY/LIMIT のセマンティクスは維持されます。適用条件は計画時に確認され、現在の実験的な実装の条件を満たさないリクエストは明示的なエラーになります。

Grouped 実行はソースバージョンと Tablet 範囲を一度だけ取得し、選択した物理パーティション全体の完全なキー範囲グループを構成します。少なくとも 2 つの物理パーティションと 2 つの空でないキー範囲グループが必要です。各グループは 1 つのブロッキング HASH 集計に入力され、最終化したスカラー結果のみを集約します。Pipeline、Group Execution、`parallel_fragment_exec_instance_num = 1` が必要です。並列モードの制限も適用され、強制的な多段階集計および互換性のないグローバル遅延マテリアライズは未対応です。このパスではソート集計とバケット単位の集計を無効にします。完全にプルーニングされた入力は通常の空入力の動作を維持します。PREPARE/EXECUTE は完全な物理プランを再利用せず、現在のモードで集計を再計画します。

`enable_lake_tablet_internal_parallel` が有効な場合、grouped スキャンは通常の非 prepared 物理行 ID 分割をサポートします。完全なキーグループごとに、1 つの CN 上の 1 つの集計論理ドライバーが引き続き処理します。追加の I/O タスクは、キーのシャッフルを行わずに同じドライバーへデータを渡します。`enable_lake_tablet_internal_parallel` を無効にすると、分割しないパスを使用します。デフォルトの 16 I/O スロットは同時に実行する I/O 数を制限し、生成される子タスク数の上限ではありません。

スキャンごとの上限は 1,024 グループ、8,192 ルートクリップタスクです。この上限は生成される I/O 子タスク数を制限しません。Group Execution の容量制限も適用されます。EXPLAIN は grouped 実行と一意のソース数、グループ数、ルートタスク数を表示します。`RangeClipTasks` は正常にオープンされたルートクリップを 1 回だけ数え、子タスクを含みません。`MorselsCount` はルートと子タスクを含みます。`PeakIOTasks` とスキャン時間、行数、リモート読み取りバイト数を併せて I/O 並行性を評価してください。通常の Tablet および Segment カウンターにはタスクによる重複読み取りが含まれる場合があり、全体で一意のソース数ではありません。高速化や DISTINCT 集計の一定メモリ使用量は保証しません。デフォルトは `colocate` のままです。

### resource_group 

* **説明**: このセッションの指定されたリソースグループ
* **デフォルト**: ""
* **データタイプ**: String
* **導入バージョン**: 3.2.0

### runtime_filter_on_exchange_node

* **説明**: GRF が Exchange オペレーターを越えて下位レベルのオペレーターにプッシュダウンされた後、Exchange ノードに配置されるかどうか。デフォルト値は `false` で、GRF は Exchange オペレーターを越えて下位レベルのオペレーターにプッシュダウンされた後、Exchange ノードに配置されません。これにより、GRF の繰り返し使用が防止され、計算時間が短縮されます。

  ただし、GRF の配信は「最善を尽くす」プロセスです。下位レベルのオペレーターが GRF を受け取れない場合、GRF が Exchange ノードに配置されていないと、データがフィルタリングされず、フィルタパフォーマンスが損なわれます。`true` は、GRF が Exchange オペレーターを越えて下位レベルのオペレーターにプッシュダウンされた後でも、Exchange ノードに配置されることを意味します。

* **デフォルト**: false

### runtime_join_filter_push_down_limit

* **説明**: Bloom フィルターローカル RF が生成されるハッシュテーブルの最大行数。ローカル RF は、この値を超えると生成されません。この変数は、過度に長いローカル RF の生成を防ぎます。
* **デフォルト**: 1024000
* **データ型**: Int

### runtime_profile_report_interval

* **説明**: ランタイムプロファイルが報告される時間間隔。
* **デフォルト**: 10
* **単位**: 秒
* **データ型**: Int
* **導入バージョン**: v3.1.0

### scan_olap_partition_num_limit

* **説明**: 実行プランで単一のテーブルに対してスキャンされるパーティションの数。
* **デフォルト**: 0（制限なし）
* **導入バージョン**: v3.3.9

### allow_lake_without_partition_filter

* **説明**: レイクテーブル（Hive、Iceberg、Delta Lake、Paimon など）に対してパーティションフィルターなしのクエリを許可するかどうか。`false` に設定すると、有効なパーティションフィルターを含まないクエリは拒否され、意図しないフルテーブルスキャンを防止します。
* **スコープ**: セッション
* **デフォルト**: `true`
* **タイプ**: Boolean
* **エイリアス**: `allow_hive_without_partition_filter`

### scan_lake_partition_num_limit

* **説明**: 単一のレイクテーブル（Hive、Iceberg、Delta Lake、Paimon など）に対してスキャンできるパーティションの最大数。`0` に設定すると制限なし。上限を超えるとクエリはエラーを返します。なお、増分的にスプリットを列挙するカタログタイプ（Iceberg、Delta Lake）では、制限チェックはスキャンレンジのディスパッチ時に行われ、クエリが即座に拒否されるのではなく、実行途中で失敗する場合があります。
* **スコープ**: セッション
* **デフォルト**: `0`（制限なし）
* **タイプ**: Int
* **エイリアス**: `scan_hive_partition_num_limit`

### skip_local_disk_cache

* **説明**: FE がスキャンレンジを構築するときに、各タブレットの内部スキャンレンジに `skip_disk_cache` をマークするよう指示するセッションフラグです。`true` に設定すると、`OlapScanNode.addScanRangeLocations()` は作成された `TInternalScanRange` オブジェクトに対して `internalRange.setSkip_disk_cache(true)` を設定するため、下流の BE スキャンノードはそのスキャンでローカルディスクキャッシュをバイパスするよう指示されます。この設定はセッション単位で適用され、プラン／スキャンレンジ構築時に評価されます。ページキャッシュスキップの制御には `skip_page_cache` と組み合わせて使用し、データキャッシュ関連の変数（`enable_scan_datacache` / `enable_populate_datacache`）と併せて適切に利用してください。
* **スコープ**: セッション
* **デフォルト**: `false`
* **タイプ**: boolean
* **導入バージョン**: v3.3.9, v3.4.0, v3.5.0

### spill_encode_level

* **スコープ**: セッション
* **説明**: オペレータのスピルファイルに適用されるエンコード／圧縮の振る舞いを制御します。整数はビットフラグレベルで、意味は `transmission_encode_level` と同様です:
  * bit 1 (値 `1`) — 適応エンコーディングを有効にする;
  * bit 2 (値 `2`) — 整数のような列を streamvbyte でエンコードする;
  * bit 4 (値 `4`) — バイナリ／文字列列を LZ4 で圧縮する。
  関連する `transmission_encode_level` のコメントからの例の意味: `7` は数値と文字列の適応エンコーディングを有効にし、`6` は数値と文字列のエンコードを強制します。この値を変更するとスピル時の CPU とディスク I/O のトレードオフが調整されます（エンコードレベルが高いほど CPU 負荷は増えるがスピルサイズ／I/O は減少します）。
  `SessionVariable.java` のセッション変数として注釈された `SPILL_ENCODE_LEVEL`（getter `getSpillEncodeLevel()`）として実装されており、`spill_mem_table_size` のような他のスピル調整可能項目の近くに文書化されています。
* **デフォルト**: `7`
* **タイプ**: int
* **導入バージョン**: v3.2.0

### spill_mode (3.0 以降)

中間結果のスピルの実行モード。有効な値:

* `auto`: メモリ使用量のしきい値に達したときにスピルが自動的にトリガーされます。
* `force`: StarRocks はメモリ使用量に関係なく、すべての関連オペレーターに対してスピルを強制的に実行します。

この変数は、変数 `enable_spill` が `true` に設定されている場合にのみ有効です。

### spill_storage_volume

* **説明**: スピルをトリガーしたクエリの中間結果を保存するために使用するストレージボリューム。詳細については、[Spill to object storage](../administration/management/resource_management/spill_to_disk.md#preview-spill-intermediate-result-to-object-storage) を参照してください。
* **デフォルト**: 空の文字列
* **導入バージョン**: v3.3.0

### sql_dialect

* **説明**: 使用される SQL ダイアレクト。たとえば、`set sql_dialect = 'trino';` コマンドを実行して SQL ダイアレクトを Trino に設定すると、クエリで Trino 固有の SQL 構文と関数を使用できます。

  > **注意**
  >
  > StarRocks を Trino ダイアレクトで使用するように設定した後、クエリ内の識別子はデフォルトで大文字小文字を区別しません。したがって、データベースやテーブルの作成時に名前を小文字で指定する必要があります。データベースやテーブル名を大文字で指定すると、これらのデータベースやテーブルに対するクエリが失敗します。

* **データ型**: StarRocks
* **導入バージョン**: v3.0

### sql_mode

特定の SQL ダイアレクトに対応する SQL モードを指定するために使用されます。有効な値には以下が含まれます：

* `PIPES_AS_CONCAT`: パイプ記号 `|` を使用して文字列を連結します。例：`select 'hello ' || 'world'`。
* `ONLY_FULL_GROUP_BY`（デフォルト）: SELECT リストには GROUP BY 列または集計関数のみを含めることができます。
* `ALLOW_THROW_EXCEPTION`: 型変換が失敗した場合に NULL の代わりにエラーを返します。
* `FORBID_INVALID_DATE`: 無効な日付を禁止します。
* `MODE_DOUBLE_LITERAL`: 浮動小数点型を DECIMAL ではなく DOUBLE として解釈します。
* `SORT_NULLS_LAST`: ソート後に NULL 値を最後に配置します。
* `ERROR_IF_OVERFLOW`: 算術オーバーフローが発生した場合に NULL の代わりにエラーを返します。現在、このオプションは DECIMAL データ型にのみ対応しています。
* `GROUP_CONCAT_LEGACY`: v2.5 およびそれ以前の `group_concat` 構文を使用します。このオプションは v3.0.9 および v3.1.6 からサポートされています。
* `FORBID_INVALID_IMPLICIT_CAST`: プラン時に Trino 風の厳格な型チェックを有効にします。暗黙的に許可されるのは同一型ファミリ内の拡張（widening）変換のみです（例: `TINYINT`→`INT`→`BIGINT`→`DECIMAL`→`DOUBLE`、`DATE`→`DATETIME`）。`VARCHAR`/`CHAR` 間の暗黙的キャストは宣言された長さを問わず許可されます。型ファミリをまたぐキャスト（`string`↔`numeric`、`string`↔`date`、`numeric`↔`date`、`boolean` と他の型など）や数値の縮小（narrowing）キャスト（`BIGINT`→`INT`、`DOUBLE`→`FLOAT` など）はセマンティックエラーとして拒否されます。これらの変換が必要な場合は、明示的な `CAST` を使用してください。
* `STRUCT_CAST_BY_NAME`: STRUCT 型間のキャストにおいて、デフォルトの位置ベースのマッチングではなく、名前ベースのフィールドマッチングを有効にします。このモードが有効になっている場合、ソース構造体のフィールドは、宣言順序に関係なく、フィールド名（大文字小文字を区別しない）に基づいてターゲット構造体のフィールドと照合されます。ソース側には存在するがターゲット側には存在しないフィールドは無視され、ターゲット側には存在するがソース側には存在しないフィールドは NULL で埋められます。このモードは、FE型の解決（UNION ALL における共通のスーパータイプの計算やキャスト可能性のチェック）と、BEキャストの評価（CastStructExpr における実行時のフィールドの順序変更）の両方に影響します。これは、分岐間でフィールドの定義順序が異なるSTRUCT列に対して UNION ALL を実行する場合に特に有用です。

1 つの SQL モードのみを設定できます。例：

```SQL
set sql_mode = 'PIPES_AS_CONCAT';
```

または、複数のモードを一度に設定することもできます。例：

```SQL
set sql_mode = 'PIPES_AS_CONCAT,ERROR_IF_OVERFLOW,GROUP_CONCAT_LEGACY';
```

### sql_safe_updates

MySQL クライアント互換性のために使用されます。実際の用途はありません。

### sql_select_limit

* **説明**: クエリによって返される最大行数を制限するために使用されます。これにより、クエリが大量のデータを返すことによって発生するメモリ不足やネットワーク混雑などの問題を防ぐことができます。
* **デフォルト**: 無制限
* **データ型**: Long

### storage_engine

StarRocks がサポートするエンジンの種類：

* olap（デフォルト）: StarRocks システム所有のエンジン。
* mysql: MySQL 外部テーブル。
* broker: ブローカープログラムを介して外部テーブルにアクセス。
* elasticsearch または es: Elasticsearch 外部テーブル。
* hive: Hive 外部テーブル。
* iceberg: Iceberg 外部テーブル（v2.1 からサポート）。
* hudi: Hudi 外部テーブル（v2.2 からサポート）。
* jdbc: JDBC 互換データベースの外部テーブル（v2.3 からサポート）。

### streaming_preaggregation_mode

GROUP BY の最初のフェーズの事前集計モードを指定するために使用されます。最初のフェーズでの事前集計効果が満足できない場合、ストリーミングモードを使用できます。これは、データをストリーミング先に送信する前に簡単なデータシリアル化を行います。有効な値：

* `auto`: システムは最初にローカル事前集計を試みます。効果が満足できない場合、ストリーミングモードに切り替えます。これはデフォルト値です。
* `force_preaggregation`: システムは直接ローカル事前集計を行います。メモリ使用量を抑えるため、事前集計インスタンスのハッシュテーブルが 128 MB を超えると、集計効果が `auto` モードでも拡張する程度に高い場合にのみ拡張を続けます。そうでない場合、そのインスタンスは部分的に集計された結果を下流に送り、新しいハッシュテーブルを作り直します。第 2 フェーズでこれらの部分結果がマージされるため、クエリ結果には影響しません。
* `force_streaming`: システムは直接ストリーミングを行います。

### struct_low_cardinality_optimize

* **説明**: STRUCT カラムの STRING 型および `ARRAY<STRING>` 型のフィールドに、低カーディナリティ（辞書ベース）最適化を適用するかどうか。ネストされた STRUCT のフィールドはサポートされません。`array_agg_low_cardinality_optimize` を有効にするには、この変数も `true` である必要があります。
* **デフォルト**: true
* **データ型**: Boolean
* **導入バージョン**: v4.2.0

### system_time_zone

現在のシステムのタイムゾーンを表示するために使用されます。変更できません。

### lake_multi_node_tablet_write_mode

* **説明**: 共有データモードでのみ有効です。ロードが 1 つの Tablet の書き込みを複数のコンピュートノードに分散できるかどうかを制御します。分散しない場合、すべての行はその Tablet が割り当てられた単一のノードへ送られます。3 つの値があります:
  * `off` — 決して分散しません。本機能が導入される前の動作です。
  * `auto` (デフォルト) — **range bucket** 分布のテーブルで、そのパーティションの Tablet 数が、このロードに見合う書き込みノード数 (`lake_multi_node_write_bytes_per_node` を参照) より少ない場合に分散します。pre-split はステートメントの計画前に実行され、その完了を待ってから進むため、ここで読まれる Tablet 数は pre-split の**結果**です: 十分に分割できていれば `auto` は介入せず、スキップされた場合や待機がタイムアウトして現在見えているレイアウトのままロードが続行された場合は `auto` が有効になります。**すべての key タイプに適用されます**: 同じ key を持つ行は key 列のハッシュでルーティングされるため 1 つのノードに到達し、結果はどのノードがどの行を書いたかに依存しません。ハッシュバケットのテーブルは、バケット数を増やせばクラスタを埋められるため対象外です。
  * `force` — 残りの前提条件が満たされる限り分散します。ハッシュバケット分布も含みます。`auto` が引き受けないテーブルでも分散させたい場合に使用します。
* モードにかかわらず、次の条件も必要です: `file_bundling` が有効なクラウドネイティブテーブル、combined txn log を使用するトランザクション、およびパーティションの Tablet 数が、このロードが実際に分散されるノード数より少ないこと。その幅は次の 3 つのうち最小のものです: ロードのサイズから求めたノード数 (`lake_multi_node_write_bytes_per_node` を参照)、`lake_multi_node_write_max_nodes`、稼働中のコンピュートノード数。すでにその数の Tablet を持つパーティションは `force` を指定しても単一ノードの書き込みのままです。6 ノードの Warehouse で Tablet が 5 つある場合、ロードのサイズが 3 ノード分の価値しかなければ分散しません。Stream Load と Routine Load は対象外です。どちらもプラン作成時にサイズが分からず、そこで未知のサイズを大きなサイズとして扱うと、最も小さく最も頻繁なバッチが最も広く分散されてしまうためです。部分更新 (行モードと列モード)、条件付き更新、自動インクリメント列を省略したロード、スキーマ変更中のロードはいずれもサポートされます。
* ロードの実行中に自動パーティション機能が作成したパーティションも分散されます。このパーティションはプランに含まれないため、その Tablet は後から create-partition RPC でロードへ渡されます。分散する幅はそのロードが計画時に決定したノード数をそのまま用い、ノード自体はパーティションが作成された時点で稼働しているコンピュートノードから選ばれます。長時間のロードは、計画時のノードリストより長く生き残ることがあるためです。新しいパーティションは分割の根拠となるデータ境界がまだ現れておらず、通常 Tablet を 1 つしか持ちません。つまり、まさにこの設定が対象とする形です。
* ロードの実行中に自動バケット（`bucket_size`）が追加したサブパーティションも同様に分散されます。自動バケットは `RANDOM` 分散にのみ適用されるため、これが有効になるのは `force` の場合だけです。
* **デフォルト値**: auto
* **型**: String
* **スコープ**: Session
* **導入バージョン**: v4.2

### lake_multi_node_write_max_nodes

* **説明**: **1 つの Tablet** を並列に書き込めるコンピュートノード数の上限です。Tablet のノードリストにある各ノードはそれぞれ自身の delta writer を開き、自身の segment を生成します。そのため非常に広い Warehouse では、通常規模のロードがその数だけ小さな segment に分割されてしまいます。この上限を超えたノードも自身の sink インスタンスは実行し、その行はネットワーク経由でリスト内のノードへ送られます。これは本機能が導入される前の動作であり、上限は局所性を犠牲にするだけで正しさには影響しません。これは上限であって並列度そのものではありません: 実際に使用される値は、この変数、ロードの推定サイズから算出されたノード数 (`lake_multi_node_write_bytes_per_node`)、稼働中コンピュートノード数の最小値です。`0` 以下に設定すると上限なしになります。
* **デフォルト値**: 6
* **型**: Int
* **スコープ**: Session
* **導入バージョン**: v4.2

### lake_multi_node_write_bytes_per_node

* **説明**: 共有データモードでのみ有効で、`lake_multi_node_tablet_write_mode` が有効な場合にのみ作用します。Tablet の書き込み集合に次のノードを追加する前に、1 つのコンピュートノードへ割り当てるロードのバイト数です。ノード数はロードの推定サイズをこの値で割ったもので (整数除算のため、1 ノード分がまるごと確保できて初めてノードが追加されます)、最終的に使用される並列度は、その値、セッション変数 `lake_multi_node_write_max_nodes`、および稼働中コンピュートノード数の最小値になります。例えば 10 GB のロードはデフォルトの 2 GB で 5 ノードとなり、3 ノードの Warehouse ではさらに 3 に制限されます。書き込みの分散は無償ではありません: Tablet のノードリストにある各ノードはそれぞれ自身の segment を書き出し、自身の部分トランザクションログを生成します。さらに open/close は、そのノードが最終的に行を保持するかどうかにかかわらずリスト内のすべてのノードに到達します。したがって小さなロードを広く分散させると、ノードごとに segment とログが余分に増えるだけで得るものはわずかです。サイズは、`INSERT` ではオプティマイザの推定値から、Broker Load では解決済みのファイルリストから取得します。主キーテーブルの `UPDATE` と `DELETE` は、推定出力行数と実際に書き込む列の幅からサイズを推定します。部分更新では主キーと更新対象または生成された列、削除では主キー、必要な生成パーティション列、操作列を計算に含めます。ソースのスキャンサイズは使用しません。行数が信頼できても列幅が不明な場合は型のサイズを使用します。行数が取得できないか不正確な場合はサイズを不明のままとし、既存のノード数上限と稼働中ノード数の制限を適用します。Stream Load と Routine Load は例外で、そもそも分散しません。これらの経路でサイズが不明であることは、推定できなかった大きなロードではなく、マイクロバッチであることを意味するからです。サイズが不明であることは、サイズが小さいことを意味しないためです。0 に設定すると、サイズに基づく算出を無効にします。
* **デフォルト値**: 2147483648 (2 GB)
* **単位**: バイト
* **型**: Long
* **スコープ**: Session
* **導入バージョン**: v4.2

### time_zone

現在のセッションのタイムゾーンを設定するために使用されます。タイムゾーンは、特定の時間関数の結果に影響を与える可能性があります。

### transaction_read_only

* **説明**: MySQL 5.8 互換性のために使用されます。エイリアスは `tx_read_only` です。この変数はトランザクションのアクセスモードを指定します。`ON` は読み取り専用を示し、`OFF` は読み取りおよび書き込み可能を示します。
* **デフォルト**: OFF
* **導入バージョン**: v2.5.18, v3.0.9, v3.1.7

### tx_isolation

MySQL クライアント互換性のために使用されます。実際の用途はありません。エイリアスは `transaction_isolation` です。

### tx_visible_wait_timeout

* **説明**: コミット済みトランザクションが可視（公開）になるまでサーバが待機する時間（秒単位）を制御するセッションスコープのタイムアウトです。`StmtExecutor` および `TransactionStmtExecutor` のコミットフローで使用されるミリ秒単位の publish 待機時間はこの値に1000を掛けて算出されます。可視待機が期限切れになると、トランザクションは COMMITTED と扱われますがまだ VISIBLE ではないと見なされます。マテリアライズドビューのリフレッシュロジック（`MVTaskRunProcessor`）は、可視性を事実上無期限に待つために一時的にこの変数を `Long.MAX_VALUE / 1000` に設定し、リフレッシュ後に元の値を復元します。`enable_sync_publish` が有効な場合、この変数は無視され、publish 待機はジョブのデッドラインから派生されます。
* **スコープ**: Session
* **デフォルト**: `10`
* **データ型**: long
* **導入バージョン**: v3.2.0

### use_compute_nodes

* **説明**: 使用できる CN ノードの最大数。この変数は共有なしクラスタでのみ有効です。`prefer_compute_node=true` の場合に使用される CN ノード、および外部テーブルのスキャンに使用される CN ノードを制限します。有効な値：

  * `0` 以下の値（例: `-1`）: すべての CN ノードが使用されることを示します。
  * 正の整数: 最大でその数の CN ノードが使用されることを示します。
* **デフォルト**: -1
* **データ型**: Int
* **導入バージョン**: v2.4

### version (global)

クライアントに返される MySQL サーバーバージョン。値は FE パラメータ `mysql_server_version` と同じです。

### version_comment (global)

StarRocks のバージョン。変更できません。

### wait_timeout

* **説明**: サーバーがアイドル状態の接続でアクティビティを待機する秒数。対話型かどうかに関係なく、すべての接続に適用されます。`interactive_timeout` は使用されません。この時間が経過してもクライアントが StarRocks と対話しない場合、StarRocks は接続を積極的に閉じます。
* **デフォルト**: 28800（8 時間）。
* **単位**: 秒
* **データ型**: Int

