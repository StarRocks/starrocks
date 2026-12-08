---
description: データのパーティションとバケット化
displayed_sidebar: docs
products: [oss, enterprise, cloud, anywhere]
---

# データ分散

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

テーブル作成時に適切なパーティション化とバケッティングを設定することで、均等なデータ分散を実現できます。均等なデータ分散とは、特定のルールに基づいてデータをサブセットに分割し、異なるノードに均等に分散することを意味します。これにより、スキャンするデータ量を減らし、クラスターの並列処理能力を最大限に活用することで、クエリパフォーマンスを向上させることができます。

> **注意**
>
> - テーブル作成時にデータ分散が指定され、ビジネスシナリオにおけるクエリパターンやデータ特性が進化した場合、v3.2以降のStarRocksでは、[テーブル作成後に特定のデータ分散関連プロパティを変更](#optimize-data-distribution-after-table-creation-since-32)して、最新のビジネスシナリオにおけるクエリパフォーマンスの要件を満たすことができます。
> - v3.1以降、テーブル作成時やパーティション追加時にDISTRIBUTED BY句でバケッティングキーを指定する必要はありません。StarRocksはランダムバケット法をサポートしており、データをすべてのバケットにランダムに分散します。詳細は[ランダムバケット法](#random-bucketing-since-v31)を参照してください。
> - v2.5.7以降、テーブル作成時やパーティション追加時にバケット数を手動で設定しないことを選択できます。StarRocksは自動的にバケット数 (BUCKETS) を設定します。ただし、StarRocksが自動的にバケット数を設定した後にパフォーマンスが期待に応えない場合で、バケッティングメカニズムに精通している場合は、[バケット数を手動で設定](#set-the-number-of-buckets)することもできます。

## 概要

### 一般的な分散方法

現代の分散データベースシステムは、一般的に次の基本的な分散方法を使用します: ラウンドロビン、レンジ、リスト、ハッシュ。

![データ分散方法](../../_assets/3.3.2-1.png)

- **ラウンドロビン**: データを異なるノードに循環的に分散します。
- **レンジ**: パーティション列の値の範囲に基づいてデータを異なるノードに分散します。図に示すように、範囲 [1-3] と [4-6] は異なるノードに対応しています。
- **リスト**: パーティション列の離散値に基づいてデータを異なるノードに分散します。たとえば、性別や州などの離散値が各ノードにマッピングされ、複数の異なる値が同じノードにマッピングされることがあります。
- **ハッシュ**: ハッシュ関数に基づいてデータを異なるノードに分散します。

より柔軟なデータパーティション化を実現するために、上記のデータ分散方法のいずれかを使用するだけでなく、特定のビジネス要件に基づいてこれらの方法を組み合わせることもできます。一般的な組み合わせには、ハッシュ+ハッシュ、レンジ+ハッシュ、ハッシュ+リストがあります。

### StarRocksにおける分散方法

StarRocksは、データ分散方法の個別使用と複合使用の両方をサポートしています。

> **注意**
>
> 一般的な分散方法に加えて、StarRocksはバケッティング設定を簡素化するためにランダム分散もサポートしています。

また、StarRocksは2レベルのパーティション化 + バケッティング方法を実装してデータを分散します。

- 第1レベルはパーティション化です: テーブル内のデータはパーティション化できます。サポートされているパーティション化の手法は、式に基づくパーティション化、レンジパーティション化、リストパーティション化です。また、パーティション化を使用しないことも選択できます（テーブル全体が1つのパーティションと見なされます）。
- 第2レベルはバケッティングです: パーティション内のデータはさらに小さなバケットに分配する必要があります。サポートされているバケッティング方法は、ハッシュとランダムバケット法です。

| **分散方法**               | **パーティション化とバケッティング方法**                        | **説明**                                              |
| ------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| ランダム分散               | ランダムバケット法                                             | テーブル全体が1つのパーティションと見なされます。テーブル内のデータは異なるバケットにランダムに分配されます。これは、レンジ分散が有効でない場合のデフォルトのデータ分散方法です（レンジ分散を参照）。 |
| ハッシュ分散              | ハッシュバケット法                                             | テーブル全体が1つのパーティションと見なされます。テーブル内のデータは、ハッシュ関数を使用してデータのバケッティングキーのハッシュ値に基づいて対応するバケットに分配されます。 |
| レンジ分散                | レンジベースのバケット法                                        | v4.1 以降でサポートされています。共有データモードでは、`DISTRIBUTED BY` 句を指定しない場合のデフォルトの分散方法です。テーブル全体が 1 つのパーティションと見なされます。テーブル内のデータは、テーブルキーの値の範囲に基づいて、対応するバケットに分散されます。 |
| レンジ+ランダム分散       | <ol><li>レンジパーティション化</li><li>ランダムバケット法 </li></ol> | <ol><li>テーブル内のデータは、パーティション列の値が属する範囲に基づいて対応するパーティションに分配されます。 </li><li>パーティション内のデータは異なるバケットにランダムに分配されます。 </li></ol> |
| レンジ+ハッシュ分散       | <ol><li>レンジパーティション化</li><li>ハッシュバケット法 </li></ol> | <ol><li>テーブル内のデータは、パーティション列の値が属する範囲に基づいて対応するパーティションに分配されます。</li><li>パーティション内のデータは、ハッシュ関数を使用してデータのバケッティングキーのハッシュ値に基づいて対応するバケットに分配されます。</li></ol> |
| リスト+ランダム分散       | <ol><li>式に基づくパーティション化またはリストパーティション化</li><li>ランダムバケット法 </li></ol> | <ol><li>テーブル内のデータは、パーティション列の値リストに基づいてパーティション化されます。</li><li>パーティション内のデータは異なるバケットにランダムに分配されます。</li></ol> |
| リスト+ハッシュ分散       | <ol><li>式に基づくパーティション化またはリストパーティション化</li><li>ハッシュバケット法 </li></ol> | <ol><li>テーブル内のデータは、パーティション列の値リストに基づいてパーティション化されます。</li><li>パーティション内のデータは、ハッシュ関数を使用してデータのバケッティングキーのハッシュ値に基づいて対応するバケットに分配されます。</li></ol> |

#### ランダム分散

  テーブル作成時にパーティション化とバケッティング方法を設定しない場合、デフォルトでランダム分散が使用されます。この分散方法は現在、重複キーテーブルの作成にのみ使用できます。

  ```SQL
  CREATE TABLE site_access1 (
      event_day DATE,
      site_id INT DEFAULT '10', 
      pv BIGINT DEFAULT '0' ,
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT ''
  );
  -- キータイプ、ORDER BY、バケッティング方法のいずれも設定されていないため、デフォルトでランダム分散の Duplicate Key テーブルが作成されます。
  ```

  :::note
  共有データモードでは、キータイプまたは `ORDER BY` 句を明示的に指定し、`DISTRIBUTED BY` 句を指定しない場合、代わりにデフォルトでレンジベースのバケット法が使用されます。[レンジベースのバケット法](#range-based-bucketing)を参照してください。
  :::

#### ハッシュ分散

  ```SQL
  CREATE TABLE site_access2 (
      event_day DATE,
      site_id INT DEFAULT '10',
      city_code SMALLINT,
      user_name VARCHAR(32) DEFAULT '',
      pv BIGINT SUM DEFAULT '0'
  )
  AGGREGATE KEY (event_day, site_id, city_code, user_name)
  -- バケッティング方法としてハッシュバケット法を使用し、バケッティングキーを指定する必要があります。
  DISTRIBUTED BY HASH(event_day,site_id); 
  ```

- **レンジ分散**

  v4.1 以降、StarRocks は**レンジベースの分散セマンティクス**をサポートしており、これは FE 設定の `enable_range_distribution` によって制御されます。データはキー列のデータ範囲に従ってシーケンス化され、各タブレットには特定の範囲のデータが含まれます。

  :::note
  共有データモードでは、レンジ分散は**デフォルトで有効**であり、FE 設定 `enable_range_distribution` によって制御されます。`false` に設定すると、このデフォルトを無効にできます。この設定は共有なしモードでは効果がありません。
  :::

  ```SQL
  CREATE TABLE users (
    user_id bigint NOT NULL,
    name string NOT NULL,
    email string NULL,
    address string NULL
  ) 
  PRIMARY KEY (user_id);
  -- バケット法が設定されていないため、キー列が指定されている場合でも、レンジベースのバケット法が使用されます。
  ```

#### レンジ+ランダム分散

(この分散方法は現在、重複キーテーブルの作成にのみ使用できます。)

  ```SQL
  CREATE TABLE site_access3 (
      event_day DATE,
      site_id INT DEFAULT '10', 
      pv BIGINT DEFAULT '0' ,
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT ''
  )
  DUPLICATE KEY(event_day,site_id,pv)
  -- パーティション化の手法として式に基づくパーティション化を使用し、時間関数式を設定します。
  -- レンジパーティション化を使用することもできます。
  PARTITION BY date_trunc('day', event_day);
  -- バケッティング方法が設定されていないため、デフォルトでランダムバケット法が使用されます。
  ```

#### レンジ+ハッシュ分散

  ```SQL
  CREATE TABLE site_access4 (
      event_day DATE,
      site_id INT DEFAULT '10',
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT '',
      pv BIGINT SUM DEFAULT '0'
  )
  AGGREGATE KEY(event_day, site_id, city_code, user_name)
  -- パーティション化の手法として式に基づくパーティション化を使用し、時間関数式を設定します。
  -- レンジパーティション化を使用することもできます。
  PARTITION BY date_trunc('day', event_day)
  -- バケッティング方法としてハッシュバケット法を使用し、バケッティングキーを指定する必要があります。
  DISTRIBUTED BY HASH(event_day, site_id);
  ```

#### リスト+ランダム分散

(この分散方法は現在、重複キーテーブルの作成にのみ使用できます。)

  ```SQL
  CREATE TABLE t_recharge_detail1 (
      id bigint,
      user_id bigint,
      recharge_money decimal(32,2), 
      city varchar(20) not null,
      dt date not null
  )
  DUPLICATE KEY(id)
  -- パーティション化の手法として式に基づくパーティション化を使用し、パーティション列を指定します。
  -- リストパーティション化を使用することもできます。
  PARTITION BY (city);
  -- バケッティング方法が設定されていないため、デフォルトでランダムバケット法が使用されます。
  ```

#### リスト+ハッシュ分散

  ```SQL
  CREATE TABLE t_recharge_detail2 (
      id bigint,
      user_id bigint,
      recharge_money decimal(32,2), 
      city varchar(20) not null,
      dt date not null
  )
  DUPLICATE KEY(id)
  -- パーティション化の手法として式に基づくパーティション化を使用し、パーティション列を指定します。
  -- リストパーティション化を使用することもできます。
  PARTITION BY (city)
  -- バケッティング方法としてハッシュバケット法を使用し、バケッティングキーを指定する必要があります。
  DISTRIBUTED BY HASH(city,id); 
  ```

#### パーティション化

パーティション化の手法は、テーブルを複数のパーティションに分割します。パーティション化は主に、パーティションキーに基づいてテーブルを異なる管理単位（パーティション）に分割するために使用されます。各パーティションに対して、バケット数、ホットデータとコールドデータの保存戦略、記憶媒体のタイプ、レプリカの数などのストレージ戦略を設定できます。StarRocksは、クラスター内で異なるタイプの記憶媒体を使用することを許可しています。たとえば、最新のデータをソリッドステートドライブ（SSD）に保存してクエリパフォーマンスを向上させ、履歴データをSATAハードドライブに保存してストレージコストを削減することができます。

| **パーティション化の手法**                   | **シナリオ**                                                    | **パーティションを作成する方法**               |
| ------------------------------------- | ------------------------------------------------------------ | ------------------------------------------ |
| 式に基づくパーティション化 (推奨) | 以前は自動パーティション化として知られていました。このパーティション化の手法はより柔軟で使いやすく、連続した日付範囲や列挙値に基づいてデータをクエリおよび管理するほとんどのシナリオに適しています。 | データロード中に自動的に作成されます |
| レンジパーティション化 (レガシー)           | 典型的なシナリオは、連続した日付/数値範囲に基づいて頻繁にクエリおよび管理されるシンプルで順序付けられたデータを保存することです。たとえば、特定のケースでは、履歴データを月ごとにパーティション化し、最近のデータを日ごとにパーティション化する必要があります。 | 手動で、動的に、またはバッチで作成されます |
| リストパーティション化 (レガシー)            | 典型的なシナリオは、列挙値に基づいてデータをクエリおよび管理し、各パーティション列の異なる値を含むデータを含む必要がある場合です。たとえば、国や都市に基づいて頻繁にデータをクエリおよび管理する場合、この方法を使用し、`city`をパーティション列として選択できます。したがって、1つのパーティションは同じ国に属する複数の都市のデータを保存できます。 | 手動で作成されます                           |

##### パーティション列と粒度の選択方法

パーティションキーは1つ以上のパーティション列で構成されます。適切なパーティション列を選択することで、クエリ時にスキャンするデータ量を効果的に減らすことができます。ほとんどのビジネスシステムでは、時間に基づくパーティション化が一般的に採用されており、期限切れデータの削除による特定の問題を解決し、ホットデータとコールドデータの階層型ストレージの管理を容易にします。この場合、式に基づくパーティション化またはレンジパーティション化を使用し、時間列をパーティション列として指定できます。さらに、データが頻繁にENUM値に基づいてクエリおよび管理される場合、式に基づくパーティション化またはリストパーティション化を使用し、これらの値を含む列をパーティション列として指定できます。
- パーティション粒度を選択する際には、データ量、クエリパターン、データ管理の粒度を考慮する必要があります。
  - 例1: テーブル内の月間データ量が少ない場合、日ごとにパーティション化するよりも月ごとにパーティション化することでメタデータの量を減らし、メタデータ管理とスケジューリングのリソース消費を削減できます。
  - 例2: テーブル内の月間データ量が多く、クエリが特定の日のデータを主に要求する場合、日ごとにパーティション化することでクエリ時にスキャンするデータ量を効果的に減らすことができます。
  - 例3: データが日ごとに期限切れになる必要がある場合、日ごとにパーティション化することをお勧めします。

#### バケッティング

バケッティングの手法は、パーティションを複数のバケットに分割します。バケット内のデータはtabletと呼ばれます。

サポートされているバケッティング方法は、[ランダムバケット法](#random-bucketing-since-v31) (v3.1以降)、[ハッシュバケット法](#hash-bucketing)、および [レンジベースのバケット法](#range-based-bucketing) (v4.1以降) です。

- ランダムバケット法: テーブル作成時またはパーティション追加時にバケッティングキーを設定する必要はありません。パーティション内のデータは異なるバケットにランダムに分配されます。

- ハッシュバケット法: テーブル作成時またはパーティション追加時にバケッティングキーを指定する必要があります。同じパーティション内のデータはバケッティングキーの値に基づいてバケットに分割され、バケッティングキーの同じ値を持つ行は対応するユニークなバケットに分配されます。

- レンジベースのバケット法: v4.1 以降、FE 設定 `enable_range_distribution` を有効にすると、キータイプまたは `ORDER BY` 句を明示的に指定し、`DISTRIBUTED BY` 句を指定しないテーブルでは、それらの列の範囲に基づいて同一パーティション内のデータがバケットに分散されます。Tablet は自動分割・統合に対応しており、データ偏りを緩和できます。共有データモードでは、これはデフォルトで有効です。`enable_range_distribution` を `false` に設定すると無効化できます。この設定は共有なしモードでは効果がありません。

バケット数: デフォルトでは、StarRocksは自動的にバケット数を設定します (v2.5.7以降)。バケット数を手動で設定することもできます。詳細については、[バケット数の決定](#set-the-number-of-buckets)を参照してください。

## パーティションの作成と管理

### パーティションの作成

#### 式に基づくパーティション化 (推奨)

> **注意**
>
> StarRocksの共有データモードは、v3.1.0から時間関数式を、v3.1.1から列式をサポートしています。

v3.0以降、StarRocksは[式に基づくパーティション化](expression_partitioning.md)をサポートしており、以前は自動パーティション化として知られていました。このパーティション化の手法は、連続した日付範囲やENUM値に基づいてデータをクエリおよび管理するほとんどのシナリオに適しています。

テーブル作成時にパーティション式を設定するだけで、StarRocksはデータロード中に自動的にパーティションを作成します。事前に多数のパーティションを手動で作成する必要はなく、動的パーティションプロパティを設定する必要もありません。

v3.4以降、式に基づくパーティション化はさらに最適化され、すべてのパーティション戦略を統一し、より複雑なソリューションをサポートします。ほとんどの場合に推奨されており、将来のリリースで他のパーティション戦略を置き換える予定です。

例1: DATETIME列を使用したシンプルな時間関数式。

```SQL
CREATE TABLE site_access(
    event_day DATETIME NOT NULL,
    site_id INT DEFAULT '10',
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT '',
    pv BIGINT DEFAULT '0'
)
DUPLICATE KEY(event_day, site_id, city_code, user_name)
PARTITION BY time_slice(event_day, INTERVAL 7 day)
DISTRIBUTED BY HASH(event_day, site_id)
```

例2: 複数の列を使用した列式。

```SQL
CREATE TABLE t_recharge_detail1 (
    id bigint,
    user_id bigint,
    recharge_money decimal(32,2), 
    city varchar(20) not null,
    dt varchar(20) not null
)
DUPLICATE KEY(id)
PARTITION BY dt,city
DISTRIBUTED BY HASH(`id`);
```

例3: Unixタイムスタンプ列を使用した複雑な時間関数式。

```SQL
CREATE TABLE orders (
    ts BIGINT NOT NULL,
    id BIGINT NOT NULL,
    city STRING NOT NULL
)
PARTITION BY from_unixtime(ts,'%Y%m%d');
```

例4: 時間関数式と列式の混合式。

```SQL
CREATE TABLE orders (
    ts BIGINT NOT NULL,
    id BIGINT NOT NULL,
    city STRING NOT NULL
)
PARTITION BY from_unixtime(ts,'%Y%m%d'), city;
```

#### レンジパーティション化

[レンジパーティション化](./dynamic_partitioning.md)は、時系列データや連続した数値データなどのシンプルな連続データを保存するのに適しています。

##### パーティションを手動で作成

各パーティションとパーティション列の値の範囲とのマッピング関係を定義します。

###### パーティション列が日付型の場合

    ```SQL
    CREATE TABLE site_access(
        event_day DATE,
        site_id INT,
        city_code VARCHAR(100),
        user_name VARCHAR(32),
        pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY(event_day, site_id, city_code, user_name)
    PARTITION BY RANGE(event_day)(
        PARTITION p1 VALUES LESS THAN ("2020-01-31"),
        PARTITION p2 VALUES LESS THAN ("2020-02-29"),
        PARTITION p3 VALUES LESS THAN ("2020-03-31")
    )
    DISTRIBUTED BY HASH(site_id);
    ```

###### パーティション列が整数型の場合

    ```SQL
    CREATE TABLE site_access(
        datekey INT,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        PARTITION p1 VALUES LESS THAN ("20200131"),
        PARTITION p2 VALUES LESS THAN ("20200229"),
        PARTITION p3 VALUES LESS THAN ("20200331")
    )
    DISTRIBUTED BY HASH(site_id);
    ```

###### 3つの特定の時間関数をパーティション列として使用できます (v3.3.0以降でサポート)
  
  パーティション列の値の範囲とパーティションのマッピング関係を明示的に定義する際には、特定の時間関数を使用してタイムスタンプまたは文字列のパーティション列の値を日付値に変換し、変換された日付値に基づいてパーティションを分割することができます。

  <Tabs groupId="manual partitioning">
  <TabItem value="example1" label="パーティション列の値がタイムスタンプの場合" default>

  ```SQL
  -- 秒単位の10桁のタイムスタンプ、例: 1703832553。
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT SUM DEFAULT '0'
    )
  AGGREGATE KEY(event_time, site_id, city_code, user_name)
  PARTITION BY RANGE(from_unixtime(event_time)) (
      PARTITION p1 VALUES LESS THAN ("2021-01-01"),
      PARTITION p2 VALUES LESS THAN ("2021-01-02"),
      PARTITION p3 VALUES LESS THAN ("2021-01-03")
  )
  DISTRIBUTED BY HASH(site_id)
  ;
  
  -- ミリ秒単位の13桁のタイムスタンプ、例: 1703832553219。
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT SUM DEFAULT '0'
    )
  AGGREGATE KEY(event_time, site_id, city_code, user_name)
  PARTITION BY RANGE(from_unixtime_ms(event_time))(
      PARTITION p1 VALUES LESS THAN ("2021-01-01"),
      PARTITION p2 VALUES LESS THAN ("2021-01-02"),
      PARTITION p3 VALUES LESS THAN ("2021-01-03")
  )
  DISTRIBUTED BY HASH(site_id);
  ```

  </TabItem>
  <TabItem value="example2" label="パーティション列の値が文字列の場合">

    ```SQL
    CREATE TABLE site_access (
         event_time  varchar(100),
         site_id INT,
         city_code SMALLINT,
         user_name VARCHAR(32),
         pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY(event_time, site_id, city_code, user_name)
    PARTITION BY RANGE(str2date(event_time, '%Y-%m-%d'))(
        PARTITION p1 VALUES LESS THAN ("2021-01-01"),
        PARTITION p2 VALUES LESS THAN ("2021-01-02"),
        PARTITION p3 VALUES LESS THAN ("2021-01-03")
    )
    DISTRIBUTED BY HASH(site_id);
    ```

  </TabItem>
  </Tabs>

##### 動的パーティション化

[動的パーティション化](dynamic_partitioning.md#動的パーティション化)関連のプロパティは、テーブル作成時に設定されます。StarRocksは、データの新鮮さを確保するために、新しいパーティションを事前に自動的に作成し、期限切れのパーティションを削除します。これにより、パーティションのタイムトゥリブ (TTL) 管理が実現されます。

式に基づくパーティション化によって提供される自動パーティション作成機能とは異なり、動的パーティション化はプロパティに基づいて定期的に新しいパーティションを作成することしかできません。新しいデータがこれらのパーティションに属していない場合、ロードジョブに対してエラーが返されます。ただし、式に基づくパーティション化によって提供される自動パーティション作成機能は、ロードされたデータに基づいて常に対応する新しいパーティションを作成できます。

##### 複数のパーティションをバッチで作成

テーブル作成時および作成後に複数のパーティションをバッチで作成できます。`START()` と `END()` でバッチで作成されるすべてのパーティションの開始時刻と終了時刻を指定し、`EVERY()` でパーティションの増分値を指定します。ただし、パーティションの範囲は左閉右開であり、開始時刻を含み、終了時刻を含まないことに注意してください。パーティションの命名ルールは動的パーティション化と同じです。

###### パーティション列が日付型の場合

  パーティション列が日付型の場合、テーブル作成時に `START()` と `END()` を使用してバッチで作成されるすべてのパーティションの開始日と終了日を指定し、`EVERY(INTERVAL xxx)` を使用して2つのパーティション間の増分間隔を指定できます。現在、間隔の粒度は `HOUR` (v3.0以降)、`DAY`、`WEEK`、`MONTH`、および `YEAR` をサポートしています。

  <Tabs groupId="batch partitioning(date)">
  <TabItem value="example1" label="同じ日付間隔で" default>
  
  次の例では、バッチで作成されるパーティションは `2021-01-01` から始まり、`2021-01-04` で終わり、パーティションの増分は1日です:  

    ```SQL
    CREATE TABLE site_access (
        datekey DATE,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("2021-01-01") END ("2021-01-04") EVERY (INTERVAL 1 DAY)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

    これは、CREATE TABLE文で次の `PARTITION BY` 句を使用するのと同等です:

    ```SQL
    PARTITION BY RANGE (datekey) (
        PARTITION p20210101 VALUES [('2021-01-01'), ('2021-01-02')),
        PARTITION p20210102 VALUES [('2021-01-02'), ('2021-01-03')),
        PARTITION p20210103 VALUES [('2021-01-03'), ('2021-01-04'))
    )
    ```

  </TabItem>
  <TabItem value="example2" label="異なる日付間隔で">

  異なる増分間隔を持つ日付パーティションのバッチを作成するには、各バッチのパーティションに対して `EVERY` で異なる増分間隔を指定します（異なるバッチ間でパーティション範囲が重ならないようにしてください）。各バッチのパーティションは、`START (xxx) END (xxx) EVERY (xxx)` 句に従って作成されます。例:

    ```SQL
    CREATE TABLE site_access (
        datekey DATE,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("2019-01-01") END ("2021-01-01") EVERY (INTERVAL 1 YEAR),
        START ("2021-01-01") END ("2021-05-01") EVERY (INTERVAL 1 MONTH),
        START ("2021-05-01") END ("2021-05-04") EVERY (INTERVAL 1 DAY)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

    これは、CREATE TABLE文で次の `PARTITION BY` 句を使用するのと同等です:

    ```SQL
    PARTITION BY RANGE (datekey) (
        PARTITION p2019 VALUES [('2019-01-01'), ('2020-01-01')),
        PARTITION p2020 VALUES [('2020-01-01'), ('2021-01-01')),
        PARTITION p202101 VALUES [('2021-01-01'), ('2021-02-01')),
        PARTITION p202102 VALUES [('2021-02-01'), ('2021-03-01')),
        PARTITION p202103 VALUES [('2021-03-01'), ('2021-04-01')),
        PARTITION p202104 VALUES [('2021-04-01'), ('2021-05-01')),
        PARTITION p20210501 VALUES [('2021-05-01'), ('2021-05-02')),
        PARTITION p20210502 VALUES [('2021-05-02'), ('2021-05-03')),
        PARTITION p20210503 VALUES [('2021-05-03'), ('2021-05-04'))
    )
    ```

    </TabItem>
    </Tabs>

###### パーティション列が整数型の場合

  パーティション列のデータ型がINTの場合、`START` と `END` でパーティションの範囲を指定し、`EVERY` で増分値を定義します。例:

  > **注意**
  >
  > **START()** および **END()** のパーティション列の値はダブルクォーテーションで囲む必要がありますが、**EVERY()** の増分値はダブルクォーテーションで囲む必要はありません。

  <Tabs groupId="batch partitioning(integer)">
  <TabItem value="example1" label="同じ数値間隔で" default>

  次の例では、すべてのパーティションの範囲は `1` から始まり、`5` で終わり、パーティションの増分は `1` です:

    ```SQL
    CREATE TABLE site_access (
        datekey INT,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("1") END ("5") EVERY (1)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

  これは、CREATE TABLE文で次の `PARTITION BY` 句を使用するのと同等です:

    ```SQL
    PARTITION BY RANGE (datekey) (
        PARTITION p1 VALUES [("1"), ("2")),
        PARTITION p2 VALUES [("2"), ("3")),
        PARTITION p3 VALUES [("3"), ("4")),
        PARTITION p4 VALUES [("4"), ("5"))
    )
    ```

  </TabItem>
  <TabItem value="example2" label="異なる数値間隔で">

  異なる増分間隔を持つ数値パーティションのバッチを作成するには、各バッチのパーティションに対して `EVERY` で異なる増分間隔を指定します（異なるバッチ間でパーティション範囲が重ならないようにしてください）。各バッチのパーティションは、`START (xxx) END (xxx) EVERY (xxx)` 句に従って作成されます。例:

    ```SQL
    CREATE TABLE site_access (
        datekey INT,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("1") END ("10") EVERY (1),
        START ("10") END ("100") EVERY (10)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

  </TabItem>
  </Tabs>

###### 3つの特定の時間関数をパーティション列として使用できます (v3.3.0以降でサポート)
  
  パーティション列の値の範囲とパーティションのマッピング関係を明示的に定義する際には、特定の時間関数を使用してタイムスタンプまたは文字列のパーティション列の値を日付値に変換し、変換された日付値に基づいてパーティションを分割することができます。

  <Tabs groupId="batch partitioning(timestamp and string)">
  <TabItem value="example1" label="パーティション列の値がタイムスタンプの場合" default>

  ```SQL
  -- 秒単位の10桁のタイムスタンプ、例: 1703832553。
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT DEFAULT '0'
    )
  PARTITION BY RANGE(from_unixtime(event_time)) (
      START ("2021-01-01") END ("2021-01-10") EVERY (INTERVAL 1 DAY)
  )
  DISTRIBUTED BY HASH(site_id);
  -- ミリ秒単位の13桁のタイムスタンプ、例: 1703832553219。
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT DEFAULT '0'
  )
  PARTITION BY RANGE(from_unixtime_ms(event_time))(
      START ("2021-01-01") END ("2021-01-10") EVERY (INTERVAL 1 DAY)
  )
  DISTRIBUTED BY HASH(site_id);
  ```

  </TabItem>
  <TabItem value="example2" label="パーティション列の値が文字列の場合">

    ```SQL
    CREATE TABLE site_access (
         event_time  varchar(100),
         site_id INT,
         city_code SMALLINT,
         user_name VARCHAR(32),
         pv BIGINT DEFAULT '0'
  )
    PARTITION BY RANGE(str2date(event_time, '%Y-%m-%d'))(
        START ("2021-01-01") END ("2021-01-10") EVERY (INTERVAL 1 DAY)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

  </TabItem>
  </Tabs>

#### リストパーティション化 (v3.1以降)

[List Partitioning](list_partitioning.md) は、列挙値に基づいてデータを効率的に管理し、クエリを高速化するのに適しています。特に、パーティション列に異なる値を持つデータを含む必要があるシナリオで有用です。たとえば、国や都市に基づいて頻繁にデータをクエリおよび管理する場合、このパーティション化方法を使用し、`city` 列をパーティション列として選択できます。この場合、1つのパーティションは1つの国に属するさまざまな都市のデータを含むことができます。

StarRocksは、各パーティションの事前定義された値リストの明示的なマッピングに基づいてデータを対応するパーティションに保存します。

### パーティションの管理

#### パーティションの追加

レンジパーティション化とリストパーティション化の場合、新しいデータを保存するために新しいパーティションを手動で追加できます。ただし、式に基づくパーティション化の場合、パーティションはデータロード中に自動的に作成されるため、その必要はありません。

次のステートメントは、新しい月のデータを保存するためにテーブル `site_access` に新しいパーティションを追加します:

```SQL
ALTER TABLE site_access
ADD PARTITION p4 VALUES LESS THAN ("2020-04-30")
DISTRIBUTED BY HASH(site_id);
```

#### パーティションの削除

次のステートメントは、テーブル `site_access` からパーティション `p1` を削除します。

> **注意**
>
> この操作は、パーティション内のデータを即座に削除するわけではありません。データは一定期間（デフォルトで1日）ゴミ箱に保持されます。パーティションを誤って削除した場合、[RECOVER](../../sql-reference/sql-statements/backup_restore/RECOVER.md) コマンドを使用してパーティションとそのデータを復元できます。

```SQL
ALTER TABLE site_access
DROP PARTITION p1;
```

#### パーティションの復元

次のステートメントは、テーブル `site_access` にパーティション `p1` とそのデータを復元します。

```SQL
RECOVER PARTITION p1 FROM site_access;
```

#### パーティションの表示

次のステートメントは、テーブル `site_access` のすべてのパーティションの詳細を返します。

```SQL
SHOW PARTITIONS FROM site_access;
```

## バケッティングの設定

### ランダムバケット法 (v3.1以降)

StarRocksは、パーティション内のデータをすべてのバケットにランダムに分配します。これは、データサイズが小さく、クエリパフォーマンスの要件が比較的低いシナリオに適しています。バケッティング方法を設定しない場合、StarRocksはデフォルトでランダムバケット法を使用し、バケット数を自動的に設定します。共有データモードでは、キータイプまたは `ORDER BY` 句を指定し、`DISTRIBUTED BY` 句を指定しないテーブルは、代わりにデフォルトでレンジベースのバケット法を使用します。[レンジベースのバケット法](#range-based-bucketing)を参照してください。

ただし、大量のデータをクエリし、特定の列をフィルタ条件として頻繁に使用する場合、ランダムバケット法によるクエリパフォーマンスが最適でない可能性があります。このようなシナリオでは、[ハッシュバケット法](#hash-bucketing)を使用することをお勧めします。これらの列がクエリのフィルタ条件として使用される場合、クエリがヒットする少数のバケット内のデータのみをスキャンおよび計算する必要があり、クエリパフォーマンスを大幅に向上させることができます。

#### 制限事項

- ランダムバケット法を使用して重複キーテーブルを作成することしかできません。
- ランダムにバケット化されたテーブルを[Colocation Group](../../using_starrocks/Colocate_join.md)に属させることはできません。
- Spark Loadを使用してランダムにバケット化されたテーブルにデータをロードすることはできません。

次のCREATE TABLEの例では、`DISTRIBUTED BY xxx` ステートメントが使用されていないため、StarRocksはデフォルトでランダムバケット法を使用し、バケット数を自動的に設定します。

```SQL
CREATE TABLE site_access1(
    event_day DATE,
    site_id INT DEFAULT '10', 
    pv BIGINT DEFAULT '0' ,
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT ''
)
DUPLICATE KEY(event_day,site_id,pv);
```

また、ステートメント内で明示的に句を指定することもできます:

```SQL
CREATE TABLE site_access1(
    event_day DATE,
    site_id INT DEFAULT '10', 
    pv BIGINT DEFAULT '0' ,
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT ''
)
DUPLICATE KEY(event_day,site_id,pv)
DISTRIBUTED BY RANDOM BUCKETS;
```


ただし、StarRocksのバケッティングメカニズムに精通している場合、ランダムバケット法を使用してテーブルを作成する際にバケット数を手動で設定することもできます。

```SQL
CREATE TABLE site_access2(
    event_day DATE,
    site_id INT DEFAULT '10', 
    pv BIGINT DEFAULT '0' ,
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT ''
)
DUPLICATE KEY(event_day,site_id,pv)
DISTRIBUTED BY RANDOM BUCKETS 8; -- バケット数を8に手動で設定
```

### ハッシュバケット法

StarRocksは、バケッティングキーと[バケット数](#set-the-number-of-buckets)に基づいて、パーティション内のデータをバケットに細分化するためにハッシュバケット法を使用できます。ハッシュバケット法では、ハッシュ関数がデータのバケッティングキーの値を入力として受け取り、ハッシュ値を計算します。データは、ハッシュ値とバケットの間のマッピングに基づいて対応するバケットに保存されます。

#### 利点

- クエリパフォーマンスの向上: 同じバケッティングキーの値を持つ行は同じバケットに保存され、クエリ時にスキャンするデータ量を減らします。

- 均等なデータ分散: 高いカーディナリティ（ユニークな値の数が多い）を持つ列をバケッティングキーとして選択することで、データをバケット間でより均等に分散できます。

#### バケッティング列の選択方法

次の2つの要件を満たす列をバケッティング列として選択することをお勧めします。

- 高いカーディナリティを持つ列（例: ID）
- クエリのフィルタとして頻繁に使用される列

ただし、どの列も両方の要件を満たさない場合、クエリの複雑さに応じてバケッティング列を決定する必要があります。

- クエリが複雑な場合、データをすべてのバケット間でできるだけ均等に分散し、クラスターのリソース利用率を向上させるために、高いカーディナリティを持つ列をバケッティング列として選択することをお勧めします。
- クエリが比較的シンプルな場合、クエリでフィルタ条件として頻繁に使用される列をバケッティング列として選択し、クエリ効率を向上させることをお勧めします。

パーティションデータが1つのバケッティング列を使用してすべてのバケット間で均等に分散できない場合、複数のバケッティング列を選択できます。ただし、3列を超えないことをお勧めします。

#### 注意事項

##### テーブルを作成する際、バケッティング列を指定する必要があります
- バケッティング列のデータ型は、INTEGER、DECIMAL、DATE/DATETIME、またはCHAR/VARCHAR/STRINGである必要があります。
- 3.2以降、テーブル作成後にALTER TABLEを使用してバケッティング列を変更できます。

#### 例

次の例では、`site_access` テーブルは `site_id` をバケッティング列として作成されます。さらに、`site_access` テーブルのデータがクエリされる際、データはサイトごとにフィルタリングされることがよくあります。`site_id` をバケッティングキーとして使用することで、クエリ時に関連のないバケットを大幅に削減できます。

```SQL
CREATE TABLE site_access(
    event_day DATE,
    site_id INT DEFAULT '10',
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT '',
    pv BIGINT SUM DEFAULT '0'
)
AGGREGATE KEY(event_day, site_id, city_code, user_name)
PARTITION BY RANGE(event_day)
(
    PARTITION p1 VALUES LESS THAN ("2020-01-31"),
    PARTITION p2 VALUES LESS THAN ("2020-02-29"),
    PARTITION p3 VALUES LESS THAN ("2020-03-31")
)
DISTRIBUTED BY HASH(site_id);
```

テーブル `site_access` の各パーティションに10個のバケットがあると仮定します。次のクエリでは、10個のバケットのうち9個が削除されるため、StarRocksは `site_access` テーブルのデータの1/10のみをスキャンする必要があります:

```SQL
select sum(pv)
from site_access
where site_id = 54321;
```

ただし、`site_id` が不均等に分散され、多くのクエリが少数のサイトのデータのみを要求する場合、1つのバケッティング列のみを使用すると、深刻なデータスキューが発生し、システムのパフォーマンスボトルネックを引き起こす可能性があります。この場合、バケッティング列の組み合わせを使用できます。たとえば、次のステートメントでは、`site_id` と `city_code` をバケッティング列として使用しています。

```SQL
CREATE TABLE site_access
(
    site_id INT DEFAULT '10',
    city_code SMALLINT,
    user_name VARCHAR(32) DEFAULT '',
    pv BIGINT SUM DEFAULT '0'
)
AGGREGATE KEY(site_id, city_code, user_name)
DISTRIBUTED BY HASH(site_id,city_code);
```

実際には、ビジネスの特性に基づいて1つまたは2つのバケッティング列を使用できます。1つのバケッティング列 `site_id` を使用することは、短いクエリに非常に有益であり、ノード間のデータ交換を減らし、クラスター全体のパフォーマンスを向上させます。一方、2つのバケッティング列 `site_id` と `city_code` を採用することは、長いクエリに有利であり、分散クラスターの全体的な並行性を活用してパフォーマンスを大幅に向上させることができます。

> **注意**
>
> - 短いクエリは少量のデータをスキャンし、単一のノードで完了できます。
> - 長いクエリは大量のデータをスキャンし、分散クラスター内の複数のノードで並行スキャンすることでパフォーマンスを大幅に向上させることができます。

### レンジベースのバケット分散

v4.1 以降、StarRocks は**レンジベースの分散セマンティクス**をサポートしており、これは FE 設定の `enable_range_distribution` によって制御されます。共有データクラスタではデフォルトで有効になっています。範囲ベースの分散セマンティクスは、小規模テナントや顧客向けシナリオにおけるパフォーマンスの問題に対処し、データの偏りを処理するための適応型メカニズムを実現します。データはキー列のデータ範囲に従って順序付けられ、各タブレットには特定の範囲のデータが含まれます。既存のテーブルについては、タブレットを分割または統合することで、タブレットサイズの動的な管理を行うことができます。範囲ベースの分散セマンティクスを用いてテーブルを作成する場合、コロケート結合がサポートされます。

この分散セマンティクスは、従来のデフォルト動作と以下の点で異なります：

- キータイプ（AGGREGATE KEY / UNIQUE KEY / PRIMARY KEY / DUPLICATE KEY）が明示的に指定され、かつ `DISTRIBUTED BY` が指定されていない場合、デフォルトでレンジ分散が適用されます。
- キータイプ、`DISTRIBUTED BY`、`ORDER BY` のいずれも指定されていない場合、ランダムバケット方式の Duplicate Key テーブルが作成されます。
- キータイプと `DISTRIBUTED BY` が指定されていないが、`ORDER BY` が指定されている場合、レンジ分散方式の重複キーテーブルが作成されます。この場合、`DUPLICATE KEY` と `ORDER BY` は同等であり、相互に代替可能です。
- `DUPLICATE KEY` と `ORDER BY` の両方が指定されている場合、`ORDER BY` のみが有効となり、`DUPLICATE KEY` は無視されます。
- `colocate_with` プロパティを指定する場合は、コロケーショングループに加えて、コロケーション対象の列も指定する必要があります。コロケーション対象の列は、ソート列のプレフィックスでなければならず、デフォルトのコロケーション対象列はソート列となります。

#### 利点

**概念が少なく、使いやすい**

- 多くの場合、テーブル作成はカラム定義と `ORDER BY` のみで完結します。
- `DISTRIBUTED BY` を明示的に指定する必要がありません。

**データスキューへの対応**

- Tablet は自動的に分割・統合され、データ分布を動的に再調整することでスキューを緩和します。詳細は [ALTER TABLE - Split or merge tablets](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md#split-or-merge-tablets) を参照してください。

**データローカリティと分散のバランス**

- 小規模テナントのデータは単一の BE/CN に集約され、ローカリティを最大化します。
- 大規模テナントのデータは複数の BE/CN に分散され、スケーラビリティと性能を確保します。

**時間パーティションへの非依存**

- データ管理において時間パーティションは必須ではありません。
- 単一パーティションで大量データを保持可能であり、パーティションごとのデータ量に大きな差を持たせることもできます。これにより、要件に応じた柔軟なパーティション設計が可能です。

#### 注意事項

- 本機能は v4.1 以降でサポートされます。共有データモードでは、FE 設定 `enable_range_distribution` によって制御され、デフォルトで有効です。
- 無効にして従来のデフォルト分散に戻すには、FE 設定 `enable_range_distribution` を `false` に設定します。共有なしモードでは効果がありません。

#### タブレットの目標サイズ

テーブルプロパティ `tablet_reshard_target_size` は v4.2.1 以降でサポートされています。

レンジ分散のテーブルでは、タブレットの自動分割と自動統合によって、各タブレットのサイズが目標サイズ前後に保たれます。デフォルトでは、すべてのテーブルが FE 設定 `tablet_reshard_target_size`（デフォルト：10 GB）を目標サイズとして使用します。テーブルごとに目標サイズを指定するには、テーブル作成時にテーブルプロパティ `tablet_reshard_target_size`（単位：バイト）に正の整数を設定します。作成後は `ALTER TABLE ... SET` で変更できます。このテーブルプロパティは FE 設定と同じ名前で、レンジ分散のテーブルでのみサポートされます。それ以外のテーブルに設定すると、`tablet_reshard_target_size is only supported for range-distributed tables` というエラーになります。

```SQL
CREATE TABLE orders (
    tenant_id varchar(128),
    created_time datetime,
    id int,
    amount decimal(18, 2)
)
DUPLICATE KEY (tenant_id, created_time, id)
PROPERTIES ("tablet_reshard_target_size" = "1073741824");

-- テーブルの目標サイズを 4 GB に変更します。
ALTER TABLE orders SET ("tablet_reshard_target_size" = "4294967296");

-- プロパティを削除します。テーブルは再び FE 設定 tablet_reshard_target_size に従います。
ALTER TABLE orders SET ("tablet_reshard_target_size" = "");
```

このプロパティを設定したテーブルでは、次の処理で FE 設定の代わりにプロパティの値が使用されます。

- 自動分割：タブレットがプロパティ値の 1.5 倍（切り上げ）に達すると、プロパティ値前後のサイズのタブレットに分割されます。
- 自動統合（FE 設定 `tablet_reshard_enable_tablet_merge` で有効にした場合）：隣接する 2 つのタブレットの合計サイズがプロパティ値の 80%（切り上げ）を下回ると実行されます。統合される各グループの合計サイズはプロパティ値を超えません。
- `ALTER TABLE ... SPLIT TABLET` と `ALTER TABLE ... MERGE TABLET` は、ステートメントの `PROPERTIES` で `tablet_reshard_target_size` を指定しない場合、プロパティ値を目標サイズとして使用します。
- データロード時のタブレットの事前分割、`ALTER TABLE ... ORDER BY` などのオンラインでのソートキー変更、およびこのテーブルの Rollup でも、新しいタブレットはプロパティ値を目標サイズとして作成されます。

詳細は [ALTER TABLE - Tablet サイズの調整](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md#tablet-サイズの調整) を参照してください。

このテーブルプロパティにデフォルト値はありません。このプロパティを設定していないテーブルは FE 設定 `tablet_reshard_target_size` に従い、この設定を後から変更した場合も、変更後の値に従います。`0`、負の値、数値以外の値を指定するとエラーになります。

FE 設定 `tablet_reshard_target_size` を `0` に設定すると、このテーブルプロパティを設定したテーブルも含め、すべてのテーブルで自動分割と自動統合が無効になります。この設定を正の値に戻すと、テーブルプロパティが再び有効になります。

:::note

`SHOW CREATE TABLE` は、`tablet_reshard_target_size` プロパティを設定したテーブルについて、このプロパティを含むステートメントを返します。レンジ分散がデフォルトではない環境（FE 設定 `enable_range_distribution` が `false` の場合、または共有なしモード）では、このステートメントはハッシュバケット法またはランダムバケット法のテーブルを作成しようとするため、レンジ分散のテーブル専用であるこのプロパティによってエラーになります。このプロパティをサポートしないバージョンでは、不明なプロパティとして拒否されます。これらの環境で実行する前に、このプロパティを削除してください。

:::

#### 例

##### 範囲ベースの分布セマンティクスを使用した新しいテーブルの作成

以下の例では、パーティション構文を省略しています。

**重複キーテーブル：**

```SQL
-- DUPLICATE KEY を指定すると、キー列の範囲に基づいて分散されます。
CREATE TABLE dup_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
DUPLICATE KEY (tenant_id, created_time, id);

-- ORDER BY を指定すると重複キーテーブル作成され、ソートキーの範囲で分散されます。
CREATE TABLE dup_table_order (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
ORDER BY (tenant_id, created_time, id);

-- DUPLICATE KEY と ORDER BY の両方が未指定の場合、ランダムバケット方式の重複キーテーブル作成されます。
CREATE TABLE random_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
);
```

**主キーテーブル / 集計テーブル / ユニークキーテーブル：**

```SQL
-- Primary Key テーブルの例：
-- キータイプとキー列を指定すると、キー列の範囲で分散されます。
CREATE TABLE pk_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
PRIMARY KEY (tenant_id, created_time, id);
```

**コロケーション結合を含むテーブル：**

:::note
コロケーショングループに加えて、`colocate_with` プロパティで、`<colocation_group>:<colocated_column>[,<colocated_column>]` という形式で、コロケーション対象の列を指定する必要があります。
- コロケーション対象の列は、ソート列のプレフィックスでなければなりません。
- 同じコロケーショングループ内のテーブルは、コロケーション対象の列の型、数、順序が同一でなければなりません。
- テーブル作成後は、コロケーション対象の列の型を変更できません（VARCHAR 列の長さを増やす変更も含みます）。
- v4.2.1 以降、テーブル作成後もソートキーをオンラインで変更できます（`ALTER TABLE ... ORDER BY`、キー列の追加または削除、整数型のソートキー列の拡張）。ただし、新しいソートキーは、コロケーション対象の列を同じ順序・同じ型のまま先頭に含む必要があります。コロケーション対象の列の削除、順序の入れ替え、型の変更を伴う変更は拒否されます。変更後もテーブルは同じコロケーショングループに属し、Colocate Join を引き続き利用できます。
- デフォルトのコロケーション対象の列は、ソート列です。
- `colocate_with` でコロケーショングループのみを指定している場合、ソートキーの変更によってソートキーの列数がコロケーション対象の列数より多くなると、StarRocks はこのプロパティをコロケーション対象の列を明示する形式 `<colocation_group>:<colocated_column>[,<colocated_column>]` に書き換えます。以後、`SHOW CREATE TABLE` にはこの形式が表示されます。
- v4.2.1 以降、Rollup と同期マテリアライズドビューを作成できます。ただし、そのソートキーは、コロケーション対象の列を同じ順序・同じ型のまま先頭に含む必要があります。`CREATE TABLE ... ROLLUP (...)` で定義した Rollup はキー列でソートされ、その中に記述した `ORDER BY` は使用されません。そのため、この Rollup のキー列は、コロケーション対象の列を同じ順序・同じ型のまま先頭に含む必要があります。同期マテリアライズドビューのソートキーは、`SELECT` リストの先頭にある集計されていない列で、順序は `SELECT` での順序に従います。`GROUP BY`、集計、`DISTINCT` のいずれも含まないビューでは、ソートキーは `SELECT` リストのプレフィックス（最大 3 列かつ 36 バイト以内。VARCHAR 列があればその列まで、キーにできない型（FLOAT、DOUBLE など）の列があればその直前まで）となり、`ORDER BY` では変更できません。このようなビューのソートキーを指定するには、代わりに `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)` を使用してください。Rollup または同期マテリアライズドビューを持つテーブルでは、上記のソートキーの変更はサポートされません。
:::

```SQL
-- `colocate_with` プロパティが指定されている場合、
-- コロケーション対象の列で同じ値を持つデータは、同じ BE/CN のセットに分散されます。
CREATE TABLE pk_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
PRIMARY KEY (tenant_id, created_time, id)
PROPERTIES(
    "colocate_with" = "colocation_group1:tenant_id,created_time"
)
```

##### タブレットを分割または統合して、既存のテーブルを最適化する

タブレットの分割および統合に関する詳細な手順については、[ALTER TABLE - Split or merge tablets](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md#split-or-merge-tablets) を参照してください。

- 表内にあるすべての条件を満たすタブレットを、テーブルの目標サイズ (デフォルトは 10 GB) に従って分割する。

```SQL
ALTER TABLE table1 SPLIT TABLETS;
```

- 表内にあるすべての条件を満たすタブレットを、2 GB を目標サイズとして結合する。

```SQL
ALTER TABLE table1 MERGE TABLETS
PROPERTIES (
    "tablet_reshard_target_size"="2147483648");
```

#### 制限事項

レンジ分散方式のテーブルでは、以下の操作はサポートされていません：

| DDL | 理由 |
| --- | --- |
| `ORDER BY` 句を持たない `ALTER TABLE ... ADD ROLLUP ...` | 普通の同期 Rollup は、ベーステーブルと Rollup テーブルの tablet が 1 対 1 で対応し行順序が一致していることを前提としますが、レンジ分散ではこれを満たせません。代わりに `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)` を使用してください。共有データのレンジ分散テーブルでは（v4.2 以降）独立したソートキーを持つ Rollup を作成でき、この種の Rollup は複数追加できます（`ALTER TABLE` 文ごとに 1 つ）。 |
| `CREATE MATERIALIZED VIEW ... AS ...`（`REFRESH` および `DISTRIBUTED BY` 句を持たない同期型） | 共有データクラスタの重複キーテーブル、集計テーブル、ユニークキーテーブルでは、同期マテリアライズドビューを作成できます。詳しくは [CREATE MATERIALIZED VIEW](../../sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW.md) を参照してください。それ以外の場合、同期マテリアライズドビューは本質的に普通の同期 Rollup であり、同じ制限を受けます。 |
| `ALTER TABLE ... MERGE TABLETS`（`ORDER BY` が主キーと異なる主キーテーブル。サイズに基づく自動マージも同じ形態をスキップします） | この種のテーブルは主キー空間のレンジで行をルーティングする一方、Segment はソートキー順に配置されるため、マージ時に、複数のソースが共有する Segment 内のある行がどのソース Tablet に属しているかを判定できません。SPLIT は影響を受けません。また `ORDER BY` が主キーと同じ主キーテーブルは、これまでどおり MERGE できます。 |
| `ALTER TABLE ... OPTIMIZE` | OPTIMIZE はパーティション内のデータを再分散・再バケット化するため、レンジ tablet の境界と互換性がありません。 |
| `colocate_with` を設定したテーブルでの `CREATE TABLE ... ROLLUP (...)`、`ALTER TABLE ... ADD ROLLUP ...`、`CREATE MATERIALIZED VIEW` のうち、Rollup または同期マテリアライズドビューのソートキーがコロケーション対象の列で始まらないもの | Rollup と同期マテリアライズドビューの tablet はコロケーショングループと揃っている必要があり、ソートキーがコロケーション対象の列で始まることで、テーブルのすべてのインデックスが揃った状態に保たれます。`GROUP BY`、集計、`DISTINCT` のいずれも含まない同期マテリアライズドビューはソートキーを指定できないため、代わりに `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)` を使用してください。 |

Rollup のような集計ユースケースには、明示的な `REFRESH` 句または `DISTRIBUTED BY` 句を伴う**非同期マテリアライズドビュー**を使用してください。例：

```sql
CREATE MATERIALIZED VIEW mv
DISTRIBUTED BY HASH(col)
REFRESH ON_CHANGE
AS SELECT ... FROM range_table;
```

### バケット数の設定

バケットは、StarRocksでデータファイルが実際にどのように組織されているかを反映しています。

#### テーブル作成時

- バケット数を自動的に設定する (推奨)

  v2.5.7以降、StarRocksは、マシンリソースとパーティションのデータ量に基づいてバケット数を自動的に設定することをサポートしています。
  
  :::tip

  パーティションの生データサイズが100 GBを超える場合、手動でバケット数を設定することをお勧めします。

  :::

  <Tabs groupId="automaticexamples1">
  <TabItem value="example1" label="ハッシュバケット法で設定されたテーブル" default>
  例:

  ```sql
  CREATE TABLE site_access (
      site_id INT DEFAULT '10',
      city_code SMALLINT,
      user_name VARCHAR(32) DEFAULT '',
      event_day DATE,
      pv BIGINT SUM DEFAULT '0')
  AGGREGATE KEY(site_id, city_code, user_name,event_day)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY HASH(site_id,city_code); -- バケット数を設定する必要はありません
  ```

  </TabItem>
  <TabItem value="example2" label="ランダムバケット法で設定されたテーブル">
  ランダムバケット法で設定されたテーブルについては、パーティション内のバケット数を自動的に設定することに加えて、StarRocksはv3.2.0以降、ロジックをさらに最適化しています。StarRocksは、クラスターの容量とロードされたデータの量に基づいて、データロード中にパーティション内のバケット数を**動的に増加**させることもできます。

  :::warning

  - バケット数のオンデマンドおよび動的増加を有効にするには、テーブルプロパティ `PROPERTIES("bucket_size"="xxx")` を設定して、単一バケットのサイズを指定する必要があります。パーティション内のデータ量が小さい場合は、`bucket_size` を1 GBに設定できます。それ以外の場合は、`bucket_size` を4 GBに設定できます。
  - バケット数のオンデマンドおよび動的増加が有効になっている場合、バージョン3.1にロールバックする必要がある場合は、まずバケット数の動的増加を有効にしたテーブルを削除する必要があります。その後、ロールバックする前に、[ALTER SYSTEM CREATE IMAGE](../../sql-reference/sql-statements/cluster-management/nodes_processes/ALTER_SYSTEM.md) を使用してメタデータチェックポイントを手動で実行する必要があります。

  :::

  例:

  ```sql
  CREATE TABLE details1 (
      event_day DATE,
      site_id INT DEFAULT '10', 
      pv BIGINT DEFAULT '0',
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT '')
  DUPLICATE KEY (event_day,site_id,pv)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY RANDOM
  -- パーティション内のバケット数はStarRocksによって自動的に決定され、バケットのサイズが1 GBに設定されているため、オンデマンドで動的に増加します。
  PROPERTIES("bucket_size"="1073741824")
  ;
  
  CREATE TABLE details2 (
      event_day DATE,
      site_id INT DEFAULT '10',
      pv BIGINT DEFAULT '0' ,
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT '')
  DUPLICATE KEY (event_day,site_id,pv)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY RANDOM
  -- テーブルパーティション内のバケット数はStarRocksによって自動的に決定され、バケットのサイズが設定されていないため、オンデマンドで動的に増加しません。
  ;
  ```

  </TabItem>
  </Tabs>

- バケット数を手動で設定

  v2.4.0以降、StarRocksは、クエリ中に複数のスレッドを使用してtabletを並行してスキャンすることをサポートしており、スキャンパフォーマンスのtablet数への依存を減らします。各tabletに約10 GBの生データを含めることをお勧めします。大容量タブレットをサポートするv4.1以降の共有データクラスタでは、各tabletのデータ量を10 GBから50 GBとし、100 GBを超えないようにすることをお勧めします。バケット数を手動で設定する場合、テーブルの各パーティションのデータ量を見積もり、その後tabletの数を決定できます。

  tabletでの並行スキャンを有効にするには、`enable_tablet_internal_parallel` パラメータをシステム全体でグローバルに `TRUE` に設定してください (`SET GLOBAL enable_tablet_internal_parallel = true;`)。

  <Tabs groupId="manualexamples1">
  <TabItem value="example1" label="ハッシュバケット法で設定されたテーブル" default>

    ```SQL
    CREATE TABLE site_access (
        site_id INT DEFAULT '10',
        city_code SMALLINT,
        user_name VARCHAR(32) DEFAULT '',
        event_day DATE,
        pv BIGINT SUM DEFAULT '0')
    AGGREGATE KEY(site_id, city_code, user_name,event_day)
    PARTITION BY date_trunc('day', event_day)
    DISTRIBUTED BY HASH(site_id,city_code) BUCKETS 30;
    -- パーティションにロードしたい生データの量が300 GBであると仮定します。
    -- 各tabletに10 GBの生データを含めることをお勧めするため、バケット数を30に設定できます。
    DISTRIBUTED BY HASH(site_id,city_code) BUCKETS 30;
    ```
  
  </TabItem>
  <TabItem value="example2" label="ランダムバケット法で設定されたテーブル">

  ```sql
  CREATE TABLE details (
      site_id INT DEFAULT '10', 
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT '',
      event_day DATE,
      pv BIGINT DEFAULT '0'
  )
  DUPLICATE KEY (site_id,city_code)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY RANDOM BUCKETS 30
  ; 
  ```

    </TabItem>
    </Tabs>

#### テーブル作成後

- バケット数を自動的に設定する (推奨)

  v2.5.7以降、StarRocksは、マシンリソースとパーティションのデータ量に基づいてバケット数を自動的に設定することをサポートしています。

  :::tip
  
  パーティションの生データサイズが100 GBを超える場合、手動でバケット数を設定することをお勧めします。
  :::

  <Tabs groupId="automaticexamples2">
  <TabItem value="example1" label="ハッシュバケット法で設定されたテーブル" default>

  ```sql
  -- すべてのパーティションのバケット数を自動的に設定します。
  ALTER TABLE site_access DISTRIBUTED BY HASH(site_id,city_code);
  
  -- 特定のパーティションのバケット数を自動的に設定します。
  ALTER TABLE site_access PARTITIONS (p20230101, p20230102)
  DISTRIBUTED BY HASH(site_id,city_code);
  
  -- 新しいパーティションのバケット数を自動的に設定します。
  ALTER TABLE site_access ADD PARTITION p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY HASH(site_id,city_code);
  ```

  </TabItem>
  <TabItem value="example2" label="ランダムバケット法で設定されたテーブル">

  ランダムバケット法で設定されたテーブルについては、パーティション内のバケット数を自動的に設定することに加えて、StarRocksはv3.2.0以降、ロジックをさらに最適化しています。StarRocksは、クラスターの容量とロードされたデータの量に基づいて、データロード中にパーティション内のバケット数を**動的に増加**させることもできます。これにより、パーティションの作成が容易になり、大量のロードパフォーマンスが向上します。

  :::warning

  - バケット数のオンデマンドおよび動的増加を有効にするには、テーブルプロパティ `PROPERTIES("bucket_size"="xxx")` を設定して、単一バケットのサイズを指定する必要があります。パーティション内のデータ量が小さい場合は、`bucket_size` を1 GBに設定できます。それ以外の場合は、`bucket_size` を4 GBに設定できます。
  - バケット数のオンデマンドおよび動的増加が有効になっている場合、バージョン3.1にロールバックする必要がある場合は、まずバケット数の動的増加を有効にしたテーブルを削除する必要があります。その後、ロールバックする前に、[ALTER SYSTEM CREATE IMAGE](../../sql-reference/sql-statements/cluster-management/nodes_processes/ALTER_SYSTEM.md) を使用してメタデータチェックポイントを手動で実行する必要があります。

  :::

  ```sql
  -- すべてのパーティションのバケット数はStarRocksによって自動的に設定され、この数は固定されているため、バケット数のオンデマンドおよび動的増加は無効です。
  ALTER TABLE details DISTRIBUTED BY RANDOM;
  -- すべてのパーティションのバケット数はStarRocksによって自動的に設定され、バケット数のオンデマンドおよび動的増加が有効です。
  ALTER TABLE details SET("bucket_size"="1073741824");
  
  -- 特定のパーティションのバケット数を自動的に設定します。
  ALTER TABLE details PARTITIONS (p20230103, p20230104)
  DISTRIBUTED BY RANDOM;
  
  -- 新しいパーティションのバケット数を自動的に設定します。
  ALTER TABLE details ADD PARTITION  p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY RANDOM;
  ```

  </TabItem>
  </Tabs>

- バケット数を手動で設定

  バケット数を手動で指定することもできます。パーティションのバケット数を計算するには、上記で説明したテーブル作成時にバケット数を手動で設定する際のアプローチを参照してください。

  <Tabs groupId="manualexamples2">
  <TabItem value="example1" label="ハッシュバケット法で設定されたテーブル" default>

  ```sql
  -- すべてのパーティションのバケット数を手動で設定します 
  ALTER TABLE site_access
  DISTRIBUTED BY HASH(site_id,city_code) BUCKETS 30;
  -- 特定のパーティションのバケット数を手動で設定します。
  ALTER TABLE site_access
  partitions p20230104
  DISTRIBUTED BY HASH(site_id,city_code)  BUCKETS 30;
  -- 新しいパーティションのバケット数を手動で設定します。
  ALTER TABLE site_access
  ADD PARTITION p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY HASH(site_id,city_code) BUCKETS 30;
  ```

  </TabItem>
  <TabItem value="example2" label="ランダムバケット法で設定されたテーブル">

  ```sql
  -- すべてのパーティションのバケット数を手動で設定します 
  ALTER TABLE details
  DISTRIBUTED BY RANDOM BUCKETS 30;
  -- 特定のパーティションのバケット数を手動で設定します。
  ALTER TABLE details
  partitions p20230104
  DISTRIBUTED BY RANDOM BUCKETS 30;
  -- 新しいパーティションのバケット数を手動で設定します。
  ALTER TABLE details
  ADD PARTITION p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY RANDOM BUCKETS 30;
  ```

  動的パーティションのデフォルトのバケット数を手動で設定します。

  ```sql
  ALTER TABLE details_dynamic
  SET ("dynamic_partition.buckets"="xxx");
  ```

  </TabItem>
  </Tabs>

#### バケット数の表示

テーブルを作成した後、[SHOW PARTITIONS](../../sql-reference/sql-statements/table_bucket_part_index/SHOW_PARTITIONS.md) を実行して、StarRocksが各パーティションに設定したバケット数を確認できます。ハッシュバケット法で設定されたテーブルは、各パーティションに固定されたバケット数を持ちます。

:::info

- バケット数のオンデマンドおよび動的増加を有効にしたランダムバケット法で設定されたテーブルの場合、各パーティションのバケット数は動的に増加します。そのため、返される結果には各パーティションの現在のバケット数が表示されます。
- このテーブルタイプでは、パーティション内の実際の階層は次のようになります: パーティション > サブパーティション > バケット。バケット数を増やすために、StarRocksは実際に一定数のバケットを含む新しいサブパーティションを追加します。その結果、SHOW PARTITIONSステートメントは、同じパーティション名を持つ複数のデータ行を返すことがあり、同じパーティション内のサブパーティションの情報を示します。

:::

## テーブル作成後のデータ分散の最適化 (3.2以降)

> **注意**
>
> 共有データモードでは、`ALTER TABLE ... DISTRIBUTED BY HASH(...) BUCKETS <num>` を使用してバケット数のみを変更できます。既存のハッシュバケッティング列を元の順序で指定してください。

ビジネスシナリオにおけるクエリパターンやデータ量が進化するにつれて、テーブル作成時に指定された構成（バケッティング方法、バケット数、ソートキーなど）が新しいビジネスシナリオに適さなくなり、クエリパフォーマンスが低下する可能性があります。この時点で、`ALTER TABLE` を使用してバケッティング方法、バケット数、ソートキーを変更し、データ分散を最適化できます。例:

### パーティション内のデータ量が大幅に増加した場合にバケット数を増やす

  パーティション内のデータ量が以前よりも大幅に増加した場合、tabletサイズを1 GBから10 GBの範囲内に維持するためにバケット数を変更する必要があります。
  
### データスキューを回避するためにバケッティングキーを変更する

  現在のバケッティングキーがデータスキューを引き起こす可能性がある場合（たとえば、`k1` 列のみがバケッティングキーとして構成されている場合）、より適切な列を指定するか、バケッティングキーに追加の列を追加する必要があります。例:

  ```SQL
  ALTER TABLE t DISTRIBUTED BY HASH(k1, k2) BUCKETS 20;
  -- StarRocksのバージョンが3.1以降であり、テーブルが重複キーテーブルである場合、システムのデフォルトのバケッティング設定（ランダムバケット法とStarRocksが自動的に設定するバケット数）を直接使用することを検討できます。
  ALTER TABLE t DISTRIBUTED BY RANDOM;
  ```

### クエリパターンの変更に伴うソートキーの適応

  ビジネスクエリパターンが大幅に変更され、追加の列が条件列として使用される場合、ソートキーを調整することが有益です。例:

  ```SQL
  ALTER TABLE t ORDER BY k2, k1;
  ```

詳細については、[ALTER TABLE](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md) を参照してください。