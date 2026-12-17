---
displayed_sidebar: docs
sidebar_position: 60
toc_max_heading_level: 2
description: "Routine Load を使用して共有データストレージで StarRocks に Kafka からストリーミングデータをロードするためのクイックスタートガイド。"
products: [oss]
---

# Kafka routine load StarRocks（共有データストレージを使用）

import Clients from '../_assets/quick-start/_clientsCompose.mdx'
import SQL from '../_assets/quick-start/_SQL.mdx'

## Routine Load について {/* #about-routine-load */}

routine load は Apache Kafka（このラボでは Redpanda）を使用して、StarRocks にデータを継続的にストリーミングする方法です。データは Kafka トピックにストリーミングされ、Routine Load ジョブがそのデータを消費して StarRocks に取り込みます。Routine Load の詳細については、このラボの最後に記載しています。

## 共有データについて {/* #about-shared-data */}

ストレージとコンピュートを分離したシステムでは、データは Amazon S3、Google Cloud Storage、Azure Blob Storage、MinIO のような他の S3 互換ストレージなど、低コストで信頼性の高いリモートストレージシステムに保存されます。ホットデータはローカルにキャッシュされ、キャッシュがヒットした場合、クエリパフォーマンスはストレージとコンピュートが結合されたアーキテクチャに匹敵します。コンピュートノード（CN）は、必要に応じて数秒で追加または削除できます。このアーキテクチャにより、ストレージコストが削減され、より優れたリソース分離が保証され、弾力性とスケーラビリティが提供されます。

このチュートリアルでは以下を取り上げます：

- Docker Compose で StarRocks、Redpanda、MinIO を実行する
- MinIO を StarRocks のストレージ層として使用する
- 共有データ用に StarRocks を設定する
- Redpanda からデータを消費する Routine Load ジョブを追加する

使用されるデータは合成データです。

このドキュメントには多くの情報が含まれており、最初はステップバイステップの内容、最後に技術的な詳細が提示されています。これは、以下の目的をこの順序で満たすために行われています：

1. Routine Load を設定する。
2. 読者が共有データデプロイメントでデータをロードし、そのデータを分析できるようにする。
3. 共有データデプロイメントの設定の詳細を提供する。

***

## 前提条件 {/* #prerequisites */}

### Docker {/* #docker */}

- [Docker](https://docs.docker.com/engine/install/)
- Docker に割り当てられた 4 GB の RAM
- Docker に割り当てられた 20 GB の空きディスク容量

### SQL クライアント {/* #sql-client */}

Docker 環境で提供されている SQL クライアントを使用するか、お使いのシステム上のものを使用できます。多くの MySQL 互換クライアントが動作し、このガイドでは DBeaver と MySQL Workbench の設定について説明します。

### curl {/* #curl */}

`curl` は Compose ファイルとデータ生成用のスクリプトをダウンロードするために使用されます。OS のプロンプトで `curl` または `curl.exe` を実行して、インストールされているかどうかを確認してください。curl がインストールされていない場合は、[こちらから curl を入手してください](https://curl.se/)。

<<<<<<< HEAD
### Python
=======
### MinIO AIStor ライセンス {/* #minio-aistor-license */}

このガイドではオブジェクトストレージに MinIO AIStor を使用しており、ライセンスが必要です。無料ティアのライセンスで十分です。ライセンスの取得方法については、このガイドの後半で説明します。

### Python {/* #python */}
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))

Python 3 および Apache Kafka 用の Python クライアントである `kafka-python` が必要です。

- [Python](https://www.python.org/)
- [`kafka-python`](https://pypi.org/project/kafka-python/)

***

## 用語 {/* #terminology */}

### FE {/* #fe */}

フロントエンドノードは、メタデータ管理、クライアント接続管理、クエリプランニング、およびクエリスケジューリングを担当します。各 FE はメモリ内にメタデータの完全なコピーを保存・維持しており、これにより FE 間での無差別なサービス提供が保証されます。

### CN {/* #cn */}

コンピュートノードは、共有データデプロイメントにおいてクエリプランを実行する役割を担います。

### BE {/* #be */}

バックエンドノードは、共有なしデプロイメントにおいてデータストレージとクエリプランの実行の両方を担当します。

:::note
このガイドでは BE を使用しませんが、BE と CN の違いを理解していただくためにこの情報を記載しています。
:::

***

## StarRocks を起動する {/* #launch-starrocks */}

オブジェクトストレージを使用して共有データで StarRocks を実行するには、以下が必要です：

- フロントエンドエンジン（FE）
- コンピュートノード（CN）
- オブジェクトストレージ

<<<<<<< HEAD
このガイドでは、S3 互換の Object Storage プロバイダーである MinIO を使用します。MinIO は GNU Affero General Public License の下で提供されています。
=======
このガイドでは、S3 互換のオブジェクトストレージである MinIO AIStor を使用します。MinIO AIStor にはライセンスが必要です。
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))

### ラボファイルをダウンロードする {/* #download-the-lab-files */}

#### `docker-compose.yml` {/* #docker-composeyml */}

```bash
mkdir routineload
cd routineload
curl -O https://raw.githubusercontent.com/StarRocks/demo/master/documentation-samples/routine-load-shared-data/docker-compose.yml
```

#### `gen.py` {/* #genpy */}

`gen.py` は、Apache Kafka 用の Python クライアントを使用して Kafka トピックにデータをパブリッシュ（プロデュース）するスクリプトです。このスクリプトには Redpanda コンテナのアドレスとポートが記述されています。

```bash
curl -O https://raw.githubusercontent.com/StarRocks/demo/master/documentation-samples/routine-load-shared-data/gen.py
```

<<<<<<< HEAD
## Start StarRocks, MinIO, and Redpanda
=======
### MinIO AIStor のライセンスを取得する {/* #acquire-a-minio-aistor-license */}

<AIStorLicense />

## StarRocks、MinIO、Redpanda を起動する {/* #start-starrocks-minio-and-redpanda */}
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))

```bash
docker compose up --detach --wait --wait-timeout 120
```

サービスの進行状況を確認します。コンテナが healthy になるまで 30 秒以上かかる場合があります。`routineload-minio_mc-1` コンテナにはヘルスインジケーターが表示されず、StarRocks が使用する MinIO のアクセスキーの設定が完了すると終了します。`routineload-minio_mc-1` が `0` コードで終了し、残りのサービスが `Healthy` になるまで待ちます。

サービスが healthy になるまで `docker compose ps` を実行します：

```bash
docker compose ps
```

```plaintext
WARN[0000] /Users/droscign/routineload/docker-compose.yml: `version` is obsolete
[+] Running 6/7
 ✔ Network routineload_default       Crea...          0.0s
 ✔ Container minio                   Healthy          5.6s
 ✔ Container redpanda                Healthy          3.6s
 ✔ Container redpanda-console        Healt...         1.1s
 ⠧ Container routineload-minio_mc-1  Waiting          23.1s
 ✔ Container starrocks-fe            Healthy          11.1s
 ✔ Container starrocks-cn            Healthy          23.0s
container routineload-minio_mc-1 exited (0)
```

***

## MinIO の認証情報を確認する {/* #examine-minio-credentials */}

StarRocks で MinIO をオブジェクトストレージとして使用するには、StarRocks に MinIO のアクセスキーが必要です。このアクセスキーは、Docker サービスの起動時に生成されました。StarRocks が MinIO に接続する仕組みをよりよく理解するために、このキーが存在することを確認してください。

### MinIO の Web UI を開く {/* #open-the-minio-web-ui */}

http://localhost:9001/console/identity にアクセスします。ユーザー名とパスワードは Docker の compose ファイルに指定されており、それぞれ `miniouser` と `miniopassword` です。アクセスキーが 1 つ存在することが確認できるはずです。キーは `AAAAAAAAAAAAAAAAAAAA` です。MinIO Console ではシークレットを確認できませんが、Docker の compose ファイルに記載されており、`BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB` です：

![MinIO アクセスキーを表示する](../_assets/quick-start/MinIO-view-key.png)

***

### データ用のバケットを作成する {/* #create-a-bucket-for-your-data */}

StarRocks でストレージボリュームを作成する際には、データ用に `LOCATION` を指定します：

```sh
    LOCATIONS = ("s3://my-starrocks-bucket/")
```

開く [http://localhost:9001/console/buckets](http://localhost:9001/console/buckets) し、ストレージボリューム用のバケットを追加します。バケットの名前を `my-starrocks-bucket` にします。リストされている 3 つのオプションはデフォルトのまま受け入れます。

***

## SQL クライアント {/* #sql-clients */}

<Clients />

***

## shared-data 向けの StarRocks 設定 {/* #starrocks-configuration-for-shared-data */}

ここまでで StarRocks と MinIO が実行中になっています。MinIO のアクセスキーは、StarRocks と MinIO を接続するために使用されます。

これは、StarRocks のデプロイメントが shared data を使用することを指定する `FE` 設定の一部です。これは、Docker Compose がデプロイメントを作成した際にファイル `fe.conf` に追加されました。

```sh
# 共有データ実行モードを有効にする
run_mode = shared_data
cloud_native_storage_type = S3
```

:::info
これらの設定は、`quickstart` ディレクトリから次のコマンドを実行し、ファイルの末尾を確認することで検証できます：
:::

```sh
docker compose exec starrocks-fe \
  cat /opt/starrocks/fe/conf/fe.conf
```

:::

### SQL クライアントで StarRocks に接続する {/* #connect-to-starrocks-with-a-sql-client */}

:::tip
`docker-compose.yml` ファイルを含むディレクトリからこのコマンドを実行します。

mysql CLI 以外のクライアントを使用している場合は、今すぐそれを開いてください。
:::

```sql
docker compose exec starrocks-fe \
mysql -P9030 -h127.0.0.1 -uroot --prompt="StarRocks > "
```

#### ストレージボリュームを確認する {/* #examine-the-storage-volumes */}

```sql
SHOW STORAGE VOLUMES;
```

:::tip
ストレージボリュームはまだ存在しないはずです。次に作成します。
:::

```sh
Empty set (0.04 sec)
```

#### shared-data ストレージボリュームを作成する {/* #create-a-shared-data-storage-volume */}

<<<<<<< HEAD
以前に MinIO に `my-starrocks-volume` という名前のバケットを作成し、MinIO に `AAAAAAAAAAAAAAAAAAAA` というアクセスキーがあることを確認しました。次の SQL は、アクセスキーとシークレットを使用して MionIO バケットにストレージボリュームを作成します。
=======
以前、MinIO に `my-starrocks-volume` という名前のバケットを作成し、MinIO に `AAAAAAAAAAAAAAAAAAAA` という名前のアクセスキーがあることを確認しました。次の SQL は、そのアクセスキーとシークレットを使用して MinIO バケットにストレージボリュームを作成します。
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))

```sql
CREATE STORAGE VOLUME s3_volume
    TYPE = S3
    LOCATIONS = ("s3://my-starrocks-bucket/")
    PROPERTIES
    (
         "enabled" = "true",
         "aws.s3.endpoint" = "minio:9000",
         "aws.s3.access_key" = "AAAAAAAAAAAAAAAAAAAA",
         "aws.s3.secret_key" = "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB",
         "aws.s3.use_instance_profile" = "false",
         "aws.s3.use_aws_sdk_default_behavior" = "false"
     );
```

これで、ストレージボリュームが一覧表示されるはずです。以前は空のセットでした：

```
SHOW STORAGE VOLUMES;
```

```
+----------------+
| Storage Volume |
+----------------+
| s3_volume      |
+----------------+
1 row in set (0.02 sec)
```

ストレージボリュームの詳細を表示し、これがまだデフォルトのボリュームではないこと、またバケットを使用するよう設定されていることを確認します：

```
DESC STORAGE VOLUME s3_volume\G
```

:::tip
このドキュメント内の一部の SQL、および StarRocks ドキュメント内の他の多くのドキュメントでは、セミコロンの代わりに `\G` を使用しています。`\G` を使用すると、mysql CLI はクエリ結果を縦方向にレンダリングします。

多くの SQL クライアントは縦方向のフォーマット出力を解釈できないため、`\G` を `;` に置き換える必要があります。
:::

```sh
*************************** 1. row ***************************
     Name: s3_volume
     Type: S3
# highlight-start
IsDefault: false
 Location: s3://my-starrocks-bucket/
# highlight-end
   Params: {"aws.s3.access_key":"******","aws.s3.secret_key":"******","aws.s3.endpoint":"minio:9000","aws.s3.region":"us-east-1","aws.s3.use_instance_profile":"false","aws.s3.use_web_identity_token_file":"false","aws.s3.use_aws_sdk_default_behavior":"false"}
  Enabled: true
  Comment:
1 row in set (0.02 sec)
```

## デフォルトのストレージボリュームを設定する {/* #set-the-default-storage-volume */}

```
SET s3_volume AS DEFAULT STORAGE VOLUME;
```

```
DESC STORAGE VOLUME s3_volume\G
```

```sh
*************************** 1. row ***************************
     Name: s3_volume
     Type: S3
# highlight-next-line
IsDefault: true
 Location: s3://my-starrocks-bucket/
   Params: {"aws.s3.access_key":"******","aws.s3.secret_key":"******","aws.s3.endpoint":"minio:9000","aws.s3.region":"us-east-1","aws.s3.use_instance_profile":"false","aws.s3.use_web_identity_token_file":"false","aws.s3.use_aws_sdk_default_behavior":"false"}
  Enabled: true
  Comment:
1 row in set (0.02 sec)
```

***

## テーブルを作成する {/* #create-a-table */}

これらの SQL コマンドは、お使いの SQL クライアントで実行します。

```SQL
CREATE DATABASE IF NOT EXISTS quickstart;
```

データベース `quickstart` がストレージボリューム `s3_volume` を使用していることを確認します：

```
SHOW CREATE DATABASE quickstart \G
```

```sh
*************************** 1. row ***************************
       Database: quickstart
Create Database: CREATE DATABASE `quickstart`
# highlight-next-line
PROPERTIES ("storage_volume" = "s3_volume")
```

```SQL
USE quickstart;
```

```SQL
CREATE TABLE site_clicks (
    `uid` bigint NOT NULL COMMENT "uid",
    `site` string NOT NULL COMMENT "site url",
    `vtime` bigint NOT NULL COMMENT "vtime"
)
DISTRIBUTED BY HASH(`uid`)
PROPERTIES("replication_num"="1");
```

***

### Redpanda Console を開く {/* #open-the-redpanda-console */}

まだトピックは存在しません。次のステップでトピックが作成されます。

http://localhost:8080/overview

### Redpanda トピックにデータをパブリッシュする {/* #publish-data-to-a-redpanda-topic */}

`routineload/` フォルダ内のコマンドシェルから、次のコマンドを実行してデータを生成します：

```python
python3 -m venv ./.venv
source ./.venv/bin/activate
python3 -m pip install kafka-python
python3 gen.py 5
```

:::tip
お使いのシステムによっては、コマンド内の `python3` の代わりに `python` を使用する必要がある場合があります。

`kafka-python` が見つからない場合は、次を試してください：

```
python3 -m pip install kafka-python
```

または

```
python -m pip install kafka-python
```
:::

```plaintext
b'{ "uid": 6926, "site": "https://docs.starrocks.io/", "vtime": 1718034793 } '
b'{ "uid": 3303, "site": "https://www.starrocks.io/product/community", "vtime": 1718034793 } '
b'{ "uid": 227, "site": "https://docs.starrocks.io/", "vtime": 1718034243 } '
b'{ "uid": 7273, "site": "https://docs.starrocks.io/", "vtime": 1718034794 } '
b'{ "uid": 4666, "site": "https://www.starrocks.io/", "vtime": 1718034794 } '
```

### Redpanda Console で確認する {/* #verify-in-the-redpanda-console */}

Redpanda Console の http://localhost:8080/topics に移動すると、`test2` という名前のトピックが 1 つ表示されます。そのトピックを選択し、**Messages** タブを開くと、`gen.py` の出力と一致する 5 件のメッセージが表示されます。

## メッセージを消費する {/* #consume-the-messages */}

StarRocks では、次の処理を行う Routine Load ジョブを作成します：

1. Redpanda トピック `test2` からメッセージを消費する
2. それらのメッセージをテーブル `site_clicks` にロードする

StarRocks はストレージに MinIO を使用するように設定されているため、`site_clicks` テーブルに挿入されたデータは MinIO に保存されます。

### Routine Load ジョブを作成する {/* #create-a-routine-load-job */}

Routine Load ジョブを作成するには、SQL クライアントで次のコマンドを実行します。このコマンドの詳細はラボの最後で説明します。

```SQL
CREATE ROUTINE LOAD quickstart.clicks ON site_clicks
PROPERTIES
(
    "format" = "JSON",
    "jsonpaths" ="[\"$.uid\",\"$.site\",\"$.vtime\"]"
)
FROM KAFKA
(     
    "kafka_broker_list" = "redpanda:29092",
    "kafka_topic" = "test2",
    "kafka_partitions" = "0",
    "kafka_offsets" = "OFFSET_BEGINNING"
);
```

### Routine Load ジョブを確認する {/* #verify-the-routine-load-job */}

```SQL
SHOW ROUTINE LOAD\G
```

ハイライトされた 3 行を確認します：

1. 状態は `RUNNING` であるはずです
2. トピックは `test2` で、ブローカーは `redpanda:2092` であるはずです
3. 統計には、`SHOW ROUTINE LOAD` コマンドを実行してからの経過時間によって、0 行または 5 行のロード済み行数が表示されます。ロード済み行数が 0 の場合は、再度実行してください。

```SQL
*************************** 1. row ***************************
                  Id: 10078
                Name: clicks
          CreateTime: 2024-06-12 15:51:12
           PauseTime: NULL
             EndTime: NULL
              DbName: quickstart
           TableName: site_clicks
           -- highlight-next-line
               State: RUNNING
      DataSourceType: KAFKA
      CurrentTaskNum: 1
       JobProperties: {"partitions":"*","partial_update":"false","columnToColumnExpr":"*","maxBatchIntervalS":"10","partial_update_mode":"null","whereExpr":"*","dataFormat":"json","timezone":"Etc/UTC","format":"json","log_rejected_record_num":"0","taskTimeoutSecond":"60","json_root":"","maxFilterRatio":"1.0","strict_mode":"false","jsonpaths":"[\"$.uid\",\"$.site\",\"$.vtime\"]","taskConsumeSecond":"15","desireTaskConcurrentNum":"5","maxErrorNum":"0","strip_outer_array":"false","currentTaskConcurrentNum":"1","maxBatchRows":"200000"}
       -- highlight-next-line
DataSourceProperties: {"topic":"test2","currentKafkaPartitions":"0","brokerList":"redpanda:29092"}
    CustomProperties: {"group.id":"clicks_ea38a713-5a0f-4abe-9b11-ff4a241ccbbd"}
    -- highlight-next-line
           Statistic: {"receivedBytes":0,"errorRows":0,"committedTaskNum":0,"loadedRows":0,"loadRowsRate":0,"abortedTaskNum":0,"totalRows":0,"unselectedRows":0,"receivedBytesRate":0,"taskExecuteTimeMs":1}
            Progress: {"0":"OFFSET_ZERO"}
   TimestampProgress: {}
ReasonOfStateChanged:
        ErrorLogUrls:
         TrackingSQL:
            OtherMsg:
LatestSourcePosition: {}
1 row in set (0.00 sec)
```

```SQL
SHOW ROUTINE LOAD\G
```

```SQL
*************************** 1. row ***************************
                  Id: 10076
                Name: clicks
          CreateTime: 2024-06-12 18:40:53
           PauseTime: NULL
             EndTime: NULL
              DbName: quickstart
           TableName: site_clicks
               State: RUNNING
      DataSourceType: KAFKA
      CurrentTaskNum: 1
       JobProperties: {"partitions":"*","partial_update":"false","columnToColumnExpr":"*","maxBatchIntervalS":"10","partial_update_mode":"null","whereExpr":"*","dataFormat":"json","timezone":"Etc/UTC","format":"json","log_rejected_record_num":"0","taskTimeoutSecond":"60","json_root":"","maxFilterRatio":"1.0","strict_mode":"false","jsonpaths":"[\"$.uid\",\"$.site\",\"$.vtime\"]","taskConsumeSecond":"15","desireTaskConcurrentNum":"5","maxErrorNum":"0","strip_outer_array":"false","currentTaskConcurrentNum":"1","maxBatchRows":"200000"}
DataSourceProperties: {"topic":"test2","currentKafkaPartitions":"0","brokerList":"redpanda:29092"}
    CustomProperties: {"group.id":"clicks_a9426fee-45bb-403a-a1a3-b3bc6c7aa685"}
               -- highlight-next-line
           Statistic: {"receivedBytes":372,"errorRows":0,"committedTaskNum":1,"loadedRows":5,"loadRowsRate":0,"abortedTaskNum":0,"totalRows":5,"unselectedRows":0,"receivedBytesRate":0,"taskExecuteTimeMs":519}
            Progress: {"0":"4"}
   TimestampProgress: {"0":"1718217035111"}
ReasonOfStateChanged:
        ErrorLogUrls:
         TrackingSQL:
            OtherMsg:
                       -- highlight-next-line
LatestSourcePosition: {"0":"5"}
1 row in set (0.00 sec)
```

***

## データが MinIO に保存されていることを確認する {/* #verify-that-data-is-stored-in-minio */}

MinIO を開き [http://localhost:9001/console/browser/](http://localhost:9001/console/browser/)、`my-starrocks-bucket` の下にオブジェクトが保存されていることを確認します。

***

## StarRocks からデータをクエリする {/* #query-the-data-from-starrocks */}

```SQL
USE quickstart;
SELECT * FROM site_clicks;
```

```SQL
+------+--------------------------------------------+------------+
| uid  | site                                       | vtime      |
+------+--------------------------------------------+------------+
| 4607 | https://www.starrocks.io/blog              | 1718031441 |
| 1575 | https://www.starrocks.io/                  | 1718031523 |
| 2398 | https://docs.starrocks.io/                 | 1718033630 |
| 3741 | https://www.starrocks.io/product/community | 1718030845 |
| 4792 | https://www.starrocks.io/                  | 1718033413 |
+------+--------------------------------------------+------------+
5 rows in set (0.07 sec)
```

## 追加データをパブリッシュする {/* #publish-additional-data */}

`gen.py` を再度実行すると、さらに 5 件のレコードが Redpanda にパブリッシュされます。

```bash
python3 gen.py 5
```

### データが追加されたことを確認する {/* #verify-that-data-is-added */}

Routine Load ジョブはスケジュールに従って実行される（デフォルトでは 10 秒ごと）ため、データは数秒以内にロードされます。

```SQL
SELECT * FROM site_clicks;
```

```
+------+--------------------------------------------+------------+
| uid  | site                                       | vtime      |
+------+--------------------------------------------+------------+
| 6648 | https://www.starrocks.io/blog              | 1718205970 |
| 7914 | https://www.starrocks.io/                  | 1718206760 |
| 9854 | https://www.starrocks.io/blog              | 1718205676 |
| 1186 | https://www.starrocks.io/                  | 1718209083 |
| 3305 | https://docs.starrocks.io/                 | 1718209083 |
| 2288 | https://www.starrocks.io/blog              | 1718206759 |
| 7879 | https://www.starrocks.io/product/community | 1718204280 |
| 2666 | https://www.starrocks.io/                  | 1718208842 |
| 5801 | https://www.starrocks.io/                  | 1718208783 |
| 8409 | https://www.starrocks.io/                  | 1718206889 |
+------+--------------------------------------------+------------+
10 rows in set (0.02 sec)
```

***

## 設定の詳細 {/* #configuration-details */}

StarRocks を共有データで使用する体験をしたところで、設定内容を理解しておくことが重要です。

### CN の設定 {/* #cn-configuration */}

ここで使用されている CN の設定はデフォルトのもので、CN は共有データでの使用を想定して設計されています。デフォルトの設定は以下のとおりです。変更を加える必要はありません。

```bash
sys_log_level = INFO

# 管理、Web、ハートビートサービス用のポート
be_port = 9060
be_http_port = 8040
heartbeat_service_port = 9050
brpc_port = 8060
starlet_port = 9070
```

### FE の設定 {/* #fe-configuration */}

FE はデータが BE ノードのローカルディスクではなくオブジェクトストレージに保存されることを想定して設定する必要があるため、FE の設定はデフォルトとは少し異なります。

`docker-compose.yml` ファイルは、`command` 内で FE の設定を生成します。

```plaintext
# enable shared data, set storage type, set endpoint
run_mode = shared_data
cloud_native_storage_type = S3
```

:::note
この設定ファイルには FE のデフォルトのエントリは含まれておらず、共有データの設定のみが示されています。
:::

デフォルトから変更されている FE の設定項目：

:::note
多くの構成パラメータには `s3_` という接頭辞が付いています。この接頭辞は all Amazon S3 互換ストレージタイプ（例：S3、GCS、MinIO）に使用されます。Azure Blob Storage を使用する場合、接頭辞は `azure_` になります。
:::

#### `run_mode=shared_data` {/* #run_modeshared_data */}

これにより共有データの使用が有効になります。

#### `cloud_native_storage_type=S3` {/* #cloud_native_storage_types3 */}

これは S3 互換ストレージまたは Azure Blob Storage のどちらを使用するかを指定します。MinIO の場合は常に S3 です。

### `CREATE storage volume` の詳細 {/* #details-of-create-storage-volume */}

```sql
CREATE STORAGE VOLUME s3_volume
    TYPE = S3
    LOCATIONS = ("s3://my-starrocks-bucket/")
    PROPERTIES
    (
         "enabled" = "true",
         "aws.s3.endpoint" = "minio:9000",
         "aws.s3.access_key" = "AAAAAAAAAAAAAAAAAAAA",
         "aws.s3.secret_key" = "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB",
         "aws.s3.use_instance_profile" = "false",
         "aws.s3.use_aws_sdk_default_behavior" = "false"
     );
```

#### `aws_s3_endpoint=minio:9000` {/* #aws_s3_endpointminio9000 */}

MinIO のエンドポイント（ポート番号を含む）。

#### `aws_s3_path=starrocks` {/* #aws_s3_pathstarrocks */}

バケット名。

#### `aws_s3_access_key=AAAAAAAAAAAAAAAAAAAA` {/* #aws_s3_access_keyaaaaaaaaaaaaaaaaaaaa */}

MinIO のアクセスキー。

#### `aws_s3_secret_key=BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB` {/* #aws_s3_secret_keybbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb */}

MinIO のアクセスキーシークレット。

#### `aws_s3_use_instance_profile=false` {/* #aws_s3_use_instance_profilefalse */}

MinIO を使用する場合、アクセスキーが使用されるため、インスタンスプロファイルは MinIO では使用されません。

#### `aws_s3_use_aws_sdk_default_behavior=false` {/* #aws_s3_use_aws_sdk_default_behaviorfalse */}

MinIO を使用する場合、このパラメータは常に false に設定されます。

***

## Routine Load コマンドに関する注意事項 {/* #notes-on-the-routine-load-command */}

StarRocks Routine Load には多くの引数があります。ここではこのチュートリアルで使用されるもののみを説明し、残りは詳細情報セクションでリンクします。

```SQL
CREATE ROUTINE LOAD quickstart.clicks ON site_clicks
PROPERTIES
(
    "format" = "JSON",
    "jsonpaths" ="[\"$.uid\",\"$.site\",\"$.vtime\"]"
)
FROM KAFKA
(     
    "kafka_broker_list" = "redpanda:29092",
    "kafka_topic" = "test2",
    "kafka_partitions" = "0",
    "kafka_offsets" = "OFFSET_BEGINNING"
);
```

### パラメータ {/* #parameters */}

```
CREATE ROUTINE LOAD quickstart.clicks ON site_clicks
```

`CREATE ROUTINE LOAD ON` のパラメータは以下の通りです：

- database_name.job_name
- table_name

`database_name` は任意です。このラボでは `quickstart` が指定されています。

`job_name` は必須で、`clicks` です

`table_name` は必須で、`site_clicks` です

### ジョブプロパティ {/* #job-properties */}

#### プロパティ `format` {/* #property-format */}

```
"format" = "JSON",
```

このケースでは、データは JSON 形式であるため、プロパティは `JSON` に設定されています。その他の有効な形式は `CSV`、`JSON`、`Avro` です。`CSV` がデフォルトです。

#### プロパティ `jsonpaths` {/* #property-jsonpaths */}

```
"jsonpaths" ="[\"$.uid\",\"$.site\",\"$.vtime\"]"
```

JSON 形式のデータからロードしたいフィールドの名前です。このパラメータの値は有効な JsonPath 式です。詳細はこのページの最後に記載されています。

### データソースのプロパティ {/* #data-source-properties */}

#### `kafka_broker_list` {/* #kafka_broker_list */}

```
"kafka_broker_list" = "redpanda:29092",
```

Kafka のブローカー接続情報です。形式は `<kafka_broker_name_or_ip>:<broker_ port>` です。複数のブローカーはカンマで区切ります。

#### `kafka_topic` {/* #kafka_topic */}

```
"kafka_topic" = "test2",
```

消費対象の Kafka トピック。

#### `kafka_partitions` と `kafka_offsets` {/* #kafka_partitions-and-kafka_offsets */}

```
"kafka_partitions" = "0",
"kafka_offsets" = "OFFSET_BEGINNING"
```

これらのプロパティは、`kafka_partitions` のエントリごとに 1 つの `kafka_offset` が必要であるため、まとめて記載されています。

`kafka_partitions` は消費対象の 1 つ以上のパーティションのリストです。このプロパティが設定されていない場合、all のパーティションが消費されます。

`kafka_offsets` は、`kafka_partitions` にリストされた各パーティションに対応するオフセットのリストです。この場合、値は `OFFSET_BEGINNING` であり、これにより all のデータが消費されます。デフォルトでは新しいデータのみが消費されます。

***

## まとめ {/* #summary */}

このチュートリアルでは次のことを行いました：

<<<<<<< HEAD
- Docker で StarRocks、Reedpanda、Minio をデプロイしました
=======
- Docker で StarRocks、Redpanda、MinIO をデプロイしました
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))
- Kafka トピックからデータを消費する Routine Load ジョブを作成しました
- MinIO を使用する StarRocks Storage Volume を構成する方法を学びました

## 詳細情報 {/* #more-information */}

[StarRocks アーキテクチャ](../introduction/Architecture.md)

このラボで使用したサンプルは非常にシンプルです。Routine Load にはさらに多くのオプションと機能があります。[詳細はこちら](../loading/kafka/RoutineLoad.md)。

[JSONPath](https://goessner.net/articles/JsonPath/)
