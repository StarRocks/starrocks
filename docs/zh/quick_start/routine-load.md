---
<<<<<<< HEAD
description: Kafka Routine Load 使用共享数据存储
=======
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))
displayed_sidebar: docs
sidebar_position: 60
toc_max_heading_level: 2
description: "使用 Routine Load 将数据从 Kafka 流式导入到采用存算分离存储的 StarRocks 的快速入门指南。"
products: [oss]
---

# 使用存算分离存储的 Kafka Routine Load StarRocks

import Clients from '../_assets/quick-start/_clientsCompose.mdx'
import SQL from '../_assets/quick-start/_SQL.mdx'

## 关于 Routine Load {/* #about-routine-load */}

Routine Load 是一种使用 Apache Kafka（在本实验中为 Redpanda）将数据持续流式导入 StarRocks 的方法。数据被流式写入 Kafka 的一个 topic 中，然后由 Routine Load 作业将数据消费到 StarRocks 中。有关 Routine Load 的更多详细信息将在本实验的最后提供。

## 关于存算分离 {/* #about-shared-data */}

在存储与计算分离的系统中，数据存储在低成本、可靠的远端存储系统中，例如 Amazon S3、Google Cloud Storage、Azure Blob Storage，以及其他兼容 S3 的存储，如 MinIO。热数据会在本地缓存，当命中缓存时，查询性能与存算一体架构相当。计算节点（CN）可以在几秒钟内按需添加或删除。这种架构降低了存储成本，确保了更好的资源隔离，并提供了弹性和可扩展性。

本教程涵盖以下内容：

- 使用 Docker Compose 运行 StarRocks、Redpanda 和 MinIO
- 使用 MinIO 作为 StarRocks 的存储层
- 为存算分离配置 StarRocks
- 添加一个 Routine Load 作业以消费来自 Redpanda 的数据

所使用的数据是合成数据。

本文档包含大量信息，开头呈现的是分步内容，技术细节则放在最后。这样安排的目的依次是：

1. 配置 Routine Load。
2. 让读者能够在存算分离部署中导入数据并对其进行分析。
3. 提供存算分离部署的配置细节。

***

## 前提条件 {/* #prerequisites */}

### Docker {/* #docker */}

- [Docker](https://docs.docker.com/engine/install/)
- 分配给 Docker 的 4 GB 内存
- 分配给 Docker 的 20 GB 可用磁盘空间

### SQL 客户端 {/* #sql-client */}

你可以使用 Docker 环境中提供的 SQL 客户端，也可以使用你系统上的客户端。许多兼容 MySQL 的客户端都可以使用，本指南涵盖了 DBeaver 和 MySQL Workbench 的配置方法。

### curl {/* #curl */}

`curl` 用于下载 Compose 文件以及生成数据的脚本。请在你的操作系统提示符下运行 `curl` 或 `curl.exe`，检查是否已安装该工具。如果未安装 curl，请[在此获取 curl](https://curl.se/)。

<<<<<<< HEAD
### Python
=======
### MinIO AIStor 许可证 {/* #minio-aistor-license */}

本指南使用 MinIO AIStor 作为对象存储，这需要一个许可证。免费套餐的许可证即可满足需求。获取许可证的说明将在本指南后面提供。

### Python {/* #python */}
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))

需要 Python 3 以及 Apache Kafka 的 Python 客户端 `kafka-python`。

- [Python](https://www.python.org/)
- [`kafka-python`](https://pypi.org/project/kafka-python/)

***

## 术语 {/* #terminology */}

### FE {/* #fe */}

Frontend 节点负责元数据管理、客户端连接管理、查询规划和查询调度。每个 FE 都会在内存中存储并维护一份完整的元数据副本，这保证了各个 FE 之间提供无差别的服务。

### CN {/* #cn */}

计算节点（Compute Node）负责在存算分离部署中执行查询计划。

### BE {/* #be */}

Backend 节点负责在存算一体部署中同时承担数据存储和执行查询计划的工作。

:::note
本指南不使用 BE，此处提供这些信息是为了让你了解 BE 和 CN 之间的区别。
:::

***

## 启动 StarRocks {/* #launch-starrocks */}

要使用对象存储以存算分离方式运行 StarRocks，你需要：

- 一个 frontend 引擎（FE）
- 一个计算节点（CN）
- 对象存储

<<<<<<< HEAD
本指南使用 MinIO，它是兼容 S3 的对象存储提供商。MinIO 根据 GNU Affero 通用公共许可证提供。
=======
本指南使用兼容 S3 的对象存储 MinIO AIStor。MinIO AIStor 需要许可证。
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))

### 下载实验文件 {/* #download-the-lab-files */}

#### `docker-compose.yml` {/* #docker-composeyml */}

```bash
mkdir routineload
cd routineload
curl -O https://raw.githubusercontent.com/StarRocks/demo/master/documentation-samples/routine-load-shared-data/docker-compose.yml
```

#### `gen.py` {/* #genpy */}

`gen.py` 是一个脚本，使用适用于 Apache Kafka 的 Python 客户端向 Kafka 主题发布（生产）数据。该脚本已编写好 Redpanda 容器的地址和端口。

```bash
curl -O https://raw.githubusercontent.com/StarRocks/demo/master/documentation-samples/routine-load-shared-data/gen.py
```

<<<<<<< HEAD
## 启动 StarRocks、MinIO 和 Redpanda
=======
### 获取 MinIO AIStor 许可证 {/* #acquire-a-minio-aistor-license */}

<AIStorLicense />

## 启动 StarRocks、MinIO 和 Redpanda {/* #start-starrocks-minio-and-redpanda */}
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))

```bash
docker compose up --detach --wait --wait-timeout 120
```

检查服务的进度。容器变得健康可能需要 30 秒或更长时间。`routineload-minio_mc-1` 容器不会显示健康指示器，并且在使用 StarRocks 将要使用的访问密钥配置完 MinIO 后会自动退出。请等待 `routineload-minio_mc-1` 以 `0` 代码退出，并等待其余服务变为 `Healthy`。

运行 `docker compose ps` 直到服务变为健康状态：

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

## 检查 MinIO 凭据 {/* #examine-minio-credentials */}

为了让 StarRocks 使用 MinIO 作为对象存储，StarRocks 需要一个 MinIO 访问密钥。该访问密钥是在启动 Docker 服务期间生成的。为了帮助您更好地理解 StarRocks 连接到 MinIO 的方式，您应该验证该密钥是否存在。

### 打开 MinIO 网页 UI {/* #open-the-minio-web-ui */}

浏览至 http://localhost:9001/console/identity。用户名和密码在 Docker compose 文件中指定，分别为 `miniouser` 和 `miniopassword`。您应该会看到有一个访问密钥。该密钥为 `AAAAAAAAAAAAAAAAAAAA`，您无法在 MinIO 控制台中看到密钥的 secret，但它在 Docker compose 文件中，为 `BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB`：

![查看 MinIO access key](../_assets/quick-start/MinIO-view-key.png)

***

### 为您的数据创建一个 bucket {/* #create-a-bucket-for-your-data */}

当您在 StarRocks 中创建存储卷时，您将为数据指定 `LOCATION`：

```sh
    LOCATIONS = ("s3://my-starrocks-bucket/")
```

打开 [http://localhost:9001/console/buckets](http://localhost:9001/console/buckets)，并为存储卷添加一个 bucket。将该 bucket 命名为 `my-starrocks-bucket`。接受列出的三个选项的默认值。

***

## SQL 客户端 {/* #sql-clients */}

<Clients />

***

## StarRocks 存算分离配置 {/* #starrocks-configuration-for-shared-data */}

此时您已经运行了 StarRocks，并且运行了 MinIO。MinIO 访问密钥用于连接 StarRocks 和 MinIO。

这是 `FE` 配置中指定 StarRocks 部署将使用存算分离的部分。这是在 Docker Compose 创建部署时添加到文件 `fe.conf` 中的。

```sh
# 启用存算分离运行模式
run_mode = shared_data
cloud_native_storage_type = S3
```

:::info
您可以通过在 `quickstart` 目录下运行此命令并查看文件末尾来验证这些设置：
:::

```sh
docker compose exec starrocks-fe \
  cat /opt/starrocks/fe/conf/fe.conf
```

:::

### 使用 SQL 客户端连接到 StarRocks {/* #connect-to-starrocks-with-a-sql-client */}

:::tip
在包含 `docker-compose.yml` 文件的目录中运行此命令。

如果您使用的是 mysql CLI 以外的客户端，请现在打开它。
:::

```sql
docker compose exec starrocks-fe \
mysql -P9030 -h127.0.0.1 -uroot --prompt="StarRocks > "
```

#### 检查存储卷 {/* #examine-the-storage-volumes */}

```sql
SHOW STORAGE VOLUMES;
```

:::tip
此时应该没有存储卷，您接下来将创建一个。
:::

```sh
Empty set (0.04 sec)
```

#### 创建存算分离存储卷 {/* #create-a-shared-data-storage-volume */}

<<<<<<< HEAD
早些时候，您在 MinIO 中创建了一个名为 `my-starrocks-volume` 的 bucket，并验证了 MinIO 有一个名为 `AAAAAAAAAAAAAAAAAAAA` 的访问密钥。以下 SQL 将使用访问密钥和密钥在 MionIO bucket 中创建一个存储卷。
=======
之前您已在 MinIO 中创建了一个名为 `my-starrocks-volume` 的 bucket，并验证了 MinIO 有一个名为 `AAAAAAAAAAAAAAAAAAAA` 的访问密钥。以下 SQL 将使用该访问密钥和 secret 在 MinIO bucket 中创建一个存储卷。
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

现在您应该会看到一个存储卷列表，之前它是一个空集：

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

查看存储卷的详细信息，注意它尚不是默认卷，并且已配置为使用您的 bucket：

```
DESC STORAGE VOLUME s3_volume\G
```

:::tip
本文档以及 StarRocks 文档中许多其他文档中的部分 SQL 使用 `\G` 代替分号。`\G` 会使 mysql CLI 以垂直方式渲染查询结果。

许多 SQL 客户端无法解释垂直格式输出，因此您应该将 `\G` 替换为 `;`。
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

## 设置默认存储卷 {/* #set-the-default-storage-volume */}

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

## 创建表 {/* #create-a-table */}

这些 SQL 命令在您的 SQL 客户端中运行。

```SQL
CREATE DATABASE IF NOT EXISTS quickstart;
```

验证数据库 `quickstart` 正在使用存储卷 `s3_volume`：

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

### 打开 Redpanda 控制台 {/* #open-the-redpanda-console */}

目前还没有主题，下一步将创建一个主题。

http://localhost:8080/overview

### 将数据发布到 Redpanda 主题 {/* #publish-data-to-a-redpanda-topic */}

在 `routineload/` 文件夹中的命令行中运行以下命令生成数据：

```python
python3 -m venv ./.venv
source ./.venv/bin/activate
python3 -m pip install kafka-python
python3 gen.py 5
```

:::tip
在您的系统上，可能需要在命令中使用 `python` 替代 `python3`。

如果您缺少 `kafka-python`，请尝试：

```
python3 -m pip install kafka-python
```

或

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

### 在 Redpanda Console 中验证 {/* #verify-in-the-redpanda-console */}

在 Redpanda Console 中导航到 http://localhost:8080/topics，您将看到一个名为 `test2` 的主题。选择该主题，然后选择 **Messages** 标签页，您将看到与 `gen.py` 的输出相匹配的五条消息。

## 消费消息 {/* #consume-the-messages */}

在 StarRocks 中，您将创建一个 Routine Load 作业，以：

1. 从 Redpanda 主题 `test2` 中消费消息
2. 将这些消息导入到表 `site_clicks` 中

StarRocks 已配置为使用 MinIO 进行存储，因此插入到 `site_clicks` 表中的数据将存储在 MinIO 中。

### 创建一个 Routine Load 作业 {/* #create-a-routine-load-job */}

在 SQL 客户端中运行以下命令来创建 Routine Load 作业，该命令将在本实验结束时详细说明。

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

### 验证 Routine Load 作业 {/* #verify-the-routine-load-job */}

```SQL
SHOW ROUTINE LOAD\G
```

验证三行高亮内容：

1. 状态应为 `RUNNING`
2. 主题应为 `test2`，broker 应为 `redpanda:2092`
3. 统计信息会显示 0 或 5 行已加载，具体取决于您运行 `SHOW ROUTINE LOAD` 命令的时间。如果显示 0 行已加载，请再次运行该命令。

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

## 验证数据是否存储在 MinIO 中 {/* #verify-that-data-is-stored-in-minio */}

打开 MinIO [http://localhost:9001/console/browser/](http://localhost:9001/console/browser/)，并验证在 `my-starrocks-bucket` 下是否存储了对象。

***

## 从 StarRocks 查询数据 {/* #query-the-data-from-starrocks */}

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

## 发布额外数据 {/* #publish-additional-data */}

再次运行 `gen.py` 将向 Redpanda 发布另外五条记录。

```bash
python3 gen.py 5
```

### 验证数据已添加 {/* #verify-that-data-is-added */}

由于 Routine Load 作业按计划运行（默认每 10 秒一次），数据将在几秒钟内被加载。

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

## 配置详情 {/* #configuration-details */}

在体验了使用存算分离的 StarRocks 之后，了解相关配置非常重要。

### CN 配置 {/* #cn-configuration */}

此处使用的 CN 配置为默认配置，因为 CN 本身就是为存算分离场景设计的。默认配置如下所示，您无需进行任何更改。

```bash
sys_log_level = INFO

# admin、web、heartbeat 服务对应的端口
be_port = 9060
be_http_port = 8040
heartbeat_service_port = 9050
brpc_port = 8060
starlet_port = 9070
```

### FE 配置 {/* #fe-configuration */}

FE 配置与默认配置略有不同，因为必须将 FE 配置为预期数据存储在对象存储中，而不是存储在 BE 节点的本地磁盘上。

`docker-compose.yml` 文件会在 `command` 中生成 FE 配置。

```plaintext
# enable shared data, set storage type, set endpoint
run_mode = shared_data
cloud_native_storage_type = S3
```

:::note
此配置文件不包含 FE 的默认条目，仅显示了存算分离相关的配置。
:::

非默认的 FE 配置项：

:::note
许多配置参数都以 `s3_` 为前缀。该前缀用于 all 兼容 Amazon S3 的存储类型（例如：S3、GCS 和 MinIO）。使用 Azure Blob Storage 时，前缀为 `azure_`。
:::

#### `run_mode=shared_data` {/* #run_modeshared_data */}

这将启用存算分离模式。

#### `cloud_native_storage_type=S3` {/* #cloud_native_storage_types3 */}

这指定了使用的是兼容 S3 的存储还是 Azure Blob Storage。对于 MinIO，该值始终为 S3。

### `CREATE storage volume` 的详情 {/* #details-of-create-storage-volume */}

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

MinIO 终端节点，包含端口号。

#### `aws_s3_path=starrocks` {/* #aws_s3_pathstarrocks */}

存储桶名称。

#### `aws_s3_access_key=AAAAAAAAAAAAAAAAAAAA` {/* #aws_s3_access_keyaaaaaaaaaaaaaaaaaaaa */}

MinIO 访问密钥。

#### `aws_s3_secret_key=BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB` {/* #aws_s3_secret_keybbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb */}

MinIO 访问密钥密码。

#### `aws_s3_use_instance_profile=false` {/* #aws_s3_use_instance_profilefalse */}

使用 MinIO 时需要用到访问密钥，因此 MinIO 不使用实例配置文件。

#### `aws_s3_use_aws_sdk_default_behavior=false` {/* #aws_s3_use_aws_sdk_default_behaviorfalse */}

使用 MinIO 时，该参数始终设置为 false。

***

## 关于 Routine Load 命令的说明 {/* #notes-on-the-routine-load-command */}

StarRocks 的 Routine Load 接受许多参数。此处仅介绍本教程中用到的参数，其余参数将在“更多信息”部分提供链接。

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

### 参数 {/* #parameters */}

```
CREATE ROUTINE LOAD quickstart.clicks ON site_clicks
```

`CREATE ROUTINE LOAD ON` 的参数如下：

- database_name.job_name
- table_name

`database_name` 是可选的。在本实验中，指定为 `quickstart`。

`job_name` 是必需的，为 `clicks`

`table_name` 是必需的，为 `site_clicks`

### 作业属性 {/* #job-properties */}

#### 属性 `format` {/* #property-format */}

```
"format" = "JSON",
```

在本例中，数据为 JSON 格式，因此该属性设置为 `JSON`。其他有效格式包括：`CSV`、`JSON` 和 `Avro`。默认值为 `CSV`。

#### 属性 `jsonpaths` {/* #property-jsonpaths */}

```
"jsonpaths" ="[\"$.uid\",\"$.site\",\"$.vtime\"]"
```

要从 JSON 格式数据中导入的字段名称。该参数的值是一个有效的 JsonPath 表达式。更多信息请参阅本页末尾。

### 数据源属性 {/* #data-source-properties */}

#### `kafka_broker_list` {/* #kafka_broker_list */}

```
"kafka_broker_list" = "redpanda:29092",
```

Kafka 的 broker 连接信息，格式为 `<kafka_broker_name_or_ip>:<broker_ port>`。多个 broker 之间用逗号分隔。

#### `kafka_topic` {/* #kafka_topic */}

```
"kafka_topic" = "test2",
```

要消费的 Kafka 主题。

#### `kafka_partitions` 和 `kafka_offsets` {/* #kafka_partitions-and-kafka_offsets */}

```
"kafka_partitions" = "0",
"kafka_offsets" = "OFFSET_BEGINNING"
```

这两个属性一并介绍，因为每个 `kafka_partitions` 条目都需要对应一个 `kafka_offset`。

`kafka_partitions` 是要消费的一个或多个分区的列表。如果未设置此属性，则会消费 all 分区。

`kafka_offsets` 是一个偏移量列表，为 `kafka_partitions` 中列出的每个分区指定一个偏移量。在本例中，该值为 `OFFSET_BEGINNING`，这会导致消费 all 数据。默认情况下只会消费新数据。

***

## 总结 {/* #summary */}

在本教程中，您完成了以下操作：

<<<<<<< HEAD
- 在 Docker 中部署了 StarRocks、Reedpanda 和 Minio
- 创建了一个 Routine Load 作业以从 Kafka 主题消费数据
=======
- 在 Docker 中部署了 StarRocks、Redpanda 和 MinIO
- 创建了一个 Routine Load 作业，用于从 Kafka 主题中消费数据
>>>>>>> ebcdf40 ([Doc] Revise Python commands for data generation (#87246))
- 学习了如何配置使用 MinIO 的 StarRocks 存储卷

## 更多信息 {/* #more-information */}

[StarRocks 架构](../introduction/Architecture.md)

本实验所用的示例非常简单。Routine Load 还有更多的选项和功能。[了解更多](../loading/kafka/RoutineLoad.md)。

[JSONPath](https://goessner.net/articles/JsonPath/)
