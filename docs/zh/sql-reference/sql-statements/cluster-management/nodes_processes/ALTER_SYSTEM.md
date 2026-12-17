---
keywords: ['xiugai'] 
displayed_sidebar: docs
description: "ALTER SYSTEM 管理 StarRocks 集群中的 FE、BE、CN 和 Broker 节点。"
products: [oss, enterprise, cloud, anywhere]
---

# ALTER SYSTEM

## 功能

管理 StarRocks 集群中的 FE、BE、CN 和 Broker。

> **注意**
>
> 只有拥有 `cluster_admin` 角色的用户才可以执行集群管理相关操作。

## 语法和参数说明

### FE

- 添加 Follower FE。添加后，可使用 `SHOW PROC '/frontends'\G` 命令查看新增FE 的状态。

   ```SQL
    ALTER SYSTEM ADD FOLLOWER "host:edit_log_port"
    ```

- 删除 Follower FE。

    ```SQL
    ALTER SYSTEM DROP FOLLOWER "host:edit_log_port"
    ```

- 添加 Observer FE。添加后，可通过 `SHOW PROC '/frontends'\G` 命令查看新增FE 的状态。

    ```SQL
    ALTER SYSTEM ADD OBSERVER "host:edit_log_port"
    ```

- 删除 Observer FE。

    ```SQL
    ALTER SYSTEM DROP OBSERVER "host:edit_log_port"
    ```

- 将 Leader 角色优雅切换到另一个 Follower FE（原地交接，不重启进程）。

    ```SQL
    ALTER SYSTEM TRANSFER LEADER TO "host:edit_log_port" [FORCE]
    ```

    目标必须是存活的 Follower FE。该语句在当前 Leader FE 上执行，将 Leader 角色交接给目标 Follower，原 Leader 随后原地降级为 Follower（而非重启）。可通过 `SHOW PROC '/frontends'\G` 确认新的 Leader。指定 `FORCE` 时会抢占一个 BDBJE 层已在进行中的 Leader 切换；不指定 `FORCE` 时，若存在此类切换则该语句失败。并发执行的 `TRANSFER LEADER` 语句在 Leader 上串行执行：排队中的语句会等待前一条完成，轮到执行时若当前 FE 已不再是 Leader，则直接报错（不会触发第二次切换）。

    失败语义：若切换本身失败（例如目标在内部 30 秒窗口内未能追平日志，或其集群成员资格尚未完全确认），语句报错且当前 Leader 保持不变——这是安全结果，重试即可。若切换成功但原 Leader 未能在 `leader_demotion_drain_timeout_sec` 内排空在途工作，原 Leader 进程会退出并以 Follower 身份重启，新 Leader 不受影响。

    存算分离集群不支持该语句（执行将报错）；如需在存算分离模式下切换 Leader，请重启当前 Leader FE 以触发选举。

     参数说明如下：

    | **参数**           | **必选** | **说明**                                                     |
    | ------------------ | -------- | ------------------------------------------------------------ |
    | host:edit_log_port | 是       | <ul><li>`host`：FE 机器的 FQDN 或 IP 地址。如果机器存在多个 IP 地址，则该参数取值应为 `priority_networks` 配置项下设定的唯一通信 IP 地址。</li><li>`edit_log_port`：FE 上的 BDBJE 通信端口，默认为 `9010`。</li></ul> |
    | FORCE              | 否       | 抢占一个 BDBJE 层已在进行中的 Leader 切换。不指定时，若存在此类切换则语句失败。并发的 `TRANSFER LEADER` 语句本身串行执行，无需 `FORCE`。 |

- 创建 image。

    ```SQL
    ALTER SYSTEM CREATE IMAGE
    ```

    执行该语句会通过 Leader FE 主动触发创建新的 Image（元数据快照）文件。该操作异步执行，您可以通过查看 FE 日志文件 **fe.log** 确认操作何时开始执行及结束。Leader FE 的 **fe.log** 中出现 `triggering a new checkpoint manually...` 表明操作开始执行，`finished save image...` 则表明 Image 创建完成。自 v3.4.0 起，Leader FE 会选择一个 FE 作为 Checkpoint Worker 来创建 Image，优先选择堆内存使用率较低的 FE 而非 Leader FE（除非将 `checkpoint_only_on_leader` 设置为 `true`），因此 `finished save image...` 会打印在该 FE 的 **fe.log** 中。在更早版本中，Image 由 Leader FE 创建。

### BE

- 添加 BE。 添加后，可通过 [SHOW BACKENDS](SHOW_BACKENDS.md) 查看新增 BE 的状态。

    ```SQL
    ALTER SYSTEM ADD BACKEND "host:heartbeat_service_port"[, ...]
    ```

- 删除 BE。不指定 `FORCE` 时，如果有表是单副本且该表的部分 tablet 分布在要删除的 BE 上，则不允许删除该 BE。指定 `FORCE` 时会跳过该检查直接删除 BE，该 BE 上单副本表的 tablet 可能丢失。

    ```SQL
    ALTER SYSTEM DROP BACKEND "host:heartbeat_service_port"[, ...] [FORCE]
    ```

- 下线 BE。

    ```SQL
    ALTER SYSTEM DECOMMISSION BACKEND "host:heartbeat_service_port"[, ...]
    ```

    下线前，该 BE 上的数据会迁移到其他 BE 上，过程中不影响数据导入和查询。下线 BE 为异步操作，可通过 [SHOW BACKENDS](SHOW_BACKENDS.md) 语句查看是否下线成功，如下线成功，该 BE 不会在 SHOW BACKENDS 返回的信息中显示。您可以手动撤销下线操作，详情参见 [CANCEL DECOMMISSION](CANCEL_DECOMMISSION.md)。

    存算分离集群中，下线 BE 的行为与下线 CN 相同，详见 CN 部分。此时不迁移数据，BE 也不会被自动从集群中删除。

    参数说明如下：

    | **参数**                    | **必选** | **说明**                                                     |
    | --------------------------- | -------- | ------------------------------------------------------------ |
    | host:heartbeat_service_port | 是       |<ul><li> `host`：BE 机器的 FQDN 或 IP 地址。如果机器存在多个 IP 地址，则该参数取值应为 `priority_networks` 配置项下设定的唯一通信 IP 地址。</li><li>`heartbeat_service_port`：BE 的心跳端口，用于接收来自 FE 的心跳，默认为 `9050`。</li></ul> |

### CN

- 添加 CN。 添加后，可通过 `SHOW PROC '/compute_nodes'\G` 查看新增 CN 的状态。

    ```SQL
    ALTER SYSTEM ADD COMPUTE NODE "host:heartbeat_service_port"[, ...]
    ```

- 删除 CN。

    ```SQL
    ALTER SYSTEM DROP COMPUTE NODE "host:heartbeat_service_port"[, ...] [FORCE]
    ```

    存算分离集群中，如果要删除的 CN 正在下线，并且其 Tablet 尚未全部交接给其他 CN 或者还有未完成的工作，该语句会报错，报错信息中列出尚未交接的 Tablet 数量和该 CN 上剩余的工作。请在 [SHOW COMPUTE NODES](SHOW_COMPUTE_NODES.md) 返回的 `DecommissionStatus` 变为 `DRAINED` 之后再删除。`DecommissionStatus` 为 `DRAIN_TIMEOUT` 的 CN（即下线时间已超过 FE 配置项 `decommission_max_drain_time_sec` 的 CN）也可以不指定 `FORCE` 直接删除：仍在该 CN 上运行的查询和导入会失败，尚未交接的 Tablet 在接手的 CN 上没有缓存数据。指定 `FORCE` 时，无论该 CN 处于何种状态都会直接删除，后果相同。

- 下线 CN。仅存算分离集群支持该操作。

    ```SQL
    ALTER SYSTEM DECOMMISSION COMPUTE NODE "host:heartbeat_service_port"[, ...]
    [TO "host:heartbeat_service_port"[, ...]]
    [EXCLUDE "host:heartbeat_service_port"[, ...]]
    ```

    下线中的 CN 上的 Tablet 会在后台分批交接给同一 Warehouse 内的其他 CN。在其他 CN 准备好之前，该 CN 继续为对应的 Tablet 提供服务，因此这些 Tablet 上的查询和导入不会中断。与 Tablet 无关的工作（例如外表查询）不再发给该 CN。

    - `TO`：只把 Tablet 交接给这些 CN。这些 CN 必须存活，并且没有在下线。在下线的 CN 被删除或其下线被撤销之前，`TO` 中的 CN 除了接手下线 CN 交接过来的 Tablet 之外，不会再被分配新的 Tablet。
    - `EXCLUDE`：不把 Tablet 交接给这些 CN。

    `TO` 和 `EXCLUDE` 中的 CN 必须与要下线的 CN 在同一 Warehouse 内，不能是本次要下线的 CN，也不能同时出现在两个列表中。对已经在下线的 CN 再次执行带 `TO` 或 `EXCLUDE` 的语句，会替换它原有的列表。

    没有指定 `TO` 时，同一 Warehouse 内除该 CN 外至少还要有一个存活、没有在下线，并且不在 `EXCLUDE` 中的 CN，否则报错。指定了 `TO` 时，由 `TO` 中的 CN 接手，不再要求有其他 CN。

    该 CN 不会被自动删除，其上的缓存数据也会保留。您可以通过 [SHOW COMPUTE NODES](SHOW_COMPUTE_NODES.md) 查看进度：该 CN 的 Tablet 正在交接给其他 CN，或者该 CN 上还有未完成的工作时，`DecommissionStatus` 为 `DRAINING`；Tablet 全部交接完成并且没有任何工作之后变为 `DRAINED`。请在变为 `DRAINED` 之后再停止或删除该 CN。默认情况下，系统会一直等待该 CN 排空，没有时间限制。如果 FE 配置项 `decommission_max_drain_time_sec` 设置为大于 `0` 的值，并且该 CN 在下线开始后经过这么多秒仍未排空，`DecommissionStatus` 会变为 `DRAIN_TIMEOUT`，此时可以不指定 `FORCE` 直接删除该 CN。系统仍然不会自动删除该 CN，不会取消其上的工作，也不会停止 Tablet 的交接：SHOW COMPUTE NODES 返回的 `NumPendingTablets` 等列显示此时删除该 CN 会损失什么。您可以通过 [CANCEL DECOMMISSION](CANCEL_DECOMMISSION.md) 撤销下线，撤销后交接停止，该 CN 恢复为普通 CN。

    如需逐个替换一个 Warehouse 内的 CN，并让每个新 CN 恰好接手一个旧 CN 的 Tablet，请对每个旧 CN 重复以下步骤：

    ```SQL
    -- 添加新 CN。
    ALTER SYSTEM ADD COMPUTE NODE "n1:9050";
    -- 新 CN 存活之后，把旧 CN 下线到新 CN。
    ALTER SYSTEM DECOMMISSION COMPUTE NODE "cn1:9050" TO "n1:9050";
    -- 等 SHOW COMPUTE NODES 中 cn1 的 DecommissionStatus 变为 DRAINED 之后，删除旧 CN。
    ALTER SYSTEM DROP COMPUTE NODE "cn1:9050";
    ```

    如需对一个 Warehouse 缩容，请用一条语句下线所有要移除的 CN，这样它们的 Tablet 只会交接给保留下来的 CN，然后在每个 CN 排空之后删除它：

    ```SQL
    ALTER SYSTEM DECOMMISSION COMPUTE NODE "cn5:9050", "cn6:9050", "cn7:9050", "cn8:9050";
    -- 等 SHOW COMPUTE NODES 中某个 CN 的 DecommissionStatus 变为 DRAINED 之后，删除该 CN。
    ALTER SYSTEM DROP COMPUTE NODE "cn5:9050";
    ```

    参数说明如下：

    | **参数**                    | **必选** | **说明**                                                     |
    | --------------------------- | -------- | ------------------------------------------------------------ |
    | host:heartbeat_service_port | 是       |<ul><li> `host`：CN 机器的 FQDN 或 IP 地址。如果机器存在多个 IP 地址，则该参数取值应为 `priority_networks` 配置项下设定的唯一通信 IP 地址。</li><li>`heartbeat_service_port`：CN 的心跳端口，用于接收来自 FE 的心跳，默认为 `9050`。</li></ul> |

### Broker

- 添加 Broker。添加后，您可以使用 Broker Load 将 HDFS 或外部云存储系统中的数据导入到 StarRocks 中。详情参见[从 HDFS 导入](../../../../loading/hdfs_load.md)或[从云存储导入](../../../../loading/objectstorage/objectstorage.mdx)。

    ```SQL
    ALTER SYSTEM ADD BROKER broker_name "host:port"[, ...]
    ```

    在一条 SQL 语句中，如同时添加多个 Broker（一个`host:port`为一个 Broker），那么这些 Broker 共用同一个 `broker_name`。添加后，可通过 [SHOW BROKER](SHOW_BROKER.md) 语句查看 Broker 的详细信息。

- 删除 Broker。注意如一个 Broker 上有正在执行的导入任务，那么删除该 Broker 会导致该任务中断。

  - 删除 `broker_name` 下的一个或多个 Broker。

      ```SQL
      ALTER SYSTEM DROP BROKER broker_name "host:broker_ipc_port"[, ...]
      ```

  - 删除所有名为 `broker_name` 下的 Broker。

      ```SQL
      ALTER SYSTEM DROP ALL BROKER broker_name
      ```

     参数说明如下：

    | **参数**             | **必选** | **说明**                                                     |
    | -------------------- | -------- | ------------------------------------------------------------ |
    | broker_name          | 是       | 一个 Broker 的名称或多个 Broker 共用的名称。                 |
    | host:broker_ipc_port | 是       | <ul><li>`host`：Broker 机器的 FQDN 或 IP 地址。</li><li>`broker_ipc_port`：Broker 上的 thrift server 端口，用于接受 FE 或 BE 的请求，默认为 `8000`。</li></ul> |

## 使用说明

添加和删除 FE、添加和删除 BE 以及添加和删除 Broker 均为同步操作。执行删除语句后，FE、BE 或 Broker 会直接删除，不可手动撤销该操作。

## 示例

示例一：添加一个 Follower FE。

```SQL
ALTER SYSTEM ADD FOLLOWER "x.x.x.x:9010";
```

示例二：删除一个 Observer FE。

```SQL
ALTER SYSTEM DROP OBSERVER "x.x.x.x:9010";
```

示例三：添加一个 BE。

```SQL
ALTER SYSTEM ADD BACKEND "x.x.x.x:9050";
```

示例四：同时删除两个 BE。

```SQL
ALTER SYSTEM DROP BACKEND "x.x.x.x:9050", "x.x.x.x:9050";
```

示例五：同时下线两个 BE。

```SQL
ALTER SYSTEM DECOMMISSION BACKEND "x.x.x.x:9050", "x.x.x.x:9050";
```

示例六：同时添加两个名为 `hdfs` 的 Broker。

```SQL
ALTER SYSTEM ADD BROKER hdfs "x.x.x.x:8000", "x.x.x.x:8000";
```

示例七：删除 `amazon_s3` 下的两个 Broker。

```SQL
ALTER SYSTEM DROP BROKER amazon_s3 "x.x.x.x:8000", "x.x.x.x:8000";
```

示例八：删除 `amazon_s3` 下的所有 Broker。

```SQL
ALTER SYSTEM DROP ALL BROKER amazon_s3;
```

示例九：将 Leader 角色切换到指定的 Follower FE。

```SQL
ALTER SYSTEM TRANSFER LEADER TO "x.x.x.x:9010";
```
