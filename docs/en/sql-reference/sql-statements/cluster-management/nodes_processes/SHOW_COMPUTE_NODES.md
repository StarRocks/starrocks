---
displayed_sidebar: docs
description: "SHOW COMPUTE NODES shows the information of all CN nodes in the cluster."
products: [oss, enterprise, cloud, anywhere]
---

# SHOW COMPUTE NODES

SHOW COMPUTE NODES shows the information of all CN nodes in the cluster.

:::tip

Only users with the SYSTEM-level OPERATE privilege or the `cluster_admin` role can perform this operation.

:::

## Syntax

```SQL
SHOW COMPUTE NODES
```

## Return

```SQL
+---------------+--------------+---------------+--------+----------+----------+---------------------+---------------------+-------+----------------------+-----------------------+--------+--------------------+----------+-------------------+------------+------------+----------------+-------------+----------+-------------------+-----------+------------+
| ComputeNodeId | IP           | HeartbeatPort | BePort | HttpPort | BrpcPort | LastStartTime       | LastHeartbeat       | Alive | SystemDecommissioned | ClusterDecommissioned | ErrMsg | Version            | CpuCores | NumRunningQueries | MemUsedPct | CpuUsedPct | HasStoragePath | StarletPort | WorkerId | WarehouseName     | TabletNum | StatusCode |
+---------------+--------------+---------------+--------+----------+----------+---------------------+---------------------+-------+----------------------+-----------------------+--------+--------------------+----------+-------------------+------------+------------+----------------+-------------+----------+-------------------+-----------+------------+
```

The following table describes the parameters returned by this statement.

| **Parameter**        | **Description**                                                   |
| -------------------- | ----------------------------------------------------------------- |
| ComputeNodeId        | The ID of the CN node.                                            |
| IP                   | The IP address of the CN node.                                    |
| HeartbeatPort        | The heartbeat port of the CN node. It is used to receive heartbeats from the FE node. |
| BePort               | Thrift server port of the CN node. It is used to receive requests from the FE node. |
| HttpPort             | HTTP server port of the CN node. It is used to access the CN node via web page. |
| BrpcPort             | bRPC port of the CN node. It is used for communication across CN nodes. |
| LastStartTime        | The last time at which the CN node starts.                        |
| LastHeartbeat        | The last time at which the CN node sends a heartbeat.             |
| Alive                | Whether the CN node is alive or not.<ul><li>`true`: the CN node is alive.</li><li>`false`: the CN node is not alive. </li></ul> |
| SystemDecommissioned | If the value of the parameter is `true`, the CN node is removed from your StarRocks cluster. |
| ClusterDecommissioned | This parameter is used for system compatibility.                 |
| ErrMsg               | The error message if the CN node fails to send a heartbeat.       |
| Version              | The StarRocks version of the CN node.                             |
| CpuCores             | The number of CPU cores in the CN node.                           |
| NumRunningQueries    | The number of running queries on the CN node.                     |
| MemUsedPct           | The percentage of used memory.                                    |
| CpuUsedPct           | The percentage of used CPU cores.                                 |
| HasStoragePath       | Whether the CN node has storage paths configured.                 |
| StarletPort          | The `starlet_port` of the CN node. It is an extra agent service port. |
| WorkerId             | The ID of the CN node for internal scheduling.                    |
| WarehouseName        | The name of the warehouse to which the CN node belongs. The value is always `default_warehouse`. |
| TabletNum            | The number of tablets (of cached data) on the CN node.            |
| StatusCode           | CN status code. Valid values: <ul><li>`CONNECTING`: The CN node is being added to the cluster for the first time.</li><li>`OK`: The CN node is running.</li><li>`SHUTDOWN`: The CN node is being shut down gracefully.</li><li>`DISCONNECTED`: The CN node is disconnected.</li></ul> |
| DecommissionStatus   | The decommission status of the CN node. Returned only in shared-data clusters. Valid values: <ul><li>`NOT_DECOMMISSIONED`: The CN node is not being decommissioned.</li><li>`DRAINING`: The CN node is being decommissioned. It receives no new work. Its tablets are being handed over to other CN nodes, or it is finishing the work it has.</li><li>`DRAINED`: The CN node is being decommissioned, all its tablets are handed over to other CN nodes, and it has no work left. It can be stopped or dropped.</li><li>`DRAIN_TIMEOUT`: The CN node has been decommissioning for longer than the FE configuration item `decommission_max_drain_time_sec` and is still not drained. It can be dropped without `FORCE`; the work still running on it then fails. The handover of its tablets and the work on it continue until it is dropped.</li></ul> |
| NumRunningLoads      | The number of loads in progress on the CN node. Returned only in shared-data clusters. `N/A` if the CN node does not report it. |
| NumRunningBackgroundTasks | The number of unfinished background tasks, such as compaction and publish, on the CN node. Returned only in shared-data clusters. `N/A` if the CN node does not report it. |
| NumUnfetchedQueryResults | The number of query results on the CN node that clients have not fetched yet. Returned only in shared-data clusters. `N/A` if the CN node does not report it. |
| NumPendingTablets    | The number of tablets of the CN node that are not handed over to other CN nodes yet, that is, tablets that have no ready replica on another CN node. Returned only in shared-data clusters. `N/A` if the CN node is not being decommissioned or the handover progress is unknown. |
| DrainBlockedReason   | The reason why the handover of the tablets of the CN node cannot make progress. Empty if the handover is not blocked. Returned only in shared-data clusters. |
| DecommissionStartTime | The time when the decommission of the CN node started, from which `decommission_max_drain_time_sec` is counted. Returned only in shared-data clusters. `N/A` if the CN node is not being decommissioned. |

## Example

View the information of all CN nodes in the cluster.

```Plain
MySQL > SHOW COMPUTE NODES\G
*************************** 1. row ***************************
        ComputeNodeId: 10001
                   IP: x.x.x.x
        HeartbeatPort: 9050
               BePort: 9060
             HttpPort: 8040
             BrpcPort: 8060
        LastStartTime: 2024-05-14 15:45:34
        LastHeartbeat: 2024-05-14 15:47:59
                Alive: true
 SystemDecommissioned: false
ClusterDecommissioned: false
               ErrMsg: 
              Version: 3.3.0-rc01-3b8cb0c
             CpuCores: 4
    NumRunningQueries: 0
           MemUsedPct: 1.95 %
           CpuUsedPct: 0.0 %
       HasStoragePath: true
          StarletPort: 8167
             WorkerId: 1
        WarehouseName: default_warehouse
            TabletNum: 58
   DecommissionStatus: NOT_DECOMMISSIONED
      NumRunningLoads: 0
NumRunningBackgroundTasks: 0
NumUnfetchedQueryResults: 0
    NumPendingTablets: N/A
   DrainBlockedReason:
DecommissionStartTime: N/A
1 row in set (0.00 sec)
```
