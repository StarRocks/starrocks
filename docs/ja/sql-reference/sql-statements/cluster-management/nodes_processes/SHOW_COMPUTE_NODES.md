---
displayed_sidebar: docs
description: "SHOW COMPUTE NODES は、クラスタ内のすべての CN ノードの情報を表示します。"
products: [oss, enterprise, cloud, anywhere]
---

# SHOW COMPUTE NODES

## 説明

クラスタ内のすべての CN ノードの情報を表示します。

:::tip

SYSTEM レベルの OPERATE 権限を持つユーザーまたは `cluster_admin` ロールを持つユーザーのみがこの操作を実行できます。

:::

## 構文

```SQL
SHOW COMPUTE NODES
```

## 戻り値

```SQL
+---------------+--------------+---------------+--------+----------+----------+---------------------+---------------------+-------+----------------------+-----------------------+--------+--------------------+----------+-------------------+------------+------------+----------------+-------------+----------+-------------------+-----------+------------+
| ComputeNodeId | IP           | HeartbeatPort | BePort | HttpPort | BrpcPort | LastStartTime       | LastHeartbeat       | Alive | SystemDecommissioned | ClusterDecommissioned | ErrMsg | Version            | CpuCores | NumRunningQueries | MemUsedPct | CpuUsedPct | HasStoragePath | StarletPort | WorkerId | WarehouseName     | TabletNum | StatusCode |
+---------------+--------------+---------------+--------+----------+----------+---------------------+---------------------+-------+----------------------+-----------------------+--------+--------------------+----------+-------------------+------------+------------+----------------+-------------+----------+-------------------+-----------+------------+
```

このステートメントによって返されるパラメータを以下の表で説明します。

| **Parameter**        | **Description**                                                   |
| -------------------- | ----------------------------------------------------------------- |
| ComputeNodeId        | CN ノードの ID。                                                  |
| IP                   | CN ノードの IP アドレス。                                         |
| HeartbeatPort        | CN ノードのハートビートポート。FE ノードからのハートビートを受信するために使用されます。 |
| BePort               | CN ノードの Thrift サーバーポート。FE ノードからのリクエストを受信するために使用されます。 |
| HttpPort             | CN ノードの HTTP サーバーポート。ウェブページを介して CN ノードにアクセスするために使用されます。 |
| BrpcPort             | CN ノードの bRPC ポート。CN ノード間の通信に使用されます。         |
| LastStartTime        | CN ノードが最後に起動した時刻。                                   |
| LastHeartbeat        | CN ノードが最後にハートビートを送信した時刻。                     |
| Alive                | CN ノードが生存しているかどうか。<ul><li>`true`: CN ノードは生存しています。</li><li>`false`: CN ノードは生存していません。</li></ul> |
| SystemDecommissioned | パラメータの値が `true` の場合、CN ノードは StarRocks クラスタから削除されます。 |
| ClusterDecommissioned | このパラメータはシステム互換性のために使用されます。             |
| ErrMsg               | CN ノードがハートビートを送信できなかった場合のエラーメッセージ。 |
| Version              | CN ノードの StarRocks バージョン。                                |
| CpuCores             | CN ノードの CPU コア数。                                          |
| NumRunningQueries    | CN ノードで実行中のクエリ数。                                     |
| MemUsedPct           | 使用されたメモリの割合。                                           |
| CpuUsedPct           | 使用された CPU コアの割合。                                        |
| HasStoragePath       | CN ノードにストレージパスが設定されているかどうか。                |
| StarletPort          | CN ノードの `starlet_port`。追加のエージェントサービスポートです。 |
| WorkerId             | 内部スケジューリング用の CN ノードの ID。                          |
| WarehouseName        | CN ノードが属するウェアハウスの名前。値は常に `default_warehouse` です。 |
| TabletNum            | CN ノード上のタブレット（キャッシュされたデータ）の数。             |
| StatusCode           | CN ステータスコード。有効な値:<ul><li>`CONNECTING`: CN ノードが初めてクラスタに追加されています。</li><li>`OK`: CN ノードは稼働中です。</li><li>`SHUTDOWN`: CN ノードは正常にシャットダウンされています。</li><li>`DISCONNECTED`: CN ノードは切断されています。</li></ul> |
| DecommissionStatus   | CN ノードの退役ステータス。共有データクラスタでのみ返されます。有効な値:<ul><li>`NOT_DECOMMISSIONED`: CN ノードは退役中ではありません。</li><li>`DRAINING`: CN ノードは退役中です。新しい処理は受け取りません。タブレットを他の CN ノードに引き継いでいるか、実行中の処理を完了させています。</li><li>`DRAINED`: CN ノードは退役中で、すべてのタブレットが他の CN ノードに引き継がれ、残っている処理はありません。停止または削除できます。</li><li>`DRAIN_TIMEOUT`: CN ノードは FE 設定項目 `decommission_max_drain_time_sec` より長く退役中で、まだドレインされていません。`FORCE` なしで削除できますが、その場合、まだ実行中の処理は失敗します。削除されるまで、タブレットの引き継ぎと CN ノード上の処理は継続します。</li></ul> |
| NumRunningLoads      | CN ノードで進行中のロードの数。共有データクラスタでのみ返されます。CN ノードが報告しない場合は `N/A`。 |
| NumRunningBackgroundTasks | CN ノードで完了していないバックグラウンドタスク（Compaction や Publish など）の数。共有データクラスタでのみ返されます。CN ノードが報告しない場合は `N/A`。 |
| NumUnfetchedQueryResults | CN ノード上で、クライアントがまだ取得していないクエリ結果の数。共有データクラスタでのみ返されます。CN ノードが報告しない場合は `N/A`。 |
| NumPendingTablets    | CN ノードのタブレットのうち、まだ他の CN ノードに引き継がれていないもの（他の CN ノードに準備済みのレプリカがないタブレット）の数。共有データクラスタでのみ返されます。CN ノードが退役中でない場合、または引き継ぎの進捗が不明な場合は `N/A`。 |
| DrainBlockedReason   | CN ノードのタブレットの引き継ぎが進められない理由。引き継ぎがブロックされていない場合は空です。共有データクラスタでのみ返されます。 |
| DecommissionStartTime | CN ノードの退役が開始された時刻。`decommission_max_drain_time_sec` はこの時刻から数えられます。共有データクラスタでのみ返されます。CN ノードが退役中でない場合は `N/A`。 |

## 例

クラスタ内のすべての CN ノードの情報を表示します。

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