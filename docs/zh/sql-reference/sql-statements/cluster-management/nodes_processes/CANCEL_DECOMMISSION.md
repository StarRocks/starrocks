---
displayed_sidebar: docs
description: "CANCEL DECOMMISSION 撤销一个节点下线操作。"
products: [oss, enterprise, cloud, anywhere]
---

# CANCEL DECOMMISSION

## 功能

该语句用于撤销一个节点下线操作。

> **注意**
>
> 只有拥有 `cluster_admin` 角色的用户才可以执行集群管理相关操作。

## 语法

```sql
CANCEL DECOMMISSION { BACKEND | COMPUTE NODE } "host:heartbeat_port"[,"host:heartbeat_port"...]
```

仅存算分离集群支持 `CANCEL DECOMMISSION COMPUTE NODE`。撤销 CN 的下线之后，该 CN 的 Tablet 不再交接给其他 CN，该 CN 恢复为普通 CN。

## 示例

取消两个节点的下线操作:

```sql
CANCEL DECOMMISSION BACKEND "host1:port", "host2:port";
```

取消一个 CN 的下线操作:

```sql
CANCEL DECOMMISSION COMPUTE NODE "host1:port";
```
