---
displayed_sidebar: docs
description: "ADMIN SET REPLICA STATUS 用于设置指定副本的状态。"
products: [oss, enterprise, cloud, anywhere]
---

# ADMIN SET REPLICA STATUS

ADMIN SET REPLICA STATUS 用于设置指定副本的状态。

该命令目前仅用于手动将部分副本的状态设置为 BAD 或 OK，以便系统能够自动修复这些副本。

:::tip
该操作需要 SYSTEM 级别的 OPERATE 权限。您可以按照 [GRANT](../../account-management/GRANT.md) 中的说明授予该权限。
:::

## 语法 {/* #syntax */}

```sql
ADMIN SET REPLICA STATUS
PROPERTIES ("key" = "value", ...)
```

目前支持以下属性：

"tablet_id"：必填。指定一个 Tablet Id。

"backend_id"：必填。指定一个 Backend Id。

"status"：必填。指定状态。目前仅支持 "bad" 和 "ok"。

使用单副本 `PROPERTIES` 语法时，系统会跳过不存在或已处于目标状态的副本。FE 等待表写锁的时间有限，超时会返回错误。

将所有 FE 升级到支持此语法的版本后，可在存算一体集群中显式指定多个 `(tablet_id, backend_id)` 配对，并将这些本地副本设置为同一状态。

```sql
ADMIN SET REPLICA STATUS
FOR REPLICAS ((tablet_id, backend_id), ...)
TO { BAD | OK }
```

- 每批可指定 1 至 100 个不同的配对。两个 ID 都必须是正的 64 位整数。`MISSING` 行中的 `BackendId = -1` 是占位值。
- FE 在更新前用同一个等待预算获取所有表写锁，再重新核对整批副本身份。批量语法只接受生命周期状态为 `NORMAL` 的副本。恢复中的表即使包含 `NORMAL` 副本，也不能作为批量操作的目标。`CLONE` 副本在新增副本日志持久化前可能只存在于内存。批量设置为 `BAD` 时，每个发生状态变更的 tablet 排除该 tablet 的全部批次目标后，必须仍有一个可查询副本，且所在 BE 存活并且未被 leader FE 列入查询黑名单。即使当前会话启用了 `skip_black_list`，预检仍使用 leader 的黑名单。其他 FE 的黑名单可能不同。
- 系统按输入顺序逐项变更，每项单独写入日志，批量操作是非原子的。若在预检通过后执行失败，先前已提交的变更仍然生效。Leader 检测到取消或语句超时后会在下一项前停止，已提交的变更仍然生效。客户端超时或断连后，结果可能未知。重试前请先在 leader 查询状态，并核对每个目标的副本 ID。新请求会重新解析 tablet 和 backend 的配对，可能作用于同一 BE 上的替代副本。
- 批量操作成功时返回一行，`Updated` 表示已变更数量，`Unchanged` 表示已处于目标状态的数量。`OK` 会清除坏副本标记。数据和版本的恢复依赖副本修复。

说明：

被设置为 Bad 状态的副本可能会立即被删除，请谨慎操作。

## 示例 {/* #examples */}

1. 将 BE 10001 上 tablet 10003 的副本状态设置为 bad。

   ```sql
   ADMIN SET REPLICA STATUS PROPERTIES("tablet_id" = "10003", "backend_id" = "10001", "status" = "bad");
   ```

2. 将 BE 10001 上 tablet 10003 的副本状态设置为 ok。

   ```sql
   ADMIN SET REPLICA STATUS PROPERTIES("tablet_id" = "10003", "backend_id" = "10001", "status" = "ok");
   ```

3. 在同一批次中将两个副本的状态设置为 bad。

   ```sql
   ADMIN SET REPLICA STATUS FOR REPLICAS ((10003, 10001), (10004, 10002)) TO BAD;
   ```
