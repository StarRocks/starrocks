---
displayed_sidebar: docs
description: "ノードのデコミッションを取り消します。"
products: [oss, enterprise, cloud, anywhere]
---

# CANCEL DECOMMISSION

## 説明

このステートメントは、ノードのデコミッションを取り消すために使用されます。

:::tip

この操作を実行する権限は `cluster_admin` ロールのみが持っています。この権限を付与するには、[GRANT](../../account-management/GRANT.md) の指示に従ってください。

:::

構文:

```sql
CANCEL DECOMMISSION { BACKEND | COMPUTE NODE } "<host>:<heartbeat_port>"[,"<host>:<heartbeat_port>"...]
```

`CANCEL DECOMMISSION COMPUTE NODE` は共有データクラスタでのみサポートされます。CN のデコミッションを取り消すと、そのタブレットの他の CN への引き継ぎが停止し、CN は通常の CN に戻ります。

## 例

1. 2つのノードのデコミッションを取り消します。

    ```sql
    CANCEL DECOMMISSION BACKEND "host1:port", "host2:port";
    ```

2. CN ノードのデコミッションを取り消します。

    ```sql
    CANCEL DECOMMISSION COMPUTE NODE "host1:port";
    ```