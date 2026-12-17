---
displayed_sidebar: docs
description: "CANCEL DECOMMISSION is used to undo a node decommission."
products: [oss, enterprise, cloud, anywhere]
---

# CANCEL DECOMMISSION

CANCEL DECOMMISSION is used to undo a node decommission.

:::tip

Only the `cluster_admin` role has the privilege to perform this operation. You can follow the instructions in [GRANT](../../account-management/GRANT.md) to grant this privilege.

:::

Syntax:

```sql
CANCEL DECOMMISSION { BACKEND | COMPUTE NODE } "<host>:<heartbeat_port>"[,"<host>:<heartbeat_port>"...]
```

`CANCEL DECOMMISSION COMPUTE NODE` is supported only in shared-data clusters. After the decommission of a CN is canceled, the handover of its tablets to other CNs stops, and the CN is used as a normal CN again.

## Examples

1. Cancel decommission of two nodes.

    ```sql
    CANCEL DECOMMISSION BACKEND "host1:port", "host2:port";
    ```

2. Cancel decommission of a CN node.

    ```sql
    CANCEL DECOMMISSION COMPUTE NODE "host1:port";
    ```
