---
displayed_sidebar: docs
description: "ADMIN SET REPLICA STATUS is used to set the status of the specified replicas."
products: [oss, enterprise, cloud, anywhere]
---

# ADMIN SET REPLICA STATUS

ADMIN SET REPLICA STATUS is used to set the status of the specified replicas.

This command currently only used to manually set the status of some replicas to BAD or OK, allowing the system to automatically repair these replicas.

:::tip

This operation requires the SYSTEM-level OPERATE privilege. You can follow the instructions in [GRANT](../../account-management/GRANT.md) to grant this privilege.

:::

## Syntax

```sql
ADMIN SET REPLICA STATUS
PROPERTIES ("key" = "value", ...)
```

The following attributes are currently supported:

"tablet_id": required. Specify a Tablet Id.

"backend_id": required. Specify a Backend Id.

"status": required. Specify the status. Currently only "bad" and "ok" are supported.

With the single-replica `PROPERTIES` syntax, a missing replica or a replica already in the requested state is ignored.

To set one status for a batch of local replicas in a shared-nothing cluster, specify explicit `(tablet_id, backend_id)` pairs.

```sql
ADMIN SET REPLICA STATUS
FOR REPLICAS ((tablet_id, backend_id), ...)
TO { BAD | OK }
```

- Specify 1 to 1000 distinct pairs. Both IDs must be positive 64-bit integers. The `BackendId = -1` shown for a `MISSING` replica is a placeholder.
- Before any status update, the FE validates all targets and rechecks their identities under table write locks. For a batch that marks replicas `BAD`, each tablet being changed must retain a queryable replica on a live backend after excluding all targets for that tablet.
- The batch applies changes in input order and records each change separately. The changes are non-atomic. If execution fails after preflight, earlier changes remain in effect. The error reports how far execution got and how many targets were unattempted. Verify the failed target before retrying.
- A successful batch returns one row with `Updated` and `Unchanged` counts. A replica already in the requested state is counted as unchanged. `OK` clears the bad flag. Data and version recovery depend on replica repair.

Note:

Replicas set to Bad status may be dropped immediately, please proceed with caution.

## Examples

1. Set the replica status of tablet 10003 on BE 10001 to bad.

    ```sql
    ADMIN SET REPLICA STATUS PROPERTIES("tablet_id" = "10003", "backend_id" = "10001", "status" = "bad");
    ```

2. Set the replica status of tablet 10003 on BE 10001 to ok.

    ```sql
    ADMIN SET REPLICA STATUS PROPERTIES("tablet_id" = "10003", "backend_id" = "10001", "status" = "ok");
    ```

3. Set the statuses of two replicas to bad in one batch.

    ```sql
    ADMIN SET REPLICA STATUS FOR REPLICAS ((10003, 10001), (10004, 10002)) TO BAD;
    ```
