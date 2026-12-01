---
displayed_sidebar: docs
hide_table_of_contents: true
description: "Alphabetical q - r"
products: [oss, enterprise, cloud, anywhere]
---

# Metrics q through r

## `query_cache_capacity`

- Description: Capacity of query cache.

## `query_cache_hit_count`

- Unit: Count
- Description: Number of query cache hits.

## `query_cache_hit_ratio`

- Unit: -
- Description: Hit ratio of query cache.

## `query_cache_lookup_count`

- Unit: Count
- Description: Total number of query cache lookups.

## `query_cache_usage`

- Unit: Bytes
- Description: Current query cache usages.

## `query_cache_usage_ratio`

- Unit: -
- Description: Current query cache usage ratio.

## `query_mem_bytes`

- Unit: Bytes
- Description: Memory used by queries.

## `query_scan_bytes`

- Unit: Bytes
- Description: Total number of scanned bytes.

## `query_scan_bytes_per_second`

- Unit: Bytes/s
- Description: Estimated rate of scanned bytes per second.

## `query_scan_rows`

- Unit: Count
- Description: Total number of scanned rows.

## `query_spill_trigger_total`

- Unit: Count
- Labels: `storage_type`
- Description: Number of spillable operator instances that triggered at least one spill, broken down by storage backend (`local`, `remote`). Incremented once per operator instance at the first flush callback.

## `query_spill_bytes_write_total`

- Unit: Bytes
- Labels: `storage_type`
- Description: Cumulative payload bytes written by spillable operators to spill storage, broken down by storage backend (`local`, `remote`).

## `query_spill_bytes_read_total`

- Unit: Bytes
- Labels: `storage_type`
- Description: Cumulative payload bytes read back from spill storage during restore, broken down by storage backend.

## `query_spill_blocks_write_total`

- Unit: Count
- Labels: `storage_type`
- Description: Number of spill blocks allocated for writing, broken down by storage backend. Useful for estimating IO count scale on the write path.

## `query_spill_blocks_read_total`

- Unit: Count
- Labels: `storage_type`
- Description: Number of spill blocks opened for reading, broken down by storage backend. Useful for estimating IO count scale on the read path.

## `query_spill_write_io_duration_ns_total`

- Unit: Nanoseconds
- Labels: `storage_type`
- Description: Cumulative wall-clock time spent in write-side spill IO (block append and flush), broken down by storage backend. Useful for tracking write-side spill performance.

## `query_spill_read_io_duration_ns_total`

- Unit: Nanoseconds
- Labels: `storage_type`
- Description: Cumulative wall-clock time spent in read-side spill IO (block reads during restore), broken down by storage backend. Useful for tracking read-side spill performance.

## `ranger_audit_init_failed`

- Unit: -
- Type: Gauge
- Description: Whether this FE failed to initialize Ranger audit. `1` means authorization still works but this FE writes no Ranger audit event until it is restarted with a fixed audit configuration; the FE log names the destination that failed. `0` otherwise. A common cause is an audit destination that the FE does not ship: only the `file` and `solr` Ranger audit destinations are available.

## `readable_blocks_total (Deprecated)`

## `recycle_bin_database_num`

- Unit: Count
- Description: Number of databases currently held in the FE catalog recycle bin.

## `recycle_bin_partition_num`

- Unit: Count
- Description: Number of partitions currently held in the FE catalog recycle bin.

## `recycle_bin_table_num`

- Unit: Count
- Description: Number of tables currently held in the FE catalog recycle bin.

## `resource_group_bigquery_count`

- Unit: Count
- Description: Number of queries in each resource group that have triggered the limit for big queries. This is an instantaneous value.

## `resource_group_concurrency_overflow_count`

- Unit: Count
- Description: Number of queries in each resource group that have triggered the concurrency limit. This is an instantaneous value.

## `resource_group_connector_scan_use_ratio (Deprecated)`

- Unit: -
- Description: Ratio of external table scan thread time slices used by each resource group to the total used by all resource groups. This is an average value over the time interval between two metric retrievals.

## `resource_group_cpu_limit_ratio`

- Unit: -
- Description: Ratio of the CPU core limit for each resource group to the total CPU core limit for all resource groups. This is an instantaneous value.

## `resource_group_cpu_use_ratio (Deprecated)`

- Unit: -
- Description: Ratio of pipeline thread time slices used by each resource group to the total used by all resource groups. This is an average value over the time interval between two metric retrievals.

## `resource_group_driver_queue_level_accu_time_ns`

- Unit: ns
- Description: Execution time accumulated by each level of the pipeline driver queue of each resource group, divided by the factor of the level. The `level` label is the level, from 0 to 7, and a driver moves to a higher level as it runs longer. The next driver is taken from the non-empty level with the smallest value. When a level turns from empty to non-empty, its value is raised to at least the value of the level scheduled last. To keep values within the numeric range, all levels and the scheduling watermark occasionally subtract a common time origin. This gauge can decrease during that rebase; the cumulative ready-wait and schedule-count counters are preserved.

## `resource_group_driver_queue_level_schedule_count`

- Unit: Count
- Description: Cumulative number of drivers taken from each level of the pipeline driver queue of each resource group. This counter includes draining resource-group versions and retains their final totals after removal. Updating, deleting, or recreating a group with the same name preserves the total within the BE/CN process.

## `resource_group_driver_queue_level_wait_time_ns`

- Unit: ns
- Description: Cumulative time that the drivers taken from each level of the pipeline driver queue of each resource group waited in the ready queue. Like the schedule-count counter, it includes draining versions and preserves totals across group updates, deletion, and recreation with the same name within the BE/CN process. Divide its increase by the increase of `resource_group_driver_queue_level_schedule_count` to get the average wait of the level.

## `resource_group_inuse_cpu_cores`

- Unit: Count
- Description: Estimated number of CPU cores currently in use by each resource group. This is an average value over the time interval between two metric retrievals.

## `resource_group_mem_inuse_bytes`

- Unit: Bytes
- Description: Currently used memory by each resource group, measured in bytes. This is an instantaneous value.

## `resource_group_mem_limit_bytes`

- Unit: Bytes
- Description: Memory limit for each resource group, measured in bytes. This is an instantaneous value.

## `resource_group_running_queries`

- Unit: Count
- Description: Number of queries currently running in each resource group. This is an instantaneous value.

## `resource_group_scan_use_ratio (Deprecated)`

- Unit: -
- Description: Ratio of internal table scan thread time slices used by each resource group to the total used by all resource groups. This is an average value over the time interval between two metric retrievals.

## `resource_group_total_queries`

- Unit: Count
- Description: Total number of queries executed in each resource group, including those currently running. This is an instantaneous value.

## `result_block_queue_count`

- Unit: Count
- Description: Number of results in the result block queue.

## `result_buffer_block_count`

- Unit: Count
- Description: Number of blocks in the result buffer.

<<<<<<< StarRocks
=======
## `routine_load_planned_tasks`

- Unit: Count
- Description: The number of tasks that the Routine Load jobs in the `NEED_SCHEDULE` and `RUNNING` states plan to run in each warehouse, as each job last worked it out. When a Routine Load job is created, the system works this number out again for every active job, adds it up over all warehouses and compares the sum with the slot capacity of the warehouse of the new job. It is reported by the leader FE with the label `warehouse_name`.

## `routine_load_round_backoffs`

- Unit: Count
- Type: Counter
- Description: Total number of failed rounds of Routine Load jobs in the `coordinated` execution mode that wait for a backoff before they retry. FE metric.

## `routine_load_rounds`

- Unit: Count
- Type: Counter
- Description: Total number of rounds (tasks) of Routine Load jobs that started, by the way they ran. Label `execution_path`: `coordinated` or `classic`. Its rate is the round frequency of the cluster. FE metric.

## `routine_load_slot_alloc_failed`

- Unit: Count
- Description: The total number of times a Routine Load task found no free slot when it was scheduled and had to wait.

## `routine_load_slot_capacity`

- Unit: Count
- Description: The maximum number of Routine Load tasks that can run at the same time in each warehouse, which is the number of alive nodes multiplied by the FE configuration `max_routine_load_task_num_per_be`. It is reported by the leader FE with the label `warehouse_name`.

## `routine_load_slot_full_rounds`

- Unit: Count
- Description: The total number of times the Routine Load scheduler waited because no slot was free in the cluster. While it waits, it does not take tasks from its queue.

## `routine_load_slot_in_use`

- Unit: Count
- Description: The number of slots taken by running Routine Load tasks in each warehouse. It is reported by the leader FE with the label `warehouse_name`.

## `routine_load_slot_wait_max_ms`

- Unit: ms
- Description: The time that the Routine Load task that has waited longest for a free slot has been waiting, in each warehouse. The value is `0` if no task is waiting. It is reported by the leader FE with the label `warehouse_name`.

>>>>>>> celerdata-enterprise
## `routine_load_task_count`

- Unit: Count
- Description: Number of Routine Load tasks that are queued or running on the BE. In the `coordinated` execution mode, each instance of a round on the BE counts as one task until it finishes consuming from Kafka.

## `rowset_count_generated_and_in_use`

- Unit: Count
- Description: Number of rowset IDs currently in use.

## `rowset_metadata_mem_bytes`

- Unit: Bytes
- Description: Total number of bytes for rowset metadata.

## `running_base_compaction_task_num`

- Unit: Count
- Description: Total number of running base compaction tasks.

## `running_cumulative_compaction_task_num`

- Unit: Count
- Description: Total number of running cumulative compactions.

## `running_update_compaction_task_num`

- Unit: Count
- Description: Total number of currently running Primary Key table compaction tasks.

