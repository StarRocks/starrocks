---
displayed_sidebar: docs
hide_table_of_contents: true
description: "Alphabetical s"
products: [oss, enterprise, cloud, anywhere]
---

# Metrics s

## `scheduled_tablet_num`

- Unit: Count
- Type: Instantaneous
- Description: The number of tablets that are being scheduled by the tablet scheduler of the Leader FE, that is, the total of the tablets in Pending and Running states, including both BALANCE and REPAIR types. Non-Leader FEs report `0`.

## `schema_change_mem_bytes`

- Unit: Bytes
- Description: Memory used for Schema Change.

## `segment_flush_queue_count`

- Unit: Count
- Description: Number of queued tasks in the segment flush thread pool.

## `segment_metadata_mem_bytes`

- Unit: Bytes
- Description: Memory used by segment metadata.

## `segment_read`

- Unit: Count
- Description: Total number of segment reads.

## `segment_replicate_queue_count`

- Unit: Count
- Description: Queued task count in the Segment Replicate thread pool.

## `segment_zonemap_mem_bytes`

- Unit: Bytes
- Description: Memory used by segment zonemap.

## `short_key_index_mem_bytes`

- Unit: Bytes
- Description: Memory used by the short key index.

## `small_file_cache_count`

- Unit: Count
- Description: Number of small file caches.

## `sort_key_sampling_data_page_fallback_total`

- Unit: Count
- Description: Cumulative number of times data-page sort-key sampling declined a segment and fell back to that segment's coarse `[min, max]` range: an unexpected schema, a `sort_key_idxes` that is not the segment schema's own, a failed page read, a short read, or a sample outside the segment's declared bounds. Sampling is fail-open, so this never fails a split; a rising value means tablet split and range-split compaction are working from coarser boundaries than intended.

## `sort_key_sampling_data_page_latency`

- Unit: us
- Description: Time spent sampling one segment's sort key from its data pages, published as a bvar latency series (average, percentiles, max, qps and count). Covers every attempt that got past the sample-budget check, including attempts that then fell back, so a tablet that is slow and keeps failing open is still visible here.

## `sort_key_sampling_data_page_segments_total`

- Unit: Count
- Description: Cumulative number of segments for which sampling committed to the data-page path. Counted once the sampling geometry is settled and before the first read, so a segment whose read then falls back is counted too — the counter exists to show that the free short-key-index path was NOT taken. For the I/O actually paid, read `sort_key_sampling_read_bytes_total` instead.

## `sort_key_sampling_read_bytes_total`

- Unit: Bytes
- Description: Cumulative compressed bytes read from segment data pages while sampling sort keys. Charged from the page reader's own accounting, so it counts only transfers that really happened, including those on an attempt that later fell back. This is the metric to watch for the I/O cost of split-point sampling.

## `sort_key_sampling_rowsets_opened_total`

- Unit: Count
- Description: Cumulative number of rowsets whose segment files were opened in order to sample them. The open is gated on at least one of the rowset's segments having a non-zero sample budget, so this rises only where sampling is actually attempted. Read it against `sort_key_sampling_samples_total`: rowsets opened while no samples are published means the sample budget is not reaching the segments being read.

## `sort_key_sampling_samples_total`

- Unit: Count
- Description: Cumulative number of sort-key samples published, by either sampling path. An increase here with no increase in `sort_key_sampling_data_page_segments_total` means the samples came from the free short-key-index path.

## `sort_key_sampling_short_key_index_fallback_total`

- Unit: Count
- Description: Cumulative number of times short-key-index sort-key sampling was entered for a segment and then declined it: geometry that does not cross-check against the segment's own row count, an index entry that fails to decode, or a sample that is out of order or outside the segment's declared bounds. Declining is not the end of the road for the segment: it goes on to data-page sampling whenever a data-page budget was apportioned to it, and only falls back to its coarse `[min, max]` range if that budget is zero or that path yields nothing either. Note what this does NOT count: a segment of fewer than two index blocks, which leaves this path without incrementing anything and gets sampled at row granularity instead; and a schema whose short key index cannot encode the whole sort key (a VARCHAR key, for example), which never enters this path at all, so such tables leave this counter at zero and appear in `sort_key_sampling_data_page_segments_total` instead.

## `sort_key_sampling_short_key_index_latency`

- Unit: us
- Description: Time spent sampling one segment's sort key from its short key index, published as a bvar latency series (average, percentiles, max, qps and count). This path reads no data pages, so values here should stay far below `sort_key_sampling_data_page_latency`.

## `spill_disk_bytes_used`

- Unit: Bytes
- Labels: `storage_type`
- Description: Current disk bytes reserved across all spill storage directories. The `storage_type=local` variant aggregates the live reserved bytes across every directory managed by the BE's spill `DirManager`. The `storage_type=remote` variant is reported for completeness and is currently always 0 because remote spill storage is tracked per-query rather than globally.

## `spill_parked_with_uncovered_reason_total`

- Unit: Count
- Description: Number of times a pipeline driver was parked on a spill wait whose declared reason is not covered by any wakeup subscription. Always 0 in a healthy system; a non-zero value means a parked driver had nobody to wake it (a wakeup-table bug; the query may stall until it is cancelled) and is worth alerting on. Each occurrence also emits a rate-limited WARNING in the BE log.

## `snmp`

- Unit: -
- Description: Metrics returned by `/proc/net/snmp`.

## `staros_shard_info_fallback_cache_entries`

- Unit: Count
- Type: Instantaneous
- Description: Shared-data only. Number of storage locations this BE keeps for tablets it does not own after requesting them from StarMgr (see the BE configuration item `lake_shard_info_cache_ttl_sec`). They share a 16 MiB LRU cache with the locations counted in `lake_tablet_location_handoff_entries`: an entry is used until its TTL expires and is evicted when the cache needs room, so the value reflects cache occupancy rather than how many entries are still usable.

## `staros_shard_info_fallback_cache_hits_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Number of times this BE resolved the storage location of a tablet it does not own from a location it had requested from StarMgr earlier and kept (see the BE configuration item `lake_shard_info_cache_ttl_sec`), instead of requesting it again. Each increment is one StarMgr GetShard RPC avoided. Together with `starrocks_be_staros_shard_info_fallback_total`, the share answered by the cache is `hits / (hits + fallback)`.

## `starrocks_be_build_info`

- Unit: -
- Type: Instantaneous
- Labels: `version`, `commit_hash`
- Description: Build information for the BE node. The metric value is always `1`.

## `starrocks_be_clone_task_copy_bytes`

- Unit: Bytes
- Type: Cumulative
- Description: The total file size copied by Clone tasks in the BE node, including both INTER_NODE and INTRA_NODE types.

## `starrocks_be_clone_task_copy_duration_ms`

- Unit: ms
- Type: Cumulative
- Description: The total time for copy consumed by Clone tasks in the BE node, including both INTER_NODE and INTRA_NODE types.

## `starrocks_be_exec_state_report_active_threads`

- Unit: Count
- Type: Instantaneous
- Description: The number of tasks being executed in the thread pool that reports the execution status of the Fragment instance.

## `starrocks_be_exec_state_report_queue_count`

- Unit: Count
- Type: Instantaneous
- Description: The number of tasks queued in the thread pool that reports the execution status of the Fragment instance, up to a maximum of 1000.

## `starrocks_be_exec_state_report_running_threads`

- Unit: Count
- Type: Instantaneous
- Description: The number of threads in the thread pool that reports the execution status of the Fragment instance, with a minimum of 1 and a maximum of 2.

## `starrocks_be_exec_state_report_threadpool_size`

- Unit: Count
- Type: Instantaneous
- Description: The maximum number of threads in the thread pool that reports the execution status of the Fragment instance, defaults to 2.

## `starrocks_be_files_scan_num_bytes_read`

- Unit: Bytes
- Description: Total bytes read from external storage. Labels: `file_format`, `scan_type`.

## `starrocks_be_files_scan_num_files_read`

- Unit: Count
- Description: Number of files read from external storage (CSV, Parquet, ORC, JSON, Avro). Labels: `file_format`, `scan_type`.

## `starrocks_be_files_scan_num_raw_rows_read`

- Unit: Count
- Description: Total raw rows read from external storage before format validation and predicate filtering. Labels: `file_format`, `scan_type`.

## `starrocks_be_files_scan_num_rows_return`

- Unit: Count
- Description: Number of rows returned after predicate filtering. Labels: `file_format`, `scan_type`.

## `starrocks_be_files_scan_num_valid_rows_read`

- Unit: Count
- Description: Number of valid rows read (excluding rows with invalid format). Labels: `file_format`, `scan_type`.

## `starrocks_be_flat_json_access_hit_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of flat JSON sub-column access hits observed during scan. Aggregated from the per-scan `flat_json_hits` and `merge_json_hits` statistics.

## `starrocks_be_flat_json_access_miss_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of flat JSON sub-column access misses observed during scan. Aggregated from the per-scan `dynamic_json_hits` statistics (paths not materialized as flat columns).

## `starrocks_be_flat_json_cast_duration_ns_total`

- Unit: Nanosecond
- Type: Cumulative
- Description: Total time spent casting flat JSON sub-column values during scan.

## `starrocks_be_flat_json_compaction_mixed_inputs_total`

- Unit: Count
- Type: Cumulative
- Description: Number of times a compaction read a JSON column whose input segments are partly Flat JSON and partly whole JSON with the Flat JSON layout of the flat segments, every sub-column typed JSON. See `enable_compaction_flat_json_mixed_inputs`.

## `starrocks_be_flat_json_compaction_plain_fallback_total`

- Unit: Count
- Type: Cumulative
- Description: Number of flat JSON compaction outputs written as whole JSON because the buffered input exceeded one eighth of `compaction_memory_limit_per_worker`, divided among the JSON columns written together, without one flat layout to write it with.

## `starrocks_be_flat_json_compaction_schema_change_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of times `HyperJsonTransformer` is re-initialized for compaction input with a different flat JSON schema than the previous input. A high rate indicates schema churn across segments being compacted.

## `starrocks_be_flat_json_compaction_streaming_total`

- Unit: Count
- Type: Cumulative
- Description: Number of flat JSON compactions, counted in `starrocks_be_flat_json_compaction_total`, that wrote their output as it arrived instead of buffering the whole output segment. It happens when the buffered input exceeds one eighth of `compaction_memory_limit_per_worker`, divided among the JSON columns written together, and all of it shares one flat layout.

## `starrocks_be_flat_json_compaction_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of compaction invocations that flatten JSON columns via `FlatJsonColumnCompactor`.

## `starrocks_be_flat_json_flatten_duration_ns_total`

- Unit: Nanosecond
- Type: Cumulative
- Description: Total time spent flattening JSON values during scan.

## `starrocks_be_flat_json_merge_duration_ns_total`

- Unit: Nanosecond
- Type: Cumulative
- Description: Total time spent merging flat JSON sub-columns back to full JSON during scan.

## `starrocks_be_flat_json_paths_discovered_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of JSON paths discovered by `JsonPathDeriver` during flat JSON segment writes.

## `starrocks_be_flat_json_paths_extracted_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of JSON paths materialized as sub-columns by `FlatJsonColumnWriter` (includes the synthetic null/remain columns).

## `starrocks_be_flat_json_segment_write_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of segment writes that invoke flat JSON column extraction.

## `starrocks_be_flat_json_write_rows_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of rows appended to `FlatJsonColumnWriter` (counted at `append()`, before actual flattening).

## `starrocks_be_lake_tablet_metadata_get_not_found_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Total number of remote storage read attempts for lake tablet metadata that return `NotFound`. A tablet's metadata lives either in its own metadata object or inside a bundled metadata file, never in both, and reads of either location are counted, including the bundle reads issued by vacuum. Each failed fallback read is counted separately. Cache misses and successful reads do not increment this metric. Reads of a source cluster's metadata during replication and of snapshot metadata during restore are not counted.

## `starrocks_be_mem_pool_mem_limit_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Memory limit for each memory pool, measured in bytes.

## `starrocks_be_mem_pool_mem_usage_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Currently used total memory by each memory pool, measured in bytes.

## `starrocks_be_mem_pool_mem_usage_ratio`

- Unit: -
- Type: Instantaneous
- Description: Ratio of the memory usage of the memory pool to the memory limit of the memory pool.

## `starrocks_be_mem_pool_workgroup_count`

- Unit: Count
- Type: Instantaneous
- Description: Number of resource groups assigned to each memory pool.

## `starrocks_be_pipe_connector_scan_expected_worker_threads`

- Unit: Count
- Type: Instantaneous
- Description: Number of worker threads the scan executors for external tables are currently supposed to run, summed over all resource groups. It follows configuration and resource group changes right away, so comparing it with `starrocks_be_pipe_connector_scan_worker_threads` tells whether the executors are fully staffed.

## `starrocks_be_pipe_connector_scan_worker_threads`

- Unit: Count
- Type: Instantaneous
- Description: Number of worker threads that are actually alive in the scan executors for external tables, summed over all resource groups. A value below `starrocks_be_pipe_connector_scan_expected_worker_threads` means workers were lost and not replaced, so fewer scan tasks are consumed than configured. Exceeding it is normal and transient, as workers leave a shrunken executor only once they wake up.

## `starrocks_be_pipe_prepare_pool_queue_len`

- Unit: Count
- Type: Instantaneous
- Description: Instantaneous value of pipeline prepare thread pool task queue length.

## `starrocks_be_pipe_scan_expected_worker_threads`

- Unit: Count
- Type: Instantaneous
- Description: Number of worker threads the scan executors for internal tables are currently supposed to run, summed over all resource groups. It follows configuration and resource group changes right away, so comparing it with `starrocks_be_pipe_scan_worker_threads` tells whether the executors are fully staffed.

## `starrocks_be_pipe_scan_worker_threads`

- Unit: Count
- Type: Instantaneous
- Description: Number of worker threads that are actually alive in the scan executors for internal tables, summed over all resource groups. A value below `starrocks_be_pipe_scan_expected_worker_threads` means workers were lost and not replaced, so fewer scan tasks are consumed than configured. Exceeding it is normal and transient, as workers leave a shrunken executor only once they wake up.

## `starrocks_be_priority_exec_state_report_active_threads`

- Unit: Count
- Type: Instantaneous
- Description: The number of tasks being executed in the thread pool that reports the final execution state of the Fragment instance.

## `starrocks_be_priority_exec_state_report_queue_count`

- Unit: Count
- Type: Instantaneous
- Description: The number of tasks queued in the thread pool that reports the final execution status of the Fragment instance, up to a maximum of 2147483647.

## `starrocks_be_priority_exec_state_report_running_threads`

- Unit: Count
- Type: Instantaneous
- Description: The number of threads in the thread pool that reports the final execution status of the Fragment instance, with a minimum of 1 and a maximum of 2.

## `starrocks_be_priority_exec_state_report_threadpool_size`

- Unit: Count
- Type: Instantaneous
- Description: The maximum number of threads in the thread pool that reports the final execution status of the Fragment instance, defaults to 2.

## `starrocks_be_resource_group_cpu_limit_ratio`

- Unit: -
- Type: Instantaneous
- Description: Instantaneous value of resource group cpu quota ratio.

## `starrocks_be_resource_group_cpu_use_ratio`

- Unit: -
- Type: Average
- Description: The ratio of CPU time used by the resource group to the CPU time of all resource groups.

## `starrocks_be_resource_group_mem_inuse_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Instantaneous value of resource group memory usage.

## `starrocks_be_resource_group_mem_limit_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Instantaneous value of resource group memory quota.

## `starrocks_be_segment_file_not_found_total`

- Unit: Count
- Description: Total number of times a segment file was not found (file missing) during segment open. A continuously increasing value may indicate data loss or storage inconsistency.

## `starrocks_be_staros_shard_info_fallback_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Total number of actual starmgr RPCs (`g_starlet->get_shard_info()`) that the BE's StarOSWorker had to issue because the requested shard info was not in the local cache (i.e. the FE had not pushed the shard to this BE before a query/compaction/lake operation referenced it). Only counted when the starlet readiness check passes and the RPC is actually dispatched; starlet-not-ready timeouts are not included. Should normally be near zero. A sustained or rising rate is a strong signal that FE-side task or node selection is scheduling work on a BE that does not yet have the shard, or that shard push propagation from FE is lagging. Recommended alert: high per-BE rate over a 5-minute window. On the nodes that coordinate loads into tables with `file_bundling` enabled, most of these RPCs are avoided by the tablet location handoff, counted in `lake_tablet_location_handoff_hits_total`; the share answered by the handoff is `hits / (hits + fallback)`. On any node, a repeated lookup of the same tablet within `lake_shard_info_cache_ttl_sec` is answered from the location kept after the first RPC instead, counted in `staros_shard_info_fallback_cache_hits_total`.

## `starrocks_be_staros_shard_info_fallback_failed_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Subset of `starrocks_be_staros_shard_info_fallback_total` where the starmgr RPC returned a non-OK status. Use the ratio `failed_total / fallback_total` to alert on transient starmgr errors separately from routine successful fallbacks.

## `starrocks_be_staros_shard_count`

- Unit: Count
- Type: Instantaneous
- Description: Shared-data only. Number of shards currently assigned to this BE's StarOSWorker (size of the worker's local shard table). Updated synchronously inside `StarOSWorker::add_shard` and `StarOSWorker::remove_shard` (push-on-mutation), so the value reflects the last shard table mutation rather than being recomputed at scrape time. The gauge is not reset on BE shutdown and will retain its last value until the next mutation. Use it to observe shard distribution balance across BEs and to detect drift from the FE-side placement.

## `starrocks_fe_alter_duration_ms`

- Unit: ms
- Type: Summary
- Labels: `execution_mode` (`fse`, `legacy_fse`, or `rewrite`), `is_leader`
- Description: Time in milliseconds to apply an ALTER TABLE change, per statement. Reported only by the Leader FE (`is_leader="true"`). Includes the 0.75/0.95/0.98/0.99/0.999 quantiles plus `_sum` and `_count`. The `execution_mode` label indicates how the change was applied:
  - `fse`: the current Fast Schema Evolution (FSE), applied immediately while the statement runs.
  - `legacy_fse`: the legacy FSE path, which runs in the background and is usually far slower. Occurs only in shared-data clusters with `cloud_native_fast_schema_evolution_v2` disabled (enabled by default, which uses `fse`).
  - `rewrite`: the change had to physically rewrite the table data, which also runs in the background.

## `starrocks_fe_alter_operation_total`

- Unit: Count
- Type: Cumulative
- Labels: `type` (`add_column`, `drop_column`, or `modify_column`), `is_leader`
- Description: Number of ALTER TABLE column operations, by type. A single statement can contain several operations — for example, `ADD COLUMN a, DROP COLUMN b` — and each is counted separately under its type. Renames, reorders, and comment-only changes are not counted. Reported only by the Leader FE (`is_leader="true"`).

## `starrocks_fe_backup_snapshot_clean_failed`

- Unit: Count
- Type: Cumulative
- Description: The total number of failed attempts to delete a backup snapshot from its repository, whether by automatic TTL cleanup or by DROP SNAPSHOT.

## `starrocks_fe_backup_snapshot_clean_success`

- Unit: Count
- Type: Cumulative
- Description: The total number of backup snapshots deleted from their repository, whether by automatic TTL cleanup or by DROP SNAPSHOT.

## `starrocks_fe_build_info`

- Unit: -
- Type: Instantaneous
- Labels: `version`, `commit_hash`
- Description: Build information for the FE node. The metric value is always `1`.

## `starrocks_fe_clone_task_copy_bytes`

- Unit: Bytes
- Type: Cumulative
- Description: The total file size copied by Clone tasks in the cluster, including both INTER_NODE and INTRA_NODE types.

## `starrocks_fe_clone_task_copy_duration_ms`

- Unit: ms
- Type: Cumulative
- Description: The total time for copy consumed by Clone tasks in the cluster, including both INTER_NODE and INTRA_NODE types.

## `starrocks_fe_clone_task_success`

- Unit: Count
- Type: Cumulative
- Description: The number of successfully executed Clone tasks in the cluster.

## `starrocks_fe_clone_task_total`

- Unit: Count
- Type: Cumulative
- Description: The total number of Clone tasks in the cluster.

## `starrocks_fe_last_finished_job_timestamp`

- Unit: ms
- Type: Instantaneous
- Description: Indicates the end time of the last query or loading under the specific warehouse. For a shared-nothing cluster, this item only monitors the default warehouse.

## `starrocks_fe_max_journal_replay_lag`

- Unit: Count
- Type: Instantaneous
- Description: The largest number of metadata journals that any alive Follower or Observer FE still has to replay to catch up with the Leader. Reported only by the Leader FE (`is_leader="true"`), which is the only node that knows both its own journal write position and, through heartbeats, every other node's replayed journal ID. FE nodes that are not alive are excluded, because the journal ID they last reported is frozen at their final successful heartbeat; use the `Alive` column of `SHOW FRONTENDS` to detect those instead. It returns `0` when every other node has caught up, when no other FE node is alive, and on a single-FE cluster. A high or continuously growing value means metadata replay on at least one node is falling behind, which causes that node to serve stale metadata and, once `meta_delay_toleration_second` is exceeded, to forward its queries to the Leader.

## `starrocks_fe_memory_usage`

- Unit: Bytes
- Type: Instantaneous (Gauge)
- Labels: `module`, `className`
- Description: The latest memory usage estimate for each tracked class in an FE module. When you query `sys.fe_memory_usage` or access `/api/memory_usage` locally on the FE, the FE computes an estimate on demand or reuses a cached result.
  - This metric is absent until the first estimate is available. Scraping `/metrics` does not trigger a new estimate.
  - [`starrocks_fe_object_count`](./i-p.md#object_count) can change while the memory estimate stays the same. The two values can come from different sampling times.

## `starrocks_fe_meta_log_count`

- Unit: Count
- Type: Instantaneous
- Description: The number of Edit Logs without a checkpoint. A value within `100000` is considered reasonable..

## `starrocks_fe_publish_version_daemon_loop_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of `publish-version-daemon` loop runs on this FE node.

The following metrics are `summary`-type metrics that provide latency distributions for different phases of a transaction. These metrics are reported exclusively by the Leader FE node.

Each metric includes the following outputs:
- **Quantiles**: Latency values at different percentile boundaries. These are exposed via the `quantile` label, which can have values of `0.75`, `0.95`, `0.98`, `0.99`, and `0.999`.
- **`<metric_name>_sum`**: The total cumulative time spent in this phase, for example, `starrocks_fe_txn_total_latency_ms_sum`.
- **`<metric_name>_count`**: The total number of transactions recorded for this phase, for example, `starrocks_fe_txn_total_latency_ms_count`.

All transaction metrics share the following labels:
- `type`: Categorizes transactions by their load job source type (for example, `all`, `stream_load`, `routine_load`). This allows for monitoring both overall transaction performance and the performance of specific load types. The reported groups can be configured via the FE parameter [`txn_latency_metric_report_groups`](../../../configuration/FE_parameters/FE_parameters.md#txn_latency_metric_report_groups).
- `is_leader`: Indicates whether the reporting FE node is the Leader. Only the Leader FE (`is_leader="true"`) reports actual metric values. Followers will have `is_leader="false"` and report no data.

## `starrocks_fe_query_resource_group`

- Unit: Count
- Type: Cumulative
- Description: Indicates the total number of queries executed under the specific resource group.

## `starrocks_fe_query_resource_group`

- Unit: Count
- Type: Cumulative
- Description: The number of queries for each resource group.

## `starrocks_fe_query_resource_group_err`

- Unit: Count
- Type: Cumulative
- Description: Indicates the number of failed queries under the specific resource group.

## `starrocks_fe_query_resource_group_err`

- Unit: Count
- Type: Cumulative
- Description: The number of incorrect queries for each resource group.

## `starrocks_fe_query_resource_group_latency`

- Unit: ms
- Type: Cumulative
- Description: Indicates the latency statistics for queries under the specific resource group.

## `starrocks_fe_query_resource_group_latency`

- Unit: Seconds
- Type: Average
- Description: the query latency percentile for each resource group.

## `starrocks_fe_routine_load_error_rows`

- Unit: Count
- Description: The total number of error rows encountered during data loading by all Routine Load jobs.

## `starrocks_fe_routine_load_jobs`

- Unit: Count
- Description: The total number of Routine Load jobs in different states. For example:

  ```plaintext
  starrocks_fe_routine_load_jobs{state="NEED_SCHEDULE"} 0
  starrocks_fe_routine_load_jobs{state="RUNNING"} 1
  starrocks_fe_routine_load_jobs{state="PAUSED"} 0
  starrocks_fe_routine_load_jobs{state="STOPPED"} 0
  starrocks_fe_routine_load_jobs{state="CANCELLED"} 1
  starrocks_fe_routine_load_jobs{state="UNSTABLE"} 0
  ```

## `starrocks_fe_routine_load_max_lag_of_partition`

- Unit: -
- Description: The maximum Kafka partition offset lag for each Routine Load job. It is collected only when the FE configuration `enable_routine_load_lag_metrics` is set to `true` and the offset lag is greater than or equal to the FE configuration `min_routine_load_lag_for_metrics`. By default, `enable_routine_load_lag_metrics` is `false`, and `min_routine_load_lag_for_metrics` is `10000`.

## `starrocks_fe_routine_load_max_lag_time_of_partition`

- Unit: Seconds
- Description: The maximum Kafka partition offset timestamp lag for each Routine Load job. It is collected only when the FE configuration `enable_routine_load_lag_time_metrics` is set to `true`. By default, `enable_routine_load_lag_time_metrics` is `false`.

## `starrocks_fe_routine_load_paused`

- Unit: Count
- Description: The total number of times Routine Load jobs are paused.

## `starrocks_fe_routine_load_receive_bytes`

- Unit: Byte
- Description: The total amount of data loaded by all Routine Load jobs.

## `starrocks_fe_routine_load_rows`

- Unit: Count
- Description: The total number of rows loaded by all Routine Load jobs.

## `starrocks_fe_safe_mode`

- Unit: -
- Type: Instantaneous
- Description: Indicates whether Safe Mode is enabled. Valid values: `0` (disabled) and `1` (enabled). When Safe Mode is enabled, the cluster no longer accepts any loading requests.

## `starrocks_fe_scheduled_pending_tablet_num`

- Unit: Count
- Type: Instantaneous
- Description: The number of Clone tasks in Pending state FE scheduled, including both BALANCE and REPAIR types.

## `starrocks_fe_scheduled_running_tablet_num`

- Unit: Count
- Type: Instantaneous
- Description: The number of Clone tasks in Running state FE scheduled, including both BALANCE and REPAIR types.

## `starrocks_fe_slow_lock_held_time_ms`

- Unit: ms
- Type: Summary
- Description: Histogram tracking the lock held time (in milliseconds) when slow locks are detected. This metric is updated when lock wait time exceeds the `slow_lock_threshold_ms` configuration parameter. It tracks the maximum lock held time among all lock owners when a slow lock event is detected. Each metric includes quantile values (0.75, 0.95, 0.98, 0.99, 0.999), `_sum`, and `_count` outputs. Note: This metric may not accurately reflect the exact lock held time under high contention, because the metric is updated once the wait time exceeds the threshold, but the held time may continue to increase until the owner completes its operation and releases the lock. However, this metric can still be updated even when deadlock occurs.

## `starrocks_fe_slow_lock_wait_time_ms`

- Unit: ms
- Type: Summary
- Description: Histogram tracking the lock wait time (in milliseconds) when slow locks are detected. This metric is updated when lock wait time exceeds the `slow_lock_threshold_ms` configuration parameter. It accurately tracks how long threads wait to acquire locks during lock contention scenarios. Each metric includes quantile values (0.75, 0.95, 0.98, 0.99, 0.999), `_sum`, and `_count` outputs. This metric provides precise wait time measurements. Note: This metric cannot be updated when deadlock occurs, hence it cannot be used to detect deadlock situations.

## `starrocks_fe_sql_block_hit_count`

- Unit: Count
- Description: The number of times blacklisted SQL has been intercepted.

## `starrocks_fe_sync_stats_load_budget_exhausted_total`

- Unit: Count
- Type: Cumulative
- Labels: None
- Description: Total number of scoped synchronous statistics waits that could not continue because the per-query stats wait budget was exhausted, or because a scoped wait reached its remaining budget timeout. Per-call waits that run without a per-query budget scope are not counted.

## `starrocks_fe_starmgr_meta_sync_registered_shard_kept_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. The number of unused-looking shards that the StarMgr metadata sync kept because their tablets are still registered in FE. When a shard group contains such a shard, none of its shards is deleted in that sync. Only the shards with registered tablets are counted, and a shard is counted again in every sync that keeps it. The expected value is `0`. If it keeps increasing, check the FE log for `Skip deleting`.

## `starrocks_fe_statistics_cache_entries`

- Unit: Count
- Type: Gauge
- Labels: `cache` — the statistics cache: `table_stats`, `column_stats`, `partition_stats`, `connector_table_stats`, `histogram_stats`, `connector_histogram_stats`, or `multi_column_stats`.
- Description: Approximate number of entries currently held in the given statistics cache (backed by Caffeine). The maximum per cache is controlled by the FE config `statistic_cache_columns`. Only registered and exposed when the FE config `enable_statistic_cache_metrics` is set to `true`.

## `starrocks_fe_statistics_cache_eviction_count`

- Unit: Count
- Type: Cumulative
- Labels: `cache` — see `starrocks_fe_statistics_cache_entries` for the possible values.
- Description: Cumulative number of entries evicted from the given statistics cache (due to size or expiration). A consistently rising value relative to the cache size suggests raising `statistic_cache_columns`. Only registered and exposed when the FE config `enable_statistic_cache_metrics` is set to `true`.

## `starrocks_fe_statistics_cache_hit_count`

- Unit: Count
- Type: Cumulative
- Labels: `cache` — see `starrocks_fe_statistics_cache_entries` for the possible values.
- Description: Cumulative number of statistics cache lookups that were served from the cache. Together with `starrocks_fe_statistics_cache_miss_count` this yields the cache hit ratio. Only registered and exposed when the FE config `enable_statistic_cache_metrics` is set to `true`.

## `starrocks_fe_statistics_cache_load_failure_count`

- Unit: Count
- Type: Cumulative
- Labels: `cache` — see `starrocks_fe_statistics_cache_entries` for the possible values.
- Description: Cumulative number of statistics cache loads that failed because the Caffeine loader completed exceptionally. Missing statistics rows are cached as empty results and count as successful loads, not failures. A non-zero, growing value points to errors reading from the statistics tables. Only registered and exposed when the FE config `enable_statistic_cache_metrics` is set to `true`.

## `starrocks_fe_statistics_cache_load_success_count`

- Unit: Count
- Type: Cumulative
- Labels: `cache` — see `starrocks_fe_statistics_cache_entries` for the possible values.
- Description: Cumulative number of statistics cache loads that completed successfully. Only registered and exposed when the FE config `enable_statistic_cache_metrics` is set to `true`.

## `starrocks_fe_statistics_cache_miss_count`

- Unit: Count
- Type: Cumulative
- Labels: `cache` — see `starrocks_fe_statistics_cache_entries` for the possible values.
- Description: Cumulative number of statistics cache lookups that were not found in the cache and triggered a load. Only registered and exposed when the FE config `enable_statistic_cache_metrics` is set to `true`.

## `starrocks_fe_tablet_pre_split_eligibility_skipped`

- Unit: Count
- Type: Cumulative
- Labels: `reason`, the skip reason. The values are listed in the tables below. A sampled column is a partition column or a sort-key column of the target table.
- Description: Total Sample-Based Tablet Pre-Split attempts skipped for a reason other than a sampler failure, broken down by the specific reason. Most reasons are recorded before any sampler runs; the per-partition reasons and `input_too_small` can also be recorded after sampling. Operators can use this counter to attribute "pre-split not running" to a single eligibility branch at a glance. In the multi-partition path the same counter also records per-partition skip reasons emitted by the grouper and the per-partition re-resolve. Derived-tier skips land here as well rather than under `tablet_pre_split_sampler_failed`, because the derived tier reads nothing at all and therefore never runs a sampler — `derivation_failed` included. A Broker Load source that the sampler finds it cannot read is also counted here, as `unsupported_load_source`, even though the sampler has already started.

Values recorded for any load:

| `reason` | Recorded when |
| --- | --- |
| `disabled_by_config` | The `enable_tablet_pre_split_for_*` FE parameter for this load type is off. |
| `disabled_by_session` | The session sets `enable_tablet_pre_split` to `false`. |
| `not_range_distribution` | The target table does not use range distribution. |
| `table_not_normal` | The target table is not in the NORMAL state, for example during an ALTER. |
| `unsupported_sort_key` | A visible index has no sort key, or a sort-key column is not of a scalar type. |
| `has_materialized_view_or_rollup` | A visible rollup or synchronous materialized view cannot be split with the base index: it does not have exactly one tablet, or its sort key is empty or has a non-scalar column. |
| `metadata_not_resolved` | The partition or its base index cannot be found, usually because an ALTER ran during the load. |
| `multiple_base_index_tablets` | The partition's base index already has more than one tablet, which is common when a partition is loaded again. |
| `partition_not_empty` | The partition already holds data. |
| `source_missing_sampled_column` | A sampled column has no source column or literal in the load, for example because the `FILES()` file lacks it, the INSERT column list omits it, or a Broker Load does not load a NOT NULL column that has no default value. |
| `unsupported_sampled_projection` | A sampled column comes from an expression the sampler cannot reproduce, such as `from_unixtime(ts)` or NULL, from a `FILES()` column that type push-down reads at another column's type, or from a source column whose name contains a backtick. For a Broker Load, also recorded when a `SET` expression computes or reads a sampled column, when one `data_desc` loads a sampled column and another fills it with its default value, or when the load does not load a sampled column and either the load is a partial update or the column is an auto-increment column, has an expression such as `now()` as its default value, or is a nullable partition column without a default value. |
| `unsupported_generated_column` | A sampled column is a generated column the sampler cannot compute. The FE log names the column and the reason. |
| `unsupported_source_shape` | INSERT pre-split is enabled (the session variable `enable_tablet_pre_split` is on, and so is at least one of the FE parameters `enable_tablet_pre_split_for_insert_from_files` and `enable_tablet_pre_split_for_insert_from_table`) and the target table qualifies, but the sampler cannot read the INSERT's query. For a plain INSERT into an unpartitioned or manually range-partitioned table, at least one partition the statement can write must also be empty with a single tablet; for an INSERT OVERWRITE of an unpartitioned table, its temporary partition must be. Otherwise the statement is counted under that partition reason instead, such as `partition_not_empty`. Statements that pre-split would not consider at all are not counted: INSERTs into a table with manually created list partitions or manually created range partitions on an expression, plain INSERTs that name a partition of an unpartitioned table, and INSERTs whose target column list omits a non-generated sort-key column. The sampler reads only a single plain SELECT straight from `FILES()` or one table; queries with UNION, JOIN, a CTE, a subquery in FROM, DISTINCT, GROUP BY, HAVING, ORDER BY, or LIMIT, or wrapped in parentheses, for example, are counted here. The INSERT OVERWRITE that a materialized view refresh runs is counted under the same rule, except for incremental materialized views. Not counted: `INSERT ... VALUES`, a SELECT without FROM, and subqueries or set operations (such as UNION ALL) built only from these. A query that reads a CTE in FROM is counted even when the CTE holds only such rows. |
| `unsupported_load_filter` | The Broker Load `WHERE` clause cannot be evaluated in the sample the way the load evaluates it, for example because it reads a column computed by `SET` or filled with its default, reads a column that a `SET` expression also reads, contains a DATE, DATETIME or binary literal such as `DATE '2026-01-01'`, contains a `CAST` to a type that the sample would read back as another type, such as DECIMALV2, contains an `IN` list whose number of values reaches `large_in_predicate_threshold` while `enable_large_in_predicate` is on, either in the session that submitted the load or in the internal sampling query (which uses the global value unless a warehouse or the `root` user sets another), is not a BOOLEAN expression in one of the `data_desc` clauses, or depends on the current time or on session settings, for example through `current_date()`, a conversion of a TIME value to a date, `upper()`, a comparison of a string with a number using `=`, `!=` or `IN`, a comparison of a string with a DECIMAL or floating-point value, arithmetic on DECIMAL values, or a STRUCT value. |
| `unsupported_load_source` | The sampler cannot read the Broker Load source the way the load does. Recorded before sampling starts: one `data_desc` loads into the whole table while another names some of its partitions. Recorded when the `data_tier` prepares a sampling query: the load reads its files through a broker; a `data_desc` gives no `FORMAT AS`; the format is not Parquet, ORC or CSV; a file's extension makes the load read it in a format other than the declared one; the `data_desc` clauses disagree on the format, `COLUMNS FROM PATH` or CSV options, or spell a Parquet or ORC column that the sample reads with different letter case; a `COLUMNS FROM PATH` column name contains a comma or starts or ends with a space; a file path is one that `FILES()` would not read as written, for example because it contains a comma, `*` or `?`; a property under `WITH BROKER` has the name, in any letter case, of an option that `FILES()` reads to choose its files, rows or columns, such as `path`, `format` or `list_files_only`, or two of those properties have names that differ only in letter case; a sort key column, or a column that a generated sort key column reads, is taken from the file path while only part of the files is sampled, and is not a partition column of a list-partitioned table whose partitions each list a single value; every sort key and partition column that one sampling query reads comes from the file path or a default value (a column that only the `WHERE` clause reads does not count); a column that the load reads from the files has a name containing a backtick; or a column that the sample reads has a type, such as DECIMALV2, that is read back as another type from its SQL spelling. The `data_tier` is used only when the `meta_tier` cannot sample the load from Parquet or ORC row-group statistics, for example because of a `WHERE` clause, a broker, or a key column taken from the file path or filled with its default; a load that the `meta_tier` samples records none of these reasons. |
| `input_too_small` | The estimated input is below the threshold: twice the smaller of `tablet_reshard_min_split_size` and the target tablet size pre-split uses (see `tablet_pre_split_target_size`). Pre-splitting is skipped and the load continues. The whole load's estimate is checked first, before sampling. For an unpartitioned table, the base index's estimate is checked again after the data tier samples it. For a partitioned table, each target partition's estimate is checked, also when the statement names its partitions, and only the partitions below the threshold skip pre-splitting. An estimate of 0 means the size is unknown and never counts as below the threshold. When `INSERT INTO ... SELECT` reads an internal table whose size statistics do not yet reflect its latest load, the threshold is not applied. A materialized view refresh that derives its split points is not checked. |

Values recorded per partition, when a load writes several partitions:

| `reason` | Recorded when |
| --- | --- |
| `unsupported_partition_column_type` | A partition column has a type that cannot be sampled, such as STRUCT or ARRAY. |
| `invalid_partition_value` | A sampled partition value cannot form a valid partition, such as NULL in a NOT NULL column or a date that cannot be parsed. |
| `grouper_empty` | Every sampled row was dropped while grouping rows by partition. |
| `no_matching_partition` | On a manually range-partitioned table, a sampled value falls outside every range the load can write. The value is dropped, and no partition is created for it. |
| `stale_catalog_state` | A partition disappeared between sampling and pre-split, for example through a concurrent DROP or REPLACE. |
| `partition_not_eligible_post_create` | After it was created, the partition no longer qualifies, usually because it holds data or has more than one tablet. |

Values recorded by the derived tier, which refreshes a range-distributed incremental materialized view and derives its split points instead of sampling them:

| `reason` | Recorded when |
| --- | --- |
| `materialized_view_target` | The view is incremental and the derived tier cannot key it: it has more than one visible index, its sort key is not the hidden row-id column alone, or its row id is encoded from the key values in order rather than as a fingerprint. Also recorded when a load into a materialized view is not that view's own refresh. |
| `row_id_span_too_small` | The estimated output is too small to split the row-id range evenly, or too small to fill two tablets of `tablet_reshard_min_split_size` in each partition the refresh overwrites. Also recorded for a refresh that overwrites several partitions when the estimate calls for no more tablets than there are partitions. |
| `estimate_unavailable` | No output-size estimate is available, so the tablet count cannot be chosen. An INSERT from an external-catalog table without table statistics also records it. |
| `multiple_temporary_partitions` | The refresh writes more than one replacement partition of a view whose row ids are generated by the storage engine. Each partition's ids fall in a narrow part of the id range, so most tablets would stay empty. Enabling the feature does not change this. |
| `derivation_failed` | Deriving the split points failed, or the derived split points are invalid. |
| `stale_catalog_state` | The materialized view's visible indexes changed between deriving the split points and building the job. |
| `submit_failed` | The derived split points could not be turned into an accepted reshard job. |

## `starrocks_fe_tablet_pre_split_sampler_invocations`

- Unit: Count
- Type: Cumulative
- Description: Total sampler invocations driven by Sample-Based Tablet Pre-Split. Incremented once per eligible invocation when the production sampler pipeline starts a sample.

## `starrocks_fe_tablet_pre_split_sampler_failed`

- Unit: Count
- Type: Cumulative
- Labels: `reason` — the post-eligibility failure category (lower-cased SkipReason), one of `sample_failed` (sampler executor threw), `timeout_pre_submit` (sample + plan + build phase exceeded `tablet_pre_split_pre_submit_timeout_seconds`), `submit_failed` (`TabletReshardJobMgr` rejected admission — the sampling tiers only; the derived tier reports the same rejection under `tablet_pre_split_eligibility_skipped`, since no sampler ran), `pre_create_failed` (multi-partition path: `LocalMetastore.addPartitions` threw while pre-creating a target partition — that one partition is dropped from the combined submit and falls back to BE runtime auto-create; sibling partitions in the same load continue).
- Description: Total times the sampler attempted but did not produce an admitted reshard job, broken down by reason. Distinct from `tablet_pre_split_eligibility_skipped` (skips for a reason other than a sampler failure, recorded before or after sampling, or by the derived tier) and from `tablet_pre_split_tier_used` (which records the tier that succeeded). Meta-tier → data-tier fallback alone is not a failure; it is tracked via `tablet_pre_split_tier_used{tier=data_tier}`.

## `starrocks_fe_tablet_pre_split_tier_used`

- Unit: Count
- Type: Cumulative
- Labels: `tier` — `meta_tier` (boundaries computed from Parquet/ORC row-group statistics; no row data read), `data_tier` (boundaries computed from actual row samples collected via a FILES sub-query — covers both direct data-tier invocations and meta-tier → data-tier fallbacks), or `derived_tier` (boundaries computed from what is known about the sort key's own value domain — no file statistics and no row sample, so nothing is read at all; used when the sort key is a hidden row-id column whose value distribution follows from how the id is produced rather than from the data).
- Description: Total Sample-Based Tablet Pre-Split invocations by which tier produced the boundaries.

## `starrocks_fe_tablet_pre_split_boundaries_planned`

- Unit: Count
- Type: Histogram
- Description: Number of boundary tuples produced by the planner per invocation. Equals `effectiveTabletCount - 1` (a K-tablet split needs K-1 cut points).

## `starrocks_fe_tablet_pre_split_partitions_total`

- Unit: Count
- Type: Cumulative
- Description: Multi-partition (P2-a) counter. Total predicted target partitions counted by the Sample-Based Tablet Pre-Split coordinator — one increment per `PartitionSamples` entry that survived the grouper. Combined with `tablet_pre_split_partitions_capped` and the `tablet_pre_split_pre_create{result=...}` family this tells operators how many partitions each multi-partition invocation actually acts on. Stays at zero for the single-partition path.

## `starrocks_fe_tablet_pre_split_partitions_capped`

- Unit: Count
- Type: Cumulative
- Description: Multi-partition counter. Number of partitions left without pre-split because the per-load count exceeded `tablet_pre_split_max_partitions_per_load`. On a sampled load, the grouper keeps the heaviest predicted partitions (by input bytes when the data tier sampled a subset of files whose partition values come from the file paths, otherwise by sample count) and drops the lightest; dropped partitions fall back to BE runtime auto-create with no pre-split. On a refresh of an incremental materialized view whose row ids are fingerprints computed by the refresh query, it counts the eligible partitions past the cap in name order; they are already created and keep their single tablet. Sustained non-zero values mean the cap is biting — consider raising `tablet_pre_split_max_partitions_per_load` or reducing partition cardinality on the load.

## `starrocks_fe_tablet_pre_split_pre_create`

- Unit: Count
- Type: Cumulative
- Labels: `result` — `succeeded` (`LocalMetastore.addPartitions` returned normally — the partition was created or silently deduped), `failed` (`addPartitions` threw, e.g. concurrent ALTER or journal failure; the affected partition falls back to BE runtime auto-create and is also recorded under `tablet_pre_split_sampler_failed{reason=pre_create_failed}`), `already_exists` (the partition was found in the catalog at pre-create time — concurrent loader race; the coordinator reuses the existing partition).
- Description: Multi-partition (P2-a) counter. Number of partition pre-create attempts the coordinator issued via `LocalMetastore.addPartitions`, broken down by outcome. Total attempts = sum of all three labels. Stays at zero for the single-partition path.

## `starrocks_fe_tablet_pre_split_pre_submit_wait_ms`

- Unit: ms
- Type: Histogram
- Description: Wall-clock time spent in the pre-submit phase of Sample-Based Tablet Pre-Split (sample + plan + build reshard job). Capped by `tablet_pre_split_pre_submit_timeout_seconds`.

## `starrocks_fe_tablet_pre_split_post_submit_wait_ms`

- Unit: ms
- Type: Histogram
- Description: Wall-clock time the coordinator spent waiting on the admitted Sample-Based Tablet Pre-Split reshard job, whatever the outcome of the wait. Broker Load and an `INSERT OVERWRITE` that runs as a dynamic overwrite wait only until the job's new tablet layout is installed; other loads wait for `FINISHED`. Fires on all production load kinds — INSERT-from-FILES and INSERT-from-table (both via `InsertPreSplitHook`, called from `StmtExecutor` before `StatementPlanner.plan` opens the load txn), Broker Load (via `BrokerLoadPreSplitHook`, called from `BrokerLoadJob.createLoadingTask` before `beginTxn` opens `T_load`), and the refresh of a range-distributed incremental materialized view (via `InsertPreSplitHook` on the overwrite's replacement partition), all sync-awaiting through the shared `PreSplitFlow` — and on the optional `runPreSplit` synchronous-await wrapper used by tests. When the wait succeeds, the trigger load itself plans against the post-split layout.

## `starrocks_fe_tablet_pre_split_post_submit_hard_cap`

- Unit: Count
- Type: Cumulative
- Description: Total Sample-Based Tablet Pre-Split post-submit hard-cap events. Incremented when the admitted reshard job did not reach what the load waits for (`FINISHED`, or the new tablet layout for Broker Load and an `INSERT OVERWRITE` that runs as a dynamic overwrite) within `tablet_pre_split_post_submit_wait_seconds`. Fires on every production load kind on timeout — INSERT-from-FILES, INSERT-from-table, Broker Load, and the refresh of a range-distributed incremental materialized view (all sync-await through the shared `PreSplitFlow`) — as well as the `runPreSplit` synchronous-await wrapper. The load then proceeds without abort against the currently visible tablet layout (still the original layout if the daemon hasn't transitioned, or partially / fully post-split if the daemon raced past the wait); `tablet_pre_split_load_abort` is NOT incremented because the load itself is not aborted.

  When this wait times out, the load uses the currently visible tablet layout, which may reduce write parallelism. Once the replacement data is visible, `INSERT OVERWRITE` and incremental materialized view refreshes can replace partitions while the reshard job continues.

## `starrocks_fe_tablet_pre_split_load_abort`

- Unit: Count
- Type: Cumulative
- Description: Total load transactions aborted because Sample-Based Tablet Pre-Split could not confirm the admitted reshard job reached `FINISHED` in time. Sibling counter of `tablet_pre_split_post_submit_hard_cap`. Production load paths proceed without abort against the currently visible layout on post-submit timeout rather than abort, so this counter stays at zero in production today; it only fires when a caller uses the strict `runPreSplit` wrapper (tests, or a future caller that opts into abort-on-timeout).

## `starrocks_fe_tablet_reshard_job_total`

- Unit: Count
- Type: Cumulative
- Labels: `type` (`split` or `merge`)
- Description: Total tablet reshard jobs admitted by `TabletReshardJobMgr`, counted once the job has been queued and journaled. Covers both automatic reshard (tablet split and merge) and jobs submitted by Sample-Based Tablet Pre-Split. Per-state job counts are also exposed through the generic `job` gauge with the labels `job="tablet_reshard"`, `type`, and `state`. Only the Leader FE increments this counter; it stays at zero on followers and restarts from zero after an FE restart or a leader change.

## `starrocks_fe_tablet_reshard_job_finished`

- Unit: Count
- Type: Cumulative
- Labels: `type` (`split` or `merge`)
- Description: Total tablet reshard jobs that reached `FINISHED`. Compare with `tablet_reshard_job_total` to see how many admitted jobs have completed. Only the Leader FE increments this counter.

## `starrocks_fe_tablet_reshard_job_aborted`

- Unit: Count
- Type: Cumulative
- Labels: `type` (`split` or `merge`)
- Description: Total tablet reshard jobs that ended in `ABORTED`. A job can only abort before its transaction commits; once committed there is no rollback path, so a failure after that point is retried instead of aborted and is never counted here. Use `tablet_reshard_publish_failed` to detect that case. Only the Leader FE increments this counter.

## `starrocks_fe_tablet_reshard_publish_failed`

- Unit: Count
- Type: Cumulative
- Description: Total reshard publish attempts that failed and will be retried, one increment per attempt. Because a reshard transaction is already committed by publish time, a failed publish is retried with exponential backoff (1s, doubling, capped at 30s) until it succeeds: the job stays `RUNNING` and never aborts, so `tablet_reshard_job_aborted` stays flat while the job is stuck. This counter is therefore the metric to alert on. At the 30s cap a permanently failing partition keeps it moving about twice a minute, so `increase(starrocks_fe_tablet_reshard_publish_failed[5m]) > 0` catches a stuck job within roughly a minute of the first failure. The reason for each failure is reported in the `ERROR_MESSAGE` column of `information_schema.tablet_reshard_jobs` and in `fe.warn.log`. Only the Leader FE increments this counter.

## `starrocks_fe_tablet_reshard_parallel_tablets`

- Unit: Count
- Type: Instantaneous
- Description: Number of tablets currently being resharded across all unfinished reshard jobs, that is, the live reshard parallelism. Non-Leader FE nodes report `0`.

## `starrocks_fe_tablet_max_compaction_score`

- Unit: Count
- Type: Instantaneous
- Description: Indicates the highest Compaction Score on each BE node, that is, the larger of `tablet_base_max_compaction_score` and `tablet_cumulative_max_compaction_score`. The compaction score of Primary Key tables (`tablet_update_max_compaction_score`) is not included.

## `starrocks_fe_tablet_num`

- Unit: Count
- Type: Instantaneous
- Description: Indicates the number of tablets on each BE node.

## `starrocks_fe_txn_max_committed_pending_publish_ms`

- Unit: ms
- Type: Instantaneous
- Description: The longest time, in milliseconds, that a transaction is currently sitting in the `COMMITTED` status pending publish to `VISIBLE`, that is, the age of the oldest committed-but-not-yet-published transaction. Unlike `starrocks_fe_txn_publish_*` metrics, which are summaries recorded after a transaction finishes, this is a live gauge of the worst-case in-flight wait. The value is reported per database via the `db` label and only by the Leader FE node (`is_leader="true"`). It returns `0` when no committed transaction is pending publish. A high or continuously growing value indicates that version publishing is stuck or lagging behind commits.

## `starrocks_fe_txn_publish_ack_latency_ms`

- Unit: ms
- Type: Summary
- Description: The final acknowledgment latency, from `ready-to-finish` time to the final `finish` time when the transaction is marked as `VISIBLE`. This metric includes final acknowledgment steps after the transaction is ready to finish.

## `starrocks_fe_txn_publish_can_finish_latency_ms`

- Unit: ms
- Type: Summary
- Description: The latency from `publish` task completion to the moment `canTxnFinish()` first returns true, measured from `publish version finish` time to `ready-to-finish` time.

## `starrocks_fe_txn_publish_execute_latency_ms`

- Unit: ms
- Type: Summary
- Description: The active execution time of the `publish` task, from when the task is picked up to when it finishes. This metric represents the actual time being spent to make the transaction's changes visible.

## `starrocks_fe_txn_publish_latency_ms`

- Unit: ms
- Type: Summary
- Description: The latency of the `publish` phase, from `commit` time to `finish` time. This is the duration it takes for a committed transaction to become visible to queries. It is the sum of the `schedule`, `execute`, `can_finish`, and `ack` sub-phases.

## `starrocks_fe_txn_publish_schedule_latency_ms`

- Unit: ms
- Type: Summary
- Description: The time a transaction spends waiting to be published after it has been committed, measured from `commit` time to when the publish task is picked up. This metric reflects scheduling delays or queueing time in the `publish` pipeline.

## `starrocks_fe_txn_total_latency_ms`

- Unit: ms
- Type: Summary
- Description: The total latency for a transaction to complete, measured from the `prepare` time to the `finish` time. This metric represents the full end-to-end duration of a transaction.

## `starrocks_fe_txn_write_latency_ms`

- Unit: ms
- Type: Summary
- Description: The latency of the `write` phase of a transaction, from `prepare` time to `commit` time. This metric isolates the performance of the data writing and preparation stage before the transaction is ready to be published.

## `starrocks_fe_unfinished_backup_job`

- Unit: Count
- Type: Instantaneous
- Description: Indicates the number of running BACKUP tasks under the specific warehouse. For a shared-nothing cluster, this item only monitors the default warehouse. For a shared-data cluster, this value is always `0`.

## `starrocks_fe_unfinished_query`

- Unit: Count
- Type: Instantaneous
- Description: Indicates the number of queries currently running under the specific warehouse. For a shared-nothing cluster, this item only monitors the default warehouse.

## `starrocks_fe_unfinished_restore_job`

- Unit: Count
- Type: Instantaneous
- Description: Indicates the number of running RESTORE tasks under the specific warehouse. For a shared-nothing cluster, this item only monitors the default warehouse. For a shared-data cluster, this value is always `0`.

## `storage_page_cache_mem_bytes`

- Unit: Bytes
- Description: Memory used by storage page cache.

## `spm_baseline_count`

- Unit: Count
- Type: Instantaneous
- Description: Current number of global SQL Plan Management (SPM) baselines on the FE leader.

## `spm_capture_candidate_total`

- Unit: Count
- Type: Cumulative
- Labels: `result` (`captured`, `skipped_duplicate`, `skipped_table_count`, `skipped_table_missing`, `skipped_db_missing`, `skipped_pattern_mismatch`, or `failed`)
- Description: Total number of SPM auto-capture candidate processing results. Each series records how query-history candidates are classified during auto-capture.

## `spm_rewrite_total`

- Unit: Count
- Type: Cumulative
- Labels: `result` (`hit`, `miss`, or `error`)
- Description: Total number of SPM rewrite attempts by result. `hit` means a baseline is matched and applied successfully. `miss` means rewrite is attempted but no enabled baseline matches. `error` means rewrite falls back because an exception occurs during the SPM rewrite flow.

## `stream_load`

- Unit: -
- Description: Total loaded rows and received bytes.

## `stream_load_pipe_count`

- Unit: Count
- Description: Number of currently running Stream Load tasks.

## `streaming_load_bytes`

- Unit: Bytes
- Description: Total bytes loaded by Stream Load.

## `streaming_load_current_processing`

- Unit: Count
- Description: Number of currently running Stream Load tasks.

## `streaming_load_duration_ms`

- Unit: ms
- Description: Total time spent on Stream Load.

## `streaming_load_requests_total`

- Unit: Count
- Description: Total number of Stream Load requests.

##### SPLIT
