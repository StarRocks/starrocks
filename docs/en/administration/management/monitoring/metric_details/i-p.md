---
displayed_sidebar: docs
hide_table_of_contents: true
description: "Alphabetical i - p"
products: [oss, enterprise, cloud, anywhere]
---


# Metrics i through p

:::note

Metrics for materialized views and shared-data clusters are detailed in the corresponding sections:

- [Metrics for asynchronous materialized view metrics](../metrics-materialized_view.md)
- [Metrics for Shared-data Dashboard metrics, and Starlet Dashboard metrics](../metrics-shared-data.md)

For more information on how to build a monitoring service for your StarRocks cluster, see [Monitor and Alert](../prometheus_grafana.md).

:::

## `iceberg_delete_bytes`

- Unit: Bytes
- Type: Cumulative
- Labels: `delete_type` (`position` or `metadata`)
- Description: Total deleted bytes from Iceberg `DELETE` tasks. For `metadata` delete, this represents the size of deleted data files. For `position` delete, this represents the size of position delete files created.

## `iceberg_delete_duration_ms_total`

- Unit: Millisecond
- Type: Cumulative
- Labels: `delete_type` (`position` or `metadata`)
- Description: Total execution time of Iceberg `DELETE` tasks in milliseconds. The duration of each task is added after it ends. `delete_type` distinguishes between two delete methods.

## `iceberg_delete_rows`

- Unit: Rows
- Type: Cumulative
- Labels: `delete_type` (`position` or `metadata`)
- Description: Total deleted rows from Iceberg `DELETE` tasks. For `metadata` delete, this represents the number of rows in deleted data files. For `position` delete, this represents the number of position deletes created.

## `iceberg_delete_total`

- Unit: Count
- Type: Cumulative
- Labels:
  - `status` (`success` or `failed`)
  - `reason` (`none`, `timeout`, `oom`, `access_denied`, `unknown`)
  - `delete_type` (`position` or `metadata`)
- Description: Total number of `DELETE` tasks that target Iceberg tables. The metric is incremented by 1 after each task ends, regardless of success or failure. `delete_type` distinguishes between two delete methods: `position` (generates position delete files) and `metadata` (metadata-level delete).

## `iceberg_compaction_duration_ms_total`

- Unit: Millisecond
- Type: Cumulative
- Labels: `compaction_type` (`manual` or `auto`)
- Description: Total time spent running Iceberg compaction tasks.

## `iceberg_compaction_input_files_total`

- Unit: Count
- Type: Cumulative
- Labels: `compaction_type` (`manual` or `auto`)
- Description: Total number of data files read by Iceberg compaction tasks.

## `iceberg_compaction_output_files_total`

- Unit: Count
- Type: Cumulative
- Labels: `compaction_type` (`manual` or `auto`)
- Description: Total number of data files produced by Iceberg compaction tasks.

## `iceberg_compaction_removed_delete_files_total`

- Unit: Count
- Type: Cumulative
- Labels: `compaction_type` (`manual` or `auto`)
- Description: Total number of delete files removed by Iceberg manual compaction tasks.

## `iceberg_compaction_total`

- Unit: Count
- Type: Cumulative
- Labels: `compaction_type` (`manual` or `auto`)
- Description: Total number of Iceberg compaction (`rewrite_data_files`) tasks.

## `iceberg_merge_bytes`

- Unit: Bytes
- Type: Cumulative
- Labels: `file_type` (`data` or `position_delete`)
- Description: Total bytes written by Iceberg `MERGE INTO` tasks, split by file type. `data` is the size of new data files (updated rows and inserts); `position_delete` is the size of position-delete files marking the matched old rows.

## `iceberg_merge_duration_ms_total`

- Unit: Millisecond
- Type: Cumulative
- Description: Total execution time of Iceberg `MERGE INTO` tasks in milliseconds. The duration of each task is added after it ends.

## `iceberg_merge_files`

- Unit: Count
- Type: Cumulative
- Labels: `file_type` (`data` or `position_delete`)
- Description: Total number of files written by Iceberg `MERGE INTO` tasks, split by file type. `data` counts new data files; `position_delete` counts position-delete files.

## `iceberg_merge_rows`

- Unit: Rows
- Type: Cumulative
- Labels: `file_type` (`data` or `position_delete`)
- Description: Total number of rows processed by Iceberg `MERGE INTO` tasks, split by file type. `position_delete` counts target rows hit by UPDATE or DELETE (added as position deletes); `data` counts data rows written (updated rows plus inserts).

## `iceberg_merge_total`

- Unit: Count
- Type: Cumulative
- Labels:
  - `status` (`success` or `failed`)
  - `reason` (`none`, `timeout`, `oom`, `access_denied`, `unknown`)
- Description: Total number of `MERGE INTO` tasks that target Iceberg tables. The metric is incremented by 1 after each task ends, regardless of success or failure. Iceberg MERGE INTO uses the V2 Merge-On-Read model and atomically writes both data files and position-delete files in a single snapshot.

## `iceberg_metadata_table_query_total`

- Unit: Count
- Type: Cumulative
- Labels: `metadata_table` (`refs`, `history`, `metadata_log_entries`, `snapshots`, `manifests`, `files`, `partitions`, or `properties`)
- Description: Total number of SQL queries that access Iceberg metadata tables. Each query is counted under the `metadata_table` label that identifies the metadata table being accessed.

## `iceberg_time_travel_query_total`

- Unit: Count
- Type: Cumulative
- Labels: `time_travel_type` (`branch`, `tag`, `snapshot`, or `timestamp`) for the categorized series.
- Description: Total number of Iceberg time travel queries. The unlabeled series counts each time travel query once. The labeled series count each distinct time travel type used by the query. `snapshot` means `FOR VERSION AS OF <snapshot_id>`, `branch` and `tag` mean `FOR VERSION AS OF <reference_name>`, and `timestamp` means `FOR TIMESTAMP AS OF ...`.

## `iceberg_update_bytes`

- Unit: Bytes
- Type: Cumulative
- Labels: `file_type` (`data` or `position_delete`)
- Description: Total bytes written by Iceberg `UPDATE` tasks, split by file type. `data` is the size of new data files containing the updated rows; `position_delete` is the size of position-delete files marking the old rows.

## `iceberg_update_duration_ms_total`

- Unit: Millisecond
- Type: Cumulative
- Description: Total execution time of Iceberg `UPDATE` tasks in milliseconds. The duration of each task is added after it ends.

## `iceberg_update_files`

- Unit: Count
- Type: Cumulative
- Labels: `file_type` (`data` or `position_delete`)
- Description: Total number of files written by Iceberg `UPDATE` tasks, split by file type. `data` counts new data files; `position_delete` counts position-delete files.

## `iceberg_update_rows`

- Unit: Rows
- Type: Cumulative
- Description: Total number of rows affected by Iceberg `UPDATE` tasks. Each updated row is counted once, not once per emitted file.

## `iceberg_update_total`

- Unit: Count
- Type: Cumulative
- Labels:
  - `status` (`success` or `failed`)
  - `reason` (`none`, `timeout`, `oom`, `access_denied`, `unknown`)
- Description: Total number of `UPDATE` tasks that target Iceberg tables. The metric is incremented by 1 after each task ends, regardless of success or failure. Iceberg UPDATE uses the V2 Merge-On-Read model and atomically writes both data files and position-delete files in a single snapshot.

## `iceberg_write_bytes`

- Unit: Bytes
- Type: Cumulative
- Labels: `write_type` (`insert`, `overwrite`, or `ctas`)
- Description: Total written bytes from Iceberg write tasks (`INSERT`, `INSERT OVERWRITE`, `CTAS`). This represents the total size of data files written to the Iceberg table. `write_type` distinguishes between the operation types.

## `iceberg_write_duration_ms_total`

- Unit: Millisecond
- Type: Cumulative
- Labels: `write_type` (`insert`, `overwrite`, or `ctas`)
- Description: Total execution time of Iceberg write tasks (`INSERT`, `INSERT OVERWRITE`, `CTAS`) in milliseconds. The duration of each task is added after it ends. `write_type` distinguishes between the operation types.

## `iceberg_write_files`

- Unit: Count
- Type: Cumulative
- Labels: `write_type` (`insert`, `overwrite`, or `ctas`)
- Description: Total number of data files written to Iceberg from write tasks (`INSERT`, `INSERT OVERWRITE`, `CTAS`). This represents the count of data files written to the Iceberg table. `write_type` distinguishes between the operation types.

## `iceberg_write_rows`

- Unit: Rows
- Type: Cumulative
- Labels: `write_type` (`insert`, `overwrite`, or `ctas`)
- Description: Total written rows from Iceberg write tasks (`INSERT`, `INSERT OVERWRITE`, `CTAS`). This represents the number of rows written to the Iceberg table. `write_type` distinguishes between the operation types.

## `iceberg_write_total`

- Unit: Count
- Type: Cumulative
- Labels:
  - `status` (`success` or `failed`)
  - `reason` (`none`, `timeout`, `oom`, `access_denied`, `unknown`)
  - `write_type` (`insert`, `overwrite`, or `ctas`)
- Description: Total number of `INSERT`, `INSERT OVERWRITE`, or `CTAS` tasks that target Iceberg tables. The metric is incremented by 1 after each task ends, regardless of success or failure. `write_type` distinguishes between the operation types.

## `int128_column_pool_bytes`

- Unit: Bytes
- Description: Memory used by the INT128 column pool.

## `int16_column_pool_bytes`

- Unit: Bytes
- Description: Memory used by the INT16 column pool.

## `int32_column_pool_bytes`

- Unit: Bytes
- Description: Memory used by the INT32 column pool.

## `int64_column_pool_bytes`

- Unit: Bytes
- Description: Memory used by the INT64 column pool.

## `int8_column_pool_bytes`

- Unit: Bytes
- Description: Memory used by the INT8 column pool.

## `internal_service_rpc_request_bytes`

- Unit: Bytes
- Type: Cumulative
- Labels: `method` (the name of the BE internal service bRPC method, for example, `transmit_chunk`)
- Description: Total size of the request payloads that the BE internal service received, that is, the size of the request message plus the size of its attachment.

## `internal_service_rpc_response_bytes`

- Unit: Bytes
- Type: Cumulative
- Labels: `method` (the name of the BE internal service bRPC method, for example, `transmit_chunk`)
- Description: Total size of the response payloads that the BE internal service sent, that is, the size of the response message plus the size of its attachment.

## `jwks_fetch_latency_ms`

- Unit: ms
- Type: Histogram
- Description: Latency of each JWKS (JSON Web Key Set) fetch from the identity provider, whatever triggered it: the first load of a `jwks_url`, a background refresh ahead of the cache TTL, a refresh forced by a token with an unknown `kid`, or a retry. Failed fetches are timed as well. A JWT verification itself is a stable CPU cost; when Bearer authentication gets slow, this fetch is where the time goes.
- Introduced in: v4.2

## `jwks_refresh_total`

- Unit: Count
- Type: Counter
- Description: Total number of JWKS fetches from the identity provider, labeled by `result` (`success` or `failure`). One increment per HTTP fetch, counted at the fetch itself, so a background refresh counts once and a fetch that failed but was answered from cached keys (see `jwks_cache_outage_ttl_seconds`) counts as a failure. A rising `failure` rate means the identity provider's JWKS endpoint is unhealthy; authentication keeps working from the cached keys until the outage window runs out.
- Introduced in: v4.2

## `jemalloc_active_bytes`

- Unit: Bytes
- Description: Total bytes in active pages allocated by the application.

## `jemalloc_allocated_bytes`

- Unit: Bytes
- Description: Total number of bytes allocated by the application.

## `jemalloc_dirty_bytes`

- Unit: Bytes
- Description: Total number of bytes in unused dirty pages, which have not yet been `madvise`d back to the operating system and can be reused for new allocations without a page fault.

## `jemalloc_mapped_bytes`

- Unit: Bytes
- Description: Total number of bytes in active extents mapped by the allocator.

## `jemalloc_metadata_bytes`

- Unit: Bytes
- Description: Total number of bytes dedicated to metadata, comprising base allocations used for bootstrap-sensitive allocator metadata structures and internal allocations. The usage of transparent huge pages is not included in this item.

## `jemalloc_metadata_thp`

- Unit: Count
- Description: Number of Transparent Huge Pages used for metadata.

## `jemalloc_muzzy_bytes`

- Unit: Bytes
- Description: Total number of bytes in unused muzzy pages, an intermediate decay state between dirty and retained where the pages have been `madvise`d (for example with `MADV_FREE`) but the mapping is still retained.

## `jemalloc_resident_bytes`

- Unit: Bytes
- Description: Maximum number of bytes in physically resident data pages mapped by the allocator, comprising all pages dedicated to allocator metadata, pages backing active allocations, and unused dirty pages.

## `jemalloc_retained_bytes`

- Unit: Bytes
- Description: Total bytes of virtual memory mappings that were retained rather than returned to the operating system via operations like munmap(2).

## `jit_cache_mem_bytes`

- Unit: Bytes
- Description: Memory used by jit compiled function cache.

## `jvm_heap_size_bytes`

- Unit: Bytes
- Type: Instantaneous
- Labels: `type` (`used`, `committed`, or `max`)
- Description: Heap memory of the JVM embedded in the BE process. `used` is the memory occupied by objects, `committed` is the memory the JVM has reserved from the operating system, and `max` is the maximum heap size. FE nodes export metrics with the same name for their own JVM; this entry describes the BE metric.
  - The BE JVM metrics (all `jvm_*_size_bytes` metrics in this section) are exported only when the BE configuration item `enable_jvm_metrics` is `true` (default) and the environment variable `JAVA_HOME` is set when BE starts.
  - The BE does not start a JVM to collect these metrics. All values stay `0` until a JVM is created in the BE process, for example by HDFS access, a JNI-based scanner, or a Java UDF.
  - The values are refreshed every 15 seconds when the BE configuration item `enable_metric_calculator` is `true` (default), and when the metrics are scraped otherwise.
  - The committed heap and non-heap memory is also counted in the `jvm` memory tracker of the BE when `enable_jvm_memory_tracker` is `true` (default).

## `jvm_non_heap_size_bytes`

- Unit: Bytes
- Type: Instantaneous
- Labels: `type` (`used` or `committed`)
- Description: Non-heap memory of the JVM embedded in the BE process, such as Metaspace and the code cache. No `max` value is exported. See [`jvm_heap_size_bytes`](#jvm_heap_size_bytes) for when the BE JVM metrics are exported.

## `jvm_old_size_bytes`

- Unit: Bytes
- Type: Instantaneous
- Labels: `type` (`used`, `committed`, `max`, `peak_used`, or `peak_max`)
- Description: Old generation memory pool of the JVM embedded in the BE process. See [`jvm_young_size_bytes`](#jvm_young_size_bytes) for the meaning of each `type` and the supported garbage collectors.

## `jvm_perm_size_bytes`

- Unit: Bytes
- Type: Instantaneous
- Labels: `type` (`used`, `committed`, `max`, `peak_used`, or `peak_max`)
- Description: Metaspace (permanent generation on Java 7 and earlier) of the JVM embedded in the BE process. Metaspace has no defined maximum unless the JVM option `-XX:MaxMetaspaceSize` is set, so `max` and `peak_max` are usually `-1`. See [`jvm_young_size_bytes`](#jvm_young_size_bytes) for the meaning of each `type`.

## `jvm_survivor_size_bytes`

- Unit: Bytes
- Type: Instantaneous
- Labels: `type` (`used`, `committed`, `max`, `peak_used`, or `peak_max`)
- Description: Survivor space memory pool of the JVM embedded in the BE process. With the default G1 collector, `max` and `peak_max` are `-1`. See [`jvm_young_size_bytes`](#jvm_young_size_bytes) for the meaning of each `type` and the supported garbage collectors.

## `jvm_young_size_bytes`

- Unit: Bytes
- Type: Instantaneous
- Labels: `type` (`used`, `committed`, `max`, `peak_used`, or `peak_max`)
- Description: Young generation (Eden space) memory pool of the JVM embedded in the BE process. With the default G1 collector, `max` and `peak_max` are `-1`. See [`jvm_heap_size_bytes`](#jvm_heap_size_bytes) for when the BE JVM metrics are exported.
  - `used`, `committed`, and `max` are the current usage of the pool. `peak_used` and `peak_max` come from the peak usage that the JVM records for the pool (`MemoryPoolMXBean.getPeakUsage()`): `peak_used` is the highest `used` value, and `peak_max` is the `max` field of that peak usage record. `peak_max` is not a separately tracked high-water mark of `max`, so use `max`, not `peak_max`, to monitor the capacity of the pool. The peak usage is recorded since the JVM started or since it was last reset. The BE never resets it, so it is reset only when the BE restarts.
  - A `max` or `peak_max` of `-1` means that the pool has no defined maximum size. It does not indicate an error.
  - `jvm_young_size_bytes`, `jvm_survivor_size_bytes`, and `jvm_old_size_bytes` are populated only when the JVM uses the Serial, Parallel, CMS, or G1 garbage collector, because they are matched by the memory pool names of these collectors. Under ZGC or Shenandoah, they stay `0`. `jvm_heap_size_bytes` and `jvm_non_heap_size_bytes` are not affected.

## `lake_compaction_held_segment_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Segment metadata currently pinned by running lake compaction tasks that hold their input segments (`lake_compaction_hold_input_segments`). Unlike the metadata cache, this memory is not managed by an LRU and is released when the holding task ends, so a persistently high value indicates long-running compactions rather than a cache that needs resizing.

## `lake_compaction_failed`

- Unit: Count
- Description: Counter of failed lake compaction jobs.

## `lake_compaction_partial_success`

- Unit: Count
- Description: Counter of partially successful lake compaction jobs.

## `lake_compaction_running`

- Unit: Count
- Description: Number of currently running lake compaction jobs.

## `lake_compaction_running_tasks`

- Unit: Count
- Description: Number of tablets currently being compacted across all running shared-data (lake) compaction jobs. This is the same unit the scheduler caps with the `lake_compaction_max_tasks` config, and is finer-grained than `lake_compaction_running`, which counts compaction jobs (one per partition) — a single job fans out into one tablet-level task per tablet. Carries an `is_leader` label; follower FEs export the metric with `is_leader="false"` and value 0, so dashboards should filter on `is_leader="true"`.

## `lake_compaction_score_at_trigger`

- Unit: Score
- Type: Gauge
- Description: Compaction score of the most recent partition that triggered a lake compaction job, rounded to the nearest integer. The value is the partition's *max* tablet-level score (`Quantiles.getMax()`), matching the criterion the scheduler uses to pick partitions for compaction. Updated once per partition per trigger; the gauge holds the value of the most recent update. This gauge does not decay: on the leader FE, when no compactions are running it retains the last trigger's value (it is not reset to 0). The value is process-local (an in-memory counter on the leader, not persisted), so after an FE leader failover the newly promoted leader starts at 0 and reports 0 until its first compaction trigger — it does not inherit the previous leader's value. Alert on it together with `lake_compaction_running > 0` rather than reading it in isolation. Carries an `is_leader` label; follower FEs export `is_leader="false"` and return 0, so dashboards should filter on `is_leader="true"`.

## `lake_compaction_success`

- Unit: Count
- Description: Counter of successful lake compaction jobs.

## `lake_idg_files_missing_total`

- Unit: Operations
- Type: Counter
- Description: In shared-data mode, counts missing-file fallbacks during Index Delta Group (IDG) `.idx` initialization and the first missing lazy page read per bitmap-index iterator. Lazy bloom-filter page failures are excluded. Reopening the same missing file can increment the counter again; this is not a distinct-file count. An increase indicates reduced index pruning, for example after vacuum races with a query or after a downgrade and re-upgrade.
- Introduced in: v4.2.1

## `lake_metadata_cache_hit_minute`

- Unit: Count
- Type: Gauge
- Description: Number of tablet metadata cache lookups that find the requested tablet metadata in the last 60 seconds on shared-data clusters. Lookups that only check whether a tablet metadata version already exists, such as the check a publish makes before it builds a new version, are not counted. Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.

## `lake_metadata_cache_miss_minute`

- Unit: Count
- Type: Gauge
- Description: Number of tablet metadata cache lookups that do not find the requested tablet metadata in the last 60 seconds on shared-data clusters. The same lookups are excluded as in `lake_metadata_cache_hit_minute`. A miss rate that stays high under a steady workload indicates that the cache may be too small (see the BE configuration item `lake_tablet_metadata_cache_limit_percent`). Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.

## `lake_pk_index_cache_delvec_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Shared-data only. Memory used by the delete vectors attached to the Primary Key index SST files of the tablets whose Primary Key index is cached on this BE. Only SST files ingested together with a delete vector, such as compaction output, carry one. This memory is not charged to the Primary Key index cache, so `INDEX_MEM` in `information_schema.be_tablets` does not include it.

## `lake_pk_index_cache_filter_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Shared-data only. Memory used by the Bloom filters of the Primary Key index SST files of the tablets whose Primary Key index is cached on this BE. `lake_pk_index_cache_memtable_bytes`, `lake_pk_index_cache_index_block_bytes`, and this metric add up to the memory charged to the Primary Key index cache, which `INDEX_MEM` in `information_schema.be_tablets` reports per tablet.

## `lake_pk_index_cache_hit_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Number of times a publish on a Primary Key table found the tablet's Primary Key index already loaded in the Primary Key index cache. Together with `lake_pk_index_load_total`, the hit ratio of the cache is `hit / (hit + load)`.

## `lake_pk_index_cache_index_block_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Shared-data only. Memory used by the index blocks of the Primary Key index SST files of the tablets whose Primary Key index is cached on this BE. `lake_pk_index_cache_memtable_bytes`, `lake_pk_index_cache_filter_bytes`, and this metric add up to the memory charged to the Primary Key index cache, which `INDEX_MEM` in `information_schema.be_tablets` reports per tablet.

## `lake_pk_index_cache_memtable_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Shared-data only. Memory used by the MemTables, both active and being flushed, of the Primary Key indexes cached on this BE. `lake_pk_index_cache_index_block_bytes`, `lake_pk_index_cache_filter_bytes`, and this metric add up to the memory charged to the Primary Key index cache, which `INDEX_MEM` in `information_schema.be_tablets` reports per tablet.

## `lake_pk_index_compaction_dropped_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Number of Primary Key index Compaction results, including the SST part of a parallel Compaction, that a publish discarded instead of applying because none of the input SST file groups of the Compaction could be found in the tablet's Primary Key index any more. Expected causes, each happening after the Compaction task started: the Cross-cluster Data Migration Tool copied the tablet in full from a shared-nothing cluster; the Primary Key index was rebuilt, for example at the request of `DROP PERSISTENT INDEX`; or an earlier Compaction already replaced or regrouped the same SST files. The SST files written for a discarded result are left to vacuum. If the Compaction also compacted rowsets and is not a parallel Compaction, its data files are discarded with it, and a later Compaction does that work again. Each discarded result counts once, and a single publish can discard several. A retried publish counts every result it discards again, including results an earlier attempt already counted. Increases that none of these causes explains are worth investigating, because the Primary Key index may have lost SST files. The matching `Drop index compaction whose input sstables were all replaced` WARNING in the BE log names the tablet and the transaction.

## `lake_pk_index_load_duration_us`

- Unit: us
- Type: Cumulative
- Description: Shared-data only. Total time spent on the Primary Key index loads counted by `lake_pk_index_load_total`. Divide it by `lake_pk_index_load_total` to get the average time to load the index of one tablet.

## `lake_pk_index_load_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Number of times a publish on a Primary Key table had to load the whole Primary Key index of a tablet because the index was not in the Primary Key index cache, either because it had not been loaded since the BE started or because it had been evicted. A load opens all Primary Key index SST files of the tablet and replays the rowsets those files do not cover yet. Failed loads are also counted. If this value keeps rising while the set of tablets being loaded into does not change, indexes are being evicted and loaded again.

## `lake_publish_batch_retry_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of batch publishes in shared-data clusters that retry an attempt that did not finish, that is, whose first transaction was already sent by an earlier attempt. When `lake_enable_batch_publish_retry_freeze` is `true`, such a retry contains only the transactions of the earlier attempt. Only the Leader FE increments this counter.
- Introduced in: v4.2.1

## `lake_publish_partial_meta_written`

- Unit: Count
- Type: Gauge
- Description: Cumulative number of times since this BE/CN started that it wrote a tablet's publish result to its local data cache. Counted only when the BE configuration item `lake_enable_publish_partial_meta` is `true`, and only for tables with file bundling. A result is written when the tablet's publish finished more than the publish RPC timeout plus 3 seconds after the request arrived, or when the publish is a retry; a retry answered from the kept result writes it again. A later retry on the same node reads it back instead of applying again, see `lake_publish_skipped_by_partial_meta`. Shared-data clusters only. Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.
- Introduced in: v4.2.1

## `lake_publish_skipped_by_partial_meta`

- Unit: Count
- Type: Gauge
- Description: Cumulative number of tablet publishes since this BE/CN started that a retried publish answered from the tablet's publish result kept in this node's local data cache (see `lake_publish_partial_meta_written`), instead of applying the transactions again. Counted only when the BE configuration item `lake_enable_publish_partial_meta` is `true`, and only for tables with file bundling. Shared-data clusters only. Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.
- Introduced in: v4.2.1

## `lake_publish_version_skipped_durable`

- Unit: Count
- Type: Gauge
- Description: Cumulative number of tablet publishes since this BE/CN started that a retried publish answered from the new version's tablet metadata already written in storage, instead of applying the transactions again. Only a retry (a publish of a partition whose earlier request was sent and did not finish) whose new version is not in the metadata cache is counted; tablets answered from the metadata cache and first attempts are not. Shared-data clusters only. Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.
- Introduced in: v4.2.1

## `lake_scan_read_ahead_blocks`

- Unit: Count
- Type: Instantaneous
- Description: Shared-data only. Cache blocks that the query scans on this BE/CN have asked to fetch ahead of their reads and have not read yet, all scans together. This covers the read-ahead window of each segment (`remote_prefetch_window_blocks`) and the segments started early (`lake_scan_read_ahead_segments`). `lake_scan_read_ahead_max_blocks` limits it.
- Introduced in: v4.2.1

## `lake_scan_read_ahead_capped_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Number of times a query scan on this BE/CN asked for fewer blocks ahead, or did not start the next segment early, because the node already held `lake_scan_read_ahead_max_blocks` blocks ahead, or the segment already held its share of them. A steadily growing value means the limit is holding read-ahead back; those reads fetch their data when they reach it.
- Introduced in: v4.2.1

## `lake_scan_read_ahead_windows`

- Unit: Count
- Type: Instantaneous
- Description: Shared-data only. Segments of the query scans on this BE/CN that are reading ahead. While `lake_scan_read_ahead_max_blocks` is set, each of them keeps at most that limit divided by this number of blocks ahead.
- Introduced in: v4.2.1

## `lake_segment_cache_hit_minute`

- Unit: Count
- Type: Gauge
- Description: Number of segment metadata cache lookup hits in the last 60 seconds on shared-data clusters. A hit returns a cached candidate, which can subsequently be rejected if its schema is incompatible with the request. Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.

## `lake_segment_cache_miss_minute`

- Unit: Count
- Type: Gauge
- Description: Number of segment metadata cache lookups that find no cache entry in the last 60 seconds on shared-data clusters. Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.

## `lake_segment_cache_schema_reject_total`

- Unit: Count
- Type: Gauge
- Description: Cumulative number of cached segment candidates rejected since this BE/CN started because their schema is missing or incompatible with the requested schema. When cache filling is enabled, a rejected entry is atomically replaced only if it still refers to the same segment; existing readers keep their segment. Otherwise, the request opens a private segment. Includes incompatible candidates returned by concurrent cache insertion after a lookup miss, so this value cannot be subtracted directly from lookup hits. Exported through `/metrics` when `dump_metrics_with_bvar` is enabled.

## `lake_tablet_location_handoff_entries`

- Unit: Count
- Type: Instantaneous
- Description: Shared-data only. Number of tablet storage locations this BE holds for tablets it does not own, as handed over by their owners for writing combined transaction logs (see the BE configuration item `lake_shard_info_cache_ttl_sec`). They are kept in an LRU cache of 16 MiB, shared with the locations counted in `staros_shard_info_fallback_cache_entries`: an entry is used for `lake_shard_info_cache_ttl_sec` after its last refresh and is evicted when the cache needs room, so the value reflects cache occupancy rather than whether the handoff is in use.

## `lake_tablet_location_handoff_hits_total`

- Unit: Count
- Type: Cumulative
- Description: Shared-data only. Number of times this BE resolved the storage location of a tablet it does not own from a location handed over by the tablet's owner instead of requesting it from StarMgr. Each increment is one StarMgr GetShard RPC avoided. It rises on the nodes that coordinate loads into tables with `file_bundling` enabled. Together with `staros_shard_info_fallback_total`, the share answered by the handoff is `hits / (hits + fallback)`.

## `lake_vacuum_del_file_batch_size_minute`

- Unit: Count (files per batch)
- Type: Gauge
- Description: Recent (60s) mean of files per `DeleteObjects` batch sent by Vacuum on shared-data clusters.

## `lake_vacuum_del_file_retries_minute`

- Unit: Count
- Type: Gauge
- Description: Number of Vacuum delete retries triggered in the last 60s on shared-data clusters. Surfaces transient object-storage throttling (SlowDown / try-again).

## `load_bytes`

- Unit: Bytes
- Description: Total loaded bytes.

## `load_channel_count`

- Unit: Count
- Description: Total number of loading channels.

## `load_mem_bytes`

- Unit: Bytes
- Description: Memory cost of data loading.

## `load_rows`

- Unit: Count
- Description: Total loaded rows.

## `load_rpc_threadpool_size`

- Unit: Count
- Description: The current size of the RPC thread pool, which is used for handling Routine Load and loading via table functions. The default value is 10, with a maximum value of 1000. This value is dynamically adjusted based on the usage of the thread pool.

## `load_sink_close_active_threads`

- Unit: Count
- Type: Instantaneous
- Description: The number of load sink closes that are running in the load sink close thread pool. In a shared-data cluster, each close writes the combined transaction log of a load to object storage.

## `load_sink_close_execute_time_ns_total`

- Unit: Nanoseconds
- Type: Cumulative
- Description: The total execution time of completed load sink close tasks, including waits and object-storage writes performed during close. Updated when each task finishes.

## `load_sink_close_executed_tasks_total`

- Unit: Count
- Type: Cumulative
- Description: The number of load sink close tasks completed by the thread pool, including closes that return an error.

## `load_sink_close_pending_time_ns_total`

- Unit: Nanoseconds
- Type: Cumulative
- Description: The total time completed load sink close tasks spent waiting in the thread pool queue. Updated when each task finishes; currently queued tasks are not yet included.

## `load_sink_close_queue_count`

- Unit: Count
- Type: Instantaneous
- Description: The number of load sink closes waiting in the queue of the load sink close thread pool. A value that keeps growing means object-storage writes are slower than loads finish.

## `load_sink_close_running_threads`

- Unit: Count
- Type: Instantaneous
- Description: The number of threads in the load sink close thread pool.

## `load_sink_close_threadpool_size`

- Unit: Count
- Type: Instantaneous
- Description: The maximum number of threads in the load sink close thread pool, set by `load_sink_close_thread_pool_num_max`.

## `local_column_pool_bytes (Deprecated)`

## `low_cardinality_dict_cache_bytes`

- Unit: Bytes
- Type: Gauge
- Description: Total byte size of cached dictionary data in the low-cardinality global dictionary cache (`CacheDictManager`) on this FE. Tracked exactly by the cache (not sampled); it counts serialized dictionary data, which is a lower bound on the actual heap footprint. The cache is bounded by this size via the `low_cardinality_dict_cache_max_bytes` configuration.

## `low_cardinality_dict_collect_latency_ms`

- Unit: ms
- Type: Histogram
- Description: Time this FE took for each low-cardinality global dictionary collection, that is, one `dict_merge` scan over the tablet metadata of the column's table, failed collections included. The time grows with the table's tablet count. Each FE collects its own dictionaries, so look at every FE.

## `low_cardinality_dict_collect_total`

- Unit: Count
- Type: Counter
- Description: Total number of low-cardinality global dictionary collections on this FE, labeled by `result`: `collected` (a dictionary was built), `no_dict` (the column cannot have one: it is not a low-cardinality string column, or it has too many values or bytes), `empty` (the BE returned no statistics row or no values, for example for an empty table), or `failed` (the collection raised an error). Each collection scans the table's tablet metadata, so a rising rate on a table with many tablets is a likely cause of query stalls. Compare it with `low_cardinality_dict_invalidate_total` to see what triggers the collections.

## `low_cardinality_dict_invalidate_total`

- Unit: Count
- Type: Counter
- Description: Total number of cached low-cardinality global dictionaries dropped on this FE, labeled by `reason`: `out_of_date` (a query planned on the table found the dictionary older than the table's data), `removed` (the dictionary was removed explicitly: by a load that added new values or used an older dictionary, a schema change, or a partition replacement such as INSERT OVERWRITE), `not_checked_by_load` (a load that was not checked against the dictionary became visible, for example a primary key partial update that leaves the column out), `collection_discarded` (a load became visible while the dictionary was being collected, so the result of that collection is not used), or `json_subfield` (a load into the table dropped the dictionary of a JSON column's subfield). A dropped dictionary is collected again the next time a query needs it. A collection that ended as `empty` or `failed` is also retried the next time a query needs the column, without a count here. Only `removed` counts toward the dictionary thrash guard (`dict_thrash_guard_threshold`).

## `max_disk_io_util_percent`

- Unit: -
- Description: Maximum disk I/O utilization percentage.

## `max_network_receive_bytes_rate`

- Unit: Bytes
- Description: Total bytes received over the network (maximum value among all network interfaces).

## `max_network_send_bytes_rate`

- Unit: Bytes
- Description: Total bytes sent over the network (maximum value among all network interfaces).

## `memory_pool_bytes_total`

- Unit: Bytes
- Description: Memory used by the memory pool.

## `memtable_flush_duration_us`

- Unit: us
- Description: Total time spent on memtable flush.

## `memtable_flush_queue_count`

- Unit: Count
- Description: Queued task count in the memtable flush thread pool.

## `memtable_flush_total`

- Unit: Count
- Description: Total number of memtable flushes.

## `merge_commit_append_pipe`

- Unit: microsecond
- Type: Summary
- Description: Time spent appending data to the stream load pipe during merge commit.

## `merge_commit_fail_total`

- Unit: Count
- Type: Cumulative
- Description: Merge commit requests that failed.

## `merge_commit_pending`

- Unit: microsecond
- Type: Summary
- Description: Time merge commit tasks spend waiting in the pending queue before execution.

## `merge_commit_pending_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Total bytes of data held by pending merge commit tasks.

## `merge_commit_pending_total`

- Unit: Count
- Type: Instantaneous
- Description: Merge commit tasks currently waiting in the execution queue.

## `merge_commit_register_pipe_total`

- Unit: Count
- Type: Cumulative
- Description: Stream load pipes registered for merge commit operations.

## `merge_commit_request`

- Unit: microsecond
- Type: Summary
- Description: End-to-end processing latency for merge commit requests.

## `merge_commit_request_bytes`

- Unit: Bytes
- Type: Cumulative
- Description: Total bytes of data received across merge commit requests.

## `merge_commit_request_total`

- Unit: Count
- Type: Cumulative
- Description: Total number of merge commit requests received by BE.

## `merge_commit_send_rpc_total`

- Unit: Count
- Type: Cumulative
- Description: RPC requests sent to FE for starting merge commit operations.

## `merge_commit_success_total`

- Unit: Count
- Type: Cumulative
- Description: Merge commit requests that finished successfully.

## `merge_commit_unregister_pipe_total`

- Unit: Count
- Type: Cumulative
- Description: Stream load pipes unregistered from merge commit operations.

Latency metrics expose percentile series such as `merge_commit_request_latency_99` and `merge_commit_request_latency_90`, reported in microseconds. The end-to-end latency obeys:

`merge_commit_request = merge_commit_pending + merge_commit_wait_plan + merge_commit_append_pipe + merge_commit_wait_finish`

> **Note**: Before v3.4.11, v3.5.12, and v4.0.4, these latency metrics were reported in nanoseconds.

## `merge_commit_wait_finish`

- Unit: microsecond
- Type: Summary
- Description: Time spent waiting for merge commit load operations to finish.

## `merge_commit_wait_plan`

- Unit: microsecond
- Type: Summary
- Description: Combined latency for the RPC request and waiting for the stream load pipe to become available.

## `meta_replay_lag_second`

- Unit: Seconds
- Type: Gauge
- Description: How far the metadata replayed by this FE lags behind the Leader's clock. The Leader FE writes a timestamp into the journal every 10 seconds, and this metric is the age of the most recent timestamp that this node has replayed. Unlike `max_journal_replay_lag`, which only the Leader reports, this metric is reported by the lagging node itself, and it keeps growing while a single journal entry is stuck in replay. The Leader FE always reports `0`, because it writes the timestamps instead of replaying them. Once this value exceeds `meta_delay_toleration_second`, the node stops serving reads from its own metadata and forwards its queries to the Leader. Two cases are exempt: reads continue while `ignore_meta_check` is `true`, and a node that has replayed nothing since the previous check keeps whatever read availability it already had, unless it has also lost contact with the Leader, because falling behind a Leader that is writing nothing says nothing about this node. This second case only stops a node from being taken out of service; it never returns one that has already stopped serving.

## `meta_request_duration`

- Unit: us
- Description: Total meta read/write duration.

## `meta_request_total`

- Unit: Count
- Description: Total number of meta read/write requests.

## `metadata_mem_bytes (Deprecated)`

## `mv_sync_inactive_count`

- Unit: Count
- Type: Gauge
- Description: Current number of inactive synchronous materialized views in the cluster, that is, those for which SHOW MATERIALIZED VIEWS reports `is_active` as `false`, with label `state`: `definition_changed` (drop the materialized view and create it again) or `unresolvable` (loads into the base table fail until the materialized view is dropped). Both series are always emitted, with the value `0` when no materialized view is in that state. For details, see [CREATE MATERIALIZED VIEW](../../../../sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW.md).

## `network_receive_bytes`

- Unit: Bytes
- Description: Total bytes received via network.

## `network_receive_packets`

- Unit: Count
- Description: Total number of packets received through the network.

## `network_send_bytes`

- Unit: Bytes
- Description: Number of bytes sent over the network.

## `network_send_packets`

- Unit: Count
- Description: Total number of packets sent through the network.

## `object_count`

- Unit: Count
- Type: Instantaneous (Gauge)
- Labels: `module`, `className`, `objectName`
- Description: The number of objects tracked by the FE, grouped by module, class, and object type. The FE memory tracker samples the counts every 60 seconds by default. To change the interval, set [`memory_tracker_interval_seconds`](../../../configuration/FE_parameters/log_server_meta.md#memory_tracker_interval_seconds). The FE exports this metric to Prometheus as `starrocks_fe_object_count`.

## `object_storage_dns_lookup_total`

- Unit: Count
- Type: Cumulative
- Description: DNS lookups that the object storage clients started because the answer was not in a DNS cache (`enable_object_storage_shared_dns_cache`). Registered when `enable_poco_client_for_aws_sdk` is `false`.

## `object_storage_dns_slow_lookup_total`

- Unit: Count
- Type: Cumulative
- Description: Object storage requests whose DNS lookup took 1 second or longer, including lookups that failed after 1 second or more. Each one is also logged as a warning. Registered when `enable_poco_client_for_aws_sdk` is `false`.

## `object_storage_fast_retry_total`

- Unit: Count
- Type: Cumulative
- Labels: `request` (`put_object`, `head_object`, or `get_object`), `result` (`expired`, `resend_fast`, `resend_slow`, `resend_error`, or `no_budget`)
- Description: Events of the fast retry for small requests to shared-data object storage (`enable_object_storage_fast_retry`). `expired`: a send that carried the short timeout got no response in time and was aborted; for `get_object`, a send that went longer than the idle limit without receiving a byte. `resend_fast`: a resend got a response within the short timeout. `resend_slow`: a resend got a response but took longer than the short timeout. `resend_error`: a resend ended with a network error, and the SDK retries the request as usual. `no_budget`: a send went without the short timeout because the budget (`object_storage_fast_retry_budget_percent`, `object_storage_fast_retry_budget_max_tokens`) had run out; for `get_object`, a send that went past the idle limit was not aborted because the budget had run out. Registered when `enable_poco_client_for_aws_sdk` is `false`.
- Introduced in: v4.2.1

## `object_storage_new_socket_total`

- Unit: Count
- Type: Cumulative
- Description: Sockets that the object storage clients opened for new connections, one for each address tried, whether the address came from a DNS cache or from a lookup. Compared with `object_storage_dns_lookup_total`, it shows how many new connections took their address from the cache. Registered when `enable_poco_client_for_aws_sdk` is `false`.

## `ordinal_index_mem_bytes`

- Unit: Bytes
- Description: Memory used by ordinal indexes.

## `page_cache_capacity`

- Description: Capacity of the storage page cache.

## `page_cache_data_bytes`

- Unit: Bytes
- Description: Memory used by column data pages in the storage page cache, including Parquet data pages.

## `page_cache_data_hit_count`

- Unit: Count
- Description: Number of column data page reads served by the storage page cache.

## `page_cache_data_lookup_count`

- Unit: Count
- Description: Number of column data page reads that looked up the storage page cache.

## `page_cache_evict_unused_count`

- Unit: Count
- Description: Number of entries evicted from the storage page cache without a single hit since they were inserted. A high share of `page_cache_insert_count` means that most of what is cached is never reused.

## `page_cache_hit_count`

- Unit: Count
- Description: Total number of hits in the storage page cache.

## `page_cache_index_bytes`

- Unit: Bytes
- Description: Memory used by index and dictionary pages in the storage page cache. Parquet footers are not included.

## `page_cache_index_hit_count`

- Unit: Count
- Description: Number of index and dictionary page reads served by the storage page cache.

## `page_cache_index_lookup_count`

- Unit: Count
- Description: Number of index and dictionary page reads that looked up the storage page cache.

## `page_cache_insert_count`

- Unit: Count
- Description: Total number of insert operations in the storage page cache.

## `page_cache_insert_evict_count`

- Unit: Count
- Description: Total number of cache entries evicted during insert operations due to capacity constraints.

## `page_cache_lookup_count`

- Unit: Count
- Description: Total number of storage page cache lookups.

## `page_cache_release_evict_count`

- Unit: Count
- Description: Total number of cache entries evicted during release operations when cache usage exceeds capacity.

## `pip_query_ctx_cnt`

- Unit: Count
- Description: Total number of currently running queries in the BE.

## `pipe_driver_execution_time`

- Description: Cumulative time spent by PipelineDriver executors on processing PipelineDrivers.

## `pipe_driver_queue_len`

- Unit: Count
- Description: Current number of ready drivers in the ready queue waiting for scheduling in BE.

## `pipe_driver_schedule_count`

- Unit: Count
- Description: Cumulative number of driver scheduling times for pipeline executors in the BE.

## `pipe_drivers`

- Unit: Count
- Description: Current logical driver capacity reserved by BE admission control. Includes reservations held while a fragment instantiates drivers and operators, as well as reservations retained after instantiation until they are released. The value follows logical DOP accounting, including colocate execution groups, and is not a count of instantiated driver objects or running threads. Releasing a reservation, including on preparation failure or fragment completion, decreases the value.

## `pipe_poller_block_queue_len`

- Unit: Count
- Description: Current length of the block queue of PipelineDriverPoller in the pipeline engine.

## `pipe_poller_max_driver_check`

- Unit: microsecond
- Type: Summary
- Description: Time taken by the slowest single driver check in one pass of PipelineDriverPoller. A large value means that checking one blocked driver held up the whole pass.

## `pipe_poller_pass`

- Unit: microsecond
- Type: Summary
- Description: Time taken by one pass of PipelineDriverPoller over its blocked drivers. Each executor set has a single poller thread, so a long pass delays every driver that waits on it. The maximum in the recent window is exposed as `pipe_poller_pass_max_latency`.

## `pipe_prepare_pool_queue_len`

- Unit: Count
- Description: Queued task count in the pipeline PREPARE thread pool. This is an instantaneous value.

## `pipe_scan_executor_queuing`

- Unit: Count
- Description: Current number of pending asynchronous I/O tasks launched by Scan Operators.

## `pk_index_compaction_queue_count`

- Unit: Count
- Description: Queued task count in the Primary Key index compaction thread pool.

## `pk_index_sst_read_error_total`

- Type: Counter
- Unit: Count
- Description: Total number of SST file read failures in the lake Primary Key persistent index. Incremented when SST multi-get (read) operations fail, or when compaction detects data corruption while reading input SST files.

## `pk_index_sst_write_error_total`

- Type: Counter
- Unit: Count
- Description: Total number of SST file write failures in the lake Primary Key persistent index. Incremented when SST file build fails.

## `plan_advisor_guide_applied_total`

- Unit: Count
- Type: Cumulative
- Labels: `operator_type` (`join` or `agg`)
- Description: Total number of Plan Advisor guides applied during query optimization. The metric is incremented once for each guide that successfully rewrites a plan node. `join` covers join estimation error guides, and `agg` covers streaming aggregation guides.

## `plan_advisor_guide_generated_total`

- Unit: Count
- Type: Cumulative
- Labels: `operator_type` (`join` or `agg`)
- Description: Total number of Plan Advisor guides generated and inserted into the local FE cache. The metric is incremented only when the analyzed guides are non-empty and stored as a new cache entry. `join` covers join estimation error guides, and `agg` covers streaming aggregation guides.

## `plan_advisor_optimization_duration_ms_total`

- Unit: Milliseconds
- Type: Cumulative
- Description: Total execution time saved by Plan Advisor, in milliseconds. When a query that used a cached guide finishes faster than the original query that produced the guide, the saved time is added to this counter.

## `plan_fragment_count`

- Unit: Count
- Description: Number of currently running query plan fragments.

## `process_fd_num_limit_hard`

- Unit: Count
- Description: Hard limit on the maximum number of file descriptors.

## `process_fd_num_limit_soft`

- Unit: Count
- Description: Soft limit on the maximum number of file descriptors. Please note that this item indicates the soft limit. You can set the hard limit using the `ulimit` command.

## `process_fd_num_used`

- Unit: Count
- Description: Number of file descriptors currently in use in this BE process.

## `process_mem_bytes`

- Unit: Bytes
- Description: Memory used by this process.

This metric includes local pass-through buffers tracked by `passthrough_mem_bytes`. The pass-through metric is a component of the process total, not additional memory; do not add the two metrics when calculating total usage. This accounting metric is not container RSS.

## `process_memory_bytes`

- Unit: Bytes
- Type: Instantaneous
- Description: Resident set size (RSS) of the FE process, which is the `VmRSS` value in `/proc/self/status`. It covers the part of the Java heap that has been used and all memory outside the heap, such as direct buffers, Metaspace, and thread stacks.
  - In the Prometheus output of the FE, this metric is named `starrocks_fe_process_memory_bytes`. In `information_schema.fe_metrics`, it is named `process_memory_bytes`.
  - The value is `-1` if RSS cannot be read, for example, on an operating system other than Linux.

## `process_memory_ratio`

- Unit: Percent
- Type: Instantaneous
- Description: `process_memory_bytes` as a percentage of the memory limit of the FE process, from 0 to 100, rounded to two decimal places. The memory limit is the cgroup memory limit of the FE process (for example, the memory limit of its container) when one is set and is lower than the physical memory of the machine. Otherwise, it is the physical memory of the machine.
  - In the Prometheus output of the FE, this metric is named `starrocks_fe_process_memory_ratio`. In `information_schema.fe_metrics`, it is named `process_memory_ratio`.
  - Unlike `heap_memory_ratio`, this metric also follows the memory outside the Java heap. It does not show how full the heap is once the heap has been used throughout.
  - The memory limit is read once, when the FE starts. A limit that is changed while the FE is running takes effect in this metric after the FE is restarted.
  - A memory limit that is set only on a parent cgroup, and not on the cgroup of the FE process itself, is not detected.
  - The value is `-1` if RSS or the memory limit cannot be read, for example, on an operating system other than Linux.

## `process_thread_num`

- Unit: Count
- Description: Total number of threads in this process.

## `publish_version_queue_count`

- Unit: Count
- Description: Queued task count in the Publish Version thread pool.

## `push_request_duration_us`

- Unit: us
- Description: Total time spent on Spark Load.

## `push_request_write_bytes`

- Unit: Bytes
- Description: Total bytes written via Spark Load.

## `push_request_write_bytes_per_second`

- Unit: Bytes/s
- Description: Data writing rate of Spark Load.

## `push_request_write_rows`

- Unit: Count
- Description: Total rows written via Spark Load.

## `push_requests_total`

- Unit: Count
- Description: Total number of successful and failed Spark Load requests.
