---
displayed_sidebar: docs
sidebar_label: "Query and Loading"
description: "BE configuration parameters for query execution and data loading."
products: [oss, enterprise, cloud, anywhere]
---

import BEConfigMethod from '../../../_assets/commonMarkdown/BE_config_method.mdx'

import CNConfigMethod from '../../../_assets/commonMarkdown/CN_config_method.mdx'

import PostBEConfig from '../../../_assets/commonMarkdown/BE_dynamic_note.mdx'

import StaticBEConfigNote from '../../../_assets/commonMarkdown/StaticBE_config_note.mdx'

# BE Configuration - Query and Loading

<BEConfigMethod />

<CNConfigMethod />

## View BE configuration items

You can view the BE configuration items using the following command:

```SQL
SELECT * FROM information_schema.be_configs [WHERE NAME LIKE "%<name_pattern>%"]
```

## Configure BE parameters

<PostBEConfig />

<StaticBEConfigNote />

---

This topic introduces the following types of BE configurations:
- [Query](#query)
- [Loading and unloading](#loading-and-unloading)

## Query

### ai_function_request_timeout_ms

- Default: 600000
- Type: Int
- Unit: Milliseconds
- Valid values: Non-negative integers
- Is mutable: Yes
- Description: Maximum independent lifetime of one AI task, covering admission, the initial HTTP attempt, all retries and backoff, and completion classification. These stages share one absolute request deadline; the timeout does not restart for each attempt. At each asynchronous boundary, the effective deadline is the earlier of this immutable request deadline and the query's current deadline. Query cancellation and deadline updates remain live for the lifetime of the task. `0` disables the independent request limit, so only the live query lifecycle applies. Reduce the value to fail slow model calls sooner. A newly opened AI fragment/operator captures this value as part of one complete immutable runtime snapshot; an already-open fragment keeps its existing snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_connect_timeout_ms

- Default: 10000
- Type: Int
- Unit: Milliseconds
- Valid values: Non-negative integers
- Is mutable: Yes
- Description: Maximum time allowed to establish the connection for an AI HTTP attempt. When the independent request deadline is enabled, the transport also bounds connection establishment by the remaining request lifetime without extending that deadline. `0` disables the independent connection limit. If both independent limits are `0`, the transport installs no static connection or request timeout; live query cancellation and deadline checks still apply. Reduce the value to detect unreachable model endpoints sooner, or increase it for networks with slow connection establishment. A newly opened AI fragment/operator captures this value as part of one complete immutable runtime snapshot; an already-open fragment keeps its existing snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_max_response_bytes

- Default: 8388608
- Type: Int
- Unit: Bytes
- Valid values: Positive integers
- Is mutable: Yes
- Description: Maximum response-body size accepted from one AI HTTP attempt. Responses larger than this limit are rejected before provider parsing to bound BE memory consumption. Increase it only when a model legitimately returns larger responses. A newly opened AI fragment/operator captures this value as part of one complete immutable runtime snapshot; an already-open fragment keeps its existing snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_max_input_file_bytes

- Default: 10485760
- Type: Int
- Unit: Bytes
- Valid values: Positive integers
- Is mutable: Yes
- Description: Maximum raw byte size of each inline FILE passed to `ai_complete` or `ai_embed`, checked before AI-owned payload copying and Base64 encoding. The default is 10 MiB. Increase it only when the selected provider and model accept larger inputs. This limit does not control scan or chunk materialization; query memory tracking still applies to those allocations and to AI payloads. Invalid or oversized inline inputs follow `ai_function_on_error`. A newly opened AI fragment/operator captures this value in its immutable runtime snapshot; an already-open fragment retains its snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_worker_thread_num

- Default: 16
- Type: Int
- Unit: Threads
- Valid values: Positive integers
- Is mutable: Yes
- Description: Number of workers that process AI HTTP completions and response classification. Increase it when completion processing is backlogged; decrease it to limit CPU and memory overhead. This does not change the fixed AI completion-queue capacity established at BE startup. Runtime updates take effect live by resizing the worker pool and require no BE restart.
- Introduced in: v4.2.0

### ai_function_sub_chunk_size

- Default: 64
- Type: Int
- Unit: Rows
- Valid values: Positive integers
- Is mutable: Yes
- Description: Maximum number of rows grouped into an AI execution sub-chunk. Smaller values provide finer scheduling and cancellation granularity but add scheduling overhead; larger values reduce that overhead but retain more rows per task. A newly opened AI fragment/operator captures this value as part of one complete immutable runtime snapshot; an already-open fragment keeps its existing snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_max_retries

- Default: 3
- Type: Int
- Unit: Attempts
- Valid values: Non-negative integers
- Is mutable: Yes
- Description: Maximum shared retry ordinal allowed when the latest failure is a retryable transport or provider failure. The initial HTTP attempt is excluded. Ordinary and throttle retries consume the same retry ordinal; this limit is not added to the throttle limit. Set it to `0` to disable retries after ordinary retryable failures. A newly opened AI fragment/operator captures this value as part of one complete immutable runtime snapshot; an already-open fragment keeps its existing snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_max_retries_on_throttle

- Default: 5
- Type: Int
- Unit: Attempts
- Valid values: Non-negative integers
- Is mutable: Yes
- Description: Maximum shared retry ordinal allowed when the latest failure is provider throttling, such as an HTTP 429 response. The initial HTTP attempt is excluded. Ordinary and throttle retries consume the same retry ordinal, so this is a different ceiling for the current failure class, not an independent retry budget. Set it to `0` to disable retries after throttling. A newly opened AI fragment/operator captures this value as part of one complete immutable runtime snapshot; an already-open fragment keeps its existing snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_on_error

- Default: ignore
- Type: String
- Unit: -
- Valid values: `ignore`, `fail`
- Is mutable: Yes
- Description: Controls row-level AI function failures. `ignore` returns NULL for a failed row and continues the query, while `fail` aborts the query. A newly opened AI fragment/operator captures this value as part of one complete immutable runtime snapshot; an already-open fragment keeps its existing snapshot. Changes require no BE restart.
- Introduced in: v4.2.0

### ai_function_rate_limit_qps_chat

- Default: 128
- Type: Int
- Unit: Requests per second
- Valid values: Positive integers
- Is mutable: Yes
- Description: Per-BE request admission rate for each chat/text bucket, keyed by endpoint, credential, and capability. Lower it to comply with provider quotas or reduce outbound load; increase it only when the provider and BE have sufficient capacity. Runtime updates take effect live, wake queued admissions, and require no BE restart.
- Introduced in: v4.2.0

### ai_function_rate_limit_qps_embedding

- Default: 128
- Type: Int (32-bit)
- Unit: Requests per second
- Valid values: Positive integers
- Is mutable: Yes
- Description: Per-BE admission rate for each text-embedding HTTP-attempt bucket, keyed by endpoint, credential, and capability. This limit is independent of `ai_function_rate_limit_qps_chat`; the process-wide `ai_function_max_inflight` limit still applies. Lower it for provider quotas or outbound-load control; raise it only when the provider and BE have capacity. Runtime updates take effect live and require no BE restart.
- Introduced in: v4.2.0

### ai_function_max_inflight

- Default: 512
- Type: Int
- Unit: Requests
- Valid values: Positive integers
- Is mutable: Yes
- Description: Process-wide maximum number of AI HTTP attempts that can concurrently hold an in-flight admission permit. Lower it to bound HTTP and response-memory pressure. This is an admission limit, not a per-query quota. Runtime updates take effect live, wake queued admissions, and require no BE restart; the fixed completion-queue capacity established at startup does not change.
- Introduced in: v4.2.0

### agg_hash_map_prefetch_dist

- Default: 16
- Type: Int
- Unit: Rows
- Is mutable: Yes
- Description: Software prefetch distance (in rows) for the aggregation hash-map / hash-set probe loop. While building the aggregation hash table, the loop prefetches the bucket for the row this many positions ahead of the one it is currently processing, hiding memory latency on large tables. Setting it to `0` disables software prefetch. The value is read once per chunk, so changes take effect on the next chunk. The default 16 is empirical for L3-resident tables; raise it for DRAM-resident workloads and lower it for cache-resident ones. Prefetch is additionally gated by `agg_prefetch_l2_ratio`: regardless of this distance, no prefetch is issued while the hash table still fits in L2.
- Introduced in: -

### agg_prefetch_l2_ratio

- Default: 1.0
- Type: Double
- Unit: -
- Is mutable: Yes
- Description: Gates aggregation hash-table software prefetch on L2 residency. Prefetch is enabled only once the bucket array spills L2, that is, when `bucket_count * slot_bytes >= L2_size * agg_prefetch_l2_ratio`, where the L2 size is detected at runtime (falling back to 1 MiB if detection fails). Below this point the table is L2-resident and prefetching is a net loss. Lower the ratio on contended deployments that run many drivers per core, where the effective per-table share of L2 is smaller than the nominal per-core size; raising it above 1.0 delays prefetch until the table is well past L2. See also `agg_hash_map_prefetch_dist`.
- Introduced in: -

### arrow_io_thread_pool_size

- Default: 0
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The number of threads in the process-wide I/O thread pool of Apache Arrow, which runs Arrow's asynchronous I/O tasks. `0` keeps the size Arrow chooses at startup: the value of the environment variable `ARROW_IO_THREADS` if it is a positive integer, and 8 otherwise. A value greater than `0` overrides `ARROW_IO_THREADS`. Valid range: [0, 32768]. A change takes effect immediately without a restart: growing the pool starts threads for queued tasks at once, and shrinking it lets each excess thread exit after it finishes its current task. Setting the value back to `0` restores the size Arrow chose at startup. If the value in the configuration file is out of range, the BE logs a warning and keeps the size Arrow chose.
- Introduced in: v4.2.1

### clear_udf_cache_when_start

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: When enabled, the BE's UserFunctionCache will clear all locally cached user function libraries on startup. During UserFunctionCache::init, the code calls _reset_cache_dir(), which removes UDF files from the configured UDF library directory (organized into kLibShardNum subdirectories) and deletes files with Java/Python UDF suffixes (.jar/.py). When disabled (default), the BE loads existing cached UDF files instead of deleting them. Enabling this forces UDF binaries to be re-downloaded on first use after restart (increasing network traffic and first-use latency).
- Introduced in: v4.0.0

### dictionary_speculate_min_chunk_size

- Default: 10000
- Type: Int
- Unit: Rows
- Is mutable: No
- Description: Minimum number of rows (chunk size) used by StringColumnWriter and DictColumnWriter to trigger dictionary-encoding speculation. If an incoming column (or the accumulated buffer plus incoming rows) has size larger than or equal `dictionary_speculate_min_chunk_size` the writer will run speculation immediately and set an encoding (DICT, PLAIN or BIT_SHUFFLE) rather than buffering more rows. Speculation uses `dictionary_encoding_ratio` for string columns and `dictionary_encoding_ratio_for_non_string_column` for numeric/non-string columns to decide whether dictionary encoding is beneficial. Also, a large column byte_size (larger than or equal to UINT32_MAX) forces immediate speculation to avoid `BinaryColumn<uint32_t>` overflow.
- Introduced in: v3.2.0

### disable_storage_page_cache

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: A boolean value to control whether to disable PageCache.
  - When PageCache is enabled, StarRocks caches the recently scanned data.
  - PageCache can significantly improve the query performance when similar queries are repeated frequently.
  - `true` indicates disabling PageCache.
  - The default value of this item has been changed from `true` to `false` since StarRocks v2.4.
- Introduced in: -

### enable_distinct_agg_output_new_keys

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether the final phase of a DISTINCT aggregation outputs each key as soon as it is first inserted into the hash set, instead of outputting the whole hash set after all input has arrived. It applies only when the aggregation has no LIMIT or HAVING predicate and does not use spill, query cache, or per-bucket processing. A running query keeps the value it read when it started. When it takes effect, the query profile of the aggregation shows `OutputNewKeys: true`.
- Introduced in: -

### streaming_agg_auto_grow_max_bytes

- Default: 67108864
- Type: Long
- Unit: Bytes
- Is mutable: Yes
- Description: In the `auto` mode of streaming pre-aggregation, the hash table keeps growing while the estimated size of a table with all the groups is below this value. The limit applies to each pipeline driver. It is an estimate checked for every chunk, not a hard limit on the memory of the hash table. It applies only to aggregate functions with fixed-size states, for example, SUM on numbers. Values larger than `67108864` (64 MB) have the same effect as `67108864`. `0` disables this growth.
- Introduced in: -

### enable_bitmap_index_memory_page_cache

- Default: true 
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable memory cache for Bitmap index. Memory cache is recommended if you want to use Bitmap indexes to accelerate point queries.
- Introduced in: v3.1

### enable_compaction_flat_json

- Default: True
- Type: Boolean
- Unit:
- Is mutable: Yes
- Description: Whether to enable compaction for Flat JSON data.
- Introduced in: v3.3.3

### enable_compaction_flat_json_mixed_inputs

- Default: True
- Type: Boolean
- Unit:
- Is mutable: Yes
- Description: Whether a compaction whose input segments store a JSON column partly as Flat JSON and partly as whole JSON reads the whole-JSON segments into the Flat JSON layout of the other segments, with every sub-column typed JSON. The output is then written while it is read instead of being held in memory as a whole segment. The JSON-typed sub-columns record the types and ranges of their values, so a later compaction can store them with the type that holds every value exactly. It takes effect only when `enable_compaction_flat_json` is `true` and the table flattens JSON.
- Introduced in: v4.2.0

### enable_compaction_flat_json_partial_paths

- Default: True
- Type: Boolean
- Unit:
- Is mutable: Yes
- Description: Whether a compaction of Flat JSON segments keeps a sub-column that only some input segments have, when enough rows hold it (`json_flat_sparsity_factor`). Segments without the sub-column contribute the values in their remaining JSON, and the sub-column is typed JSON when such a segment may hold values there. When disabled, a compaction keeps only the sub-columns that every input segment has, and a key that any input segment does not flatten is stored in the remaining JSON. It takes effect only when `enable_compaction_flat_json` is `true`.
- Introduced in: v4.2.0

### enable_default_value_column_zonemap_filter

- Default: true
- Type: Boolean
- Unit: -
- Valid values: `true`, `false`
- Is mutable: Yes
- Description: Whether to prune data by constant-folding the value of a column that is physically absent from a segment. A column added by fast schema evolution (`ALTER TABLE ... ADD COLUMN`) is not written into pre-existing segments, so every row of it holds the column default (or `NULL`). When this is `true`, a predicate on such a column is evaluated against that constant and the segment is skipped entirely when nothing can match. When set to `false`, those segments are read in full and every batch is re-checked against the delete condition, which is the behavior before this option existed. Set it to `false` to roll back if a query returns unexpected results on a table that has had columns added. This option is deliberately separate from `enable_index_page_level_zonemap_filter`, which does not cover the runtime filter path.
- Introduced in: v4.2.0

### enable_exchange_eager_delivery_under_limit

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether an exchange below a LIMIT passes rows on as soon as they arrive. When this is `true`, an exchange whose rows a LIMIT above it can use directly (with only projections, UNION, global dictionary decoding, an aggregation that has its own LIMIT and no aggregate functions or HAVING, or the probe side of a join in between) hands each received chunk to the operator above it at once instead of waiting for several chunks to queue up. A query with a small LIMIT, such as `SELECT DISTINCT ... LIMIT 1`, then returns as soon as it has enough rows instead of after the scans below it finish. Set it to `false` to restore the previous behavior. The value is read when a fragment is prepared, so a change applies only to queries that start afterwards.
- Introduced in: -

### enable_json_flat

- Default: true
- Type: Boolean
- Unit:
- Is mutable: Yes
- Description: Whether to enable the Flat JSON feature. After this feature is enabled, newly loaded JSON data will be automatically flattened, improving JSON query performance.
- Introduced in: v3.3.0

### enable_lazy_dynamic_flat_json

- Default: True
- Type: Boolean
- Unit:
- Is mutable: Yes
- Description: Whether to enable Lazy Dyamic Flat JSON when a query misses Flat JSON schema in read process. When this item is set to `true`, StarRocks will postpone the Flat JSON operation to calculation process instead of read process.
- Introduced in: v3.3.3

### enable_ordinal_index_memory_page_cache

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable memory cache for ordinal index. Ordinal index is a mapping from row IDs to data page positions, and it can be used to accelerate scans.
- Introduced in: -

### enable_roaring_container_walk

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to convert a Roaring Bitmap to row ranges by reading the CRoaring containers directly. Scans perform this conversion when they apply the delete vector of a Primary Key table and when they read the rows matched by a bitmap, inverted, or vector index. When enabled, the conversion reads each container (runs, arrays, or bitset words) instead of decoding every row, which reduces the CPU cost of scanning segments that have deleted rows. When set to `false`, the conversion falls back to the public iterator of CRoaring, which returns the same rows but decodes them one by one. Set this item to `false` only if the container walk is suspected to return wrong rows, for example after CRoaring is upgraded.
- Introduced in: -

### enable_spill_delayed_low_memory_mode

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether a query with spill enabled enters low-memory mode later. When enabled, a query ignores the memory reserved for spilling by its own operators that have not processed any data yet, and in low-memory mode, streaming pre-aggregation can use at least 2 MB for the hash table of each operator if all its aggregate functions have fixed-size states. When set to `false`, the query counts the reservation of all operators, and streaming pre-aggregation can use only as much memory as its hash table takes when the mode starts. Set this item to `false` if queries with spill enabled use too much memory. The change takes effect immediately for running queries, but operators that are already in low-memory mode stay in it with the memory they were given.
- Introduced in: -

### enable_spill_sort_events

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Enables the pipeline event scheduler for the spilling sort operators instead of poll-spinning.
- Introduced in: v4.2.0

### enable_string_prefix_zonemap

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable ZoneMap for string (CHAR/VARCHAR) columns using prefix-based min/max. For non-key string columns, the min/max values are truncated to a fixed prefix length configured by `string_prefix_zonemap_prefix_len`.
- Introduced in: -

### enable_zonemap_index_memory_page_cache

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable memory cache for zonemap index. Memory cache is recommended if you want to use zonemap indexes to accelerate scan.
- Introduced in: -

### exchange_sink_buffer_flush_threshold_bytes

- Default: 67108864
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The maximum memory that each exchange sink driver can use to buffer rows for a shuffle before they are sent. During a shuffle, the exchange sink keeps one partial chunk for each destination pipeline driver and sends it only when the chunk is full. When the total size of these partial chunks exceeds this limit, all of them are sent immediately and cleared; if the memory they still hold exceeds half of the limit, partial chunks are released until it no longer does. A value of `0` or less disables the limit.
- Introduced in: v4.2.0

### exchg_node_buffer_size_bytes

- Default: 10485760
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The maximum buffer size on the receiver end of an exchange node for each query. This configuration item is a soft limit. A backpressure is triggered when data is sent to the receiver end with an excessive speed.
- Introduced in: -

### exec_state_report_max_threads

- Default: 2
- Type: Int
- Unit: Threads
- Is mutable: Yes
- Description: Maximum number of threads for the exec-state-report thread pool. This pool is used by `ExecStateReporter` to asynchronously send non-priority execution status reports (such as fragment completion and error status) from BE to FE via RPC. The actual pool size at startup is `max(1, exec_state_report_max_threads)`. Changing this config at runtime triggers `update_max_threads` on the pool in every executor set (shared and exclusive). The pool has a fixed task queue size of 1000; report submissions are silently dropped when all threads are busy and the queue is full. Paired with `priority_exec_state_report_max_threads` for the high-priority pool. Increase this value when delayed or dropped exec-state reports are observed under high query concurrency.
- Introduced in: v4.1.0, v4.0.8, v3.5.15

### file_descriptor_cache_capacity

- Default: 16384
- Type: Int
- Unit: -
- Is mutable: No
- Description: The number of file descriptors that can be cached.
- Introduced in: -

### flamegraph_tool_dir

- Default: `${STARROCKS_HOME}/bin/flamegraph`
- Type: String
- Unit: -
- Is mutable: No
- Description: Directory of the flamegraph tool, which should contain pprof, stackcollapse-go.pl, and flamegraph.pl scripts for generating flame graphs from profile data.
- Introduced in: -

### fragment_pool_queue_size

- Default: 2048
- Type: Int
- Unit: -
- Is mutable: No
- Description: The upper limit of the query number that can be processed on each BE node.
- Introduced in: -

### fragment_pool_thread_num_max

- Default: 4096
- Type: Int
- Unit: -
- Is mutable: No
- Description: The maximum number of threads used for query.
- Introduced in: -

### fragment_pool_thread_num_min

- Default: 64
- Type: Int
- Unit: Minutes -
- Is mutable: No
- Description: The minimum number of threads used for query.
- Introduced in: -

### hdfs_client_enable_hedged_read

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Specifies whether to enable the hedged read feature.
- Introduced in: v3.0

### hdfs_client_hedged_read_threadpool_size

- Default: 128
- Type: Int
- Unit: -
- Is mutable: No
- Description: Specifies the size of the Hedged Read thread pool on your HDFS client. The thread pool size limits the number of threads to dedicate to the running of hedged reads in your HDFS client. It is equivalent to the `dfs.client.hedged.read.threadpool.size` parameter in the **hdfs-site.xml** file of your HDFS cluster.
- Introduced in: v3.0

### hdfs_client_hedged_read_threshold_millis

- Default: 2500
- Type: Int
- Unit: Milliseconds
- Is mutable: No
- Description: Specifies the number of milliseconds to wait before starting up a hedged read. For example, you have set this parameter to `30`. In this situation, if a read from a block has not returned within 30 milliseconds, your HDFS client immediately starts up a new read against a different block replica. It is equivalent to the `dfs.client.hedged.read.threshold.millis` parameter in the **hdfs-site.xml** file of your HDFS cluster.
- Introduced in: v3.0

### iceberg_metadata_table_cache_capacity

- Default: 128
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of idle Iceberg tables that the JNI scanner of Iceberg metadata tables (such as `t$files` and `t$partitions`) keeps deserialized on a BE or CN node. All scan tasks of one query share one deserialized table instead of each deserializing its own copy, which keeps the JVM heap usage independent of the number of concurrent scan tasks. A table unused for 60 seconds is released. A value less than or equal to `0` turns the sharing off for scans that start afterwards.
- Introduced in: v4.2.1

### io_coalesce_adaptive_lazy_active

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Based on the selectivity of predicates, adaptively determines whether to combine the I/O of predicate columns and non-predicate columns.
- Introduced in: v3.2

### jit_lru_cache_size

- Default: 0
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The LRU cache size for JIT compilation. It represents the actual size of the cache if it is set to greater than 0. If it is set to less than or equal to 0, the system will adaptively set the cache using the formula `jit_lru_cache_size = min(mem_limit*0.01, 1GB)` (while `mem_limit` of the node must be greater or equal to 16 GB).
- Introduced in: -

### json_flat_column_max

- Default: 100
- Type: Int
- Unit:
- Is mutable: Yes
- Description: The maximum number of sub-fields that can be extracted by Flat JSON. This parameter takes effect only when `enable_json_flat` is set to `true`.
- Introduced in: v3.3.0

### json_flat_create_zonemap

- Default: true
- Type: Boolean
- Unit:
- Is mutable: Yes
- Description: Whether to create ZoneMaps for flattened JSON sub-columns during write. This parameter takes effect only when `enable_json_flat` is set to `true`.
- Introduced in: -

### json_flat_null_factor

- Default: 0.3
- Type: Double
- Unit:
- Is mutable: Yes
- Description: The proportion of NULL values in the column to extract for Flat JSON. A column will not be extracted if its proportion of NULL value is higher than this threshold. This parameter takes effect only when `enable_json_flat` is set to `true`.
- Introduced in: v3.3.0

### json_flat_sparsity_factor

- Default: 0.3
- Type: Double
- Unit:
- Is mutable: Yes
- Description: The proportion of columns with the same name for Flat JSON. Extraction is not performed if the proportion of columns with the same name is lower than this value. This parameter takes effect only when `enable_json_flat` is set to `true`.
- Introduced in: v3.3.0

### json_max_parse_nesting_depth

- Default: 1024
- Type: Int
- Unit:
- Is mutable: Yes
- Description: The maximum object/array nesting depth accepted when parsing JSON (for example `parse_json`, `CAST AS JSON`, and JSON column ingestion). The parser recurses once per nesting level, so an unbounded depth allows a deeply nested document to overflow the thread stack and crash the BE. Input nested deeper than this value fails with a data quality error instead. A positive value sets the cap; a value of `0` or below keeps the built-in default (1024) rather than disabling the check.
- Introduced in: v4.2.0

### lake_tablet_ignore_invalid_delete_predicate

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: A boolean value to control whether ignore invalid delete predicates in tablet rowset metadata which may be introduced by logic deletion to a duplicate key table after the column name renamed.
- Introduced in: v4.0

### late_materialization_ratio

- Default: 10
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Integer ratio in range [0-1000] that controls the use of late materialization in the SegmentIterator (vector query engine). A value of `0` (or &le; 0) disables late materialization; `1000` (or &ge; 1000) forces late materialization for all reads. Values `> 0` and `< 1000` enable a conditional strategy where both late and early materialization contexts are prepared and the iterator selects behavior based on predicate filter ratios (higher values favor late materialization). When a segment contains complex metric types, StarRocks uses `metric_late_materialization_ratio` instead. If `lake_io_opts.cache_file_only` is set, late materialization is disabled.
- Introduced in: v3.2.0

### max_hdfs_file_handle

- Default: 1000
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of HDFS file descriptors that can be opened.
- Introduced in: -

### max_hdfs_scanner_num

- Default: 50
- Type: Int
- Unit: -
- Is mutable: No
- Description: Maximum number of concurrent remote scanners (HDFS, object storage, etc.) that ConnectorScanNode can run simultaneously. This value caps estimated concurrency at startup and also limits pending-scanner scheduling at runtime, controlling thread, memory, and file-handle pressure.
- Introduced in: v3.2.0

### max_memory_sink_batch_count

- Default: 20
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of Scan Cache batches.
- Introduced in: -

### max_pushdown_conditions_per_column

- Default: 1024
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of conditions that allow pushdown in each column. If the number of conditions exceeds this limit, the predicates are not pushed down to the storage layer.
- Introduced in: -

### max_scan_key_num

- Default: 1024
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of scan keys segmented by each query.
- Introduced in: -

### metric_late_materialization_ratio

- Default: 1000
- Type: Int
- Unit: -
- Is mutable: No
- Description: Controls when the late-materialization row access strategy is used for reads that include complex metric columns. Valid range: [0-1000]. `0` disables late materialization; `1000` forces late materialization for all applicable reads. Values 1–999 enable a conditional strategy where both late and early materialization contexts are prepared and chosen at runtime based on predicate/selectivity. When complex metric types exist, `metric_late_materialization_ratio` overrides the general `late_materialization_ratio`. Note: `cache_file_only` I/O mode will cause late materialization to be disabled regardless of this setting.
- Introduced in: v3.2.0

### min_file_descriptor_number

- Default: 60000
- Type: Int
- Unit: -
- Is mutable: No
- Description: The minimum number of file descriptors in the BE process.
- Introduced in: -

### object_storage_client_cache_size

- Default: 8
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of object storage clients (S3-compatible and Azure Blob) cached per client factory. The value is read on each client creation, so lowering it takes effect gradually as cached clients are evicted during subsequent creations. Values below `1` are treated as `1`.
- Introduced in: v4.1.4, v4.0.14

### object_storage_connect_timeout_ms

- Default: -1
- Type: Int
- Unit: Milliseconds
- Is mutable: No
- Description: Timeout duration to establish socket connections with object storage. `-1` indicates to use the default timeout duration of the SDK configurations.
- Introduced in: v3.0.9

### enable_poco_client_for_aws_sdk

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether to use the Poco HTTP client for the AWS SDK. `true` replaces the AWS SDK's default curl HTTP client with Poco. `false` uses the default curl client.
- Introduced in: -

### object_storage_request_timeout_ms

- Default: 10000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: How long a request to object storage may stay stalled before the client aborts and retries. This is not a deadline on the request: for the curl client it is the low speed time, the time a transfer may stay below 1 byte/s, and for the Poco client it is the socket send/receive timeout. A transfer that keeps making progress is never cut off, however long it runs. `0` disables the check; a negative value leaves the client on its own default, which on the Poco path is 60 seconds.
- Introduced in: v3.0.9

### enable_object_storage_shared_dns_cache

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether the object storage clients that use the AWS SDK's curl HTTP client share one DNS cache in the BE or CN process. Without it, each connection keeps a DNS cache of its own, so every new connection looks the endpoint up again. After a restart, the first queries open hundreds of connections within a second, and if one of these DNS queries is lost, glibc sends it again only after 5 seconds, which delays the query by about 5 seconds. With the shared cache, the requests take 8 cache shards in turn: a host is looked up once per shard, and the answer serves the connections of that shard for 60 seconds. Because each shard gets its own answer, new connections still spread over the addresses of the endpoint. Until a host has been looked up once in a shard, one request looks it up and the other requests of that shard wait for the answer. A and AAAA queries are sent as before, so both IPv4 and IPv6 endpoints work. The setting has no effect when `enable_poco_client_for_aws_sdk` is `true`. A change applies to the requests sent after it, without a restart. The metrics `object_storage_dns_lookup_total`, `object_storage_dns_slow_lookup_total`, and `object_storage_new_socket_total` show the lookups.
- Introduced in: -

### enable_object_storage_fast_retry

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to resend slow small requests to shared-data object storage at once. When `true`, the SDK's first attempt of a PutObject whose body is at most `object_storage_fast_retry_put_max_bytes`, and of a HeadObject, that starlet sends carries a short timeout over the whole request (`object_storage_fast_retry_put_timeout_ms`, `object_storage_fast_retry_head_timeout_ms`). A ranged GetObject of at most `object_storage_fast_retry_get_max_bytes` gets a limit on the time it may go without receiving a byte (`object_storage_fast_retry_get_idle_ms`) instead, so that a transfer that is slow but still receiving data is never cut. When a send with the short timeout times out, it is aborted and the same signed request is sent again at once on a new connection, without the SDK's retry back-off. At most `object_storage_fast_retry_put_short_attempts` or `object_storage_fast_retry_head_short_attempts` sends of a request carry the short timeout, and each needs a token from the budget (`object_storage_fast_retry_budget_percent`). Once they are used up or no token is left, the next send uses the usual timeouts. Each timeout adds at most one short timeout to the time of the request; the time of the next send and any wait for a free connection come on top. The SDK's own retries, multipart uploads, and the object storage clients that BE creates for external tables, unload, and backup are not affected. The object storage may still carry out an aborted PutObject after the resend. On a bucket with versioning enabled, an aborted PutObject that the object storage carried out leaves an extra version of the object with the same content; use a lifecycle rule to remove noncurrent versions. The setting has no effect when `enable_poco_client_for_aws_sdk` is `true`. A change applies to the requests sent after it, without a restart. The metric `object_storage_fast_retry_total` shows whether it takes effect.
- Introduced in: v4.2.1

### object_storage_fast_retry_put_timeout_ms

- Default: 300
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The short timeout of a PutObject that fast retry covers (see `enable_object_storage_fast_retry`). It covers the whole request: connection setup, TLS handshake, waiting for `100 Continue`, sending the body, and waiting for the response. `0` turns fast retry off for PutObject.
- Introduced in: v4.2.1

### object_storage_fast_retry_put_short_attempts

- Default: 1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The largest number of sends of a PutObject that carry the short timeout. Valid values: 1 to 3. Once these sends are used up or no token is left in the budget (`object_storage_fast_retry_budget_percent`), the next send uses the usual timeouts. Each timeout adds at most one short timeout to the time of the request; the time of the next send and any wait for a free connection come on top.
- Introduced in: v4.2.1

### object_storage_fast_retry_put_max_bytes

- Default: 1048576
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The largest PutObject body that fast retry covers. Larger uploads are sent unchanged.
- Introduced in: v4.2.1

### object_storage_fast_retry_head_timeout_ms

- Default: 300
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The short timeout of a HeadObject that fast retry covers (see `enable_object_storage_fast_retry`). `0` turns fast retry off for HeadObject.
- Introduced in: v4.2.1

### object_storage_fast_retry_head_short_attempts

- Default: 1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The largest number of sends of a HeadObject that carry the short timeout. Valid values: 1 to 3. Once these sends are used up or no token is left in the budget (`object_storage_fast_retry_budget_percent`), the next send uses the usual timeouts.
- Introduced in: v4.2.1

### object_storage_fast_retry_get_idle_ms

- Default: 2000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The longest time a ranged GetObject that fast retry covers (see `enable_object_storage_fast_retry`) may go without receiving a byte, counted from the start of the send. A send that goes longer is aborted, and the same signed request is sent again at once on a new connection. A transfer that keeps receiving bytes is never aborted, however long it takes. The check runs about once per second while no data arrives, so the abort can come up to a second later. `0` turns fast retry off for GetObject.
- Introduced in: v4.2.1

### object_storage_fast_retry_get_short_attempts

- Default: 1
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The largest number of sends of a GetObject that carry the idle limit (`object_storage_fast_retry_get_idle_ms`). Valid values: 1 to 3. Once these sends are used up or no token is left in the budget (`object_storage_fast_retry_budget_percent`), the next send uses the usual timeouts.
- Introduced in: v4.2.1

### object_storage_fast_retry_get_max_bytes

- Default: 1048576
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The largest byte range of a GetObject that fast retry covers. A resend reads the whole range again from its first byte, so a larger range costs more to resend. A GetObject without a closed byte range (`bytes=first-last`) is never covered.
- Introduced in: v4.2.1

### object_storage_fast_retry_budget_percent

- Default: 2
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The upper bound of the extra requests that fast retry sends, as a percentage of the requests of each kind (PutObject, HeadObject, GetObject) on each object storage client. When sends that time out use up this budget, requests are sent without the short timeout until enough requests complete normally, so fast retry stops by itself when the object storage is slow as a whole. Each client starts with `object_storage_fast_retry_budget_max_tokens` tokens for each kind of request, and the tokens left never exceed that number. A request takes a token before it is sent with the short timeout and gives it back if that send does not time out, so concurrent requests cannot overdraw the budget; a request that finds no token left is sent without the short timeout. Requests that complete normally earn tokens also while other sends hold tokens, so the sends that hold a token at the same time can outnumber `object_storage_fast_retry_budget_max_tokens`. A GetObject takes its token only when its idle limit runs out, to abort the send, so it holds none while it runs; without a token it is not aborted. Valid values: 0 to 100. `0` turns fast retry off.
- Introduced in: v4.2.1

### object_storage_fast_retry_budget_max_tokens

- Default: 100
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The largest number of tokens that the fast retry budget (`object_storage_fast_retry_budget_percent`) holds for each kind of request (PutObject, HeadObject, GetObject) on each object storage client, and the number of tokens that each client starts with. It bounds the extra requests that a burst of timeouts sends before the percentage takes over. A PutObject or a HeadObject holds its token while its send carries the short timeout, so many such sends in flight on one client can use up the tokens; the next ones are then sent without the short timeout and counted as `no_budget` in `object_storage_fast_retry_total`, until tokens are given back or earned again. When `no_budget` of PutObject or HeadObject grows, `expired` hints at the cause: if `expired` did not grow for a while before it, the tokens are most likely held by sends in flight, that is, more such requests are in flight at once than the budget holds, and a larger value lets them carry the short timeout too; if `no_budget` follows a run of `expired`, the timeouts most likely used up the budget and it is being earned back, as intended. A GetObject holds no token while it runs and takes one only to abort a send that went past the idle limit, so a `no_budget` of GetObject means that such a send was not aborted because earlier aborts had used up the budget; a larger value only lets a burst of timeouts abort more sends. The counters add up over the whole process for each kind of request, while each client keeps its own budget, so they are only hints. A change applies to the requests sent after it, also on the clients that exist already; requests already in flight keep the value they started with. The tokens left are the value that a request reads when it starts minus the tokens in use, that is, taken and not yet given back or earned again, and never less than 0. A change does not clear the tokens in use: with 10 of them, a value of 5 or 8 leaves no token, 12 leaves 2, and 100 leaves 90. `0` turns fast retry off.
- Introduced in: -

### parquet_late_materialization_enable

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: A boolean value to control whether to enable the late materialization of Parquet reader to improve performance. `true` indicates enabling late materialization, and `false` indicates disabling it.
- Introduced in: -

### parquet_page_index_enable

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: A boolean value to control whether to enable the pageindex of Parquet file to improve performance. `true` indicates enabling pageindex, and `false` indicates disabling it.
- Introduced in: v3.3

### parquet_reader_bloom_filter_enable

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: A boolean value to control whether to enable the bloom filter of Parquet file to improve performance. `true` indicates enabling the bloom filter, and `false` indicates disabling it. You can also control this behavior on session level using the system variable `enable_parquet_reader_bloom_filter`. Bloom filters in Parquet are maintained **at the column level within each row group**. If a Parquet file contains bloom filters for certain columns, queries can use predicates on those columns to efficiently skip row groups.
- Introduced in: v3.5

### parquet_runtime_filter_push_down_enable

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: A boolean value to control whether to evaluate join runtime filters against decoded rows inside the Parquet reader, so that non-matching rows are dropped before lazy columns are materialized. `true` indicates enabling this row-level pushdown, and `false` indicates disabling it, in which case runtime filters are only used for row group and page statistics pruning, and the row-level probe happens in the downstream scan operator instead.
- Introduced in: v4.2.0

### path_gc_check_step

- Default: 1000
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of files that can be scanned continuously each time.
- Introduced in: -

### path_gc_check_step_interval_ms

- Default: 10
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The time interval between file scans.
- Introduced in: -

### path_scan_interval_second

- Default: 86400
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: The time interval at which GC cleans expired data.
- Introduced in: -

### pipeline_connector_scan_thread_num_per_cpu

- Default: 8
- Type: Double
- Unit: -
- Is mutable: Yes
- Description: The number of scan threads assigned to Pipeline Connector per CPU core in the BE node. This configuration is changed to dynamic from v3.1.7 onwards.
- Introduced in: -

### pipeline_enable_large_column_checker

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to enable large column detection in the pipeline execution framework. When enabled, queries fail with a capacity limit error if an intermediate column reaches the chunk capacity limit in pipeline execution or spill serialization.
- Introduced in: v4.0.0

### pipeline_poller_timeout_guard_ms

- Default: -1
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: When this item is set to greater than `0`, if a driver takes longer than `pipeline_poller_timeout_guard_ms` for a single dispatch in the poller, then the information of the driver and operator is printed.
- Introduced in: -

### pipeline_prepare_thread_pool_queue_size

- Default: 102400
- Type: Int
- Unit: -
- Is mutable: No
- Description: The maximum queue lenggth of PREPARE fragment thread pool for Pipeline execution engine.
- Introduced in: -

### pipeline_prepare_thread_pool_thread_num

- Default: 0
- Type: Int
- Unit: -
- Is mutable: No
- Description: Number of threads in the pipeline execution engine PREPARE fragment thread pool. `0` indicates the value is equal to the number of system VCPU core number.
- Introduced in: -

### pipeline_prepare_timeout_guard_ms

- Default: -1
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: When this item is set to greater than `0`, if a plan fragment exceeds `pipeline_prepare_timeout_guard_ms` during the PREPARE process, a stack trace of the plan fragment is printed.
- Introduced in: -

### pipeline_scan_thread_pool_queue_size

- Default: 102400
- Type: Int
- Unit: -
- Is mutable: No
- Description: The maximum task queue length of SCAN thread pool for Pipeline execution engine.
- Introduced in: -

### case_when_selective_eval_ratio

- Default: 2
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Controls whether each `THEN` branch of a searched `CASE WHEN` is evaluated only on the rows that branch owns, instead of being evaluated over the whole chunk and having its rows picked afterwards. It only applies when the `CASE` returns a collection (ARRAY/MAP/STRUCT) or VARIANT type, where materializing a row is expensive enough to pay for compacting the branch's input rows into a sub-chunk. A branch is compacted only when `owned_rows * case_when_selective_eval_ratio < chunk_rows`, that is, when the branch owns less than `1 / case_when_selective_eval_ratio` of the chunk; a branch above the threshold is still evaluated over the whole chunk, because compacting its input would copy more than the skipped evaluation saves. Setting this item to `1` compacts every branch that does not own the whole chunk. Setting it to `0` or a negative value turns the optimization off entirely and restores the previous behavior, including the behavior change it carries: a `THEN` or `ELSE` that would raise an error is no longer evaluated when no row selects it.
- Introduced in: -

### enable_lock_free_scan_task_queue

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Controls whether `ScanExecutor` uses `LockFreeWorkGroupScanTaskQueue` for OLAP scan and connector scan task scheduling. When enabled, scan tasks are scheduled through a lock-free per-workgroup queue plus a workgroup-level coordinator, which reduces contention compared with the legacy mutex-based `WorkGroupScanTaskQueue`. Set this item to `false` to fall back to the legacy scan task queue implementation during troubleshooting or rollback.
- Introduced in: v4.2.0

### priority_exec_state_report_max_threads

- Default: 2
- Type: Int
- Unit: Threads
- Is mutable: Yes
- Description: Maximum number of threads for the high-priority exec-state-report thread pool. This pool is used by `ExecStateReporter` to asynchronously send high-priority execution status reports (such as urgent fragment failures) from BE to FE via RPC. Unlike the normal exec-state-report pool, this pool has an unbounded task queue. The actual pool size at startup is `max(1, priority_exec_state_report_max_threads)`. Changing this config at runtime triggers `update_max_threads` on the priority pool in every executor set (shared and exclusive). Paired with `exec_state_report_max_threads` for the normal pool. Increase this value when high-priority reports are delayed under heavy concurrent query loads.
- Introduced in: v4.1.0, v4.0.8, v3.5.15

### priority_queue_remaining_tasks_increased_frequency

- Default: 512
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Controls how often the BlockingPriorityQueue increases ("ages") the priority of all remaining tasks to avoid starvation. Each successful get/pop increments an internal `_upgrade_counter`; when `_upgrade_counter` exceeds `priority_queue_remaining_tasks_increased_frequency`, the queue increments every element's priority, rebuilds the heap, and resets the counter. Lower values cause more frequent priority aging (reducing starvation but increasing CPU cost due to iterating and re-heapifying); higher values reduce that overhead but delay priority adjustments. The value is a simple operation count threshold, not a time duration.
- Introduced in: v3.2.0

### python_udf_rpc_timeout_ms

- Default: 0
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The timeout for calls to a [Python UDF](../../../sql-reference/sql-functions/Python_UDF.md) worker, either a local worker or an external worker specified by `service_url`. If a worker is unreachable or stuck, the query fails when the timeout is reached instead of hanging. The timeout covers the whole call stream, so set it to a value larger than the duration of the longest UDF query. `0` means no timeout.
- Introduced in: v4.2.0

### query_cache_capacity

- Default: 536870912
- Type: Int
- Unit: Bytes
- Is mutable: No
- Description: The size of the query cache in the BE. The default size is 512 MB. The size cannot be less than 4 MB. If the memory capacity of the BE is insufficient to provision your expected query cache size, you can increase the memory capacity of the BE.
- Introduced in: -

### query_pool_spill_mem_limit_threshold

- Default: 1.0
- Type: Double
- Unit: -
- Is mutable: No
- Description: If automatic spilling is enabled, when the memory usage of all queries exceeds `query_pool memory limit * query_pool_spill_mem_limit_threshold`, intermediate result spilling will be triggered.
- Introduced in: v3.2.7

### query_scratch_dirs

- Default: `${STARROCKS_HOME}`
- Type: string
- Unit: -
- Is mutable: No
- Description: Comma-separated list of writable scratch directories used by query execution to spill intermediate data (for example, external sorts, hash joins, and other operators). Specify one or more paths separated by `;` (e.g. `/mnt/ssd1/tmp;/mnt/ssd2/tmp`). Directories should be accessible and writable by the BE process and have sufficient free space; StarRocks will pick among them to distribute spill I/O. Changes require a restart to take effect. If a directory is missing, not writable, or full, spilling may fail or degrade query performance.
- Introduced in: v3.2.0

### result_buffer_cancelled_interval_time

- Default: 300
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: The wait time before BufferControlBlock releases data.
- Introduced in: -

### runtime_filter_worker_thread_num

- Default: 4
- Type: Int
- Unit: -
- Is mutable: No
- Description: The number of threads on each BE that merge and deliver global runtime filters. All events of one runtime filter are handled by the same thread, and different runtime filters are spread over the threads. A value less than or equal to `1` uses a single thread.
- Introduced in: v4.2.0

### scan_context_gc_interval_min

- Default: 5
- Type: Int
- Unit: Minutes
- Is mutable: Yes
- Description: The time interval at which to clean the Scan Context.
- Introduced in: -

### scan_credential_refresh_rpc_timeout_ms

- Default: 10000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: The timeout of the RPC with which a scan asks its coordinator FE for renewed credentials once the credentials vended for it (Iceberg REST catalog vended credentials) are about to expire. The RPC is not retried: when it fails or times out, the scan keeps its current credentials and asks again a minute later. A value less than or equal to `0` turns the renewal off for scans that start afterwards, which then keep the credentials they were deployed with.
- Introduced in: v4.2.1

### scanner_row_num

- Default: 16384
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum row count returned by each scan thread in a scan.
- Introduced in: -

### scanner_thread_pool_queue_size

- Default: 102400
- Type: Int
- Unit: -
- Is mutable: No
- Description: The number of scan tasks supported by the storage engine.
- Introduced in: -

### scanner_thread_pool_thread_num

- Default: 48
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The number of threads which the storage engine used for concurrent storage volume scanning. All threads are managed in the thread pool.
- Introduced in: -

### shared_scan_output_chunk_batch_size

- Default: 8
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: For shared scans only, the number of consecutive chunks that a scan sends to the same consumer before it moves on to the next consumer. A larger value lets a consumer process several chunks at a time and reduces pipeline scheduling overhead. `1` sends the chunks to the consumers one at a time in turn. The value is read when a query fragment starts, so a change applies only to queries that start afterwards.
- Introduced in: v4.2.0

### spill_max_dir_bytes_ratio

- Default: 0.5
- Type: Double
- Unit: -
- Is mutable: Yes
- Description: The maximum proportion of disk capacity that a spill directory (`spill_local_storage_dir`) can use when it is on the same disk as a storage path (`storage_root_path`). The default value `0.5` means intermediate result spilling can use up to 50% of that disk's capacity. A spill directory on a separate disk is not subject to this limit. This value is read when the BE starts, so a change takes effect only after a restart.
- Introduced in: v3.2.0

### string_prefix_zonemap_prefix_len

- Default: 16
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Prefix length used for string ZoneMap min/max when `enable_string_prefix_zonemap` is enabled.
- Introduced in: -

### jvm_call_thread_pool_size

- Default: 4
- Type: Int
- Unit: Threads
- Is mutable: No
- Description: Sets the size of the JVM call PriorityThreadPool used for internal JNI work that must run on pthreads, such as HDFS/libhdfs close and stat operations and JNI global reference cleanup. This pool is separate from `udf_thread_pool_size` so generic JVM work does not compete with Java UDF execution.
- Introduced in: v4.2.0

### udf_thread_pool_size

- Default: 1
- Type: Int
- Unit: Threads
- Is mutable: No
- Description: Sets the size of the Java UDF call PriorityThreadPool owned by JavaEnv (used for executing Java UDF-related tasks). The value is used as the pool thread count and also as the pool queue capacity when constructing the thread pool (PriorityThreadPool("udf", thread_num, queue_size)). Increase to allow more concurrent Java UDF executions; keep small to avoid excessive CPU and memory contention.
- Introduced in: v3.2.0

### update_memory_limit_percent

- Default: 60
- Type: Int
- Unit: Percent
- Is mutable: Yes
- Description: Fraction of the BE process memory reserved for update-related memory and caches. During startup `RuntimeEnv` computes the `MemTracker` for updates as process_mem_limit * clamp(update_memory_limit_percent, 0, 100) / 100. `UpdateManager` also uses this percentage to size its primary-index/index-cache capacity (index cache capacity = RuntimeEnv::process_mem_limit * update_memory_limit_percent / 100). When this value is changed at runtime, the update `MemTracker` limit, the primary index cache capacity, and the derived limits of the update state, compaction state, and primary index block caches are recalculated. Decreasing this value evicts unused primary index cache entries immediately, but memory that is in use is released only after the running loads and compactions finish. Increasing this value gives more memory to update/primary-index paths (reducing memory available for other pools); decreasing it reduces update memory and cache capacity. Values are clamped to the range 0–100.
- Introduced in: v3.2.0

### enable_vector_index_block_cache

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to cache IVFPQ indexes by inverted-list block. When enabled, StarRocks loads and caches only the IVFPQ blocks needed by a query. When disabled, it caches the whole IVFPQ index file. This configuration does not change HNSW caching. The default value is changed from `true` to `false` in v4.2.0.
- Introduced in: -

### config_vector_index_build_concurrency

- Default: 8
- Type: Int
- Unit: Threads
- Is mutable: Yes
- Description: Number of OpenMP threads used by each vector index build. StarRocks clamps the effective value to at least `1`. Together with `vector_index_build_max_cpu_ratio`, this item also determines the size of the asynchronous vector index build thread pool.
- Introduced in: -

### config_vector_index_default_build_threshold

- Default: 10000
- Type: Int
- Unit: Rows
- Is mutable: Yes
- Description: Default minimum number of rows in a Segment required to build a vector index. The index property `index_build_threshold` overrides this value. For IVFPQ, the effective threshold is at least `nlist` so that the index has enough rows for training.
- Introduced in: -

### vector_index_build_max_cpu_ratio

- Default: 0.5
- Type: Double
- Unit: Ratio
- Is mutable: Yes
- Description: Target fraction of BE/CN CPU cores available to asynchronous vector index builds. The build CPU budget is `max(2, floor(cpu_cores * value))`, and the build pool size is derived from this budget and `config_vector_index_build_concurrency`. Because the minimum budget is `2`, small machines or small ratios can exceed the configured fraction.
- Introduced in: v4.2.0

### enable_vector_adaptive_search

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Master switch for adaptive `ef_search` scaling on HNSW vector indexes. When enabled, BE scales the effective `ef_search` per segment based on its row count, so recall is preserved when compaction enlarges segments without forcing manual `ef_search` retuning. Set to `false` to disable scaling and use the user-supplied `ef_search` literally.
- Introduced in: v4.2.0
### vector_query_cache_capacity

- Default: `20%`
- Type: String
- Unit: Bytes, with unit suffix (`K`/`M`/`G`/`T`) or percentage of BE `mem_limit` (`%`)
- Is mutable: Yes
- Description: Total capacity of the SR-owned vector index cache, which holds HNSW whole-index entries and IVF-PQ per-list block entries (when `enable_vector_index_block_cache=true`) in a single LRU. Applied at BE startup and on every HTTP `/api/update_config` call. Accepts absolute bytes (e.g. `4294967296`), units (`4G`, `512M`), or a percentage of the BE process memory limit (`20%`). **Behavior change in v4.2.0:** prior versions accepted only an absolute byte count (default 512MB); upgrading without changing this config will resize the cache to 20% of BE memory.
- Introduced in: v3.4.0

### enable_vector_index_cache_on_build

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether building a vector index also inserts the index it just built into the vector index cache sized by `vector_query_cache_capacity`. Disabled by default, because the cache is sized for the query working set: letting loads and compactions push freshly built indexes into it evicts entries that running queries depend on, in exchange for warming indexes that may never be queried. The query path still populates the cache on demand the first time an index is read. Enable this only when index build and queries run on the same node and newly built data is queried immediately, to save that first read-back of the index file. A change takes effect for index builds started after it.
- Introduced in: v4.2.0

### vector_index_cache_expire_sec

- Default: 900
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: Idle time before an unused vector index cache entry expires. The timer starts when the last cache handle is released, and a cache hit refreshes it when that handle is later released. Entries pinned by running queries are not removed. IVF-PQ list blocks are released together with their owning index entry and do not have independent TTLs. Values less than or equal to `0` disable expiration. A runtime change applies to subsequent handle releases and does not rewrite existing entry deadlines.
- Introduced in: v4.2.0

### enable_vector_index_cache_async_load_on_miss

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether a top-level vector index cache miss makes the current query fall back to brute-force search while the index is loaded into the cache in the background. Concurrent misses for the same index share one background load and continue to use brute-force search until the index is ready. When this item is `false`, a cache miss loads the index synchronously, but only when the query searches the index: if the filters leave few enough candidates for StarRocks to score them exactly (no more than the query `k`, or no more than the `vector_index_brute_selectivity_threshold` fraction of the Segment), the query does not load the index into the cache. Enable it only when the expected cold-load latency is higher than the brute-force search cost and the cache has enough capacity for the query working set. A runtime change affects vector index readers initialized after the change.
- Introduced in: v4.2.0

### vector_index_cache_async_load_threads

- Default: 8
- Type: Int
- Unit: Threads
- Is mutable: No
- Description: Maximum number of workers in the vector index cache background-load thread pool. Workers are created on demand and retire after being idle for 60 seconds. Values less than or equal to `0` are adjusted to `1`. This item is read when StorageEnv initializes and requires a BE/CN restart to change.
- Introduced in: v4.2.0

### vector_index_cache_loading_wait_timeout_ms

- Default: 5000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: Maximum time that each synchronous cache caller waits for an in-progress vector index load. When the wait times out, the caller receives a cache miss so the query path can fall back to brute-force search. The existing loader is not canceled and continues loading the index in the background. Each later caller starts its own wait with the configured timeout. Values less than or equal to `0` disable waiting. A runtime change applies to subsequent waits.
- Introduced in: v4.2.0

### vector_adaptive_ef_alpha

- Default: 1.0
- Type: Double
- Unit: -
- Is mutable: Yes
- Description: Growth slope for adaptive `ef_search`. The scaling factor is `1 + alpha * log2(segment_rows / vector_adaptive_ef_baseline_rows)`. Higher values raise recall more aggressively at the cost of higher CPU per query; lower values trim CPU at the cost of recall on large segments. Effective only when `enable_vector_adaptive_search` is true and `segment_rows > vector_adaptive_ef_baseline_rows`.
- Introduced in: v4.2.0

### vector_adaptive_ef_baseline_rows

- Default: 300000
- Type: Int
- Unit: Rows
- Is mutable: Yes
- Description: Segment row count below which adaptive `ef_search` does not scale. Segments with fewer rows than this threshold use the user-supplied `ef_search` directly; segments above this threshold receive a higher effective `ef_search` to compensate for the larger HNSW graph. Effective only when `enable_vector_adaptive_search` is true.
- Introduced in: v4.2.0

### vector_adaptive_ef_cap

- Default: 8.0
- Type: Double
- Unit: -
- Is mutable: Yes
- Description: Upper bound on the adaptive `ef_search` multiplier. Caps the worst-case CPU and latency cost of the scaling formula even on extremely large segments. Effective only when `enable_vector_adaptive_search` is true.
- Introduced in: v4.2.0

### vector_index_brute_selectivity_threshold

- Default: 0.01
- Type: Double
- Unit: Ratio
- Is mutable: Yes
- Description: Selectivity threshold for routing a filtered vector query to exact scoring instead of a filtered HNSW traversal. It applies when scalar filters, delete conditions, or inverted index (full-text) filters narrow the candidates. If the matched rows are no more than this fraction of the Segment, StarRocks scores the filtered candidates directly. Set to `0` to disable this ratio check. The separate short circuit for a candidate count no greater than the query `k` remains enabled.
- Introduced in: v4.2.0

### enable_vector_index_topk_underfill_fallback

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to use exact brute-force scoring to protect top-k vector searches from underfilled results. When this parameter is `true`, StarRocks routes a query to exact scoring if a predicate or runtime filter is evaluated after the per-Segment ANN search, and rescans matched candidates exactly if a pre-filtered ANN search returns fewer rows than `min(k, matched candidate count)`. When it is `false`, StarRocks keeps the ANN physical plan even when some predicates or runtime filters must be evaluated later, and returns pre-filtered ANN results without the count-based fallback; either case can return fewer than `k` rows. The count-based fallback applies only to top-k searches, not to range searches, where fewer results can legitimately mean that no more candidates satisfy the requested radius.
- Introduced in: v4.2.0

### vector_index_build_flush_threshold_rows

- Default: 262144
- Type: Int
- Unit: Rows
- Is mutable: Yes
- Description: Maximum rows held in each vector index builder's staging buffer before the rows are added to the in-memory index. This bounds the staging-buffer memory used when building HNSW Flat indexes, but does not limit the trained index itself. Set to `0` to disable intermediate flushing and buffer the whole Segment.
- Introduced in: v4.2.0

### vector_index_cosine_backend

- Default: l2
- Type: String
- Unit: -
- Is mutable: No
- Description: The implementation used to build HNSW indexes without quantization (Flat) and IVF indexes that use cosine similarity. Valid values: `l2` and `inner_product`. `l2` keeps the index format used before v4.2.0. Quantized HNSW indexes that use cosine similarity always use `inner_product`.
- Introduced in: v4.2.0

### vector_chunk_size

- Default: 4096
- Type: Int
- Unit: Rows
- Is mutable: No
- Description: The number of rows per vectorized chunk (batch) used throughout the execution and storage code paths. This value controls Chunk and RuntimeState batch_size creation, affects operator throughput, memory footprint per operator, spill and sort buffer sizing, and I/O heuristics (for example, ORC writer natural write size). Increasing it can improve CPU and I/O efficiency for wide/CPU-bound workloads but raises peak memory usage and can increase latency for small-result queries. Tune only when profiling shows batch-size is a bottleneck; otherwise keep the default for balanced memory and performance.
- Introduced in: v3.2.0

## Loading and unloading

### clear_transaction_task_worker_count

- Default: 1
- Type: Int
- Unit: -
- Is mutable: No
- Description: The number of threads used for clearing transaction.
- Introduced in: -

### column_mode_partial_update_insert_batch_size

- Default: 4096
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Batch size for column mode partial update when processing inserted rows. If this item is set to `0` or negative, it will be clamped to `1` to avoid infinite loop. This item controls the number of newly inserted rows processed in each batch. Larger values can improve write performance but will consume more memory.
- Introduced in: v3.5.10, v4.0.2

### partial_update_memory_limit_per_worker

- Default: 2147483648
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: Maximum memory per worker thread for partial update operations. Controls the memory footprint of individual worker threads when processing partial updates.
- Introduced in: -

### lake_pk_column_mode_spill_min_source_segments

- Default: 32
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The minimum number of source segments that the update files of a column-mode partial update on a shared-data Primary Key table must each have rows of, on average weighted by their rows, before the update rows are partitioned by source segment into local spill files under `spill_local_storage_dir` and then applied. All such updates running at the same time may take at most half of the space that is left in the directory with the least space left, counting both its quota and the free space of its disk. An update that does not fit, or that fails while it is spilled or read back, is applied without spilling. When the update is spilled, each update file is read from object storage once per column batch and every source segment reads only its own rows from local disk. Below this number, or when the value is 0 or negative, every source segment re-reads every update file it has rows in, which is slow when the rows of an update file are spread over many segments. Below the default, spilling costs more than the reads from object storage it saves. Update files that each fall into a single source segment are never spilled by default, because the re-read already reads them once. The number counts source segments, not the ranges a segment is applied in: a large source segment is applied in several ranges bounded by `partial_update_memory_limit_per_worker`, and each range re-reads the update files. Set this item to a smaller value, down to 1 to always spill, to cover that case as well. The rows buffered by the partition pass are bounded by `lake_pk_column_mode_spill_buffer_bytes`.
- Introduced in: v4.2.1

### lake_pk_column_mode_spill_buffer_bytes

- Default: 67108864
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: Maximum size of the rows the partition pass of a column-mode partial update buffers before flushing them to the spill file. A value smaller than 1 MB is treated as 1 MB, and a value larger than 1 GB as 1 GB. The buffered rows are flushed as soon as they exceed this value, also in the middle of a batch read from an update file, so they exceed it by at most one row plus the spare capacity of the buffers. During a flush the pass also holds the serialized copy of the buffer, so its peak memory is about twice the buffered bytes, which can themselves reach twice this value while a large buffer grows, plus the batch of rows being read from the update file and the routing entries of that update file (12 bytes per row). When the rows are read back, each source segment task holds one flushed record both as read and as decoded, up to about twice this value when a single source segment takes most of a flush, plus the rows of one update file that belong to that segment and their sorted copy, and these tasks run in parallel. See `lake_pk_column_mode_spill_min_source_segments`.
- Introduced in: v4.2.1

### enable_load_spill_parallel_merge

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Specifies whether to enable parallel spill merge within a single tablet. Enabling this can improve the performance of spill merge during data loading.
- Introduced in: -

### enable_parallel_memtable_finalize

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Specifies whether to enable parallel memtable finalize when loading data to lake tables (shared-data mode). When enabled, the memtable finalize operation (sort/aggregate) is moved from the write thread to the flush thread, allowing the write thread to continue inserting data into a new memtable while the previous one is being finalized and flushed in parallel. This can significantly improve load throughput by overlapping CPU-intensive finalize operations with I/O-bound flush operations. Note that this optimization is automatically disabled when auto-increment columns need to be filled, as auto-increment ID assignment must happen before the memtable is submitted for flush.
- Introduced in: -

### allow_list_object_for_random_bucketing_on_cache_miss

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Controls whether to allow object-storage LIST fallback when lake metadata cache misses during random bucketing size checks. `true` means fallback to LIST metadata files to compute base size (historical behavior, more accurate size estimation). `false` means skip LIST and use `base_size = 0`, which reduces LIST object requests but may delay immutable marking due to less accurate size estimation.
- Introduced in: 4.1.0, 4.0.7, 3.5.15

### enable_check_char_bytes_after_nul

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether a load rejects a row whose CHAR value has a byte other than NUL (0x00) after its first NUL byte, for example `'b\0x'`. A CHAR value ends at its first NUL byte. When this item is `false`, a load keeps the bytes before the first NUL and drops the rest. When it is `true`, such a row is filtered out as a row with invalid data, and `max_filter_ratio` (for INSERT, `enable_insert_strict` and `insert_max_filter_ratio`) decides whether the load fails. A value whose bytes after the first NUL are all NUL is accepted whether this item is `true` or `false`, as long as it fits the column length, and those NUL bytes are dropped. This item applies to INSERT, Stream Load, Broker Load, Routine Load, `FILES()`, and Pipe. It does not apply to Spark Load. Each BE or CN uses its own value. A change takes effect for the data validated after it, so a load that runs during the change can check part of its data with the old value and the rest with the new one.
- Introduced in: -

### enable_simd_csv

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether the CSV reader uses SIMD instructions when it splits rows of CSV data into fields. This item affects only the parsing speed of CSV data; the parsed rows are the same with either value. A change takes effect for data files and Stream Load jobs that are opened after the change.
- Introduced in: -

### enable_stream_load_verbose_log

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Specifies whether to log the HTTP requests and responses for Stream Load jobs.
- Introduced in: v2.5.17, v3.0.9, v3.1.6, v3.2.1

### flush_thread_num_per_store

- Default: 2
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Number of threads that are used for flushing MemTable in each store.
- Introduced in: -

### lake_flush_thread_num_per_store

- Default: 0
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Number of threads that are used for flushing MemTable in each store in a shared-data cluster. 
When this value is set to `0`, the system uses twice of the CPU core count as the value.
When this value is set to less than `0`, the system uses the product of its absolute value and the CPU core count as the value.
- Introduced in: v3.1.12, 3.2.7

### load_data_reserve_hours

- Default: 4
- Type: Int
- Unit: Hours
- Is mutable: No
- Description: The reservation time for the files produced by small-scale loadings.
- Introduced in: -

### load_error_log_reserve_hours

- Default: 48
- Type: Int
- Unit: Hours
- Is mutable: Yes
- Description: The time for which data loading logs are reserved.
- Introduced in: -

### load_sink_close_thread_pool_num_max

- Default: 64
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of threads that run the final close of load sinks. In a shared-data cluster this close writes the combined transaction log to object storage; running it in this pool keeps a slow write from blocking the pipeline poller and the pipeline execution threads. When all threads are busy, further closes wait in the queue of the pool, which has no size limit, so no close is dropped. Values must be greater than 0. This limit can be changed at runtime without restarting the BE or CN. Lowering the limit does not interrupt closes already running. One worker is prestarted and retained while idle; additional workers can exit after 500 ms of idle time.
- Introduced in: -

### enable_put_combinded_txn_log_parallel

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Whether to write the combined transaction logs of a load in parallel in a shared-data cluster. When the load sink closes, it writes one combined transaction log for each partition the load touched to object storage. When this item is set to `true`, these writes run concurrently in a dedicated thread pool, whose size is capped by `put_combined_txn_log_thread_pool_num_max` (default `64`). When it is set to `false`, the partitions are written one after another. In both cases the load waits for all writes to finish, and fails if any write fails.
- Introduced in: -

### put_combined_txn_log_thread_pool_num_max

- Default: 64
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of threads in the thread pool that writes combined transaction logs to object storage in a shared-data cluster. When `enable_put_combinded_txn_log_parallel` is set to `true`, the combined transaction logs of the partitions that a load touched are written concurrently in this pool. When all threads are busy, further writes wait in the queue of the pool, which has no size limit. This limit can be changed at runtime without restarting the BE or CN. A value less than or equal to `0` is treated as `1`. Lowering the limit does not interrupt writes already running. Idle threads exit after 500 ms.
- Introduced in: -

### enable_rejected_record_sync

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Feature flag for the rejected records sync daemon. When true, the BE-resident `RejectedRecordSyncDaemon` scans per-fragment JSON Lines files produced by `RejectedRecordWriter` and batch-ships them to the `_statistics_.rejected_records` system table via merge-commit Stream Load. Defaults to false during the phased rollout so a cluster upgrading to a binary that contains the daemon does not start writing to the new system table until the operator explicitly opts in.
- Introduced in: v4.2.0

### rejected_record_sync_interval_sec

- Default: 30
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: How often the `RejectedRecordSyncDaemon` wakes to scan local JSON Lines files. A tick with no new files is a no-op. Smaller values reduce the latency with which rejected rows become queryable in `_statistics_.rejected_records`; larger values reduce filesystem pressure.
- Introduced in: v4.2.0

### rejected_record_sync_max_batch_rows

- Default: 10000
- Type: Int
- Unit: Rows
- Is mutable: Yes
- Description: Row cap on a single merge-commit Stream Load batch. Enforced per-line while the daemon concatenates files, so a single giant file still obeys the cap; larger backlogs are split across consecutive ticks. The cap bounds Stream Load transaction size so one oversized flush cannot back-pressure unrelated loads.
- Introduced in: v4.2.0

### rejected_record_sync_max_batch_bytes

- Default: 33554432 (32 MiB)
- Type: Int64
- Unit: Bytes
- Is mutable: Yes
- Description: Byte cap on the Stream Load payload the daemon assembles per post. Enforced together with `rejected_record_sync_max_batch_rows` so loads with very wide rows or very long error messages cannot build a multi-gigabyte payload in memory. When the cap is hit mid-file the daemon commits the current batch and starts a fresh payload; the file is retained until all of its rows have shipped. Keep at or below the FE's `streaming_load_max_mb` to avoid FE-side rejection.
- Introduced in: v4.2.0

### rejected_record_sync_max_backoff_sec

- Default: 600
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: Upper bound on the tick interval when `post_to_stream_load` has been failing persistently. The daemon doubles its sleep after every failed tick (`rejected_record_sync_interval_sec << consecutive_failures`) until this cap is reached, then holds there until a tick succeeds. Prevents a multi-hour FE outage from producing one log line + one `_sync_failures` increment every `rejected_record_sync_interval_sec` seconds. A `Uninitialized` status ("master FE not yet known") never advances the backoff counter.
- Introduced in: v4.2.0

### rejected_record_local_retention_hours

- Default: 24
- Type: Int
- Unit: Hours
- Is mutable: Yes
- Description: Maximum age for per-fragment JSON Lines files before the daemon garbage-collects them. Intended as a last-resort cap: sync failures normally retry on every tick, but a misconfigured cluster (FE unreachable, system table dropped, auth broken) cannot slowly fill the store path when this setting is in effect.
- Introduced in: v4.2.0

### rejected_record_sync_post_timeout_sec

- Default: 60
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: Per-request timeout for the daemon's Stream Load PUT to the FE. Merge-commit batches can briefly sit in the FE-side commit queue while other BEs' concurrent posts coalesce into the same transaction, so this is intentionally set looser than the default query timeout.
- Introduced in: v4.2.0

### load_process_max_memory_limit_bytes

- Default: 107374182400
- Type: Int
- Unit: Bytes
- Is mutable: No
- Description: The maximum size limit of memory resources that can be taken up by all load processes on a BE node.
- Introduced in: -

### load_spill_memory_usage_per_merge

- Default: 1073741824
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The maximum memory usage per merge operation during spill merge. Default is 1 GB (1073741824 bytes). This parameter controls the memory consumption of individual merge tasks during data loading spill merge to prevent excessive memory usage.
- Introduced in: -

### max_consumer_num_per_group

- Default: 3
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of consumers in a consumer group of Routine Load.
- Introduced in: -

### max_runnings_transactions_per_txn_map

- Default: 100
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of transactions that can run concurrently in each partition.
- Introduced in: -

### number_tablet_writer_threads

- Default: 0
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The number of tablet writer threads used in ingestion, such as Stream Load, Broker Load and Insert. When the parameter is set to less than or equal to 0, the system uses half of the number of CPU cores, with a minimum of 16. When the parameter is set to greater than 0, the system uses that value. This configuration is changed to dynamic from v3.1.7 onwards.
- Introduced in: -

### push_worker_count_high_priority

- Default: 3
- Type: Int
- Unit: -
- Is mutable: No
- Description: The number of threads used to handle a load task with HIGH priority.
- Introduced in: -

### push_worker_count_normal_priority

- Default: 3
- Type: Int
- Unit: -
- Is mutable: No
- Description: The number of threads used to handle a load task with NORMAL priority.
- Introduced in: -

### streaming_load_max_batch_size_mb

- Default: 100
- Type: Int
- Unit: MB
- Is mutable: Yes
- Description: The maximum size of a JSON file that can be streamed into StarRocks.
- Introduced in: -

### streaming_load_max_mb

- Default: 102400
- Type: Int
- Unit: MB
- Is mutable: Yes
- Description: The maximum size of a file that can be streamed into StarRocks. From v3.0, the default value has been changed from `10240` to `102400`.
- Introduced in: -

### streaming_load_rpc_max_alive_time_sec

- Default: 1200
- Type: Int
- Unit: Seconds
- Is mutable: No
- Description: The RPC timeout for Stream Load.
- Introduced in: -

### transaction_publish_version_thread_pool_num_min

- Default: 0
- Type: Int
- Unit: Threads
- Is mutable: Yes
- Description: Minimum number of threads in the Publish Version thread pool. The pool can shrink to this value when idle. `0` means no fixed lower bound.
- Introduced in: -

### transaction_publish_version_thread_pool_idle_time_ms

- Default: 60000
- Type: Int
- Unit: Milliseconds
- Is mutable: No
- Description: The idle time before a thread is reclaimed by the Publish Version thread pool.
- Introduced in: -

### transaction_publish_version_worker_count

- Default: 0
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of threads used to publish a version. When this value is set to less than or equal to `0`, the system uses the CPU core count as the value, so as to avoid insufficient thread resources when import concurrency is high but only a fixed number of threads are used. From v2.5, the default value has been changed from `8` to `0`.
- Introduced in: -

### use_mmap_allocate_chunk

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether to use anonymous mmap (`MAP_ANONYMOUS | MAP_PRIVATE`) for chunk allocation. When enabled, many VM mappings are created; you must raise `vm.max_map_count` (e.g., `echo 262144 > /proc/sys/vm/max_map_count`) and set a large `chunk_reserved_bytes_limit`, otherwise frequent map/unmap operations will cause severe performance degradation.
- Introduced in: v3.2.0

### wasm_udf_call_timeout_ms

- Default: 300000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: How long one call into a [WebAssembly UDF](../../../sql-reference/sql-functions/Wasm_UDF.md), which evaluates one batch of rows, can run. A call that runs longer is stopped, and the query fails. `0` means no limit.
- Introduced in: -

### wasm_udf_compile_thread_num

- Default: 2
- Type: Int
- Unit: -
- Is mutable: No
- Description: How many [WebAssembly UDF](../../../sql-reference/sql-functions/Wasm_UDF.md) modules a BE can compile at the same time. A query that calls a module not compiled yet waits for it before it starts. Each module also compiles its functions in parallel on threads of its own.
- Introduced in: -

### wasm_udf_disk_cache_mb

- Default: 4096
- Type: Int
- Unit: MB
- Is mutable: Yes
- Description: How much disk space a BE uses, in the directory of `user_function_dir`, to keep the compiled code of [WebAssembly UDF](../../../sql-reference/sql-functions/Wasm_UDF.md) modules, so that it does not compile them again after a restart. When the cache is full, the modules used least recently are removed. `0` turns the disk cache off.
- Introduced in: -

### wasm_udf_max_memory_mb

- Default: 1024
- Type: Int
- Unit: MB
- Is mutable: Yes
- Description: The most memory that one instance of a [WebAssembly UDF](../../../sql-reference/sql-functions/Wasm_UDF.md) can use. Each pipeline driver that evaluates a WebAssembly UDF uses its own instance. When the UDF needs more memory, the query fails. A change applies to instances created after it.
- Introduced in: -

### wasm_udf_module_cache_mb

- Default: 1024
- Type: Int
- Unit: MB
- Is mutable: Yes
- Description: How much memory a BE uses to keep the compiled code of [WebAssembly UDF](../../../sql-reference/sql-functions/Wasm_UDF.md) modules for later queries. When the cache is full, the modules used least recently are dropped; a module that a running query uses stays loaded until the query finishes.
- Introduced in: -

### write_buffer_size

- Default: 104857600
- Type: Int
- Unit: Bytes
- Is mutable: Yes
- Description: The buffer size of MemTable in the memory. This configuration item is the threshold to trigger a flush.
- Introduced in: -

### broker_write_timeout_seconds

- Default: 30
- Type: int
- Unit: Seconds
- Is mutable: No
- Description: Timeout (in seconds) used by backend broker operations for write/IO RPCs. The value is multiplied by 1000 to produce millisecond timeouts and is passed as the default timeout_ms to BrokerFileSystem and BrokerServiceConnection instances (e.g., file export and snapshot upload/download). Increase this when brokers or network are slow or when transferring large files to avoid premature timeouts; decreasing it may cause broker RPCs to fail earlier. This value is defined in common/config and is applied at process start (not dynamically reloadable).
- Introduced in: v3.2.0

### enable_load_channel_rpc_async

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: When enabled, handling of load-channel open RPCs (for example, `PTabletWriterOpen`) is offloaded from the BRPC worker to a dedicated thread pool: the request handler creates a `ChannelOpenTask` and submits it to the internal `_async_rpc_pool` instead of running `LoadChannelMgr::_open` inline. This reduces work and blocking inside BRPC threads and allows tuning concurrency via `load_channel_rpc_thread_pool_num` and `load_channel_rpc_thread_pool_queue_size`. If the thread pool submission fails (when pool is full or shut down), the request is canceled and an error status is returned. The pool is shut down on `LoadChannelMgr::close()`, so consider capacity and lifecycle when you want to enable this feature so as to avoid request rejections or delayed processing.
- Introduced in: v3.5.0

### enable_load_chunk_all_null_encoding

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: Whether this BE takes part in the compact encoding of all-NULL columns on the tablet sink RPC, the hop on which a load routes rows to the BE that holds the target tablet. When enabled, a receiving BE advertises support for the encoding in its tablet writer open response, and a sending BE that sees the advertisement sends a row count in place of the payload of any column whose rows are all NULL, rather than a null flag and an offset for every row. This mainly helps wide tables in which most columns hold no data, and reduces both the bytes sent on this hop and the serialization work on either end. The encoding is used only when both ends of the RPC agree on it, so a mixed-version cluster or a downgrade falls back to the original layout automatically. Set this to `false` on either the sending or the receiving BE to turn the encoding off for loads that pass through that node. This item is not dynamically configurable: a receiving BE uses it both to advertise support and to decide whether to apply the encoding a sender declares, and changing it at runtime would leave those two decisions inconsistent.
- Introduced in: v4.2.0

### enable_load_diagnose

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: When enabled, StarRocks will attempt an automated load diagnosis from BE OlapTableSink/NodeChannel after a brpc timeout matching "[E1008]Reached timeout". The code creates a `PLoadDiagnoseRequest` and sends an RPC to the remote LoadChannel to collect a profile and/or stack trace (controlled by `load_diagnose_rpc_timeout_profile_threshold_ms` and `load_diagnose_rpc_timeout_stack_trace_threshold_ms`). The diagnose RPC uses `load_diagnose_send_rpc_timeout_ms` as its timeout. Diagnosis is skipped if a diagnose request is already in progress. Enabling this produces additional RPCs and profiling work on target nodes; disable on sensitive production workloads to avoid extra overhead.
- Introduced in: v3.5.0

### enable_load_segment_parallel

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: When enabled, rowset segment loading and rowset-level reads are performed concurrently using StarRocks background thread pools (ExecEnv::load_segment_thread_pool and ExecEnv::load_rowset_thread_pool). Rowset::load_segments and TabletReader::get_segment_iterators submit per-segment or per-rowset tasks to these pools, falling back to serial loading and logging a warning if submission fails. Enable this to reduce read/load latency for large rowsets at the cost of increased CPU/IO concurrency and memory pressure. Note: parallel loading can change the load completion order of segments and therefore prevents partial compaction (code checks `_parallel_load` and disables partial compaction when enabled); consider implications for operations that rely on segment order.
- Introduced in: v3.3.0, v3.4.0, v3.5.0

### enable_streaming_load_thread_pool

- Default: true
- Type: Boolean
- Unit: -
- Is mutable: Yes
- Description: Controls whether streaming load scanners are submitted to the dedicated streaming load thread pool. When enabled and a query is a LOAD with `TLoadJobType::STREAM_LOAD`, ConnectorScanNode submits scanner tasks to the `streaming_load_thread_pool` (which is configured with INT32_MAX threads and queue sizes, i.e. effectively unbounded). When disabled, scanners use the general `thread_pool` and its `PriorityThreadPool` submission logic (priority computation, try_offer/offer behavior). Enabling isolates streaming-load work from regular query execution to reduce interference; however, because the dedicated pool is effectively unbounded, enabling may increase concurrent threads and resource usage under heavy streaming-load traffic. This option is on by default and typically does not require modification.
- Introduced in: v3.2.0

### es_http_timeout_ms

- Default: 5000
- Type: Int
- Unit: Milliseconds
- Is mutable: No
- Description: HTTP connection timeout (in milliseconds) used by the ES network client in ESScanReader for Elasticsearch scroll requests. This value is applied via network_client.set_timeout_ms() before sending subsequent scroll POSTs and controls how long the client waits for an ES response during scrolling. Increase this value for slow networks or large queries to avoid premature timeouts; decrease to fail faster on unresponsive ES nodes. This setting complements `es_scroll_keepalive`, which controls the scroll context keep-alive duration.
- Introduced in: v3.2.0

### es_index_max_result_window

- Default: 10000
- Type: Int
- Unit: -
- Is mutable: No
- Description: Limits the maximum number of documents StarRocks will request from Elasticsearch in a single batch. StarRocks sets the ES request batch size to min(`es_index_max_result_window`, `chunk_size`) when building `KEY_BATCH_SIZE` for the ES reader. If an ES request exceeds the Elasticsearch index setting `index.max_result_window`, Elasticsearch returns HTTP 400 (Bad Request). Adjust this value when scanning large indexes or increase the ES `index.max_result_window` on the Elasticsearch side to permit larger single requests.
- Introduced in: v3.2.0

### ignore_load_tablet_failure

- Default: false
- Type: Boolean
- Unit: -
- Is mutable: No
- Description: When this item is set to `false`, the system will treat any tablet header load failures (non-NotFound and non-AlreadyExist errors) as fatal: the code logs the error and calls LOG(FATAL) to stop the BE process. When it is set to `true`, the BE continues startup despite such per-tablet load errors — failed tablet IDs are recorded and skipped while successful tablets are still loaded. Note that this parameter does NOT suppress fatal errors from the RocksDB meta scan itself, which always cause the process to quit.
- Introduced in: v3.2.0

### load_channel_abort_clean_up_delay_seconds

- Default: 600
- Type: Int
- Unit: Seconds
- Is mutable: Yes
- Description: Controls how long (in seconds) the system keeps the load IDs of aborted load channels before removing them from `_aborted_load_channels`. When a load job is cancelled or fails, the load ID stays recorded so any late-arriving load RPCs can be rejected immediately; once the delay expires, the entry is cleaned during the periodic background sweep (minimum sweep interval is 60 seconds). Setting the delay too low risks accepting stray RPCs after an abort, while setting it too high may retain state and consume resources longer than necessary. Tune this to balance correctness of late-request rejection and resource retention for aborted loads.
- Introduced in: v3.5.11, v4.0.4

### load_channel_rpc_thread_pool_num

- Default: -1
- Type: Int
- Unit: Threads
- Is mutable: Yes
- Description: Maximum number of threads for the load-channel async RPC thread pool. When set to less than or equal to 0 (default `-1`) the pool size is auto-set to the number of CPU cores (`CpuInfo::num_cores()`). The configured value is used as ThreadPoolBuilder's max threads and the pool's min threads is set to min(5, max_threads). The pool queue size is controlled separately by `load_channel_rpc_thread_pool_queue_size`. This setting was introduced to align the async RPC pool size with brpc workers' default (`brpc_num_threads`) so behavior remains compatible after switching load RPC handling from synchronous to asynchronous. A runtime change takes effect immediately and sets both the max threads and the min threads by the same rules.
- Introduced in: v3.5.0

### load_channel_rpc_thread_pool_queue_size

- Default: 1024000
- Type: int
- Unit: Count
- Is mutable: No
- Description: Sets the maximum pending-task queue size for the Load channel RPC thread pool created by LoadChannelMgr. This thread pool executes asynchronous `open` requests when `enable_load_channel_rpc_async` is enabled; the pool size is paired with `load_channel_rpc_thread_pool_num`. The large default (1024000) aligns with brpc workers' defaults to preserve behavior after switching from synchronous to asynchronous handling. If the queue is full, ThreadPool::submit() will fail and the incoming open RPC is cancelled with an error, causing the caller to receive a rejection. Increase this value to buffer larger bursts of concurrent `open` requests; reducing it tightens backpressure but may cause more rejections under load.
- Introduced in: v3.5.0

### load_diagnose_rpc_timeout_profile_threshold_ms

- Default: 60000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: When a load RPC times out (error contains "[E1008]Reached timeout") and `enable_load_diagnose` is true, this threshold controls whether a full profiling diagnose is requested. If the request-level RPC timeout `_rpc_timeout_ms` is greater than `load_diagnose_rpc_timeout_profile_threshold_ms`, profiling is enabled for that diagnose. For smaller `_rpc_timeout_ms` values, profiling is sampled once every 20 timeouts to avoid frequent heavy diagnostics for real-time/short-timeout loads. This value affects the `profile` flag in the `PLoadDiagnoseRequest` sent; stack-trace behavior is controlled separately by `load_diagnose_rpc_timeout_stack_trace_threshold_ms` and send timeout by `load_diagnose_send_rpc_timeout_ms`.
- Introduced in: v3.5.0

### load_diagnose_rpc_timeout_stack_trace_threshold_ms

- Default: 600000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: Threshold (in ms) used to decide when to request remote stack traces for long-running load RPCs. When a load RPC times out with a timeout error and the effective RPC timeout (_rpc_timeout_ms) exceeds this value, `OlapTableSink`/`NodeChannel` will include `stack_trace=true` in a `load_diagnose` RPC to the target BE so the BE can return stack traces for debugging. `LocalTabletsChannel::SecondaryReplicasWaiter` also triggers a best-effort stack-trace diagnose from the primary if waiting for secondary replicas exceeds this interval. This behavior requires `enable_load_diagnose` and uses `load_diagnose_send_rpc_timeout_ms` for the diagnose RPC timeout; profiling is gated separately by `load_diagnose_rpc_timeout_profile_threshold_ms`. Lowering this value increases how aggressively stack traces are requested.
- Introduced in: v3.5.0

### load_diagnose_send_rpc_timeout_ms

- Default: 2000
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: Timeout (in milliseconds) applied to diagnosis-related brpc calls initiated by BE load paths. It is used to set the controller timeout for `load_diagnose` RPCs (sent by NodeChannel/OlapTableSink when a LoadChannel brpc call times out) and for replica-status queries (used by SecondaryReplicasWaiter / LocalTabletsChannel when checking primary replica state). Choose a value high enough to allow the remote side to respond with profile or stack-trace data, but not so high that failure handling is delayed. This parameter works together with `enable_load_diagnose`, `load_diagnose_rpc_timeout_profile_threshold_ms`, and `load_diagnose_rpc_timeout_stack_trace_threshold_ms` which control when and what diagnostic information is requested.
- Introduced in: v3.5.0

### load_fp_brpc_timeout_ms

- Default: -1
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: Overrides the per-channel brpc RPC timeout used by OlapTableSink when the `node_channel_set_brpc_timeout` fail point is triggered. If set to a positive value, NodeChannel will set its internal `_rpc_timeout_ms` to this value (in milliseconds) causing open/add-chunk/cancel RPCs to use the shorter timeout and enabling simulation of brpc timeouts that produce the "[E1008]Reached timeout" error. Default (`-1`) disables the override. Changing this value is intended for testing and fault injection; small values may produce false timeouts and trigger load diagnostics (see `enable_load_diagnose`, `load_diagnose_rpc_timeout_profile_threshold_ms`, `load_diagnose_rpc_timeout_stack_trace_threshold_ms`, and `load_diagnose_send_rpc_timeout_ms`).
- Introduced in: v3.5.0

### load_fp_tablets_channel_add_chunk_block_ms

- Default: -1
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: When enabled (set to a positive milliseconds value) this fail-point configuration makes TabletsChannel::add_chunk sleep for the specified time during load processing. It is used to simulate BRPC timeout errors (e.g., "[E1008]Reached timeout") and to emulate an expensive add_chunk operation that increases load latency. A value less than or equal to 0 (default `-1`) disables the injection. Intended for testing fault handling, timeouts, and replica synchronization behavior — do not enable in normal production workloads as it delays write completion and can trigger upstream timeouts or replica aborts.
- Introduced in: v3.5.0

### load_segment_thread_pool_num_max

- Default: 128
- Type: Int
- Unit: -
- Is mutable: No
- Description: Sets the maximum number of worker threads for BE load-related thread pools. This value is used by ThreadPoolBuilder to limit threads for both `load_rowset_pool` and `load_segment_pool` in exec_env.cpp, controlling concurrency for processing loaded rowsets and segments (e.g., decoding, indexing, writing) during streaming and batch loads. Increasing this value raises parallelism and can improve load throughput but also increases CPU, memory usage, and potential contention; decreasing it limits concurrent load processing and may reduce throughput. Tune together with `load_segment_thread_pool_queue_size` and `streaming_load_thread_pool_idle_time_ms`. Change requires BE restart.
- Introduced in: v3.3.0, v3.4.0, v3.5.0

### load_segment_thread_pool_queue_size

- Default: 10240
- Type: Int
- Unit: Tasks
- Is mutable: No
- Description: Sets the maximum queue length (number of pending tasks) for the load-related thread pools created as "load_rowset_pool" and "load_segment_pool". These pools use `load_segment_thread_pool_num_max` for their max thread count and this configuration controls how many load segment/rowset tasks can be buffered before the ThreadPool's overflow policy takes effect (further submissions may be rejected or blocked depending on the ThreadPool implementation). Increase to allow more pending load work (uses more memory and can raise latency); decrease to limit buffered load concurrency and reduce memory usage.
- Introduced in: v3.3.0, v3.4.0, v3.5.0

### max_pulsar_consumer_num_per_group

- Default: 10
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: Controls the maximum number of Pulsar consumers that may be created in a single data consumer group for routine load on a BE. Because cumulative acknowledge is not supported for multi-topic subscriptions, each consumer subscribes exactly one topic/partition; if the number of partitions in `pulsar_info->partitions` exceeds this value, group creation fails with an error advising to increase `max_pulsar_consumer_num_per_group` on the BE or add more BEs. This limit is enforced when constructing a PulsarDataConsumerGroup and prevents a BE from hosting more than this many consumers for one routine load group. For Kafka routine load, `max_consumer_num_per_group` is used instead.
- Introduced in: v3.2.0

### pull_load_task_dir

- Default: `${STARROCKS_HOME}/var/pull_load`
- Type: string
- Unit: -
- Is mutable: No
- Description: Filesystem path where the BE stores data and working files for "pull load" tasks (downloaded source files, task state, temporary output, etc.). The directory must be writable by the BE process and have sufficient disk space for incoming loads. The default is relative to STARROCKS_HOME; tests create and expect this directory to exist (see test configuration).
- Introduced in: v3.2.0

### routine_load_kafka_consumer_pool_size

- Default: 64
- Type: Int
- Unit: -
- Is mutable: Yes
- Description: The maximum number of idle consumers that a BE keeps for routine load, so that the next task or round of a job reuses their connections instead of creating new ones. Kafka and Pulsar consumers share this pool and this limit. When the pool is full, the consumer that has been idle longest is closed. Consumers idle for more than 10 minutes are also closed. The default value covers 16 routine load tasks per BE (`max_routine_load_task_num_per_be`) with up to 3 consumers each (`max_consumer_num_per_group`).
- Introduced in: v4.2.1

### routine_load_kafka_fetch_queue_backoff_ms

- Default: 10
- Type: Int
- Unit: Milliseconds
- Is mutable: Yes
- Description: How long a Kafka consumer of routine load waits before it fetches a partition again once its local message queue exceeds the queue thresholds of librdkafka (`queued.min.messages` or `queued.max.messages.kbytes`). The value is passed to librdkafka as `fetch.queue.backoff.ms`, whose own default is 1000 ms. librdkafka does not fetch earlier when the queue is drained, so with a long backoff a consumer that reads its queue quickly waits idle for the rest of it, which lowers the throughput of routine load. The `property.fetch.queue.backoff.ms` property of a routine load job overrides this item. A negative value keeps the default of librdkafka, and a value greater than 300000 is treated as 300000. Do not set it to `0`: the librdkafka broker thread then polls in a busy loop while the queue stays over the thresholds, which consumes CPU. After this item is changed, routine load tasks use new consumers that are created with the new value.
- Introduced in: v4.2.1

### routine_load_kafka_timeout_second

- Default: 10
- Type: Int
- Unit: Seconds
- Is mutable: No
- Description: Timeout in seconds used for Kafka-related routine load operations. When a client request does not specify a timeout, `routine_load_kafka_timeout_second` is used as the default RPC timeout (converted to milliseconds) for `get_info`. It is also used as the per-call consume poll timeout for the librdkafka consumer (converted to milliseconds and capped by remaining runtime). Note: the internal `get_info` path reduces this value to 80% before passing it to librdkafka to avoid FE-side timeout races. Set this to a value that balances timely failure reporting and sufficient time for network/broker responses; changes require a restart because the setting is not mutable.
- Introduced in: v3.2.0

### routine_load_pulsar_timeout_second

- Default: 10
- Type: Int
- Unit: Seconds
- Is mutable: No
- Description: Default timeout (in seconds) that the BE uses for Pulsar-related routine load operations when the request does not supply an explicit timeout. Specifically, `PInternalServiceImplBase::get_pulsar_info` multiplies this value by 1000 to form the millisecond timeout passed to the routine load task executor methods that fetch Pulsar partition metadata and backlog. Increase to allow slower Pulsar responses at the cost of longer failure detection; decrease to fail faster on slow brokers. Analogous to `routine_load_kafka_timeout_second` used for Kafka.
- Introduced in: v3.2.0

### streaming_load_thread_pool_idle_time_ms

- Default: 2000
- Type: Int
- Unit: Milliseconds
- Is mutable: No
- Description: Sets the thread idle timeout (in milliseconds) for streaming-load related thread pools. The value is used as the idle timeout passed to ThreadPoolBuilder for the `stream_load_io` pool and also for `load_rowset_pool` and `load_segment_pool`. Threads in these pools are reclaimed when idle for this duration; lower values reduce idle resource usage but increase thread creation overhead, while higher values keep threads alive longer. The `stream_load_io` pool is used when `enable_streaming_load_thread_pool` is enabled.
- Introduced in: v3.2.0

### streaming_load_thread_pool_num_min

- Default: 0
- Type: Int
- Unit: -
- Is mutable: No
- Description: Minimum number of threads for the streaming load IO thread pool ("stream_load_io") created during ExecEnv initialization. The pool is built with `set_max_threads(INT32_MAX)` and `set_max_queue_size(INT32_MAX)` so it is effectively unbounded to avoid deadlocks for concurrent streaming loads. A value of 0 lets the pool start with no threads and grow on demand; setting a positive value reserves that many threads at startup. This pool is used when `enable_streaming_load_thread_pool` is true and its idle timeout is controlled by `streaming_load_thread_pool_idle_time_ms`. Overall concurrency is still constrained by `fragment_pool_thread_num_max` and `webserver_num_workers`; changing this value is rarely necessary and may increase resource usage if set too high.
- Introduced in: v3.2.0
