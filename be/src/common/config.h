// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/common/config.h

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include "configbase.h"

namespace starrocks::config {
// Enable cow optimization for column operations, used to avoid the overhead of reference counting when accessing
// columns.
CONF_mBool(enable_cow_optimization, "false");
// The diagnose level for cow optimization, 0 means no diagnose, 1 means diagnose when use_count > 1, 2 means
// diagnose when use_count > 2.
CONF_Int32(cow_optimization_diagnose_level, "0");

// The cluster id.
CONF_Int32(cluster_id, "-1");
// The port on which ImpalaInternalService is exported.
CONF_Int32(be_port, "9060");
CONF_Int32(thrift_port, "0");

// The port for brpc.
CONF_Int32(brpc_port, "8060");

// The number of bthreads for brpc, the default value is set to -1, which means the number of bthreads is #cpu-cores.
CONF_Int32(brpc_num_threads, "-1");
// https enable flag
CONF_Bool(enable_https, "false");
// path of certificate
CONF_String(ssl_certificate_path, "");
// path of private key
CONF_String(ssl_private_key_path, "");

// The max number of single connections maintained by the brpc client and each server.
// These connections are created during the first few access and will be used thereafter
CONF_Int32(brpc_max_connections_per_server, "1");
// How an exchange sink picks the bRPC stub (connection) that sends each RPC to a peer. "round_robin" sends every
// RPC of a channel on the stub the channel got when it was created; BrpcStubCache hands stubs out in round-robin
// order. "least_loaded" sends each RPC on the stub of the peer with the fewest RPCs and bytes in flight, and
// creates another stub while all of them are busy, up to brpc_max_connections_per_server; it only takes effect
// when brpc_connection_type is "single" and brpc_max_connections_per_server is greater than 1, and is
// "round_robin" otherwise. Read when a query's exchange sink is created, so a change applies to queries started
// afterwards.
// Known bad case of "least_loaded": a channel is not tied to one stub, and brpc_max_stubs_per_exchange_channel limits
// how many stubs it uses. When the number of concurrent large queries times that limit reaches
// brpc_max_connections_per_server, they keep every connection busy, and a small query finds no lightly loaded
// connection and can be slower than with "round_robin".
CONF_mString_enum(brpc_stub_selection_policy, "round_robin", "round_robin,least_loaded");
// Under the "least_loaded" policy, the most stubs one exchange channel (a sink's destination fragment instance) sends
// its RPCs on. A channel uses an idle stub of its own first, takes another one from the peer's pool only while all of
// its own are busy, and once it holds this many, sends on the least-loaded one of its own. This keeps a large exchange
// on a few connections of the peer, so that the other connections stay free for small queries. 0 means no limit: every
// RPC goes to the least-loaded stub of the whole pool, which spreads a large exchange over all connections of the peer.
// Read when a query's exchange sink is created.
CONF_mInt32(brpc_max_stubs_per_exchange_channel, "2");
// BRPC stub cache expire configurations
// The expire time of BRPC stub cache, default 60 minutes.
CONF_mInt32(brpc_stub_expire_s, "3600"); // 60 minutes
// The interval of the background check that resets BRPC stubs whose connection has failed, default 10 seconds.
// A value <= 0 disables the check.
CONF_mInt32(brpc_failed_channel_reset_interval_s, "10");

// Whether to resolve backend hostnames to IP addresses in generated error URLs.
// - true: StarRocks will attempt to resolve hostnames to IPs.
//  Useful in debugging scenarios where internal hostnames (e.g., K8s pod names)
//  are not resolvable from the client’s network, so you can curl or open the
//   error URL directly.
// - false (default) : Keep the original hostname in the error URL.
//  Recommended if your DNS setup already allows resolving backend hostnames
//  across your network, or if IP-based access is unstable (e.g., NAT environments).
CONF_mBool(enable_resolve_hostname_to_ip_in_load_error_url, "false");

// Declare a selection strategy for those servers have many ips.
// Note that there should at most one ip match this list.
// this is a list in semicolon-delimited format, in CIDR notation, e.g. 10.10.10.0/24
// If no ip match this rule, will choose one randomly.
CONF_String(priority_networks, "");
CONF_Bool(net_use_ipv6_when_priority_networks_empty, "false");
// How long BE/CN startup waits for a non-loopback address to appear when the host only has
// loopback addresses, e.g. the process was started before DHCP assigned an address. Without
// the wait, the process picks a loopback address and keeps it until it is restarted.
// Once the wait times out, the address is chosen as before. 0 disables the wait.
CONF_Int32(net_wait_for_local_ip_timeout_s, "300");

// Memory urged water level, if the memory usage exceeds this level,
// be will free up some memory immediately to ensure the system runs smoothly.
// Currently, only support to release memory of data cache, shared-data metadata cache and lake memtable.
CONF_mInt64(memory_urgent_level, "85");
// Memory high water level, if the memory usage exceeds this level, be will free up some memory slowly
// Currently, only support release memory of data cache and shared-data metadata cache.
CONF_mInt64(memory_high_level, "75");

// The high disk usage level, which trigger to release of disk space immediately to disk_safe_level,
// currently only support release disk space of data cache.
CONF_mInt64(disk_high_level, "90");
// The safe disk usage level.
CONF_mInt64(disk_safe_level, "80");
// The low disk usage level, which triggers increasing the quota for some components,
// currently only supports data cache.
CONF_mInt64(disk_low_level, "60");

// process memory limit specified as number of bytes
// ('<int>[bB]?'), megabytes ('<float>[mM]'), gigabytes ('<float>[gG]'),
// or percentage of the physical memory ('<int>%').
// defaults to bytes if no unit is given"
// must larger than 0. and if larger than physical memory size,
// it will be set to physical memory size.
CONF_String(mem_limit, "90%");

// Enable the jemalloc tracker, which is responsible for reserving memory
CONF_Bool(enable_jemalloc_memory_tracker, "true");

// The jemalloc runtime options applied via the JEMALLOC_CONF environment variable when the
// process is started in the normal mode (i.e. neither --jemalloc_debug nor --check_mem_leak) and JEMALLOC_CONF is not already set.
// jemalloc reads JEMALLOC_CONF at process init before BE config parsing, so it is exported by
// bin/start_backend.sh. It is ignored under the jemalloc_debug and check_mem_leak modes, which
// force their own JEMALLOC_CONF.
// Updating this config at runtime only re-applies the options that jemalloc itself allows to be
// changed after init, namely dirty_decay_ms, muzzy_decay_ms and prof_active. Adding, removing or
// changing any other option is rejected, because the corresponding `opt.*` mallctl nodes are
// read-only; those need a restart. Note that prof_active can only be turned on when the process
// was started with prof:true.
// `oversize_threshold` sends every allocation of at least that many bytes to jemalloc's
// dedicated huge arena, which is purged eagerly. Keeping the large buffers out of the
// per-CPU arenas lets them be reused across threads and stops them from dominating the decay
// bookkeeping of the ordinary arenas, where they otherwise drag small and medium extents into
// being purged with them and cost a soft page fault each on the next use. It is set above
// jemalloc's own 8MB default because the huge arena is a single shared arena, so a lower
// threshold funnels more allocations through its lock.
// NOTE: keep this default in sync with the normal-mode default in bin/start_backend.sh.
CONF_mString(jemalloc_conf,
             "percpu_arena:percpu,oversize_threshold:134217728,muzzy_decay_ms:5000,dirty_decay_ms:5000,"
             "metadata_thp:auto,background_thread:true,prof:true,prof_active:false");

// Whether abort the process if a large memory allocation is detected which the requested
// size is larger than the available physical memory without wrapping with TRY_CATCH_BAD_ALLOC
CONF_mBool(abort_on_large_memory_allocation, "false");

// Log a WARNING with the query id and the allocating stack whenever a single allocation
// requests more than this many bytes. A value of 0 or below disables the report.
// The check itself sits in the allocation hot path, but it is only a comparison against this
// value; the expensive part is the report, which captures and symbolizes a stack trace and
// takes the glog lock. Lowering the threshold far enough that ordinary allocations cross it
// therefore degrades the whole process, so only lower it temporarily for diagnosis.
// NOTE: the declared default only applies once config::init() has run. Allocations made before
// that, during static initialization, see 0 and are never reported.
CONF_mInt64(large_memory_alloc_report_threshold, "1073741824");

// The port heartbeat service used.
CONF_Int32(heartbeat_service_port, "9050");
// The count of heart beat service.
CONF_Int32(heartbeat_service_thread_count, "1");
// The count of thread to create table.
CONF_mInt32(create_tablet_worker_count, "3");
// The count of thread to drop table.
CONF_mInt32(drop_tablet_worker_count, "0");
// The count of thread to clean up storage files.
// 0 means storage cleanup worker count is equal to half of cpu core count.
CONF_mInt32(storage_cleanup_worker_count, "0");
// The count of thread to batch load.
CONF_Int32(push_worker_count_normal_priority, "3");
// The count of thread to high priority batch load.
CONF_Int32(push_worker_count_high_priority, "3");

// The count of thread to publish version per transaction
CONF_mInt32(transaction_publish_version_worker_count, "0");
// The idle time of transaction publish version thread pool, default 60 seconds.
CONF_Int32(transaction_publish_version_thread_pool_idle_time_ms, "60000");
// The min count of thread to publish version per transaction
CONF_mInt32(transaction_publish_version_thread_pool_num_min, "0");

// The count of thread to apply rowset in primary key table
// 0 means apply worker count is equal to cpu core count
CONF_mInt32(transaction_apply_worker_count, "0");
CONF_mInt32(get_pindex_worker_count, "0");
CONF_mInt32(transaction_apply_thread_pool_num_min, "0");
CONF_Int32(transaction_apply_worker_idle_time_ms, "500");

// The count of thread to clear transaction task.
CONF_Int32(clear_transaction_task_worker_count, "1");
// The count of thread to delete.
CONF_Int32(delete_worker_count_normal_priority, "2");
// The count of thread to high priority delete.
CONF_Int32(delete_worker_count_high_priority, "1");
// The count of thread to alter table.
CONF_mInt32(alter_tablet_worker_count, "3");
// Maximum number of segment-level sub-tasks executed in parallel within a single
// lake schema-change task (per-tablet). Currently only the ADD INDEX fast path
// (lake AddIndexSchemaChange) submits sub-tasks to the dedicated lake_schema_change
// thread pool; LinkedSchemaChange / DirectSchemaChange / SortedSchemaChange and
// the DROP INDEX fast path remain single-threaded and are unaffected.
//
// The dedicated storage-owned lake_schema_change thread-pool capacity is auto-derived as:
//     pool_max = alter_tablet_worker_count * lake_schema_change_per_tablet_parallelism
// so the outer alter pool and inner segment pool stay physically isolated and
// never deadlock against each other.
CONF_mInt32(lake_schema_change_per_tablet_parallelism, "4");
// The count of parallel clone task per storage path
CONF_mInt32(parallel_clone_task_per_path, "8");
// The count of thread to clone. Deprecated
CONF_Int32(clone_worker_count, "3");
// The count of thread to clone.
CONF_Int32(storage_medium_migrate_count, "3");
// The count of thread to check consistency.
CONF_mInt32(check_consistency_worker_count, "1");
// The count of thread to update scheam
CONF_Int32(update_schema_worker_count, "3");
// The count of thread to update tablet meta info.
CONF_mInt32(update_tablet_meta_info_worker_count, "1");
// The count of thread to upload.
CONF_mInt32(upload_worker_count, "0");
// The count of thread to download.
CONF_mInt32(download_worker_count, "0");
// The buffer size to upload.
CONF_mInt32(upload_buffer_size, "4194304");
// The buffer size to download.
CONF_mInt32(download_buffer_size, "4194304");
// The count of thread to make snapshot.
CONF_mInt32(make_snapshot_worker_count, "5");
// The count of thread to release snapshot.
CONF_mInt32(release_snapshot_worker_count, "5");
// The interval time(seconds) for agent report tasks signatrue to FE.
CONF_mInt32(report_task_interval_seconds, "10");
// The interval time(seconds) for agent report disk state to FE.
CONF_mInt32(report_disk_state_interval_seconds, "60");
// The interval time(seconds) for agent report olap table to FE.
CONF_mInt32(report_tablet_interval_seconds, "60");
// The interval time(seconds) for agent report workgroup to FE.
CONF_mInt32(report_workgroup_interval_seconds, "5");
// The interval time (millisecond) for agent report resource usage to FE.
CONF_mInt32(report_resource_usage_interval_ms, "1000");
// The max download speed(KB/s).
CONF_mInt32(max_download_speed_kbps, "50000");
// The download low speed limit(KB/s).
CONF_mInt32(download_low_speed_limit_kbps, "50");
// The download low speed time(seconds).
CONF_mInt32(download_low_speed_time, "300");
// The sleep time for one second.
CONF_Int32(sleep_one_second, "1");
// The sleep time for five seconds.
CONF_Int32(sleep_five_seconds, "5");

// The count of thread to compact
CONF_mInt32(compact_threads, "4");
CONF_Int32(compact_thread_pool_queue_size, "100");

// The count of thread to replication
CONF_mInt32(replication_threads, "0");
// The replication max speed limit(KB/s).
CONF_mInt32(replication_max_speed_limit_kbps, "50000");
// The replication min speed limit(KB/s).
CONF_mInt32(replication_min_speed_limit_kbps, "50");
// The replication min speed time(seconds).
CONF_mInt32(replication_min_speed_time_seconds, "300");
// Clear expired replication snapshots interval
CONF_mInt32(clear_expired_replication_snapshots_interval_seconds, "3600");
// The lake replication slow log threshold
CONF_mInt64(lake_replication_slow_log_ms, "30000");
// The buffer size used for reading remote data during lake replication
CONF_mInt64(lake_replication_read_buffer_size, "16777216"); // 16MB
// Maximum retry count for non-segment file copy during lake-to-lake replication
CONF_mInt32(lake_replication_max_file_copy_retry, "3");
// Maximum number of files copied concurrently for one tablet during lake-to-lake replication.
CONF_mInt32(lake_replication_max_parallel_files_per_tablet, "4");
// Minimum number of files required to enable parallel copy in lake-to-lake replication.
// Set to 0 to force disable parallel copy.
CONF_mInt32(lake_replication_parallel_copy_min_file_count, "2");
// Allow compatible value column add/drop histories in shared-data replication snapshots.
CONF_mBool(lake_replication_enable_light_schema_change, "false");
// Number of threads in the dedicated thread pool used by lake replication for per-file copy.
// The fixed default bounds per-copy read buffers independently of CPU count. 0 means
// cpu_cores * 4. Negative means -value * cpu_cores. The pool is built once at startup;
// CN restart is required to change its size.
CONF_Int32(lake_replication_file_copy_threads, "16");

// The log dir.
CONF_String(sys_log_dir, "${STARROCKS_HOME}/log");
// The user function dir.
CONF_String(user_function_dir, "${STARROCKS_HOME}/lib/udf");
// If true, clear udf cache every time be starts
CONF_Bool(clear_udf_cache_when_start, "false");
// The sys log level. Matched case-insensitively; a value that matches none of the four is reported
// and INFO is used, so a typo cannot leave the process without working logging.
CONF_mString_enum_or_default(sys_log_level, "INFO", "INFO,WARNING,ERROR,FATAL");
// TIME-DAY, TIME-HOUR, SIZE-MB-nnn
CONF_String(sys_log_roll_mode, "SIZE-MB-1024");
// The log roll num.
CONF_Int32(sys_log_roll_num, "10");
// Verbose log.
CONF_Strings(sys_log_verbose_modules, "");
// Verbose log level.
CONF_Int32(sys_log_verbose_level, "10");
// The log buffer level.
CONF_String(log_buffer_level, "");
// Whether to show timezone in log prefix.
CONF_Bool(sys_log_timezone, "false");

// Pull load task dir.
CONF_String(pull_load_task_dir, "${STARROCKS_HOME}/var/pull_load");

// The maximum number of bytes to display on the debug HTTP service's log page.
CONF_Int64(web_log_bytes, "1048576");
// The number of threads available to serve backend execution requests.
CONF_Int32(be_service_threads, "64");
// key=value pair of default query options for StarRocks, separated by ','
CONF_String(default_query_options, "");

// Controls the number of threads to run work per core.  It's common to pick 2x
// or 3x the number of cores.  This keeps the cores busy without causing excessive
// thrashing.
CONF_Int32(num_threads_per_core, "3");

// Compression related parameters
// If true, compresses tuple data in Serialize.
CONF_Bool(compress_rowbatches, "true");
// Compress ratio when shuffle row_batches in network, not in storage engine.
// If ratio is less than this value, use uncompressed data instead.
CONF_mDouble(rpc_compress_ratio_threshold, "1.1");
// If true, skip compression when serialized_size exceeds the codec's max input size limit (instead of returning an error).
CONF_mBool(enable_rpc_compress_overflow_skip, "true");
// Acceleration of LZ4 Compression, the larger the acceleration value, the faster the algorithm, but also the lesser the compression.
// Default 1, MIN=1, MAX=65537
CONF_mInt32(lz4_acceleration, "1");
// If compression ratio is larger than this threshold, consider it as a good compresiosn
CONF_mDouble(lz4_expected_compression_ratio, "2.1");
CONF_mDouble(lz4_expected_compression_speed_mbps, "600");

// Serialize and deserialize each returned row batch.
CONF_Bool(serialize_batch, "false");
// Interval between profile reports; in seconds.
CONF_mInt32(status_report_interval, "5");
// Local directory to copy UDF libraries from HDFS into.
CONF_String(local_library_dir, "${UDF_RUNTIME_DIR}");
// Number of olap/external scanner thread pool size.
CONF_mInt32(scanner_thread_pool_thread_num, "48");
// Number of olap/external scanner thread pool size.
CONF_Int32(scanner_thread_pool_queue_size, "102400");
CONF_Int32(udf_thread_pool_size, "1");
// Number of threads for internal JVM calls that must run on pthreads.
CONF_Int32(jvm_call_thread_pool_size, "4");
// Port on which to run StarRocks test backend.
CONF_Int32(port, "20001");
// Default thrift client connect timeout(in seconds).
CONF_Int32(thrift_connect_timeout_seconds, "3");
// Broker write timeout in seconds.
CONF_Int32(broker_write_timeout_seconds, "30");
// Default thrift client retry interval (in milliseconds).
CONF_mInt64(thrift_client_retry_interval_ms, "100");
// Single read execute fragment row size.
CONF_mInt32(scanner_row_num, "16384");
// Shared scan only: number of consecutive chunks the round-robin chunk buffer routes to the
// same output (consumer driver) before advancing to the next one. Larger values coarsen the
// distribution granularity so a consumer drains a small run per wakeup instead of one chunk at
// a time, reducing pipeline scheduling churn; 1 restores strict per-chunk round-robin. Read
// once when the chunk buffer is created (i.e. per query fragment).
CONF_mInt32(shared_scan_output_chunk_batch_size, "8");
// Number of max hdfs scanners.
CONF_Int32(max_hdfs_scanner_num, "50");
// Timeout of the RPC with which a scan asks its coordinator for renewed vended credentials (Iceberg REST)
// once they are due. Not retried: on failure the scan keeps its current credentials and asks
// again a minute later. A value <= 0 turns the refresh off for scans that start afterwards.
CONF_mInt32(scan_credential_refresh_rpc_timeout_ms, "10000");
// Max number of idle deserialized Iceberg tables the JNI metadata scanner keeps on one BE/CN. The scan tasks
// of one Iceberg metadata table query share one deserialized table instead of each deserializing its own copy.
// A value <= 0 turns the sharing off for scans that start afterwards.
CONF_mInt32(iceberg_metadata_table_cache_capacity, "128");
// Number of max scan keys.
CONF_mInt32(max_scan_key_num, "1024");
// The max number of push down values of a single column.
// if exceed, no conditions will be pushed down for that column.
CONF_mInt32(max_pushdown_conditions_per_column, "1024");
// (Advanced) Maximum size of per-query receive-side buffer.
CONF_mInt32(exchg_node_buffer_size_bytes, "10485760");
// Exchanges whose rows a LIMIT above them can use at once (ExchangeNode::exchanges_feeding_limit) hand received
// chunks to the consumer without batching. Read when a fragment is prepared; false restores batching for new queries.
CONF_mBool(enable_exchange_eager_delivery_under_limit, "true");
// The block_size every block allocate for sorter.
CONF_Int32(sorter_block_size, "8388608");

CONF_mInt64(column_dictionary_key_ratio_threshold, "0");
CONF_mInt64(column_dictionary_key_size_threshold, "0");
// The memory_limitation_per_thread_for_schema_change unit GB.
CONF_mInt32(memory_limitation_per_thread_for_schema_change, "2");
CONF_mDouble(memory_ratio_for_sorting_schema_change, "0.8");

CONF_mInt32(update_cache_expire_sec, "360");
CONF_mInt32(file_descriptor_cache_clean_interval, "3600");
CONF_mInt32(disk_stat_monitor_interval, "5");
CONF_mInt32(profile_report_interval, "30");
CONF_mInt32(unused_rowset_monitor_interval, "30");
CONF_String(storage_root_path, "${STARROCKS_HOME}/storage");
// Upper bound on sort-key samples taken from one tablet when computing split boundaries. Matches FE
// tablet_reshard_max_split_count (1024): a K-way split needs K-1 interior boundary points. Sampling
// reads a bounded number of segment data pages when a tablet's short key index does not already
// encode its whole sort key, so this also bounds that I/O. 0 disables sampling entirely -- split
// boundaries then come from segment [min, max] only, which is coarser but always correct.
CONF_mInt32(sort_key_max_samples_per_tablet, "1024");
CONF_Bool(enable_transparent_data_encryption, "false");
// BE process will exit if the percentage of error disk reach this value.
CONF_mInt32(max_percentage_of_error_disk, "0");
// CONF_Int32(default_num_rows_per_data_block, "1024");
CONF_mInt32(default_num_rows_per_column_file_block, "1024");
CONF_Int32(max_tablet_num_per_shard, "1024");
// pending data policy
CONF_mInt32(pending_data_expire_time_sec, "1800");
// inc_rowset expired interval
CONF_mInt32(inc_rowset_expired_sec, "1800");
// inc_rowset snapshot rs sweep time interval
CONF_mInt32(tablet_rowset_stale_sweep_time_sec, "1800");
// garbage sweep policy
CONF_mInt32(max_garbage_sweep_interval, "3600");
CONF_mInt32(min_garbage_sweep_interval, "180");
CONF_mInt32(snapshot_expire_time_sec, "172800");
CONF_mInt32(trash_file_expire_time_sec, "86400");
//file descriptors cache, by default, cache 16384 descriptors
CONF_Int32(file_descriptor_cache_capacity, "16384");
// minimum file descriptor number
// modify them upon necessity
CONF_Int32(min_file_descriptor_number, "60000");

// data and index page size, default is 64k
CONF_Int32(data_page_size, "65536");

// Gather every column's ordinal index into one run just before the footer, instead of leaving each
// after its own column's data pages. A cold scan loads the ordinal index of every projected column
// before it can read a data page; scattered, those cost a cache block and a round trip each, and at
// the tail they share blocks and often the one the footer read already fetched. Nothing else moves
// -- the short key index and the page zone maps keep the positions they have always had.
//
// A shared-nothing BE ignores this and keeps the original layout: there the scattered reads hit a
// local disk. So does a partial-update rewrite, which copies an existing segment's prefix and
// could only build a region covering the columns it appends. Vertical compaction does produce it.
//
// Cost: a one-column scan of a wide table pays roughly one extra remote block per segment, since
// a hundred columns of ordinal index do not fit in the footer's block.
//
// Either layout is readable by any binary in either direction and the two coexist in one tablet,
// so this can be flipped at any time without rewriting data.
CONF_mBool(lake_enable_segment_tail_index_region, "true");

// When true, high-cardinality string columns that fall back to plain encoding are written with
// the PLAIN_ENCODING_DELTA_OFFSET column encoding, whose page offset trailer stores per-value
// deltas (string lengths) instead of absolute offsets. Deltas are near-constant for fixed-ish
// strings and compress far better than monotonically increasing absolute offsets, while the
// uncompressed trailer keeps the same size. The format is identified by the column encoding
// recorded in the segment metadata (not by any in-trailer flag), so a BE that does not know the
// encoding fails to open the segment instead of misreading it. Only the write side is gated by
// this config; default true. Set it to false while any BE that does not support the encoding is
// still serving, and before downgrading to such a version, since segments already written with
// the encoding stay unreadable there.
CONF_mBool(enable_binary_plain_delta_offset, "true");

CONF_mBool(enable_zero_copy_from_page_cache, "true");

// Page cache is the cache for the decompressed or decoded page of data file.
// Currently, BE does not support configure the upper limit of the page cache.
// The memory limit of page cache are uniformly restricted by datacache_mem_size.
// -1 represents automatic adjustment.
CONF_mString(storage_page_cache_limit, "-1");
// whether to disable page cache feature in storage
CONF_mBool(disable_storage_page_cache, "false");
// whether to enable the bitmap index memory cache
CONF_mBool(enable_bitmap_index_memory_page_cache, "true");
// whether to enable the zonemap index memory cache
CONF_mBool(enable_zonemap_index_memory_page_cache, "true");
// whether to enable the ordinal index memory cache
CONF_mBool(enable_ordinal_index_memory_page_cache, "true");

// ========================== ZONEMAP BEGIN ===================================
// Enable ZoneMap for string (CHAR/VARCHAR) columns using prefix-based min/max
CONF_mBool(enable_string_prefix_zonemap, "true");
// Prefix length used for string ZoneMap min/max when enabled
CONF_mInt32(string_prefix_zonemap_prefix_len, "16");

// ========================== ZONEMAP END ===================================

CONF_mInt32(base_compaction_check_interval_seconds, "60");
CONF_mInt64(min_base_compaction_num_singleton_deltas, "5");
CONF_mInt64(max_base_compaction_num_singleton_deltas, "100");
// This config is to limit the max concurrency of running base compaction tasks.
// -1 means no limit if enable event_based_compaction_framework, and the max concurrency will be:
CONF_Int32(base_compaction_num_threads_per_disk, "1");
CONF_mDouble(base_cumulative_delta_ratio, "0.3");
// For lake tablets, the minimum interval since the last successful base compaction
// before another automatic base compaction can be selected. Manual requests bypass it.
CONF_mInt64(base_compaction_interval_seconds_since_last_operation, "86400");

// cumulative compaction policy: max delta file's size unit:B
CONF_mInt32(cumulative_compaction_check_interval_seconds, "1");
CONF_mInt64(min_cumulative_compaction_num_singleton_deltas, "5");
CONF_mInt64(max_cumulative_compaction_num_singleton_deltas, "500");
// This config is to limit the max concurrency of running cumulative compaction tasks.
// -1 means no limit if enable event_based_compaction_framework, and the max concurrency will be:
CONF_Int32(cumulative_compaction_num_threads_per_disk, "1");
// CONF_Int32(cumulative_compaction_write_mbytes_per_sec, "100");

// This config is to limit the max candidate of compaction queue to avoid
// too many candidates lead to OOM or cpu overload.
// when candidate num reach this value, the condidate with lowest score will be dropped.
CONF_mInt64(max_compaction_candidate_num, "40960");

// If true, SR will try no to merge delta column back to main segment
CONF_mBool(enable_lazy_delta_column_compaction, "true");

CONF_mInt32(update_compaction_check_interval_seconds, "10");
CONF_mInt32(update_compaction_num_threads_per_disk, "1");
CONF_mInt32(update_compaction_per_tablet_min_interval_seconds, "120"); // 2min
// using this config to adjust chunk size used in compaction for row store
// if this value is 0, auto chunk size calculation algorithm will be used
// set this value to none zero if auto algorithm isn't working well
CONF_mInt32(update_compaction_chunk_size_for_row_store, "0");
CONF_mInt64(max_update_compaction_num_singleton_deltas, "500");
// Maximum number of level -1 rowsets selected per size-tiered primary key compaction. Values below 2 are treated as 2.
CONF_mInt64(max_update_compaction_num_level_minus_one_rowsets, "10000");
CONF_mInt64(update_compaction_size_threshold, "268435456");
CONF_mInt64(update_compaction_result_bytes, "1073741824");
// This config controls the io amp ratio of delvec files.
CONF_mInt32(update_compaction_delvec_file_io_amp_ratio, "2");
// This config defines the maximum percentage of data allowed per compaction
CONF_mDouble(update_compaction_ratio_threshold, "0.5");
// This config controls max memory that we can use for partial update.
CONF_mInt64(partial_update_memory_limit_per_worker, "2147483648"); // 2GB
// Rows per chunk when a primary key table reads segments to apply a load or a compaction, in both shared-data
// and shared-nothing mode: the primary keys of the loaded rowset, the columns that partial updates read, and the
// primary keys of a compaction output. Kept apart from vector_chunk_size so the apply batch can be tuned without
// touching query execution. A value <= 0 falls back to 4096 and a value above 65535 is capped at 65535. Rebuilding
// the primary key index from segments does not use it.
CONF_mInt32(pk_vector_chunk_size, "4096");
// Column-mode partial update: partition the update rows by source segment into the local spill
// directories (spill_local_storage_dir) once per column batch, so every update file is read from object storage once instead of once per
// source segment. Applies when the update files feed at least this many source segments each on
// average (weighted by their matched rows), which is how often the per-segment re-read would read
// every update file, and all such spills together fit in half of what the spill directory with the
// least room has left (quota and free disk space). Below the
// default the serialize, local write and local read of the spill cost more than the remote reads it
// saves (measured on a shared-data cluster: slower up to 16, faster from 32 on).
// The count is of source segments, not of the ranges a segment is applied in: a segment too large
// for one range (see partial_update_memory_limit_per_worker) re-reads every update file once per
// range, and a lower value, down to 1 for always, spills that as well. <= 0 always uses the
// re-read.
CONF_mInt32(lake_pk_column_mode_spill_min_source_segments, "32");
// Bytes of rows the partition pass may buffer before flushing to the spill file, kept between 1 MB
// and 1 GB. The buffers are flushed as soon as they pass this, also in the middle of a batch read
// from an update file, and before a row that does not fit is added, so they pass it by a single
// row larger than the limit and by the capacity their columns add when they grow (at most
// doubling). A flush also holds their serialized copy, and the pass holds the batch it is reading
// from the update file and that file's routing entries (12 bytes per row) next to both, so it
// peaks at about twice what is buffered plus those, and what is buffered can be up to twice this
// while a column of a large buffer grows. A segment task reading the spill back holds one record
// as read and as decoded, about twice this at most when a single source segment takes most of a
// flush, plus that segment's rows of one update file and their sorted copy, and the tasks of a
// publish run in parallel.
CONF_mInt64(lake_pk_column_mode_spill_buffer_bytes, "67108864"); // 64MB

CONF_mInt32(repair_compaction_interval_seconds, "600"); // 10 min
CONF_Int32(manual_compaction_threads, "4");

// if compaction of a tablet failed, this tablet should not be chosen to
// compaction until this interval passes.
CONF_mInt64(min_compaction_failure_interval_sec, "120"); // 2 min

CONF_mInt64(min_cumulative_compaction_failure_interval_sec, "30"); // 30s

// Too many compaction tasks may run out of memory.
// This config is to limit the max concurrency of running compaction tasks.
// -1 means no limit, and the max concurrency will be:
//      C = (cumulative_compaction_num_threads_per_disk + base_compaction_num_threads_per_disk) * dir_num
// set it to larger than C will be set to equal to C.
// This config can be set to 0, which means to forbid any compaction, for some special cases.
CONF_mInt32(max_compaction_concurrency, "-1");

// Threshold to logging compaction trace, in seconds.
CONF_mInt32(compaction_trace_threshold, "60");

// If enabled, will verify compaction/schema-change output rowset correctness
CONF_mBool(enable_rowset_verify, "false");

// Max columns of each compaction group.
// If the number of schema columns is greater than this,
// the columns will be divided into groups for vertical compaction.
CONF_Int64(vertical_compaction_max_columns_per_group, "5");

CONF_Bool(enable_event_based_compaction_framework, "true");

CONF_Bool(enable_size_tiered_compaction_strategy, "true");
CONF_mBool(enable_pk_size_tiered_compaction_strategy, "true");
// The minimum threshold of data size for enabling pk index eager build.
// Default is 100MB.
CONF_mInt64(pk_index_eager_build_threshold_bytes, "104857600");
// A delete file holding at least this many rows also gets its tombstone sstable built at import time, in addition
// to the pk_index_eager_build_threshold_bytes trigger, so publish ingests the sstable instead of writing every
// deleted key into the primary key index memtable. Not positive disables the row trigger.
CONF_mInt64(pk_index_del_sst_min_rows, "1000000");
// Compaction threadpool max thread num for cloud native pk index compact in shared-data mode.
CONF_mInt32(pk_index_parallel_compaction_threadpool_max_threads, "0");
// The queue size for pk index parallel compaction threadpool in shared-data mode.
CONF_mInt32(pk_index_parallel_compaction_threadpool_size, "1048576");
// The splitting threshold for PK index compaction tasks — when the total size of the files involved in a task is
// smaller than this threshold, the task will not be split.
// Default is 32MB.
CONF_mInt64(pk_index_parallel_compaction_task_split_threshold_bytes, "33554432");
// Target file size for primary key index in shared-data mode.
// Default is 64MB.
CONF_mInt64(pk_index_target_file_size, "67108864");
// Bloom filter bits per key of the sstables that a large shared-data primary key index compaction writes: one that
// merges the base level, or whose inputs are at least a quarter of the tablet's index bytes. Those filesets hold most
// keys, so their filters take most of the resident index memory. A lower value saves memory and raises the false
// positive rate, so lookups of keys that do not exist (inserts, deletes of missing keys) read more blocks; 8 saves
// about 18% of the filter memory. Smaller compaction outputs and memtable flushes always use 10.
CONF_mInt32(pk_index_large_sstable_bloom_filter_bits_per_key, "10");
// Prefix-compress the index block of new shared-data primary key index sstables (restart interval 16 instead of 1).
// It shrinks the index block that stays in memory; a lookup of a key that is not in the sstable costs a little more.
// Readers of every version accept both layouts.
CONF_mBool(enable_pk_index_sstable_index_block_prefix_compression, "true");
// Compaction score ratio for primary key index in shared-data mode.
// E.g. if we have N fileset, the compaction score will be N * pk_index_compaction_score_ratio
// Default is 1.5.
CONF_mDouble(pk_index_compaction_score_ratio, "1.5");
// early sst compaction threshold for primary key index in shared-data mode.
CONF_mInt32(pk_index_early_sst_compaction_threshold, "5");
// The minimum rows threshold to enable parallel get for primary key index in shared-data mode.
CONF_mInt64(pk_index_parallel_execution_min_rows, "16384");
// The threadpool max thread num for pk index get in shared-data mode.
CONF_mInt32(pk_index_parallel_execution_threadpool_max_threads, "0");
// The queue size for pk index parallel get threadpool in shared-data mode.
CONF_mInt32(pk_index_parallel_execution_threadpool_size, "1048576");
// Maximum number of per-output-segment .lcrm reads kept in flight by
// RowsMapperIterator during light COMPACTION publish. The unit is **sub-chunks**
// (each lake_rows_mapper_sub_chunk_bytes in size, never crossing a segment
// boundary): K controls how many sub-chunk reads stay in flight, decoupled from
// segment count. Memory bound = K * lake_rows_mapper_sub_chunk_bytes. Each chunk
// owns its own RandomAccessFile (no shared file-class state across tasks) and
// is consumed in segment order via vector::swap (zero memcpy when a segment
// fits one sub-chunk). Set to 1 to disable pipelining and fall back to the
// sequential single-shot read path.
CONF_mInt32(lake_rows_mapper_read_parallelism, "32");
// Sub-chunk granularity for RowsMapperIterator pipelined reads. Each segment is
// split into ceil(segment_bytes / sub_chunk_bytes) sub-chunks that the iterator
// pipelines independently. Smaller values raise the achievable parallelism for
// few-but-large output segments at the cost of more range-reads and an extra
// memcpy on consume. Defaults to 4 MiB (starcache disk-tier block-friendly).
CONF_mInt64(lake_rows_mapper_sub_chunk_bytes, "4194304");
// Memory-pressure gate for the parallel prefetch paths used while rebuilding the shared-data
// primary key index. When the update mem tracker is already past this percent (0-100) of its
// limit, the rebuild falls back to a single-pass loop that holds only one decoded column at a
// time, trading the cold-start latency win for bounded peak memory. Gates parallel reads of
// del, segment, and other files during the rebuild.
CONF_mInt32(pk_index_parallel_rebuild_mem_ratio, "50");
// Memtable flush threadpool max thread num for pk index in shared-data mode.
CONF_mInt32(pk_index_memtable_flush_threadpool_max_threads, "0");
// The queue size for pk index memtable flush threadpool in shared-data mode.
CONF_mInt32(pk_index_memtable_flush_threadpool_size, "2048");
// Max threads for lake partial update segment-level parallelism.
// <= 0 means use half of CPU core count.
CONF_mInt32(lake_partial_update_thread_pool_max_threads, "0");
// Queue size for the lake partial update threadpool.
CONF_mInt32(lake_partial_update_thread_pool_queue_size, "2048");
// The maximum number of memtables for pk index in shared-data mode.
CONF_mInt32(pk_index_memtable_max_count, "2");
// The maximum wait flush timeout for pk index memtable in shared-data mode, in milliseconds.
CONF_mInt64(pk_index_memtable_max_wait_flush_timeout_ms, "30000");
// The parameters for pk index size-tiered compaction strategy.
CONF_mInt64(pk_index_size_tiered_min_level_size, "131072");
CONF_mInt64(pk_index_size_tiered_level_multiplier, "10");
CONF_mInt64(pk_index_size_tiered_max_level, "5");
// Used to control the sampling interval size for SSTable files.
CONF_mInt64(pk_index_sstable_sample_interval_bytes, "16777216");
// Controls merge condition evaluation behavior within the same transaction for primary key tables.
// When enabled (true), allows load spilling and parallel execution optimizations for condition updates
// by skipping merge condition checks on data from the same transaction. This improves performance
// when ingesting large batches with condition updates, as same-transaction conflicts don't need
// complex comparison logic.
// Default: false (conservative, validates all conditions even within same transaction)
CONF_mBool(ignore_merge_condition_inside_same_transaction, "false");
// We support real-time compaction strategy for primary key tables in shared-data mode.
// This real-time compaction strategy enables compacting rowsets across multiple levels simultaneously.
// The parameter `size_tiered_max_compaction_level` defines the maximum compaction level allowed in a single compaction task.
CONF_mInt32(size_tiered_max_compaction_level, "3");
CONF_mInt64(size_tiered_min_level_size, "131072");
CONF_mInt64(size_tiered_level_multiple, "5");
CONF_mInt64(size_tiered_level_multiple_dupkey, "10");
CONF_mInt64(size_tiered_level_num, "7");

// random compaction strategy is only used for chaos test,
// should never be true in prodution.
CONF_mBool(chaos_test_enable_random_compaction_strategy, "false");

CONF_Bool(enable_check_string_lengths, "true");

// Whether a load rejects a row whose CHAR value holds a byte other than NUL after a NUL byte, such as 'b\0x'. A CHAR
// value ends at its first NUL. When false, the load keeps the bytes before the first NUL and drops the others. NUL bytes
// alone after the first NUL are accepted and dropped either way. Covers the loads that write through the table sink
// (INSERT, Stream Load, Broker Load, Routine Load, FILES() and pipes), not Spark Load. The sink reads the value once per
// chunk, so a change applies to the chunks validated after it, including chunks of loads that are running.
CONF_mBool(enable_check_char_bytes_after_nul, "false");

// Whether the CSV reader uses SIMD compares to split rows into fields: to find the column delimiters of a row when the
// column delimiter is one character, and, when an enclose or escape character is set, to skip the bytes of a field that
// are none of the delimiter, enclose and escape characters. When false it uses one memchr per field, or looks at one
// byte at a time when an enclose or escape character is set. Rows of long fields, 256 bytes a field and more, are split
// with one memchr per field whatever the value: that is the faster way for them. Only the speed differs: the parsed
// rows are the same either way. This covers CSV data in loading and in queries on files, and Hive text files that set
// neither an enclose nor an escape character (with one set, Hive text files are split by other code, which this does
// not change). A change applies to readers created after it, that is, to files and Stream Load pipes opened from then
// on.
CONF_mBool(enable_simd_csv, "true");

// Max row source mask memory bytes, default is 200M.
// Should be smaller than compaction_mem_limit.
// When the row source mask buffer exceeds this, it will be persisted to a temporary file on the disk.
CONF_Int64(max_row_source_mask_memory_bytes, "209715200");

// Port to start debug http server in BE
CONF_Int32(be_http_port, "8040");
CONF_Alias(be_http_port, webserver_port);
// Number of http workers in BE
CONF_Int32(be_http_num_workers, "48");
// Period to update rate counters and sampling counters in ms.
CONF_mInt32(periodic_counter_update_period_ms, "500");

CONF_Int32(arrow_flight_port, "-1");

// Used for mini Load. mini load data file will be removed after this time.
CONF_Int64(load_data_reserve_hours, "4");
// log error log will be removed after this time
CONF_mInt64(load_error_log_reserve_hours, "48");

// --- Rejected records sync daemon (Phase 3 of the rejected_records feature) ---
// How often the RejectedRecordSyncDaemon wakes up to scan local JSON Lines
// files produced by RejectedRecordWriter. A tick that finds no new files is
// a no-op; batches are flushed either when a tick picks up files or when a
// single scan accumulates more than `rejected_record_sync_max_batch_rows`
// rows worth of records.
CONF_mInt32(rejected_record_sync_interval_sec, "30");
// Upper bound on rows included in one merge-commit Stream Load batch. The
// daemon splits larger backlogs across consecutive ticks rather than
// attempting a single oversized transaction. The row cap is enforced
// line-by-line inside a file, so a single giant file won't blow past
// the limit.
CONF_mInt32(rejected_record_sync_max_batch_rows, "10000");
// Byte cap on the accumulated Stream Load payload. When the read-and-
// concat loop crosses this threshold it commits the current batch and
// starts a fresh payload, which prevents a load with very wide rows or
// very long error messages from producing an HTTP PUT body big enough
// to OOM the BE / FE / intermediate proxies. 32 MiB matches the FE's
// default streaming_load_max_mb.
CONF_mInt64(rejected_record_sync_max_batch_bytes, "33554432");
// Upper bound on the tick interval when post_to_stream_load has been
// failing persistently. The daemon doubles its sleep after every
// failure until this cap is reached, then stays there until a tick
// succeeds. Useful for the common outage pattern where the FE is down
// for minutes-to-hours and the default 30s interval would otherwise
// keep pounding the dead endpoint and spamming WARN logs.
CONF_mInt32(rejected_record_sync_max_backoff_sec, "600");
// How long the daemon keeps unsyncable local files around before garbage
// collecting them. Sync failures (FE down, auth error, table missing) keep
// the files for re-sync; anything older than this is discarded so a
// misconfigured cluster cannot slowly fill the store path.
CONF_mInt32(rejected_record_local_retention_hours, "24");
// Kill switch for the daemon. Defaults to false during the phased rollout
// so clusters that upgrade to a Phase 3 binary do not start shipping
// rejected records into _statistics_.rejected_records until the operator
// has verified the table exists and set log_rejected_record_num > 0 on
// targeted loads.
CONF_mBool(enable_rejected_record_sync, "false");
// Maximum time the daemon waits for the FE Stream Load endpoint per post.
// Default is deliberately longer than the default load timeout because
// merge-commit batches synchronously across multiple BEs and may sit in
// the FE-side commit queue briefly.
CONF_mInt32(rejected_record_sync_post_timeout_sec, "60");
// Whether to execute load channel RPC requests asynchronously, that is,
// to run RPCs in a separate thread pool instead of within BRPC workers
CONF_mBool(enable_load_channel_rpc_async, "true");
// Maximum threads in load channel RPC thread pool. Default: -1 (auto-set to CPU cores),
// aligning with brpc workers' default (brpc_num_threads) to keep compatible after
// switching from sync to async mode
CONF_mInt32(load_channel_rpc_thread_pool_num, "-1");
// The queue size for Load channel rpc thread pool
CONF_Int32(load_channel_rpc_thread_pool_queue_size, "1024000");
// Time(seconds) for load channel to wait for clean up load id after aborted.
//
// When a load job is cancelled or failed, load channel will be aborted.
// In order to reject any late-arrival request, load channel will keep
// the aborted load id for this duration before cleaning up.
// * Setting it too small may cause late-arrival requests being accepted incorrectly.
// * Setting it too large may cause resources to be held for a long time.
// NOTE: The background thread will clean up periodically.
// In production, the minimum interval is 60 seconds.
// Default is 600 seconds.
CONF_mInt32(load_channel_abort_clean_up_delay_seconds, "600");
// Number of thread for async delta writer.
// Default value is max(cpucores/2, 16)
CONF_mInt32(number_tablet_writer_threads, "0");
CONF_mInt64(max_queueing_memtable_per_tablet, "2");
// when memory limit exceed and memtable last update time exceed this time, memtable will be flushed
// 0 means disable
CONF_mInt64(stale_memtable_flush_time_sec, "0");

// delta writer hang after this time, be will exit since storage is in error state
CONF_Int32(be_exit_after_disk_write_hang_second, "60");

// Automatically detect whether a char/varchar column to use dictionary encoding
// If the number of keys in a dictionary is greater than this fraction of the total number of rows
// turn off dictionary dictionary encoding. This only will detect first chunk
// set to 1 means always use dictionary encoding
CONF_Double(dictionary_encoding_ratio, "0.7");

// Some data types use dictionary encoding, and this configuration is used to control
// the size of dictionary pages. If you want a higher compression ratio, please increase
// this configuration item, but be aware that excessively large values may lead to
// performance degradation.
CONF_Int32(dictionary_page_size, "1048576");

CONF_Int32(small_dictionary_page_size, "4096");

// compression dict column-level compression dictionary (a ZSTD dictionary). Master switch checked at the write
// gate (segment_writer); when false, columns flagged use_zstd_compression fall back
// to plain per-column ZSTD with no compression dict. Independent of the per-column
// flag so it can be flipped at runtime as an operational safety valve.
//
// DEFAULT IS true: this switch ships only in builds that already contain the reader
// (ColumnMetaPB.zstd_compression_dict_page, field 35, merged ahead of the write side),
// and a dictionary page is only ever written for columns the user nominated through
// the zstd_compression_columns table property -- a cluster that never sets the
// property writes no dictionary pages regardless of this default.
//
// The one window that still needs care is a rolling upgrade FROM a release that
// predates the reader: a compression dict data page is a ZSTD frame compressed
// against a raw-content dictionary (dictID=0), so its frame header carries no signal
// that a dictionary is required, and an old BE would decompress it WITHOUT the
// dictionary and hit ZSTD corruption. During such an upgrade, do not add
// zstd_compression_columns to any table (or set this to false) until every BE is
// upgraded. WARNING: once a cluster has written compression dict segments it cannot
// be downgraded below the reader build (old BEs cannot read or compact those
// segments). Same reasoning covers cross-replica clone/replication during a
// mixed-version window.
CONF_mBool(enable_zstd_compression_dict, "true");
// Bytes sampled from the first eligible data page to build the compression dict
// ("first-page sampling" mode). ~one 64KB data page by default.
CONF_mInt32(zstd_compression_dict_sample_bytes, "65536");
// Minimum encoded_values size (bytes) of a data page for it to be used as the
// dictionary sample. Guards against building a garbage dict from a tiny/near
// empty first page and permanently marking the column dict-ready.
CONF_mInt32(zstd_compression_dict_min_sample_bytes, "1024");
// How much smaller the trial pages must get before the per-column compression
// dictionary is kept, as a fraction. The writer compresses the first
// kZstdDictTrialPages pages after the sample both ways and compares; below this
// the dictionary is dropped for the whole column.
//
// A dictionary is not free: a page of its own per column per segment, a load per
// segment on every read, and a decision that cannot be revisited once pages
// reference it. So the default asks for a clear win rather than a measurable one.
// Measured across 13 corpora x 3 page sizes: at 0.10 the dictionary is kept only
// where it earns 10%+ (agent-log columns and replayed text at 64KB), and the cost
// is turning down gains of 5-9% that cluster at 256KB pages, where a plain page
// already captures most of the repetition. Lower it to about 0.05 to take those
// too. Values below 0 are treated as 0.
CONF_mDouble(zstd_compression_dict_min_gain, "0.10");

// Just like dictionary_encoding_ratio, dictionary_encoding_ratio_for_non_string_column is used for
// no-string column.
CONF_Double(dictionary_encoding_ratio_for_non_string_column, "0");

// The minimum chunk size for dictionary encoding speculation
CONF_Int32(dictionary_speculate_min_chunk_size, "10000");

// Whether to use special thread pool for streaming load to avoid deadlock for
// concurrent streaming loads. The maximum number of threads and queue size are
// set INT32_MAX which indicate there is no limit for the thread pool. Note you
// don't need to change these configurations in general.
CONF_mBool(enable_streaming_load_thread_pool, "true");
CONF_Int32(streaming_load_thread_pool_num_min, "0");
CONF_Int32(streaming_load_thread_pool_idle_time_ms, "2000");

// The maximum amount of data that can be processed by a stream load
CONF_mInt64(streaming_load_max_mb, "102400");
// Some data formats, such as JSON, cannot be streamed.
// Therefore, it is necessary to limit the maximum number of
// such data when using stream load to prevent excessive memory consumption.
CONF_mInt64(streaming_load_max_batch_size_mb, "100");
// The alive time of a TabletsChannel.
// If the channel does not receive any data till this time,
// the channel will be removed.
CONF_Int32(streaming_load_rpc_max_alive_time_sec, "1200");
// The timeout of a rpc to open the tablet writer in remote BE.
// actual timeout is min(tablet_writer_open_rpc_timeout_sec, load_timeout_sec / 2)
CONF_mInt32(tablet_writer_open_rpc_timeout_sec, "300");
// Combined lock-wait budget for receiving a replicated segment, in milliseconds.
// The deadline is computed at the BRPC handler entry and shared by both channel locks.
// Nonpositive values use be_exit_after_disk_write_hang_second converted to milliseconds; a positive value overrides it.
CONF_mInt32(tablet_writer_add_segment_lock_timeout_ms, "0");
// make_snapshot rpc timeout
CONF_Int32(make_snapshot_rpc_timeout_ms, "20000");
// Deprecated, use query_timeout instread
// the timeout of a rpc to process one batch in tablet writer.
// you may need to increase this timeout if using larger 'streaming_load_max_mb',
// or encounter 'tablet writer write failed' error when loading.
// CONF_Int32(tablet_writer_rpc_timeout_sec, "600");
// OlapTableSink sender's send interval, should be less than the real response time of a tablet writer rpc.
CONF_mInt32(olap_table_sink_send_interval_ms, "10");

// The interval that the secondary replica checks it's status on the primary replica if the last check rpc successes.
CONF_mInt32(load_replica_status_check_interval_ms_on_success, "15000");
// The interval that the secondary replica checks it's status on the primary replica if the last check rpc fails.
CONF_mInt32(load_replica_status_check_interval_ms_on_failure, "2000");
// If load rpc timeout is larger than this value, slow log will be printed every time,
// if smaller than this value, will reduce slow log print frequency.
// 0 is print slow log every time.
CONF_mInt32(load_rpc_slow_log_frequency_threshold_seconds, "60");
// Whether to enable load diagnose. The diagnosis is initiated by OlapTableSink when meeting brpc timeout
// from LoadChannel. It will send rpc to LoadChannel to check the status.
CONF_mBool(enable_load_diagnose, "true");
// The timeout of the diagnosis rpc sent from OlapTableSink to LoadChannel
CONF_mInt32(load_diagnose_send_rpc_timeout_ms, "2000");
// If the rpc timeout exceeds this threshold, then profile diagnostics will be performed every time
// a timeout occurs; if it is below this threshold, diagnostics will be performed once every 20 timeouts.
// This is used to avoid frequent diagnostics for real-time loads which have a smaller brpc timeout.
CONF_mInt32(load_diagnose_rpc_timeout_profile_threshold_ms, "60000");
// If the rpc timeout exceeds this threshold, then stack trace diagnostics will be enabled.
// OlapTableSink will send stack trace request to the target BE.
CONF_mInt32(load_diagnose_rpc_timeout_stack_trace_threshold_ms, "600000");
// Used in load fail point. The brpc timeout used to simulate brpc exception "[E1008]Reached timeout"
CONF_mInt32(load_fp_brpc_timeout_ms, "-1");
// Used in load fail point. The block time to simulate TabletsChannel::add_chunk spends much time
CONF_mInt32(load_fp_tablets_channel_add_chunk_block_ms, "-1");

// The interval for performing stack trace to control the frequency.
CONF_mInt64(diagnose_stack_trace_interval_ms, "1800000");

CONF_Bool(enable_load_segment_parallel, "false");
CONF_Int32(load_segment_thread_pool_num_max, "128");
CONF_Int32(load_segment_thread_pool_queue_size, "10240");

// Enable segment metadata filter for lake tables.
// When enabled, segments whose sort key range does not intersect with query predicates will be skipped.
CONF_mBool(enable_lake_segment_metadata_filter, "true");

// Once a query scan of a lake tablet has opened its segments, split or not, start filling the local cache with the
// index pages its reads need next -- the short key index of every segment, the zone map, bloom filter and bitmap
// index roots of the predicate columns, and the ordinal index roots of the read columns and the dictionary pages of
// those whose data pages are all dictionary-encoded -- asynchronously, without waiting for them. The reads then join
// those fills instead of fetching one page after another. The bitmap index lookups of EQ and IN predicates likewise
// ask for the dictionary pages of all their values at once, and then for the pages of all the bitmaps they selected,
// before reading them. So do the row lookups of a global late materialization: they ask for the ordinal index roots
// and dictionary pages of the looked-up columns of all the segments they read, and then for the pages that hold the
// looked-up rows, before reading any segment. Takes effect only for queries and only while the remote I/O scheduler is
// enabled and initialized (remote_io_scheduler_enable); otherwise, and when a file cannot be warmed, the scan or lookup
// reads its pages as before. Independent of lake_scan_parallel_segment_open.
CONF_mBool(lake_scan_warm_index, "true");

// When a prepared-split scan's main morsel queue is momentarily empty (its seed page-pruning is still
// running), it issues an extra PRE_REFINEMENT_COARSE morsel over an un-pruned segment range to keep
// otherwise-idle drivers busy until the refined ranges land. Set to false to disable that pre-refinement
// path: idle drivers simply wait for the pruned ranges instead. Disabling never drops data (the coarse
// range is always a superset that the refined ranges subtract from) -- it only trades early parallelism
// for less redundant coarse scanning. Only affects the enable_lake_prepared_physical_split_scan path.
CONF_mBool(enable_lake_prepared_split_pre_refinement, "true");

// While the remote I/O scheduler is enabled (remote_io_scheduler_enable), a lake query scan opens the segments of all
// rowsets of a tablet at once on the load segment thread pool, one task per segment, instead of one rowset after
// another, and builds the rowsets' iterators in parallel. Has no effect while the scheduler is off. Loads, compaction
// and the other readers keep following enable_load_segment_parallel.
CONF_mBool(lake_scan_parallel_segment_open, "true");

// When a query scan reads a tablet's segments one after another (a tablet not split across scan tasks), the next
// segments start fetching the first blocks they will read while the current one is still read, once it has asked for
// all of its own: up to this many segments ahead. A next segment starts only while they all hold fewer than
// remote_prefetch_window_blocks blocks not read yet, so the segment started last can take that to about twice the
// window. 0 starts each segment's read-ahead only when its turn comes.
CONF_mInt32(lake_scan_read_ahead_segments, "16");

// The cache blocks the query scans of a node may have asked for ahead of their reads and not read yet, all scans
// together: the blocks remote_prefetch_window_blocks lets each segment reader keep ahead, and those of the segments
// lake_scan_read_ahead_segments starts early. The windows reading ahead share it equally: each keeps at most the limit
// divided by their number (at least one block), so a scan that starts later still gets its share. While the node holds
// this many, a window asks for no more blocks and a tablet scan starts no next segment early; their reads fetch what
// they need as they reach it. The blocks a read is about to consume are always fetched. Blocks are reserved atomically,
// so concurrent scans never take the total past the limit. 0 means no limit.
CONF_mInt64(lake_scan_read_ahead_max_blocks, "2048");

// Fragment thread pool
CONF_Int32(fragment_pool_thread_num_min, "64");
CONF_Int32(fragment_pool_thread_num_max, "4096");
CONF_Int32(fragment_pool_queue_size, "2048");

// Spill to disk when query
// Writable scratch directories, splitted by ";"
CONF_String(query_scratch_dirs, "${STARROCKS_HOME}");

// For each io buffer size, the maximum number of buffers the IoMgr will hold onto
// With 1024B through 8MB buffers, this is up to ~2GB of buffers.
CONF_Int32(max_free_io_buffers, "128");

CONF_Bool(disable_mem_pools, "false");

// Whether to allocate chunk using mmap. If you enable this, you'd better to
// increase vm.max_map_count's value whose default value is 65530.
// you can do it as root via "sysctl -w vm.max_map_count=262144" or
// "echo 262144 > /proc/sys/vm/max_map_count"
// NOTE: When this is set to true, you must set chunk_reserved_bytes_limit
// to a relative large number or the performace is very very bad.
CONF_Bool(use_mmap_allocate_chunk, "false");

// for pprof
CONF_String(pprof_profile_dir, "${STARROCKS_HOME}/log");
// The directory of the flamegraph tool, which should contains pprof, stackcollapse-go.pl, and flamegraph.pl.
CONF_String(flamegraph_tool_dir, "${STARROCKS_HOME}/bin/flamegraph");

// to forward compatibility, will be removed later
CONF_mBool(enable_token_check, "true");

// Whether to require Basic Auth for the BE HTTP endpoints. Default false for backward
// compatibility. Immutable; requires a BE restart to change. When true:
// - Exempt are the token-gated internal transport (BE-to-BE tablet clone and internal load
//   download: /api/_tablet/_download, /api/_download_load), and the Stream Load and transaction
//   endpoints, which authenticate inside the handler.
// - Every other endpoint requires a user the FE leader authenticates, including the health probe
//   and the Prometheus metrics (/api/health, /metrics, /metrics/memory), which need no privilege.
//   Most admin endpoints also require a SYSTEM privilege, such as OPERATE.
//   allow_anonymous_health_probe exempts /api/health.
CONF_Bool(enable_http_auth, "false");

// Whether /api/health answers requests without credentials when enable_http_auth is true. Set it
// to true when an orchestrator, such as the kubelet running Kubernetes startup, liveness and
// readiness probes, calls /api/health without credentials. No effect when enable_http_auth is false.
CONF_mBool(allow_anonymous_health_probe, "false");

// Whether to enable the BE `/api/_stop_be` HTTP endpoint. When `false`, requests
// to that endpoint are rejected with HTTP 403 and the BE process is not exited.
// This config is static and requires a BE restart to take effect.
CONF_Bool(enable_stop_be_action, "true");

// to open/close system metrics
CONF_Bool(enable_system_metrics, "true");

// Collect JVM memory metrics. No JVM is created for this: collection starts once a JVM exists
// in the process, for example after HDFS access, a JNI scanner, or a Java UDF.
CONF_Bool(enable_jvm_metrics, "true");

// Count the committed JVM heap and non-heap memory in the "jvm" memory tracker under the process
// tracker, so the BE memory limit includes it. Updated by the JVM metrics hook, so it needs
// enable_jvm_metrics. When turned off, the next round releases the tracked memory.
CONF_mBool(enable_jvm_memory_tracker, "true");

CONF_mBool(enable_prefetch, "true");

// Number of cores StarRocks will used, this will effect only when it's greater than 0.
// Otherwise, StarRocks will use all cores returned from "/proc/cpuinfo".
CONF_Int32(num_cores, "0");

// When BE start, If there is a broken disk, BE process will exit by default.
// Otherwise, we will ignore the broken disk,
CONF_Bool(ignore_broken_disk, "false");

// Writable scratch directories
CONF_String(scratch_dirs, "/tmp");

// If false and --scratch_dirs contains multiple directories on the same device,
// then only the first writable directory is used
// CONF_Bool(allow_multiple_scratch_dirs_per_device, "false");

// Linux transparent huge page.
CONF_Bool(madvise_huge_pages, "false");

// Whether use mmap to allocate memory.
CONF_Bool(mmap_buffers, "false");

// Sleep time in seconds between memory maintenance iterations
CONF_mInt64(memory_maintenance_sleep_time_s, "10");

// Aligement
CONF_Int32(memory_max_alignment, "16");

// write buffer size before flush
CONF_mInt64(write_buffer_size, "104857600");

// Following 2 configs limit the memory consumption of load process on a Backend.
// eg: memory limit to 80% of mem limit config but up to 100GB(default)
// NOTICE(cmy): set these default values very large because we don't want to
// impact the load performace when user upgrading StarRocks.
// user should set these configs properly if necessary.
CONF_Int32(query_max_memory_limit_percent, "90");
CONF_Double(query_pool_spill_mem_limit_threshold, "1.0");
CONF_Int64(load_process_max_memory_limit_bytes, "107374182400"); // 100GB
// It's is a soft limit, when this limit is hit,
// memtable in delta writer will be flush to reduce memory cost.
// Load memory beyond this limit is allowed.
CONF_Int32(load_process_max_memory_limit_percent, "30"); // 30%
// It's hard limit ratio, when this limit is hit, new loading task will be rejected.
// we can caculate and got the hard limit percent.
// E.g.
//  load_process_max_memory_limit_percent is 30%,
//  load_process_max_memory_hard_limit_ratio is 2.
//  then hard limit percent is 30% * 2 = 60%.
//  And when hard limit percent is larger than process limit percent,
//  use process limit percent as hard limit percent.
CONF_mDouble(load_process_max_memory_hard_limit_ratio, "2");
CONF_mBool(enable_new_load_on_memory_limit_exceeded, "false");
CONF_Int64(compaction_max_memory_limit, "-1");
CONF_Int32(compaction_max_memory_limit_percent, "100");
CONF_Int64(compaction_memory_limit_per_worker, "2147483648"); // 2GB
// Release retained chunk capacity in compaction when the current tracker consumption exceeds this percentage.
// Currently only used by PK compaction in shared-nothing mode.
// Set it to a negative value to disable this behavior.
CONF_mInt32(compaction_chunk_reset_memory_tracker_threshold_percent, "-1");
CONF_String(consistency_max_memory_limit, "10G");
CONF_Int32(consistency_max_memory_limit_percent, "20");
// Percentage of the process memory limit used by the update (primary key) mem tracker and index cache.
CONF_mInt32(update_memory_limit_percent, "60");
// Metadata cache limit for shared-nothing mode. Not working for PK table now.
// Disable metadata cache when metadata_cache_memory_limit_percent <= 0.
CONF_mInt32(metadata_cache_memory_limit_percent, "30"); // 30%

// If enable_retry_apply is set to true, the system will attempt retries when apply fails.
// Retry scenarios for apply operations include the following cases:
//   1. ​Retry indefinitely for explicitly retryable errors (e.g., memory limits)
// ​  2. No retry for explicitly non-retryable errors (e.g., Corruption) → Directly enter error state
// ​  3. Retry until timeout: If still failing after timeout duration → Enter error state
CONF_mBool(enable_retry_apply, "true");
CONF_mInt32(retry_apply_interval_second, "30");
CONF_mInt32(retry_apply_timeout_second, "7200");

// Update interval of tablet stat cache.
CONF_mInt32(tablet_stat_cache_update_interval_second, "300");

// Whether to use accurate row count for lake primary key tablets by reading delete vectors from object storage.
// When enabled, each rowset's delete vector is fetched from remote storage to deduct deleted rows, which may
// significantly increase the overhead of get_tablet_stats RPC.
// When disabled, the approximate num_dels field stored in rowset metadata is used,
// which avoids remote I/O but may slightly overcount rows that are deleted but not yet compacted.
CONF_mBool(lake_enable_accurate_pk_row_count, "true");

// Threshold in milliseconds for logging slow tablet stat collection tasks.
// When a single tablet stat task takes longer than this threshold, a warning log is emitted
// with diagnostic info (tablet_id, version, rowset count, accurate_mode, elapsed time).
// Default is 5 minutes (300000 ms).
CONF_mInt64(lake_tablet_stat_slow_log_ms, "300000");

// Result buffer cancelled time (unit: second).
CONF_mInt32(result_buffer_cancelled_interval_time, "300");

// The increased frequency of priority for remaining tasks in BlockingPriorityQueue.
CONF_mInt32(priority_queue_remaining_tasks_increased_frequency, "512");

// Whether ThreadPool swallows an exception thrown by a task and keeps the worker running.
//
// false (default): the task body has no enclosing catch clause, so an escaping exception
// finds no handler and terminates the process at the throw point. Loud, and no task can
// report success without having produced a result.
//
// true: the exception is logged and the worker moves on to the next task. This keeps the
// process alive but does NOT make the task exception safe -- a task whose result write is
// skipped while its completion signal still fires is reported to its waiter as success.
// Only turn this on to mitigate a crash loop, and expect the failure to become silent.
CONF_mBool(enable_threadpool_catch_task_exception, "false");

// Sync tablet_meta when modifing meta.
CONF_mBool(sync_tablet_meta, "false");

// Default thrift rpc timeout ms.
CONF_mInt32(thrift_rpc_timeout_ms, "5000");

CONF_Bool(thrift_rpc_strict_mode, "true");
// rpc max string body size. 0 means unlimited
CONF_Int32(thrift_rpc_max_body_size, "0");

// Maximum valid time for a thrift rpc connection. Just be consistent with FE's thrift_client_timeout_ms.
// The connection will be closed if it has existed in the connection pool for longer than this value.
CONF_Int32(thrift_rpc_connection_max_valid_time_ms, "5000");

// The Thrift RPC timeout (in milliseconds) used by BE stream-load plan (put) and
// txn prepare/commit calls sent to the FE.
// NOTE: renamed from `txn_commit_rpc_timeout_ms`, which is kept as a backward-compatible alias.
CONF_mInt32(stream_load_thrift_rpc_timeout_ms, "60000");
CONF_Alias(stream_load_thrift_rpc_timeout_ms, txn_commit_rpc_timeout_ms);

// If set to true, metric calculator will run
CONF_Bool(enable_metric_calculator, "true");

// Max consumer num in one data consumer group, for routine load.
CONF_mInt32(max_consumer_num_per_group, "3");

// Max pulsar consumer num in one data consumer group, for routine load.
CONF_mInt32(max_pulsar_consumer_num_per_group, "10");

// Max number of idle routine load data consumers kept for reuse. The default covers the consumer groups of at
// least 16 concurrent tasks per node (3 consumers each, see max_consumer_num_per_group); when the pool is full,
// returning a consumer evicts the one idle for the longest.
CONF_mInt32(routine_load_kafka_consumer_pool_size, "64");

// How long a routine load Kafka consumer holds off the next fetch of a partition once its local queue is over
// queued.min.messages or queued.max.messages.kbytes: librdkafka's fetch.queue.backoff.ms, 1000 ms by default.
// librdkafka does not fetch earlier when the queue drains, so a consumer that reads its queue in less time waits for
// the rest of it. A job's property.fetch.queue.backoff.ms overrides it, a negative value keeps librdkafka's default,
// and values above 300000 count as 300000. 0 makes librdkafka's broker thread poll in a busy loop while the queue
// stays over those thresholds. After a change, the pool no longer reuses consumers created before it.
CONF_mInt32(routine_load_kafka_fetch_queue_backoff_ms, "10");

// kafka request timeout
CONF_Int32(routine_load_kafka_timeout_second, "10");

// pulsar request timeout
CONF_Int32(routine_load_pulsar_timeout_second, "10");

// Is set to true, index loading failure will not cause BE exit,
// and the tablet will be marked as bad, so that FE will try to repair it.
// CONF_Bool(auto_recover_index_loading_failure, "false");

// Max external scan cache batch count, means cache max_memory_cache_batch_count * batch_size row
// default is 20, batch_size's defualt value is 1024 means 20 * 1024 rows will be cached
CONF_mInt32(max_memory_sink_batch_count, "20");

// This configuration is used for the context gc thread schedule period
// note: unit is minute, default is 5min
CONF_mInt32(scan_context_gc_interval_min, "5");

// es scroll keep-alive.
CONF_String(es_scroll_keepalive, "5m");

// HTTP connection timeout for es.
CONF_Int32(es_http_timeout_ms, "5000");

// es index max result window, and this value affects batch size.
// if request batch size exceeds this value, ES will return bad request(400)
// https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules.html
CONF_Int32(es_index_max_result_window, "10000");

// The max client cache number per each host.
// There are variety of client cache in BE, but currently we use the
// same cache size configuration.
// TODO(cmy): use different config to set different client cache if necessary.
CONF_Int32(max_client_cache_size_per_host, "10");

// Dir to save files downloaded by SmallFileMgr
CONF_String(small_file_dir, "${STARROCKS_HOME}/lib/small_file/");
// path gc
CONF_Bool(path_gc_check, "true");
CONF_Int32(path_gc_check_interval_second, "86400");
CONF_mInt32(path_gc_check_step, "1000");
CONF_mInt32(path_gc_check_step_interval_ms, "10");
CONF_mInt32(path_scan_interval_second, "86400");

// The following 2 configs limit the max usage of disk capacity of a data dir.
// If both of these 2 threshold reached, no more data can be writen into that data dir.
// The percent of max used capacity of a data dir
CONF_mInt32(storage_flood_stage_usage_percent, "95"); // 95%
// The min bytes that should be left of a data dir
CONF_mInt64(storage_flood_stage_left_capacity_bytes, "107374182400"); // 100GB
// When choosing storage root path for tablet creation, disks with usage larger than the
// average value by `storage_high_usage_disk_protect_ratio` won't be chosen at first.
CONF_mDouble(storage_high_usage_disk_protect_ratio, "0.1"); // 10%

// Number of thread for flushing memtable per store.
CONF_mInt32(flush_thread_num_per_store, "2");

// Number of thread for flushing memtable per store in shared-data mode.
// Default value is cpu cores * 2
CONF_mInt32(lake_flush_thread_num_per_store, "0");

// Config for tablet meta checkpoint.
CONF_mInt32(tablet_meta_checkpoint_min_new_rowsets_num, "10");
CONF_mInt32(tablet_meta_checkpoint_min_interval_secs, "600");

// Maximum size of a single message body in all protocols.
CONF_Int64(brpc_max_body_size, "2147483648");
// Max unwritten bytes in each socket, if the limit is reached, Socket.Write fails with EOVERCROWDED.
CONF_Int64(brpc_socket_max_unwritten_bytes, "1073741824");
// brpc connection types, "single", "pooled", "short".
CONF_String_enum(brpc_connection_type, "single", "single,pooled,short");
// Only takes effect when brpc_connection_type is "pooled". Maps to brpc's -max_connection_pool_size.
// Note this is the capacity of the idle-connection cache of a single remote endpoint, NOT a cap on the
// number of connections: when no idle connection is available a new one is always created, and on return
// the connection is closed if the pool already holds this many. A value below the peak concurrency makes
// the excess connections be created and closed repeatedly, which behaves like short connections and burns
// ephemeral ports. Set it no lower than the peak number of in-flight RPCs to a single peer.
// brpc re-reads the flag on every pooled get/return, so updating this config takes effect immediately.
CONF_mInt32(brpc_max_connection_pool_size, "100");
// If the amount of data to be sent by a single channel of brpc exceeds brpc_socket_max_unwritten_bytes
// it will cause rpc to report an error. We add configuration to ignore rpc overload.
// This may cause process memory usage to rise.
// In the future we need to count the memory on each channel of the rpc. To do application layer rpc flow limiting.
CONF_mBool(brpc_query_ignore_overcrowded, "false");
CONF_mBool(brpc_load_ignore_overcrowded, "true");

// Max number of txns for every txn_partition_map in txn manager.
// this is a self-protection to avoid too many txns saving in manager.
CONF_mInt64(max_runnings_transactions_per_txn_map, "100");

// The tablet map shard size, the value must be power of two.
//
// It is the total number of slots pre-allocated by TabletManager in shared-nothing mode.
// All the tablets hosted on the backend will be hashed and put into the corresponding slots.
// Tablets in the same slots shares the single mutex for R/W ops from TabletManager.
// Increasing this number would greatly reduce the lock contention between tablets in the same slot.
// Recommended setting:
//   tablet_map_shard_size = total_num_of_tablets_in_BE / 512
CONF_Int32(tablet_map_shard_size, "1024");

CONF_String(plugin_path, "${STARROCKS_HOME}/plugin");

// txn_map_lock shard size, the value is 2^n, n=0,1,2,3,4
// this is an enhancement for better performance to manage txn.
CONF_Int32(txn_map_shard_size, "128");

// txn_lock shard size, the value is 2^n, n=0,1,2,3,4
// this is an enhancement for better performance to commit and publish txn.
CONF_Int32(txn_shard_size, "1024");

// Whether to continue to start be when load tablet from header failed.
CONF_Bool(ignore_load_tablet_failure, "false");

// Whether to continue to start be when load tablet from header failed.
CONF_Bool(ignore_rowset_stale_unconsistent_delete, "false");

// The chunk size for vector query engine
CONF_Int32(vector_chunk_size, "4096");

// Valid range: [0-1000].
// `0` will disable late materialization.
// `1000` will enable late materialization always.
CONF_mInt32(late_materialization_ratio, "10");

// Valid range: [0-1000].
// `0` will disable late materialization select metric type.
// `1000` will enable late materialization always select metric type.
CONF_Int32(metric_late_materialization_ratio, "1000");

// Max batched bytes for each transmit request. (256KB)
CONF_Int64(max_transmit_batched_bytes, "262144");
// max chunk size for each tablet write request. (512MB)
// see: https://github.com/StarRocks/starrocks/pull/50302
// NOTE: If there are a large number of columns when loading,
// a too small max_tablet_write_chunk_bytes may cause more frequent RPCs, which may affect performance.
// In this case, we can try to increase the value to avoid the problem.
CONF_mInt64(max_tablet_write_chunk_bytes, "536870912");

CONF_Int16(bitmap_max_filter_items, "30");

// The bitmap max filter ratio, valid value range is: [0-1000].
CONF_Int16(bitmap_max_filter_ratio, "1");

CONF_Bool(bitmap_filter_enable_not_equal, "false");

// Only 1 and 2 is valid.
// When storage_format_version is 1, use origin storage format for Date, Datetime and Decimal
// type.
// When storage_format_version is 2, DATE_V2, TIMESTAMP and DECIMAL_V2 will be used as
// storage format.
CONF_mInt16(storage_format_version, "2");

// IMPORTANT NOTE: changing this config to 1 must require all BEs to be upgraded to new version,
// which support this config.
// DO NOT change this config unless you known how.
// 0 for BITSHUFFLE_NULL
// 1 for LZ4_NULL
CONF_mInt16(null_encoding, "0");

// Do pre-aggregate if effect greater than the factor, factor range:[1-100].
CONF_Int16(pre_aggregate_factor, "80");

#ifdef __x86_64__
// Enable genearate minidump for crash.
CONF_Bool(sys_minidump_enable, "false");

// The minidump dir(generated by google_breakpad).
CONF_String(sys_minidump_dir, "${STARROCKS_HOME}");

// The max minidump files number could exist.
CONF_mInt32(sys_minidump_max_files, "16");

// The max minidump file size could exist.
CONF_mInt32(sys_minidump_limit, "20480");

// Interval(seconds) for cleaning old minidumps.
CONF_mInt32(sys_minidump_interval, "600");
#endif
// dump trace info such as query-id and some runtime state
CONF_Bool(dump_trace_info, "true");
// The maximum number of version per tablet. If the
// number of version exceeds this value, new write
// requests will fail.
CONF_mInt16(tablet_max_versions, "1000");

// The maximum number of pending versions allowed for a primary key tablet
CONF_mInt32(tablet_max_pending_versions, "1000");

// NOTE: it will be deleted.
CONF_mBool(enable_bitmap_union_disk_format_with_set, "false");

// pipeline poller timeout guard. Suggested Value: 500
CONF_mInt64(pipeline_poller_timeout_guard_ms, "-1");
// pipeline fragment prepare timeout guard. Suggested Value: 1000
CONF_mInt64(pipeline_prepare_timeout_guard_ms, "-1");
// pipeline process timeout guard. Suggested Value: 5000
CONF_mInt64(pipeline_process_timeout_guard_ms, "-1");
// pipeline scan timeout guard. Suggested Value: 10000
CONF_mInt64(pipeline_scan_timeout_guard_ms, "-1");
// pipeline runtime filter worker timeout guard. Suggested Value: 2000
CONF_mInt64(pipeline_rf_worker_timeout_guard_ms, "-1");
// pipeline datastream timeout guard. Suggested Value: 2000
CONF_mInt64(pipeline_datastream_timeout_guard_ms, "-1");

// whether to enable large column detection in the pipeline execution framework.
CONF_mBool(pipeline_enable_large_column_checker, "true");

// The number of scan threads pipeline engine.
CONF_Int64(pipeline_scan_thread_pool_thread_num, "0");
CONF_mDouble(pipeline_connector_scan_thread_num_per_cpu, "8");
// Threads in Arrow's process-wide IO pool, which runs Arrow async IO (for example Parquet pre-buffer
// reads through a file without its own ReadAsync). No BE read path uses this pool today: Parquet
// pre-buffer reads run on the scan thread (ParquetChunkFile::ReadAsync). The setting stays as a
// safety valve in case some IO falls into the pool by accident again, such as a new Arrow reader
// over a file without a ReadAsync override. Applied at startup and on every update, so it can be
// changed without a restart. 0 keeps the size Arrow chose for itself: the ARROW_IO_THREADS
// environment variable when it holds a positive integer, 8 otherwise. A value > 0 overrides that.
// Accepted range: [0, 32768].
CONF_mInt32(arrow_io_thread_pool_size, "0");
// Queue size of scan thread pool for pipeline engine.
CONF_Int64(pipeline_scan_thread_pool_queue_size, "102400");
// The number of execution threads for pipeline engine.
CONF_Int64(pipeline_exec_thread_pool_thread_num, "0");
// The number of threads for preparing fragment instances in pipeline engine, vCPUs by default.
// *  "n": positive integer, fixed number of threads to n.
// *  "0": default value, means the same as number of cpu cores.
// * "-n": negative integer, means n times of number of cpu cores.
CONF_Int64(pipeline_prepare_thread_pool_thread_num, "0");
CONF_Int64(pipeline_prepare_thread_pool_queue_size, "102400");
// The number of threads for executing sink io task in pipeline engine, vCPUs by default.
CONF_Int64(pipeline_sink_io_thread_pool_thread_num, "0");
CONF_Int64(pipeline_sink_io_thread_pool_queue_size, "102400");
// The number of threads for automatic partition thread pool. Queue size is 10x thread count.
CONF_Int64(automatic_partition_thread_pool_thread_num, "1000");
// The buffer size of SinkBuffer.
CONF_Int64(pipeline_sink_buffer_size, "64");
// The degree of parallelism of brpc.
CONF_Int64(pipeline_sink_brpc_dop, "64");
// Used to reject coming fragment instances, when the number of running drivers
// exceeds it*pipeline_exec_thread_pool_thread_num.
CONF_Int64(pipeline_max_num_drivers_per_exec_thread, "10240");
CONF_mBool(pipeline_print_profile, "false");
CONF_mBool(pipeline_timeout_diagnostic, "false");
// BE-wide kill switch for the pipeline event scheduler. When false, the event scheduler is
// disabled even if the session variable `enable_pipeline_event_scheduler` is true.
CONF_mBool(enable_pipeline_event_scheduler, "true");
// If this value is greater than 0 and the query time exceeds the timeout, then execute gcore on the process.
CONF_Int64(pipeline_gcore_timeout_threshold_sec, "-1");
CONF_String(pipeline_gcore_output_dir, "${STARROCKS_HOME}/log");

// The arguments of multilevel feedback pipeline_driver_queue. It prioritizes small queries over larger ones,
// when the value of level_time_slice_base_ns is smaller and queue_ratio_of_adjacent_queue is larger.
CONF_Int64(pipeline_driver_queue_level_time_slice_base_ns, "200000000");
CONF_Double(pipeline_driver_queue_ratio_of_adjacent_queue, "1.2");

CONF_Int32(pipeline_analytic_max_buffer_size, "128");
CONF_Int32(pipeline_analytic_removable_chunk_num, "128");
CONF_Bool(pipeline_analytic_enable_streaming_process, "true");
CONF_mBool(pipeline_analytic_enable_removable_cumulative_process, "true");
CONF_Int32(pipline_limit_max_delivery, "4096");

// only used in DCHECK
CONF_mBool(enable_dcheck_on_serde_failure, "false");

CONF_mBool(use_default_dop_when_shared_scan, "true");
/// For parallel scan on the single tablet.
// These three configs are used to calculate the minimum number of rows picked up from a segment at one time.
// It is `splitted_scan_bytes/scan_row_bytes` and restricted in the range [min_splitted_scan_rows, max_splitted_scan_rows].
CONF_mInt64(tablet_internal_parallel_min_splitted_scan_rows, "16384");
// Default is 16384*64, where 16384 is the chunk size in pipeline.
CONF_mInt64(tablet_internal_parallel_max_splitted_scan_rows, "1048576");
// Default is 512MB.
CONF_mInt64(tablet_internal_parallel_max_splitted_scan_bytes, "536870912");
//
// Only when scan_dop is not less than min_scan_dop, this table can use tablet internal parallel,
// where scan_dop = estimated_scan_rows / splitted_scan_rows.
CONF_mInt64(tablet_internal_parallel_min_scan_dop, "4");

// Only the num rows of lake tablet less than lake_tablet_rows_splitted_ratio * splitted_scan_rows, than the lake tablet can be splitted.
CONF_mDouble(lake_tablet_rows_splitted_ratio, "1.5");
// Upper bound on splitted_scan_rows applied ONLY when enable_lake_prepared_physical_split_scan is on:
// min(tablet_internal_parallel_max_splitted_scan_rows, this) cuts big tablets into finer prepared-split
// morsels, never coarser. Default 262144 (1/4 of the shared 1048576 default).
CONF_mInt64(lake_prepared_split_max_splitted_scan_rows, "262144");

// Allow skipping invalid delete_predicate in order to get the segment data back, and do manual correction.
CONF_mBool(lake_tablet_ignore_invalid_delete_predicate, "false");

// The bitmap serialize version.
CONF_Int16(bitmap_serialize_version, "1");
// The max hdfs file handle.
CONF_mInt32(max_hdfs_file_handle, "1000");

CONF_Int64(max_segment_file_size, "1073741824");

// Rewrite partial segment or not.
// if true, partial segment will be rewrite into new segment file first and append other column data
// if false, the data of other column will be append into partial segment file and rebuild segment footer
// we may need the both implementations for perf test for now, so use it to decide which implementations to use
// default: true
CONF_Bool(rewrite_partial_segment, "true");

// Properties to access object storage
CONF_String(object_storage_access_key_id, "");
CONF_String(object_storage_secret_access_key, "");
CONF_String(object_storage_endpoint, "");
CONF_String(object_storage_bucket, "");
// Tencent cos needs to add region information
CONF_String(object_storage_region, "");
CONF_Int64(object_storage_max_connection, "102400");
// Acccess object storage using https.
// this options is applicable only if `object_storage_endpoint` is not specified.
CONF_Bool(object_storage_endpoint_use_https, "false");
// https://github.com/aws/aws-sdk-cpp/issues/587
// https://hadoop.apache.org/docs/current2/hadoop-aws/tools/hadoop-aws/index.html
CONF_Bool(object_storage_endpoint_path_style_access, "false");
// Socket connect timeout for object storage.
// Default is -1, indicate to use the default value in sdk (1000ms)
// Unless you are very far away from your the data center you are talking to, 1000ms is more than sufficient.
CONF_Int64(object_storage_connect_timeout_ms, "-1");
// Request timeout for object storage.
//
// 10 s by default. It is not a deadline on the request: for Curl it is the low speed time, the
// number of milliseconds the transfer may stay below "lowSpeedLimit" (1 byte/s) before the library
// gives up, and for the Poco client it is the socket send/receive timeout. Either way a transfer
// that keeps making progress is never cut off, however long it runs -- only one that has stopped
// moving entirely. Curl rounds the value down to whole seconds; 0 disables the check, and a
// negative value leaves the client on its own default.
//
// Leaving it unset is what made a stalled read wait out the HTTP client's built-in default:
// measured on shared-data cold scans, 1.3% of queries hung for ~59 s each.
CONF_mInt64(object_storage_request_timeout_ms, "10000");
// Request timeout for object storage specialized for rename_file operation.
// if this parameter is 0, use object_storage_request_timeout_ms instead.
CONF_Int64(object_storage_rename_file_request_timeout_ms, "30000");

// Retry strategy for read operation. The following two parameters are the default value of Aws
// DefaultRetryStrategy
CONF_Int64(object_storage_max_retries, "10");
CONF_Int64(object_storage_retry_scale_factor, "25");

// Maximum number of object storage clients (S3 and Azure Blob) cached per client factory.
// Mutable at runtime: the value is snapshotted on each client creation, so a lowered value
// takes effect as cached clients are evicted on subsequent creations. Values below 1 are
// treated as 1.
CONF_mInt64(object_storage_client_cache_size, "8");

CONF_Strings(fallback_to_hadoop_fs_list, "");
CONF_Strings(s3_compatible_fs_list, "s3n://, s3a://, s3://, oss://, cos://, cosn://, obs://, ks3://, tos://");
CONF_mBool(s3_use_list_objects_v1, "false");
// Some S3-compatible stores (e.g. Cloudflare R2) reject a multipart upload whose non-trailing parts
// differ in length. When enabled, every part of an S3 multipart upload except the last one is
// exactly the configured part size, and only the last part may be shorter. The default, false,
// keeps the current behavior, which cuts a part whenever the buffer reaches the part size.
//
// One switch for both S3 writers: starlet in a shared-data cluster, forwarded to the starlet gflag
// `fslib_s3_multipart_equal_part_size` and cutting parts of `starlet_fslib_s3_min_upload_part_size`,
// and the BE S3 filesystem, cutting parts of `experimental_s3_min_upload_part_size`.
//
// Mutable. The value is snapshotted once per output stream, so a change applies to the uploads
// started afterwards. S3 allows at most 10,000 parts per upload, so an object is limited to
// 10,000 times the part size; raise the part size for larger objects.
CONF_mBool(s3_multipart_equal_part_size, "false");

// Lake
CONF_mBool(io_coalesce_lake_read_enable, "false");

// orc reader
CONF_Bool(enable_orc_late_materialization, "true");
CONF_Bool(enable_orc_libdeflate_decompression, "true");
CONF_Int32(orc_natural_read_size, "8388608");
CONF_mBool(orc_coalesce_read_enable, "true");
// For orc tiny stripe optimization
// Default is 8MB for tiny stripe threshold size
CONF_Int32(orc_tiny_stripe_threshold_size, "8388608");

// When the ORC file size is smaller than orc_loading_buffer_size,
// we'll read the whole file at once instead of reading a footer first.
CONF_Int32(orc_loading_buffer_size, "8388608");

// orc writer
// This is a workaround from SR side for a out-of-bound bug of hive orc reader.
// Refer to https://issues.apache.org/jira/browse/ORC-125 for more detailed information.
CONF_mInt32(orc_writer_version, "-1");

// parquet reader
CONF_mBool(parquet_coalesce_read_enable, "true");
CONF_mBool(parquet_late_materialization_enable, "true");
CONF_Bool(parquet_page_index_enable, "true");
CONF_mBool(parquet_reader_bloom_filter_enable, "true");
CONF_mBool(parquet_statistics_process_more_filter_enable, "true");
// Deprecated and ignored: the exact time zone conversion of parquet timestamps is as fast now (one offset per
// batch that does not cross an offset change), so the fixed-offset shortcut that could be wrong is gone.
CONF_mBool(parquet_fast_timezone_conversion, "false");
CONF_mBool(parquet_push_down_filter_to_decoder_enable, "true");
CONF_mBool(parquet_cache_aware_dict_decoder_enable, "true");
// Evaluate join runtime filters against decoded rows inside the parquet reader, so
// non-matching rows are dropped before lazy columns are materialized. When disabled,
// runtime filters are only used for row group / page statistics pruning and the
// row-level probe happens in the downstream scan operator instead.
CONF_mBool(parquet_runtime_filter_push_down_enable, "true");

CONF_mBool(parquet_reader_enable_adpative_bloom_filter, "true");
CONF_Double(parquet_page_cache_decompress_threshold, "1.5");
CONF_mBool(enable_adjustment_page_cache_skip, "true");

CONF_Int32(io_coalesce_read_max_buffer_size, "8388608");
CONF_Int32(io_coalesce_read_max_distance_size, "1048576");
CONF_mBool(io_coalesce_adaptive_lazy_active, "true");
CONF_Int32(io_tasks_per_scan_operator, "4");
CONF_Int32(connector_io_tasks_per_scan_operator, "16");
CONF_Int32(connector_io_tasks_min_size, "2");
CONF_Int32(connector_io_tasks_adjust_interval_ms, "50");
CONF_Int32(connector_io_tasks_adjust_step, "1");
CONF_Int32(connector_io_tasks_adjust_smooth, "4");
CONF_Int32(connector_io_tasks_slow_io_latency_ms, "50");
CONF_mDouble(scan_use_query_mem_ratio, "0.25");
CONF_Double(connector_scan_use_query_mem_ratio, "0.3");

// hdfs hedged read
CONF_Bool(hdfs_client_enable_hedged_read, "false");
// dfs.client.hedged.read.threadpool.size
CONF_Int32(hdfs_client_hedged_read_threadpool_size, "128");
// dfs.client.hedged.read.threshold.millis
CONF_Int32(hdfs_client_hedged_read_threshold_millis, "2500");
CONF_Int32(hdfs_client_max_cache_size, "64");
CONF_Int32(hdfs_client_io_read_retry, "0");

// Enable output trace logs in aws-sdk-cpp for diagnosis purpose.
// Once logging is enabled in your application, the SDK will generate log files in your current working directory
// following the default naming pattern of aws_sdk_<date>.log.
// The log file generated by the prefix-naming option rolls over once per hour to allow for archiving or deleting log files.
// https://docs.aws.amazon.com/zh_cn/sdk-for-cpp/v1/developer-guide/logging.html
CONF_mBool(aws_sdk_logging_trace_enabled, "false");
CONF_String(aws_sdk_logging_trace_level, "trace");

// Enable RFC-3986 encoding.
// When Querying data on Google Cloud Storage, if the objects key contain special characters like '=', '$', it will fail
// to Authenticate because the request URL does not translate these special characters.
// This is critical for Hive partitioned tables. The object key usually contains '=' like 'dt=20230101'.
// Enabling RFC-3986 encoding will make sure these characters are properly encoded.
CONF_Bool(aws_sdk_enable_compliant_rfc3986_encoding, "false");

// use poco client to replace default curl client
CONF_Bool(enable_poco_client_for_aws_sdk, "false");

// Fast retry for small requests to shared-data storage.
// Object storage now and then answers a small request one or two seconds late, while the same request sent
// again is answered at once. With fast retry, the SDK's first attempt of a small PutObject or a HeadObject that
// starlet sends carries a short whole-request timeout, and that of a GetObject of a small byte range carries a limit
// on the time it may go without receiving a byte (object_storage_fast_retry_get_idle_ms). When such a send times
// out, it is aborted and the same signed request is sent again at once, without the SDK's retry back-off. Once the sends that may
// carry the short timeout are used up or the budget has no token, the next send uses the usual timeouts. The SDK's
// own retries and the object storage clients that BE creates for external tables, unload and backup are not
// affected.
// Can be changed at runtime and applies to the requests sent after the change. The BE process installs the HTTP
// client that does it at startup whenever the AWS SDK uses its curl client; while this is false, that client sends
// every request as the SDK's own client does. It has no effect when enable_poco_client_for_aws_sdk is true.
CONF_mBool(enable_object_storage_fast_retry, "false");

// Whether the curl HTTP clients of object storage share one DNS cache in the process. Each connection handle of
// the AWS SDK's curl client otherwise keeps a DNS cache of its own, so every new connection looks the endpoint up
// again, and the burst of lookups when the connection pools fill up after a restart can lose a query, which glibc
// sends again only after 5 seconds. With the shared cache, the sends take 8 cache shards in turn: a host is looked
// up once per shard and the answer serves the connections of that shard for 60 seconds, so new connections still
// spread over the endpoint's addresses. Until a host has been looked up once in a shard, one request looks it up and
// the other requests of the shard wait for the answer. A and AAAA queries are sent as before, so IPv4 and IPv6 both work.
// Can be changed at runtime and applies to the requests sent after the change. It has no effect when
// enable_poco_client_for_aws_sdk is true.
CONF_mBool(enable_object_storage_shared_dns_cache, "true");
// Short timeout of a PutObject whose body is at most object_storage_fast_retry_put_max_bytes. It covers the
// whole request: connection setup, TLS, waiting for 100 Continue, sending the body and waiting for the response.
// 0 turns fast retry off for PutObject.
CONF_mInt64(object_storage_fast_retry_put_timeout_ms, "300");
// Largest number of sends of such a PutObject that carry the short timeout, 1 to 3. Once these sends are used up or
// the budget has no token, the next send uses the usual timeouts. Each timeout adds at most one short timeout to
// the time of the request; the time of the next send and any wait for a free connection come on top.
CONF_mInt32(object_storage_fast_retry_put_short_attempts, "1");
// Largest PutObject body that fast retry covers.
CONF_mInt64(object_storage_fast_retry_put_max_bytes, "1048576");
// Short timeout of a HeadObject. 0 turns fast retry off for HeadObject.
CONF_mInt64(object_storage_fast_retry_head_timeout_ms, "300");
// Largest number of sends of a HeadObject that carry the short timeout, 1 to 3. They work as for PutObject.
CONF_mInt32(object_storage_fast_retry_head_short_attempts, "1");
// Longest time a ranged GetObject of at most object_storage_fast_retry_get_max_bytes may go without receiving a
// byte, from the start of the send. A send that goes longer is aborted on the spot and the same signed request is
// sent again at once. A transfer that keeps receiving bytes is never aborted, however long it takes. libcurl checks
// an idle transfer about once per second, so the abort comes up to a second later. 0 turns fast retry off for
// GetObject.
CONF_mInt64(object_storage_fast_retry_get_idle_ms, "2000");
// Largest number of sends of such a GetObject that carry the idle limit, 1 to 3. They work as for PutObject.
CONF_mInt32(object_storage_fast_retry_get_short_attempts, "1");
// Largest byte range of a GetObject that fast retry covers. A resend reads the whole range again, so a larger range
// costs more to resend. A GetObject without a closed byte range (bytes=first-last) is never covered.
CONF_mInt64(object_storage_fast_retry_get_max_bytes, "1048576");
// Upper bound of the extra requests that fast retry sends, in percent of the requests of each class on each
// client. When sends that time out use up this budget, requests go without the short timeout until enough
// requests complete normally. Each client starts with object_storage_fast_retry_budget_max_tokens tokens per class,
// and the tokens left never exceed that many. A request takes a token before it is sent with the short timeout and
// gives it back unless that send times out, so concurrent requests cannot overdraw the budget; a request that finds
// no token goes without the short timeout. Requests that complete normally earn tokens also while other sends hold
// tokens, so the sends that hold a token at the same time can outnumber object_storage_fast_retry_budget_max_tokens.
// A GetObject takes its token only when its idle limit runs out, to abort the send, and without one it is not
// aborted. 0 turns fast retry off.
CONF_mInt32(object_storage_fast_retry_budget_percent, "2");
// Most tokens that the fast retry budget of each class holds on each client, and the tokens that each client starts
// with. It bounds the extra requests that a burst of timeouts sends before object_storage_fast_retry_budget_percent
// takes over. A PutObject or a HeadObject holds its token while its send carries the short timeout, so many such
// sends in flight on one client can use up the tokens; the next ones then go without the short timeout until tokens
// are given back or earned again. A change applies to the requests sent after it, also on the clients that exist
// already; requests already in flight keep the value they started with. The tokens left are the value that a
// request reads when it starts minus the tokens in use, that is taken and not yet given back or earned again, and
// never less than 0. A change does not clear the tokens in use: with 10 of them, a value of 5 or 8 leaves no token,
// 12 leaves 2 and 100 leaves 90. 0 turns fast retry off.
CONF_mInt32(object_storage_fast_retry_budget_max_tokens, "100");

// default: 16MB
CONF_mInt64(experimental_s3_max_single_part_size, "16777216");
// default: 16MB
CONF_mInt64(experimental_s3_min_upload_part_size, "16777216");

CONF_Int64(max_load_dop, "16");

CONF_Bool(enable_load_colocate_mv, "true");

// Whether this BE takes part in the ENCODE_ALL_NULL layout on the tablet sink RPC: as a receiver it
// advertises the bit in the tablet-writer open result, and as a sender it asks for it. Turning it off on
// either end of a load falls back to the unencoded layout for that load. Deliberately immutable: the
// receiver decides from this flag both what to advertise and whether to honor the levels a sender sends,
// and a mid-process flip would desynchronize those two decisions.
CONF_Bool(enable_load_chunk_all_null_encoding, "true");

CONF_Int64(meta_threshold_to_manual_compact, "10737418240"); // 10G
CONF_Bool(manual_compact_before_data_dir_load, "false");

// size of grf generated by broadcast join below this limit, multiple rf copy will be delivered in passthrough
// style, otherwise, rf will be relayed by other be.
CONF_Int64(deliver_broadcast_rf_passthrough_bytes_limit, "131072");
// in passthrough style, the number of inflight RPCs of parallel deliveries are issued is not exceeds this limit.
CONF_Int64(deliver_broadcast_rf_passthrough_inflight_num, "10");
CONF_Int64(send_rpc_runtime_filter_timeout_ms, "1000");
// if runtime filter size is larger than send_runtime_filter_via_http_rpc_min_size, be will transmit runtime filter via http protocol.
// this is a default value, maybe changed by global_runtime_filter_rpc_http_min_size in session variable.
CONF_Int64(send_runtime_filter_via_http_rpc_min_size, "67108864");

// -1: unlimited, 0: limit by memory use, >0: limit by queue_size
CONF_mInt64(runtime_filter_queue_limit, "-1");
// number of threads that merge and deliver global runtime filters on a BE. All events of one runtime filter are
// handled by the same thread. <= 1 means a single thread.
CONF_Int32(runtime_filter_worker_thread_num, "4");

CONF_Int64(rpc_connect_timeout_ms, "30000");

CONF_Int32(max_batch_publish_latency_ms, "100");

// Config for opentelemetry tracing.
// Valid example: jaeger_endpoint = localhost:14268
// Invalid example: jaeger_endpoint = http://localhost:14268
CONF_String(jaeger_endpoint, "");

#ifdef USE_STAROS
CONF_Int32(starlet_port, "9070");
CONF_mInt32(starlet_cache_thread_num, "16");
// Root dir used for cache if cache enabled.
CONF_String(starlet_cache_dir, "");
// @Deprecated
// Cache backend check interval (in seconds), for async write sync check and ttl clean, e.t.c.
CONF_Int32(starlet_cache_check_interval, "900");
// @Deprecated
// Cache backend cache evictor interval (in seconds)
CONF_mInt32(starlet_cache_evict_interval, "60");
// Cache will start evict cache files if free space belows this value(percentage)
CONF_mDouble(starlet_cache_evict_low_water, "0.1");
// Cache will stop evict cache files if free space is above this value(percentage)
CONF_mDouble(starlet_cache_evict_high_water, "0.2");
// @Deprecated
// type:Integer. cache directory allocation policy. (0:default, 1:random, 2:round-robin)
CONF_Int32(starlet_cache_dir_allocate_policy, "0");
// @Deprecated
// Cache will evict file cache at this percent if star cache is turned on
CONF_mDouble(starlet_cache_evict_percent, "0.1");
// @Deprecated
// Cache will evict file cache at this speed if star cache is turned on
CONF_mInt32(starlet_cache_evict_throughput_mb, "200");
// Buffer size in starlet fs buffer stream, size <= 0 means not use buffer stream.
// Only support in S3/HDFS currently.
CONF_mInt32(starlet_fs_stream_buffer_size_bytes, "1048576");
CONF_mBool(starlet_use_star_cache, "true");
CONF_Bool(starlet_star_cache_async_init, "true");
// Whether a StarCache disk block that this process wrote and has not evicted since skips the first
// full-block checksum read when a later request touches it. That verification re-reads the whole
// block from disk to check data the process just wrote and still tracks in memory, which costs an
// extra disk read on the first access to every freshly cached block. Set to false to verify every
// block on first access, which is only worth its cost where the cache disk is suspected of
// corrupting data at rest. Blocks inherited from a previous run are always verified, whatever this
// is set to, because nothing in this process witnessed their write. Read once when StarCache
// initializes.
CONF_Bool(starlet_star_cache_skip_fresh_block_checksum_verification, "true");
// Whether a StarCache write replaces an object that is already cached under the same key. Off, the
// existing object is kept and the write is reported as success, which suits the read-through fill
// path where the bytes being written are the ones already cached. Turn it on to let a re-read
// refresh a block that is suspected to be stale or damaged. StarCache reads it on every write, so a
// change takes effect on the next write without re-initializing the cache.
CONF_mBool(starlet_star_cache_write_overwrite, "false");
CONF_mInt32(starlet_star_cache_mem_size_percent, "0");
CONF_mInt64(starlet_star_cache_mem_size_bytes, "134217728");
CONF_Int32(starlet_star_cache_disk_size_percent, "80");
CONF_Int64(starlet_star_cache_disk_size_bytes, "0");
CONF_Int32(starlet_star_cache_block_size_bytes, "1048576");
// domain list separated by comma, e.g. '.example.com,.helloworld.com'
CONF_String(starlet_s3_virtual_address_domainlist, "");
// number of caches allowed from s3client factory
CONF_Int32(starlet_s3_client_max_cache_capacity, "8");
// number of instances per cache item
CONF_Int32(starlet_s3_client_num_instances_per_cache, "1");
// whether turn on read prefetch feature
CONF_mBool(starlet_fs_read_prefetch_enable, "false");
// prefetch threadpool size
CONF_mInt32(starlet_fs_read_prefetch_threadpool_size, "128");
// Remote I/O scheduler for shared-data reads (on by default). When enabled, every GET that a lake read issues to the
// object store after a local cache miss is queued in one process-wide scheduler, which hands out the IOs -- one IO is a
// GET of a cache block -- by weight: queries, loads, compaction and other background work share by
// remote_read_*_weight, the resource groups of the queries share by their cpu_weight, and the queries of a group share
// by a weight that decays with the blocks they have read, so that a big scan yields to newer, smaller ones. Inside a query the reads it waits for go
// before its read-ahead. Query scans also read ahead the cache blocks of the pages they will read
// (remote_prefetch_window_blocks). Needs datacache_enable=true and starlet_use_star_cache=true; without them the node
// logs a warning and the remote reads keep their old paths. While enabled, io_coalesce_lake_read_enable is set to false
// at startup and starlet_fs_read_prefetch_enable is forced off without changing its value; be.conf is not changed, so
// a restart with the scheduler disabled restores both. Read once at startup.
CONF_Bool(remote_io_scheduler_enable, "true");
// Threads that run the scheduled remote GETs. The pool size caps how many GETs are in flight on the node. 0 (the
// default) means as many as the lake scan threads (pipeline_connector_scan_thread_num_per_cpu x cores), following an
// update of that config too, which must then leave at least one thread. Only used when remote_io_scheduler_enable is true. Like the other remote_read_* configs it
// can be updated while the scheduler runs.
CONF_mInt32(remote_read_io_threads, "0");
// Whether the scheduler holds the GETs in flight, below the pool size, to what the path to the object store delivers:
// what does not fit waits in the scheduler, where the weights decide who goes next, instead of in the network. Off
// means up to remote_read_io_threads GETs in flight. Only used when remote_io_scheduler_enable is true.
CONF_mBool(remote_read_adaptive_limit, "true");
// The fewest GETs in flight the adaptive limit holds, and the limit it uses to measure the unloaded latency of a GET.
// Must be positive. Only used when remote_io_scheduler_enable and remote_read_adaptive_limit are true.
CONF_mInt32(remote_read_adaptive_min_inflight, "16");
// The n-th cache block a query (or a background task) reads weighs max(remote_read_weight_decay_min,
// 2^(-n / remote_read_weight_decay_ios)) of it, so that a big scan yields more and more to newer queries of its
// resource group. remote_read_weight_decay_ios = 0 turns the decay off; remote_read_weight_decay_min must be in
// (0, 1]. Only used when remote_io_scheduler_enable is true.
CONF_mInt64(remote_read_weight_decay_ios, "1024");
CONF_mDouble(remote_read_weight_decay_min, "0.03125");
// Shares of the remote reads of queries, of loads (publish, primary key indexes, delete files and the spill of a
// load), of compaction and of the other background work while all of them wait: 9:5:1:1 by default. Each must be
// positive. Only used when remote_io_scheduler_enable is true.
CONF_mInt32(remote_read_query_weight, "9");
CONF_mInt32(remote_read_load_weight, "5");
CONF_mInt32(remote_read_compaction_weight, "1");
CONF_mInt32(remote_read_background_weight, "1");
// Share of the read-ahead of query scans (the cache blocks a query asks for before it reads them) next to the four
// shares above. The read-ahead stays in the resource group and the flow of its query; a block a query comes to wait
// for moves back to remote_read_query_weight. With 5, the default, read-ahead takes at most 5/(9+5) of the GETs while
// queries wait for their reads. Must be positive. Only used when remote_io_scheduler_enable is true.
CONF_mInt32(remote_read_prefetch_weight, "5");
// Requests the scheduler keeps queued on the node: a read-ahead beyond it is refused and its block is read when the
// query reaches it, while a read somebody waits for is never refused. Lowering it cancels no queued request; new
// read-ahead is refused until fewer are queued. Must be positive. Only used when remote_io_scheduler_enable is true.
CONF_mInt32(remote_read_max_queued, "65536");
// Cache blocks a query's segment reader keeps asked for ahead of what it is consuming -- queued, in flight, or filled
// and not read yet -- while the remote I/O scheduler is enabled. It bounds how far a reader runs ahead of itself;
// when the blocks are fetched is the scheduler's decision. Loads and other background reads do not read ahead;
// compaction reads ahead under lake_compaction_prefetch_window_blocks. 0 turns the read-ahead off. Applies to the
// segment readers opened afterwards.
CONF_mInt32(remote_prefetch_window_blocks, "128");
// Target cache blocks a lake compaction task requests ahead across its input segments; zero disables it.
// Every input segment keeps at least one block ahead, so an input with more segments than this exceeds it.
CONF_mInt32(lake_compaction_prefetch_window_blocks, "32");
// With late materialization, the columns read only for the rows that pass the predicates are fetched per chunk once
// those rows are known. From the fourth chunk of a segment reader on, once those rows have touched at least this
// share of the pages they span, these columns are read ahead like the predicate columns. Above 1, never. Applies to
// the segment readers opened afterwards; only used while the remote I/O scheduler is enabled.
CONF_mDouble(remote_prefetch_late_read_ahead_ratio, "0.5");
// Whether starlet's remote I/O scheduler may skip the local-cache write of a block fill while the cache disk is
// contended: 90% busy or more with reads taking at least 20% of its service time, for two 250 ms samples in a row. Only
// a fill of the body of a big query scan qualifies, and only once its block is retained in memory (see
// remote_read_retain_prefetched_bytes), which then serves its readers; a later reader fetches the block again. Helps when
// the cache disk is slower than the network and a later scan reads back what an earlier one just cached. Has no effect
// while the remote I/O scheduler is disabled or retains nothing. Forwarded to the starlet gflag of the same name.
CONF_mBool(remote_read_skip_contended_cache_writes, "false");
// Bytes of finished read-ahead blocks of segment data files kept in memory while the reader that warmed them still
// covers them, when the remote I/O scheduler is enabled: a reader of such a block copies it from memory instead of
// reading it back from the local cache, which is still written. Once this many bytes are held, later blocks are not
// kept. 0 turns it off. Has no effect while the remote I/O scheduler is disabled. A raise applies to the blocks
// finished afterwards; a lowered value keeps new blocks out at once, and a block already held is released when it is
// next read while the total is still over the budget, or when no reader covers it any more. The buffers are charged
// to the process, not to a query. Must not be negative.
CONF_mInt64(remote_read_retain_prefetched_bytes, "2147483648");
CONF_mInt32(starlet_fslib_s3client_nonread_max_retries, "5");
CONF_mInt32(starlet_fslib_s3client_nonread_retry_scale_factor, "200");
CONF_mInt32(starlet_fslib_s3client_connect_timeout_ms, "1000");
// Object-store upload thresholds, forwarded to the starlet gflags of the same name without the
// `starlet_` prefix. For each backend, an object larger than `*_max_single_part_size` is uploaded
// with a multipart upload instead of a single request, and `*_min_upload_part_size` is the
// multipart part size. GCS has no part-size knob: above its threshold starlet switches to a
// streaming upload. Defaults equal starlet's own gflag defaults, so leaving these alone changes
// nothing.
//
// Memory: starlet buffers in memory up to `*_max_single_part_size` before switching to multipart,
// then up to `*_min_upload_part_size` between part flushes, so the per-output-stream high-water
// mark is roughly the larger of the two, multiplied by the number of concurrent output streams on
// the node. Raising either value raises memory usage.
//
// Values must be greater than 0. A dynamic update to a non-positive value is rejected and nothing
// changes. At startup a non-positive value is not applied and a warning is logged, leaving the
// previously effective value in force: a valid value here overrides a `--fslib_*` gflag passed on
// the BE command line, but a rejected one leaves that command-line value active while this config
// still reports the rejected number.
CONF_mInt64(starlet_fslib_s3_max_single_part_size, "104857600");
CONF_mInt64(starlet_fslib_s3_min_upload_part_size, "5242880");
CONF_mInt64(starlet_fslib_gcs_max_single_part_size, "104857600");
CONF_mInt64(starlet_fslib_azure_storage_max_single_part_size, "104857600");
CONF_mInt64(starlet_fslib_azure_storage_min_upload_part_size, "5242880");
// make starlet_fslib_s3client_request_timeout_ms as an alias of the object_storage_request_timeout_ms
// NOTE: need to handle the negative value properly
CONF_Alias(object_storage_request_timeout_ms, starlet_fslib_s3client_request_timeout_ms);
CONF_mInt32(starlet_delete_files_max_key_in_batch, "1000");
CONF_mInt32(starlet_filesystem_instance_cache_capacity, "10000");
CONF_mInt32(starlet_filesystem_instance_cache_ttl_sec, "86400");
// Compression applied to the worker heartbeat this node sends StarMgr, which carries one entry per
// tablet the node holds and is therefore the largest recurring request in a shared-data cluster.
// "zstd" compresses the payload on the heartbeat thread, inside the same
// starmgr_client_rpc_timeout_ms budget, and the FE decompresses it. "none", the default, sends the
// heartbeat uncompressed as before.
//
// The FE must be able to decompress before any node is switched: an FE that predates this
// mechanism discards the compressed heartbeat, so upgrade the FEs first and only then set this on
// the compute nodes. An unrecognized value is reported and falls back to "none" rather than
// keeping the node from starting.
CONF_mString_enum_or_default(starlet_starmgr_client_compression_type, "none", "none,zstd");
// Whether the gRPC channels that starlet opens from this node to StarMgr (GetShard, the worker
// heartbeat, the shard replica info update) and to peer nodes (cache replication) go through the
// HTTP proxy that the process environment names. starlet's gRPC library reads only the lowercase
// grpc_proxy, https_proxy and http_proxy variables, and exempts only the hosts listed in the
// lowercase no_grpc_proxy or no_proxy. false, the default, ignores them and connects directly:
// these channels only connect cluster nodes, and a proxy inherited for other outbound traffic that
// does not exempt the cluster addresses breaks shard lookups and heartbeats. Other outbound traffic
// of the process, such as object storage access, is not affected either way.
//
// Immutable: starlet reads it whenever it creates a channel, and it creates channels at unrelated
// times (a channel to StarMgr is rebuilt after repeated transport failures or an address change, a
// channel to a peer is kept for the life of the process), so a runtime change would reach some
// channels and never others.
CONF_Bool(starlet_grpc_client_enable_http_proxy, "false");
CONF_mBool(starlet_write_file_with_tag, "false");
#endif

// Capacity of the shared-data tablet metadata cache, as a percentage of the process memory limit, clamped to
// [0, 100]. The cache holds tablet metadata and txn logs, apart from the segment metadata cache, so that segments
// loaded by queries and compactions cannot evict them. Set to 0 to disable the cache.
CONF_mInt32(lake_tablet_metadata_cache_limit_percent, "5");
// Capacity of the shared-data segment metadata cache, as a percentage of the process memory limit, clamped to
// [0, 100]. The cache holds opened segments, delete vectors and tablet schemas. Set to 0 to disable the cache.
CONF_mInt32(lake_segment_metadata_cache_limit_percent, "10");
// The capacity, in bytes, that the shared-data tablet metadata cache never shrinks below. While the process memory
// usage is above memory_high_level, the tablet and segment metadata caches give memory back, and they grow back to the
// capacities set by lake_tablet_metadata_cache_limit_percent and lake_segment_metadata_cache_limit_percent once it
// drops below. A value above the configured capacity keeps the cache at the configured capacity.
CONF_mInt64(lake_tablet_metadata_cache_min_limit, /*1GB=*/"1073741824");
// The capacity, in bytes, that the shared-data segment metadata cache never shrinks below. See
// lake_tablet_metadata_cache_min_limit. A value above the configured capacity keeps the cache at the configured
// capacity.
CONF_mInt64(lake_segment_metadata_cache_min_limit, /*1GB=*/"1073741824");
// Tracked memory budget for synchronously processing one dump_tablet_metadata request. It uses the standard
// MemTracker accounting granularity. New requests fail closed when the value is non-positive.
CONF_mInt64(lake_dump_tablet_metadata_per_request_memory_limit_bytes, "268435456");
// Maximum bytes in the complete JSON response for one dump_tablet_metadata request.
// New requests fail closed when the value is non-positive.
CONF_mInt64(lake_dump_tablet_metadata_per_request_json_size_limit_bytes, "33554432");
// Maximum number of admitted dump_tablet_metadata requests. A lower value does not cancel requests already admitted.
// New requests fail closed when the value is non-positive.
CONF_mInt32(lake_dump_tablet_metadata_max_concurrency, "1");
CONF_mBool(lake_print_delete_log, "false");
CONF_mInt64(lake_compaction_stream_buffer_size_bytes, "1048576"); // 1MB
// The interval to check whether lake compaction is valid. Set to <= 0 to disable the check.
CONF_mInt32(lake_compaction_check_valid_interval_minutes, "10"); // 10 minutes
// Minimum elapsed time in milliseconds for logging a completed lake compaction attempt or parallel subtask profile.
CONF_mInt64(lake_compact_slow_log_ms, "5000");

// Maximum data volume (bytes) per parallel compaction subtask.
// If total picked rowsets data size is less than this threshold, parallel compaction
// will be skipped and fallback to normal compaction flow.
// Default: 5GB
CONF_mInt64(lake_compaction_max_bytes_per_subtask, "5368709120");

// Maximum rowset size (bytes) for compaction consideration.
// Non-overlapped rowsets larger than this threshold are considered "well-compacted"
// and will be skipped in compaction score calculation (treated as score 0).
// This is also used in split_rowsets_into_groups to skip large non-overlapped rowsets.
// Default: 4GB
CONF_mInt64(lake_compaction_max_rowset_size, "4294967296");

// Used to ensure service availability in extreme situations by sacrificing a certain degree of correctness
CONF_mBool(experimental_lake_ignore_lost_segment, "false");
CONF_mInt64(experimental_lake_wait_per_put_ms, "0");
CONF_mInt64(experimental_lake_wait_per_get_ms, "0");
CONF_mInt64(experimental_lake_wait_per_delete_ms, "0");
CONF_mBool(experimental_lake_ignore_pk_consistency_check, "false");
// Persist the in-transaction upsert/delete order (op_offset) for shared-data PK del files.
// When off, deletes apply after all segments of the load, so a key the load deletes and then
// upserts again is deleted if the delete and the upsert are flushed separately. A table with a
// separate sort key keeps the order either way (pk_preserve_txn_delete_order_enabled).
// Downgrade safety: when on, a correctly-interleaved load can persist a del file that references a
// key still live in the same rowset (the re-upsert wins). A pre-fix BE (rollback, or a
// not-yet-upgraded node / cross-version OpReplication target) treats deletes as "after all
// segments" and would erase that key on index rebuild while the delvec keeps it live, turning a
// benign "missing row" into a duplicate primary key. Leaving op_offset unset keeps the whole
// apply/persist/rebuild chain on the legacy "delete after all segments" path. Enabled by default;
// set it to false before rolling back to (or running a mixed cluster with) a pre-fix BE so the
// legacy path is used and no incompatible on-disk state is written.
CONF_mBool(lake_enable_pk_preserve_txn_delete_order, "true");
// Whether a Primary Key publish reads the base segments it needs through the segment metacache
// (TabletManager::load_segment) instead of a static Segment::open. This covers every base-segment
// read in UpdateManager::get_column_values -- row-mode partial update and condition update alike,
// since both re-read old values from the same segments and pay the same cost. The static open
// neither looks up nor fills the cache, so every publish re-parses the footer and rebuilds a column
// reader for every column of the tablet schema, a cost paid again on each publish for base segments
// that a high frequency update stream keeps touching. The cache is used only while the tablet's base
// segments fit in the segment metadata cache and each segment's estimate fits in a cache shard;
// otherwise, publish falls back to the static open rather than thrash. The auto-increment branch
// always uses the static open: it reads this transaction's own segment through a schema restricted
// to the partial-update columns, which must never be published into the cache. Set to false to
// restore the static open everywhere.
CONF_mBool(lake_pk_partial_update_use_segment_cache, "true");
CONF_mInt64(lake_publish_version_slow_log_ms, "1000");
// Under file bundling, keep a tablet's publish result (partial_meta) in this node's local disk cache when the
// aggregator cannot have received it (the publish ran past the RPC timeout plus 3 seconds) or when the publish
// is a retry, and let a retry on this node read it back before applying. Never written to object storage; the
// cache evicts it like any other entry. Keeps tablets that already finished from being re-applied on every retry
// of a slow partition. Needs the datacache. Read on every BE; set it to the same value on all.
CONF_mBool(lake_enable_publish_partial_meta, "true");
// Timeout guard in milliseconds for writing txn log (put_txn_log / put_combined_txn_log).
// When writing a txn log takes longer than this threshold, the stack trace of the slow thread
// is dumped to the log to help diagnose slow object-storage writes.
// Disabled by default (<= 0); set to a positive value such as 4000 (4 seconds) to enable.
CONF_mInt64(lake_put_txn_log_timeout_guard_ms, "-1");
CONF_mString(lake_vacuum_retry_pattern, "*request rate*");
CONF_mInt64(lake_vacuum_retry_max_attempts, "5");
CONF_mInt64(lake_vacuum_retry_min_delay_ms, "100");
// Whether vacuum tasks honor the timeout carried in the request (VacuumRequest.timeout_ms)
// and abort themselves once it elapses. Set to false to let vacuum tasks always run to
// completion no matter how long the FE caller waits.
CONF_mBool(lake_vacuum_enable_task_timeout, "true");
CONF_mInt64(lake_max_garbage_version_distance, "100");
CONF_mBool(enable_primary_key_recover, "false");
CONF_mBool(lake_enable_compaction_async_write, "false");
CONF_mInt64(lake_pk_compaction_max_input_rowsets, "500");
CONF_mInt64(lake_pk_compaction_min_input_segments, "5");
// Lake primary-key size-tiered compaction picks the size level with the highest score, and the level of the
// newest, smallest rowsets wins every round while loads keep arriving. A level of larger rowsets (outputs of
// earlier rounds, medium-sized loads) then keeps growing, adding one segment to open per rowset for readers and
// showing up as a compaction-score spike whenever a compaction leaves the small level empty. Once a level that
// is not picked holds this many rowsets that still need compaction, and they fit in the compaction next to the
// rowsets already picked (update_compaction_result_bytes, lake_pk_compaction_max_input_rowsets), it is merged into
// the compaction as well. Set to 0 to disable.
CONF_mInt64(lake_pk_compaction_max_rowsets_per_level, "20");
// Whether a scheduled lake primary-key compaction switches to base compaction on its own once the
// tablet's deletes reach one of the two thresholds below. Off by default: the rows threshold is an
// absolute count, so on a large tablet whose existing keys keep being updated or deleted it is
// reached again soon after each base compaction, and every such round rewrites up to
// update_compaction_ratio_threshold of the tablet's data. A manual ALTER TABLE ... COMPACT runs
// base compaction whether or not this is on.
CONF_mBool(lake_pk_compaction_base_enable_delete_trigger, "false");
// Lake primary-key base compaction (delete reclamation) triggers -- either condition switches a
// tablet from cumulative selection (the size-tiered small-file merge, which favors small
// freshly-written rowsets) to base compaction, which rewrites the delete-bearing rowsets (most
// deleted rows first) to drop deleted rows and shrink their delete vectors:
//   1. lake_pk_compaction_base_delete_ratio_threshold: the tablet's aggregate delete ratio
//      (sum(num_dels)/sum(num_rows) across rowsets) reaches this fraction.
//   2. lake_pk_compaction_base_delete_rows_threshold: the tablet's absolute delete-row count
//      (sum(num_dels)) reaches this many rows. This matters because on hot update/delete tables
//      the deletes bloat the delete vectors and waste space (delvec bytes ~= num_dels * 0.23)
//      long before the aggregate ratio -- diluted by many mostly-live rowsets -- crosses (1).
// Without these, delete-heavy base rowsets keep losing size-tiered level selection and their
// deletes / delete-vectors grow without bound even though the tablet keeps getting compacted.
// Both thresholds are checked only while lake_pk_compaction_base_enable_delete_trigger is on.
CONF_mDouble(lake_pk_compaction_base_delete_ratio_threshold, "0.5");
CONF_mInt64(lake_pk_compaction_base_delete_rows_threshold, "10000000");
// Master switch for the lake PK size-tiered compaction "score gate" (the block of knobs
// below). Enabled by default: low-value sparse mid-tier picks are skipped per the
// thresholds below. Set to false to turn off the entire gate in one step — every picked
// level then compacts unconditionally (the pre-gate behavior) and the individual
// threshold configs below have no effect.
CONF_mBool(enable_lake_pk_compaction_score_gate, "true");
// Skip compaction when the size-tiered selector picks a level whose total score is below
// this threshold and none of the overrides below fire.
//
// Score formula (per rowset): io_count * 1MB / read_bytes  (sum across rowsets in level)
// - Many small/overlapped rowsets => high score => compact (useful work)
// - Few large non-overlapped rowsets => low score => skip (would just rewrite base)
//
// Suppresses sparse mid-tier base merges that re-write GBs of data with low file-count
// reduction on large PK tables. Levels with overlapped rowsets always compact; the bcr,
// size_overflow, and emergency overrides below additionally let delete-heavy,
// overflowing, or read-pressured levels through. Lower toward 0 to skip less aggressively
// (0 makes the gate a no-op since a level's score is always >= 0).
CONF_mDouble(lake_pk_compaction_min_level_score, "2.0");
// Minimum benefit/cost ratio (segments-saved per MB rewritten) for accepting a
// sparse-mid-tier compaction pick. Together with the read-pressure emergency override
// below, this turns the binary `min_level_score` gate into a graduated decision:
// low-pressure partitions skip uneconomical rewrites, high-pressure ones bypass the
// gate to keep up. Set to 0 to disable this override (only `min_level_score` applies).
CONF_mDouble(lake_pk_compaction_min_benefit_cost_ratio, "0.005");
// Read-pressure emergency override. When the partition's read_pressure_score
// (segment count) exceeds this threshold, the gate auto-relaxes proportionally so that
// hot partitions with many small rowsets don't get permanently stuck. Set to 0 to
// disable the override (gate always applies).
CONF_mDouble(lake_pk_compaction_emergency_score, "50.0");
// Weight that converts a level's delete pressure into segment-equivalent benefit units,
// folded into the bcr numerator:
//   benefit_score = real_benefit_segs + delete_ratio * input_segs * delvec_benefit_weight
// Intuition: one rowset that is 100% deleted is "worth w segments saved" from the
// reader's perspective (i.e., cleaning it has the same benefit as eliminating w
// hypothetical segments). For a sparse mid-tier with 8 input rowsets at 20% level-wide
// delete_ratio, w=12 contributes 0.20 * 8 * 12 = 19.2 segment-equivalents on top of
// the segment-count benefit. Tune up (e.g., 20) to be more aggressive against delete
// accumulation; tune down (e.g., 4) to favor write amplification. Set to 0 to disable
// the delete contribution (bcr falls back to segment-only benefit).
CONF_mDouble(lake_pk_compaction_delvec_benefit_weight, "12.0");
// Size accumulation upper-bound. When the picked level's total bytes exceed
// alpha * max_rowset_bytes * size_tiered_level_multiple (i.e., alpha * next-tier-target),
// force compaction regardless of min_level_score/bcr. alpha=2 caps long-tail
// accumulation at 2x the natural size-tiered promotion target, preventing unbounded
// mid-tier growth. Note: uses max_rowset_bytes from the actual picked rowsets, not the
// level's compact_level which can be stale after pick_max_level merges levels.
// Set to 0 to disable the override (no size cap).
CONF_mDouble(lake_pk_compaction_size_overflow_ratio, "2.0");
// Enable cleanup of orphan delvec entries during compaction.
// Orphan delvecs are leaked metadata entries from a historical bug that reference
// non-existent segments and prevent delvec file garbage collection.
// Turn this on after upgrade to clean up existing orphans, then turn it off once done.
CONF_mBool(lake_enable_orphan_delvec_cleanup_on_compaction, "false");
// Used for control memory usage of update state cache and compaction state cache in shared-data mode
CONF_mInt32(lake_pk_preload_memory_limit_percent, "30");
// Upper bound of the shared-data primary key index cache, as a percentage of its capacity, checked after every
// publish that does not fail on the update memory limit. A backstop for when the background evict thread has
// not yet brought the cache down to primary_key_index_memory_high_percent.
CONF_mInt32(primary_key_index_memory_urgent_percent, "85");
// The background update cache evict thread shrinks the shared-data primary key index cache to this percentage
// of its capacity whenever it holds more.
CONF_mInt32(primary_key_index_memory_high_percent, "75");
// When a shared-data primary key publish fails because it exceeds the update memory limit, the primary key
// index cache is shrunk to this percentage of its capacity, so that the retry has memory to work with.
CONF_mInt32(primary_key_index_memory_middle_percent, "50");
CONF_mInt32(lake_pk_index_sst_min_compaction_versions, "2");
CONF_mInt32(lake_pk_index_sst_max_compaction_versions, "100");
// Verify sstable block checksums on cloud-native PK index reads (open, point lookup,
// and compaction merge), so corrupted bytes (usually a bad local cache copy) fail
// deterministically as Corruption — and get healed by the drop-corrupted-cache
// fallback — instead of being misparsed or silently returning wrong index values.
// Mutable so the verification can be switched off quickly if the crc32c overhead
// ever becomes a concern on a hot read path.
CONF_mBool(lake_pk_index_sst_verify_checksum, "true");
CONF_mBool(enable_strict_delvec_crc_check, "true");
// When true, a shared-data del file (.del) read back during publish or primary-key index rebuild is
// verified against the CRC32C recorded in its metadata, and a mismatch fails the operation with
// Corruption instead of erasing the wrong primary keys. Del files written before the checksum
// existed (or by the replication path, which cannot compute it) carry none and are always accepted.
// Writing the checksum is unconditional; this only controls verification, as an escape hatch.
CONF_mBool(lake_enable_del_file_crc_check, "true");
// Capacity of the shared-data primary key index sstable block cache, as a percentage of the update mem limit.
CONF_mInt32(lake_pk_index_block_cache_limit_percent, "10");
// When true, shared-data (lake) tablet metadata and txn log files are written with an
// Adler-32 checksum (a FixedFileHeader for single files, a footer crc for bundle files), so
// corruption can be detected on read. Readers always auto-detect and verify the checksum when
// a file has it, regardless of this flag; the flag only controls the write format. Defaults to
// true. Set it to false only while the cluster may still be downgraded to a version that predates
// the checksummed format, because during a rolling upgrade or a downgrade an older BE/CN uses the
// legacy reader and cannot parse files written in the new format.
CONF_mBool(lake_enable_protobuf_file_checksum, "true");
// Write multi-statement version logs as ordered groups instead of the legacy merged TxnLogPB, so that
// replay applies each statement with its own schema, segments, rewrite metadata and delete positions.
// Readers accept both formats regardless of this flag. A CN without the group reader cannot read
// groups, and its retry can write an incomplete legacy log that replay prefers: while such a CN can
// still publish, replay or clean up these logs (a rolling upgrade from a pre-reader version), set this
// to false on the upgraded CNs and enable it only after every CN has the reader. Before either
// enabling or disabling, pause affected schema-change/multi-statement publishers and drain in-flight
// requests; switching concurrently with publish is not supported. Disabling restores the legacy
// merged writer and its DELETE-then-INSERT limitation, and does not make existing groups
// downgrade-readable: drain and verify them before rolling back to a pre-reader CN.
CONF_mBool(lake_enable_txn_vlog_group, "true");
// clear *.meta cache for lake table
CONF_mBool(lake_clear_corrupted_cache_meta, "true");
// clear *.data cache for lake table, so that a read which finds the local copy of a data file corrupted
// recovers from remote storage. Test environments that need the corrupted copy to keep failing reads and
// stay in the cache for root-causing set it to false.
CONF_mBool(lake_clear_corrupted_cache_data, "true");
// clear corrupted datacache for external tables, as lake_clear_corrupted_cache_data does for lake tables
CONF_mBool(external_table_clear_corrupted_cache_data, "true");
// The maximum number of files which need to rebuilt in cloud native pk index.
// If files which need to rebuilt larger than this, we will flush memtable immediately.
CONF_mInt32(cloud_native_pk_index_rebuild_files_threshold, "50");
// Batch row count for PrimaryKeyCompactionConflictResolver::execute() — multiple per-chunk
// `params.index->replace()` calls are accumulated into one call across this many rows. Each
// replace() in LakePersistentIndex runs a memtable flush check + lock round-trip; batching N
// chunks amortises that work by ~N×. Setting this <= vector_chunk_size (4096) effectively
// disables batching. 32 K rows ≈ 8 chunks ≈ ~1.6 MB of accumulated PK bytes.
CONF_mInt32(primary_key_compaction_replace_batch_rows, "32768");
// The maximum number of rows which need to be rebuilt in cloud native pk index.
// If rows which need to be rebuilt exceed this threshold, we will flush memtable immediately
// to reduce index rebuild cost. 0 means disabled.
CONF_mInt64(cloud_native_pk_index_rebuild_rows_threshold, "10000000");
// if set to true, CACHE SELECT will only read file, save CPU time
// if set to false, CACHE SELECT will behave like SELECT
CONF_mBool(lake_cache_select_in_physical_way, "true");
// The count of threads for lake tablet metadata fetch operations (get_tablet_stats, get_tablet_metadatas).
CONF_mInt32(lake_metadata_fetch_thread_count, "3");
CONF_mBool(dependency_librdkafka_debug_enable, "false");

// A comma-separated list of debug contexts to enable.
// Producer debug context: broker, topic, msg
// Consumer debug context: consumer, cgrp, topic, fetch
// Other debug context: generic, metadata, feature, queue, protocol, security, interceptor, plugin
// admin, eos, mock, assigner, conf
CONF_String(dependency_librdkafka_debug, "all");

// DEBUG: 0, INFO: 1, WARN: 2, ERROR: 3, WARN by default
CONF_mInt16(pulsar_client_log_level, "2");

// max loop count when be waiting its fragments to finish. It has no effect if the var is configured with value <= 0.
CONF_mInt64(loop_count_wait_fragments_finish, "2");

// Determines whether to await at least one frontend heartbeat response indicating SHUTDOWN status before completing graceful exit.
//
// When enabled, the graceful shutdown process remains active until a SHUTDOWN confirmation is responded via heartbeat RPC,
// ensuring the frontend has sufficient time to detect the termination state between two regular heartbeat intervals.
CONF_mBool(graceful_exit_wait_for_frontend_heartbeat, "false");

// the maximum number of connections in the connection pool for a single jdbc url
CONF_Int16(jdbc_connection_pool_size, "8");
// the minimum number of idle connections that connection pool tries to maintain.
// if the idle connections dip below this value and the total connections in the pool are less than jdbc_connection_pool_size,
// the connection pool will make a best effort to add additional connections quickly.
CONF_Int16(jdbc_minimum_idle_connections, "1");
// the maximum amount of time that a connection is allowed to sit idle in the pool.
// this setting only applies when jdbc_minimum_idle_connections is less than jdbc_connection_pool_size.
// The minimum allowed value is 10000(10 seconds).
CONF_Int32(jdbc_connection_idle_timeout_ms, "600000");
// Maximum lifetime of a connection in the JDBC connection pool (ms).
// Minimum allowed value is 30000 (30 seconds). Default: 300000 (5 minutes).
CONF_Int64(jdbc_connection_max_lifetime_ms, "300000");
// Keepalive interval for idle JDBC connections (ms).
// Idle connections are tested at this interval to detect stale connections proactively.
// Set to 0 to disable keepalive probing.
// When enabled, must be >= 30000 and < jdbc_connection_max_lifetime_ms.
// Invalid enabled values are silently disabled (reset to 0). Default: 30000 (30 seconds).
CONF_Int64(jdbc_connection_keepalive_time_ms, "30000");

// spill dirs
CONF_String(spill_local_storage_dir, "${STARROCKS_HOME}/spill");
// when spill occurs, whether enable skip synchronous flush
CONF_mBool(experimental_spill_skip_sync, "true");
// spill Initial number of partitions
CONF_mInt32(spill_init_partition, "16");
// make sure 2^spill_max_partition_level < spill_max_partition_size
CONF_Int32(spill_max_partition_level, "7");
CONF_Int32(spill_max_partition_size, "1024");

// The maximum size of a single log block container file, this is not a hard limit.
// If the file size exceeds this limit, a new file will be created to store the block.
CONF_Int64(spill_max_log_block_container_bytes, "10737418240"); // 10GB
// The maximum size of a single spill directory, for some case the spill directory may
// be the same with storage path. Spill will return with error when used size has exceeded
// the limit.
CONF_mDouble(spill_max_dir_bytes_ratio, "0.5"); // 50%
// min bytes size of spill read buffer. if the buffer size is less than this value, we will disable buffer read
CONF_Int64(spill_read_buffer_min_bytes, "1048576");
CONF_mInt64(mem_limited_chunk_queue_block_size, "8388608");

// Route the spillable sort (ORDER BY / TOP-N) operator onto the pipeline event scheduler instead of the busy-poller.
CONF_mBool(enable_spill_sort_events, "false");
// Whether a query with spill enabled enters low-memory mode later: it ignores the memory reserved by its own operators
// that have not processed any data yet, and streaming pre-aggregation gets a budget of at least 2 MB in that mode.
// Set it to false to restore the previous behavior.
CONF_mBool(enable_spill_delayed_low_memory_mode, "true");

// The max number of threads for exec_state_report thread pool.
CONF_mInt32(exec_state_report_max_threads, "2");
// The max number of threads for priority_exec_state_report thread pool.
CONF_mInt32(priority_exec_state_report_max_threads, "2");

CONF_Int32(internal_service_query_rpc_thread_num, "-1");
CONF_Int32(internal_service_datacache_rpc_thread_num, "-1");
// The retry times of rpc request to report exec rpc request to FE. The default value is 10,
// which means that the rpc request will be retried 10 times if it fails if it's fragment instatnce finish rpc.
// Report exec rpc request is important for load job, if one fragment instance finish report failed,
// the load job will be hang until timeout.
CONF_mInt32(report_exec_rpc_request_retry_num, "10");

/*
 * When compile with ENABLE_STATUS_FAILED, every use of RETURN_INJECT has probability of 1/cardinality_of_inject
 * to inject error through return random status(except ok).
 */
CONF_Int32(cardinality_of_inject, "10");

/*
 * Config range for inject erros,
 * Specify the source code directory,
 * Split by "," strictly.
 */
CONF_String(directory_of_inject,
            "/src/exec/pipeline/hashjoin,/src/exec/pipeline/scan,/src/exec/pipeline/aggregate,/src/exec/pipeline/"
            "crossjoin,/src/exec/pipeline/sort,/src/exec/pipeline/exchange,/src/exec/pipeline/analysis");

// Used by to_base64
CONF_mInt64(max_length_for_to_base64, "200000");
// Used by bitmap functions
CONF_mInt64(max_length_for_bitmap_function, "1000000");

// Configuration items for datacache
CONF_Bool(datacache_enable, "true");
CONF_mString(datacache_mem_size, "20%");
CONF_mString(datacache_disk_size, "100%");
CONF_Int64(datacache_block_size, "262144"); // 256K
CONF_Bool(datacache_checksum_enable, "false");
CONF_Bool(datacache_direct_io_enable, "false");
// Maximum number of concurrent inserts we allow globally for datacache.
// 0 means unlimited.
CONF_Int64(datacache_max_concurrent_inserts, "1500000");
// Total memory limit for in-flight cache jobs.
// Once this is reached, cache population will be rejected until the flying memory usage gets under the limit.
// If zero, the datacache module will automatically calculate a reasonable default value based on block size.
CONF_Int64(datacache_max_flying_memory_mb, "2");
// An io adaptor factor to control the io traffic between cache and network.
// The larger this parameter, the more requests will be sent to the network.
// Usually there is no need to modify it.
CONF_Double(datacache_skip_read_factor, "1.0");
// Whether to use block buffer to hold the datacache block data.
CONF_Bool(datacache_block_buffer_enable, "true");
// To control how many threads will be created for datacache synchronous tasks.
// For the default value, it means for every 8 cpu, one thread will be created.
CONF_Double(datacache_scheduler_threads_per_cpu, "0.125");
// Whether to persist cached data
CONF_Bool(datacache_persistence_enable, "true");
// The interval time (millisecond) for agent report datacache metrics to FE.
CONF_mInt32(report_datacache_metrics_interval_ms, "60000");

// Whether enable automatically adjust data cache disk space quota.
// If true, the cache will choose an appropriate quota based on the current remaining disk space as the quota.
// and the quota also will be changed dynamically.
// Once the disk space usage reach the high level, the quota will be decreased to keep the disk usage
// around the disk safe level.
// On the other hand, if the cache is full and the disk usage falls below the disk low level for a long time,
// which is configured by `datacache_disk_idle_seconds_for_expansion`, the cache quota will be increased to keep the
// disk usage around the disk safe level.
CONF_mBool(enable_datacache_disk_auto_adjust, "true");

// The interval seconds to check the disk usage and trigger adjustment.
CONF_mInt64(datacache_disk_adjust_interval_seconds, "10");
// The silent period, only when the disk usage falls bellow the low level for a time longer than this period,
// the disk expansion can be triggered
CONF_mInt64(datacache_disk_idle_seconds_for_expansion, "180");
// The minimum total disk quota bytes to adjust, once the quota to adjust is less than this value,
// cache quota will be reset to zero to avoid overly frequent population and eviction.
// Default: 10G
CONF_mInt64(datacache_min_disk_quota_for_adjustment, "10737418240");
// The maximum inline cache item count in datacache.
// When a cache item has a tiny data size, we will try to cache it inline with its metadata
// to optimize the io performance and reduce disk waste.
// Set the parameter to `0` will turn off this optimization.

CONF_mBool(enable_datacache_mem_auto_adjust, "true");
// Datacache size adjust period, default 20, it should be between [1, 180].
CONF_mInt64(datacache_mem_adjust_period, "20");
// Sleep time in seconds between datacache adjust iterations.
CONF_mInt64(datacache_mem_adjust_interval_seconds, "10");

CONF_mInt32(datacache_inline_item_count_limit, "130172");
// Whether use an unified datacache instance.
CONF_Bool(datacache_unified_instance_enable, "true");
// The eviction policy for datacache, alternatives: [lru, slru].
// * lru: the typical `Least Recently Used` eviction policy.
// * slru: segment lru eviction policies, which can better reduce cache pollution problem.
CONF_String(datacache_eviction_policy, "slru");
// Whether an lru shard of datacache can evict entries from the other shards when it is being refilled
// or cannot supply the whole charge by itself. Setting it to `false` restores the old behavior that a
// shard only ever evicts its own entries, and the refill watermarks below are ignored.
CONF_mBool(datacache_lru_shard_evict_fallback_enable, "true");
// An lru shard of datacache is refilled from the largest shards instead of evicting its own entries
// once its usage drops below `datacache_lru_shard_refill_low_watermark_percent` of its capacity, until
// it reaches `datacache_lru_shard_refill_high_watermark_percent`. They should satisfy
// `low <= high <= 100`, and setting both to `0` disables the refill.
CONF_mInt32(datacache_lru_shard_refill_low_watermark_percent, "50");
CONF_mInt32(datacache_lru_shard_refill_high_watermark_percent, "70");

// The BlockCache stores the raw data blocks of external tables and shared-data internal tables.
// It shares the same limit (datacache_disk_size, datacache_mem_size) with the PageCache.
// Currently, the disk space used by BlockCache cannot be individually configured
// using block_cache_disk_size and block_cache_mem_size.
// However, these two configuration items are retained for future support.
CONF_Bool(block_cache_enable, "true");
CONF_mString(block_cache_disk_size, "-1");
CONF_mString(block_cache_mem_size, "0");
CONF_Alias(datacache_block_size, block_cache_block_size);
CONF_Alias(datacache_max_concurrent_inserts, block_cache_max_concurrent_inserts);
CONF_Alias(datacache_checksum_enable, block_cache_checksum_enable);
CONF_Alias(datacache_direct_io_enable, block_cache_direct_io_enable);

CONF_mInt64(l0_l1_merge_ratio, "10");
// max wal file size in l0, 200MB
CONF_mInt64(l0_max_file_size, "209715200");
// 2MB
CONF_mInt64(l0_min_mem_usage, "2097152");
// 100MB
CONF_mInt64(l0_max_mem_usage, "104857600");
// if l0_mem_size exceeds this value, l0 need snapshot
// 16MB
CONF_mInt64(l0_snapshot_size, "16777216");
CONF_mInt64(max_tmp_l1_num, "10");
CONF_mBool(enable_parallel_get_and_bf, "false");
// Skip duplicate-key checks in immutable L1/L2 files during local persistent-index inserts.
// L0 (memtable) duplicate-key checks are always performed.
CONF_mBool(skip_pindex_l1_l2_check_in_insert, "true");
// Control if using the minor compaction strategy
CONF_Bool(enable_pindex_minor_compaction, "true");
// if l2 num is larger than this, stop doing async compaction,
// add this config to prevent l2 grow too large.
CONF_mInt64(max_allow_pindex_l2_num, "5");
// Number of max major compaction threads
CONF_mInt32(pindex_major_compaction_num_threads, "0");
// Limit of major compaction per disk.
CONF_mInt32(pindex_major_compaction_limit_per_disk, "1");
// control the persistent index schedule compaction interval
CONF_mInt64(pindex_major_compaction_schedule_interval_seconds, "15");
// enable use bloom filter for pindex or not
CONF_mBool(enable_pindex_filter, "true");
// enable persistent index compression
CONF_mBool(enable_pindex_compression, "true");
// use bloom filter in pindex can reduce disk io, but in the following scenarios, we should skip the bloom filter
// 1. The records to be found are in the index, bloom filter is no usage
// 2. The records to be found is very small but bloom filter is very large, read bloom filter may cost a lot of disk io
// So the bloom filter bytes should less than the index data we need to scan in disk, and the default strategy is if bloom
// filter bytes is less or equal than 10% of pindex bytes, we will use bloom filter to filter some records
CONF_mInt32(max_bf_read_bytes_percent, "10");

// If primary compaction pick all rowsets, we could rebuild pindex directly and skip read from index.
CONF_mBool(enable_pindex_rebuild_in_compaction, "true");

// enable read pindex by page
CONF_mBool(enable_pindex_read_by_page, "true");

// check need to rebuild pindex or not
CONF_mBool(enable_rebuild_pindex_check, "true");

// Number of max persistent index load threads
CONF_mInt32(pindex_load_thread_pool_num_max, "8");
// Max wait time to rebuild persistent index in full clone
CONF_mInt32(pindex_rebuild_clone_wait_seconds, "120");
// Max wait time to rebuild persistent index in load (preload update state)
CONF_mInt32(pindex_rebuild_load_wait_seconds, "20");

// Used by query cache, cache entries are evicted when it exceeds its capacity(500MB in default)
CONF_Int64(query_cache_capacity, "536870912");

// Experimental internal switch: whether to enable lake capture_tablet_and_rowsets for query cache stale entries.
// This config is temporary and may be removed after the related lake capture implementation is fixed.
CONF_mBool(experimental_enable_lake_capture_tablet_and_rowsets, "false");

// When query cache enabled, the operators in the drivers contains cache operator are multilane
// operators, if the number of lanes is big, Fragment Instance would spend too much time to prepare
// operators since the number of operators scale up with the number of lanes.
// ranges in [1,16], default value is 4.
CONF_mInt32(query_cache_num_lanes_per_driver, "4");

// Vector index cache total capacity (HNSW whole-index + IVF-PQ blocks share
// the same LRU). Accepts bytes, K/M/G/T suffix, or a % of process_mem_limit.
CONF_mString(vector_query_cache_capacity, "20%");

// Idle time before an unused vector index cache entry expires. The timer starts
// when the last cache handle is released. IVF-PQ list blocks are released with
// their owning index entry instead of expiring independently. <= 0 disables TTL.
CONF_mInt32(vector_index_cache_expire_sec, "900");

// Used to limit buffer size of tablet send channel.
CONF_mInt64(send_channel_buffer_limit, "67108864");

// exception_stack_level controls when to print exception's stack
// -1, enable print all exceptions' stack
// 0, disable print exceptions' stack
// 1, print exceptions' stack whose prefix is in the white list(default)
// 2, print exceptions' stack whose prefix is not in the black list
// other value means the default value
CONF_Int32(exception_stack_level, "1");
// `starrocks::BadStatusOrAccess` comes from an unguarded StatusOr::value() and is caught nowhere,
// so every occurrence is a bug. The stack recorded at the throw site is the only way to locate it:
// by the time a catch handler runs the throwing frames are already unwound, so a stack taken there
// only shows the catch site.
// Keep it an exact type rather than a bare `starrocks::` prefix, which would also match
// starrocks::RuntimeException. That one exists specifically to opt out of this stack printing (see
// be/src/runtime/exception.h) because it is thrown per row on hot paths such as cast failures.
CONF_String(exception_stack_white_list, "std::,starrocks::BadStatusOrAccess");
CONF_String(exception_stack_black_list, "apache::thrift::,ue2::,arangodb::");

// PK table's tabletmeta object size may got very large(lot's of edit versions), so it may not fit into block cache
// that may impact BE load dir time when restart. here we change num_shard_bits to 0 to disable block cache sharding,
// so large tabletmeta object can fit in block cache. After we optimize PK table's tabletmeta object size, we can
// revert this config change.
CONF_String(rocksdb_cf_options_string, "block_based_table_factory={block_cache={capacity=256M;num_shard_bits=0}}");

CONF_String(rocksdb_db_options_string, "create_if_missing=true;create_missing_column_families=true");

// It is the memory percent of write buffer for meta in rocksdb.
// default is 5% of system memory.
// However, aside from this, the final calculated size of the write buffer memory
// will not be less than 64MB nor exceed 1GB (rocksdb_max_write_buffer_memory_bytes).
CONF_Int64(rocksdb_write_buffer_memory_percent, "5");
// It is the max size of the write buffer for meta in rocksdb.
// default is 1GB.
CONF_Int64(rocksdb_max_write_buffer_memory_bytes, "1073741824");

// limit local exchange buffer's memory size per driver
CONF_Int64(local_exchange_buffer_mem_limit_per_driver, "134217728"); // 128MB
// limit local exchange buffer size by dop * local_exchange_buffer_mem_limit_per_driver for union operators.
CONF_mBool(local_exchange_buffer_mem_limit_by_consumer_dop, "true");
// only used for test. default: 128M
CONF_mInt64(streaming_agg_limited_memory_size, "134217728");
// In AUTO streaming pre-aggregation, the largest size of a hash table with all the groups, as estimated from the hit
// rate, up to which the table keeps growing. Per driver, at most 64MB. 0 turns the growth off.
CONF_mInt64(streaming_agg_auto_grow_max_bytes, "67108864");
// Whether the final phase of a DISTINCT aggregation outputs each key as soon as it is first inserted, instead of
// outputting the whole hash set after all input arrived. Only without LIMIT, HAVING, spill and query cache.
CONF_mBool(enable_distinct_agg_output_new_keys, "true");
// mem limit for partition hash join probe side buffer
CONF_mInt64(partition_hash_join_probe_limit_size, "134217728");
// pipeline streaming aggregate chunk buffer size
CONF_mInt32(streaming_agg_chunk_buffer_size, "1024");
// Software prefetch distance (in rows) for the agg hash-map / hash-set
// probe loop.  Default 16 is empirical for L3-resident tables; raise on
// DRAM-resident workloads, lower (or 0) on L1-resident ones.  Read once
// per chunk; changes take effect on the next chunk.
CONF_mInt32(agg_hash_map_prefetch_dist, "16");
// Software prefetch is gated on the bucket array spilling L2: it is only
// enabled when bucket_count * slot_bytes >= L2_size * agg_prefetch_l2_ratio.
// Below that the table is L2-resident and prefetch is a net loss (measured by
// agg_prefetch_dist_bench; the crossover sits right at L2). Lower the ratio on
// contended many-driver-per-core deployments where the effective L2 share per
// table is smaller than the nominal per-core size.
CONF_mDouble(agg_prefetch_l2_ratio, "1.0");
// sink buffer memory limit per driver
CONF_mInt64(sink_buffer_mem_limit_per_driver, "134217728");
// Memory limit of the rows an exchange sink driver buffers per (destination, driver_sequence) while shuffling.
// A shuffle keeps one partial chunk per destination pipeline driver and only sends it once it holds
// vector_chunk_size rows; with many destinations x dop and wide rows those partial chunks can retain the whole
// input. When their total size exceeds this limit they are all sent and cleared; if the capacity they keep is
// still above half of the limit, partial chunks are released until it is not. A value <= 0 disables the limit.
CONF_mInt64(exchange_sink_buffer_flush_threshold_bytes, "67108864");

CONF_mInt64(wait_apply_time, "6000"); // 6s

// Max size of a binlog file. The default is 512MB.
CONF_Int64(binlog_file_max_size, "536870912");
// Max size of a binlog page. The default is 1MB.
CONF_Int32(binlog_page_max_size, "1048576");

CONF_mInt64(txn_info_history_size, "20000");
CONF_mInt64(file_write_history_size, "10000");

CONF_mInt32(update_cache_evict_internal_sec, "11");
CONF_mBool(enable_auto_evict_update_cache, "true");

CONF_mInt64(load_tablet_timeout_seconds, "60");

CONF_mBool(enable_pk_value_column_zonemap, "true");

// Used by default mv resource group.
// These parameters are deprecated because now FE store and persist default_mv_wg.
CONF_Double(default_mv_resource_group_memory_limit, "0.8");
CONF_Int32(default_mv_resource_group_cpu_limit, "1");
CONF_Int32(default_mv_resource_group_concurrency_limit, "0");
CONF_Double(default_mv_resource_group_spill_mem_limit_threshold, "0.8");

CONF_Bool(enable_resource_group_bind_cpus, "true");
CONF_mBool(enable_resource_group_cpu_borrowing, "true");

// Max size of key columns size of primary key table, default value is 128 bytes
CONF_mInt32(primary_key_limit_size, "128");

// used for control the max memory cost when batch get pk index in each tablet
CONF_mInt64(primary_key_batch_get_index_memory_limit, "104857600"); // 100MB

// If your sort key cardinality is very high,
// You could enable this config to speed up the point lookup query,
// otherwise, StarRocks will use zone map for one column filter
CONF_mBool(enable_short_key_for_one_column_filter, "false");

CONF_mBool(enable_index_segment_level_zonemap_filter, "true");
CONF_mBool(enable_index_page_level_zonemap_filter, "true");
// Read-time rollback valve for constant-folding the zone map of a column that is physically
// absent from a segment (the normal outcome of fast schema evolution `ALTER TABLE ADD COLUMN`).
// Such a column reads through DefaultValueColumnIterator, where every row holds the same value,
// so predicates can be evaluated exactly against a synthetic min==max zone map. Turning this off
// restores the legacy behaviour: keep every row and mark every batch delete-partial-satisfied.
// It is deliberately separate from enable_index_page_level_zonemap_filter, which only guards
// SegmentIterator::_get_row_ranges_by_zone_map() and therefore cannot switch off the runtime
// filter path (SegmentIterator::_try_to_update_ranges_by_runtime_filter).
CONF_mBool(enable_default_value_column_zonemap_filter, "true");
CONF_mBool(enable_index_bloom_filter, "true");
CONF_mBool(enable_index_bitmap_filter, "true");

CONF_mBool(enable_http_stream_load_limit, "false");
CONF_mInt32(finish_publish_version_internal, "100");

CONF_mBool(enable_stream_load_verbose_log, "false");

// Experimental. Accept flexible partial update loads on this node: a JSON stream load with
// partial_update_mode=flexible_row, where each row updates only the columns present in it and the
// omitted columns keep their current value. Shared-data primary key tables only, and the FE
// config of the same name must be enabled too. Turn it on only after every BE/CN of the cluster runs
// a version that supports it: a node that does not understand the per-row column sets would apply
// such a load as a plain partial update and overwrite the omitted columns with NULL.
CONF_mBool(enable_flexible_partial_update, "false");

CONF_mInt32(get_txn_status_internal_sec, "10");

CONF_mBool(dump_metrics_with_bvar, "true");

CONF_mBool(enable_drop_tablet_if_unfinished_txn, "true");

// 0 means no limit
CONF_Int32(lake_service_max_concurrency, "0");

CONF_mInt64(lake_vacuum_min_batch_delete_size, "200");

// TOPN RuntimeFilter parameters
CONF_mInt32(desc_hint_split_range, "10");

CONF_mBool(lake_enable_vertical_compaction_fill_data_cache, "true");

// Whether horizontal compaction fills the local data cache with the input segments it reads.
// Unlike vertical compaction, which scans the input once per column group, horizontal compaction
// reads every input byte exactly once and the input rowsets are replaced right afterwards, so
// caching them mostly evicts query-hot data and adds an inline local-disk write on each cache miss.
// Defaults to false, matching the other full-scan background paths under storage/lake (schema
// change, tablet merge, ADD INDEX). Set to true to restore the previous always-fill behavior.
CONF_mBool(lake_enable_horizontal_compaction_fill_data_cache, "false");

// If set to true, fallback to LIST metadata files on lake metadata cache miss to compute base size.
// If set to false, skip LIST and use approximate tablet size (base_size=0).
CONF_mBool(allow_list_object_for_random_bucketing_on_cache_miss, "true");

CONF_mInt32(dictionary_cache_refresh_timeout_ms, "60000"); // 1 min
CONF_mInt32(dictionary_cache_refresh_threadpool_size, "8");

// ======================= FLAT JSON start ==============================================
// json flat flag
CONF_mBool(enable_json_flat, "true");

// enable compaction is base on flat json, not whole json
CONF_mBool(enable_compaction_flat_json, "true");

// When some inputs of a compaction have a flat JSON column and others store it as whole JSON, read the whole-JSON
// inputs into the flat inputs' layout with every path typed JSON, so the output is written as it is read instead
// of being buffered whole to derive a layout.
CONF_mBool(enable_compaction_flat_json_mixed_inputs, "true");

// When the inputs of a flat JSON compaction do not all flatten a path, keep the path if enough rows hold it as a
// sub-column (json_flat_sparsity_factor), reading the other inputs' values from their remain, rather than only the
// paths every input flattens.
CONF_mBool(enable_compaction_flat_json_partial_paths, "true");

// direct read flat json
CONF_mBool(enable_lazy_dynamic_flat_json, "true");

// enable flat json remain filter
CONF_mBool(enable_json_flat_remain_filter, "true");

// enable flat complex type (/array/object/hyper type), diables for save storage
CONF_mBool(enable_json_flat_complex_type, "false");

// flat json use dict-encoding
CONF_mBool(json_flat_use_dict_encoding, "true");

// enable flat json create zonemap
CONF_mBool(json_flat_create_zonemap, "true");

// if disable flat complex type, check complex type rate in hyper-type column
CONF_mDouble(json_flat_complex_type_factor, "0.3");

// extract flat json column when row_num * null_factor > null_row_num
CONF_mDouble(json_flat_null_factor, "0.3");

// extract flat json column when row_num * sparsity_factor < hit_row_num
CONF_mDouble(json_flat_sparsity_factor, "0.3");

// the maximum number of extracted JSON sub-field
CONF_mInt32(json_flat_column_max, "100");

// Maximum object/array nesting depth accepted when parsing JSON (parse_json, CAST AS JSON, JSON
// column ingest, ...). The velocypack parser recurses once per level, so an unbounded depth lets a
// crafted document overflow the thread stack and abort the BE. A positive value sets the cap; 0 or
// below keeps the parser's built-in default (1024) rather than disabling the check, so the guard
// cannot be silently turned off by leaving it unset. Mutable so it can be tuned without a restart.
CONF_mInt32(json_max_parse_nesting_depth, "1024");

// for whitelist on flat json remain data, max set 1kb
CONF_mInt32(json_flat_remain_filter_max_bytes, "1024");
// ======================= FLAT JSON end ==============================================

// Allowable intervals for continuous generation of pk dumps
// Disable when pk_dump_interval_seconds <= 0
CONF_mInt64(pk_dump_interval_seconds, "3600"); // 1 hour

// Min data processed when scaling connector sink writers, default value is the same as Trino
CONF_mInt64(writer_scaling_min_size_mb, "128");

// whether enable query profile for queries initiated by spark or flink
CONF_mBool(enable_profile_for_external_plan, "false");

// the max length supported for varchar type
CONF_mInt32(olap_string_max_length, "1048576");

// Skip get from pk index when light pk compaction publish is enabled.
// Only for shared-nothing primary key tables: shared-data primary key tables always use light compaction publish.
CONF_mBool(enable_light_pk_compaction_publish, "true");

// jit LRU object cache size for total 32 shards, it will be an auto value if it < 0
// mem_limit = system memory or process memory limit if set.
// if mem_limit < 16 GB, disable JIT.
// else it  = min(mem_limit*0.01, 4MB);
CONF_mInt64(jit_lru_object_cache_size, "0");
// jit LRU cache size for total 32 shards, it will be an auto value if it <=0:
// mem_limit = system memory or process memory limit if set.
// if mem_limit < 16 GB, disable JIT.
// else it = min(mem_limit*0.01, 4MB)
CONF_mInt64(jit_lru_cache_size, "0");

CONF_mInt64(arrow_io_coalesce_read_max_buffer_size, "8388608");
CONF_mInt64(arrow_io_coalesce_read_max_distance_size, "1048576");
CONF_mInt64(arrow_read_batch_size, "4096");

// Largest gap between two needed Parquet byte ranges that the paimon-cpp reader still merges into one read.
CONF_mInt64(paimon_native_parquet_cache_hole_size_limit, "1048576");

// default not to build the empty index
CONF_mInt32(config_tenann_default_build_threshold, "0");

// Set to true to enable socket_keepalive option in brpc
CONF_mBool(brpc_socket_keepalive, "false");
CONF_mBool(apply_del_vec_after_all_index_filter, "true");
// Convert a roaring bitmap such as a delete vector to row ranges by reading CRoaring's containers directly
// (roaring2range). That depends on CRoaring's internal container layout. false falls back to CRoaring's public
// iterator: the same result, but every row is decoded. Turn it off if the container walk is suspected to be wrong,
// for example after a CRoaring upgrade.
CONF_mBool(enable_roaring_container_walk, "true");

// connector sink memory watermark
CONF_mDouble(connector_sink_mem_high_watermark_ratio, "0.3");
CONF_mDouble(connector_sink_mem_low_watermark_ratio, "0.1");
CONF_mDouble(connector_sink_mem_urgent_space_ratio, "0.05");
// Whether enable spill intermediate data for connector sink.
CONF_mBool(enable_connector_sink_spill, "true");
// Global byte threshold between connector sink skew rebalance passes (200 MB).
CONF_mInt64(connector_sink_skew_rebalance_min_data_processed, "209715200");
// Per-partition byte threshold per assigned task before spreading a skewed partition (120 MB).
CONF_mInt64(connector_sink_skew_rebalance_min_partition_data_processed, "125829120");
// Relative load skew threshold `(busiest - idlest) / busiest` required to spread a skewed partition (0.0 < v < 1.0).
CONF_mDouble(connector_sink_skew_rebalance_skewness_threshold, "0.7");
// Continuous per-destination SinkBuffer congestion duration (ms) required to gate/trigger backpressure-aware
// skew rebalancing and pace cooldown retries.
CONF_mInt64(connector_sink_skew_rebalance_backpressure_ms, "1000");

// .crm file can be removed after 1day.
CONF_mInt32(unused_crm_file_threshold_second, "86400" /** 1day **/);

// python envs config
// create time worker timeout
CONF_mInt32(create_child_worker_timeout_ms, "1000");
// config ENV PYTHONPATH
CONF_Strings(python_envs, "");
// report python worker STDERR to client
CONF_Bool(report_python_worker_error, "true");
CONF_Bool(python_worker_reuse, "true");
CONF_Int32(python_worker_expire_time_sec, "300");
// The most local Python worker processes one pipeline driver uses. A driver's call stubs (one per
// concurrent UDF call, e.g. per scan IO task) are spread over these workers, and since each worker
// runs Python under its own GIL, this bounds how many Python UDF calls of a driver run in parallel.
CONF_mInt32(python_worker_max_per_driver, "3");
// Timeout (ms) for the Arrow Flight call to a Python UDF worker (local or external service_url).
// Applied as the gRPC deadline on the DoExchange stream, so a dead/unreachable/hung worker fails
// the query instead of hanging forever. Note it bounds the whole stream's lifetime, so set it above
// the longest expected UDF query. 0 (default) disables the timeout (wait indefinitely).
CONF_mInt32(python_udf_rpc_timeout_ms, "0");
// The most linear memory one instance of a WebAssembly UDF may grow to. Each concurrent caller of a
// WebAssembly UDF (roughly, each pipeline driver) has its own instance. Applies to new instances.
CONF_mInt64(wasm_udf_max_memory_mb, "1024");
// How long one call into a WebAssembly UDF (one batch of rows) may run before it is stopped and the
// query fails. 0 means no limit.
CONF_mInt64(wasm_udf_call_timeout_ms, "300000");
CONF_mBool(enable_pk_strict_memcheck, "true");
// Reduce core file size by not dumping jemalloc retain pages
CONF_mBool(enable_core_file_size_optimization, "true");
// If the fatal-signal (crash) handler hangs, e.g. a jemalloc deadlock while releasing resources
// before the core dump (https://github.com/StarRocks/starrocks/issues/59226), force the process to
// exit after this many seconds so orchestrators can restart it. The crash flag is still set first,
// so the FE keeps seeing SHUTDOWN heartbeats during the grace window; this only bounds how long a
// crashing process can linger while alive (https://github.com/StarRocks/starrocks/issues/76441).
// Disabled by default (0) so an upgrade keeps the existing crash/core-dump behavior unchanged; set a
// positive value to opt in and force-exit after that many seconds. A value <= 0 keeps it disabled.
// Read once at startup: the watchdog thread is only launched when the value is positive.
CONF_Int64(process_force_exit_after_crash_handler_hang_second, "0");
// Current supported modules:
// 1. data_cache (data cache for shared-nothing table, data cache for external table, data cache for shared-data table)
// 2. connector_scan_executor
// 3. non_pipeline_scan_thread_pool
// 4. pipeline_prepare_thread_pool
// 5. pipeline_sink_io_thread_pool
// 6. query_rpc_thread_pool
// 7. publish_version_worker_pool
// 8. olap_scan_executor
// 9. wg_driver_executor
// use commas to separate:
// * means release all above
// TODO(zhangqiang)
// can not set data_cache right now because release datacache may cause BE hang
// https://github.com/StarRocks/starrocks/issues/59226
CONF_mString(try_release_resource_before_core_dump, "");

// Experimental feature, this configuration will be removed after testing is complete.
CONF_mBool(lake_enable_alter_struct, "true");

// vector index
// Enable caching index blocks for IVF-family vector indexes
CONF_mBool(enable_vector_index_block_cache, "false");

// On a top-level vector index cache miss, let the current query fall back to
// brute-force search and load the index into the cache in the background.
// A runtime update affects readers initialized after the update.
CONF_mBool(enable_vector_index_cache_async_load_on_miss, "false");

// Maximum number of workers in the vector index cache background-load pool.
// Workers are created on demand and retire after being idle. Read once when
// StorageEnv initializes the pool.
CONF_Int32(vector_index_cache_async_load_threads, "8");

// Maximum time each synchronous cache caller waits for an in-progress vector
// index load. On timeout the caller returns a cache miss so query paths can
// fall back to brute-force search; the existing loader keeps running. <= 0
// disables waiting. A runtime update affects later waits.
CONF_mInt32(vector_index_cache_loading_wait_timeout_ms, "5000");

// Whether index build also populates the vector index cache with the index it
// just built. Off by default: the cache is sized for the query working set, and
// letting loads/compactions push freshly built indexes into it evicts entries
// queries are actually using, in exchange for warming indexes nobody may query.
// The query path (TenANNReader::init_searcher) populates the cache on demand.
// Turn on when index build and query run on the same node and the build output
// is queried immediately, to skip the first read-back from disk/object storage.
// Read when a builder is created, so a runtime change applies to later builds only.
CONF_mBool(enable_vector_index_cache_on_build, "false");

// Physical backend used when building cosine HNSW Flat and IVF indexes. "l2"
// preserves the historical index format. Quantized HNSW cosine indexes always
// use "inner_product".
CONF_String_enum(vector_index_cosine_backend, "l2", "l2,inner_product");

// concurrency of building index
CONF_mInt32(config_vector_index_build_concurrency, "8");

// default not to build the empty index
CONF_mInt32(config_vector_index_default_build_threshold, "10000");

// Maximum fraction of CPU cores that vector index build targets to use.
// Effective pool_size * omp_threads is sized from nproc * this value, but a minimum
// budget of 2 is enforced, so on small-core machines or with small ratios the effective
// value may exceed nproc * this value.
CONF_mDouble(vector_index_build_max_cpu_ratio, "0.5");

// Per-segment adaptive ef_search for HNSW vector queries.
// Compensates for recall degradation on larger segments (e.g. after compaction
// merges many small segments into one large segment).
//
// Formula:
//   ef_effective = max(user_ef, query_k) * min(1 + alpha * log2(rows/baseline), cap)
CONF_mBool(enable_vector_adaptive_search, "true");
CONF_mDouble(vector_adaptive_ef_alpha, "1.0");
CONF_mDouble(vector_adaptive_ef_cap, "8.0");
CONF_mInt64(vector_adaptive_ef_baseline_rows, "300000");

// PRE short-circuit: when the residual pre-filter bitmap holds at most this fraction of the segment's
// rows, skip the filtered ANN search and score the candidates exactly (a sparse bitmap makes the HNSW
// traversal slow and likely to under-return, paying the exact rescan on top of the wasted search).
// Routing only -- both paths are exact, a mis-set value costs speed, never correctness. 0 disables the
// ratio check; the cardinality <= k short-circuit (a logical no-op search) always applies.
CONF_mDouble(vector_index_brute_selectivity_threshold, "0.01");

// Protect top-k vector searches from underfill with exact scoring. When enabled, route queries whose
// predicates or runtime filters must be evaluated after per-segment ANN to brute-force, and rescore
// matched candidates if filtered ANN returns fewer rows than the candidate bitmap can supply.
// Disabled by default because exact scoring can be expensive. The result-count gate does not apply
// to range searches, where fewer results can legitimately mean that no more candidates satisfy the
// requested radius. A runtime update applies to subsequent searches.
CONF_mBool(enable_vector_index_topk_underfill_fallback, "false");

// Per-builder in-memory row buffer cap before tenann does an intermediate
// add into the faiss in-memory index. Bounds peak memory during HNSWFlat
// build by capping data_buffer_ at |rows| × dim × 4 bytes (does NOT cap
// the trained index storage itself, only the staging buffer).
// 256K rows ≈ 128 MiB at dim=128. Lower this if BE memory is tight.
// Set to 0 to disable intermediate flushing (whole tablet buffered in RAM).
CONF_mInt64(vector_index_build_flush_threshold_rows, "262144");

// When upgrade thrift to 0.20.0, the MaxMessageSize member defines the maximum size of a (received) message, in bytes.
// The default value is represented by a constant named DEFAULT_MAX_MESSAGE_SIZE, whose value is 100 * 1024 * 1024 bytes.
// This will cause FE to fail during deserialization when the returned result set is larger than 100M. Therefore,
// we set a default value of 1G and the maximum configurable value is 2G.
CONF_mInt32(thrift_max_message_size, "1073741824");

// MaxFrameSize limits the size of one frame of data for the TFramedTransport. Since all implementations currently send
// messages in one frame only if TFramedTransport is used, this value may interfere with MaxMessageSize.
// In the case of an conflict, the smaller value of the two is used (see remark below). The default value is called
// DEFAULT_MAX_FRAME_SIZE and has a value of 16384000 bytes. This value is used consistently across all Thrift libraries,
// so we use the same value with the old version.
CONF_mInt32(thrift_max_frame_size, "16384000");

// The RecursionLimit defines, how deep structures may be nested into each other. The default named DEFAULT_RECURSION_DEPTH
// allows for structures nested up to 64 levels deep.
CONF_mInt32(thrift_max_recursion_depth, "64");

// if turned on, each compaction will use at most `max_cumulative_compaction_num_singleton_deltas` segments,
// for now, only support non-pk LAKE compaction in size tierd compaction.
CONF_mBool(enable_lake_compaction_use_partial_segments, "false");
// If turned on, parallel compaction will split by sort key range instead of segment index.
// This produces non-overlapping output rowsets, improving subsequent query performance.
CONF_mBool(enable_lake_compaction_range_split, "true");
// chunk size used by lake compaction
CONF_mInt32(lake_compaction_chunk_size, "4096");
// Hold the input segments of a compaction task on its Rowset objects for the whole task, so the
// per-column-group passes of vertical compaction reuse them instead of reloading through the
// metadata cache. When the cache cannot hold all input segments (small limit, or a node crowded
// with many tablets), every pass otherwise rebuilds every segment's column metadata, which is
// CPU-bound and proportional to the column count. Memory cost is one set of segment metadata per
// running task, bounded by the task's input size.
CONF_mBool(lake_compaction_hold_input_segments, "true");
// Merge iterator prefills every child once before the merge can start. That prefill is
// serial, so a task with S inputs pays S round trips before producing a single row. When
// enabled, a compaction merge reads the first chunk of its children in parallel and then commits
// them in the original order, which keeps the merge order and the error semantics identical to
// the serial path. Only the reads are parallel; heap/state updates stay serial. Every read is a
// demand read of the merge; nothing is read ahead.
CONF_mBool(enable_compaction_parallel_merge_init, "false");
// Per-merge-iterator in-flight prefill read limit, capped by
// compaction_parallel_merge_init_pool_threads. Each prefill read also decodes the child's first
// chunk on the shared pool. Only takes effect when enable_compaction_parallel_merge_init is enabled.
CONF_Int32(compaction_parallel_merge_init_threads, "16");
// Maximum threads shared by concurrent compaction prefill reads on the node. It also caps
// compaction_parallel_merge_init_threads. Idle threads are reclaimed after 10s. The reads decode on
// this pool, so increasing the count can increase CPU and memory contention as well as IO concurrency.
CONF_Int32(compaction_parallel_merge_init_pool_threads, "64");

// Enable tablet write log tracking for write amplification analysis, for every table on this node. A single
// table is tracked with its enable_tablet_write_log property, whatever this config says.
CONF_mBool(enable_tablet_write_log, "false");
// Maximum number of log entries to keep in memory buffer (per CN/BE)
CONF_mInt32(tablet_write_log_buffer_size, "100000");

CONF_mBool(skip_schema_in_rowset_meta, "true");

CONF_mInt32(max_committed_without_schema_rowset, "1000");

CONF_mInt32(apply_version_slow_log_sec, "30");

// The time that stream load pipe waits for the input. The pipe will block the pipeline scan executor
// util the input is available or the timeout is reached. Don't set this value too large to avoid
// blocking the pipeline scan executor for a long time.
CONF_mInt32(merge_commit_stream_load_pipe_block_wait_us, "500");
// The maximum number of bytes that the merge commit stream load pipe can buffer.
CONF_mInt64(merge_commit_stream_load_pipe_max_buffered_bytes, "1073741824");
CONF_Int32(merge_commit_thread_pool_num_min, "0");
CONF_Int32(merge_commit_thread_pool_num_max, "512");
CONF_Int32(merge_commit_thread_pool_queue_size, "4096");
CONF_mInt32(merge_commit_default_timeout_ms, "600000");
CONF_mInt32(merge_commit_rpc_request_retry_num, "10");
CONF_mInt32(merge_commit_rpc_request_retry_interval_ms, "500");
CONF_mInt32(merge_commit_rpc_reqeust_timeout_ms, "10000");
CONF_mBool(merge_commit_trace_log_enable, "false");
CONF_mInt32(merge_commit_txn_state_cache_capacity, "4096");
CONF_mInt32(merge_commit_txn_state_clean_interval_sec, "300");
CONF_mInt32(merge_commit_txn_state_expire_time_sec, "1800");
CONF_mInt32(merge_commit_txn_state_poll_interval_ms, "2000");
CONF_mInt32(merge_commit_txn_state_poll_max_fail_times, "2");

CONF_mBool(enable_load_spill, "true");
// Max chunk bytes which allow to spill per flush. Default is 10MB.
CONF_mInt64(load_spill_max_chunk_bytes, "10485760");
// Max merge input bytes during spill merge. Default is 1024MB.
CONF_mInt64(load_spill_max_merge_bytes, "1073741824");
// Max memory usage per merge during spill merge. Default is 1024MB.
CONF_mInt64(load_spill_memory_usage_per_merge, "1073741824");
// Max memory used for merge load spill blocks.
CONF_mInt64(load_spill_merge_memory_limit_percent, "30");
// Upper bound of spill merge thread count
CONF_mInt64(load_spill_merge_max_thread, "16");
// Enable parallel spill merge inside single tablet
CONF_mBool(enable_load_spill_parallel_merge, "true");
// Enable parallel finalize memtable when loading to lake table.
// When enabled, the memtable finalize operation (sort/aggregate) will be moved from the
// write thread to the flush thread, allowing the write thread to continue inserting data
// into a new memtable while the previous one is being finalized and flushed in parallel.
// This can significantly improve load throughput by overlapping CPU-intensive finalize
// operations with I/O-bound flush operations.
// Note: This optimization is disabled when auto-increment columns need to be filled,
// as auto-increment ID assignment must happen before the memtable is submitted for flush.
CONF_mBool(enable_parallel_memtable_finalize, "true");
// Do lazy load when PK column larger than this threshold. Default is 300MB.
CONF_mInt64(pk_column_lazy_load_threshold_bytes, "314572800");
// Batch size for column mode partial update when processing insert rows.
// If set to 0 or negative, will be clamped to 1 to avoid infinite loop.
// Default is 4096.
CONF_mInt32(column_mode_partial_update_insert_batch_size, "4096");

// ignore union type tag in avro kafka routine load
CONF_mBool(avro_ignore_union_type_tag, "true");
// larger buffer size means fewer reads, but higher memory usage
CONF_mInt32(avro_reader_buffer_size_bytes, "8388608");

// default batch size for simdjson lib
CONF_mInt32(json_parse_many_batch_size, "1000000");
CONF_mBool(enable_dynamic_batch_size_for_json_parse_many, "true");
CONF_mInt32(put_combined_txn_log_thread_pool_num_max, "64");
// Maximum number of threads that run the final close of load sinks, which writes the combined txn log to object
// storage in shared-data. Running it here keeps a slow PUT off the pipeline poller and the pipeline executor threads.
// When all threads are busy, further closes wait in the pool's queue, which is unbounded: no close is dropped.
// Must be positive. Runtime changes resize the existing pool without interrupting running closes.
CONF_mInt32(load_sink_close_thread_pool_num_max, "64");
// Shared-data only. Write the combined txn logs of a load's partitions to object storage in parallel, on
// put_combined_txn_log_thread_pool, instead of one partition after another.
CONF_mBool(enable_put_combinded_txn_log_parallel, "true");
// Shared-data only. Seconds a node keeps the shard info of a tablet it does not own, so that touching
// the tablet again within this time does not ask starmgr for it (GetShard RPC). It keeps what it had
// to ask starmgr for, and what the tablet's owners hand over to the load coordinator along with the
// txn logs, which then writes each partition's combined txn log without asking. An owner gets storage
// updates pushed by starmgr; a kept copy only picks them up when it expires, so this also bounds how
// long such a node may use outdated storage settings. 0 disables both: nothing is handed over or kept,
// and every such touch asks starmgr.
CONF_mInt64(lake_shard_info_cache_ttl_sec, "60");
// used to control whether the metrics/ interface collects table metrics
CONF_mBool(enable_collect_table_metrics, "true");
// use to decide whether to enable the collection of table metrics
CONF_Bool(enable_table_metrics, "false");
// Used to limit the number of tables in table metrics.
// the metrics/ interface returns metrics for at most max_table_metrics_num tables
// to avoid including too much data in the response
CONF_Int64(max_table_metrics_num, "100");
// some internal parameters are used to control the execution strategy of join runtime filter pushdown.
// Do not modify them unless necessary.
CONF_mInt64(rf_sample_rows, "1024");
CONF_mInt64(rf_sample_ratio, "32");
CONF_mInt64(rf_branchless_ratio, "8");

CONF_mInt32(big_query_sec, "1");

// modules that code segments need to be mlocked, separated by commas
// locked pages will not be swapped out
CONF_Strings(sys_mlock_modules, "main,linux-vdso.so.1,libjemalloc.so.2,libc.so.6,libm.so.6,ld-linux-x86-64.so.2");

CONF_mInt64(split_exchanger_buffer_chunk_num, "1000");

// when to split hashmap/hashset into two level hashmap/hashset, negative number means use default value
CONF_mInt64(two_level_memory_threshold, "-1");

// AI function runtime configuration. Values are validated and published as complete runtime snapshots before use.
// A zero request timeout leaves the live query lifecycle as the only deadline.
CONF_mInt64(ai_function_request_timeout_ms, "600000");
// A zero connect timeout disables the independent connection cap.
CONF_mInt64(ai_function_connect_timeout_ms, "10000");
CONF_mInt64(ai_function_max_response_bytes, "8388608");
// Maximum raw inline FILE bytes before copying into the AI payload or encoding. Must be positive.
CONF_mInt64(ai_function_max_input_file_bytes, "10485760");
CONF_mInt32(ai_function_worker_thread_num, "16");
CONF_mInt32(ai_function_sub_chunk_size, "64");
CONF_mInt32(ai_function_max_retries, "3");
CONF_mInt32(ai_function_max_retries_on_throttle, "5");
CONF_mString(ai_function_on_error, "ignore");
CONF_mInt32(ai_function_rate_limit_qps_chat, "128");
CONF_mInt32(ai_function_rate_limit_qps_embedding, "128");
CONF_mInt32(ai_function_max_inflight, "512");

CONF_mBool(enable_pipeline_driver_parallel_prepare, "true");
// When enabled, ScanExecutor uses LockFreeWorkGroupScanTaskQueue for OLAP and connector scan task scheduling.
CONF_mBool(enable_lock_free_scan_task_queue, "true");

// used by global late materialization, may be removed in the future
CONF_mInt64(fetch_max_buffer_chunk_num, "8");
CONF_mInt64(max_batch_num_per_fetch_operator, "8");
CONF_mInt64(max_chunk_num_per_fetch_batch, "8");
CONF_mBool(enable_fetch_local_pass_through, "true");
CONF_mInt64(max_lookup_batch_request, "8");
// For table schema service: max retry attempts for fetching schema from FE.
CONF_mInt32(table_schema_service_max_retries, "3");

// If the first predicate column's selectivity is higher than this threshold, trigger sampling
// to potentially find a better predicate order. When selectivity is already good (low), sampling
// is unlikely to help and will be skipped.
CONF_mDouble(predicate_sampling_trigger_selectivity_threshold, "0.2");

// Evaluate each THEN branch of a searched CASE WHEN only on the rows that branch actually owns,
// instead of evaluating it over the whole chunk and picking rows afterwards. Only applies when the
// CASE result is a collection/variant type, where building a row is expensive enough to pay for
// compacting the branch's input rows into a sub-chunk.
// A branch is compacted when `owned_rows * ratio < chunk_rows`, i.e. when its selectivity is below
// 1/ratio; above that threshold copying the branch's input costs more than the skipped evaluation
// saves. 1 means "always compact", and 0 or less turns the whole thing off and restores the previous
// behavior - including the behavior change this carries, namely that a THEN or ELSE which would raise
// an error is no longer evaluated when no row selects it.
CONF_mInt32(case_when_selective_eval_ratio, "2");

} // namespace starrocks::config
