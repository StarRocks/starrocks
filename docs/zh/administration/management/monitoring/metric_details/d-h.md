---
displayed_sidebar: docs
hide_table_of_contents: true
description: "Alphabetical d - h"
products: [oss, enterprise, cloud, anywhere]
---

# 指标 d 到 h

:::note

物化视图和存算分离集群的指标在相应章节中详细介绍：

- [异步物化视图指标](../metrics-materialized_view.md)
- [存算分离仪表盘指标和 Starlet 仪表盘指标](../metrics-shared-data.md)

有关如何为 StarRocks 集群构建监控服务的更多信息，请参阅[监控和告警](../prometheus_grafana.md)。

:::

## `data_stream_receiver_count`

- 单位：计数
- 描述：BE 中作为 Exchange 接收器的实例的累计数量。

## `datacache_corruption_removed_files`

- 单位：个
- 类型：累计
- 描述：扫描从数据缓存读到的内容解析失败后，删除了损坏缓存块的外表文件累计数。由 `external_table_clear_corrupted_cache_data` 控制。

## `datacache_corruption_retried_files`

- 单位：个
- 类型：累计
- 描述：为验证缓存副本是否损坏、绕过数据缓存重新读取的外表文件累计数。仅 Parquet 文件会重新读取。

## `datacache_disk_quota_bytes`

- 单位：字节
- 类型：Gauge
- 描述：为 datacache 配置的磁盘配额。

## `datacache_disk_used_bytes`

- 单位：字节
- 类型：Gauge
- 描述：datacache 当前的磁盘使用量。

## `datacache_mem_quota_bytes`

- 单位：字节
- 类型：Gauge
- 描述：为 datacache 配置的内存配额。

## `datacache_mem_used_bytes`

- 单位：字节
- 类型：Gauge
- 描述：datacache 当前的内存使用量。

## `datacache_meta_used_bytes`

- 单位：字节
- 类型：Gauge
- 描述：datacache 元数据的内存使用量。

## `date_column_pool_bytes`

- 单位：字节
- 描述：DATE 列池使用的内存。

## `datetime_column_pool_bytes`

- 单位：字节
- 描述：DATETIME 列池使用的内存。

## `decimal_column_pool_bytes`

- 单位：字节
- 描述：DECIMAL 列池使用的内存。

## `default_cache_hit_bytes`

- 单位：字节
- 类型：累计
- 描述：Data Cache 实例 `default_cache` 缓存命中时读取的累计字节数。在存算分离集群中，如果 [`datacache_unified_instance_enable`](../../../configuration/BE_parameters/shared_lake_other.md#datacache_unified_instance_enable) 为 `true`（默认），云原生表的数据也缓存在该实例中；对云原生表而言，该指标与 `fslib_open_cache_hits` 统计的是同一批读取。同一节点上外表的 Data Cache 读取也计入该指标。如果 `datacache_unified_instance_enable` 为 `false`，云原生表使用单独的缓存实例，对应指标为 `cloud_cache_hit_bytes`、`cloud_cache_miss_bytes`、`cloud_cache_hit_count` 和 `cloud_cache_miss_count`。仅当 BE 配置项 `dump_metrics_with_bvar` 为 `true`（默认）时才导出该指标。该指标以 Prometheus `gauge` 类型导出，但在 BE 或 CN 重启前只增不减，请使用 `rate()` 计算。按字节计算的缓存命中率为 `sum(rate(default_cache_hit_bytes[5m])) / (sum(rate(default_cache_hit_bytes[5m])) + sum(rate(default_cache_miss_bytes[5m])))`。按次数计算的命中率（由 `fslib_open_cache_hits` 和 `fslib_open_cache_misses` 算出）会被大量小块读取的未命中明显拉低，按字节计算的命中率则基本不受影响。

## `default_cache_hit_count`

- 单位：个
- 类型：累计
- 描述：Data Cache 实例 `default_cache` 的累计缓存命中次数。对云原生表而言，与 `fslib_open_cache_hits` 统计的是同一批读取。统计范围和导出条件参见 `default_cache_hit_bytes`。

## `default_cache_miss_bytes`

- 单位：字节
- 类型：累计
- 描述：Data Cache 实例 `default_cache` 缓存未命中时请求读取的累计字节数。计入的是读取请求的大小，而非随后从对象存储读取的大小（后者按缓存块对齐）。缓存中的文件大小条目未命中时计为 0。统计范围和导出条件参见 `default_cache_hit_bytes`。

## `default_cache_miss_count`

- 单位：个
- 类型：累计
- 描述：Data Cache 实例 `default_cache` 的累计缓存未命中次数。对云原生表而言，与 `fslib_open_cache_misses` 统计的是同一批读取。统计范围和导出条件参见 `default_cache_hit_bytes`。

## `delta_column_group_get_hit_cache`

- 单位：计数
- 描述：delta 列组缓存命中总数（仅适用于主键表）。

## `delta_column_group_get_non_pk_hit_cache`

- 单位：计数
- 描述：delta 列组缓存命中总数（适用于非主键表）。

## `delta_column_group_get_non_pk_total`

- 单位：计数
- 描述：获取 delta 列组的总次数（仅适用于非主键表）。

## `delta_column_group_get_total`

- 单位：计数
- 描述：获取 delta 列组的总次数（适用于主键表）。

## `deltalake_write_bytes`

- 单位：字节
- 类型：累计
- 标签：`write_type`（`insert`）
- 描述：Delta Lake 写入任务（`INSERT`）写入的总字节数，即提交到 Delta Lake 表的数据文件的总大小。仅在提交成功时增加。

## `deltalake_write_duration_ms_total`

- 单位：毫秒
- 类型：累计
- 标签：`write_type`（`insert`）
- 描述：Delta Lake 写入任务（`INSERT`）将写入的数据文件提交到 Delta 日志所花费的总时间，单位为毫秒。无论提交成功或失败，每次提交结束时都会累加其耗时。

## `deltalake_write_files`

- 单位：计数
- 类型：累计
- 标签：`write_type`（`insert`）
- 描述：Delta Lake 写入任务（`INSERT`）提交到 Delta Lake 表的数据文件总数。仅在提交成功时增加。

## `deltalake_write_rows`

- 单位：行
- 类型：累计
- 标签：`write_type`（`insert`）
- 描述：Delta Lake 写入任务（`INSERT`）写入的总行数。仅在提交成功时增加。

## `deltalake_write_total`

- 单位：计数
- 类型：累计
- 标签：
  - `status`（`success` 或 `failed`）
  - `reason`（`none`、`timeout`、`oom`、`access_denied`、`conflict`、`commit_outcome_unknown`、`unknown`）
  - `write_type`（`insert`）
- 描述：针对 Delta Lake 表的 `INSERT` 任务的总数。无论任务成功或失败，每当任务结束时，该指标都会增加 1。`conflict` 表示提交在与其他写入方的竞争中失败或达到重试上限，数据文件已被删除。`commit_outcome_unknown` 表示无法确定提交是否成功，数据文件已被保留。

## `disk_bytes_read`

- 单位：字节
- 描述：从磁盘读取的总字节数（扇区读取数 * 512）。

## `disk_bytes_written`

- 单位：字节
- 描述：写入磁盘的总字节数。

## `disk_free`

- 单位：字节
- 类型：平均值
- 描述：空闲磁盘容量。

## `disk_io_svctm`

- 单位：毫秒
- 类型：平均值
- 描述：磁盘IO服务时间。

## `disk_io_time_ms`

- 单位：毫秒
- 描述：I/O花费的时间。

## `disk_io_time_weigthed`

- 单位：毫秒
- 描述：I/O花费的加权时间。

## `disk_io_util`

- 单位：-
- 类型：平均值
- 描述：磁盘使用率。

## `disk_read_time_ms`

- 单位：毫秒
- 描述：从磁盘读取花费的时间。单位：毫秒。

## `disk_reads_completed`

- 单位：计数
- 描述：成功完成的磁盘读取次数。

## `disk_sync_total (Deprecated)`

## `disk_used`

- 单位：字节
- 类型：平均值
- 描述：已用磁盘容量。

## `disk_write_time_ms`

- 单位：毫秒
- 描述：磁盘写入花费的时间。单位：毫秒。

## `disk_writes_completed`

- 单位：计数
- 描述：成功完成的磁盘写入总次数。

## `disks_avail_capacity`

- 描述：特定磁盘的可用容量。

## `disks_data_used_capacity`

- 描述：每个磁盘的已用容量（由存储路径表示）。

## `disks_state`

- 单位：-
- 描述：每个磁盘的状态。`1` 表示磁盘正在使用中，`0` 表示磁盘未在使用中。

## `disks_total_capacity`

- 描述：磁盘总容量。

## `double_column_pool_bytes`

- 单位：字节
- 描述：DOUBLE列池使用的内存。

## `encryption_keys_created`

- 单位：计数
- 类型：累积
- 描述：为文件加密创建的文件加密密钥数量

## `encryption_keys_in_cache`

- 单位：计数
- 类型：瞬时
- 描述：当前密钥缓存中的加密密钥数量

## `encryption_keys_unwrapped`

- 单位：计数
- 类型：累积
- 描述：为文件解密而解包的加密元数据数量

## `engine_requests_total`

- 单位：计数
- 描述：BE和FE之间所有类型请求的总计数，包括CREATE TABLE、Publish Version和tablet clone。

## `fd_num_limit`

- 单位：计数
- 描述：文件描述符的最大数量。

## `fd_num_used`

- 单位：计数
- 描述：当前正在使用的文件描述符数量。

## `fe_cancelled_broker_load_job`

- 单位：计数
- 类型：平均
- 描述：已取消的broker作业数量。

## `fe_cancelled_delete_load_job`

- 单位：计数
- 类型：平均
- 描述：已取消的删除作业数量。

## `fe_cancelled_hadoop_load_job`

- 单位：计数
- 类型：平均
- 描述：已取消的hadoop作业数量。

## `fe_cancelled_insert_load_job`

- 单位：计数
- 类型：平均
- 描述：已取消的插入作业数量。

## `fe_checkpoint_push_per_second`

- 单位：计数/秒
- 类型：平均
- 描述：FE检查点数量。

## `fe_committed_broker_load_job`

- 单位：计数
- 类型：平均
- 描述：已提交的broker作业数量。

## `fe_committed_delete_load_job`

- 单位：计数
- 类型：平均
- 描述：已提交的删除作业数量。

## `fe_committed_hadoop_load_job`

- 单位：计数
- 类型：平均
- 描述：已提交的hadoop作业数量。

## `fe_committed_insert_load_job`

- 单位：计数
- 类型：平均
- 描述：已提交的插入作业数量。

## `fe_connection_total`

- 单位：计数
- 类型：累积
- 描述：FE连接总数。

## `fe_connections_per_second`

- 单位: 次/秒
- 类型: 平均值
- 描述: FE 的新连接速率。

## `fe_edit_log_read`

- 单位: 次/秒
- 类型: 平均值
- 描述: FE 编辑日志的读取速度。

## `fe_edit_log_size_bytes`

- 单位: 字节/秒
- 类型: 平均值
- 描述: FE 编辑日志的大小。

## `fe_edit_log_write`

- 单位: 字节/秒
- 类型: 平均值
- 描述: FE 编辑日志的写入速度。

## `fe_finished_broker_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 已完成的 broker 任务数量。

## `fe_finished_delete_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 已完成的删除任务数量。

## `fe_finished_hadoop_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 已完成的 hadoop 任务数量。

## `fe_finished_insert_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 已完成的插入任务数量。

## `fe_loading_broker_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 正在加载的 broker 任务数量。

## `fe_loading_delete_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 正在加载的删除任务数量。

## `fe_loading_hadoop_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 正在加载的 hadoop 任务数量。

## `fe_loading_insert_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 正在加载的插入任务数量。

## `fe_pending_broker_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 待处理的 broker 任务数量。

## `fe_pending_delete_load_job`

- 单位: 次数
- 类型: 平均值
- 描述: 待删除作业的数量。

## `fe_pending_hadoop_load_job`

- 单位: 计数
- 类型: 平均值
- 描述: 待处理 Hadoop 作业的数量。

## `fe_pending_insert_load_job`

- 单位: 计数
- 类型: 平均值
- 描述: 待插入作业的数量。

## `fe_rollup_running_alter_job`

- 单位: 计数
- 类型: 平均值
- 描述: 在 Rollup 中创建的作业数量。

## `fe_schema_change_running_job`

- 单位: 计数
- 类型: 平均值
- 描述: 模式变更中的作业数量。

## `flat_json_compaction_fallback_total`

- 单位：计数
- 类型：累积值
- 描述：Compaction 中扁平化失败后回退为普通 JSON 的尝试次数。不包括普通 JSON 合并，以及由 `flat_json_compaction_plain_fallback_total` 统计的内存阈值触发的回退。

## `flat_json_write_declined_total`

- 单位：计数
- 类型：累积值
- 描述：Segment 写入时，NULL 行比例超过配置阈值而放弃 JSON 扁平化的次数。全为 NULL 的列以及普通的无可提取路径情况不计入。

## `flat_json_write_fallback_total`

- 单位：计数
- 类型：累积值
- 描述：导入时扁平化失败后回退为普通 JSON 的尝试次数。不包括没有值得提取的路径的列。

## `float_column_pool_bytes`

- 单位: 字节
- 描述: FLOAT 列池使用的内存。

## `fragment_endpoint_count`

- 单位: 计数
- 描述: 在 BE 中作为 Exchange 发送方的实例累计数量。

## `fragment_request_duration_us`

- 单位: 微秒
- 描述: 片段实例的累计执行时间（适用于非流水线引擎）。

## `fragment_requests_total`

- 单位: 计数
- 描述: 在 BE 上执行的片段实例总数（适用于非流水线引擎）。

## `fslib_open_cache_hits`

- 单位：个
- 类型：计数器
- 标签：`fstype`（`cachefs`）
- 描述：存算分离集群读取云原生表文件时 Data Cache 的累计命中次数。每次读取最多涉及一个缓存块。由于每次读取无论大小都计为一次，大量小块读取（如元数据读取）未命中时，即使大部分字节仍从缓存读取，由该指标和 `fslib_open_cache_misses` 算出的命中率也会明显下降。按字节统计的指标参见 `default_cache_hit_bytes`。

## `fslib_open_cache_misses`

- 单位：个
- 类型：计数器
- 标签：`fstype`（`cachefs`）
- 描述：存算分离集群读取云原生表文件时 Data Cache 的累计未命中次数。每次读取最多涉及一个缓存块。按字节统计的指标参见 `default_cache_miss_bytes`。

## `gtid_timestamp_ahead_of_clock_ms`

- 单位: 毫秒
- 类型: 瞬时
- 标签: `is_leader`
- 描述: Leader FE 上 gtid 发号器最近一条时间戳相对本机墙上时钟快多少（`max(0, lastTimestamp - now)`）。正值表示发号器快于本机时钟。切主后通常不超过 `gtid_batch_window_ms`，墙上时钟追上后回到 `0`。若长期远大于该窗口，说明曾经发出的时间戳已远快于本机时钟并已写入元数据。仅 Leader FE 上报（`is_leader="true"`）。尚未发过号，或墙上时钟已经追上时，均为 `0`。

## `heap_actual_size_bytes`

- 单位：字节
- 类型：瞬时
- 描述：FE JVM 老年代在最近一次被回收的 GC 结束时仍占用的内存。老年代的当前占用（FE 指标中 `type="used"` 的 `jvm_old_size_bytes`）还包含这次 GC 之后新产生的垃圾，该指标不包含，因此更接近 FE 实际需要的内存。该指标用于排查问题，不建议配置告警。
  - 在 FE 的 Prometheus 输出中，该指标名为 `starrocks_fe_heap_actual_size_bytes`；在 `information_schema.fe_metrics` 中，名为 `heap_actual_size_bytes`。
  - 该值多久更新一次取决于垃圾回收器。G1 在老年代占用达到触发并发标记的阈值之后才开始回收老年代，在此之前该值不会更新。此后，每个并发标记周期结束时以及每次 Mixed GC 或 Full GC 之后，该值都会更新。
  - 垃圾回收器不分代时（例如非分代模式的 ZGC 或 Shenandoah），该值为最近一次 GC 结束时整个堆的占用。
  - FE 启动后还没有发生过这样的 GC 时，该值为 `0`；JVM 不提供该数据时，该值为 `-1`。

## `heap_memory_ratio`

- 单位：百分比
- 类型：瞬时
- 描述：`heap_actual_size_bytes` 占 FE JVM 最大堆（即 `-Xmx` 的值）的百分比，取值范围为 0～100，保留两位小数。该指标反映老年代在最近一次 GC 之后仍占用的内存占了多少堆。
  - 在 FE 的 Prometheus 输出中，该指标名为 `starrocks_fe_heap_memory_ratio`；在 `information_schema.fe_metrics` 中，名为 `heap_memory_ratio`。
  - 该值只在 `heap_actual_size_bytes` 更新时才更新。
  - 该值不包含 Java 堆以外的内存，例如 direct buffer 和 Metaspace。
  - FE 启动后老年代还没有被回收过时，该值为 `0`；JVM 不提供计算所需的数据时，该值为 `-1`。

## `historical_object_num`

- 单位：个
- 类型：Gauge
- 标签：
  - `module`（`txn`）
- 描述：FE 在内存中保留的历史对象数量。`module="txn"` 表示已结束（`VISIBLE` 或 `ABORTED`）的事务数量。已结束的事务会按保留策略留存，直到定期清理把它删掉：超过 `label_keep_max_second`，或所在数据库的事务数超过 `label_keep_max_num`。因此健康的 FE 上该值不为 0。该值一轮接一轮持续增长，表明清理跟不上或已经停止。

## `hive_write_bytes`

- 单位: 字节
- 类型: 累计
- 标签: `write_type` (`insert` 或 `overwrite`)
- 描述: Hive 写入任务 (`INSERT`, `INSERT OVERWRITE`) 写入的总字节数。这表示写入 Hive 表的数据文件的总大小。`write_type` 用于区分操作类型。

## `hive_write_duration_ms_total`

- 单位: 毫秒
- 类型: 累计
- 标签: `write_type` (`insert` 或 `overwrite`)
- 描述: Hive 写入任务 (`INSERT`, `INSERT OVERWRITE`) 的总执行时间（毫秒）。每个任务的持续时间在其结束后添加。`write_type` 用于区分操作类型。

## `hive_write_files`

- 单位: 计数
- 类型: 累计
- 标签: `write_type` (`insert` 或 `overwrite`)
- 描述: Hive 写入任务 (`INSERT`, `INSERT OVERWRITE`) 写入的数据文件总数。这表示写入 Hive 表的数据文件的数量。`write_type` 用于区分操作类型。

## `hive_write_rows`

- 单位: 行
- 类型: 累计
- 标签: `write_type` (`insert` 或 `overwrite`)
- 描述: Hive 写入任务 (`INSERT`, `INSERT OVERWRITE`) 写入的总行数。这表示写入 Hive 表的行数。`write_type` 用于区分操作类型。

## `hive_write_total`

- 单位: 计数
- 类型: 累计
- 标签：
  - `status`（`success` 或 `failed`）
  - `reason`（`none`、`timeout`、`oom`、`access_denied`、`unknown`）
  - `write_type`（`insert` 或 `overwrite`）
- 描述：针对 Hive 表的 `INSERT` 或 `INSERT OVERWRITE` 任务的总数。无论任务成功或失败，每当任务结束时，该指标都会增加 1。`write_type` 用于区分操作类型。

## `http_request_send_bytes (Deprecated)`

## `http_requests_total (Deprecated)`
