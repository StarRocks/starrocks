---
displayed_sidebar: docs
description: "StarRocks Query Profile发出的所有原始指标的参考，按操作符类型组织。"
sidebar_position: 80
keywords: ['profile', 'query', '指标']
products: [oss, enterprise, cloud, anywhere]
---

# 查询概要指标

> **StarRocks Query Profile** 发出的原始指标的权威参考，按 operator 分组。  
> 可用作词汇表；如需故障排除指南，请跳转到 **query_profile_tuning_recipes.md**。

### 概要指标

关于查询执行的基本信息：

| 指标 | 描述 |
|--------|-------------|
| Total | 查询消耗的总时间，包括计划、执行和分析阶段的持续时间。 |
| Query State | 查询状态，可能的状态包括 Finished、Error 和 Running。 |
| Query ID | 查询的唯一标识符。 |
| Start Time | 查询开始的时间戳。 |
| End Time | 查询结束的时间戳。 |
| Total | 查询的总持续时间。 |
| Query Type | 查询的类型。 |
| Query State | 查询的当前状态。 |
| StarRocks Version | 使用的 StarRocks 版本。 |
| User | 执行查询的用户。 |
| Default Db | 查询使用的默认数据库。 |
| Sql Statement | 执行的 SQL 语句。 |
| Variables | 查询中使用的重要变量。 |
| NonDefaultSessionVariables | 查询中使用的非默认会话变量。 |
| Collect Profile Time | 收集概要所花费的时间。 |
| IsProfileAsync | 指示概要收集是否为异步。 |

### 计划器指标

提供计划器的全面概述。通常，如果在计划器上花费的总时间少于 10ms，则无需担心。

在某些情况下，计划器可能需要更多时间：
1. 复杂查询可能需要额外的时间进行解析和优化，以确保最佳执行计划。
2. 存在大量物化视图时，可能会增加查询重写所需的时间。
3. 当多个并发查询耗尽系统资源并使用查询队列时，`Pending` 时间可能会延长。
4. 涉及外部表的查询可能会因与外部元数据服务器的通信而增加额外时间。

示例：
```
     - -- Parser[1] 0
     - -- Total[1] 3ms
     -     -- Analyzer[1] 0
     -         -- Lock[1] 0
     -         -- AnalyzeDatabase[1] 0
     -         -- AnalyzeTemporaryTable[1] 0
     -         -- AnalyzeTable[1] 0
     -     -- Transformer[1] 0
     -     -- Optimizer[1] 1ms
     -         -- MVPreprocess[1] 0
     -         -- MVTextRewrite[1] 0
     -         -- RuleBaseOptimize[1] 0
     -         -- CostBaseOptimize[1] 0
     -         -- PhysicalRewrite[1] 0
     -         -- DynamicRewrite[1] 0
     -         -- PlanValidate[1] 0
     -             -- InputDependenciesChecker[1] 0
     -             -- TypeChecker[1] 0
     -             -- CTEUniqueChecker[1] 0
     -             -- ColumnReuseChecker[1] 0
     -     -- ExecPlanBuild[1] 0
     - -- Pending[1] 0
     - -- Prepare[1] 0
     - -- Deploy[1] 2ms
     -     -- DeployLockInternalTime[1] 2ms
     -         -- DeploySerializeConcurrencyTime[2] 0
     -         -- DeployStageByStageTime[6] 0
     -         -- DeployWaitTime[6] 1ms
     -             -- DeployAsyncSendTime[2] 0
     - DeployDataSize: 10916
    Reason:
```

对于 Iceberg 查询，`Planner` 下的 `ICEBERG.ScanMetrics` 为每次扫描记录以下字段。

| 字段 | 描述 |
|------|------|
| `ScannedDataManifests` | 扫描的 data manifest 数量，包含命中缓存的 manifest。 |
| `CachedDataManifests` | 从 FE manifest 条目缓存获取的 data manifest 数量。 |
| `CachedDataFileEntries` | 这些缓存 manifest 在文件级裁剪前提供的数据文件元数据条目数。 |
| `ResultDataFiles` | 文件级裁剪后选中扫描的数据文件数。 |

同一 manifest 或文件在不同扫描中分别计数。

### 执行概览指标

高层次的执行统计：

| 指标 | 描述 | 经验法则 |
|--------|-------------|---------------|
| FrontendProfileMergeTime | FE 端概要处理时间 | < 10ms 正常 |
| QueryAllocatedMemoryUsage | 节点间分配的总内存 | |
| QueryDeallocatedMemoryUsage | 节点间释放的总内存 | |
| QueryPeakMemoryUsagePerNode | 每个节点的最大内存峰值 | < 80% 容量正常 |
| QuerySumMemoryUsage | 节点间的总内存峰值 | |
| QueryExecutionWallTime | 执行的墙钟时间 | |
| QueryCumulativeCpuTime | 节点间的总 CPU 时间 | 与 `walltime * totalCpuCores` 比较 |
| QueryCumulativeOperatorTime | operator 执行的总时间 | operator 时间百分比的分母 |
| QueryCumulativeNetworkTime | Exchange 节点的总网络时间 | |
| QueryCumulativeScanTime | Scan 节点的总 IO 时间 | |
| QueryPeakScheduleTime | 最大 Pipeline 调度时间 | 简单查询 < 1s 正常 |
| QuerySpillBytes | 溢出到磁盘的数据 | < 1GB 正常 |

### 各表在各 BE 上的扫描统计

合并后的查询 Profile 中会附加一个 `PerTableScanStats` 子树，按"表 × BE 节点"两个维度汇总 Scan 算子的输出。它在各
Instance Profile 还未被同构合并时遍历 Profile 树，把每个 Scan 算子 `UniqueMetrics` 上发布的 `RowsRead`、`BytesRead`、
`RawRowsRead` 计数器以及 `Database`、`Table` InfoString 与所在 Instance 的 `Address` 组合后聚合得到。聚合键包含库名，
因此不同数据库下的同名表（如 `db1.orders` 与 `db2.orders`）不会被合并到同一桶；若 BE 未上报库名则回退使用裸表名。该汇总可用于
快速识别表在不同 BE 上的扫描倾斜，以及哪些表是某次查询扫描成本的主要来源。

结构如下：

```
PerTableScanStats
  TableNum / ScanRows / ScanBytes / RawScanRows   -- 全查询合计
  Table: <库名>.<表名>                            -- 缺少库名时退化为 <表名>
    HostNum / ScanRows / ScanBytes / RawScanRows  -- 表级合计
    Host: <host:port>
      ScanRows / ScanBytes / RawScanRows          -- 单 (表, BE) 维度
```

| 指标 | 描述 |
|--------|-------------|
| TableNum | 本次查询涉及的表数量（仅顶层）|
| HostNum | 扫描该表的 BE 节点数（表级别）|
| ScanRows | 过滤后读取行数，按对应维度汇总 |
| ScanBytes | 过滤后读取字节数，按对应维度汇总（部分 connector 未上报）|
| RawScanRows | 谓词过滤前的原始读取行数，按对应维度汇总 |

### Fragment 指标

Fragment 级别的执行细节：

| 指标 | 描述 |
|--------|-------------|
| InstanceNum | FragmentInstances 的数量 |
| InstanceIds | 所有 FragmentInstances 的 ID |
| BackendNum | 参与的 BE 数量 |
| BackendAddresses | BE 地址 |
| FragmentInstancePrepareTime | Fragment 准备阶段的持续时间 |
| InstanceAllocatedMemoryUsage | 实例分配的总内存 |
| InstanceDeallocatedMemoryUsage | 实例释放的总内存 |
| InstancePeakMemoryUsage | 实例间的内存峰值 |

### Pipeline 指标

Pipeline 执行细节和关系：

![profile_pipeline_time_relationship](../../_assets/Profile/profile_pipeline_time_relationship.jpeg)

关键关系：
- DriverTotalTime = ActiveTime + PendingTime + ScheduleTime
- ActiveTime = ∑ OperatorTotalTime + OverheadTime
- PendingTime = InputEmptyTime + OutputFullTime + PreconditionBlockTime + PendingFinishTime
- InputEmptyTime = FirstInputEmptyTime + FollowupInputEmptyTime

| 指标 | 描述 |
|--------|-------------|
| DegreeOfParallelism | Pipeline 执行的并行度。 |
| TotalDegreeOfParallelism | 并行度的总和。由于同一 Pipeline 可能在多台机器上执行，此项汇总了所有值。 |
| DriverPrepareTime | 准备阶段所花费的时间。此指标不包含在 DriverTotalTime 中。 |
| DriverTotalTime | Pipeline 的总执行时间，不包括准备阶段所花费的时间。 |
| ActiveTime | Pipeline 的执行时间，包括每个 operator 的执行时间和整体框架开销，如调用 has_output、need_input 等方法的时间。 |
| PendingTime | Pipeline 因各种原因被阻止调度的时间。 |
| InputEmptyTime | Pipeline 因输入队列为空而被阻止的时间。 |
| FirstInputEmptyTime | Pipeline 首次因输入队列为空而被阻止的时间。首次阻止时间单独计算，因为首次阻止主要由 Pipeline 依赖关系引起。 |
| FollowupInputEmptyTime | Pipeline 随后因输入队列为空而被阻止的时间。 |
| OutputFullTime | Pipeline 因输出队列已满而被阻止的时间。 |
| PreconditionBlockTime | Pipeline 因未满足的依赖关系而被阻止的时间。 |
| PendingFinishTime | Pipeline 因等待异步任务完成而被阻止的时间。 |
| ScheduleTime | Pipeline 的调度时间，从进入就绪队列到被调度执行。 |
| BlockByInputEmpty | Pipeline 因 InputEmpty 被阻止的次数。 |
| BlockByOutputFull | Pipeline 因 OutputFull 被阻止的次数。 |
| BlockByPrecondition | Pipeline 因未满足的前提条件而被阻止的次数。 |

### Operator 指标

| 指标 | 描述 |
|--------|-------------|
| PrepareTime | 准备所花费的时间。 |
| OperatorTotalTime | Operator 消耗的总时间。满足方程：OperatorTotalTime = PullTotalTime + PushTotalTime + SetFinishingTime + SetFinishedTime + CloseTime。排除准备所花费的时间。 |
| PullTotalTime | Operator 执行 push_chunk 所花费的总时间。 |
| PushTotalTime | Operator 执行 pull_chunk 所花费的总时间。 |
| SetFinishingTime | Operator 执行 set_finishing 所花费的总时间。 |
| SetFinishedTime | Operator 执行 set_finished 所花费的总时间。 |
| PushRowNum | Operator 的输入行数累计。 |
| PullRowNum | Operator 的输出行数累计。 |
| JoinRuntimeFilterEvaluate | Join Runtime Filter 的评估次数。 |
| JoinRuntimeFilterHashTime | 计算 Join Runtime Filter 哈希所花费的时间。 |
| JoinRuntimeFilterInputRows | Join Runtime Filter 的输入行数。 |
| JoinRuntimeFilterOutputRows | Join Runtime Filter 的输出行数。 |
| JoinRuntimeFilterTime | Join Runtime Filter 所花费的时间。 |
| LowMemoryModeByMemoryUsage | Operator 因查询的内存用量接近落盘阈值而进入低内存模式的次数。仅在启用落盘且进入过该模式时，才会显示此指标和其他 `LowMemoryMode` 指标。 |
| LowMemoryModeByReservation | Operator 因内存用量超过“内存上限减去为落盘预留的内存（参见 `LowMemoryModeReservedBytes`）”而进入低内存模式的次数。 |
| LowMemoryModeByReserveFailure | Operator 因无法为下一批输入预留内存而进入低内存模式的次数。 |
| LowMemoryModeByRevocableLimit | Operator 因可回收内存超过 `spill_revocable_max_bytes` 而进入低内存模式的次数。 |
| LowMemoryModeReservedBytes | Operator 进入低内存模式时，该 BE 或 CN 上所有查询为落盘预留的内存总量，不含当前查询中尚未处理过数据的 Operator。 |

### Scan Operator

#### OLAP Scan Operator

OLAP_SCAN Operator 负责从 StarRocks 内表中读取数据。

| 指标 | 描述 |
|--------|-------------|
| Table | 表名。 |
| Rollup | 物化视图名称。如果没有命中物化视图，则等同于表名。 |
| SharedScan | 是否启用了 enable_shared_scan 会话变量。 |
| TabletCount | tablet 的数量。 |
| MorselsCount | morsels 的数量，即基本 IO 执行单元。 |
| PushdownPredicates | 下推谓词的数量。 |
| Predicates | 谓词表达式。 |
| BytesRead | 读取的数据大小。 |
| CompressedBytesRead | 从磁盘读取的压缩数据大小。 |
| UncompressedBytesRead | 从磁盘读取的解压缩数据大小。 |
| RowsRead | 读取的行数（经过谓词过滤后）。 |
| RawRowsRead | 读取的原始行数（谓词过滤前）。 |
| ReadPagesNum | 读取的页数。 |
| CachedPagesNum | 缓存的页数。 |
| ChunkBufferCapacity | Chunk Buffer 的容量。 |
| DefaultChunkBufferCapacity | Chunk Buffer 的默认容量。 |
| PeakChunkBufferMemoryUsage | Chunk Buffer 的内存使用峰值。 |
| PeakChunkBufferSize | Chunk Buffer 的大小峰值。 |
| PrepareChunkSourceTime | 准备 Chunk Source 所花费的时间。 |
| ScanTime | 累计扫描时间。扫描操作在异步 I/O 线程池中完成。 |
| IOTaskExecTime | IO 任务的执行时间。 |
| IOTaskWaitTime | IO 任务从成功提交到调度执行的等待时间。 |
| SubmitTaskCount | IO 任务提交的次数。 |
| SubmitTaskTime | 任务提交所花费的时间。 |
| PeakIOTasks | IO 任务的峰值数量。 |
| PeakScanTaskQueueSize | IO 任务队列的峰值大小。 |

#### Connector Scan Operator

类似于 OLAP_SCAN operator，但用于扫描外部表，如 Iceberg/Hive/Hudi/Detal。

| 指标 | 描述 |
|--------|-------------|
| DataSourceType | 数据源类型，可以是 HiveDataSource、ESDataSource 等。 |
| Table | 表名。 |
| TabletCount | tablet 的数量。 |
| MorselsCount | morsels 的数量；对于 lake 分组扫描，包含根裁剪任务和生成的 I/O 子任务。 |
| RangeClipTasks | 成功打开的 lake 分组根范围裁剪任务数，显示在 `DataSource` 下。每个通过校验的根任务只计数一次，包括未返回数据行或仅发布物理行号子任务的根任务；子任务、读取 Segment 和重新打开 Reader 不会增加该计数。自 v4.2.1 起支持。 |
| Predicates | 谓词表达式。 |
| PredicatesPartition | 应用于分区的谓词表达式。 |
| SharedScan | 是否启用了 `enable_shared_scan` 会话变量。 |
| ChunkBufferCapacity | Chunk Buffer 的容量。 |
| DefaultChunkBufferCapacity | Chunk Buffer 的默认容量。 |
| PeakChunkBufferMemoryUsage | Chunk Buffer 的内存使用峰值。 |
| PeakChunkBufferSize | Chunk Buffer 的大小峰值。 |
| PrepareChunkSourceTime | 准备 Chunk Source 所花费的时间。 |
| ScanTime | 累计扫描时间。扫描操作在异步 I/O 线程池中完成。 |
| IOTaskExecTime | I/O 任务的执行时间。 |
| IOTaskWaitTime | I/O 任务从成功提交到调度执行的等待时间。 |
| SubmitTaskCount | I/O 任务提交的次数。 |
| SubmitTaskTime | 任务提交所花费的时间。 |
| PeakIOTasks | I/O 任务的峰值数量。 |
| PeakScanTaskQueueSize | I/O 任务队列的峰值大小。 |
| RuntimeFilterEvalTime | 在 Parquet Reader 内部对已解码数据行求值 Join Runtime Filter 所花费的时间。 |
| RuntimeFilterInputRows | 进入 Parquet Reader Join Runtime Filter 求值的行数。 |
| RuntimeFilterOutputRows | 通过 Parquet Reader Join Runtime Filter 求值的行数。与 `RuntimeFilterInputRows` 差距越大，说明在物化 Lazy 列之前过滤掉的行越多。 |
| ParquetVariantTypedOnlyRows | 通过仅读取 typed_value 的快速路径读取的 VARIANT 列行数。该路径只读取所请求的 Shredded 字段，不读取 metadata 和基础 payload。直接从 Shredded 字段读取的虚拟列（typed leaf 直读）不计入该值。 |
| ParquetVariantFastPathFallbackRows | 在所请求的 Shredded 字段中发现 fallback 值，因而需要连同 metadata 和基础 payload 重新读取的批次所含的 VARIANT 列行数。此类批次只计入该指标，不计入 `ParquetVariantBasePayloadRows`。 |
| ParquetVariantBasePayloadRows | 因快速路径不适用于当前查询（例如读取整个 VARIANT 值）而连同 metadata 和基础 payload 一起读取的 VARIANT 列行数。 |
| ScanRangesPrunedByPartitionValue | 因 identity 分区值被谓词或已到达的 Join Runtime Filter 过滤，而在读取前被跳过的 Scan Range 数量。 |
| ScanRangesPrunedByFileStats | 根据 Iceberg Manifest 中的文件级 min/max 值判断没有任何行能满足谓词或已到达的 Runtime Filter（Join 或 Top-N），而在打开数据文件前被跳过的 Scan Range 数量。仅适用于 Parquet 和 ORC 文件。自 v4.2.1 起支持。 |
| PaimonFSAppIOCount | Paimon 文件系统适配层收到的有效读请求次数，为顺序读、位置读和异步读次数之和。 |
| PaimonFSAppIOBytes | Paimon 文件系统适配层成功返回的读取字节数。 |
| PaimonFSAppIOTime | Paimon 文件系统适配层读请求的端到端耗时。 |
| PaimonFSIOCount | Data Cache 和 Shared Buffered Input Stream 下层的文件系统读次数。该值表示 StarRocks 文件系统调用次数，不一定等于对象存储 RPC 次数。 |
| PaimonFSIOBytes | Paimon Native Scan 的底层文件系统成功返回的读取字节数。 |
| PaimonFSIOTime | Paimon Native Scan 在底层文件系统读取中花费的时间。 |
| PaimonFSSequentialReadCount | Paimon 文件系统适配层顺序读请求次数。 |
| PaimonFSSequentialReadBytes | Paimon 文件系统适配层顺序读成功返回的字节数。 |
| PaimonFSSequentialReadTime | Paimon 文件系统适配层顺序读耗时。 |
| PaimonFSPositionalReadCount | Paimon 文件系统适配层位置读请求次数。 |
| PaimonFSPositionalReadBytes | Paimon 文件系统适配层位置读成功返回的字节数。 |
| PaimonFSPositionalReadTime | Paimon 文件系统适配层位置读耗时。 |
| PaimonFSAsyncReadCount | Paimon 文件系统适配层异步读请求次数。 |
| PaimonFSAsyncReadBytes | Paimon 文件系统适配层异步读成功返回的字节数。 |
| PaimonFSAsyncReadTime | Paimon 文件系统适配层异步读耗时。 |

### Exchange Operator

Exchange Operator 负责在 BE 节点之间传输数据。可以有几种交换操作：GATHER/BROADCAST/SHUFFLE。

可能使 Exchange Operator 成为查询瓶颈的典型场景：
1. Broadcast Join：这是一种适合小表的方法。然而，在某些情况下，当优化器选择了次优的查询计划时，可能导致网络带宽显著增加。
2. Shuffle Aggregation/Join：对大表进行 Shuffle 可能导致网络带宽显著增加。

#### Exchange Sink Operator

| 指标 | 描述 |
|--------|-------------|
| ChannelNum | 通道数量。通常，通道数量等于接收者数量。 |
| DestFragments | 目标 FragmentInstance ID 列表。 |
| DestID | 目标节点 ID。 |
| PartType | 数据分布模式，包括：UNPARTITIONED、RANDOM、HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED 和 ADAPTIVE_HASH_PARTITIONED。 |
| SerializeChunkTime | 序列化 chunk 所花费的时间。 |
| SerializedBytes | 序列化数据的大小。 |
| ShuffleChunkAppendCounter | 当 PartType 为 HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED 或 ADAPTIVE_HASH_PARTITIONED 时，Chunk Append 操作的次数。 |
| ShuffleChunkAppendTime | 当 PartType 为 HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED 或 ADAPTIVE_HASH_PARTITIONED 时，Chunk Append 操作所花费的时间。 |
| ShuffleHashTime | 当 PartType 为 HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED 或 ADAPTIVE_HASH_PARTITIONED 时，计算哈希所花费的时间。 |
| RequestSent | 发送的数据包数量。 |
| RequestUnsent | 未发送的数据包数量。当存在短路逻辑时，此指标为非零；否则为零。 |
| BytesSent | 发送的数据大小。 |
| BytesUnsent | 未发送的数据大小。当存在短路逻辑时，此指标为非零；否则为零。 |
| BytesPassThrough | 如果目标节点是当前节点，数据将不会通过网络传输，这称为 passthrough 数据。此指标指示此类 passthrough 数据的大小。Passthrough 由 `enable_exchange_pass_through` 控制。 |
| PassThroughBufferPeakMemoryUsage | PassThrough Buffer 的内存使用峰值。 |
| ShuffleChunkBufferNum | 当 PartType 为 HASH_PARTITIONED、BUCKET_SHUFFLE_HASH_PARTITIONED 或 ADAPTIVE_HASH_PARTITIONED 时，Sink 为每个目标 Pipeline Driver 缓存数据而分配的 Partial Chunk 数量。Partial Chunk 被释放后重新分配时，该值会超过目标 Driver 的数量。 |
| ShuffleChunkBufferPeakMemoryUsage | 上述 Partial Chunk 占用内存的峰值。Partial Chunk 只有在攒满后才会发送，因此在目标数量多、DOP 高且行较宽时，该值可能接近 Sink 的全部输入。该值受 BE 配置项 `exchange_sink_buffer_flush_threshold_bytes` 限制。 |
| ShuffleBufferFlushCount | Partial Chunk 占用内存超过 `exchange_sink_buffer_flush_threshold_bytes`、在攒满前被提前发送的次数。 |
| ShuffleBufferFlushRows | 提前发送的行数。 |
| ShuffleBufferReleasedChunks | 提前发送后，因剩余占用内存仍超过 `exchange_sink_buffer_flush_threshold_bytes` 的一半而被释放的 Partial Chunk 数量。 |
| PeakSerializedChunkBytes | 单个 Chunk 序列化后（压缩前）大小的最大值。 |
| PeakRequestBytes | 通过网络发送的单个请求大小的最大值（如有压缩，为压缩后的大小）。`BytesSent / RequestSent` 即为请求的平均大小。不包含 passthrough 数据。自 v4.2.1 起支持。 |
| SinkBufferPeakMemoryUsage | Sink Buffer 中等待发送或正在发送的请求占用内存的峰值。 |
| SinkBufferMemoryLimit | Sink Buffer 的内存上限。默认为 `sink_buffer_mem_limit_per_driver` 乘以目标数量。达到上限后，Sink 会停止接收数据，直到有请求完成。 |
| SinkBufferPeakInFlightRpcNum | 同时进行中的 RPC 数量峰值。 |
| SinkBufferPeakRequestNum | Sink Buffer 中等待发送或正在发送的请求数量峰值。 |
| PeakConnectionInFlightRpcNum | 该 Exchange 发送 RPC 时，所用 bRPC 连接上已有进行中 RPC 数量的峰值，这些 RPC 可能来自当前查询，也可能来自其他查询或导入。`brpc_connection_type` 为 `single`（默认）时，这些 RPC 与本次发送共用一条连接，可能使其延迟。`pooled` 或 `short` 模式下，每个 RPC 使用各自的连接，该值反映的是对端的负载，而不是排在前面的 RPC。 |
| PeakConnectionInFlightBytes | 该 Exchange 发送 RPC 时，所用连接上已有进行中 RPC（请求和 attachment）总大小的峰值。可与 `BytesSent / RequestSent` 和 `PeakRequestBytes` 对比，判断小请求是否排在大得多的请求后面。RPC 在收到响应前都算作进行中，因此该值也包括已到达接收端、但因背压尚未返回响应的数据。`pooled` 和 `short` 模式下的含义与 `PeakConnectionInFlightRpcNum` 相同。 |
| CompressTime | 压缩时间。 |
| CompressedInputBytes | 实际送入压缩器的序列化数据（压缩前）的大小。被自适应压缩策略跳过的 chunk 不计入其中。`CompressedInputBytes / CompressedBytes` 即为压缩率，`SerializedBytes - CompressedInputBytes` 即为未被压缩的数据大小。 |
| CompressedBytes | 压缩数据的大小。仅统计实际被压缩的 chunk。 |
| OverallThroughput | 吞吐率。 |
| NetworkTime | 数据包传输所花费的时间（不包括接收后的处理时间）。 |
| NetworkBandwidth | 估计的网络带宽。 |
| WaitTime | `BufferFullTime` 与 `PendingFinishTime` 之和。 |
| BufferFullTime | 记录的发送端缓冲区已满的累计时间。属于 `WaitTime` 的子指标。 |
| PendingFinishTime | 从发送端缓冲区开始进入结束阶段到更新 Profile 时的经过时间；进入结束阶段前为零。属于 `WaitTime` 的子指标，与 Pipeline 级别的同名指标分别统计。 |
| OverallTime | 整个传输过程的总时间，即从发送第一个数据包到确认最后一个数据包正确接收的时间。 |
| RpcAvgTime | RPC 的平均时间。 |
| RpcCount | RPC 的总次数。 |
| SkewRebalancePassCount | 倾斜分区重均衡器在跨过全局阈值 `connector_sink_skew_rebalance_min_data_processed` 后实际执行的 rebalance pass 次数。仅在 PartType 为 ADAPTIVE_HASH_PARTITIONED 且 ChannelNum > 1 时输出。 |
| SkewRebalanceSpreadEvents | 重均衡器向热点逻辑分区追加下游 task 的总次数。均匀负载下为 0。仅在 PartType 为 ADAPTIVE_HASH_PARTITIONED 且 ChannelNum > 1 时输出。 |
| SkewRebalanceBackpressureSkipped | 因下游反压门控（最忙目标未持续反压，或所有倾斜候选接收目标也在反压）而跳过扩写的 rebalance pass 次数。仅在 PartType 为 ADAPTIVE_HASH_PARTITIONED 且 ChannelNum > 1 时输出。 |
| SkewRebalanceBackpressureEarlyTriggers | 在未达到 `connector_sink_skew_rebalance_min_data_processed` 时，因目标 BE 在 `SinkBuffer` 中持续阻塞而提前触发 rebalance pass 的次数。仅在 PartType 为 ADAPTIVE_HASH_PARTITIONED 且 ChannelNum > 1 时输出。 |
| SkewRebalanceMaxAssignedTasks | 单个逻辑分区被分配过的最大下游 task 数量。未发生扩写时为 1。仅在 PartType 为 ADAPTIVE_HASH_PARTITIONED 且 ChannelNum > 1 时输出。 |
| SkewRebalanceSpreadPartitionCount | 被扩写到超过 1 个下游 task 的不同逻辑分区数量。仅在 PartType 为 ADAPTIVE_HASH_PARTITIONED 且 ChannelNum > 1 时输出。 |
| SkewRebalanceDataProcessed | 本 BE 共享重均衡器累计观测到的总数据字节数。仅在 PartType 为 ADAPTIVE_HASH_PARTITIONED 且 ChannelNum > 1 时输出。 |

#### Exchange Source Operator

| 指标 | 描述 |
|--------|-------------|
| RequestReceived | 接收的数据包大小。 |
| BytesReceived | 接收的数据大小。 |
| DecompressChunkTime | 解压缩 chunk 所花费的时间。 |
| DeserializeChunkTime | 反序列化 chunk 所花费的时间。 |
| ClosureBlockCount | 被阻止的 Closure 数量。 |
| ClosureBlockTime | Closure 被阻止的时间。 |
| ReceiverProcessTotalTime | 接收端处理所花费的总时间。 |
| WaitLockTime | 锁等待时间。 |

### Aggregate Operator

**指标列表**

| 指标 | 描述 |
|--------|-------------|
| `GroupingKeys` | `GROUP BY` 列。 |
| `AggregateFunctions` | 聚合函数计算所花费的时间。 |
| `AggComputeTime` | 聚合函数 + Group By 的时间。 |
| `ChunkBufferPeakMem` | Chunk Buffer 的内存使用峰值。 |
| `ChunkBufferPeakSize` | Chunk Buffer 的大小峰值。 |
| `ExprComputeTime` | 表达式计算的时间。 |
| `ExprReleaseTime` | 表达式释放的时间。 |
| `GetResultsTime` | 提取聚合结果的时间。 |
| `HashTableSize` | 哈希表的大小。 |
| `HashTableMemoryUsage` | 哈希表的内存大小。 |
| `HashTableHandOffCount` | 在 `force_preaggregation` 模式下，哈希表超过 128 MB 且聚合效果差、不再扩容而把部分聚合结果发往下游的次数。 |
| `LimitedMemoryBudget` | 预聚合 Operator 进入低内存模式后，每个 Operator 的哈希表可使用的内存。超过后，哈希表中的结果会发往下游，并重新构建哈希表。 |
| `InputRowCount` | 输入行数。 |
| `AutoGrowChunkCount` | 在自动模式下，因预计哈希表能容纳全部分组而继续聚合以扩大哈希表的 Chunk 数。参见 BE 配置项 `streaming_agg_auto_grow_max_bytes`。 |
| `PassThroughRowCount` | 在自动模式下，低聚合导致降级为流模式后以流模式处理的数据行数。 |
| `ResultAggAppendTime` | 追加聚合结果列所花费的时间。 |
| `ResultGroupByAppendTime` | 追加 Group By 列所花费的时间。 |
| `ResultIteratorTime` | 遍历哈希表的时间。 |
| `StreamingTime` | 流模式下的处理时间。 |

### Join Operator

**指标列表**

| 指标 | 描述 |
|--------|-------------|
| `DistributionMode` | 分布类型，包括：BROADCAST、PARTITIONED、COLOCATE 等。 |
| `JoinPredicates` | Join 谓词。 |
| `JoinType` | Join 类型。 |
| `BuildBuckets` | 哈希表中的桶数量。 |
| `BuildKeysPerBucket` | 哈希表中每个桶的键数量。 |
| `BuildConjunctEvaluateTime` | 构建阶段连接评估所花费的时间。 |
| `BuildHashTableTime` | 构建哈希表所花费的时间。 |
| `ProbeConjunctEvaluateTime` | 探测阶段连接评估所花费的时间。 |
| `SearchHashTableTimer` | 搜索哈希表所花费的时间。 |
| `CopyRightTableChunkTime` | 从右表复制 chunk 所花费的时间。 |
| `OutputBuildColumnTime` | 输出构建侧列所花费的时间。 |
| `OutputProbeColumnTime` | 输出探测侧列所花费的时间。 |
| `HashTableMemoryUsage` | 哈希表的内存使用。 |
| `RuntimeFilterBuildTime` | 构建运行时过滤器所花费的时间。 |
| `RuntimeFilterNum` | 运行时过滤器的数量。 |

### Window Function Operator

| 指标 | 描述 |
|--------|-------------|
| `ProcessMode` | 执行模式，包括两个部分：第一部分包括 Materializing 和 Streaming；第二部分包括 Cumulative、RemovableCumulative、ByDefinition。 |
| `ComputeTime` | 窗口函数计算所花费的时间。 |
| `PartitionKeys` | 分区列。 |
| `AggregateFunctions` | 聚合函数。 |
| `ColumnResizeTime` | 列调整大小所花费的时间。 |
| `PartitionSearchTime` | 搜索分区边界所花费的时间。 |
| `PeerGroupSearchTime` | 搜索同级组边界所花费的时间。仅当窗口类型为 `RANGE` 时有意义。 |
| `PeakBufferedRows` | 缓冲区中的行数峰值。 |
| `RemoveUnusedRowsCount` | 移除未使用缓冲区的次数。 |
| `RemoveUnusedTotalRows` | 从未使用缓冲区中移除的总行数。 |

### Sort Operator

| 指标 | 描述 |
|--------|-------------|
| `SortKeys` | 排序键。 |
| `SortType` | 查询结果的排序方法：全排序或排序前 N 个结果。 |
| `MaxBufferedBytes` | 缓冲数据的峰值大小。 |
| `MaxBufferedRows` | 缓冲行数的峰值。 |
| `NumSortedRuns` | 排序运行的次数。 |
| `BuildingTime` | 排序期间维护内部数据结构所花费的时间。 |
| `MergingTime` | 排序期间合并排序运行所花费的时间。 |
| `SortingTime` | 排序所花费的时间。 |
| `OutputTime` | 构建输出排序序列所花费的时间。 |

### Merge Operator

| 指标 | 描述 | 级别 |
|--------|-------------|-------|
| `Limit` | 限制。 | 主要 |
| `Offset` | 偏移。 | 主要 |
| `StreamingBatchSize` | 当在流模式下执行合并时，每次合并操作处理的数据大小 | 主要 |
| `LateMaterializationMaxBufferChunkNum` | 启用延迟物化时缓冲区中的最大 chunk 数量。 | 主要 |
| `OverallStageCount` | 所有阶段的总执行次数。 | 主要 |
| `OverallStageTime` | 每个阶段的总执行时间。 | 主要 |
| `1-InitStageCount` | Init 阶段的执行次数。 | 次要 |
| `2-PrepareStageCount` | Prepare 阶段的执行次数。 | 次要 |
| `3-ProcessStageCount` | Process 阶段的执行次数。 | 次要 |
| `4-SplitChunkStageCount` | SplitChunk 阶段的执行次数。 | 次要 |
| `5-FetchChunkStageCount` | FetchChunk 阶段的执行次数。 | 次要 |
| `6-PendingStageCount` | Pending 阶段的执行次数。 | 次要 |
| `7-FinishedStageCount` | Finished 阶段的执行次数。 | 次要 |
| `1-InitStageTime` | Init 阶段的执行时间。 | 次要 |
| `2-PrepareStageTime` | Prepare 阶段的执行时间。 | 次要 |
| `3-ProcessStageTime` | Process 阶段的执行时间。 | 次要 |
| `4-SplitChunkStageTime` | Split 阶段所花费的时间。 | 次要 |
| `5-FetchChunkStageTime` | Fetch 阶段所花费的时间。 | 次要 |
| `6-PendingStageTime` | Pending 阶段所花费的时间。 | 次要 |
| `7-FinishedStageTime` | Finished 阶段所花费的时间。 | 次要 |
| `LateMaterializationGenerateOrdinalTime` | 延迟物化期间生成序数列所花费的时间。 | 第三级 |
| `SortedRunProviderTime` | 在 Process 阶段从提供者检索数据所花费的时间。 | 第三级 |

### TableFunction Operator

| 指标 | 描述 |
|--------|-------------|
| `TableFunctionExecTime` | 表函数的计算时间。 |
| `TableFunctionExecCount` | 表函数的执行次数。 |

### Project Operator

Project Operator 负责执行 `SELECT <expr>`。如果查询中有一些耗时的表达式，此 operator 可能会花费大量时间。

| 指标 | 描述 |
|--------|-------------|
| `ExprComputeTime` | 表达式的计算时间。 |
| `CommonSubExprComputeTime` | 公共子表达式的计算时间。 |

### AI Project Operator

AI Project 用于异步调用模型，其 Source Operator 在 `UniqueMetrics` 下提供以下固定计数器。每个 Driver 只上报自己已结束的任务；刷新 Profile 时替换累计值，不会再次累加。

| 指标 | 单位 | 说明 |
|------|------|------|
| `AITaskCount` | 任务 | Dispatcher 已结束的任务数，包括成功、行级失败和取消。不包含 SQL NULL 行或提交任务前的拒绝。 |
| `AIRequestCount` | 请求 | 这些任务中 HTTP 客户端已接受的提交数，包括重试；不包含被拒绝的提交。 |
| `AIRetryCount` | 请求 | HTTP 客户端已接受的重试提交数。 |
| `AITimeoutCount` | 事件 | Dispatcher 针对已接受请求记录的超时事件数。 |
| `AIErrorCount` | 任务 | 以脱敏行级错误结束的任务数，不包含生命周期取消。 |
| `AIHttpTime` | 时间 | 已接受 HTTP 请求从提交到传输回调的累计耗时，不包含重试退避、响应解析和完成队列等待。 |
| `AIPromptTokens` | Token | 模型服务有效返回的输入 Token 数之和。 |
| `AICompletionTokens` | Token | 模型服务有效返回的输出 Token 数之和。 |
| `AITotalTokens` | Token | 模型服务有效返回的总 Token 数之和，不根据输入和输出 Token 推算。 |
| `AIPromptUsageCount` | 响应 | 已解析响应中有效报告输入 Token 数的响应数，包括显式报告零。 |
| `AICompletionUsageCount` | 响应 | 已解析响应中有效报告输出 Token 数的响应数，包括显式报告零。 |
| `AITotalUsageCount` | 响应 | 已解析响应中有效报告总 Token 数的响应数，包括显式报告零。 |

所有计数器（包括 `AIHttpTime`）在 Driver 间按求和聚合。由于请求可以并发，累计 HTTP 耗时可能大于查询实际耗时。任务结束时才发布统计摘要，尚未结束的任务暂不计入。

AI 计数器显式使用 Profile 饱和求和策略，累计值达到有符号 64 位整数上限后保持该上限，避免溢出。这要求参与 Profile 合并的 BE 和 FE 都支持该可选策略。滚动升级期间，旧节点会忽略该策略，保留原有合并行为。其他计数器的聚合策略不变。

当某个 Token 计数器和对应 UsageCount 都为零时，表示**未报告**，不是没有消耗。UsageCount 大于零也不表示覆盖全部响应：缺失、非法或未解析的用量按字段独立排除。这些数据是已观测的执行统计，不是 Token 预估或恰好一次计费账本。Query Statistics 和 Audit 沿用已有传输及失败语义，不依赖是否开启 Profile。计数器不包含提示词、响应正文、凭证或模型标识。

### LocalExchange Operator

| 指标 | 描述 |
|--------|-------------|
| Type | Local Exchange 的类型，包括：`Passthrough`、`Partition` 和 `Broadcast`。 |
| `ShuffleNum` | Shuffle 的次数。此指标仅在 `Type` 为 `Partition` 时有效。 |
| `LocalExchangePeakMemoryUsage` | 内存使用峰值。 |
| `LocalExchangePeakBufferSize` | 缓冲区的大小峰值。 |
| `LocalExchangePeakBufferMemoryUsage` | 缓冲区的内存使用峰值。 |
| `LocalExchangePeakBufferChunkNum` | 缓冲区中的 chunk 数量峰值。 |
| `LocalExchangePeakBufferRowNum` | 缓冲区中的行数峰值。 |
| `LocalExchangePeakBufferBytes` | 缓冲区中的数据大小峰值。 |
| `LocalExchangePeakBufferChunkSize` | 缓冲区中的 chunk 大小峰值。 |
| `LocalExchangePeakBufferChunkRowNum` | 缓冲区中每个 chunk 的行数峰值。 |
| `LocalExchangePeakBufferChunkBytes` | 缓冲区中每个 chunk 的数据大小峰值。 |
| `FileShuffleAssignedKeys` | 该算子分配给 Sink 线程的数据文件（或文件分段）的数量。仅适用于将一个分区分散到多个 Sink 线程写入的 Iceberg V2 UPDATE 和 MERGE INTO 语句。 |
| `FileShuffleUnassignedRows` | 因已分配的数据文件或分段过多，改为按哈希值分发到 Sink 线程的更新或删除行数。 |

### OlapTableSink Operator

OlapTableSink Operator 负责执行 `INSERT INTO <table>` 操作。

:::tip
- 如果 `OlapTableSink` 的 `PushChunkNum` 指标的最大值和最小值之间差异过大，表明上游 operator 中的数据倾斜，可能导致导入性能瓶颈。
- `RpcClientSideTime` 等于 `RpcServerSideTime` 加上网络传输时间和 RPC 框架处理时间。如果 `RpcClientSideTime` 和 `RpcServerSideTime` 之间有显著差异，考虑启用压缩以减少传输时间。
:::

| 指标 | 描述 |
|--------|-------------|
| `IndexNum` | 为目标表创建的同步物化视图的数量。 |
| `ReplicatedStorage` | 是否启用了单领导者复制。 |
| `TxnID` | 导入事务的 ID。 |
| `RowsRead` | 从上游 operator 读取的行数。 |
| `RowsFiltered` | 由于数据质量不足而被过滤掉的行数。 |
| `RowsReturned` | 写入目标表的行数。 |
| `RpcClientSideTime` | 客户端记录的导入的总 RPC 时间消耗。 |
| `RpcServerSideTime` | 服务器端记录的导入的总 RPC 时间消耗。 |
| `PrepareDataTime` | 数据准备阶段的总时间消耗，包括数据格式转换和数据质量检查。 |
| `SendDataTime` | 发送数据的本地时间消耗，包括序列化和压缩数据的时间，以及将任务提交到发送者队列的时间。 |
| `RawInputBytes` | 参与序列化的 chunk 在内存中的字节数。 |
| `SerializedBytes` | 序列化后、压缩前的 chunk 字节数。`load_transmission_compression_type` 默认为 `NO_COMPRESSION`，此时该值也就是实际发送到网络上的字节数。 |
| `CompressedInputBytes` | 实际送入压缩器的序列化数据（压缩前）的大小。未开启压缩、或输入超过 RPC 压缩大小上限而跳过的 chunk 不计入其中。 |
| `CompressedBytes` | 压缩数据的大小。仅统计实际被压缩的 chunk，因此在默认的 `NO_COMPRESSION` 下该指标与 `CompressedInputBytes` 均为 `0`。`CompressedInputBytes / CompressedBytes` 即为压缩率，`SerializedBytes - CompressedInputBytes` 即为未被压缩的数据大小。 |

### 落盘指标

查询内存超限时，支持落盘的 operator 会把中间结果写到本地磁盘或远端存储。这些 operator 在各自的
profile 中都会输出同一组计数器 `SpillStatistics`，包括聚合与去重 operator、Hash Join 与 Nested Loop
Join 的 build/probe operator，以及排序 operator。

哪些计数器有值，取决于 operator 使用的是哪一种写入器：

- **排序写入器**：用于 blocking 聚合与 blocking `DISTINCT` operator（按 `GROUP BY` 表达式排序），
  以及排序 operator（按 `ORDER BY` 表达式排序）。memtable 排好序后作为一个有序 block group 写出，
  攒够若干个之后再归并成一个。只有它有 compaction 阶段。`SortChunkTime`、`MaterializeChunkTime`
  只在这里非零；`CompactTime`、`CompactMergeTime`、`CompactCount`、`CompactBlockCount`、
  `CompactBytesRead`、`CompactBytesWritten` 也是如此，而且还要开启 block compaction——目前是
  blocking 聚合 operator 和排序 operator。
- **分区写入器**：用于 Hash Join 的 build/probe operator，以及 partition-wise 聚合与
  `DISTINCT` operator。数据按哈希分区，各分区独立写出，没有 compaction 阶段。分区涨过 memtable
  上限时改为一分为二，这部分开销计入 `SplitPartitionTime` 而不是 `FlushTime`。`ShuffleTime`、
  `SplitPartitionTime`、`PartitionWriterPeakMemoryBytes` 以及 `SkewMemTable*` 系列只在这里非零。
- **无序写入器**：用于 Nested Loop Join 的 build/probe operator。memtable 原样写出，不排序、
  不分区、也没有 compaction。

`FlushMemTableTime` 统计的是第一次写出，由排序写入器和无序写入器上报；分区写入器没有这个阶段，
该计数器恒为 0。

#### 计数器层级

```text
SpillStatistics
├── AppendDataTime
├── RowsSpilled
├── FlushTime
│   ├── FlushMemTableTime
│   └── CompactTime
│       └── CompactMergeTime
├── WriteIOTime
│   ├── LocalWriteIOTime
│   └── RemoteWriteIOTime
├── RowsRestored
├── RestoreTime
├── ReadIOTime
│   ├── LocalReadIOTime
│   └── RemoteReadIOTime
├── BytesFlush
│   ├── BytesFlushToLocalDisk
│   └── BytesFlushToRemoteStorage
├── BytesRestore
│   ├── BytesRestoreFromLocalDisk
│   └── BytesRestoreFromRemoteStorage
├── SerializeTime
├── DeserializeTime
├── MemTablePeakMemoryBytes
├── InputStreamPeakMemoryBytes
├── SortChunkTime
├── MaterializeChunkTime
├── ShuffleTime
├── SplitPartitionTime
├── PartitionWriterPeakMemoryBytes
├── RowsRestoreFromMemTable
├── BytesRestoreFromMemTable
├── BlockCount
│   ├── LocalBlockCount
│   └── RemoteBlockCount
├── ReadIOCount
│   ├── LocalReadIOCount
│   └── RemoteReadIOCount
├── CompactCount
├── CompactBlockCount
├── CompactBytesRead
├── CompactBytesWritten
├── FlushIOTaskCount
├── PeakFlushIOTaskCount
├── RestoreIOTaskCount
├── PeakRestoreIOTaskCount
├── MemTableFinalizeTime
├── FlushIOTaskYieldCount
├── RestoreIOTaskYieldCount
└── SkewMemTableCount / SkewMemTableSkewRatio / SkewMemTableMergeTime /
    SkewMemTableInputRows / SkewMemTableOutputRows /
    SkewMemTableInputBytes / SkewMemTableOutputBytes
```

层级中的父子关系只有在描述里写明时才表示“包含”。有些计数器在树上是兄弟节点，时间上却是重叠的，
因为同一段工作被记到了多个计数器上，详见[计数器之间的重叠](#计数器之间的重叠)。

:::note
对查询落盘来说，`WriteIOTime`、`ReadIOTime`、`BytesFlush`、`BytesRestore`、`BlockCount`、
`ReadIOCount` 只是分组节点：数值总是记在与 block 所在位置对应的 `Local...` 或 `Remote...` 子项上，
父节点始终为 `0`。看总量请看子项。
:::

#### 接收数据

这几个计数器记在 operator 自己的线程上，属于 operator 耗时的一部分。

| 指标 | 描述 | 写入器 |
|--------|-------------|------|
| `AppendDataTime` | 接收一个 chunk 的耗时：把它追加进内存中的 memtable；分区路径下还包括把行分发到各分区。 | 通用 |
| `RowsSpilled` | 写入 spiller 的行数。 | 通用 |
| `ShuffleTime` | 计算每行所属分区并把行拷贝到对应分区 memtable 的耗时，包含在 `AppendDataTime` 内。 | 分区 |
| `SortChunkTime` | memtable 写满后按排序键排序的耗时。在触发刷写时、提交刷写任务之前计入。 | 排序 |
| `MaterializeChunkTime` | 按排序得到的 permutation 重建有序 chunk 的耗时，与 `SortChunkTime` 一并计入。 | 排序 |
| `MemTablePeakMemoryBytes` | memtable 占用内存的峰值。 | 通用 |
| `PartitionWriterPeakMemoryBytes` | 分区写入器在所有分区上占用内存的峰值。 | 分区 |
| `SkewMemTableCount` | 因单个 group-by 值占比过高而被合并的 memtable 个数。需要 operator 提供倾斜合并器。 | 分区 |
| `SkewMemTableSkewRatio` | 该合并消除掉的 memtable 字节占比，取观测到的最低值。 | 分区 |
| `SkewMemTableMergeTime` | 合并倾斜 memtable 的耗时。 | 分区 |
| `SkewMemTableInputRows` / `SkewMemTableOutputRows` | 倾斜合并前后的行数。 | 分区 |
| `SkewMemTableInputBytes` / `SkewMemTableOutputBytes` | 倾斜合并前后的 memtable 字节数。 | 分区 |

#### 写出数据

这几个计数器记在落盘 I/O 线程上。它们是异步执行的，不直接计入 operator 耗时；只有当 operator 等不到
空闲 memtable 时，才会拖慢查询。

| 指标 | 描述 | 写入器 |
|--------|-------------|------|
| `FlushTime` | 刷写任务的总耗时。排序写入器下等于 `FlushMemTableTime` 加 `CompactTime`；无序写入器下就是 `FlushMemTableTime`；分区写入器下是逐个写出写满的分区，没有子阶段。 | 通用 |
| `FlushMemTableTime` | 把一个 memtable 作为新的 block group 写出的耗时。 | 排序、无序 |
| `CompactTime` | 把多个有序 block group 归并成一个的耗时。未开启 block compaction，或 block group 数量始终没到归并阈值时为 0。 | 排序 |
| `CompactMergeTime` | 归并本身的耗时：比较排序键、组装归并后的 chunk。 | 排序 |
| `MemTableFinalizeTime` | memtable 自身序列化循环的耗时。排序写入器和无序写入器下位于 `FlushMemTableTime` 内，分区写入器下直接位于 `FlushTime` 内。 | 通用 |
| `SerializeTime` | 写出前序列化 chunk 的耗时。 | 通用 |
| `WriteIOTime` | 向 block 追加数据并刷写的耗时。看 `LocalWriteIOTime` 与 `RemoteWriteIOTime` 子项。 | 通用 |
| `BytesFlush` | 写出的字节数。看 `BytesFlushToLocalDisk` 与 `BytesFlushToRemoteStorage` 子项。 | 通用 |
| `BlockCount` | 申请的 block 个数。看 `LocalBlockCount` 与 `RemoteBlockCount` 子项。 | 通用 |
| `FlushIOTaskCount` | 提交的刷写 I/O 任务数。 | 通用 |
| `PeakFlushIOTaskCount` | 同时在执行的刷写任务数的峰值。 | 通用 |
| `FlushIOTaskYieldCount` | 刷写任务用完时间片被重新提交、留待后续继续执行的次数。 | 通用 |
| `SplitPartitionTime` | 拆分超出 memtable 上限的分区的耗时，包括把该分区读回来、再把两半写出去。不计入 `FlushTime`。 | 分区 |

#### Compaction

| 指标 | 描述 | 写入器 |
|--------|-------------|------|
| `CompactCount` | compaction 的轮数。 | 排序 |
| `CompactBlockCount` | 这些轮次一共吃进去多少个 **block group**。名字容易误解：它数的是 block group，不是 block。 | 排序 |
| `CompactBytesRead` | compaction 读回的字节数，是 `BytesRestore` 的子集。 | 排序 |
| `CompactBytesWritten` | compaction 重写出去的字节数，是 `BytesFlush` 的子集。 | 排序 |

#### 读回数据

| 指标 | 描述 | 写入器 |
|--------|-------------|------|
| `RestoreTime` | 从预取缓冲里取出下一个 chunk 并发起下一次预取的耗时，记在 operator 自己的线程上。 | 通用 |
| `RowsRestored` | 返还给 operator 的行数。 | 通用 |
| `DeserializeTime` | 反序列化从 block 读回的 chunk 的耗时。 | 通用 |
| `ReadIOTime` | 读取 block 的耗时。看 `LocalReadIOTime` 与 `RemoteReadIOTime` 子项。 | 通用 |
| `ReadIOCount` | 读操作次数。看 `LocalReadIOCount` 与 `RemoteReadIOCount` 子项。 | 通用 |
| `BytesRestore` | 读回的字节数。看 `BytesRestoreFromLocalDisk` 与 `BytesRestoreFromRemoteStorage` 子项。 | 通用 |
| `InputStreamPeakMemoryBytes` | 已预取但尚未被消费的 chunk 占用内存的峰值。 | 通用 |
| `RestoreIOTaskCount` | 提交的读回 I/O 任务数。 | 通用 |
| `PeakRestoreIOTaskCount` | 同时在执行的读回任务数的峰值。 | 通用 |
| `RestoreIOTaskYieldCount` | 读回任务用完时间片被重新提交、留待后续继续执行的次数。 | 通用 |
| `RowsRestoreFromMemTable` / `BytesRestoreFromMemTable` | 预留给“直接从常驻内存的分区取数”这种情况。当前实现并不更新它们，因此恒为 `0`。 | 分区 |

#### 计数器之间的重叠

有几组计数器统计的是同一段工作，直接相加会重复计算：

- `MemTableFinalizeTime` 已经包含它写出这个 memtable 时的 `SerializeTime` 和写 I/O。它是一个阶段
  边界，不是额外开销。
- `SerializeTime`、`WriteIOTime`、`BytesFlush` 同时统计首次写出和 compaction 重写两部分。
  `CompactBytesWritten` 就是 `BytesFlush` 中属于 compaction 的那一份。
- `DeserializeTime`、`ReadIOTime`、`ReadIOCount`、`BytesRestore` 由读回和 compaction 共用——
  compaction 读自己的输入走的也是这条路径。`CompactBytesRead` 是 `BytesRestore` 中属于 compaction
  的那一份，减掉它才是读回本身读了多少。
- `CompactMergeTime` 与 `DeserializeTime`、`ReadIOTime` **不**重叠。归并只从预取好的输入缓冲里取
  chunk，填充这个缓冲的读 I/O 和反序列化是单独计时的。

#### 怎么读这组计数器

1. **先看 `FlushTime`。** 落盘成为查询瓶颈时，`FlushTime` 通常是这组里最大的值，上游 operator 的
   等待时间也会与它接近。

2. **把 `FlushTime` 拆成两个阶段**（仅排序写入器）：
   `FlushTime` = `FlushMemTableTime` + `CompactTime`。

   - `FlushMemTableTime` 占大头：开销在第一次把数据写出去。比较 `SerializeTime` 与
     `LocalWriteIOTime`、`RemoteWriteIOTime`，判断是序列化吃 CPU 还是设备慢，再看 `BytesFlush`
     确认数据量。表很宽、或者列大部分为 NULL 时，序列化通常是更大的那一项。
   - `CompactTime` 占大头：查询不断产生有序 block group，反复触达归并阈值，同一批数据被反复重写。
     `CompactCount` 是轮数，`CompactBlockCount` 是这些轮次吃进去的 block group 个数；把
     `CompactBytesRead`、`CompactBytesWritten` 与 `BytesRestore`、`BytesFlush` 相比，就是
     compaction 带来的写放大——两者接近时，说明大部分 I/O 都花在重写而不是推进查询上。

3. **再看 `CompactTime` 里的 `CompactMergeTime`。** 它是归并本身，占比说明 compaction 卡在哪：

   - 占比高说明归并是 CPU 瓶颈。排序列多、chunk 宽、一次归并的路数多，都会推高键比较和 chunk 组装
     的开销。
   - 占比低说明归并在等输入或等输出。`CompactTime` 剩下的部分要么在读侧（`ReadIOTime`、
     `DeserializeTime`），要么在写侧（`SerializeTime`、`WriteIOTime`），看这几个计数器即可区分。

4. **确认并发是否受限。** `PeakFlushIOTaskCount` 和 `PeakRestoreIOTaskCount` 反映同时跑过多少个
   I/O 任务；`FlushIOTaskYieldCount` 很高则说明刷写任务反复用完时间片、只能重新提交。

5. **不要把重叠的计数器相加。** 在把这组计数器当作 `FlushTime` 的拆解之前，先看
   [计数器之间的重叠](#计数器之间的重叠)。
