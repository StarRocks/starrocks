---
sidebar_position: 10
displayed_sidebar: docs
description: "BE configuration parameters for logging, server settings, and metadata management."
sidebar_label: "日志、服务器和元数据"
keywords: ['Canshu']
products: [oss, enterprise, cloud, anywhere]
---

import BEConfigMethod from '../../../_assets/commonMarkdown/BE_config_method.mdx'

import PostBEConfig from '../../../_assets/commonMarkdown/BE_dynamic_note.mdx'

import StaticBEConfigNote from '../../../_assets/commonMarkdown/StaticBE_config_note.mdx'

# BE 配置项 - 日志、服务器和元数据

<BEConfigMethod />

## 查看 BE 配置项

您可以通过以下命令查看 BE 配置项：

```SQL
SELECT * FROM information_schema.be_configs [WHERE NAME LIKE "%<name_pattern>%"]
```

## 配置 BE 参数

<PostBEConfig />

<StaticBEConfigNote />

---

当前主题包含以下类型的 BE 配置：
- [日志](#日志)
- [服务器](#服务器)
- [元数据和集群管理](#元数据和集群管理)

## 日志

### diagnose_stack_trace_interval_ms

- 默认值：1800000
- 类型：Int
- 单位：Milliseconds
- 是否动态：是
- 描述：DiagnoseDaemon 处理 `STACK_TRACE` 请求时，两次堆栈诊断的最小时间间隔。若距离上次采集不足该间隔则跳过，以减少频繁堆栈抓取的 CPU 和日志开销；排查瞬时问题可适当调小。
- 引入版本：v3.5.0

### lake_compact_slow_log_ms

- 默认值：5000
- 类型：Int
- 单位：Milliseconds
- 是否动态：是
- 描述：输出 Lake Compaction 详细 Profile 慢日志的耗时阈值。普通 Compaction Attempt 或并行 Compaction Subtask 完成后，仅当本次 Attempt 或 Subtask 的耗时大于等于该值时，StarRocks 才会输出一条包含任务标识、状态和完整 JSON Profile 的 INFO 日志。设置为 `0` 表示记录每个已完成的 Attempt 或 Subtask；调大该值可减少 INFO 日志量。
- 引入版本：v4.2.0

### load_rpc_slow_log_frequency_threshold_seconds

- 默认值：60
- 类型：Int
- 单位：Seconds
- 是否动态：是
- 描述：控制导入类 RPC 超时慢日志的打印频率。超过超时的导入 RPC 会按该间隔输出慢日志（包含 load channel 运行时 profile）；设为 0 则几乎每次超时都会记录。
- 引入版本：v3.4.3, v3.5.0

### log_buffer_level

- 默认值：空字符串
- 类型：String
- 单位：-
- 是否动态：否
- 描述：日志落盘的策略。默认值表示日志缓存在内存中。有效值为 `-1` 和 `0`。`-1` 表示日志不在内存中缓存。
- 引入版本：-

### pprof_profile_dir

- 默认值：`${STARROCKS_HOME}/log`
- 类型：string
- 单位：-
- 是否动态：否
- 描述：StarRocks 写入 pprof 工件（jemalloc 堆快照和 gperftools CPU 配置文件）的目录路径。代码会在此目录下构造文件名（例如 `heap_profile.<pid>.<rand>` 和 `starrocks_profile.<pid>.<rand>`），并且 /pprof/ 下的 HTTP 处理器会提供这些配置文件。在启动时，如果 `pprof_profile_dir` 非空，StarRocks 会尝试创建该目录。请确保该路径存在或对 BE 进程可写，并且有足够的磁盘空间；性能分析可能产生较大的文件，并在运行时影响性能。
- 引入版本：v3.2.0

### sys_log_dir

- 默认值：`${STARROCKS_HOME}/log`
- 类型：String
- 单位：-
- 是否动态：否
- 描述：存放日志的地方，包括 INFO、WARNING、ERROR、FATAL 日志。
- 引入版本：-

### sys_log_level

- 默认值：INFO
- 类型：String
- 单位：-
- 是否动态：是（自 v3.3.0、v3.2.7 及 v3.1.12 起）
- 描述：日志级别。有效值：INFO、WARNING、ERROR、FATAL。启动时，若配置文件中的取值不是上述取值之一，BE 会在日志中报告该值并改用 INFO，因此无效取值不会导致日志功能不可用。运行时设置无效取值则会被拒绝并返回错误，当前生效的级别保持不变。自 v3.3.0、v3.2.7 及 v3.1.12 起，该参数变为动态参数。但仅在 v3.1.12 至 v3.1.13、v3.2.7 至 v3.2.8、v3.3.0，以及自 v4.0.16 和 v4.1.6 起的版本中，运行时修改该参数才会改变当前生效的日志级别。在其他版本中，该参数可以在运行时修改，但当前生效的日志级别不会改变。
- 引入版本：-

### sys_log_roll_mode

- 默认值：SIZE-MB-1024
- 类型：String
- 单位：-
- 是否动态：否
- 描述：系统日志分卷的模式。有效值包括 `TIME-DAY`、`TIME-HOUR` 和 `SIZE-MB-` 大小。默认值表示日志被分割成大小为 1GB 的日志卷。若配置值无法解析，BE 会在日志中报告该值并改用默认值。
- 引入版本：-

### sys_log_roll_num

- 默认值：10
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：日志卷保留的数目。
- 引入版本：-

### sys_log_timezone

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：是否在日志前缀中显示时区信息。`true` 表示显示时区信息，`false` 表示不显示。
- 引入版本：-

### sys_log_verbose_level

- 默认值：10
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：日志显示的级别，用于控制代码中 VLOG 开头的日志输出。
- 引入版本：-

### sys_log_verbose_modules

- 默认值：
- 类型：Strings
- 单位：-
- 是否动态：否
- 描述：设置需要输出 VLOG 日志的文件名（去掉文件扩展名）或文件名通配符。可以指定多个文件名，用逗号分隔。例如，如果将此配置项设置为 `storage_engine,tablet_manager`，StarRocks 将打印 storage_engine.cpp、tablet_manager.cpp 文件的 VLOG 日志。您也可以使用通配符，如设置为 `*` 表示打印所有文件的 VLOG 日志。VLOG 日志打印级别通过 `sys_log_verbose_level` 参数控制。
- 引入版本：-

## 服务器

### abort_on_large_memory_allocation

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：是
- 描述：当单次分配超过 `g_large_memory_alloc_failure_threshold` 时的处理策略。设为 `true` 会直接 `std::abort()`（硬退出）；设为 `false` 则阻塞并让分配返回失败（nullptr/ENOMEM）。仅对未走 TRY_CATCH_BAD_ALLOC 的分配生效，生产环境通常保持关闭，排查异常超大分配时可暂时开启。
- 引入版本：v3.4.3, v3.5.0, v4.0.0

### arrow_flight_port

- 默认值：-1
- 类型：Int
- 单位：Port
- 是否动态：否
- 描述：TCP 端口，用于 BE 的 Arrow Flight SQL 服务器。将其设置为 `-1` 以禁用 Arrow Flight 服务。在非 macOS 构建中，BE 在启动期间会调用通过该端口启动 Arrow Flight SQL Server；如果端口不可用，服务器启动会失败并且 BE 进程退出。配置的端口会在心跳负载中上报给 FE。
- 引入版本：v3.4.0, v3.5.0

### be_exit_after_disk_write_hang_second

- 默认值：60
- 类型：Int
- 单位：秒
- 是否动态：否
- 描述：磁盘挂起后触发 BE 进程退出的等待时间。
- 引入版本：-

### be_http_num_workers

- 默认值：48
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：HTTP Server 线程数。
- 引入版本：-

### be_http_port

- 默认值：8040
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：BE HTTP Server 端口。
- 引入版本：-

### enable_http_auth

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：否
- 引入版本：v4.1.3
- 描述：是否对大部分外部 BE HTTP 接口启用 Basic Auth。凭证通过 Thrift `checkAuth` RPC 转发到 FE Leader 校验，用户/密码以 FE 端的认证体系（含 LDAP / security integration）为准。以下接口始终豁免：
  - Token 鉴权的内部传输（FE/BE 用于 tablet clone 和 load 错误文件拉取）：`/api/_tablet/_download`、`/api/_download_load`。这些接口仍由各自的 token 检查保护；开启 `enable_http_auth=true` **不**能弥补 `enable_token_check=false` 带来的安全损失。
  - Stream Load 及 transaction 接口，由 handler 内基于 load label + 表级授权识别身份：`/api/{db}/{table}/_stream_load`、`/api/transaction/{txn_op}`、`/api/transaction/load`。

  特权接口还要求会话中**当前激活**了 SYSTEM 级 RBAC 权限（`OPERATE` 或 `NODE`）——若已 GRANT 但未设为默认角色，需 `SET DEFAULT ROLE <roles> TO <user>;` 或将 `activate_all_roles_on_login` 设为 `true`。LDAP / security integration 的组 → 角色映射会自动激活。

### enable_stop_be_action

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：否
- 引入版本：v4.2.0
- 描述：是否启用 BE `/api/_stop_be` HTTP 接口（用于关闭 BE 进程）。设置为 `false` 时，对该接口的请求将返回 HTTP 403，且不会退出 BE 进程。该参数需重启 BE 才能生效。

### be_port

- 默认值：9060
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：BE 上 Thrift Server 的端口，用于接收来自 FE 的请求。
- 引入版本：-

### be_service_threads

- 默认值：64
- 类型：Int
- 单位：Threads
- 是否动态：否
- 描述：BE Thrift 服务用于处理后端 RPC/执行请求的工作线程数。该值在创建 BackendService 时传递给 ThriftServer，用于控制可用的并发请求处理器数量；当所有工作线程都忙碌时，请求会排队。根据预期的并发 RPC 负载和可用的 CPU/内存调整：增大该值可以提高并发度，但也会增加每线程内存和上下文切换开销；减小则限制并行处理能力，可能增加请求延迟。
- 引入版本：v3.2.0

### brpc_connection_type

- 默认值：`"single"`
- 类型：String
- 单位：-
- 是否动态：否
- 描述：bRPC 渠道的连接模式。`single`（默认）每个渠道复用一条长连接；`pooled` 为每端点维护连接池以提升并发（增加 FD 占用）；`short` 为短连接，每次 RPC 建连以减少持久连接但会提高延迟和建连开销。
- 引入版本：v3.2.5

### brpc_failed_channel_reset_interval_s

- 默认值：10
- 类型：Int
- 单位：Seconds
- 是否动态：是
- 描述：BE 检查缓存的 bRPC stub 并重置连接已失败的 stub 的时间间隔。bRPC 会每隔几秒对已失败的连接进行健康检查，直到该连接被释放。如果目标地址不可达（例如 Kubernetes 中重启后的 BE Pod 的旧 IP 地址），每次检查都会打印 `Fail to wait EPOLLOUT` 日志。重置 stub 会释放已失败的连接，stub 在下一次 RPC 时建立新连接。小于或等于 `0` 的值表示关闭该检查。
- 引入版本：v4.2.0

### brpc_max_body_size

- 默认值：2147483648
- 类型：Int
- 单位：Bytes
- 是否动态：否
- 描述：bRPC 最大的包容量。
- 引入版本：-

### brpc_max_connection_pool_size

- 默认值：100
- 类型：Int
- 单位：-
- 是否动态：是
- 描述：客户端为每个远程服务器端点缓存的空闲连接数。仅在 `brpc_connection_type` 为 `"pooled"` 时生效。该值是空闲连接缓存的容量，而非连接数上限：没有空闲连接可用时总是会新建连接，归还连接时若池中已有该数量的连接则将其关闭。若该值低于对单个对端的在途 RPC 峰值，超出的部分会被反复建立和关闭，效果类似短连接，并消耗临时端口，因此建议不低于该峰值。增大该值会增加文件描述符数量以及空闲连接占用的内存。取值为 `0` 或负数时将禁用连接复用，此时 `"pooled"` 的行为等同于 `"short"`。修改该值立即生效，且仅影响此后归还的连接。
- 引入版本：v4.2.0

### brpc_max_connections_per_server

- 默认值：1
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：客户端为每个远程服务器端点保持的最大持久 bRPC 连接数。对于每个端点，`BrpcStubCache` 会创建一个 `StubPool`，其 `_stubs` 向量会预留为此大小。首次访问时会创建新的 stub，直到达到限制。之后，现有的 stub 将以轮询方式返回。增加此值可以提高每个端点的并发度（降低单通道的争用），代价是更多的文件描述符、内存和通道数。
- 引入版本：v3.2.0

### brpc_num_threads

- 默认值：-1
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：bRPC 的 bthread 线程数量，`-1` 表示和 CPU 核数一样。
- 引入版本：-

### brpc_port

- 默认值：8060
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：bRPC 的端口，可以查看 bRPC 的一些网络统计信息。
- 引入版本：-

### brpc_socket_max_unwritten_bytes

- 默认值：1073741824
- 类型：Int
- 单位：Bytes
- 是否动态：否
- 描述：单个 bRPC 套接字允许的未写出数据上限。达到上限后 `Socket.Write` 会返回 EOVERCROWDED，以限制单连接内存占用；值过小可能导致大消息/慢端发送失败，过大则提高内存占用。
- 引入版本：v3.2.0

### brpc_stub_expire_s

- 默认值：3600
- 类型：Int
- 单位：Seconds
- 是否动态：是
- 描述：BRPC stub 缓存的过期时间，默认 60 minutes。
- 引入版本：-

### brpc_stub_selection_policy

- 默认值：round_robin
- 类型：String
- 单位：-
- 是否动态：是
- 描述：当到某个远程 BE 有多个 bRPC 连接时（参见 `brpc_max_connections_per_server`），Exchange 发送每个 RPC 时选择连接的方式。有效值：
  - `round_robin`：Exchange Channel 的所有 RPC 都通过该 Channel 创建时分配到的连接发送，各 Channel 按轮询方式分配连接。
  - `least_loaded`：每个 RPC 都通过到该远程 BE 的连接中在途 RPC 数和字节数最少的连接发送；当所有连接都繁忙时会新建连接，直至达到 `brpc_max_connections_per_server`。仅当 `brpc_connection_type` 为 `single` 且 `brpc_max_connections_per_server` 大于 1 时生效，否则按 `round_robin` 处理。注意：使用 `least_loaded` 时，Exchange Channel 不固定使用某一个连接，单个 Channel 最多使用的连接数由 `brpc_max_stubs_per_exchange_channel` 限制。如果并发大查询的数量乘以该限制达到 `brpc_max_connections_per_server`，大查询可能占满所有连接，小查询找不到负载较低的连接，反而可能比使用 `round_robin` 时更慢。

  修改后对之后开始的查询生效。
- 引入版本：-

### brpc_max_stubs_per_exchange_channel

- 默认值：2
- 类型：Int
- 单位：-
- 是否动态：是
- 描述：当 `brpc_stub_selection_policy` 为 `least_loaded` 且生效时，单个 Exchange Channel 发送 RPC 最多使用的到某个远程 BE 的 bRPC 连接数。Channel 优先使用自己已用过的空闲连接；只有自己的连接都繁忙时，才再取一个到该远程 BE 的连接；用满该数量后，只在自己的连接中选择负载最低的连接发送。这样大查询的 Exchange 只占用少数几个连接，其余连接留给小查询。`0` 表示不限制：每个 RPC 都通过到该远程 BE 的负载最低的连接发送，大查询的 Exchange 会分散到所有连接上。修改后对之后开始的查询生效。
- 引入版本：-

### compress_rowbatches

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：BE 之间 RPC 通信是否压缩 RowBatch。`true` 表示压缩（减少带宽、增加 CPU），`false` 表示不压缩。
- 引入版本：-

### consistency_max_memory_limit_percent

- 默认值：20
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：一致性相关任务的内存百分比上限。启动时会取 `consistency_max_memory_limit`（字节）与 `process_mem_limit * percent / 100` 的较小值作为最终上限；`process_mem_limit` 为 -1 时视为不限制。非法取值(`<`0 或 `>`100)按 100 处理。
- 引入版本：v3.2.0

### consistency_max_memory_limit

- 默认值：1099511627776
- 类型：Int
- 单位：Bytes
- 是否动态：否
- 描述：一致性相关任务的内存字节上限。最终上限取该值与 `process_mem_limit * consistency_max_memory_limit_percent / 100` 的最小值；`process_mem_limit` 为 -1 时视为不限制。
- 引入版本：v3.2.0

### disable_mem_pools

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：是否禁用 MemPool 的 chunk 复用。禁用后每次分配使用独立 chunk，降低长时间保留的池化内存但增加分配次数和 chunk 数量。一般保持默认 false，仅在诊断或低内存场景下考虑开启。
- 引入版本：v3.2.0

### compress_rowbatches

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：BE 之间 RPC 通信是否压缩 RowBatch，用于查询层之间的数据传输。`true` 表示压缩，`false` 表示不压缩。
- 引入版本：-

### consistency_max_memory_limit_percent

- 默认值：20
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：用于计算一致性相关任务内存预算的百分比上限。在 BE 启动期间，最终的一致性限制计算为从 `consistency_max_memory_limit`（字节）解析出的值与（`process_mem_limit * consistency_max_memory_limit_percent / 100`）两者的最小值。如果 `process_mem_limit` 未设置（-1），则一致性内存视为无限。对于 `consistency_max_memory_limit_percent`，小于 0 或大于 100 的值将被视为 100。调整此值会增加或减少为一致性操作保留的内存，从而影响查询和其他服务可用的内存。
- 引入版本：v3.2.0

### delete_worker_count_normal_priority

- 默认值：2
- 类型：Int
- 单位：Threads
- 是否动态：否
- 描述：在 BE agent 上专门用于处理删除（REALTIME_PUSH with DELETE）任务的普通优先级工作线程数量。启动时，此值会与 delete_worker_count_high_priority 相加以确定 DeleteTaskWorkerPool 的大小（参见 agent_server.cpp）。线程池会将前 delete_worker_count_high_priority 个线程分配为 HIGH 优先级，其余为 NORMAL；普通优先级线程处理标准删除任务并有助于整体删除吞吐量。增加此值可提高并发删除能力（会增加 CPU/IO 使用）；减少则可降低资源争用。
- 引入版本：v3.2.0

### disable_mem_pools

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：是否禁用 MemPool。将此项设置为 `true` 时，会禁用 MemPool 的 chunk 池化机制，使每次分配得到其自身大小的 chunk，而不是重用或扩展池化的 chunk。禁用池化会减少长期保留的缓冲区内存，但代价是更频繁的分配、更多的 chunk 数量以及跳过完整性检查（因大量 chunk 而避免）。保持 `disable_mem_pools` 为 `false`（默认）可以受益于分配重用和更少的系统调用。仅在必须避免大规模池化内存保留（例如内存受限的环境或诊断运行）时，将其设为 `true`。
- 引入版本：v3.2.0

### enable_https

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：当此项设置为 `true` 时，BE 的 bRPC 服务配置为使用 TLS，并使用 `ssl_certificate_path` 和 `ssl_private_key_path` 指定的证书和私钥。这样会为传入的 bRPC 连接启用 HTTPS/TLS。客户端必须使用 TLS 连接。请确保证书和密钥文件存在、且 BE 进程可访问，并符合 bRPC/SSL 的要求。
- 引入版本：v4.0.0

### enable_jemalloc_memory_tracker

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：该项设置为 `true` 时，BE 会启动一个后台线程（`jemalloc_tracker_daemon`），该线程以每秒一次的频率轮询 Jemalloc 统计信息，并将 Jemalloc 的 "stats.metadata" 值更新到 RuntimeEnv 的 Jemalloc 元数据 MemTracker 中。这可确保 Jemalloc 元数据的消耗被计入 StarRocks 进程的内存统计，防止低报 Jemalloc 内部使用的内存。该 Tracker 仅在非 macOS 构建上编译/启动（#ifndef __APPLE__），并以名为 "jemalloc_tracker_daemon" 的守护线程运行。仅在未使用 Jemalloc 或者 Jemalloc 跟踪被有意以不同方式管理时才禁用，否则请保持启用以维护准确的内存计量和分配保护。
- 引入版本：v3.2.12

### enable_jvm_memory_tracker

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：是
- 描述：是否将 JVM 使用的内存计入 BE 的内存上限（`mem_limit`）。JVM 的堆内存和非堆内存（例如 Metaspace 和代码缓存）由 JVM 自行映射，不经过 BE 的内存分配器，因此默认不会被计入。该参数为 `true` 时，BE 在每次采集 JVM 指标时（当 `enable_metric_calculator` 为 `true` 时每 15 秒一次），将 `process` Tracker 下的 `jvm` 内存 Tracker 设置为 JVM 已提交的堆内存与非堆内存之和。`jvm` Tracker 会显示在 `/mem_tracker` 页面上。将该参数改为 `false` 后，下一次采集会将 `jvm` Tracker 重置为 0。该参数仅在 `enable_jvm_metrics` 为 `true` 时生效。在 BE 进程中创建 JVM 之前，`jvm` Tracker 的值为 0。
- 引入版本：-

### enable_jvm_metrics

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：是否在 BE 上采集 JVM 内存指标。指标包括堆内存和非堆内存的 `jvm_heap_size_bytes`、`jvm_non_heap_size_bytes`，以及各内存池的 `jvm_young_size_bytes`、`jvm_survivor_size_bytes`、`jvm_old_size_bytes` 和 `jvm_perm_size_bytes`（Metaspace）。每个指标的 `type` 标签取值为 `used`、`committed`、`max`、`peak_used` 或 `peak_max`。开启该参数不会启动 JVM。只有当 HDFS 访问、基于 JNI 的读取器、Java UDF 等使用 Java 的功能在 BE 进程中创建了 JVM 之后，BE 才开始采集这些指标，在此之前指标值为 0。当 `enable_metric_calculator` 为 `true` 时，指标每 15 秒刷新一次。当 `enable_jvm_memory_tracker` 为 `true` 时，每次刷新还会将 JVM 的内存计入 BE 的内存上限，详见 `enable_jvm_memory_tracker`。如果未设置 `JAVA_HOME`，则不会注册这些指标。`max` 或 `peak_max` 为 -1 表示该内存池没有定义上限。在默认的 G1 垃圾回收器下，`jvm_young_size_bytes` 和 `jvm_survivor_size_bytes`（Eden 区和 Survivor 区）属于这种情况；未设置 `MaxMetaspaceSize` 时，`jvm_perm_size_bytes`（Metaspace）也是如此。内存池指标仅在使用 Serial、Parallel 和 G1 垃圾回收器时有值。系统级指标由 `enable_system_metrics` 控制。
- 引入版本：v4.0.0

### get_pindex_worker_count

- 默认值：0
- 类型：Int
- 单位：-
- 是否动态：是
- 描述：为 UpdateManager 中的 "get_pindex" 线程池设置工作线程数，该线程池用于加载/获取持久化索引数据（在为主键表应用 rowset 时使用）。如果设置为大于 0 则系统应用该值；如果设置为 0 则运行时回调使用 CPU 核心数。在初始化时，改线程池的最大线程数计算为 `max(get_pindex_worker_count, max_apply_thread_cnt * 2)`，其中 `max_apply_thread_cnt` 是 apply-thread 池的最大值。增大此值可提高 pindex 加载的并行度；降低则减少并发和内存/CPU 使用。
- 引入版本：v3.2.0

### heartbeat_service_port

- 默认值：9050
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：BE 心跳服务端口，用于接收来自 FE 的心跳。
- 引入版本：-

### heartbeat_service_thread_count

- 默认值：1
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：心跳线程数。
- 引入版本：-

### jemalloc_conf

- 默认值：`percpu_arena:percpu,oversize_threshold:134217728,muzzy_decay_ms:5000,dirty_decay_ms:5000,metadata_thp:auto,background_thread:true,prof:true,prof_active:false`
- 类型：string
- 单位：-
- 是否动态：是（仅部分选项；自 v4.0.16 和 v4.1.6 起。v4.1.3 和 v4.1.4 中为否）
- 描述：BE 以普通模式启动时，由 `bin/start_backend.sh` 导出为 `JEMALLOC_CONF` 环境变量的 jemalloc 运行时选项。如果环境中已经设置了 `JEMALLOC_CONF`，或者 BE 以 `--jemalloc_debug`、`--check_mem_leak` 方式启动（这两种模式会强制使用各自的选项），则该配置项不生效。由于 jemalloc 在 BE 解析配置之前就已经读取了 `JEMALLOC_CONF`，运行时修改该配置项只会重新应用 jemalloc 本身允许在初始化之后修改的选项，即 `dirty_decay_ms`、`muzzy_decay_ms` 和 `prof_active`。新增、删除或修改其他任何选项都会报错并回滚配置值，这些选项只能通过重启 BE 生效。只有 BE 启动时带 `prof:true` 才能修改 `prof_active`。将 `dirty_decay_ms` 或 `muzzy_decay_ms` 设置为 `0` 会同步清理所有未使用的页面，本次修改可能因此耗时较长；设置为 `-1` 表示禁用清理。
- 引入版本：v4.0.16, v4.1.3

### large_memory_alloc_report_threshold

- 默认值：1073741824
- 类型：Int
- 单位：Bytes
- 是否动态：是
- 描述：当单次内存分配请求的字节数超过该值时，BE 会打印一条 WARNING 日志，包含 Query ID、Fragment Instance ID、申请大小以及分配处的堆栈。设置为 `0` 或负数表示关闭该日志。阈值判断位于每次内存分配的路径上，但仅是一次比较，开销可忽略；真正昂贵的是日志本身，它需要抓取并解析堆栈并占用日志锁。因此，如果阈值低到普通分配也会触发，会产生海量日志并拖慢整个进程。仅在排查异常内存上涨时临时调低，排查完成后恢复。该默认值在 BE 配置加载完成后才生效，进程启动更早阶段的分配不会被记录。
- 引入版本：v4.2.0

### local_library_dir

- 默认值：`${UDF_RUNTIME_DIR}`
- 类型：string
- 单位：-
- 是否动态：否
- 描述：BE 上的本地目录，用于存放 UDF（用户自定义函数）库并作为 Python UDF worker 进程的工作目录。StarRocks 会将 UDF 库从 HDFS 复制到此路径，在 `<local_library_dir>/pyworker_<pid>` 创建每个 worker 的 Unix 域套接字，并在 exec 前将 Python worker 进程的工作目录切换到此目录。该目录必须存在、对 BE 进程可写，并且位于支持 Unix 域套接字的文件系统上（即本地文件系统）。由于该配置在运行时不可变，请在启动前设置并确保每个 BE 上具有足够的权限和磁盘空间。
- 引入版本：v3.2.0

### max_transmit_batched_bytes

- 默认值：262144
- 类型：Int
- 单位：Bytes
- 是否动态：否
- 描述：在单个传输请求中可累积的序列化字节数上限，超过该值后会将请求刷新到网络。发送端实现会将序列化的 ChunkPB 负载加入到 PTransmitChunkParams 请求中，并在累计字节数超过 `max_transmit_batched_bytes` 或达到 EOS 时发送该请求。增大此值可降低 RPC 频率并提高吞吐量，但会以更高的每次请求延迟和内存使用为代价；减小此值可降低延迟和内存使用，但会增加 RPC 频率。
- 引入版本：v3.2.0

### mem_limit

- 默认值：90%
- 类型：String
- 单位：-
- 是否动态：否
- 描述：BE 进程内存上限。可设为比例上限（如 "80%"）或物理上限（如 "100G"）。默认值为服务器内存大小的 90%。BE 使用 `mem_limit` 的 90% 作为进程内存 Tracker 的上限，默认即服务器内存大小的 81%。如果您希望在同一台服务器上同时部署 StarRocks 和其他内存密集型服务，则需要配置此参数。
- 引入版本：-

### memory_max_alignment

- 默认值：16
- 类型：Int
- 单位：Bytes
- 是否动态：否
- 描述：内存分配的最大对齐字节数，用于约束分配对齐的上限。
- 引入版本：-

### num_cores

- 默认值：0
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：逻辑 CPU 核心数上限。0 表示使用机器实际核心数；可用于在多租场景下限制 BE 可用核心数。
- 引入版本：-
### memory_urgent_level

- 默认值：85
- 类型：long
- 单位：百分比 (0-100)
- 是否动态：是
- 描述：紧急内存水位，以进程内存限制的百分比表示。当进程内存消耗超过 `(limit * memory_urgent_level / 100)` 时，BE 会触发立即的内存回收，强制缩减 data cache 和存算分离的元数据缓存、驱逐 update cache，并将 persistent/lake 的 MemTable 视为“已满”，以便尽快刷写/压缩。代码校验此设置必须大于 `memory_high_level`，且 `memory_high_level` 必须大于或等于 `1` 且小于或等于 `100`。较低的值会导致更激进、更早的回收（即更频繁的缓存驱逐和刷写）；较高的值会延迟回收，如果接近 100 则有 OOM 风险。请与 `memory_high_level` 及 Data Cache 相关的自动调整设置一起调优。
- 引入版本：v3.2.0

### net_use_ipv6_when_priority_networks_empty

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：用于控制在未指定 `priority_networks` 时是否优先使用 IPv6 地址的布尔值。`true` 表示当托管节点的服务器同时具有 IPv4 和 IPv6 地址且未指定 `priority_networks` 时，允许系统优先使用 IPv6 地址。
- 引入版本：-

### priority_networks

- 默认值：空字符串
- 类型：String
- 单位：-
- 是否动态：否
- 描述：为有多个 IP 地址的服务器声明 IP 选择策略。请注意，最多应该有一个 IP 地址与此列表匹配。此参数的值是一个以分号分隔格式的列表，用 CIDR 表示法，例如 `10.10.10.0/24`。如果没有 IP 地址匹配此列表中的条目，系统将随机选择服务器的一个可用 IP 地址。从 v3.3.0 开始，StarRocks 支持基于 IPv6 的部署。如果服务器同时具有 IPv4 和 IPv6 地址，并且未指定此参数，系统将默认使用 IPv4 地址。您可以通过将 `net_use_ipv6_when_priority_networks_empty` 设置为 `true` 来更改此行为。
- 引入版本：-

### process_force_exit_after_crash_handler_hang_second

- 默认值：0
- 类型：Int
- 单位：秒
- 是否动态：否
- 描述：当致命信号（崩溃）处理函数发生挂起时（例如在生成 core dump 前释放资源时发生 jemalloc 死锁），在该秒数之后强制进程退出，以便编排系统重启该进程。崩溃标记仍会先被设置，因此在该宽限期内 FE 会持续收到 `SHUTDOWN` 心跳；此配置仅限制崩溃进程存活的最长时间。默认禁用（`0`），以便升级后保持原有的崩溃与 core dump 行为不变；如需启用，请根据自身环境设置一个正值并重启节点。该值仅在启动时读取一次，且只有为正值时才会启动看门狗线程；取值小于等于 `0` 时保持该看门狗禁用。
- 引入版本：v4.0.15, v4.1.5

### rpc_compress_ratio_threshold

- 默认值：1.1
- 类型：Double
- 单位：-
- 是否动态：是
- 描述：在决定是否以压缩形式通过网络发送序列化的 row-batches 时使用的阈值（uncompressed_size / compressed_size）。当尝试压缩时（例如在 DataStreamSender、exchange sink、tablet sink 的索引通道、dictionary cache writer 中），StarRocks 会计算 compress_ratio = uncompressed_size / compressed_size；仅当 compress_ratio `>` rpc_compress_ratio_threshold 时才使用压缩后的负载。默认值 1.1 意味着压缩数据必须至少比未压缩小约 9.1% 才会被使用。将该值调低以偏好压缩（以更多 CPU 换取更小的带宽）；将其调高以避免压缩开销，除非压缩能带来更大的尺寸缩减。注意：此项适用于 RPC/shuffle 序列化，仅在启用 row-batch 压缩（compress_rowbatches）时生效。
- 引入版本：v3.2.0

### enable_rpc_compress_overflow_skip

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：是
- 描述：控制序列化的 chunk 大小超过压缩 codec 允许的最大输入大小时的行为。设置为 `true`（默认）时，StarRocks 记录一条警告日志并跳过压缩，以未压缩形式发送数据。设置为 `false` 时，StarRocks 返回 `InternalError` 并中止 RPC。
- 引入版本：v4.2.0

### enable_threadpool_catch_task_exception

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否动态：是
- 描述：ThreadPool 的工作线程是否吞掉任务抛出的异常并继续执行下一个任务。设置为 `false`（默认）时，任务体外层没有 catch 语句，任务抛出的异常找不到处理者，会在抛出点终止 BE 进程。设置为 `true` 时，异常以 ERROR 级别记入日志，进程级指标 [`threadpool_task_exception_total`](../../management/monitoring/metric_details/t-z.md#threadpool_task_exception_total) 加一，工作线程继续执行下一个任务，进程得以存活。注意工作线程存活并不意味着任务是异常安全的：如果任务通过 `DeferOp` 或析构函数发出完成信号，而记录结果的语句被跳过，等待方会把该任务读作成功，因为未赋值的 `Status` 读出来就是 OK。此时故障不会报错，而是产生错误的结果。仅在需要缓解崩溃循环时将该项设置为 `true`，并预期相关故障会变为静默。
- 引入版本：v4.1.6

### ssl_private_key_path

- 默认值：空字符串
- 类型：String
- 单位：-
- 是否动态：否
- 描述：文件系统中用于 BE 的 bRPC 服务作为默认证书私钥的 TLS/SSL 私钥（PEM）文件路径。当 `enable_https` 设置为 `true` 时生效。该文件必须对 BE 进程可访问，并且必须与由 `ssl_certificate_path` 提供的证书匹配。如果未设置此值或文件丢失或不可访问，则不会配置 HTTPS 并且 bRPC 服务器可能无法启动。请使用严格的文件系统权限（例如 600）保护此文件。
- 引入版本：v4.0.0

### thrift_client_retry_interval_ms

- 默认值：100
- 类型：Int
- 单位：毫秒
- 是否动态：是
- 描述：BE Thrift RPC 的基础重试间隔。客户端采用带随机抖动的指数退避：每次重试前，从 0 到 `min(1000, base * 2^retry_index)` 毫秒之间均匀随机选择等待时长。`base` 为该配置值限制在 [0, 1000] 范围内后的结果，`retry_index` 从 0 开始计数。每次 RPC 仅在开始时读取一次配置，执行期间不受配置变更影响。设置为 0 或负数时不等待。最后一次尝试失败后也不再等待。
- 引入版本：-

### thrift_connect_timeout_seconds

- 默认值：3
- 类型：Int
- 单位：Seconds
- 是否动态：否
- 描述：Thrift 连接建立超时时长（秒）。连接超过该时间未建立会失败重试。
- 引入版本：-

### thrift_max_frame_size

- 默认值：16384000
- 类型：Int
- 单位：字节
- 是否动态：是
- 描述：BE Thrift 层允许的单个 `TFramedTransport` 帧的最大大小（字节）。该值映射到 thrift 的 `TConfiguration`。注意该限制仅在使用 `TFramedTransport` 且传输层在创建时附带该 `TConfiguration` 时才会生效；BE Thrift 服务端默认以 `THREADED` 模式运行、使用 `TBufferedTransport`，因此该配置不会作用于默认服务端连接。当其与 `thrift_max_message_size` 冲突时，取两者中较小值。由于该配置为动态配置，运行时修改仅对修改之后新建立的连接生效；已建立的连接仍沿用其创建时的取值，若要对所有连接生效可能需要重连。
- 引入版本：-

### thrift_max_message_size

- 默认值：1073741824
- 类型：Int
- 单位：字节
- 是否动态：是
- 描述：BE Thrift 层允许的单条 RPC 消息的最大大小（字节）。自 thrift 0.16 起，`TTransport` 会通过统计每条消息已消费的字节数来强制该限制（thrift 自身默认值为 100 MB）。该值映射到 thrift 的 `TConfiguration`，同时作用于客户端（反）序列化路径和接收外部 RPC 的服务端传输层。特别是，创建列数多、分桶数多的宽表时，单条 `BackendService.submit_tasks` 消息可能超过 100 MB；若该限制过小，服务端会抛出 `TTransportException("MaxMessageSize reached")` 并关闭连接，在 FE 侧表现为 "Socket is closed by peer" / "Broken pipe"，导致 `CREATE TABLE` 失败。由于该配置为动态配置，运行时修改仅对修改之后新建立的连接生效；已建立的连接仍沿用其创建时的取值，因此调大该限制以解除失败请求的阻塞会作用于后续新连接，而非正在传输中的连接。可配置的最大值为 2 GB（`INT32_MAX`）。
- 引入版本：-

### thrift_max_recursion_depth

- 默认值：64
- 类型：Int
- 单位：-
- 是否动态：是
- 描述：BE Thrift 层在（反）序列化消息时允许的嵌套结构的最大深度。该值映射到 thrift 的 `TConfiguration`，同时作用于客户端路径和接收外部 RPC 的服务端传输层。由于该配置为动态配置，运行时修改仅对修改之后新建立的连接生效；已建立的连接仍沿用其创建时的取值。
- 引入版本：-

### thrift_port

- 默认值：0
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：用于导出基于 Thrift 的内部 BackendService 的端口。当进程以 Compute Node 模式运行且该项设置为非零值时，它会覆盖 `be_port` 并使 Thrift 服务器绑定到此值；否则使用 `be_port`。此配置已弃用 — 将非零 `thrift_port` 设置会记录警告，建议改用 `be_port`。
- 引入版本：v3.2.0

### thrift_rpc_connection_max_valid_time_ms

- 默认值：5000
- 类型：Int
- 单位：
- 是否动态：否
- 描述：Thrift RPC 连接的最长有效时间。如果连接池中存在的时间超过此值，连接将被关闭。需要与 FE 配置项 `thrift_client_timeout_ms` 保持一致。
- 引入版本：-

### thrift_rpc_max_body_size

- 默认值：0
- 类型：Int
- 单位：单位：Milliseconds
- 是否动态：否
- 描述：RPC 最大字符串体大小。`0` 表示无限制。
- 引入版本：-

### thrift_rpc_strict_mode

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：否
- 描述：是否启用了 Thrift 的严格执行模式。 Thrift 严格模式，参见 [Thrift Binary protocol encoding](https://github.com/apache/thrift/blob/master/doc/specs/thrift-binary-protocol.md)。
- 引入版本：-

### thrift_rpc_timeout_ms

- 默认值：5000
- 类型：Int
- 单位：毫秒
- 是否动态：是
- 描述：Thrift RPC 超时的时长。
- 引入版本：-

### transaction_apply_thread_pool_num_min

- 默认值：0
- 类型：Int
- 单位：Threads
- 是否动态：是
- 描述：为 BE 的 UpdateManager 中的 "update_apply" 线程池设置最小线程数。该线程池用于为主键表应用 rowset。值为 0 表示禁用固定最小值（不强制下限）；当 `transaction_apply_worker_count` 也为 0 时，该线程池的最大线程数默认为 CPU 核心数，因此有效的工作线程容量等于 CPU 核心数。可以增大此值以保证应用事务的基线并发；设置过高可能增加 CPU 争用。
- 引入版本：v3.2.11

### transaction_apply_worker_count

- 默认值：0
- 类型：Int
- 单位：Threads
- 是否动态：是
- 描述：update_apply 线程池的最大线程数（0 表示按 CPU 核数）。与 `transaction_apply_thread_pool_num_min` 配合控制并发应用主键表 rowset 的能力。
- 引入版本：-

### transaction_apply_worker_idle_time_ms

- 默认值：60000
- 类型：Int
- 单位：Milliseconds
- 是否动态：是
- 描述：update_apply 线程池中空闲线程的超时时间。超过该时间的空闲线程会被回收。
- 引入版本：-

### retry_apply_interval_second

- 默认值：1
- 类型：Int
- 单位：Seconds
- 是否动态：是
- 描述：事务 apply 重试的时间间隔。
- 引入版本：-

### retry_apply_timeout_second

- 默认值：20
- 类型：Int
- 单位：Seconds
- 是否动态：是
- 描述：事务 apply 重试的超时时间。
- 引入版本：-

### stream_load_thrift_rpc_timeout_ms

- 默认值：60000
- 类型：Int
- 单位：Milliseconds
- 是否动态：是
- 描述：BE 发往 FE 的事务提交/stream load 相关 Thrift RPC 的超时时长上限，也用于连接池中超时连接的关闭。实际超时会结合请求上下文计算，但不会超过该值；需与 FE `thrift_client_timeout_ms` 保持一致以避免不匹配。旧名称 `txn_commit_rpc_timeout_ms` 仍作为向后兼容的别名保留。
- 引入版本：v3.2.0

### enable_retry_apply

- 默认值：true
- 类型：Boolean
- 单位：-
- 是否动态：是
- 描述：是否启用事务 apply 的重试机制。关闭后发生 apply 失败将不再重试。
- 引入版本：-

### ssl_certificate_path

- 默认值：
- 类型：String
- 单位：-
- 是否动态：否
- 描述：在 enable_https 为 true 时，BE 的 brpc server 将使用的 TLS/SSL 证书文件（PEM 格式）的绝对路径。在 BE 启动时，此值会复制到 `brpc::ServerOptions::ssl_options().default_cert.certificate`；你还必须将 `ssl_private_key_path` 设置为对应的私钥。若 CA 要求，提供服务器证书及任何中间证书的 PEM 格式（证书链）。该文件必须对 StarRocks BE 进程可读，并且仅在启动时应用。如果在 enable_https 启用时该值未设置或无效，brpc 的 TLS 配置可能失败并导致服务器无法正确启动。
- 引入版本：v4.0.0

## 元数据和集群管理

### cluster_id

- 默认值：-1
- 类型：Int
- 单位：-
- 是否动态：否
- 描述：BE 节点在集群的全局集群标识符。具有相同集群 ID 的 FE 或 BE 属于同一个 StarRocks 集群。取值范围：正整数。默认值 -1 表示在 Leader FE 首次启动时随机生成一个。
- 引入版本：v3.2.0

### make_snapshot_rpc_timeout_ms

- 默认值：20000
- 类型：Int
- 单位：Milliseconds
- 是否动态：否
- 描述：设置在远程 BE 上制作快照时使用的 Thrift RPC 超时时间（毫秒）。当远程快照创建经常超过默认超时时，增加此值；若希望在 BE 无响应时更快失败则减小该值。注意其他超时也可能影响端到端操作（例如有效的 tablet-writer 打开超时可能与 `tablet_writer_open_rpc_timeout_sec` 和 `load_timeout_sec` 有关）。
- 引入版本：v3.2.0

### metadata_cache_memory_limit_percent

- 默认值：30
- 类型：Int
- 单位：Percent
- 是否动态：是
- 描述：将元数据 LRU 缓存大小设置为进程内存限制的百分比。启动时 StarRocks 将缓存字节数计算为 (`process_mem_limit * metadata_cache_memory_limit_percent / 100`)，并将其传递给元数据缓存分配器。该缓存仅用于非 PRIMARY_KEYS 行集（不支持 PK 表），并且仅在 `metadata_cache_memory_limit_percent` 大于 0 时启用；将其设置为小于等于 0 可禁用元数据缓存。增加此值会提高元数据缓存容量，但会减少分配给其他组件的内存；请根据工作负载和系统内存进行调优。在 BE_TEST 构建中不生效。
- 引入版本：v3.2.10

### update_schema_worker_count

- 默认值：3
- 类型：Int
- 单位：Threads
- 是否动态：否
- 描述：配置后端用于处理 TTaskType::UPDATE_SCHEMA 任务的动态 ThreadPool（名称为 "update_schema"）中最大的工作线程数。该 ThreadPool 在 agent_server 启动时创建，最小线程数为 0（空闲时可缩减为零），最大线程数等于此设置；线程池使用默认的空闲超时并具有近乎无限的队列。增加此值可允许更多并发的 schema 更新任务（会增加 CPU 和内存使用），降低则可限制并行的 schema 操作。
- 引入版本：v3.2.3

### update_tablet_meta_info_worker_count

- 默认值：1
- 类型：Int
- 单位：-
- 是否动态：是
- 描述：配置后端用于处理 tablet 元数据更新任务的动态线程池中的最大工作线程数。该线程池在后端启动时创建，最小线程数为 0（空闲时可缩减为零），最大线程数等于此设置（最小限制为 1）。运行时修改该值会动态调整线程池的最大线程数。增加此值可提高元数据更新任务的并发度，降低则限制并行度。
- 引入版本：v4.1.0、v4.0.6、v3.5.13
