---
sidebar_position: 20
displayed_sidebar: docs
description: "FE configuration parameters for authentication, query execution, and data loading."
sidebar_label: "用户管理、查询引擎和导入导出"
products: [oss, enterprise, cloud, anywhere]
---

# FE 配置 - 用户管理、查询引擎和导入导出

import FEConfigMethod from '../../../_assets/commonMarkdown/FE_config_method.mdx'

import AdminSetFrontendNote from '../../../_assets/commonMarkdown/FE_config_note.mdx'

import StaticFEConfigNote from '../../../_assets/commonMarkdown/StaticFE_config_note.mdx'

<FEConfigMethod />

## 查看 FE 配置项

FE 启动后，您可以在 MySQL 客户端运行 ADMIN SHOW FRONTEND CONFIG 命令查看参数配置。如果要查询特定参数的配置，请运行以下命令：

```SQL
ADMIN SHOW FRONTEND CONFIG [LIKE "pattern"];
```

有关返回字段的详细说明，请参阅 [`ADMIN SHOW CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SHOW_CONFIG.md)。

:::note
您必须具有管理员权限才能运行集群管理相关命令。
:::

## 配置 FE 参数

### 配置 FE 动态参数

您可以使用 [`ADMIN SET FRONTEND CONFIG`](../../../sql-reference/sql-statements/cluster-management/config_vars/ADMIN_SET_CONFIG.md) 命令配置或修改 FE 动态参数。

```SQL
ADMIN SET FRONTEND CONFIG ("key" = "value");
```

<AdminSetFrontendNote />

### 配置 FE 静态参数

<StaticFEConfigNote />

---

当前主题包含以下类型的 FE 配置：
- [用户、角色和权限](#用户角色和权限)
- [查询引擎](#查询引擎)
- [导入导出](#导入和导出)

## 用户、角色和权限

### `authorization_enable_query_profile_access_check`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否限制缓存的 Query Profile 的读取权限。设置为 `true` 时，SHOW PROFILELIST、ANALYZE PROFILE、`get_query_profile` 函数、`/api/profile` 和 `/api/query/progress` HTTP 接口，以及 `/query` 和 `/query_profile` Web 页面只向执行该查询的用户，或拥有 SYSTEM 级 OPERATE 权限的用户返回 Profile；未记录用户的 Profile（例如 EXPORT 作业和 Stream Load 导入）只有拥有 OPERATE 权限的用户才能读取。`/api/query_detail` 和 `/api/v2/query_detail` 接口仍会列出所有查询，但按同样的规则省略 `profile` 字段，以及由该 Profile 渲染而来的 `explain` 字段。若同时开启 `authorization_enable_admin_user_protection`，`root` 执行的查询的 Profile 仅 `root` 自己可以读取。设置为 `false`（默认值）时，任何已登录用户都可以读取所有 Profile，与此前版本的行为一致。每个 FE 只对自身持有的 Profile 执行此检查。若要在整个集群范围内限制访问，请在所有 FE 升级到支持该配置项的版本后，在每个 FE 的 `fe.conf` 中设置该项。开启前还需注意两点影响：一是 `/api/query/progress` 不再接受匿名请求，因为权限判断需要调用方身份，原先匿名轮询该接口的程序会收到 `401`；二是如果 `query_id` 对应的 Profile 未缓存在当前会话连接的 FE 上，`get_query_profile()` 需要 OPERATE 权限——跨 FE 获取 Profile 的 RPC 不携带调用方身份，无法在对端完成鉴权，因此开启该检查期间，跨 FE 获取 Profile 仅限拥有 OPERATE 权限的用户。
- 引入版本: v4.1

### `enable_new_load_job_privilege_check`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否按目标表上的权限展示导入作业。设置为 `true`（默认值）时，`information_schema.loads`、`load_tracking_logs`、`routine_load_jobs`、`stream_loads`，SHOW LOAD、SHOW STREAM LOAD、SHOW ROUTINE LOAD 及其对应的 SHOW PROC 节点，以及 `/api/{db}/_load_info` HTTP 接口，只对拥有该作业每一张目标表至少一项权限，或拥有 OPERATE 权限的用户展示该作业；只有对每一张目标表都拥有 SELECT 权限的用户，才能看到被拒绝的数据行、错误日志 URL、错误信息和属性。设置为 `false` 可在不重启 FE 的情况下回退：上述各处恢复各自原来的权限检查，即四个 `information_schema` 视图、SHOW LOAD 和 SHOW PROC 不检查权限，SHOW STREAM LOAD 和 SHOW ROUTINE LOAD 要求目标表的 INSERT 权限，`/api/{db}/_load_info` 要求数据库中的 INSERT 权限，并且全部字段都会展示。此时，导入作业被拒绝的数据行和错误日志 URL 会重新暴露给没有目标表 SELECT 权限的用户。错误日志文件名中的随机部分不受该配置项影响。
- 引入版本: v4.2.1

### `enable_task_info_mask_credential`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 当为 true 时，StarRocks 会在将凭据从任务 SQL 定义返回到 `information_schema.tasks` 和 `information_schema.task_runs` 之前，通过对 DEFINITION 列应用 SqlCredentialRedactor.redact 来屏蔽凭据。在 `information_schema.task_runs` 中，无论定义是来自任务运行状态还是在为空时来自任务定义查找，都应用相同的屏蔽。任务运行结束、归档到 `_statistics_.task_run_history` 之前，也会先屏蔽定义中的凭据，历史表里不会保存明文凭据。当为 false 时，返回并归档原始任务定义（可能会暴露凭据）。屏蔽是 CPU/字符串处理工作，当任务或 `task_runs` 数量很大时可能非常耗时；仅当您需要未屏蔽的定义并接受安全风险时才禁用。
- 引入版本: v3.5.6

### `privilege_max_role_depth`

- 默认值: 16
- 类型: Int
- 单位:
- 是否可变: Yes
- 描述: 角色的最大角色深度（继承级别）。
- 引入版本: v3.0.0

### `privilege_max_total_roles_per_user`

- 默认值: 64
- 类型: Int
- 单位:
- 是否可变: Yes
- 描述: 用户可以拥有的最大角色数量，包括通过已授予角色继承的角色。该限制在将角色授予用户时进行检查。
- 引入版本: v3.0.0

### `ranger_hive_catalog_prefix_enabled`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 使用 Ranger Hive Service（即设置了 `ranger.plugin.hive.service.name`）的 External Catalog 属性 `ranger.plugin.hive.catalog_prefix.enabled` 的默认值。生效值为 `true` 时，StarRocks 向 Ranger 发送的 `database` 资源为 `<catalog_name><separator><database_name>` 而不是裸库名，避免共用同一个 Ranger Hive Service 的多个 Catalog 在同名库上互相命中。Catalog 显式设置了该属性时以属性为准。修改后对收到该修改的所有 FE 立即生效。
- 引入版本: v4.2

### `ranger_hive_catalog_prefix_separator`

- 默认值: _
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: `ranger_hive_catalog_prefix_enabled`（或 Catalog 属性 `ranger.plugin.hive.catalog_prefix.enabled`）为 `true` 时，拼接在 Catalog 名与库名之间的分隔符。共用同一个 Ranger Hive Service 的所有 Catalog 必须使用相同的分隔符，因此该项只在全局配置。
- 引入版本: v4.2

## 查询引擎

### `brpc_send_plan_fragment_timeout_ms`

- 默认值: 60000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 在发送计划片段之前应用于 BRPC TalkTimeoutController 的超时（毫秒）。`BackendServiceClient.sendPlanFragmentAsync` 在调用后端 `execPlanFragmentAsync` 之前设置此值。它控制 BRPC 在从连接池借用空闲连接以及执行发送时将等待多长时间；如果超过，RPC 将失败并可能触发该方法的重试逻辑。在争用情况下，将此值设置得更低以快速失败，或提高它以容忍瞬时池耗尽或慢速网络。请谨慎：非常大的值可能会延迟故障检测并阻塞请求线程。
- 引入版本: v3.3.11, v3.4.1, v3.5.0

### `connector_partition_summary_max_partitions`

- 默认值: 200000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 外部表一个列最多保留多少个已分析分区的逐分区统计信息（每个分区的行数、NULL 数、NDV 和取值范围）。FE 将其放在统计信息缓存中，用于估算分区过滤条件选中的行数。每个分区每列约占 48 字节。已分析分区数超过该值的列，估算回退到整表统计信息。适用于不能按分区列取值合并的表，能合并的表见 `connector_partition_summary_mergeable_max_partitions`。`0` 表示关闭逐分区统计信息。修改后对之后加载的统计信息生效。
- 引入版本: v26.4

### `connector_partition_summary_mergeable_max_partitions`

- 默认值: 20000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 与 `connector_partition_summary_max_partitions` 含义相同，适用于能把某个分区列的逐分区统计信息按该列取值合并的表（Iceberg 表的 identity 分区列）。超过该值时，这类列按取值各保留一条记录，同一取值的所有分区（例如一个租户在多个日期上的分区）合并为一条，因此对该列的过滤条件仍按已分析的行数估算，上限也可以比其他表更低，节省 FE 内存和规划时间。合并在后台加载统计信息时进行。取值数超过该值的列，或其他分区列上的过滤条件，回退到整表统计信息。`0` 表示关闭这类表的逐分区统计信息。修改后对之后加载的统计信息生效。
- 引入版本: v26.4

### `connector_partition_summary_load_timeout_second`

- 默认值: 60
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 把外部表一个列的逐分区统计信息（见 `connector_partition_summary_max_partitions`）读入统计信息缓存的查询的超时时间。这些查询运行在为所有表加载统计信息缓存的线程上，一条卡住的查询会推迟其他表的统计信息。读取超时的列保留整表统计信息。`<= 0` 表示使用 `statistic_collect_query_timeout`。
- 引入版本: v26.4

### `connector_row_size_estimate_bytes`

- 默认值: 256
- 类型: Long
- 单位: Bytes
- 是否可变: Yes
- 描述: 优化器在存储格式未知或列 Schema 不可用时，用于估算外部文件表（FILES() 和 ENGINE=file 表）行数的平均行大小（字节）。行数估算公式为 `总文件字节数 / connector_row_size_estimate_bytes`。值越小，估算行数越大，可能影响 Join 顺序决策。
- 引入版本: v3.4

### `connector_table_analyze_scan_bytes_cap`

- 默认值: 2147483648（2 GB）
- 类型: Long
- 单位: Bytes
- 是否可变: Yes
- 描述: 外部表（Iceberg 和 Delta Lake）统计信息收集的**主**扫描字节预算。每个 (分区, 列) 的统计扫描会累计其打开的 split 的字节数，一旦达到该预算即提前停止（软上限：最后一个 split 可能略微超出）。因此单个过大的分区或未分区表会被收集为一个有上界的降级样本，而不是失败或超时。取值 `0` 或更小表示该维度不限制。请按收集的列数进行校准，因为一个分区会为每一列各跑一个独立扫描。将该参数与 `connector_table_analyze_scan_files_cap`、`connector_table_analyze_scan_rows_cap` 同时设为 `0` 或更小，即可完全关闭有界成本收集并回退为全量扫描。可通过 `ANALYZE TABLE ... PROPERTIES("scan_bytes_cap" = "...")` 按语句覆盖。
- 引入版本: v4.1

### `connector_table_analyze_scan_files_cap`

- 默认值: 1000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 外部表（Iceberg 和 Delta Lake）统计信息收集的**次**扫描文件数预算。统计扫描在打开该数量的文件后即提前停止，用于限制由大量小文件组成的分区的收集成本。取值 `0` 或更小表示该维度不限制。可通过 `ANALYZE TABLE ... PROPERTIES("scan_files_cap" = "...")` 按语句覆盖。
- 引入版本: v4.1

### `connector_table_analyze_scan_rows_cap`

- 默认值: 10000000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 外部表（Iceberg 和 Delta Lake）统计信息收集的**辅助**扫描行数预算。统计扫描在估算扫描行数达到该预算后即提前停止。由于单个 split 的行数只能估算（记录数按文件而非按 split 记录），该预算仅作为辅助软限，而非主控制项。默认值与 `connector_table_query_trigger_analyze_small_table_rows` 对齐。取值 `0` 或更小表示该维度不限制。可通过 `ANALYZE TABLE ... PROPERTIES("scan_rows_cap" = "...")` 按语句覆盖。
- 引入版本: v4.1

### `connector_table_analyze_query_timeout`

- 默认值: 360
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 单条外部表统计信息收集查询允许运行的最长时间。统计收集会按 (分区, 列组) 拆分成多条查询，每条只读取一个分区、受上述扫描预算限制并产出固定大小的 sketch，正常情况下远小于一秒即可返回。若没有该上限，每条查询都会继承 `statistic_collect_query_timeout` 的剩余时间——而后者是整个收集任务的预算，因此一条被过载 BE 卡住的查询就可能耗尽全部预算，导致其后的所有分区都来不及采集。对于冷存储或远端对象存储，受限扫描确实可能更慢，可调大该值。取值 `0` 或更小表示不设置独立上限，查询可再次使用任务的全部剩余预算。实际生效的超时始终取该值与任务剩余预算中的较小者。
- 引入版本: v4.1

### `connector_table_analyze_min_column_coverage_ratio`

- 默认值: 0.5
- 类型: Double
- 是否可变: Yes
- 描述: 一列的统计信息被记录下来所需的最低覆盖率——即本次外部表统计收集请求的分区中，实际采集成功的比例下限。被中断的收集（部分查询被容忍跳过，或任务中途失败）仍会把已读取分区的行写入并记录请求了多少个分区，读路径据此正确放大。但覆盖率低到一定程度就不值得了：行数可以按采集到的分区外推，NDV 不能，而 NDV 恰恰是 join 基数估算最敏感的输入。一列只采到二十分之一的分区，就会给优化器一个偏低约 20 倍、却被当作事实的 NDV。低于该比例的列不写元数据，优化器退回 connector 自身的表元数据：行数准确、没有 NDV，用默认选择率总好过一个自信的错误值。该比例以本次收集"请求了多少分区"为分母，而不是整表分区数，因此采样不会仅仅因为是采样就被判为覆盖不足。取值 `0` 或更小表示采到多少就记多少。
- 引入版本: v4.2.0

### `connector_table_analyze_partitions_per_query`

- 默认值: 16
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 外部表（Iceberg）统计信息收集查询的一次扫描最多收集的小分区数。只要若干小分区在元数据中的行数、文件数和数据大小合计不超过扫描上限（`connector_table_analyze_scan_rows_cap`、`connector_table_analyze_scan_files_cap`、`connector_table_analyze_scan_bytes_cap`），就会在一条查询中按分区分组一起收集，从而减少分区多且小的表的收集查询数量。一条查询仍可能合并多个这样的扫描，以用满 `statistic_collect_parallel`。取值 `1` 表示每个分区一条查询。
- 引入版本: -

### `connector_table_analyze_collect_sql_shape`

- 默认值: agg
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 外部表统计信息收集查询的 SQL 形式。`agg` 在一次聚合中计算所有列的统计信息，再把结果转换为每列一行，BE CPU 开销更低；`cte` 扫描一次数据，在共享的扫描上为每列各执行一次聚合。有效值：`agg` 和 `cte`。
- 引入版本: -

### `connector_table_analyze_branch_pipeline_dop_limit`

- 默认值: 4
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 外部表统计信息收集查询包含多个扫描分支时（同一任务按列拆分，或一条查询合并多个分区），该查询允许的最大 `pipeline_dop`。此类查询的 `pipeline_dop` 为 `min(该值, max(1, statistic_collect_parallel / branch_count))`；单扫描查询仍使用原配置的并行度。该上限避免分支数较少时每个分支拿到过大的 `pipeline_dop`，同时在分支较少时仍能适当提高并行。取值小于 `1` 时按 `1` 处理。
- 引入版本: -

### `connector_table_analyze_sample_enumeration_ratio`

- 默认值: 100
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 外部表（Iceberg 和 Delta Lake）统计信息扫描被扫描上限（`connector_table_analyze_scan_rows_cap`、`connector_table_analyze_scan_files_cap`、`connector_table_analyze_scan_bytes_cap`）截断时，最多列举的文件数，以 `connector_table_analyze_scan_files_cap` 的倍数表示。这类扫描按文件路径的哈希从范围内的全部文件中挑选要读的文件，因此需要列举所有文件。列举的文件数达到文件数上限的该倍数后，FE 停止列举，从已列举的文件中挑选，使文件数很多的表的 FE 规划开销保持有界。由于该上限随文件数上限变化，调整文件数上限不会改变已列举文件中被读取的比例。值为 `0` 或更小，或未设置文件数上限时，表示不限制。
- 引入版本: -

### `connector_table_analyze_sample_outlier_budget_ratio`

- 默认值: 0.05
- 类型: Double
- 单位: -
- 是否可变: Yes
- 描述: 外部表 ANALYZE SAMPLE 为读取明显大于其他分区的分区而允许额外增加的读取量占采样读取量的比例。这些分区与包含分区列 NULL 值的分区单独作为一层。包含 NULL 值的分区总是会被读取，每个分区的读取量受单条查询扫描上限的约束，表的行数、NULL 数和 NDV 根据 Connector 元数据中的分区大小按层估计。取值 `0` 表示关闭分层采样。
- 引入版本: -

### `connector_table_analyze_dropped_partition_stats_cleanup_interval_second`

- 默认值: 3600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: Leader FE 定期清理外部表已删除分区列统计信息的间隔，与统计信息收集无关。收集结束时的清理会漏掉在表最后一次收集之后才删除的分区，以及当时仍处于 `connector_table_analyze_dropped_partition_stats_grace_second` 保留期内的分区；定期清理对每轮有限数量的表应用相同规则。定期清理只处理最近一次以 FULL 方式收集的列，采样列由其下一次收集负责清理。有待执行或正在执行的收集任务的表会被跳过。取值 `0` 或更小表示关闭定期清理。当 `connector_table_analyze_dropped_partition_stats_grace_second` 为 `0` 或更小时，定期清理同样关闭。
- 引入版本: v4.2.1

### `connector_table_analyze_dropped_partition_stats_grace_second`

- 默认值: 86400
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 外部表中已不存在的分区，其列统计信息的保留时长。每次统计信息收集成功结束时，对于不在表当前分区列表中的分区，若其统计行最近一次写入已超过该时长，则删除这些统计信息。若不清理，已删除分区（例如 Iceberg 中过期或被删除的分区）的统计信息会持续计入表的行数、NDV 和 min/max。保留时长用于保护并发收集任务刚写入、但当前收集任务的分区列表中尚未包含的分区。取值 `0` 或更小表示关闭该清理。
- 引入版本: v4.2.1

### `connector_table_analyze_memory_backoff_budget_second`

- 默认值: 300
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 单个外部表统计信息收集任务用于等待 BE 释放内存的总时长上限。当 BE 因为整个进程内存超限而拒绝一条收集查询时，该查询会在等待一段时间后重试，而不是被计入失败分区——因为内存是被其他负载占用的，过一会就会恢复。但这只对短暂的内存尖峰成立：在持续的内存紧张下每条查询都会被拒绝，若没有该上限，任务会把 `statistic_collect_query_timeout` 的整个预算都花在 sleep 上，同时一直占用 `connector_table_query_trigger_analyze_max_running_task_num` 个并发槽之一——既没采到统计，也让其他表无法被采集。预算用尽后任务不再等待，其失败按 `statistic_full_statistics_failure_tolerance_ratio` 正常计数（即退回引入重试之前的行为），任务也能尽早结束，等集群恢复后重新触发。取值 `0` 或更小表示不限制等待时长，仅受 `statistic_collect_query_timeout` 约束。
- 引入版本: v4.2.0

### `connector_table_query_trigger_analyze_failure_backoff_max_second`

- 默认值: 1800
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 查询触发的 analyze 持续失败时，该表在被再次尝试之前最多被跳过多久。失败的收集不会提交任何元数据，因此它要采的统计仍然缺失，下一条查询会再次请求采集，调度器在下一个 tick（即每 `connector_table_query_trigger_task_schedule_interval` 秒）就会再跑一遍同样的任务，只要失败一直存在就会一直循环。上面的 interval 配置拦不住它，因为那些判据比较的是失败任务从未写入的元数据。每连续失败一次，跳过时长翻倍，从 1 分钟起，上限为该值；一次成功的收集即清零。手工 `ANALYZE` 不受影响。取值 `0` 或更小表示关闭退避，恢复成每个调度 tick 都重试。
- 引入版本: v4.2.0

### `connector_table_query_trigger_analyze_large_table_interval`

- 默认值: 12 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 大型表的查询触发 ANALYZE 任务的间隔。
- 引入版本: v3.4.0

### `connector_table_query_trigger_analyze_max_pending_task_num`

- 默认值: 100
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 上处于 Pending 状态的查询触发 ANALYZE 任务的最大数量。
- 引入版本: v3.4.0

### `connector_table_query_trigger_analyze_max_running_task_num`

- 默认值: 2
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 上处于 Running 状态的查询触发 ANALYZE 任务的最大数量。
- 引入版本: v3.4.0

### `connector_table_query_trigger_analyze_small_table_interval`

- 默认值: 2 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 小型表的查询触发 ANALYZE 任务的间隔。
- 引入版本: v3.4.0

### `connector_table_query_trigger_analyze_small_table_rows`

- 默认值: 10000000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 用于确定查询触发 ANALYZE 任务的表是否为小型表的阈值。
- 引入版本: v3.4.0

### `connector_table_query_trigger_task_schedule_interval`

- 默认值: 30
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 调度器线程调度查询触发后台任务的间隔。此项旨在取代 v3.4.0 中引入的 `connector_table_query_trigger_analyze_schedule_interval`。在此处，后台任务指 v3.4 中的 `ANALYZE` 任务，以及 v3.4 之后版本中低基数列字典的收集任务。
- 引入版本: v3.4.2

### `enable_connector_query_trigger_extend_sample`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 查询触发的 `ANALYZE` 任务是否逐步补齐抽样收集的外部表（即分区数超过 `statistic_sample_collect_partition_size` 的表）的列统计信息。开启后，每次任务最多收集 `statistic_sample_collect_partition_size` 个尚无统计信息的分区，并保留已收集分区的统计信息，直到覆盖全部分区或 `connector_table_query_trigger_max_sample_partitions` 个分区。当统计信息的时间达到 `connector_table_query_trigger_analyze_small_table_interval` 或 `connector_table_query_trigger_analyze_large_table_interval` 时，优先刷新收集之后发生变更的分区。关闭后，表只抽样一次，之后仅按上述间隔重新抽样。
- 引入版本: -

### `connector_table_query_trigger_max_sample_partitions`

- 默认值: 3000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 查询触发的 `ANALYZE` 任务通过逐步补充分区，最多覆盖一张抽样收集的外部表的多少个分区。其余分区的统计信息由已收集的分区估算。小于或等于 0 表示不限制。仅当 `enable_connector_query_trigger_extend_sample` 为 `true` 时生效。
- 引入版本: -

### `enable_connector_query_trigger_histogram`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否由查询在后台收集外表列的直方图（MCV 和分桶）。当查询读取 Iceberg 或 Delta Lake 表上某个用于过滤或 Join 的列的统计信息，而该列没有直方图或直方图早于 `connector_query_trigger_histogram_interval` 时，Leader FE 会在后台为该列执行与 `ANALYZE TABLE ... UPDATE HISTOGRAM` 相同的收集。只考虑已有列统计信息的列；identity 分区列、接近唯一的列（见 `connector_query_trigger_histogram_max_ndv_ratio`）以及 Lake Formation Catalog 中的表会被跳过。同时需要开启会话变量 `enable_query_trigger_analyze`。
- 引入版本: -

### `connector_query_trigger_histogram_max_columns`

- 默认值: 4
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 一次查询触发的直方图收集中，同一张表最多收集的列数。不同值个数与行数之比最低的列优先。
- 引入版本: -

### `connector_query_trigger_histogram_max_ndv_ratio`

- 默认值: 0.1
- 类型: Double
- 单位: -
- 是否可变: Yes
- 描述: 不同值个数超过表行数这一比例的列不做查询触发的直方图收集，因为其最常见值每个只对应约一行。
- 引入版本: -

### `connector_query_trigger_histogram_interval`

- 默认值: 86400
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 查询触发的直方图保留多久后再由查询重新收集。
- 引入版本: -

### `connector_query_trigger_histogram_max_running_task_num`

- 默认值: 2
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: Leader FE 上同时运行的查询触发直方图收集任务的最大数量。这些任务使用独立队列，不占用 `connector_table_query_trigger_analyze_max_running_task_num` 的名额。
- 引入版本: -

### `connector_query_trigger_histogram_max_pending_task_num`

- 默认值: 100
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 上等待查询触发直方图收集的表的最大数量。
- 引入版本: -

### `create_table_max_serial_replicas`

- 默认值: 128
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 串行创建副本的最大数量。如果实际副本数量超过此值，则将并发创建副本。如果表创建时间过长，请尝试减小此值。
- 引入版本: -

### `default_mv_partition_refresh_number`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 当物化视图刷新涉及多个分区时，此参数控制默认情况下单个批次中刷新多少个分区。
从 3.3.0 版本开始，系统默认一次刷新一个分区，以避免潜在的内存溢出 (OOM) 问题。在早期版本中，所有分区默认一次刷新，这可能导致内存耗尽和任务失败。但是，请注意，当物化视图刷新涉及大量分区时，一次只刷新一个分区可能会导致过多的调度开销、更长的整体刷新时间以及大量的刷新记录。在这种情况下，建议适当调整此参数以提高刷新效率并降低调度成本。
- 引入版本: v3.3.0

### `default_mv_refresh_immediate`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在创建后立即刷新异步物化视图。当此项设置为 `true` 时，新创建的物化视图将立即刷新。
- 引入版本: v3.2.3

### `default_mv_refresh_mode`

- 默认值: pct
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 已废弃，不再生效。未指定 `refresh_mode` 属性创建的物化视图，无论该参数取何值，都使用并显示为 `PCT`。要创建增量物化视图，请在属性中指定 `refresh_mode`。有效取值仍为 `pct` 和 `incremental`（不区分大小写），已有的设置仍会被接受。
- 引入版本: v4.1

### `dynamic_partition_check_interval_seconds`

- 默认值: 600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 检查新数据的间隔。如果检测到新数据，StarRocks 会自动为数据创建分区。
- 引入版本: -

### `dynamic_partition_enable`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用动态分区功能。启用此功能后，StarRocks 会为新数据动态创建分区，并自动删除过期分区以确保数据的及时性。
- 引入版本: -

### `enable_active_materialized_view_schema_strict_check`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 激活非活动物化视图时是否严格检查数据类型的长度一致性。当此项设置为 `false` 时，如果基表中的数据类型长度发生变化，物化视图的激活不受影响。
- 引入版本: v3.3.4

### `mv_fast_schema_change_mode`

- 默认值: strict
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 控制物化视图快速模式变更（FSE）的行为。有效值为：`strict`（默认）- 仅在 `isSupportFastSchemaEvolutionInDanger` 为 true 时允许 FSE，并清除版本映射中受影响的分区条目；`force` - 即使 `isSupportFastSchemaEvolutionInDanger` 为 false 也允许 FSE，并清除受影响的分区条目以在刷新时触发重新计算；`force_no_clear` - 即使 `isSupportFastSchemaEvolutionInDanger` 为 false 也允许 FSE，但不清除分区条目。
- 引入版本: v4.1.0

### `enable_auto_collect_array_ndv`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用 ARRAY 类型 NDV 信息的自动收集。
- 引入版本: v4.0

### `enable_backup_materialized_view`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 未按名称指定异步物化视图时（即备份整个数据库，或使用 `ON (ALL MATERIALIZED VIEWS)`），BACKUP 是否包含异步物化视图。如果此项设置为 `false`，StarRocks 将跳过异步物化视图，`ON (ALL MATERIALIZED VIEWS)` 不会备份任何内容。按名称指定的异步物化视图不受此项影响，仍会被备份。此项不影响 RESTORE。
- 引入版本: v3.2.0

### `enable_collect_full_statistic`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用自动全量统计信息收集。此功能默认启用。
- 引入版本: -

### `enable_colocate_mv_index`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 创建同步物化视图时是否支持将同步物化视图索引与基表进行 Colocate。如果此项设置为 `true`，tablet sink 将加速同步物化视图的写入性能。
- 引入版本: v3.2.0

### `enable_decimal_v3`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否支持 DECIMAL V3 数据类型。
- 引入版本: -

### `enable_experimental_mv`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用异步物化视图功能。TRUE 表示启用此功能。从 v2.5.2 开始，此功能默认启用。对于 v2.5.2 之前的版本，此功能默认禁用。
- 引入版本: v2.4

### `enable_local_replica_selection`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否为查询选择本地副本。本地副本可降低网络传输成本。如果此参数设置为 TRUE，CBO 优先选择与当前 FE 具有相同 IP 地址的 BE 上的 tablet 副本。如果此参数设置为 `FALSE`，则可以选择本地副本和非本地副本。
- 引入版本: -

### `enable_manual_collect_array_ndv`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用 ARRAY 类型 NDV 信息的手动收集。
- 引入版本: v4.0

### `enable_materialized_view`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否允许创建物化视图。
- 引入版本: -

### `enable_materialized_view_external_table_precise_refresh`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 将此项设置为 `true` 可为物化视图刷新启用内部优化，当基表是外部（非云原生）表时。启用后，物化视图刷新处理器会计算候选分区并仅刷新受影响的基表分区，而不是所有分区，从而减少 I/O 和刷新成本。将其设置为 `false` 以强制对外部表进行全分区刷新。
- 引入版本: v3.2.9

### `enable_materialized_view_metrics_collect`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否默认收集异步物化视图的监控指标。
- 引入版本: v3.1.11, v3.2.5

### `enable_materialized_view_spill`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否为物化视图刷新任务启用中间结果 spilling。
- 引入版本: v3.1.1

### `enable_materialized_view_text_based_rewrite`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否默认启用基于文本的查询重写。如果此项设置为 `true`，系统将在创建异步物化视图时构建抽象语法树。
- 引入版本: v3.2.5

### `enable_mv_automatic_active_check`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用系统自动检查和重新激活那些因基表（视图）进行 Schema Change 或被删除和重新创建而变为 Inactive 的异步物化视图。请注意，此功能不会重新激活用户手动设置为 Inactive 的物化视图。
- 引入版本: v3.1.6

### `enable_mv_automatic_inactive_by_base_table_changes`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在基表（视图）被删除、进行 Schema Change 或视图被重新定义时，将基于它的异步物化视图设置为 Inactive。对基表执行重命名或 SWAP，以及对基表物化视图执行重命名时，无论该参数取值如何，基于它的物化视图都会被设置为 Inactive。
- 引入版本: v3.3.10, v3.4.1, v3.5.0

### `enable_mv_automatic_repairing_for_broken_base_tables`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 当此项设置为 `true` 时，StarRocks 将尝试在基外部表被删除并重新创建或其表标识符更改时自动修复物化视图基表元数据。修复流程可以更新物化视图的基表信息，收集外部表分区的分区级修复信息，并推动异步自动刷新物化视图的分区刷新决策，同时遵守 `autoRefreshPartitionsLimit`。目前自动修复支持 Hive 外部表；不支持的表类型将导致物化视图设置为非活动状态并引发修复异常。分区信息收集是非阻塞的，失败将被记录。
- 引入版本: v3.3.19, v3.4.8, v3.5.6

### `enable_predicate_columns_collection`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用谓词列收集。如果禁用，谓词列在查询优化期间将不会被记录。
- 引入版本: -

### `push_down_non_grouped_aggregate_below_union`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在物理计划中将不带 GROUP BY 的聚合下推到 Union 下方。
- 引入版本: -

### `enable_query_queue_v2`

- 默认值: true
- 类型: boolean
- 单位: -
- 是否可变: No
- 描述: 当为 true 时，将 FE 基于槽位的查询调度器切换到查询队列 V2。槽位管理器和跟踪器（例如 `BaseSlotManager.isEnableQueryQueueV2` 和 `SlotTracker#createSlotSelectionStrategy`）会读取此标志以选择 `SlotSelectionStrategyV2` 而不是旧版策略。`query_queue_v2_xxx` 配置选项和 `QueryQueueOptions` 仅在此标志启用时生效。从 v4.1 开始，默认值从 `false` 更改为 `true`。
- 引入版本: v3.3.4, v3.4.0, v3.5.0

### `enable_sql_blacklist`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否启用 SQL 查询的黑名单检查。启用此功能后，黑名单中的查询无法执行。
- 引入版本: -

### `enable_statistic_collect`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否收集 CBO 的统计信息。此功能默认启用。
- 引入版本: -

### `enable_statistic_collect_on_first_load`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 控制由数据加载操作触发的自动统计信息收集和维护。这包括：
  - 当数据首次加载到分区时（分区版本等于 2）的统计信息收集。
  - 当数据加载到多分区表的空分区时（分区版本等于 2）的统计信息收集。
  - INSERT OVERWRITE 操作的统计信息复制和更新。

  **统计信息收集类型决策策略：**
  
  - 对于 INSERT OVERWRITE：`deltaRatio = |targetRows - sourceRows| / (sourceRows + 1)`
    - 如果 `deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load` (默认值: 0.1)，则不执行统计信息收集。仅复制现有统计信息。
    - 否则，如果 `targetRows > statistic_sample_collect_rows` (默认值: 200000)，则使用 SAMPLE 统计信息收集。
    - 否则，使用 FULL 统计信息收集。
  
  - 对于 INSERT 首次加载：`deltaRatio = loadRows / (totalRows + 1)`，其中 `totalRows` 是本次首载候选逻辑分区的 FE 行数之和。候选逻辑分区由提交版本等于 2 的物理分区映射得到。
    - 如果无法获取 `loadRows`，或 `loadRows <= 0`，则不执行统计信息收集。
    - 如果 `deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load` (默认值: 0.1)，则不执行统计信息收集。
    - 否则，如果 `loadRows > statistic_sample_collect_rows` (默认值: 200000)，则使用 SAMPLE 统计信息收集。
    - 否则，使用 FULL 统计信息收集。

  - 对于 UPDATE，当 `enable_statistic_collect_on_update` 启用时：`deltaRatio = loadRows / (totalRows + 1)`。`totalRows` 优先使用表统计中的正数行数，否则回退到本次涉及分区的 FE 行数之和。
    - 如果 `deltaRatio < statistic_sample_collect_ratio_threshold_of_first_load` (默认值: 0.1)，则不执行统计信息收集。
    - 否则，如果 `loadRows > statistic_sample_collect_rows` (默认值: 200000)，则使用 SAMPLE 统计信息收集。
    - 否则，使用 FULL 统计信息收集。
  
  **同步行为：**
  
  - 对于 DML 语句（INSERT INTO/INSERT OVERWRITE）：同步模式，带表锁。加载操作等待统计信息收集完成（最长 `semi_sync_collect_statistic_await_seconds`）。
  - 对于已有统计信息的物化视图的增量刷新：异步模式，带表锁。统计信息收集在后台运行，不阻塞刷新。其他物化视图刷新与 DML 语句一样会等待。
  - 对于 Stream Load 和 Broker Load：异步模式，无锁。统计信息收集在后台运行，不阻塞加载操作。
  
  :::note
  禁用此配置将阻止所有加载触发的统计信息操作，包括 INSERT OVERWRITE 的统计信息维护，这可能导致表缺少统计信息。如果经常创建新表并频繁加载数据，启用此功能将增加内存和 CPU 开销。
  :::

- 引入版本: v3.1

### `enable_statistic_collect_on_update`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 控制 UPDATE 语句是否可以触发自动统计信息收集。启用后，修改表数据的 UPDATE 操作可能会通过与 `enable_statistic_collect_on_first_load` 控制的基于摄取统计信息框架调度统计信息收集。禁用此配置会跳过 UPDATE 语句的统计信息收集，同时保持加载触发的统计信息收集行为不变。
- 引入版本: v3.5.11, v4.0.4

### `enable_sync_statistics_load`

- 默认值：false
- 类型：Boolean
- 单位：-
- 是否可变：Yes
- 描述：控制查询在执行前是否等待所有统计信息加载完成。启用后，如果查询引用的表/列的统计信息尚未完全加载，查询将等待统计信息加载完成后再继续执行。这确保查询优化器能够访问最新的统计信息以生成更优的执行计划，但如果统计信息加载耗时较长，可能会增加查询延迟。禁用后，查询将不等待统计信息加载而直接执行，若统计信息缺失或过期，可能导致次优执行计划。
- 引入版本：-

### `sync_statistics_load_timeout_ms`

- 默认值：5000
- 类型：Int
- 单位：毫秒
- 是否可变：Yes
- 描述：同步等待统计信息的超时时间（当 `enable_sync_statistics_load` 启用时）。若在此时间内统计信息不可用，查询将在没有统计信息的情况下继续执行，这可能导致次优执行计划。请根据集群性能和工作负载特性将此值设置为合理的时间。
- 引入版本：v4.2.0

### `sync_statistics_load_per_query_budget_ms`

- 默认值：-1
- 类型：Int
- 单位：毫秒
- 是否可变：Yes
- 描述：当 `enable_sync_statistics_load` 启用时，单个查询同步等待统计信息的总预算。`-1` 表示使用 `sync_statistics_load_timeout_ms` 作为总预算。`0` 表示禁用统计信息同步等待。正数表示显式设置总预算。单次统计信息等待仍受 `sync_statistics_load_timeout_ms` 限制；预算耗尽后，查询将在缺少不可用统计信息的情况下继续执行。
- 引入版本：v4.2.0

### `enable_udf`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 是否启用 UDF。
- 引入版本: -

### `enable_virtual_columns`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在内表上提供 `_tablet_id_` 等虚拟列。虚拟列是在查询时计算生成的只读元数据列，不会存储。当该参数设置为 `false` 时，查询中引用虚拟列会因无法解析该列而报错。更多信息，参见 [虚拟列](../../../table_design/virtual_columns.md)。
- 引入版本: v4.2.0

### `expr_children_limit`

- 默认值: 10000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 表达式中允许的最大子表达式数量。
- 引入版本: -

### `delta_lake_scan_stats_planning_budget_ms`

- 默认值: 500
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 一个 Delta Lake 扫描在其版本的分区汇总（FE 在后台根据最近读取的版本的 add-file 构建）上计算行数，以及没有分区汇总、表也没有 ANALYZE 统计信息时为获取统计信息（行数；打开会话变量 `enable_delta_lake_column_statistics` 时还包括聚合后的列统计信息）读取其 snapshot 的 add-file 可花费的规划时间。文件以流式读取，只保留聚合结果，不保留文件列表。实际收集超过预算的 1.5 倍时放弃，扫描使用默认统计信息。预算在读取的文件和批次之间检查，不会打断单次读取：尚未进入元数据缓存的 checkpoint 或日志文件会先被完整读取，因此一次较慢的读取可能超出预算。设置为负值（如 `-1`）表示不限时；设置为 `0` 关闭该统计信息。
- 引入版本: -

### `iceberg_scan_stats_planning_budget_ms`

- 默认值: 500
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 一个 Iceberg 扫描从表元数据计算行数可花费的规划时间。在分区汇总上计数时不读取 manifest：按要判定的分区数和分区谓词数预估耗时，超过预算的不开始计算，实际超过预算的 1.5 倍时放弃，扫描改用 manifest list 计数。在 manifest list 上计数时，预估超过预算则把分区谓词留给优化器估算。设置为 `0` 时只用 manifest list 计数；负值（如 `-1`）表示不限时。
- 引入版本: -

### `connector_metadata_summary_build_queue_size`

- 默认值: 256
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: 等待线程的元数据汇总构建任务上限。超过时请求被丢弃，由之后的查询再次请求。
- 引入版本: -

### `connector_metadata_summary_build_threads`

- 默认值: 2
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: 在后台构建外表元数据汇总（Iceberg snapshot、Paimon snapshot 或 Delta Lake 版本的分区汇总，用于计算扫描的行数）的线程数，与规划扫描的线程和 ANALYZE 分开。
- 引入版本: -

### `connector_metadata_summary_memory_ratio`

- 默认值: 0.05
- 类型: Double
- 单位: -
- 是否可变: Yes
- 描述: 本 FE 上所有外表的元数据汇总按估算大小（每个分区几百字节）合计最多占用的 FE 堆内存比例。超过时淘汰最近最少使用的汇总。汇总只保存在内存中，FE 重启后重新构建。
- 引入版本: -

### `connector_metadata_summary_max_data_files_per_build`

- 默认值: 10000000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 单张外表的元数据汇总一次构建最多读取的文件条目数：Iceberg 和 Paimon 为 manifest 中的文件条目（数据文件和删除文件，包括 manifest 中记为已删除的文件），在读取任何 manifest 之前按 manifest list 统计；Delta Lake 为该版本的 add 文件，边读边统计。计数之前读取的内容不受该上限约束：Delta Lake 的日志会先回放；manifest list 不带文件数的 Iceberg 表（v1）只统计 manifest 中的存活条目。超过的表不构建汇总，并且一小时内不再尝试（调大此参数后立即重试）；其扫描在没有汇总的情况下估算。`<= 0` 表示不限制。
- 引入版本: -

### `connector_metadata_summary_max_partitions_per_table`

- 默认值: 200000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 单张外表（Hive、Iceberg、Paimon、Delta Lake）的元数据汇总最多保留的分区数。分区更多时，保留分区值最大的分区（按时间分区时即最新的分区），其余分区按一个分区列的取值合并为最多 1024 个区间，并记录每个区间的行数。该列为第一个分区列；对于 Iceberg 表，为第一个分区变换保持顺序的分区列。对于 Hive 表，最多均匀抽样读取 1000 个被合并的分区，其余分区按附近抽样分区的平均行数估算。
- 引入版本: -

### `paimon_scan_stats_planning_budget_ms`

- 默认值: 500
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 一个 Paimon 扫描在其 snapshot 的分区汇总（FE 在后台根据最近读取的 snapshot 的分区条目构建；没有分区汇总时使用 snapshot 的总行数）上计算行数，以及在无法从元数据得到行数时为获取行数规划 split 可花费的规划时间。split 规划不会被打断：超过预算的 1.5 倍才完成的结果会被丢弃，扫描使用默认统计信息。设置为负值（如 `-1`）表示不限时；设置为 `0` 关闭该统计信息。
- 引入版本: -

### `enable_hive_partition_summary`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在后台为 Hive 分区表保存分区汇总，并由优化器用它计算扫描的行数。分区汇总的刷新频率由 `hive_partition_summary_refresh_interval_sec` 控制。
- 引入版本: -

### `hive_partition_summary_refresh_interval_sec`

- 默认值: 600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: Hive 分区表的分区汇总在被使用多久之后，由访问该表的查询触发后台刷新。分区汇总保存 metastore 为每个分区记录的行数，优化器用它计算扫描的行数。仅在 `enable_hive_partition_summary` 为 `true` 时生效。Hive metastore 没有表版本，因此表的变化在刷新之后才可见。一次刷新会列出分区名，并且只读取新增的分区和最多 1000 个最近一天内创建的分区；每天会重新读取一次全部分区。刷新不读取数据文件。如果表中有分区没有记录行数，则不使用该方式计算行数。
- 引入版本: -

### `histogram_batch_insert_buffer_size`

- 默认值: 20971520
- 类型: Long
- 单位: 字节
- 是否可变: Yes
- 描述: 直方图统计信息批量插入时缓冲的 SQL 语句最大大小。此参数同时适用于 StarRocks 表和外部表。当缓冲大小将超过此值时，StarRocks 会将多列插入拆分为多个语句。单行大小超过此限制时，该行会单独插入。
- 引入版本: v4.2.0

### `histogram_buckets_size`

- 默认值: 64
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 直方图的默认 bucket 数量。
- 引入版本: -

### `histogram_max_sample_row_count`

- 默认值: 10000000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 直方图收集的最大行数。
- 引入版本: -

### `histogram_mcv_size`

- 默认值: 100
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 直方图的最常见值 (MCV) 数量。
- 引入版本: -

### `histogram_sample_ratio`

- 默认值: 0.1
- 类型: Double
- 单位: -
- 是否可变: Yes
- 描述: 直方图的采样率。
- 引入版本: -

### `http_request_allow_private_in_allowlist`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: `http_request` 函数是否可以访问白名单（`http_request_ip_allowlist` 或 `http_request_host_allowlist_regexp`）中的内网 IP 地址（例如 `10.0.0.0/8` 或 `192.168.0.0/16` 中的地址）。在安全级别 `2` 和 `3` 下生效。
- 引入版本: v4.2.0

### `http_request_host_allowlist_regexp`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: `http_request` 函数允许访问的主机名的正则表达式，多个表达式用逗号分隔，例如 `api\.example\.com,.*\.trusted\.org`。在安全级别 `3` 下，函数只能访问与其中任一表达式匹配、或 IP 地址在 `http_request_ip_allowlist` 中的主机。
- 引入版本: v4.2.0

### `http_request_ip_allowlist`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: `http_request` 函数允许访问的 IPv4 地址，多个地址用逗号分隔，例如 `203.0.113.1,198.51.100.10`。每一项都必须是合法的 IPv4 地址，否则设置失败。在安全级别 `3` 下，函数只能访问这些地址以及与 `http_request_host_allowlist_regexp` 匹配的主机。
- 引入版本: v4.2.0

### `http_request_security_level`

- 默认值: 3
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: `http_request` 函数的 SSRF（服务端请求伪造）防护级别。有效值：`1`（TRUSTED）允许所有请求，包括访问内网 IP 地址的请求。`2`（PUBLIC）拦截内网 IP 地址，允许所有公网主机。`3`（RESTRICTED）只允许访问 `http_request_ip_allowlist` 和 `http_request_host_allowlist_regexp` 设置的白名单中的主机。`4`（PARANOID）拦截所有请求。更多信息，参见 [http_request](../../../sql-reference/sql-functions/scalar-functions/http_request.md#security-configuration)。
- 引入版本: v4.2.0

### `http_request_ssl_verification_required`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否强制 `http_request` 函数校验 SSL 证书和主机名。设为 `true` 时，用户无法关闭校验，调用函数时将 `ssl_verify` 参数设为 `false` 会返回错误响应。
- 引入版本: v4.2.0

### `http_slow_request_threshold_ms`

- 默认值: 5000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 如果 HTTP 请求的响应时间超过此参数指定的值，则生成日志以跟踪此请求。
- 引入版本: v2.5.15, v3.1.5

### `lock_checker_enable_deadlock_check`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 启用后，LockChecker 线程使用 ThreadMXBean.findDeadlockedThreads() 执行 JVM 级死锁检测，并记录违规线程的堆栈跟踪。检查在 LockChecker 守护程序（其频率由 `lock_checker_interval_second` 控制）内部运行，并将详细的堆栈信息写入日志，这可能耗费 CPU 和 I/O。仅在调试实时或可重现的死锁问题时才启用此选项；在正常操作中保持启用状态可能会增加开销和日志量。
- 引入版本: v3.2.0

### `low_cardinality_threshold`

- 默认值: 255
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: 低基数字典的阈值。
- 引入版本: v3.5.0

### `materialized_view_min_refresh_interval`

- 默认值: 60
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: ASYNC 物化视图调度的最小允许刷新间隔（以秒为单位）。当以基于时间的间隔创建物化视图时，该间隔将转换为秒，并且不得小于此值；否则 CREATE/ALTER 操作将因 DDL 错误而失败。如果此值大于 0，则强制执行检查；将其设置为 0 或负值以禁用限制，这可以防止TaskManager 过度调度和因刷新过于频繁而导致 FE 内存/CPU 使用率过高。此项不适用于 `EVENT_TRIGGERED` 刷新。
- 引入版本: v3.3.0, v3.4.0, v3.5.0

### `materialized_view_refresh_ascending`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 当此项设置为 `true` 时，物化视图分区刷新将以升序分区键顺序（从最旧到最新）迭代分区。当设置为 `false`（默认）时，系统以降序（从最新到最旧）迭代。StarRocks 在列表分区和范围分区物化视图刷新逻辑中都使用此项来选择在应用分区刷新限制时要处理的分区，并计算后续 TaskRun 执行的下一个开始/结束分区边界。更改此项会改变首先刷新哪些分区以及如何导出下一个分区范围；对于范围分区物化视图，调度器会验证新的开始/结束，如果更改会创建重复边界（死循环），则会引发错误，因此请谨慎设置此项。
- 引入版本: v3.3.1, v3.4.0, v3.5.0

### `max_allowed_in_element_num_of_delete`

- 默认值: 10000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: DELETE 语句中 IN 谓词允许的最大元素数量。
- 引入版本: -

### `enable_non_primary_key_delete_warning`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 当设置为 `true` 时，对非主键 OLAP 表（明细表、聚合表、更新表）执行成功的 `DELETE` 后，StarRocks 会在 MySQL OK 包的 `info` 字段中返回一条提示，提醒用户 `DELETE` 会写入删除谓词、在 base compaction 完成前每次查询都需要 merge-on-read，并建议批量按分区删除时改用 `ALTER TABLE ... TRUNCATE PARTITION`。设置为 `false` 可关闭此提示。该提示不会改变 DELETE 的语义或执行流程，只是额外向客户端返回一段 info 字符串。详见 [DELETE](../../../sql-reference/sql-statements/table_bucket_part_index/DELETE.md)。
- 引入版本: v4.2.0

### `max_create_table_timeout_second`

- 默认值: 600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 创建表的超时时长上限。
- 引入版本: -

### `max_distribution_pruner_recursion_depth`

- 默认值: 100
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 分区剪枝器允许的最大递归深度。增加递归深度可以剪枝更多元素，但也会增加 CPU 消耗。
- 引入版本: -

### `max_partitions_in_one_batch`

- 默认值: 4096
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 批量创建分区时可创建的最大分区数。
- 引入版本: -

### `max_planner_scalar_rewrite_num`

- 默认值: 100000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 优化器可以重写标量操作符的最大次数。
- 引入版本: -

### `max_query_queue_history_slots_number`

- 默认值: 0
- 类型: Int
- 单位: 槽位
- 是否可变: Yes
- 描述: 控制每个查询队列保留多少最近释放的（历史）已分配槽位用于监控和可观察性。当 `max_query_queue_history_slots_number` 设置为 `> 0` 的值时，BaseSlotTracker 在内存队列中保留最多指定数量的最新释放的 LogicalSlot 条目，当超出限制时驱逐最旧的条目。启用此功能会导致 getSlots() 包含这些历史条目（最新的在前），允许 BaseSlotTracker 尝试使用 ConnectContext 注册槽位以获取更丰富的 ExtraMessage 数据，并允许 LogicalSlot.ConnectContextListener 将查询完成元数据附加到历史槽位。当 `max_query_queue_history_slots_number` `<= 0` 时，历史机制被禁用（不使用额外的内存）。使用合理的值来平衡可观察性和内存开销。
- 引入版本: v3.5.0

### `max_query_retry_time`

- 默认值: 2
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 上查询重试的最大次数。
- 引入版本: -

### `max_running_rollup_job_num_per_table`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 每张表可以并行运行的 rollup 作业的最大数量。
- 引入版本: -

### `max_scalar_operator_flat_children`

- 默认值: 10000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: ScalarOperator 的最大扁平子节点数。您可以设置此限制以防止优化器使用过多内存。
- 引入版本: -

### `max_scalar_operator_optimize_depth`

- 默认值: 256
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: ScalarOperator 优化可以应用的最大深度。
- 引入版本: -

### `minmax_n_max_size`

- 默认值: 10000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: [`min_n` 和 `max_n`](../../../sql-reference/sql-functions/aggregate-functions/min_n_max_n.md) 函数中 `n` 的最大值。指定的 `n` 超过该值时，查询报错。
- 引入版本: v4.2.0

### `mv_active_checker_interval_seconds`

- 默认值: 60
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 当后台 `active_checker` 线程启用时，系统会定期检测并自动重新激活因其基表（或视图）的 schema 变更或重建而变为 Inactive 的物化视图。此参数以秒为单位控制检查器线程的调度间隔。默认值由系统定义。
- 引入版本: v3.1.6

### `mv_rewrite_consider_data_layout_mode`

- 默认值: `enable`
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 控制物化视图重写在选择最佳物化视图时是否应考虑基表数据布局。有效值：
  - `disable`: 在选择候选物化视图时，从不使用数据布局标准。
  - `enable`: 仅当查询被识别为布局敏感时才使用数据布局标准。
  - `force`: 在选择最佳物化视图时始终应用数据布局标准。
  更改此项会影响 `BestMvSelector` 的行为，并可以根据物理布局是否影响计划正确性或性能来改进或扩大重写的适用性。
- 引入版本: -

### `publish_version_interval_ms`

- 默认值: 10
- 类型: Int
- 单位: 毫秒
- 是否可变: No
- 描述: 发布验证任务发出的时间间隔。
- 引入版本: -

### `query_queue_slots_estimator_strategy`

- 默认值: PBE
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 当 `enable_query_queue_v2` 为 true 时，选择用于基于队列的查询的槽位估算策略。有效值：`PBE`（基于并行度，默认值）、`MBE`（基于内存成本）和 `CBE`（基于 CPU 成本）。PBE 根据扫描并行度估算查询槽位（受 worker 数量上限）：OLAP 表使用剪枝后剩余的扫描范围数，因此只有极小的查询才会低于 worker 数；connector/外表扫描按满并行度（worker 数）处理，而不是当作单槽位查询。MBE 根据查询的内存成本除以 `query_queue_v2_mem_bytes_per_slot` 估算槽位。CBE 根据计划 CPU 成本除以 `query_queue_v2_cpu_costs_per_slot` 估算槽位。MBE 和 CBE 的单查询槽位还会被 `number_of_workers * max(1, pipeline_dop / 2)` 上限约束。为向后兼容，旧值 `MAX` 和 `MIN` 仍被接受，并按默认估算器处理；其他值会被配置校验拒绝。
- 引入版本: v3.5.0

### `query_queue_v2_concurrency_level`

- 默认值: 4
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 作为相对于默认层级 `4` 的容量层级来解释。对于默认（PBE）和基于 CPU 成本（CBE）的估算器，系统总查询槽位计算为 `number_of_workers * cores_per_worker * (query_queue_v2_concurrency_level / 4)`（来自 BackendResourceStat）。对于基于内存成本（MBE）的估算器，总槽位改为根据仓库内存预算推导。如果配置值为非正数，则视为 `4`。totalSlots 会被下限约束为至少 `number_of_workers`。增大此值会提高 totalSlots（以及并发查询容量）；在默认值 `4` 时，总容量等于 `number_of_workers * cores_per_worker`。请按集群所需并发度成比例设置。
- 引入版本: v3.3.4, v3.4.0, v3.5.0

### `query_queue_v2_cpu_costs_per_slot`

- 默认值: 1000000000
- 类型: Long
- 单位: 规划器 CPU 成本单位
- 是否可变: Yes
- 描述: 基于 CPU 成本的估算器（CBE）使用的每槽位 CPU 成本阈值，用于根据查询的计划 CPU 成本估算所需槽位数量。调度器计算槽位为 `ceil(plan_cpu_costs / query_queue_v2_cpu_costs_per_slot)`，然后将结果限制在 `[1, min(totalSlots, number_of_workers * max(1, pipeline_dop / 2))]` 范围内。非正值会被规范化为 `1`。增大此值会减少每个查询分配的槽位（有利于更少、更大槽位的查询）；减小此值会增加每个查询的槽位。
- 引入版本: v3.3.4, v3.4.0, v3.5.0

### `query_queue_v2_mem_bytes_per_slot`

- 默认值: 0
- 类型: Long
- 单位: 字节
- 是否可变: Yes
- 描述: 基于内存成本的估算器（MBE）使用的每槽位内存目标。当 `query_queue_slots_estimator_strategy` 为 `MBE` 时，总槽位根据仓库内存预算推导，单个查询的槽位根据其总内存成本除以该值估算，并被 `number_of_workers * max(1, pipeline_dop / 2)` 上限约束。如果为非正数，Query Queue V2 使用每核平均 worker 内存。
- 引入版本: -

### `query_queue_v2_num_rows_per_slot`

- 默认值: 4096
- 类型: Int
- 单位: 行
- 是否可变: Yes
- 描述: 为向后兼容 Query Queue V2 现有的序列化 / 调试输出而保留。PBE、MBE、CBE 槽位估算器均不再使用它。
- 引入版本: v3.3.4, v3.4.0, v3.5.0

### `query_queue_v2_schedule_strategy`

- 默认值: SWRR
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 选择 Query Queue V2 用于对待处理查询进行排序的调度策略。支持的值（不区分大小写）为 `SWRR` (Smooth Weighted Round Robin) - 默认值，适用于需要公平加权共享的混合/混合工作负载 - 和 `SJF` (Short Job First + Aging) - 优先处理短作业，同时使用老化机制避免饥饿。该值通过不区分大小写的枚举查找进行解析；无法识别的值将记录为错误并使用默认策略。此配置仅在 Query Queue V2 启用时影响行为，并与 V2 大小设置（如 `query_queue_v2_concurrency_level`）交互。
- 引入版本: v3.3.12, v3.4.2, v3.5.0

### `semi_sync_collect_statistic_await_seconds`

- 默认值: 30
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: DML 操作（INSERT INTO 和 INSERT OVERWRITE 语句）期间半同步统计信息收集的最大等待时间。Stream Load、Broker Load 以及已有统计信息的物化视图的增量刷新使用异步模式，不受此配置影响。如果统计信息收集时间超过此值，加载操作将继续，而不等待收集完成。此配置与 `enable_statistic_collect_on_first_load` 协同工作。
- 引入版本: v3.1

### `slow_query_analyze_threshold`

- 默认值: 5
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 查询执行时间阈值，用于触发查询反馈分析。
- 引入版本: v3.4.0

### `statistic_analyze_status_keep_second`

- 默认值: 3 * 24 * 3600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 保留收集任务历史记录的持续时间。默认值为 3 天。
- 引入版本: -

### `statistic_auto_analyze_end_time`

- 默认值: 23:59:59
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 自动收集的结束时间。取值范围：`00:00:00` - `23:59:59`。开始时间和结束时间都按秒计算并包含在采集时间段内。例如，结束时间为 `17:00:00` 时，`17:00:00` 这一秒结束前都允许采集。如果开始时间晚于结束时间，则采集时间段跨越午夜。
- 引入版本: -

### `statistic_auto_analyze_start_time`

- 默认值: 00:00:00
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 自动收集的开始时间。取值范围：`00:00:00` - `23:59:59`。开始时间和结束时间都按秒计算并包含在采集时间段内。例如，结束时间为 `17:00:00` 时，`17:00:00` 这一秒结束前都允许采集。如果开始时间晚于结束时间，则采集时间段跨越午夜。
- 引入版本: -

### `statistic_auto_collect_ratio`

- 默认值: 0.8
- 类型: Double
- 单位: -
- 是否可变: Yes
- 描述: 用于判断自动收集统计信息是否健康的阈值。如果统计信息健康度低于此阈值，将触发自动收集。
- 引入版本: -

### `statistic_auto_collect_small_table_rows`

- 默认值: 10000000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 自动收集期间，判断外部数据源（Hive、Iceberg、Hudi）中的表是否为小型表的阈值。如果表的行数小于此值，则认为该表为小型表。
- 引入版本: v3.2

### `statistic_cache_columns`

- 默认值: 100000
- 类型: Long
- 单位: -
- 是否可变: No
- 描述: 统计信息表可缓存的行数。
- 引入版本: -

### `statistic_cache_thread_pool_size`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: 用于刷新统计信息缓存的线程池大小。
- 引入版本: -

### `enable_statistic_cache_metrics`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: No
- 描述: 是否为 `CachedStatisticStorage` 持有的统计信息缓存（列、表、分区、直方图、外部表以及多列统计信息缓存）启用统计记录。
- 引入版本: v4.2.0

### `statistic_collect_interval_sec`

- 默认值: 5 * 60
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 自动收集期间检查数据更新的间隔。
- 引入版本: -

### `statistic_max_full_collect_data_size`

- 默认值: 100 * 1024 * 1024 * 1024
- 类型: Long
- 单位: 字节
- 是否可变: Yes
- 描述: 统计信息自动收集的数据大小阈值。如果总大小超过此值，则执行采样收集而不是全量收集。
- 引入版本: -

### `statistic_sample_collect_rows`

- 默认值: 200000
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 在加载触发的统计信息操作期间，用于决定 SAMPLE 和 FULL 统计信息收集之间的行数阈值。如果加载或更改的行数超过此阈值（默认 200,000），则使用 SAMPLE 统计信息收集；否则，使用 FULL 统计信息收集。此设置与 `enable_statistic_collect_on_first_load` 和 `statistic_sample_collect_ratio_threshold_of_first_load` 协同工作。
- 引入版本: -

### `statistic_update_interval_sec`

- 默认值: 24 * 60 * 60
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 统计信息缓存的更新间隔。
- 引入版本: -


### `enable_external_stats_lazy_refresh_on_replay`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 控制 Follower（以及重启恢复）在回放统计信息日志时如何刷新 Connector（外部表）统计信息缓存。设为 `true` 时，按日志中持久化的表 UUID 失效缓存，并在下次查询时惰性重新加载，从而避免在回放期间解析外部表元数据（`MetadataMgr.getTable`）——该解析可能因 Hive Metastore 或对象存储变慢而阻塞日志回放线程。设为 `false`（默认）时使用原有的主动刷新方式，保持现有行为。在该 UUID 被持久化之前写入的统计信息日志，无论该配置如何都会回退到主动刷新。

### `statistics_large_string_column_merge_threshold`

- 默认值: 0
- 类型: Long
- 单位: 字节
- 是否可变: Yes
- 描述: 默认关闭（`0`）。设为正值后，在统计信息收集的过程中，会单独生成一条 SQL 来收集声明长度超过该阈值的字符串列（`VARCHAR` / `CHAR`）的统计信息，不与其他列合并起来收集。抽样统计和全量统计都遵循该策略。这样做是为了限制单条统计 SQL 在 Exchange 阶段的内存峰值，避免长字符串列与其他列合并后进一步放大聚合算子的状态。保持为 `0` 时，所有列走原先的合并批量收集路径。注意，`STRING` 在内部会表示为最大长度的 `VARCHAR`，因此启用该配置并设置正值阈值后，`STRING` 列也可能被单独拆分出来收集。
- 引入版本: -

### `task_check_interval_second`

- 默认值: 60
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 任务后台作业执行之间的间隔。GlobalStateMgr 使用此值调度 TaskCleaner FrontendDaemon，该守护程序调用 `doTaskBackgroundJob()`；该值乘以 1000 以设置守护程序间隔（毫秒）。减小此值可使后台维护（任务清理、检查）运行更频繁并更快响应，但会增加 CPU/IO 开销；增加此值可减少开销，但会延迟清理和陈旧任务的检测。调整此值以平衡维护响应性和资源使用。
- 引入版本: v3.2.0

### `task_min_schedule_interval_s`

- 默认值: 10
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: SQL 层检查的任务调度的最小允许调度间隔（以秒为单位）。提交任务时，TaskAnalyzer 将调度周期转换为秒，如果周期小于 `task_min_schedule_interval_s`，则以 `ERR_INVALID_PARAMETER` 拒绝提交。这可以防止创建运行过于频繁的任务，并保护调度器免受高频任务的影响。如果调度没有显式开始时间，TaskAnalyzer 会将开始时间设置为当前纪元秒。
- 引入版本: v3.3.0, v3.4.0, v3.5.0

### `task_runs_dispatch_interval_ms`

- 默认值: 1000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: Leader FE 检查正在运行的 TaskRun 是否完成、并启动等待中的 TaskRun 的间隔。可通过 `ADMIN SET FRONTEND CONFIG` 修改，无需重启 FE。新间隔在当前调度周期结束后生效。减小该值可使等待中的 TaskRun 更快启动、完成状态更快更新，但会增加 FE CPU 开销；增大该值可降低开销，但会延迟启动。负值按 `1000` 处理。`0` 按 `1` 处理。
- 引入版本: -

### `task_runs_timeout_second`

- 默认值: 4 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: TaskRun 的默认执行超时（以秒为单位）。此项用作 TaskRun 执行的基线超时。如果任务运行的属性包含会话变量 `query_timeout` 或 `insert_timeout` 且具有正整数值，则运行时使用会话超时和 `task_runs_timeout_second` 之间的较大值。有效超时随后被限制为不超过配置的 `task_runs_ttl_second` 和 `task_ttl_second`。设置此项以限制任务运行的执行时间。非常大的值可能会被任务/任务运行 TTL 设置截断。
- 引入版本: -

## 导入和导出

### `auto_partition_wait_alter_finish_timeout_ms`

- 默认值: 5000
- 类型: Long
- 单位: 毫秒
- 是否可变: Yes
- 描述: 存算分离集群中，自动创建分区时等待处于 `FINISHED_REWRITING` 状态的 Schema Change 任务完成的最长时间。自动创建分区会取消与其冲突的 Schema Change 任务，但处于 `FINISHED_REWRITING` 状态的任务已完成数据重写，会自行结束，因此自动创建分区会等待其完成。实际等待时间不超过请求超时时间的一半。设为 `0` 表示不等待，自动创建分区会直接失败。
- 引入版本: v4.2.0

### `broker_load_default_timeout_second`

- 默认值: 14400
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: Broker Load 作业的超时时长。
- 引入版本: -

### `desired_max_waiting_jobs`

- 默认值: 1024
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 中待处理作业的最大数量。该数量指的是所有作业，例如表创建、加载和 schema 变更作业。如果 FE 中待处理作业的数量达到此值，FE 将拒绝新的加载请求。此参数仅对异步加载生效。从 v2.5 开始，默认值从 100 更改为 1024。
- 引入版本: -

### `disable_load_job`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 集群发生错误时是否禁用加载。这可以防止因集群错误造成的任何损失。默认值为 `FALSE`，表示不禁用加载。`TRUE` 表示禁用加载，集群处于只读状态。
- 引入版本: -

### `empty_load_as_error`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 如果没有数据加载，是否返回错误消息 "all partitions have no load data"。有效值：
  - `true`: 如果没有数据加载，系统会显示失败消息并返回错误 "all partitions have no load data"。
  - `false`: 如果没有数据加载，系统会显示成功消息并返回 OK，而不是错误。
- 引入版本: -

### `enable_file_bundling`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否为云原生表启用 File Bundling 优化。自 v4.2.1 起，该配置也作用于存算分离集群中的异步物化视图。启用此功能 (设置为 `true`) 后，系统会自动捆绑加载、Compaction 或 Publish 操作生成的数据文件，从而降低因频繁访问外部存储系统而产生的 API 成本。您还可以使用 CREATE TABLE 属性 `file_bundling` 在表级别控制此行为，或使用 CREATE MATERIALIZED VIEW 属性 `file_bundling` 在物化视图级别控制此行为。
- 引入版本: v4.0

### `enable_pipeline_routine_load`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: Routine Load 任务是否在 Pipeline 引擎上执行。启用后，每个任务在其分配的 BE 上本地执行（由该 BE 从 Kafka/Pulsar 消费数据），而非使用旧版非 Pipeline 引擎。设置为 `false`（默认）时，Routine Load 使用旧版执行路径，行为与之前完全一致。请在所有 BE 节点都升级到支持 Pipeline Load 的版本之后再开启;若部分 BE 仍为旧版本,开启后可能导致导入静默提交 0 行(旧版 BE 会忽略 Pipeline 扫描分片)。
- 引入版本: v4.2.0

### `enable_pipeline_stream_load`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 经典同步 Stream Load 是否在 Pipeline 引擎上执行，而非使用旧版非 Pipeline 引擎。设置为 `false`（默认）时，Stream Load 使用旧版执行路径，行为与之前完全一致。（Routine Load 请使用 `enable_pipeline_routine_load`。）请在所有 BE 节点都升级到支持 Pipeline Load 的版本之后再开启;若部分 BE 仍为旧版本,开启后可能导致导入静默提交 0 行(旧版 BE 会忽略 Pipeline 扫描分片)。
- 引入版本: v4.2.0

### `enable_routine_load_lag_metrics`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否收集 Routine Load Kafka 分区偏移量滞后指标。请注意，将此项设置为 `true` 将调用 Kafka API 以获取分区的最新偏移量。
- 引入版本: -

### `enable_sync_publish`

- 默认值: true
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 是否在加载事务的发布阶段同步执行应用任务。此参数仅适用于 Primary Key 表。有效值：
  - `TRUE`（默认）：应用任务在加载事务的发布阶段同步执行。这意味着只有在应用任务完成后，加载事务才会被报告为成功，并且加载的数据才能真正被查询。当任务一次加载大量数据或频繁加载数据时，将此参数设置为 `true` 可以提高查询性能和稳定性，但可能会增加加载延迟。
  - `FALSE`: 应用任务在加载事务的发布阶段异步执行。这意味着在应用任务提交后，加载事务被报告为成功，但加载的数据不能立即被查询。在这种情况下，并发查询需要等待应用任务完成或超时才能继续。当任务一次加载大量数据或频繁加载数据时，将此参数设置为 `false` 可能会影响查询性能和稳定性。
- 引入版本: v3.2.0

### `export_checker_interval_second`

- 默认值: 5
- 类型: Int
- 单位: 秒
- 是否可变: No
- 描述: 调度加载作业的时间间隔。
- 引入版本: -

### `export_max_bytes_per_be_per_task`

- 默认值: 268435456
- 类型: Long
- 单位: 字节
- 是否可变: Yes
- 描述: 单个数据卸载任务从单个 BE 导出的最大数据量。
- 引入版本: -

### `export_running_job_num_limit`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 可并行运行的数据导出任务的最大数量。
- 引入版本: -

### `export_task_default_timeout_second`

- 默认值: 2 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 数据导出任务的超时时长。
- 引入版本: -

### `export_task_pool_size`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: No
- 描述: 卸载任务线程池的大小。
- 引入版本: -

### `external_table_commit_timeout_ms`

- 默认值: 10000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 提交（发布）写入事务到 StarRocks 外部表的超时时长。默认值 `10000` 表示 10 秒超时时长。
- 引入版本: -

### `finish_transaction_default_lock_timeout_ms`

- 默认值: 1000
- 类型: Int
- 单位: 毫秒
- 是否可变: Yes
- 描述: 完成事务期间获取数据库和表锁的默认超时。
- 引入版本: v4.0.0, v3.5.8

### `history_job_keep_max_num`

- 默认值: 10000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 内存中保留的已完成或已取消 ALTER 作业的最大数量，这些作业可通过 SHOW ALTER TABLE 查看。schema 变更作业与优化作业共用一个上限，rollup 作业单独计数。超出上限时，按完成时间从早到晚删除作业，即使作业尚未超过 `history_job_keep_max_second` 设定的保留时长。以下两种情况下作业会继续保留，作业数因此可能暂时超过上限：一是正在进行的导入可能还在使用该作业变更前的 schema；二是存算分离集群中仍有集群快照依赖该作业。设为 `0` 或负数表示不限制。
- 引入版本: -

### `history_job_keep_max_second`

- 默认值: 7 * 24 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 历史作业（例如 schema 变更作业）可保留的最长时间。
- 引入版本: -

### `insert_load_default_timeout_second`

- 默认值: 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 已弃用。该参数不控制 INSERT 语句的超时时间。请使用会话变量 `insert_timeout`。
- 引入版本: -

### `label_clean_interval_second`

- 默认值: 4 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 标签清理的时间间隔。单位：秒。建议您指定较短的时间间隔，以确保可以及时清理历史标签。该值必须大于 0。小于等于 0 的值将被拒绝，`ADMIN SET FRONTEND CONFIG` 和 FE 启动时加载 `fe.conf` 均会拒绝。
- 引入版本: -

### `label_keep_max_num`

- 默认值: 1000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 在一段时间内可以保留的最大加载作业数。如果超过此数量，将删除历史作业信息。
- 引入版本: -

### `label_keep_max_second`

- 默认值: 3 * 24 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 已完成且处于 FINISHED 或 CANCELLED 状态的加载作业标签的最长保留时间（秒）。默认值为 3 天。此持续时间过后，标签将被删除。此参数适用于所有类型的加载作业。值过大会消耗大量内存。
- 引入版本: -

### `load_checker_interval_second`

- 默认值: 5
- 类型: Int
- 单位: 秒
- 是否可变: No
- 描述: 加载作业滚动处理的时间间隔。
- 引入版本: -

### `load_parallel_instance_num`

- 默认值: 1
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 控制为单个主机上的 broker 和 stream loads 创建的并行加载片段实例的数量。LoadPlanner 将此值用作每个主机的并行度，除非会话启用自适应 sink DOP；如果会话变量 `enable_adaptive_sink_dop` 为 true，则会话的 `sink_degree_of_parallelism` 将覆盖此配置。当需要 shuffle 时，此值应用于片段并行执行（扫描片段和 sink 片段并行执行实例）。当不需要 shuffle 时，它用作 sink 管道 DOP。注意：从本地文件加载被强制为单个实例（管道 DOP = 1，并行执行 = 1）以避免本地磁盘争用。增加此数字会提高每个主机的并发性和吞吐量，但可能会增加 CPU、内存和 I/O 争用。
- 引入版本: v3.2.0

### `load_straggler_wait_second`

- 默认值: 300
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: BE 副本可容忍的最大加载延迟。如果超过此值，将执行克隆以从其他副本克隆数据。
- 引入版本: -

### `loads_history_retained_days`

- 默认值: 30
- 类型: Int
- 单位: 天
- 是否可变: Yes
- 描述: 内部 `_statistics_.loads_history` 表中加载历史记录的保留天数。此值用于表创建以设置表属性 `partition_live_number`，并传递给 `TableKeeper`（最小值为 1）以确定要保留多少个每日分区。增加或减少此值可调整完成的加载作业在每日分区中保留的时间；它会影响新表创建和 keeper 的清理行为，但不会自动重新创建过去的分区。`LoadsHistorySyncer` 在管理加载历史生命周期时依赖此保留；其同步节奏由 `loads_history_sync_interval_second` 控制。
- 引入版本: v3.3.6, v3.4.0, v3.5.0

### `loads_history_sync_interval_second`

- 默认值: 60
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: LoadsHistorySyncer 用于调度从 `information_schema.loads` 到内部 `_statistics_.loads_history` 表的周期性同步的间隔（以秒为单位）。该值在构造函数中乘以 1000 以设置 FrontendDaemon 间隔。同步器跳过第一次运行（以允许表创建），并且仅导入一分钟前完成的加载；较小的值会增加 DML 和执行器负载，而较大的值会延迟历史加载记录的可用性。有关目标表的保留/分区行为，请参阅 `loads_history_retained_days`。
- 引入版本: v3.3.6, v3.4.0, v3.5.0

### `max_broker_load_job_concurrency`

- 默认值: 5
- 别名: `async_load_task_pool_size`
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: StarRocks 集群中允许的最大并发 Broker Load 作业数。此参数仅对 Broker Load 有效。此参数的值必须小于 `max_running_txn_num_per_db` 的值。从 v2.5 开始，默认值从 `10` 更改为 `5`。
- 引入版本: -

### `max_get_loads_result_count`

- 默认值: 10000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: BE 或 CN 扫描 `information_schema.loads` 时，FE 单次响应返回的最大导入记录数。当匹配的记录数超过此值时，FE 返回一页数据和一个游标，BE 或 CN 继续请求下一页直至读完所有记录；查询结果不受影响，仅改变一次扫描背后的 RPC 往返次数。分页在作业边界处切分，因此同一个导入作业的多行不会被拆到两页中，单页行数可能略微超过此值。增大此值可减少往返次数，但会增大单次响应，有超出 BE 侧 RPC 客户端消息大小上限的风险；减小此值可限制单次响应大小，代价是往返次数增多。分页仅在 BE 或 CN 版本足够新、会发送游标时生效；较旧的 BE 或 CN 仍会在单次响应中收到全部结果。
- 引入版本: -

### `max_load_initial_open_partition_number`

- 默认值: 4096
- 类型: Long
- 单位: -
- 是否可变: Yes
- 描述: 单次导入开始时最多预先打开的分区数。该值在以下两种场景作为上限生效:(1) LIST 分区表(默认全部打开);(2) RANGE 分区表通过 INSERT / Broker Load / Spark Load 导入(默认全部打开)。Stream Load 与 Routine Load 写入 RANGE 分区表时不受该上限限制,保留更保守的「最新 32」默认行为。表属性 `load_initial_open_partition_number` 优先级最高,可覆盖该值并突破此上限。从 v4.0 起,默认值从 32 调整为 4096。
- 引入版本: -

### `max_load_timeout_second`

- 默认值: 259200
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 加载作业允许的最大超时时长。如果超过此限制，加载作业将失败。此限制适用于所有类型的加载作业。
- 引入版本: -

### `max_routine_load_batch_size`

- 默认值: 4294967296
- 类型: Long
- 单位: 字节
- 是否可变: Yes
- 描述: Routine Load 任务可加载的最大数据量。
- 引入版本: -

### `max_routine_load_task_concurrent_num`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 每个 Routine Load 作业的最大并发任务数。
- 引入版本: -

### `max_routine_load_task_num_per_be`

- 默认值: 16
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 每个 BE 上的最大并发 Routine Load 任务数。从 v3.1.0 开始，此参数的默认值从 5 增加到 16，并且不再需要小于或等于 BE 静态参数 `routine_load_thread_pool_size`（已弃用）的值。
- 引入版本: -

### `max_running_txn_num_per_db`

- 默认值: 1000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: StarRocks 集群中每个数据库允许运行的最大加载事务数。默认值为 `1000`。从 v3.1 开始，默认值从 `100` 更改为 `1000`。当数据库的实际运行加载事务数超过此参数的值时，新的加载请求将不会被处理。同步加载作业的新请求将被拒绝，异步加载作业的新请求将排队。不建议您增加此参数的值，因为这会增加系统负载。
- 引入版本: -

### `max_stream_load_timeout_second`

- 默认值: 259200
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: Stream Load 作业允许的最大超时时长。
- 引入版本: -

### `max_tolerable_backend_down_num`

- 默认值: 0
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 允许的最大故障 BE 节点数。如果超过此数量，Routine Load 作业无法自动恢复。
- 引入版本: -

### `min_bytes_per_broker_scanner`

- 默认值: 67108864
- 类型: Long
- 单位: 字节
- 是否可变: Yes
- 描述: Broker Load 实例可处理的最小数据量。
- 引入版本: -

### `min_load_timeout_second`

- 默认值: 1
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 加载作业允许的最小超时时长。此限制适用于所有类型的加载作业。
- 引入版本: -

### `min_routine_load_lag_for_metrics`

- 默认值: 10000
- 类型: INT
- 单位: -
- 是否可变: Yes
- 描述: 在监控指标中显示的 Routine Load 作业的最小偏移量滞后。偏移量滞后大于此值的 Routine Load 作业将显示在指标中。
- 引入版本: -

### `period_of_auto_resume_min`

- 默认值: 5
- 类型: Int
- 单位: 分钟
- 是否可变: Yes
- 描述: Routine Load 作业自动恢复的间隔。
- 引入版本: -

### `pipe_max_consecutive_failed_task_executions`

- 默认值: 5
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: Pipe 中允许连续失败的任务执行次数上限。连续失败的任务执行次数超过该值时，Pipe 进入 `ERROR` 状态并停止导入，直到手动恢复。失败任务的每次重试都计为一次执行。有任务成功导入文件，或执行 `ALTER PIPE <pipe_name> RESUME`、`ALTER PIPE <pipe_name> { RETRY ALL | RETRY FILE '<file_name>' }` 时，计数清零。失败的任务最多重试 5 次。如果将该参数设置为大于 5 的值，重试后仍然失败的任务会被放弃：其文件被标记为 `ERROR`，可以通过 `RETRY` 重新导入，Pipe 继续导入后续文件。
- 引入版本: v4.2.1

### `prepared_transaction_default_timeout_second`

- 默认值: 86400
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 准备事务的默认超时时长。
- 引入版本: -

### `rejected_records_retained_days`

- 默认值: 7
- 类型: Int
- 单位: 天
- 是否可变: Yes
- 描述: 内部系统表 `_statistics_.rejected_records` 保留的每日分区数。该值会被传递给 `TableKeeper`（下限为 1），并在每次 keeper 调度时被反写到目标表的 `partition_live_number` 属性。当需要将拒绝行历史保留更久（用于审计或更长时间窗口的回放）或存储预算紧张时，可调整此值。该值只影响新建的每日分区及 keeper 的 TTL 对齐，不会使已被清理的分区恢复。
- 引入版本: v4.2.0

### `routine_load_default_execution_mode`

- 默认值: classic
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: 未设置作业属性 `execution_mode` 的新建 Kafka Routine Load 作业所用的执行方式。取值：`coordinated` 和 `classic`。`coordinated` 方式下，作业的每一轮在一个事务中导入有新数据的分区，由多个节点执行、FE 提交；`classic` 方式下，作业的每个任务在一个 BE 上导入部分分区。修改该参数不影响已有作业。该参数出现之前创建的作业按 `classic` 方式运行。
- 引入版本: -

### `routine_load_max_backoff_interval_second`

- 默认值: 60
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: `coordinated` 方式的 Routine Load 作业连续多轮失败后，重试前等待时间的上限。等待时间从 1 秒起随每次失败翻倍，任一轮成功后重新计算。如果失败的轮次都是超时（例如对象存储变慢时），等待时间不超过 1 秒和作业的 `max_consume_duration` 中较长的一个，并且每个超时的轮次会让之后轮次的消费时间减半，直到再有轮次成功。下一轮在这个等待时间和作业的 `load_interval` 中较长的一个过去之后开始。
- 引入版本: v4.2.1

### `routine_load_task_consume_second`

- 默认值: 15
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 集群中每个 Routine Load 任务消耗数据的最大时间。从 v3.1.0 开始，Routine Load 作业在 `job_properties` 中支持一个新的参数 `task_consume_second`。此参数适用于 Routine Load 作业中的单个加载任务，更加灵活。
- 引入版本: -

### `routine_load_task_timeout_second`

- 默认值: 60
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 集群中每个 Routine Load 任务的超时时长。从 v3.1.0 开始，Routine Load 作业在 `job_properties` 中支持一个新的参数 `task_timeout_second`。此参数适用于 Routine Load 作业中的单个加载任务，更加灵活。
- 引入版本: -

### `routine_load_unstable_threshold_second`

- 默认值: 3600
- 类型: Long
- 单位: 秒
- 是否可变: Yes
- 描述: 如果 Routine Load 作业中的任何任务滞后，则将其设置为 UNSTABLE 状态。具体来说，消耗的消息时间戳与当前时间的差值超过此阈值，并且数据源中存在未消耗的消息。
- 引入版本: -

### `spark_dpp_version`

- 默认值: 1.0.0
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 使用的 Spark 动态分区剪枝 (DPP) 版本。
- 引入版本: -

### `spark_home_default_dir`

- 默认值: `StarRocksFE.STARROCKS_HOME_DIR` + "/lib/spark2x"
- 类型: String
- 单位: -
- 是否可变: No
- 描述: Spark 客户端的根目录。
- 引入版本: -

### `spark_launcher_log_dir`

- 默认值: `sys_log_dir` + "/spark_launcher_log"
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 存储 Spark 日志文件的目录。
- 引入版本: -

### `spark_load_default_timeout_second`

- 默认值: 86400
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 每个 Spark Load 作业的超时时长。
- 引入版本: -

### `spark_load_submit_timeout_second`

- 默认值: 300
- 类型: long
- 单位: 秒
- 是否可变: No
- 描述: 提交 Spark 应用程序后等待 YARN 响应的最大时间（秒）。`SparkLauncherMonitor.LogMonitor` 将此值转换为毫秒，如果作业在 UNKNOWN/CONNECTED/SUBMITTED 状态停留时间超过此超时，它将停止监控并强制杀死 Spark 启动器进程。`SparkLoadJob` 将此配置作为默认值读取，并允许通过 `LoadStmt.SPARK_LOAD_SUBMIT_TIMEOUT` 属性进行按加载覆盖。将其设置得足够高以适应 YARN 排队延迟；设置得过低可能会中止合法排队的作业，而设置得过高可能会延迟故障处理和资源清理。
- 引入版本: v3.2.0

### `spark_resource_path`

- 默认值: 空字符串
- 类型: String
- 单位: -
- 是否可变: No
- 描述: Spark 依赖包的根目录。
- 引入版本: -

### `stream_load_default_timeout_second`

- 默认值: 600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 每个 Stream Load 作业的默认超时时长。
- 引入版本: -

### `stream_load_max_txn_num_per_be`

- 默认值: -1
- 类型: Int
- 单位: 事务数
- 是否可变: Yes
- 描述: 限制从单个 BE（后端）主机接受的并发 Stream Load 事务数。当设置为非负整数时，FrontendServiceImpl 检查 BE（按客户端 IP）的当前事务计数，如果计数 `>=` 此限制，则拒绝新的 Stream Load 开始请求。值 `< 0` 禁用限制（无限制）。此检查发生在 Stream Load 开始期间，当超出限制时可能会导致 `streamload txn num per be exceeds limit` 错误。相关的运行时行为使用 `stream_load_default_timeout_second` 作为请求超时回退。
- 引入版本: v3.3.0, v3.4.0, v3.5.0

### `stream_load_task_keep_max_num`

- 默认值: 1000
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: StreamLoadMgr 在内存中保留的 Stream Load 任务的最大数量（全局范围，跨所有数据库）。当跟踪的任务数量 (`idToStreamLoadTask`) 超过此阈值时，StreamLoadMgr 首先调用 `cleanSyncStreamLoadTasks()` 删除已完成的同步 Stream Load 任务；如果大小仍然大于此阈值的一半，它会调用 `cleanOldStreamLoadTasks(true)` 强制删除较旧或已完成的任务。增加此值可在内存中保留更多任务历史记录；减少此值可减少内存使用并使清理更具侵略性。此值仅控制内存中的保留，不影响持久化/重放的任务。
- 引入版本: v3.2.0

### `stream_load_task_keep_max_second`

- 默认值: 3 * 24 * 3600
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 已完成或取消的 Stream Load 任务的保留窗口。当任务达到最终状态且其结束时间戳早于此阈值（`currentMs - endTimeMs > stream_load_task_keep_max_second * 1000`）时，它就有资格由 `StreamLoadMgr.cleanOldStreamLoadTasks` 删除，并在加载持久化状态时被丢弃。适用于 `StreamLoadTask` 和 `StreamLoadMultiStmtTask`。如果总任务计数超过 `stream_load_task_keep_max_num`，清理可能会更早触发（同步任务由 `cleanSyncStreamLoadTasks` 优先处理）。设置此值以平衡历史/可调试性与内存使用。
- 引入版本: v3.2.0

### `stream_load_redirect_scheme`

- 默认值: http
- 类型: String
- 单位: -
- 是否可变: Yes
- 描述: FE 返回给 Stream Load 客户端的 HTTP 307 重定向 `Location` 中使用的 URI scheme，用于将客户端重定向到 BE/CN 节点。默认值 `http` 保持原有行为。设置为 `https` 可将客户端重定向到 TLS 端点（例如运行在 BE/CN HTTP 服务前面、负责 TLS 终止的 sidecar 或反向代理），从而在不要求 BE/CN HTTP 服务本身提供 TLS 的情况下，实现 Stream Load 数据传输的加密。仅接受 `http` 和 `https`（不区分大小写）；其他或空值均视为无效，此时 FE 回退为 `http` + BE 的真实 `be_http_port`（scheme 与端口一起降级，因此绝不会在明文 `http` 下使用自定义 TLS 端口）。该参数可变且按每次重定向生效，无需重启 FE。该参数仅影响 Stream Load 重定向；FE leader 重定向不受影响。通常与 `stream_load_redirect_port` 配合使用。
- 引入版本: -

### `stream_load_redirect_port`

- 默认值: 0
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: FE 返回给 Stream Load 客户端的 HTTP 307 重定向 `Location` 中使用的端口。默认值 `0` 表示 FE 使用 BE 的真实 `be_http_port`（原有行为）。设置为 `1`–`65535` 范围内的有效 TCP 端口，可将客户端重定向到负责 TLS 终止并转发到 BE/CN HTTP 端口的 sidecar/代理端口。任何超出范围的值（负数或大于 `65535`）都被视为无效；此时 FE 会同时将 scheme 和端口回退为 `http` + BE 的真实 `be_http_port`（二者一起降级，因此绝不会向明文的 BE 端口发送 HTTPS）。通常与 `stream_load_redirect_scheme = https` 配合使用。
- 引入版本: -

### `stream_load_redirect_honor_forwarded_proto`

- 默认值: false
- 类型: Boolean
- 单位: -
- 是否可变: Yes
- 描述: 当设置为 `true` 时，若入站请求包含 `X-Forwarded-Proto` 头，FE 将根据该头推导 Stream Load 重定向的 scheme，从而按请求覆盖 `stream_load_redirect_scheme`。这使重定向具有“scheme 保持”特性：通过 TLS 终止代理（会设置 `X-Forwarded-Proto: https`）以 HTTPS 到达 FE 的客户端会被重定向到 `https`，而明文客户端会被重定向到 `http`，二者无需集群级设置即可共存。当为 `false`（默认）或请求不含该头时，仍按原有方式使用 `stream_load_redirect_scheme`（完全向后兼容）。仅识别 `http`/`https`（不区分大小写）；若为逗号分隔的链，则取最左侧（最初客户端）的值。端口解析逻辑不变。
- 引入版本: -

### `transaction_clean_interval_second`

- 默认值: 30
- 类型: Int
- 单位: 秒
- 是否可变: No
- 描述: 已完成事务清理的时间间隔。单位：秒。建议您指定较短的时间间隔，以确保可以及时清理已完成的事务。
- 引入版本: -

### `transaction_stream_load_coordinator_cache_capacity`

- 默认值: 4096
- 类型: Int
- 单位: -
- 是否可变: Yes
- 描述: 存储事务标签到协调器节点映射的缓存容量。
- 引入版本: -

### `transaction_stream_load_coordinator_cache_expire_seconds`

- 默认值: 900
- 类型: Int
- 单位: 秒
- 是否可变: Yes
- 描述: 在协调器映射被驱逐（TTL）之前，在缓存中保留的时间。
- 引入版本: -

### `yarn_client_path`

- 默认值: `StarRocksFE.STARROCKS_HOME_DIR` + "/lib/yarn-client/hadoop/bin/yarn"
- 类型: String
- 单位: -
- 是否可变: No
- 描述: Yarn 客户端包的根目录。
- 引入版本: -

### `yarn_config_dir`

- 默认值: `StarRocksFE.STARROCKS_HOME_DIR` + "/lib/yarn-config"
- 类型: String
- 单位: -
- 是否可变: No
- 描述: 存储 Yarn 配置文件的目录。
- 引入版本: -
