---
displayed_sidebar: docs
description: "StarRocks 4.0 版本说明：DECIMAL256 类型、存算分离集群的 File Bundling、多表写写事务、Iceberg Compaction 及隐藏……"
---

# StarRocks version 4.0

:::warning
**降级说明**

- 将 StarRocks 升级到 v4.0 后，请勿 NOT 直接降级到 v3.5.0 和 v3.5.1，否则会导致元数据不兼容及 FE 崩溃。您必须将集群降级到 v3.5.2 或更高版本才能避免这些问题。
- 在将集群从 v4.0.2 降级到 v4.0.1、v4.0.0 以及 v3.5.2~v3.5.10 之前，请执行以下语句：

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=false;
  ```

  将集群升级回 v4.0.2 及更高版本后，请执行以下语句：

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=true;
  ```
:::

## 4.0.18 {/* #4018 */}

发布日期：2026 年 11 月 13 日

### 功能优化 {/* #improvements */}

- 通过在 delete vector loader 中缓存 base-version 元数据并在 metacache 命中时跳过 `TabletMetadataPB` 深拷贝，减少了存算分离下 Primary Key Compaction 中的元数据拷贝。[#71905](https://github.com/StarRocks/starrocks/pull/71905) [#73071](https://github.com/StarRocks/starrocks/pull/73071)
- 将 StarMgr 和 Starlet 升级到 v4.0.10。[#81507](https://github.com/StarRocks/starrocks/pull/81507)
- 将 FE 的 ZooKeeper 依赖升级到 3.9.6，以修复 CVE-2026-59739、CVE-2026-59969 和 CVE-2026-79993。[#81292](https://github.com/StarRocks/starrocks/pull/81292)
- 缓冲的直通 chunk 现在会计入查询和进程内存。[#80910](https://github.com/StarRocks/starrocks/pull/80910)
- Lake Compaction 的读缓冲区现在受到每个 worker 内存预算的限制。[#80229](https://github.com/StarRocks/starrocks/pull/80229)
- 现在会限制每次批量 `getShardInfo` 调用的分片数量。[#81197](https://github.com/StarRocks/starrocks/pull/81197)
- 现在会限制 Primary Key Compaction 中 Level `-1` rowset 的选择数量。[#80471](https://github.com/StarRocks/starrocks/pull/80471)

### Bug 修复 {/* #bug-fixes */}

修复了以下问题：

- 直通 exchange 在接收端已取消后仍持续追加 chunk，以及在 `PassThroughChannel` 上出现 use-after-free 问题。[#76603](https://github.com/StarRocks/starrocks/pull/76603) [#77088](https://github.com/StarRocks/starrocks/pull/77088)
- 当触发 force-inline 限制时，含有多个重复使用 CTE 的查询会因 `no executable plan for this sql` 失败；且在两个不同名称下输出同一列的 force-reused CTE 可能导致 BE 崩溃。[#77018](https://github.com/StarRocks/starrocks/pull/77018) [#80158](https://github.com/StarRocks/starrocks/pull/80158)
- 现在会拒绝按 `DISTINCT` 丢弃的列进行 `SELECT DISTINCT` 排序。[#77217](https://github.com/StarRocks/starrocks/pull/77217)
- 分区裁剪问题：在使用推导出的分区谓词进行裁剪时，NULL 分区被错误丢弃；对分区键的 `IS NULL` 查找使用了类型最小值而非更小的值。[#77596](https://github.com/StarRocks/starrocks/pull/77596) [#79257](https://github.com/StarRocks/starrocks/pull/79257)
- Planner 在以下情况下失败：对没有父 tuple 的 slot 进行处理时、在 TopN 过滤器探测无列 slot 的 order-by 提示时、在 scalar shuttle 中遇到未注册的 dict operator 时，以及在对 `VARBINARY` 列进行相等性过滤时。[#78050](https://github.com/StarRocks/starrocks/pull/78050) [#78527](https://github.com/StarRocks/starrocks/pull/78527) [#79310](https://github.com/StarRocks/starrocks/pull/79310) [#81310](https://github.com/StarRocks/starrocks/pull/81310)
- 全局字典问题：快速 schema change 后字典未失效、派生字典被错误折叠、宽松字典按有符号字节顺序合并，以及当 skew join v2 替换 shuffle exchange 时全局字典表达式丢失。[#78599](https://github.com/StarRocks/starrocks/pull/78599) [#78633](https://github.com/StarRocks/starrocks/pull/78633) [#78659](https://github.com/StarRocks/starrocks/pull/78659) [#78672](https://github.com/StarRocks/starrocks/pull/78672)
- BE 在以下情况下会异常终止：向量搜索查询向量超出范围时、对 `PERCENTILE` 值进行 `DISTINCT` 聚合时、JSON 数值超过 `INT64_MAX` 时，以及 `array_generate` 范围过大无法容纳时。现在这些情况会被拒绝或正确处理而不再导致异常终止。[#78658](https://github.com/StarRocks/starrocks/pull/78658) [#78795](https://github.com/StarRocks/starrocks/pull/78795) [#78969](https://github.com/StarRocks/starrocks/pull/78969) [#80205](https://github.com/StarRocks/starrocks/pull/80205)
- Driver 的分区方式未能与 `EXCEPT`/`INTERSECT` 及 Hash Join 的输入对齐，发送端已对齐的 Bucket Shuffle Join 输入被重新分区，并且 bucket 属性没有随 Pipeline 源的分区类型一起传递。[#78920](https://github.com/StarRocks/starrocks/pull/78920) [#79769](https://github.com/StarRocks/starrocks/pull/79769) [#80099](https://github.com/StarRocks/starrocks/pull/80099)
- 当向量索引 rowset 报告负数 `data_disk_size` 时，Compaction 会因 SIGFPE 崩溃。[#78959](https://github.com/StarRocks/starrocks/pull/78959)
- 现在会拒绝 ASOF JOIN 中未比较两侧的时态条件。[#79049](https://github.com/StarRocks/starrocks/pull/79049)
- skew-join 盐值表的 `generate_series` 参数顺序错误。[#79268](https://github.com/StarRocks/starrocks/pull/79268)
- 落盘（Spill）相关问题：失败的落盘追加或分区拆分被丢失、当落盘通道已关闭时仍运行排队中的落盘数据任务、spiller 的 flush-all 回调可能被执行两次，以及可落盘的聚合源未对已释放的 spiller 进行防护。[#79457](https://github.com/StarRocks/starrocks/pull/79457) [#80252](https://github.com/StarRocks/starrocks/pull/80252) [#81134](https://github.com/StarRocks/starrocks/pull/81134) [#81199](https://github.com/StarRocks/starrocks/pull/81199)
- 聚合的 Struct 字段在 `GROUP BY` 检查中被拒绝。[#79649](https://github.com/StarRocks/starrocks/pull/79649)
- 当 Java UDAF 的 merge 无法包装其状态时，返回了 NULL 而不是报错。[#80098](https://github.com/StarRocks/starrocks/pull/80098)
- Flat JSON 相关问题：Compaction 在推导读取布局时未能保留标量扁平 JSON 子列，导致每次 Compaction 都会将扁平 JSON 合并回完整 JSON；此外路径推导 trie 没有大小限制，导致在键名即为数据的情况下导入 JSON 速度缓慢且内存占用高。[#80295](https://github.com/StarRocks/starrocks/pull/80295) [#80316](https://github.com/StarRocks/starrocks/pull/80316)
- 对 `append_selective_to` 的断言比较了列大小不一致的 selection。[#80324](https://github.com/StarRocks/starrocks/pull/80324)
- `tokenize()` 在常量参数下只返回一行，而不是每个输入行返回一行。[#80337](https://github.com/StarRocks/starrocks/pull/80337)
- 归档到 `task_run_history` 的任务运行定义中的凭据现在会被脱敏。[#80447](https://github.com/StarRocks/starrocks/pull/80447)
- 单列 LIST 分区列的 `MIN` 和 `MAX` 是从分区定义中读取的，可能返回一个任何行都不包含的值。此前的结果是错误的，因此升级后结果会发生变化。[#80558](https://github.com/StarRocks/starrocks/pull/80558)
- 当扫描谓词构建器折叠掉对被扫描列的唯一合取条件（例如 `WHERE b > 'X' OR c NOT IN ('Y', NULL)`）时，查询会失败或导致 BE 崩溃。[#80572](https://github.com/StarRocks/starrocks/pull/80572)
- Iceberg REST catalog 的 User Agent 现在不再依赖 `NodeMgr` 构建，从而修复了在 checkpoint 线程上出现的 NPE 问题。[#80660](https://github.com/StarRocks/starrocks/pull/80660)
- 带有 decimal 键的 `map_agg` 会导致 BE 异常终止。[#80673](https://github.com/StarRocks/starrocks/pull/80673)
- 将常量 JSON 或 VARIANT 值转换为 MAP 时返回了单行列，导致诸如 `count()` 之类的聚合在其上计算得到错误的值，且对其进行过滤可能导致 BE 异常终止。此前的结果是错误的，因此升级后结果会发生变化。[#80679](https://github.com/StarRocks/starrocks/pull/80679)
- 开启 JSON 子字段裁剪（默认开启）时，针对扁平 JSON 列上 `j->'$'` 的函数在每一行都返回了 NULL。此前的结果是错误的，因此升级后结果会发生变化。[#80772](https://github.com/StarRocks/starrocks/pull/80772)
- brpc 的 future 超时约定被破坏，导致每个 EXPORT 在启动后不久就被取消。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- 在 agg-state 组合器批量销毁时存在内存泄漏问题，以及 min/max runtime filter 边界存在数据竞争问题。[#81054](https://github.com/StarRocks/starrocks/pull/81054) [#81138](https://github.com/StarRocks/starrocks/pull/81138)
- Iceberg 相关问题：equality delete 未限定在对应分区范围内，存在多个读取正确性问题（未知的 transform、ORC 字段 id、提升后的边界值、未知类型、默认值），后续的读取问题（`SHOW CREATE TABLE` 中未知的 transform、`TIME`/`TIMESTAMPTZ` 默认值、缺失的结构体子字段、对默认列的过滤条件），对具有分区演进的表进行读取和插入，以及没有写入默认值的列未被写入为 NULL。[#81139](https://github.com/StarRocks/starrocks/pull/81139) [#81257](https://github.com/StarRocks/starrocks/pull/81257) [#81311](https://github.com/StarRocks/starrocks/pull/81311) [#81401](https://github.com/StarRocks/starrocks/pull/81401) [#81362](https://github.com/StarRocks/starrocks/pull/81362)
- 物化视图（MV）刷新问题：当受已删除基表分区影响的 MV 分区落入后续刷新批次或超出部分刷新范围时未被刷新；并且在 MV 的版本映射被重置后（例如因失活、重建基表或 `REFRESH ON_CHANGE`），覆盖已清空基表分区的 MV 分区未被刷新。此类 MV 可能保留过期数据行，下一次刷新会予以修正。[#81187](https://github.com/StarRocks/starrocks/pull/81187) [#81192](https://github.com/StarRocks/starrocks/pull/81192)
- 存算分离主键表恢复问题：同一次发布中的其他查找仍然读取了恢复过程丢弃的 delete vector；主键不一致情况下，多语句事务的批量应用未被恢复；由 Compaction 继承的 del 文件在恢复后被重放。这些问题可能导致同一主键存在两行有效数据。[#81204](https://github.com/StarRocks/starrocks/pull/81204) [#81206](https://github.com/StarRocks/starrocks/pull/81206) [#81250](https://github.com/StarRocks/starrocks/pull/81250)
- `bool_or` 在合并时未正确处理其中间列中的 NULL 值，例如在强制进行聚合落盘时。[#81237](https://github.com/StarRocks/starrocks/pull/81237)
- Trino `TIMESTAMP WITH TIME ZONE` 字面量的时区方向被颠倒。此前的结果是错误的，因此升级后结果会发生变化。[#81256](https://github.com/StarRocks/starrocks/pull/81256)
- 激活失败时 `Can not active materialized view` 消息丢失。[#81258](https://github.com/StarRocks/starrocks/pull/81258)
- 将 double 或 float 转换为 `CAST` 的 `DECIMAL` 在 aarch64 上返回的末位数字与 x86 上不同。升级后 aarch64 上的结果会发生变化。[#81261](https://github.com/StarRocks/starrocks/pull/81261)
- 当结果超出 `DATETIME` 范围时，`convert_tz` 返回了无效值。现在会返回 NULL，因此升级后结果会发生变化。[#81264](https://github.com/StarRocks/starrocks/pull/81264)
- 当存算分离 schema change 交换索引时，由于 `lastSchemaUpdateTime` 更新得太晚，并发查询未能重新生成计划。[#81363](https://github.com/StarRocks/starrocks/pull/81363)
- 在 Ranger 服务定义中，`SELECT` 无法在视图和物化视图上进行授权。[#81400](https://github.com/StarRocks/starrocks/pull/81400)
- `UnionToValuesRule` 在合并 union 时忽略了值输出的顺序。[#81420](https://github.com/StarRocks/starrocks/pull/81420)

## 4.0.17 {/* #4017 */}

发布日期：2026 年 10 月 24 日

### 行为变更 {/* #behavior-changes */}

- BE `/varz` 端点、`information_schema.be_configs`、FE `ADMIN SHOW FRONTEND CONFIG` 输出和 `/variable` 端点、BE HTTP 请求日志，以及 BE `/api/update_config`、BE `/api/_set_config` 和 `ADMIN SET FRONTEND CONFIG` 回显的值中，凭证信息现已被脱敏处理。[#80040](https://github.com/StarRocks/starrocks/pull/80040) [#80097](https://github.com/StarRocks/starrocks/pull/80097) [#80203](https://github.com/StarRocks/starrocks/pull/80203) [#80280](https://github.com/StarRocks/starrocks/pull/80280) [#80444](https://github.com/StarRocks/starrocks/pull/80444) [#80492](https://github.com/StarRocks/starrocks/pull/80492)
- HTTP 层记录的请求 URI 中不再写入敏感的查询参数，并且请求 URI 使用与提供服务的 action 相同的查询解析器进行净化处理。[#80515](https://github.com/StarRocks/starrocks/pull/80515) [#80461](https://github.com/StarRocks/starrocks/pull/80461)
- FE Web 控制台中显示的值（共享表渲染器、`/query`、`/system`，以及管理员和主机提供的值）现在都经过 HTML 编码，并且 `/system` 页面会查找原始的 proc 路径。[#80565](https://github.com/StarRocks/starrocks/pull/80565) [#80582](https://github.com/StarRocks/starrocks/pull/80582) [#80639](https://github.com/StarRocks/starrocks/pull/80639) [#80648](https://github.com/StarRocks/starrocks/pull/80648) [#80656](https://github.com/StarRocks/starrocks/pull/80656)
- FE `/dump`、`/dump_starmgr` 和 `/service_id` 端点现在会进行管理员权限检查。[#80701](https://github.com/StarRocks/starrocks/pull/80701) [#80749](https://github.com/StarRocks/starrocks/pull/80749)
- `lookup_string` 现在以调用者身份运行其内部查询，并对其参数进行转义处理，以防止 SQL 注入。[#79959](https://github.com/StarRocks/starrocks/pull/79959) [#79991](https://github.com/StarRocks/starrocks/pull/79991)
- tablet 元数据转储端点 `/api/cloudnative/dump_tablet_metadata` 现仅限于所选 CN 本地缓存中已存在的元数据。[#78449](https://github.com/StarRocks/starrocks/pull/78449)
- BE 配置项 `spill_max_dir_bytes_ratio` 的默认值从 `0.8` 降低为 `0.5`，因此在与 `storage_root_path` 共用磁盘时，落盘数据被限制为磁盘容量的 50%。[#80189](https://github.com/StarRocks/starrocks/pull/80189)
- 显式 `CAST(x AS CHAR(N))` 现在会将结果截断为前 `N` 个字符，与 MySQL 保持一致。[#75909](https://github.com/StarRocks/starrocks/pull/75909)
- `yearweek(str_to_date('0000-01-00', '%Y-%m-%d'))` 以及其他月份或日期为零的类似输入，现在会返回 `NULL`，而不是在 ASAN/调试构建中导致 BE 崩溃。[#78358](https://github.com/StarRocks/starrocks/pull/78358)
- 当 `SHOW` 语句的 `LIMIT` 偏移量超出结果末尾时，现在会返回零行数据。[#79764](https://github.com/StarRocks/starrocks/pull/79764)
- `SHOW ALTER TABLE OPTIMIZE ... ORDER BY` 现在根据其自身结果的列进行解析，而不是根据 `SHOW ALTER TABLE COLUMN` 的列。[#79687](https://github.com/StarRocks/starrocks/pull/79687)
- 基于 proc 目录的 `SHOW` 语句现在会检查每一行的宽度是否与列标题匹配。[#79619](https://github.com/StarRocks/starrocks/pull/79619)
- `sys.fe_memory_usage` 现在通过在查询时收集内存使用情况来填充，而不是读取一个空的映射表。[#79809](https://github.com/StarRocks/starrocks/pull/79809)
- `COM_STMT_CLOSE` 现在以小端序读取语句 ID，因此已关闭的预处理语句会从连接中被释放，而不是被保留。[#79860](https://github.com/StarRocks/starrocks/pull/79860)
- 通过 `SET_VAR` hint 设置的 `custom_query_id` 现在会被记录到审计日志中。[#79871](https://github.com/StarRocks/starrocks/pull/79871)
- `NOT` 已禁用 NGRAMBF 下推，因此 `NOT LIKE` 不会再丢弃满足谓词条件的分页。[#79243](https://github.com/StarRocks/starrocks/pull/79243)
- 事务型 Stream Load 端点现在会拒绝非布尔值的 `partial_update` 请求头，而不是将其当作 `false` 处理。[#79350](https://github.com/StarRocks/starrocks/pull/79350)
- 非正数的 `compact_threads` 值现在会被拒绝，而不是导致 CN 崩溃。[#79641](https://github.com/StarRocks/starrocks/pull/79641)
- 删除主键表 tablet 不再会增加 `primary_key_table_error_state_total` 的计数。[#79558](https://github.com/StarRocks/starrocks/pull/79558)
- 使用 `enable_short_circuit` 时，若点查询的 `IN` 列表中重复出现某个键，现在只会返回一次该行数据。[#80318](https://github.com/StarRocks/starrocks/pull/80318)
- 当列类型发生变更时，不受支持类型的 Bloom filter 列现在会被直接拒绝，而不是在之后导致 schema change 失败。[#80871](https://github.com/StarRocks/starrocks/pull/80871)
- 现在，当某个表的分析任务失败后，分析作业会继续收集其余表的信息，而不是在首次失败时就终止本轮操作。[#81028](https://github.com/StarRocks/starrocks/pull/81028)
- 物化视图（MV）行为变更：`lastRefreshTime` 在重放时会被记录而不是重新计算；版本映射修复不再因物理分区 id 查找而被跳过；list 分区漂移现在与实际表进行比较；在基表分区被删除后仍然存在的 MV 分区会被刷新；刷新过程中会忽略旧版 MV 任务 `postRun`；自适应分区刷新现已支持 cloud 内表。[#78467](https://github.com/StarRocks/starrocks/pull/78467) [#78469](https://github.com/StarRocks/starrocks/pull/78469) [#78470](https://github.com/StarRocks/starrocks/pull/78470) [#79057](https://github.com/StarRocks/starrocks/pull/79057) [#79943](https://github.com/StarRocks/starrocks/pull/79943) [#80270](https://github.com/StarRocks/starrocks/pull/80270)
- GCS Broker Load 现在支持与 gcs-connector 3.x 配合使用内联服务账号密钥。[#78649](https://github.com/StarRocks/starrocks/pull/78649)
- 失败的多表事务型 Stream Load 提交现在能正确报告其错误。[#80351](https://github.com/StarRocks/starrocks/pull/80351)
- LDAP 组 provider 在 FE 重启后以及 Active Directory 返回 referrals 时仍可正常使用。[#80361](https://github.com/StarRocks/starrocks/pull/80361)
- 损坏的 Ranger 审计配置不再导致 catalog 访问失败，且 FE 现已附带 Solr 审计所需的 ZooKeeper 类。[#81075](https://github.com/StarRocks/starrocks/pull/81075) [#77294](https://github.com/StarRocks/starrocks/pull/77294)
- 独立的向量索引文件现在会在 rowset 迁移期间被复制。[#80391](https://github.com/StarRocks/starrocks/pull/80391)
- 当 `datacache_block_buffer_enable` 为 `false` 时，对端缓存数据现在会被复制到输出中，且无论淘汰概率如何，写入空闲空间的内存缓存写操作都会被接受。[#80438](https://github.com/StarRocks/starrocks/pull/80438) [#80542](https://github.com/StarRocks/starrocks/pull/80542)
- 当来源数超过 32,767 个时，主键表 Compaction 不再导致行来源掩码溢出。[#80472](https://github.com/StarRocks/starrocks/pull/80472)
- 内部统计 DML 现在绑定自己的上下文，因此在 external catalog 会话中执行 `DROP STATS` 不再报告 `Unknown database '_statistics_'`。[#80473](https://github.com/StarRocks/starrocks/pull/80473)
- 现在会在实例化驱动程序和算子之前预留驱动程序容量，因此超出限制的 fragment 会在分配它们之前被拒绝。[#80495](https://github.com/StarRocks/starrocks/pull/80495)
- 当可见的 DELETE 事务被应用时，`hasDelete` 现在会被恢复。[#80592](https://github.com/StarRocks/starrocks/pull/80592)
- FE 的 brpc 客户端现在使用 `com.starrocks:jprotobuf-rpc-core`，因此 `OutOfMemoryError` 不再导致事件循环死锁，也不会使 `exec_plan_fragment` 请求等待到完整超时时间。[#80684](https://github.com/StarRocks/starrocks/pull/80684)
- 互相依赖的重量级表达式不再被下推。[#80710](https://github.com/StarRocks/starrocks/pull/80710)
- `/greplog` 现在支持带年份前缀的 glog 条目。[#80990](https://github.com/StarRocks/starrocks/pull/80990)

### 改进 {/* #improvements-1 */}

- 现在表可以选择退出自动统计信息收集。[#81027](https://github.com/StarRocks/starrocks/pull/81027)
- 现在一个 fragment 的 plan 只会针对其所有实例请求序列化一次（all）。[#80716](https://github.com/StarRocks/starrocks/pull/80716)

### Bug 修复 {/* #bug-fixes-1 */}

修复了以下问题：

- 物化视图刷新问题：Paimon 中的分区缓存未对表进行区分，导致 MV 刷新涉及多个表时产生错误结果。[#61763](https://github.com/StarRocks/starrocks/pull/61763)
- 涉及 MV 版本映射、基表分区频繁变动、批量刷新、失活日志记录、任务调度、锁超时、存算分离模式下基表分区版本以及 `TRUE` 透明改写、归档任务运行历史等方面的物化视图问题。[#79945](https://github.com/StarRocks/starrocks/pull/79945) [#80893](https://github.com/StarRocks/starrocks/pull/80893) [#80944](https://github.com/StarRocks/starrocks/pull/80944) [#81030](https://github.com/StarRocks/starrocks/pull/81030) [#81033](https://github.com/StarRocks/starrocks/pull/81033) [#81034](https://github.com/StarRocks/starrocks/pull/81034) [#81036](https://github.com/StarRocks/starrocks/pull/81036) [#81088](https://github.com/StarRocks/starrocks/pull/81088)
- 由于 MV 改写在投影中遗留了一个聚合，查询可能会因 `Vectorized engine does not support the operator, node_type: 0` 而失败。[#79611](https://github.com/StarRocks/starrocks/pull/79611)
- 元数据锁竞争以及优化器、`ALTER VIEW`、`INSERT OVERWRITE`、MV 刷新和其他 FE 元数据路径中存在的缺口。[#80784](https://github.com/StarRocks/starrocks/pull/80784) [#80786](https://github.com/StarRocks/starrocks/pull/80786) [#80891](https://github.com/StarRocks/starrocks/pull/80891) [#80892](https://github.com/StarRocks/starrocks/pull/80892) [#80943](https://github.com/StarRocks/starrocks/pull/80943) [#81037](https://github.com/StarRocks/starrocks/pull/81037)
- 启用 Ranger 鉴权后，由于数据库级读锁导致 `information_schema.views` 查询失败。[#78344](https://github.com/StarRocks/starrocks/pull/78344)
- 主键表列校验未能考虑生成列的情况。[#69054](https://github.com/StarRocks/starrocks/pull/69054)
- Iceberg 相关问题：decimal manifest 边界现在采用最小长度的二进制补码形式进行编码；当 SQL 方言为 Trino 时会保留时间旅行功能；表缓存刷新不再覆盖并发的失效操作；元数据缓存执行器和 REST catalog 会在关闭时被正确关闭；列出过程中被删除的嵌套 REST 命名空间现在会被跳过。[#78456](https://github.com/StarRocks/starrocks/pull/78456) [#79171](https://github.com/StarRocks/starrocks/pull/79171) [#79968](https://github.com/StarRocks/starrocks/pull/79968) [#80598](https://github.com/StarRocks/starrocks/pull/80598) [#80712](https://github.com/StarRocks/starrocks/pull/80712) [#80846](https://github.com/StarRocks/starrocks/pull/80846)
- Hive 相关问题：`INSERT` 不再遗漏源行，`SELECT *` 不再丢弃资源映射的 Hive 列。[#81032](https://github.com/StarRocks/starrocks/pull/81032)
- Parquet、ORC 和 CSV 读取路径中的数据驱动分配现在受查询内存限制约束。[#78573](https://github.com/StarRocks/starrocks/pull/78573)
- Parquet 嵌套类型在模式解析、推断、写入器和读取器中的边界情况，以及在具有无符号 `char` 的平台上 ORC `TINYINT` 的最小/最大统计信息问题。[#80085](https://github.com/StarRocks/starrocks/pull/80085) [#81086](https://github.com/StarRocks/starrocks/pull/81086)
- 当设置了 `enclose` 或 `escape` 时，CSV 文件不再被拆分为字节范围。[#80386](https://github.com/StarRocks/starrocks/pull/80386)
- 导出为 CSV 时，`INSERT INTO FILES` 现在允许输出列名重复。[#79897](https://github.com/StarRocks/starrocks/pull/79897)
- 当源分区在提交时已不存在，`INSERT OVERWRITE` 现在会报告明确的错误。[#79902](https://github.com/StarRocks/starrocks/pull/79902)
- JSON 扩展列不再注册到共享的 catalog 表中，此前该问题可能导致 BE 崩溃并在 `INSERT ... SELECT` 和 MV 刷新期间损坏 catalog 状态。[#78611](https://github.com/StarRocks/starrocks/pull/78611)
- 当存算分离模式下的事务日志读取遇到损坏时，损坏的本地缓存现在会被丢弃。[#78733](https://github.com/StarRocks/starrocks/pull/78733)
- GTID 和分区版本纪元现在只在 leader FE 上生成。[#78799](https://github.com/StarRocks/starrocks/pull/78799)
- 远程读取失败后的共享缓冲区复用问题，以及缓存淘汰时的文件系统连接问题。[#79965](https://github.com/StarRocks/starrocks/pull/79965) [#80087](https://github.com/StarRocks/starrocks/pull/80087)
- BE 或 CN 崩溃及挂起问题：被取消的可落盘哈希连接探测、因被取消而导致 BE 无法退出的导入落盘合并任务、带有仅为 null 常量 group-by key 的 `CUBE`、BE 启动失败时的 `MemSpaceMonitor`、`convert_hash_set_to_chunk` 读取溢出、哈希连接分区超出 32 位二进制偏移量上限、本地交换中丢失的 sink 唤醒、主键表 `get_compaction_status` 竞争，以及泄漏的 `MultiGet` 索引块迭代器。[#79085](https://github.com/StarRocks/starrocks/pull/79085) [#79360](https://github.com/StarRocks/starrocks/pull/79360) [#79499](https://github.com/StarRocks/starrocks/pull/79499) [#79691](https://github.com/StarRocks/starrocks/pull/79691) [#80709](https://github.com/StarRocks/starrocks/pull/80709) [#80489](https://github.com/StarRocks/starrocks/pull/80489) [#80547](https://github.com/StarRocks/starrocks/pull/80547) [#80167](https://github.com/StarRocks/starrocks/pull/80167) [#79380](https://github.com/StarRocks/starrocks/pull/79380)
- `EvHttpServer` 在关闭时会关闭不相关的文件描述符。[#79699](https://github.com/StarRocks/starrocks/pull/79699)
- 现在 memtable 只将其收到的行计入行数限制。[#79705](https://github.com/StarRocks/starrocks/pull/79705)
- `QueryCumulativeCpuTime` 和 `QuerySpillBytes` 曾按每个 fragment 实例计数一次。[#79774](https://github.com/StarRocks/starrocks/pull/79774)
- 主键表的去重改写不再丢弃其他聚合。[#79895](https://github.com/StarRocks/starrocks/pull/79895)
- 外连接会被转换，并且在存在 NULL 拒绝、`LIMIT`、top-n、窗口和 `ASOF` join、join 重排序的情况下，能够正确保留过滤器和 join 谓词。[#79974](https://github.com/StarRocks/starrocks/pull/79974) [#80303](https://github.com/StarRocks/starrocks/pull/80303) [#80510](https://github.com/StarRocks/starrocks/pull/80510) [#80511](https://github.com/StarRocks/starrocks/pull/80511)
- NULL 透传的 runtime filter 不再被下推到置空分组键的 `RepeatNode` 之下。[#80051](https://github.com/StarRocks/starrocks/pull/80051)
- 现在在发布分析结果 chunk 之前会先检查窗口函数错误。[#81022](https://github.com/StarRocks/starrocks/pull/81022)
- join 和范围谓词的基数估计。[#80242](https://github.com/StarRocks/starrocks/pull/80242)
- 统计信息相关问题：未加载或失败的统计信息不再被缓存为无统计信息，`AnalyzeMgr.clearStalePartitionStats` 在没有表需要清理时不再抛出 `IllegalStateException`，并且由 connector 查询触发的 analyze 不再导致正在运行的任务泄漏。[#80236](https://github.com/StarRocks/starrocks/pull/80236) [#80265](https://github.com/StarRocks/starrocks/pull/80265) [#80329](https://github.com/StarRocks/starrocks/pull/80329)
- 已完成的事务只会在 `finalStatusTransactionStateDeque` 中入队一次，并且 0 行提交不再将整张表计为已导入行数。[#79988](https://github.com/StarRocks/starrocks/pull/79988) [#80182](https://github.com/StarRocks/starrocks/pull/80182)
- 带有 `LIMIT` 的 `information_schema.columns` 现在会从被查询的 catalog 返回结果。[#80448](https://github.com/StarRocks/starrocks/pull/80448)
- 不带 id 的 `CANCEL ALTER TABLE ROLLUP` 现在会取消 all rollup 任务。[#80450](https://github.com/StarRocks/starrocks/pull/80450)
- 恢复了 brpc future 超时约定。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- `update_memory_limit_percent` 现在能够正确调整主键索引缓存的大小。[#81067](https://github.com/StarRocks/starrocks/pull/81067)
- 将 StarOS 和 starlet 升级到 v4.0.9。[#80376](https://github.com/StarRocks/starrocks/pull/80376)
- 修复了一个 ZooKeeper 版本冲突问题。[#79718](https://github.com/StarRocks/starrocks/pull/79718)
- 通过升级依赖修复了安全漏洞：ZooKeeper 升级到 3.8.7 和 3.9.6，broker Tomcat 升级到 9.0.121，BouncyCastle 升级到 1.86，jackson 升级到 2.21.7，zstd-jni 升级到 1.5.7-15，parquet 升级到 1.18.1，lz4-java 升级到 1.11.4。[#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#80248](https://github.com/StarRocks/starrocks/pull/80248) [#80319](https://github.com/StarRocks/starrocks/pull/80319)

## 4.0.16 {/* #4016 */}

发布日期：2026 年 9 月 30 日

### 行为变更 {/* #behavior-changes-1 */}

- AWS SDK 的默认 HTTP 客户端从 Poco 切换回 SDK 自带的客户端：`enable_poco_client_for_aws_sdk` 现在默认设置为 `false`。将其设置为 `true` 可恢复之前的行为。[#78375](https://github.com/StarRocks/starrocks/pull/78375)
- 默认启用了 jemalloc 专用的超大内存 arena，因此大块内存分配不再落入调用线程的每 CPU arena 中。这改善了大块缓冲区的复用并减少了碎片化，同时也改变了 BE 和 CN 内存在各个 arena 之间的分布方式。[#78396](https://github.com/StarRocks/starrocks/pull/78396)
- 合并事务日志未完全写入的存算分离事务，现在会在提交阶段被拒绝，而不是先提交成功然后在 publish 阶段一直失败并报 `txn log list does not contain txn log of tablet`。`replication_num` 不再削弱存算分离写入法定人数（quorum）。[#78162](https://github.com/StarRocks/starrocks/pull/78162)
- 存算分离分区现在会直接前进到批量 publish 的最终版本，而不是逐个经过每个中间版本，因此查询不再可能请求到一个没有 tablet 元数据对象的中间版本，此前该问题会表现为 `The specified key does not exist`。[#79175](https://github.com/StarRocks/starrocks/pull/79175)
- 持续失败的存算分离 publish 现在会进行退避并限制其重试日志的输出频率，而不是在每次重试时都输出 `previous publish version task has not finished` 消息，此前这可能会在故障期间占用 FE leader 的大量 CPU 和日志空间。[#79299](https://github.com/StarRocks/starrocks/pull/79299)
- 因用户错误而取消的存算分离导入现在会上报该错误本身，而不是上报派生出的 `AsyncDeltaWriter has been closed`。[#78632](https://github.com/StarRocks/starrocks/pull/78632)
- HDFS 文件在关闭之前不再被 `hsync`。`hsync` 原本是针对某次崩溃的一个临时解决方案，而该崩溃已被另一处改动修复，并且该方案会在每次关闭时都对每个 DataNode 副本强制执行 `fsync()`。[#78864](https://github.com/StarRocks/starrocks/pull/78864)
- 在解码和裁剪过程中，低估 NULL 数量的 Parquet `null_count` 不再被直接采信。由较旧版本 parquet-mr 写出的文件此前会返回损坏的值或丢失行。[#78329](https://github.com/StarRocks/starrocks/pull/78329)
- `!=`、`NOT IN` 和 `IS NOT NULL` 的 List 分区裁剪不再仅因为某个多值分区的取值列表中也包含 `NULL` 就丢弃该分区。对此类表的查询（包括在 join 键上派生 `IS NOT NULL` 的 join）现在会返回此前丢失的非空行。[#78946](https://github.com/StarRocks/starrocks/pull/78946)
- 批量 DDL 现在可以构建从 `0000` 年开始的日期范围分区，这是一个合法的 `DATE` 值。此类语句此前会因 `the range of the partition is invalid` 而失败。[#78746](https://github.com/StarRocks/starrocks/pull/78746)
- 序列化的日期时间分区边界现在能够保留其微秒部分。此前由于一个运算符优先级错误，分数秒被加到了偏移量上而非被偏移的值上，导致边界值损坏，并可能阻塞元数据重放。[#78922](https://github.com/StarRocks/starrocks/pull/78922)
- `max_partitions_in_one_batch` 以及分区数量限制现在会统计当前请求即将创建的分区数。过大的批量请求会在前期即被拒绝，而不是被放行后仅在下一批次失败。[#79379](https://github.com/StarRocks/starrocks/pull/79379)
- 流式聚合调优现在由 group-by 基数驱动，而不是由 `HAVING` 之后剩余的行数驱动，因此 `HAVING` 子句过滤掉大部分分组的查询不再丢失其本地预聚合。[#79064](https://github.com/StarRocks/starrocks/pull/79064)
- 针对目标为外部 Iceberg 或 Hive 表或 `FILES()` 表函数的 DML，以及针对异步物化视图刷新，审计日志行现在会携带 `scanBytes`、`scanRows`、`returnRows`、`cpuCostNs` 和 `memCostBytes` 字段。此前这些字段报告为 `0`。[#74072](https://github.com/StarRocks/starrocks/pull/74072) [#74954](https://github.com/StarRocks/starrocks/pull/74954)
- 在填充 `information_schema.materialized_views` 和 `SHOW MATERIALIZED VIEWS` 期间发出的内部查询，现在受外层语句的 `query_timeout` 限制，而不是受 `statistic_collect_query_timeout`（默认一小时）限制，因此此类语句不会再远远超过自身超时时间而挂起。[#77585](https://github.com/StarRocks/starrocks/pull/77585)
- SQL 黑名单校验在匹配时不再持有全局读锁，因此一个开销较大的匹配模式或并发的 `ADD`/`DELETE SQLBLACKLIST` 不会再在 SQL 入口处阻塞所有查询。[#78476](https://github.com/StarRocks/starrocks/pull/78476)
- `paimon.option.cache-enabled = false` 再次能够禁用 Paimon 元数据缓存。[#78271](https://github.com/StarRocks/starrocks/pull/78271)
- Paimon catalog 的后台元数据刷新现在只访问最近被访问且发生了变更的表，而不是每个周期都枚举并重新加载整个 warehouse。StarRocks 从未查询过的表将不再被刷新。[#78057](https://github.com/StarRocks/starrocks/pull/78057)
- Paimon 表的 `VARCHAR` 列现在会报告 Paimon schema 中声明的长度，而不是一个不正确的长度。[#68383](https://github.com/StarRocks/starrocks/pull/68383)
- 在 Iceberg REST catalog 上执行 `ALTER TABLE ... RENAME` 不再因 `NullPointerException` 而失败。[#76498](https://github.com/StarRocks/starrocks/pull/76498)
- 读取具有 `DECIMAL` 分区字段，或具有空值 `timestamptz` 分区值的 Iceberg 表的 `$partitions` 元数据表，不再因 `NullPointerException` 而失败。[#77742](https://github.com/StarRocks/starrocks/pull/77742)
- 含有大量过期分区的表，其统计信息健康度不再固定在 `1.0` 附近，因此 auto-ANALYZE 会在应该触发时正确触发。此前被视为健康的表现在可能会被重新 analyze。[#76927](https://github.com/StarRocks/starrocks/pull/76927)
- 列名中包含特殊字符（如 `#`）的列，不再导致低基数字典收集查询因 `ParsingException` 而失败；生成的别名会被加上引号。[#77132](https://github.com/StarRocks/starrocks/pull/77132)
- 按分组键与另一个聚合进行 join 的 `GROUPING SETS` 聚合，不再在规划阶段因 `no executable plan for this sql` 而失败。[#77296](https://github.com/StarRocks/starrocks/pull/77296)
- `encode_sort_key` 现在改为每行展开一次常量参数，而不是将同一个存储元素写入每行缓冲区。[#77847](https://github.com/StarRocks/starrocks/pull/77847)
- 转发给 Leader FE 的语句现在会在审计日志和查询概要中保留其原始 SQL 文本，而不是从 AST 重建的形式。[#77982](https://github.com/StarRocks/starrocks/pull/77982)
- 包装了每个 FE 24 位计数器的连接 ID 不再与活动连接冲突（此前会隐藏较旧的会话，并导致全局和按用户的连接统计出现偏差）。[#78217](https://github.com/StarRocks/starrocks/pull/78217)
- 在谓词下推时，tablet schema 中缺失的列不再导致 BE 中止；该谓词只是不会被下推。[#79234](https://github.com/StarRocks/starrocks/pull/79234)
- 当 `OlapTableSink` 初始化失败时，部分初始化的 sink 不再执行完整的关闭流程（这可能会解引用从未创建的状态并导致 BE 中止）。现在会直接返回原始的初始化错误。[#79370](https://github.com/StarRocks/starrocks/pull/79370)
- 现在会在不发生 32 位溢出的情况下校验短键索引页的几何结构，因此损坏的页脚会被拒绝，而不会发生回绕并导致堆越界写入。[#79048](https://github.com/StarRocks/starrocks/pull/79048)
- TLS 握手超时的 HTTPS 请求不再被视为已连接并在同一套接字上重试。现在，停滞的请求在大约一个超时周期后就会失败，而不是在 `connect_timeout` 加上两个接收超时之后才失败。[#79369](https://github.com/StarRocks/starrocks/pull/79369)
- 对低基数列返回 `ARRAY` 或 `STRUCT` 的表达式不再被改写为对字典 id 进行操作，此前这会在 fragment 准备阶段导致 BE 崩溃。[#78488](https://github.com/StarRocks/starrocks/pull/78488)
- 在 FE 重启后，存算一体集群上的 `starrocks_fe_max_tablet_compaction_score` 现在能够正确报告；活动的 `get_tablets_info` 响应现在会携带最大的 tablet Compaction 分数。[#78496](https://github.com/StarRocks/starrocks/pull/78496)
- FE 功能日志文件现在写入 `feature_log_dir`，而不是通用日志目录。[#77221](https://github.com/StarRocks/starrocks/pull/77221)
- 现在会读取最后一行（无结尾换行符）中的 `be.conf` 和 `fe.conf` 条目，而不是被悄悄丢弃。[#78065](https://github.com/StarRocks/starrocks/pull/78065)

### 改进项 {/* #improvements-2 */}

- 为物化视图支持了 Fast Schema Evolution。[#67915](https://github.com/StarRocks/starrocks/pull/67915)
- 将分组集下推规则扩展到了 `AVG` 和 `COUNT`，以及 `MAX`、`MIN` 和 `SUM`，从而加快了超过三层的 `ROLLUP`、`CUBE` 和 `GROUPING SETS` 查询。[#77832](https://github.com/StarRocks/starrocks/pull/77832)
- 移除了 lake segment 元数据缓存前的进程级锁，改由分片 LRU 缓存自行加锁。[#78260](https://github.com/StarRocks/starrocks/pull/78260)
- Compaction 和复制现在会在将 rowset 归档到 `compaction_inputs` 时丢弃从未被读取的 `delete_predicate`，从而在源头上回收存算分离集群中 tablet 元数据的膨胀。[#76870](https://github.com/StarRocks/starrocks/pull/76870)
- 新增了服务器级落盘指标，用于汇总 all 个可落盘算子的落盘活动，并按本地与远端存储后端进行细分。[#71827](https://github.com/StarRocks/starrocks/pull/71827)
- 新增了 leader-FE 的 gauge 指标 `max_journal_replay_lag`，用于报告滞后最多的 follower 或 observer 在已重放日志 id 方面落后 leader 的程度。[#78382](https://github.com/StarRocks/starrocks/pull/78382)
- 现在可以通过 `jemalloc_conf` 配置项查看 BE 或 CN 启动时使用的 jemalloc 运行时选项，并且其可变选项（如 `dirty_decay_ms` 和 `muzzy_decay_ms`）现在可以在运行时修改，无需重启。[#75344](https://github.com/StarRocks/starrocks/pull/75344) [#78333](https://github.com/StarRocks/starrocks/pull/78333)
- 扩展了 jemalloc 的可观测性：新增了 dirty 和 muzzy 页面指标，将元数据总量细分为 extent 元数据和 rtree，在 `be.INFO` 中转储了 `stats.mapped` 和 `stats.retained`，并让 `/memz` 接受 jemalloc 自身的统计选项，从而可以在运行中的 BE 上访问各 arena 分区以及 extent size-class 的细分信息。[#78159](https://github.com/StarRocks/starrocks/pull/78159) [#78225](https://github.com/StarRocks/starrocks/pull/78225) [#78320](https://github.com/StarRocks/starrocks/pull/78320) [#79090](https://github.com/StarRocks/starrocks/pull/79090)
- 在 arm64 上，会与 64K 版本一起构建 4K 页的 jemalloc 变体，并在运行时进行选择，从而避免在常见的 4K 页内核上出现 64K 页粒度带来的内存开销。jemalloc 库现在位于通过 `LD_LIBRARY_PATH` 选择的专用目录中，而不再通过运行时符号链接操作。[#77886](https://github.com/StarRocks/starrocks/pull/77886) [#67667](https://github.com/StarRocks/starrocks/pull/67667)

### 问题修复 {/* #bug-fixes-2 */}

修复了以下问题：

- `SHOW PROFILELIST`、`ANALYZE PROFILE`、`get_query_profile()` 和 `/api/profile` 会向任何已认证用户返回所有缓存的 profile，包括其他用户的 SQL 文本和执行计划。新增的 FE 配置项 `authorization_enable_query_profile_access_check` 将缓存的 profile 限制为仅供运行该查询的用户以及拥有 `SYSTEM OPERATE` 权限的用户访问。[#79375](https://github.com/StarRocks/starrocks/pull/79375)
- 在 Ranger 模式下，列权限检查对外部表上的视图和物化视图处理有误。[#56316](https://github.com/StarRocks/starrocks/pull/56316)
- 修复了安全漏洞（CVE）：将 Apache Ranger 升级到 2.9.0、Bouncy Castle 升级到 1.85、Apache HttpClient5 升级到 5.6.4 及 HttpCore 升级到 5.4.3、Netty 升级到 4.1.137.Final、ZooKeeper 升级到 3.8.7 和 3.9.6、broker 的 Tomcat 升级到 9.0.121 及其 commons-lang3 升级到 3.20.0，并统一了 all 个 `io.grpc` 构件至 `grpc-bom` 版本。测试范围的 jar 包不再随 java-extensions 的 reader lib 目录一起发布。[#79331](https://github.com/StarRocks/starrocks/pull/79331) [#79538](https://github.com/StarRocks/starrocks/pull/79538) [#77753](https://github.com/StarRocks/starrocks/pull/77753) [#78287](https://github.com/StarRocks/starrocks/pull/78287) [#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#77748](https://github.com/StarRocks/starrocks/pull/77748) [#77171](https://github.com/StarRocks/starrocks/pull/77171) [#77752](https://github.com/StarRocks/starrocks/pull/77752)
- 将 StarOS、starlet 和 starcache 升级到 v4.0.8。[#79478](https://github.com/StarRocks/starrocks/pull/79478) [#77717](https://github.com/StarRocks/starrocks/pull/77717)
- `CREATE TABLE AS SELECT` 的授权检查、`INSERT` 规划、视图展开、权限检查、`inspect_mv_refresh_info` 以及 `FILES()` schema 推断，共 all 处，会在持有 FE 元数据锁的同时发起外部 catalog 往返调用，导致缓慢的 metastore 会使所有等待同一把锁的 DDL 操作停滞。现在这些调用都在锁外发生。[#79319](https://github.com/StarRocks/starrocks/pull/79319) [#79226](https://github.com/StarRocks/starrocks/pull/79226) [#78772](https://github.com/StarRocks/starrocks/pull/78772)
- 当 `lock()` 执行到一半失败时，`PlannerMetaLocker` 会解锁其从未成功加锁的元数据。[#74041](https://github.com/StarRocks/starrocks/pull/74041)
- `FULL OUTER JOIN ... USING (c1, c2, ...)` 返回了错误的值：第一个 `USING` 列是正确的，而之后的每一列都携带了前一列的值。在同一查询中添加 `ORDER BY <ordinal>` 会因 `IndexOutOfBoundsException` 而失败。[#79298](https://github.com/StarRocks/starrocks/pull/79298)
- 当 `GROUPING SETS`、`ROLLUP` 或 `CUBE` 被改写为 union 时，`HAVING` 谓词会丢失，导致查询返回了本应被过滤掉的行。[#79415](https://github.com/StarRocks/starrocks/pull/79415)
- `GROUP BY ROLLUP(a, b, a)`，以及在同一集合内两次命名同一列的 `CUBE` 或 `GROUPING SETS`，会生成一个携带同一键两次的分组集。[#78261](https://github.com/StarRocks/starrocks/pull/78261)
- 在聚合键表之上移除聚合操作时，会在查询到达存储层之前丢弃其 `LIMIT`，导致 BE 读取了整张表。[#79414](https://github.com/StarRocks/starrocks/pull/79414)
- 将 `OR` join 拆分为 union 时，各分支的对齐方式不一致，因为 union 的输出列和第一个分支是按列 id 排序的，而其他分支则遵循投影映射的迭代顺序。[#79473](https://github.com/StarRocks/starrocks/pull/79473)
- 倾斜 join 改写会复制外连接中被保留的一侧，导致某个输入行可能被多次返回，结果在多次运行之间发生变化。现在在这种情况下会跳过加盐处理。[#79168](https://github.com/StarRocks/starrocks/pull/79168)
- 当某个 `OR` 下的分支仅被 bitmap 索引部分覆盖时，其下的谓词在应用了其 bitmap 范围后就被清除了，这会产生误报，例如 `(a = 1 AND b = 2) OR (a = 2 AND b = 3)` 匹配了 `(a = 1, b = 3)`。[#76275](https://github.com/StarRocks/starrocks/pull/76275)
- 仅被 `OR` 子树内某个谓词读取的列，在 GIN 倒排索引过滤之后被从读取集中裁剪掉，导致剩余的谓词针对一个从未被读取的列进行求值。[#77659](https://github.com/StarRocks/starrocks/pull/77659)
- 一个无谓词的 `COUNT(*)` 可能会根据从未覆盖可见版本的 tablet 行数被折叠，因为该保护机制只检查了某次采集周期是否已完成，而没有检查其 RPC 是否已成功。[#77190](https://github.com/StarRocks/starrocks/pull/77190)
- 在窗口聚合之上使用 `SELECT DISTINCT` 时，窗口下方的去重下推之后，投影中会遗留被丢弃的列。[#77218](https://github.com/StarRocks/starrocks/pull/77218)
- 当聚合窗口与排名相关窗口不在同一个排序组时，仍然应用了排名窗口的预聚合。[#77068](https://github.com/StarRocks/starrocks/pull/77068)
- 对始终非空的聚合（如 `bitmap_union_count()`）进行窗口计算时会丢失其声明的非空性，因此在其之上执行 `DISTINCT` 或 `GROUP BY` 会因 `error nullablel column` 而失败。[#79009](https://github.com/StarRocks/starrocks/pull/79009)
- 从 `FOLLOWING` 偏移量开始的解析帧会丢弃当前行。[#77342](https://github.com/StarRocks/starrocks/pull/77342)
- 窗口的 `PARTITION BY` 或 `ORDER BY` 子句中的子查询无法规划，报错 `slot type shouldn't be invalid`。[#77087](https://github.com/StarRocks/starrocks/pull/77087)
- `Analytor::prepare()` 仅在最后才填充其函数列表，因此中途发生的错误会导致析构函数读取超出空向量末尾的内容，从而导致 BE 崩溃。[#77758](https://github.com/StarRocks/starrocks/pull/77758)
- 合并阶段的聚合会重新追加一个已被替换的常量参数，这会使后续每个常量参数的位置向右偏移一位。[#77069](https://github.com/StarRocks/starrocks/pull/77069)
- 对 decimal 数组执行 `count()` 会产生 `INVALID` 结果类型，并因 `slot type shouldn't be invalid` 而失败。[#77092](https://github.com/StarRocks/starrocks/pull/77092)
- 为多列 `count(DISTINCT)` 构建的 `if()` 丢失了其 decimal 类型，导致 BE 收到类型为 `DECIMAL(-1,-1)` 的表达式并中止。[#77346](https://github.com/StarRocks/starrocks/pull/77346)
- 公共计划融合跳过了 `_if` 组合器的回退检查，并且 `GROUP BY` 规则只应用于表达式的部分子节点，因此 `SELECT max(s) LIKE s FROM t` 因 `Invalid plan` 而失败。[#77099](https://github.com/StarRocks/starrocks/pull/77099)
- 当优化器在分析后将某个参数折叠为常量时，`corr`、`covar_pop` 和 `covar_samp` 会导致 BE 崩溃。[#77216](https://github.com/StarRocks/starrocks/pull/77216)
- `percentile_cont` 合并时按值而非按位置来追踪耗尽状态，这可能导致 BE 中止。[#77261](https://github.com/StarRocks/starrocks/pull/77261)
- 全局字典被用于聚合状态列，且其子字段被裁剪，这两种情况都会在向下转型失败时导致 BE 中止。[#77096](https://github.com/StarRocks/starrocks/pull/77096) [#77901](https://github.com/StarRocks/starrocks/pull/77901)
- 对聚合表执行 JSON 子字段聚合时会因原始的 `NullPointerException` 而失败，因为合成的子字段列没有聚合类型。[#77952](https://github.com/StarRocks/starrocks/pull/77952)
- 当其子节点为值算子时，`CTEAnchor` 未被裁剪，这表现为 `MultiCastPlanFragment don't support return result`。[#64491](https://github.com/StarRocks/starrocks/pull/64491)
- 复制计划时每次 `LogicalLimit` 都会抛出 `ClassCastException`，因为复制器将 limit 当作了集合算子处理。[#77692](https://github.com/StarRocks/starrocks/pull/77692)
- 在连接重排序期间会有条件地收集 UKFK 约束，因此 `enable_ukfk_join_reorder` 可能因 `NullPointerException` 而失败。[#77197](https://github.com/StarRocks/starrocks/pull/77197)
- 对 colocate 表的查询进行规划时可能因 `Cannot invoke "PhysicalPropertySet.equals(Object)" because "enforcedProperty" is null` 而失败，因为 colocate 分组稳定性在优化器运行期间被重新评估。[#77091](https://github.com/StarRocks/starrocks/pull/77091)
- colocate 的 `UNION`、`EXCEPT` 或 `INTERSECT` 可能发生挂起，因为某个源无法进行本地 shuffle 的分支，在没有分组 exchange 的情况下仍留在 colocate 执行组内。[#77025](https://github.com/StarRocks/starrocks/pull/77025)
- 非正数的排名谓词被下推到 TopN 中，导致 BE 中止。[#77445](https://github.com/StarRocks/starrocks/pull/77445)
- 并行流式去重实例共享的全局 limit 导致结果被错误截断。[#77086](https://github.com/StarRocks/starrocks/pull/77086)
- `DeferProjectAfterTopNRule` 按列名而非列 id 来匹配扫描的访问路径，因此被重命名的列丢失了其子字段裁剪。[#77987](https://github.com/StarRocks/starrocks/pull/77987)
- 即使 BE 没有通过访问路径对某个复杂类型进行裁剪，OLAP 扫描的复杂类型仍被收窄，导致下游算子基于 BE 从未物化过的类型来构建列。[#77894](https://github.com/StarRocks/starrocks/pull/77894)
- 通过谓词表达式复用从扫描中提取出的死子字段槽位未被删除，这导致 BE 中止。[#77456](https://github.com/StarRocks/starrocks/pull/77456)
- 当 `PruneComplexTypeUtil` 遇到一个无法描述的表达式（例如对复杂列执行的 `CASE WHEN`）时，会为该语句中的所有列禁用复杂类型子字段裁剪。现在该放弃行为的作用范围已限定为引起该问题的表达式。[#79181](https://github.com/StarRocks/starrocks/pull/79181)
- 扫描重表达式结果列未按槽位的非空性进行规范化，这导致 BE 崩溃。[#77242](https://github.com/StarRocks/starrocks/pull/77242)
- 查询缓存可能返回一个基于 `SortNode` 生成的 `TOPN_FILTER` 之下构建的条目，并且其摘要未涵盖扫描结构、ASOF 连接的时间条件、连接谓词的公共子表达式或 ANN 搜索规格，因此无关的查询可能发生冲突。[#77404](https://github.com/StarRocks/starrocks/pull/77404) [#77559](https://github.com/StarRocks/starrocks/pull/77559) [#77563](https://github.com/StarRocks/starrocks/pull/77563) [#77565](https://github.com/StarRocks/starrocks/pull/77565) [#77586](https://github.com/StarRocks/starrocks/pull/77586)
- 查询缓存在为分区哈希连接复用某个 lane 时会导致 BE 崩溃，而当某个 lane 的连接构建侧为空时会发生挂起。[#77564](https://github.com/StarRocks/starrocks/pull/77564) [#77571](https://github.com/StarRocks/starrocks/pull/77571)
- 当基于视图的物化视图部分重写将扫描替换回其内联计划时，视图扫描的投影被丢弃了。[#77613](https://github.com/StarRocks/starrocks/pull/77613)
- 对 Paimon 基表执行物化视图刷新时会进行全表扫描，因为分区谓词未被下推。[#61813](https://github.com/StarRocks/starrocks/pull/61813)
- 当物化视图具有 `partition_retention_condition` 时，`REFRESH MATERIALIZED VIEW ... FORCE` 会静默地不刷新任何内容。[#77671](https://github.com/StarRocks/starrocks/pull/77671)
- 列最小/最大统计信息缓存不会因分区或 schema DDL 而失效，因此可能无限期地返回过期条目。[#77441](https://github.com/StarRocks/starrocks/pull/77441)
- 当 catalog、数据库和表名使编码后的 `table_uuid` 主键超出 BE 限制时，外部表的后台自动 ANALYZE 可能因 `primary key size exceed the limit` 而失败。现在该 `table_uuid` 已被哈希处理。[#75735](https://github.com/StarRocks/starrocks/pull/75735)
- `CancelableAnalyzeTask.cancel()` 可能被多个调用方同时获胜，因为它在没有原子比较并设置操作的情况下读取和写入其状态。[#78593](https://github.com/StarRocks/starrocks/pull/78593)
- 当 metastore 或 AWS Glue 拒绝读取列统计信息的权限时，Hive 系列的 catalog 会直接失败；现在它们会降级为空统计信息。Glue 列统计信息请求现在还携带 `catalogId`，因此跨账户部署会从配置的 catalog 读取统计信息。[#78455](https://github.com/StarRocks/starrocks/pull/78455) [#78461](https://github.com/StarRocks/starrocks/pull/78461)
- Elasticsearch 外部表和 Elasticsearch catalog 对运行版本 8 或 9 的集群会直接以 `Unsupported/Unknown ES Cluster version` 拒绝，并且并发查询可能相互覆盖对方的请求 URL 参数，这表现为诸如 `Column 'id' cannot be resolved` 之类的无关分析错误。[#78267](https://github.com/StarRocks/starrocks/pull/78267) [#79391](https://github.com/StarRocks/starrocks/pull/79391)
- 对 Paimon 表的 `DECIMAL` 列上的谓词，使用了 StarRocks 类型系列的默认精度和标度进行转换，而不是使用该列的 Paimon `DecimalType`，因此该字面量无法表示该值。[#78760](https://github.com/StarRocks/starrocks/pull/78760)
- 当 Iceberg 视图元数据未记录 `default-catalog`、以及当视图体引用了 CTE 时，connector 视图内部的表引用会被错误地限定。[#77887](https://github.com/StarRocks/starrocks/pull/77887)
- 元数据文件在存储中缺失的 Iceberg 表无法被删除，即使使用 `DROP TABLE IF EXISTS ... FORCE` 也无法删除。[#77786](https://github.com/StarRocks/starrocks/pull/77786)
- 当过滤条件与分区边界不对齐时，对 Iceberg 表执行 `ALTER TABLE ... EXECUTE rewrite_data_files() WHERE <filter>` 会静默地丢弃行。[#77797](https://github.com/StarRocks/starrocks/pull/77797)
- 当终结点被配置为完整 URL 时，Azure Blob 凭据查找失败，因为 Hadoop 配置键中嵌入了协议方案。现在终结点已被规范化为文件系统权限（authority）。[#78241](https://github.com/StarRocks/starrocks/pull/78241)
- 为对象存储请求计算的发送和接收超时在复用池化的 Poco 会话时被丢弃，因此只应用了连接超时。[#78361](https://github.com/StarRocks/starrocks/pull/78361)
- 通过 connector 扫描查询存储为 `FIXED_LEN_BYTE_ARRAY` 的 Parquet `DECIMAL` 列时，可能返回损坏的值并静默丢弃行，且在同一查询的多次运行之间表现非确定性。[#78685](https://github.com/StarRocks/starrocks/pull/78685)
- 损坏的 `DELTA_BINARY_PACKED` 页头是被抛出而非返回的，而由于 `Status` 不是异常类型，因此没有被捕获。[#77446](https://github.com/StarRocks/starrocks/pull/77446)
- Parquet 解码器的临时缓冲区在栈上被分配为变长数组，较大的数据页可能导致其溢出。[#77616](https://github.com/StarRocks/starrocks/pull/77616)
- 带有数组索引（例如 `'[0].value.url'`）的 JSON 路径，对于数组长度小于该索引的每一行都会抛出 C++ 异常，这会把大规模扫描变成栈展开器内部的锁拥塞。该索引现在已做边界检查。[#78569](https://github.com/StarRocks/starrocks/pull/78569)
- 当各 segment 之间的 flat-JSON 模式不一致时，`JsonColumn::append` 会越界读取并静默丢失行。[#77090](https://github.com/StarRocks/starrocks/pull/77090)
- 当集合操作反序列化其键时，JSON 键列未被重建，导致 BE 异常终止。[#77215](https://github.com/StarRocks/starrocks/pull/77215)
- 存算分离模式下的 Flat JSON 纵向 Compaction 占用了超出必要的内存，因为合并器保留了上一次的结果列，而根元数据未计入其子节点。[#77682](https://github.com/StarRocks/starrocks/pull/77682)
- 嵌套的 `array_map` 和 `array_sort` lambda 在使用 `Input dependency cols check failed` 或 `Expr evaluate meet error: slot_id N not found` 时无法进行计划或求值，这是因为内层 lambda 提升出的公共子表达式逃逸出了定义它们的作用域。[#78645](https://github.com/StarRocks/starrocks/pull/78645) [#78769](https://github.com/StarRocks/starrocks/pull/78769) [#78915](https://github.com/StarRocks/starrocks/pull/78915)
- `array_sort` 的 lambda 比较器可能导致排序越界，并且其比较器校验在多个 driver 间共享同一个错误 `Status`，可能导致该错误被重复释放。[#77687](https://github.com/StarRocks/starrocks/pull/77687) [#78314](https://github.com/StarRocks/starrocks/pull/78314)
- `unnest` 和 `multi_unnest` 将数组偏移量读取为有符号 32 位整数，因此当偏移量达到 `2^31` 或更大时会变为负数，导致 BE 崩溃。[#78480](https://github.com/StarRocks/starrocks/pull/78480) [#78479](https://github.com/StarRocks/starrocks/pull/78479)
- 当输入以被截断的 UTF-8 前导字节结尾时，`substr`、`left`、`lpad`、`rpad` 和 `translate` 会返回相邻行的字节，`locate` 会在某个值的末尾之外继续搜索。[#78722](https://github.com/StarRocks/starrocks/pull/78722)
- `strpos` 在 `INT32_MIN` 实例参数上发生了越界索引。[#77260](https://github.com/StarRocks/starrocks/pull/77260)
- 当两个参数落在同一个月或同一年，且第二个参数更早时，`timestampdiff(MONTH, ...)`、`timestampdiff(YEAR, ...)`、`months_diff` 和 `years_diff` 返回了 `-1` 而不是 `0`。[#79037](https://github.com/StarRocks/starrocks/pull/79037)
- `DateValue::weekday()` 对超出范围的儒略值返回了负索引，导致 `trunc_to_week()` 在其查找表起始位置之前进行了读取。[#77310](https://github.com/StarRocks/starrocks/pull/77310)
- Teradata 和 Joda 日期时间解析器读取超出了输入字符串的末尾，导致 BE 异常终止。[#77098](https://github.com/StarRocks/starrocks/pull/77098)
- `generate_series` 在步长无法表示时发生崩溃，例如 `generate_series(0, -2147483648, -1)`。[#77103](https://github.com/StarRocks/starrocks/pull/77103)
- 现在会拒绝传给 `tokenize` 和 `ngram_search` 的会导致 BE 崩溃的常量参数。[#77102](https://github.com/StarRocks/starrocks/pull/77102)
- `EXPLAIN` 在对带有多个键的 `dictionary_get` 调用打印字典键数量时出现了错误，这是因为键的数量是根据子节点数量推断的。[#78706](https://github.com/StarRocks/starrocks/pull/78706)
- 对 `ARRAY`、`MAP` 或 `STRUCT` 列进行降序排序时，NULL 的放置位置不一致，这是因为 run-sort 和 run-merge 阶段使用了相反的 NULL 约定。[#77679](https://github.com/StarRocks/starrocks/pull/77679)
- `EXCEPT` 和 `INTERSECT` 根据 chunk 中最宽的行来确定其序列化缓冲区的大小，因此单独一行过宽的数据就可能向内存池申请数百 GB 的空间。在这种情况下，现在会逐行序列化键。[#77821](https://github.com/StarRocks/starrocks/pull/77821)
- 嵌套循环 Join 在空 chunk 上对连接条件进行了求值，并且其空值感知反连接（null-aware anti join）在被连接的 chunk 没有匹配行时丢失了探测行，导致 `NOT IN` 查询在多 BE 集群上静默丢失行。[#77344](https://github.com/StarRocks/starrocks/pull/77344) [#77970](https://github.com/StarRocks/starrocks/pull/77970)
- 当某个 segment 需要将字符串列强制编码为全局字典 id 时，BE 在 `_switch_context` 中读取超出了输出模式的末尾。[#77660](https://github.com/StarRocks/starrocks/pull/77660)
- 在一条语句中同时添加普通列和生成列的 `ALTER TABLE`，在已有数据的表上会导致 BE 终止。[#77436](https://github.com/StarRocks/starrocks/pull/77436)
- 在既未给出聚合函数也未给出 `KEY` 关键字的情况下，对聚合表执行 `ALTER TABLE ... ADD COLUMN` 会静默创建一个键列，从而改变该表聚合所依据的粒度。此类语句现在会作为存在歧义而被拒绝。[#78359](https://github.com/StarRocks/starrocks/pull/78359)
- 带有空参数列表的 `PARTITION BY RANGE(<partition-function>())` 抛出了一个原始的 `IndexOutOfBoundsException`，而不是解析错误。[#75080](https://github.com/StarRocks/starrocks/pull/75080)
- `USING GIN("IMP_LIB" = "builtin")` 被 `CREATE TABLE` 接受后，会导致每一个带有 `Can not get inverted imp type` 的 `INSERT` 失效，这是因为该属性键的原始大小写一直传递到了 BE。[#77818](https://github.com/StarRocks/starrocks/pull/77818)
- 未经检查的 `StatusOr` 解包将一个可恢复的错误变成了逃逸进入 pipeline 的异常，一个子表达式错误导致 BE 终止而没有被正确传播，并且从 Thrift 处理器中逃逸的异常也导致了 BE 终止。[#77052](https://github.com/StarRocks/starrocks/pull/77052) [#77442](https://github.com/StarRocks/starrocks/pull/77442) [#78805](https://github.com/StarRocks/starrocks/pull/78805)
- `GroupedExecutionSinkOperator::push_chunk` 吞掉了本地 exchanger 返回的状态，导致 spill 失败和 exchanger 关闭的状态未被上报。[#77737](https://github.com/StarRocks/starrocks/pull/77737)
- `SystemMetrics::update()` 在多个线程间共享其 `getline()` 缓冲区，这可能导致其被重复释放。[#71040](https://github.com/StarRocks/starrocks/pull/71040)
- BE 和 CN 可能在 jemalloc 内部以互不相关的堆栈崩溃，这是因为 `malloc_usable_size` 执行了一次完整的线程本地数据（thread-specific-data）获取；堆分析开关还写入了 `prof.thread_active_init`，而 `has_enable_heap_profile()` 将布尔型 `prof.active` 节点读取为了 `int`，因此分析功能被报告为已禁用，并且之后的 profile 也受到了损坏。[#77625](https://github.com/StarRocks/starrocks/pull/77625) [#78384](https://github.com/StarRocks/starrocks/pull/78384) [#78820](https://github.com/StarRocks/starrocks/pull/78820)
- 对脚本外部对象执行 `System.print()` 时打印出的是 `instance of <Class>` 而不是该对象的文本内容，这是因为 `toString` 绑定被注册为方法而非 getter。[#78877](https://github.com/StarRocks/starrocks/pull/78877)
- 以 `ALTER SYSTEM DROP FOLLOWER` 或 `DROP OBSERVER` 方式退出的 FE 从未真正退出，而是变成了一个永远参与选举的僵尸进程。[#78215](https://github.com/StarRocks/starrocks/pull/78215)
- `TabletInvertedIndex.markTabletsForceDelete()` 在持有索引写锁的同时解析 tablet backend id，这可能导致 FE 与副本删除操作之间产生死锁。[#78102](https://github.com/StarRocks/starrocks/pull/78102)
- tablet 调度器在某个磁盘报告没有存储介质时抛出了 `NullPointerException`。[#76966](https://github.com/StarRocks/starrocks/pull/76966)
- 删除自增映射时会等待已失效的 BE 和 CN，因此一旦有已注册节点处于宕机状态，该操作就会一直阻塞直到完整的 60 秒超时。[#78561](https://github.com/StarRocks/starrocks/pull/78561)
- 当优化器没有查询 id 时，`PrepareCollectMetaTask` 抛出了 `NullPointerException`，这种情况会在物化视图计划上下文是在其自己的线程池上构建时发生。[#77051](https://github.com/StarRocks/starrocks/pull/77051)
- 在某个事务的前驱事务仍然存在的情况下将其从依赖图中移除，会破坏该依赖图，导致同一张表上的后续事务可能丢失其依赖边。[#78077](https://github.com/StarRocks/starrocks/pull/78077)
- 三条 FE 路径将原始的计算节点主机名而非已解析的地址发送给了 BE，这使得计算节点需要自行解析对端主机名，并可能在容器化部署环境中使 DNS 服务器不堪重负。[#78390](https://github.com/StarRocks/starrocks/pull/78390)
- `getLoads` RPC 会在单条消息中返回全部导入记录，因此繁忙的集群会用 `FE RPC failure ... MaxMessageSize reached` 填满 leader 日志，并且 `loads_history` 归档发生回滚并永久丢失了行数据。该 RPC 现在按作业 id 分页返回。[#78898](https://github.com/StarRocks/starrocks/pull/78898)
- 在读取 `task_runs` 的过程中，一次在等待队列、运行中映射表、内存中历史记录和归档历史记录之间迁移的任务运行可能会被报告两次。[#79438](https://github.com/StarRocks/starrocks/pull/79438)
- `SHOW ALTER TABLE ROLLUP` 和 `SHOW ALTER MATERIALIZED VIEW` 曾经接受 `WHERE`、`ORDER BY` 和 `LIMIT`，但随后忽略它们；只有 `SHOW ALTER TABLE COLUMN` 会真正应用它们。在 `SHOW ALTER TABLE ROLLUP` 谓词中也可以接受 `FinishedTime`。[#79281](https://github.com/StarRocks/starrocks/pull/79281) [#79498](https://github.com/StarRocks/starrocks/pull/79498)
- 客户端断开连接是在 XNIO I/O 线程上内联处理的，而不是在 worker 上处理，因此终止正在运行的查询会阻塞事件循环。[#77590](https://github.com/StarRocks/starrocks/pull/77590)
- 加载 SQL 黑名单时，每条规则都会重新构建并排序其不可变快照，这在规则数量上是二次复杂度，并且每次 FE 启动和执行 checkpoint 时都会运行。[#78752](https://github.com/StarRocks/starrocks/pull/78752)
- 消费者线程被中断后，由于中断被吞掉而没有清除 `hasMoreOutput`，`AsyncTaskQueue` 在 `getOutputs()` 和 `tryGetOutputs()` 之间忙等自旋。[#79297](https://github.com/StarRocks/starrocks/pull/79297)
- `TableKeeper` 声明了一个在 JRE 上不存在的 `jdk.jshell` 异常类型，因此对该类的反射操作会以 `NoClassDefFoundError` 失败。[#79520](https://github.com/StarRocks/starrocks/pull/79520)
- 通过多表事务 Stream Load 接口向表达式分区表导入数据时，每当 BE 需要创建分区，提交阶段就会失败，并抛出 `automatic create partition failed. error: txn ... not exist`。[#78790](https://github.com/StarRocks/starrocks/pull/78790)
- 已完成的 merge-commit 导入可能在 `information_schema.loads` 中报告的合并窗口进度小于完整进度。[#78723](https://github.com/StarRocks/starrocks/pull/78723)
- 一个包含非 UTF-8 字节的 `VARCHAR` 列会使 protobuf 在每次 tablet writer 打开 RPC 时，对字典中的每个单词都记录一次 `invalid UTF-8 data` 警告。[#78657](https://github.com/StarRocks/starrocks/pull/78657)
- 中间查询统计信息中缺少 Data Cache 读取计数器，导致审计日志字段 `CacheHitRatio` 以及存算分离模式下的 FE 缓存命中率指标被低估。[#77696](https://github.com/StarRocks/starrocks/pull/77696)
- 在组合 txn log 模式下，如果导入被取消，而协调者自身的流结束信号提前到达，它可能会无限期等待 txn log 收集器；此外，文件打包跳过写入的 Compaction txn log 没有被缓存。[#79389](https://github.com/StarRocks/starrocks/pull/79389) [#77578](https://github.com/StarRocks/starrocks/pull/77578)
- 当主键索引的 SST Compaction 或 delvec 页校验和出现损坏时，每次重试都会重新读取已损坏的本地缓存副本，导致操作以同样的方式反复失败，直到该条目恰好被淘汰为止。现在会直接丢弃损坏的条目并重试读取。[#77481](https://github.com/StarRocks/starrocks/pull/77481) [#78086](https://github.com/StarRocks/starrocks/pull/78086)
- 退化为复制操作的部分列更新重写会丢失源文件的加密元数据，导致生成的 segment 无法被任何读取器打开，也无法被 Compaction 重写。[#79053](https://github.com/StarRocks/starrocks/pull/79053)
- 当一个正在进行的导入在 `shutdown_staros_worker()` 释放全局 worker 之后到达 StarOS 支持的文件系统时，CN 在优雅关闭过程中可能会因 SIGSEGV 崩溃。[#79058](https://github.com/StarRocks/starrocks/pull/79058)
- `AsyncFlushOutputStream::close()` 在仍持有流自身互斥锁的情况下兑现了其 promise，因此在等待者已经销毁该流之后，I/O 线程会唤醒已释放内存上的 futex。[#79182](https://github.com/StarRocks/starrocks/pull/79182)
- 共享同一 shard group 的快照保护分区和快照后物理分区，其快照的 shard 可能会被 StarMgr 元数据同步删除，这使得快照恢复变得不安全，并可能表现为缺失的 tablet 错误。元数据同步期间也会忽略已被回收站移除的 shard group。[#78800](https://github.com/StarRocks/starrocks/pull/78800) [#76604](https://github.com/StarRocks/starrocks/pull/76604)
- 打包的 tablet 元数据读取器会探测一个打包分区中并不存在的按 tablet 划分的对象，并因此先付出一次本可避免的 HTTP 404 请求代价，原因是生产者和读取器对分区标记使用了不同的键方式。为此新增了一个针对 `NotFound` lake tablet 元数据读取的 BE 计数器。[#78466](https://github.com/StarRocks/starrocks/pull/78466) [#78451](https://github.com/StarRocks/starrocks/pull/78451)
- 集群中 Compaction 分数最高的存算分离分区可能在每一轮调度中都被纳入候选却始终未被启动，原因是候选项没有按最大 tablet 分数排序。此外，`compact_threads` 在运行时发生变化且限流器收缩时，也会丢失令牌。[#77482](https://github.com/StarRocks/starrocks/pull/77482) [#78087](https://github.com/StarRocks/starrocks/pull/78087)
- 在 FE 故障切换之后，lake alter 任务可能会卡住，因为回放一个挂起的在线重写任务时未能恢复其表状态预留。[#78517](https://github.com/StarRocks/starrocks/pull/78517)
- 在延迟加载的索引增加了 segment 内存占用之后，Rowset 元数据缓存条目仍保留其初始计费值，导致缓存低估了自身的内存占用。[#77893](https://github.com/StarRocks/starrocks/pull/77893)
- 主键 Compaction 根据压缩后的磁盘大小以及尚未加载的 Rowset 元数据来估算其读取块大小。[#78192](https://github.com/StarRocks/starrocks/pull/78192)
- `Tablet::get_average_row_size()` 在未持有 `_meta_lock` 的情况下遍历 `_rs_version_map`，这违反了该 map 声明时所约定的约束。[#79250](https://github.com/StarRocks/starrocks/pull/79250)
- 当读取的 schema 包含复杂类型列并且为谓词求值而重新排序时，`CACHE SELECT` 可能导致 CN 崩溃。[#77245](https://github.com/StarRocks/starrocks/pull/77245)
- 自 v3.5.0 起，`pipe_driver_queue_len` 指标一直在 BE 的 `/metrics` 输出中缺失。[#77890](https://github.com/StarRocks/starrocks/pull/77890)
- Profile 字典中存在一个拼写错误的 `ZoneMapIndexFiter` 键，它从未与 BE 实际输出的内容匹配；此外，扫描的 `SampleTime` 计数器报告的是块数而不是耗时。[#78728](https://github.com/StarRocks/starrocks/pull/78728) [#78732](https://github.com/StarRocks/starrocks/pull/78732)
- `BinaryColumnBase::replicate` 在计算总大小时发生了 32 位整数溢出，导致 BE 崩溃。[#77545](https://github.com/StarRocks/starrocks/pull/77545)
- 针对 `JAVA_OPTS_FOR_JDK_11` 和 `JAVA_OPTS_FOR_JDK_9_AND_LATER` 的警告信息未能充分说明：这些变量会直接覆盖 `JAVA_OPTS`，并且对它们的支持即将被移除。[#78328](https://github.com/StarRocks/starrocks/pull/78328)
- `sys_log_level` 的运行时变更会被写入配置，但从未被实际应用，尽管该配置项被文档标注为可变的。[#79200](https://github.com/StarRocks/starrocks/pull/79200)
- `paimon-reader` 没有继承所管理的 `libthrift` 版本。[#78747](https://github.com/StarRocks/starrocks/pull/78747)

## 4.0.14 {/* #4014 */}

发布日期：2026 年 8 月 11 日

### 行为变更 {/* #behavior-changes-2 */}

- 现在即使指定了目标列列表，向 Iceberg 或 Hive 表执行 `INSERT` 时的静态分区子句也会被校验。如果子句中指定的列不是该表的分区列，将会返回明确的报错，而不是被静默忽略。之前所有被接受的 `INSERT` 形式现在仍然会被接受。[#76659](https://github.com/StarRocks/starrocks/pull/76659)
- 当单个 chunk 展平后的结果超过可寻址字节上限时，`ARRAY` 和 `MAP` 构造函数现在会以 `CapacityLimitExceed` 错误失败，而不再是静默返回损坏的值——而这些损坏的值原本可能被 `CREATE TABLE AS SELECT`、`INSERT` 或物化视图刷新持久化。对于受影响的查询，请减小 `chunk_size` 或拆分该构造函数表达式。[#76419](https://github.com/StarRocks/starrocks/pull/76419)
- 除数不是常量的除法表达式（例如 `10 DIV c`）不再被视为单调的，这可以阻止不安全的 Zone Map 裁剪错误地丢弃满足谓词条件的行。对此类表达式进行过滤的查询，返回的行数可能会比早期版本更多；之前的结果其实是不正确的。像 `c DIV 10` 这样的单调形式仍然可以受益于该裁剪优化。[#76744](https://github.com/StarRocks/starrocks/pull/76744)
- 对于带有 GIN 倒排索引的列，`NOT MATCH` 不再返回值为 `NULL` 的行，这使其行为与 SQL 三值逻辑保持一致。依赖此前行为的查询将返回更少的行。[#75578](https://github.com/StarRocks/starrocks/pull/75578)
- 在 `"compression" = "zstd"` 下，`ARRAY`、`MAP` 和 `STRUCT` 列的 flat JSON 子列以及合成的 null 和偏移子列现在都会被压缩。此前这些内容是以原始 page 形式写入的，这可能导致 ZSTD 表在磁盘上占用的空间比用 LZ4 压缩的同一张表更大。只有升级之后写入的 segment 才会受到影响，因此随着 segment 被逐渐重写，现有表的体积会逐步缩小。[#76949](https://github.com/StarRocks/starrocks/pull/76949)
- 现在 Iceberg 分区缓存通过新的 catalog 属性 `iceberg_partition_cache_memory_usage_ratio`（默认值为 `0.1`）按内存而非条目数量来限定上限，其占用情况会体现在 `/api/memory_usage` 以及分钟级内存日志中。在内存压力下，缓存可能会比之前持有更少的条目；可以调高该比例以恢复之前的占用水平。[#76165](https://github.com/StarRocks/starrocks/pull/76165)
- FE 内存估算现在还会计入 map 和集合的内部开销——每个条目的节点以及底层存储表——而不再只统计抽样的键、值和元素。因此，像 Iceberg 元数据缓存这样的按权重限定的缓存，能够反映其真实占用情况，并在相同 `*_memory_usage_ratio` 下更早触发淘汰，这降低了 FE 内存使用量，但可能会增加缓存未命中。[#75971](https://github.com/StarRocks/starrocks/pull/75971)
- 当保活 GC 回收一个过期的外部扫描上下文时（该上下文由一个在未调用 `close_scanner` 的情况下异常退出的 Spark 或 Flink Connector 读取器遗留下来），现在会取消对应的 pipeline fragment。缓冲的扫描内存会在 `keep_alive_min` 加上一个 GC 间隔内被释放，而不再一直驻留直到 `query_timeout`。[#76535](https://github.com/StarRocks/starrocks/pull/76535)
- 转发给 Leader FE 的语句的审计日志现在会记录由 Leader 解析出的关系，因此 `QueriedRelations` 中保存的是完全限定的表名，并排除了 CTE 引用，与 Leader 记录的内容一致。只有当该语句是在本地执行、或者 Leader 未返回该列表时（例如在滚动升级期间），Follower 才会回退为使用本地采集方式。[#76387](https://github.com/StarRocks/starrocks/pull/76387)
- `Operation` 中 `SHOW ALTER TABLE OPTIMIZE` 列现在会显示 optimize 操作的可读描述，而不是像 `com.starrocks.sql.ast.OptimizeClause@b5dc069` 这样的内部对象地址。[#75948](https://github.com/StarRocks/starrocks/pull/75948)

### 功能优化 {/* #improvements-3 */}

- 支持了 Paimon 表中的复杂类型（`ARRAY`、`MAP` 和 `STRUCT`）；此前查询此类列可能导致 BE 崩溃。[#66784](https://github.com/StarRocks/starrocks/pull/66784)
- 为 `information_schema.materialized_views` 和 `SHOW MATERIALIZED VIEWS` 新增了 `LAST_REFRESH_TIME` 列。该列报告 `mv_rewrite_staleness_second` 检查所使用的数据新鲜度时间戳，这与现有的 `LAST_REFRESH_FINISHED_TIME`（刷新任务完成运行的时间）不同。[#71642](https://github.com/StarRocks/starrocks/pull/71642)
- 新增了可变 BE 配置项 `object_storage_client_cache_size`（默认值为 `8`），用于替代 S3 和 Azure Blob 客户端缓存中硬编码的容量。[#75851](https://github.com/StarRocks/starrocks/pull/75851)
- 由 `INSERT ... SELECT` 触发的基于文件系统的外部表元数据刷新，不再在持有 FE 内部元数据锁的情况下运行，因此缓慢的远端元数据访问不会再阻塞同一路径上无关的操作。[#73391](https://github.com/StarRocks/starrocks/pull/73391)
- 多语句（多表）事务 Stream Load 现在会先分发所有 all 的各表通道，然后再统一等待，而不是逐表分发并等待，这缩短了在同一 label 下写入多张表的 CDC 流水线的提交时间。[#76715](https://github.com/StarRocks/starrocks/pull/76715)
- 通过放宽或缩短每个阶段持有的表级锁，减少了 `INSERT OVERWRITE` 代码路径上的锁竞争。[#75828](https://github.com/StarRocks/starrocks/pull/75828)
- 大列容量限制的错误信息不再包含诸如 driver 地址和 operator 链之类的内部诊断信息，并修正了共享状态字符串中的 `Capaticy` 拼写错误。[#76303](https://github.com/StarRocks/starrocks/pull/76303)
- 存算分离模式下的主键 publish 现在会应用 `op_write.seg_delvecs` 中携带的每个 segment 的 delete vector，因此运行此版本的 BE 能够正确消费此类元数据，而不会遗留重复的主键行。[#76474](https://github.com/StarRocks/starrocks/pull/76474)
- 修复了安全漏洞（CVE）：将 Thrift 升级到 0.24.0，将 Netty 升级到 4.1.136.Final，将 PostgreSQL JDBC 驱动升级到 42.7.12，并移除了与其修复版本一同打包的存在漏洞的传递依赖，即 `bcprov-jdk15on`、已停止维护的 OkHttp 2.x 系列、`avro-ipc`（其中捆绑了 jQuery 1.4.2），以及 Jetty 客户端和安全相关 jar 包。[#76922](https://github.com/StarRocks/starrocks/pull/76922) [#76555](https://github.com/StarRocks/starrocks/pull/76555) [#76783](https://github.com/StarRocks/starrocks/pull/76783) [#76097](https://github.com/StarRocks/starrocks/pull/76097) [#76270](https://github.com/StarRocks/starrocks/pull/76270)

### 问题修复 {/* #bug-fixes-3 */}

修复了以下问题：

- Query Cache 可能会存储不完整的每个 tablet 的结果，并将其提供给后续查询，从而返回错误结果。[#77066](https://github.com/StarRocks/starrocks/pull/77066) [#77404](https://github.com/StarRocks/starrocks/pull/77404)
- 当启用 `enable_bucket_aware_execution_on_lake` 且 `GROUP BY` 列表是分桶列的超集时，对按 `bucket()` 分区的 Iceberg 表执行 `COUNT(DISTINCT)` 会返回计数偏大的结果。[#76601](https://github.com/StarRocks/starrocks/pull/76601)
- JSON 子字段下推在同一列的两个子字段键仅大小写不同时（例如 `get_json_string(c, 'Campaign')` 和 `get_json_string(c, 'campaign')`）会返回错误结果，这是因为生成的列名是按不区分大小写的方式解析的。现在会从下推中排除此类冲突。[#76594](https://github.com/StarRocks/starrocks/pull/76594) [#76593](https://github.com/StarRocks/starrocks/pull/76593)
- 对整数输入执行 `array_difference` 时，会先在 32 位输入类型下计算每个相邻差值，再扩展为 `BIGINT` 结果类型，因此超出 `INT` 范围的差值会溢出并返回错误结果。[#76569](https://github.com/StarRocks/starrocks/pull/76569)
- 将整列 `STRUCT` 与 `ROLLUP`、`CUBE` 或 `GROUPING SETS` 一起进行聚合时，会在计划阶段因 `StructType SlotRef must have an non-empty usedStructFiledPos` 失败。[#76804](https://github.com/StarRocks/starrocks/pull/76804)
- 在优化器中重建逻辑窗口 operator 时丢失了 `inputIsBinary` 标志，导致排名窗口预聚合所选择的二元输入合并行为失效。[#77058](https://github.com/StarRocks/starrocks/pull/77058)
- 由于 PARTITION TOP-N 节点的 partition-by 列被重写为一个在该节点之下已经解码过的字典 slot，查询可能会因 `Expr evaluate meet error: slot_id N not found` 而失败。[#75956](https://github.com/StarRocks/starrocks/pull/75956)
- 当类似 `col > X AND col < X` 这样矛盾的范围谓词折叠为空值集合，且同一列还被列对列的 join 谓词引用时，查询计划（包括 `EXPLAIN`）会因 `IllegalStateException` 而中止。[#75011](https://github.com/StarRocks/starrocks/pull/75011)
- 当考虑将带有非空常量 `ELSE` 子句的多分支 `CASE` 上的聚合下推到 join 之下时，计划会中止。[#75037](https://github.com/StarRocks/starrocks/pull/75037)
- 从定义形成循环的视图中进行 SELECT（`ALTER VIEW` 可能会创建此类循环）会因 `StackOverflowError` 导致的不明确的 `Unknown error` 而失败。现在会检测并报告循环定义。[#75033](https://github.com/StarRocks/starrocks/pull/75033)
- `GROUP BY ROLLUP`、`CUBE` 和 `GROUPING SETS` 的分组键列在分析阶段被报告为不可为空，这导致 Arrow Flight SQL 客户端得到不正确的结果 schema。[#76149](https://github.com/StarRocks/starrocks/pull/76149)
- 当第一个参数是未类型化的 `NULL` 字面量时，`array_contains` 和 `array_position` 会因 `class com.starrocks.type.NullType cannot be cast to class com.starrocks.type.ArrayType` 失败。[#76970](https://github.com/StarRocks/starrocks/pull/76970)
- 对于拥有 16 个以上析取项的 `OR` 谓词，某列合并后的空值比例总是被估计为 `1`，而不是各操作数空值比例的平均值，这扭曲了基数估算结果。[#75864](https://github.com/StarRocks/starrocks/pull/75864)
- 当全局 `sql_mode` 包含 `ERROR_IF_OVERFLOW` 时，加载值为 all `NULL` 的列的统计信息会失败，这是因为存储的空 min/max 字符串无法转换为该列类型。[#76684](https://github.com/StarRocks/starrocks/pull/76684)
- FE 扫描范围堆安全检查按每个物理分区执行一次，而不是按每个扫描节点执行一次，这导致在拥有数万个物理分区的表上，每次计划尝试都会消耗数分钟的 FE CPU 时间。[#76978](https://github.com/StarRocks/starrocks/pull/76978)
- 对通配符 `CHAR` 列（例如 `CAST(json_col->'$.x' AS char)`）的谓词会抛出 `std::length_error`，这是因为该列声明的长度 `-1` 被用于零填充。[#77444](https://github.com/StarRocks/starrocks/pull/77444)
- 当扫描谓词通过 `array_map` lambda 上提时，BE 会崩溃，这是因为重写操作深入到了 lambda 体内部。[#76380](https://github.com/StarRocks/starrocks/pull/76380)
- 当另一个消费者仍保持输入数组完全物化时，`UNNEST` 的 `STRUCT` 输出可能被裁剪得比 BE 为该输入数组物化的元素类型更窄。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- 分析 `__iceberg_transform_truncate` 或 `__iceberg_transform_bucket` 会就地修改共享的内置函数对象，将第一次分析的查询的精度和小数位数标记到其通配符 decimal 签名上。[#76777](https://github.com/StarRocks/starrocks/pull/76777)
- 对同步物化视图或 rollup 的同一基表列上的两个聚合（例如 `min(c)` 和 `max(c)`）进行查询改写时，会在成本估算阶段因 `missing statistic of col: ... mv_min_c` 而失败。[#75528](https://github.com/StarRocks/starrocks/pull/75528)
- 对其 Iceberg 基表执行 `rollback_to_snapshot` 后，物化视图可能会返回过期结果，这是因为负的过期时长被当作在 `mv_rewrite_staleness_second` 预算范围内被接受了。[#75924](https://github.com/StarRocks/starrocks/pull/75924)
- 在设置了 `mv_rewrite_staleness_second` 且 `query_rewrite_consistency = checked` 的情况下，对一个最近提交的分区进行链式局部刷新时，会不断刷新整个物化视图的新鲜度，而另一个分区却远超容差范围而持续滞后。现在过期基准时间改为该视图最后一次被确认为新鲜的时间。[#76758](https://github.com/StarRocks/starrocks/pull/76758)
- 基于未分区的 Delta Lake 或 Kudu 表定义的物化视图，即使在成功刷新之后，也从未被用于查询改写。[#76359](https://github.com/StarRocks/starrocks/pull/76359)
- FE 的 Iceberg manifest 数据文件缓存可能会提供缺少某个有效数据文件的缓存文件集合，而该文件集合仍能通过读取侧的完整性检查，导致扫描计划静默丢弃该文件，查询返回不完整的结果。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- 在删除某个分区字段后，对 Iceberg V1 表的查询会失败，这是因为被删除的 V1 分区字段仍会以 void transform 的形式保留在 spec 中，并保留其源列的名称。[#75149](https://github.com/StarRocks/starrocks/pull/75149)
- 配置了 OAuth2 客户端凭证的 Iceberg REST catalog，一旦其后台令牌刷新耗尽重试预算，就会导致每个请求都失败，直到该 catalog 被重新创建为止。现在该 catalog 会重建其会话并重试一次请求，每 60 秒最多重建一次；使用 `jwt` 安全机制或静态令牌的 catalog 不受此问题影响。[#76457](https://github.com/StarRocks/starrocks/pull/76457)
- 在执行线程仍在消费 Iceberg 增量扫描范围迭代器时将其关闭是不安全的，这种情况会在查询取消时发生。[#75953](https://github.com/StarRocks/starrocks/pull/75953)
- Iceberg REST catalog 下发的 GCS 凭证被忽略，导致 FE 元数据读取失败并报 `403 Forbidden`，原因是 gcs-connector 3.x 的配置键名被重命名了。[#75979](https://github.com/StarRocks/starrocks/pull/75979)
- 查询 Hive catalog 中的表时间歇性失败，先报 `out of sequence response`，接着报 `Unknown table`，原因是 `getTable()` 回退逻辑在读取超时后复用了同一个 Thrift 连接而未重新连接。[#76456](https://github.com/StarRocks/starrocks/pull/76456)
- 无法转换的 Paimon 谓词（例如对 `CASE` 表达式的比较）会丢弃整个合取式，而不是保留可转换的合取子项。[#66038](https://github.com/StarRocks/starrocks/pull/66038)
- `BOOLEAN` 列在 Parquet 文件中被排除在页级谓词下推之外，原因是 Parquet 列索引的 min/max 解码器没有针对 `BOOLEAN` 的处理分支。[#74752](https://github.com/StarRocks/starrocks/pull/74752)
- 使用 `enable_spill = true` 运行的流式预聚合可能耗尽内存，原因是当 sink 降级为受限内存模式时锁定的内存预算只计算了一次，可能会被固定在 `0`。[#76702](https://github.com/StarRocks/starrocks/pull/76702)
- 数据导入路径和列模式部分列更新路径可能构建出 `ARRAY` 或字符串列超出可寻址大小的 chunk，导致偏移量不再对应其所属的缓冲区。这两条路径现在都会限制并检查 chunk 容量。[#77163](https://github.com/StarRocks/starrocks/pull/77163)
- Parquet 文件中缺失的列被按照整个 Arrow 批次大小进行空值填充，而不是按限定的 chunk 大小填充，导致跨多个 chunk 处理的批次在同一个 chunk 内产生长度不一致的列并崩溃。[#75981](https://github.com/StarRocks/starrocks/pull/75981)
- 处于 `DECOMMISSION` 状态的副本可能被选为导入任务的主副本。由于该副本在导入仍在运行时最有可能被移除，导致整个导入任务随之以 `Fail to get tablet ...` 失败，而不是由写入 quorum 吸收单副本故障。现在除非没有其他健康候选副本，否则会跳过此类副本。[#77035](https://github.com/StarRocks/starrocks/pull/77035)
- BE 在导入落盘（spill）期间崩溃，原因是 `LoadChunkSpiller` 使用未同步的空值检查作为其初始化标志，使得竞争中的 memtable-flush 线程可能使用一个 serde 尚未就绪的 spiller。[#76098](https://github.com/StarRocks/starrocks/pull/76098)
- 跨越缓冲区扩容边界的多字符 CSV 分隔符会导致 CSV reader 出现堆 use-after-free，可通过 `FILES()` 表函数、Broker Load 以及 Hive 文本连接器触发。[#76718](https://github.com/StarRocks/starrocks/pull/76718)
- 导入格式错误的 JSON 会导致 BE 出现堆缓冲区溢出，原因是数据质量错误消息是基于一个无边界的原始 JSON 指针构建的。[#76752](https://github.com/StarRocks/starrocks/pull/76752)
- 当通过 `jaeger_endpoint` 启用了 tracing 时，取消导入会导致 BE 或 CN 出现 SIGSEGV 崩溃，原因是 sink 的 `close_wait` 不是幂等的。[#76869](https://github.com/StarRocks/starrocks/pull/76869)
- 中止一个失败的 `INSERT INTO FILES()` 会抛出被吞掉的 NPE，原因是中止路径查找了一个表函数表（table function table）本不具有的数据库。[#75983](https://github.com/StarRocks/starrocks/pull/75983)
- `INSERT OVERWRITE` 的垃圾回收可能会为一个已被删除的表记录一次失败状态变更，原因是目标表的解析发生在获取表写锁之前。[#77212](https://github.com/StarRocks/starrocks/pull/77212)
- `SHOW CREATE ROUTINE LOAD` 在输出 `jsonpaths` 值时未对其中的双引号进行转义，生成了无法被解析或重放的 DDL。[#75755](https://github.com/StarRocks/starrocks/pull/75755)
- 在启用了文件捆绑（file bundling）的主键表上，重试聚合发布（aggregate publish）可能会在元数据缓存中查询一个只存在于缓存中的版本，并访问远端存储，从而留下悬空的 `prev_garbage_version`。现在计算新的基础版本时会读取持久化元数据。[#75904](https://github.com/StarRocks/starrocks/pull/75904)
- 存算分离模式下的发布操作可能写入缺少 tablet 页的 bundle tablet 元数据文件，导致该分区的发布操作因 `can not find tablet ... from shared tablet metadata` 而永久卡住。现在会拒绝此类文件，使故障保持为可重试的瞬时故障。[#76850](https://github.com/StarRocks/starrocks/pull/76850)
- CN 在对一个空 tablet 执行物理切分扫描（physical-split scan）时崩溃，原因是 `SparseRangeIterator::has_more()` 不是空值安全的，并且一次瞬时的 lake segment 加载失败被吞掉，而没有作为可重试错误暴露出来。[#75985](https://github.com/StarRocks/starrocks/pull/75985)
- CN 在为携带旧版 NGRAMBF 索引的物化视图构建 segment 时崩溃，该索引是旧版本 FE 在持久化时未包含其 `gram_num` 属性而遗留的。[#76989](https://github.com/StarRocks/starrocks/pull/76989)
- 当聚合 `IN` 运行时过滤器（runtime filter）的构建侧是常量列时，BE 会崩溃。[#74941](https://github.com/StarRocks/starrocks/pull/74941)
- 取消查询可能导致可落盘哈希 JOIN 构建 Operator 出现 use-after-free，原因是其 `set_finishing` 即使在运行时状态已被取消的情况下仍会执行落盘启动路径。[#76633](https://github.com/StarRocks/starrocks/pull/76633)
- BE 或 CN 在关闭过程中可能因 `std::bad_weak_ptr` 而中止，原因是一个被废弃的 pipeline driver 的全局运行时过滤器计时器从未被取消调度。[#76252](https://github.com/StarRocks/starrocks/pull/76252)
- 由于 bRPC stub 缓存清理定时任务被取消调度但从未被移除，导致内存泄漏。[#75973](https://github.com/StarRocks/starrocks/pull/75973)
- 某个查询的 `ConnectContext`，连同其所引用的整个 `ExecPlan` 对象图，一直被固定在一个池化的 query-deploy worker 的线程局部变量（thread-local）中。[#76366](https://github.com/StarRocks/starrocks/pull/76366)
- `PipeObservable::defer_notify_sink()` 发出的是源事件而不是 sink 事件，导致一个阻塞在 `OUTPUT_FULL` 上的 driver 可能会一直阻塞，直到有一个不相关的事件到达。[#76782](https://github.com/StarRocks/starrocks/pull/76782)
- `ThreadPool` 任务抛出的异常默认被吞掉，并且该任务仍被计为已完成。[#76863](https://github.com/StarRocks/starrocks/pull/76863)
- 当致命信号处理器在重新抛出信号之前发生停滞时，BE 会在崩溃标志被设置的情况下继续运行，从而持续向 FE 报告 `SHUTDOWN`。现在会强制该进程退出。[#76491](https://github.com/StarRocks/starrocks/pull/76491)
- 删除一个 catalog 时，在读锁下验证其是否存在，却在另一个单独的写锁下执行移除，导致对同一个 catalog 的两次并发删除都可能通过检查。[#76778](https://github.com/StarRocks/starrocks/pull/76778)
- Java UDF 在 JDK 21 及更高版本上运行失败并报 `NoSuchMethodException: java.nio.DirectByteBuffer.(long,int)`，原因是该私有构造函数在 JDK 21 中已被移除。[#75666](https://github.com/StarRocks/starrocks/pull/75666)
- 在负载均衡器之后，每个以预处理语句（prepared statement）打开连接的 ADBC 客户端都会失败，原因是转发到另一个 FE 的 `CreatePreparedStatement` 或 `ClosePreparedStatement` 携带的是 protobuf 消息名称，而不是 Flight SQL 的 action 类型。[#76310](https://github.com/StarRocks/starrocks/pull/76310)
- Arrow Flight SQL 服务的 FE classpath 中缺少 Arrow LZ4 和 ZSTD IPC 编解码器。[#76921](https://github.com/StarRocks/starrocks/pull/76921)

## 4.0.13 {/* #4013 */}

发布日期：2026 年 7 月 16 日

### 行为变更 {/* #behavior-changes-3 */}

- 带有常量操作数（在 FE 侧折叠）的 `LIKE` 谓词的转义处理方式现在与 MySQL 8 保持一致：`SELECT 'a\\b' LIKE 'a\\\\b'` 返回 `1`，`SELECT 'a\\b' LIKE 'a\\b'` 返回 `0`。依赖之前非 MySQL 转义语义的查询会返回不同的结果。[#74814](https://github.com/StarRocks/starrocks/pull/74814)
- `SHOW [FULL] FUNCTIONS` 现在始终会在 UDF 的 Properties 列中包含 `isolation` 属性（`shared` 或 `isolated`），这样用户无需重新创建函数即可判断该属性是否已设置。[#75255](https://github.com/StarRocks/starrocks/pull/75255)
- 带有下发凭证的 Iceberg REST catalog 重新使用表元数据缓存，恢复了此前绕过缓存的做法——该做法会将每个 `getTable()` 都发送给 REST catalog，并导致 AWS Lake Formation `Rate exceeded` 失败。被缓存的表现在会在每个刷新周期续签其凭证，并且 REST catalog 的表缓存过期时间也被额外限制为最长 3000 秒。[#75431](https://github.com/StarRocks/starrocks/pull/75431)

### 改进项 {/* #improvements-4 */}

- 为存算分离 tablet 元数据和事务日志增加了校验和保护。[#74924](https://github.com/StarRocks/starrocks/pull/74924)
- 为 `FRONTEND_STREAMING` 导入支持了事务日志与文件捆绑（file bundling）的合并。[#74460](https://github.com/StarRocks/starrocks/pull/74460)
- 限定存算分离模式下 schema change 任务对表的锁范围，以减少锁争用。[#75087](https://github.com/StarRocks/starrocks/pull/75087)
- 批量 tablet 强制删除标记现在每批次只获取一次 `TabletInvertedIndex` 写锁，而不是每个 tablet 获取一次。[#75616](https://github.com/StarRocks/starrocks/pull/75616)
- 新增 FE 指标，用于统计已提交事务的最大待发布（pending-publish）时间。[#75025](https://github.com/StarRocks/starrocks/pull/75025)
- 在窗口算子处理中为列升级（column upgrade）新增了内存限制检查。[#75821](https://github.com/StarRocks/starrocks/pull/75821)
- 在数组列的仅偏移量（offsets-only）读取路径中移除了不必要的逐行寻址操作。[#75861](https://github.com/StarRocks/starrocks/pull/75861)
- Iceberg 表的前台行数估算现在通过 manifest 元数据计算，而无需枚举每个数据文件。[#75280](https://github.com/StarRocks/starrocks/pull/75280)
- 修复了安全漏洞（CVE）：从 Hadoop 传递依赖中排除了存在漏洞的 `org.jline:jline`（jline-remote-telnet），并将 jackson-databind 升级到 2.21.4。[#75066](https://github.com/StarRocks/starrocks/pull/75066) [#75373](https://github.com/StarRocks/starrocks/pull/75373)

### 问题修复 {/* #bug-fixes-4 */}

修复了以下问题：

- 在复用已部署的 fragment 实例时，增量扫描范围调度可能会重新计算出不同的每驱动器（per-driver）布局，导致部分扫描范围未被消费，从而丢失数据行（例如来自 Hive 的 INSERT）。[#74674](https://github.com/StarRocks/starrocks/pull/74674)
- 通过 `FILES()` 或 Broker Load 读取的 Parquet 文件中，嵌套在 ARRAY/MAP/STRUCT 内的 INT96 时间戳未进行会话时区转换，返回结果会偏移了时区差值（顶层 INT96 列是正确的）。[#74868](https://github.com/StarRocks/starrocks/pull/74868)
- 审计日志未记录 `SELECT INTO OUTFILE` 导出的行数。[#74467](https://github.com/StarRocks/starrocks/pull/74467)
- 严格类型转换（strict cast）可能会因为 NULL 行的底层数据而抛出溢出错误，而该错误本应被忽略。[#74903](https://github.com/StarRocks/starrocks/pull/74903)
- `parse_json` 在处理无效输入时未遵循 `ALLOW_THROW_EXCEPTION` 设置。[#74976](https://github.com/StarRocks/starrocks/pull/74976)
- 在全局禁用的情况下，无法按表单独启用首次导入统计信息收集：现在显式设置的表属性优先于全局配置 `enable_statistic_collect_on_first_load`。[#74794](https://github.com/StarRocks/starrocks/pull/74794)
- 当 tablet 的 schema 与事务 schema 不一致时，对存算分离表进行部分列更新可能导致 BE 崩溃或静默数据损坏。[#74005](https://github.com/StarRocks/starrocks/pull/74005)
- 意外的 BE 进程重启。[#74424](https://github.com/StarRocks/starrocks/pull/74424)
- 当宽度或桶数为零时，Iceberg 的 `truncate`/`bucket` 分区转换会导致 BE 崩溃（SIGFPE）。[#74998](https://github.com/StarRocks/starrocks/pull/74998)
- `FragmentContext::set_final_status` 中空的 `driver_executor` 导致的 BE 崩溃。[#75030](https://github.com/StarRocks/starrocks/pull/75030)
- 事务开始与自动清理（autovacuum）之间的竞争可能会删除仍在使用的事务日志，导致分区的发布操作永久卡住（提示 “Both txn_log and corresponding tablet_meta missing”）。[#74906](https://github.com/StarRocks/starrocks/pull/74906)
- `avg(DISTINCT x)` 被错误地改写为使用 sum/count 物化视图，导致返回结果错误。[#75071](https://github.com/StarRocks/starrocks/pull/75071)
- TopN RANK 排序中的边界问题可能导致结果不正确。[#75045](https://github.com/StarRocks/starrocks/pull/75045)
- 当分隔符为空时，`split` / `split_part` / `str_to_map` 在遇到非法 UTF-8 输入时可能发生越界读取。[#75068](https://github.com/StarRocks/starrocks/pull/75068)
- `ALTER TABLE ... MODIFY COLUMN ... AFTER` 一个不存在的列现在会返回明确的错误信息。[#75073](https://github.com/StarRocks/starrocks/pull/75073)
- 在计算类型的最小值对 -1 取模时，`mod()` / `pmod()` 会导致 BE 崩溃（SIGFPE）。[#74980](https://github.com/StarRocks/starrocks/pull/74980)
- 当宽度为负数或极大值时，`bar()` 会无限制地增长内存占用（存在潜在的 DoS 风险）；现在此类输入会被拒绝并返回错误。[#75143](https://github.com/StarRocks/starrocks/pull/75143)
- 在移除多语句的 stream load 任务时，未注销对应的事务状态回调。[#75188](https://github.com/StarRocks/starrocks/pull/75188)
- 在落盘分区排序（spill partition sorting）过程中取消查询时发生崩溃。[#75140](https://github.com/StarRocks/starrocks/pull/75140)
- 在执行表函数（table function）时未强制执行查询内存限制。[#75179](https://github.com/StarRocks/starrocks/pull/75179)
- 选择名为 `floor` 或 `ceil` 的列时，在解析阶段会因 ClassCastException 而失败。[#75241](https://github.com/StarRocks/starrocks/pull/75241)
- 当之前的 chunk 在下游被修改时，`OrderedPartitionExchanger` 中出现 heap-use-after-free 问题。[#75279](https://github.com/StarRocks/starrocks/pull/75279)
- 修复了三处 FE 元数据锁的正确性竞争问题。[#74968](https://github.com/StarRocks/starrocks/pull/74968)
- 导入落盘（load spilling）在记录落盘指标时可能会访问一个缺失的查询上下文。[#75236](https://github.com/StarRocks/starrocks/pull/75236)
- 在不支持分层命名空间的存储账户上使用 ADLS2 `ListPaths` 会导致 CN 崩溃和 vacuum 失败。[#75166](https://github.com/StarRocks/starrocks/pull/75166)
- BE/CN 的 JVM 指标输出了无效的 Prometheus `# TYPE` 行。[#75240](https://github.com/StarRocks/starrocks/pull/75240)
- JIT 代码生成将 LARGEINT 字面量截断为 64 位，导致结果错误。[#75137](https://github.com/StarRocks/starrocks/pull/75137)
- 在外部 Iceberg 表上组合执行 ALTER TABLE 会重新执行已排队的操作。[#74036](https://github.com/StarRocks/starrocks/pull/74036)
- 构建侧（build-side）列可空性不一致导致的嵌套循环连接（nested-loop join）崩溃。[#75343](https://github.com/StarRocks/starrocks/pull/75343)
- Iceberg manifest 列统计信息现在采用选择性缓存，以避免 FE 内存占用过高。[#75395](https://github.com/StarRocks/starrocks/pull/75395)
- `addPhysicalPartition` 每次调用只能创建一个物理分区，导致随机分布表的物理分区回填（backfill）极其缓慢。[#75430](https://github.com/StarRocks/starrocks/pull/75430)
- `information_schema.task_runs` 谓词查找中的 SQL 注入漏洞。[#75520](https://github.com/StarRocks/starrocks/pull/75520)
- 当一个查询中多个 UNNEST 调用引用同一个数组列时发生 BE 崩溃（SIGSEGV）。[#75012](https://github.com/StarRocks/starrocks/pull/75012)
- 跨 exchange 节点的嵌套字典编码表达式转换不正确。[#75246](https://github.com/StarRocks/starrocks/pull/75246)
- 当优化器复制表达式时，join 倾斜提示丢失。[#68964](https://github.com/StarRocks/starrocks/pull/68964)
- 收集视图引用的表时未跳过 CTE 引用。[#74813](https://github.com/StarRocks/starrocks/pull/74813)
- 当结构体字段名不是有效的 JSON 路径时，在 `CAST(json AS STRUCT<...>)` 上发生 BE 中止。[#75355](https://github.com/StarRocks/starrocks/pull/75355)
- 临时 Parquet 字典编码列可能泄漏到执行计划的上层。[#74452](https://github.com/StarRocks/starrocks/pull/74452)
- 排序列消除优化导致结果不正确。[#74983](https://github.com/StarRocks/starrocks/pull/74983)
- UNNEST 结果结构体类型未与其输入数组元素类型保持一致地收窄。[#75445](https://github.com/StarRocks/starrocks/pull/75445)
- FE 的 EOS 取消与 BE 的第二阶段部署之间的竞争可能将成功完成的查询标记为已取消。[#75009](https://github.com/StarRocks/starrocks/pull/75009)
- join 重排序裁剪可能会丢弃谓词仍然引用的列。[#74791](https://github.com/StarRocks/starrocks/pull/74791)
- 当元数据镜像转储未能获取某些数据库锁时，全局元数据锁未被释放，导致后续元数据操作被阻塞。[#75488](https://github.com/StarRocks/starrocks/pull/75488)
- `StringSearch::_pattern` 未被初始化，`split_debug_symbol` 日志输出不正确。[#75614](https://github.com/StarRocks/starrocks/pull/75614)
- 使用单字符通配符 `_` 的 `LIKE` 在带有 GIN 倒排索引的列上返回了错误结果。[#75551](https://github.com/StarRocks/starrocks/pull/75551)
- 在存算分离主键索引重建过程中，segment 迭代器向量可能出现位置错位。[#74887](https://github.com/StarRocks/starrocks/pull/74887)
- 启用文件捆绑后，由于孤立的捆绑 segment 未被标记为共享，vacuum 可能会删除仍被同级 tablet 引用的捆绑文件；随后的发布会因 “Object ... does not exist” 而失败。[#75689](https://github.com/StarRocks/starrocks/pull/75689)
- `histogram()` 在桶数非正时发生崩溃；现在会返回错误。[#75041](https://github.com/StarRocks/starrocks/pull/75041)
- 当扁平 JSON 列从 NOT NULL 变为可为空时，发生 Compaction 崩溃（`JsonMergeIterator` 中的 CHECK 失败）。[#75680](https://github.com/StarRocks/starrocks/pull/75680)
- 当 join 调优指南重建 join 时，常见谓词运算符丢失。[#75773](https://github.com/StarRocks/starrocks/pull/75773)
- 由于 `OptExpression` 中不可变的输入列表导致 `ApplyTuningGuideRule` 中出现 `UnsupportedOperationException`。[#70785](https://github.com/StarRocks/starrocks/pull/70785)
- 对于存算分离表，`SHOW PARTITIONS` 和 `partitions_meta` 报告的是逻辑分区的桶数，而不是每个物理分区的桶数。[#75734](https://github.com/StarRocks/starrocks/pull/75734)
- `NLJoinProbeOperator::pull_chunk` 中的内存分配异常导致 BE 崩溃，而不是使查询失败。[#75788](https://github.com/StarRocks/starrocks/pull/75788)
- `SHOW CREATE ROUTINE LOAD` 在第一个导入属性子句之前输出了多余的逗号，使输出无法执行。[#75522](https://github.com/StarRocks/starrocks/pull/75522)
- CTAS（`CREATE TABLE AS SELECT`）不接受 `ENGINE` 子句，这使得通过 CTAS 实现流批一体变得不可能。[#75771](https://github.com/StarRocks/starrocks/pull/75771)
- 基于 null-safe-equal（`<=>`）join 条件的 OR 谓词被错误地重写为 `UNION ALL`，从而返回错误结果。[#75038](https://github.com/StarRocks/starrocks/pull/75038)
- 对于带有子分区的表，Query Cache 归一化发生崩溃。[#75789](https://github.com/StarRocks/starrocks/pull/75789)
- 当 all 非空输入数组为空时，`array_map` / `transform` 会丢弃 NULL 行。[#75141](https://github.com/StarRocks/starrocks/pull/75141)
- `regexp_extract_all` 在零长度捕获组上陷入无限循环。[#75798](https://github.com/StarRocks/starrocks/pull/75798)
- 对于名称中包含 `.` 的键，扁平 JSON 子字段读取会返回 NULL，这在谓词下推时还可能导致静默的行丢失。[#75583](https://github.com/StarRocks/starrocks/pull/75583)
- UNNEST 输出结构体子字段是按照输出自身的访问组而不是输入数组的访问组进行裁剪的，这可能会裁剪掉仍然需要的子字段。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- FE 的 Iceberg manifest 数据文件缓存可能提供不完整的文件集合，在扫描规划中静默丢弃某个数据文件，并导致查询结果计数偏低。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- Iceberg 表元数据缓存在 INSERT 提交后未被失效，导致后续查询可能错过最新的快照。[#67230](https://github.com/StarRocks/starrocks/pull/67230)

## 4.0.12 {/* #4012 */}

发布日期：2026 年 6 月 25 日

### 行为变更 {/* #behavior-changes-4 */}

- 在读取使用 `isAdjustedToUTC=false`（时区无关）写入的 Parquet 文件中的 INT64 时间戳时，`SELECT FROM FILES()` 以及 broker/stream LOAD 不再根据会话时区偏移量对数值进行偏移。此类时间戳现在按照挂钟时间读取，与 Trino、Spark 和 Impala 保持一致。此前，每当会话时区不是 UTC 时，数值就会发生偏移。[#73674](https://github.com/StarRocks/starrocks/pull/73674)
- 当源数据带有明确的用户指定长度（catalog 列引用、`CAST AS VARCHAR(N)`，或字符串字面量）时，CTAS（`CREATE TABLE AS SELECT`）现在会保留声明的 `VARCHAR(N)` 长度，而不是将其放宽为 `VARCHAR(1048576)`。这样可以保持长度约束的可执行性，并使 DDL 与 dbt 模式契约保持一致。物化视图的物化过程仍然像以前一样放宽列长度。[#73498](https://github.com/StarRocks/starrocks/pull/73498)
- Paimon 连接器在计算扫描分片时现在会遵循会话变量 `connector_max_split_size`，而不是始终使用默认值，因此调整该变量现在会影响 Paimon 扫描的并行度。[#71756](https://github.com/StarRocks/starrocks/pull/71756)

### 改进项 {/* #improvements-5 */}

- 通过在常量输入的常量求值阶段折叠转换，优化了 `base64_to_bitmap`。[#74684](https://github.com/StarRocks/starrocks/pull/74684)
- `ngram_search` 现已支持非常量 needle（搜索词可以是列表达式，而不仅限于常量）。[#74675](https://github.com/StarRocks/starrocks/pull/74675)
- Arrow 到 JSON 的转换器现已支持 `LARGE_LIST` 和 `FIXED_SIZE_LIST` 类型。[#73714](https://github.com/StarRocks/starrocks/pull/73714)
- 新增了一个可选选项，用于在统计信息采集期间隔离宽字符串列，以降低内存压力。[#73258](https://github.com/StarRocks/starrocks/pull/73258)
- `information_schema.COLUMNS` 现在会填充 `DATETIME_PRECISION` 字段。[#74623](https://github.com/StarRocks/starrocks/pull/74623)
- 将 `InformationSchemaDataSource` 和 `FrontendServiceImpl` 中的数据库读锁放宽为表级密集锁，以提升并发性能。[#73936](https://github.com/StarRocks/starrocks/pull/73936) [#73913](https://github.com/StarRocks/starrocks/pull/73913)
- 针对存算一体集群，将数据库写锁收窄为表级密集写锁，并将副本行数更新限定在表锁范围内。[#74523](https://github.com/StarRocks/starrocks/pull/74523) [#74521](https://github.com/StarRocks/starrocks/pull/74521)
- 将 Routine Load broker RPC 移出了单任务写锁范围，以减少锁竞争。[#73591](https://github.com/StarRocks/starrocks/pull/73591)
- 将 JDBC `REMARKS` 的获取操作延迟到 `getTable()` 热路径之外执行，以加速 JDBC catalog 的元数据访问。[#73488](https://github.com/StarRocks/starrocks/pull/73488)
- 为 `information_schema.tables_config` 查询下推了 `table_name` 谓词。[#73210](https://github.com/StarRocks/starrocks/pull/73210)
- 在 `BackendLoadStatistic` 中跳过了单一存储介质 BE 上的逐副本扫描。[#73555](https://github.com/StarRocks/starrocks/pull/73555)
- 为 MySQL 通道结果发送路径新增了写超时，以防止连接卡死。[#73646](https://github.com/StarRocks/starrocks/pull/73646)
- 新增了 catalog 回收站大小的 gauge 指标。[#74440](https://github.com/StarRocks/starrocks/pull/74440)
- 新增了 vacuum 批次大小和重试次数指标，并为 lake vacuum 的重试退避引入了去相关抖动（jitter），以减少重试风暴。[#74112](https://github.com/StarRocks/starrocks/pull/74112) [#74108](https://github.com/StarRocks/starrocks/pull/74108)
- 升级了第三方依赖以修复安全漏洞（CVE）：将 Netty 升级到 4.1.135.Final、Tomcat 升级到 9.0.118、Thrift 升级到 0.23.0。[#74668](https://github.com/StarRocks/starrocks/pull/74668) [#73797](https://github.com/StarRocks/starrocks/pull/73797) [#73625](https://github.com/StarRocks/starrocks/pull/73625)

### Bug 修复 {/* #bug-fixes-5 */}

修复了以下问题：

- 成功提交的多语句事务 Stream Load 在 `information_schema.loads` 和 `SHOW STREAM LOAD` 中会一直显示为 `PREPARING`。[#74386](https://github.com/StarRocks/starrocks/pull/74386)
- 在会话时区与 Asia/Shanghai 不同的集群上，由于导入时间在 BE/FE 的 thrift 边界之间以不带时区的本地时钟字符串形式传递，导致 `information_schema.loads` 中的数据行被静默丢弃。[#73365](https://github.com/StarRocks/starrocks/pull/73365)
- 由于单位不匹配，显式事务的 `COMMIT` 在等待数据库写锁时只等待了 `query_timeout` 毫秒（而非秒）。[#73549](https://github.com/StarRocks/starrocks/pull/73549)
- 在执行 `ALTER TABLE ... ADD COLUMN` 之后，`current_timestamp` / `now()` 列的默认值会被显示为一个固定不变的字面量，并且在 FE 重启或 edit-log 重放时可能丢失。[#73455](https://github.com/StarRocks/starrocks/pull/73455)
- 在没有 `OPERATE ON SYSTEM` 权限的情况下查询 `sys.fe_memory_usage` / `sys.fe_locks` 时，返回的是容易让人误解的 RPC 失败信息，而不是明确的权限拒绝错误。[#73567](https://github.com/StarRocks/starrocks/pull/73567)
- 对于分区较多的表，自动按 key 刷新的 Hive 分区统计信息可能会使 Hive Metastore 过载。[#73563](https://github.com/StarRocks/starrocks/pull/73563)
- 在 schema change 期间读取 GTID 时存在空指针问题。[#74855](https://github.com/StarRocks/starrocks/pull/74855)
- 在下推 distinct 聚合后，未能对空的分析算子（analytic operator）进行裁剪。[#74810](https://github.com/StarRocks/starrocks/pull/74810)
- 行数为零可能导致分区统计信息损坏。[#74801](https://github.com/StarRocks/starrocks/pull/74801)
- 向量索引重写可能污染共享的表结构。[#74785](https://github.com/StarRocks/starrocks/pull/74785)
- 并行 profile 采集期间出现 `IllegalStateException`，已通过使 Tracer 支持 fork 感知修复。[#74746](https://github.com/StarRocks/starrocks/pull/74746)
- 在 FE 调用方超时后，BE 的 vacuum 任务未被中止。[#74694](https://github.com/StarRocks/starrocks/pull/74694)
- `ChunksPartitioner` 中的分区消费者错误未被正确传播，而是丢失了。[#74693](https://github.com/StarRocks/starrocks/pull/74693)
- `blockingAddTabletCtxToScheduler` 中存在锁不匹配问题。[#74596](https://github.com/StarRocks/starrocks/pull/74596)
- `azure_adls2_oauth2_client_endpoint` 配置字段名称存在拼写错误。[#74581](https://github.com/StarRocks/starrocks/pull/74581)
- Pipeline observer 在算子状态转换被遗漏时未收到通知。[#74557](https://github.com/StarRocks/starrocks/pull/74557)
- 当 retain-boundary 元数据丢失时，上报的 vacuum 水位线不正确。[#74429](https://github.com/StarRocks/starrocks/pull/74429)
- 在执行 `updateSchemaBackendId` 期间，`MaterializedIndexMeta` 上存在数据竞争。[#74412](https://github.com/StarRocks/starrocks/pull/74412)
- 非主键表的副本可能会出现永久性版本空洞并卡住；现在可以自我修复。[#74408](https://github.com/StarRocks/starrocks/pull/74408)
- 当 JIT 编译失败时，`LLVMContext` 存在释放后使用（use-after-free）问题。[#74396](https://github.com/StarRocks/starrocks/pull/74396)
- `ADMIN SHOW REPLICA STATUS` 中缺失副本行存在列不匹配问题。[#74393](https://github.com/StarRocks/starrocks/pull/74393)
- 对于混合 float/int WHEN 及结果类型的 `CASE WHEN`，生成了无效的 JIT IR。[#74382](https://github.com/StarRocks/starrocks/pull/74382)
- 当集群快照持续失败时，`CatalogRecycleBin` 会被冻结。[#74379](https://github.com/StarRocks/starrocks/pull/74379)
- 现在，针对同一显式事务中先前已修改过的表进行部分列更新时，会返回明确的错误并被拒绝。[#74344](https://github.com/StarRocks/starrocks/pull/74344)
- 不可变分区更新未使用该事务的计算资源。[#74316](https://github.com/StarRocks/starrocks/pull/74316)
- 分区 JOIN 导致的潜在越界错误。[#74315](https://github.com/StarRocks/starrocks/pull/74315)
- 数据库级 UDF 在重命名目标数据库后未能恢复到 FE Follower 节点。[#74313](https://github.com/StarRocks/starrocks/pull/74313)
- 非根复合谓词返回了 `EOF` 而不是 `NotPushDown`。[#74218](https://github.com/StarRocks/starrocks/pull/74218)
- 持久化 Routine Load 的 `origStmt` 时，表名未加反引号。[#74188](https://github.com/StarRocks/starrocks/pull/74188)
- assert-num-rows 中的断言名称查找错误。[#74178](https://github.com/StarRocks/starrocks/pull/74178)
- 聚合时使用了类型不匹配的聚合函数。[#74159](https://github.com/StarRocks/starrocks/pull/74159)
- 被强制终止的任务运行未被归档，且会话前缀的任务运行超时未生效。[#74146](https://github.com/StarRocks/starrocks/pull/74146)
- `RENAME` 和 `SWAP`（针对表和物化视图）现在会获取数据库写锁，以避免并发修改问题。[#74100](https://github.com/StarRocks/starrocks/pull/74100)
- 在主键表多语句事务中批量处理 op_writes 时，复合 Rowset 统计信息未进行求和。[#74059](https://github.com/StarRocks/starrocks/pull/74059)
- 当去重聚合源完成时，未通知 sink。[#74055](https://github.com/StarRocks/starrocks/pull/74055)
- 删除 `_statistics_` 后，`pipe_file_list` 未被重新创建。[#73970](https://github.com/StarRocks/starrocks/pull/73970)
- `TabletInvertedIndex.deleteTablets` 中发生崩溃，已通过快速路径跳过空输入进行修复。[#73955](https://github.com/StarRocks/starrocks/pull/73955)
- 任务 manager 可能为某次任务运行写入非法的 edit log。[#73882](https://github.com/StarRocks/starrocks/pull/73882)
- 数据目录加载线程上的 `set_thread_name` 竞争问题。[#73862](https://github.com/StarRocks/starrocks/pull/73862)
- `TabletSinkSender::_send_chunk_by_node` 中的竞争条件。[#73820](https://github.com/StarRocks/starrocks/pull/73820)
- `OlapTableSink` 中的内存统计不正确。[#73807](https://github.com/StarRocks/starrocks/pull/73807)
- 连接器读取字节数统计不正确。[#73799](https://github.com/StarRocks/starrocks/pull/73799)
- `BACKUP ON (ALL FUNCTION)` / `(ALL EXTERNAL CATALOGS)` 失败。[#73790](https://github.com/StarRocks/starrocks/pull/73790)
- 当 all 值为空时，`NullableColumnUnaryFunction` 丢失了小数精度（scale）。[#73789](https://github.com/StarRocks/starrocks/pull/73789)
- 当子 writer 没有任何追加操作时，FlatJSON 发生崩溃。[#73730](https://github.com/StarRocks/starrocks/pull/73730)
- 在 broker load 过程中，`LargeList` / `FixedSizeList` 无法转换为 JSON 列。[#73718](https://github.com/StarRocks/starrocks/pull/73718)
- 在 JSON 导入过程中，嵌套类型的部分追加失败。[#73715](https://github.com/StarRocks/starrocks/pull/73715)
- 当分区被并发删除时，`StatisticsCalcUtils` 中出现 NPE。[#73711](https://github.com/StarRocks/starrocks/pull/73711)
- `RuntimeProfileParser` 中未能解析带小数值的单位计数器。[#73683](https://github.com/StarRocks/starrocks/pull/73683)
- 嵌套物化视图刷新期间出现 NPE。[#73644](https://github.com/StarRocks/starrocks/pull/73644)
- 在 lake `publish_log_version` 中未正确处理多语句事务。[#73423](https://github.com/StarRocks/starrocks/pull/73423)
- 现在会拒绝空的 `ALTER TABLE` 子句，并改进了 `OPTIMIZE` 回放逻辑。[#73352](https://github.com/StarRocks/starrocks/pull/73352)
- 当 Iceberg 元数据条目被固定（pinned）时发生磁盘缓存溢出。[#71651](https://github.com/StarRocks/starrocks/pull/71651)

## 4.0.11 {/* #4011 */}

发布日期：2026 年 6 月 5 日

### 行为变更 {/* #behavior-changes-5 */}

- 当在 `ALLOW_THROW_EXCEPTION` 模式下隐式 VARCHAR 转 JSON 解析失败时，`get_json_string` 及其他 `get_json_*` 函数现在会返回 JSON 解析错误，而不是 NULL。默认行为（在模式禁用时返回 NULL）保持不变。[#73199](https://github.com/StarRocks/starrocks/pull/73199)
- `pipeline_enable_large_column_checker` 现已默认启用。[#72798](https://github.com/StarRocks/starrocks/pull/72798)

### 功能优化 {/* #improvements-6 */}

- Lake 写路径的导入溢出文件现在采用扁平的单层目录结构，并将事务 ID 固化到每个文件名中，由基于事务 ID 的 vacuum 流程进行回收。这样可以将批量删除操作移出写入热路径，并使 vacuum 能够清理因 BE 崩溃而泄漏的溢出文件。[#73064](https://github.com/StarRocks/starrocks/pull/73064)
- SHOW 语句（例如 `SHOW GRANTS` 和 `SHOW WAREHOUSES`）现在被允许在显式事务中使用，因此自动发出 SHOW 的 BI/JDBC 客户端不再会破坏事务流程。[#72954](https://github.com/StarRocks/starrocks/pull/72954)
- Java UDAF 和 UDTF 现已支持 STRUCT 类型的参数和返回值。[#72911](https://github.com/StarRocks/starrocks/pull/72911)
- 标量 Java UDF 现已支持 STRUCT 类型的参数。[#72620](https://github.com/StarRocks/starrocks/pull/72620)
- Java UDF 现已支持 DATE 和 DATETIME 类型。[#72337](https://github.com/StarRocks/starrocks/pull/72337)
- Java UDF 现已支持嵌套的 ARRAY/MAP 类型。[#72283](https://github.com/StarRocks/starrocks/pull/72283)
- 新增 FE 配置项 `deploy_serialization_min_thread_pool_size`。[#72274](https://github.com/StarRocks/starrocks/pull/72274)
- 在发生 `add_partition_value` 去重命中时，跳过了冗余的分区键表达式构建。[#73156](https://github.com/StarRocks/starrocks/pull/73156)
- 避免了 `PaimonMetadata#getTableVersionRange` 中对 `latestSnapshot()` 的冗余调用。[#72892](https://github.com/StarRocks/starrocks/pull/72892)
- 在标量算子公共子表达式消除中，对可交换的 AND/OR 表达式进行了去重。[#72823](https://github.com/StarRocks/starrocks/pull/72823)

### Bug 修复 {/* #bug-fixes-6 */}

修复了以下问题：

- UDAF 缓存引入的内存泄漏问题。[#74025](https://github.com/StarRocks/starrocks/pull/74025)
- 聚合组合函数中存在的实现错误问题。[#74169](https://github.com/StarRocks/starrocks/pull/74169)
- 在存算分离模式下的合并事务日志模式中，未在每个发送方打开时重新记录分区级协调者认领信息，可能导致事务日志丢失的问题。[#73962](https://github.com/StarRocks/starrocks/pull/73962)
- 对使用自定义 `LocationProvider` 的 Iceberg 表读取失败的问题，通过在 `SerializableTable` 中延迟初始化 `LocationProvider` 进行了修复。[#73482](https://github.com/StarRocks/starrocks/pull/73482)
- 由 `de.javakaffee` `UnmodifiableCollectionsSerializer` 引起的序列化失败问题，现已替换为兼容 Java 17 的版本。[#73458](https://github.com/StarRocks/starrocks/pull/73458)
- `HdfsFsManager` 复制错误消息现在包含底层原因。[#73414](https://github.com/StarRocks/starrocks/pull/73414)
- `DeltaWriter::commit()` 中存在的 `SegmentFlushTask` 并发竞争问题。[#73371](https://github.com/StarRocks/starrocks/pull/73371)
- 排序合并 provider 的错误现在会传递给 fragment 上下文，而不是被丢弃。[#73337](https://github.com/StarRocks/starrocks/pull/73337)
- 在 Hive 视图上的 Ranger 行过滤/脱敏策略被跳过，导致视图或其基表上的策略未被应用的问题。[#73265](https://github.com/StarRocks/starrocks/pull/73265)
- 将 libthrift 升级到 0.23.0 以修复一个安全漏洞（CVE）。[#73243](https://github.com/StarRocks/starrocks/pull/73243)
- FE 文件描述符泄漏问题，通过复用 `HttpClient` 实例进行了修复。[#73239](https://github.com/StarRocks/starrocks/pull/73239)
- Parquet broker load 错误现在包含文件/列/行上下文信息。[#73236](https://github.com/StarRocks/starrocks/pull/73236)
- 在 Spark 连接器外部扫描中，输出 slot 的 `col_name` 为空时导致的 slot 查找失败问题。[#73225](https://github.com/StarRocks/starrocks/pull/73225)
- 在优雅退出过程中 `SinkBuffer` 出现崩溃的问题。[#73202](https://github.com/StarRocks/starrocks/pull/73202)
- Query Cache 与本地 shuffle 聚合冲突的问题。[#73194](https://github.com/StarRocks/starrocks/pull/73194)
- Hive 分区描述符在 fragment 销毁过程中出现的 use-after-free 问题。[#73176](https://github.com/StarRocks/starrocks/pull/73176)
- lake vacuum 中的线程安全问题，通过使用 `localtime_r` 进行了修复。[#73088](https://github.com/StarRocks/starrocks/pull/73088)
- 在查询上下文销毁期间，`PipelineTimerTask` `doRun` 与取消调度之间存在的竞态条件问题。[#73082](https://github.com/StarRocks/starrocks/pull/73082)
- 只读查询引擎路径上的锁争用问题，通过放宽数据库锁得到缓解。[#73067](https://github.com/StarRocks/starrocks/pull/73067)
- 在 JDBC catalog 中使用 SQL Server 表时，物化视图刷新失败的问题。[#72962](https://github.com/StarRocks/starrocks/pull/72962)
- `JDBCScanner::_init_jdbc_scanner` 中存在的 JNI 本地引用泄漏问题。[#72913](https://github.com/StarRocks/starrocks/pull/72913)
- 分区 TopN 可能丢失子节点输出列的问题。[#72848](https://github.com/StarRocks/starrocks/pull/72848)
- 在 INSERT OVERWRITE 重新规划之前未清除 `LambdaArgument.transformedOp` 导致执行计划错误的问题。[#72832](https://github.com/StarRocks/starrocks/pull/72832)
- 在外部资源清理期间持有协调者锁的问题。[#72830](https://github.com/StarRocks/starrocks/pull/72830)
- `Locker` 回滚现在具备异常安全性，并修复了解锁顺序问题。[#72789](https://github.com/StarRocks/starrocks/pull/72789)
- `ColumnDict.merge` 中字节序不正确的问题，现已改用无符号字节序。[#72778](https://github.com/StarRocks/starrocks/pull/72778)
- 向临时 `std::string` 格式化时发生栈缓冲区溢出的问题。[#72728](https://github.com/StarRocks/starrocks/pull/72728)
- 在小型 LIMIT 上禁用聚合落盘时，现在会检查 HAVING 子句。[#72705](https://github.com/StarRocks/starrocks/pull/72705)
- 在排空 runtime_filter worker 时，因等待已转发的 RPC 而导致挂起的问题。[#72626](https://github.com/StarRocks/starrocks/pull/72626)
- 基于外连接构建的物化视图中，延迟物化 slot 可空性不正确的问题。[#72621](https://github.com/StarRocks/starrocks/pull/72621)
- 在应用普通 rowset 提交时，未保留 `merge_condition` 的问题。[#72542](https://github.com/StarRocks/starrocks/pull/72542)
- 克隆过程中 `TabletScheduler` / `TabletSchedCtx` 热路径上的锁争用问题，通过放宽数据库锁得到缓解。[#72475](https://github.com/StarRocks/starrocks/pull/72475)
- `Locker` 未能回滚部分密集锁获取操作的问题。[#72423](https://github.com/StarRocks/starrocks/pull/72423)
- 可溢出哈希连接探测崩溃问题。[#72397](https://github.com/StarRocks/starrocks/pull/72397)
- 在 JOIN USING transformer 中，COALESCE 的子节点现在会被转换为公共类型。[#72338](https://github.com/StarRocks/starrocks/pull/72338)
- 针对单表 proc 目录的 DB READ 锁持有范围过大的问题，现已收窄为按表级别持有。[#72334](https://github.com/StarRocks/starrocks/pull/72334)
- 缓存物化视图计划上下文时存在内存泄漏问题。[#72300](https://github.com/StarRocks/starrocks/pull/72300)
- FSE-v2 未为存算分离的有序 schema change 设置 schema。[#72235](https://github.com/StarRocks/starrocks/pull/72235)
- `ConsistencyChecker` 在周期性扫描中对 DB READ 锁的持有范围过大，现已收窄为按表级别持有 READ 锁。[#72218](https://github.com/StarRocks/starrocks/pull/72218)
- 查询 `information_schema.warehouse_queries` 时出现 BE 崩溃的问题。[#72019](https://github.com/StarRocks/starrocks/pull/72019)
- 在 CRLF CSV 输入中，闭合 enclose 之前未去除末尾的 `\r`。[#71866](https://github.com/StarRocks/starrocks/pull/71866)
- 查询 external catalog 时，Paimon 主键列被错误地标记为不可为空。[#71660](https://github.com/StarRocks/starrocks/pull/71660)
- 构建 JDBC URL 时，如果 URI 已以斜杠结尾，会多生成一个冗余的双斜杠，导致 ClickHouse 等要求严格的驱动程序出错。[#70992](https://github.com/StarRocks/starrocks/pull/70992)

## 4.0.10 {/* #4010 */}

发布日期：2026 年 5 月 9 日

### 行为变更 {/* #behavior-changes-6 */}

- 现在 `INSERT INTO FILES` 产生的错误消息中会对云存储凭据进行脱敏处理，防止在错误日志和 `SHOW LOAD` 输出中意外泄露密钥。[#71245](https://github.com/StarRocks/starrocks/pull/71245)
- StarRocks 不再允许在 Hive catalog 中对仅插入型 ACID Hive 表进行查询。此前由于未能识别 INSERT OVERWRITE 操作，此类查询可能会悄悄返回比实际可见行数更多的结果。受影响的表现在会返回明确的错误，而不是产生错误结果。[#71460](https://github.com/StarRocks/starrocks/pull/71460)

### 改进项 {/* #improvements-7 */}

- 在 Iceberg `PartitionData` 构建过程中添加了 Avro schema 缓存，以消除在分区较多的表上进行分区加载时冗余的 Jackson `ObjectMapper` 分配。[#72215](https://github.com/StarRocks/starrocks/pull/72215)
- 优化了 `CatalogRecycleBin.getAdjustedRecycleTimestamp`，避免每次调用都重建表 ID 映射，从而降低回收站清理和 tablet 调度的开销。[#72128](https://github.com/StarRocks/starrocks/pull/72128)
- `OlapTableSink.createLocation` 现在会在存算分离模式下批量执行 tablet 位置查询，消除了此前每个 tablet 都要发起 StarOS RPC 导致计划器关键区阻塞的问题。[#72041](https://github.com/StarRocks/starrocks/pull/72041)
- Java UDAF 实例现在每个查询仅加载并初始化一次，并在各 pipeline driver 实例之间复用，从而消除了在高 `pipeline_dop` 下 driver 准备开销随数量线性增长的问题。[#72038](https://github.com/StarRocks/starrocks/pull/72038)
- 新增 BE 指标 `starrocks_be_staros_shard_info_fallback_total` 和 `starrocks_be_staros_shard_info_fallback_failed_total`，用于跟踪 StarOS worker 在本地缓存未命中时退回到从 `starmgr` 获取分片信息的情况。[#71620](https://github.com/StarRocks/starrocks/pull/71620)
- 文件打包写入现在优先使用 tablet 本地聚合器，使得打包后的 tablet 元数据路径无需跨节点进行分片信息查询。[#71613](https://github.com/StarRocks/starrocks/pull/71613)
- 审计日志条目现在会包含每个查询所引用的表和视图。[#71596](https://github.com/StarRocks/starrocks/pull/71596)
- `INSERT INTO FILES` CSV 导出现在支持 `csv.enclose` 和 `csv.escape` 属性，用于控制字段引用和转义。[#71589](https://github.com/StarRocks/starrocks/pull/71589)
- 新增了基于 DN 模式的 LDAP 直接绑定认证，无需在单租户 LDAP 环境中配置管理员搜索账号。[#71559](https://github.com/StarRocks/starrocks/pull/71559)
- 为存算分离集群新增了 `starrocks_fe_tablet_num` 指标，与存算一体模式的指标集保持一致。[#71444](https://github.com/StarRocks/starrocks/pull/71444)
- `star_mgr_meta_sync_interval_sec` 现在可通过 `ADMIN SET FRONTEND CONFIG` 在运行时动态修改；新的时间间隔会在下一次同步周期生效，无需重启 FE。[#71675](https://github.com/StarRocks/starrocks/pull/71675)

### 问题修复 {/* #bug-fixes-7 */}

修复了以下问题：

- 在存算分离组合事务日志模式下存在一个竞态问题：按分区分发到协调器时，INSERT 可能将合法的事务日志误判为孤立日志并将其丢弃，导致事务停留在非 VISIBLE 状态。[#72237](https://github.com/StarRocks/starrocks/pull/72237)
- 在存算分离组合事务日志模式下，`_incremental_open_node_channel` 通道会静默丢弃事务日志的问题，原因是旧有的“sender_id == 0 收集 all 日志”规则不适用于增量通道。[#71992](https://github.com/StarRocks/starrocks/pull/71992)
- 当另一个线程在 profile 序列化期间重置计数器的最小/最大值时，`RuntimeProfile::to_thrift()` 可能导致 BE 以 `std::bad_optional_access` 崩溃的问题。[#72904](https://github.com/StarRocks/starrocks/pull/72904)
- 当其中一侧贡献了空值时，flat JSON 合并结果出现不一致的问题。[#72973](https://github.com/StarRocks/starrocks/pull/72973)
- 当用户在 `PROPERTIES` 中显式指定了 `format-version` 时，对 Iceberg 表执行 `CREATE TABLE` 会因“Multiple entries with same key: format-version”而失败的问题。[#72828](https://github.com/StarRocks/starrocks/pull/72828)
- `CompactionScheduler.startCompaction` 的锁范围过大，在单表关键操作期间持有数据库级别的 READ 锁，从而阻塞同一数据库中其他表的并发 DDL 操作。现已改为在数据库上使用 IS，并仅在目标表上使用 READ 锁。[#72178](https://github.com/StarRocks/starrocks/pull/72178)
- `StarMgrMetaSyncer.syncTableMetaInternal` 和 `syncTableColocationInfo` 在外部 StarOS RPC 调用期间持有数据库级 READ/WRITE 锁，导致在每次 RPC 期间该数据库中所有表的 CREATE/DROP/ALTER/RENAME 操作被冻结的问题。[#72108](https://github.com/StarRocks/starrocks/pull/72108)
- `StarMgrMetaSyncer.getAllPartitionShardGroupId` 在对 all cloud 内表及物理分区进行完整遍历时持有数据库级 READ 锁，导致在大型 catalog 下等待数据库写锁的 FE 线程出现阻塞的问题。[#71614](https://github.com/StarRocks/starrocks/pull/71614)
- `getTableNamesViewWithLock` 中存在一个冗余的数据库级 READ 锁。由于底层的 `nameToTable` 本身就是 `ConcurrentHashMap`，外层的锁只增加了竞争，并没有带来正确性上的好处。[#72042](https://github.com/StarRocks/starrocks/pull/72042)
- 只读的 `/api/{db}/{table}/_count` REST 接口中存在一个数据库级 WRITE 锁，而计算 `proximateRowCount()` 并不需要该锁。[#72053](https://github.com/StarRocks/starrocks/pull/72053)
- 由于分区版本出现断层而导致的批量发布死锁问题：tablet 分裂、schema change 以及变更作业等操作会通过推进 `nextVersion` 来预留版本，但并未进行相应的发布。[#71483](https://github.com/StarRocks/starrocks/pull/71483)
- 存算一体模式下，当预热 rowset 元数据的 LRU 缓存且缓存已满时发生死锁。[#71459](https://github.com/StarRocks/starrocks/pull/71459)
- 由于消费者注册与完成信号之间顺序不正确，`PipelineTimerTask` 可能会卡在 `waitUtilFinished` 状态。[#72058](https://github.com/StarRocks/starrocks/pull/72058)
- `ConnectorSinkPassthroughExchanger::accept` 中存在条件竞争，通过对 `_writer_count` 的越界向量访问导致 BE 出现 SIGSEGV 崩溃。[#71848](https://github.com/StarRocks/starrocks/pull/71848)
- `LoadChannel::get_load_replica_status` 中由于临时 `shared_ptr` 被析构而导致的 use-after-free 问题。[#71843](https://github.com/StarRocks/starrocks/pull/71843)
- 由于异步 RPC closure 处理中缺少引用计数递增，导致 information schema sink 出现 use-after-free 问题。[#71513](https://github.com/StarRocks/starrocks/pull/71513)
- `reverse(DecimalV3)` 中由于对 decimal 值宽度处理不当导致的 BE 崩溃。[#71834](https://github.com/StarRocks/starrocks/pull/71834)
- 当 `UNNEST` 生成的列的 define-expression 带有 ARRAY 类型时，由于该类型与下游全局字典生成不兼容，导致 BE 崩溃。[#72027](https://github.com/StarRocks/starrocks/pull/72027)
- 当使用无效的 transform 参数顺序（例如 `bucket(4, region)`）创建 Iceberg 外部表时，FE 出现 NPE；现在 FE 会返回正常的解析器错误。[#71917](https://github.com/StarRocks/starrocks/pull/71917)
- 当对某个表的首次查询未请求统计信息时（例如 `SELECT *`），Iceberg manifest 数据文件缓存条目缺少列统计信息的问题。[#71913](https://github.com/StarRocks/starrocks/pull/71913)
- 当表按 `bucket(col, N)` 分区时，由于 `PruneHDFSScanColumnRule` 注入了占位生成列，导致 Iceberg min/max 优化被静默跳过的问题。[#71863](https://github.com/StarRocks/starrocks/pull/71863)
- `AggregateJoinPushDownRule` 在对基于 Iceberg 基表的物化视图进行改写时失败，原因是比较的是 `Table.getId()` 而非身份标识，而连接器表 id 在计划重建过程中可能发生变化。[#71856](https://github.com/StarRocks/starrocks/pull/71856)
- 当 metastore 列出的某个分区在文件系统上的位置已不存在时，将 INSERT OVERWRITE 到 Hive 动态分区会失败；现在会在提交前创建缺失的分区目录。[#71810](https://github.com/StarRocks/starrocks/pull/71810)
- 当 Arrow 返回字典类型的列（包括嵌套在 array、struct 和 map 中的字典）时，Parquet 扫描器会出现失败（`Illegal converting from arrow type(dictionary) ...`）。[#71855](https://github.com/StarRocks/starrocks/pull/71855)
- 在 `ColocatedBackendSelector.Assignment` 增量批次之间，来自早期批次的过期扫描范围被遗留，导致文件被重新部署和重新扫描的问题。[#71789](https://github.com/StarRocks/starrocks/pull/71789)
- `PruneShuffleColumnRule` 在裁剪 Exchange shuffle 列后未更新 Join 的 `outputProperty`，导致下游分布不正确。[#72003](https://github.com/StarRocks/starrocks/pull/72003)
- 在多阶段物化视图改写的第一阶段，当 `PushDownJoinOnExpressionToChildProject` 被禁用时，由于缺少 project 节点而导致 shuffle 分布不正确。[#71075](https://github.com/StarRocks/starrocks/pull/71075)
- 当谓词规范化使同一个标量子查询占位符多次出现时，`ReplaceSubqueryRewriteRule` 中出现重复的 `Apply` 附加项。[#71155](https://github.com/StarRocks/starrocks/pull/71155)
- `EventScheduler` 中的一个短路问题，即已完成的 join probe 可能阻止 pipeline 转入完成状态。[#71740](https://github.com/StarRocks/starrocks/pull/71740)
- 通过 `aws.s3.iam_role_arn` 配置的 AWS assume-role 未应用到 JNI 扫描器（RCFile / Avro / SequenceFile / Hudi），导致出现 S3 403 错误的问题。[#71422](https://github.com/StarRocks/starrocks/pull/71422)
- 由于日期字面量与 Oracle NLS 格式不匹配，Oracle JDBC 谓词下推生成了无效的 SQL；现在字面量以 `date '...'` 形式输出。[#71412](https://github.com/StarRocks/starrocks/pull/71412)
- 存算分离模式下的一个问题：Follower FE 将 DDL 转发给 Leader 并仅等待 FE journal 回放，而遗漏了 StarMgr journal，导致建表后立即执行的查询出现 "no queryable replica" 错误。[#71263](https://github.com/StarRocks/starrocks/pull/71263)
- 主键表 tablet 的 `get_tablet_stats` 会针对每个 segment 通过 `get_del_vec_in_meta()` 重复加载整个 `TabletMetadata`。[#71672](https://github.com/StarRocks/starrocks/pull/71672)
- Arrow Flight 的一个问题：由于发出的是占位名称而非实际 schema，空结果集返回的列名为 `r`。[#71534](https://github.com/StarRocks/starrocks/pull/71534)
- 调整 CLONE 线程池大小时，`parallel_clone_task_per_path` 更新未包含存储路径计数的问题。[#71484](https://github.com/StarRocks/starrocks/pull/71484)
- 资源组用户分类器拒绝了以数字开头、但 `CREATE USER` 所允许的用户名的问题。分类器现在使用与 `CREATE USER` 相同的验证规则。[#71470](https://github.com/StarRocks/starrocks/pull/71470)
- 当 `isRegistered()` 为 false 时，`HttpServerHandler.channelInactive` 跳过了 `unregisterConnection`，导致早期失败请求的连接映射条目泄漏的问题。[#72006](https://github.com/StarRocks/starrocks/pull/72006)
- Java UDF JNI 调用（`NewObject`、`NewArray`、`NewStringUTF` 等）未检查异常或空返回值，导致静默失败或未定义行为的问题。[#71734](https://github.com/StarRocks/starrocks/pull/71734)
- `be_tablets.DATA_SIZE` 报告的是 `total_disk_size`（包括嵌入 rowset 的索引以及存算分离集群主键表 tablet 的持久化索引），而非 rowset 列数据字节数的问题。[#70735](https://github.com/StarRocks/starrocks/pull/70735)
- 即使没有需要删除的 shard，`StarMgrMetaSyncer` 仍会打印嘈杂的 "Failed to batch drop tablets" 警告。[#72209](https://github.com/StarRocks/starrocks/pull/72209)
- CVE-2026-42198（pgjdbc）和 CVE-2026-5598（BouncyCastle）：将 `org.postgresql:postgresql` 升级到 42.7.11，将 BouncyCastle 升级到 1.84。[#72797](https://github.com/StarRocks/starrocks/pull/72797)
- netty 中的 CVE：将 netty 升级到 4.1.133.Final。[#72905](https://github.com/StarRocks/starrocks/pull/72905)
- 通过升级 broker 中的 netty / jetty / awssdk / jackson 依赖，清理了 broker 的 CVE。[#72184](https://github.com/StarRocks/starrocks/pull/72184)
- 将 jetty-http 升级到 9.4.58.v20250814，以修复之前 jetty-http 版本中已知的 CVE。[#71762](https://github.com/StarRocks/starrocks/pull/71762)
- 由于 jetty 9.x 已停止维护（EOL）且上游未发布修复方案，暂时屏蔽了 CVE-2026-2332 以解除构建阻塞。[#71914](https://github.com/StarRocks/starrocks/pull/71914)

## 4.0.9 {/* #409 */}

发布日期：2026 年 4 月 16 日

### 行为变更 {/* #behavior-changes-7 */}

- 当 VARBINARY 列出现在嵌套类型（ARRAY、MAP 或 STRUCT）中时，StarRocks 现在会在 MySQL 结果集中正确地以二进制格式对这些值进行编码。此前会直接输出原始字节，这可能会破坏文本协议对 null 字节或不可打印字符的解析。此变更可能会影响处理嵌套类型中 VARBINARY 数据的下游客户端或工具。[#71346](https://github.com/StarRocks/starrocks/pull/71346)
- 当遇到不可重试的错误时（例如某一行导致超出主键大小限制），Routine Load 任务现在会自动暂停。此前由于 FE 事务状态处理程序未将此类错误识别为不可重试，任务会无限重试。[#71161](https://github.com/StarRocks/starrocks/pull/71161)
- `SHOW CREATE TABLE` 和 `DESC` 语句现在会显示 Paimon 外部表的主键列。[#70535](https://github.com/StarRocks/starrocks/pull/70535)
- 云原生 tablet 元数据获取操作（例如 `get_tablet_stats` 和 `get_tablet_metadatas`）现在使用专用线程池，而非共享的 `UPDATE_TABLET_META_INFO` 线程池。这可以防止元数据获取争用影响修复和其他任务。新线程池的大小可通过新增的 BE 参数进行配置。[#70492](https://github.com/StarRocks/starrocks/pull/70492)

### 功能优化 {/* #improvements-8 */}

- 新增会话变量以控制 MySQL 协议响应中 VARBINARY 值的编码行为，为客户端连接中的二进制结果编码提供精细化控制。[#71415](https://github.com/StarRocks/starrocks/pull/71415)
- 为集群快照新增 `snapshot_meta.json` 标记文件，以支持在快照恢复前进行完整性校验。[#71209](https://github.com/StarRocks/starrocks/pull/71209)
- 在 `WarehouseManager` 中新增了针对被静默吞没的异常的警告日志，以提升对静默失败的可观测性。[#71215](https://github.com/StarRocks/starrocks/pull/71215)
- 为 Iceberg 元数据表查询新增了监控指标，以支持性能监控和诊断。[#70825](https://github.com/StarRocks/starrocks/pull/70825)
- `regexp_replace()` 函数现在支持在 FE 查询规划期间进行常量折叠，从而降低包含常量字符串参数的查询的规划开销。[#70804](https://github.com/StarRocks/starrocks/pull/70804)
- 为 Iceberg 时间旅行查询新增了分类指标，以改进监控和性能分析。[#70788](https://github.com/StarRocks/starrocks/pull/70788)
- 在 update compaction 挂起时新增了日志输出，提升了对 Compaction 生命周期的可见性。[#70538](https://github.com/StarRocks/starrocks/pull/70538)
- `SHOW COLUMNS` 现在会为 PostgreSQL 外部表返回列注释。[#70520](https://github.com/StarRocks/starrocks/pull/70520)
- 新增支持在查询遇到异常时转储查询执行计划，提升了运行时失败的可诊断性。[#70387](https://github.com/StarRocks/starrocks/pull/70387)
- DDL 操作期间的 tablet 删除现在采用批量处理，降低了对 tablet 元数据的写锁争用。[#70052](https://github.com/StarRocks/starrocks/pull/70052)
- 为卡在错误状态且无法通过正常方式删除的同步物化视图新增了 Force Drop 恢复机制。[#70029](https://github.com/StarRocks/starrocks/pull/70029)

### 问题修复 {/* #bug-fixes-8 */}

修复了以下问题：

- 修复了 `START_TIME` 和 `END_TIME` 的 Query Profile 未按会话时区显示的问题。[#71429](https://github.com/StarRocks/starrocks/pull/71429)
- 修复了 `PushDownAggregateRewriter` 在处理 CASE-WHEN/IF 表达式时存在的共享对象变更 bug，该问题可能导致查询结果不正确。[#71309](https://github.com/StarRocks/starrocks/pull/71309)
- 修复了 `ThreadPool::do_submit` 在线程创建失败时触发的 use-after-free bug。[#71276](https://github.com/StarRocks/starrocks/pull/71276)
- 修复了 `information_schema.tables` 未正确转义等值谓词中特殊字符，导致结果不正确的问题。[#71273](https://github.com/StarRocks/starrocks/pull/71273)
- 修复了物化视图调度器在物化视图变为不活跃状态后仍继续运行的问题。[#71265](https://github.com/StarRocks/starrocks/pull/71265)
- 修复了 `UpdateTabletSchemaTask` 中并发 ALTER 作业之间的任务签名冲突问题，该问题可能导致 schema change 任务被跳过。[#71242](https://github.com/StarRocks/starrocks/pull/71242)
- 修复了行数估算在仅包含 MCV（最常见值）条目的直方图中产生 NaN 值的问题。[#71241](https://github.com/StarRocks/starrocks/pull/71241)
- 修复了 AWS SDK 集成中缺少对 AWS S3 Transfer Manager 依赖的问题。[#71230](https://github.com/StarRocks/starrocks/pull/71230)
- 修复了 `TaskManager` 调度器回调未校验当前节点是否为 Leader 的问题，该问题可能导致在 Follower 节点上重复执行任务。[#71156](https://github.com/StarRocks/starrocks/pull/71156)
- 修复了一个线程本地上下文污染问题，即在 Leader 转发的请求完成后，`ConnectContext` 信息未被清除。[#71141](https://github.com/StarRocks/starrocks/pull/71141)
- 修复了短路点查找中缺少分区谓词，导致查询结果不正确的问题。[#71124](https://github.com/StarRocks/starrocks/pull/71124)
- 修复了在 Stream Load 或 Broker Load 过程中分析生成列时，若生成列表达式引用的某列在导入 schema 中缺失，则会出现 NullPointerException 的问题。[#71116](https://github.com/StarRocks/starrocks/pull/71116)
- 修复了并行 segment 和 rowset 加载的错误处理路径中存在的 use-after-free bug。[#71083](https://github.com/StarRocks/starrocks/pull/71083)
- 修复了当写操作在同一发布批次中先于 Compaction 执行时，会遗留 delvec 孤立条目的问题。[#71049](https://github.com/StarRocks/starrocks/pull/71049)
- 修复了在内部检查查询进度时，查询通过 HTTP 环回出现在 `current_queries` 结果中的问题。[#71032](https://github.com/StarRocks/starrocks/pull/71032)
- CVE-2026-33870 和 CVE-2026-33871。[#71017](https://github.com/StarRocks/starrocks/pull/71017)
- 修复了 `SharedDataStorageVolumeMgr` 中的读锁泄漏问题。[#70987](https://github.com/StarRocks/starrocks/pull/70987)
- 修复了 `locate()` 函数的输入列和结果列在 BinaryColumns 内部共享同一个 NullColumn 引用，导致结果不正确的问题。[#70957](https://github.com/StarRocks/starrocks/pull/70957)
- 修复了在存算一体模式下执行 ALTER 操作时，安全 tablet 删除检查被错误应用的问题。[#70934](https://github.com/StarRocks/starrocks/pull/70934)
- 修复了 `_all_global_rf_ready_or_timeout` 中的一个竞态条件，该条件可能导致全局 runtime filter 无法被正确应用。[#70920](https://github.com/StarRocks/starrocks/pull/70920)
- 修复了 `ACCUMULATED` 指标宏中存在的 int32 溢出问题，该问题会导致指标值静默溢出。[#70889](https://github.com/StarRocks/starrocks/pull/70889)
- 修复了字典编码的 merge GROUP BY 查询中聚合结果不正确的问题。[#70866](https://github.com/StarRocks/starrocks/pull/70866)
- CVE-2025-54920。[#70862](https://github.com/StarRocks/starrocks/pull/70862)
- 修复了在 `set_finishing` 过程中由于哈希表状态处理不当，可能导致聚合中间结果落盘时出现数据丢失的问题。[#70851](https://github.com/StarRocks/starrocks/pull/70851)
- 修复了在禁用 `proxy_pass_request_body` 时，`content-length` 头未被重置的问题。[#70821](https://github.com/StarRocks/starrocks/pull/70821)
- 修复了导入操作的溢出目录在对象析构函数中（而非在 `DeltaWriter::close()` 期间）被清理的问题，该问题可能导致溢出数据被提前删除。[#70778](https://github.com/StarRocks/starrocks/pull/70778)
- 修复了来自 `FILES()` 的 `INSERT INTO ... BY NAME` 未能正确下推部分列集合的表结构的问题。[#70774](https://github.com/StarRocks/starrocks/pull/70774)
- 修复了连接器扫描节点在查询重试时未重置扫描范围源，导致重试时结果不正确的问题。[#70762](https://github.com/StarRocks/starrocks/pull/70762)
- 修复了主键表模型 tablet 在以 A→B→A 形式进行磁盘重新迁移期间，由于 GC 竞争可能导致 rowset 元数据丢失的问题。[#70727](https://github.com/StarRocks/starrocks/pull/70727)
- 修复了查询级别的 warehouse 提示泄漏了 `ConnectContext` 中 `ComputeResource` 对象，可能影响同一连接上后续查询的问题。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- 修复了 `MySqlScanNode` 和 `JDBCScanNode` 中冗余的合取条件导致 BE 出现与 `VectorizedInPredicate` 类型不匹配相关错误的问题。[#70694](https://github.com/StarRocks/starrocks/pull/70694)
- 修复了 Ubuntu 运行时环境中缺少 `libssl-dev` 依赖的问题。[#70688](https://github.com/StarRocks/starrocks/pull/70688)
- 修复了读取时未校验 Iceberg manifest 缓存完整性，导致缓存部分填充时扫描结果不正确的问题。[#70675](https://github.com/StarRocks/starrocks/pull/70675)
- 修复了 `_tablet_multi_get_rpc` 中存在重复闭包引用，可能导致 use-after-free 的问题。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- 修复了 Iceberg `ManifestReader` 中部分 manifest 缓存写入可能导致缓存条目不完整和扫描行为不正确的问题。[#70652](https://github.com/StarRocks/starrocks/pull/70652)
- 修复了处理包含 null 字面量元素的数组时，`array_map()` 发生崩溃的问题。[#70629](https://github.com/StarRocks/starrocks/pull/70629)
- 修复了处理大输入时 `to_base64()` 函数发生栈溢出的问题。[#70623](https://github.com/StarRocks/starrocks/pull/70623)
- 修复了来自 `FILES()` 的 `INSERT INTO ... BY NAME` 使用按位置的列映射而非按名称的列映射，导致数据被写入错误列的问题。[#70622](https://github.com/StarRocks/starrocks/pull/70622)
- 修复了 `NOT NULL` 约束被错误地下推到从 `FILES()` 推断出的表结构中，导致可为空列导入失败的问题。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- 修复了精确外部物化视图刷新在类 Iceberg 连接器场景下未能正确回退的问题。[#70589](https://github.com/StarRocks/starrocks/pull/70589)
- 修复了构造部分 tablet 表结构时出现 `num_short_key_columns` 不匹配，可能导致数据读取错误的问题。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- 修复了 `MaskMergeIterator` 中子迭代器耗尽时导致 BE 崩溃的问题。[#70539](https://github.com/StarRocks/starrocks/pull/70539)
- 修复了物化视图刷新任务反复刷新对应 Iceberg 快照已过期分区的问题。[#70523](https://github.com/StarRocks/starrocks/pull/70523)
- 修复了 starlet 配置参数无法设置的问题。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- 修复了无锁物化视图改写路径错误地回退到实时元数据，导致改写行为不一致的问题。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- 修复了 `JoinHashTable::merge_ht` 中针对基于表达式的 JOIN 键列未跳过占位行，导致 JOIN 结果不正确的问题。[#70465](https://github.com/StarRocks/starrocks/pull/70465)
- 修复了 `InformationFunction` 中存在不正确的相等比较，可能在某些查询中产生错误结果的问题。[#70464](https://github.com/StarRocks/starrocks/pull/70464)
- 修复了 `__iceberg_transform_bucket` 内部函数中列类型不匹配的问题。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- 修复了当 Iceberg 快照时间戳非单调递增时，Iceberg 物化视图刷新失败的问题。[#70382](https://github.com/StarRocks/starrocks/pull/70382)
- 修复了用户身份认证凭据在审计日志和 SQL 脱敏输出中被暴露的问题。[#70360](https://github.com/StarRocks/starrocks/pull/70360)
- 修复了在启用物理切分的情况下扫描空 tablet 时 CN 发生崩溃的问题。[#70281](https://github.com/StarRocks/starrocks/pull/70281)
- 修复了在查询优化期间消除冗余的 CAST 之后，VARCHAR 列长度未被保留的问题。[#70269](https://github.com/StarRocks/starrocks/pull/70269)
- 修复了 brpc 连接重试逻辑未能正确处理被包装的 `NoSuchElementException`，导致重试后仍连接失败的问题。[#70203](https://github.com/StarRocks/starrocks/pull/70203)
- 修复了统计信息估算期间未保留外连接列的空值比例，导致查询计划欠佳的问题。[#70144](https://github.com/StarRocks/starrocks/pull/70144)
- 修复了运行在 poller 线程上的连接器 sink 操作中存在内存跟踪器泄漏的问题。[#70121](https://github.com/StarRocks/starrocks/pull/70121)

## 4.0.8 {/* #408 */}

发布日期：2026年3月25日

### 行为变更 {/* #behavior-changes-8 */}

- 改进了 `sql_mode` 的处理方式：当设置了 `DIVISION_BY_ZERO` 或 `FAIL_PARSE_DATE` 模式时，`str_to_date`/`str2date` 中的除零错误和日期解析失败现在会返回错误，而不是被静默忽略。[#70004](https://github.com/StarRocks/starrocks/pull/70004)
- 当 `sql_mode` 设置为 `FORBID_INVALID_DATE` 时，`INSERT VALUES` 子句中的非法日期现在会被正确拒绝，而不是被绕过。[#69803](https://github.com/StarRocks/starrocks/pull/69803)
- 表达式分区生成列现在会在 `DESC` 和 `SHOW CREATE TABLE` 的输出中隐藏。[#69793](https://github.com/StarRocks/starrocks/pull/69793)
- 审计日志中不再包含客户端 ID。[#69383](https://github.com/StarRocks/starrocks/pull/69383)

### 功能优化 {/* #improvements-9 */}

- 新增配置项 `local_exchange_buffer_mem_limit_per_driver`，用于将本地交换缓冲区大小限制为 `dop * local_exchange_buffer_mem_limit_per_driver`。[#70393](https://github.com/StarRocks/starrocks/pull/70393)
- 在 `check_missing_files` 中跨版本缓存文件存在性检查结果，以减少冗余的存储 I/O。[#70364](https://github.com/StarRocks/starrocks/pull/70364)
- 当 `desc_hint_split_range` 设置为 ≤ 0 时，允许为降序 TopN 运行时过滤器禁用 split 和 reverse scan range。[#70307](https://github.com/StarRocks/starrocks/pull/70307)
- 为 Trino 方言中的 `INSERT` 语句增加了 `EXPLAIN` 和 `EXPLAIN ANALYZE` 支持。[#70174](https://github.com/StarRocks/starrocks/pull/70174)
- 优化了存在 position delete 时的 Iceberg 读取性能。[#69717](https://github.com/StarRocks/starrocks/pull/69717)
- 基于分布键优化了物化视图最佳选择策略，以提升物化视图选择的准确性。[#69679](https://github.com/StarRocks/starrocks/pull/69679)

### 问题修复 {/* #bug-fixes-9 */}

修复了以下问题：

- JDBC MySQL 对不支持的 cast 操作下推失败的问题。[#70415](https://github.com/StarRocks/starrocks/pull/70415)
- 物化视图刷新中的类型不匹配问题。新增 `mv_refresh_force_partition_type` 配置项，用于在物化视图刷新时强制指定分区类型。[#70381](https://github.com/StarRocks/starrocks/pull/70381)
- 从备份恢复时 `dataVersion` 未被正确设置的问题。[#70373](https://github.com/StarRocks/starrocks/pull/70373)
- 物化视图刷新任务中分区名称重复的问题。[#70354](https://github.com/StarRocks/starrocks/pull/70354)
- SLF4J 参数化日志使用字符串拼接而非占位符参数导致的错误问题。[#70330](https://github.com/StarRocks/starrocks/pull/70330)
- 创建 Hive 表时未设置注释的问题。[#70318](https://github.com/StarRocks/starrocks/pull/70318)
- `FileSystemExpirationChecker` 在 HDFS close 操作缓慢时发生阻塞的问题。[#70311](https://github.com/StarRocks/starrocks/pull/70311)
- `OlapTableSink` 中未对不同分区应用分布列校验的问题。[#70310](https://github.com/StarRocks/starrocks/pull/70310)
- double 类型加法溢出时常量折叠产生 INF 而非报错的问题。[#70309](https://github.com/StarRocks/starrocks/pull/70309)
- Iceberg 建表时的拼写错误：使用了字段 `common` 而非 `comment`。[#70267](https://github.com/StarRocks/starrocks/pull/70267)
- 某些场景下 Root 用户未绕过 all Ranger 权限检查的问题。[#70254](https://github.com/StarRocks/starrocks/pull/70254)
- 数据导入期间 `query_pool` 内存跟踪器出现负值的问题。[#70228](https://github.com/StarRocks/starrocks/pull/70228)
- `AuditEventProcessor` 线程因 `OutOfMemoryException` 而退出的问题。[#70206](https://github.com/StarRocks/starrocks/pull/70206)
- `SplitTopNRule` 未正确应用分区裁剪的问题。[#70154](https://github.com/StarRocks/starrocks/pull/70154)
- schema change 发布期间 `cal_new_base_version` 中出现越界访问的问题。[#70132](https://github.com/StarRocks/starrocks/pull/70132)
- 物化视图改写时忽略了基表中已删除分区的问题。[#70130](https://github.com/StarRocks/starrocks/pull/70130)
- 边界比较中类型不匹配导致意外的分区谓词裁剪问题。[#70097](https://github.com/StarRocks/starrocks/pull/70097)
- `str_to_date` 在 BE 运行时丢失微秒精度的问题。[#70068](https://github.com/StarRocks/starrocks/pull/70068)
- `set_callback_function` 中 Join 落盘过程崩溃的问题。[#70030](https://github.com/StarRocks/starrocks/pull/70030)
- `gcs-connector` 升级到 3.0.13 版本后 Broker Load GCS 身份验证失败的问题。[#70012](https://github.com/StarRocks/starrocks/pull/70012)
- 从 bthread 上下文调用时 `DeltaWriter::close()` 出现 DCHECK 失败的问题。[#69960](https://github.com/StarRocks/starrocks/pull/69960)
- `AsyncDeltaWriter` close/finish 生命周期中出现 use-after-free 竞态条件的问题。[#69940](https://github.com/StarRocks/starrocks/pull/69940)
- 竞态条件导致写事务编辑日志条目丢失的问题。[#69899](https://github.com/StarRocks/starrocks/pull/69899)
- 已知的 CVE 漏洞。[#69863](https://github.com/StarRocks/starrocks/pull/69863)
- `changeCatalogDb` 中 Follower FE 未等待日志回放的问题。[#69834](https://github.com/StarRocks/starrocks/pull/69834)
- `LIKE` 在使用反斜杠转义序列时模式匹配不正确的问题。[#69775](https://github.com/StarRocks/starrocks/pull/69775)
- 重命名分区列后表达式解析失败的问题。[#69771](https://github.com/StarRocks/starrocks/pull/69771)
- `AsyncDeltaWriter::close` 中出现 use-after-free 崩溃的问题。[#69770](https://github.com/StarRocks/starrocks/pull/69770)
- 本地分区 TopN 执行时崩溃的问题。[#69752](https://github.com/StarRocks/starrocks/pull/69752)
- `Partition.hasStorageData` 导致 `PartitionColumnMinMaxRewriteRule` 行为不正确的问题。[#69751](https://github.com/StarRocks/starrocks/pull/69751)
- 文件 sink 输出文件名中 CSV 压缩后缀重复的问题。[#69749](https://github.com/StarRocks/starrocks/pull/69749)
- `lake_capture_tablet_and_rowsets` 未受实验性配置开关控制的问题。[#69748](https://github.com/StarRocks/starrocks/pull/69748)
- 存在影子分区时分区最小值裁剪不正确的问题。[#69641](https://github.com/StarRocks/starrocks/pull/69641)
- 当方法参数使用泛型类型时 Java UDTF/UDAF 崩溃的问题。[#69197](https://github.com/StarRocks/starrocks/pull/69197)
- 查询规划后未释放的每查询元数据，导致并发查询执行期间 FE OOM。[#68444](https://github.com/StarRocks/starrocks/pull/68444)
- 查询级 warehouse hint 在 `ComputeResource` 中泄漏到 `ConnectContext`。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- 无锁物化视图改写错误地回退到实时元数据。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- `_tablet_multi_get_rpc` 中存在重复的闭包引用。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- `ReplaceColumnRefRewriter` 中存在无限递归。[#66974](https://github.com/StarRocks/starrocks/pull/66974)
- `NOT NULL` 约束被错误地下推至 `FILES()` 表函数 schema。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- 部分 tablet schema 中 `num_short_key_columns` 不匹配。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- 存算分离集群中 `COLUMN_UPSERT_MODE` 校验和错误。[#65320](https://github.com/StarRocks/starrocks/pull/65320)
- `__iceberg_transform_bucket` 的列类型不匹配。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- Starlet 配置项未生效。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- 部分列更新中从列模式切换到行模式时，DCG 数据未被正确读取。[#61529](https://github.com/StarRocks/starrocks/pull/61529)

## 4.0.7 {/* #407 */}

发布日期：2026 年 3 月 12 日

### 行为变更 {/* #behavior-change */}

- 禁止基于 Iceberg 视图创建物化视图。[#69471](https://github.com/StarRocks/starrocks/pull/69471)
- 修复了多语句 Stream Load 事务行为不一致的问题。[#68542](https://github.com/StarRocks/starrocks/pull/68542)

### 功能优化 {/* #improvements-10 */}

- 为 Publish 阶段中的 `LakePersistentIndex` 添加了细粒度的 trace 计数器。[#69640](https://github.com/StarRocks/starrocks/pull/69640)
- 当重建行数超过阈值时，在 `LakePersistentIndex` 中触发提前落盘。[#69698](https://github.com/StarRocks/starrocks/pull/69698)
- 为 `meta_tool` 添加了 `dump_lake_persistent_index_sst` 操作。[#69682](https://github.com/StarRocks/starrocks/pull/69682)
- 改进了 `REPAIR TABLE` 功能及 `SHOW TABLET` 状态显示。[#69656](https://github.com/StarRocks/starrocks/pull/69656)
- 支持为 cloud 内表提供 `ADMIN SHOW TABLET STATUS`。[#69616](https://github.com/StarRocks/starrocks/pull/69616)
- 将 `hadoop-client` 从 3.4.2 升级到 3.4.3。[#69503](https://github.com/StarRocks/starrocks/pull/69503)
- 防止在反序列化不匹配时发生崩溃。[#69481](https://github.com/StarRocks/starrocks/pull/69481)
- 查询 `information_schema.loads` 时将谓词下推至 FE。[#69472](https://github.com/StarRocks/starrocks/pull/69472)
- 优化了物化视图刷新 TaskRun 所显示的 SQL。[#69437](https://github.com/StarRocks/starrocks/pull/69437)
- 启用 vended credentials 时在 `CachingIcebergCatalog` 中绕过缓存。[#69434](https://github.com/StarRocks/starrocks/pull/69434)
- 在 `canTxnFinished` 中使用带超时的 `tryLock` 以减少锁竞争。[#69427](https://github.com/StarRocks/starrocks/pull/69427)
- 新增全局只读变量 `@@run_mode`。[#69247](https://github.com/StarRocks/starrocks/pull/69247)
- 在 `DeltaLakeMetastore` 中使用 Estimator 来估算缓存条目的权重。[#69244](https://github.com/StarRocks/starrocks/pull/69244)
- 为 AWS Glue `GetDatabases` API 添加了资源共享类型支持。[#69056](https://github.com/StarRocks/starrocks/pull/69056)
- 从包含 `convert_tz` 的标量子查询中提取范围谓词。[#69055](https://github.com/StarRocks/starrocks/pull/69055)
- 新增 ByteBuffer Estimator。[#69042](https://github.com/StarRocks/starrocks/pull/69042)
- 支持存算分离集群中 Lake DeltaWriter 的快速取消。[#68877](https://github.com/StarRocks/starrocks/pull/68877)
- 支持用于为随机分布表添加物理分区的接口。[#68503](https://github.com/StarRocks/starrocks/pull/68503)
- 将 SQL 事务置于会话变量 `enable_sql_transaction`（默认值：true）控制之下。[#63535](https://github.com/StarRocks/starrocks/pull/63535)
- 查询外部表时新增了分区扫描数量限制。[#68480](https://github.com/StarRocks/starrocks/pull/68480)

### 问题修复 {/* #bug-fixes-10 */}

修复了以下问题：

- 资源繁忙时指标 `g_publish_version_failed_tasks` 的值不正确。[#69526](https://github.com/StarRocks/starrocks/pull/69526)
- 快照过期时 `IcebergCatalog.getPartitionLastUpdatedTime` 中出现 NPE 问题。[#68925](https://github.com/StarRocks/starrocks/pull/68925)
- 从 bthread 上下文调用时 `DeltaWriter::close()` 中出现 DCHECK 失败。[#70057](https://github.com/StarRocks/starrocks/pull/70057)
- 多个 use-after-free 问题。[#69968](https://github.com/StarRocks/starrocks/pull/69968)
- AsyncDeltaWriter 关闭/结束生命周期中的 use-after-free 竞争问题。[#69961](https://github.com/StarRocks/starrocks/pull/69961)
- PK SST 表的损坏缓存未被清除。[#69693](https://github.com/StarRocks/starrocks/pull/69693)
- `AsyncFlushOutputStream` use-after-free 问题。[#69688](https://github.com/StarRocks/starrocks/pull/69688)
- `disableRecoverPartitionWithSameName` 中的保留时钟重置问题以及扫描不完整的问题。[#69677](https://github.com/StarRocks/starrocks/pull/69677)
- 反序列化后 `StreamLoadMultiStmtTask.cancelAfterRestart` 中出现 NPE 问题。[#69662](https://github.com/StarRocks/starrocks/pull/69662)
- 由于 `SchemaBeTabletsScanner` 的逻辑不正确而导致不必要的 RPC 和元数据查询。[#69645](https://github.com/StarRocks/starrocks/pull/69645)
- 优雅退出导致不同事务发布相同版本的问题。[#69639](https://github.com/StarRocks/starrocks/pull/69639)
- 当 Primary Key Index 中包含指向已被 Compaction 的 rowset 的过期条目时，`TabletUpdates::get_column_values` 因 SIGSEGV 而崩溃。[#69617](https://github.com/StarRocks/starrocks/pull/69617)
- `KILL ANALYZE` 无法停止 `ANALYZE TABLE` 任务。[#69592](https://github.com/StarRocks/starrocks/pull/69592)
- 由于未捕获 RowGroupWriter 的 all 异常而导致的意外行为。[#69568](https://github.com/StarRocks/starrocks/pull/69568)
- 更改物化视图的 warehouse 后，TaskRun warehouse 显示异常的问题。[#69567](https://github.com/StarRocks/starrocks/pull/69567)
- 在聚合表和更新表上执行 schema change 后，排序键未包含新增的 key 列。[#69529](https://github.com/StarRocks/starrocks/pull/69529)
- `isInternalCancelError` 使用 `equals` 所导致的问题。[#69523](https://github.com/StarRocks/starrocks/pull/69523)
- `ALTER MATERIALIZED VIEW` 之后 TaskManager 调度存在的缺陷。[#69504](https://github.com/StarRocks/starrocks/pull/69504)
- 由于未捕获 `ParquetFileWriter::close` 的 all 异常，导致 Pipeline 被阻塞或崩溃。[#69492](https://github.com/StarRocks/starrocks/pull/69492)
- 分区表的物化视图强制刷新缺陷。[#69488](https://github.com/StarRocks/starrocks/pull/69488)
- 某些 writer 刷新数据失败时返回状态不正确的问题。[#69473](https://github.com/StarRocks/starrocks/pull/69473)
- 主键表的 tablet 移至回收站时 rowset 文件被删除的问题。[#69438](https://github.com/StarRocks/starrocks/pull/69438)
- 当自动分区的范围被已有的合并分区包含时，出现 INSERT 失败。[#69429](https://github.com/StarRocks/starrocks/pull/69429)
- FE Leader 与 Follower 之间物化视图 tablet 元数据不一致的问题。[#69428](https://github.com/StarRocks/starrocks/pull/69428)
- 与函数字段相关的并发缺陷。[#69315](https://github.com/StarRocks/starrocks/pull/69315)
- 由于 `computeMinActiveTxnId` 中未考虑 rollup handler 的活动事务 ID，导致数据被过早删除。[#69285](https://github.com/StarRocks/starrocks/pull/69285)
- 并发 SWAP 后，基于名称的表查找导致 `addPartitions` 中出现锁泄漏。[#69284](https://github.com/StarRocks/starrocks/pull/69284)
- `DROP FUNCTION IF EXISTS` 忽略了 `ifExists` 标志。[#69216](https://github.com/StarRocks/starrocks/pull/69216)
- 在 TypeParser 中 `CAST(... AS SIGNED)` 时，StarRocks 与 MySQL 兼容语法之间行为不一致的问题。[#69181](https://github.com/StarRocks/starrocks/pull/69181)
- 查询表复制中大小写不敏感的分区查找问题。[#69173](https://github.com/StarRocks/starrocks/pull/69173)
- 当 MIN/MAX 统计信息重写失败时，聚合函数缺失的问题。[#69149](https://github.com/StarRocks/starrocks/pull/69149)
- CVE-2025-67721。[#69138](https://github.com/StarRocks/starrocks/pull/69138)
- 同步物化视图中全为 NULL 值处理的缺陷。[#69136](https://github.com/StarRocks/starrocks/pull/69136)
- 由于共享可变状态，导致物化视图改写中出现投影丢失。[#69063](https://github.com/StarRocks/starrocks/pull/69063)
- Iceberg 缓存 Weigher 估算不正确的问题。[#69058](https://github.com/StarRocks/starrocks/pull/69058)
- `FULL OUTER JOIN USING` 处理常量子查询时的问题。[#69028](https://github.com/StarRocks/starrocks/pull/69028)
- `DISTINCT ORDER BY` 对重复常量进行别名解析时存在的问题。[#69014](https://github.com/StarRocks/starrocks/pull/69014)
- 物化视图在重新加载时访问 external catalog 的问题。[#68926](https://github.com/StarRocks/starrocks/pull/68926)
- Iceberg `getPartitions` 中出现 NPE 问题。[#68907](https://github.com/StarRocks/starrocks/pull/68907)
- 容器未被正确包含在 Azure ABFS/WASB FileSystem 缓存键中的问题。[#68901](https://github.com/StarRocks/starrocks/pull/68901)
- 在存算分离集群中修改 `CHAR` 列长度后出现错误查询结果的问题。[#68808](https://github.com/StarRocks/starrocks/pull/68808)
- LDAP 认证中用户名存在大小写不敏感问题。[#67966](https://github.com/StarRocks/starrocks/pull/67966)
- 向表中添加 `storage_cooldown_ttl` 后无法创建分区。[#60290](https://github.com/StarRocks/starrocks/pull/60290)

## 4.0.6 {/* #406 */}

发布日期：2026 年 2 月 14 日

### 功能优化 {/* #improvements-11 */}

- 创建 Iceberg 表时支持带括号的 Partition Transforms（例如 `PARTITION BY (bucket(k1, 3))`）。[#68945](https://github.com/StarRocks/starrocks/pull/68945)
- 移除了 Iceberg 表中分区列必须位于列列表末尾的限制，现在可以定义在任意位置。[#68340](https://github.com/StarRocks/starrocks/pull/68340)
- 为 Iceberg 表 sink 引入了主机级排序，通过系统变量 `connector_sink_sort_scope`（默认值：FILE）控制，以优化数据布局从而提升读取性能。[#68121](https://github.com/StarRocks/starrocks/pull/68121)
- 改进了 Iceberg 分区转换函数（例如 `bucket`、`truncate`）在参数个数不正确时的错误提示信息。[#68349](https://github.com/StarRocks/starrocks/pull/68349)
- 重构了表属性处理逻辑，以更好地支持 Iceberg 表中不同的文件格式（ORC/Parquet）和压缩编码。[#68588](https://github.com/StarRocks/starrocks/pull/68588)
- 新增了表级别的查询超时配置 `table_query_timeout`，以实现精细化控制（优先级：Session `>` Table `>` Cluster）。[#67547](https://github.com/StarRocks/starrocks/pull/67547)
- 支持使用 `ADMIN SHOW AUTOMATED CLUSTER SNAPSHOT` 语句查看自动快照的状态和调度计划。[#68455](https://github.com/StarRocks/starrocks/pull/68455)
- 支持在 `SHOW CREATE VIEW` 中显示带注释的原始用户定义 SQL。[#68040](https://github.com/StarRocks/starrocks/pull/68040)
- 在 `information_schema.loads` 中暴露了启用了 Merge Commit 的 Stream Load 任务，以提升可观测性。[#67879](https://github.com/StarRocks/starrocks/pull/67879)
- 引入了 FE 内存估算工具 API `/api/memory_usage`。[#68287](https://github.com/StarRocks/starrocks/pull/68287)
- 减少了分区回收过程中 `CatalogRecycleBin` 的冗余日志记录。[#68533](https://github.com/StarRocks/starrocks/pull/68533)
- 当基表执行 Swap/Drop/Replace Partition 操作时，触发相关异步物化视图的刷新。[#68430](https://github.com/StarRocks/starrocks/pull/68430)
- 为类 `count distinct` 的聚合函数支持 `VARBINARY` 类型。[#68442](https://github.com/StarRocks/starrocks/pull/68442)
- 增强了表达式统计信息，对语义安全的表达式（例如 `cast(k as bigint) + 10`）传播直方图 MCV，以提升倾斜检测能力。[#68292](https://github.com/StarRocks/starrocks/pull/68292)

### 问题修复 {/* #bug-fixes-11 */}

修复了以下问题：

- Skew Join V2 运行时过滤器可能导致崩溃的问题。[#67611](https://github.com/StarRocks/starrocks/pull/67611)
- 低基数重写导致的 Join 谓词类型不匹配问题（例如 INT = VARCHAR）。[#68568](https://github.com/StarRocks/starrocks/pull/68568)
- 查询队列分配时间和等待超时逻辑中存在的问题。[#65802](https://github.com/StarRocks/starrocks/pull/65802)
- schema change 后 Flat JSON 扩展列出现 `unique_id` 冲突。[#68279](https://github.com/StarRocks/starrocks/pull/68279)
- `OlapTableSink.complete()` 中的并发分区访问问题。[#68853](https://github.com/StarRocks/starrocks/pull/68853)
- 恢复手动下载的集群快照时元数据跟踪不正确的问题。[#68368](https://github.com/StarRocks/starrocks/pull/68368)
- 当仓库位置以 `/` 结尾时，备份路径中出现双斜杠的问题。[#68764](https://github.com/StarRocks/starrocks/pull/68764)
- `SHOW CREATE CATALOG` 输出中 OBS AK/SK 凭证未被脱敏的问题。[#65462](https://github.com/StarRocks/starrocks/pull/65462)

## 4.0.5 {/* #405 */}

发布日期：2026 年 2 月 3 日

### 功能优化 {/* #improvements-12 */}

- 将 Paimon 版本升级至 1.3.1。[#67098](https://github.com/StarRocks/starrocks/pull/67098)
- 恢复了 DP 统计信息估算中缺失的优化，以减少冗余计算。[#67852](https://github.com/StarRocks/starrocks/pull/67852)
- 改进了 DP Join 重排序中的剪枝逻辑，以更早跳过代价较高的候选计划。[#67828](https://github.com/StarRocks/starrocks/pull/67828)
- 优化了 JoinReorderDP 分区枚举逻辑，减少对象分配，并新增了原子数量上限（≤ 62）。[#67643](https://github.com/StarRocks/starrocks/pull/67643)
- 优化了 DP Join 重排序剪枝逻辑，并在 BitSet 中新增检查以降低流操作开销。[#67644](https://github.com/StarRocks/starrocks/pull/67644)
- 在 DP 统计信息估算过程中跳过谓词列统计信息收集，以降低 CPU 开销。[#67663](https://github.com/StarRocks/starrocks/pull/67663)
- 优化了相关 Join 行数估算逻辑，避免重复构建 `Statistics` 对象。[#67773](https://github.com/StarRocks/starrocks/pull/67773)
- 减少了 `Statistics.getUsedColumns` 中的内存分配。[#67786](https://github.com/StarRocks/starrocks/pull/67786)
- 避免在仅更新行数时产生冗余的 `Statistics` 映射拷贝。[#67777](https://github.com/StarRocks/starrocks/pull/67777)
- 当查询中不存在聚合时跳过聚合下推逻辑，以降低开销。[#67603](https://github.com/StarRocks/starrocks/pull/67603)
- 改进了窗口上的 COUNT DISTINCT，新增了对融合多去重聚合的支持，并优化了 CTE 生成。[#67453](https://github.com/StarRocks/starrocks/pull/67453)
- Trino 方言中支持 `map_agg` 函数。[#66673](https://github.com/StarRocks/starrocks/pull/66673)
- 支持在物理规划期间批量获取 LakeTablet 位置信息，以减少存算分离集群中的 RPC 调用。[#67325](https://github.com/StarRocks/starrocks/pull/67325)
- 为存算一体集群中的 Publish Version 事务新增了线程池，以提升并发能力。[#67797](https://github.com/StarRocks/starrocks/pull/67797)
- 通过使用表级锁替代数据库级锁，优化了 LocalMetastore 的加锁粒度。[#67658](https://github.com/StarRocks/starrocks/pull/67658)
- 重构了 MergeCommitTask 的生命周期管理，并新增了对任务取消的支持。[#67425](https://github.com/StarRocks/starrocks/pull/67425)
- 支持为自动化集群快照设置间隔。[#67525](https://github.com/StarRocks/starrocks/pull/67525)
- 自动清理 MemTrackerManager 中未使用的 `mem_pool` 条目。[#67347](https://github.com/StarRocks/starrocks/pull/67347)
- 在仓库空闲检测期间忽略 `information_schema` 查询。[#67958](https://github.com/StarRocks/starrocks/pull/67958)
- 支持根据数据分布动态为 Iceberg 表 sink 启用全局 shuffle。[#67442](https://github.com/StarRocks/starrocks/pull/67442)
- 为连接器 sink 模块新增了 Profile 指标。[#67761](https://github.com/StarRocks/starrocks/pull/67761)
- 改进了 Profile 中导入落盘指标的采集与展示，区分本地与远端 I/O。[#67527](https://github.com/StarRocks/starrocks/pull/67527)
- 将 Async-Profiler 日志级别更改为 Error，以避免重复的警告日志。[#67297](https://github.com/StarRocks/starrocks/pull/67297)
- 在 BE 关闭期间通知 Starlet 向 StarMgr 上报 SHUTDOWN 状态。[#67461](https://github.com/StarRocks/starrocks/pull/67461)

### 问题修复 {/* #bug-fixes-12 */}

修复了以下问题：

- 不支持包含连字符（`-`）的合法简单路径。[#67988](https://github.com/StarRocks/starrocks/pull/67988)
- 当聚合下推发生在涉及 JSON 类型的分组键上时出现运行时错误。[#68142](https://github.com/StarRocks/starrocks/pull/68142)
- JSON 路径重写规则错误地裁剪了分区谓词中引用的分区列的问题。[#67986](https://github.com/StarRocks/starrocks/pull/67986)
- 使用统计信息重写简单聚合时出现类型不匹配问题。[#67829](https://github.com/StarRocks/starrocks/pull/67829)
- 分区 Join 中潜在的堆缓冲区溢出（heap-buffer-overflow）问题。[#67435](https://github.com/StarRocks/starrocks/pull/67435)
- 下推重度表达式时引入了重复的 `slot_ids`。[#67477](https://github.com/StarRocks/starrocks/pull/67477)
- 由于缺少前置条件检查，ExecutionDAG 片段连接中出现除零错误。[#67918](https://github.com/StarRocks/starrocks/pull/67918)
- 单 BE 下片段并行准备可能导致的潜在问题。[#67798](https://github.com/StarRocks/starrocks/pull/67798)
- 由于 RawValuesSourceOperator 缺少 `set_finished` 方法，Operator 异常终止。[#67609](https://github.com/StarRocks/starrocks/pull/67609)
- 列聚合器中不支持的 DECIMAL256 类型（精度 > 38）导致 BE 崩溃。[#68134](https://github.com/StarRocks/starrocks/pull/68134)
- 存算分离集群不支持通过在请求中携带 `schema_key` 来对 DELETE 操作进行 Fast Schema Evolution v2。[#67456](https://github.com/StarRocks/starrocks/pull/67456)
- 存算分离集群不支持针对同步物化视图和传统 schema change 的 Fast Schema Evolution v2。[#67443](https://github.com/StarRocks/starrocks/pull/67443)
- 在 FE 降级期间禁用文件打包时，Vacuum 可能会意外删除文件。[#67849](https://github.com/StarRocks/starrocks/pull/67849)
- MySQLReadListener 中优雅退出处理不正确的问题。[#67917](https://github.com/StarRocks/starrocks/pull/67917)

## 4.0.4 {/* #404 */}

发布日期：2026 年 1 月 16 日

### 功能优化 {/* #improvements-13 */}

- 支持对 Operator 和 Driver 进行并行准备（Parallel Prepare），以及单节点批量片段部署，以提升查询调度性能。[#63956](https://github.com/StarRocks/starrocks/pull/63956)
- 针对大分区表，通过惰性求值优化了 `deltaRows` 的计算。[#66381](https://github.com/StarRocks/starrocks/pull/66381)
- 通过顺序迭代优化了 Flat JSON 处理，并改进了路径推导。[#66941](https://github.com/StarRocks/starrocks/pull/66941) [#66850](https://github.com/StarRocks/starrocks/pull/66850)
- 支持更早释放 Spill Operator 内存，以降低分组执行中的内存使用量。[#66669](https://github.com/StarRocks/starrocks/pull/66669)
- 优化了相关逻辑，以降低字符串比较开销。[#66570](https://github.com/StarRocks/starrocks/pull/66570)
- 改进了 `GroupByCountDistinctDataSkewEliminateRule` 和 `SkewJoinOptimizeRule` 中的倾斜检测，支持基于直方图和 NULL 的策略。[#66640](https://github.com/StarRocks/starrocks/pull/66640) [#67100](https://github.com/StarRocks/starrocks/pull/67100)
- 通过 Move 语义增强了 Chunk 中的 Column 所有权管理，以减少 Copy-On-Write 开销。[#66805](https://github.com/StarRocks/starrocks/pull/66805)
- 对于存算分离集群，新增了 FE `TableSchemaService` 并更新了 `MetaScanNode`，以支持 Fast Schema Evolution v2 的 schema 检索。[#66142](https://github.com/StarRocks/starrocks/pull/66142) [#66970](https://github.com/StarRocks/starrocks/pull/66970)
- 支持多 Warehouse 的 Backend 资源统计和并行度（DOP）计算，以实现更好的资源隔离。[#66632](https://github.com/StarRocks/starrocks/pull/66632)
- 支持通过 StarRocks 会话变量 `connector_huge_file_size` 配置 Iceberg split 大小。[#67044](https://github.com/StarRocks/starrocks/pull/67044)
- 支持在 `QueryDumpDeserializer` 中使用带标签格式的统计信息。[#66656](https://github.com/StarRocks/starrocks/pull/66656)
- 新增了 FE 配置项 `lake_enable_fullvacuum`（默认值：`false`），允许在存算分离集群中禁用 Full Vacuum。[#63859](https://github.com/StarRocks/starrocks/pull/63859)
- 将 lz4 依赖升级到 v1.10.0。[#67045](https://github.com/StarRocks/starrocks/pull/67045)
- 当行数为 0 时，为抽样类型的基数估算添加了回退逻辑。[#65599](https://github.com/StarRocks/starrocks/pull/65599)
- 验证了 `array_sort` 中 lambda 比较器的严格弱序（Strict Weak Ordering）属性。[#66951](https://github.com/StarRocks/starrocks/pull/66951)
- 优化了获取外部表元数据（Delta/Hive/Hudi/Iceberg）失败时的错误信息，显示根本原因。[#66916](https://github.com/StarRocks/starrocks/pull/66916)
- 支持在查询超时时转储 pipeline 状态，并在 FE 中使用 `TIMEOUT` 状态进行取消。[#66540](https://github.com/StarRocks/starrocks/pull/66540)
- 在 SQL 黑名单错误信息中显示匹配的规则索引。[#66618](https://github.com/StarRocks/starrocks/pull/66618)
- 在 `EXPLAIN` 输出的列统计信息中添加了标签。[#65899](https://github.com/StarRocks/starrocks/pull/65899)
- 针对正常查询完成（例如达到 LIMIT）的情况，过滤掉了“取消 fragment”日志。[#66506](https://github.com/StarRocks/starrocks/pull/66506)
- 减少了 Warehouse 暂停时 Backend 心跳失败的日志数量。[#66733](https://github.com/StarRocks/starrocks/pull/66733)
- 在 `ALTER STORAGE VOLUME` 语法中支持 `IF EXISTS`。[#66691](https://github.com/StarRocks/starrocks/pull/66691)

### Bug 修复 {/* #bug-fix */}

修复了以下问题：

- 由于缺少 `withLocalShuffle`，在低基数优化下 `DISTINCT` 和 `GROUP BY` 的结果不正确。[#66768](https://github.com/StarRocks/starrocks/pull/66768)
- 带有 Lambda 表达式的 JSON v2 函数出现改写错误。[#66550](https://github.com/StarRocks/starrocks/pull/66550)
- 在相关子查询中的 Null-aware Left Anti Join 里错误地应用了 Partition Join。[#67038](https://github.com/StarRocks/starrocks/pull/67038)
- Meta Scan 改写规则中的行数计算不正确。[#66852](https://github.com/StarRocks/starrocks/pull/66852)
- 按统计信息改写 Meta Scan 时，Union Node 中的 Nullable 属性不匹配。[#67051](https://github.com/StarRocks/starrocks/pull/67051)
- 当缺少 `PARTITION BY` 和 `ORDER BY` 时，Ranking 窗口函数的优化逻辑导致 BE 崩溃。[#67094](https://github.com/StarRocks/starrocks/pull/67094)
- 带窗口函数的 Group Execution Join 可能出现错误结果。[#66441](https://github.com/StarRocks/starrocks/pull/66441)
- 在特定过滤条件下，`PartitionColumnMinMaxRewriteRule` 的结果不正确。[#66356](https://github.com/StarRocks/starrocks/pull/66356)
- 聚合后 Union 操作中的 Nullable 属性推导不正确。[#65429](https://github.com/StarRocks/starrocks/pull/65429)
- 处理压缩参数时 `percentile_approx_weighted` 崩溃。[#64838](https://github.com/StarRocks/starrocks/pull/64838)
- 使用大字符串编码落盘时发生崩溃。[#61495](https://github.com/StarRocks/starrocks/pull/61495)
- 下推本地 TopN 时多次调用 `set_collector` 引发崩溃。[#66199](https://github.com/StarRocks/starrocks/pull/66199)
- LowCardinality 改写逻辑中的依赖推导错误。[#66795](https://github.com/StarRocks/starrocks/pull/66795)
- rowset 提交失败时发生 rowset ID 泄漏。[#66301](https://github.com/StarRocks/starrocks/pull/66301)
- Metacache 锁争用。[#66637](https://github.com/StarRocks/starrocks/pull/66637)
- 列模式部分列更新与条件更新同时使用时导入失败。[#66139](https://github.com/StarRocks/starrocks/pull/66139)
- 在 ALTER 操作期间因 Tablet 删除而导致的并发导入失败。[#65396](https://github.com/StarRocks/starrocks/pull/65396)
- 由于 RocksDB 迭代超时导致 Tablet 元数据加载错误。[#65146](https://github.com/StarRocks/starrocks/pull/65146)
- 在存算分离集群中建表和 Schema Change 时未应用压缩设置。[#65673](https://github.com/StarRocks/starrocks/pull/65673)
- 升级过程中出现 Delete Vector CRC32 兼容性问题。[#65442](https://github.com/StarRocks/starrocks/pull/65442)
- 克隆任务失败后文件清理中的状态检查逻辑错误。[#65709](https://github.com/StarRocks/starrocks/pull/65709)
- `INSERT OVERWRITE` 之后统计信息采集逻辑异常。[#65327](https://github.com/StarRocks/starrocks/pull/65327) [#65298](https://github.com/StarRocks/starrocks/pull/65298) [#65225](https://github.com/StarRocks/starrocks/pull/65225)
- FE 重启后外键约束丢失。[#66474](https://github.com/StarRocks/starrocks/pull/66474)
- Warehouse 删除后元数据获取出错。[#66436](https://github.com/StarRocks/starrocks/pull/66436)
- 高选择性过滤条件下 Audit Log 扫描统计不准确。[#66280](https://github.com/StarRocks/starrocks/pull/66280)
- 查询错误率指标计算逻辑不正确。[#65891](https://github.com/StarRocks/starrocks/pull/65891)
- 任务退出时可能存在 MySQL 连接泄漏。[#66829](https://github.com/StarRocks/starrocks/pull/66829)
- SIGSEGV 崩溃时 BE 状态未立即更新。[#66212](https://github.com/StarRocks/starrocks/pull/66212)
- LDAP 用户登录时出现 NPE。[#65843](https://github.com/StarRocks/starrocks/pull/65843)
- 在 HTTP SQL 请求中切换用户时错误日志不准确。[#65371](https://github.com/StarRocks/starrocks/pull/65371)
- TCP 连接重用期间 HTTP 上下文泄漏。[#65203](https://github.com/StarRocks/starrocks/pull/65203)
- 从 Follower 转发的查询在 Profile 日志中缺少 QueryDetail。[#64395](https://github.com/StarRocks/starrocks/pull/64395)
- Audit 日志中缺少 Prepare/Execute 详情。[#65448](https://github.com/StarRocks/starrocks/pull/65448)
- HyperLogLog 内存分配失败导致崩溃。[#66747](https://github.com/StarRocks/starrocks/pull/66747)
- `trim` 函数内存预留的问题。[#66477](https://github.com/StarRocks/starrocks/pull/66477) [#66428](https://github.com/StarRocks/starrocks/pull/66428)
- CVE-2025-66566 和 CVE-2025-12183。[#66453](https://github.com/StarRocks/starrocks/pull/66453) [#66362](https://github.com/StarRocks/starrocks/pull/66362) [#67053](https://github.com/StarRocks/starrocks/pull/67053)
- Exec Group driver 提交中的竞态条件。[#66099](https://github.com/StarRocks/starrocks/pull/66099)
- Pipeline countdown 中存在 use-after-free 风险。[#65940](https://github.com/StarRocks/starrocks/pull/65940)
- 队列关闭时 `MemoryScratchSinkOperator` 出现挂起。[#66041](https://github.com/StarRocks/starrocks/pull/66041)
- 文件系统缓存键冲突问题。[#65823](https://github.com/StarRocks/starrocks/pull/65823)
- `SHOW PROC '/compactions'` 中子任务计数错误。[#67209](https://github.com/StarRocks/starrocks/pull/67209)
- `Query Profile` API 中未返回统一的 JSON 格式。[#67077](https://github.com/StarRocks/starrocks/pull/67077)
- `getTable` 异常处理不当，影响了物化视图检查。[#67224](https://github.com/StarRocks/starrocks/pull/67224)
- 对于内表和 cloud-native 表，`DESC` 语句的 `Extra` 列输出不一致。[#67238](https://github.com/StarRocks/starrocks/pull/67238)
- 单节点部署中的竞态条件。[#67215](https://github.com/StarRocks/starrocks/pull/67215)
- 第三方库造成的日志泄漏。[#67129](https://github.com/StarRocks/starrocks/pull/67129)
- REST Catalog 认证逻辑不正确，导致认证失败。[#66861](https://github.com/StarRocks/starrocks/pull/66861)

## 4.0.3 {/* #403 */}

发布日期：2025 年 12 月 25 日

### 行为变更 {/* #behavior-changes-9 */}

- 此前，FE 配置项 `max_scalar_operator_flat_children`（默认值为 `10000`）仅限制由 `CASE WHEN` 构建的表达式的节点数量。现在它会限制优化器重写的每个标量表达式，并且节点数量会在每次重写后重新计算，而不再复用缓存的值。因此，在升级之后，之前能够正常执行的查询可能会在分析阶段因 `Expression too complex. Current nodes: N, Limit: M.` 而被拒绝，这种情况通常发生在内联视图、CTE 或子查询扩展了其表达式树时。请简化表达式，或增大 `max_scalar_operator_flat_children`（该参数可动态修改）。[#66324](https://github.com/StarRocks/starrocks/pull/66324)

### 功能优化 {/* #improvements-14 */}

- 支持针对 STRUCT 数据类型使用 `ORDER BY` 子句 [#66035](https://github.com/StarRocks/starrocks/pull/66035)
- 支持创建带有属性的 Iceberg 视图，并在 `SHOW CREATE VIEW` 的输出中显示相关属性。[#65938](https://github.com/StarRocks/starrocks/pull/65938)
- 支持使用 `ALTER TABLE ADD/DROP PARTITION COLUMN` 修改 Iceberg 表分区规范。[#65922](https://github.com/StarRocks/starrocks/pull/65922)
- 支持带优化选项的窗口帧（例如 `ORDER BY`/`PARTITION BY`）上的 `COUNT/SUM/AVG(DISTINCT)` 聚合。[#65815](https://github.com/StarRocks/starrocks/pull/65815)
- 通过对单字符分隔符使用 `memchr`，优化了 CSV 解析性能。[#63715](https://github.com/StarRocks/starrocks/pull/63715)
- 新增了一条优化器规则，将 Partial TopN 下推到预聚合阶段以降低网络开销。[#61497](https://github.com/StarRocks/starrocks/pull/61497)
- 增强了 Data Cache 监控
  - 新增了内存/磁盘配额及使用情况的指标。[#66168](https://github.com/StarRocks/starrocks/pull/66168)
  - 在 `api/datacache/stat` HTTP 接口中新增了 Page Cache 统计信息。[#66240](https://github.com/StarRocks/starrocks/pull/66240)
  - 为内表增加了命中率统计。[#66198](https://github.com/StarRocks/starrocks/pull/66198)
- 优化了 Sort 和 Aggregation 算子，以支持在 OOM 场景下快速释放内存。[#66157](https://github.com/StarRocks/starrocks/pull/66157)
- 在存算分离集群的 FE 中新增 `TableSchemaService`，允许 CN 按需获取特定 Schema。[#66142](https://github.com/StarRocks/starrocks/pull/66142)
- 优化了 Fast Schema Evolution，使其在 all 依赖的导入作业完成之前保留历史 Schema。[#65799](https://github.com/StarRocks/starrocks/pull/65799)
- 增强了 `filterPartitionsByTTL`，使其能够正确处理 NULL 分区值，防止 all 分区被过滤掉。[#65923](https://github.com/StarRocks/starrocks/pull/65923)
- 优化了 `FusedMultiDistinctState`，使其在重置时清理关联的 MemPool。[#66073](https://github.com/StarRocks/starrocks/pull/66073)
- 将 Iceberg REST Catalog 中的 `ICEBERG_CATALOG_SECURITY` 属性检查改为大小写不敏感。[#66028](https://github.com/StarRocks/starrocks/pull/66028)
- 新增 HTTP 接口 `GET /service_id`，用于在存算分离集群中获取 StarOS Service ID。[#65816](https://github.com/StarRocks/starrocks/pull/65816)
- 在 Kafka 消费者配置中将已弃用的 `metadata.broker.list` 替换为 `bootstrap.servers`。[#65437](https://github.com/StarRocks/starrocks/pull/65437)
- 新增 FE 配置项 `lake_enable_fullvacuum`（默认值：false），用于禁用 Full Vacuum Daemon。[#66685](https://github.com/StarRocks/starrocks/pull/66685)
- 将 lz4 库升级至 v1.10.0。[#67080](https://github.com/StarRocks/starrocks/pull/67080)

### 问题修复 {/* #bug-fixes-13 */}

修复了以下问题：

- `latest_cached_tablet_metadata` 可能导致在批量 Publish 过程中版本被错误跳过。[#66558](https://github.com/StarRocks/starrocks/pull/66558)
- 在存算一体集群中运行时，`CatalogRecycleBin` 中的 `ClusterSnapshot` 相对检查可能引发的潜在问题。[#66501](https://github.com/StarRocks/starrocks/pull/66501)
- 在 Spill 操作期间向 Iceberg 表写入复杂数据类型（ARRAY/MAP/STRUCT）时导致 BE 崩溃。[#66209](https://github.com/StarRocks/starrocks/pull/66209)
- 当 writer 的初始化或首次写入失败时，Connector Chunk Sink 可能出现挂起的问题。[#65951](https://github.com/StarRocks/starrocks/pull/65951)
- Connector Chunk Sink 中存在的一个 bug：`PartitionChunkWriter` 初始化失败会导致在关闭时发生空指针解引用。[#66097](https://github.com/StarRocks/starrocks/pull/66097)
- 设置一个不存在的系统变量时会静默成功而不是报错。[#66022](https://github.com/StarRocks/starrocks/pull/66022)
- 当 Data Cache 损坏时，Bundle 元数据解析失败。[#66021](https://github.com/StarRocks/starrocks/pull/66021)
- 当结果为空时，MetaScan 对计数列返回 NULL 而不是 0。[#66010](https://github.com/StarRocks/starrocks/pull/66010)
- 对于早期版本中创建的资源组，`SHOW VERBOSE RESOURCE GROUP ALL` 显示 NULL 而不是 `default_mem_pool`。[#65982](https://github.com/StarRocks/starrocks/pull/65982)
- 在禁用 `flat_json` 表配置后，查询执行过程中出现 `RuntimeException`。[#65921](https://github.com/StarRocks/starrocks/pull/65921)
- 在 Schema Change 之后将 `min`/`max` 统计信息重写到 MetaScan 时，在存算分离集群中导致的类型不匹配问题。[#65911](https://github.com/StarRocks/starrocks/pull/65911)
- 当 `PARTITION BY` 和 `ORDER BY` 缺失时，排名窗口优化导致 BE 崩溃。[#67093](https://github.com/StarRocks/starrocks/pull/67093)
- 在合并 runtime filter 时 `can_use_bf` 检查不正确，可能导致结果错误或崩溃。[#67062](https://github.com/StarRocks/starrocks/pull/67062)
- 将 runtime bitset filter 下推到嵌套的 OR 谓词中会导致结果不正确。[#67061](https://github.com/StarRocks/starrocks/pull/67061)
- 在 DeltaWriter 完成后进行写入或 flush 操作可能导致的潜在数据竞争和数据丢失问题。[#66966](https://github.com/StarRocks/starrocks/pull/66966)
- 在将简单聚合重写到 MetaScan 时，由于 nullable 属性不匹配而导致的执行错误。[#67068](https://github.com/StarRocks/starrocks/pull/67068)
- MetaScan 重写规则中行数计算不正确。[#66967](https://github.com/StarRocks/starrocks/pull/66967)
- 由于缓存的 tablet 元数据不一致，批量 Publish 过程中版本可能被错误跳过。[#66575](https://github.com/StarRocks/starrocks/pull/66575)
- HyperLogLog 操作中内存分配失败时的错误处理不当。[#66827](https://github.com/StarRocks/starrocks/pull/66827)

## 4.0.2 {/* #402 */}

发布日期：2025 年 12 月 4 日

### 新增特性 {/* #new-features */}

- 新增了资源组属性 `mem_pool`，允许多个资源组共享同一内存池，并对该内存池实施统一的内存限制。此功能向后兼容。如果未指定 `mem_pool`，则使用 `default_mem_pool`。[#64112](https://github.com/StarRocks/starrocks/pull/64112)

### 功能优化 {/* #improvements-15 */}

- 启用 File Bundling 后，减少了 Vacuum 期间对远端存储的访问。[#65793](https://github.com/StarRocks/starrocks/pull/65793)
- File Bundling 功能会缓存最新的 tablet 元数据。[#65640](https://github.com/StarRocks/starrocks/pull/65640)
- 提升了长字符串场景下的安全性和稳定性。[#65433](https://github.com/StarRocks/starrocks/pull/65433) [#65148](https://github.com/StarRocks/starrocks/pull/65148)
- 优化了 SplitTopNAggregateRule 逻辑以避免性能回退。[#65478](https://github.com/StarRocks/starrocks/pull/65478)
- 将 Iceberg/DeltaLake 表统计信息收集策略应用到其他外部数据源，以避免在表为单表时收集统计信息。[#65430](https://github.com/StarRocks/starrocks/pull/65430)
- 在 Data Cache HTTP API `api/datacache/app_stat` 中新增了 Page Cache 指标。[#65341](https://github.com/StarRocks/starrocks/pull/65341)
- 支持 ORC 文件切分，以实现对单个大 ORC 文件的并行扫描。[#65188](https://github.com/StarRocks/starrocks/pull/65188)
- 在优化器中为 IF 谓词新增了选择率估算。[#64962](https://github.com/StarRocks/starrocks/pull/64962)
- 支持在 FE 中针对 `DATE` 和 `DATETIME` 类型对 `hour`、`minute` 和 `second` 进行常量求值。[#64953](https://github.com/StarRocks/starrocks/pull/64953)
- 默认启用了将简单聚合改写为 MetaScan。[#64698](https://github.com/StarRocks/starrocks/pull/64698)
- 改进了存算分离集群中多副本分配的处理逻辑，以提升可靠性。[#64245](https://github.com/StarRocks/starrocks/pull/64245)
- 在审计日志和指标中暴露缓存命中率。[#63964](https://github.com/StarRocks/starrocks/pull/63964)
- 使用 HyperLogLog 或采样方式为直方图估算每个分桶的去重计数，为谓词和 JOIN 提供更准确的 NDV。[#58516](https://github.com/StarRocks/starrocks/pull/58516)
- 支持使用 SQL 标准语义的 FULL OUTER JOIN USING。[#65122](https://github.com/StarRocks/starrocks/pull/65122)
- 在优化器超时时打印内存信息以便于诊断。[#65206](https://github.com/StarRocks/starrocks/pull/65206)

### 问题修复 {/* #bug-fixes-14 */}

修复了以下问题：

- 与 DECIMAL56 `mod` 相关的问题。[#65795](https://github.com/StarRocks/starrocks/pull/65795)
- 与 Iceberg 扫描范围处理相关的问题。[#65658](https://github.com/StarRocks/starrocks/pull/65658)
- MetaScan 改写在临时分区和随机分桶上的问题。[#65617](https://github.com/StarRocks/starrocks/pull/65617)
- 透明物化视图改写后 `JsonPathRewriteRule` 使用了错误的表。[#65597](https://github.com/StarRocks/starrocks/pull/65597)
- 当 `partition_retention_condition` 引用生成列时，物化视图刷新失败。[#65575](https://github.com/StarRocks/starrocks/pull/65575)
- Iceberg 最小/最大值类型问题。[#65551](https://github.com/StarRocks/starrocks/pull/65551)
- 当 `enable_evaluate_schema_scan_rule` 设置为 `true` 时，跨不同数据库查询 `information_schema.tables` 和 `views` 的问题。[#65533](https://github.com/StarRocks/starrocks/pull/65533)
- JSON 数组比较中的整数溢出问题。[#64981](https://github.com/StarRocks/starrocks/pull/64981)
- MySQL Reader 不支持 SSL。[#65291](https://github.com/StarRocks/starrocks/pull/65291)
- 由 SVE 构建不兼容导致的 ARM 构建问题。[#65268](https://github.com/StarRocks/starrocks/pull/65268)
- 对于分桶的 Iceberg 表，基于分桶感知执行的查询可能会卡住。[#65261](https://github.com/StarRocks/starrocks/pull/65261)
- 由于 OLAP 表扫描缺少内存限制检查，导致错误传播和内存安全方面的问题，现已增强其健壮性。[#65131](https://github.com/StarRocks/starrocks/pull/65131)

### 行为变更 {/* #behavior-changes-10 */}

- 当某个物化视图被设为不活跃时，系统会递归地将其依赖的物化视图也设为不活跃。[#65317](https://github.com/StarRocks/starrocks/pull/65317)
- 在生成 SHOW CREATE 输出时，使用原始物化视图查询 SQL（包括注释/格式）。[#64318](https://github.com/StarRocks/starrocks/pull/64318)

## 4.0.1 {/* #401 */}

发布日期：2025 年 11 月 17 日

### 功能优化 {/* #improvements-16 */}

- 优化了 TaskRun 会话变量的处理逻辑，使其仅处理已知变量。[#64150](https://github.com/StarRocks/starrocks/pull/64150)
- 默认支持从元数据中收集 Iceberg 和 Delta Lake 表的统计信息。[#64140](https://github.com/StarRocks/starrocks/pull/64140)
- 支持收集使用 bucket 和 truncate 分区转换的 Iceberg 表的统计信息。[#64122](https://github.com/StarRocks/starrocks/pull/64122)
- 支持查看 FE `/proc` 性能剖析以便于调试。[#63954](https://github.com/StarRocks/starrocks/pull/63954)
- 增强了对 Iceberg REST catalog 的 OAuth2 和 JWT 身份认证支持。[#63882](https://github.com/StarRocks/starrocks/pull/63882)
- 改进了 bundle tablet 元数据校验及恢复处理逻辑。[#63949](https://github.com/StarRocks/starrocks/pull/63949)
- 改进了扫描范围内存估算逻辑。[#64158](https://github.com/StarRocks/starrocks/pull/64158)

### 问题修复 {/* #bug-fixes-15 */}

修复了以下问题：

- 在发布 bundle tablet 时事务日志被删除。[#64030](https://github.com/StarRocks/starrocks/pull/64030)
- 由于 JOIN 后排序属性未重置，JOIN 算法无法保证排序属性。[#64086](https://github.com/StarRocks/starrocks/pull/64086)
- 与透明物化视图改写相关的问题。[#63962](https://github.com/StarRocks/starrocks/pull/63962)

### 行为变更 {/* #behavior-changes-11 */}

- 为 Iceberg Catalog 添加了属性 `enable_iceberg_table_cache`，可选择禁用 Iceberg 表缓存，使其始终读取最新数据。[#64082](https://github.com/StarRocks/starrocks/pull/64082)
- 通过在规划前刷新外部表，确保 `INSERT ... SELECT` 读取最新的元数据。[#64026](https://github.com/StarRocks/starrocks/pull/64026)
- 将锁表槽位增加到 256 个，并在慢锁日志中添加了 `rid`。[#63945](https://github.com/StarRocks/starrocks/pull/63945)
- 由于与基于事件的调度不兼容，暂时禁用了 `shared_scan`。[#63543](https://github.com/StarRocks/starrocks/pull/63543)
- 将默认 Hive Catalog 缓存 TTL 更改为 24 小时，并移除了未使用的参数。[#63459](https://github.com/StarRocks/starrocks/pull/63459)
- 根据会话变量和插入列的数量自动确定 Partial Update 模式。[#62091](https://github.com/StarRocks/starrocks/pull/62091)

## 4.0.0 {/* #400 */}

发布日期：2025 年 10 月 17 日

### 数据湖分析 {/* #data-lake-analytics */}

- 统一了 BE 元数据的 Page Cache 和 Data Cache，并采用了自适应伸缩策略。[#61640](https://github.com/StarRocks/starrocks/issues/61640)
- 优化了 Iceberg 统计信息的元数据文件解析，避免重复解析。[#59955](https://github.com/StarRocks/starrocks/pull/59955)
- 通过高效跳过数据文件扫描，优化了针对 Iceberg 元数据的 COUNT/MIN/MAX 查询，显著提升了大型分区表的聚合查询性能，并降低了资源消耗。[#60385](https://github.com/StarRocks/starrocks/pull/60385)
- 支持通过存储过程 `rewrite_data_files` 对 Iceberg 表进行 Compaction。
- 支持带有隐藏分区的 Iceberg 表，包括创建、写入和读取这些表。[#58914](https://github.com/StarRocks/starrocks/issues/58914)
- 支持在创建 Iceberg 表时设置排序键。
- 优化了 Iceberg 表的写入性能。
  - Iceberg Sink 支持大算子落盘、全局 shuffle 和本地排序，以优化内存使用并解决小文件问题。[#61963](https://github.com/StarRocks/starrocks/pull/61963)
  - Iceberg Sink 基于 Spill Partition Writer 优化本地排序，以提高写入效率。[#62096](https://github.com/StarRocks/starrocks/pull/62096)
  - Iceberg Sink 支持针对分区的全局 shuffle，以进一步减少小文件。[#62123](https://github.com/StarRocks/starrocks/pull/62123)
- 增强了针对 Iceberg 表的 bucket-aware 执行能力，提升了分桶表的并发性和分布能力。[#61756](https://github.com/StarRocks/starrocks/pull/61756)
- 在 Paimon catalog 中支持 TIME 数据类型。[#58292](https://github.com/StarRocks/starrocks/pull/58292)
- 将 Iceberg 版本升级到 1.10.0。[#63667](https://github.com/StarRocks/starrocks/pull/63667)

### 安全与认证 {/* #security-and-authentication */}

- 在使用 JWT 认证和 Iceberg REST Catalog 的场景下，StarRocks 支持通过 REST Session Catalog 将用户登录信息透传给 Iceberg，以便后续数据访问鉴权。[#59611](https://github.com/StarRocks/starrocks/pull/59611) [#58850](https://github.com/StarRocks/starrocks/pull/58850)
- 支持为 Iceberg catalog 使用 vended credentials。
- 支持将 StarRocks 内部角色授予通过 Group Provider 获取的外部组。[#63385](https://github.com/StarRocks/starrocks/pull/63385) [#63258](https://github.com/StarRocks/starrocks/pull/63258)
- 为外部表添加了 REFRESH 权限，以控制刷新外部表的权限。[#63385](https://github.com/StarRocks/starrocks/pull/62636)

### 存储优化与集群管理 {/* #storage-optimization-and-cluster-management */}

- 为存算分离集群中的 cloud 内表引入了 File Bundling 优化，可自动打包由导入、Compaction 或 Publish 操作生成的数据文件，从而降低因高频访问外部存储系统而产生的 API 成本。File Bundling 在 v4.0 及更高版本创建的表中默认启用。[#58316](https://github.com/StarRocks/starrocks/issues/58316)
- 支持 Multi-Table Write-Write Transaction，允许用户控制 INSERT、UPDATE 和 DELETE 操作的原子提交。该事务支持 Stream Load 和 INSERT INTO 接口，有效保障了 ETL 和实时写入场景下的跨表一致性。[#61362](https://github.com/StarRocks/starrocks/issues/61362)
- Routine Load 支持 Kafka 4.0。
- 在存算一体集群中支持为主键表启用全文倒排索引。
- 支持修改聚合表的聚合键。[#62253](https://github.com/StarRocks/starrocks/issues/62253)
- 支持为 catalog、数据库、表、视图和物化视图的名称启用大小写不敏感处理。[#61136](https://github.com/StarRocks/starrocks/pull/61136)
- 支持在存算分离集群中将计算节点加入黑名单。[#60830](https://github.com/StarRocks/starrocks/pull/60830)
- 支持全局连接 ID。[#57256](https://github.com/StarRocks/starrocks/pull/57276)
- 在 Information Schema 中新增 `recyclebin_catalogs` 元数据视图，用于显示可恢复的已删除元数据。[#51007](https://github.com/StarRocks/starrocks/pull/51007)

### 查询与性能提升 {/* #query-and-performance-improvement */}

- 支持 DECIMAL256 数据类型，将精度上限从 38 位扩展到 76 位。其 256 位存储能更好地适应高精度金融和科学计算场景，有效缓解了 DECIMAL128 在超大规模聚合和高阶运算中的精度溢出问题。[#59645](https://github.com/StarRocks/starrocks/issues/59645)
- 提升了基础算子的性能。[#61691](https://github.com/StarRocks/starrocks/issues/61691) [#61632](https://github.com/StarRocks/starrocks/pull/61632) [#62585](https://github.com/StarRocks/starrocks/pull/62585) [#61405](https://github.com/StarRocks/starrocks/pull/61405)  [#61429](https://github.com/StarRocks/starrocks/pull/61429)
- 优化了 JOIN 和 AGG 算子的性能。[#61691](https://github.com/StarRocks/starrocks/issues/61691)
- 【预览】引入 SQL Plan Manager，允许用户将查询计划绑定到查询，从而防止查询计划因系统状态变化（主要是数据更新和统计信息更新）而发生改变，从而稳定查询性能。[#56310](https://github.com/StarRocks/starrocks/issues/56310)
- 引入了按分区可落盘的 Partition-wise Spillable Aggregate/Distinct 算子，以替代原先基于排序聚合的 Spill 实现，显著提升了聚合性能，并降低了复杂高基数 GROUP BY 场景下的读写开销。[#60216](https://github.com/StarRocks/starrocks/pull/60216)
- Flat JSON V2：
  - 支持在表级别配置 Flat JSON。[#57379](https://github.com/StarRocks/starrocks/pull/57379)
  - 增强 JSON 列式存储，在保留 V1 机制的同时，新增了页级和 Segment 级索引（ZoneMaps、Bloom filters）、带延迟物化的谓词下推、字典编码，并集成了低基数全局字典，显著提升了执行效率。[#60953](https://github.com/StarRocks/starrocks/issues/60953)
- 支持为 STRING 数据类型提供自适应的 ZoneMap 索引创建策略。[#61960](https://github.com/StarRocks/starrocks/issues/61960)
- 增强了查询可观测性：
  - 优化了 EXPLAIN ANALYZE 的输出，按分组和算子展示执行指标，提升可读性。[#63326](https://github.com/StarRocks/starrocks/pull/63326)
  - `QueryDetailActionV2` 和 `QueryProfileActionV2` 现已支持 JSON 格式，增强了跨 FE 查询能力。[#63235](https://github.com/StarRocks/starrocks/pull/63235)
  - 支持跨 all FE 检索 Query Profile 信息。[#61345](https://github.com/StarRocks/starrocks/pull/61345)
  - SHOW PROCESSLIST 语句显示 Catalog、Query ID 等信息。[#62552](https://github.com/StarRocks/starrocks/pull/62552)
  - 增强了查询队列和进程监控功能，支持展示 Running/Pending 状态。[#62261](https://github.com/StarRocks/starrocks/pull/62261)
- 物化视图查询改写考虑了原始表的分布键和排序键，提升了最优物化视图的选择效果。[#62830](https://github.com/StarRocks/starrocks/pull/62830)

### 函数与 SQL 语法 {/* #functions-and-sql-syntax */}

- 新增以下函数：
  - `bitmap_hash64` [#56913](https://github.com/StarRocks/starrocks/pull/56913)
  - `bool_or` [#57414 ](https://github.com/StarRocks/starrocks/pull/57414)
  - `strpos` [#57278](https://github.com/StarRocks/starrocks/pull/57287)
  - `to_datetime` 和 `to_datetime_ntz` [#60637](https://github.com/StarRocks/starrocks/pull/60637)
  - `regexp_count` [#57182](https://github.com/StarRocks/starrocks/pull/57182)
  - `tokenize` [#58965](https://github.com/StarRocks/starrocks/pull/58965)
  - `format_bytes` [#61535](https://github.com/StarRocks/starrocks/pull/61535)
  - `encode_sort_key` [#61781](https://github.com/StarRocks/starrocks/pull/61781)
  - `column_size` 和 `column_compressed_size`  [#62481](https://github.com/StarRocks/starrocks/pull/62481)
- 提供以下语法扩展：
  - 支持在 CREATE ANALYZE FULL TABLE 中使用 IF NOT EXISTS 关键字。[#59789](https://github.com/StarRocks/starrocks/pull/59789)
  - 支持在 SELECT 中使用 EXCLUDE 子句。[#57411](https://github.com/StarRocks/starrocks/pull/57411/files)
  - 支持在聚合函数中使用 FILTER 子句，提升条件聚合的可读性和执行效率。[#58937](https://github.com/StarRocks/starrocks/pull/58937)

### 行为变更 {/* #behavior-changes-12 */}

- 调整了物化视图参数 `auto_partition_refresh_number` 的逻辑，无论是自动刷新还是手动刷新，都会限制可刷新的分区数量。[#62301](https://github.com/StarRocks/starrocks/pull/62301)
- Flat JSON 默认启用。[#62097](https://github.com/StarRocks/starrocks/pull/62097)
- 系统变量 `enable_materialized_view_agg_pushdown_rewrite` 的默认值设置为 `true`，表示默认启用物化视图查询改写的聚合下推。[#60976](https://github.com/StarRocks/starrocks/pull/60976)
- 更改了 `information_schema.materialized_views` 中部分列的类型，使其更好地与对应数据对齐。[#60054](https://github.com/StarRocks/starrocks/pull/60054)
- 当分隔符不匹配时，`split_part` 函数将返回 NULL。[#56967](https://github.com/StarRocks/starrocks/pull/56967)
- 在 CTAS/CREATE MATERIALIZED VIEW 中使用 STRING 替换固定长度的 CHAR，以避免推导出错误的列长度，从而导致物化视图刷新失败。[#63114](https://github.com/StarRocks/starrocks/pull/63114) [#62476](https://github.com/StarRocks/starrocks/pull/62476)
- 简化了 Data Cache 相关配置。[#61640](https://github.com/StarRocks/starrocks/issues/61640)
  - `datacache_mem_size` 和 `datacache_disk_size` 现已生效。
  - `storage_page_cache_limit`、`block_cache_mem_size`、`block_cache_disk_size` 已废弃。
- 新增 catalog 属性（用于 Hive 的 `remote_file_cache_memory_ratio`，以及用于 Iceberg 的 `iceberg_data_file_cache_memory_usage_ratio` 和 `iceberg_delete_file_cache_memory_usage_ratio`），用于限制 Hive 和 Iceberg 元数据缓存所使用的内存资源，并将默认值设置为 `0.1`（10%）。将元数据缓存 TTL 调整为 24 小时。[#63459](https://github.com/StarRocks/starrocks/pull/63459) [#63373](https://github.com/StarRocks/starrocks/pull/63373) [#61966](https://github.com/StarRocks/starrocks/pull/61966) [#62288](https://github.com/StarRocks/starrocks/pull/62288)
- SHOW DATA DISTRIBUTION 现在不再合并具有相同分桶序号的 all 物化索引的统计信息，而仅在物化索引级别展示数据分布。[#59656](https://github.com/StarRocks/starrocks/pull/59656)
- 自动分桶表的默认分桶大小已从 4GB 调整为 1GB，以提升性能和资源利用率。[#63168](https://github.com/StarRocks/starrocks/pull/63168)
- 系统根据相应的会话变量以及 INSERT 语句中的列数来确定部分列更新模式。[#62091](https://github.com/StarRocks/starrocks/pull/62091)
- 优化了 Information Schema 中的 `fe_tablet_schedules` 视图。[#62073](https://github.com/StarRocks/starrocks/pull/62073) [#59813](https://github.com/StarRocks/starrocks/pull/59813)
  - 将 `TABLET_STATUS` 列重命名为 `SCHEDULE_REASON`，将 `CLONE_SRC` 列重命名为 `SRC_BE_ID`，并将 `CLONE_DEST` 列重命名为 `DEST_BE_ID`。
  - `CREATE_TIME`、`SCHEDULE_TIME` 和 `FINISH_TIME` 列的数据类型已从 `DOUBLE` 更改为 `DATETIME`。
- 为部分 FE 指标新增了 `is_leader` 标签。[#63004](https://github.com/StarRocks/starrocks/pull/63004)
- 使用 Microsoft Azure Blob Storage 和 Data Lake Storage Gen 2 作为对象存储的存算分离集群在升级到 v4.0 后将出现 Data Cache 失败。系统将自动重新加载缓存。
