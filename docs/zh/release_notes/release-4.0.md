---
displayed_sidebar: docs
description: "StarRocks 4.0 版本发布说明：DECIMAL256 类型、文件捆绑、多表写入事务、Iceberg 压缩、隐藏分区。"
products: [oss]
---

# StarRocks 4.0 版本

:::warning
**降级说明**

<<<<<<< HEAD
- 升级至 v4.0 后，请勿直接将集群降级至 v3.5.0 和 v3.5.1，否则会导致元数据不兼容和 FE Crash。您必须降级到 v3.5.2 或更高版本以避免出现此问题。
- 在将集群从 v4.0.3 降级到 v3.5.2~v3.5.10 之前，请先执行以下语句：
=======
- 将 StarRocks 升级到 v4.0 后，请 NOT 直接降级到 v3.5.0 和 v3.5.1，否则会导致元数据不兼容和 FE 崩溃。您必须将集群降级到 v3.5.2 或更高版本以避免这些问题。
- 在将集群从 v4.0.2 降级到 v4.0.1、v4.0.0 以及 v3.5.2~v3.5.10 之前，请执行以下语句：
>>>>>>> 2d9d412 ([Doc] Add release notes for StarRocks v4.0.18 (#82266))

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=false;
  ```

<<<<<<< HEAD
:::

## 4.0.10
=======
  将集群升级回 v4.0.2 及更高版本后，请执行以下语句：

  ```SQL
  SET GLOBAL enable_rewrite_simple_agg_to_meta_scan=true;
  ```
:::

## 4.0.18 {/* #4018 */}

发布日期：2026 年 11 月 13 日

### 功能优化 {/* #improvements */}

- 通过在删除向量加载器中缓存基础版本元数据并在元数据缓存命中时跳过 `TabletMetadataPB` 的深拷贝，减少了存算分离模式下主键表 Compaction 中的元数据复制。[#71905](https://github.com/StarRocks/starrocks/pull/71905) [#73071](https://github.com/StarRocks/starrocks/pull/73071)
- 将 StarMgr 和 Starlet 升级到 v4.0.10。[#81507](https://github.com/StarRocks/starrocks/pull/81507)
- 将 FE ZooKeeper 依赖升级到 3.9.6，以修复 CVE-2026-59739、CVE-2026-59969 和 CVE-2026-79993。[#81292](https://github.com/StarRocks/starrocks/pull/81292)
- 缓冲的直通（pass-through）数据块现在会计入查询和进程内存统计。[#80910](https://github.com/StarRocks/starrocks/pull/80910)
- Lake Compaction 读缓冲区现在受每个 worker 内存预算的限制。[#80229](https://github.com/StarRocks/starrocks/pull/80229)
- 现在对批量 `getShardInfo` 调用中每批次的分片数量进行了限制。[#81197](https://github.com/StarRocks/starrocks/pull/81197)
- 主键表 Compaction 中 `-1` 级别的 rowset 选择现在受到限制。[#80471](https://github.com/StarRocks/starrocks/pull/80471)

### 问题修复 {/* #bug-fixes */}

修复了以下问题：

- 在接收方被取消后，直通（pass-through）交换仍继续追加数据块，并且在 `PassThroughChannel` 上出现了释放后使用（use-after-free）的问题。[#76603](https://github.com/StarRocks/starrocks/pull/76603) [#77088](https://github.com/StarRocks/starrocks/pull/77088)
- 当强制内联限制被触发时，具有多个复用 CTE 的查询会因 `no executable plan for this sql` 而失败；此外，一个在两个不同名称下输出同一列的强制复用 CTE 可能导致 BE 崩溃。[#77018](https://github.com/StarRocks/starrocks/pull/77018) [#80158](https://github.com/StarRocks/starrocks/pull/80158)
- 现在会拒绝按 `DISTINCT` 丢弃的列进行 `SELECT DISTINCT` 排序。[#77217](https://github.com/StarRocks/starrocks/pull/77217)
- 分区裁剪问题：在使用推导出的分区谓词进行裁剪时，NULL 分区被错误丢弃；在分区键上进行 `IS NULL` 查找时，查找的是类型最小值而非比最小值更小的值。[#77596](https://github.com/StarRocks/starrocks/pull/77596) [#79257](https://github.com/StarRocks/starrocks/pull/79257)
- 修复了多个 Planner 失败问题：没有父元组（tuple）的槽位（slot）、当 TopN 过滤器探测一个没有列的槽位时的排序提示（order-by hints）、标量穿梭（scalar shuttle）中未注册的字典算子，以及对 `VARBINARY` 列的等值过滤。[#78050](https://github.com/StarRocks/starrocks/pull/78050) [#78527](https://github.com/StarRocks/starrocks/pull/78527) [#79310](https://github.com/StarRocks/starrocks/pull/79310) [#81310](https://github.com/StarRocks/starrocks/pull/81310)
- 全局字典问题：快速 schema change 后字典未被失效；派生字典被错误折叠；宽松字典（relaxed dictionaries）按有符号字节顺序合并；以及在 skew join v2 替换了 shuffle 交换后，全局字典表达式丢失。[#78599](https://github.com/StarRocks/starrocks/pull/78599) [#78633](https://github.com/StarRocks/starrocks/pull/78633) [#78659](https://github.com/StarRocks/starrocks/pull/78659) [#78672](https://github.com/StarRocks/starrocks/pull/78672)
- 在以下情况下 BE 会异常终止：向量搜索查询向量超出范围、对 `PERCENTILE` 值进行 `DISTINCT` 聚合、JSON 数值超过 `INT64_MAX`，以及 `array_generate` 范围过大而无法容纳。现在这些情况会被拒绝或正确处理，而不会导致异常终止。[#78658](https://github.com/StarRocks/starrocks/pull/78658) [#78795](https://github.com/StarRocks/starrocks/pull/78795) [#78969](https://github.com/StarRocks/starrocks/pull/78969) [#80205](https://github.com/StarRocks/starrocks/pull/80205)
- Driver 分区在 `EXCEPT`/`INTERSECT` 与哈希 join 输入之间未对齐；发送方已经对齐的 bucket shuffle join 输入被重新分区；以及 bucket 属性未随管道（pipeline）源的分区类型一起传递。[#78920](https://github.com/StarRocks/starrocks/pull/78920) [#79769](https://github.com/StarRocks/starrocks/pull/79769) [#80099](https://github.com/StarRocks/starrocks/pull/80099)
- 当向量索引 rowset 报告负的 `data_disk_size` 时，Compaction 会因 SIGFPE 崩溃。[#78959](https://github.com/StarRocks/starrocks/pull/78959)
- 现在会拒绝不比较两侧内容的 ASOF join 时间条件。[#79049](https://github.com/StarRocks/starrocks/pull/79049)
- skew-join 盐值表的 `generate_series` 参数顺序有误。[#79268](https://github.com/StarRocks/starrocks/pull/79268)
- 落盘（spill）相关问题：一次失败的落盘追加或分区拆分未被记录；当落盘通道已关闭时，排队中的落盘数据任务仍会运行；落盘器（spiller）的刷新-all 回调可能被执行两次；以及可落盘的聚合数据源未对已释放的落盘器进行保护。[#79457](https://github.com/StarRocks/starrocks/pull/79457) [#80252](https://github.com/StarRocks/starrocks/pull/80252) [#81134](https://github.com/StarRocks/starrocks/pull/81134) [#81199](https://github.com/StarRocks/starrocks/pull/81199)
- 聚合中的结构体（Struct）字段在 `GROUP BY` 检查中被错误拒绝。[#79649](https://github.com/StarRocks/starrocks/pull/79649)
- 当 Java UDAF 的 merge 操作无法包装其状态时，会返回 NULL 而不是失败。[#80098](https://github.com/StarRocks/starrocks/pull/80098)
- Flat JSON 相关问题：在推导读取布局时，Compaction 未能保留标量形式的扁平化 JSON 子列，导致每次 Compaction 都会将扁平化的 JSON 重新合并为完整的 JSON；同时路径推导字典树（trie）没有边界限制，使得导入键名即为数据的 JSON 时速度缓慢且消耗大量内存。[#80295](https://github.com/StarRocks/starrocks/pull/80295) [#80316](https://github.com/StarRocks/starrocks/pull/80316)
- 对 `append_selective_to` 的断言比较了大小错误的选择列。[#80324](https://github.com/StarRocks/starrocks/pull/80324)
- `tokenize()` 对常量参数只返回了一行，而不是每个输入行都返回一行。[#80337](https://github.com/StarRocks/starrocks/pull/80337)
- 归档到 `task_run_history` 的任务运行定义中的凭证现在会被脱敏处理。[#80447](https://github.com/StarRocks/starrocks/pull/80447)
- 单列 LIST 分区列的 `MIN` 和 `MAX` 是从分区定义中读取的，可能返回一个没有任何行持有的值。之前的结果是错误的，因此升级后结果会发生变化。[#80558](https://github.com/StarRocks/starrocks/pull/80558)
- 当扫描谓词构建器将被扫描列上的唯一合取条件折叠掉时（例如 `WHERE b > 'X' OR c NOT IN ('Y', NULL)`），查询会失败或导致 BE 崩溃。[#80572](https://github.com/StarRocks/starrocks/pull/80572)
- Iceberg REST catalog 的 user agent 现在在构建时不再使用 `NodeMgr`，修复了检查点（checkpoint）线程上的 NPE 问题。[#80660](https://github.com/StarRocks/starrocks/pull/80660)
- 使用小数键执行 `map_agg` 会导致 BE 异常终止。[#80673](https://github.com/StarRocks/starrocks/pull/80673)
- 将常量 JSON 或 VARIANT 值转换为 MAP 时返回了单行列，导致诸如 `count()` 之类的聚合计算结果错误，并且对其进行过滤可能导致 BE 异常终止。之前的结果是错误的，因此升级后结果会发生变化。[#80679](https://github.com/StarRocks/starrocks/pull/80679)
- 开启 JSON 子字段裁剪（默认开启）后，对扁平 JSON 列上的 `j->'$'` 函数，每一行都返回 NULL。此前的结果是错误的，因此升级后结果会发生变化。[#80772](https://github.com/StarRocks/starrocks/pull/80772)
- brpc future 超时约定被破坏，导致每个 EXPORT 在启动后不久就被取消。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- 聚合状态组合器批量销毁时存在内存泄漏，以及 min/max 运行时过滤器边界存在数据竞争。[#81054](https://github.com/StarRocks/starrocks/pull/81054) [#81138](https://github.com/StarRocks/starrocks/pull/81138)
- Iceberg 相关问题：相等删除未限定到其分区范围内，多个读取正确性问题（未知转换、ORC 字段 ID、提升后的边界、未知类型、默认值），后续读取问题（`SHOW CREATE TABLE` 中的未知转换、`TIME`/`TIMESTAMPTZ` 默认值、缺失的结构体子字段、对默认列的过滤），对存在分区演化的表进行读取和插入，以及没有写入默认值的列未被写为 NULL。[#81139](https://github.com/StarRocks/starrocks/pull/81139) [#81257](https://github.com/StarRocks/starrocks/pull/81257) [#81311](https://github.com/StarRocks/starrocks/pull/81311) [#81401](https://github.com/StarRocks/starrocks/pull/81401) [#81362](https://github.com/StarRocks/starrocks/pull/81362)
- 物化视图（MV）刷新问题：当受已删除基表分区影响的 MV 分区落在之后的刷新批次中或超出了部分刷新范围时，未被刷新；并且在 MV 的版本映射被重置后（例如由于失活、基表被重建，或 `REFRESH ON_CHANGE`），覆盖已清空基表分区的 MV 分区未被刷新。此类 MV 可能保留过期数据行，下一次刷新会予以修正。[#81187](https://github.com/StarRocks/starrocks/pull/81187) [#81192](https://github.com/StarRocks/starrocks/pull/81192)
- 存算分离主键表恢复问题：同一发布中的其他查找仍会读取被 recover 丢弃的 delete vectors，多语句事务的批量应用在主键不一致时未被恢复，以及由 Compaction 继承的 del 文件在 recover 之后被重放。这些问题可能导致一个键存在两行有效数据。[#81204](https://github.com/StarRocks/starrocks/pull/81204) [#81206](https://github.com/StarRocks/starrocks/pull/81206) [#81250](https://github.com/StarRocks/starrocks/pull/81250)
- `bool_or` 在合并时未正确处理其中间列中的 NULL 值，例如在强制聚合中间结果落盘时。[#81237](https://github.com/StarRocks/starrocks/pull/81237)
- Trino `TIMESTAMP WITH TIME ZONE` 字面量的时区方向被颠倒。此前的结果是错误的，因此升级后结果会发生变化。[#81256](https://github.com/StarRocks/starrocks/pull/81256)
- 激活失败时 `Can not active materialized view` 消息丢失。[#81258](https://github.com/StarRocks/starrocks/pull/81258)
- `CAST` 从 double 或 float 转换为 `DECIMAL` 时，在 aarch64 上返回的末位数字与 x86 上不同。升级后 aarch64 上的结果会发生变化。[#81261](https://github.com/StarRocks/starrocks/pull/81261)
- 当结果超出 `DATETIME` 范围时，`convert_tz` 返回了无效值。现在会返回 NULL，因此升级后结果会发生变化。[#81264](https://github.com/StarRocks/starrocks/pull/81264)
- 由于 `lastSchemaUpdateTime` 被更新得过晚，当存算分离 schema change 交换索引时，并发查询未能重新生成计划。[#81363](https://github.com/StarRocks/starrocks/pull/81363)
- 在 Ranger 服务定义中，`SELECT` 无法被授予给视图和物化视图。[#81400](https://github.com/StarRocks/starrocks/pull/81400)
- `UnionToValuesRule` 在合并一个 union 时，忽略了值输出的顺序。[#81420](https://github.com/StarRocks/starrocks/pull/81420)

## 4.0.17 {/* #4017 */}

发布日期：2026 年 10 月 24 日

### 行为变更 {/* #behavior-changes */}

- 凭据值现已在 BE `/varz` 端点、`information_schema.be_configs`、FE `ADMIN SHOW FRONTEND CONFIG` 输出和 `/variable` 端点、BE HTTP 请求日志，以及 BE `/api/update_config`、BE `/api/_set_config` 和 `ADMIN SET FRONTEND CONFIG` 回显的值中被脱敏。[#80040](https://github.com/StarRocks/starrocks/pull/80040) [#80097](https://github.com/StarRocks/starrocks/pull/80097) [#80203](https://github.com/StarRocks/starrocks/pull/80203) [#80280](https://github.com/StarRocks/starrocks/pull/80280) [#80444](https://github.com/StarRocks/starrocks/pull/80444) [#80492](https://github.com/StarRocks/starrocks/pull/80492)
- 敏感查询参数不再写入 HTTP 层记录的请求 URI 中，并且请求 URI 会使用与处理这些请求的操作相同的查询解析器进行清理。[#80515](https://github.com/StarRocks/starrocks/pull/80515) [#80461](https://github.com/StarRocks/starrocks/pull/80461)
- FE Web 控制台中显示的值（共享表渲染器、`/query`、`/system`，以及管理员和主机提供的值）现已进行 HTML 编码，并且 `/system` 页面会查找原始的 proc 路径。[#80565](https://github.com/StarRocks/starrocks/pull/80565) [#80582](https://github.com/StarRocks/starrocks/pull/80582) [#80639](https://github.com/StarRocks/starrocks/pull/80639) [#80648](https://github.com/StarRocks/starrocks/pull/80648) [#80656](https://github.com/StarRocks/starrocks/pull/80656)
- FE 的 `/dump`、`/dump_starmgr` 和 `/service_id` 端点现已应用管理员检查。[#80701](https://github.com/StarRocks/starrocks/pull/80701) [#80749](https://github.com/StarRocks/starrocks/pull/80749)
- `lookup_string` 现在以调用者的身份运行其内部查询，并对其参数进行转义以防止 SQL 注入。[#79959](https://github.com/StarRocks/starrocks/pull/79959) [#79991](https://github.com/StarRocks/starrocks/pull/79991)
- tablet 元数据导出端点 `/api/cloudnative/dump_tablet_metadata` 现已限制为只能访问所选 CN 本地缓存中已有的元数据。[#78449](https://github.com/StarRocks/starrocks/pull/78449)
- BE 配置项 `spill_max_dir_bytes_ratio` 的默认值从 `0.8` 降低为 `0.5`，因此与 `storage_root_path` 共享的磁盘上，中间结果落盘被限制为磁盘容量的 50%。[#80189](https://github.com/StarRocks/starrocks/pull/80189)
- 显式的 `CAST(x AS CHAR(N))` 现在会将结果截断为前 `N` 个字符，与 MySQL 保持一致。[#75909](https://github.com/StarRocks/starrocks/pull/75909)
- `yearweek(str_to_date('0000-01-00', '%Y-%m-%d'))` 以及月份或日期为零的类似输入，现在会返回 `NULL`，而不是在 ASAN/debug 版本中使 BE 崩溃。[#78358](https://github.com/StarRocks/starrocks/pull/78358)
- 当 `SHOW` 语句的 `LIMIT` 偏移量超出结果末尾时，现在会返回零行。[#79764](https://github.com/StarRocks/starrocks/pull/79764)
- `SHOW ALTER TABLE OPTIMIZE ... ORDER BY` 现在会基于其自身结果的列来解析列，而不是基于 `SHOW ALTER TABLE COLUMN` 的列。[#79687](https://github.com/StarRocks/starrocks/pull/79687)
- 由 proc 目录支撑的 `SHOW` 语句现在会检查每行的宽度是否与列标题匹配。[#79619](https://github.com/StarRocks/starrocks/pull/79619)
- `sys.fe_memory_usage` 现在通过在查询时收集内存使用情况来填充，而不是读取一个空映射。[#79809](https://github.com/StarRocks/starrocks/pull/79809)
- `COM_STMT_CLOSE` 现在以小端序读取语句 ID，因此已关闭的预处理语句会从连接中释放，而不是被保留。[#79860](https://github.com/StarRocks/starrocks/pull/79860)
- 通过 `SET_VAR` 提示设置的 `custom_query_id` 现在会被记录到审计日志中。[#79871](https://github.com/StarRocks/starrocks/pull/79871)
- 已为 `NOT` 禁用 NGRAMBF 下推，因此 `NOT LIKE` 不会再丢弃满足谓词条件的页面。[#79243](https://github.com/StarRocks/starrocks/pull/79243)
- 事务性 Stream Load 端点现在会拒绝非布尔类型的 `partial_update` 请求头，而不是将其视为 `false`。[#79350](https://github.com/StarRocks/starrocks/pull/79350)
- 非正数的 `compact_threads` 值现在会被拒绝，而不是导致 CN 崩溃。[#79641](https://github.com/StarRocks/starrocks/pull/79641)
- 删除主键 tablet 不再使 `primary_key_table_error_state_total` 递增。[#79558](https://github.com/StarRocks/starrocks/pull/79558)
- 启用 `enable_short_circuit` 时，若点查询的 `IN` 列表中重复出现某个键，现在只会返回该行一次。[#80318](https://github.com/StarRocks/starrocks/pull/80318)
- 当更改列类型时，不受支持类型的 Bloom filter 列现在会被直接拒绝，而不是等到后续 schema change 失败时才报错。[#80871](https://github.com/StarRocks/starrocks/pull/80871)
- 现在，当某个表统计信息收集失败后，分析作业会继续收集其余表的信息，而不是在首次失败时就结束本轮。[#81028](https://github.com/StarRocks/starrocks/pull/81028)
- 物化视图（MV）行为变更：`lastRefreshTime` 现在会被记录而不是在重放时重新计算；版本映射修复不再因物理分区 ID 查找而被跳过；list 分区的漂移会与实时表进行比较；在基表分区被删除后仍然存在的 MV 分区会被刷新；旧版 MV 任务 `postRun` 在刷新期间会被忽略；自适应分区刷新现已支持 cloud 原生表。[#78467](https://github.com/StarRocks/starrocks/pull/78467) [#78469](https://github.com/StarRocks/starrocks/pull/78469) [#78470](https://github.com/StarRocks/starrocks/pull/78470) [#79057](https://github.com/StarRocks/starrocks/pull/79057) [#79943](https://github.com/StarRocks/starrocks/pull/79943) [#80270](https://github.com/StarRocks/starrocks/pull/80270)
- 带内嵌服务账号密钥的 GCS Broker Load 现已可与 gcs-connector 3.x 配合使用。[#78649](https://github.com/StarRocks/starrocks/pull/78649)
- 失败的多表事务型 Stream Load 提交现在能够正确报告错误。[#80351](https://github.com/StarRocks/starrocks/pull/80351)
- 在 FE 重启后以及 Active Directory 返回 referrals 时，LDAP 组提供程序仍可正常使用。[#80361](https://github.com/StarRocks/starrocks/pull/80361)
- 损坏的 Ranger 审计配置不再导致 catalog 访问失败，并且 Solr 审计所需的 ZooKeeper 类现已随 FE 一起分发。[#81075](https://github.com/StarRocks/starrocks/pull/81075) [#77294](https://github.com/StarRocks/starrocks/pull/77294)
- 在 rowset 迁移期间，现在会复制独立的向量索引文件。[#80391](https://github.com/StarRocks/starrocks/pull/80391)
- 当 `datacache_block_buffer_enable` 为 `false` 时，对等缓存数据现在会被复制到输出中；并且无论淘汰概率如何，写入空闲空间的内存缓存写操作都会被接受。[#80438](https://github.com/StarRocks/starrocks/pull/80438) [#80542](https://github.com/StarRocks/starrocks/pull/80542)
- 当数据来源超过 32,767 个时，主键表 Compaction 不再导致行来源掩码溢出。[#80472](https://github.com/StarRocks/starrocks/pull/80472)
- 内部统计信息 DML 现在绑定自己的上下文，因此在 external catalog 会话中执行 `DROP STATS` 不再报告 `Unknown database '_statistics_'`。[#80473](https://github.com/StarRocks/starrocks/pull/80473)
- 现在会在实例化 driver 和 Operator 之前预留 driver 容量，因此超过限制的 fragment 会在分配它们之前被拒绝。[#80495](https://github.com/StarRocks/starrocks/pull/80495)
- 应用可见的 DELETE 事务时，`hasDelete` 现已恢复。[#80592](https://github.com/StarRocks/starrocks/pull/80592)
- FE brpc 客户端现在使用 `com.starrocks:jprotobuf-rpc-core`，因此 `OutOfMemoryError` 不再导致事件循环失效，也不会使 `exec_plan_fragment` 请求一直等待到超时。[#80684](https://github.com/StarRocks/starrocks/pull/80684)
- 相互依赖的重型表达式不再被下推。[#80710](https://github.com/StarRocks/starrocks/pull/80710)
- `/greplog` 现已支持带年份前缀的 glog 条目。[#80990](https://github.com/StarRocks/starrocks/pull/80990)

### 改进 {/* #improvements-1 */}

- 现在可以为某个表禁用自动统计信息收集。[#81027](https://github.com/StarRocks/starrocks/pull/81027)
- 现在，一个 fragment 的执行计划在其所有实例请求中只会被序列化一次 all。[#80716](https://github.com/StarRocks/starrocks/pull/80716)

### Bug 修复 {/* #bug-fixes-1 */}

修复了以下问题：

- 物化视图刷新问题：Paimon 中的分区缓存未对表进行区分，当 MV 刷新涉及多个表时会导致结果错误。[#61763](https://github.com/StarRocks/starrocks/pull/61763)
- 涉及 MV 版本映射、基表分区频繁变动、批量刷新、失活日志记录、任务调度、锁超时、存算分离基础分区版本、`TRUE` 透明改写以及已归档任务运行历史记录的物化视图问题。[#79945](https://github.com/StarRocks/starrocks/pull/79945) [#80893](https://github.com/StarRocks/starrocks/pull/80893) [#80944](https://github.com/StarRocks/starrocks/pull/80944) [#81030](https://github.com/StarRocks/starrocks/pull/81030) [#81033](https://github.com/StarRocks/starrocks/pull/81033) [#81034](https://github.com/StarRocks/starrocks/pull/81034) [#81036](https://github.com/StarRocks/starrocks/pull/81036) [#81088](https://github.com/StarRocks/starrocks/pull/81088)
- 由于 MV 改写在投影中留下了一个聚合，查询可能会因 `Vectorized engine does not support the operator, node_type: 0` 而失败。[#79611](https://github.com/StarRocks/starrocks/pull/79611)
- 规划器、`ALTER VIEW`、`INSERT OVERWRITE`、MV 刷新以及其他 FE 元数据路径中存在元数据锁竞争和缺口。[#80784](https://github.com/StarRocks/starrocks/pull/80784) [#80786](https://github.com/StarRocks/starrocks/pull/80786) [#80891](https://github.com/StarRocks/starrocks/pull/80891) [#80892](https://github.com/StarRocks/starrocks/pull/80892) [#80943](https://github.com/StarRocks/starrocks/pull/80943) [#81037](https://github.com/StarRocks/starrocks/pull/81037)
- 启用 Ranger 授权后，`information_schema.views` 查询因全库范围的读锁而失败。[#78344](https://github.com/StarRocks/starrocks/pull/78344)
- 主键表列检查未能正确处理生成列。[#69054](https://github.com/StarRocks/starrocks/pull/69054)
- Iceberg 相关问题：decimal 清单边界现在使用最小长度的二进制补码形式进行编码；当 SQL 方言为 Trino 时，时间旅行功能会被保留；表缓存刷新不再覆盖并发的失效操作；元数据缓存执行器和 REST catalog 会在关闭时被正确关闭；在列举过程中被删除的嵌套 REST 命名空间会被跳过。[#78456](https://github.com/StarRocks/starrocks/pull/78456) [#79171](https://github.com/StarRocks/starrocks/pull/79171) [#79968](https://github.com/StarRocks/starrocks/pull/79968) [#80598](https://github.com/StarRocks/starrocks/pull/80598) [#80712](https://github.com/StarRocks/starrocks/pull/80712) [#80846](https://github.com/StarRocks/starrocks/pull/80846)
- Hive 相关问题：`INSERT` 不再遗漏来源行，`SELECT *` 不再丢弃资源映射 Hive 列。[#81032](https://github.com/StarRocks/starrocks/pull/81032)
- 现在 Parquet、ORC 和 CSV 读取路径中的数据驱动分配会受到查询内存限制的约束。[#78573](https://github.com/StarRocks/starrocks/pull/78573)
- 修复了 Parquet 嵌套类型在模式解析、推断、写入器和读取器中的边界情况问题，以及在具有无符号 `char` 的平台上 ORC `TINYINT` 最大/最小统计信息的问题。[#80085](https://github.com/StarRocks/starrocks/pull/80085) [#81086](https://github.com/StarRocks/starrocks/pull/81086)
- 当设置了 `enclose` 或 `escape` 时，CSV 文件不再被拆分为字节范围。[#80386](https://github.com/StarRocks/starrocks/pull/80386)
- 在导出为 CSV 时，`INSERT INTO FILES` 现在允许重复的输出列名。[#79897](https://github.com/StarRocks/starrocks/pull/79897)
- 当源分区在提交时已不存在时，`INSERT OVERWRITE` 现在会报告明确的错误。[#79902](https://github.com/StarRocks/starrocks/pull/79902)
- JSON 扩展列不再注册到共享的 catalog 表上，该问题曾在执行 `INSERT ... SELECT` 和 MV 刷新期间导致 BE 崩溃并破坏 catalog 状态。[#78611](https://github.com/StarRocks/starrocks/pull/78611)
- 当存算分离事务日志读取遇到数据损坏时，现在会丢弃已损坏的本地缓存。[#78733](https://github.com/StarRocks/starrocks/pull/78733)
- GTID 和分区版本纪元现在仅由 Leader FE 生成。[#78799](https://github.com/StarRocks/starrocks/pull/78799)
- 远程读取失败后的共享缓冲区复用问题，以及缓存淘汰时的文件系统连接问题。[#79965](https://github.com/StarRocks/starrocks/pull/79965) [#80087](https://github.com/StarRocks/starrocks/pull/80087)
- BE 或 CN 崩溃和挂起问题：被取消的可落盘哈希连接探测、被取消的导入落盘合并任务导致 BE 无法退出、带有仅为 null 常量分组键的 `CUBE`、BE 启动失败时的 `MemSpaceMonitor`、`convert_hash_set_to_chunk` 读取溢出、哈希连接分区超出 32 位二进制偏移范围、本地交换中丢失的 sink 唤醒、主键 `get_compaction_status` 竞争，以及泄漏的 `MultiGet` 索引块迭代器。[#79085](https://github.com/StarRocks/starrocks/pull/79085) [#79360](https://github.com/StarRocks/starrocks/pull/79360) [#79499](https://github.com/StarRocks/starrocks/pull/79499) [#79691](https://github.com/StarRocks/starrocks/pull/79691) [#80709](https://github.com/StarRocks/starrocks/pull/80709) [#80489](https://github.com/StarRocks/starrocks/pull/80489) [#80547](https://github.com/StarRocks/starrocks/pull/80547) [#80167](https://github.com/StarRocks/starrocks/pull/80167) [#79380](https://github.com/StarRocks/starrocks/pull/79380)
- `EvHttpServer` 在关闭时关闭了无关的文件描述符。[#79699](https://github.com/StarRocks/starrocks/pull/79699)
- memtable 现在只将其接收到的行计入行数限制。[#79705](https://github.com/StarRocks/starrocks/pull/79705)
- `QueryCumulativeCpuTime` 和 `QuerySpillBytes` 曾被按每个 fragment 实例重复计数。[#79774](https://github.com/StarRocks/starrocks/pull/79774)
- 主键去重改写不再丢弃其他聚合。[#79895](https://github.com/StarRocks/starrocks/pull/79895)
- 即使在存在 NULL 拒绝、`LIMIT`、top-n、窗口、`ASOF` join 和 join 重排序的情况下，外连接也能正确转换，并保留过滤条件和连接谓词。[#79974](https://github.com/StarRocks/starrocks/pull/79974) [#80303](https://github.com/StarRocks/starrocks/pull/80303) [#80510](https://github.com/StarRocks/starrocks/pull/80510) [#80511](https://github.com/StarRocks/starrocks/pull/80511)
- NULL 传递的 runtime filter 不再被下推到含有空值分组键的 `RepeatNode` 之下。[#80051](https://github.com/StarRocks/starrocks/pull/80051)
- 现在会在发布分析结果 chunk 之前检查窗口函数错误。[#81022](https://github.com/StarRocks/starrocks/pull/81022)
- 连接和范围谓词的基数估算。[#80242](https://github.com/StarRocks/starrocks/pull/80242)
- 统计信息问题：未加载或失败的统计信息不再被缓存为无统计信息；当没有表需要清理时，`AnalyzeMgr.clearStalePartitionStats` 不再抛出 `IllegalStateException`；由连接器查询触发的 analyze 不再泄漏正在运行的任务。[#80236](https://github.com/StarRocks/starrocks/pull/80236) [#80265](https://github.com/StarRocks/starrocks/pull/80265) [#80329](https://github.com/StarRocks/starrocks/pull/80329)
- 一个已完成的事务只会在 `finalStatusTransactionStateDeque` 中被入队一次，并且 0 行的提交不再把整张表计为已导入的行数。[#79988](https://github.com/StarRocks/starrocks/pull/79988) [#80182](https://github.com/StarRocks/starrocks/pull/80182)
- 带有 `LIMIT` 的 `information_schema.columns` 现在会从被查询的 catalog 中回答。[#80448](https://github.com/StarRocks/starrocks/pull/80448)
- 不带 id 的 `CANCEL ALTER TABLE ROLLUP` 现在会取消 all rollup 任务。[#80450](https://github.com/StarRocks/starrocks/pull/80450)
- 恢复了 brpc future 超时约定。[#80783](https://github.com/StarRocks/starrocks/pull/80783)
- 主键索引缓存现在会被 `update_memory_limit_percent` 正确地调整大小。[#81067](https://github.com/StarRocks/starrocks/pull/81067)
- 将 StarOS 和 starlet 升级到了 v4.0.9。[#80376](https://github.com/StarRocks/starrocks/pull/80376)
- 修复了一个 ZooKeeper 版本冲突问题。[#79718](https://github.com/StarRocks/starrocks/pull/79718)
- 通过升级依赖修复了安全漏洞：ZooKeeper 升级到 3.8.7 和 3.9.6、broker Tomcat 升级到 9.0.121、BouncyCastle 升级到 1.86、jackson 升级到 2.21.7、zstd-jni 升级到 1.5.7-15、parquet 升级到 1.18.1、以及 lz4-java 升级到 1.11.4。[#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#80248](https://github.com/StarRocks/starrocks/pull/80248) [#80319](https://github.com/StarRocks/starrocks/pull/80319)

## 4.0.16 {/* #4016 */}

发布日期：2026 年 9 月 30 日

### 行为变更 {/* #behavior-changes-1 */}

- AWS SDK 的默认 HTTP 客户端从 Poco 切换回了 SDK 自身的客户端：`enable_poco_client_for_aws_sdk` 现在默认设置为 `false`。将其设置为 `true` 可以恢复之前的行为。[#78375](https://github.com/StarRocks/starrocks/pull/78375)
- 默认启用了 jemalloc 的专用超大对象 arena，因此大内存分配不再落在调用线程所属 CPU 的 arena 中。这改善了大缓冲区的复用并减少了内存碎片，同时也改变了 BE 和 CN 内存在各个 arena 之间的分布方式。[#78396](https://github.com/StarRocks/starrocks/pull/78396)
- 如果一个存算分离事务的合并事务日志未完全写入，现在会在提交时被拒绝，而不是先提交成功、随后在发布阶段以 `txn log list does not contain txn log of tablet` 的形式一直失败下去。`replication_num` 不再削弱存算分离写入法定人数（quorum）的要求。[#78162](https://github.com/StarRocks/starrocks/pull/78162)
- 存算分离分区现在会在批量发布时直接推进到最终版本，而不再逐一经过每个中间版本，因此查询不会再请求到没有 tablet 元数据对象的中间版本（此前会表现为 `The specified key does not exist`）。[#79175](https://github.com/StarRocks/starrocks/pull/79175)
- 持续失败的存算分离发布操作现在会进行退避并对其重试日志进行限流，而不是每次尝试都输出 `previous publish version task has not finished` 消息，后者在发生故障期间可能会占满 FE leader 的 CPU 和日志量。[#79299](https://github.com/StarRocks/starrocks/pull/79299)
- 因用户错误而被取消的存算分离导入现在会报告该原始错误，而不是派生出来的 `AsyncDeltaWriter has been closed`。[#78632](https://github.com/StarRocks/starrocks/pull/78632)
- HDFS 文件在关闭之前不再执行 `hsync` 操作。`hsync` 原本是为了绕过另一处改动已经修复的崩溃问题而设置的临时方案，它会在每次关闭时对每个 DataNode 副本强制执行一次 `fsync()`。[#78864](https://github.com/StarRocks/starrocks/pull/78864)
- 在解码和裁剪过程中，不再直接信任一个 NULL 值统计偏少的 Parquet `null_count`。由较旧版本 parquet-mr 写入的文件此前会返回损坏的数据或丢失行。[#78329](https://github.com/StarRocks/starrocks/pull/78329)
- 对 `!=`、`NOT IN` 和 `IS NOT NULL` 进行 List 分区裁剪时，不再仅仅因为某个多值分区的取值列表中也包含 `NULL` 就将其丢弃。对此类表的查询（包括在连接键上推导出 `IS NOT NULL` 的连接查询）现在会返回此前丢失的非空行。[#78946](https://github.com/StarRocks/starrocks/pull/78946)
- 批量 DDL 现在可以创建起始年份为 `0000` 的日期 Range 分区，这是一个合法的 `DATE` 值。此类语句此前会以 `the range of the partition is invalid` 失败。[#78746](https://github.com/StarRocks/starrocks/pull/78746)
- 序列化的日期时间分区边界现在会保留其微秒部分。此前由于运算符优先级错误，小数秒被加到了偏移量上而不是被偏移的值上，导致边界数据损坏，并可能阻塞元数据回放。[#78922](https://github.com/StarRocks/starrocks/pull/78922)
- `max_partitions_in_one_batch` 以及分区数量限制现在会把当前请求即将创建的分区也计算在内。一个过大的批次会在一开始就被拒绝，而不是被接受之后只导致下一个批次失败。[#79379](https://github.com/StarRocks/starrocks/pull/79379)
- 流式聚合调优现在是根据分组键的基数来驱动的，而不是根据 `HAVING` 之后剩余的行数，因此如果某个查询的 `HAVING` 子句过滤掉了大多数分组，也不会再丢失其本地预聚合。[#79064](https://github.com/StarRocks/starrocks/pull/79064)
- 针对面向外部 Iceberg 或 Hive 表、或 `FILES()` 表函数的 DML，以及针对异步物化视图刷新，审计日志行现在会携带 `scanBytes`、`scanRows`、`returnRows`、`cpuCostNs` 和 `memCostBytes` 字段。这些字段此前报告为 `0`。[#74072](https://github.com/StarRocks/starrocks/pull/74072) [#74954](https://github.com/StarRocks/starrocks/pull/74954)
- 在填充 `information_schema.materialized_views` 和 `SHOW MATERIALIZED VIEWS` 期间发出的内部查询，现在以外层语句的 `query_timeout` 为限制，而不再使用 `statistic_collect_query_timeout`（默认一小时），因此此类语句不会再远超其自身超时时间而挂起。[#77585](https://github.com/StarRocks/starrocks/pull/77585)
- SQL 黑名单校验在匹配时不再持有全局读锁，因此一个开销较大的模式或并发的 `ADD`/`DELETE SQLBLACKLIST` 不会再在 SQL 入口处卡住所有查询。[#78476](https://github.com/StarRocks/starrocks/pull/78476)
- `paimon.option.cache-enabled = false` 再次能够禁用 Paimon 元数据缓存。[#78271](https://github.com/StarRocks/starrocks/pull/78271)
- 针对 Paimon catalog 的后台元数据刷新现在只会访问最近被访问过且已发生变更的表，而不是每个周期都枚举并重新加载整个 warehouse。StarRocks 从未查询过的表将不再被刷新。[#78057](https://github.com/StarRocks/starrocks/pull/78057)
- Paimon 表的 `VARCHAR` 列现在会报告 Paimon schema 中声明的长度，而不是一个不正确的长度。[#68383](https://github.com/StarRocks/starrocks/pull/68383)
- 对 Iceberg REST catalog 执行的 `ALTER TABLE ... RENAME` 不再因 `NullPointerException` 而失败。[#76498](https://github.com/StarRocks/starrocks/pull/76498)
- 读取带有 `DECIMAL` 分区字段、或 `timestamptz` 分区值为 null 的 Iceberg 表的 `$partitions` 元数据表时，不再因 `NullPointerException` 而失败。[#77742](https://github.com/StarRocks/starrocks/pull/77742)
- 拥有大量过期分区的表不再报告一个被固定在接近 `1.0` 的统计信息健康度，因此 auto-ANALYZE 会在该触发时被正确触发。此前被认为健康的表现在可能会被重新分析。[#76927](https://github.com/StarRocks/starrocks/pull/76927)
- 列名中包含诸如 `#` 这样的特殊字符的列，不再因 `ParsingException` 而导致低基数字典收集查询失败；生成的别名现在会被加上引号。[#77132](https://github.com/StarRocks/starrocks/pull/77132)
- 按分组键与另一个聚合进行连接的 `GROUPING SETS` 聚合，不再在规划阶段因 `no executable plan for this sql` 而失败。[#77296](https://github.com/StarRocks/starrocks/pull/77296)
- `encode_sort_key` 现在会为每一行展开一次常量参数，而不是将单个存储元素写入每一行缓冲区。[#77847](https://github.com/StarRocks/starrocks/pull/77847)
- 转发给 Leader FE 的语句现在会在审计日志和查询 profile 中保留其原始的 SQL 文本，而不是从 AST 重新构建的形式。[#77982](https://github.com/StarRocks/starrocks/pull/77982)
- 当某个连接 ID 环绕每个 FE 24 位计数器时，不再与现有连接冲突，此前这种情况会隐藏较早的会话，并导致全局和每用户连接统计出现偏差。[#78217](https://github.com/StarRocks/starrocks/pull/78217)
- 在谓词下推期间，tablet 模式中缺失的列不再导致 BE 中止；该谓词只是不会被下推。[#79234](https://github.com/StarRocks/starrocks/pull/79234)
- 当 `OlapTableSink` 初始化失败时，部分初始化的 sink 不再执行完整的关闭流程，此前该流程可能会解引用从未创建的状态并导致 BE 中止。现在会直接返回原始的初始化错误。[#79370](https://github.com/StarRocks/starrocks/pull/79370)
- 现在会在不发生 32 位溢出的情况下验证短键索引页的几何结构，因此损坏的页脚会被拒绝，而不是发生环绕并导致堆越界写入。[#79048](https://github.com/StarRocks/starrocks/pull/79048)
- TLS 握手超时的 HTTPS 请求不再被视为已连接并在同一 socket 上重试。现在，停滞的请求会在约一个超时周期后失败，而不是在 `connect_timeout` 加两个接收超时之后失败。[#79369](https://github.com/StarRocks/starrocks/pull/79369)
- 对低基数列返回 `ARRAY` 或 `STRUCT` 的表达式不再被改写为对字典 id 进行操作，此前这会在片段准备阶段导致 BE 崩溃。[#78488](https://github.com/StarRocks/starrocks/pull/78488)
- 在存算一体集群上，FE 重启后 `starrocks_fe_max_tablet_compaction_score` 会被正确报告；活跃的 `get_tablets_info` 响应现在携带最大的 tablet Compaction 分数。[#78496](https://github.com/StarRocks/starrocks/pull/78496)
- FE 特性日志文件现在写入 `feature_log_dir` 下，而不是通用日志目录。[#77221](https://github.com/StarRocks/starrocks/pull/77221)
- 现在会读取末尾没有换行符的最后一行中的 `be.conf` 和 `fe.conf` 条目，而不是被静默丢弃。[#78065](https://github.com/StarRocks/starrocks/pull/78065)

### 改进 {/* #improvements-2 */}

- 为物化视图支持了 Fast Schema Evolution。[#67915](https://github.com/StarRocks/starrocks/pull/67915)
- 将分组集下推规则扩展到了 `AVG` 和 `COUNT`，以及此前已支持的 `MAX`、`MIN` 和 `SUM`，从而加快了超过三层的 `ROLLUP`、`CUBE` 和 `GROUPING SETS` 查询。[#77832](https://github.com/StarRocks/starrocks/pull/77832)
- 移除了 lake segment 元数据缓存前的进程级锁，改由分片 LRU 缓存自行加锁。[#78260](https://github.com/StarRocks/starrocks/pull/78260)
- Compaction 和复制功能在将 rowset 归档为 `compaction_inputs` 时，现在会丢弃从未被读取的 `delete_predicate`，从而在存算分离集群中从源头上回收了 tablet 元数据膨胀。[#76870](https://github.com/StarRocks/starrocks/pull/76870)
- 新增了服务端级别的落盘指标，可按本地和远端存储后端细分，汇总各个 all 可落盘算子的落盘活动。[#71827](https://github.com/StarRocks/starrocks/pull/71827)
- 新增了 leader-FE 的量规 `max_journal_replay_lag`，用于报告落后最多的 follower 或 observer 在已回放日志 id 上落后 leader 的程度。[#78382](https://github.com/StarRocks/starrocks/pull/78382)
- 现在可以通过 `jemalloc_conf` 配置项查看启动 BE 或 CN 时所使用的 jemalloc 运行时选项，并且其中可变的选项（例如 `dirty_decay_ms` 和 `muzzy_decay_ms`）可以在运行时修改，无需重启。[#75344](https://github.com/StarRocks/starrocks/pull/75344) [#78333](https://github.com/StarRocks/starrocks/pull/78333)
- 扩展了 jemalloc 可观测性：新增了 dirty 和 muzzy 页指标，将元数据总量细分为 extent 元数据和 rtree，在 `be.INFO` 中转储了 `stats.mapped` 和 `stats.retained`，并让 `/memz` 支持 jemalloc 自身的统计选项，从而可以在运行中的 BE 上访问每个 arena 的分段信息以及 extent 大小类别明细。[#78159](https://github.com/StarRocks/starrocks/pull/78159) [#78225](https://github.com/StarRocks/starrocks/pull/78225) [#78320](https://github.com/StarRocks/starrocks/pull/78320) [#79090](https://github.com/StarRocks/starrocks/pull/79090)
- 在 arm64 上，会同时构建一个 4K 页面的 jemalloc 变体以及 64K 版本，并在运行时进行选择，这样可以避免在常见的 4K 页面内核上使用 64K 页面粒度带来的内存开销。jemalloc 库现在位于通过 `LD_LIBRARY_PATH` 选择的专用目录中，而不再依赖运行时的符号链接操作。[#77886](https://github.com/StarRocks/starrocks/pull/77886) [#67667](https://github.com/StarRocks/starrocks/pull/67667)

### 问题修复 {/* #bug-fixes-2 */}

修复了以下问题：

- `SHOW PROFILELIST`、`ANALYZE PROFILE`、`get_query_profile()` 和 `/api/profile` 会向任何已认证用户返回所有缓存的 profile，包括其他用户的 SQL 文本和计划。新增的 FE 配置项 `authorization_enable_query_profile_access_check` 将缓存的 profile 限制为运行该查询的用户以及拥有 `SYSTEM OPERATE` 权限的用户。[#79375](https://github.com/StarRocks/starrocks/pull/79375)
- 在 Ranger 模式下，列权限检查对外部表上的视图和物化视图处理不当。[#56316](https://github.com/StarRocks/starrocks/pull/56316)
- 修复了安全漏洞（CVE）：将 Apache Ranger 升级到 2.9.0、Bouncy Castle 升级到 1.85、Apache HttpClient5 升级到 5.6.4、HttpCore 升级到 5.4.3、Netty 升级到 4.1.137.Final、ZooKeeper 升级到 3.8.7 和 3.9.6、broker 的 Tomcat 升级到 9.0.121、其 commons-lang3 升级到 3.20.0，并统一了各 all `io.grpc` 产物到 `grpc-bom`。测试范围的 jar 包不再随 java-extensions reader 的 lib 目录一同发布。[#79331](https://github.com/StarRocks/starrocks/pull/79331) [#79538](https://github.com/StarRocks/starrocks/pull/79538) [#77753](https://github.com/StarRocks/starrocks/pull/77753) [#78287](https://github.com/StarRocks/starrocks/pull/78287) [#79707](https://github.com/StarRocks/starrocks/pull/79707) [#79719](https://github.com/StarRocks/starrocks/pull/79719) [#77748](https://github.com/StarRocks/starrocks/pull/77748) [#77171](https://github.com/StarRocks/starrocks/pull/77171) [#77752](https://github.com/StarRocks/starrocks/pull/77752)
- 将 StarOS、starlet 和 starcache 升级到了 v4.0.8。[#79478](https://github.com/StarRocks/starrocks/pull/79478) [#77717](https://github.com/StarRocks/starrocks/pull/77717)
- 针对 `CREATE TABLE AS SELECT` 的授权检查、`INSERT` 规划、视图展开、权限检查、`inspect_mv_refresh_info` 以及 `FILES()` 模式推断，此前会在持有 FE 元数据锁的情况下进行外部 catalog 的 all 往返调用，导致较慢的 metastore 会使所有等待同一把锁的 DDL 全部停滞。这些调用现在会在锁之外进行。[#79319](https://github.com/StarRocks/starrocks/pull/79319) [#79226](https://github.com/StarRocks/starrocks/pull/79226) [#78772](https://github.com/StarRocks/starrocks/pull/78772)
- 当 `lock()` 执行到一半失败时，`PlannerMetaLocker` 会解锁它从未成功锁定过的元数据。[#74041](https://github.com/StarRocks/starrocks/pull/74041)
- `FULL OUTER JOIN ... USING (c1, c2, ...)` 返回了错误的值：第一个 `USING` 列是正确的，而之后的每一列都带有前一列的值。在同一查询中添加 `ORDER BY <ordinal>` 会因 `IndexOutOfBoundsException` 而失败。[#79298](https://github.com/StarRocks/starrocks/pull/79298)
- 当 `GROUPING SETS`、`ROLLUP` 或 `CUBE` 被改写为 union 时，`HAVING` 谓词会丢失，导致查询返回了本应被过滤掉的行。[#79415](https://github.com/StarRocks/starrocks/pull/79415)
- `GROUP BY ROLLUP(a, b, a)`，以及在同一集合内两次命名同一列的 `CUBE` 或 `GROUPING SETS`，会生成一个携带相同键两次的分组集。[#78261](https://github.com/StarRocks/starrocks/pull/78261)
- 在聚合键表之上移除聚合操作，会在到达存储层之前丢弃查询的 `LIMIT`，导致 BE 读取整张表。[#79414](https://github.com/StarRocks/starrocks/pull/79414)
- 将 `OR` join 拆分为 union 时，各分支的排列方式不一致，因为 union 的输出列和第一个分支按列 id 排序，而其他分支则遵循投影映射的迭代顺序。[#79473](https://github.com/StarRocks/starrocks/pull/79473)
- skew-join 改写会复制外连接中被保留的一侧，导致某个输入行可能被多次返回，并且结果在多次运行之间发生变化。该情况下现在会跳过加盐（salting）处理。[#79168](https://github.com/StarRocks/starrocks/pull/79168)
- 当某个 `OR` 的分支仅部分被 Bitmap 索引覆盖时，其下的谓词在应用了 Bitmap 范围之后会被清除，从而产生例如 `(a = 1 AND b = 2) OR (a = 2 AND b = 3)` 匹配 `(a = 1, b = 3)` 这样的误报。[#76275](https://github.com/StarRocks/starrocks/pull/76275)
- 仅被 `OR` 子树内某个谓词读取的列，在 GIN 倒排索引过滤之后会从读取集中被裁剪掉，导致剩余的谓词针对一个从未被读取的列进行求值。[#77659](https://github.com/StarRocks/starrocks/pull/77659)
- 一个不带谓词的 `COUNT(*)` 可能会根据从未覆盖可见版本的 tablet 行数被折叠，因为该保护机制只检查了某次采集周期是否已完成，而没有检查其 RPC 是否成功。[#77190](https://github.com/StarRocks/starrocks/pull/77190)
- 在窗口聚合之上的 `SELECT DISTINCT`，在窗口下方的去重下推之后，会在投影中遗留被丢弃的列。[#77218](https://github.com/StarRocks/starrocks/pull/77218)
- 当聚合窗口与排名相关窗口不在同一个排序组时，仍然会应用排名窗口的预聚合。[#77068](https://github.com/StarRocks/starrocks/pull/77068)
- 对始终非空的聚合（例如 `bitmap_union_count()`）求窗口函数时会丢失其声明的非空性，因此在其上使用 `DISTINCT` 或 `GROUP BY` 会因 `error nullablel column` 而失败。[#79009](https://github.com/StarRocks/starrocks/pull/79009)
- 从 `FOLLOWING` 偏移量开始的分析帧会丢弃当前行。[#77342](https://github.com/StarRocks/starrocks/pull/77342)
- 窗口的 `PARTITION BY` 或 `ORDER BY` 子句中的子查询无法规划，报错 `slot type shouldn't be invalid`。[#77087](https://github.com/StarRocks/starrocks/pull/77087)
- `Analytor::prepare()` 仅在最后才填充其函数列表，因此中途出现错误会导致析构函数读取超出空向量末尾的内容，进而导致 BE 崩溃。[#77758](https://github.com/StarRocks/starrocks/pull/77758)
- 合并阶段聚合会重新追加一个已被替换的常量参数，导致后面每个常量参数都向右移动一个位置。[#77069](https://github.com/StarRocks/starrocks/pull/77069)
- 对 decimal 数组执行 `count()` 会产生 `INVALID` 结果类型，并因 `slot type shouldn't be invalid` 而失败。[#77092](https://github.com/StarRocks/starrocks/pull/77092)
- 为多列 `count(DISTINCT)` 构建的 `if()` 丢失了其 decimal 类型，导致 BE 收到类型为 `DECIMAL(-1,-1)` 的表达式并中止。[#77346](https://github.com/StarRocks/starrocks/pull/77346)
- 公共计划融合跳过了 `_if` 组合子的回退检查，导致 `GROUP BY` 规则仅应用于表达式的部分子节点，使 `SELECT max(s) LIKE s FROM t` 因 `Invalid plan` 而失败。[#77099](https://github.com/StarRocks/starrocks/pull/77099)
- 当优化器在分析后将某个参数折叠为常量时，`corr`、`covar_pop` 和 `covar_samp` 会导致 BE 崩溃。[#77216](https://github.com/StarRocks/starrocks/pull/77216)
- `percentile_cont` 合并时按值而非按位置来跟踪耗尽情况，可能导致 BE 中止。[#77261](https://github.com/StarRocks/starrocks/pull/77261)
- 全局字典被用于聚合状态列，并且其子字段被裁剪，这两种情况都会在向下转换失败时导致 BE 中止。[#77096](https://github.com/StarRocks/starrocks/pull/77096) [#77901](https://github.com/StarRocks/starrocks/pull/77901)
- 在聚合表上对 JSON 子字段执行聚合会因原始的 `NullPointerException` 而失败，因为合成的子字段列没有聚合类型。[#77952](https://github.com/StarRocks/starrocks/pull/77952)
- 当 `CTEAnchor` 的子节点是值运算符时，它未被裁剪，这表现为 `MultiCastPlanFragment don't support return result`。[#64491](https://github.com/StarRocks/starrocks/pull/64491)
- 复制计划时每个 `LogicalLimit` 都会抛出 `ClassCastException`，因为复制器将 limit 视为集合运算符。[#77692](https://github.com/StarRocks/starrocks/pull/77692)
- 在 join 重排序期间会有条件地收集 UKFK 约束，因此 `enable_ukfk_join_reorder` 可能会因 `NullPointerException` 而失败。[#77197](https://github.com/StarRocks/starrocks/pull/77197)
- 针对 colocate 表的查询规划可能因 `Cannot invoke "PhysicalPropertySet.equals(Object)" because "enforcedProperty" is null` 而失败，因为在优化器运行期间重新评估了 colocate 组的稳定性。[#77091](https://github.com/StarRocks/starrocks/pull/77091)
- colocate `UNION`、`EXCEPT` 或 `INTERSECT` 可能挂起，因为一个源无法进行本地 shuffle 的分支仍留在 colocate 执行组中，而没有分组 exchange。[#77025](https://github.com/StarRocks/starrocks/pull/77025)
- 一个非正值的排名谓词被下推到了 TopN 中，导致 BE 中止。[#77445](https://github.com/StarRocks/starrocks/pull/77445)
- 并行流式去重实例共享的全局 limit 错误地截断了结果。[#77086](https://github.com/StarRocks/starrocks/pull/77086)
- `DeferProjectAfterTopNRule` 按列名而非列 id 匹配扫描的访问路径，因此重命名的列会丢失其子字段裁剪。[#77987](https://github.com/StarRocks/starrocks/pull/77987)
- 即使 BE 没有按访问路径裁剪 OLAP 扫描的复杂类型，该类型也被收窄了，导致下游算子基于一个 BE 从未实例化的类型来构建列。[#77894](https://github.com/StarRocks/starrocks/pull/77894)
- 通过谓词表达式复用从扫描中提取出来的无效子字段 slot 未被丢弃，导致 BE 中止。[#77456](https://github.com/StarRocks/starrocks/pull/77456)
- `PruneComplexTypeUtil` 一旦遇到一个它无法描述的表达式（例如对复杂列使用 `CASE WHEN`），就会为该语句中的每一列禁用复杂类型子字段裁剪。现在这种回退行为已限定在导致该问题的表达式范围内。[#79181](https://github.com/StarRocks/starrocks/pull/79181)
- 扫描中代价较高的表达式结果列未按槽位（slot）的可空性进行归一化，导致 BE 崩溃。[#77242](https://github.com/StarRocks/starrocks/pull/77242)
- 查询缓存可能会提供一个在 `SortNode` 生成的 `TOPN_FILTER` 之下构建的条目，并且其摘要未覆盖扫描 schema、ASOF join 的时间条件、join 谓词的公共子表达式或 ANN 搜索规范，因此不相关的查询可能发生冲突。[#77404](https://github.com/StarRocks/starrocks/pull/77404) [#77559](https://github.com/StarRocks/starrocks/pull/77559) [#77563](https://github.com/StarRocks/starrocks/pull/77563) [#77565](https://github.com/StarRocks/starrocks/pull/77565) [#77586](https://github.com/StarRocks/starrocks/pull/77586)
- 当查询缓存为分区哈希 join 复用某个 lane 时会导致 BE 崩溃，而当某个 lane 的 join 构建端为空时会导致挂起。[#77564](https://github.com/StarRocks/starrocks/pull/77564) [#77571](https://github.com/StarRocks/starrocks/pull/77571)
- 当基于视图的物化视图的部分重写将扫描替换回其内联计划时，视图扫描的投影被丢弃了。[#77613](https://github.com/StarRocks/starrocks/pull/77613)
- 对 Paimon 基表执行物化视图刷新时会执行全量扫描，因为分区谓词未被下推。[#61813](https://github.com/StarRocks/starrocks/pull/61813)
- 当物化视图具有 `partition_retention_condition` 时，`REFRESH MATERIALIZED VIEW ... FORCE` 会悄无声息地什么也不刷新。[#77671](https://github.com/StarRocks/starrocks/pull/77671)
- 列的最小/最大统计信息缓存不会因分区或 schema DDL 而失效，因此陈旧的条目可能会被无限期地提供使用。[#77441](https://github.com/StarRocks/starrocks/pull/77441)
- 当 catalog、数据库和表名使得编码后的 `table_uuid` 主键超过 BE 限制时，外部表的后台自动 ANALYZE 可能会因 `primary key size exceed the limit` 而失败。现在该 `table_uuid` 已被哈希处理。[#75735](https://github.com/StarRocks/starrocks/pull/75735)
- `CancelableAnalyzeTask.cancel()` 可能被多个调用者同时获胜，因为它在读写其状态时没有使用原子的比较并设置操作。[#78593](https://github.com/StarRocks/starrocks/pull/78593)
- 当 metastore 或 AWS Glue 拒绝读取列统计信息的权限时，Hive 系列 catalog 会直接失败；现在它们会降级为空统计信息。Glue 列统计信息请求现在也携带 `catalogId`，因此跨账户部署会从配置的 catalog 中读取统计信息。[#78455](https://github.com/StarRocks/starrocks/pull/78455) [#78461](https://github.com/StarRocks/starrocks/pull/78461)
- Elasticsearch 外部表和 Elasticsearch catalog 会以 `Unsupported/Unknown ES Cluster version` 拒绝运行 8 或 9 版本的集群，并且并发查询可能会相互覆盖彼此的请求 URL 参数，这会表现为不相关的解析错误，例如 `Column 'id' cannot be resolved`。[#78267](https://github.com/StarRocks/starrocks/pull/78267) [#79391](https://github.com/StarRocks/starrocks/pull/79391)
- Paimon 表 `DECIMAL` 列上的谓词使用 StarRocks 类型系列的默认精度和标度进行转换，而不是使用该列对应的 Paimon `DecimalType`，因此该字面量无法表示对应的值。[#78760](https://github.com/StarRocks/starrocks/pull/78760)
- 当 Iceberg 视图元数据未记录 `default-catalog`，以及当视图正文引用了 CTE 时，connector 视图内部的表引用会被错误地限定。[#77887](https://github.com/StarRocks/starrocks/pull/77887)
- 存储中缺失元数据文件的 Iceberg 表无法被删除，即使使用 `DROP TABLE IF EXISTS ... FORCE` 也不行。[#77786](https://github.com/StarRocks/starrocks/pull/77786)
- 当过滤条件与分区边界不对齐时，在 Iceberg 表上执行 `ALTER TABLE ... EXECUTE rewrite_data_files() WHERE <filter>` 会悄无声息地丢弃行。[#77797](https://github.com/StarRocks/starrocks/pull/77797)
- 当端点被配置为完整 URL 时，Azure Blob 凭据查找会失败，因为 Hadoop 配置键中嵌入了协议方案（scheme）。现在端点会被归一化为文件系统权威（authority）。[#78241](https://github.com/StarRocks/starrocks/pull/78241)
- 当池化的 Poco 会话被复用时，为对象存储请求计算的发送和接收超时会被丢弃，导致只有连接超时生效。[#78361](https://github.com/StarRocks/starrocks/pull/78361)
- 通过 connector 扫描查询存储为 `FIXED_LEN_BYTE_ARRAY` 的 Parquet `DECIMAL` 列时，可能会返回损坏的值并静默丢弃行，且在同一查询的多次运行之间表现不确定。[#78685](https://github.com/StarRocks/starrocks/pull/78685)
- 损坏的 `DELTA_BINARY_PACKED` 页头是被抛出而非返回的，而由于 `Status` 不是异常类型，因此没有被捕获。[#77446](https://github.com/StarRocks/starrocks/pull/77446)
- Parquet 解码器的临时缓冲区被设计为栈上的变长数组，较大的数据页可能导致其溢出。[#77616](https://github.com/StarRocks/starrocks/pull/77616)
- 带有数组索引（如 `'[0].value.url'`）的 JSON 路径会针对每一行数组长度小于索引的情况抛出 C++ 异常，这会使大规模扫描在栈展开（stack unwinder）中变成锁车队（lock convoy）。现在该索引已做边界检查。[#78569](https://github.com/StarRocks/starrocks/pull/78569)
- 当各 segment 之间的 flat-JSON 模式不一致时，`JsonColumn::append` 会越界读取并静默丢失行。[#77090](https://github.com/StarRocks/starrocks/pull/77090)
- 当集合操作反序列化其键时，JSON 键列未被重建，这导致了 BE 异常退出。[#77215](https://github.com/StarRocks/starrocks/pull/77215)
- 存算分离模式下的 Flat JSON 垂直 Compaction 占用了超出必要的内存，因为 merger 保留了上一次的结果列，而根元数据未计入其子项。[#77682](https://github.com/StarRocks/starrocks/pull/77682)
- 嵌套的 `array_map` 和 `array_sort` lambda 在使用 `Input dependency cols check failed` 或 `Expr evaluate meet error: slot_id N not found` 时无法规划或求值，因为内层 lambda 提升的公共子表达式逃逸出了定义它们的作用域。[#78645](https://github.com/StarRocks/starrocks/pull/78645) [#78769](https://github.com/StarRocks/starrocks/pull/78769) [#78915](https://github.com/StarRocks/starrocks/pull/78915)
- `array_sort` 的 lambda 比较器可能使排序越界，并且其比较器校验在多个 driver 之间共用一个错误 `Status`，可能导致其被重复释放（double-free）。[#77687](https://github.com/StarRocks/starrocks/pull/77687) [#78314](https://github.com/StarRocks/starrocks/pull/78314)
- `unnest` 和 `multi_unnest` 将数组偏移量按有符号 32 位整数读取，因此当偏移量达到 `2^31` 或更大时会变为负数，导致 BE 崩溃。[#78480](https://github.com/StarRocks/starrocks/pull/78480) [#78479](https://github.com/StarRocks/starrocks/pull/78479)
- 当输入以被截断的 UTF-8 首字节结尾时，`substr`、`left`、`lpad`、`rpad` 和 `translate` 会返回相邻行的字节，而 `locate` 会搜索超出值末尾的位置。[#78722](https://github.com/StarRocks/starrocks/pull/78722)
- `strpos` 在对 `INT32_MIN` 实例参数进行索引时发生越界。[#77260](https://github.com/StarRocks/starrocks/pull/77260)
- 当两个参数落在同一月份或年份、且第二个参数更早时，`timestampdiff(MONTH, ...)`、`timestampdiff(YEAR, ...)`、`months_diff` 和 `years_diff` 返回了 `-1` 而不是 `0`。[#79037](https://github.com/StarRocks/starrocks/pull/79037)
- `DateValue::weekday()` 对超出范围的儒略值返回了负索引，导致 `trunc_to_week()` 在其查找表起始位置之前进行了读取。[#77310](https://github.com/StarRocks/starrocks/pull/77310)
- Teradata 和 Joda 日期时间解析器读取超出了输入字符串的末尾，导致 BE 异常退出。[#77098](https://github.com/StarRocks/starrocks/pull/77098)
- `generate_series` 在遇到无法表示的步长（如 `generate_series(0, -2147483648, -1)`）时崩溃。[#77103](https://github.com/StarRocks/starrocks/pull/77103)
- 现在会拒绝会导致 BE 崩溃的 `tokenize` 和 `ngram_search` 常量参数。[#77102](https://github.com/StarRocks/starrocks/pull/77102)
- 对于带有多个键的 `dictionary_get` 调用，`EXPLAIN` 打印的字典键数量有误，因为键数量是根据子项数量推断的。[#78706](https://github.com/StarRocks/starrocks/pull/78706)
- 对 `ARRAY`、`MAP` 或 `STRUCT` 列进行降序排序时，NULL 值的位置不一致，因为运行排序（run-sort）和运行合并（run-merge）阶段采用了相反的 NULL 约定。[#77679](https://github.com/StarRocks/starrocks/pull/77679)
- `EXCEPT` 和 `INTERSECT` 根据 chunk 中最宽的行来确定序列化缓冲区大小，因此一行“肥大”的数据可能向内存池申请数百 GB 的内存。现在在这种情况下会逐行序列化键。[#77821](https://github.com/StarRocks/starrocks/pull/77821)
- 嵌套循环 join 在空 chunk 上对连接条件（conjunct）进行了求值，并且当已连接的 chunk 没有匹配行时，其支持 NULL 的反连接（anti join）会丢失探测行，导致 `NOT IN` 查询在多 BE 集群上静默丢失行。[#77344](https://github.com/StarRocks/starrocks/pull/77344) [#77970](https://github.com/StarRocks/starrocks/pull/77970)
- 当某个 segment 需要将字符串列强制编码为全局字典 ID 时，BE 在 `_switch_context` 中读取超出了输出表结构的末尾。[#77660](https://github.com/StarRocks/starrocks/pull/77660)
- 在已有数据的表上，`ALTER TABLE` 若在一条语句中同时添加普通列和生成列，会导致 BE 崩溃。[#77436](https://github.com/StarRocks/starrocks/pull/77436)
- 在既未给出聚合函数也未给出 `KEY` 关键字的情况下，对聚合表执行 `ALTER TABLE ... ADD COLUMN` 会静默创建一个键列，从而改变该表聚合所依据的粒度。此类语句现已因存在歧义而被拒绝。[#78359](https://github.com/StarRocks/starrocks/pull/78359)
- 参数列表为空的 `PARTITION BY RANGE(<partition-function>())` 会抛出原始的 `IndexOutOfBoundsException`，而不是解析错误。[#75080](https://github.com/StarRocks/starrocks/pull/75080)
- `USING GIN("IMP_LIB" = "builtin")` 被 `CREATE TABLE` 接受后，随后破坏了每一个带有 `Can not get inverted imp type` 的 `INSERT`，原因是属性键在到达 BE 时仍保留了原始大小写。[#77818](https://github.com/StarRocks/starrocks/pull/77818)
- 一处未经检查的 `StatusOr` 解包操作将一个可恢复的错误变成了逃逸进入 Pipeline Engine 的异常；一个子表达式错误本应被传播却导致 BE 异常退出；以及一个逃逸出 Thrift processor 的异常也导致了 BE 异常退出。[#77052](https://github.com/StarRocks/starrocks/pull/77052) [#77442](https://github.com/StarRocks/starrocks/pull/77442) [#78805](https://github.com/StarRocks/starrocks/pull/78805)
- `GroupedExecutionSinkOperator::push_chunk` 吞没了本地交换器（exchanger）返回的状态，导致中间结果落盘失败及 exchanger 关闭等状态未被上报。[#77737](https://github.com/StarRocks/starrocks/pull/77737)
- `SystemMetrics::update()` 在多个线程之间共享其 `getline()` 缓冲区，可能导致其被重复释放（double-free）。[#71040](https://github.com/StarRocks/starrocks/pull/71040)
- BE 和 CN 可能在 jemalloc 内部以互不相关的堆栈崩溃，原因是 `malloc_usable_size` 执行了完整的线程特定数据（thread-specific-data）获取；堆分析（heap profile）开关还写入了 `prof.thread_active_init`，而 `has_enable_heap_profile()` 将布尔型 `prof.active` 节点读取为 `int`，导致 profiling 被报告为已禁用，且之后的 profile 数据遭到损坏。[#77625](https://github.com/StarRocks/starrocks/pull/77625) [#78384](https://github.com/StarRocks/starrocks/pull/78384) [#78820](https://github.com/StarRocks/starrocks/pull/78820)
- 对脚本的外部对象执行 `System.print()` 时打印的是 `instance of <Class>` 而不是对象的文本内容，原因是 `toString` 绑定被注册为方法而非 getter。[#78877](https://github.com/StarRocks/starrocks/pull/78877)
- 以 `ALTER SYSTEM DROP FOLLOWER` 或 `DROP OBSERVER` 方式退出的 FE 从未真正退出，而是变成了一个永久参与选举的僵尸进程。[#78215](https://github.com/StarRocks/starrocks/pull/78215)
- `TabletInvertedIndex.markTabletsForceDelete()` 在持有索引写锁的同时解析 tablet backend id，这可能导致 FE 与副本删除操作之间发生死锁。[#78102](https://github.com/StarRocks/starrocks/pull/78102)
- 当某磁盘报告没有存储介质时，tablet 调度器会抛出 `NullPointerException`。[#76966](https://github.com/StarRocks/starrocks/pull/76966)
- 删除自增列映射时会等待已失效的 BE 和 CN，因此每当有一个已注册节点宕机时，该操作都会阻塞至满 60 秒超时。[#78561](https://github.com/StarRocks/starrocks/pull/78561)
- 当 optimizer 没有查询 ID 时（这种情况发生在物化视图计划上下文是在其自身线程池中构建时），`PrepareCollectMetaTask` 会抛出 `NullPointerException`。[#77051](https://github.com/StarRocks/starrocks/pull/77051)
- 在某个事务的前驱事务仍然存在时将其从依赖图中移除，会导致依赖图损坏，使同一表上的后续事务可能丢失其依赖边。[#78077](https://github.com/StarRocks/starrocks/pull/78077)
- 有三处 FE 代码路径向 BE 发送了未解析的原始计算节点主机名而非已解析的地址，这导致计算节点需要自行解析对端主机名，在容器化部署环境中可能使 DNS 服务器被打满。[#78390](https://github.com/StarRocks/starrocks/pull/78390)
- `getLoads` RPC 会在一条消息中返回所有导入记录，因此繁忙集群会用 `FE RPC failure ... MaxMessageSize reached` 填满 leader 日志，而 `loads_history` 归档在回滚时会永久性丢失行。该 RPC 现已按作业 ID 分页。[#78898](https://github.com/StarRocks/starrocks/pull/78898)
- 在读取 `task_runs` 期间，若某个任务运行在待处理队列、运行中映射表、内存中历史记录与已归档历史记录之间发生迁移，可能会被重复上报。[#79438](https://github.com/StarRocks/starrocks/pull/79438)
- `SHOW ALTER TABLE ROLLUP` 和 `SHOW ALTER MATERIALIZED VIEW` 接受 `WHERE`、`ORDER BY` 和 `LIMIT` 参数但随后忽略了它们；只有 `SHOW ALTER TABLE COLUMN` 应用了它们。`FinishedTime` 在 `SHOW ALTER TABLE ROLLUP` 谓词中也是被接受的。[#79281](https://github.com/StarRocks/starrocks/pull/79281) [#79498](https://github.com/StarRocks/starrocks/pull/79498)
- 客户端断开连接是在 XNIO I/O 线程上内联处理的，而不是在工作线程上处理，因此终止正在运行的查询会阻塞事件循环。[#77590](https://github.com/StarRocks/starrocks/pull/77590)
- 加载 SQL 黑名单时，每条规则都要重建并排序其不可变快照一次，这相对于规则数量是平方级的开销，且在每次 FE 启动和 checkpoint 时都会执行。[#78752](https://github.com/StarRocks/starrocks/pull/78752)
- 在消费者线程被中断后，`AsyncTaskQueue` 在 `getOutputs()` 和 `tryGetOutputs()` 之间忙等待，因为该中断被吞掉而没有清除 `hasMoreOutput`。[#79297](https://github.com/StarRocks/starrocks/pull/79297)
- `TableKeeper` 声明了一个在 JRE 上不存在的 `jdk.jshell` 异常类型，因此对该类的反射操作失败并抛出 `NoClassDefFoundError`。[#79520](https://github.com/StarRocks/starrocks/pull/79520)
- 通过多表事务 Stream Load 接口向表达式分区表导入数据时，只要 BE 需要创建分区，就会在提交时失败，并报 `automatic create partition failed. error: txn ... not exist`。[#78790](https://github.com/StarRocks/starrocks/pull/78790)
- 一次已完成的合并提交（merge-commit）导入可能在 `information_schema.loads` 中报告的合并窗口进度小于完整值。[#78723](https://github.com/StarRocks/starrocks/pull/78723)
- 包含非 UTF-8 字节的 `VARCHAR` 列会导致 protobuf 在每次 tablet writer 打开 RPC 时，针对字典中的每个词都记录一次 `invalid UTF-8 data` 警告。[#78657](https://github.com/StarRocks/starrocks/pull/78657)
- 中间查询统计信息中缺少 Data Cache 读取计数器，导致审计日志字段 `CacheHitRatio` 以及存算分离模式下的 FE 缓存命中率指标被低估。[#77696](https://github.com/StarRocks/starrocks/pull/77696)
- 在合并 txn 日志模式下，如果协调者自身提前收到流结束信号，而此时导入被取消，它可能会无限期地等待 txn 日志收集器；此外，文件打包跳过写入的 Compaction txn 日志也未被缓存。[#79389](https://github.com/StarRocks/starrocks/pull/79389) [#77578](https://github.com/StarRocks/starrocks/pull/77578)
- 当主键索引 SST Compaction 或 delvec 页校验和遇到损坏时，每次重试都会重新读取已损坏的本地缓存副本，导致操作以相同方式持续失败，直到该条目碰巧被淘汰为止。现在会直接丢弃损坏的条目并重试读取。[#77481](https://github.com/StarRocks/starrocks/pull/77481) [#78086](https://github.com/StarRocks/starrocks/pull/78086)
- 部分列更新的重写操作退化为拷贝时，会丢失源数据的加密元数据，导致生成的 segment 无法被任何读取方打开，也无法被 Compaction 重写。[#79053](https://github.com/StarRocks/starrocks/pull/79053)
- 在 `shutdown_staros_worker()` 已释放全局 worker 之后，如果一个正在执行的导入恰好访问到基于 StarOS 的文件系统，CN 可能会在优雅停机期间因 SIGSEGV 而崩溃。[#79058](https://github.com/StarRocks/starrocks/pull/79058)
- `AsyncFlushOutputStream::close()` 在仍持有该流自身互斥锁的情况下完成了其 promise，导致 I/O 线程在等待方已销毁该流之后，还会在已释放的内存上唤醒 futex。[#79182](https://github.com/StarRocks/starrocks/pull/79182)
- 共享同一个 shard group 的快照保护分区和快照之后的物理分区，其快照所用的 shard 可能会被 StarMgr 元数据同步删除，这使得快照恢复变得不安全，并可能表现为缺失的 tablet 错误。回收站中已删除的 shard group 在元数据同步期间也会被忽略。[#78800](https://github.com/StarRocks/starrocks/pull/78800) [#76604](https://github.com/StarRocks/starrocks/pull/76604)
- 打包的 tablet 元数据读取方会探测一个在打包分区中并不存在的、按单个 tablet 划分的对象，并因此先承受一次可避免的 HTTP 404，这是因为生产者和读取方对分区标记使用了不同的键。现已新增一个 BE 计数器，用于统计 `NotFound` lake tablet 元数据读取次数。[#78466](https://github.com/StarRocks/starrocks/pull/78466) [#78451](https://github.com/StarRocks/starrocks/pull/78451)
- 集群中 Compaction 分数最高的某个存算分离分区，可能在每一轮调度中都被准入却始终无法启动，原因是候选对象没有按最大 tablet 分数排序。此外，`compact_threads` 的运行时变更在限流器收缩时也会丢失令牌。[#77482](https://github.com/StarRocks/starrocks/pull/77482) [#78087](https://github.com/StarRocks/starrocks/pull/78087)
- FE 发生故障转移后，一个 lake alter 任务可能会卡住，因为回放一个挂起的在线重写任务时，没有恢复其表状态保留（table-state reservation）。[#78517](https://github.com/StarRocks/starrocks/pull/78517)
- 在延迟加载的索引增加了 segment 的内存占用之后，Rowset 元数据缓存条目仍保留其初始计入大小，导致缓存低估了其实际内存占用。[#77893](https://github.com/StarRocks/starrocks/pull/77893)
- 主键 Compaction 是根据压缩后的磁盘大小以及尚未加载的 rowset 元数据来估算其读取 chunk 大小的。[#78192](https://github.com/StarRocks/starrocks/pull/78192)
- `Tablet::get_average_row_size()` 在未持有 `_meta_lock` 的情况下遍历 `_rs_version_map`，这违反了该 map 声明时所约定的契约。[#79250](https://github.com/StarRocks/starrocks/pull/79250)
- 当读取 schema 包含复杂类型列并为谓词求值而被重新排序时，`CACHE SELECT` 可能导致 CN 崩溃。[#77245](https://github.com/StarRocks/starrocks/pull/77245)
- 自 v3.5.0 以来，BE 的 `/metrics` 输出中一直缺失 `pipe_driver_queue_len` 指标。[#77890](https://github.com/StarRocks/starrocks/pull/77890)
- Profile 字典中携带了一个拼写错误的 `ZoneMapIndexFiter` 键，该键从未与 BE 实际发出的内容匹配；此外，scan 的 `SampleTime` 计数器报告的是块数量而非耗时。[#78728](https://github.com/StarRocks/starrocks/pull/78728) [#78732](https://github.com/StarRocks/starrocks/pull/78732)
- `BinaryColumnBase::replicate` 在计算总大小时发生 32 位整数溢出，导致 BE 崩溃。[#77545](https://github.com/StarRocks/starrocks/pull/77545)
- 关于 `JAVA_OPTS_FOR_JDK_11` 和 `JAVA_OPTS_FOR_JDK_9_AND_LATER` 的警告信息未能充分说明这些变量会直接覆盖 `JAVA_OPTS`，并且对它们的支持将被移除。[#78328](https://github.com/StarRocks/starrocks/pull/78328)
- `sys_log_level` 的运行时变更虽被写入配置，但从未实际生效，尽管该项被文档记载为可变项。[#79200](https://github.com/StarRocks/starrocks/pull/79200)
- `paimon-reader` 没有继承所管理的 `libthrift` 版本。[#78747](https://github.com/StarRocks/starrocks/pull/78747)

## 4.0.14 {/* #4014 */}

发布日期：2026 年 8 月 11 日

### 行为变更 {/* #behavior-changes-2 */}

- 现在，即使给出了目标列列表，针对 Iceberg 或 Hive 表的 `INSERT` 语句中的静态分区子句也会被校验。如果该子句中指定了某个并非该表分区列的列，将直接返回明确的错误，而不是被静默忽略。此前所有被接受的 `INSERT` 形式现在仍然会被接受。[#76659](https://github.com/StarRocks/starrocks/pull/76659)
- 当单个 chunk 展平后的结果超出可寻址字节上限时，`ARRAY` 和 `MAP` 构造函数现在会以 `CapacityLimitExceed` 错误失败，而不是静默返回已损坏的值——这些损坏的值原本可能被 `CREATE TABLE AS SELECT`、`INSERT` 或物化视图刷新持久化下来。对于受影响的查询，请减小 `chunk_size` 或拆分构造函数表达式。[#76419](https://github.com/StarRocks/starrocks/pull/76419)
- 除数不是常量的除法表达式（例如 `10 DIV c`）不再被视为单调的，这样可以避免不安全的 Zone Map 裁剪误删满足谓词条件的行。对此类表达式进行过滤的查询，可能会比早期版本返回更多的行；此前的结果是不正确的。像 `c DIV 10` 这样的单调形式仍然可以受益于该裁剪优化。[#76744](https://github.com/StarRocks/starrocks/pull/76744)
- 在带有 GIN 倒排索引的列上，`NOT MATCH` 不再返回值为 `NULL` 的行，这使其行为与 SQL 三值逻辑保持一致。依赖此前行为的查询返回的行数会减少。[#75578](https://github.com/StarRocks/starrocks/pull/75578)
- 在 `"compression" = "zstd"` 下，`ARRAY`、`MAP` 和 `STRUCT` 列的扁平化 JSON 子列，以及合成的 null 和 offset 子列，现在都会被压缩。此前它们是以原始页（raw page）形式写入的，这可能导致 ZSTD 表在磁盘上占用的空间比使用 LZ4 压缩的同一张表还要大。只有升级之后写入的 segment 会受到影响，因此现有表会随着其 segment 被重写而逐渐缩小体积。[#76949](https://github.com/StarRocks/starrocks/pull/76949)
- Iceberg 分区缓存现在通过新的 catalog 属性 `iceberg_partition_cache_memory_usage_ratio`（默认值 `0.1`）以内存量而非条目数来限定大小，其占用情况会在 `/api/memory_usage` 以及分钟级内存日志中报告。在内存压力下，缓存可能保存的条目数会比以前更少；提高该比例可恢复之前的占用水平。[#76165](https://github.com/StarRocks/starrocks/pull/76165)
- 现在 FE 的内存估算还会计入 map 和集合的内部开销——包括每个条目的节点以及底层表——而不再只计算被采样的键、值和元素。因此，像 Iceberg 元数据缓存这样的按权重限定的缓存会报告其真实的内存占用，并在相同的 `*_memory_usage_ratio` 条件下更早触发淘汰，这降低了 FE 的内存使用量，但可能会增加缓存未命中的情况。[#75971](https://github.com/StarRocks/starrocks/pull/75971)
- 当保活 GC 回收一个过期的外部 scan 上下文时（该上下文是由 Spark 或 Flink 连接器的读取方在未调用 `close_scanner` 的情况下终止所遗留的），现在会取消相应的 pipeline fragment。被缓冲的 scan 内存将在 `keep_alive_min` 加上一个 GC 周期内被释放，而不是一直被钉住直到 `query_timeout`。[#76535](https://github.com/StarRocks/starrocks/pull/76535)
- 转发给 Leader FE 的语句的审计日志，现在会记录由 Leader 解析出的关系，因此 `QueriedRelations` 中保存的是完全限定的表名（排除 CTE 引用），与 Leader 所记录的内容一致。只有当语句是在本地执行的，或者 Leader 没有返回该列表时（例如在滚动升级期间），Follower 才会回退为使用本地采集方式。[#76387](https://github.com/StarRocks/starrocks/pull/76387)
- `SHOW ALTER TABLE OPTIMIZE` 的 `Operation` 列现在显示 optimize 操作的可读描述，而不是内部对象地址（如 `com.starrocks.sql.ast.OptimizeClause@b5dc069`）。[#75948](https://github.com/StarRocks/starrocks/pull/75948)

### 功能优化 {/* #improvements-3 */}

- 支持了 Paimon 表中的复杂类型（`ARRAY`、`MAP` 和 `STRUCT`）；此前查询此类列可能导致 BE 崩溃。[#66784](https://github.com/StarRocks/starrocks/pull/66784)
- 为 `information_schema.materialized_views` 和 `SHOW MATERIALIZED VIEWS` 添加了 `LAST_REFRESH_TIME` 列。它报告 `mv_rewrite_staleness_second` 检查所使用的数据新鲜度时间戳，这与已有的 `LAST_REFRESH_FINISHED_TIME`（刷新任务运行完成的时间）不同。[#71642](https://github.com/StarRocks/starrocks/pull/71642)
- 添加了可动态修改的 BE 配置项 `object_storage_client_cache_size`（默认值为 `8`），用于替代 S3 和 Azure Blob 客户端缓存的硬编码容量。[#75851](https://github.com/StarRocks/starrocks/pull/75851)
- 由 `INSERT ... SELECT` 触发的、基于文件系统的外部表的元数据刷新不再在持有 FE 内部元数据锁的情况下运行，因此缓慢的远端元数据访问不再阻塞同一路径上的其他无关操作。[#73391](https://github.com/StarRocks/starrocks/pull/73391)
- 多语句（多表）事务 Stream Load 现在会先分发各表的 all 通道，然后再统一等待，而不是逐表分发并等待，从而缩短了在同一 label 下写入多张表的 CDC 流水线的提交时间。[#76715](https://github.com/StarRocks/starrocks/pull/76715)
- 通过放宽或缩短每个阶段持有的表级锁，减少了 `INSERT OVERWRITE` 代码路径上的锁竞争。[#75828](https://github.com/StarRocks/starrocks/pull/75828)
- 大列容量限制的错误信息不再包含内部诊断信息（如 driver 地址和 operator 链），并修正了共享状态字符串中的 `Capaticy` 拼写错误。[#76303](https://github.com/StarRocks/starrocks/pull/76303)
- 存算分离模式下的主键表 publish 现在会应用 `op_write.seg_delvecs` 中携带的按 segment 的 delete vector，因此运行该版本的 BE 能够正确消费此类元数据，而不会导致重复的主键行仍然存活。[#76474](https://github.com/StarRocks/starrocks/pull/76474)
- 修复了安全漏洞（CVE）：将 Thrift 升级到 0.24.0，将 Netty 升级到 4.1.136.Final，将 PostgreSQL JDBC 驱动升级到 42.7.12，并移除了随其已修复版本一同引入的存在漏洞的传递依赖，具体包括 `bcprov-jdk15on`、已停止维护的 OkHttp 2.x 系列、`avro-ipc`（捆绑了 jQuery 1.4.2）以及 Jetty client 和 security jar 包。[#76922](https://github.com/StarRocks/starrocks/pull/76922) [#76555](https://github.com/StarRocks/starrocks/pull/76555) [#76783](https://github.com/StarRocks/starrocks/pull/76783) [#76097](https://github.com/StarRocks/starrocks/pull/76097) [#76270](https://github.com/StarRocks/starrocks/pull/76270)

### 问题修复 {/* #bug-fixes-3 */}

修复了以下问题：

- 查询缓存可能存储一个不完整的按 tablet 的结果，并将其提供给后续查询，从而返回错误结果。[#77066](https://github.com/StarRocks/starrocks/pull/77066) [#77404](https://github.com/StarRocks/starrocks/pull/77404)
- 在启用 `enable_bucket_aware_execution_on_lake` 且 `GROUP BY` 列表是分桶列的超集时，对按 `bucket()` 分区的 Iceberg 表执行 `COUNT(DISTINCT)` 会返回偏多的计数。[#76601](https://github.com/StarRocks/starrocks/pull/76601)
- 当同一列的两个子字段 key 仅大小写不同时（例如 `get_json_string(c, 'Campaign')` 和 `get_json_string(c, 'campaign')`），JSON 子字段下推会返回错误结果，这是因为生成的列名是按大小写不敏感的方式解析的。此类冲突现已被排除在下推范围之外。[#76594](https://github.com/StarRocks/starrocks/pull/76594) [#76593](https://github.com/StarRocks/starrocks/pull/76593)
- 对整数输入执行 `array_difference` 时，会在扩展为 `BIGINT` 结果类型之前，先以 32 位输入类型计算每个相邻差值，因此超出 `INT` 范围的差值会发生溢出并返回错误结果。[#76569](https://github.com/StarRocks/starrocks/pull/76569)
- 将整个 `STRUCT` 列与 `ROLLUP`、`CUBE` 或 `GROUPING SETS` 一起聚合时，会在计划阶段因 `StructType SlotRef must have an non-empty usedStructFiledPos` 而失败。[#76804](https://github.com/StarRocks/starrocks/pull/76804)
- 在优化器中重建逻辑窗口 operator 时丢失了 `inputIsBinary` 标志，导致排名窗口预聚合所选择的二元输入合并行为失效。[#77058](https://github.com/StarRocks/starrocks/pull/77058)
- 查询可能因 `Expr evaluate meet error: slot_id N not found` 而失败，这是因为 PARTITION TOP-N 节点的 partition-by 列被重写为一个字典槽，而该字典槽在该节点之下已经被解码。[#75956](https://github.com/StarRocks/starrocks/pull/75956)
- 当诸如 `col > X AND col < X` 这样的矛盾 range 谓词被折叠为空值集，且同一列同时被一个列对列的 join 谓词引用时，包括 `EXPLAIN` 在内的查询计划会因 `IllegalStateException` 而中止。[#75011](https://github.com/StarRocks/starrocks/pull/75011)
- 当对带有非空常量 `ELSE` 子句的多分支 `CASE` 的聚合被考虑下推到 join 之下时，计划会中止。[#75037](https://github.com/StarRocks/starrocks/pull/75037)
- 查询定义构成环的视图（`ALTER VIEW` 可能产生此情况）会因 `StackOverflowError` 导致的不明确的 `Unknown error` 而失败。现已能够检测并报告循环定义。[#75033](https://github.com/StarRocks/starrocks/pull/75033)
- `GROUP BY ROLLUP`、`CUBE` 和 `GROUPING SETS` 的分组 key 列在分析阶段被报告为非空（non-nullable），导致 Arrow Flight SQL 客户端得到不正确的结果 schema。[#76149](https://github.com/StarRocks/starrocks/pull/76149)
- 当第一个参数是无类型的 `NULL` 字面量时，`array_contains` 和 `array_position` 会因 `class com.starrocks.type.NullType cannot be cast to class com.starrocks.type.ArrayType` 而失败。[#76970](https://github.com/StarRocks/starrocks/pull/76970)
- 对于包含超过 16 个析取条件的 `OR` 谓词，某列合并后的空值比例总是被估计为 `1`，而不是各操作数空值比例的平均值，这扭曲了基数估算。[#75864](https://github.com/StarRocks/starrocks/pull/75864)
- 当全局 `sql_mode` 包含 `ERROR_IF_OVERFLOW` 时，加载值为 all `NULL` 的列的列统计信息会失败，这是因为存储的空 min/max 字符串无法转换为该列类型。[#76684](https://github.com/StarRocks/starrocks/pull/76684)
- FE 的 scan-range 堆安全检查按每个物理分区运行一次，而不是按每个 scan 节点运行一次，这导致在具有数万个物理分区的表上，每次计划尝试都会消耗数分钟的 FE CPU 时间。[#76978](https://github.com/StarRocks/starrocks/pull/76978)
- 对通配符 `CHAR` 列（例如 `CAST(json_col->'$.x' AS char)`）上的谓词会抛出 `std::length_error`，因为该列声明的长度 `-1` 被用于零填充。[#77444](https://github.com/StarRocks/starrocks/pull/77444)
- 当 scan 谓词通过 `array_map` lambda 被上拉时，BE 会崩溃，这是因为重写操作深入了 lambda 主体内部。[#76380](https://github.com/StarRocks/starrocks/pull/76380)
- 当另一个消费者保持输入数组完全物化时，`UNNEST` 的 `STRUCT` 输出可能被裁剪得比 BE 为该输入数组物化的元素类型更窄。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- 分析 `__iceberg_transform_truncate` 或 `__iceberg_transform_bucket` 会就地修改共享的内置函数对象，将第一个被分析查询的精度和小数位数烙印到其通配符 decimal 签名上。[#76777](https://github.com/StarRocks/starrocks/pull/76777)
- 对同步物化视图或 rollup 的同一基础列上包含两个聚合（例如 `min(c)` 和 `max(c)`）的查询进行改写时，会在成本估算阶段因 `missing statistic of col: ... mv_min_c` 而失败。[#75528](https://github.com/StarRocks/starrocks/pull/75528)
- 在其 Iceberg 基表上执行 `rollback_to_snapshot` 后，物化视图可能返回过期结果，这是因为负的过期时长被误判为在 `mv_rewrite_staleness_second` 预算范围内。[#75924](https://github.com/StarRocks/starrocks/pull/75924)
- 设置 `mv_rewrite_staleness_second` 且 `query_rewrite_consistency = checked` 时，对一个最近提交的分区进行链式局部刷新，会不断更新整个物化视图的新鲜度，而另一个分区的延迟则远远超出容忍范围。现在过期时长的基准时间为该视图最后一次被确认为新鲜的时间。[#76758](https://github.com/StarRocks/starrocks/pull/76758)
- 定义在未分区的 Delta Lake 或 Kudu 表之上的物化视图，即使刷新成功，也从未被用于查询改写。[#76359](https://github.com/StarRocks/starrocks/pull/76359)
- FE 的 Iceberg manifest 数据文件缓存可能提供一个缺少某个有效数据文件的缓存文件集，同时仍能通过读取端的完整性检查，导致 scan 计划阶段默默丢弃该文件，查询返回了不完整的结果。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- 在删除某个分区字段之后，对 Iceberg V1 表的查询会失败，这是因为被删除的 V1 分区字段仍保留在 spec 中（带有 void transform），并保留了其源列的名称。[#75149](https://github.com/StarRocks/starrocks/pull/75149)
- 配置了 OAuth2 客户端凭据的 Iceberg REST catalog，一旦其后台 token 刷新耗尽重试次数，在重新创建该 catalog 之前，每次请求都会失败。现在该 catalog 会重建其会话并重试一次请求，且每 60 秒最多重建一次；使用 `jwt` 安全机制或静态 token 的 catalog 不受影响。[#76457](https://github.com/StarRocks/starrocks/pull/76457)
- 在执行线程仍在消费 Iceberg 增量 scan-range 迭代器时将其关闭（这种情况发生在查询取消时）是不安全的。[#75953](https://github.com/StarRocks/starrocks/pull/75953)
- Iceberg REST catalog 下发的 GCS 凭证被忽略，FE 元数据读取因 `403 Forbidden` 失败，原因是 gcs-connector 3.x 的配置项键名已被重命名。[#75979](https://github.com/StarRocks/starrocks/pull/75979)
- 查询 Hive catalog 中的表时间歇性失败，先报 `out of sequence response`，随后报 `Unknown table`，原因是 `getTable()` 降级逻辑在读超时后复用了同一个 Thrift 连接而未重新连接。[#76456](https://github.com/StarRocks/starrocks/pull/76456)
- 无法转换的 Paimon 谓词（例如对 `CASE` 表达式的比较）会丢弃整个合取式，而不是保留其中可转换的合取子项。[#66038](https://github.com/StarRocks/starrocks/pull/66038)
- `BOOLEAN` 列在 Parquet 文件中被排除在页级谓词下推之外，原因是 Parquet 列索引的最小值/最大值解码器缺少 `BOOLEAN` 分支。[#74752](https://github.com/StarRocks/starrocks/pull/74752)
- 以 `enable_spill = true` 运行的流式预聚合可能发生内存溢出，原因是 sink 降级到受限内存模式时锁定的内存预算只计算了一次，可能被冻结在 `0`。[#76702](https://github.com/StarRocks/starrocks/pull/76702)
- 数据导入路径和列模式部分列更新路径可能构建出一个 `ARRAY` 或字符串列超出可寻址大小的 chunk，导致偏移量不再与其所属的缓冲区相匹配。现在这两条路径都会限定并检查 chunk 容量。[#77163](https://github.com/StarRocks/starrocks/pull/77163)
- Parquet 文件中缺失的列按整个 Arrow 批次大小而非受限的 chunk 大小进行了 null 填充，导致跨多个 chunk 处理的批次在同一个 chunk 内产生长度不一致的列，从而崩溃。[#75981](https://github.com/StarRocks/starrocks/pull/75981)
- 处于 `DECOMMISSION` 状态的副本可能被选为某次导入的主副本。由于该副本在导入仍在进行时最可能被移除，整个导入随后会因 `Fail to get tablet ...` 而失败，而不是由写入 quorum 吸收单副本故障。现在除非没有其他健康候选者，否则会跳过此类副本。[#77035](https://github.com/StarRocks/starrocks/pull/77035)
- BE 在导入落盘时崩溃，原因是 `LoadChunkSpiller` 用一个未同步的 null 检查作为初始化标志，使得正在竞争的 memtable-flush 线程使用了一个 serde 尚未就绪的 spiller。[#76098](https://github.com/StarRocks/starrocks/pull/76098)
- 跨越缓冲区扩容边界的多字符 CSV 分隔符会在 CSV 读取器中导致堆使用后释放（use-after-free），可通过 `FILES()` 表函数、Broker Load 以及 Hive 文本连接器触发。[#76718](https://github.com/StarRocks/starrocks/pull/76718)
- 导入格式错误的 JSON 会导致 BE 发生堆缓冲区溢出崩溃，原因是数据质量错误消息是根据一个无边界的原始 JSON 指针构建的。[#76752](https://github.com/StarRocks/starrocks/pull/76752)
- 在通过 `jaeger_endpoint` 启用跟踪时取消导入会导致 BE 或 CN 发生 SIGSEGV 崩溃，原因是 sink 的 `close_wait` 不具备幂等性。[#76869](https://github.com/StarRocks/starrocks/pull/76869)
- 终止一个失败的 `INSERT INTO FILES()` 会抛出一个被吞掉的 NPE，原因是终止路径查找了一个表函数表并不具有的数据库。[#75983](https://github.com/StarRocks/starrocks/pull/75983)
- `INSERT OVERWRITE` 垃圾回收可能为一个已被删除的表记录失败状态变更日志，原因是目标表的解析发生在获取该表的写锁之前。[#77212](https://github.com/StarRocks/starrocks/pull/77212)
- `SHOW CREATE ROUTINE LOAD` 在输出 `jsonpaths` 值时未对其双引号进行转义，生成的 DDL 无法被解析或重放。[#75755](https://github.com/StarRocks/starrocks/pull/75755)
- 在启用了文件打包的主键表上，重试聚合发布（aggregate publish）可能会在远端存储上探测一个仅存在于元数据缓存中的版本，从而留下一个悬空的 `prev_garbage_version`。现在在计算新基础版本时会读取持久化元数据。[#75904](https://github.com/StarRocks/starrocks/pull/75904)
- 存算分离发布可能写入一个缺失 tablet 页面的打包 tablet 元数据文件，导致该分区的发布永久卡在 `can not find tablet ... from shared tablet metadata`。现在会拒绝此类文件，从而使故障保持为瞬时且可重试的状态。[#76850](https://github.com/StarRocks/starrocks/pull/76850)
- CN 在对一个空的 tablet 进行物理分片扫描时发生崩溃，原因是 `SparseRangeIterator::has_more()` 不是 null 安全的，并且一次瞬时的 lake segment 加载失败被吞掉，而没有作为可重试错误暴露出来。[#75985](https://github.com/StarRocks/starrocks/pull/75985)
- CN 在为携带了旧版 FE 持久化时缺少 `gram_num` 属性的旧版 NGRAMBF 索引的物化视图构建 segment 时发生崩溃。[#76989](https://github.com/StarRocks/starrocks/pull/76989)
- 当某个聚合 `IN` 运行时过滤器的构建端是常量列时，BE 发生崩溃。[#74941](https://github.com/StarRocks/starrocks/pull/74941)
- 取消查询可能在可落盘的哈希连接构建算子中导致使用后释放（use-after-free），原因是其 `set_finishing` 即使在运行时状态已被取消的情况下也会执行落盘启动路径。[#76633](https://github.com/StarRocks/starrocks/pull/76633)
- BE 或 CN 在关闭过程中可能因 `std::bad_weak_ptr` 而中止，原因是一个被遗弃的 pipeline driver 的全局运行时过滤器定时器从未被取消调度。[#76252](https://github.com/StarRocks/starrocks/pull/76252)
- 内存发生泄漏，原因是 bRPC stub 缓存清理定时任务被取消调度但从未被移除。[#75973](https://github.com/StarRocks/starrocks/pull/75973)
- 某个查询的 `ConnectContext`，连同其所引用的整个 `ExecPlan` 对象图，一直被固定在某个池化查询部署 worker 的线程局部变量（thread-local）中。[#76366](https://github.com/StarRocks/starrocks/pull/76366)
- `PipeObservable::defer_notify_sink()` 触发了一个 source 事件而不是 sink 事件，导致一个阻塞在 `OUTPUT_FULL` 上的 driver 可能一直保持阻塞，直到某个不相关的事件到达为止。[#76782](https://github.com/StarRocks/starrocks/pull/76782)
- 某个 `ThreadPool` 任务抛出的异常默认被吞掉，且该任务仍被计为已完成。[#76863](https://github.com/StarRocks/starrocks/pull/76863)
- 当致命信号处理程序在重新抛出信号之前停滞时，BE 会保持运行且崩溃标志处于置位状态，因而持续向 FE 报告 `SHUTDOWN`。现在该进程会被强制退出。[#76491](https://github.com/StarRocks/starrocks/pull/76491)
- 删除一个 catalog 时，先在读锁下验证其是否存在，再在另一个独立的写锁下将其移除，因此对同一个 catalog 的两次并发删除操作都可能通过该检查。[#76778](https://github.com/StarRocks/starrocks/pull/76778)
- Java UDF 在 JDK 21 及更高版本上因 `NoSuchMethodException: java.nio.DirectByteBuffer.(long,int)` 而失败，原因是该私有构造函数已在 JDK 21 中被移除。[#75666](https://github.com/StarRocks/starrocks/pull/75666)
- 在负载均衡器之后，每个以预编译语句（prepared statement）方式打开连接的 ADBC 客户端都会失败，原因是转发到另一个 FE 的 `CreatePreparedStatement` 或 `ClosePreparedStatement` 携带的是 protobuf 消息名称，而不是 Flight SQL 的 action 类型。[#76310](https://github.com/StarRocks/starrocks/pull/76310)
- Arrow Flight SQL 服务的 FE classpath 中缺少 Arrow 的 LZ4 和 ZSTD IPC 编解码器。[#76921](https://github.com/StarRocks/starrocks/pull/76921)

## 4.0.13 {/* #4013 */}

发布日期：2026 年 7 月 16 日

### 行为变更 {/* #behavior-changes-3 */}

- 带有常量操作数（在 FE 上被常量折叠）的 `LIKE` 谓词的转义处理现在与 MySQL 8 保持一致：`SELECT 'a\\b' LIKE 'a\\\\b'` 返回 `1`，`SELECT 'a\\b' LIKE 'a\\b'` 返回 `0`。依赖之前非 MySQL 转义语义的查询将返回不同的结果。[#74814](https://github.com/StarRocks/starrocks/pull/74814)
- `SHOW [FULL] FUNCTIONS` 现在始终在 UDF 的 Properties 列中包含 `isolation` 属性（`shared` 或 `isolated`），因此用户无需重新创建函数即可判断该属性是否已设置。[#75255](https://github.com/StarRocks/starrocks/pull/75255)
- 使用下发凭证的 Iceberg REST catalog 重新启用了表元数据缓存，回退了此前的缓存绕过逻辑（该逻辑曾将每个 `getTable()` 请求发送到 REST catalog，并导致 AWS Lake Formation `Rate exceeded` 失败）。现在已缓存的表会在每个刷新周期续订其凭证，并且 REST catalog 的表缓存过期时间上限额外设定为 3000 秒。[#75431](https://github.com/StarRocks/starrocks/pull/75431)

### 改进项 {/* #improvements-4 */}

- 为存算分离 tablet 元数据和事务日志新增了校验和保护。[#74924](https://github.com/StarRocks/starrocks/pull/74924)
- 为 `FRONTEND_STREAMING` 导入支持了事务日志与文件打包的组合方式。[#74460](https://github.com/StarRocks/starrocks/pull/74460)
- 限定存算分离模式下 schema-change 任务对表的锁范围，以减少锁竞争。[#75087](https://github.com/StarRocks/starrocks/pull/75087)
- 批量 tablet 强制删除标记现在每批次只获取一次 `TabletInvertedIndex` 写锁，而不是每个 tablet 获取一次。[#75616](https://github.com/StarRocks/starrocks/pull/75616)
- 新增已提交事务最大发布等待时间的 FE 指标。[#75025](https://github.com/StarRocks/starrocks/pull/75025)
- 在窗口算子处理中为列升级添加了内存限制检查。[#75821](https://github.com/StarRocks/starrocks/pull/75821)
- 移除了数组列仅读取偏移量路径中不必要的逐行 seek 操作。[#75861](https://github.com/StarRocks/starrocks/pull/75861)
- Iceberg 表的前台行数估算现在基于 manifest 元数据计算，无需枚举每个数据文件。[#75280](https://github.com/StarRocks/starrocks/pull/75280)
- 修复了安全漏洞（CVE）：从 Hadoop 传递依赖中排除了存在漏洞的 `org.jline:jline`（jline-remote-telnet），并将 jackson-databind 升级到 2.21.4。[#75066](https://github.com/StarRocks/starrocks/pull/75066) [#75373](https://github.com/StarRocks/starrocks/pull/75373)

### 问题修复 {/* #bug-fixes-4 */}

修复了以下问题：

- 增量 scan-range 调度在复用已部署的 fragment 实例时，可能会重新计算出不同的 per-driver 布局，导致部分 scan range 未被消费，从而丢失数据行（例如，来自 Hive 的 INSERT）。[#74674](https://github.com/StarRocks/starrocks/pull/74674)
- 通过 `FILES()` 或 Broker Load 读取 Parquet 文件时，嵌套在 ARRAY/MAP/STRUCT 内部的 INT96 时间戳遗漏了会话时区转换，导致返回结果偏移了时区偏差（顶层 INT96 列是正确的）。[#74868](https://github.com/StarRocks/starrocks/pull/74868)
- 审计日志未记录 `SELECT INTO OUTFILE` 的导出行数。[#74467](https://github.com/StarRocks/starrocks/pull/74467)
- 严格类型转换可能会从 NULL 行的底层数据中抛出本应被忽略的溢出错误。[#74903](https://github.com/StarRocks/starrocks/pull/74903)
- `parse_json` 在处理无效输入时未遵循 `ALLOW_THROW_EXCEPTION` 设置。[#74976](https://github.com/StarRocks/starrocks/pull/74976)
- 在全局禁用的情况下，无法按表单独启用首次导入统计信息采集：现在显式设置的表属性优先于全局配置 `enable_statistic_collect_on_first_load`。[#74794](https://github.com/StarRocks/starrocks/pull/74794)
- 当 tablet schema 与事务 schema 发生偏差时，对存算分离表进行部分列更新可能导致 BE 崩溃或静默数据损坏。[#74005](https://github.com/StarRocks/starrocks/pull/74005)
- BE 进程意外重启。[#74424](https://github.com/StarRocks/starrocks/pull/74424)
- 当宽度或桶数为零时，Iceberg `truncate`/`bucket` 分区转换引发 BE 崩溃（SIGFPE）。[#74998](https://github.com/StarRocks/starrocks/pull/74998)
- `FragmentContext::set_final_status` 中出现空 `driver_executor` 导致的 BE 崩溃。[#75030](https://github.com/StarRocks/starrocks/pull/75030)
- 事务开始与自动 vacuum 之间的竞争可能导致仍需使用的事务日志被删除，从而永久阻塞该分区的发布（“Both txn_log and corresponding tablet_meta missing”）。[#74906](https://github.com/StarRocks/starrocks/pull/74906)
- `avg(DISTINCT x)` 被错误地改写为使用 sum/count 物化视图，返回了错误的结果。[#75071](https://github.com/StarRocks/starrocks/pull/75071)
- TopN RANK 排序中的边界 bug 可能导致结果不正确。[#75045](https://github.com/StarRocks/starrocks/pull/75045)
- 当分隔符为空时，`split` / `split_part` / `str_to_map` 在遇到无效 UTF-8 输入时可能读取越界。[#75068](https://github.com/StarRocks/starrocks/pull/75068)
- `ALTER TABLE ... MODIFY COLUMN ... AFTER` 一个不存在的列现在会返回明确的错误信息。[#75073](https://github.com/StarRocks/starrocks/pull/75073)
- 计算该类型最小值对 -1 取模时，`mod()` / `pmod()` 中出现 BE 崩溃（SIGFPE）。[#74980](https://github.com/StarRocks/starrocks/pull/74980)
- `bar()` 在宽度为负数或极大值时会无限增长内存占用（存在潜在 DoS 风险）；现在此类输入会被拒绝并返回错误。[#75143](https://github.com/StarRocks/starrocks/pull/75143)
- 在移除多语句 Stream Load 任务时，事务状态回调未被注销。[#75188](https://github.com/StarRocks/starrocks/pull/75188)
- 在落盘分区排序过程中取消查询时发生崩溃。[#75140](https://github.com/StarRocks/starrocks/pull/75140)
- 在执行表函数期间未强制执行查询内存限制。[#75179](https://github.com/StarRocks/starrocks/pull/75179)
- 选择名为 `floor` 或 `ceil` 的列在解析阶段因 ClassCastException 失败。[#75241](https://github.com/StarRocks/starrocks/pull/75241)
- 当前一个 chunk 在下游被修改时，`OrderedPartitionExchanger` 中出现堆释放后使用（heap-use-after-free）问题。[#75279](https://github.com/StarRocks/starrocks/pull/75279)
- 修复了三个 FE 元数据锁正确性竞争问题。[#74968](https://github.com/StarRocks/starrocks/pull/74968)
- 导入落盘在记录落盘指标时可能引用缺失的查询上下文。[#75236](https://github.com/StarRocks/starrocks/pull/75236)
- 在不支持分层命名空间的存储账户上，ADLS2 `ListPaths` 导致 CN 崩溃和 vacuum 失败。[#75166](https://github.com/StarRocks/starrocks/pull/75166)
- BE/CN JVM 指标输出了无效的 Prometheus `# TYPE` 行。[#75240](https://github.com/StarRocks/starrocks/pull/75240)
- JIT 代码生成将 LARGEINT 字面量截断为 64 位，产生错误结果。[#75137](https://github.com/StarRocks/starrocks/pull/75137)
- 在外部 Iceberg 表上组合执行 ALTER TABLE 会重新执行已排队的操作。[#74036](https://github.com/StarRocks/starrocks/pull/74036)
- 由构建侧列可空性不一致导致的嵌套循环 join 崩溃。[#75343](https://github.com/StarRocks/starrocks/pull/75343)
- Iceberg manifest 列统计信息现在采用选择性缓存，以避免 FE 内存占用过多。[#75395](https://github.com/StarRocks/starrocks/pull/75395)
- `addPhysicalPartition` 每次调用只能创建一个物理分区，导致随机分布表的物理分区回填极其缓慢。[#75430](https://github.com/StarRocks/starrocks/pull/75430)
- `information_schema.task_runs` 谓词查找中的 SQL 注入漏洞。[#75520](https://github.com/StarRocks/starrocks/pull/75520)
- 当一个查询中多个 UNNEST 调用引用同一个数组列时，BE 崩溃（SIGSEGV）。[#75012](https://github.com/StarRocks/starrocks/pull/75012)
- 跨 exchange 节点的嵌套字典编码表达式转换不正确。[#75246](https://github.com/StarRocks/starrocks/pull/75246)
- 当优化器复制表达式时，join 倾斜提示（hint）丢失。[#68964](https://github.com/StarRocks/starrocks/pull/68964)
- 收集视图引用的表时未跳过 CTE 引用。[#74813](https://github.com/StarRocks/starrocks/pull/74813)
- 当结构体字段名不是有效的 JSON 路径时，`CAST(json AS STRUCT<...>)` 上发生 BE 中止。[#75355](https://github.com/StarRocks/starrocks/pull/75355)
- 临时 Parquet 字典编码列可能泄漏到执行计划的上层。[#74452](https://github.com/StarRocks/starrocks/pull/74452)
- 排序列消除优化导致结果不正确。[#74983](https://github.com/StarRocks/starrocks/pull/74983)
- UNNEST 结果结构体类型未与其输入数组元素类型保持一致地收窄。[#75445](https://github.com/StarRocks/starrocks/pull/75445)
- FE 的 EOS 取消与 BE 第二阶段部署之间存在竞争，可能将成功完成的查询标记为已取消。[#75009](https://github.com/StarRocks/starrocks/pull/75009)
- Join 重排序裁剪可能会丢弃谓词仍在引用的列。[#74791](https://github.com/StarRocks/starrocks/pull/74791)
- 当元数据镜像导出未能获取某些数据库锁时，全局元数据锁未被释放，导致后续元数据操作被阻塞。[#75488](https://github.com/StarRocks/starrocks/pull/75488)
- `StringSearch::_pattern` 未被初始化，并且 `split_debug_symbol` 日志输出不正确。[#75614](https://github.com/StarRocks/starrocks/pull/75614)
- 在具有 GIN 倒排索引的列上，使用单字符通配符 `_` 的 `LIKE` 返回了错误结果。[#75551](https://github.com/StarRocks/starrocks/pull/75551)
- 在存算分离模式主键索引重建过程中，segment 迭代器向量可能出现位置错位。[#74887](https://github.com/StarRocks/starrocks/pull/74887)
- 启用文件打包（file bundling）后，由于孤立的打包 segment 未被标记为共享，vacuum 可能删除仍被兄弟 tablet 引用的打包文件；随后的发布（publish）会因“Object ... does not exist”而失败。[#75689](https://github.com/StarRocks/starrocks/pull/75689)
- `histogram()` 在桶数为非正数时崩溃；现在会返回错误。[#75041](https://github.com/StarRocks/starrocks/pull/75041)
- 当 flat-JSON 列从 NOT NULL 变为可为空时，Compaction 崩溃（`JsonMergeIterator` 中的 CHECK 失败）。[#75680](https://github.com/StarRocks/starrocks/pull/75680)
- 当 join 调优指南重建 join 时，常见谓词运算符丢失。[#75773](https://github.com/StarRocks/starrocks/pull/75773)
- 由于 `OptExpression` 中存在不可变的输入列表，导致 `ApplyTuningGuideRule` 中出现 `UnsupportedOperationException`。[#70785](https://github.com/StarRocks/starrocks/pull/70785)
- 对于存算分离表，`SHOW PARTITIONS` 和 `partitions_meta` 报告的是逻辑分区的桶数，而不是每个物理分区的桶数。[#75734](https://github.com/StarRocks/starrocks/pull/75734)
- `NLJoinProbeOperator::pull_chunk` 中的内存分配异常导致 BE 崩溃，而不是使查询失败。[#75788](https://github.com/StarRocks/starrocks/pull/75788)
- `SHOW CREATE ROUTINE LOAD` 在第一个导入属性子句之前输出了多余的逗号，导致输出无法执行。[#75522](https://github.com/StarRocks/starrocks/pull/75522)
- CTAS（`CREATE TABLE AS SELECT`）不接受 `ENGINE` 子句，导致无法将 CTAS 用于流批一体场景的 catalog。[#75771](https://github.com/StarRocks/starrocks/pull/75771)
- 针对空安全相等（`<=>`）join 条件的 OR 谓词被错误地重写为 `UNION ALL`，返回了错误结果。[#75038](https://github.com/StarRocks/starrocks/pull/75038)
- 对于具有子分区的表，查询缓存规范化会导致崩溃。[#75789](https://github.com/StarRocks/starrocks/pull/75789)
- 当 all 非空输入数组为空时，`array_map` / `transform` 会丢弃 NULL 行。[#75141](https://github.com/StarRocks/starrocks/pull/75141)
- `regexp_extract_all` 在零长度捕获组上陷入无限循环。[#75798](https://github.com/StarRocks/starrocks/pull/75798)
- 对于名称中包含 `.` 的键，flat-JSON 子字段读取会返回 NULL，当谓词被下推时，这还可能导致行被静默丢失。[#75583](https://github.com/StarRocks/starrocks/pull/75583)
- UNNEST 输出结构体子字段是按输出自身的访问组而不是输入数组的访问组进行裁剪的，这可能会裁剪掉仍然需要的子字段。[#76002](https://github.com/StarRocks/starrocks/pull/76002)
- FE 的 Iceberg manifest 数据文件缓存可能提供不完整的文件集合，导致扫描规划时静默丢失某个数据文件，并使查询结果计数不足。[#76215](https://github.com/StarRocks/starrocks/pull/76215)
- 在 INSERT 提交之后，Iceberg 表元数据缓存未被失效，导致后续查询可能错过最新快照。[#67230](https://github.com/StarRocks/starrocks/pull/67230)

## 4.0.12 {/* #4012 */}

发布日期：2026 年 6 月 25 日

### 行为变更 {/* #behavior-changes-4 */}

- 在读取使用 `isAdjustedToUTC=false`（时区无关）写入的 Parquet 文件中的 INT64 时间戳时，`SELECT FROM FILES()` 和 broker/stream LOAD 不再根据会话时区偏移量来调整这些值。此类时间戳现在会被读取为挂钟（wall-clock）值，与 Trino、Spark 和 Impala 保持一致。此前，每当会话时区不是 UTC 时，这些值都会发生偏移。[#73674](https://github.com/StarRocks/starrocks/pull/73674)
- 当源数据携带显式的用户长度（catalog 列引用、`CAST AS VARCHAR(N)` 或字符串字面量）时，CTAS（`CREATE TABLE AS SELECT`）现在会保留声明的 `VARCHAR(N)` 长度，而不是将其放宽为 `VARCHAR(1048576)`。这样可以使长度约束保持可执行，并使 DDL 与 dbt 表结构契约保持一致。物化视图的物化过程仍会像以前一样放宽列长度。[#73498](https://github.com/StarRocks/starrocks/pull/73498)
- Paimon connector 在计算扫描分片时现在会遵循会话变量 `connector_max_split_size`，而不是始终使用默认值，因此调整该变量现在会影响 Paimon 扫描并行度。[#71756](https://github.com/StarRocks/starrocks/pull/71756)

### 功能优化 {/* #improvements-5 */}

- 通过在常量输入的常量求值阶段折叠转换，优化了 `base64_to_bitmap`。[#74684](https://github.com/StarRocks/starrocks/pull/74684)
- `ngram_search` 现已支持非常量查找项（搜索词可以是列表达式，而不仅限于常量）。[#74675](https://github.com/StarRocks/starrocks/pull/74675)
- Arrow 到 JSON 的转换器现已支持 `LARGE_LIST` 和 `FIXED_SIZE_LIST` 类型。[#73714](https://github.com/StarRocks/starrocks/pull/73714)
- 新增了一个可选选项，用于在统计信息收集过程中隔离宽字符串列，以降低内存压力。[#73258](https://github.com/StarRocks/starrocks/pull/73258)
- `information_schema.COLUMNS` 现在会填充 `DATETIME_PRECISION` 字段。[#74623](https://github.com/StarRocks/starrocks/pull/74623)
- 将 `InformationSchemaDataSource` 和 `FrontendServiceImpl` 中的数据库读锁放宽为表级密集锁，以提升并发性。[#73936](https://github.com/StarRocks/starrocks/pull/73936) [#73913](https://github.com/StarRocks/starrocks/pull/73913)
- 针对存算一体集群，将数据库写锁收窄为表级密集写锁，并将副本行数更新限定在表锁范围内。[#74523](https://github.com/StarRocks/starrocks/pull/74523) [#74521](https://github.com/StarRocks/starrocks/pull/74521)
- 将 Routine Load 的 broker RPC 移出每个作业的写锁范围，以降低锁竞争。[#73591](https://github.com/StarRocks/starrocks/pull/73591)
- 将 JDBC `REMARKS` 的获取操作推迟到 `getTable()` 热路径之外，以加快 JDBC catalog 的元数据访问速度。[#73488](https://github.com/StarRocks/starrocks/pull/73488)
- 为 `information_schema.tables_config` 查询下推了 `table_name` 谓词。[#73210](https://github.com/StarRocks/starrocks/pull/73210)
- 在 `BackendLoadStatistic` 中跳过了单一存储介质 BE 上的逐副本扫描。[#73555](https://github.com/StarRocks/starrocks/pull/73555)
- 为 MySQL 通道结果发送路径新增了写超时设置，以防止连接卡死。[#73646](https://github.com/StarRocks/starrocks/pull/73646)
- 新增了 catalog 回收站大小的 gauge 指标。[#74440](https://github.com/StarRocks/starrocks/pull/74440)
- 新增了 vacuum 批次大小和重试次数指标，并为 lake vacuum 的重试退避机制加入了去相关抖动（decorrelated jitter），以减少重试风暴。[#74112](https://github.com/StarRocks/starrocks/pull/74112) [#74108](https://github.com/StarRocks/starrocks/pull/74108)
- 升级了第三方依赖项以修复安全漏洞（CVE）：Netty 升级到 4.1.135.Final，Tomcat 升级到 9.0.118，Thrift 升级到 0.23.0。[#74668](https://github.com/StarRocks/starrocks/pull/74668) [#73797](https://github.com/StarRocks/starrocks/pull/73797) [#73625](https://github.com/StarRocks/starrocks/pull/73625)

### Bug 修复 {/* #bug-fixes-5 */}

修复了以下问题：

- 成功提交的多语句事务 Stream Load 在 `information_schema.loads` 和 `SHOW STREAM LOAD` 中一直显示为 `PREPARING`。[#74386](https://github.com/StarRocks/starrocks/pull/74386)
- 在会话时区与 Asia/Shanghai 不同的集群上，由于导入时间在 BE/FE thrift 边界之间以不带时区信息的本地时钟字符串形式传递，导致 `information_schema.loads` 中的行被静默丢弃。[#73365](https://github.com/StarRocks/starrocks/pull/73365)
- 由于单位不匹配，显式事务的 `COMMIT` 等待数据库写锁时只等待了 `query_timeout` 毫秒（而不是秒）。[#73549](https://github.com/StarRocks/starrocks/pull/73549)
- 在执行 `ALTER TABLE ... ADD COLUMN` 之后，`current_timestamp` / `now()` 列的默认值会被显示为一个被冻结的字面量，并可能在 FE 重启或编辑日志重放过程中丢失。[#73455](https://github.com/StarRocks/starrocks/pull/73455)
- 在没有 `OPERATE ON SYSTEM` 权限的情况下查询 `sys.fe_memory_usage` / `sys.fe_locks` 会返回一个具有误导性的 RPC 失败消息，而不是明确的拒绝访问错误。[#73567](https://github.com/StarRocks/starrocks/pull/73567)
- 对于分区数量较多的表，自动按键进行的 Hive 分区统计信息刷新可能会使 Hive Metastore 过载。[#73563](https://github.com/StarRocks/starrocks/pull/73563)
- 在 schema change 期间读取 GTID 时出现的空指针问题。[#74855](https://github.com/StarRocks/starrocks/pull/74855)
- 在下推 distinct 聚合之后，一个空的分析算子未被裁剪。[#74810](https://github.com/StarRocks/starrocks/pull/74810)
- 行数为零可能会损坏分区统计信息。[#74801](https://github.com/StarRocks/starrocks/pull/74801)
- 向量索引重写可能会污染共享表结构。[#74785](https://github.com/StarRocks/starrocks/pull/74785)
- 在并行收集 Query Profile 期间出现的 `IllegalStateException`，通过使 Tracers 具备 fork 感知能力修复了该问题。[#74746](https://github.com/StarRocks/starrocks/pull/74746)
- 在 FE 调用方超时后，BE 的 vacuum 任务未被中止。[#74694](https://github.com/StarRocks/starrocks/pull/74694)
- `ChunksPartitioner` 中的分区消费者错误会丢失而不是被传播。[#74693](https://github.com/StarRocks/starrocks/pull/74693)
- `blockingAddTabletCtxToScheduler` 中存在锁不匹配问题。[#74596](https://github.com/StarRocks/starrocks/pull/74596)
- `azure_adls2_oauth2_client_endpoint` 配置字段名称存在拼写错误。[#74581](https://github.com/StarRocks/starrocks/pull/74581)
- 在遗漏的算子状态转换上，Pipeline 观察者未收到通知。[#74557](https://github.com/StarRocks/starrocks/pull/74557)
- 当保留边界元数据丢失时，报告的 vacuum 水位线不正确。[#74429](https://github.com/StarRocks/starrocks/pull/74429)
- 在 `updateSchemaBackendId` 期间 `MaterializedIndexMeta` 上存在数据竞争。[#74412](https://github.com/StarRocks/starrocks/pull/74412)
- 非主键表副本可能会因为永久性版本空洞而卡住；现在已能自行修复。[#74408](https://github.com/StarRocks/starrocks/pull/74408)
- 当 JIT 编译失败时，`LLVMContext` 存在释放后使用（use-after-free）问题。[#74396](https://github.com/StarRocks/starrocks/pull/74396)
- `ADMIN SHOW REPLICA STATUS` 中缺失副本行存在列不匹配问题。[#74393](https://github.com/StarRocks/starrocks/pull/74393)
- 对于混合使用浮点型/整型 WHEN 和结果类型的 `CASE WHEN`，生成了无效的 JIT IR。[#74382](https://github.com/StarRocks/starrocks/pull/74382)
- 当集群快照持续失败时，`CatalogRecycleBin` 会被冻结。[#74379](https://github.com/StarRocks/starrocks/pull/74379)
- 针对同一显式事务中之前已修改过的表进行的部分列更新，现在会以明确的错误被拒绝。[#74344](https://github.com/StarRocks/starrocks/pull/74344)
- 不可变分区更新未使用该事务的计算资源。[#74316](https://github.com/StarRocks/starrocks/pull/74316)
- 分区连接导致的潜在越界错误。[#74315](https://github.com/StarRocks/starrocks/pull/74315)
- 数据库级 UDF 未恢复到重命名后的 FE 从节点目标数据库。[#74313](https://github.com/StarRocks/starrocks/pull/74313)
- 非根复合谓词产生了 `EOF` 而不是 `NotPushDown`。[#74218](https://github.com/StarRocks/starrocks/pull/74218)
- 持久化 Routine Load `origStmt` 时表名未加反引号。[#74188](https://github.com/StarRocks/starrocks/pull/74188)
- assert-num-rows 中的断言名称查找错误。[#74178](https://github.com/StarRocks/starrocks/pull/74178)
- 聚合使用了类型不匹配的聚合函数。[#74159](https://github.com/StarRocks/starrocks/pull/74159)
- 被强制终止的任务运行未被归档，且带会话前缀的任务运行超时未被遵守。[#74146](https://github.com/StarRocks/starrocks/pull/74146)
- `RENAME` 和 `SWAP`（针对表和物化视图）现在会获取数据库写锁，以避免并发修改问题。[#74100](https://github.com/StarRocks/starrocks/pull/74100)
- 在主键多语句事务中批处理 op_writes 时，未对复合 rowset 统计信息进行求和。[#74059](https://github.com/StarRocks/starrocks/pull/74059)
- 当去重聚合数据源完成时未通知 sink。[#74055](https://github.com/StarRocks/starrocks/pull/74055)
- `_statistics_` 被删除后 `pipe_file_list` 未被重新创建。[#73970](https://github.com/StarRocks/starrocks/pull/73970)
- `TabletInvertedIndex.deleteTablets` 中的一个崩溃问题，已通过快速路径跳过空输入修复。[#73955](https://github.com/StarRocks/starrocks/pull/73955)
- 任务 manager 可能会为任务运行写入非法的编辑日志。[#73882](https://github.com/StarRocks/starrocks/pull/73882)
- 数据目录加载线程上的 `set_thread_name` 竞态问题。[#73862](https://github.com/StarRocks/starrocks/pull/73862)
- `TabletSinkSender::_send_chunk_by_node` 中的竞态条件。[#73820](https://github.com/StarRocks/starrocks/pull/73820)
- `OlapTableSink` 中的内存统计不正确。[#73807](https://github.com/StarRocks/starrocks/pull/73807)
- 连接器已读字节数统计不正确。[#73799](https://github.com/StarRocks/starrocks/pull/73799)
- `BACKUP ON (ALL FUNCTION)` / `(ALL EXTERNAL CATALOGS)` 失败。[#73790](https://github.com/StarRocks/starrocks/pull/73790)
- 当 all 值为 null 时，`NullableColumnUnaryFunction` 丢失了小数精度。[#73789](https://github.com/StarRocks/starrocks/pull/73789)
- 当子写入器没有追加操作时发生 FlatJSON 崩溃。[#73730](https://github.com/StarRocks/starrocks/pull/73730)
- 在 broker load 过程中，`LargeList` / `FixedSizeList` 无法转换为 JSON 列。[#73718](https://github.com/StarRocks/starrocks/pull/73718)
- 在 JSON 导入过程中嵌套类型的部分追加失败。[#73715](https://github.com/StarRocks/starrocks/pull/73715)
- 当分区被并发删除时，`StatisticsCalcUtils` 中出现 NPE。[#73711](https://github.com/StarRocks/starrocks/pull/73711)
- `RuntimeProfileParser` 中未解析带小数值的单位计数器。[#73683](https://github.com/StarRocks/starrocks/pull/73683)
- 嵌套物化视图刷新期间出现 NPE。[#73644](https://github.com/StarRocks/starrocks/pull/73644)
- 在 lake `publish_log_version` 中未正确处理多语句事务。[#73423](https://github.com/StarRocks/starrocks/pull/73423)
- 现在会拒绝空的 `ALTER TABLE` 子句，并改进了 `OPTIMIZE` 的重放逻辑。[#73352](https://github.com/StarRocks/starrocks/pull/73352)
- 当 Iceberg 元数据条目被固定时出现磁盘缓存溢出。[#71651](https://github.com/StarRocks/starrocks/pull/71651)

## 4.0.11 {/* #4011 */}

发布日期：2026 年 6 月 5 日

### 行为变更 {/* #behavior-changes-5 */}

- 当在 `ALLOW_THROW_EXCEPTION` 模式下隐式 VARCHAR 到 JSON 的解析失败时，`get_json_string` 和其他 `get_json_*` 函数现在会返回 JSON 解析错误，而不是 NULL。默认行为（禁用该模式时返回 NULL）保持不变。[#73199](https://github.com/StarRocks/starrocks/pull/73199)
- `pipeline_enable_large_column_checker` 现在默认启用。[#72798](https://github.com/StarRocks/starrocks/pull/72798)

### 功能优化 {/* #improvements-6 */}

- Lake 写路径的导入溢出文件现在采用扁平的单层目录结构，并将事务 ID 嵌入每个文件名中，且由基于事务 ID 的清理任务回收。这将批量删除操作从写入热路径中移出，并使清理任务能够清理因 BE 崩溃而泄露的溢出文件。[#73064](https://github.com/StarRocks/starrocks/pull/73064)
- SHOW 语句（例如 `SHOW GRANTS` 和 `SHOW WAREHOUSES`）现在允许在显式事务内使用，因此自动发出 SHOW 的 BI/JDBC 客户端不再会中断事务流程。[#72954](https://github.com/StarRocks/starrocks/pull/72954)
- Java UDAF 和 UDTF 现在支持 STRUCT 参数和返回类型。[#72911](https://github.com/StarRocks/starrocks/pull/72911)
- 标量 Java UDF 现在支持 STRUCT 参数。[#72620](https://github.com/StarRocks/starrocks/pull/72620)
- Java UDF 现在支持 DATE 和 DATETIME 类型。[#72337](https://github.com/StarRocks/starrocks/pull/72337)
- Java UDF 现已支持嵌套的 ARRAY/MAP 类型。[#72283](https://github.com/StarRocks/starrocks/pull/72283)
- 新增 FE 配置项 `deploy_serialization_min_thread_pool_size`。[#72274](https://github.com/StarRocks/starrocks/pull/72274)
- 在命中 `add_partition_value` 去重时，跳过了冗余的分区键表达式构建。[#73156](https://github.com/StarRocks/starrocks/pull/73156)
- 避免了 `PaimonMetadata#getTableVersionRange` 中对 `latestSnapshot()` 的冗余调用。[#72892](https://github.com/StarRocks/starrocks/pull/72892)
- 在标量算子公共子表达式消除中，对可交换的 AND/OR 表达式进行了去重。[#72823](https://github.com/StarRocks/starrocks/pull/72823)

### 问题修复 {/* #bug-fixes-6 */}

修复了以下问题：

- UDAF 缓存引入的内存泄漏。[#74025](https://github.com/StarRocks/starrocks/pull/74025)
- 聚合组合函数中的一处实现错误。[#74169](https://github.com/StarRocks/starrocks/pull/74169)
- 存算分离模式下组合事务日志模式中的一个问题：未在每个发送方 open 时重新记录各分区协调者的归属，可能导致事务日志丢失。[#73962](https://github.com/StarRocks/starrocks/pull/73962)
- 对使用自定义 `LocationProvider` 的 Iceberg 表读取失败的问题，已通过在 `SerializableTable` 中延迟初始化 `LocationProvider` 来修复。[#73482](https://github.com/StarRocks/starrocks/pull/73482)
- 由 `de.javakaffee` `UnmodifiableCollectionsSerializer` 引发的序列化失败，现已替换为兼容 Java 17 的版本。[#73458](https://github.com/StarRocks/starrocks/pull/73458)
- `HdfsFsManager` 复制错误信息现在包含了根本原因。[#73414](https://github.com/StarRocks/starrocks/pull/73414)
- `DeltaWriter::commit()` 中的一处并发 `SegmentFlushTask` 竞态问题。[#73371](https://github.com/StarRocks/starrocks/pull/73371)
- 排序合并 provider 的错误现在会传播到 fragment context，而不会丢失。[#73337](https://github.com/StarRocks/starrocks/pull/73337)
- Hive 视图上的 Ranger 行过滤/脱敏策略被跳过的问题，导致视图或其基表上的策略未被应用。[#73265](https://github.com/StarRocks/starrocks/pull/73265)
- 将 libthrift 升级到 0.23.0，以修复一个安全漏洞（CVE）。[#73243](https://github.com/StarRocks/starrocks/pull/73243)
- FE 文件描述符泄漏问题，已通过复用 `HttpClient` 实例修复。[#73239](https://github.com/StarRocks/starrocks/pull/73239)
- Parquet broker load 错误现在包含文件/列/行上下文信息。[#73236](https://github.com/StarRocks/starrocks/pull/73236)
- Spark connector 外部扫描中，对具有空 `col_name` 的输出 slot 的 slot 查找失败问题。[#73225](https://github.com/StarRocks/starrocks/pull/73225)
- 优雅退出期间 `SinkBuffer` 中的一处崩溃。[#73202](https://github.com/StarRocks/starrocks/pull/73202)
- Query Cache 与本地 shuffle 聚合之间的冲突。[#73194](https://github.com/StarRocks/starrocks/pull/73194)
- 在 fragment 销毁过程中，Hive 分区描述符出现的 use-after-free 问题。[#73176](https://github.com/StarRocks/starrocks/pull/73176)
- lake vacuum 中的一处线程安全问题，已通过使用 `localtime_r` 修复。[#73088](https://github.com/StarRocks/starrocks/pull/73088)
- 在查询上下文销毁期间，`PipelineTimerTask` `doRun` 与取消调度之间的一处竞态条件。[#73082](https://github.com/StarRocks/starrocks/pull/73082)
- 只读查询引擎路径上的锁争用问题，通过放宽数据库锁得以缓解。[#73067](https://github.com/StarRocks/starrocks/pull/73067)
- 在 JDBC catalog 中使用 SQL Server 表时，物化视图刷新失败的问题。[#72962](https://github.com/StarRocks/starrocks/pull/72962)
- `JDBCScanner::_init_jdbc_scanner` 中的一处 JNI 本地引用泄漏。[#72913](https://github.com/StarRocks/starrocks/pull/72913)
- 分区 TopN 可能丢失子节点输出列的问题。[#72848](https://github.com/StarRocks/starrocks/pull/72848)
- 由于在 INSERT OVERWRITE 重新规划前未清除 `LambdaArgument.transformedOp` 导致的计划错误。[#72832](https://github.com/StarRocks/starrocks/pull/72832)
- 在外部资源清理期间持有了协调者锁的问题。[#72830](https://github.com/StarRocks/starrocks/pull/72830)
- `Locker` 回滚现在具备异常安全性，并修复了解锁顺序问题。[#72789](https://github.com/StarRocks/starrocks/pull/72789)
- `ColumnDict.merge` 中字节序错误的问题，现改为使用无符号字节序。[#72778](https://github.com/StarRocks/starrocks/pull/72778)
- 在格式化输出到临时 `std::string` 时出现的栈缓冲区溢出问题。[#72728](https://github.com/StarRocks/starrocks/pull/72728)
- 在禁用小 LIMIT 的聚合落盘时，现在会检查 HAVING 子句。[#72705](https://github.com/StarRocks/starrocks/pull/72705)
- 在清空 runtime_filter worker 时，由于加入了转发的 RPC 导致挂起的问题。[#72626](https://github.com/StarRocks/starrocks/pull/72626)
- 基于外连接构建的物化视图中，延迟物化 slot 可空性不正确的问题。[#72621](https://github.com/StarRocks/starrocks/pull/72621)
- 在应用普通 rowset 提交时，未保留 `merge_condition` 的问题。[#72542](https://github.com/StarRocks/starrocks/pull/72542)
- 克隆过程中 `TabletScheduler` / `TabletSchedCtx` 热点路径上的锁争用问题，通过放宽数据库锁得以缓解。[#72475](https://github.com/StarRocks/starrocks/pull/72475)
- `Locker` 未能回滚部分已获取的密集锁。[#72423](https://github.com/StarRocks/starrocks/pull/72423)
- 可溢出哈希连接探测崩溃。[#72397](https://github.com/StarRocks/starrocks/pull/72397)
- 在 JOIN USING 转换器中，COALESCE 子项现在会被转换为公共类型。[#72338](https://github.com/StarRocks/starrocks/pull/72338)
- 针对单表 proc 目录的 DB READ 锁持有范围过广，现已放宽为按表粒度。[#72334](https://github.com/StarRocks/starrocks/pull/72334)
- 缓存物化视图计划上下文时存在内存泄漏。[#72300](https://github.com/StarRocks/starrocks/pull/72300)
- FSE-v2 未为存算分离的有序 schema change 设置 schema。[#72235](https://github.com/StarRocks/starrocks/pull/72235)
- `ConsistencyChecker` 在周期性扫描中对 DB READ 锁的持有范围过广，现已放宽为按表粒度的 READ 锁。[#72218](https://github.com/StarRocks/starrocks/pull/72218)
- 查询 `information_schema.warehouse_queries` 时发生 BE 崩溃。[#72019](https://github.com/StarRocks/starrocks/pull/72019)
- 在 CRLF CSV 输入中，闭合 enclose 字符前的尾部 `\r` 未被去除。[#71866](https://github.com/StarRocks/starrocks/pull/71866)
- 查询 external catalog 时，Paimon 主键列被错误地标记为非可空。[#71660](https://github.com/StarRocks/starrocks/pull/71660)
- 构造 JDBC URL 时，如果 URI 已经以斜杠结尾，会产生多余的双斜杠，导致如 ClickHouse 等严格驱动程序出错。[#70992](https://github.com/StarRocks/starrocks/pull/70992)

## 4.0.10 {/* #4010 */}
>>>>>>> 2d9d412 ([Doc] Add release notes for StarRocks v4.0.18 (#82266))

发布日期：2026 年 5 月 9 日

### 行为变更 {/* #behavior-changes-6 */}

- `INSERT INTO FILES` 产生的错误信息中，云存储凭证现已被脱敏处理，防止在错误日志和 `SHOW LOAD` 输出中意外泄露密钥。[#71245](https://github.com/StarRocks/starrocks/pull/71245)
- StarRocks 不再允许在 Hive catalog 中对仅支持插入的 ACID Hive 表进行查询。此前此类查询可能会在未被识别出 INSERT OVERWRITE 操作的情况下，悄悄返回比实际可见行数更多的结果。受影响的表现在会返回明确的错误，而不是不正确的结果。[#71460](https://github.com/StarRocks/starrocks/pull/71460)

### 改进项 {/* #improvements-7 */}

- 在 Iceberg `PartitionData` 构建过程中新增了 Avro schema 缓存，以消除在拥有大量分区的表上加载分区时产生的冗余 Jackson `ObjectMapper` 分配。[#72215](https://github.com/StarRocks/starrocks/pull/72215)
- 优化了 `CatalogRecycleBin.getAdjustedRecycleTimestamp`，避免每次调用都重建 table-id 映射，从而降低了回收站清理和 tablet 调度的开销。[#72128](https://github.com/StarRocks/starrocks/pull/72128)
- `OlapTableSink.createLocation` 现在会在存算分离模式下批量处理 tablet 位置查询，从而消除了此前会导致规划器临界区阻塞的逐个 tablet StarOS RPC 调用。[#72041](https://github.com/StarRocks/starrocks/pull/72041)
- Java UDAF 实例现在每个查询只加载和初始化一次，并在各个 Pipeline Engine driver 实例之间复用，从而消除了在高 `pipeline_dop` 下线性增长的 driver 准备开销。[#72038](https://github.com/StarRocks/starrocks/pull/72038)
- 新增了 BE 指标 `starrocks_be_staros_shard_info_fallback_total` 和 `starrocks_be_staros_shard_info_fallback_failed_total`，用于跟踪 StarOS worker 因本地缓存未命中而回退到从 `starmgr` 获取分片信息的情况。[#71620](https://github.com/StarRocks/starrocks/pull/71620)
- 文件捆绑写入现在优先使用 tablet 本地聚合器，这样捆绑后的 tablet 元数据路径就不需要跨节点查询分片信息。[#71613](https://github.com/StarRocks/starrocks/pull/71613)
- 审计日志条目现在包含每个查询所引用的表和视图。[#71596](https://github.com/StarRocks/starrocks/pull/71596)
- `INSERT INTO FILES` CSV 导出现在支持 `csv.enclose` 和 `csv.escape` 属性，用于控制字段引用和转义方式。[#71589](https://github.com/StarRocks/starrocks/pull/71589)
- 新增了基于 DN 模式的 LDAP 直接绑定认证方式，使单租户 LDAP 环境中不再需要管理员搜索账户。[#71559](https://github.com/StarRocks/starrocks/pull/71559)
- 为存算分离集群新增了 `starrocks_fe_tablet_num` 指标，以与存算一体模式下的指标集保持一致。[#71444](https://github.com/StarRocks/starrocks/pull/71444)
- `star_mgr_meta_sync_interval_sec` 现在可通过 `ADMIN SET FRONTEND CONFIG` 在运行时动态修改；新的间隔时间将在下一次同步周期中生效，无需重启 FE。[#71675](https://github.com/StarRocks/starrocks/pull/71675)

### 问题修复 {/* #bug-fixes-7 */}

修复了以下问题：

- 在存算分离组合事务日志模式下存在一个竞态问题：将 INSERT 分发到按分区划分的协调器调度过程中，可能会将合法的事务日志误判为孤立日志并将其丢弃，导致事务滞留在非 VISIBLE 状态。[#72237](https://github.com/StarRocks/starrocks/pull/72237)
- 在存算分离组合事务日志模式下，`_incremental_open_node_channel` 通道会静默丢弃事务日志，原因是旧的“sender_id == 0 收集 all 日志”规则不适用于增量通道。[#71992](https://github.com/StarRocks/starrocks/pull/71992)
- 当另一个线程在 profile 序列化期间重置计数器的最小/最大值时，`RuntimeProfile::to_thrift()` 可能会导致 BE 以 `std::bad_optional_access` 崩溃。[#72904](https://github.com/StarRocks/starrocks/pull/72904)
- 当一方提供空值时，Flat JSON 合并结果出现不一致。[#72973](https://github.com/StarRocks/starrocks/pull/72973)
- 当用户在 `PROPERTIES` 中显式指定 `format-version` 时，针对 Iceberg 表执行 `CREATE TABLE` 会因“Multiple entries with same key: format-version”而失败。[#72828](https://github.com/StarRocks/starrocks/pull/72828)
- `CompactionScheduler.startCompaction` 锁的作用范围会在单表关键操作期间持有整个数据库级别的 READ 锁，从而阻塞同一数据库中其他表上的并发 DDL 操作。现已改为在 DB 上使用 IS，在目标表上使用 READ。[#72178](https://github.com/StarRocks/starrocks/pull/72178)
- `StarMgrMetaSyncer.syncTableMetaInternal` 和 `syncTableColocationInfo` 在外部 StarOS RPC 调用期间持有 DB READ/WRITE 锁，导致在每次 RPC 调用期间，该数据库中所有表上的 CREATE/DROP/ALTER/RENAME 都被冻结。[#72108](https://github.com/StarRocks/starrocks/pull/72108)
- `StarMgrMetaSyncer.getAllPartitionShardGroupId` 在对 all cloud 内表及物理分区进行完整遍历时持有 DB READ 锁，导致在大型 catalog 下等待 DB 写锁的 FE 线程发生阻塞。[#71614](https://github.com/StarRocks/starrocks/pull/71614)
- `getTableNamesViewWithLock` 中存在冗余的 DB READ 锁。其底层的 `nameToTable` 本身就是一个 `ConcurrentHashMap`，因此外层加锁除了增加争用之外没有带来正确性上的好处。[#72042](https://github.com/StarRocks/starrocks/pull/72042)
- 只读的 `/api/{db}/{table}/_count` REST 接口中存在一个 DB WRITE 锁，而该锁对于计算 `proximateRowCount()` 来说是不必要的。[#72053](https://github.com/StarRocks/starrocks/pull/72053)
- 由分区版本号缺口导致的批量发布死锁，该缺口是由 tablet 拆分、schema change 以及 alter 任务等操作通过推进 `nextVersion` 而占用、却没有对应发布所导致的。[#71483](https://github.com/StarRocks/starrocks/pull/71483)
- 存算一体模式下，在为 rowset 元数据预热 LRU 缓存时，若缓存已满会出现死锁。[#71459](https://github.com/StarRocks/starrocks/pull/71459)
- 由于消费者注册与完成信号通知之间的顺序不正确，`PipelineTimerTask` 可能会一直停留在 `waitUtilFinished` 状态。[#72058](https://github.com/StarRocks/starrocks/pull/72058)
- `ConnectorSinkPassthroughExchanger::accept` 中存在条件竞争，由于对 `_writer_count` 的越界向量访问导致 BE 发生 SIGSEGV 崩溃。[#71848](https://github.com/StarRocks/starrocks/pull/71848)
- `LoadChannel::get_load_replica_status` 中存在 use-after-free 问题，由临时 `shared_ptr` 被析构引起。[#71843](https://github.com/StarRocks/starrocks/pull/71843)
- 由于异步 RPC 回调处理中缺少引用计数递增，Information Schema sink 中存在 use-after-free 问题。[#71513](https://github.com/StarRocks/starrocks/pull/71513)
- 由于对 decimal 值宽度处理不当，导致 `reverse(DecimalV3)` 中出现 BE 崩溃。[#71834](https://github.com/StarRocks/starrocks/pull/71834)
- 当 `UNNEST` 生成的列中定义表达式携带了 ARRAY 类型时，会导致 BE 崩溃，因为该类型与下游全局字典生成不兼容。[#72027](https://github.com/StarRocks/starrocks/pull/72027)
- 创建 Iceberg 外部表时，如果 transform 参数顺序无效（例如 `bucket(4, region)`），FE 会出现 NPE；现在 FE 会返回正常的解析器错误。[#71917](https://github.com/StarRocks/starrocks/pull/71917)
- 当针对某张表的首次查询未请求统计信息时（例如 `SELECT *`），Iceberg manifest 数据文件缓存条目会缺失列统计信息。[#71913](https://github.com/StarRocks/starrocks/pull/71913)
- 当表按 `bucket(col, N)` 分区时，Iceberg min/max 优化会被静默跳过，原因是 `PruneHDFSScanColumnRule` 注入了一个占位符生成列。[#71863](https://github.com/StarRocks/starrocks/pull/71863)
- `AggregateJoinPushDownRule` 在重写基于 Iceberg 基表的物化视图时会失败，原因是比较的是 `Table.getId()` 而非标识本身，而 connector-table id 可能会在计划重建过程中发生变化。[#71856](https://github.com/StarRocks/starrocks/pull/71856)
- 当 metastore 列出的某个分区在文件系统上的位置已不存在时，INSERT OVERWRITE 到 Hive 动态分区会失败；现在会在提交前先创建缺失的分区目录。[#71810](https://github.com/StarRocks/starrocks/pull/71810)
- 当 Arrow 返回字典类型的列（包括嵌套在数组、结构体和映射内部的字典）时，会导致 Parquet 扫描器失败（`Illegal converting from arrow type(dictionary) ...`）。[#71855](https://github.com/StarRocks/starrocks/pull/71855)
- 在 `ColocatedBackendSelector.Assignment` 的增量批次之间，来自早期批次的过期扫描范围会持续存在，导致文件被重新部署和重新扫描。[#71789](https://github.com/StarRocks/starrocks/pull/71789)
- 在对 Exchange shuffle 列进行裁剪后，`PruneShuffleColumnRule` 未能更新 Join 的 `outputProperty`，导致下游分布不正确。[#72003](https://github.com/StarRocks/starrocks/pull/72003)
- 在多阶段物化视图重写的第一阶段，如果 `PushDownJoinOnExpressionToChildProject` 被禁用，由于缺少 project 节点会导致 shuffle 分布不正确。[#71075](https://github.com/StarRocks/starrocks/pull/71075)
- 当谓词归一化导致同一个标量子查询占位符出现多次时，`ReplaceSubqueryRewriteRule` 中会出现重复的 `Apply` 附加项。[#71155](https://github.com/StarRocks/starrocks/pull/71155)
- `EventScheduler` 中存在短路问题，已完成的 Join probe 可能会阻止 pipeline 转换到 finished 状态。[#71740](https://github.com/StarRocks/starrocks/pull/71740)
- 通过 `aws.s3.iam_role_arn` 配置的 AWS assume-role 未应用到 JNI 扫描器（RCFile / Avro / SequenceFile / Hudi），导致出现 S3 403 错误。[#71422](https://github.com/StarRocks/starrocks/pull/71422)
- 由于日期字面量与 Oracle NLS 格式不匹配，Oracle JDBC 谓词下推会生成无效的 SQL；现在字面量会以 `date '...'` 形式输出。[#71412](https://github.com/StarRocks/starrocks/pull/71412)
- 在存算分离模式下，Follower FE 会将 DDL 转发给 Leader，但只等待 FE journal 重放，未等待 StarMgr journal，导致建表后立即执行的查询出现 “no queryable replica” 错误。[#71263](https://github.com/StarRocks/starrocks/pull/71263)
- Primary Key tablet 的 `get_tablet_stats` 会针对每个 segment 通过 `get_del_vec_in_meta()` 重复加载整个 `TabletMetadata`。[#71672](https://github.com/StarRocks/starrocks/pull/71672)
- Arrow Flight 中存在一个问题，当返回空结果集时，由于输出了占位符名称而非实际 schema，导致列名显示为 `r`。[#71534](https://github.com/StarRocks/starrocks/pull/71534)
- 在调整 CLONE 线程池大小时，`parallel_clone_task_per_path` 的更新未包含存储路径数量。[#71484](https://github.com/StarRocks/starrocks/pull/71484)
- 资源组用户分类器会拒绝以数字开头的用户名，而 `CREATE USER` 对此是允许的。分类器现在使用与 `CREATE USER` 相同的校验规则。[#71470](https://github.com/StarRocks/starrocks/pull/71470)
- 当 `isRegistered()` 为 false 时，`HttpServerHandler.channelInactive` 会跳过 `unregisterConnection`，导致早期失败请求的连接映射条目发生泄漏。[#72006](https://github.com/StarRocks/starrocks/pull/72006)
- Java UDF 的 JNI 调用（`NewObject`、`NewArray`、`NewStringUTF` 等）未检查异常或 null 返回值，导致出现静默失败或未定义行为。[#71734](https://github.com/StarRocks/starrocks/pull/71734)
- `be_tablets.DATA_SIZE` 报告的是 `total_disk_size`（包括 rowset 内嵌索引以及 lake PK tablet 的持久化索引），而不是 rowset 列数据字节数。[#70735](https://github.com/StarRocks/starrocks/pull/70735)
- 即使没有需要删除的分片，`StarMgrMetaSyncer` 仍会打印出干扰性的 “Failed to batch drop tablets” 警告。[#72209](https://github.com/StarRocks/starrocks/pull/72209)
- CVE-2026-42198（pgjdbc）和 CVE-2026-5598（BouncyCastle）：将 `org.postgresql:postgresql` 升级到 42.7.11，将 BouncyCastle 升级到 1.84。[#72797](https://github.com/StarRocks/starrocks/pull/72797)
- netty 中的 CVE：将 netty 升级到 4.1.133.Final。[#72905](https://github.com/StarRocks/starrocks/pull/72905)
- 通过升级 broker 中的 netty / jetty / awssdk / jackson 依赖，清理了 broker 的 CVE 问题。[#72184](https://github.com/StarRocks/starrocks/pull/72184)
- 将 jetty-http 升级到 9.4.58.v20250814，以修复此前 jetty-http 版本中已知的 CVE。[#71762](https://github.com/StarRocks/starrocks/pull/71762)
- 由于 jetty 9.x 已经 EOL 且上游未发布修复，暂时屏蔽了 CVE-2026-2332 以解除构建阻塞。[#71914](https://github.com/StarRocks/starrocks/pull/71914)

## 4.0.9 {/* #409 */}

发布日期：2026 年 4 月 16 日

### 行为变更 {/* #behavior-changes-7 */}

- 当 VARBINARY 列出现在嵌套类型（ARRAY、MAP 或 STRUCT）内部时，StarRocks 现在会正确地在 MySQL 结果集中以二进制格式对这些值进行编码。此前会直接输出原始字节，这可能会破坏文本协议对 null 字节或不可打印字符的解析。此变更可能会影响处理嵌套类型内 VARBINARY 数据的下游客户端或工具。[#71346](https://github.com/StarRocks/starrocks/pull/71346)
- 当遇到不可重试的错误时（例如某一行导致超出 Primary Key 大小限制），Routine Load 作业现在会自动暂停。此前由于此类错误未被 FE 事务状态处理器识别为不可重试，作业会无限重试。[#71161](https://github.com/StarRocks/starrocks/pull/71161)
- `SHOW CREATE TABLE` 和 `DESC` 语句现在会显示 Paimon 外部表的 Primary Key 列。[#70535](https://github.com/StarRocks/starrocks/pull/70535)
- 存算分离 tablet 元数据获取操作（例如 `get_tablet_stats` 和 `get_tablet_metadatas`）现在使用专用线程池，而不是共享的 `UPDATE_TABLET_META_INFO` 线程池。这可以防止元数据获取竞争影响修复及其他任务。新线程池的大小可以通过新增的 BE 参数进行配置。[#70492](https://github.com/StarRocks/starrocks/pull/70492)

### 功能优化 {/* #improvements-8 */}

- 新增会话变量以控制 MySQL 协议响应中 VARBINARY 值的编码行为，从而对客户端连接中的二进制结果编码提供精细化控制。[#71415](https://github.com/StarRocks/starrocks/pull/71415)
- 在集群快照中新增了 `snapshot_meta.json` 标记文件，以支持在快照恢复前进行完整性校验。[#71209](https://github.com/StarRocks/starrocks/pull/71209)
- 为 `WarehouseManager` 中被静默吞掉的异常新增了警告日志，以提升对静默失败的可观测性。[#71215](https://github.com/StarRocks/starrocks/pull/71215)
- 为 Iceberg 元数据表查询新增了指标，以支持性能监控与诊断。[#70825](https://github.com/StarRocks/starrocks/pull/70825)
- `regexp_replace()` 函数现在支持在 FE 查询规划阶段进行常量折叠，从而降低带有常量字符串参数的查询的规划开销。[#70804](https://github.com/StarRocks/starrocks/pull/70804)
- 为 Iceberg 时间旅行查询新增了分类指标，以改善监控与性能分析。[#70788](https://github.com/StarRocks/starrocks/pull/70788)
- 在更新 Compaction 被挂起时新增了日志输出，提升了对 Compaction 生命周期的可见性。[#70538](https://github.com/StarRocks/starrocks/pull/70538)
- `SHOW COLUMNS` 现在会返回 PostgreSQL 外部表的列注释。[#70520](https://github.com/StarRocks/starrocks/pull/70520)
- 新增支持在查询出现异常时转储查询执行计划，提升运行时失败的可诊断性。[#70387](https://github.com/StarRocks/starrocks/pull/70387)
- DDL 操作期间的 tablet 删除现在以批处理方式进行，从而减少了对存算分离元数据的写锁竞争。[#70052](https://github.com/StarRocks/starrocks/pull/70052)
- 为处于错误状态、无法通过常规方式删除的同步物化视图新增了强制删除恢复机制。[#70029](https://github.com/StarRocks/starrocks/pull/70029)

### 问题修复 {/* #bug-fixes-8 */}

修复了以下问题：

- 修复了 Profile 中的 `START_TIME` 和 `END_TIME` 未按会话时区显示的问题。[#71429](https://github.com/StarRocks/starrocks/pull/71429)
- 修复了在处理 CASE-WHEN/IF 表达式时，`PushDownAggregateRewriter` 中存在的共享对象变更 bug，该 bug 可能导致查询结果不正确。[#71309](https://github.com/StarRocks/starrocks/pull/71309)
- 修复了 `ThreadPool::do_submit` 中在线程创建失败时触发的释放后使用（use-after-free）bug。[#71276](https://github.com/StarRocks/starrocks/pull/71276)
- 修复了 `information_schema.tables` 在等值谓词中未正确转义特殊字符，导致结果不正确的问题。[#71273](https://github.com/StarRocks/starrocks/pull/71273)
- 修复了物化视图变为不活跃状态后，物化视图调度器仍继续运行的问题。[#71265](https://github.com/StarRocks/starrocks/pull/71265)
- 修复了在并发 ALTER 任务间 `UpdateTabletSchemaTask` 中的任务签名冲突问题，该问题可能导致表结构更新任务被跳过。[#71242](https://github.com/StarRocks/starrocks/pull/71242)
- 修复了行数估算对仅包含 MCV（最常见值）条目的直方图产生 NaN 值的问题。[#71241](https://github.com/StarRocks/starrocks/pull/71241)
- 修复了 AWS SDK 集成中缺少 AWS S3 Transfer Manager 依赖的问题。[#71230](https://github.com/StarRocks/starrocks/pull/71230)
- 修复了 `TaskManager` 调度器回调未校验当前节点是否为 Leader 的问题，该问题可能导致在 Follower 节点上重复执行任务。[#71156](https://github.com/StarRocks/starrocks/pull/71156)
- 修复了在 Leader 转发请求完成后未清除 `ConnectContext` 信息，导致线程局部上下文污染的问题。[#71141](https://github.com/StarRocks/starrocks/pull/71141)
- 修复了短路点查询中缺少分区谓词，导致查询结果不正确的问题。[#71124](https://github.com/StarRocks/starrocks/pull/71124)
- 修复了在 Stream Load 或 Broker Load 过程中，如果生成列表达式所引用的列在导入表结构中缺失，分析生成列时出现空指针异常（NullPointerException）的问题。[#71116](https://github.com/StarRocks/starrocks/pull/71116)
- 修复了并行 Segment 和 rowset 加载的错误处理路径中存在的释放后使用（use-after-free）bug。[#71083](https://github.com/StarRocks/starrocks/pull/71083)
- 修复了在同一发布批次中写操作先于 Compaction 执行时，残留 delvec 孤立条目的问题。[#71049](https://github.com/StarRocks/starrocks/pull/71049)
- 修复了在内部检查查询进度时，查询通过 HTTP 环回出现在 `current_queries` 结果中的问题。[#71032](https://github.com/StarRocks/starrocks/pull/71032)
- CVE-2026-33870 和 CVE-2026-33871。[#71017](https://github.com/StarRocks/starrocks/pull/71017)
- 修复了 `SharedDataStorageVolumeMgr` 中的读锁泄漏问题。[#70987](https://github.com/StarRocks/starrocks/pull/70987)
- 修复了 `locate()` 函数的输入列和结果列在 BinaryColumns 内部共享同一个 NullColumn 引用，导致结果不正确的问题。[#70957](https://github.com/StarRocks/starrocks/pull/70957)
- 修复了在存算一体模式下执行 ALTER 操作时，错误地应用了安全存算分离删除检查的问题。[#70934](https://github.com/StarRocks/starrocks/pull/70934)
- 修复了 `_all_global_rf_ready_or_timeout` 中的一个竞态条件，该问题可能导致全局运行时过滤器无法正确应用。[#70920](https://github.com/StarRocks/starrocks/pull/70920)
- 修复了 `ACCUMULATED` 指标宏中的 int32 溢出问题，该问题会导致指标值静默溢出。[#70889](https://github.com/StarRocks/starrocks/pull/70889)
- 修复了字典编码的合并 GROUP BY 查询中聚合结果不正确的问题。[#70866](https://github.com/StarRocks/starrocks/pull/70866)
- CVE-2025-54920。[#70862](https://github.com/StarRocks/starrocks/pull/70862)
- 修复了在 `set_finishing` 过程中由于哈希表状态处理不当，导致聚合中间结果落盘时可能出现数据丢失的问题。[#70851](https://github.com/StarRocks/starrocks/pull/70851)
- 修复了在禁用 `proxy_pass_request_body` 时，`content-length` 头未被重置的问题。[#70821](https://github.com/StarRocks/starrocks/pull/70821)
- 修复了一个问题：导入操作的 spill 目录是在对象析构函数中被清理的，而不是在 `DeltaWriter::close()` 期间清理，这可能导致 spill 数据被提前删除。[#70778](https://github.com/StarRocks/starrocks/pull/70778)
- 修复了一个问题：来自 `FILES()` 的 `INSERT INTO ... BY NAME` 没有正确下推部分列集的 schema。[#70774](https://github.com/StarRocks/starrocks/pull/70774)
- 修复了一个问题：connector scan 节点在查询重试时没有重置扫描范围源，导致重试后结果不正确。[#70762](https://github.com/StarRocks/starrocks/pull/70762)
- 修复了主键模型 tablet 在以 A→B→A 形式进行磁盘重迁移时，由于 GC 竞争导致的潜在 rowset 元数据丢失问题。[#70727](https://github.com/StarRocks/starrocks/pull/70727)
- 修复了一个问题：查询范围的 warehouse hint 在 `ConnectContext` 中泄漏了 `ComputeResource` 对象，可能影响同一连接上的后续查询。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- 修复了一个问题：`MySqlScanNode` 和 `JDBCScanNode` 中的冗余连接条件导致 BE 出现与 `VectorizedInPredicate` 类型不匹配相关的错误。[#70694](https://github.com/StarRocks/starrocks/pull/70694)
- 修复了 Ubuntu 运行环境中缺少 `libssl-dev` 依赖的问题。[#70688](https://github.com/StarRocks/starrocks/pull/70688)
- 修复了一个问题：Iceberg manifest 缓存的完整性在读取时未被校验，导致缓存部分填充时扫描结果不正确。[#70675](https://github.com/StarRocks/starrocks/pull/70675)
- 修复了 `_tablet_multi_get_rpc` 中重复的闭包引用，该问题可能导致 use-after-free。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- 修复了 Iceberg `ManifestReader` 中部分 manifest 缓存写入可能导致缓存条目不完整和扫描行为不正确的问题。[#70652](https://github.com/StarRocks/starrocks/pull/70652)
- 修复了在处理包含 null 字面量元素的数组时，`array_map()` 发生崩溃的问题。[#70629](https://github.com/StarRocks/starrocks/pull/70629)
- 修复了在处理大输入时 `to_base64()` 函数发生栈溢出的问题。[#70623](https://github.com/StarRocks/starrocks/pull/70623)
- 修复了一个问题：来自 `FILES()` 的 `INSERT INTO ... BY NAME` 使用了基于位置的列映射而不是基于名称的映射，导致数据被写入错误的列。[#70622](https://github.com/StarRocks/starrocks/pull/70622)
- 修复了一个问题：`NOT NULL` 约束被错误地下推到从 `FILES()` 推断出的 schema 中，导致可为空列的导入失败。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- 修复了精确的外部物化视图刷新在类似 Iceberg 的 connector 下未能正确回退的问题。[#70589](https://github.com/StarRocks/starrocks/pull/70589)
- 修复了在构造部分 tablet schema 时出现的 `num_short_key_columns` 不匹配问题，该问题可能导致数据读取错误。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- 修复了在 `MaskMergeIterator` 中子迭代器耗尽时发生 BE 崩溃的问题。[#70539](https://github.com/StarRocks/starrocks/pull/70539)
- 修复了一个问题：物化视图刷新任务会反复刷新其对应的 Iceberg 快照已过期的分区。[#70523](https://github.com/StarRocks/starrocks/pull/70523)
- 修复了无法设置 starlet 配置参数的问题。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- 修复了一个问题：无锁物化视图改写路径错误地回退到了实时元数据，导致改写行为不一致。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- 修复了 `JoinHashTable::merge_ht` 中的一个问题：针对基于表达式的 JOIN 键列未跳过虚拟行，导致 JOIN 结果不正确。[#70465](https://github.com/StarRocks/starrocks/pull/70465)
- 修复了 `InformationFunction` 中的一个不正确的相等性比较问题，该问题可能在某些查询中产生错误结果。[#70464](https://github.com/StarRocks/starrocks/pull/70464)
- 修复了 `__iceberg_transform_bucket` 内部函数中的列类型不匹配问题。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- 修复了一个问题：当 Iceberg 快照时间戳非单调递增时，Iceberg 物化视图刷新失败。[#70382](https://github.com/StarRocks/starrocks/pull/70382)
- 修复了一个问题：用户身份验证凭据在审计日志和 SQL 脱敏输出中被暴露。[#70360](https://github.com/StarRocks/starrocks/pull/70360)
- 修复了在启用物理切分的情况下扫描空 tablet 时发生 CN 崩溃的问题。[#70281](https://github.com/StarRocks/starrocks/pull/70281)
- 修复了一个问题：在查询优化过程中消除冗余的 CAST 后，VARCHAR 列长度未被保留。[#70269](https://github.com/StarRocks/starrocks/pull/70269)
- 修复了一个问题：brpc 连接重试逻辑未能正确处理被包装的 `NoSuchElementException`，导致重试后连接失败。[#70203](https://github.com/StarRocks/starrocks/pull/70203)
- 修复了一个问题：在统计信息估算过程中未保留外连接列的空值比例，导致查询计划欠佳。[#70144](https://github.com/StarRocks/starrocks/pull/70144)
- 修复了在 poller 线程上运行的 connector sink 操作中的内存跟踪器泄漏问题。[#70121](https://github.com/StarRocks/starrocks/pull/70121)

## 4.0.8 {/* #408 */}

发布日期：2026 年 3 月 25 日

### 行为变更 {/* #behavior-changes-8 */}

- 改进了 `sql_mode` 的处理方式：当设置了 `DIVISION_BY_ZERO` 或 `FAIL_PARSE_DATE` 模式时，`str_to_date`/`str2date` 中的除零和日期解析失败现在会返回错误，而不是被静默忽略。[#70004](https://github.com/StarRocks/starrocks/pull/70004)
- 当 `sql_mode` 设置为 `FORBID_INVALID_DATE` 时，`INSERT VALUES` 子句中的无效日期现在会被正确拒绝，而不是被绕过。[#69803](https://github.com/StarRocks/starrocks/pull/69803)
- 表达式分区生成列现在会在 `DESC` 和 `SHOW CREATE TABLE` 的输出中被隐藏。[#69793](https://github.com/StarRocks/starrocks/pull/69793)
- 审计日志中不再包含客户端 ID。[#69383](https://github.com/StarRocks/starrocks/pull/69383)

### 功能优化 {/* #improvements-9 */}

- 新增配置项 `local_exchange_buffer_mem_limit_per_driver`，用于将本地交换缓冲区大小限制为 `dop * local_exchange_buffer_mem_limit_per_driver`。[#70393](https://github.com/StarRocks/starrocks/pull/70393)
- 在 `check_missing_files` 中缓存了跨版本的文件存在性检查结果，以减少冗余的存储 I/O。[#70364](https://github.com/StarRocks/starrocks/pull/70364)
- 当 `desc_hint_split_range` 设置为 ≤ 0 时，允许为降序 TopN 运行时过滤器禁用拆分和反向扫描范围。[#70307](https://github.com/StarRocks/starrocks/pull/70307)
- 在 Trino 方言中为 `INSERT` 语句添加了 `EXPLAIN` 和 `EXPLAIN ANALYZE` 支持。[#70174](https://github.com/StarRocks/starrocks/pull/70174)
- 优化了存在 position deletes 时的 Iceberg 读取性能。[#69717](https://github.com/StarRocks/starrocks/pull/69717)
- 优化了基于分布键的物化视图最佳选择策略，以提高物化视图选择的准确性。[#69679](https://github.com/StarRocks/starrocks/pull/69679)

### 问题修复 {/* #bug-fixes-9 */}

修复了以下问题：

- JDBC MySQL 下推对不支持的 cast 操作失败的问题。[#70415](https://github.com/StarRocks/starrocks/pull/70415)
- 物化视图刷新中的类型不匹配问题。新增 `mv_refresh_force_partition_type` 配置项，用于在物化视图刷新时强制指定分区类型。[#70381](https://github.com/StarRocks/starrocks/pull/70381)
- 从备份恢复时 `dataVersion` 未被正确设置的问题。[#70373](https://github.com/StarRocks/starrocks/pull/70373)
- 物化视图刷新任务中分区名称重复的问题。[#70354](https://github.com/StarRocks/starrocks/pull/70354)
- SLF4J 参数化日志使用字符串拼接而非占位符参数导致的不正确问题。[#70330](https://github.com/StarRocks/starrocks/pull/70330)
- 创建 Hive 表时未设置注释的问题。[#70318](https://github.com/StarRocks/starrocks/pull/70318)
- `FileSystemExpirationChecker` 在 HDFS 关闭操作缓慢时阻塞的问题。[#70311](https://github.com/StarRocks/starrocks/pull/70311)
- `OlapTableSink` 中分布列校验未在不同分区间应用的问题。[#70310](https://github.com/StarRocks/starrocks/pull/70310)
- double 类型加法溢出时，常量折叠产生 INF 而非报错的问题。[#70309](https://github.com/StarRocks/starrocks/pull/70309)
- Iceberg 建表时的拼写错误：使用了字段 `common` 而非 `comment`。[#70267](https://github.com/StarRocks/starrocks/pull/70267)
- 在某些场景下 Root 用户未绕过 all Ranger 权限检查的问题。[#70254](https://github.com/StarRocks/starrocks/pull/70254)
- 数据摄取期间 `query_pool` 内存跟踪器变为负值的问题。[#70228](https://github.com/StarRocks/starrocks/pull/70228)
- `AuditEventProcessor` 线程因 `OutOfMemoryException` 而退出的问题。[#70206](https://github.com/StarRocks/starrocks/pull/70206)
- `SplitTopNRule` 未正确应用分区裁剪的问题。[#70154](https://github.com/StarRocks/starrocks/pull/70154)
- schema change 发布期间 `cal_new_base_version` 中越界访问的问题。[#70132](https://github.com/StarRocks/starrocks/pull/70132)
- 物化视图改写忽略基表中已删除分区的问题。[#70130](https://github.com/StarRocks/starrocks/pull/70130)
- 边界比较中类型不匹配导致的意外分区谓词裁剪问题。[#70097](https://github.com/StarRocks/starrocks/pull/70097)
- `str_to_date` 在 BE 运行时丢失微秒精度的问题。[#70068](https://github.com/StarRocks/starrocks/pull/70068)
- `set_callback_function` 中 JOIN 落盘过程崩溃的问题。[#70030](https://github.com/StarRocks/starrocks/pull/70030)
- `gcs-connector` 升级到 3.0.13 版本后 Broker Load GCS 认证失败的问题。[#70012](https://github.com/StarRocks/starrocks/pull/70012)
- 从 bthread 上下文调用 `DeltaWriter::close()` 时发生 DCHECK 失败的问题。[#69960](https://github.com/StarRocks/starrocks/pull/69960)
- `AsyncDeltaWriter` 关闭/结束生命周期中释放后使用的竞态条件问题。[#69940](https://github.com/StarRocks/starrocks/pull/69940)
- 竞态条件导致写事务编辑日志条目丢失的问题。[#69899](https://github.com/StarRocks/starrocks/pull/69899)
- 已知的 CVE 漏洞。[#69863](https://github.com/StarRocks/starrocks/pull/69863)
- Follower FE 在 `changeCatalogDb` 中未等待日志重放完成的问题。[#69834](https://github.com/StarRocks/starrocks/pull/69834)
- `LIKE` 在使用反斜杠转义序列时模式匹配不正确的问题。[#69775](https://github.com/StarRocks/starrocks/pull/69775)
- 重命名分区列后表达式分析失败的问题。[#69771](https://github.com/StarRocks/starrocks/pull/69771)
- `AsyncDeltaWriter::close` 中释放后使用导致崩溃的问题。[#69770](https://github.com/StarRocks/starrocks/pull/69770)
- 本地分区 TopN 执行中崩溃的问题。[#69752](https://github.com/StarRocks/starrocks/pull/69752)
- 由 `Partition.hasStorageData` 导致 `PartitionColumnMinMaxRewriteRule` 行为不正确的问题。[#69751](https://github.com/StarRocks/starrocks/pull/69751)
- 文件 sink 输出文件名中 CSV 压缩后缀重复的问题。[#69749](https://github.com/StarRocks/starrocks/pull/69749)
- `lake_capture_tablet_and_rowsets` 未受实验性配置开关控制的问题。[#69748](https://github.com/StarRocks/starrocks/pull/69748)
- 存在影子分区时分区最小值裁剪不正确的问题。[#69641](https://github.com/StarRocks/starrocks/pull/69641)
- 当方法参数使用泛型类型时 Java UDTF/UDAF 崩溃的问题。[#69197](https://github.com/StarRocks/starrocks/pull/69197)
- 查询计划完成后未释放的单次查询元数据，导致并发查询执行期间 FE 发生 OOM。[#68444](https://github.com/StarRocks/starrocks/pull/68444)
- 查询范围的 warehouse hint 在 `ComputeResource` 中泄漏到 `ConnectContext`。[#70706](https://github.com/StarRocks/starrocks/pull/70706)
- 无锁物化视图改写错误地回退到实时元数据。[#70475](https://github.com/StarRocks/starrocks/pull/70475)
- `_tablet_multi_get_rpc` 中存在重复的闭包引用。[#70657](https://github.com/StarRocks/starrocks/pull/70657)
- `ReplaceColumnRefRewriter` 中出现无限递归。[#66974](https://github.com/StarRocks/starrocks/pull/66974)
- `NOT NULL` 约束被错误地下推到 `FILES()` 表函数模式。[#70621](https://github.com/StarRocks/starrocks/pull/70621)
- 部分 tablet 模式中 `num_short_key_columns` 不匹配。[#70586](https://github.com/StarRocks/starrocks/pull/70586)
- 存算分离集群中 `COLUMN_UPSERT_MODE` 校验和错误。[#65320](https://github.com/StarRocks/starrocks/pull/65320)
- `__iceberg_transform_bucket` 的列类型不匹配。[#70443](https://github.com/StarRocks/starrocks/pull/70443)
- Starlet 配置项不生效。[#70482](https://github.com/StarRocks/starrocks/pull/70482)
- 部分列更新中由列模式切换为行模式时，DCG 数据未被正确读取。[#61529](https://github.com/StarRocks/starrocks/pull/61529)

## 4.0.7 {/* #407 */}

发布日期：2026 年 3 月 12 日

### 行为变更 {/* #behavior-change */}

- 禁止基于 Iceberg 视图创建物化视图。[#69471](https://github.com/StarRocks/starrocks/pull/69471)
- 修复了多语句 Stream Load 事务行为不一致的问题。[#68542](https://github.com/StarRocks/starrocks/pull/68542)

### 功能优化 {/* #improvements-10 */}

- 为 Publish 阶段的 `LakePersistentIndex` 增加了细粒度的 trace 计数器。[#69640](https://github.com/StarRocks/starrocks/pull/69640)
- 当 `LakePersistentIndex` 中重建行数超过阈值时，触发提前 flush。[#69698](https://github.com/StarRocks/starrocks/pull/69698)
- 为 `meta_tool` 新增了 `dump_lake_persistent_index_sst` 操作。[#69682](https://github.com/StarRocks/starrocks/pull/69682)
- 改进了 `REPAIR TABLE` 功能及 `SHOW TABLET` 状态展示。[#69656](https://github.com/StarRocks/starrocks/pull/69656)
- 支持为 cloud 内表使用 `ADMIN SHOW TABLET STATUS`。[#69616](https://github.com/StarRocks/starrocks/pull/69616)
- 将 `hadoop-client` 从 3.4.2 升级到 3.4.3。[#69503](https://github.com/StarRocks/starrocks/pull/69503)
- 防止反序列化不匹配时发生崩溃。[#69481](https://github.com/StarRocks/starrocks/pull/69481)
- 查询 `information_schema.loads` 时将谓词下推到 FE。[#69472](https://github.com/StarRocks/starrocks/pull/69472)
- 优化了物化视图刷新 TaskRuns 所展示的 SQL。[#69437](https://github.com/StarRocks/starrocks/pull/69437)
- 启用授予凭证（vended credentials）时，绕过 `CachingIcebergCatalog` 中的缓存。[#69434](https://github.com/StarRocks/starrocks/pull/69434)
- 在 `canTxnFinished` 中使用带超时的 `tryLock`，以降低锁争用。[#69427](https://github.com/StarRocks/starrocks/pull/69427)
- 新增了一个全局只读变量 `@@run_mode`。[#69247](https://github.com/StarRocks/starrocks/pull/69247)
- 在 `DeltaLakeMetastore` 中使用 Estimator 估算缓存条目权重。[#69244](https://github.com/StarRocks/starrocks/pull/69244)
- 为 AWS Glue `GetDatabases` API 增加了资源共享类型支持。[#69056](https://github.com/StarRocks/starrocks/pull/69056)
- 从包含 `convert_tz` 的标量子查询中提取范围谓词。[#69055](https://github.com/StarRocks/starrocks/pull/69055)
- 新增了 ByteBuffer Estimator。[#69042](https://github.com/StarRocks/starrocks/pull/69042)
- 支持在存算分离集群中为 Lake DeltaWriter 实现快速取消。[#68877](https://github.com/StarRocks/starrocks/pull/68877)
- 支持为随机分布表添加物理分区的接口。[#68503](https://github.com/StarRocks/starrocks/pull/68503)
- 将 SQL 事务置于会话变量 `enable_sql_transaction`（默认值：true）的控制之下。[#63535](https://github.com/StarRocks/starrocks/pull/63535)
- 在查询外部表时增加了分区扫描数量限制。[#68480](https://github.com/StarRocks/starrocks/pull/68480)

### 问题修复 {/* #bug-fixes-10 */}

修复了以下问题：

- 资源繁忙时指标 `g_publish_version_failed_tasks` 的值不正确。[#69526](https://github.com/StarRocks/starrocks/pull/69526)
- 快照过期时 `IcebergCatalog.getPartitionLastUpdatedTime` 中出现 NPE。[#68925](https://github.com/StarRocks/starrocks/pull/68925)
- 从 bthread 上下文调用时 `DeltaWriter::close()` 出现 DCHECK 失败。[#70057](https://github.com/StarRocks/starrocks/pull/70057)
- 多个释放后使用（use-after-free）问题。[#69968](https://github.com/StarRocks/starrocks/pull/69968)
- AsyncDeltaWriter 关闭/完成生命周期中存在释放后使用竞争问题。[#69961](https://github.com/StarRocks/starrocks/pull/69961)
- PK SST 表的损坏缓存未被清除。[#69693](https://github.com/StarRocks/starrocks/pull/69693)
- `AsyncFlushOutputStream` 存在释放后使用问题。[#69688](https://github.com/StarRocks/starrocks/pull/69688)
- `disableRecoverPartitionWithSameName` 中存在保留时钟重置问题和扫描不完整问题。[#69677](https://github.com/StarRocks/starrocks/pull/69677)
- 反序列化后 `StreamLoadMultiStmtTask.cancelAfterRestart` 中出现 NPE。[#69662](https://github.com/StarRocks/starrocks/pull/69662)
- `SchemaBeTabletsScanner` 的逻辑错误导致不必要的 RPC 和元数据查询。[#69645](https://github.com/StarRocks/starrocks/pull/69645)
- 优雅退出导致不同事务发布相同版本。[#69639](https://github.com/StarRocks/starrocks/pull/69639)
- 当主键索引中包含指向已经被 Compaction 的 rowset 的陈旧条目时，`TabletUpdates::get_column_values` 发生 SIGSEGV 崩溃。[#69617](https://github.com/StarRocks/starrocks/pull/69617)
- `KILL ANALYZE` 无法停止 `ANALYZE TABLE` 任务。[#69592](https://github.com/StarRocks/starrocks/pull/69592)
- 由于未捕获 RowGroupWriter 的 all 异常而导致行为异常。[#69568](https://github.com/StarRocks/starrocks/pull/69568)
- 修改物化视图所属的 warehouse 后，TaskRun 的 warehouse 显示出现问题。[#69567](https://github.com/StarRocks/starrocks/pull/69567)
- 聚合表和更新表执行 schema change 后，排序键未包含新增加的主键列。[#69529](https://github.com/StarRocks/starrocks/pull/69529)
- `isInternalCancelError` 使用 `equals` 引发的问题。[#69523](https://github.com/StarRocks/starrocks/pull/69523)
- `ALTER MATERIALIZED VIEW` 之后出现 TaskManager 调度错误。[#69504](https://github.com/StarRocks/starrocks/pull/69504)
- 由于未捕获 `ParquetFileWriter::close` 的 all 异常，可能导致 Pipeline 被阻塞或崩溃。[#69492](https://github.com/StarRocks/starrocks/pull/69492)
- 分区表的物化视图强制刷新存在问题。[#69488](https://github.com/StarRocks/starrocks/pull/69488)
- 某些写入器未能刷新数据时返回了错误的状态。[#69473](https://github.com/StarRocks/starrocks/pull/69473)
- 主键 tablet 被移至回收站时，rowset 文件被删除。[#69438](https://github.com/StarRocks/starrocks/pull/69438)
- 当自动分区的范围被现有合并分区包含时，出现 INSERT 失败。[#69429](https://github.com/StarRocks/starrocks/pull/69429)
- FE leader 和 follower 之间的物化视图 tablet 元数据不一致。[#69428](https://github.com/StarRocks/starrocks/pull/69428)
- 与函数字段相关的并发问题。[#69315](https://github.com/StarRocks/starrocks/pull/69315)
- 由于 `computeMinActiveTxnId` 中未考虑 rollup 处理程序的活动事务 ID，导致数据被过早删除。[#69285](https://github.com/StarRocks/starrocks/pull/69285)
- 并发 SWAP 后，基于名称的表查找导致 `addPartitions` 中出现锁泄漏。[#69284](https://github.com/StarRocks/starrocks/pull/69284)
- `DROP FUNCTION IF EXISTS` 忽略了 `ifExists` 标志。[#69216](https://github.com/StarRocks/starrocks/pull/69216)
- 在 TypeParser 中 `CAST(... AS SIGNED)` 时，StarRocks 与 MySQL 兼容语法之间的行为不一致。[#69181](https://github.com/StarRocks/starrocks/pull/69181)
- 查询表复制中大小写不敏感的分区查找存在问题。[#69173](https://github.com/StarRocks/starrocks/pull/69173)
- MIN/MAX 统计信息重写失败时缺少聚合函数。[#69149](https://github.com/StarRocks/starrocks/pull/69149)
- CVE-2025-67721。[#69138](https://github.com/StarRocks/starrocks/pull/69138)
- 同步物化视图中的全空值处理存在问题。[#69136](https://github.com/StarRocks/starrocks/pull/69136)
- 由于共享可变状态，导致物化视图改写中出现投影丢失。[#69063](https://github.com/StarRocks/starrocks/pull/69063)
- Iceberg 缓存 Weigher 的估算不准确。[#69058](https://github.com/StarRocks/starrocks/pull/69058)
- `FULL OUTER JOIN USING` 在常量子查询方面存在问题。[#69028](https://github.com/StarRocks/starrocks/pull/69028)
- `DISTINCT ORDER BY` 在重复常量的别名解析方面存在问题。[#69014](https://github.com/StarRocks/starrocks/pull/69014)
- 物化视图在重新加载时访问 external catalog 出现问题。[#68926](https://github.com/StarRocks/starrocks/pull/68926)
- Iceberg `getPartitions` 中出现 NPE。[#68907](https://github.com/StarRocks/starrocks/pull/68907)
- Azure ABFS/WASB FileSystem 缓存键中未正确包含容器（container）。[#68901](https://github.com/StarRocks/starrocks/pull/68901)
- 在存算分离集群中修改 `CHAR` 列长度后出现查询结果错误的问题。[#68808](https://github.com/StarRocks/starrocks/pull/68808)
- LDAP 身份验证中用户名存在大小写敏感问题。[#67966](https://github.com/StarRocks/starrocks/pull/67966)
- 向表中添加 `storage_cooldown_ttl` 后无法创建分区。[#60290](https://github.com/StarRocks/starrocks/pull/60290)

## 4.0.6 {/* #406 */}

发布日期：2026 年 2 月 14 日

### 功能优化 {/* #improvements-11 */}

- 创建 Iceberg 表时支持带括号的 Partition Transforms（例如 `PARTITION BY (bucket(k1, 3))`）。[#68945](https://github.com/StarRocks/starrocks/pull/68945)
- 取消了 Iceberg 表中分区列必须位于列列表末尾的限制，现在分区列可以定义在任意位置。[#68340](https://github.com/StarRocks/starrocks/pull/68340)
- 为 Iceberg 表 sink 引入了主机级排序功能，由系统变量 `connector_sink_sort_scope`（默认值：FILE）控制，以优化数据布局从而提升读取性能。[#68121](https://github.com/StarRocks/starrocks/pull/68121)
- 改进了 Iceberg 分区转换函数（例如 `bucket`、`truncate`）在参数个数不正确时的错误提示信息。[#68349](https://github.com/StarRocks/starrocks/pull/68349)
- 重构了表属性处理逻辑，以更好地支持 Iceberg 表中不同的文件格式（ORC/Parquet）和压缩编码。[#68588](https://github.com/StarRocks/starrocks/pull/68588)
- 新增表级查询超时配置 `table_query_timeout`，支持精细化控制（优先级：Session `>` 表 `>` 集群）。[#67547](https://github.com/StarRocks/starrocks/pull/67547)
- 支持使用 `ADMIN SHOW AUTOMATED CLUSTER SNAPSHOT` 语句查看自动快照的状态和调度计划。[#68455](https://github.com/StarRocks/starrocks/pull/68455)
- 支持在 `SHOW CREATE VIEW` 中显示带注释的原始用户定义 SQL。[#68040](https://github.com/StarRocks/starrocks/pull/68040)
- 在 `information_schema.loads` 中暴露了启用 Merge Commit 的 Stream Load 任务，以提升可观测性。[#67879](https://github.com/StarRocks/starrocks/pull/67879)
- 引入了 FE 内存估算工具 API `/api/memory_usage`。[#68287](https://github.com/StarRocks/starrocks/pull/68287)
- 减少了分区回收期间 `CatalogRecycleBin` 中不必要的日志记录。[#68533](https://github.com/StarRocks/starrocks/pull/68533)
- 当基表发生 Swap/Drop/Replace Partition 操作时，触发相关异步物化视图的刷新。[#68430](https://github.com/StarRocks/starrocks/pull/68430)
- 为类似 `count distinct` 的聚合函数支持 `VARBINARY` 类型。[#68442](https://github.com/StarRocks/starrocks/pull/68442)
- 增强了表达式统计信息，为语义安全的表达式（例如 `cast(k as bigint) + 10`）传播直方图 MCV，以改进倾斜检测。[#68292](https://github.com/StarRocks/starrocks/pull/68292)

### 问题修复 {/* #bug-fixes-11 */}

修复了以下问题：

- Skew Join V2 运行时过滤器中的潜在崩溃问题。[#67611](https://github.com/StarRocks/starrocks/pull/67611)
- 低基数重写导致的 Join 谓词类型不匹配问题（例如 INT = VARCHAR）。[#68568](https://github.com/StarRocks/starrocks/pull/68568)
- 查询队列分配时间和等待超时逻辑中的问题。[#65802](https://github.com/StarRocks/starrocks/pull/65802)
- schema change 后 Flat JSON 扩展列的 `unique_id` 冲突问题。[#68279](https://github.com/StarRocks/starrocks/pull/68279)
- `OlapTableSink.complete()` 中的并发分区访问问题。[#68853](https://github.com/StarRocks/starrocks/pull/68853)
- 恢复手动下载的集群快照时元数据跟踪不正确的问题。[#68368](https://github.com/StarRocks/starrocks/pull/68368)
- 当仓库位置以 `/` 结尾时，备份路径中出现双斜杠的问题。[#68764](https://github.com/StarRocks/starrocks/pull/68764)
- `SHOW CREATE CATALOG` 输出中的 OBS AK/SK 凭证未被脱敏的问题。[#65462](https://github.com/StarRocks/starrocks/pull/65462)

## 4.0.5 {/* #405 */}

发布日期：2026 年 2 月 3 日

### 功能优化 {/* #improvements-12 */}

- 将 Paimon 版本升级至 1.3.1。[#67098](https://github.com/StarRocks/starrocks/pull/67098)
- 恢复了 DP 统计估算中缺失的优化，以减少冗余计算。[#67852](https://github.com/StarRocks/starrocks/pull/67852)
- 改进了 DP Join reorder 中的裁剪逻辑，以更早跳过代价高昂的候选计划。[#67828](https://github.com/StarRocks/starrocks/pull/67828)
- 优化了 JoinReorderDP 分区枚举逻辑以减少对象分配，并新增了原子数量上限（≤ 62）。[#67643](https://github.com/StarRocks/starrocks/pull/67643)
- 优化了 DP join reorder 的裁剪逻辑，并在 BitSet 中新增了检查以减少流操作开销。[#67644](https://github.com/StarRocks/starrocks/pull/67644)
- 在 DP 统计估算期间跳过了谓词列统计信息收集，以减少 CPU 开销。[#67663](https://github.com/StarRocks/starrocks/pull/67663)
- 优化了相关子查询 Join 行数估算逻辑，以避免重复构建 `Statistics` 对象。[#67773](https://github.com/StarRocks/starrocks/pull/67773)
- 减少了 `Statistics.getUsedColumns` 中的内存分配。[#67786](https://github.com/StarRocks/starrocks/pull/67786)
- 当仅更新行数时，避免了冗余的 `Statistics` map 拷贝。[#67777](https://github.com/StarRocks/starrocks/pull/67777)
- 当查询中不存在聚合时，跳过聚合下推逻辑以降低开销。[#67603](https://github.com/StarRocks/starrocks/pull/67603)
- 改进了窗口上的 COUNT DISTINCT，新增了对融合多重去重聚合的支持，并优化了 CTE 生成。[#67453](https://github.com/StarRocks/starrocks/pull/67453)
- 在 Trino 方言中支持 `map_agg` 函数。[#66673](https://github.com/StarRocks/starrocks/pull/66673)
- 支持在物理规划阶段批量获取 LakeTablet 位置信息，以减少存算分离集群中的 RPC 调用次数。[#67325](https://github.com/StarRocks/starrocks/pull/67325)
- 为存算一体集群的 Publish Version 事务新增了线程池，以提升并发能力。[#67797](https://github.com/StarRocks/starrocks/pull/67797)
- 通过将数据库级锁替换为表级锁，优化了 LocalMetastore 的加锁粒度。[#67658](https://github.com/StarRocks/starrocks/pull/67658)
- 重构了 MergeCommitTask 的生命周期管理，并新增了对任务取消的支持。[#67425](https://github.com/StarRocks/starrocks/pull/67425)
- 支持为自动集群快照设置时间间隔。[#67525](https://github.com/StarRocks/starrocks/pull/67525)
- 自动清理了 MemTrackerManager 中未使用的 `mem_pool` 条目。[#67347](https://github.com/StarRocks/starrocks/pull/67347)
- 在 warehouse 空闲检测期间忽略 `information_schema` 查询。[#67958](https://github.com/StarRocks/starrocks/pull/67958)
- 支持根据数据分布动态为 Iceberg 表 sink 启用全局 shuffle。[#67442](https://github.com/StarRocks/starrocks/pull/67442)
- 为 connector sink 模块新增了 Profile 指标。[#67761](https://github.com/StarRocks/starrocks/pull/67761)
- 改进了 Profile 中导入落盘（spill）指标的采集与展示，区分了本地和远程 I/O。[#67527](https://github.com/StarRocks/starrocks/pull/67527)
- 将 Async-Profiler 的日志级别调整为 Error，以避免重复的告警日志。[#67297](https://github.com/StarRocks/starrocks/pull/67297)
- 在 BE 关闭期间通知 Starlet 向 StarMgr 上报 SHUTDOWN 状态。[#67461](https://github.com/StarRocks/starrocks/pull/67461)

### 问题修复 {/* #bug-fixes-12 */}

修复了以下问题：

- 不支持包含连字符（`-`）的合法简单路径。[#67988](https://github.com/StarRocks/starrocks/pull/67988)
- 当在涉及 JSON 类型的分组键上进行聚合下推时发生运行时错误。[#68142](https://github.com/StarRocks/starrocks/pull/68142)
- JSON 路径重写规则错误地裁剪了分区谓词中引用的分区列的问题。[#67986](https://github.com/StarRocks/starrocks/pull/67986)
- 使用统计信息重写简单聚合时出现类型不匹配问题。[#67829](https://github.com/StarRocks/starrocks/pull/67829)
- 分区 Joins 中潜在的 heap-buffer-overflow 问题。[#67435](https://github.com/StarRocks/starrocks/pull/67435)
- 下推重量级表达式时引入了重复的 `slot_ids`。[#67477](https://github.com/StarRocks/starrocks/pull/67477)
- 由于缺少前置条件检查，ExecutionDAG fragment 连接中出现除零错误。[#67918](https://github.com/StarRocks/starrocks/pull/67918)
- 单 BE 场景下 fragment 并行准备（parallel prepare）可能导致的潜在问题。[#67798](https://github.com/StarRocks/starrocks/pull/67798)
- 由于 RawValuesSourceOperator 缺少 `set_finished` 方法，导致 Operator 异常终止。[#67609](https://github.com/StarRocks/starrocks/pull/67609)
- 由于列聚合器不支持 DECIMAL256 类型（精度 > 38），导致 BE 崩溃。[#68134](https://github.com/StarRocks/starrocks/pull/68134)
- 存算分离集群在 DELETE 操作中通过在请求中携带 `schema_key` 不支持 Fast Schema Evolution v2。[#67456](https://github.com/StarRocks/starrocks/pull/67456)
- 存算分离集群不支持在同步物化视图和传统 schema change 上使用 Fast Schema Evolution v2。[#67443](https://github.com/StarRocks/starrocks/pull/67443)
- 在 FE 降级期间，如果禁用了文件绑定（file bundling），Vacuum 可能会意外删除文件。[#67849](https://github.com/StarRocks/starrocks/pull/67849)
- MySQLReadListener 中的优雅退出处理不正确。[#67917](https://github.com/StarRocks/starrocks/pull/67917)

## 4.0.4 {/* #404 */}

发布日期：2026 年 1 月 16 日

### 功能优化 {/* #improvements-13 */}

- 支持对 Operator 和 Driver 进行并行准备（Parallel Prepare），以及单节点批量 fragment 部署，以提升查询调度性能。[#63956](https://github.com/StarRocks/starrocks/pull/63956)
- 通过惰性求值优化了大分区表的 `deltaRows` 计算。[#66381](https://github.com/StarRocks/starrocks/pull/66381)
- 通过顺序迭代优化了 Flat JSON 处理，并改进了路径推导。[#66941](https://github.com/StarRocks/starrocks/pull/66941) [#66850](https://github.com/StarRocks/starrocks/pull/66850)
- 支持更早释放 Spill Operator 内存，以降低分组执行中的内存使用量。[#66669](https://github.com/StarRocks/starrocks/pull/66669)
- 优化了逻辑以减少字符串比较开销。[#66570](https://github.com/StarRocks/starrocks/pull/66570)
- 改进了 `GroupByCountDistinctDataSkewEliminateRule` 和 `SkewJoinOptimizeRule` 中的倾斜检测，支持基于直方图和 NULL 的策略。[#66640](https://github.com/StarRocks/starrocks/pull/66640) [#67100](https://github.com/StarRocks/starrocks/pull/67100)
- 通过 Move 语义增强了 Chunk 中的 Column 所有权管理，以减少 Copy-On-Write 开销。[#66805](https://github.com/StarRocks/starrocks/pull/66805)
- 针对存算分离集群，新增了 FE `TableSchemaService` 并更新了 `MetaScanNode`，以支持 Fast Schema Evolution v2 的 schema 获取。[#66142](https://github.com/StarRocks/starrocks/pull/66142) [#66970](https://github.com/StarRocks/starrocks/pull/66970)
- 支持多 Warehouse 的 Backend 资源统计和并行度（DOP）计算，以实现更好的资源隔离。[#66632](https://github.com/StarRocks/starrocks/pull/66632)
- 支持通过 StarRocks 会话变量 `connector_huge_file_size` 配置 Iceberg split 大小。[#67044](https://github.com/StarRocks/starrocks/pull/67044)
- 支持在 `QueryDumpDeserializer` 中显示带标签格式的统计信息。[#66656](https://github.com/StarRocks/starrocks/pull/66656)
- 新增了 FE 配置项 `lake_enable_fullvacuum`（默认值：`false`），允许在存算分离集群中禁用 Full Vacuum。[#63859](https://github.com/StarRocks/starrocks/pull/63859)
- 将 lz4 依赖升级至 v1.10.0。[#67045](https://github.com/StarRocks/starrocks/pull/67045)
- 在行数为 0 时，为抽样型基数估计新增了回退逻辑。[#65599](https://github.com/StarRocks/starrocks/pull/65599)
- 验证了 `array_sort` 中 lambda 比较器的严格弱序（Strict Weak Ordering）属性。[#66951](https://github.com/StarRocks/starrocks/pull/66951)
- 优化了获取外部表元数据（Delta/Hive/Hudi/Iceberg）失败时的错误信息，展示根本原因。[#66916](https://github.com/StarRocks/starrocks/pull/66916)
- 支持在查询超时时转储 pipeline 状态，并在 FE 中以 `TIMEOUT` 状态取消查询。[#66540](https://github.com/StarRocks/starrocks/pull/66540)
- 在 SQL 黑名单错误信息中显示匹配的规则索引。[#66618](https://github.com/StarRocks/starrocks/pull/66618)
- 在 `EXPLAIN` 输出的列统计信息中添加了标签。[#65899](https://github.com/StarRocks/starrocks/pull/65899)
- 针对正常查询完成（例如达到 LIMIT）的情况，过滤了“cancel fragment”日志。[#66506](https://github.com/StarRocks/starrocks/pull/66506)
- 当 Warehouse 被挂起时，减少了 Backend 心跳失败日志。[#66733](https://github.com/StarRocks/starrocks/pull/66733)
- 在 `ALTER STORAGE VOLUME` 语法中支持 `IF EXISTS`。[#66691](https://github.com/StarRocks/starrocks/pull/66691)

### 问题修复 {/* #bug-fix */}

修复了以下问题：

- 由于缺少 `withLocalShuffle`，在低基数优化下 `DISTINCT` 和 `GROUP BY` 的结果不正确。[#66768](https://github.com/StarRocks/starrocks/pull/66768)
- 带有 Lambda 表达式的 JSON v2 函数重写出错。[#66550](https://github.com/StarRocks/starrocks/pull/66550)
- 在相关子查询中的 Null-aware Left Anti Join 里，Partition Join 的应用不正确。[#67038](https://github.com/StarRocks/starrocks/pull/67038)
- Meta Scan 重写规则中行数计算不正确。[#66852](https://github.com/StarRocks/starrocks/pull/66852)
- 根据统计信息重写 Meta Scan 时，Union Node 中 Nullable 属性不匹配。[#67051](https://github.com/StarRocks/starrocks/pull/67051)
- 当 `PARTITION BY` 和 `ORDER BY` 缺失时，Ranking 窗口函数的优化逻辑导致 BE 崩溃。[#67094](https://github.com/StarRocks/starrocks/pull/67094)
- 带窗口函数的 Group Execution Join 中可能出现错误结果。[#66441](https://github.com/StarRocks/starrocks/pull/66441)
- 在特定过滤条件下，`PartitionColumnMinMaxRewriteRule` 的结果不正确。[#66356](https://github.com/StarRocks/starrocks/pull/66356)
- 聚合后的 Union 操作中 Nullable 属性推导不正确。[#65429](https://github.com/StarRocks/starrocks/pull/65429)
- 处理压缩参数时 `percentile_approx_weighted` 崩溃。[#64838](https://github.com/StarRocks/starrocks/pull/64838)
- 使用大字符串编码进行落盘时崩溃。[#61495](https://github.com/StarRocks/starrocks/pull/61495)
- 下推本地 TopN 时多次调用 `set_collector` 引发崩溃。[#66199](https://github.com/StarRocks/starrocks/pull/66199)
- LowCardinality 重写逻辑中的依赖推导错误。[#66795](https://github.com/StarRocks/starrocks/pull/66795)
- rowset 提交失败时出现 rowset ID 泄漏。[#66301](https://github.com/StarRocks/starrocks/pull/66301)
- Metacache 锁争用。[#66637](https://github.com/StarRocks/starrocks/pull/66637)
- 列模式部分列更新与条件更新同时使用时导致导入失败。[#66139](https://github.com/StarRocks/starrocks/pull/66139)
- ALTER 操作期间因 Tablet 删除导致的并发导入失败。[#65396](https://github.com/StarRocks/starrocks/pull/65396)
- 因 RocksDB 迭代超时导致 Tablet 元数据加载出错。[#65146](https://github.com/StarRocks/starrocks/pull/65146)
- 在存算分离集群中建表和 Schema Change 时未应用压缩设置。[#65673](https://github.com/StarRocks/starrocks/pull/65673)
- 升级过程中 Delete Vector CRC32 兼容性问题。[#65442](https://github.com/StarRocks/starrocks/pull/65442)
- 克隆任务失败后文件清理中的状态检查逻辑错误。[#65709](https://github.com/StarRocks/starrocks/pull/65709)
- `INSERT OVERWRITE` 之后统计信息收集逻辑异常。[#65327](https://github.com/StarRocks/starrocks/pull/65327) [#65298](https://github.com/StarRocks/starrocks/pull/65298) [#65225](https://github.com/StarRocks/starrocks/pull/65225)
- FE 重启后外键约束丢失。[#66474](https://github.com/StarRocks/starrocks/pull/66474)
- 删除 Warehouse 后元数据获取出错。[#66436](https://github.com/StarRocks/starrocks/pull/66436)
- 高选择性过滤条件下 Audit Log 扫描统计不准确。[#66280](https://github.com/StarRocks/starrocks/pull/66280)
- 查询错误率指标计算逻辑不正确。[#65891](https://github.com/StarRocks/starrocks/pull/65891)
- 任务退出时可能存在 MySQL 连接泄漏问题。[#66829](https://github.com/StarRocks/starrocks/pull/66829)
- 发生 SIGSEGV 崩溃时 BE 状态未能及时更新。[#66212](https://github.com/StarRocks/starrocks/pull/66212)
- LDAP 用户登录时出现 NPE。[#65843](https://github.com/StarRocks/starrocks/pull/65843)
- 在 HTTP SQL 请求中切换用户时错误日志不准确。[#65371](https://github.com/StarRocks/starrocks/pull/65371)
- TCP 连接复用期间出现 HTTP 上下文泄漏。[#65203](https://github.com/StarRocks/starrocks/pull/65203)
- 从 Follower 转发的查询在 Profile 日志中缺少 QueryDetail。[#64395](https://github.com/StarRocks/starrocks/pull/64395)
- Audit 日志中缺少 Prepare/Execute 详情。[#65448](https://github.com/StarRocks/starrocks/pull/65448)
- HyperLogLog 内存分配失败导致崩溃。[#66747](https://github.com/StarRocks/starrocks/pull/66747)
- `trim` 函数内存预留问题。[#66477](https://github.com/StarRocks/starrocks/pull/66477) [#66428](https://github.com/StarRocks/starrocks/pull/66428)
- CVE-2025-66566 和 CVE-2025-12183。[#66453](https://github.com/StarRocks/starrocks/pull/66453) [#66362](https://github.com/StarRocks/starrocks/pull/66362) [#67053](https://github.com/StarRocks/starrocks/pull/67053)
- Exec Group driver 提交时存在竞态条件。[#66099](https://github.com/StarRocks/starrocks/pull/66099)
- Pipeline countdown 中存在 use-after-free 风险。[#65940](https://github.com/StarRocks/starrocks/pull/65940)
- 队列关闭时 `MemoryScratchSinkOperator` 出现挂起。[#66041](https://github.com/StarRocks/starrocks/pull/66041)
- 文件系统缓存键冲突问题。[#65823](https://github.com/StarRocks/starrocks/pull/65823)
- `SHOW PROC '/compactions'` 中子任务计数错误。[#67209](https://github.com/StarRocks/starrocks/pull/67209)
- Query Profile API 中未返回统一的 JSON 格式。[#67077](https://github.com/StarRocks/starrocks/pull/67077)
- `getTable` 异常处理不当，影响物化视图检查。[#67224](https://github.com/StarRocks/starrocks/pull/67224)
- 内表和 cloud-native 表在 `DESC` 语句中返回的 `Extra` 列输出不一致。[#67238](https://github.com/StarRocks/starrocks/pull/67238)
- 单节点部署中存在竞态条件。[#67215](https://github.com/StarRocks/starrocks/pull/67215)
- 第三方库存在日志泄漏问题。[#67129](https://github.com/StarRocks/starrocks/pull/67129)
- REST Catalog 身份验证逻辑不正确，导致认证失败。[#66861](https://github.com/StarRocks/starrocks/pull/66861)

## 4.0.3 {/* #403 */}

发布日期：2025 年 12 月 25 日

<<<<<<< HEAD
### 功能优化
=======
### 行为变更 {/* #behavior-changes-9 */}

- 此前，FE 配置项 `max_scalar_operator_flat_children`（默认值为 `10000`）仅限制由 `CASE WHEN` 构建的表达式节点数量。现在它会限制优化器重写的每个标量表达式，并且节点数量会在每次重写后重新计算，而不是复用缓存值。因此，升级后某些之前可以正常运行的查询可能会在分析阶段被拒绝，并提示 `Expression too complex. Current nodes: N, Limit: M.`，这种情况通常发生在内联视图、CTE 或子查询扩展了其表达式树时。请简化表达式，或增大 `max_scalar_operator_flat_children`（该参数可动态修改）。[#66324](https://github.com/StarRocks/starrocks/pull/66324)

### 功能优化 {/* #improvements-14 */}
>>>>>>> 2d9d412 ([Doc] Add release notes for StarRocks v4.0.18 (#82266))

- 支持针对 STRUCT 数据类型使用 `ORDER BY` 子句 [#66035](https://github.com/StarRocks/starrocks/pull/66035)
- 支持创建带有属性的 Iceberg 视图，并在 `SHOW CREATE VIEW` 的输出中显示相关属性。[#65938](https://github.com/StarRocks/starrocks/pull/65938)
- 支持使用 `ALTER TABLE ADD/DROP PARTITION COLUMN` 修改 Iceberg 表分区规范。[#65922](https://github.com/StarRocks/starrocks/pull/65922)
- 支持在带窗口范围的聚合（例如 `ORDER BY`/`PARTITION BY`）上进行 `COUNT/SUM/AVG(DISTINCT)` 聚合，并提供优化选项。[#65815](https://github.com/StarRocks/starrocks/pull/65815)
- 通过对单字符分隔符使用 `memchr`，优化了 CSV 解析性能。[#63715](https://github.com/StarRocks/starrocks/pull/63715)
- 新增优化器规则，将 Partial TopN 下推至预聚合阶段，以降低网络开销。[#61497](https://github.com/StarRocks/starrocks/pull/61497)
- 增强了 Data Cache 监控
  - 新增内存/磁盘配额及使用情况的相关指标。[#66168](https://github.com/StarRocks/starrocks/pull/66168)
  - 在 `api/datacache/stat` HTTP 端点中新增了 Page Cache 统计信息。[#66240](https://github.com/StarRocks/starrocks/pull/66240)
  - 为内表添加命中率统计。[#66198](https://github.com/StarRocks/starrocks/pull/66198)
- 优化 Sort 和 Aggregation 算子，以支持在 OOM 场景下快速释放内存。[#66157](https://github.com/StarRocks/starrocks/pull/66157)
- 在存算分离集群的 FE 中新增 `TableSchemaService`，允许 CN 按需获取特定 schema。[#66142](https://github.com/StarRocks/starrocks/pull/66142)
- 优化 Fast Schema Evolution，在 all 依赖的导入任务完成之前保留历史 schema。[#65799](https://github.com/StarRocks/starrocks/pull/65799)
- 增强 `filterPartitionsByTTL`，使其能够正确处理 NULL 分区值，避免 all 分区被过滤掉。[#65923](https://github.com/StarRocks/starrocks/pull/65923)
- 优化 `FusedMultiDistinctState`，使其在重置时清理关联的 MemPool。[#66073](https://github.com/StarRocks/starrocks/pull/66073)
- 在 Iceberg REST Catalog 中，使 `ICEBERG_CATALOG_SECURITY` 属性检查不区分大小写。[#66028](https://github.com/StarRocks/starrocks/pull/66028)
- 新增 HTTP 接口 `GET /service_id`，用于在存算分离集群中获取 StarOS Service ID。[#65816](https://github.com/StarRocks/starrocks/pull/65816)
- 在 Kafka consumer 配置中，使用 `bootstrap.servers` 替换已废弃的 `metadata.broker.list`。[#65437](https://github.com/StarRocks/starrocks/pull/65437)
- 新增 FE 配置项 `lake_enable_fullvacuum`（默认值：false），用于禁用 Full Vacuum Daemon。[#66685](https://github.com/StarRocks/starrocks/pull/66685)
- 将 lz4 库更新至 v1.10.0。[#67080](https://github.com/StarRocks/starrocks/pull/67080)

### 问题修复 {/* #bug-fixes-13 */}

修复了以下问题：

- 在批量 Publish 过程中，`latest_cached_tablet_metadata` 可能导致版本被错误跳过。[#66558](https://github.com/StarRocks/starrocks/pull/66558)
- 在存算一体集群中运行时，`CatalogRecycleBin` 中 `ClusterSnapshot` 相对性检查可能引发的潜在问题。[#66501](https://github.com/StarRocks/starrocks/pull/66501)
- 在 Spill 操作期间向 Iceberg 表写入复杂数据类型（ARRAY/MAP/STRUCT）时导致 BE 崩溃。[#66209](https://github.com/StarRocks/starrocks/pull/66209)
- 当 writer 初始化或初次写入失败时，Connector Chunk Sink 可能出现挂起。[#65951](https://github.com/StarRocks/starrocks/pull/65951)
- Connector Chunk Sink 的 bug：`PartitionChunkWriter` 初始化失败会导致关闭时出现空指针解引用。[#66097](https://github.com/StarRocks/starrocks/pull/66097)
- 设置一个不存在的系统变量时会静默成功，而不是报错。[#66022](https://github.com/StarRocks/starrocks/pull/66022)
- 当 Data Cache 损坏时，Bundle 元数据解析失败。[#66021](https://github.com/StarRocks/starrocks/pull/66021)
- 当结果为空时，MetaScan 为计数列返回 NULL 而不是 0。[#66010](https://github.com/StarRocks/starrocks/pull/66010)
- 对于早期版本创建的资源组，`SHOW VERBOSE RESOURCE GROUP ALL` 显示 NULL 而不是 `default_mem_pool`。[#65982](https://github.com/StarRocks/starrocks/pull/65982)
- 禁用 `flat_json` 表配置后，在查询执行期间出现 `RuntimeException`。[#65921](https://github.com/StarRocks/starrocks/pull/65921)
- 在 Schema Change 之后，将 `min`/`max` 统计信息重写到 MetaScan 时，在存算分离集群中导致的类型不匹配问题。[#65911](https://github.com/StarRocks/starrocks/pull/65911)
- 当 `PARTITION BY` 和 `ORDER BY` 缺失时，排名窗口优化导致 BE 崩溃。[#67093](https://github.com/StarRocks/starrocks/pull/67093)
- 合并 runtime filter 时 `can_use_bf` 检查不正确，可能导致结果错误或崩溃。[#67062](https://github.com/StarRocks/starrocks/pull/67062)
- 将 runtime bitset filter 下推到嵌套的 OR 谓词中会导致结果不正确。[#67061](https://github.com/StarRocks/starrocks/pull/67061)
- DeltaWriter 完成后进行写入或 flush 操作可能导致的潜在数据竞争和数据丢失问题。[#66966](https://github.com/StarRocks/starrocks/pull/66966)
- 将简单聚合重写为 MetaScan 时，因 nullable 属性不匹配导致的执行错误。[#67068](https://github.com/StarRocks/starrocks/pull/67068)
- MetaScan 重写规则中的行数计算不正确。[#66967](https://github.com/StarRocks/starrocks/pull/66967)
- 由于缓存的 tablet 元数据不一致，批量 Publish 过程中版本可能被错误跳过。[#66575](https://github.com/StarRocks/starrocks/pull/66575)
- HyperLogLog 操作中内存分配失败时的错误处理不当。[#66827](https://github.com/StarRocks/starrocks/pull/66827)

## 4.0.2 {/* #402 */}

发布日期：2025 年 12 月 4 日

### 新增特性 {/* #new-features */}

- 引入新的资源组属性 `mem_pool`，允许多个资源组共享同一内存池，并对该内存池实施联合内存限制。此特性向后兼容。如果未指定 `mem_pool`，则使用 `default_mem_pool`。[#64112](https://github.com/StarRocks/starrocks/pull/64112)

### 功能优化 {/* #improvements-15 */}

- 启用 File Bundling 后，减少 Vacuum 期间的远端存储访问。[#65793](https://github.com/StarRocks/starrocks/pull/65793)
- File Bundling 特性会缓存最新的 tablet 元数据。[#65640](https://github.com/StarRocks/starrocks/pull/65640)
- 提升了长字符串场景下的安全性和稳定性。[#65433](https://github.com/StarRocks/starrocks/pull/65433) [#65148](https://github.com/StarRocks/starrocks/pull/65148)
- 优化 SplitTopNAggregateRule 逻辑以避免性能回退。[#65478](https://github.com/StarRocks/starrocks/pull/65478)
- 将 Iceberg/DeltaLake 表统计信息采集策略应用到其他外部数据源，以避免在表为单表时采集统计信息。[#65430](https://github.com/StarRocks/starrocks/pull/65430)
- 在 Data Cache HTTP API `api/datacache/app_stat` 中新增 Page Cache 指标。[#65341](https://github.com/StarRocks/starrocks/pull/65341)
- 支持 ORC 文件拆分，以实现对单个大型 ORC 文件的并行扫描。[#65188](https://github.com/StarRocks/starrocks/pull/65188)
- 在优化器中新增对 IF 谓词的选择性估算。[#64962](https://github.com/StarRocks/starrocks/pull/64962)
- 支持在 FE 中对 `hour`、`minute` 和 `second` 的 `DATE` 和 `DATETIME` 类型进行常量计算。[#64953](https://github.com/StarRocks/starrocks/pull/64953)
- 默认启用将简单聚合改写为 MetaScan。[#64698](https://github.com/StarRocks/starrocks/pull/64698)
- 改进了存算分离集群中多副本分配的处理，以提升可靠性。[#64245](https://github.com/StarRocks/starrocks/pull/64245)
- 在审计日志和指标中暴露缓存命中率。[#63964](https://github.com/StarRocks/starrocks/pull/63964)
- 通过 HyperLogLog 或采样方式估算直方图每个桶的去重计数，为谓词和 JOIN 提供更准确的 NDV。[#58516](https://github.com/StarRocks/starrocks/pull/58516)
- 支持具有 SQL 标准语义的 FULL OUTER JOIN USING。[#65122](https://github.com/StarRocks/starrocks/pull/65122)
- 在优化器超时时打印内存信息，便于诊断。[#65206](https://github.com/StarRocks/starrocks/pull/65206)

### Bug 修复 {/* #bug-fixes-14 */}

修复了以下问题：

- DECIMAL56 `mod` 相关问题。[#65795](https://github.com/StarRocks/starrocks/pull/65795)
- Iceberg 扫描范围处理相关问题。[#65658](https://github.com/StarRocks/starrocks/pull/65658)
- 临时分区和随机分桶上的 MetaScan 改写问题。[#65617](https://github.com/StarRocks/starrocks/pull/65617)
- 透明物化视图改写后 `JsonPathRewriteRule` 使用了错误的表。[#65597](https://github.com/StarRocks/starrocks/pull/65597)
- 当 `partition_retention_condition` 引用生成列时，物化视图刷新失败的问题。[#65575](https://github.com/StarRocks/starrocks/pull/65575)
- Iceberg 最小/最大值类型问题。[#65551](https://github.com/StarRocks/starrocks/pull/65551)
- 当 `enable_evaluate_schema_scan_rule` 设置为 `true` 时，针对不同数据库中的 `information_schema.tables` 和 `views` 的查询问题。[#65533](https://github.com/StarRocks/starrocks/pull/65533)
- JSON 数组比较中的整数溢出问题。[#64981](https://github.com/StarRocks/starrocks/pull/64981)
- MySQL Reader 不支持 SSL 的问题。[#65291](https://github.com/StarRocks/starrocks/pull/65291)
- 由 SVE 构建不兼容导致的 ARM 构建问题。[#65268](https://github.com/StarRocks/starrocks/pull/65268)
- 基于分桶感知执行的查询在针对分桶 Iceberg 表时可能出现卡死的问题。[#65261](https://github.com/StarRocks/starrocks/pull/65261)
- 由于 OLAP 表扫描缺少内存限制检查而导致的错误传播和内存安全问题的健壮性修复。[#65131](https://github.com/StarRocks/starrocks/pull/65131)

### 行为变更 {/* #behavior-changes-10 */}

- 当某个物化视图被设置为不可用时，系统会递归地将其依赖的物化视图也设置为不可用。[#65317](https://github.com/StarRocks/starrocks/pull/65317)
- 在生成 SHOW CREATE 输出时，使用原始物化视图查询的 SQL（包括注释/格式）。[#64318](https://github.com/StarRocks/starrocks/pull/64318)

## 4.0.1 {/* #401 */}

发布日期：2025 年 11 月 17 日

### 功能优化 {/* #improvements-16 */}

- 优化了 TaskRun 会话变量的处理，仅处理已知变量。[#64150](https://github.com/StarRocks/starrocks/pull/64150)
- 默认支持从元数据中采集 Iceberg 和 Delta Lake 表的统计信息。[#64140](https://github.com/StarRocks/starrocks/pull/64140)
- 支持采集具有 bucket 和 truncate 分区转换的 Iceberg 表的统计信息。[#64122](https://github.com/StarRocks/starrocks/pull/64122)
- 支持查看 FE `/proc` 性能剖析信息以便调试。[#63954](https://github.com/StarRocks/starrocks/pull/63954)
- 增强了对 Iceberg REST catalog 的 OAuth2 和 JWT 身份验证支持。[#63882](https://github.com/StarRocks/starrocks/pull/63882)
- 改进了 bundle tablet 元数据的校验和恢复处理。[#63949](https://github.com/StarRocks/starrocks/pull/63949)
- 改进了扫描范围内存估算逻辑。[#64158](https://github.com/StarRocks/starrocks/pull/64158)

### Bug 修复 {/* #bug-fixes-15 */}

修复了以下问题：

- 在发布 bundle tablet 时事务日志被删除的问题。[#64030](https://github.com/StarRocks/starrocks/pull/64030)
- 由于 Join 后未重置排序属性，导致 Join 算法无法保证排序属性的问题。[#64086](https://github.com/StarRocks/starrocks/pull/64086)
- 与透明物化视图改写相关的问题。[#63962](https://github.com/StarRocks/starrocks/pull/63962)

### 行为变更 {/* #behavior-changes-11 */}

- 为 Iceberg Catalog 添加了 `enable_iceberg_table_cache` 属性，可选择禁用 Iceberg 表缓存，使其始终读取最新数据。[#64082](https://github.com/StarRocks/starrocks/pull/64082)
- 通过在执行计划生成前刷新外部表，确保 `INSERT ... SELECT` 读取到最新的元数据。[#64026](https://github.com/StarRocks/starrocks/pull/64026)
- 将锁表槽位数量增加到 256，并在慢锁日志中新增了 `rid`。[#63945](https://github.com/StarRocks/starrocks/pull/63945)
- 由于与基于事件的调度不兼容，暂时禁用了 `shared_scan`。[#63543](https://github.com/StarRocks/starrocks/pull/63543)
- 将默认的 Hive Catalog 缓存 TTL 更改为 24 小时，并移除了未使用的参数。[#63459](https://github.com/StarRocks/starrocks/pull/63459)
- 根据会话变量和导入列的数量自动确定 Partial Update 模式。[#62091](https://github.com/StarRocks/starrocks/pull/62091)

## 4.0.0 {/* #400 */}

发布日期：2025 年 10 月 17 日

### 数据湖分析 {/* #data-lake-analytics */}

- 统一了 BE 元数据的 Page Cache 和 Data Cache，并采用自适应策略进行扩缩容。[#61640](https://github.com/StarRocks/starrocks/issues/61640)
- 优化了 Iceberg 统计信息的元数据文件解析，避免重复解析。[#59955](https://github.com/StarRocks/starrocks/pull/59955)
- 通过高效跳过数据文件扫描，优化了针对 Iceberg 元数据的 COUNT/MIN/MAX 查询，显著提升了大分区表上聚合查询的性能，并降低了资源消耗。[#60385](https://github.com/StarRocks/starrocks/pull/60385)
- 支持通过 `rewrite_data_files` 存储过程对 Iceberg 表进行 Compaction。
- 支持具有隐藏分区的 Iceberg 表，包括创建、写入和读取该类表。[#58914](https://github.com/StarRocks/starrocks/issues/58914)
- 支持在创建 Iceberg 表时设置排序键。
- 优化了 Iceberg 表的写入（sink）性能。
  - Iceberg Sink 支持对大算子进行中间结果落盘、全局 Shuffle 和本地排序，以优化内存使用并解决小文件问题。[#61963](https://github.com/StarRocks/starrocks/pull/61963)
  - Iceberg Sink 基于 Spill Partition Writer 优化本地排序，以提升写入效率。[#62096](https://github.com/StarRocks/starrocks/pull/62096)
  - Iceberg Sink 支持针对分区的全局 Shuffle，以进一步减少小文件。[#62123](https://github.com/StarRocks/starrocks/pull/62123)
- 增强了 Iceberg 表的 bucket-aware 执行能力，提升了分桶表的并发和分布能力。[#61756](https://github.com/StarRocks/starrocks/pull/61756)
- 支持 Paimon catalog 中的 TIME 数据类型。[#58292](https://github.com/StarRocks/starrocks/pull/58292)
- 将 Iceberg 版本升级到 1.10.0。[#63667](https://github.com/StarRocks/starrocks/pull/63667)

### 安全与认证 {/* #security-and-authentication */}

- 在使用 JWT 认证和 Iceberg REST Catalog 的场景中，StarRocks 支持通过 REST Session Catalog 将用户登录信息透传给 Iceberg，用于后续的数据访问鉴权。[#59611](https://github.com/StarRocks/starrocks/pull/59611) [#58850](https://github.com/StarRocks/starrocks/pull/58850)
- 支持 Iceberg catalog 的 vended credentials。
- 支持将 StarRocks 内部角色授予通过 Group Provider 获取的外部组。[#63385](https://github.com/StarRocks/starrocks/pull/63385) [#63258](https://github.com/StarRocks/starrocks/pull/63258)
- 为外部表新增了 REFRESH 权限，用于控制刷新外部表的权限。[#63385](https://github.com/StarRocks/starrocks/pull/62636)

### 存储优化与集群管理 {/* #storage-optimization-and-cluster-management */}

- 为存算分离集群中的 cloud 内表引入了 File Bundling 优化，可自动将由导入、Compaction 或 Publish 操作生成的数据文件打包，从而降低因高频访问外部存储系统而产生的 API 成本。对于 v4.0 及更高版本中创建的表，默认启用 File Bundling。[#58316](https://github.com/StarRocks/starrocks/issues/58316)
- 支持 Multi-Table Write-Write Transaction，使用户能够控制 INSERT、UPDATE 和 DELETE 操作的原子提交。该事务支持 Stream Load 和 INSERT INTO 接口，有效保证了 ETL 和实时写入场景下的跨表一致性。[#61362](https://github.com/StarRocks/starrocks/issues/61362)
- Routine Load 支持 Kafka 4.0。
- 支持在存算一体集群中为主键表启用全文倒排索引。
- 支持修改聚合表的聚合键。[#62253](https://github.com/StarRocks/starrocks/issues/62253)
- 支持对 Catalog、数据库、表、视图和物化视图的名称启用大小写不敏感处理。[#61136](https://github.com/StarRocks/starrocks/pull/61136)
- 支持在存算分离集群中将计算节点加入黑名单。[#60830](https://github.com/StarRocks/starrocks/pull/60830)
- 支持全局连接 ID。[#57256](https://github.com/StarRocks/starrocks/pull/57276)
- 在 Information Schema 中新增了 `recyclebin_catalogs` 元数据视图，用于展示可恢复的已删除元数据。[#51007](https://github.com/StarRocks/starrocks/pull/51007)

### 查询与性能改进 {/* #query-and-performance-improvement */}

- 支持 DECIMAL256 数据类型，将精度上限从 38 位扩展到 76 位。其 256 位存储能更好地适应高精度金融和科学计算场景，有效缓解了 DECIMAL128 在超大聚合和高阶运算中出现的精度溢出问题。[#59645](https://github.com/StarRocks/starrocks/issues/59645)
- 提升了基础算子的性能。[#61691](https://github.com/StarRocks/starrocks/issues/61691) [#61632](https://github.com/StarRocks/starrocks/pull/61632) [#62585](https://github.com/StarRocks/starrocks/pull/62585) [#61405](https://github.com/StarRocks/starrocks/pull/61405)  [#61429](https://github.com/StarRocks/starrocks/pull/61429)
- 优化了 JOIN 和 AGG 算子的性能。[#61691](https://github.com/StarRocks/starrocks/issues/61691)
- 【预览】引入了 SQL Plan Manager，允许用户将查询计划绑定到某个查询上，从而防止该查询计划因系统状态变化（主要是数据更新和统计信息更新）而改变，使查询性能更加稳定。[#56310](https://github.com/StarRocks/starrocks/issues/56310)
- 引入了 Partition-wise Spillable Aggregate/Distinct 算子，取代原先基于排序聚合的 Spill 实现方式，显著提升了聚合性能，并降低了在复杂且高基数 GROUP BY 场景下的读写开销。[#60216](https://github.com/StarRocks/starrocks/pull/60216)
- Flat JSON V2：
  - 支持在表级别配置 Flat JSON。[#57379](https://github.com/StarRocks/starrocks/pull/57379)
  - 增强了 JSON 列式存储，在保留 V1 机制的同时，新增了页级和 Segment 级索引（ZoneMaps、Bloom filters），支持带延迟物化的谓词下推、字典编码，并集成了低基数全局字典，从而显著提升执行效率。[#60953](https://github.com/StarRocks/starrocks/issues/60953)
- 支持为 STRING 数据类型提供自适应的 ZoneMap 索引创建策略。[#61960](https://github.com/StarRocks/starrocks/issues/61960)
- 增强了查询可观测性：
  - 优化了 EXPLAIN ANALYZE 的输出，按分组和算子分别展示执行指标，提升了可读性。[#63326](https://github.com/StarRocks/starrocks/pull/63326)
  - `QueryDetailActionV2` 和 `QueryProfileActionV2` 现已支持 JSON 格式，增强了跨 FE 查询能力。[#63235](https://github.com/StarRocks/starrocks/pull/63235)
  - 支持跨 all FE 检索 Query Profile 信息。[#61345](https://github.com/StarRocks/starrocks/pull/61345)
  - SHOW PROCESSLIST 语句会展示 Catalog、Query ID 等信息。[#62552](https://github.com/StarRocks/starrocks/pull/62552)
  - 增强了查询队列和进程监控功能，支持展示 Running/Pending 状态。[#62261](https://github.com/StarRocks/starrocks/pull/62261)
- 物化视图改写会考虑原表的分布键和排序键，从而改进最优物化视图的选择。[#62830](https://github.com/StarRocks/starrocks/pull/62830)

### 函数与 SQL 语法 {/* #functions-and-sql-syntax */}

- 新增了以下函数：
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
  - 支持在聚合函数中使用 FILTER 子句，提升了条件聚合的可读性和执行效率。[#58937](https://github.com/StarRocks/starrocks/pull/58937)

### 行为变更 {/* #behavior-changes-12 */}

- 调整了物化视图参数 `auto_partition_refresh_number` 的逻辑，使其无论是自动刷新还是手动刷新，都能限制要刷新的分区数量。[#62301](https://github.com/StarRocks/starrocks/pull/62301)
- Flat JSON 默认启用。[#62097](https://github.com/StarRocks/starrocks/pull/62097)
- 系统变量 `enable_materialized_view_agg_pushdown_rewrite` 的默认值设置为 `true`，表示默认启用物化视图查询改写的聚合下推。[#60976](https://github.com/StarRocks/starrocks/pull/60976)
- 更改了 `information_schema.materialized_views` 中部分列的类型，使其与对应数据更好地匹配。[#60054](https://github.com/StarRocks/starrocks/pull/60054)
- 当分隔符未匹配时，`split_part` 函数返回 NULL。[#56967](https://github.com/StarRocks/starrocks/pull/56967)
- 使用 STRING 替换 CTAS/CREATE MATERIALIZED VIEW 中的固定长度 CHAR，以避免推导出错误的列长度，从而导致物化视图刷新失败。[#63114](https://github.com/StarRocks/starrocks/pull/63114) [#62476](https://github.com/StarRocks/starrocks/pull/62476)
- Data Cache 相关配置已简化。[#61640](https://github.com/StarRocks/starrocks/issues/61640)
  - `datacache_mem_size` 和 `datacache_disk_size` 现已生效。
  - `storage_page_cache_limit`、`block_cache_mem_size`、`block_cache_disk_size` 已废弃。
- 新增了 catalog 属性（`remote_file_cache_memory_ratio` 用于 Hive，`iceberg_data_file_cache_memory_usage_ratio` 和 `iceberg_delete_file_cache_memory_usage_ratio` 用于 Iceberg），以限制用于 Hive 和 Iceberg 元数据缓存的内存资源，并将默认值设置为 `0.1`（10%）。将元数据缓存 TTL 调整为 24 小时。[#63459](https://github.com/StarRocks/starrocks/pull/63459) [#63373](https://github.com/StarRocks/starrocks/pull/63373) [#61966](https://github.com/StarRocks/starrocks/pull/61966) [#62288](https://github.com/StarRocks/starrocks/pull/62288)
- SHOW DATA DISTRIBUTION 现在不会合并具有相同桶序列号的 all 物化索引的统计信息，仅显示物化索引级别的数据分布。[#59656](https://github.com/StarRocks/starrocks/pull/59656)
- 自动分桶表的默认桶大小已从 4GB 调整为 1GB，以提升性能和资源利用率。[#63168](https://github.com/StarRocks/starrocks/pull/63168)
- 系统根据相应的会话变量以及 INSERT 语句中的列数来确定部分列更新模式。[#62091](https://github.com/StarRocks/starrocks/pull/62091)
- 优化了 Information Schema 中的 `fe_tablet_schedules` 视图。[#62073](https://github.com/StarRocks/starrocks/pull/62073) [#59813](https://github.com/StarRocks/starrocks/pull/59813)
  - 将 `TABLET_STATUS` 列重命名为 `SCHEDULE_REASON`，将 `CLONE_SRC` 列重命名为 `SRC_BE_ID`，将 `CLONE_DEST` 列重命名为 `DEST_BE_ID`。
  - `CREATE_TIME`、`SCHEDULE_TIME` 和 `FINISH_TIME` 列的数据类型已从 `DOUBLE` 更改为 `DATETIME`。
- 部分 FE 指标新增了 `is_leader` 标签。[#63004](https://github.com/StarRocks/starrocks/pull/63004)
- 使用 Microsoft Azure Blob Storage 和 Data Lake Storage Gen 2 作为对象存储的存算分离集群在升级到 v4.0 后将出现 Data Cache 失败。系统将自动重新加载缓存。
