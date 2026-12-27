---
displayed_sidebar: docs
description: "StarRocks 4.2 版本说明：存算分离集群中的默认 Range 分布、存算分离向量索引、AI 函数、原生 GEO 类型、Iceberg MERGE INTO。"
products: [oss]
---

# StarRocks 4.2 版本

:::warning
**升级说明**

- FE 推荐使用 JDK 21。仍支持 JDK 17，但已被弃用，当 FE 在 JDK 17 上启动时会打印警告。**fe.conf** 中的 `JAVA_OPTS_FOR_JDK_*` 变量将不再被读取。升级前请将其中的 JVM 选项迁移到 `JAVA_OPTS` 中。
- CentOS 7 构建已停止维护，由 Rocky Linux 9 构建取代。请使用 `starrocks/artifacts-rocky9` 而非 `starrocks/artifacts-centos7`。Rocky Linux 9 二进制文件要求 glibc 2.34 或更高版本，因此无法在 glibc 版本较低的操作系统上运行，包括 EL7 和 EL8 发行版、CentOS 8、阿里云 Linux 3、麒麟 OS V10 以及 Amazon Linux 2。

**降级说明**

- 将 StarRocks 升级到 v4.2 后，只能降级到 v4.1.9 或更高版本。NOT 降级到早于 v4.1.9 的任何 v4.1 版本。
- 如果将 BE 配置项 `enable_binary_plain_delta_offset` 设置为 `true`（默认值为 `false`），则使用 delta-offset 编码写入的 segment 在降级到早于 v4.2 的版本后将无法读取。在您确定不再需要降级之前，请保持该配置为 `false`。
:::

## 4.2.1 {/* #421 */}

发布日期：2026 年 12 月 16 日

### 行为变更 {/* #behavior-changes */}

- BE 配置项 `remote_io_scheduler_enable` 现在默认值为 `true`（此前为 `false`），因此在已启用 Data Cache 和 StarCache 的存算分离节点上，远程 I/O 调度器默认启用。如需退出此行为，请在启动时将 `remote_io_scheduler_enable` 设置为 `false`。[#85927](https://github.com/StarRocks/starrocks/pull/85927)
- 多边形叠加函数（`ST_Union`、`ST_Difference`、`ST_SymDifference` 和 `ST_Intersection`）在坐标数量、预估工作量和输出坐标方面的单函数限制，以及 `ST_SimplifyPreserveTopology` 的工作量限制，均已移除。此前会因 `exceeds coordinate limit`、`exceeds coordinate/work limit` 或 `exceeds work limit` 错误而失败的调用现在可以正常运行并返回结果。多边形叠加输入大小的 256 KiB 限制保持不变。[#86469](https://github.com/StarRocks/starrocks/pull/86469) [#85765](https://github.com/StarRocks/starrocks/pull/85765)

### 改进项 {/* #improvements */}

- 改进了针对 `NOT IN`、不等于、带下划线通配符的 `LIKE`、仅日期的 UTC 转换以及 `FROM_UNIXTIME` 时间范围谓词的 Iceberg 文件裁剪。[#85385](https://github.com/StarRocks/starrocks/pull/85385) [#85387](https://github.com/StarRocks/starrocks/pull/85387) [#85388](https://github.com/StarRocks/starrocks/pull/85388) [#85389](https://github.com/StarRocks/starrocks/pull/85389) [#85390](https://github.com/StarRocks/starrocks/pull/85390) [#85391](https://github.com/StarRocks/starrocks/pull/85391) [#85400](https://github.com/StarRocks/starrocks/pull/85400)
- 改进了 Iceberg 扫描行数和统计信息估算：针对没有 `ANALYZE` 统计信息的小快照采用文件级统计信息、按分区统计 `ANALYZE` 行数、以文件粒度处理删除文件、分区扫描统计信息、规划时间预算，以及更均匀分布的 `ANALYZE` 采样。[#85856](https://github.com/StarRocks/starrocks/pull/85856) [#85885](https://github.com/StarRocks/starrocks/pull/85885) [#85886](https://github.com/StarRocks/starrocks/pull/85886) [#86135](https://github.com/StarRocks/starrocks/pull/86135) [#86178](https://github.com/StarRocks/starrocks/pull/86178) [#86182](https://github.com/StarRocks/starrocks/pull/86182) [#86258](https://github.com/StarRocks/starrocks/pull/86258) [#86292](https://github.com/StarRocks/starrocks/pull/86292) [#86300](https://github.com/StarRocks/starrocks/pull/86300) [#86322](https://github.com/StarRocks/starrocks/pull/86322) [#86338](https://github.com/StarRocks/starrocks/pull/86338) [#86134](https://github.com/StarRocks/starrocks/pull/86134)
- 降低了 Iceberg 和 Hive 的元数据开销：在单次查询中复用 Iceberg 视图元数据、固定宽度的 manifest 统计信息编码、对单个缓存的数据 manifest 跳过并行规划、在多个查询之间公平共享 Iceberg 规划线程池，以及共享的 Hive metastore 分区请求拆分重试机制。[#85393](https://github.com/StarRocks/starrocks/pull/85393) [#85397](https://github.com/StarRocks/starrocks/pull/85397) [#85399](https://github.com/StarRocks/starrocks/pull/85399) [#85611](https://github.com/StarRocks/starrocks/pull/85611) [#85804](https://github.com/StarRocks/starrocks/pull/85804)
- Hive、Hudi、Fluss 和 Paimon 分区现在可以通过分区表达式和函数原像进行裁剪。[#86843](https://github.com/StarRocks/starrocks/pull/86843)
- 支持在内部视图、异步和同步物化视图、返回非 GEO 结果的 SQL UDF、生成列以及 `CREATE PIPE` 中使用嵌套 GEO 表达式。还新增了 FE SQL 中原生 GEO 类型的解析与渲染，以及对原生 GEO tablet schema 输入的校验。[#85300](https://github.com/StarRocks/starrocks/pull/85300) [#85818](https://github.com/StarRocks/starrocks/pull/85818) [#86192](https://github.com/StarRocks/starrocks/pull/86192) [#86280](https://github.com/StarRocks/starrocks/pull/86280) [#86399](https://github.com/StarRocks/starrocks/pull/86399) [#86447](https://github.com/StarRocks/starrocks/pull/86447) [#86494](https://github.com/StarRocks/starrocks/pull/86494) [#86661](https://github.com/StarRocks/starrocks/pull/86661)
- 跳过了在 `GEOGRAPHY` 上为 `ST_Length` 构建多边形。[#85284](https://github.com/StarRocks/starrocks/pull/85284)
- 将 paimon-cpp 升级至 0.4.0，解锁了其原生读取能力，并在 Linux 构建中默认启用了 Paimon Lumina。[#85296](https://github.com/StarRocks/starrocks/pull/85296) [#86015](https://github.com/StarRocks/starrocks/pull/86015) [#86269](https://github.com/StarRocks/starrocks/pull/86269)
- 支持存算分离主键表的行模式灵活部分列更新（实验性功能，默认禁用），以及无 channel 的事务型 Stream Load 中的灵活部分列更新。[#85324](https://github.com/StarRocks/starrocks/pull/85324) [#86089](https://github.com/StarRocks/starrocks/pull/86089)
- 新增了一个选项，用于对存算分离主键索引 sstable 的索引块进行前缀压缩，并新增了一个 BE 配置项，用于控制大型存算分离主键索引 Compaction 输出的 bloom filter 位数。[#86803](https://github.com/StarRocks/starrocks/pull/86803) [#86805](https://github.com/StarRocks/starrocks/pull/86805)
- 支持按表启用 tablet 写日志。[#86837](https://github.com/StarRocks/starrocks/pull/86837)
- 为 Kafka Routine Load 新增了协调执行模式。[#86091](https://github.com/StarRocks/starrocks/pull/86091)
- 改进了 Broker Load 和 `FILES()` 导入的 tablet 预拆分：预拆分现在会经过列映射和 `WHERE` 子句处理，Broker Load 只需等待其预拆分布局完成而无需等待重新分片作业完成，`FILES()` 预拆分的大小按导入保留的行数计算，并且对小规模导入会跳过预拆分。此外，还会统计预拆分采样器无法读取其查询的范围表 `INSERT` 语句。[#86007](https://github.com/StarRocks/starrocks/pull/86007) [#86286](https://github.com/StarRocks/starrocks/pull/86286) [#86372](https://github.com/StarRocks/starrocks/pull/86372) [#85821](https://github.com/StarRocks/starrocks/pull/85821)
- 改进了扫描和查询性能：使用更宽的 ARM64 64 位列比较进行 Top-N 批量过滤、按与打散叶子列不同的整数或 decimal 类型的谓词进行行组跳过、仅解码大数据页中被访问到的 null 标志数据块、对 key 范围内无行的 segment 跳过其其他列、在拆分 lake tablet 时不打开被 segment 元数据过滤器排除的 segment、为 exchange shuffle 和分区运行时过滤器内联 xxh3 列哈希，以及将任何 zone map 都无法过滤的谓词排除在 zone map 树之外。[#82131](https://github.com/StarRocks/starrocks/pull/82131) [#85256](https://github.com/StarRocks/starrocks/pull/85256) [#85629](https://github.com/StarRocks/starrocks/pull/85629) [#85710](https://github.com/StarRocks/starrocks/pull/85710) [#85843](https://github.com/StarRocks/starrocks/pull/85843) [#85857](https://github.com/StarRocks/starrocks/pull/85857) [#86551](https://github.com/StarRocks/starrocks/pull/86551)
- 改进了文本搜索和冷扫描性能：由 OR 连接的 `MATCH` 谓词现在通过倒排索引进行处理，针对没有字典的列上的 `MATCH` 保留了低基数改写，并对冷 lake 扫描所读取列的字典页，或未被 zone map 排除的 segment 的字典页，进行了预热。[#86206](https://github.com/StarRocks/starrocks/pull/86206) [#86730](https://github.com/StarRocks/starrocks/pull/86730) [#86577](https://github.com/StarRocks/starrocks/pull/86577) [#86872](https://github.com/StarRocks/starrocks/pull/86872)
- 将 `VARIANT` 转换为 `ARRAY<STRUCT>` 时不再按每个元素和字段复制元数据字典。[#86639](https://github.com/StarRocks/starrocks/pull/86639)
- 对象存储连接现在共享同一个 DNS 缓存，对象存储快速重试的令牌上限现在也可配置。[#85283](https://github.com/StarRocks/starrocks/pull/85283) [#85849](https://github.com/StarRocks/starrocks/pull/85849)
- 修复了 Vectorscan 的 Teddy 在处理短值时的问题。[#86547](https://github.com/StarRocks/starrocks/pull/86547)
- FE leader 的优雅切换现在可配置，并且非 leader FE 会拒绝分区 RPC，BE 会跟随 leader。[#86154](https://github.com/StarRocks/starrocks/pull/86154) [#86480](https://github.com/StarRocks/starrocks/pull/86480)
- 降低了 profile 和日志开销：lake 扫描中未使用功能的运行时 profile 计数器改为延迟创建，并且不再为每个 tablet 的每个扩展列路径记录警告日志。[#86839](https://github.com/StarRocks/starrocks/pull/86839) [#86090](https://github.com/StarRocks/starrocks/pull/86090)

### 安全性 {/* #security */}

- 修复了 `_statistics_.rejected_records` 行级访问策略，使得在表上拥有 `SELECT` 权限的用户不再能够读取他们无法 `SELECT` 的表中被拒绝的行。[#86092](https://github.com/StarRocks/starrocks/pull/86092)
- [CVE-2026-111497] 将第三方 brotli 库升级至 1.2.1。[#85435](https://github.com/StarRocks/starrocks/pull/85435)
- [CVE-2026-110879] 将 jackson 升级至 2.21.8。[#86491](https://github.com/StarRocks/starrocks/pull/86491)
- [CVE-2026-134841] [CVE-2026-134842] [CVE-2026-134843] [CVE-2026-134844] [CVE-2026-134845] [CVE-2026-134848] [CVE-2026-100252] [CVE-2026-100300] [CVE-2026-100302] [CVE-2026-115448] [CVE-2026-109395] [CVE-2026-116539] [CVE-2026-116541] 将 postgresql（pgjdbc）升级至 42.7.15，将 zookeeper 升级至 3.9.7 和 3.8.8，将 compress-lzf 升级至 1.2.0，并将 netty-tcnative 升级至 2.0.84.Final。[#86731](https://github.com/StarRocks/starrocks/pull/86731)

### 问题修复 {/* #bug-fixes */}

修复了以下问题：

- Flat JSON 和 JSON 路径改写问题：混合整数和浮点数路径值错误或丢失、负整数、2^63 处的浮点数、顶层 JSON `null`、空对象与缺失键的区分、子树以及存储在 JSON 祖先子列内的子字段；`json_length` 对于缺失的扁平 JSON 路径前缀返回 NULL 而非 0；表的扁平 JSON 配置被 Compaction、schema change 和部分列更新路径忽略，或在扁平 JSON 被禁用期间经过重新加载后丢失；因单个路径在两种类型下读取、路径过深、`CHAR` 访问路径类型以及 `REPLACE_IF_NOT_NULL` 列而导致的规划错误或崩溃；以及 `UNION` 分支中缺失的统计信息、裁剪和子字段下推。上述“值错误或丢失”之前返回的结果均为错误结果，升级后这些结果将发生变化。[#85332](https://github.com/StarRocks/starrocks/pull/85332) [#85334](https://github.com/StarRocks/starrocks/pull/85334) [#85342](https://github.com/StarRocks/starrocks/pull/85342) [#85343](https://github.com/StarRocks/starrocks/pull/85343) [#85347](https://github.com/StarRocks/starrocks/pull/85347) [#85348](https://github.com/StarRocks/starrocks/pull/85348) [#85349](https://github.com/StarRocks/starrocks/pull/85349) [#85353](https://github.com/StarRocks/starrocks/pull/85353) [#85355](https://github.com/StarRocks/starrocks/pull/85355) [#85356](https://github.com/StarRocks/starrocks/pull/85356) [#85360](https://github.com/StarRocks/starrocks/pull/85360) [#85361](https://github.com/StarRocks/starrocks/pull/85361) [#85364](https://github.com/StarRocks/starrocks/pull/85364) [#85370](https://github.com/StarRocks/starrocks/pull/85370) [#85371](https://github.com/StarRocks/starrocks/pull/85371) [#85373](https://github.com/StarRocks/starrocks/pull/85373) [#85376](https://github.com/StarRocks/starrocks/pull/85376) [#85377](https://github.com/StarRocks/starrocks/pull/85377) [#85378](https://github.com/StarRocks/starrocks/pull/85378) [#85379](https://github.com/StarRocks/starrocks/pull/85379) [#86093](https://github.com/StarRocks/starrocks/pull/86093) [#86403](https://github.com/StarRocks/starrocks/pull/86403)
- 报告 JSON 列为什么没有被展平，而不是静默处理。[#85363](https://github.com/StarRocks/starrocks/pull/85363)
- 在以下情况下，查询结果和查询计划可能是错误的，升级后结果会发生变化：当自比较与同一列上的范围条件相遇时过滤条件被丢弃、`sum(x + c)` 中的类型转换被丢弃（包括在 `DECIMAL256` 之上）、`avg(DISTINCT)` 作为非去重对下推、当 `TABLET` 或未剪枝的 `PARTITION` 子句缩小扫描范围时 `COUNT(*)` 被折叠为表的行数、每个 pipeline 的 top-n 限制被当作输出边界、转换为 `BOOLEAN` 的类型转换从类型转换链中被消除、查询缓存摘要中缺失本地聚合限制、`PIVOT` 的分组和度量处理、半连接估算、倾斜连接重写、min/max runtime filter 边界中的 `NaN`、通过第二次类型转换的常量 `MAP` 或 `STRUCT` 值、按值而非按字节比较的 `BINARY` 和 `VARBINARY` 常量，以及低基数字典列。[#84202](https://github.com/StarRocks/starrocks/pull/84202) [#84261](https://github.com/StarRocks/starrocks/pull/84261) [#85374](https://github.com/StarRocks/starrocks/pull/85374) [#85415](https://github.com/StarRocks/starrocks/pull/85415) [#85617](https://github.com/StarRocks/starrocks/pull/85617) [#85616](https://github.com/StarRocks/starrocks/pull/85616) [#85719](https://github.com/StarRocks/starrocks/pull/85719) [#85730](https://github.com/StarRocks/starrocks/pull/85730) [#85732](https://github.com/StarRocks/starrocks/pull/85732) [#85750](https://github.com/StarRocks/starrocks/pull/85750) [#85822](https://github.com/StarRocks/starrocks/pull/85822) [#86028](https://github.com/StarRocks/starrocks/pull/86028) [#86029](https://github.com/StarRocks/starrocks/pull/86029) [#86274](https://github.com/StarRocks/starrocks/pull/86274) [#86402](https://github.com/StarRocks/starrocks/pull/86402) [#86435](https://github.com/StarRocks/starrocks/pull/86435) [#86467](https://github.com/StarRocks/starrocks/pull/86467) [#86502](https://github.com/StarRocks/starrocks/pull/86502) [#86512](https://github.com/StarRocks/starrocks/pull/86512) [#86515](https://github.com/StarRocks/starrocks/pull/86515) [#86520](https://github.com/StarRocks/starrocks/pull/86520) [#86594](https://github.com/StarRocks/starrocks/pull/86594) [#86669](https://github.com/StarRocks/starrocks/pull/86669)
- 现在能被正确接受或拒绝的查询包括：select 列表中的 map 字面量、用户变量以及多列 `IN` 子查询、聚合查询的 `HAVING` 和 `ORDER BY`；`GROUP_CONCAT` 和 `STRING_AGG` 上的 `FILTER (WHERE ...)`；带 `DECIMAL256` 操作数的 `DIV`；带可变参数或 `VARIANT` 参数的 `max_by`、`min_by`、`max_n` 和 `min_n`；可空列在 `INSERT ... VALUES` 中的 `DEFAULT`；空数组和 map 字面量的声明类型；以及 `url_decode` 中的小写和大小写混合的十六进制数字。现在会被明确报错拒绝的非法语句包括：没有两个参数的二元运算符函数形式、通过 `UNION`、`INTERSECT` 和 `EXCEPT` 的相关子查询、没有 `FROM` 子句的 `SELECT *`、`GROUP BY CUBE ()` 和 `ROLLUP ()`、空的 lambda 函数体、非列窗口倾斜列，以及去重重写无法处理的多参数 `DISTINCT` 聚合。[#84303](https://github.com/StarRocks/starrocks/pull/84303) [#86126](https://github.com/StarRocks/starrocks/pull/86126) [#86127](https://github.com/StarRocks/starrocks/pull/86127) [#86259](https://github.com/StarRocks/starrocks/pull/86259) [#86038](https://github.com/StarRocks/starrocks/pull/86038) [#86040](https://github.com/StarRocks/starrocks/pull/86040) [#86331](https://github.com/StarRocks/starrocks/pull/86331) [#86757](https://github.com/StarRocks/starrocks/pull/86757) [#85945](https://github.com/StarRocks/starrocks/pull/85945) [#85381](https://github.com/StarRocks/starrocks/pull/85381) [#85392](https://github.com/StarRocks/starrocks/pull/85392) [#85720](https://github.com/StarRocks/starrocks/pull/85720) [#85722](https://github.com/StarRocks/starrocks/pull/85722) [#86400](https://github.com/StarRocks/starrocks/pull/86400) [#86401](https://github.com/StarRocks/starrocks/pull/86401) [#86113](https://github.com/StarRocks/starrocks/pull/86113) [#86360](https://github.com/StarRocks/starrocks/pull/86360) [#86362](https://github.com/StarRocks/starrocks/pull/86362) [#86260](https://github.com/StarRocks/starrocks/pull/86260) [#86544](https://github.com/StarRocks/starrocks/pull/86544) [#85790](https://github.com/StarRocks/starrocks/pull/85790) [#86111](https://github.com/StarRocks/starrocks/pull/86111)
- `VARIANT` 的 `TIME` 值无法打印为 JSON 文本，并且排序或溢出的连接器 sink 在 `TIME` 和 `VARIANT` 上崩溃。[#85037](https://github.com/StarRocks/starrocks/pull/85037) [#86682](https://github.com/StarRocks/starrocks/pull/86682)
- 视图存储的 SQL、EXPLAIN LOGICAL 以及 SPM 基线丢失了日期字面量的 `DATE` / `DATETIME` 关键字、包含 `NULL` 的 map 字面量类型、集合下标，以及算术、比较和 `NOT` 操作数的分组，并且全局 SPM 基线的文本未被转义。[#85986](https://github.com/StarRocks/starrocks/pull/85986) [#86005](https://github.com/StarRocks/starrocks/pull/86005) [#86499](https://github.com/StarRocks/starrocks/pull/86499) [#86501](https://github.com/StarRocks/starrocks/pull/86501) [#86562](https://github.com/StarRocks/starrocks/pull/86562) [#86667](https://github.com/StarRocks/starrocks/pull/86667) [#86798](https://github.com/StarRocks/starrocks/pull/86798)
- Iceberg 相关问题：当 `ALTER` 提交状态未知时缓存表未被删除、并发发布的 manifest 缓存条目丢失、嵌套命名空间的 `ANALYZE` 统计信息、分区末尾附近的 `DATETIME` 分区谓词、行血缘列读取、后台刷新驱逐了它正在刷新的表或在 `ALTER CATALOG` 过程中丢失了其注册信息、重新加载丢弃了最新的缓存条目、服务端预编译语句未被计为表访问、外部过期或先删除再重建后读取失败、推下到 Iceberg 的 `NULL` 常量、在多列分区过滤条件或较旧的 transform 分区规范下由文件统计信息回答的元数据 `count`/`min`/`max` 和 `GROUP BY`、统一 catalog 中的相等删除，以及 `remove_orphan_files` 将隐藏路径视为孤立文件。上述元数据 `count`/`min`/`max` 和 `GROUP BY` 查询先前的结果是错误的，升级后这些结果会发生变化。[#84769](https://github.com/StarRocks/starrocks/pull/84769) [#85396](https://github.com/StarRocks/starrocks/pull/85396) [#85398](https://github.com/StarRocks/starrocks/pull/85398) [#85403](https://github.com/StarRocks/starrocks/pull/85403) [#85568](https://github.com/StarRocks/starrocks/pull/85568) [#85810](https://github.com/StarRocks/starrocks/pull/85810) [#85855](https://github.com/StarRocks/starrocks/pull/85855) [#85811](https://github.com/StarRocks/starrocks/pull/85811) [#85812](https://github.com/StarRocks/starrocks/pull/85812) [#85870](https://github.com/StarRocks/starrocks/pull/85870) [#86334](https://github.com/StarRocks/starrocks/pull/86334) [#86339](https://github.com/StarRocks/starrocks/pull/86339) [#86816](https://github.com/StarRocks/starrocks/pull/86816) [#86293](https://github.com/StarRocks/starrocks/pull/86293) [#86299](https://github.com/StarRocks/starrocks/pull/86299) [#86323](https://github.com/StarRocks/starrocks/pull/86323) [#85450](https://github.com/StarRocks/starrocks/pull/85450)
- 外部 catalog 和统计信息相关问题：过期的 Hive 分区缓存条目一次只被重新加载一个、Hive 时间戳分区值未按微秒补零、当默认数据库检查失败时 Glue metastore 客户端不可用、对触发的 `ANALYZE` 判定为已是最新状态的外部表进行重复检查、一个触发的 `ANALYZE` 完成后下一个未能启动、谓词统计信息采集中选择了不可采集的列，以及分区表达式和 Hive 函数谓词的选择率被重复计算。[#85614](https://github.com/StarRocks/starrocks/pull/85614) [#86824](https://github.com/StarRocks/starrocks/pull/86824) [#86578](https://github.com/StarRocks/starrocks/pull/86578) [#85612](https://github.com/StarRocks/starrocks/pull/85612) [#85813](https://github.com/StarRocks/starrocks/pull/85813) [#85395](https://github.com/StarRocks/starrocks/pull/85395) [#86850](https://github.com/StarRocks/starrocks/pull/86850) [#86894](https://github.com/StarRocks/starrocks/pull/86894)
- 涉及物化视图的问题包括：日志重放后的同步物化视图定义、恢复和重建、`RESTORE` 按依赖顺序重建物化视图并恢复表的相关物化视图集合、带表 hint 的查询的文本匹配重写、`date_trunc` 重写边界、拒绝刷新无法应用的 `session.*` 属性值、已取消的批量刷新被报告为未调度的批次、ANN 查询的重写以及计入 ANN 候选的 `OFFSET`、存储的同步物化视图定义中仅字面量的参数，以及一个已取消的 `RESTORE` 删除了它从未更改过的外部 catalog。带 `OFFSET` 的 ANN 查询先前的结果是错误的（可能返回的行数少于请求的行数），升级后这些结果会发生变化。[#82421](https://github.com/StarRocks/starrocks/pull/82421) [#85432](https://github.com/StarRocks/starrocks/pull/85432) [#86648](https://github.com/StarRocks/starrocks/pull/86648) [#86030](https://github.com/StarRocks/starrocks/pull/86030) [#85408](https://github.com/StarRocks/starrocks/pull/85408) [#86273](https://github.com/StarRocks/starrocks/pull/86273) [#86647](https://github.com/StarRocks/starrocks/pull/86647) [#86696](https://github.com/StarRocks/starrocks/pull/86696) [#86732](https://github.com/StarRocks/starrocks/pull/86732) [#86671](https://github.com/StarRocks/starrocks/pull/86671)
- 存算分离和存储相关问题：已取消的 lake `ADD INDEX` 快速路径文件未被删除、当临时文件无法删除时存储卷访问检查仍然通过、离线重新分桶报告 `FINISHED` 但未应用默认分桶数、tablet 创建和 tablet 元数据模式转换错误丢失或导致进程中止、已删除的 lake Compaction 的向量索引未被清理、输入 rowset 被 all 替换的 Compaction 未被丢弃、复用 segment 迭代器时倒排索引扫描状态过期、tablet 重新分片期间 `INSERT OVERWRITE` 被阻塞、在 lake 主键表发布中摄取预构建 sstable 后自增删除、内置 GIN 前缀匹配在字典页边界处遗漏行、为预拆分进行采样时未保留字符串排序键的精确字节，以及过大的 Compaction 读缓冲区。遗漏行的内置 GIN 前缀匹配（`MATCH 'prefix%'`）先前的结果是错误的，升级后这些结果会发生变化。[#84557](https://github.com/StarRocks/starrocks/pull/84557) [#85102](https://github.com/StarRocks/starrocks/pull/85102) [#85760](https://github.com/StarRocks/starrocks/pull/85760) [#85770](https://github.com/StarRocks/starrocks/pull/85770) [#85742](https://github.com/StarRocks/starrocks/pull/85742) [#86148](https://github.com/StarRocks/starrocks/pull/86148) [#86369](https://github.com/StarRocks/starrocks/pull/86369) [#86375](https://github.com/StarRocks/starrocks/pull/86375) [#86530](https://github.com/StarRocks/starrocks/pull/86530) [#86641](https://github.com/StarRocks/starrocks/pull/86641) [#86873](https://github.com/StarRocks/starrocks/pull/86873) [#86204](https://github.com/StarRocks/starrocks/pull/86204) [#85851](https://github.com/StarRocks/starrocks/pull/85851)
- BE 和 FE 稳定性相关问题：当 MySQL NIO 线程因 OOM 退出时 FE 出现僵尸状态、当 exchange receiver 在其 fragment 被销毁后构建 chunk 元数据时出现 use-after-free、查询取消原因、fragment 最终状态、`BufferControlBlock` 和 `QueryStatistics` 上的数据竞争、线程池关闭时静默丢弃排队任务（包括主键索引 Compaction 池和 rows mapper 读取）、过期的 Chunk 列指针表、最后一个 split 数据源关闭时未能唤醒兄弟扫描驱动器、BE 启动失败时运行静态析构函数、`WarehouseComputeResourceProvider` 中的空指针异常、加载规划中 DNS 停滞导致持有表锁、没有 sysfs 支持的 Linux 上的 CPU 缓存大小检测、没有 `USE_STAROS` 的远端 I/O 配置更新，以及 BE 和 CN 入口未能将 `SIGTERM` 转发给 `starrocks_be`。[#85297](https://github.com/StarRocks/starrocks/pull/85297) [#86032](https://github.com/StarRocks/starrocks/pull/86032) [#85406](https://github.com/StarRocks/starrocks/pull/85406) [#85650](https://github.com/StarRocks/starrocks/pull/85650) [#85414](https://github.com/StarRocks/starrocks/pull/85414) [#86034](https://github.com/StarRocks/starrocks/pull/86034) [#86326](https://github.com/StarRocks/starrocks/pull/86326) [#84842](https://github.com/StarRocks/starrocks/pull/84842) [#86187](https://github.com/StarRocks/starrocks/pull/86187) [#85579](https://github.com/StarRocks/starrocks/pull/85579) [#86180](https://github.com/StarRocks/starrocks/pull/86180) [#86650](https://github.com/StarRocks/starrocks/pull/86650) [#85554](https://github.com/StarRocks/starrocks/pull/85554) [#85461](https://github.com/StarRocks/starrocks/pull/85461) [#86383](https://github.com/StarRocks/starrocks/pull/86383) [#86454](https://github.com/StarRocks/starrocks/pull/86454) [#86173](https://github.com/StarRocks/starrocks/pull/86173) [#83698](https://github.com/StarRocks/starrocks/pull/83698)
- 语句和事务相关问题：单位转换时溢出的数据量值现在会被拒绝、task run 会解析创建者所属的组、已中止的显式事务的导入作业会被结束，并且在 `COMMIT` 或 `ROLLBACK` 上报告该中止，以及协调节点 backend 旧进程的事务会被中止。[#82385](https://github.com/StarRocks/starrocks/pull/82385) [#82801](https://github.com/StarRocks/starrocks/pull/82801) [#85850](https://github.com/StarRocks/starrocks/pull/85850) [#85888](https://github.com/StarRocks/starrocks/pull/85888)
- 每行使用的 Hyperscan 数据库现已使用 SIMD 目标特性编译。[#86546](https://github.com/StarRocks/starrocks/pull/86546)

## 4.2.0 {/* #420 */}

发布日期：2026 年 11 月 27 日

### 行为变更 {/* #behavior-changes-1 */}

- 在存算分离集群中，对于创建时未指定 `DISTRIBUTED BY` 子句的表，Range 分布现在是默认的分布方式，因此它们的 tablet 会被自动拆分和合并。FE 配置项 `enable_range_distribution` 现在默认值为 `true`，并且仅在存算分离集群中生效。此前，此类主键表使用哈希分布，此类明细表使用随机分布，而聚合表和更新表则需要显式指定 `DISTRIBUTED BY` 子句。除非新的 FE 配置项 `enable_mv_range_distribution`（默认值为 `false`）也被设置为 `true`，否则异步物化视图仍保持此前的默认行为。要恢复表的此前行为，请将 `enable_range_distribution` 设置为 `false`。[#76543](https://github.com/StarRocks/starrocks/pull/76543) [#78230](https://github.com/StarRocks/starrocks/pull/78230)
- 存算分离集群中的主键表仅支持 cloud-native 持久化索引。使用 `LOCAL` 持久化索引的现有表会在升级后 FE 加载其元数据时切换为 cloud-native 持久化索引。[#75940](https://github.com/StarRocks/starrocks/pull/75940) [#76260](https://github.com/StarRocks/starrocks/pull/76260) [#76327](https://github.com/StarRocks/starrocks/pull/76327)
- 会话变量 `enable_global_late_materialization` 现在默认值为 `true`，因此全局延迟物化会应用于符合条件的查询。[#70412](https://github.com/StarRocks/starrocks/pull/70412)
- 会话变量 `plan_mode` 现在默认值为 `local`，而不是 `auto`，因此默认情况下 Iceberg 扫描范围会在 FE 上规划。将其设置为 `auto` 可恢复之前的行为。[#73851](https://github.com/StarRocks/starrocks/pull/73851)
- 会话变量 `blacklist_backup_routing` 现在默认值为 `TABLET_HASH`，而不是 `CIRCULAR`。当某个计算节点不可用时，其 tablet 会被均匀分散到剩余节点上，并且每个 tablet 在不同查询中都会分配到相同的备份节点，因此其 Data Cache 只会在一个节点上预热。[#81723](https://github.com/StarRocks/starrocks/pull/81723)
- 当新列既未指定聚合函数也未指定 `KEY` 关键字时，对聚合表执行的 `ALTER TABLE ... ADD COLUMN` 现在会被拒绝。此前，这样的列会被静默地作为 key 列添加，从而改变了该表的聚合粒度。要恢复之前的行为，可将 FE 配置项 `allow_implicit_key_column_in_agg_add_column` 设置为 `true`。[#79102](https://github.com/StarRocks/starrocks/pull/79102)
- 为虚拟列保留的名称，例如 `_tablet_id_` 和 `_row_id_`，不能再用作表的列名。此前，这类列可以被创建，但无法被查询。[#78090](https://github.com/StarRocks/starrocks/pull/78090)
- 在 external catalog 上执行 `SHOW DATABASES FROM <catalog>` 现在需要该 catalog 的权限，与 `SET CATALOG` 保持一致。[#81414](https://github.com/StarRocks/starrocks/pull/81414)
- 读取 Hive 文本表（OpenCSVSerde 和 LazySimpleSerDe）时，现在会遵循 Hive 对引号字符、`ESCAPED BY`、文本格式下 MAP 值以及行拆分的语义。受影响数据的查询结果可能与之前的版本不同。[#75595](https://github.com/StarRocks/starrocks/pull/75595)
- 会话变量 `avro_use_jni_reader` 默认值为 `false`，因此外部 catalog（例如 Hive）中的 Avro 数据会使用原生 Avro reader 读取，而非 JNI reader。在 v4.1.1 及更高的 v4.1 补丁版本中，其默认值为 `true`。原生 Avro reader 仅支持 `null`、`deflate` 和 `snappy` 编解码器。对于使用其他编解码器（例如 `bzip2`）压缩的 Avro 数据，请将 `avro_use_jni_reader` 设置为 `true`。[#73615](https://github.com/StarRocks/starrocks/pull/73615)
- Iceberg 的 `uuid` 列现在映射为 `VARCHAR(36)`，并返回规范的 UUID 字符串（例如 `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`），而不是 16 字节的 `VARBINARY` 值。在推断 Parquet 文件的表结构时（例如通过 `FILES()`），带有 UUID 逻辑类型的 `FIXED_LEN_BYTE_ARRAY` 列会被推断为 `VARCHAR(36)`，而不带逻辑类型的 `FIXED_LEN_BYTE_ARRAY` 列会被推断为 `VARBINARY`，而不是 `VARCHAR`。[#70479](https://github.com/StarRocks/starrocks/pull/70479)
- 新会话变量 `paimon_reader_mode` 的默认值为 `AUTO`，此时 StarRocks 无法直接以原始数据文件读取的 Paimon splits，在兼容的情况下现在会使用原生 C++ reader（paimon-cpp）读取，而不是 JNI reader。不兼容的 splits 仍使用 JNI reader。将 `paimon_reader_mode` 设置为 `JNI` 可强制使用 JNI reader，设置为 `NATIVE` 则要求必须使用 paimon-cpp。[#78189](https://github.com/StarRocks/starrocks/pull/78189) [#78563](https://github.com/StarRocks/starrocks/pull/78563) [#79856](https://github.com/StarRocks/starrocks/pull/79856)
- 在存算分离集群中，水平 Compaction 默认不再将其输入数据写入 Data Cache，从而避免驱逐查询正在使用的数据。要恢复之前的行为，可将 BE 配置项 `lake_enable_horizontal_compaction_fill_data_cache` 设置为 `true`。[#76859](https://github.com/StarRocks/starrocks/pull/76859)
- 旧版 `ai_query` 函数已被移除。请使用由 AI 提供商支持的 AI 函数，例如 `ai_complete`。BE 配置项 `llm_cache_size`、`llm_max_concurrent_queries` 和 `llm_max_queue_size` 已被移除。[#81607](https://github.com/StarRocks/starrocks/pull/81607)
- FE 配置项 `history_job_keep_max_num` 的默认值从 `1000` 增大为 `10000`。[#80583](https://github.com/StarRocks/starrocks/pull/80583)
- FE 推荐使用 JDK 21，并在 JDK 17 上启动时打印警告。不再读取 `JAVA_OPTS_FOR_JDK_*` 变量，请改用 `JAVA_OPTS`。[#76058](https://github.com/StarRocks/starrocks/pull/76058) [#78352](https://github.com/StarRocks/starrocks/pull/78352)

### 存算分离架构 {/* #shared-data-architecture */}

- **默认采用 Range 分布，并支持更丰富的 DDL**

  Range 分布成为存算分离集群的默认分布方式（参见行为变更），并且 Range 分布表现已支持更多 DDL 操作：更改 key 列和排序键列、新增或删除 key 列、拓宽整数类型的排序键列、带独立排序键的 `ADD ROLLUP`、多个 rollup、同步物化视图、增量物化视图的 RANGE 分布，以及在线 `ALTER MATERIALIZED VIEW ... ORDER BY`。数据也可以迁移到 Range 分布中，并且可以从主键索引推导出拆分边界。[#75067](https://github.com/StarRocks/starrocks/pull/75067) [#76047](https://github.com/StarRocks/starrocks/pull/76047) [#76717](https://github.com/StarRocks/starrocks/pull/76717) [#75618](https://github.com/StarRocks/starrocks/pull/75618) [#76473](https://github.com/StarRocks/starrocks/pull/76473) [#81071](https://github.com/StarRocks/starrocks/pull/81071) [#77214](https://github.com/StarRocks/starrocks/pull/77214) [#75928](https://github.com/StarRocks/starrocks/pull/75928) [#77360](https://github.com/StarRocks/starrocks/pull/77360) [#77654](https://github.com/StarRocks/starrocks/pull/77654)

- **多节点写入单个 Tablet**

  现在多个计算节点可以在一次导入中写入同一个 tablet，它们生成的部分事务日志会在提交时合并。导入到 tablet 数少于计算节点数的分区时，不再受限于单个节点的瓶颈。会话变量 `lake_multi_node_tablet_write_mode` 控制此行为，默认值为 `auto`。运行时创建的分区以及自动分桶的子分区同样会将写入分散到各计算节点。[#79378](https://github.com/StarRocks/starrocks/pull/79378) [#79507](https://github.com/StarRocks/starrocks/pull/79507) [#79892](https://github.com/StarRocks/starrocks/pull/79892)

- **大 Tablet 和倾斜 Tablet 的并行扫描**

  现在一个较大的 tablet 可以由多个扫描算子并行扫描，并且倾斜的大 tablet 会自动在各扫描算子之间拆分。[#76364](https://github.com/StarRocks/starrocks/pull/76364) [#76353](https://github.com/StarRocks/starrocks/pull/76353) [#76415](https://github.com/StarRocks/starrocks/pull/76415) [#76450](https://github.com/StarRocks/starrocks/pull/76450)

- 基于采样的 tablet 预拆分现在也适用于增量物化视图刷新的目标分区，并且导入 Profile 会展示预拆分阶段。[#78041](https://github.com/StarRocks/starrocks/pull/78041) [#78020](https://github.com/StarRocks/starrocks/pull/78020)

- 支持为 cloud-native 表创建轻量级 tablet，由表属性 `light_weight_tablet_creation` 和 FE 配置项 `lake_enable_light_weight_tablet_creation`（默认值为 `false`）控制。为新分区、schema change 和 rollup 创建 tablet 时，将跳过向对象存储写入初始 tablet 元数据的步骤。[#73422](https://github.com/StarRocks/starrocks/pull/73422) [#73845](https://github.com/StarRocks/starrocks/pull/73845) [#74132](https://github.com/StarRocks/starrocks/pull/74132)

- 支持为 cloud-native 表（包括 Range 分布表）提供新增和删除索引的快速路径（Index Delta Group）。[#71689](https://github.com/StarRocks/starrocks/pull/71689) [#75791](https://github.com/StarRocks/starrocks/pull/75791)

- 支持由 FE 驱动的有界、增量式 vacuum 轮次。[#76848](https://github.com/StarRocks/starrocks/pull/76848) [#81558](https://github.com/StarRocks/starrocks/pull/81558) [#81571](https://github.com/StarRocks/starrocks/pull/81571)

- 支持为存算分离集群的 base compaction 设置时间窗口和时间间隔，并且会跳过对 compaction score 为零的 tablet 的自动 Compaction。[#79900](https://github.com/StarRocks/starrocks/pull/79900) [#80549](https://github.com/StarRocks/starrocks/pull/80549)

- 支持在仅涉及元数据的 schema change 运行期间执行 `ADD PARTITION`。[#74658](https://github.com/StarRocks/starrocks/pull/74658)

- 支持使用 `CANCEL ALTER TABLE ... FORCE` 取消卡在 publish 阶段的 alter 任务。[#73828](https://github.com/StarRocks/starrocks/pull/73828)

- 当查询所需的 tablet 元数据版本已被 vacuum 时，该查询会被重新规划并重试。[#79227](https://github.com/StarRocks/starrocks/pull/79227)

- 支持动态修改 cloud-native 表的 `datacache.enable` 属性。[#69011](https://github.com/StarRocks/starrocks/pull/69011)

- 支持虚拟列 `_tablet_id_`、`_row_id_` 和 `_segment_id_`。[#66214](https://github.com/StarRocks/starrocks/pull/66214) [#68938](https://github.com/StarRocks/starrocks/pull/68938)

- 支持为存储卷持久化 AWS web identity 凭证。[#77638](https://github.com/StarRocks/starrocks/pull/77638)

- 为存算分离集群中的主键索引缓存新增内存明细和加载次数统计。[#80676](https://github.com/StarRocks/starrocks/pull/80676)

- FE 配置项 `lake_autovacuum_parallel_partitions` 现在可以动态修改，并且 vacuum 会在各分区之间公平调度。[#75763](https://github.com/StarRocks/starrocks/pull/75763)

### 向量搜索 {/* #vector-search */}

- **存算分离集群中的向量索引**

  存算分离集群现在支持向量索引。向量索引会在表所属的 Warehouse 中异步构建，其构建会围绕 Compaction 进行调度。您可以使用 `ALTER TABLE ... ADD INDEX` 为现有表添加向量索引。向量索引不再需要 FE 配置项 `enable_experimental_vector`，该配置项已被移除。[#72073](https://github.com/StarRocks/starrocks/pull/72073) [#72076](https://github.com/StarRocks/starrocks/pull/72076) [#72070](https://github.com/StarRocks/starrocks/pull/72070) [#74212](https://github.com/StarRocks/starrocks/pull/74212) [#75865](https://github.com/StarRocks/starrocks/pull/75865) [#72926](https://github.com/StarRocks/starrocks/pull/72926) [#75542](https://github.com/StarRocks/starrocks/pull/75542) [#77004](https://github.com/StarRocks/starrocks/pull/77004)

- **带过滤条件的向量搜索**

  支持带过滤谓词的向量搜索预过滤策略，并支持对无法下推到索引的谓词执行 ANN 搜索。[#74715](https://github.com/StarRocks/starrocks/pull/74715) [#78094](https://github.com/StarRocks/starrocks/pull/78094)

- **HNSW 量化与调优**

  支持 HNSW 索引的 SQ4、SQ8 和 PQ 量化、自适应 `ef_search`，以及用户可控的 ANN refine 选项。[#73276](https://github.com/StarRocks/starrocks/pull/73276) [#72999](https://github.com/StarRocks/starrocks/pull/72999) [#74533](https://github.com/StarRocks/starrocks/pull/74533)

- 支持使用内积距离的向量索引。[#77614](https://github.com/StarRocks/starrocks/pull/77614)

- 支持通过 `CAST(? AS ARRAY<FLOAT>)` 在预处理语句中进行向量搜索。[#73585](https://github.com/StarRocks/starrocks/pull/73585)

- 支持 HNSW 向量查询的全局延迟物化。[#73584](https://github.com/StarRocks/starrocks/pull/73584)

- 新增带有 TTL 淘汰机制和缓存未命中时异步加载的向量索引缓存。[#73508](https://github.com/StarRocks/starrocks/pull/73508) [#77349](https://github.com/StarRocks/starrocks/pull/77349) [#77416](https://github.com/StarRocks/starrocks/pull/77416)

- 在查询概要中新增向量索引统计信息，并在 `information_schema.partitions_meta` 中暴露异步向量索引的已构建版本。[#77353](https://github.com/StarRocks/starrocks/pull/77353) [#74359](https://github.com/StarRocks/starrocks/pull/74359)

### AI 函数 {/* #ai-functions */}

- **SQL 托管的 AI 提供商**

  为 `chat`、`embedding` 和 `rerank` 类型的 AI 提供商支持 `CREATE`、`ALTER`、`DROP`、`SHOW`、`DESC` 和 `SET DEFAULT`。API 密钥在 `SHOW` 和 `DESC` 的输出以及审计日志中会被遮蔽。[#79008](https://github.com/StarRocks/starrocks/pull/79008) [#79066](https://github.com/StarRocks/starrocks/pull/79066)

- **AI 函数**

  新增 `ai_complete` 和 `ai_embed`，这两个函数会异步调用 AI 提供商，同时新增文本函数 `ai_sentiment`、`ai_classify`、`ai_extract`、`ai_fix_grammar`、`ai_redact`、`ai_translate`、`ai_similarity`、`ai_summarize` 和 `ai_filter`。[#76816](https://github.com/StarRocks/starrocks/pull/76816) [#78807](https://github.com/StarRocks/starrocks/pull/78807) [#81415](https://github.com/StarRocks/starrocks/pull/81415)

- **多模态输入**

  新增只读的 `FILE` 类型。Paimon 的 `BLOB` 列会被读取为 `FILE`，并且 `ai_complete` 和 `ai_embed` 支持接受 `FILE` 类型的输入。[#79390](https://github.com/StarRocks/starrocks/pull/79390) [#80350](https://github.com/StarRocks/starrocks/pull/80350)

- 支持对 AI 函数和 AI 提供商设置权限。[#79328](https://github.com/StarRocks/starrocks/pull/79328)

- 在查询概要和审计日志中新增 AI 执行统计信息。[#78880](https://github.com/StarRocks/starrocks/pull/78880)

- 将 Top-N 下推到 AI 函数投影之下，以减少 AI 调用次数。[#78779](https://github.com/StarRocks/starrocks/pull/78779)

### 地理空间分析 {/* #geospatial-analytics */}

- **原生 GEOMETRY 和 GEOGRAPHY 类型**

  新增原生的 `GEOMETRY` 和 `GEOGRAPHY` 类型。您可以在 Iceberg 表中查询标量和嵌套地理空间列，通过 MySQL 协议以 WKB 形式返回值，并在 SRID 4326 和 3857 之间进行转换。[#78916](https://github.com/StarRocks/starrocks/pull/78916) [#78999](https://github.com/StarRocks/starrocks/pull/78999) [#79005](https://github.com/StarRocks/starrocks/pull/79005) [#79043](https://github.com/StarRocks/starrocks/pull/79043) [#79642](https://github.com/StarRocks/starrocks/pull/79642) [#79723](https://github.com/StarRocks/starrocks/pull/79723) [#79110](https://github.com/StarRocks/starrocks/pull/79110) [#83357](https://github.com/StarRocks/starrocks/pull/83357) [#83472](https://github.com/StarRocks/starrocks/pull/83472) [#83617](https://github.com/StarRocks/starrocks/pull/83617) [#83063](https://github.com/StarRocks/starrocks/pull/83063) [#79035](https://github.com/StarRocks/starrocks/pull/79035) [#79999](https://github.com/StarRocks/starrocks/pull/79999)

- **空间函数与 H3 函数**

  新增 WKT 和 WKB 的构造函数与序列化函数、包含谓词（如 `ST_Contains`、`ST_Within`、`ST_Covers` 和 `ST_CoveredBy`）、距离谓词、度量与属性函数、多边形叠加函数（包括 `ST_Intersection`、`ST_Buffer`、`ST_SimplifyPreserveTopology`）、`ST_CoverageSimplify` 窗口函数以及 H3 函数。[#79439](https://github.com/StarRocks/starrocks/pull/79439) [#79525](https://github.com/StarRocks/starrocks/pull/79525) [#79730](https://github.com/StarRocks/starrocks/pull/79730) [#79786](https://github.com/StarRocks/starrocks/pull/79786) [#79808](https://github.com/StarRocks/starrocks/pull/79808) [#79903](https://github.com/StarRocks/starrocks/pull/79903) [#79964](https://github.com/StarRocks/starrocks/pull/79964) [#80052](https://github.com/StarRocks/starrocks/pull/80052) [#80055](https://github.com/StarRocks/starrocks/pull/80055) [#80058](https://github.com/StarRocks/starrocks/pull/80058) [#80064](https://github.com/StarRocks/starrocks/pull/80064) [#80073](https://github.com/StarRocks/starrocks/pull/80073) [#80037](https://github.com/StarRocks/starrocks/pull/80037)

### 数据湖分析 {/* #data-lake-analytics */}

- **Iceberg UPDATE 与 MERGE INTO**

  支持在 Iceberg 表上使用 `UPDATE` 和 `MERGE INTO`，并支持在 Iceberg 分支上使用 `DELETE`、`UPDATE` 和 `MERGE INTO`。[#72884](https://github.com/StarRocks/starrocks/pull/72884) [#73203](https://github.com/StarRocks/starrocks/pull/73203) [#72064](https://github.com/StarRocks/starrocks/pull/72064) [#73707](https://github.com/StarRocks/starrocks/pull/73707) [#74725](https://github.com/StarRocks/starrocks/pull/74725) [#81554](https://github.com/StarRocks/starrocks/pull/81554)

- **Iceberg 元数据表与表维护**

  新增 `$properties`、`$entries` 以及 all-snapshots 元数据表、`add_equality_delete_files` 存储过程、`ALTER TABLE ... REPLACE PARTITION COLUMN`，并支持向 Iceberg v3 表添加带有默认值的 `NOT NULL` 列。将 Iceberg 库升级到 1.11.0。[#68504](https://github.com/StarRocks/starrocks/pull/68504) [#81551](https://github.com/StarRocks/starrocks/pull/81551) [#81129](https://github.com/StarRocks/starrocks/pull/81129) [#70508](https://github.com/StarRocks/starrocks/pull/70508) [#81670](https://github.com/StarRocks/starrocks/pull/81670) [#81550](https://github.com/StarRocks/starrocks/pull/81550) [#79870](https://github.com/StarRocks/starrocks/pull/79870)

- **Iceberg 中的 Shredded VARIANT**

  支持读取 Iceberg Parquet 文件中的 shredded VARIANT 列，支持按类型路径读取、子字段裁剪，以及基于 shredded Parquet 统计信息的谓词下推。[#69884](https://github.com/StarRocks/starrocks/pull/69884) [#71077](https://github.com/StarRocks/starrocks/pull/71077) [#71741](https://github.com/StarRocks/starrocks/pull/71741) [#71315](https://github.com/StarRocks/starrocks/pull/71315) [#70291](https://github.com/StarRocks/starrocks/pull/70291)

- **原生 Paimon 读取器**

  新增适用于 Paimon 表的原生 C++ 读取器（paimon-cpp），`AUTO` 模式现在会优先为兼容的 split 使用该读取器（请参阅行为变更），并支持 `DATE` 和 `DECIMAL` 谓词下推。同时支持 Paimon VARIANT 类型、Paimon deletion vector v2，以及在 Paimon 表上使用 `TRUNCATE`。将 Paimon 库升级到 2.0.0。[#76898](https://github.com/StarRocks/starrocks/pull/76898) [#78189](https://github.com/StarRocks/starrocks/pull/78189) [#78563](https://github.com/StarRocks/starrocks/pull/78563) [#79129](https://github.com/StarRocks/starrocks/pull/79129) [#79856](https://github.com/StarRocks/starrocks/pull/79856) [#78074](https://github.com/StarRocks/starrocks/pull/78074) [#78124](https://github.com/StarRocks/starrocks/pull/78124) [#72249](https://github.com/StarRocks/starrocks/pull/72249) [#67559](https://github.com/StarRocks/starrocks/pull/67559) [#79390](https://github.com/StarRocks/starrocks/pull/79390)

- **Apache Fluss Catalog**

  支持通过 Fluss catalog 读取 Apache Fluss 表。仅支持 `table.datalake.enabled` 设置为 `true` 且使用 Paimon 作为湖仓存储的表。[#72424](https://github.com/StarRocks/starrocks/pull/72424) [#81503](https://github.com/StarRocks/starrocks/pull/81503)

- 新增 benchmark catalog，这是一个内置的 catalog，可在查询时生成 TPC-H、TPC-DS 和 SSB 数据，因此您无需导入数据即可查询这些模式。[#68269](https://github.com/StarRocks/starrocks/pull/68269) [#68376](https://github.com/StarRocks/starrocks/pull/68376)

- 支持在 JDBC catalog 中执行原生查询，并为 JDBC catalog 新增 `schema_resolver` 属性。[#72005](https://github.com/StarRocks/starrocks/pull/72005) [#68682](https://github.com/StarRocks/starrocks/pull/68682)

- 支持为 Iceberg JDBC catalog 自定义 catalog 名称。[#75966](https://github.com/StarRocks/starrocks/pull/75966)

- 支持 ODPS catalog 的自动和手动元数据刷新。[#69954](https://github.com/StarRocks/starrocks/pull/69954)

- 支持 Hive 表 sink 的全局 shuffle。[#74121](https://github.com/StarRocks/starrocks/pull/74121)

- 统一 catalog 中支持 `TRUNCATE` 和 `ALTER TABLE`。[#77749](https://github.com/StarRocks/starrocks/pull/77749)

- 将 JOIN 运行时过滤器下推到 Parquet 读取器以进行行级过滤，并降低 Parquet 解码的 CPU 开销。[#77467](https://github.com/StarRocks/starrocks/pull/77467) [#73288](https://github.com/StarRocks/starrocks/pull/73288) [#81535](https://github.com/StarRocks/starrocks/pull/81535)

- 减少规划扫描包含大量文件的 Iceberg 表时的 FE CPU 使用率。[#81709](https://github.com/StarRocks/starrocks/pull/81709)

- 外部表统计信息采集现在可以容忍繁忙的 BE，支持跨多次运行恢复，并根据已采集的行数进行估算。[#81526](https://github.com/StarRocks/starrocks/pull/81526)

- 外部文件的损坏数据缓存条目会被丢弃，并从远端存储重新读取该文件。[#81555](https://github.com/StarRocks/starrocks/pull/81555)

- 新增 BE 配置项 `s3_multipart_equal_part_size`（默认值 `false`），用于等大小的 S3 分片上传。[#80377](https://github.com/StarRocks/starrocks/pull/80377)

- 将 Delta Kernel 升级至 4.3。[#75535](https://github.com/StarRocks/starrocks/pull/75535)

### 数据导入与存储 {/* #loading-and-storage */}

- 在 Stream Load 中支持 Apache Arrow 格式。[#74593](https://github.com/StarRocks/starrocks/pull/74593)
- 支持导入 Debezium JSON 数据。[#71537](https://github.com/StarRocks/starrocks/pull/71537)
- 支持导入压缩的 JSON 文件。[#61786](https://github.com/StarRocks/starrocks/pull/61786)
- 支持在 Pipeline Engine 上运行 Stream Load 和 Routine Load，由 FE 配置项 `enable_pipeline_stream_load` 和 `enable_pipeline_routine_load`（默认均为 `false`）控制。[#76201](https://github.com/StarRocks/starrocks/pull/76201)
- 支持将被拒绝的记录写入系统表，由 BE 配置项 `enable_rejected_record_sync`（默认值 `false`）控制。[#71761](https://github.com/StarRocks/starrocks/pull/71761)
- 为大型字符串和 JSON 列支持使用共享字典的按列 ZSTD 压缩。[#76871](https://github.com/StarRocks/starrocks/pull/76871)
- 为使用英文解析器的内置 GIN 倒排索引支持 `lower_case` 属性。默认值 `true` 保持大小写不敏感匹配。设置为 `false` 可实现大小写敏感匹配。[#75202](https://github.com/StarRocks/starrocks/pull/75202)
- 为字符串列新增增量偏移页编码，相较绝对偏移具有更好的压缩效果。该功能由 BE 配置项 `enable_binary_plain_delta_offset` 控制，默认禁用（请参阅降级说明）。[#74574](https://github.com/StarRocks/starrocks/pull/74574) [#84586](https://github.com/StarRocks/starrocks/pull/84586)
- `information_schema.loads` 中的时间列现在具有毫秒精度。[#73740](https://github.com/StarRocks/starrocks/pull/73740)

### 查询引擎 {/* #query-engine */}

- 全局延迟物化默认启用（请参阅行为变更），采用自适应策略，并支持原生扫描。[#70412](https://github.com/StarRocks/starrocks/pull/70412) [#70618](https://github.com/StarRocks/starrocks/pull/70618) [#69753](https://github.com/StarRocks/starrocks/pull/69753)
- 可在同一 JOIN 中检测 NULL 倾斜和最常见值倾斜。[#78350](https://github.com/StarRocks/starrocks/pull/78350)
- 新增 `[merge_sort]` 窗口提示，以及一条优化器规则，针对分区键存在倾斜的窗口函数使用归并排序。[#76903](https://github.com/StarRocks/starrocks/pull/76903) [#76905](https://github.com/StarRocks/starrocks/pull/76905)
- 改进 Runtime Filter：Runtime Filter worker 在每个 BE 上运行于多个线程中，全局 Runtime Filter 在无法使用时会降级为直通而不是被丢弃，Runtime Filter 可以横向下推，并且单调的 Runtime Filter 表达式可以使用索引。[#81669](https://github.com/StarRocks/starrocks/pull/81669) [#81671](https://github.com/StarRocks/starrocks/pull/81671) [#81539](https://github.com/StarRocks/starrocks/pull/81539) [#76720](https://github.com/StarRocks/starrocks/pull/76720)
- 支持 CTE 的物化提示，并新增 `materialize()` 函数作为优化屏障。[#70802](https://github.com/StarRocks/starrocks/pull/70802) [#71808](https://github.com/StarRocks/starrocks/pull/71808)
- 在 ETL 执行模式下支持查询队列。[#69522](https://github.com/StarRocks/starrocks/pull/69522)
- 支持对 `date_trunc` 谓词进行 zone map 裁剪。[#79021](https://github.com/StarRocks/starrocks/pull/79021)
- 通过级联聚合计算 `ROLLUP` 级别。[#81525](https://github.com/StarRocks/starrocks/pull/81525)
- 通过感知 NULL 的直方图、通过谓词传播 MCV，以及为更多函数和操作符提供统计信息，改进了基数估算。[#78865](https://github.com/StarRocks/starrocks/pull/78865) [#73452](https://github.com/StarRocks/starrocks/pull/73452) [#73489](https://github.com/StarRocks/starrocks/pull/73489) [#75812](https://github.com/StarRocks/starrocks/pull/75812) [#77415](https://github.com/StarRocks/starrocks/pull/77415) [#79230](https://github.com/StarRocks/starrocks/pull/79230) [#77850](https://github.com/StarRocks/starrocks/pull/77850) [#80858](https://github.com/StarRocks/starrocks/pull/80858)
- 将低基数优化扩展到 `array_agg`、struct、`UNION ALL` 和 CTE。[#68842](https://github.com/StarRocks/starrocks/pull/68842) [#66713](https://github.com/StarRocks/starrocks/pull/66713) [#67359](https://github.com/StarRocks/starrocks/pull/67359) [#71169](https://github.com/StarRocks/starrocks/pull/71169) [#72781](https://github.com/StarRocks/starrocks/pull/72781)
- 查询转储（Query Dump）现在可以捕获外部 Iceberg 和 Hive 表、列的最小/最大统计信息、直方图以及低基数字典，以便回放。[#76936](https://github.com/StarRocks/starrocks/pull/76936) [#77002](https://github.com/StarRocks/starrocks/pull/77002) [#76432](https://github.com/StarRocks/starrocks/pull/76432) [#76941](https://github.com/StarRocks/starrocks/pull/76941)
- 通过 NEON 和 CRC32C 加速提升 ARM64 上的性能，并升级压缩库。[#78737](https://github.com/StarRocks/starrocks/pull/78737) [#79031](https://github.com/StarRocks/starrocks/pull/79031) [#78457](https://github.com/StarRocks/starrocks/pull/78457) [#78566](https://github.com/StarRocks/starrocks/pull/78566) [#73486](https://github.com/StarRocks/starrocks/pull/73486)
- 为 SQL Plan Manager 和 Plan Advisor 新增指标。[#71471](https://github.com/StarRocks/starrocks/pull/71471) [#71468](https://github.com/StarRocks/starrocks/pull/71468)

### 函数与 SQL 语法 {/* #functions-and-sql-syntax */}

- 新增以下函数：
  - `ds_theta_accumulate`、`ds_theta_combine`、`ds_theta_intersect_cond_agg`、`ds_theta_estimate`，以及相关的 Apache DataSketches Theta sketch 函数。[#76311](https://github.com/StarRocks/starrocks/pull/76311)
  - `min_n` 和 `max_n`。[#63807](https://github.com/StarRocks/starrocks/pull/63807)
  - `regexp_position`。[#67252](https://github.com/StarRocks/starrocks/pull/67252)
  - `http_request`：从 SQL 发送 HTTP 或 HTTPS 请求。请求受允许列表限制，默认阻止访问私有网络。[#66206](https://github.com/StarRocks/starrocks/pull/66206)
  - `xx_hash32`、`xx_hash64` 和 `xx_hash3_32`。[#74445](https://github.com/StarRocks/starrocks/pull/74445)
  - `blake3`：使用 BLAKE3 算法将字符串哈希为 256 位十六进制字符串。[#72801](https://github.com/StarRocks/starrocks/pull/72801)
  - `get_json_scalar` 和 `is_json_scalar`。[#68815](https://github.com/StarRocks/starrocks/pull/68815) [#66050](https://github.com/StarRocks/starrocks/pull/66050)
  - `materialize`。[#71808](https://github.com/StarRocks/starrocks/pull/71808)
- 提供以下函数或语法扩展：
  - 支持 GROUP BY ALL。[#70274](https://github.com/StarRocks/starrocks/pull/70274)
  - 支持 PostgreSQL 风格的 `::` 转换简写语法。[#72330](https://github.com/StarRocks/starrocks/pull/72330)
  - 支持在窗口函数中使用带偏移量的 `RANGE` 窗口帧。[#73030](https://github.com/StarRocks/starrocks/pull/73030)
  - 支持将 `STRING_AGG` 作为 `GROUP_CONCAT` 的语法糖。[#64704](https://github.com/StarRocks/starrocks/pull/64704)
  - 支持兼容 MySQL 的 `TRIM([{BOTH | LEADING | TRAILING}] FROM str)`。[#73680](https://github.com/StarRocks/starrocks/pull/73680)
  - 支持在标量函数中使用命名参数。[#66344](https://github.com/StarRocks/starrocks/pull/66344)
  - 支持 `INTERVAL` 值的乘法和除法运算，以及在时间戳运算中使用 `QUARTER` 单位。[#68407](https://github.com/StarRocks/starrocks/pull/68407) [#75941](https://github.com/StarRocks/starrocks/pull/75941)
  - 支持包含 `MATCH` 表达式的 `OR` 条件。[#68311](https://github.com/StarRocks/starrocks/pull/68311)
  - 支持在 `ngram_search` 函数中使用 UTF-8。[#67207](https://github.com/StarRocks/starrocks/pull/67207)
  - 支持将 VARIANT 字符串转换为数值和时间类型，并支持对 VARIANT 数组执行 `UNNEST`。[#79096](https://github.com/StarRocks/starrocks/pull/79096) [#79079](https://github.com/StarRocks/starrocks/pull/79079)
  - 支持 `SHOW CREATE FUNCTION`。[#73519](https://github.com/StarRocks/starrocks/pull/73519)
  - 支持 `SHOW WARNINGS` 和 `SHOW ERRORS`。[#75176](https://github.com/StarRocks/starrocks/pull/75176)
  - 新增用于严格类型检查的 SQL 模式 `FORBID_INVALID_IMPLICIT_CAST`。[#71998](https://github.com/StarRocks/starrocks/pull/71998)
  - 新增会话变量 `max_array_length`。[#77913](https://github.com/StarRocks/starrocks/pull/77913)
  - 新增会话变量 `default_view_sql_security`，用于设置 `CREATE VIEW` 的默认 SQL SECURITY。[#75530](https://github.com/StarRocks/starrocks/pull/75530)
  - 在 Trino 方言中，`date()` 遵循 Trino 语义，因此分区裁剪适用于其上的谓词。[#69365](https://github.com/StarRocks/starrocks/pull/69365)

### 物化视图 {/* #materialized-views */}

- `EXPLAIN REFRESH` 可解释为什么一个已是最新状态的物化视图没有刷新计划。[#76952](https://github.com/StarRocks/starrocks/pull/76952)
- 仅涉及分桶的基表 `OPTIMIZE` 不再导致其物化视图失效。[#70786](https://github.com/StarRocks/starrocks/pull/70786)

### 管理与可观测性 {/* #management--observability */}

- 支持为 `BACKUP` 设置 `ttl` 属性，并新增 `DROP SNAPSHOT` 语句。[#78092](https://github.com/StarRocks/starrocks/pull/78092)
- 在 `RESTORE` 期间校验快照文件的完整性。[#77732](https://github.com/StarRocks/starrocks/pull/77732)
- 支持 `ALTER SYSTEM TRANSFER LEADER`，并可安全地就地降级 leader。[#75592](https://github.com/StarRocks/starrocks/pull/75592)
- 支持为资源组设置 `mem_used_pct_limit` 属性，当该组内存使用达到限制时，将停止接纳该组的排队查询。[#77213](https://github.com/StarRocks/starrocks/pull/77213)
- 支持在多个 BE 或 CN 节点上执行 `ADMIN EXECUTE`。[#73339](https://github.com/StarRocks/starrocks/pull/73339)
- 记录每个分区的最后更新时间和最后一次查询访问时间，并在 FE 重启后持久化这些信息。[#76637](https://github.com/StarRocks/starrocks/pull/76637) [#77341](https://github.com/StarRocks/starrocks/pull/77341)
- 支持通过自定义 query ID 获取查询 Query Profile，并支持分析 `last_query_id()` 的 Query Profile。[#79108](https://github.com/StarRocks/starrocks/pull/79108) [#64557](https://github.com/StarRocks/starrocks/pull/64557)
- 新增 FE Profile 日志的延迟阈值，并提升 Query Profile 的可读性，同时减小其体积。[#69396](https://github.com/StarRocks/starrocks/pull/69396) [#65975](https://github.com/StarRocks/starrocks/pull/65975) [#70388](https://github.com/StarRocks/starrocks/pull/70388) [#80089](https://github.com/StarRocks/starrocks/pull/80089)
- 在 `current_queries` 中显示处于规划阶段的查询。[#69351](https://github.com/StarRocks/starrocks/pull/69351)
- 对于多语句请求，每条语句写入一条审计日志记录。[#71194](https://github.com/StarRocks/starrocks/pull/71194)
- 支持按大小滚动 FE edit log（`edit_log_roll_bytes`）、可配置的 FE 日志滚动策略，以及针对 FE 元数据目录的可配置空闲磁盘阈值。[#75728](https://github.com/StarRocks/starrocks/pull/75728) [#76760](https://github.com/StarRocks/starrocks/pull/76760) [#78231](https://github.com/StarRocks/starrocks/pull/78231)
- 新增构建信息、保留 journal 以及统计信息缓存相关指标。[#77359](https://github.com/StarRocks/starrocks/pull/77359) [#78234](https://github.com/StarRocks/starrocks/pull/78234) [#76044](https://github.com/StarRocks/starrocks/pull/76044)
- 支持为单个 UDF 设置 `service_url`，用于连接外部 Python UDF worker、启动 Python UDF worker 进程的启动器，以及为 Java UDF 支持 Arrow 输入。[#76466](https://github.com/StarRocks/starrocks/pull/76466) [#80091](https://github.com/StarRocks/starrocks/pull/80091) [#75907](https://github.com/StarRocks/starrocks/pull/75907)
- 支持 MySQL 压缩协议（zlib 和 zstd）。[#80180](https://github.com/StarRocks/starrocks/pull/80180)
- 为 FE 和 BE 提供 Debian（.deb）安装包。[#68821](https://github.com/StarRocks/starrocks/pull/68821)
- 新增 BE 配置项 `enable_stop_be_action`，用于控制 `/api/_stop_be` 端点。[#74336](https://github.com/StarRocks/starrocks/pull/74336)
- FE 配置项 `label_clean_interval_second` 现在可以动态修改。[#78926](https://github.com/StarRocks/starrocks/pull/78926)

### 安全性 {/* #security-1 */}

- 安全集成可以从已验证令牌的某个声明中读取用户组，并且安全集成用户可以通过 HTTP、Arrow Flight SQL 以及导入 RPC 进行身份验证。[#80942](https://github.com/StarRocks/starrocks/pull/80942) [#80940](https://github.com/StarRocks/starrocks/pull/80940)
- 新增 catalog 属性 `ranger.plugin.hive.catalog_prefix.enabled`，它会为 Ranger Hive 的 `database` 资源添加 catalog 名称作为前缀。[#80545](https://github.com/StarRocks/starrocks/pull/80545)
- 支持对视图和物化视图的 EXPORT 权限。[#79621](https://github.com/StarRocks/starrocks/pull/79621)
- 限制 JSON 解析器的嵌套深度。[#79530](https://github.com/StarRocks/starrocks/pull/79530)
- 将 OpenSSL 升级到 3.5.7、krb5 升级到 1.21.3、protobuf-java 升级到 3.25.9。[#77971](https://github.com/StarRocks/starrocks/pull/77971) [#78565](https://github.com/StarRocks/starrocks/pull/78565)
