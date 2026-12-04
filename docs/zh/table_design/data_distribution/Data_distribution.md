---
displayed_sidebar: docs
keywords: ['fenqu','fentong', 'lengre']
toc_max_heading_level: 4
description: 分区与分桶
sidebar_position: 30
products: [oss, enterprise, cloud, anywhere]
---

# 数据分布

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

建表时，您可以通过设置合理的分区和分桶，实现数据均匀分布和查询性能提升。数据均匀分布是指数据按照一定规则划分为子集，并且均衡地分布在不同节点上。查询时能够有效裁剪数据扫描量，最大限度地利用集群的并发性能，从而提升查询性能。

> **说明**
>
> - 您在建表时设置数据分布后，如果业务场景查询模式和数据特点发生变化，则自 3.2 版本起，StarRocks 支持您[在建表后修改一些数据分布相关属性](#建表后优化数据分布自-32)，以满足最新业务场景对查询性能的要求。
> - 自 3.1 版本起，您在建表和新增分区时可以不设置分桶键（即 DISTRIBUTED BY 子句）。StarRocks 默认使用随机分桶，将数据随机地分布在分区的所有分桶中。更多信息，请参见[随机分桶](#随机分桶自-v31)。
> - 自 2.5.7 版本起，您在建表和新增分区时可以不设置分桶数量 (BUCKETS)。StarRocks 默认自动设置分桶数量，如果自动设置分桶数量后性能未能达到预期，并且您比较熟悉分桶机制，则您也可以[手动设置分桶数量](#设置分桶数量)。

## 功能简介

### 常见的数据分布方式

现代分布式数据库中，常见的数据分布方式有如下几种：Round-Robin、Range、List 和 Hash。如下图所示：

![数据分布方式](../../_assets/3.3.2-1.png)

- Round-Robin：以轮询的方式把数据逐个放置在相邻节点上。

- Range：按区间进行数据分布。如上图所示，区间 [1-3]、[4-6] 分别对应不同的范围 (Range)。

- List：直接基于离散的各个取值做数据分布，性别、省份等数据就满足这种离散的特性。每个离散值会映射到一个节点上，多个不同的取值可能也会映射到相同节点上。

- Hash：通过哈希函数把数据映射到不同节点上。

为了更灵活地划分数据，除了单独采用上述数据分布方式之一以外，您还可以根据具体的业务场景需求组合使用这些数据分布方式。常见的组合方式有 Hash+Hash、Range+Hash、Hash+List。

### StarRocks 的数据分布方式

StarRocks 支持单独和组合使用数据分布方式。
> **说明**
>
> 除了常见的分布方式外， StarRocks 还支持了 Random 分布，可以简化分桶设置。

并且 StarRocks 通过设置分区 + 分桶的方式来实现数据分布。

- 第一层为分区：在一张表中，可以进行分区，支持的分区方式有表达式分区、Range 分区和 List 分区，或者不分区（即全表只有一个分区）。
- 第二层为分桶：在一个分区中，必须进行分桶。支持的分桶方式有哈希分桶和随机分桶。

| 数据分布方式      | 分区和分桶方式                                               | 说明                                                         |
| ----------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| Random 分布       | 随机分桶                                                     | 一张表为一个分区，表中数据随机分布至不同分桶。当范围分布未生效时（参见 Range 分布），该方式为默认数据分布方式。 |
| Hash 分布         | 哈希分桶                                                     | 一张表为一个分区，对表中数据的分桶键值使用哈希函数进行计算后，得出其哈希值，分布到对应分桶。 |
| Range 分布        | 基于范围分桶                                                | 从 v4.1 版本起支持。在存算分离模式下，当未指定 `DISTRIBUTED BY` 子句时，该方式为默认分布方式。一张表为一个分区，表中的数据会根据表键的取值范围分布至不同分桶。 |
| Range+Random 分布 | <ol><li>Range 分区</li><li>随机分桶</li></ol> | <ol><li>表的数据根据分区列值所属范围，分布至对应分区。</li><li>同一分区的数据随机分布至不同分桶。</li></ol> |
| Range+Hash 分布   | <ol><li>Range 分区</li><li>哈希分桶</li></ol> | <ol><li>表的数据根据分区列值所属范围，分布至对应分区。</li><li>对同一分区的数据的分桶键值使用哈希函数进行计算，得出其哈希值，分布到对应分桶。</li></ol> |
| List+Random 分布  | <ol><li>表达式分区或者 List 分区</li><li>随机分桶</li></ol>  | <ol><li>表的数据根据分区列值所属枚举值列表，分布至对应分区。</li><li>同一分区的数据随机分布至不同分桶。</li></ol> |
| List+ Hash 分布   | <ol><li>表达式分区或者 List 分区</li><li>哈希分桶</li></ol>  | <ol><li>表的数据根据分区列值所属枚举值列表，分布至对应分区。</li><li>对同一分区的数据的分桶键值使用哈希函数进行计算，得出其哈希值，分布到对应分桶。</li></ol> |

- Random 分布

  建表时不设置分区和分桶方式，则默认使用 Random 分布

    ```SQL
    CREATE TABLE site_access1 (
        event_day DATE,
        site_id INT DEFAULT '10', 
        pv BIGINT DEFAULT '0' ,
        city_code VARCHAR(100),
        user_name VARCHAR(32) DEFAULT ''
    );
    -- 由于未设置键类型、ORDER BY 或分桶方式，默认创建随机分布的明细表。
    ```

  :::note
  在存算分离模式下，如果指定了显式的键类型或 `ORDER BY` 子句但未指定 `DISTRIBUTED BY` 子句，则默认改用基于范围的分布。参见[基于范围的分桶](#基于范围的分桶)。
  :::

- Hash 分布

    ```SQL
    CREATE TABLE site_access2 (
        event_day DATE,
        site_id INT DEFAULT '10',
        city_code SMALLINT,
        user_name VARCHAR(32) DEFAULT '',
        pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY (event_day, site_id, city_code, user_name)
    -- 设置分桶方式为哈希分桶，并且必须指定分桶键
    DISTRIBUTED BY HASH(event_day,site_id); 
    ```

- Range 分布

  从 v4.1 起，StarRocks 引入了**基于范围的分布语义**，通过 FE 配置项 `enable_range_distribution` 控制。启用后，数据会按照键列的取值范围进行有序划分，每个 Tablet 存储一个连续范围内的数据。

  :::note
  在存算分离模式下，Range 分布**默认启用**，由 FE 配置 `enable_range_distribution` 控制；将其设置为 `false` 可禁用该默认行为。该配置在存算一体模式下无效。
  :::

  ```SQL
  CREATE TABLE users (
    user_id bigint NOT NULL,
    name string NOT NULL,
    email string NULL,
    address string NULL
  ) 
  PRIMARY KEY (user_id);
  -- 由于未配置分桶方法，但在指定了键列的情况下，系统会使用基于范围的分桶。
  ```

- Range + Random 分布

    ```SQL
    CREATE TABLE site_access3 (
        event_day DATE,
        site_id INT DEFAULT '10', 
        pv BIGINT DEFAULT '0' ,
        city_code VARCHAR(100),
        user_name VARCHAR(32) DEFAULT ''
    )
    DUPLICATE KEY(event_day,site_id,pv)
    -- 设为分区方式为表达式分区，并且使用时间函数的分区表达式（当然您也可以设置分区方式为 Range 分区）
    PARTITION BY date_trunc('day', event_day);
    -- 没有设置分桶方式，默认为随机分桶（目前仅支持明细表）
    ```

- Range + Hash 分布

    ```SQL
    CREATE TABLE site_access4 (
        event_day DATE,
        site_id INT DEFAULT '10',
        city_code VARCHAR(100),
        user_name VARCHAR(32) DEFAULT '',
        pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY(event_day, site_id, city_code, user_name)
    -- 设为分区方式为表达式分区，并且使用时间函数的分区表达式（当然您也可以设置分区方式为 Range 分区）
    PARTITION BY date_trunc('day', event_day)
    -- 设置分桶方式为哈希分桶，必须指定分桶键
    DISTRIBUTED BY HASH(event_day, site_id);
    ```

- List + Random 分布

    ```SQL
    CREATE TABLE t_recharge_detail1 (
        id bigint,
        user_id bigint,
        recharge_money decimal(32,2), 
        city varchar(20) not null,
        dt date not null
    )
    DUPLICATE KEY(id)
    -- 设为分区方式为表达式分区，并且使用列分区表达式（当然您也可以设置分区方式为 List 分区）
    PARTITION BY (city);
    -- 没有设置分桶方式，默认为随机分桶（目前仅支持明细表）
    ```

- List + Hash 分布

    ```SQL
    CREATE TABLE t_recharge_detail2 (
        id bigint,
        user_id bigint,
        recharge_money decimal(32,2), 
        city varchar(20) not null,
        dt date not null
    )
    DUPLICATE KEY(id)
    -- 设为分区方式为表达式分区，并且使用列分区表达式（当然您也可以设置分区方式为 List 分区）
    PARTITION BY (city)
    -- 设置分桶方式为哈希分桶，并且必须指定分桶键
    DISTRIBUTED BY HASH(city,id); 
    ```

#### 分区

分区用于将数据划分成不同的区间。分区的主要作用是将一张表按照分区键拆分成不同的管理单元，针对每一个管理单元选择相应的存储策略，比如分桶数、冷热策略、存储介质、副本数等。StarRocks 支持在一个集群内使用多种存储介质，您可以将新数据所在分区放在 SSD 盘上，利用 SSD 优秀的随机读写性能来提高查询性能，将旧数据存放在 SATA 盘上，以节省数据存储的成本。

| **分区方式**       | **适用场景**                                                     | **分区创建方式**                                  |
| ------------------ | ------------------------------------------------------------ | --------------------------------------------- |
| 表达式分区（推荐） | 原称自动创建分区，适用大多数场景，并且灵活易用。适用于按照连续日期范围或者枚举值来查询和管理数据。 | 导入时自动创建                                |
| Range 分区（不推荐）| 典型的场景是数据简单有序，并且通常按照连续日期/数值范围来查询和管理数据。再如一些特殊场景，比如历史数据需要按月划分分区，而最近数据需要按天划分分区。 | 动态、批量或者手动创建 |
| List  分区（不推荐）| 典型的场景是按照枚举值来查询和管理数据，并且一个分区中需要包含各分区列的多值。比如经常按照国家和城市来查询和管理数据，则可以使用该方式，选择分区列为 `city`，一个分区包含属于一个国家的多个城市的数据。 | 手动创建                              |

**选择分区列和分区粒度**

- 分区键由一个或者多个分区列组成。选择合理的分区列可以有效的裁剪查询数据时扫描的数据量。业务系统中⼀般会选择根据时间进行分区，以优化大量删除过期数据带来的性能问题，同时也方便冷热数据分级存储，此时可以使用时间列作为分区列进行表达式分区或者 Range 分区。此外，如果经常按照枚举值查询数据和管理数据，则可以选择枚举值的列作为分区列进行表达式分区或者 List 分区。
- 选择分区单位时需要综合考虑数据量、查询特点、数据管理粒度等因素。
  - 示例 1：表单月数据量很小，可以按月分区，相比于按天分区，可以减少元数据数量，从而减少元数据管理和调度的资源消耗。
  - 示例 2：表单月数据量很大，而大部分查询条件精确到天，如果按天分区，可以做有效的分区裁剪，减少查询扫描的数据量。
  - 示例 3：数据要求按天过期，可以按天分区。

#### 分桶

一个分区按分桶方式被分成了多个桶 bucket，每个桶的数据称之为一个 tablet。

分桶方式：StarRocks 支持[随机分桶](#随机分桶自-v31)（自 v3.1）、[哈希分桶](#哈希分桶)和[基于范围的分桶](#基于范围的分桶)（自 v4.1）。

- 随机分桶，建表和新增分区时无需设置分桶键。在同一分区内，数据随机分布到不同的分桶中。
- 哈希分桶，建表和新增分区时需要指定分桶键。在同一分区内，数据按照分桶键划分分桶后，所有分桶键的值相同的行会唯一分配到对应的一个分桶。
- 基于范围的分桶，自 v4.1 起，开启 FE 配置 `enable_range_distribution` 后，建表时显式指定 Key 类型或 `ORDER BY` 子句且未指定 `DISTRIBUTED BY` 子句的表，会按这些列的范围将同一分区内的数据分布到不同的 tablet。Tablet 支持自动分裂与合并以缓解数据倾斜。在存算分离模式下，该行为默认启用；将 `enable_range_distribution` 设置为 `false` 可将其禁用。该配置在存算一体模式下无效。

分桶数量：默认由 StarRocks 自动设置分桶数量（自 v2.5.7）。同时也支持您手动设置分桶数量。更多信息，请参见[设置分桶数量](#设置分桶数量)。

## 创建和管理分区

### 创建分区

#### 表达式分区（推荐）

> **注意**
>
> StarRocks 存算分离模式自 v3.1.0 起支持时间函数表达式分区，自 v3.1.1 起支持列表达式分区。

[表达式分区](expression_partitioning.md)，原称自动创建分区，更加灵活易用，适用于大多数场景，比如按照连续日期范围或者枚举值来查询和管理数据。

您仅需要在建表时使用分区表达式，即可实现导入数据时自动创建分区，不需要预先创建出分区或者配置动态分区属性。

从 v3.4 开始，表达式分区方式进一步得到优化，统一所有分区策略，并支持更复杂的解决方案。在大多数情况下，建议您使用表达式分区。表达式分区将在未来版本中逐渐取代其他分区策略。

示例一：基于 DATETIME 列使用简单时间函数表达式分区。

```SQL
CREATE TABLE site_access(
    event_day DATETIME NOT NULL,
    site_id INT DEFAULT '10',
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT '',
    pv BIGINT DEFAULT '0'
)
DUPLICATE KEY(event_day, site_id, city_code, user_name)
PARTITION BY time_slice(event_day, INTERVAL 7 day)
DISTRIBUTED BY HASH(event_day, site_id)
```

示例二：基于多列使用列表达式分区。

```SQL
CREATE TABLE t_recharge_detail1 (
    id bigint,
    user_id bigint,
    recharge_money decimal(32,2), 
    city varchar(20) not null,
    dt varchar(20) not null
)
DUPLICATE KEY(id)
PARTITION BY dt,city
DISTRIBUTED BY HASH(`id`);
```

示例三：基于 Unix 时间戳列使用复杂时间函数表达式分区。

```SQL
CREATE TABLE orders (
    ts BIGINT NOT NULL,
    id BIGINT NOT NULL,
    city STRING NOT NULL
)
PARTITION BY from_unixtime(ts,'%Y%m%d');
```

示例四：使用时间函数表达式和列表达式的混合表达式分区。

```SQL
CREATE TABLE orders (
    ts BIGINT NOT NULL,
    id BIGINT NOT NULL,
    city STRING NOT NULL
)
PARTITION BY from_unixtime(ts,'%Y%m%d'), city;
```

#### Range 分区

[Range 分区](./dynamic_partitioning.md)适用于简单且具有连续性的数据，如时间序列数据或连续的数值数据。

##### 手动创建分区

定义每个分区和分区列值范围的映射关系。

- **分区列为日期类型**

    ```SQL
    CREATE TABLE site_access(
        event_day DATE,
        site_id INT,
        city_code VARCHAR(100),
        user_name VARCHAR(32),
        pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY(event_day, site_id, city_code, user_name)
    PARTITION BY RANGE(event_day)(
        PARTITION p1 VALUES LESS THAN ("2020-01-31"),
        PARTITION p2 VALUES LESS THAN ("2020-02-29"),
        PARTITION p3 VALUES LESS THAN ("2020-03-31")
    )
    DISTRIBUTED BY HASH(site_id);
    ```

- **分区列为整数类型**

    ```SQL
    CREATE TABLE site_access(
        datekey INT,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        PARTITION p1 VALUES LESS THAN ("20200131"),
        PARTITION p2 VALUES LESS THAN ("20200229"),
        PARTITION p3 VALUES LESS THAN ("20200331")
    )
    DISTRIBUTED BY HASH(site_id);
    ```

- **三个特定时间函数作为分区列（自 3.3.0 起支持）**
  
  在显式定义分区与分区列值范围的映射关系时，您需要先使用特定时间函数将时间戳或字符串的分区列值转成日期，然后按转换后的日期划分分区。

  <Tabs groupId="manual partitioning">
  <TabItem value="example1" label="分区列值为时间戳" default>

  ```SQL
  -- 精确到秒的 10 位时间戳，例如：1703832553
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT SUM DEFAULT '0'
    )
  AGGREGATE KEY(event_time, site_id, city_code, user_name)
  PARTITION BY RANGE(from_unixtime(event_time)) (
      PARTITION p1 VALUES LESS THAN ("2021-01-01"),
      PARTITION p2 VALUES LESS THAN ("2021-01-02"),
      PARTITION p3 VALUES LESS THAN ("2021-01-03")
  )
  DISTRIBUTED BY HASH(site_id)
  ;
  
  -- 精确到毫秒的 13 位时间戳，例如：1703832553219
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT SUM DEFAULT '0'
    )
  AGGREGATE KEY(event_time, site_id, city_code, user_name)
  PARTITION BY RANGE(from_unixtime_ms(event_time))(
      PARTITION p1 VALUES LESS THAN ("2021-01-01"),
      PARTITION p2 VALUES LESS THAN ("2021-01-02"),
      PARTITION p3 VALUES LESS THAN ("2021-01-03")
  )
  DISTRIBUTED BY HASH(site_id);
  ```

  </TabItem>
  <TabItem value="example2" label="分区列值为字符串">

    ```SQL
    CREATE TABLE site_access (
         event_time  varchar(100),
         site_id INT,
         city_code SMALLINT,
         user_name VARCHAR(32),
         pv BIGINT SUM DEFAULT '0'
    )
    AGGREGATE KEY(event_time, site_id, city_code, user_name)
    PARTITION BY RANGE(str2date(event_time, '%Y-%m-%d'))(
        PARTITION p1 VALUES LESS THAN ("2021-01-01"),
        PARTITION p2 VALUES LESS THAN ("2021-01-02"),
        PARTITION p3 VALUES LESS THAN ("2021-01-03")
    )
    DISTRIBUTED BY HASH(site_id);
    ```

  </TabItem>
  </Tabs>

##### 动态分区

建表时[配置动态分区属性](dynamic_partitioning.md#动态分区)，StarRocks 会⾃动提前创建新的分区，删除过期分区，从而确保数据的时效性，实现对分区的⽣命周期管理（Time to Life，简称 “TTL”）。

区别于表达式分区中自动创建分区功能，动态创建分区只是根据您配置的动态分区属性，定期提前创建一些分区。如果导入的新数据不属于这些提前创建的分区，则导入任务会报错。而表达式分区中自动创建分区功能会根据导入数据创建对应的新分区。

##### 批量创建分区

建表时和建表后，支持批量创建分区，通过 START、END 指定批量分区的开始和结束，EVERY 子句指定分区增量值。其中，批量分区包含 START 的值，但是不包含 END 的值。分区的命名规则同动态分区一样。

- **分区列为日期类型**

    当分区列为日期类型时，建表时通过 START、END 指定批量分区的开始日期和结束日期，EVERY 子句指定分区增量值。并且 EVERY 子句中用 INTERVAL 关键字表示日期间隔，目前支持日期间隔的单位为 HOUR（自 3.0 版本起）、DAY、WEEK、MONTH、YEAR。

  <Tabs groupId="batch partitioning(date)">
  <TabItem value="example1" label="日期间隔相同" default>

    如下示例中，批量分区的开始日期为 `2021-01-01` 和结束日期为 `2021-01-04`，增量值为一天：

    ```SQL
    CREATE TABLE site_access (
        datekey DATE,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("2021-01-01") END ("2021-01-04") EVERY (INTERVAL 1 DAY)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

    则相当于在建表语句中使用如下 PARTITION BY 子句：

    ```SQL
    PARTITION BY RANGE (datekey) (
        PARTITION p20210101 VALUES [('2021-01-01'), ('2021-01-02')),
        PARTITION p20210102 VALUES [('2021-01-02'), ('2021-01-03')),
        PARTITION p20210103 VALUES [('2021-01-03'), ('2021-01-04'))
    )
    ```

  </TabItem>
  <TabItem value="example2" label="日期间隔不同">

    支持针对不同的日期分区区间（日期分区区间不能相重合），使用不同的 EVERY 子句指定日期间隔。一个日期分区区间，按照对应 EVERY 子句定义的日期间隔，批量创建分区，例如：

    ```SQL
    CREATE TABLE site_access (
        datekey DATE,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("2019-01-01") END ("2021-01-01") EVERY (INTERVAL 1 YEAR),
        START ("2021-01-01") END ("2021-05-01") EVERY (INTERVAL 1 MONTH),
        START ("2021-05-01") END ("2021-05-04") EVERY (INTERVAL 1 DAY)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

    则相当于在建表语句中使用如下 PARTITION BY 子句：

    ```SQL
    PARTITION BY RANGE (datekey) (
        PARTITION p2019 VALUES [('2019-01-01'), ('2020-01-01')),
        PARTITION p2020 VALUES [('2020-01-01'), ('2021-01-01')),
        PARTITION p202101 VALUES [('2021-01-01'), ('2021-02-01')),
        PARTITION p202102 VALUES [('2021-02-01'), ('2021-03-01')),
        PARTITION p202103 VALUES [('2021-03-01'), ('2021-04-01')),
        PARTITION p202104 VALUES [('2021-04-01'), ('2021-05-01')),
        PARTITION p20210501 VALUES [('2021-05-01'), ('2021-05-02')),
        PARTITION p20210502 VALUES [('2021-05-02'), ('2021-05-03')),
        PARTITION p20210503 VALUES [('2021-05-03'), ('2021-05-04'))
    )
    ```

  </TabItem>
  </Tabs>

- **分区列为数值类型**

    当分区列为整数类型时，建表时通过 START、END 指定批量分区的开始值和结束值，EVERY 子句指定分区增量值。

    > **说明**
    >
    > START、END 所指定的分区列的值需要使用英文引号包裹，而 EVERY 子句中的分区增量值不用英文引号包裹。

  <Tabs groupId="batch partitioning(integer)">
  <TabItem value="example1" label="数值间隔相同" default>

    如下示例中，批量分区的开始值为 `1` 和结束值为 `5`，分区增量值为 `1`：

    ```SQL
    CREATE TABLE site_access (
        datekey INT,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("1") END ("5") EVERY (1)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

    则相当于在建表语句中使用如下 PARTITION BY 子句：

    ```SQL
    PARTITION BY RANGE (datekey) (
        PARTITION p1 VALUES [("1"), ("2")),
        PARTITION p2 VALUES [("2"), ("3")),
        PARTITION p3 VALUES [("3"), ("4")),
        PARTITION p4 VALUES [("4"), ("5"))
    )
    ```

  </TabItem>
  <TabItem value="example2" label="数值间隔不同">

    支持针对不同的数值分区区间（数值分区区间不能相重合），使用不同的 EVERY 子句指定数值间隔。一个数值分区区间，按照对应 EVERY 子句定义的数值间隔，批量创建分区，例如：

    ```SQL
    CREATE TABLE site_access (
        datekey INT,
        site_id INT,
        city_code SMALLINT,
        user_name VARCHAR(32),
        pv BIGINT DEFAULT '0'
    )
    DUPLICATE KEY(datekey, site_id, city_code, user_name)
    PARTITION BY RANGE (datekey) (
        START ("1") END ("10") EVERY (1),
        START ("10") END ("100") EVERY (10)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

  </TabItem>
  </Tabs>

- **三个特定时间函数作为分区列（自 3.3.0 起支持）**

  在显式定义分区与分区列值范围的映射关系时，您需要先使用特定时间函数将时间戳或字符串的分区列值转成日期，然后按转换后的日期划分分区。

  <Tabs groupId="batch partitioning(timestamp and string)">
  <TabItem value="example1" label="分区列值为时间戳" default>

  ```SQL
  -- 精确到秒的 10 位时间戳，例如：1703832553
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT DEFAULT '0'
    )
  PARTITION BY RANGE(from_unixtime(event_time)) (
      START ("2021-01-01") END ("2021-01-10") EVERY (INTERVAL 1 DAY)
  )
  DISTRIBUTED BY HASH(site_id);
  -- 精确到毫秒的 13 位时间戳，例如：1703832553219
  CREATE TABLE site_access(
      event_time bigint,
      site_id INT,
      city_code SMALLINT,
      user_name VARCHAR(32),
      pv BIGINT DEFAULT '0'
  )
  PARTITION BY RANGE(from_unixtime_ms(event_time))(
      START ("2021-01-01") END ("2021-01-10") EVERY (INTERVAL 1 DAY)
  )
  DISTRIBUTED BY HASH(site_id);
  ```

  </TabItem>
  <TabItem value="example2" label="分区列为字符串类型">

    ```SQL
    CREATE TABLE site_access (
         event_time  varchar(100),
         site_id INT,
         city_code SMALLINT,
         user_name VARCHAR(32),
         pv BIGINT DEFAULT '0'
  )
    PARTITION BY RANGE(str2date(event_time, '%Y-%m-%d'))(
        START ("2021-01-01") END ("2021-01-10") EVERY (INTERVAL 1 DAY)
    )
    DISTRIBUTED BY HASH(site_id);
    ```

  </TabItem>
  </Tabs>

#### List 分区（自 v3.1）

[List 分区](list_partitioning.md)适用于按照枚举值来查询和管理数据。尤其适用于一个分区中需要包含各分区列的多个值。比如经常按照国家和城市来查询和管理数据，则可以使用该方式，选择分区列为 `city`，一个分区包含属于一个国家的多个城市的数据。

StarRocks 会按照您显式定义的枚举值列表与分区的映射关系将数据分配到相应的分区中。

### 管理分区

#### 增加分区

对于 Range 分区和 List 分区，您可以手动增加新的分区，用于存储新的数据，而表达式分区可以实现导入新数据时自动创建分区，您无需手动新增分区。
新增分区的默认分桶数量和原分区相同。您也可以根据新分区的数据规模调整分桶数量。

如下示例中，在 `site_access` 表添加新的分区，用于存储新月份的数据：

```SQL
ALTER TABLE site_access
ADD PARTITION p4 VALUES LESS THAN ("2020-04-30")
DISTRIBUTED BY HASH(site_id);
```

#### 删除分区

执行如下语句，删除 `site_access` 表中分区 p1 及数据：

> 说明：分区中的数据不会立即删除，会在 Trash 中保留一段时间（默认为一天）。如果误删分区，可以通过 [RECOVER 命令](../../sql-reference/sql-statements/backup_restore/RECOVER.md)恢复分区及数据。

```SQL
ALTER TABLE site_access
DROP PARTITION p1;
```

#### 恢复分区

执行如下语句，恢复 `site_access` 表中分区 `p1` 及数据：

```SQL
RECOVER PARTITION p1 FROM site_access;
```

#### 查看分区

执行如下语句，查看 `site_access` 表中分区情况：

```SQL
SHOW PARTITIONS FROM site_access;
```

## 设置分桶

### 随机分桶（自 v3.1）

对每个分区的数据，StarRocks 将数据随机地分布在所有分桶中，适用于数据量不大，对查询性能要求不高的场景。如果您不设置分桶方式，则默认由 StarRocks 使用随机分桶，并且自动设置分桶数量。在存算分离模式下，如果表指定了键类型或 `ORDER BY` 子句但未指定 `DISTRIBUTED BY` 子句，则默认改用基于范围的分桶；参见[基于范围的分桶](#基于范围的分桶)。

不过值得注意的是，如果查询海量数据且查询时经常使用一些列会作为条件列，随机分桶提供的查询性能可能不够理想。在该场景下建议您使用[哈希分桶](#哈希分桶)，当查询时经常使用这些列作为条件列时，只需要扫描和计算查询命中的少量分桶，则可以显著提高查询性能。

**使用限制**

- 仅支持明细表。
- 不支持指定 [Colocation Group](../../using_starrocks/Colocate_join.md)。
- 不支持 [Spark Load](../../loading/spark/SparkLoad.md)。

如下建表示例中，没有使用 `DISTRIBUTED BY xxx` 语句，即表示默认由 StarRocks 使用随机分桶，并且由 StarRocks 自动设置分桶数量。

```SQL
CREATE TABLE site_access1(
    event_day DATE,
    site_id INT DEFAULT '10', 
    pv BIGINT DEFAULT '0' ,
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT ''
)
DUPLICATE KEY(event_day,site_id,pv);
```

您也可以在语句中明确指定该子句：

```SQL
CREATE TABLE site_access1(
    event_day DATE,
    site_id INT DEFAULT '10', 
    pv BIGINT DEFAULT '0' ,
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT ''
)
DUPLICATE KEY(event_day,site_id,pv)
DISTRIBUTED BY RANDOM BUCKETS;
```

当然，如果您比较熟悉 StarRocks 的分桶机制，使用随机分桶建表时，也可以手动设置分桶数量。

```SQL
CREATE TABLE site_access2(
    event_day DATE,
    site_id INT DEFAULT '10', 
    pv BIGINT DEFAULT '0' ,
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT ''
)
DUPLICATE KEY(event_day,site_id,pv)
DISTRIBUTED BY RANDOM BUCKETS 8; -- 手动设置分桶数量为 8
```

### 哈希分桶

对每个分区的数据，StarRocks 会根据分桶键和[分桶数量](#设置分桶数量)进行哈希分桶。在哈希分桶中，使用特定的列值作为输入，通过哈希函数计算出一个哈希值，然后将数据根据该哈希值分配到相应的桶中。

**优点**

- 提高查询性能。相同分桶键值的行会被分配到一个分桶中，在查询时能减少扫描数据量。
- 均匀分布数据。通过选取较高基数（唯一值的数量较多）的列作为分桶键，能更均匀的分布数据到每一个分桶中。

**如何选择分桶键**

假设存在列同时满足高基数和经常作为查询条件，则建议您选择其为分桶键，进行哈希分桶。 如果不存在这些同时满足两个条件的列，则需要根据查询进行判断。

- 如果查询比较复杂，则建议选择高基数的列为分桶键，保证数据在各个分桶中尽量均衡，提高集群资源利用率。
- 如果查询比较简单，则建议选择经常作为查询条件的列为分桶键，提高查询效率。

并且，如果数据倾斜情况严重，您还可以使用多个列作为数据的分桶键，但是建议不超过 3 个列。

**注意事项**

- **建表时，如果使用哈希分桶，则必须指定分桶键**。
- 组成分桶键的列仅支持整型、DECIMAL、DATE/DATETIME、CHAR/VARCHAR/STRING 数据类型。
- 自 3.2 起，建表后支持通过 ALTER TABLE 修改分桶键。

如下示例中，`site_access` 表采用 `site_id` 作为分桶键，其原因在于 `site_id` 为高基数列。此外，针对 `site_access` 表的查询请求，基本上都以站点作为查询过滤条件，采用 `site_id` 作为分桶键，还可以在查询时裁剪掉大量无关分桶。

```SQL
CREATE TABLE site_access(
    event_day DATE,
    site_id INT DEFAULT '10',
    city_code VARCHAR(100),
    user_name VARCHAR(32) DEFAULT '',
    pv BIGINT SUM DEFAULT '0'
)
AGGREGATE KEY(event_day, site_id, city_code, user_name)
PARTITION BY RANGE(event_day) (
    PARTITION p1 VALUES LESS THAN ("2020-01-31"),
    PARTITION p2 VALUES LESS THAN ("2020-02-29"),
    PARTITION p3 VALUES LESS THAN ("2020-03-31")
)
DISTRIBUTED BY HASH(site_id);
```

如下查询中，假设每个分区有 10 个分桶，则其中 9 个分桶被裁减，因而系统只需要扫描 `site_access` 表中 1/10 的数据：

```SQL
select sum(pv)
from site_access
where site_id = 54321;
```

但是如果 `site_id` 分布十分不均匀，大量的访问数据是关于少数网站的（幂律分布，二八规则），那么采用上述分桶方式会造成数据分布出现严重的倾斜，进而导致系统局部的性能瓶颈。此时，您需要适当调整分桶的字段，以将数据打散，避免性能问题。例如，可以采用 `site_id`、`city_code` 组合作为分桶键，将数据划分得更加均匀。相关建表语句如下：

```SQL
CREATE TABLE site_access
(
    site_id INT DEFAULT '10',
    city_code SMALLINT,
    user_name VARCHAR(32) DEFAULT '',
    pv BIGINT SUM DEFAULT '0'
)
AGGREGATE KEY(site_id, city_code, user_name)
DISTRIBUTED BY HASH(site_id,city_code);
```

在实际使用中，您可以依据自身的业务特点选择以上两种分桶方式。采用 `site_id` 的分桶方式对于短查询十分有利，能够减少节点之间的数据交换，提高集群整体性能；采用 `site_id`、`city_code` 的组合分桶方式对于长查询有利，能够利用分布式集群的整体并发性能。

> 说明：
>
> - 短查询是指扫描数据量不大、单机就能完成扫描的查询。
>
> - 长查询是指扫描数据量大、多机并行扫描能显著提升性能的查询。

### 基于范围的分桶

从 v4.1 起，StarRocks 引入了**基于范围的分布语义**，通过 FE 配置项 `enable_range_distribution` 控制。在存算分离模式下默认启用。启用后，数据会按照键列的取值范围进行有序划分，每个 Tablet 存储一个连续范围内的数据。

从 v4.1 起，StarRocks 引入了**基于范围的分布语义**，通过 FE 配置项 `enable_range_distribution` 控制。在存算分离集群中默认启用。基于范围的分布语义解决了小型租户面向客户的场景中的性能问题，并提供了一种自适应机制来处理数据偏斜。数据会按照键列的取值范围进行有序划分，每个 Tablet 存储一个连续范围内的数据。对于现有表，您可以通过拆分或合并 Tablet 来实现 Tablet 大小的动态管理。在创建采用基于范围的分布语义的表时，支持 Colocate Join。

该分布语义与默认行为的差异如下：

- 如果显式指定了键类型（AGGREGATE KEY / UNIQUE KEY / PRIMARY KEY / DUPLICATE KEY），但未指定 `DISTRIBUTED BY` 子句，则默认采用基于范围的分布。
- 如果未指定键类型、`DISTRIBUTED BY` 子句以及 `ORDER BY` 子句，则会创建一个采用随机分桶策略的明细表。
- 如果未指定键类型和 `DISTRIBUTED BY` 子句，但指定了 `ORDER BY` 子句，则会创建一个采用基于范围分布的明细表。在这种情况下，`DUPLICATE KEY` 与 `ORDER BY` 等价，可以互相替代。
- 如果同时指定了 `DUPLICATE KEY` 和 `ORDER BY`，仅 `ORDER BY` 生效，`DUPLICATE KEY` 会被忽略。
- 当指定了 `colocate_with` 属性时，除了 Colocation Group 之外，还必须指定 Colocated Column。Colocated Column 必须是排序列的前缀，且默认的 Colocated Column 即为排序列。

#### 优点

**概念更少，使用更简单**

- 大多数情况下，建表只需定义列和 `ORDER BY` 子句。
- 用户无需显式指定 `DISTRIBUTED BY` 子句。

**应对数据倾斜**

- Tablet 支持自动拆分与合并，可动态调整数据分布，从而缓解数据倾斜问题。详见 [ALTER TABLE - Split or merge tablets](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md#拆分或合并-tablet)。

**兼顾数据本地性与分布均衡**

- 小规模租户的数据可集中在单个 BE/CN 节点上，提高数据本地性。
- 大规模租户的数据可分布在多个 BE/CN 节点上，以保证扩展性与性能。

**无需依赖时间分区**

- 数据管理不再强制依赖时间分区。
- 单个分区即可承载大规模数据，不同分区之间的数据量可以差异较大，用户可以根据业务需求灵活设计分区策略。

#### 注意事项

- 该语义从 v4.1 开始支持。在存算分离模式下默认启用，由 FE 配置 `enable_range_distribution` 控制。
- 如需将其禁用并回退到此前的默认分布方式，请将 FE 配置项 `enable_range_distribution` 设置为 `false`。该配置在存算一体模式下无效。

#### Tablet 目标大小

表属性 `tablet_reshard_target_size` 自 v4.2.1 起支持。

基于范围分布的表在自动拆分、合并 Tablet 时，会让每个 Tablet 的大小保持在一个目标值附近。默认情况下，所有表都以 FE 配置项 `tablet_reshard_target_size`（默认值：10 GB）作为目标大小。如需为某张表单独指定目标大小，可以在建表时将表属性 `tablet_reshard_target_size`（单位：字节）设置为正整数，建表后也可以通过 `ALTER TABLE ... SET` 修改。该表属性与 FE 配置项同名，仅适用于基于范围分布的表；在其他表上设置时，语句会报错 `tablet_reshard_target_size is only supported for range-distributed tables`。

```SQL
CREATE TABLE orders (
    tenant_id varchar(128),
    created_time datetime,
    id int,
    amount decimal(18, 2)
)
DUPLICATE KEY (tenant_id, created_time, id)
PROPERTIES ("tablet_reshard_target_size" = "1073741824");

-- 将该表的目标大小改为 4 GB。
ALTER TABLE orders SET ("tablet_reshard_target_size" = "4294967296");

-- 删除该属性，该表重新以 FE 配置项 tablet_reshard_target_size 作为目标大小。
ALTER TABLE orders SET ("tablet_reshard_target_size" = "");
```

设置了该属性的表在以下场景中以属性值代替 FE 配置项：

- 自动拆分：Tablet 达到属性值的 1.5 倍（向上取整）时触发拆分，拆分为若干个大小接近属性值的 Tablet。
- 自动合并（需开启 FE 配置项 `tablet_reshard_enable_tablet_merge`）：相邻两个 Tablet 的大小之和小于属性值的 80%（向上取整）时触发合并，每组参与合并的 Tablet 大小总和不超过属性值。
- 手动执行 `ALTER TABLE ... SPLIT TABLET` 或 `ALTER TABLE ... MERGE TABLET` 时，如果语句的 `PROPERTIES` 中未指定 `tablet_reshard_target_size`，则以属性值作为目标大小。
- 导入时的 Tablet 预分裂、在线变更排序键（例如 `ALTER TABLE ... ORDER BY`）以及为该表创建 Rollup，同样以属性值作为新 Tablet 的目标大小。

详细规则参见 [ALTER TABLE - 调整 Tablet 大小](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md#调整-tablet-大小)。

该表属性没有默认值。未设置该属性的表以 FE 配置项 `tablet_reshard_target_size` 作为目标大小，之后修改该配置项也会对其生效。将该属性设置为 `0`、负数或非数字时，语句会报错。

如果将 FE 配置项 `tablet_reshard_target_size` 设置为 `0`，所有表的自动拆分和合并都会关闭，设置了该表属性的表也不例外。该配置项恢复为正数后，表属性重新生效。

:::note

如果表设置了 `tablet_reshard_target_size` 属性，`SHOW CREATE TABLE` 返回的建表语句会包含该属性。在默认分布方式不是基于范围分布的环境中（FE 配置项 `enable_range_distribution` 为 `false`，或存算一体模式），该语句会创建哈希分桶或随机分桶的表，而该属性仅适用于基于范围分布的表，因此语句会报错。不支持该属性的版本会将其视为未知属性并报错。在这些环境中执行该语句前，请先删除该属性。

:::

#### 示例

##### 创建具有基于范围的分布语义的新表

以下示例省略了分区语法。

**明细表：**

```SQL
-- 指定 DUPLICATE KEY 时，数据按键列范围分布。
CREATE TABLE dup_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
DUPLICATE KEY (tenant_id, created_time, id);

-- 指定 ORDER BY 时，会创建明细表，数据按排序键范围分布。
CREATE TABLE dup_table_order (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
ORDER BY (tenant_id, created_time, id);

-- 未指定 DUPLICATE KEY 和 ORDER BY 时，创建采用随机分桶的明细表。
CREATE TABLE random_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
);
```

**主键表 / 聚合表 / 更新表：**

```SQL
-- 以主键表为例：
-- 指定键类型及键列后，数据按键列范围分布。
CREATE TABLE pk_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
PRIMARY KEY (tenant_id, created_time, id);
```

**Colocate Join 表：**

:::note
除了 Colocation Group 之外，您还必须在 `colocate_with` 属性中以 `<colocation_group>:<colocated_column>[,<colocated_column>]` 的格式指定 Colocated Column：
- Colocated Column 必须是排序列的前缀。
- 同一 Colocation Group 中的表必须具有相同类型的 Colocated Column，且 Colocated Column 的数量和顺序必须一致。
- 建表后不能修改 Colocated Column 的类型，包括增加 VARCHAR 列的长度。
- 自 v4.2.1 起，建表后可以在线变更排序键（`ALTER TABLE ... ORDER BY`、添加或删除键列、扩宽整数类型的排序键列），前提是新排序键仍以 Colocated Column 开头，且这些列的顺序和类型不变。不支持删除 Colocated Column、调整其顺序或修改其类型。变更完成后，表仍属于原 Colocation Group，Colocate Join 不受影响。
- 默认的 Colocated Column 即为排序列。
- 如果 `colocate_with` 只指定了 Colocation Group，而排序键变更后包含的列多于 Colocated Column，StarRocks 会将该属性改写为显式列出 Colocated Column 的形式 `<colocation_group>:<colocated_column>[,<colocated_column>]`，此后 `SHOW CREATE TABLE` 中显示的即为该形式。
- 自 v4.2.1 起支持 Rollup 和同步物化视图，但其排序键必须以 Colocated Column 开头，列的顺序和类型均须与之一致。在 `CREATE TABLE ... ROLLUP (...)` 中定义的 Rollup 以键列为排序键，写在其中的 `ORDER BY` 不会生效，因此这类 Rollup 的键列必须以 Colocated Column 开头。同步物化视图的排序键是 `SELECT` 列表开头的非聚合列，顺序与 `SELECT` 中一致；如果视图不含 `GROUP BY`、聚合函数或 `DISTINCT`，排序键取 `SELECT` 列表的前缀（最多三列、不超过 36 字节；遇到 VARCHAR 列时取到该列为止，遇到不能作为键的类型（如 FLOAT、DOUBLE）时在该列之前截止），`ORDER BY` 对它不起作用。如需为这类视图自行指定排序键，请改用 `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)`。表上已有 Rollup 或同步物化视图时，不支持上述排序键变更。
:::

```SQL
-- 当指定了 colocate_with 属性时，在同列中具有相同值的数据将被分发到同一组 BE/CN 上。
CREATE TABLE pk_table (
    tenant_id varchar(128),
    created_time datetime,
    id int, 
    name varchar(64)
)
PRIMARY KEY (tenant_id, created_time, id)
PROPERTIES(
    "colocate_with" = "colocation_group1:tenant_id,created_time"
)
```

##### 通过拆分或合并 Tablet 优化现有表

有关拆分或合并 Tablet 的详细指引，参考 [ALTER TABLE - Modify the tablet size](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md#modify-the-tablet-size)。

- 将表中所有符合条件的 Tablet 按表的目标大小（默认为 10 GB）拆分。

```SQL
ALTER TABLE table1 SPLIT TABLETS;
```

- 将表中所有符合条件的 Tablet 合并，目标大小为 2 GB（默认值）。

```SQL
ALTER TABLE table1 MERGE TABLETS
PROPERTIES (
    "tablet_reshard_target_size"="2147483648");
```

#### 限制

基于范围分布的表不支持以下操作：

| DDL | 原因 |
| --- | --- |
| 不包含 `ORDER BY` 子句的 `ALTER TABLE ... ADD ROLLUP ...` | 普通同步 Rollup 依赖基表与 Rollup 表 Tablet 一一对应且行顺序一致，基于范围的分布无法满足这一前提。请改用 `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)`：在存算分离集群中的范围分布表上，该语句会构建带独立排序键的 Rollup，且支持添加多个此类 Rollup（每条 `ALTER TABLE` 语句添加一个）。 |
| `CREATE MATERIALIZED VIEW ... AS ...`（同步物化视图，未指定 `REFRESH` 和 `DISTRIBUTED BY` 子句） | 存算分离集群中的明细表、聚合表和更新表支持同步物化视图，参见 [CREATE MATERIALIZED VIEW](../../sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW.md)。其他情况下，同步物化视图本质上是一个普通同步 Rollup，受相同限制。 |
| `ALTER TABLE ... MERGE TABLETS`（排序键与主键不同的主键表；基于大小的自动合并也会跳过该形态） | 这类表按主键空间的 range 路由数据，而 Segment 按排序键排列，因此合并时无法判定源 Tablet 之间共享的 Segment 中某一行仍归属于哪个源。SPLIT 不受影响；排序键即主键的主键表仍可正常 MERGE。 |
| `ALTER TABLE ... OPTIMIZE` | OPTIMIZE 会对分区重新分布数据/重新分桶，与基于范围的 tablet 边界不兼容。 |
| 在设置了 `colocate_with` 的表上使用 `CREATE TABLE ... ROLLUP (...)`、`ALTER TABLE ... ADD ROLLUP ...` 或 `CREATE MATERIALIZED VIEW`，且 Rollup 或同步物化视图的排序键不以 Colocated Column 开头 | Rollup 和同步物化视图的 tablet 必须与 Colocation Group 对齐，只有排序键以 Colocated Column 开头，表中所有索引才能保持对齐。不含 `GROUP BY`、聚合函数或 `DISTINCT` 的同步物化视图无法自行指定排序键，这时请改用 `ALTER TABLE ... ADD ROLLUP ... ORDER BY (...)`。 |

对于类似 Rollup 的聚合场景，请使用**异步物化视图**，并显式指定 `REFRESH` 子句或 `DISTRIBUTED BY` 子句，例如：

```sql
CREATE MATERIALIZED VIEW mv
DISTRIBUTED BY HASH(col)
REFRESH ON_CHANGE
AS SELECT ... FROM range_table;
```

### 设置分桶数量

在 StarRocks 中，分桶是实际物理文件组织的单元。

#### 建表时

- 自动设置（推荐）

  自 2.5.7 版本起，StarRocks 支持根据机器资源和数据量自动设置分区中分桶数量。

  :::tip

  如果表单个分区原始数据规模预计超过 100 GB，建议您手动设置分区中分桶数量。

  :::

  <Tabs groupId="automaticexamples1">
  <TabItem value="example1" label="哈希分桶表" default>
  建表示例：

  ```sql
  CREATE TABLE site_access (
      site_id INT DEFAULT '10',
      city_code SMALLINT,
      user_name VARCHAR(32) DEFAULT '',
      event_day DATE,
      pv BIGINT SUM DEFAULT '0')
  AGGREGATE KEY(site_id, city_code, user_name,event_day)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY HASH(site_id,city_code); -- 无需手动设置分区中分桶数量
  ```

  </TabItem>
  <TabItem value="example2" label="随机分桶表">

  针对随机分桶表，StarRocks 在支持自动设置分区中分桶数量的基础上，自 3.2 版本起，还进一步优化了自动设置分桶数量的逻辑，支持了**在导入数据至分区的过程中**根据集群能力和导入数据量等**按需动态增加**分区中分桶数量。在提高建表易用性的同时，还能提升大数据集的导入性能。

  :::warning

  - 如果需要启用按需动态增加分桶数量，您需要设置表属性 `PROPERTIES("bucket_size"="xxx")`，指定单个分桶的大小。如果分区的数据量不大，则可以设置 `bucket_size` 为 1 GB，如果分区的数据量大，则可以设置 `bucket_size` 为 4 GB。
  - 启用后，如果需要回滚至 3.1 版本，则需要删除启用按需动态增加分桶数量的表，并且手动执行元数据 checkpoint [ALTER SYSTEM CREATE IMAGE](../../sql-reference/sql-statements/cluster-management/nodes_processes/ALTER_SYSTEM.md) 成功后才能回滚。

  :::

  建表示例：

  ```sql
  CREATE TABLE details1 (
      event_day DATE,
      site_id INT DEFAULT '10', 
      pv BIGINT DEFAULT '0',
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT '')
  DUPLICATE KEY (event_day,site_id,pv)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY RANDOM
  -- 该表分区中的分桶数量由 StarRocks 自动设置，并且因为指定单个分桶的大小为 1 GB，分桶数量会按需动态增加。
  PROPERTIES("bucket_size"="1073741824")
  ;
  
  CREATE TABLE details2 (
      event_day DATE,
      site_id INT DEFAULT '10',
      pv BIGINT DEFAULT '0' ,
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT '')
  DUPLICATE KEY (event_day,site_id,pv)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY RANDOM
  -- 该表分区中的分桶数量由 StarRocks 自动设置，并且由于没有指定单个分桶的大小，分桶数量不会按需动态增加。
  ;
  ```

  </TabItem>
  </Tabs>

- 手动设置

  自 2.4 版本起，StarRocks 提供了自适应的 Tablet 并行扫描能力，即一个查询中涉及到的任意一个 Tablet 可能是由多个线程并行地分段扫描，减少了 Tablet 数量对查询能力的限制，从而可以简化对分区中分桶数量的设置。简化后，确定分区中分桶数量方式可以是：首先预估每个分区的数据量，然后按照每 10 GB 原始数据一个 Tablet 计算，从而确定分区中分桶数量。v4.1 及以后版本的存算分离集群已支持大容量 Tablet，可以改为按照每个 Tablet 10 GB ~ 50 GB 数据计算，单个 Tablet 不超过 100 GB。

  如果需要开启并行扫描 Tablet，则您需要确保系统变量 `enable_tablet_internal_parallel` 全局生效 `SET GLOBAL enable_tablet_internal_parallel = true;`。

  <Tabs groupId="manualexamples1">
  <TabItem value="example1" label="哈希分桶表" default>

  ```sql
  CREATE TABLE site_access (
      site_id INT DEFAULT '10',
      city_code SMALLINT,
      user_name VARCHAR(32) DEFAULT '',
      event_day DATE,
      pv BIGINT SUM DEFAULT '0')
  AGGREGATE KEY(site_id, city_code, user_name,event_day)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY HASH(site_id,city_code) BUCKETS 30; -- 假设导入一个分区的原始数据量为 300 GB，则按照每 10 GB 原始数据一个 Tablet，则分区中分桶数量可以设置为 30。
  ```

  </TabItem>
  <TabItem value="example2" label="随机分桶表">

    ```sql
  CREATE TABLE details (
      site_id INT DEFAULT '10', 
      city_code VARCHAR(100),
      user_name VARCHAR(32) DEFAULT '',
      event_day DATE,
      pv BIGINT DEFAULT '0'
  )
  DUPLICATE KEY (site_id,city_code)
  PARTITION BY date_trunc('day', event_day)
  DISTRIBUTED BY RANDOM BUCKETS 30
  ; 
    ```

    </TabItem>
    </Tabs>

#### 建表后

- 自动设置（推荐）

  自 2.5.7 版本起，StarRocks 支持根据机器资源和数据量自动设置分区中分桶数量。

  :::tip

  如果表单个分区原始数据规模预计超过 100 GB，建议您手动设置分区中分桶数量。

  :::

  <Tabs groupId="automaticexamples2">
  <TabItem value="example1" label="哈希分桶表" default>

    ```sql
  -- 自动设置所有分区的分桶数量
  ALTER TABLE site_access DISTRIBUTED BY HASH(site_id,city_code);
  
  -- 自动设置指定分区的分桶数量
  ALTER TABLE site_access PARTITIONS (p20230101, p20230102)
  DISTRIBUTED BY HASH(site_id,city_code);
  
  -- 自动设置新增分区中分桶数量
  ALTER TABLE site_access ADD PARTITION p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY HASH(site_id,city_code);
    ```

    </TabItem>
    <TabItem value="example2" label="随机分桶表">

  针对随机分桶表，StarRocks 在支持自动设置分区中分桶数量的基础上，自 3.2 版本起，还进一步优化了自动设置分桶数量的逻辑，支持了**在导入数据至分区的过程中**根据集群能力和导入数据量等**按需动态增加**分区中分桶数量。

  :::warning

  - 如果需要启用按需动态增加分桶数量，您需要设置表属性 `PROPERTIES("bucket_size"="xxx")`，指定单个分桶的大小。如果分区的数据量不大，则可以设置 `bucket_size` 为 1 GB，如果分区的数据量大，则可以设置 `bucket_size` 为 4 GB。
  - 启用后，如果需要回滚至 3.1 版本，则需要删除启用按需动态增加分桶数量的表，并且手动执行元数据 checkpoint [ALTER SYSTEM CREATE IMAGE](../../sql-reference/sql-statements/cluster-management/nodes_processes/ALTER_SYSTEM.md) 成功后才能回滚。

  :::

    ```sql
  -- 自动设置所有分区的分桶数量，并且不开启按需动态增加分桶数量，分桶数量固定。
  ALTER TABLE details DISTRIBUTED BY RANDOM;
  -- 自动设置所有分区的分桶数量，并且开启按需动态增加分桶数量。
  ALTER TABLE details SET("bucket_size"="1073741824");
  
  -- 自动设置指定分区的分桶数量
  ALTER TABLE details PARTITIONS (p20230103, p20230104)
  DISTRIBUTED BY RANDOM;
  
  -- 自动设置新增分区中分桶数量
  ALTER TABLE details ADD PARTITION  p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY RANDOM;
    ```

    </TabItem>
    </Tabs>

- 手动设置

  手动指定分区中分桶数量。分区的分桶数量的计算方式可以参考如上[建表时手动设置分区中分桶数量](#建表时)。

  <Tabs groupId="manualexamples2">
  <TabItem value="example1" label="哈希分桶表" default>

  ```sql
  -- 手动指定所有分区中分桶数量
  ALTER TABLE site_access
  DISTRIBUTED BY HASH(site_id,city_code) BUCKETS 30;
  -- 手动指定部分分区中分桶数量
  ALTER TABLE site_access
  partitions p20230104
  DISTRIBUTED BY HASH(site_id,city_code)  BUCKETS 30;
  -- 手动指定新增分区中分桶数量
  ALTER TABLE site_access
  ADD PARTITION p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY HASH(site_id,city_code) BUCKETS 30;
  ```

  </TabItem>
  <TabItem value="example2" label="随机分桶表">

  ```sql
  -- 手动指定所有分区中分桶数量
  ALTER TABLE details
  DISTRIBUTED BY RANDOM BUCKETS 30;
  -- 手动指定部分分区中分桶数量
  ALTER TABLE details
  partitions p20230104
  DISTRIBUTED BY RANDOM BUCKETS 30;
  -- 手动指定新增分区中分桶数量
  ALTER TABLE details
  ADD PARTITION p20230106 VALUES [('2023-01-06'), ('2023-01-07'))
  DISTRIBUTED BY RANDOM BUCKETS 30;
  ```

  手动设置动态分区的默认分桶数量。

  ```sql
  ALTER TABLE details_dynamic
  SET ("dynamic_partition.buckets"="xxx");
  ```

  </TabItem>
  </Tabs>

#### 查看分桶数量

如果查看分区中分桶数量，您可以执行 [SHOW PARTITIONS](../../sql-reference/sql-statements/table_bucket_part_index/SHOW_PARTITIONS.md)。

:::info

- 如果是随机分桶表并且开启按需动态增加分桶数量，建表后在导入过程中，分区的分桶数量会**动态增加**，返回结果显示的是分区**当前**的分桶数量。

- 如果是随机分桶表，分区内部实际的划分层次为：分区 > 子分区 > 分桶，为了增加分桶数量，StarRocks 实际上是新增一个子分区，子分区包括一定数量的分桶，因此  [SHOW PARTITIONS](../../sql-reference/sql-statements/table_bucket_part_index/SHOW_PARTITIONS.md) 返回结果中会显示分区名称相同的多条数据行，表示同一分区中子分区的情况。

:::

## 建表后优化数据分布（自 3.2）

> **注意**
>
> 在存算分离模式下，使用 `ALTER TABLE ... DISTRIBUTED BY HASH(...) BUCKETS <num>` 仅修改桶数。按原有顺序指定现有的哈希分桶列。

随着业务场景中查询模式和数据量变化，建表时设置的分桶方式和分桶数量，以及排序键可能不再能适应新的业务场景，导致查询性能下降，此时可以通过 `ALTER TABLE` 调整分桶方式和分桶数量，以及排序键，优化数据分布。比如：

- **分区中数据量增多，增加分桶数量**

  当按天分区的分区数据量相比原来变大很多，原本的分桶数量不再合适时，可以加大分桶数量，以让每个 Tablet 的大小一般控制在 1 GB ~ 10 GB。

- **通过调整分桶键，来避免数据倾斜**

  当发现原有分桶键会导致数据倾斜（比如原来的分桶键只有 `k1` 一列），可以设置更合适的列、或者加入更多一些列到分桶键中。如下：

    ```SQL
    ALTER TABLE t DISTRIBUTED BY HASH(k1, k2) BUCKETS 20;
    -- 如果是 StarRocks 的版本是 3.1及以上，并且使用的是明细表，则建议直接改成默认分桶设置，即随机分桶并且由 StarRocks 自动设置分桶数量
    ALTER TABLE t DISTRIBUTED BY RANDOM;
    ```

- 如果表为主键表，当业务的查询模式有较大变化，经常需要用到表中另外几个列作为条件列时，则可以调整排序键。如下：

    ```SQL
    ALTER TABLE t ORDER BY k2, k1;
    ```

更多信息，参见 [ALTER TABLE](../../sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE.md) 。

## 最佳实践

对于 StarRocks 而言，分区和分桶的选择是非常关键的。在建表时选择合理的分区键和分桶键，可以有效提高集群整体性能。因此建议在选择分区键和分桶键时，根据业务情况进行调整。

- **数据倾斜**
  
  如果业务场景中单独采用倾斜度大的列做分桶，很大程度会导致访问数据倾斜，那么建议采用多列组合的方式进行数据分桶。

- **高并发**
  
  分区和分桶应该尽量覆盖查询语句所带的条件，这样可以有效减少扫描数据，提高并发。

- **高吞吐**
  
  尽量把数据打散，让集群以更高的并发扫描数据，完成相应计算。

- **元数据管理**

  Tablet 过多会增加 FE/BE 的元数据管理和调度的资源消耗。
