---
displayed_sidebar: docs
description: "从 v2.2.0 起，使用 Java 编写用户定义函数来扩展 StarRocks 功能。"
sidebar_position: 0.9
products: [oss, enterprise, cloud, anywhere]
---

# Java UDF

自 2.2.0 版本起，StarRocks 支持使用 Java 语言编写用户定义函数（User Defined Function，简称 UDF）。

自 3.0 版本起，StarRocks 支持 Global UDF，您只需要在相关的 SQL 语句（CREATE/SHOW/DROP）中加上 `GLOBAL` 关键字，该语句即可全局生效，无需逐个为每个数据库执行此语句。您可以根据业务场景开发自定义函数，扩展 StarRocks 的函数能力。

本文介绍如何编写和使用 UDF。

目前 StarRocks 支持的 UDF 包括用户自定义标量函数（Scalar UDF）、用户自定义聚合函数（User Defined Aggregation Function，UDAF）、用户自定义窗口函数（User Defined Window Function，UDWF）、用户自定义表格函数（User Defined Table Function，UDTF）。

## 前提条件

使用 StarRocks 的 Java UDF 功能前，您需要:

- [安装 Apache Maven](https://maven.apache.org/download.cgi) 以创建并编写相关 Java 项目。
- 在服务器上安装 JDK 17。
- 开启 UDF 功能。在 FE 配置文件 **fe/conf/fe.conf** 中设置配置项 `enable_udf` 为 `true`，并重启 FE 节点使配置项生效。详细操作以及配置项列表参考[配置参数](../../administration/configuration/FE_parameters/FE_parameters.md)。

## 开发并使用 UDF

您需要创建 Maven 项目并使用 Java 语言编写相应功能。

### 步骤一：创建 Maven 项目

1. 创建 Maven 项目，项目的基本目录结构如下：

    ```Plain Text
    project
    |--pom.xml
    |--src
    |  |--main
    |  |  |--java
    |  |  |--resources
    |  |--test
    |--target
    ```

### 步骤二：添加依赖

在 **pom.xml** 中添加如下依赖：

```XML
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
        xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
        xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>org.example</groupId>
    <artifactId>udf</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
    </properties>

    <dependencies>
        <dependency>
            <groupId>com.alibaba</groupId>
            <artifactId>fastjson</artifactId>
            <version>1.2.76</version>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-dependency-plugin</artifactId>
                <version>2.10</version>
                <executions>
                    <execution>
                        <id>copy-dependencies</id>
                        <phase>package</phase>
                        <goals>
                            <goal>copy-dependencies</goal>
                        </goals>
                        <configuration>
                            <outputDirectory>${project.build.directory}/lib</outputDirectory>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-assembly-plugin</artifactId>
                <version>3.3.0</version>
                <executions>
                    <execution>
                        <id>make-assembly</id>
                        <phase>package</phase>
                        <goals>
                            <goal>single</goal>
                        </goals>
                    </execution>
                </executions>
                <configuration>
                    <descriptorRefs>
                        <descriptorRef>jar-with-dependencies</descriptorRef>
                    </descriptorRefs>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

### 步骤三：开发 UDF

您需要使用 Java 语言开发相应 UDF。

#### 开发 Scalar UDF

Scalar UDF，即用户自定义标量函数，可以对单行数据进行操作，输出单行结果。当您在查询时使用 Scalar UDF，每行数据最终都会按行出现在结果集中。典型的标量函数包括 `UPPER`、`LOWER`、`ROUND`、`ABS`。

以下示例以提取 JSON 数据功能为例进行说明。例如，业务场景中，JSON 数据中某个字段的值可能是 JSON 字符串而不是 JSON 对象，因此在提取 JSON  字符串时，SQL 语句需要嵌套调用 `GET_JSON_STRING`，即 `GET_JSON_STRING(GET_JSON_STRING('{"key":"{\\"k0\\":\\"v0\\"}"}', "$.key"), "$.k0")`。

为简化 SQL 语句，您可以开发一个 UDF，直接提取 JSON 字符串，例如：`MY_UDF_JSON_GET('{"key":"{\\"k0\\":\\"v0\\"}"}', "$.key.k0")`。

```Java
package com.starrocks.udf.sample;

import com.alibaba.fastjson.JSONPath;

public class UDFJsonGet {
    public final String evaluate(String obj, String key) {
        if (obj == null || key == null) return null;
        try {
            // JSONPath 库可以全部展开，即使某个字段的值是 JSON 格式的字符串
            return JSONPath.read(obj, key).toString();
        } catch (Exception e) {
            return null;
        }
    }
}
```

用户自定义类必须实现如下方法：

> **说明**
>
> 方法中请求参数和返回参数的数据类型，需要和步骤六中的 `CREATE FUNCTION` 语句中声明的相同，且两者的类型映射关系需要符合[类型映射关系](#类型映射关系)。

| 方法                        | 含义                                                   |
| -------------------------- | ------------------------------------------------------ |
| TYPE1 evaluate(TYPE2, ...) | `evaluate` 方法为 UDF 调用入口，必须是 public 成员方法。    |

#### 开发 UDAF

UDAF，即用户自定义的聚合函数，对多行数据进行操作，输出单行结果。典型的聚合函数包括 `SUM`、`COUNT`、`MAX`、`MIN`，这些函数对于每个 GROUP BY 分组中多行数据进行聚合后，只输出一行结果。

以下示例以 `MY_SUM_INT` 函数为例进行说明。与内置函数 `SUM`（返回值为 BIGINT 类型）区别在于，`MY_SUM_INT` 函数支持传入参数和返回参数的类型为 INT。

```Java
package com.starrocks.udf.sample;

public class SumInt {
    public static class State {
        int counter = 0;
        public int serializeLength() { return 4; }
    }

    public State create() {
        return new State();
    }

    public void destroy(State state) {
    }

    public final void update(State state, Integer val) {
        if (val != null) {
            state.counter+= val;
        }
    }

    public void serialize(State state, java.nio.ByteBuffer buff) {
        buff.putInt(state.counter);
    }

    public void merge(State state, java.nio.ByteBuffer buffer) {
        int val = buffer.getInt();
        state.counter += val;
    }

    public Integer finalize(State state) {
        return state.counter;
    }
}
```

用户自定义类必须实现如下方法：

> **说明**
>
> 方法中传入参数和返回参数的数据类型，需要和步骤六中的 `CREATE FUNCTION` 语句中声明的相同，且两者的类型映射关系需要符合[类型映射关系](#类型映射关系)。

|               **方法**             |                    **含义**                                 |
| --------------------------------- | ------------------------------------------------------------ |
| State create()                    | 创建 State。                                                 |
| void destroy(State)               | 销毁 State。                                                 |
| void update(State, ...)           | 更新 State 。其中第一个参数是 State，其余的参数是函数声明的输入参数，可以为 1 个或多个。 |
| void serialize(State, ByteBuffer) | 序列化 State。                                               |
| void merge(State, ByteBuffer)     | 合并 State 和反序列化 State。                                |
| TYPE finalize(State)              | 通过 State 获取函数的最终结果。                              |

并且，开发 UDAF 函数时，您需要使用缓冲区类 `java.nio.ByteBuffer` 和局部变量 `serializeLength`，用于保存和表示中间结果，指定中间结果的序列化长度。

| **类和局部变量**      | **说明**                                                     |
| --------------------- | ------------------------------------------------------------ |
| java.nio.ByteBuffer() | 缓冲区类，用于保存中间结果。 并且，由于中间结果在不同执行节点间传输时，会进行序列化和反序列化，因此还需要使用 serializeLength 指定中间结果序列化后的长度。 |
| serializeLength()     | 中间结果序列化后的长度，单位为 Byte。 serializeLength 的数据类型固定为 INT。 例如，示例中 `State { int counter = 0; public int serializeLength() { return 4; }}` 包含对中间结果序列化后的说明，即，中间结果的数据类型为 INT，序列化长度为 4 Byte。您也可以按照业务需求进行调整，例如中间结果序列化后的数据类型 LONG，序列化长度为 8 Byte，则需要传入 `State { long counter = 0; public int serializeLength() { return 8; }}`。 |

> **注意**
>
> `java.nio.ByteBuffer` 序列化相关事项：
>
> - 不支持依赖 ByteBuffer 的 remaining() 方法来反序列化 State。
> - 不支持对 ByteBuffer 调用 clear()方法。
> - `serializeLength` 需要与实际写入数据的长度保持一致，否则序列化和反序列化过程中会造成结果错误。

#### 开发 UDWF

UDWF，即用户自定义窗口函数。跟普通聚合函数不同的是，窗口函数针对一组行（一个窗口）计算值，并为每行返回一个结果。一般情况下，窗口函数包含 `OVER` 子句，将数据行拆分成多个分组，窗口函数基于每一行数据所在的组（一个窗口）进行计算，并为每行返回一个结果。

以下示例以 `MY_WINDOW_SUM_INT` 函数为例进行说明。与内置函数 `SUM`（返回类型为 BIGINT）区别在于，`MY_WINDOW_SUM_INT` 函数支持传入参数和返回参数的类型为 INT。

```Java
package com.starrocks.udf.sample;

public class WindowSumInt {    
    public static class State {
        int counter = 0;
        public int serializeLength() { return 4; }
        @Override
        public String toString() {
            return "State{" +
                    "counter=" + counter +
                    '}';
        }
    }

    public State create() {
        return new State();
    }

    public void destroy(State state) {

    }

    public void update(State state, Integer val) {
        if (val != null) {
            state.counter+=val;
        }
    }

    public void serialize(State state, java.nio.ByteBuffer buff) {
        buff.putInt(state.counter);
    }

    public void merge(State state, java.nio.ByteBuffer buffer) {
        int val = buffer.getInt();
        state.counter += val;
    }

    public Integer finalize(State state) {
        return state.counter;
    }

    public void reset(State state) {
        state.counter = 0;
    }

    public void windowUpdate(State state,
                            int peer_group_start, int peer_group_end,
                            int frame_start, int frame_end,
                            Integer[] inputs) {
        for (int i = (int)frame_start; i < (int)frame_end; ++i) {
            state.counter += inputs[i];
        }
    }
}
```

用户自定义类必须实现 UDAF 所需要的方法（窗口函数是特殊聚合函数)、以及 windowUpdate() 方法。

> **说明**
> 方法中请求参数和返回参数的数据类型，需要和步骤六中的 `CREATE FUNCTION` 语句中声明的相同，且两者的类型映射关系需要符合[类型映射关系](#类型映射关系)。

##### 需要额外实现的方法

`void windowUpdate(State state, int, int, int , int, ...)`

方法的含义

更新窗口数据。窗口函数的详细说明，请参见[窗口函数](./Window_function.md)。输入每一行数据，都会获取到对应窗口信息来更新中间结果。

- peer_group_start：是当前分区开始的位置。<br />分区：OVER子句中 PARTITION BY 指定分区列， 分区列的值相同的行被视为在同一个分区内。
- peer_group_end：当前分区结束的位置。
- frame_start：当前窗口框架（window frame）起始位置。<br />窗口框架：window frame 子句指定了运算范围，以当前行为准，前后若干行作为窗口函数运算的对象。例如 ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING，表示运算范围为当前行和它前后各一行数据。
- frame_end：当前窗口框架（window frame）结束位置。
- inputs：表示一个窗口中输入的数据，为包装类数组。包装类需要对应输入数据的类型，本示例中输入数据类型为 INT，因此包装类数组为 Integer[]。

#### 开发 UDTF

UDTF，即用户自定义表值函数，读入一行数据，输出多个值可视为一张表。表值函数常用于实现行转列。

> **说明**
> 目前 UDTF 只支持返回多行单列。

以下示例以 `MY_UDF_SPLIT` 函数为例进行说明。`MY_UDF_SPLIT` 函数支持分隔符为空格，传入参数和返回参数的类型为 STRING。

```java
package com.starrocks.udf.sample;

public class UDFSplit{
    public String[] process(String in) {
        if (in == null) return null;
        return in.split(" ");
    }
}
```

用户自定义类必须实现如下方法：

> **说明**
> 方法中请求参数和返回参数的数据类型，需要和步骤六中的 `CREATE FUNCTION` 语句中声明的相同，且两者的类型映射关系需要符合[类型映射关系](#类型映射关系)。

| 方法                | 含义                                      |
| ------------------ | ------------------------------------------- |
| TYPE[] process()   | `process()` 方法为 UDTF 调用入口，需要返回数组。 |

### 步骤四：打包 Java 项目

通过以下命令打包 Java 项目。

```shell
mvn package
```

**target** 目录下会生成两个文件：**udf-1.0-SNAPSHOT.jar** 和 **udf-1.0-SNAPSHOT-jar-with-dependencies.jar**。

### 步骤五：上传项目

将文件 **udf-1.0-SNAPSHOT-jar-with-dependencies.jar** 上传至 FE 和 BE 能访问的 HTTP 服务器，并且 HTTP 服务需要一直开启。

```shell
mvn deploy 
```

您可以通过 Python 创建一个简易的 HTTP 服务器，并将文件上传至该服务器中。

> **说明**
> 步骤六中， FE 会对 UDF 所在 Jar 包进行校验并计算校验值，BE 会下载 UDF 所在 Jar 包并执行。

### 步骤六：在 StarRocks 中创建 UDF

StarRocks 内提供了两种 Namespace 的 UDF：一种是 Database 级 Namespace，一种是 Global 级 Namespace。

- 如果您没有特殊的 UDF 可见性隔离需求，您可以直接选择创建 Global UDF。在引用 Global UDF 时，直接调用Function Name 即可，无需任何 Catalog 和 Database 作为前缀，访问更加便捷。
- 如果您有特殊的 UDF 可见性隔离需求，或者需要在不同 Database下创建同名 UDF，那么你可以选择在 Database 内创建 UDF。此时，如果您的会话在某个 Database 内，您可以直接调用 Function Name 即可；如果您的会话在其他 Catalog 和 Database 下，那么您需要带上 Catalog 和 Database 前缀，例如: `catalog.database.function`。

> **注意**
>
> 创建 Global UDF 需要有 System 级的 CREATE GLOBAL FUNCTION 权限；创建数据库级别的 UDF 需要有数据库级的 CREATE FUNCTION 权限；使用 UDF 需要有对应 UDF 的 USAGE 权限。关于如何赋权，参见 [GRANT](../sql-statements/account-management/GRANT.md)。

JAR 包上传完成后，您需要在 StarRocks 中，按需创建相对应的 UDF。如果创建 Global UDF，只需要在 SQL 语句中带上 `GLOBAL` 关键字即可。

#### 语法

```SQL
CREATE [GLOBAL][AGGREGATE | TABLE] FUNCTION function_name(arg_type [, ...])
RETURNS return_type
[PROPERTIES ("key" = "value" [, ...]) ]
```

#### 参数说明

| **参数**      | **必选** | **说明**                                                     |
| ------------- | -------- | -----------------------------------------------------------|
| GLOBAL        | 否       | 如需创建全局 UDF，需指定该关键字。从 3.0 版本开始支持。            |
| AGGREGATE     | 否       | 如要创建 UDAF 和 UDWF，需指定该关键字。                         |
| TABLE         | 否       | 如要创建 UDTF，需指定该关键字。                              |
| function_name | 是       | 函数名，可以包含数据库名称，比如，`db1.my_func`。如果 `function_name` 中包含了数据库名称，那么该 UDF 会创建在对应的数据库中，否则该 UDF 会创建在当前数据库。新函数名和参数不能与目标数据库中已有的函数相同，否则会创建失败；如只有函数名相同，参数不同，则可以创建成功。 |
| arg_type      | 是       | 函数的参数类型。具体支持的数据类型，请参见[类型映射关系](#类型映射关系)。 |
| return_type      | 是       | 函数的返回值类型。具体支持的数据类型，请参见[类型映射关系](#类型映射关系)。 |
| properties    | 是       | 函数相关属性。创建不同类型的 UDF 需配置不同的属性，详情和示例请参考以下示例。 |

#### 创建 Scalar UDF

执行如下命令，在 StarRocks 中创建先前示例中的 Scalar UDF。

```SQL
CREATE [GLOBAL] FUNCTION MY_UDF_JSON_GET(string, string) 
RETURNS string
PROPERTIES (
    "symbol" = "com.starrocks.udf.sample.UDFJsonGet", 
    "type" = "StarrocksJar",
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"
);
```

|参数|描述|
|---|----|
|symbol|UDF 所在项目的类名。格式为`<package_name>.<class_name>`。|
|type|用于标记所创建的 UDF 类型。取值为 `StarrocksJar`，表示基于 Java 的 UDF。|
|file|UDF 所在 Jar 包的 HTTP 路径。格式为`http://<http_server_ip>:<http_server_port>/<jar_package_name>`。|
|isolation|(可选）如需在 UDF 执行中共享函数实例并支持静态变量，请将其设置为 "shared"。|
|input|（可选）输入格式。取值：`scalar`（默认，每行一个装箱的 Java 对象）和 `arrow`（向量化，每个参数一个覆盖整批数据的 Apache Arrow `FieldVector`）。参见[向量化（Arrow）输入](#向量化arrow输入)。|
|strict|（可选）设为 `true` 时，任一参数为 NULL 的行直接返回 NULL，不调用函数，因此函数不会收到 NULL（即 SQL 标准中的 `RETURNS NULL ON NULL INPUT`）。默认值：`false`，每一行都会调用函数，NULL 参数照常传给函数。对于 UDAF，这样的行不会传给 `update`；对于 UDTF，这样的行不会传给 `process`，也不产生输出行。窗口函数（`analytic` 为 `true`）不支持设为 `true`。|

#### 向量化（Arrow）输入

设置 `"input" = "arrow"` 可将 Java UDF 从逐行装箱的调用方式切换为**向量化**方式：您的方法为每个参数接收一个覆盖整批数据的 Apache Arrow `FieldVector`，并（对 scalar / UDTF）返回一个 `FieldVector`。列数据通过 [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html) 与 BE 零拷贝交换，避免了默认路径逐行装箱/拆箱的开销。

在 Maven 项目中添加 Arrow 依赖（版本需与 StarRocks 发行版内置版本一致）；因 BE 已内置该库，使用 `provided` 作用域：

```xml
<dependency>
    <groupId>org.apache.arrow</groupId>
    <artifactId>arrow-vector</artifactId>
    <version>17.0.0</version>
    <scope>provided</scope>
</dependency>
```

请通过 `arg.getAllocator()` 从框架管理的分配器分配结果向量，以便引擎管理其生命周期。

:::note
BE 在内置 JVM 中执行 UDF，该 JVM 必须向 Arrow 的堆外内存层开放 `java.nio`。发行版自带的 `conf/be.conf` 已通过
`JAVA_OPTS="... --add-opens=java.base/java.nio=ALL-UNNAMED ..."` 设置；若自定义 `JAVA_OPTS`，请保留该参数，否则 arrow 输入的 UDF 无法初始化。
:::

**Scalar** —— `evaluate(FieldVector...)` 返回 `FieldVector`：

```java
public class ArrowAdd {
    public IntVector evaluate(IntVector a, IntVector b) {
        IntVector out = new IntVector("result", a.getAllocator());
        int n = a.getValueCount();
        out.allocateNew(n);
        for (int i = 0; i < n; i++) {
            if (a.isNull(i) || b.isNull(i)) {
                out.setNull(i);
            } else {
                out.set(i, a.get(i) + b.get(i));
            }
        }
        out.setValueCount(n);
        return out;
    }
}
```

```SQL
CREATE FUNCTION arrow_add(INT, INT)
RETURNS INT
PROPERTIES (
    "symbol" = "com.starrocks.udf.sample.ArrowAdd",
    "type" = "StarrocksJar",
    "input" = "arrow",
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"
);
```

**UDTF** —— `process(FieldVector...)` 返回 `T[][]`（每个输入行对应一个输出行数组 `T[]`，仅输入向量化）。

**UDAF** —— `update(State, FieldVector...)` 接收发往同一个 state 的整批数据；`create`/`merge`/`serialize`/`finalize` 保持常规（装箱）签名。

> **限制**
>
> - Arrow 输入的 UDAF 仅支持**全局聚合**和**有序流式聚合**（整批数据属于同一个 state）。将 Arrow UDAF 用于哈希 `GROUP BY` 的查询会返回明确错误——`GROUP BY` 的 UDAF 请使用默认（装箱）输入。
> - 暂不支持窗口函数（`analytic = "true"`）的 Arrow 输入。

SQL 类型与方法接收到的 Arrow `FieldVector` 的映射：

| SQL 类型   | Arrow FieldVector          |
| ---------- | -------------------------- |
| BOOLEAN    | `BitVector`                |
| TINYINT    | `TinyIntVector`            |
| SMALLINT   | `SmallIntVector`           |
| INT        | `IntVector`                |
| BIGINT     | `BigIntVector`             |
| FLOAT      | `Float4Vector`             |
| DOUBLE     | `Float8Vector`             |
| VARCHAR    | `VarCharVector`            |
| DECIMAL    | `DecimalVector`            |
| DATE       | `DateDayVector`            |
| DATETIME   | `TimeStampMicroVector`     |
| ARRAY      | `ListVector`               |
| MAP        | `MapVector`                |
| STRUCT     | `StructVector`             |

#### 创建 UDAF

执行如下命令，在 StarRocks 中创建先前示例中的 UDAF。

```SQL
CREATE [GLOBAL] AGGREGATE FUNCTION MY_SUM_INT(INT) 
RETURNS INT
PROPERTIES 
( 
    "symbol" = "com.starrocks.udf.sample.SumInt", 
    "type" = "StarrocksJar",
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"
);
```

PROPERTIES 里的参数说明与 [创建 Scalar UDF](#创建-scalar-udf) 相同。

#### 创建 UDWF

执行如下命令，在 StarRocks 中创建先前示例中的 UDWF。

```SQL
CREATE [GLOBAL] AGGREGATE FUNCTION MY_WINDOW_SUM_INT(Int)
RETURNS Int
PROPERTIES 
(
    "analytic" = "true",
    "symbol" = "com.starrocks.udf.sample.WindowSumInt", 
    "type" = "StarrocksJar", 
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"    
);
```

`analytic`：所创建的函数是否为窗口函数，固定取值为 `true`。其他参数说明与 [创建 Scalar UDF](#创建-scalar-udf) 相同。

#### 创建 UDTF

执行如下命令，在 StarRocks 中创建先前示例中的 UDTF。

```SQL
CREATE [GLOBAL] TABLE FUNCTION MY_UDF_SPLIT(string)
RETURNS string
PROPERTIES 
(
    "symbol" = "com.starrocks.udf.sample.UDFSplit", 
    "type" = "StarrocksJar", 
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"
);
```

PROPERTIES 里的参数说明与 [创建 Scalar UDF](#创建-scalar-udf) 相同。

### 步骤七：使用 UDF

创建完成后，您可以测试使用您开发的 UDF。

#### 使用 Scalar UDF

执行如下命令，使用先前示例中的 Scalar UDF 函数。

```SQL
SELECT MY_UDF_JSON_GET('{"key":"{\\"in\\":2}"}', '$.key.in');
```

#### 使用 UDAF

执行如下命令，使用先前示例中的 UDAF。

```SQL
SELECT MY_SUM_INT(col1);
```

#### 使用 UDWF

执行如下命令，使用先前示例中的 UDWF。

```SQL
SELECT MY_WINDOW_SUM_INT(intcol) 
            OVER (PARTITION BY intcol2
                  ORDER BY intcol3
                  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
FROM test_basic;
```

#### 使用 UDTF

执行如下命令，使用先前示例中的 UDTF。

```plain text
-- 假设存在表 t1，其列 a、b、c1 信息如下。
SELECT t1.a,t1.b,t1.c1 FROM t1;
> output:
1,2.1,"hello world"
2,2.2,"hello UDTF."

-- 使用 MY_UDF_SPLIT() 函数。
SELECT t1.a,t1.b, MY_UDF_SPLIT FROM t1, MY_UDF_SPLIT(t1.c1); 
> output:
1,2.1,"hello"
1,2.1,"world"
2,2.2,"hello"
2,2.2,"UDTF."
```

> **说明**
>
> - 第一个 `MY_UDF_SPLIT` 为调用 `MY_UDF_SPLIT` 后生成的列别名。
> - 暂不支持使用 `AS t2(f1)` 的方式指定表格函数返回表的表别名和列别名。

## 查看 UDF 信息

运行以下命令查看 UDF 信息。

```sql
SHOW [GLOBAL] FUNCTIONS;
```

更多信息，请参见[SHOW FUNCTIONS](../sql-statements/Function/SHOW_FUNCTIONS.md)。

## 删除 UDF

运行以下命令删除指定的 UDF。

```sql
DROP [GLOBAL] FUNCTION <function_name>(arg_type [, ...]);
```

更多信息，请参见[DROP FUNCTION](../sql-statements/Function/DROP_FUNCTION.md)。

## 类型映射关系

> **注意**
>
> Scalar UDF、UDAF 和 UDTF 都支持嵌套的 `ARRAY`、`MAP` 和 `STRUCT`
> 参数/返回类型,包括任意嵌套形式,例如
> `ARRAY<ARRAY<INT>>`、`ARRAY<MAP<INT, STRING>>`、
> `MAP<INT, ARRAY<STRING>>`、`STRUCT<a INT, b ARRAY<STRING>>`,以及
> `ARRAY<STRUCT<a INT, b STRING>>`。叶子元素类型仍须为下表列出的标量类型。
> 由于 Java 泛型擦除,对于子树中不含 STRUCT 的 ARRAY / MAP 槽,
> Java 方法签名只需声明原始类型 `java.util.List` / `java.util.Map`,
> StarRocks 会根据 SQL 签名驱动逐行的类型转换。STRUCT 槽则必须绑定
> 到一个具体的 Java `record` 类,以便分析器在 JNI 边界处保留正式的
> record 类型(详见下文 [STRUCT 类型绑定](#struct-类型绑定))。

| SQL TYPE                                       | Java TYPE             |
| ---------------------------------------------- | --------------------- |
| BOOLEAN                                        | java.lang.Boolean     |
| TINYINT                                        | java.lang.Byte        |
| SMALLINT                                       | java.lang.Short       |
| INT                                            | java.lang.Integer     |
| BIGINT                                         | java.lang.Long        |
| FLOAT                                          | java.lang.Float       |
| DOUBLE                                         | java.lang.Double      |
| STRING/VARCHAR                                 | java.lang.String      |
| DECIMAL(p, s) (DECIMAL32 / 64 / 128 / 256)     | java.math.BigDecimal  |
| DATE                                           | java.time.LocalDate   |
| DATETIME                                       | java.time.LocalDateTime |
| ARRAY                                          | java.util.List        |
| Map                                            | java.util.Map         |
| STRUCT                                         | UDF 作者声明的 Java `record` 类 |

> **说明**
>
> 对于不带可变参数的 UDF，`evaluate`（Scalar UDF）、`update`（UDAF）或 `process`
> （UDTF）中 BOOLEAN、TINYINT、SMALLINT、INT、BIGINT、FLOAT 或 DOUBLE 类型的参数，
> 以及 `evaluate` 的返回值，也可以使用基本类型（`boolean`、`byte`、`short`、`int`、
> `long`、`float` 或 `double`）。基本类型的参数不能为 NULL：如果 `strict` 为 `true`，
> 参数中含 NULL 的行不会传给函数，具体行为见 `strict` 的说明；否则，基本类型的参数
> 遇到 NULL 时会返回错误。用 `IF` 或 `CASE` 判断 NULL 无法避免这个错误，因为函数是
> 对整列求值的；请改用包装类型，或将 `strict` 设为 `true`。
>
> 对于 `DECIMAL` 参数，UDF 返回的 BigDecimal 在写回列前会按照列声明的
> `(precision, scale)` 使用 `RoundingMode.HALF_UP` 重新缩放。如果重新缩放后的
> 值无法装入声明的 `(precision, scale)`，行为由会话变量 `overflow_mode` 决定：
>
> - `OUTPUT_NULL`（默认）：该行写入 `NULL`。
> - `REPORT_ERROR`：查询以 `ArithmeticException` 错误终止。

### STRUCT 类型绑定

`STRUCT` 参数和返回类型必须绑定到 UDF 作者声明的 Java `record` 类（JDK 14+）。
绑定按位置进行：

- record 的成员数必须与 SQL `STRUCT` 字段数一致。
- 每个成员的类型必须与对应位置的 SQL 字段类型匹配；成员名不强制
  （Java 标识符无法表达所有合法的 SQL 字段名,且 CREATE FUNCTION
  按位置绑定,与会话变量 `STRUCT_CAST_BY_NAME` 无关）。
- 嵌套 `STRUCT` 在任意位置都支持：作为 record 的成员、作为 `ARRAY`
  的元素 (`List<MyRecord>`)、或作为 `MAP` 的 key/value
  (`Map<String, MyRecord>`)。

同样的 record 类绑定规则同时适用于 scalar UDF、UDAF 和 UDTF。
对 UDAF,record 类用于 `update(State, ...)` 的参数和 `finalize(State)`
的返回类型。对 UDTF,record 类用于 `process(...)` 的参数和
`TYPE[] process(...)` 的元素返回类型。

#### Scalar UDF 示例

```java
public record Address(String street, Integer zip) {}

public record AddressOut(String full, Integer region) {}

public class AddrUdf {
    public AddressOut evaluate(Address addr) {
        return new AddressOut(addr.street() + " #" + addr.zip(), addr.zip() / 1000);
    }
}
```

```sql
CREATE FUNCTION addr_udf(struct<street string, zip int>)
RETURNS struct<`full` string, region int>
PROPERTIES (
    "symbol" = "com.example.AddrUdf",
    "type" = "StarrocksJar",
    "file" = "http://localhost:8080/addr_udf.jar"
);
```

#### UDAF 示例

```java
public record Item(String name, Integer qty) {}

public record TopItem(String name, Long total) {}

public class TopItemAgg {
    public static class State {
        // 序列化代码省略
        public int serializeLength() { return 0; }
    }
    public State create() { return new State(); }
    public void destroy(State state) {}
    public void update(State state, Item item) { /* ... */ }
    public void serialize(State state, java.nio.ByteBuffer buf) { /* ... */ }
    public void merge(State state, java.nio.ByteBuffer buf) { /* ... */ }
    public TopItem finalize(State state) { return new TopItem("a", 0L); }
}
```

```sql
CREATE AGGREGATE FUNCTION top_item_agg(struct<name string, qty int>)
RETURNS struct<name string, total bigint>
PROPERTIES (
    "symbol" = "com.example.TopItemAgg",
    "type" = "StarrocksJar",
    "file" = "http://localhost:8080/top_item_agg.jar"
);
```

#### UDTF 示例

```java
public record Pair(String key, Integer value) {}

public class ExplodePairs {
    public Pair[] process(java.util.Map<String, Integer> m) {
        return m.entrySet().stream()
                .map(e -> new Pair(e.getKey(), e.getValue()))
                .toArray(Pair[]::new);
    }
}
```

```sql
CREATE TABLE FUNCTION explode_pairs(map<string, int>)
RETURNS struct<`key` string, `value` int>
PROPERTIES (
    "symbol" = "com.example.ExplodePairs",
    "type" = "StarrocksJar",
    "file" = "http://localhost:8080/explode_pairs.jar"
);
```

## 参数配置

JVM 参数配置：在 **be/conf/be.conf** 中配置如下参数，可以控制 JVM 的内存使用。

```Bash
JAVA_OPTS="-Xmx12G"
```

## FAQ

**Q：开发 UDF 时是否可以使用静态变量？不同 UDF 间的静态变量间否会互相影响？**

A：支持在开发 UDF 时使用静态变量，且不同 UDF 间（即使类同名），静态变量是互相隔离的，不会互相影响。
