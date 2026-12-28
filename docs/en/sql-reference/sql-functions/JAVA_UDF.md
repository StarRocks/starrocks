---
displayed_sidebar: docs
sidebar_position: 0.9
description: "From v2.2.0 onwards, you can compile user-defined functions (UDFs) to suit your specific business needs by using the Java programming language."
products: [oss, enterprise, cloud, anywhere]
---

# Java UDF

From v2.2.0 onwards, you can compile user-defined functions (UDFs) to suit your specific business needs by using the Java programming language.

From v3.0 onwards, StarRocks supports global UDFs, and you only need to include the `GLOBAL` keyword in the related SQL statements (CREATE/SHOW/DROP).

This topic how to develop and use various UDFs.

Currently, StarRocks supports scalar UDFs, user-defined aggregate functions (UDAFs), user-defined window functions (UDWFs), and user-defined table functions (UDTFs).

## Prerequisites

- You have installed [Apache Maven](https://maven.apache.org/download.cgi), so you can create and compile Java projects.

- You have installed JDK 17 on your servers.

- The Java UDF feature is enabled. You can set the FE configuration item `enable_udf` to `true` in the FE configuration file **fe/conf/fe.conf** to enable this feature, and then restart the FE nodes to make the settings take effect. For more information, see [Parameter configuration](../../administration/configuration/FE_parameters/FE_parameters.md).

## Develop and use UDFs

You need to create a Maven project and compile the UDF you need by using the Java programming language.

### Step 1: Create a Maven project

Create a Maven project, whose basic directory structure is as follows:

```Plain
project
|--pom.xml
|--src
|  |--main
|  |  |--java
|  |  |--resources
|  |--test
|--target
```

### Step 2: Add dependencies

Add the following dependencies to the **pom.xml** file:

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

### Step 3: Compile a UDF

Use the Java programming language to compile a UDF.

#### Compile a scalar UDF

A scalar UDF operates on a single row of data and returns a single value. When you use a scalar UDF in a query, each row corresponds to a single value in the result set. Typical scalar functions include `UPPER`, `LOWER`, `ROUND`, and `ABS`.

Suppose that the values of a field in your JSON data are JSON strings rather than JSON objects. When you use an SQL statement to extract JSON strings, you need to run `GET_JSON_STRING` twice, for example, `GET_JSON_STRING(GET_JSON_STRING('{"key":"{\\"k0\\":\\"v0\\"}"}', "$.key"), "$.k0")`.

To simplify the SQL statement, you can compile a scalar UDF that can directly extract JSON strings, for example, `MY_UDF_JSON_GET('{"key":"{\\"k0\\":\\"v0\\"}"}', "$.key.k0")`.

```Java
package com.starrocks.udf.sample;

import com.alibaba.fastjson.JSONPath;

public class UDFJsonGet {
    public final String evaluate(String obj, String key) {
        if (obj == null || key == null) return null;
        try {
            // The JSONPath library can be fully expanded even if the values of a field are JSON strings.
            return JSONPath.read(obj, key).toString();
        } catch (Exception e) {
            return null;
        }
    }
}
```

The user-defined class must implement the method described in the following table.

> **NOTE**
>
> The data types of the request parameters and return parameters in the method must be the same as those declared in the `CREATE FUNCTION` statement that is to be executed in [Step 6](#step-6-create-the-udf-in-starrocks) and conform to the mapping that is provided in the "[Mapping between SQL data types and Java data types](#mapping-between-sql-data-types-and-java-data-types)" section of this topic.

| Method                     | Description                                                  |
| -------------------------- | ------------------------------------------------------------ |
| TYPE1 evaluate(TYPE2, ...) | Runs the UDF. The evaluate() method requires the public member access level. |

#### Compile a UDAF

A UDAF operates on multiple rows of data and returns a single value. Typical aggregate functions include `SUM`, `COUNT`, `MAX`, and `MIN`, which aggregate multiple rows of data specified in each GROUP BY clause and return a single value.

Suppose that you want to compile a UDAF named `MY_SUM_INT`. Unlike the built-in aggregate function `SUM`, which returns BIGINT-type values, the `MY_SUM_INT` function supports only request parameters and returns parameters of the INT data type.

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

The user-defined class must implement the methods described in the following table.

> **NOTE**
>
> The data types of the request parameters and return parameters in the methods must be the same as those declared in the `CREATE FUNCTION` statement that is to be executed in [Step 6](#step-6-create-the-udf-in-starrocks) and conform to the mapping that is provided in the "[Mapping between SQL data types and Java data types](#mapping-between-sql-data-types-and-java-data-types)" section of this topic.

| Method                            | Description                                                  |
| --------------------------------- | ------------------------------------------------------------ |
| State create()                    | Creates a state.                                             |
| void destroy(State)               | Destroys a state.                                            |
| void update(State, ...)           | Updates a state. In addition to the first parameter `State`, you can also specify one or more request parameters in the UDF declaration. |
| void serialize(State, ByteBuffer) | Serializes a state into the byte buffer.                     |
| void merge(State, ByteBuffer)     | Deserializes a state from the byte buffer, and merges the byte buffer into the state as the first parameter. |
| TYPE finalize(State)              | Obtains the final result of the UDF from a state.            |

During compilation, you must also use the buffer class `java.nio.ByteBuffer` and the local variable `serializeLength`, which are described in the following table.

| Class and local variable | Description                                                  |
| ------------------------ | ------------------------------------------------------------ |
| java.nio.ByteBuffer()    | The buffer class, which stores intermediate results. Intermediate results may be serialized or deserialized when they are transmitted between nodes for execution. Therefore, you must also use the `serializeLength` variable to specify the length that is allowed for the deserialization of intermediate results. |
| serializeLength()        | The length that is allowed for the deserialization of intermediate results. Unit: bytes. Set this local variable to an INT-type value. For example, `State { int counter = 0; public int serializeLength() { return 4; }}` specifies that intermediate results are of the INT data type and the length for deserialization is 4 bytes. You can adjust these settings based on your business requirements. For example, if you want to specify the data type of intermediate results as LONG and the length for deserialization as 8 bytes, pass `State { long counter = 0; public int serializeLength() { return 8; }}`. |

Take note of the following points for the deserialization of intermediate results stored in the `java.nio.ByteBuffer` class:

- The remaining() method that is dependent on the `ByteBuffer` class cannot be called to deserialize a state.
- The clear() method cannot be called on the `ByteBuffer` class.
- The value of `serializeLength` must be the same as the length of the written-in data. Otherwise, incorrect results are generated during serialization and deserialization.

#### Compile a UDWF

Unlike regular aggregate functions, a UDWF operates on a set of multiple rows, which are collectively called a window, and returns a value for each row. A typical window function includes an `OVER` clause that divides rows into multiple sets. It performs a calculation across each set of rows and returns a value for each row.

Suppose that you want to compile a UDWF named `MY_WINDOW_SUM_INT`. Unlike the built-in aggregate function `SUM`, which returns BIGINT-type values, the `MY_WINDOW_SUM_INT` function supports only request parameters and returns parameters of the INT data type.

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

The user-defined class must implement the method required by UDAFs (because a UDWF is a special aggregate function) and the windowUpdate() method described in the following table.

> **NOTE**
>
> The data types of the request parameters and return parameters in the method must be the same as those declared in the `CREATE FUNCTION` statement that is to be executed in [Step 6](#step-6-create-the-udf-in-starrocks) and conform to the mapping that is provided in the "[Mapping between SQL data types and Java data types](#mapping-between-sql-data-types-and-java-data-types)" section of this topic.

| Method                                                   | Description                                                  |
| -------------------------------------------------------- | ------------------------------------------------------------ |
| void windowUpdate(State state, int, int, int , int, ...) | Updates the data of the window. For more information about UDWFs, see [Window functions](./Window_function.md). Every time when you enter a row as input, this method obtains the window information and updates intermediate results accordingly.<ul><li>`peer_group_start`: the start position of the current partition. `PARTITION BY` is used in the OVER clause to specify a partition column. Rows with the same values in the partition column are considered to be in the same partition.</li><li>`peer_group_end`: the end position of the current partition.</li><li>`frame_start`: the start position of the current window frame. The window frame clause specifies a calculation range, which covers the current row and the rows that are within a specified distance to the current row. For example, `ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING` specifies a calculation range that covers the current row, the previous row before the current row, and the following row after the current row.</li><li>`frame_end`: the end position of the current window frame.</li><li>`inputs`: the data that is entered as the input to a window. The data is an array package that supports only specific data types. In this example, INT values are entered as input, and the array package is Integer[].</li></ul> |

#### Compile a UDTF

A UDTF reads one row of data and returns multiple values that can be considered to be a table. Table-valued functions are typically used to transform rows into columns.

> **NOTE**
>
> StarRocks allows a UDTF to return a table that consists of multiple rows and one column.

Suppose that you want to compile a UDTF named `MY_UDF_SPLIT`. The `MY_UDF_SPLIT` function allows you to use spaces as delimiters and supports request parameters and return parameters of the STRING data type.

```Java
package com.starrocks.udf.sample;

public class UDFSplit{
    public String[] process(String in) {
        if (in == null) return null;
        return in.split(" ");
    }
}
```

The method defined by the user-defined class must meet the following requirements:

> **NOTE**
>
> The data types of the request parameters and return parameters in the method must be the same as those declared in the `CREATE FUNCTION` statement that is to be executed in [Step 6](#step-6-create-the-udf-in-starrocks) and conform to the mapping that is provided in the "[Mapping between SQL data types and Java data types](#mapping-between-sql-data-types-and-java-data-types)" section of this topic.

| Method           | Description                         |
| ---------------- | ----------------------------------- |
| TYPE[] process() | Runs the UDTF and returns an array. |

### Step 4: Package the Java project

Run the following command to package the Java project:

```Bash
mvn package
```

The following JAR files are generated in the **target** folder: **udf-1.0-SNAPSHOT.jar** and **udf-1.0-SNAPSHOT-jar-with-dependencies.jar**.

### Step 5: Upload the Java project

Upload the JAR file **udf-1.0-SNAPSHOT-jar-with-dependencies.jar** to an HTTP server that keeps up and running and is accessible to all FEs and BEs in your StarRocks cluster. Then, run the following command to deploy the file:

```Bash
mvn deploy 
```

You can set up a simple HTTP server by using Python and upload the JAR file to that HTTP server.

> **NOTE**
>
> In [Step 6](#step-6-create-the-udf-in-starrocks), the FEs will check the JAR file that contains the code for the UDF and calculate the checksum, and the BEs will download and execute the JAR file.

### Step 6: Create the UDF in StarRocks

StarRocks allows you to create UDFs in two types of namespaces: database namespaces and global namespaces.

- If you do not have visibility or isolation requirements for a UDF, you can create it as a global UDF. Then, you can reference the global UDF by using the function name without including the catalog and database names as prefixes to the function name.
- If you have visibility or isolation requirements for a UDF, or if you need to create the same UDF in different databases, you can create it in each individual database. As such, if your session is connected to the target database, you can reference the UDF by using the function name. If your session is connected to a different catalog or database other than the target database, you need to reference the UDF by including the catalog and database names as prefixes to the function name, for example, `catalog.database.function`.

> **NOTICE**
>
> Before you create and use a global UDF, you must contact the system administrator to grant you the required permissions. For more information, see [GRANT](../sql-statements/account-management/GRANT.md).

After you upload the JAR package, you can create UDFs in StarRocks. For a global UDF, you must include the `GLOBAL` keyword in the creation statement.

#### Syntax

```sql
CREATE [GLOBAL][AGGREGATE | TABLE] FUNCTION function_name
(arg_type [, ...])
RETURNS return_type
PROPERTIES ("key" = "value" [, ...])
```

#### Parameters

| **Parameter**      | **Required** | **Description**                                                     |
| ------------- | -------- | ------------------------------------------------------------ |
| GLOBAL        | No       | Whether to create a global UDF, supported from v3.0. |
| AGGREGATE     | No       | Whether to create a UDAF or UDWF.       |
| TABLE         | No       | Whether to create a UDTF. If both `AGGREGATE` and `TABLE` are not specified, a Scalar function is created.               |
| function_name | Yes       | The name of the function you want to create. You can include the name of the database in this parameter, for example,`db1.my_func`. If `function_name` includes the database name, the UDF is created in that database. Otherwise, the UDF is created in the current database. The name of the new function and its parameters cannot be the same as an existing name in the destination database. Otherwise, the function cannot be created. The creation succeeds if the function name is the same but the parameters are different. |
| arg_type      | Yes       | Argument type of the function. The added argument can be represented by `, ...`. For the supported data types, see [Mapping between SQL data types and Java data types](#mapping-between-sql-data-types-and-java-data-types).|
| return_type      | Yes       | The return type of the function. For the supported data types, see [Java UDF](#mapping-between-sql-data-types-and-java-data-types). |
| PROPERTIES    | Yes       | Properties of the function, which vary depending on the type of the UDF to create. |

#### Create a scalar UDF

Run the following command to create the scalar UDF you have compiled in the preceding example:

```SQL
CREATE [GLOBAL] FUNCTION MY_UDF_JSON_GET(string, string) 
RETURNS string
PROPERTIES (
    "symbol" = "com.starrocks.udf.sample.UDFJsonGet", 
    "type" = "StarrocksJar",
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"
);
```

| Parameter | Description                                                  |
| --------- | ------------------------------------------------------------ |
| symbol    | The name of the class for the Maven project to which the UDF belongs. The value of this parameter is in the `<package_name>.<class_name>` format. |
| type      | The type of the UDF. Set the value to `StarrocksJar`, which specifies that the UDF is a Java-based function. |
| file      | The HTTP URL from which you can download the JAR file that contains the code for the UDF. The value of this parameter is in the `http://<http_server_ip>:<http_server_port>/<jar_package_name>` format. |
| isolation | (Optional) To share function instances across UDF executions and support static variables, set this to "shared". |
| input     | (Optional) Input format. Valid values: `scalar` (default, one boxed Java object per row) and `arrow` (vectorized — one Apache Arrow `FieldVector` per argument for the whole batch). See [Vectorized (Arrow) input](#vectorized-arrow-input). |
| strict    | (Optional) Set to `true` to return NULL for a row with any NULL argument without calling the function, so the function never receives NULL (`RETURNS NULL ON NULL INPUT` in the SQL standard). Default: `false`, which calls the function for every row and passes NULL arguments to it. For a UDAF, such a row is not passed to `update`; for a UDTF, it is not passed to `process` and produces no rows. Window functions (`analytic` set to `true`) do not support `true`. |

#### Vectorized (Arrow) input

Setting `"input" = "arrow"` switches a Java UDF from the per-row boxed calling convention to a
**vectorized** one: your method receives one Apache Arrow
`FieldVector` per argument covering the whole batch, and
(for scalar/UDTF) returns a `FieldVector`. Columns are exchanged with the backend zero-copy over the
[Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html), avoiding the
per-row boxing/unboxing of the default path.

Add the Arrow dependency to your Maven project (the version must match the one bundled with your
StarRocks release), scoped `provided` since the BE already ships it:

```xml
<dependency>
    <groupId>org.apache.arrow</groupId>
    <artifactId>arrow-vector</artifactId>
    <version>17.0.0</version>
    <scope>provided</scope>
</dependency>
```

Allocate result vectors from the framework-managed allocator via `arg.getAllocator()` so the engine
owns their lifecycle.

:::note
The BE runs the UDF in an embedded JVM that must expose `java.nio` to Arrow's off-heap memory
layer. The shipped `conf/be.conf` already sets this via
`JAVA_OPTS="... --add-opens=java.base/java.nio=ALL-UNNAMED ..."`; if you customize `JAVA_OPTS`,
keep that flag or arrow-input UDFs fail to initialize.
:::

**Scalar** — `evaluate(FieldVector...)` returns a `FieldVector`:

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

**UDTF** — `process(FieldVector...)` returns `T[][]` (one `T[]` of output rows per input row; only the
input is vectorized):

```java
public class ArrowRepeat {
    public Integer[][] process(IntVector v) {
        Integer[][] out = new Integer[v.getValueCount()][];
        for (int i = 0; i < v.getValueCount(); i++) {
            out[i] = v.isNull(i) ? new Integer[0] : new Integer[] {v.get(i), v.get(i)};
        }
        return out;
    }
}
```

**UDAF** — `update(State, FieldVector...)` receives the whole batch destined for one state;
`create`/`merge`/`serialize`/`finalize` keep their normal (boxed) signatures.

> **LIMITATIONS**
>
> - Arrow-input UDAFs are supported only for **global aggregation** and **sorted-streaming
>   aggregation** (a whole batch belongs to one state). A query that routes an arrow UDAF through a
>   hash `GROUP BY` fails with a clear error — use the default (boxed) input for `GROUP BY` UDAFs.
> - Arrow input is **not** supported for window functions (`analytic = "true"`) yet.

Mapping between SQL types and the Arrow `FieldVector` your method receives:

| SQL type   | Arrow FieldVector          |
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

#### Create a UDAF

Run the following command to create the UDAF you have compiled in the preceding example:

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

The descriptions of the parameters in PROPERTIES are the same as those in [Create a scalar UDF](#create-a-scalar-udf).

#### Create a UDWF

Run the following command to create the UDWF you have compiled in the preceding example:

```SQL
CREATE [GLOBAL] AGGREGATE FUNCTION MY_WINDOW_SUM_INT(Int)
RETURNS Int
properties 
(
    "analytic" = "true",
    "symbol" = "com.starrocks.udf.sample.WindowSumInt", 
    "type" = "StarrocksJar", 
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"    
);
```

`analytic`: Whether the UDF is a window function. Set the value to `true`. The descriptions of other properties are the same as those in [Create a scalar UDF](#create-a-scalar-udf).

#### Create a UDTF

Run the following command to create the UDTF you have compiled in the preceding example:

```SQL
CREATE [GLOBAL] TABLE FUNCTION MY_UDF_SPLIT(string)
RETURNS string
properties 
(
    "symbol" = "com.starrocks.udf.sample.UDFSplit", 
    "type" = "StarrocksJar", 
    "file" = "http://http_host:http_port/udf-1.0-SNAPSHOT-jar-with-dependencies.jar"
);
```

The descriptions of the parameters in PROPERTIES are the same as those in [Create a scalar UDF](#create-a-scalar-udf).

### Step 7: Use the UDF

After you create the UDF, you can test and use it based on your business needs.

#### Use a scalar UDF

Run the following command to use the scalar UDF you have created in the preceding example:

```SQL
SELECT MY_UDF_JSON_GET('{"key":"{\\"in\\":2}"}', '$.key.in');
```

#### Use a UDAF

Run the following command to use the UDAF you have created in the preceding example:

```SQL
SELECT MY_SUM_INT(col1);
```

#### Use a UDWF

Run the following command to use the UDWF you have created in the preceding example:

```SQL
SELECT MY_WINDOW_SUM_INT(intcol) 
            OVER (PARTITION BY intcol2
                  ORDER BY intcol3
                  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
FROM test_basic;
```

#### Use a UDTF

Run the following command to use the UDTF you have created in the preceding example:

```Plain
-- Suppose that you have a table named t1, and the information about its columns a, b, and c1 is as follows:
SELECT t1.a,t1.b,t1.c1 FROM t1;
> output:
1,2.1,"hello world"
2,2.2,"hello UDTF."

-- Run the MY_UDF_SPLIT() function.
SELECT t1.a,t1.b, MY_UDF_SPLIT FROM t1, MY_UDF_SPLIT(t1.c1); 
> output:
1,2.1,"hello"
1,2.1,"world"
2,2.2,"hello"
2,2.2,"UDTF."
```

> **NOTE**
>
> - The first `MY_UDF_SPLIT` in the preceding code snippet is the alias of the column that is returned by the second `MY_UDF_SPLIT`, which is a function.
> - You cannot use `AS t2(f1)` to specify the aliases of the table and its columns that are to be returned.

## View UDFs

Run the following command to query UDFs:

```SQL
SHOW [GLOBAL] FUNCTIONS;
```

For more information, see [SHOW FUNCTIONS](../sql-statements/Function/SHOW_FUNCTIONS.md).

## Drop a UDF

Run the following command to drop a UDF:

```SQL
DROP [GLOBAL] FUNCTION <function_name>(arg_type [, ...]);
```

For more information, see [DROP FUNCTION](../sql-statements/Function/DROP_FUNCTION.md).

## Mapping between SQL data types and Java data types

> **NOTE**
>
> Scalar UDFs, UDAFs, and UDTFs all support nested `ARRAY`, `MAP`, and
> `STRUCT` parameter/return types — including arbitrary nesting such as
> `ARRAY<ARRAY<INT>>`, `ARRAY<MAP<INT, STRING>>`,
> `MAP<INT, ARRAY<STRING>>`, `STRUCT<a INT, b ARRAY<STRING>>`, and
> `ARRAY<STRUCT<a INT, b STRING>>`. The leaf element type must still be one of
> the scalar types listed below. Because of Java type erasure, the Java
> method signature only needs the raw `java.util.List` / `java.util.Map` for
> ARRAY / MAP slots whose subtree contains no STRUCT; StarRocks drives the
> per-row conversion from the SQL signature. STRUCT slots, on the other
> hand, must be bound to a concrete Java `record` class so the analyzer
> can preserve the formal record type through the JNI boundary (see
> [STRUCT type binding](#struct-type-binding) below).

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
| STRUCT                                         | a Java `record` class declared by the UDF author |

> **NOTE**
>
> In a UDF that does not take variable arguments, a BOOLEAN, TINYINT, SMALLINT,
> INT, BIGINT, FLOAT, or DOUBLE parameter of `evaluate` (scalar UDF), `update`
> (UDAF), or `process` (UDTF), and the return value of `evaluate`, can also use
> the primitive type (`boolean`, `byte`, `short`, `int`, `long`, `float`, or
> `double`). A primitive parameter cannot be NULL: if `strict` is `true`, a row
> with a NULL argument is not passed to the function, as described for `strict`;
> otherwise, a NULL argument for a primitive parameter returns an error. Checking
> for NULL with `IF` or `CASE` does not avoid this error, because the function is
> evaluated on the whole column; use the boxed type or set `strict` to `true`.
>
> For `DECIMAL` parameters, BigDecimal values produced by the UDF are rescaled
> to the column's declared `(precision, scale)` using `RoundingMode.HALF_UP`
> before they are written back. If the rescaled value does not fit in the
> declared `(precision, scale)`, the behavior follows the session
> `overflow_mode`:
>
> - `OUTPUT_NULL` (default): the offending row is written as `NULL`.
> - `REPORT_ERROR`: the query aborts with an `ArithmeticException`.

### STRUCT type binding

`STRUCT` parameters and return types must be bound to a Java `record`
class (JDK 14+) declared by the UDF author. The mapping is positional:

- The record's component count must match the SQL `STRUCT` field count.
- Each component's type must match the corresponding SQL field type by
  position; component names are not enforced (Java identifiers cannot
  represent every legal SQL field name, and CREATE FUNCTION binds by
  position regardless of the session's `STRUCT_CAST_BY_NAME` setting).
- Nested `STRUCT` is supported in any position: as a record component,
  as an `ARRAY` element (`List<MyRecord>`), or as a `MAP` key/value
  (`Map<String, MyRecord>`).

The same record-class binding applies to scalar UDF, UDAF, and UDTF.
For UDAF, the record class is supplied for the `update(State, ...)`
arguments and the `finalize(State)` return type. For UDTF, the record
class is supplied for the `process(...)` arguments and the
`TYPE[] process(...)` element return type.

#### Scalar UDF example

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

#### UDAF example

```java
public record Item(String name, Integer qty) {}

public record TopItem(String name, Long total) {}

public class TopItemAgg {
    public static class State {
        // serialization elided for brevity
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

#### UDTF example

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

## Parameter settings

Configure the following environment variable in the **be/conf/be.conf** file of each Java virtual machine (JVM) in your StarRocks cluster to control memory usage.

```Bash
JAVA_OPTS="-Xmx12G"
```

## FAQ

Can I use static variables when I create UDFs? Do the static variables of different UDFs have mutual impacts on each other?

Yes, you can use static variables when you compile UDFs. The static variables of different UDFs are isolated from each other and do not affect each other even if the UDFs have classes with identical names.
