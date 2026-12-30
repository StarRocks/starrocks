// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

plugins {
    java
    `maven-publish`
}

allprojects {
    group = "com.starrocks"
    version = "main"

    repositories {
        mavenCentral()
        maven { url = uri("https://repository.cloudera.com/repository/public/") }
        maven { url = uri("https://repository.cloudera.com/repository/cloudera-repos/") }
        maven { url = uri("https://mirror.iscas.ac.cn/kunpeng/maven/") }
    }
}

subprojects {
    apply {
        plugin("java")
        plugin("maven-publish")
    }

    // Common properties from pom.xml
    ext {
        set("starrocks.home", "${rootDir}/../")
        // var sync start
        set("antlr.version", "4.9.3")
        set("arrow.version", "18.0.0")
        set("assertj.version", "3.27.7")
        set("async-profiler.version", "4.0")
        set("avro.version", "1.12.0")
        set("aws-v2-sdk.version", "2.42.1")
        set("azure.version", "1.2.34")
        set("bouncycastle.version", "1.86")
        set("byteman.version", "4.0.24")
        set("commons-beanutils.version", "1.11.0")
        set("delta-kernel.version", "4.3.0")
        set("dlf-metastore-client.version", "0.2.14")
        set("dnsjava.version", "3.6.3")
        set("fastutil.version", "8.5.15")
        set("fluss.version", "1.0.0")
        set("gcs.connector.version", "hadoop3-2.2.26")
        set("grpc.version", "1.76.0")
        set("hadoop.version", "3.4.3")
        set("hbase.version", "2.6.7")
        set("hbase-thirdparty.version", "4.1.15")
        set("hikaricp.version", "7.0.2")
        set("hive-apache.version", "3.1.2-22")
        set("httpclient5.version", "5.6.4")
        set("httpcore5.version", "5.4.3")
        set("hudi.version", "1.0.2")
        set("iceberg.version", "1.12.0")
        set("io.netty.version", "4.1.137.Final")
        set("netty-tcnative.version", "2.0.84.Final")
        set("jackson.version", "2.21.8")
        set("jackson-annotations.version", "2.21")
        set("jetty.version", "9.4.58.v20250814")
        set("jprotobuf-starrocks.version", "1.0.0")
        set("junit.version", "5.8.2")
        set("kafka-clients.version", "3.9.1")
        set("kudu.version", "1.18.3")
        set("log4j.version", "2.19.0")
        set("luben.zstd.jni.version", "1.6.0-1")
        set("nimbusds.version", "9.37.2")
        set("odps.version", "0.48.7-public")
        set("paimon.version", "2.0.0")
        set("parquet.version", "1.18.1")
        set("ranger.version", "2.9.0")
        set("zookeeper.version", "3.9.7")
        set("orc.version", "1.9.1")
        set("protobuf-java.version", "3.25.9")
        set("puppycrawl.version", "10.21.1")
        set("spark.version", "3.5.7")
        set("staros.version", "4.3-rc3")
        set("thrift.version", "0.24.0")
        set("tomcat.version", "8.5.70")
        set("unboundid.ldapsdk.version", "7.0.5")
        set("lz4-java.version", "1.11.4")
        // var sync end
    }

    dependencies {
        implementation(platform("com.azure:azure-sdk-bom:${project.ext["azure.version"]}"))
        implementation(platform("io.opentelemetry:opentelemetry-bom:1.14.0"))
        implementation(platform("software.amazon.awssdk:bom:${project.ext["aws-v2-sdk.version"]}"))
        implementation(platform("io.netty:netty-bom:${project.ext["io.netty.version"]}"))
        // Mirrors the grpc-bom import in fe/pom.xml. Added by hand because
        // build-support/sync_pom_to_gradle.py skips `<type>pom</type>` entries
        // ("Skip BOMs ... as they are handled with platform()"), so an import-scope
        // BOM cannot reach this file through the `dependency sync` markers below.
        implementation(platform("io.grpc:grpc-bom:${project.ext["grpc.version"]}"))
        // Enforce the same JUnit 5 versions as Maven (via `junit.version`) across all FE subprojects.
        testImplementation(enforcedPlatform("org.junit:junit-bom:${project.ext["junit.version"]}"))

        constraints {
            // dependency sync start
            implementation("com.aliyun.datalake:metastore-client-hive3:${project.ext["dlf-metastore-client.version"]}")
            implementation("com.aliyun.odps:odps-sdk-core:${project.ext["odps.version"]}")
            implementation("com.aliyun.odps:odps-sdk-table-api:${project.ext["odps.version"]}")
            implementation("com.aliyun:datalake20200710:2.0.12")
            implementation("com.baidu:jprotobuf-precompile-plugin:2.2.12")
            implementation("com.baidu:jprotobuf-rpc-common:1.9")
            implementation("com.clickhouse:clickhouse-jdbc:0.4.6")
            implementation("com.esotericsoftware:kryo-shaded:4.0.2")
            implementation("com.fasterxml.jackson.core:jackson-annotations:${project.ext["jackson-annotations.version"]}")
            implementation("com.fasterxml.jackson.core:jackson-core:${project.ext["jackson.version"]}")
            implementation("com.fasterxml.jackson.core:jackson-databind:${project.ext["jackson.version"]}")
            implementation("com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:${project.ext["jackson.version"]}")
            implementation("com.fasterxml.jackson.module:jackson-module-jaxb-annotations:${project.ext["jackson.version"]}")
            implementation("com.fasterxml.uuid:java-uuid-generator:5.1.0")
            implementation("com.github.ben-manes.caffeine:caffeine:2.9.3")
            implementation("com.github.hazendaz.jmockit:jmockit:1.49.4")
            implementation("com.github.luben:zstd-jni:${project.ext["luben.zstd.jni.version"]}")
            implementation("com.github.oshi:oshi-core:6.2.1")
            implementation("com.github.seancfoley:ipaddress:5.4.2")
            implementation("com.google.cloud.bigdataoss:gcs-connector:${project.ext["gcs.connector.version"]}")
            implementation("com.google.code.findbugs:jsr305:3.0.2")
            implementation("com.google.code.gson:gson:2.8.9")
            implementation("com.google.guava:guava:33.7.2-jre")
            implementation("com.google.protobuf:protobuf-java:${project.ext["protobuf-java.version"]}")
            implementation("com.google.protobuf:protobuf-java-util:${project.ext["protobuf-java.version"]}")
            implementation("com.microsoft.sqlserver:mssql-jdbc:12.4.2.jre11")
            implementation("com.mockrunner:mockrunner-jdbc:1.0.1")
            implementation("com.nimbusds:nimbus-jose-jwt:${project.ext["nimbusds.version"]}")
            implementation("com.ning:compress-lzf:1.2.0")
            implementation("com.opencsv:opencsv:5.7.1")
            implementation("com.oracle.database.jdbc:ojdbc10:19.18.0.0")
            implementation("com.oracle.database.nls:orai18n:19.18.0.0")
            implementation("com.qcloud.cos:hadoop-cos:3.3.0-8.3.2")
            implementation("com.qcloud:chdfs_hadoop_plugin_network:3.2")
            implementation("com.squareup.okhttp3:okhttp:4.10.0")
            // keep on the same train as okhttp (tencentcloud-sdk declares 3.12.x)
            implementation("com.squareup.okhttp3:logging-interceptor:4.10.0")
            implementation("com.squareup.okio:okio:3.4.0")
            // okhttp 4.10.0 drags in okio-jvm 3.0.0 (CVE-2023-3635); keep it aligned with okio
            implementation("com.squareup.okio:okio-jvm:3.4.0")
            // tencentcloud-sdk below 3.1.1471 drags in EOL okhttp 2.7.5 (via hadoop-cos)
            implementation("com.tencentcloudapi:tencentcloud-sdk-java-common:3.1.1471")
            implementation("com.tencentcloudapi:tencentcloud-sdk-java-kms:3.1.1471")
            implementation("com.unboundid:unboundid-ldapsdk:${project.ext["unboundid.ldapsdk.version"]}")
            implementation("com.starrocks:fe-testing:${project.version}")
            implementation("com.starrocks:hive-udf:${project.version}")
            implementation("com.starrocks:jprotobuf-rpc-core:1.0.0")
            implementation("com.starrocks:jprotobuf-starrocks:${project.ext["jprotobuf-starrocks.version"]}")
            implementation("com.starrocks:fe-utils:${project.version}")
            implementation("com.starrocks:spark-dpp:${project.version}")
            implementation("com.starrocks:starclient:${project.ext["staros.version"]}")
            implementation("com.starrocks:starmanager:${project.ext["staros.version"]}")
            implementation("com.starrocks:starrocks-bdb-je:18.3.20")
            implementation("com.sun.activation:javax.activation:1.2.0")
            implementation("commons-beanutils:commons-beanutils:${project.ext["commons-beanutils.version"]}")
            implementation("commons-cli:commons-cli:1.4")
            implementation("commons-codec:commons-codec:1.13")
            implementation("commons-collections:commons-collections:3.2.2")
            implementation("commons-io:commons-io:2.16.1")
            implementation("commons-lang:commons-lang:2.4")
            implementation("commons-validator:commons-validator:1.7")
            implementation("de.jflex:jflex:1.4.3")
            implementation("dnsjava:dnsjava:${project.ext["dnsjava.version"]}")
            implementation("io.airlift:aircompressor:2.0.3")
            implementation("io.airlift:concurrent:202")
            implementation("io.airlift:security:202")
            implementation("io.delta:delta-kernel-api:${project.ext["delta-kernel.version"]}")
            implementation("io.delta:delta-kernel-defaults:${project.ext["delta-kernel.version"]}")
            implementation("io.netty:netty-all:${project.ext["io.netty.version"]}")
            implementation("io.netty:netty-handler:${project.ext["io.netty.version"]}")
            // A Gradle constraint covers every classifier jar of netty-tcnative-boringssl-static
            implementation("io.netty:netty-tcnative-boringssl-static:${project.ext["netty-tcnative.version"]}")
            implementation("io.netty:netty-tcnative-classes:${project.ext["netty-tcnative.version"]}")
            implementation("io.trino.hive:hive-apache:${project.ext["hive-apache.version"]}")
            implementation("it.unimi.dsi:fastutil:${project.ext["fastutil.version"]}")
            implementation("javax.annotation:javax.annotation-api:1.3.2")
            implementation("javax.validation:validation-api:1.1.0.Final")
            implementation("javax.xml.ws:jaxws-api:2.3.0")
            implementation("net.sourceforge.czt.dev:java-cup:0.11-a-czt02-cdh")
            implementation("org.antlr:antlr4-runtime:${project.ext["antlr.version"]}")
            implementation("org.apache.arrow:arrow-jdbc:${project.ext["arrow.version"]}")
            implementation("org.apache.arrow:arrow-memory-netty:${project.ext["arrow.version"]}")
            implementation("org.apache.arrow:arrow-vector:${project.ext["arrow.version"]}")
            implementation("org.apache.arrow:flight-core:${project.ext["arrow.version"]}")
            implementation("org.apache.arrow:flight-sql:${project.ext["arrow.version"]}")
            implementation("org.apache.arrow:flight-sql-jdbc-driver:${project.ext["arrow.version"]}")
            implementation("org.apache.avro:avro:${project.ext["avro.version"]}")
            implementation("org.apache.commons:commons-dbcp2:2.9.0")
            // 3.18.0 fixes CVE-2025-48924
            implementation("org.apache.commons:commons-lang3:3.18.0")
            implementation("org.apache.commons:commons-pool2:2.3")
            // Required by fluss-flink-common, which declares flink-core with provided scope.
            implementation("org.apache.flink:flink-core:1.20.1")
            implementation("org.apache.fluss:fluss-client:${project.ext["fluss.version"]}")
            implementation("org.apache.fluss:fluss-common:${project.ext["fluss.version"]}")
            implementation("org.apache.fluss:fluss-flink-common:${project.ext["fluss.version"]}")
            implementation("org.apache.fluss:fluss-lake-paimon:${project.ext["fluss.version"]}")
            implementation("org.apache.groovy:groovy-groovysh:4.0.9")
            implementation("org.apache.hadoop:hadoop-aliyun:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-aws:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-azure:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-azure-datalake:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-client:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-client-api:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-client-runtime:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-common:${project.ext["hadoop.version"]}")
            implementation("org.apache.hadoop:hadoop-hdfs:${project.ext["hadoop.version"]}")
            implementation("org.apache.hbase:hbase-client:${project.ext["hbase.version"]}")
            implementation("org.apache.hbase:hbase-server:${project.ext["hbase.version"]}")
            implementation("org.apache.hbase.thirdparty:hbase-shaded-gson:${project.ext["hbase-thirdparty.version"]}")
            implementation("org.apache.hbase.thirdparty:hbase-shaded-miscellaneous:${project.ext["hbase-thirdparty.version"]}")
            implementation("org.apache.hbase.thirdparty:hbase-shaded-protobuf:${project.ext["hbase-thirdparty.version"]}")
            implementation("org.apache.hbase.thirdparty:hbase-unsafe:${project.ext["hbase-thirdparty.version"]}")
            implementation("org.apache.httpcomponents.client5:httpclient5:${project.ext["httpclient5.version"]}")
            implementation("org.apache.httpcomponents.core5:httpcore5:${project.ext["httpcore5.version"]}")
            implementation("org.apache.httpcomponents.core5:httpcore5-h2:${project.ext["httpcore5.version"]}")
            implementation("org.apache.httpcomponents.core5:httpcore5-reactive:${project.ext["httpcore5.version"]}")
            implementation("org.apache.hudi:hudi-common:${project.ext["hudi.version"]}")
            implementation("org.apache.hudi:hudi-hadoop-mr:${project.ext["hudi.version"]}")
            implementation("org.apache.hudi:hudi-io:${project.ext["hudi.version"]}")
            implementation("org.apache.iceberg:iceberg-api:${project.ext["iceberg.version"]}")
            implementation("org.apache.iceberg:iceberg-aws:${project.ext["iceberg.version"]}")
            implementation("org.apache.iceberg:iceberg-bundled-guava:${project.ext["iceberg.version"]}")
            implementation("org.apache.iceberg:iceberg-common:${project.ext["iceberg.version"]}")
            implementation("org.apache.iceberg:iceberg-core:${project.ext["iceberg.version"]}")
            implementation("org.apache.iceberg:iceberg-hive-metastore:${project.ext["iceberg.version"]}")
            implementation("org.apache.iceberg:iceberg-parquet:${project.ext["iceberg.version"]}")
            implementation("org.apache.ivy:ivy:2.5.2")
            implementation("org.apache.kafka:kafka-clients:${project.ext["kafka-clients.version"]}")
            implementation("org.apache.kudu:kudu-client:${project.ext["kudu.version"]}")
            implementation("org.apache.logging.log4j:log4j-1.2-api:${project.ext["log4j.version"]}")
            implementation("org.apache.logging.log4j:log4j-api:${project.ext["log4j.version"]}")
            implementation("org.apache.logging.log4j:log4j-core:${project.ext["log4j.version"]}")
            implementation("org.apache.logging.log4j:log4j-layout-template-json:${project.ext["log4j.version"]}")
            implementation("org.apache.logging.log4j:log4j-slf4j-impl:${project.ext["log4j.version"]}")
            implementation("org.apache.paimon:paimon-bundle:${project.ext["paimon.version"]}")
            implementation("org.apache.paimon:paimon-oss:${project.ext["paimon.version"]}")
            implementation("org.apache.paimon:paimon-s3:${project.ext["paimon.version"]}")
            implementation("org.apache.orc:orc-core:${project.ext["orc.version"]}")
            implementation("org.apache.parquet:parquet-avro:${project.ext["parquet.version"]}")
            implementation("org.apache.parquet:parquet-column:${project.ext["parquet.version"]}")
            implementation("org.apache.parquet:parquet-common:${project.ext["parquet.version"]}")
            implementation("org.apache.parquet:parquet-hadoop:${project.ext["parquet.version"]}")
            implementation("org.apache.ranger:ranger-audit-dest-solr:${project.ext["ranger.version"]}")
            implementation("org.apache.ranger:ranger-plugins-common:${project.ext["ranger.version"]}")
            implementation("org.apache.zookeeper:zookeeper:${project.ext["zookeeper.version"]}")
            implementation("org.apache.spark:spark-catalyst_2.12:${project.ext["spark.version"]}")
            implementation("org.apache.spark:spark-core_2.12:${project.ext["spark.version"]}")
            implementation("org.apache.spark:spark-launcher_2.12:${project.ext["spark.version"]}")
            implementation("org.apache.spark:spark-sql_2.12:${project.ext["spark.version"]}")
            implementation("org.apache.thrift:libthrift:${project.ext["thrift.version"]}")
            implementation("org.apache.velocity:velocity-engine-core:2.4.1")
            implementation("org.assertj:assertj-core:${project.ext["assertj.version"]}")
            implementation("org.bouncycastle:bcpkix-jdk18on:${project.ext["bouncycastle.version"]}")
            implementation("org.bouncycastle:bcprov-jdk18on:${project.ext["bouncycastle.version"]}")
            implementation("org.bouncycastle:bcutil-jdk18on:${project.ext["bouncycastle.version"]}")
            // xz used to reach fe/lib only via the excluded avro-ipc; keep it for the
            // jars that still reference it (commons-compress, clickhouse-jdbc, ...)
            implementation("org.tukaani:xz:1.9")
            implementation("org.eclipse.jetty:jetty-client:${project.ext["jetty.version"]}")
            implementation("org.eclipse.jetty:jetty-io:${project.ext["jetty.version"]}")
            implementation("org.eclipse.jetty:jetty-security:${project.ext["jetty.version"]}")
            implementation("org.eclipse.jetty:jetty-server:${project.ext["jetty.version"]}")
            implementation("org.eclipse.jetty:jetty-servlet:${project.ext["jetty.version"]}")
            implementation("org.eclipse.jetty:jetty-util:${project.ext["jetty.version"]}")
            implementation("org.eclipse.jetty:jetty-util-ajax:${project.ext["jetty.version"]}")
            implementation("org.eclipse.jetty:jetty-webapp:${project.ext["jetty.version"]}")
            implementation("org.jboss.byteman:byteman:${project.ext["byteman.version"]}")
            implementation("org.jboss.xnio:xnio-nio:3.8.16.Final")
            implementation("org.jdom:jdom2:2.0.6.1")
            implementation("org.json:json:20231013")
            implementation("org.junit.jupiter:junit-jupiter:${project.ext["junit.version"]}")
            implementation("org.mariadb.jdbc:mariadb-java-client:3.3.2")
            implementation("org.owasp.encoder:encoder:1.3.1")
            implementation("org.postgresql:postgresql:42.7.15")
            implementation("org.roaringbitmap:RoaringBitmap:0.8.13")
            implementation("org.scala-lang:scala-library:2.12.10")
            implementation("org.slf4j:slf4j-api:1.7.30")
            implementation("org.xerial.snappy:snappy-java:1.1.10.9")
            implementation("software.amazon.awssdk:dynamodb:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:glue:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:kms:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:s3:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:s3-transfer-manager:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:sso:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:ssooidc:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:sts:${project.ext["aws-v2-sdk.version"]}")
            implementation("software.amazon.awssdk:url-connection-client:${project.ext["aws-v2-sdk.version"]}")
            implementation("tools.profiler:async-profiler:${project.ext["async-profiler.version"]}")
            implementation("at.yawk.lz4:lz4-java:${project.ext["lz4-java.version"]}")
            // dependency sync end
        }
    }

    // Mirror the Maven-side CVE exclusions/enforcer bans (see fe/pom.xml):
    // these artifacts must never appear on any FE classpath.
    configurations.all {
        // superseded by bcprov-jdk18on; 1.70 carries multiple open CVEs
        exclude(group = "org.bouncycastle", module = "bcprov-jdk15on")
        // EOL okhttp 2.x line (okhttp3 lives under com.squareup.okhttp3)
        exclude(group = "com.squareup.okhttp")
        // JSP engine, unused by FE; tomcat 9.0.93 carries CVE-2025-55754/CVE-2025-52434
        exclude(group = "org.apache.tomcat")
        exclude(group = "org.apache.tomcat.embed")
        // ships jquery 1.4.2 (CVE-2011-4969 etc.); only avro-mapred's unused tether feature references it
        exclude(group = "org.apache.avro", module = "avro-ipc")
        exclude(group = "org.apache.avro", module = "avro-ipc-jetty")
        // CVE-2026-10050 (jetty-client/jetty-security: Digest auth bypass) and
        // CVE-2026-2332 (jetty-http): only reachable via Hadoop's embedded
        // HttpServer2 and the YARN websocket timeline client, neither of which
        // StarRocks ever instantiates (Hadoop is used purely as an FS client).
        exclude(group = "org.eclipse.jetty", module = "jetty-client")
        exclude(group = "org.eclipse.jetty", module = "jetty-security")
        exclude(group = "org.eclipse.jetty", module = "jetty-http")
        // Mirror fe/pom.xml exclusions on hbase-client / hbase-server so Gradle
        // matches Maven and does not pull unpinned hbase-http / shaded-jetty / shaded-netty.
        exclude(group = "org.apache.hbase", module = "hbase-http")
        exclude(group = "org.apache.hbase.thirdparty", module = "hbase-shaded-jetty")
        exclude(group = "org.apache.hbase.thirdparty", module = "hbase-shaded-netty")
    }

    // Resolve capability conflicts: at.yawk.lz4:lz4-java replaces org.lz4:lz4-java and org.lz4:lz4-pure-java
    configurations.all {
        resolutionStrategy.capabilitiesResolution {
            withCapability("org.lz4:lz4-java") {
                select("at.yawk.lz4:lz4-java:${project.ext["lz4-java.version"]}")
                because("Use at.yawk.lz4:lz4-java instead of vulnerable org.lz4:lz4-java")
            }
        }
        resolutionStrategy.dependencySubstitution {
            substitute(module("org.lz4:lz4-java")).using(module("at.yawk.lz4:lz4-java:${project.ext["lz4-java.version"]}"))
                .because("Replace org.lz4:lz4-java with at.yawk.lz4:lz4-java")
            substitute(module("org.lz4:lz4-pure-java")).using(module("at.yawk.lz4:lz4-java:${project.ext["lz4-java.version"]}"))
                .because("Replace org.lz4:lz4-pure-java with at.yawk.lz4:lz4-java")
        }

        // Maven's <dependencyManagement> pins a version for every transitive; Gradle's
        // constraints only state a preference and lose to any higher transitive request. The
        // log4j coordinates the root pom manages must therefore be forced, or delta-storage ->
        // unitycatalog-client (log4j-api 2.25.3) and spark (log4j-core 2.20.0) drag api and core
        // apart and every test dies inside LogManager.getLogger with
        // "NoSuchMethodError: ServiceLoaderUtil.loadServices".
        listOf("log4j-api", "log4j-core", "log4j-slf4j-impl", "log4j-layout-template-json", "log4j-1.2-api")
            .forEach { resolutionStrategy.force("org.apache.logging.log4j:$it:${project.ext["log4j.version"]}") }
    }

    tasks.withType<JavaCompile> {
        options.encoding = "UTF-8"
    }

    publishing {
        publications {
            create<MavenPublication>("maven") {
                from(components["java"])
            }
        }
    }
}
