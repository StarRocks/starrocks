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

import com.baidu.jprotobuf.plugin.PrecompileTask
import org.gradle.api.tasks.testing.logging.TestExceptionFormat
import org.gradle.api.tasks.testing.logging.TestLogEvent

plugins {
    java
    checkstyle
    id("com.baidu.jprotobuf") version "1.2.1"
}

val kuduDependencyScope = providers.gradleProperty("kudu.dependency.scope").orElse("provided").get()
require(kuduDependencyScope in setOf("compile", "provided")) {
    "kudu.dependency.scope must be compile or provided"
}

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
    sourceSets {
        main {
            java {
                srcDir("src/main/java")
                srcDir("build/generated-sources/proto")
                srcDir("build/generated-sources/protobuf/java")
                srcDir("build/generated-sources/thrift")
                srcDir("build/generated-sources/genscript")
            }
        }
        test {
            java {
                srcDir("src/test/java")
                srcDir("build/generated-test-sources/protobuf/java")
            }
            resources {
                srcDir("src/test/resources")
            }
        }
    }
}

dependencies {
    // Internal project dependencies
    implementation(project(":fe-grammar"))
    implementation(project(":fe-type"))
    implementation(project(":fe-parser"))
    implementation(project(":fe-spi"))
    implementation(project(":fe-testing"))
    implementation(project(":fe-utils"))
    implementation(project(":plugin:hive-udf"))
    implementation(project(":plugin:spark-dpp"))

    // dependency sync start
    implementation("com.aliyun.datalake:metastore-client-hive3") {
        exclude(group = "com.aliyun", module = "tea")
        exclude(group = "com.aliyun", module = "tea-openapi")
        exclude(group = "com.aliyun", module = "tea-util")
        exclude(group = "com.aliyun", module = "datalake20200710")
    }
    implementation("com.aliyun.odps:odps-sdk-core") {
        exclude(group = "org.codehaus.jackson", module = "jackson-mapper-asl")
        exclude(group = "org.ini4j", module = "ini4j")
        exclude(group = "org.antlr", module = "antlr4")
        exclude(group = "org.lz4", module = "lz4-java")
    }
    implementation("com.aliyun.odps:odps-sdk-table-api") {
        exclude(group = "org.antlr", module = "antlr4")
        exclude(group = "org.lz4", module = "lz4-pure-java")
    }
    implementation("com.azure:azure-identity")
    implementation("com.azure:azure-storage-blob")
    compileOnly("com.baidu:jprotobuf-precompile-plugin") {
        exclude(group = "org.apache.maven", module = "maven-core")
        exclude(group = "org.codehaus.plexus", module = "plexus-utils")
        exclude(group = "junit", module = "junit")
    }
    implementation("com.baidu:jprotobuf-rpc-common")
    implementation("com.clickhouse:clickhouse-jdbc")
    implementation("com.fasterxml.jackson.core:jackson-annotations")
    implementation("com.fasterxml.jackson.core:jackson-core")
    implementation("com.fasterxml.jackson.core:jackson-databind")
    implementation("com.fasterxml.jackson.dataformat:jackson-dataformat-yaml")
    implementation("com.fasterxml.jackson.module:jackson-module-jaxb-annotations")
    implementation("com.fasterxml.uuid:java-uuid-generator")
    implementation("com.github.ben-manes.caffeine:caffeine")
    testImplementation("com.github.hazendaz.jmockit:jmockit")
    // Must precede paimon-bundle which embeds unrelocated com.github.luben.zstd classes
    implementation("com.github.luben:zstd-jni")
    implementation("com.github.oshi:oshi-core")
    implementation("com.github.seancfoley:ipaddress")
    // Upstream gcs-connector sets createDependencyReducedPom=false, so its POM still
    // declares unshaded compile dependencies even when consuming the shaded jar.
    implementation("com.google.cloud.bigdataoss:gcs-connector") {
        artifact {
            classifier = "shaded"
        }
        isTransitive = false
    }
    implementation("com.google.code.findbugs:jsr305")
    implementation("com.google.code.gson:gson")
    implementation("com.google.guava:guava")
    implementation("com.google.protobuf:protobuf-java")
    implementation("com.google.protobuf:protobuf-java-util")
    implementation("com.microsoft.sqlserver:mssql-jdbc")
    testImplementation("com.mockrunner:mockrunner-jdbc") {
        exclude(group = "xerces", module = "xercesImpl")
        exclude(group = "junit", module = "junit")
    }
    implementation("com.opencsv:opencsv")
    implementation("com.oracle.database.jdbc:ojdbc10")
    implementation("com.oracle.database.nls:orai18n")
    implementation("com.qcloud.cos:hadoop-cos")
    implementation("com.qcloud:chdfs_hadoop_plugin_network")
    implementation("com.squareup.okhttp3:okhttp")
    implementation("com.squareup.okio:okio")
    implementation("com.starrocks:jprotobuf-rpc-core") {
        exclude(group = "junit", module = "junit")
    }
    implementation("com.starrocks:spark-dpp")
    implementation("com.starrocks:starclient")
    implementation("com.starrocks:starmanager")
    implementation("com.starrocks:starrocks-bdb-je") {
        exclude(group = "org.checkerframework", module = "checker-qual")
    }
    implementation("com.sun.activation:javax.activation")
    testImplementation("com.unboundid:unboundid-ldapsdk")
    implementation("com.zaxxer:HikariCP:${project.ext["hikaricp.version"]}")
    implementation("commons-cli:commons-cli")
    implementation("commons-codec:commons-codec")
    implementation("commons-io:commons-io")
    implementation("commons-lang:commons-lang")
    implementation("commons-validator:commons-validator") {
        exclude(group = "commons-collections", module = "commons-collections")
    }
    implementation("de.jflex:jflex")
    implementation("io.airlift:concurrent")
    implementation("io.airlift:security")
    implementation("io.delta:delta-kernel-api")
    implementation("io.delta:delta-kernel-defaults") {
        exclude(group = "org.apache.hadoop", module = "hadoop-client-api")
        exclude(group = "org.apache.hadoop", module = "hadoop-client-runtime")
        // FE uses slf4j 1.7.x with log4j-slf4j-impl; exclude delta's slf4j 2.x binding to avoid
        // NoClassDefFoundError: org/slf4j/spi/LoggingEventBuilder at startup
        exclude(group = "org.apache.logging.log4j", module = "log4j-slf4j2-impl")
    }
    implementation("io.grpc:grpc-api")
    implementation("io.grpc:grpc-core")
    implementation("io.grpc:grpc-netty-shaded")
    implementation("io.grpc:grpc-protobuf")
    implementation("io.grpc:grpc-stub")
    implementation("io.netty:netty-all")
    implementation("io.opentelemetry:opentelemetry-api")
    implementation("io.opentelemetry:opentelemetry-exporter-jaeger")
    implementation("io.opentelemetry:opentelemetry-exporter-otlp")
    implementation("io.opentelemetry:opentelemetry-sdk")
    implementation("io.trino.hive:hive-apache") {
        exclude(group = "org.apache.parquet", module = "*")
        exclude(group = "org.apache.avro", module = "*")
    }
    implementation("io.trino:trino-parser:385")
    implementation("it.unimi.dsi:fastutil")
    implementation("javax.annotation:javax.annotation-api")
    implementation("javax.validation:validation-api")
    implementation("net.openhft:zero-allocation-hashing:0.16")
    implementation("org.apache.arrow:arrow-jdbc")
    implementation("org.apache.arrow:arrow-memory-netty")
    implementation("org.apache.arrow:arrow-vector")
    implementation("org.apache.arrow:flight-core")
    implementation("org.apache.arrow:flight-sql")
    testImplementation("org.apache.arrow:flight-sql-jdbc-driver")
    testImplementation("org.apache.commons:commons-dbcp2")
    implementation("org.apache.commons:commons-lang3")
    implementation("org.apache.commons:commons-pool2")
    implementation("org.apache.flink:flink-core")
    implementation("org.apache.fluss:fluss-client")
    implementation("org.apache.fluss:fluss-common")
    implementation("org.apache.fluss:fluss-flink-common")
    implementation("org.apache.fluss:fluss-lake-paimon")
    implementation("org.apache.groovy:groovy-groovysh")
    implementation("org.apache.hadoop:hadoop-aliyun") {
        exclude(group = "org.jdom", module = "jdom2")
        exclude(group = "org.ini4j", module = "ini4j")
    }
    implementation("org.apache.hadoop:hadoop-aws") {
        exclude(group = "software.amazon.awssdk", module = "bundle")
        exclude(group = "org.apache.hadoop", module = "hadoop-common")
    }
    implementation("org.apache.hadoop:hadoop-azure")
    implementation("org.apache.hadoop:hadoop-azure-datalake")
    implementation("org.apache.hadoop:hadoop-client") {
        exclude(group = "org.slf4j", module = "slf4j-reload4j")
        exclude(group = "ch.qos.reload4j", module = "reload4j")
        exclude(group = "org.jline", module = "jline")
    }
    implementation("org.apache.hadoop:hadoop-client-api")
    implementation("org.apache.hadoop:hadoop-client-runtime") {
        exclude(group = "dnsjava", module = "dnsjava")
        exclude(group = "org.apache.avro", module = "avro")
    }
    implementation("org.apache.hadoop:hadoop-common") {
        exclude(group = "org.apache.zookeeper", module = "zookeeper")
        exclude(group = "org.slf4j", module = "slf4j-reload4j")
        exclude(group = "ch.qos.reload4j", module = "reload4j")
        exclude(group = "javax.ws.rs", module = "jsr311-api")
    }
    implementation("org.apache.hadoop:hadoop-hdfs")
    implementation("org.apache.httpcomponents.client5:httpclient5")
    implementation("org.apache.hudi:hudi-common") {
        exclude(group = "io.netty", module = "*")
        exclude(group = "org.glassfish", module = "javax.el")
        exclude(group = "org.apache.zookeeper", module = "zookeeper")
        exclude(group = "org.lz4", module = "lz4-java")
    }
    implementation("org.apache.hudi:hudi-hadoop-mr") {
        exclude(group = "org.glassfish", module = "javax.el")
    }
    implementation("org.apache.hudi:hudi-io")
    implementation("org.apache.iceberg:iceberg-api") {
        exclude(group = "org.apache.parquet", module = "parquet-format-structures")
    }
    implementation("org.apache.iceberg:iceberg-aws")
    implementation("org.apache.iceberg:iceberg-bundled-guava")
    implementation("org.apache.iceberg:iceberg-common")
    implementation("org.apache.iceberg:iceberg-core")
    implementation("org.apache.iceberg:iceberg-hive-metastore")
    // Registers Parquet with Iceberg's InternalData: format-version 4 manifests are Parquet files.
    implementation("org.apache.iceberg:iceberg-parquet")
    implementation("org.apache.ivy:ivy")
    implementation("org.apache.logging.log4j:log4j-1.2-api")
    implementation("org.apache.logging.log4j:log4j-api")
    implementation("org.apache.logging.log4j:log4j-core")
    implementation("org.apache.logging.log4j:log4j-layout-template-json")
    implementation("org.apache.logging.log4j:log4j-slf4j-impl")
    implementation("org.apache.paimon:paimon-bundle") {
        exclude(group = "org.lz4", module = "lz4-java")
        // https://avd.aquasec.com/nvd/cve-2024-7254
        exclude(group = "com.google.protobuf", module = "protobuf-java")
        // https://avd.aquasec.com/nvd/cve-2025-27820
        exclude(group = "org.apache.httpcomponents.client5", module = "httpclient5")
    }
    implementation("org.apache.paimon:paimon-oss")
    implementation("org.apache.paimon:paimon-s3")
    implementation("org.apache.orc:orc-core")
    implementation("org.apache.parquet:parquet-avro")
    implementation("org.apache.parquet:parquet-column")
    implementation("org.apache.parquet:parquet-common")
    implementation("org.apache.parquet:parquet-hadoop")
    implementation("org.apache.ranger:ranger-audit-dest-solr") {
        exclude(group = "org.elasticsearch", module = "*")
        exclude(group = "org.elasticsearch.client", module = "*")
        // jetty-client resolves to the banned 9.4.58 (ban-vulnerable-dependencies); Solr audit
        // uses the Apache HttpClient path, not the Jetty HTTP/2 client, so this is runtime-safe.
        exclude(group = "org.eclipse.jetty", module = "*")
    }
    // ZooKeeper classes that solr-solrj needs on every Solr audit send; see fe/pom.xml.
    implementation("org.apache.zookeeper:zookeeper") {
        isTransitive = false
    }
    implementation("org.apache.ranger:ranger-plugins-common") {
        exclude(group = "org.elasticsearch", module = "*")
        exclude(group = "org.elasticsearch.client", module = "*")
        exclude(group = "com.nimbusds", module = "nimbus-jose-jwt")
        exclude(group = "com.sun.jersey", module = "jersey-bundle")
        // Ranger 2.9.0 declares jsr311-api (JAX-RS 1.1) directly; it shadows jakarta.ws.rs-api 2.1.6
        exclude(group = "javax.ws.rs", module = "jsr311-api")
    }
    compileOnly("org.apache.spark:spark-catalyst_2.12")
    implementation("org.apache.spark:spark-core_2.12") {
        exclude(group = "org.slf4j", module = "slf4j-log4j12")
        exclude(group = "org.apache.zookeeper", module = "zookeeper")
        exclude(group = "org.apache.logging.log4j", module = "log4j-slf4j2-impl")
        exclude(group = "org.apache.hadoop", module = "hadoop-client")
        exclude(group = "org.apache.hadoop", module = "hadoop-client-api")
        exclude(group = "org.apache.ivy", module = "ivy")
        exclude(group = "log4j", module = "log4j")
        exclude(group = "com.clearspring.analytics", module = "stream")
        exclude(group = "org.apache.hadoop", module = "hadoop-client-runtime")
        exclude(group = "org.apache.commons", module = "commons-compress")
        exclude(group = "com.google.protobuf", module = "protobuf-java")
        exclude(group = "org.eclipse.jetty", module = "jetty-server")
        exclude(group = "org.eclipse.jetty", module = "jetty-util")
        exclude(group = "org.eclipse.jetty", module = "jetty-io")
        exclude(group = "org.eclipse.jetty", module = "jetty-servlet")
        exclude(group = "org.eclipse.jetty", module = "jetty-client")
        exclude(group = "org.eclipse.jetty", module = "jetty-security")
        exclude(group = "org.lz4", module = "lz4-java")
    }
    implementation("org.apache.spark:spark-launcher_2.12")
    compileOnly("org.apache.spark:spark-sql_2.12")
    implementation("org.apache.thrift:libthrift") {
        exclude(group = "org.apache.tomcat.embed", module = "tomcat-embed-core")
        exclude(group = "org.apache.tomcat", module = "tomcat-annotations-api")
    }
    implementation("org.apache.velocity:velocity-engine-core")
    testImplementation("org.assertj:assertj-core")
    testImplementation("org.awaitility:awaitility:4.2.0")
    implementation("org.jboss.byteman:byteman")
    implementation("org.jboss.xnio:xnio-nio")
    implementation("org.jdom:jdom2")
    implementation("org.json:json")
    testImplementation("org.junit.jupiter:junit-jupiter")
    // for HangingTestWatchdog, a TestExecutionListener
    testImplementation("org.junit.platform:junit-platform-launcher")
    implementation("org.mariadb.jdbc:mariadb-java-client")
    // Keep in step with mockito.version and bytebuddy.version in fe/pom.xml. Mockito 5 makes the inline mock maker
    // the default, so mockito-inline is no longer needed, and its jar can be loaded as a -javaagent (see jvmArgs below).
    testImplementation("org.mockito:mockito-core:5.23.0")
    // Mockito 5's Byte Buddy reads Java 21 class files; pin both artifacts to the version mockito-core declares
    testImplementation("net.bytebuddy:byte-buddy:1.17.7")
    testImplementation("net.bytebuddy:byte-buddy-agent:1.17.7")
    testImplementation("org.openjdk.jmh:jmh-core:1.37")
    testImplementation("org.openjdk.jmh:jmh-generator-annprocess:1.37")
    implementation("org.owasp.encoder:encoder")
    implementation("org.postgresql:postgresql")
    implementation("org.quartz-scheduler:quartz:2.5.0")
    implementation("org.roaringbitmap:RoaringBitmap") {
        exclude(group = "org.apache.zookeeper", module = "zookeeper")
    }
    implementation("org.slf4j:slf4j-api")
    implementation("org.threeten:threeten-extra:1.7.2")
    // xz used to reach fe/lib only via the excluded avro-ipc; keep it for the
    // jars that still reference it (commons-compress, clickhouse-jdbc, ...)
    implementation("org.tukaani:xz")
    implementation("org.xerial.snappy:snappy-java")
    implementation("software.amazon.awssdk:glue")
    implementation("software.amazon.awssdk:dynamodb")
    implementation("software.amazon.awssdk:kms")
    implementation("software.amazon.awssdk:s3")
    implementation("software.amazon.awssdk:s3-transfer-manager")
    implementation("software.amazon.awssdk:sts")
    implementation("software.amazon.awssdk:sso")
    implementation("software.amazon.awssdk:ssooidc")
    implementation("software.amazon.awssdk:url-connection-client")
    implementation("tools.profiler:async-profiler")
    implementation("com.github.vertical-blank:sql-formatter:2.0.4")
    implementation("at.yawk.lz4:lz4-java")
    // dependency sync end

    // Keep this outside the sync block so the optional runtime dependency is preserved.
    val kuduClient = "org.apache.kudu:kudu-client:${project.ext["kudu.version"]}"
    compileOnly(kuduClient) {
        exclude(group = "io.netty", module = "netty-handler")
    }
    testImplementation(kuduClient) {
        exclude(group = "io.netty", module = "netty-handler")
    }
    if (kuduDependencyScope == "compile") {
        runtimeOnly(kuduClient) {
            exclude(group = "io.netty", module = "netty-handler")
        }
    }

    // extra dependencies pom.xml does not have
    implementation("com.starrocks:jprotobuf-starrocks:${project.ext["jprotobuf-starrocks.version"]}")
    implementation("org.apache.groovy:groovy:4.0.9")
    testImplementation("org.apache.spark:spark-sql_2.12")
    implementation("net.openhft:zero-allocation-hashing:0.16")
}

// Custom task for Protocol Buffer generation
tasks.register<Task>("generateProtoSources") {
    description = "Generates Java source files from Protocol Buffer definitions"
    group = "build"

    // Create a special configuration for the protobuf compiler rather than using runtime classpath
    val protoGenClasspath = configurations.create("protoGenClasspath")
    dependencies {
        protoGenClasspath("com.starrocks:jprotobuf-starrocks:${project.ext["jprotobuf-starrocks.version"]}:jar-with-dependencies")
    }

    val protoDir = file("../../gensrc/proto")
    val outputDir = layout.buildDirectory.get().dir("generated-sources/proto").asFile

    // List of proto files to process
    val protoFiles = listOf(
        "lake_types.proto",
        "internal_service.proto",
        "types.proto",
        "tablet_schema.proto",
        "lake_service.proto",
        "encryption.proto"
    )

    // Declare inputs (proto files). The generator follows imports (e.g. internal_service.proto ->
    // status.proto, data.proto), so track every proto in the directory rather than only the root
    // files above; otherwise editing an imported proto leaves the generated Java stale while
    // Gradle reports this task up to date.
    inputs.files(fileTree(protoDir) { include("*.proto") })

    // Declare output directory
    outputs.dir(outputDir)

    doFirst {
        mkdir(outputDir)

        // Process each proto file individually
        protoFiles.forEach { protoFile ->
            logger.info("Processing proto file: $protoFile")
            project.javaexec {
                classpath = protoGenClasspath
                mainClass.set("com.baidu.bjf.remoting.protobuf.command.Main")
                args = listOf(
                    "--java_out=$outputDir",
                    "$protoDir/$protoFile"
                )
            }
        }
    }
}

// Custom task for Thrift generation
tasks.register<Task>("generateThriftSources") {
    description = "Generates Java source files from Thrift definitions"
    group = "build"

    val protoDir = file("../../gensrc/thrift")
    val outputDir = layout.buildDirectory.get().dir("generated-sources/thrift").asFile

    // List of proto files to process
    val protoFiles = fileTree(protoDir) {
        include("*.thrift")
        exclude("parquet.thrift")
    }.files

    // Mirror the binary-discovery logic from gensrc/thrift/Makefile:
    // prefer $STARROCKS_THIRDPARTY/installed/bin/thrift, fall back to "thrift" on PATH.
    // Resolved at configuration time so Gradle can track it as a task input.
    val thriftBin: String = run {
        val tp = System.getenv("STARROCKS_THIRDPARTY")
        if (tp != null) {
            val candidate = file("$tp/installed/bin/thrift")
            if (candidate.exists()) return@run candidate.absolutePath
        }
        "thrift"
    }

    // Declare inputs: proto files and the thrift compiler binary.
    // Including the binary ensures the task is re-run when the toolchain is upgraded.
    inputs.files(protoFiles)
    inputs.property("thriftBin", thriftBin)

    // Declare output directory
    outputs.dir(outputDir)

    doFirst {
        mkdir(outputDir)

        // Process each thrift file with the native compiler, matching Maven's maven-thrift-plugin args.
        protoFiles.forEach { thriftFile ->
            project.exec {
                commandLine(
                    thriftBin,
                    "--gen", "java",
                    "-out", outputDir.absolutePath,
                    "-I", protoDir.absolutePath,
                    thriftFile.absolutePath
                )
            }
        }
    }
}

// protoc -> Java for the FE-owned .proto files, the counterpart of the protobuf-maven-plugin execution in
// pom.xml: src/main/proto/<domain>/ goes to build/generated-sources/protobuf/java and src/test/proto/<domain>/
// to build/generated-test-sources/protobuf/java, with imports resolved against those roots. protoc is the
// Maven artifact pinned to the protobuf-java runtime version, so the generated code is never newer than the
// runtime.
val protocArtifact = configurations.create("protocArtifact")
dependencies {
    protocArtifact("com.google.protobuf:protoc:${project.ext["protobuf-java.version"]}:${protocClassifier()}@exe")
}

// The artifact classifier of the protoc binary for this machine, as os-maven-plugin derives
// ${os.detected.classifier} for the Maven build.
fun protocClassifier(): String {
    val osName = System.getProperty("os.name").lowercase()
    val os = when {
        osName.startsWith("linux") -> "linux"
        osName.startsWith("mac") -> "osx"
        osName.startsWith("windows") -> "windows"
        else -> throw GradleException("no protoc binary is published for OS '$osName'")
    }
    val archName = System.getProperty("os.arch").lowercase()
    val arch = when (archName) {
        "amd64", "x86_64" -> "x86_64"
        "aarch64", "arm64" -> "aarch_64"
        "ppc64le" -> "ppcle_64"
        "s390x" -> "s390_64"
        else -> throw GradleException("no protoc binary is published for CPU architecture '$archName'")
    }
    return "$os-$arch"
}

fun registerProtocTask(name: String, protoRoot: File, includeRoots: List<File>, outputDir: File) =
    tasks.register<Task>(name) {
        description = "Generates Java source files from the .proto files under ${protoRoot.name}"
        group = "build"

        val protoFiles = fileTree(protoRoot) { include("**/*.proto") }
        inputs.files(protoFiles)
        inputs.files(protocArtifact)
        outputs.dir(outputDir)

        doFirst {
            // Regenerate from scratch so that a deleted .proto leaves no stale Java behind.
            delete(outputDir)
            mkdir(outputDir)
            if (protoFiles.isEmpty) {
                return@doFirst
            }
            val protoc = protocArtifact.singleFile
            protoc.setExecutable(true)
            val args = mutableListOf(protoc.absolutePath, "--java_out=${outputDir.absolutePath}")
            includeRoots.forEach { args += listOf("-I", it.absolutePath) }
            protoFiles.files.sorted().forEach { args += it.absolutePath }
            project.exec {
                commandLine(args)
            }
        }
    }

registerProtocTask(
    "generateProtobufSources", file("src/main/proto"), listOf(file("src/main/proto")),
    layout.buildDirectory.get().dir("generated-sources/protobuf/java").asFile
)
registerProtocTask(
    "generateTestProtobufSources", file("src/test/proto"), listOf(file("src/test/proto"), file("src/main/proto")),
    layout.buildDirectory.get().dir("generated-test-sources/protobuf/java").asFile
)

tasks.register<Task>("generateByScripts") {
    description = "Generates java code by scripts"
    group = "build"

    val outputDir = layout.buildDirectory.get().dir("generated-sources/genscript").asFile
    val zoneIndexDir = "${project.rootProject.projectDir}/../gensrc/script"

    // Declared so that a changed zone table regenerates ZoneIndexData even when the output dir exists.
    inputs.files("$zoneIndexDir/zone_index.txt", "$zoneIndexDir/gen_zone_index.py")
    outputs.dir(outputDir)

    doFirst {
        mkdir(outputDir)

        // First Python script - build version generation
        project.exec {
            commandLine(
                "python3",
                "${project.rootProject.projectDir}/../build-support/gen_build_version.py",
                "--java", outputDir.toString()
            )
        }

        // Second Python script - function generation
        project.exec {
            commandLine(
                "python3",
                "${project.rootProject.projectDir}/../gensrc/script/gen_functions.py",
                "--cpp", outputDir.toString(),
                "--java", outputDir.toString()
            )
        }

        // Third Python script - time zone key tables
        project.exec {
            commandLine(
                "python3",
                "$zoneIndexDir/gen_zone_index.py",
                "--java", outputDir.toString()
            )
        }
    }
}

tasks.named<PrecompileTask>("jprotobuf_precompile") {
    filterClassPackage = "com.starrocks.proto;com.starrocks.rpc;com.starrocks.server"
    generateProtoFile = "true"
}

tasks.named<ProcessResources>("processTestResources") {
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}

// Configure test task
tasks.test {
    useJUnitPlatform()
    // Isolated-classloader tests need the application classpath, not the Gradle worker JAR.
    systemProperty("starrocks.test.class.path", classpath.asPath)
    maxParallelForks = (project.findProperty("fe_ut_parallel") as String? ?: "16").toInt()

    // Don't reuse JVM processes for tests
    forkEvery = 1

    maxHeapSize = "4096m"

    testLogging {
        // Events to log, like you have
        events = setOf(
            TestLogEvent.PASSED,
            TestLogEvent.SKIPPED,
            TestLogEvent.FAILED
        )

        // Show the standard output and error streams of the test JVM(s)
        showStandardStreams = false

        // Configure how exceptions are displayed
        exceptionFormat = TestExceptionFormat.SHORT // Or FULL
        showStackTraces = false
        showCauses = false // Show underlying causes for exceptions
    }

    // HangingTestWatchdog prints the thread stacks of a hung test JVM to stderr, and ExitTraceHook prints them when
    // a test JVM is killed by System.exit. The test output streams are not shown above, and the report is written
    // only when a test class finishes, which a hung or killed one never does, so forward their lines (each starts
    // with one of these prefixes) to the build log as they come.
    addTestOutputListener(object : TestOutputListener {
        override fun onOutput(testDescriptor: TestDescriptor, outputEvent: TestOutputEvent) {
            val message = outputEvent.message
            if (outputEvent.destination == TestOutputEvent.Destination.StdErr &&
                    (message.contains("[HangingTestWatchdog]") || message.contains("[ExitTraceHook]"))) {
                logger.lifecycle(message.trimEnd())
            }
        }
    })

    systemProperty("starrocks.home", project.ext["starrocks.home"] as String)

    // Unlike Maven surefire, Gradle does not pass the build's system properties to the test JVM, so forward the
    // HangingTestWatchdog threshold, e.g. -Dstarrocks.ut.hang.dump.seconds=0 to disable it (-P works as well).
    providers.systemProperty("starrocks.ut.hang.dump.seconds")
        .orElse(providers.gradleProperty("starrocks.ut.hang.dump.seconds"))
        .orNull
        ?.let { systemProperty("starrocks.ut.hang.dump.seconds", it) }
    // the same for the directory ExitTraceHook writes its dump to, e.g. -Dstarrocks.ut.exit.dump.dir=/tmp/dumps
    providers.systemProperty("starrocks.ut.exit.dump.dir")
        .orElse(providers.gradleProperty("starrocks.ut.exit.dump.dir"))
        .orNull
        ?.let { systemProperty("starrocks.ut.exit.dump.dir", it) }

    // Add the JMockit and Mockito Java agents to JVM arguments, as the Maven surefire argLine does
    val jmockitPath = configurations.testCompileClasspath.get().find { it.name.contains("jmockit") }?.absolutePath
    val mockitoPath = configurations.testCompileClasspath.get().find { it.name.startsWith("mockito-core") }?.absolutePath
    jvmArgs(
        "-Djdk.attach.allowAttachSelf",
        "-Duser.timezone=Asia/Shanghai",
        "-javaagent:${jmockitPath}",
        "-javaagent:${mockitoPath}",
        // JIT tuning to match Maven surefire config
        "-XX:TieredStopAtLevel=1",
        "-XX:CICompilerCount=1",
        "-XX:-BackgroundCompilation",
        "-XX:+UseSerialGC",
        // TieredStopAtLevel=1 lowers the default code cache to 48m, which a planner-heavy test class can fill.
        "-XX:ReservedCodeCacheSize=128m",
        // Java 21 module access for JMockit/Mockito ByteBuddy
        // (Maven surefire 3.2.5 auto-injects these on Java 17+)
        "--add-opens", "java.base/java.lang=ALL-UNNAMED",
        "--add-opens", "java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens", "java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens", "java.base/java.io=ALL-UNNAMED",
        "--add-opens", "java.base/java.math=ALL-UNNAMED",
        "--add-opens", "java.base/java.net=ALL-UNNAMED",
        "--add-opens", "java.base/java.nio=ALL-UNNAMED",
        "--add-opens", "java.base/java.text=ALL-UNNAMED",
        "--add-opens", "java.base/java.time=ALL-UNNAMED",
        "--add-opens", "java.base/java.util=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.stream=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.regex=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.concurrent.atomic=ALL-UNNAMED",
        "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens", "java.base/sun.security.ssl=ALL-UNNAMED",
        "--add-opens", "java.base/sun.security.x509=ALL-UNNAMED",
        "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
        "--add-opens", "java.management/sun.management=ALL-UNNAMED",
    )

    // Use independent class loading (equivalent to useSystemClassLoader=false)
    systemProperty("java.security.manager", "allow")

    exclude {
        it.name.contains("QueryDumpRegressionTest") || it.name.contains("QueryDumpCaseRewriter")
    }
}

// Checkstyle configuration to match Maven behavior
checkstyle {
    toolVersion = project.ext["puppycrawl.version"].toString()
    configFile = rootProject.file("checkstyle.xml")
}

// Configure Checkstyle tasks to match Maven behavior
tasks.withType<Checkstyle>().configureEach {
    // Don't check generated source files
    setSource(source.filter {
        !it.path.contains("/generated-sources/") &&
                !it.path.contains("/generated-test-sources/") &&
                !it.path.contains("/sql/parser/gen/")
    })

    ignoreFailures = false  // Match Maven behavior: failsOnError=true
    // Avoid circular dependency: Checkstyle should not depend on compiled classes
    classpath = files()

    // Increase memory for checkstyle to avoid OutOfMemoryError
    maxHeapSize = "4096m"
}

// Aggregate task that checks both main and test sources (matches Maven behavior)
tasks.register("checkstyle") {
    dependsOn("checkstyleMain", "checkstyleTest")
    description = "Run Checkstyle analysis for both main and test classes"
    group = "verification"
}

// Bind checkstyle to run before compilation
tasks.compileJava {
    dependsOn("checkstyleMain")
    dependsOn("generateThriftSources", "generateProtoSources", "generateProtobufSources", "generateByScripts")
    // Add explicit dependency on hive-udf shadowJar task
    dependsOn(":plugin:hive-udf:shadowJar")
}

tasks.named<JavaCompile>("compileTestJava") {
    dependsOn("checkstyleTest")
    dependsOn("generateTestProtobufSources")
}

// Configure JAR task
tasks.jar {
    //dependsOn("jprotobuf_precompile")
    manifest {
        attributes(
            "Main-Class" to "com.starrocks.StarRocksFE",
            "Implementation-Version" to project.version
        )
    }
}
