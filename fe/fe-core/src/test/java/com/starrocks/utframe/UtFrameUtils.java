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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/utframe/UtFrameUtils.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.utframe;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.stream.JsonReader;
import com.staros.starlet.StarletAgentFactory;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DiskInfo;
import com.starrocks.catalog.ExternalCatalog;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvRefreshArbiter;
import com.starrocks.catalog.MvUpdateInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.catalog.mv.MVTimelinessArbiter;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.TimeoutException;
import com.starrocks.common.io.DataOutputBuffer;
import com.starrocks.common.io.Writable;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LogUtil;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.delta.ReplayDeltaLakeMetadata;
import com.starrocks.connector.hive.ReplayHiveCatalogMetadata;
import com.starrocks.connector.hive.ReplayMetadataMgr;
import com.starrocks.connector.iceberg.ReplayIcebergCatalogMetadata;
import com.starrocks.extension.ExtensionManager;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.journal.JournalEntity;
import com.starrocks.journal.JournalInconsistentException;
import com.starrocks.journal.JournalTask;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.EditLogDeserializer;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.planner.PlanFragment;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectProcessor;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.Explain;
import com.starrocks.sql.InsertPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.ResolvedAIFunctionDetector;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.SetStmtAnalyzer;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.HintNode;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UserVariable;
import com.starrocks.sql.ast.expression.SetVarHint;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.UserVariableHint;
import com.starrocks.sql.optimizer.LogicalPlanPrinter;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Optimizer;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.OptimizerOptions;
import com.starrocks.sql.optimizer.QueryMaterializationContext;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.PhysicalPropertySet;
import com.starrocks.sql.optimizer.dump.HiveMetaStoreTableDumpInfo;
import com.starrocks.sql.optimizer.dump.MockDumpInfo;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MvUtils;
import com.starrocks.sql.optimizer.statistics.CacheDictManager;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.sql.optimizer.statistics.ColumnMinMaxMgr;
import com.starrocks.sql.optimizer.statistics.ColumnStatistic;
import com.starrocks.sql.optimizer.statistics.Histogram;
import com.starrocks.sql.optimizer.statistics.IMinMaxStatsMgr;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.sql.optimizer.transformer.RelationTransformer;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanFragmentBuilder;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.statistic.HistogramStatsMeta;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.system.Backend;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.DefaultWarehouse;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.RandomAccessFile;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.starrocks.server.WarehouseManager.DEFAULT_WAREHOUSE_ID;
import static com.starrocks.sql.plan.PlanTestBase.setPartitionStatistics;
import static com.starrocks.utframe.StarRocksTestBase.isOutputTraceLog;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class UtFrameUtils {
    private static final Map<String, MockedMetadataMgr> REPLAY_DELTA_CATALOGS = new HashMap<>();
    private static final AtomicInteger INDEX = new AtomicInteger(0);
    private static final AtomicBoolean CREATED_MIN_CLUSTER = new AtomicBoolean(false);
    private static final Map<Integer, PortReservation> RESERVED_PORTS = new ConcurrentHashMap<>();
    // findValidPort() prefers ports in [MIN_UT_PORT, EPHEMERAL_PORT_LOW), below the kernel's ephemeral port range.
    static final int MIN_UT_PORT = 10000;
    static final String EPHEMERAL_PORT_RANGE_FILE = "/proc/sys/net/ipv4/ip_local_port_range";
    // 32768 is the Linux default, and is below the 49152-65535 range that macOS uses.
    private static final int DEFAULT_EPHEMERAL_PORT_LOW = 32768;
    private static final int EPHEMERAL_PORT_LOW = readEphemeralPortLow();
    // Serializes findValidPort() in this JVM. Two callers could otherwise pick the same port, both pass the
    // RESERVED_PORTS check, and the second tryLock() on its file would throw OverlappingFileLockException.
    // A dedicated lock rather than the class monitor, which createMinStarRocksCluster() holds while the FE starts.
    private static final Object PORT_LOCK = new Object();
    // Replay mocks min(this, be_number) backends. The existing dump tests' expectations were produced with 3; a
    // corpus whose plans must match the source cluster (e.g. IcebergTPCDS1TReplayTest) raises it to the real count.
    public static int replayMaxBackendNum = 3;

    public static final String CREATE_STATISTICS_TABLE_STMT = "CREATE TABLE `table_statistic_v1` (\n" +
            "  `table_id` bigint(20) NOT NULL COMMENT \"\",\n" +
            "  `column_name` varchar(65530) NOT NULL COMMENT \"\",\n" +
            "  `db_id` bigint(20) NOT NULL COMMENT \"\",\n" +
            "  `table_name` varchar(65530) NOT NULL COMMENT \"\",\n" +
            "  `db_name` varchar(65530) NOT NULL COMMENT \"\",\n" +
            "  `row_count` bigint(20) NOT NULL COMMENT \"\",\n" +
            "  `data_size` bigint(20) NOT NULL COMMENT \"\",\n" +
            "  `distinct_count` bigint(20) NOT NULL COMMENT \"\",\n" +
            "  `null_count` bigint(20) NOT NULL COMMENT \"\",\n" +
            "  `max` varchar(65530) NOT NULL COMMENT \"\",\n" +
            "  `min` varchar(65530) NOT NULL COMMENT \"\",\n" +
            "  `update_time` datetime NOT NULL COMMENT \"\"\n" +
            ") ENGINE=OLAP\n" +
            "UNIQUE KEY(`table_id`, `column_name`, `db_id`)\n" +
            "COMMENT \"OLAP\"\n" +
            "DISTRIBUTED BY HASH(`table_id`, `column_name`, `db_id`) BUCKETS 10\n" +
            "PROPERTIES (\n" +
            "\"replication_num\" = \"1\",\n" +
            "\"in_memory\" = \"false\"\n" +
            ");";

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (PortReservation reservation : RESERVED_PORTS.values()) {
                reservation.close();
            }
        }));
    }

    private static class PortReservation {
        private final RandomAccessFile accessFile;
        private final FileLock lock;

        private PortReservation(RandomAccessFile accessFile, FileLock lock) {
            this.accessFile = accessFile;
            this.lock = lock;
        }

        private void close() {
            try {
                lock.release();
            } catch (Exception ignored) {
                // ignore
            }
            try {
                accessFile.close();
            } catch (Exception ignored) {
                // ignore
            }
        }
    }

    // Help to create a mocked ConnectContext.
    public static ConnectContext createDefaultCtx() {
        ConnectContext ctx = new ConnectContext(null);
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        ctx.setThreadLocalInfo();
        ctx.setDumpInfo(new MockDumpInfo());
        ctx.setSessionId(UUIDUtil.genUUID());
        return ctx;
    }

    // Parse an origin stmt . Return a StatementBase instance.
    public static StatementBase parseStmtWithNewParser(String originStmt, ConnectContext ctx)
            throws Exception {
        StatementBase statementBase;
        try {
            statementBase =
                    com.starrocks.sql.parser.SqlParser.parse(originStmt, ctx.getSessionVariable().getSqlMode()).get(0);
            com.starrocks.sql.analyzer.Analyzer.analyze(statementBase, ctx);
        } catch (ParsingException | SemanticException e) {
            System.err.println("parse failed: " + e.getMessage());
            if (e.getMessage() == null) {
                throw e;
            } else {
                throw new AnalysisException(e.getMessage(), e);
            }
        }

        return statementBase;
    }

    public static StatementBase parseStmtWithNewParserNotIncludeAnalyzer(String originStmt, ConnectContext ctx)
            throws Exception {
        StatementBase statementBase;
        try {
            statementBase =
                    com.starrocks.sql.parser.SqlParser.parse(originStmt, ctx.getSessionVariable().getSqlMode()).get(0);
        } catch (ParsingException e) {
            if (e.getMessage() == null) {
                throw e;
            } else {
                throw new AnalysisException(e.getMessage(), e);
            }
        }

        return statementBase;
    }

    private static void startFEServer(String runningDir, boolean startBDB, RunMode runMode) throws Exception {
        // get STARROCKS_HOME
        String starRocksHome = System.getenv("STARROCKS_HOME");
        if (Strings.isNullOrEmpty(starRocksHome)) {
            starRocksHome = Files.createTempDirectory("STARROCKS_HOME").toAbsolutePath().toString();
        }

        Config.plugin_dir = starRocksHome + "/plugins";
        Config.max_create_table_timeout_second = 180;
        // start fe in "STARROCKS_HOME/fe/mocked/"
        MockedFrontend frontend = MockedFrontend.getInstance();
        Map<String, String> feConfMap = Maps.newHashMap();
        // set additional fe config
        if (startBDB) {
            feConfMap.put("edit_log_port", String.valueOf(findValidPort()));
        }

        feConfMap.put("run_mode", runMode.getName());
        if (runMode == RunMode.SHARED_DATA) {
            feConfMap.put("cloud_native_meta_port", "0"); // auto detect available port
            feConfMap.put("enable_load_volume_from_conf", "true");
            feConfMap.put("cloud_native_storage_type", "S3");
            feConfMap.put("aws_s3_path", "dummy_unittest_bucket/dummy_sub_path");
            feConfMap.put("aws_s3_region", "dummy_region");
            feConfMap.put("aws_s3_endpoint", "http://localhost:55555");
            feConfMap.put("aws_s3_access_key", "dummy_access_key");
            feConfMap.put("aws_s3_secret_key", "dummy_secret_key");
            // turn on mock starletAgent inside StarOS
            StarletAgentFactory.AGENT_TYPE = StarletAgentFactory.AgentType.MOCK_STARLET_AGENT;
        }
        feConfMap.put("tablet_create_timeout_second", "10");

        Path classes = Paths.get("target/classes");
        ExtensionManager.getInstance().loadExtensionsFromClassPath(classes.toString());

        frontend.init(starRocksHome + "/" + runningDir, feConfMap);
        frontend.start(startBDB, runMode, new String[0]);
    }

    public static void mockInitWarehouseEnv() {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return new MockedWarehouseManager();
            }
        };
    }

    public static synchronized void createMinStarRocksCluster(boolean startBDB, RunMode runMode) {
        createMinStarRocksCluster(startBDB, runMode, "fe/mocked/test/" + UUID.randomUUID().toString() + "/");
    }

    public static synchronized void createMinStarRocksCluster(boolean startBDB, RunMode runMode, String runningDir) {
        ExitTraceHook.install();
        // to avoid call createMinStarRocksCluster multiple times
        if (CREATED_MIN_CLUSTER.get()) {
            return;
        }

        // set some parameters to speedup test
        FeConstants.runningUnitTest = true;
        Config.tablet_sched_checker_interval_seconds = 1;
        Config.tablet_sched_repair_delay_factor_second = 1;
        Config.enable_new_publish_mechanism = true;
        Config.alter_scheduler_interval_millisecond = 100;
        Config.enable_virtual_columns = false;

        try {
            ThriftConnectionPool.beHeartbeatPool = new MockGenericPool.HeatBeatPool("heartbeat");
            ThriftConnectionPool.backendPool = new MockGenericPool.BackendThriftPool("backend");

            startFEServer(runningDir, startBDB, runMode);

            addMockBackend(10001);

            // sleep to wait first heartbeat
            int retry = 0;
            while (GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(10001).getBePort() == -1 &&
                    retry++ < 600) {
                Thread.sleep(100);
            }
            FeConstants.enableUnitStatistics = true;
            CREATED_MIN_CLUSTER.set(true);
        } catch (MockedFrontend.FeStartException e) {
            // Without a running FE the caller would only fail later with an unrelated error, such as an NPE on a
            // missing edit log, so fail it now with the cause.
            throw new IllegalStateException("failed to start the mocked fe", e);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static void createMinStarRocksCluster() {
        if (RunMode.isSharedDataMode()) {
            createMinStarRocksCluster(RunMode.SHARED_DATA);
        } else {
            createMinStarRocksCluster(RunMode.SHARED_NOTHING);
        }
    }

    // create a min starrocks cluster with the given runMode
    public static void createMinStarRocksCluster(RunMode runMode) {
        createMinStarRocksCluster(false, runMode);
    }

    public static Backend addMockBackend(int backendId, String host, int beThriftPort) throws Exception {
        // start be
        MockedBackend backend = new MockedBackend(backendId, host, beThriftPort);
        // add be
        return addMockBackend(backend, backendId);
    }

    public static Backend addMockBackend(int backendId) throws Exception {
        // start be
        MockedBackend backend = new MockedBackend(backendId, "127.0.0.1");
        // add be
        return addMockBackend(backend, backendId);
    }

    public static ComputeNode addMockComputeNode(int backendId) throws Exception {
        // start be
        MockedBackend backend = new MockedBackend(backendId, "127.0.108.1");
        // add be
        return addMockComputeNode(backend, backendId);
    }

    private static Backend addMockBackend(MockedBackend backend, int backendId) {
        Backend be = new Backend(backendId, backend.getHost(), backend.getHeartBeatPort());
        Map<String, DiskInfo> disks = Maps.newHashMap();
        DiskInfo diskInfo1 = new DiskInfo(backendId + "/path1");
        diskInfo1.setTotalCapacityB(1000000);
        diskInfo1.setAvailableCapacityB(500000);
        diskInfo1.setDataUsedCapacityB(480000);
        disks.put(diskInfo1.getRootPath(), diskInfo1);
        be.setDisks(ImmutableMap.copyOf(disks));
        be.setAlive(true);
        be.setBePort(backend.getBeThriftPort());
        be.setBrpcPort(backend.getBrpcPort());
        be.setHttpPort(backend.getHttpPort());
        be.setStarletPort(backend.getStarletPort());
        be.setSupportLakeIndexFastPath(MockedBackend.reportLakeIndexFastPath);
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().addBackend(be);
        if (RunMode.isSharedDataMode()) {
            int starletPort = backend.getStarletPort();
            String workerAddress = backend.getHost() + ":" + starletPort;
            GlobalStateMgr.getCurrentState().getStarOSAgent().addWorker(be.getId(), workerAddress,
                    StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        }
        return be;
    }

    private static ComputeNode addMockComputeNode(MockedBackend backend, int backendId) {
        ComputeNode cn = new ComputeNode(backendId, backend.getHost(), backend.getHeartBeatPort());
        cn.setAlive(true);
        cn.setBePort(backend.getBeThriftPort());
        cn.setBrpcPort(backend.getBrpcPort());
        cn.setHttpPort(backend.getHttpPort());
        cn.setStarletPort(backend.getStarletPort());
        cn.setIsStoragePath(false);
        cn.setSupportLakeIndexFastPath(MockedBackend.reportLakeIndexFastPath);
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().addComputeNode(cn);
        if (RunMode.isSharedDataMode()) {
            int starletPort = backend.getStarletPort();
            String workerAddress = backend.getHost() + ":" + starletPort;
            GlobalStateMgr.getCurrentState().getStarOSAgent().addWorker(cn.getId(), workerAddress,
                    StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        }
        return cn;
    }

    public static void addBroker(String brokerName) throws Exception {
        Collection<Pair<String, Integer>> addresses = new ArrayList<>();
        Pair<String, Integer> pair = new Pair<>("127.0.0.1", 8080);
        addresses.add(pair);
        GlobalStateMgr.getCurrentState().getBrokerMgr().addBrokers(brokerName, addresses);
    }

    public static void dropMockBackend(int backendId) throws DdlException {
        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().dropBackend(backendId);
    }

    /**
     * Returns a free port reserved for this JVM. Ports from the kernel's ephemeral range are also handed out to
     * sockets bound to port 0 and to outgoing connections, so such a port can be taken between findValidPort()
     * releasing it and the caller binding it, e.g. BDB then fails with "Address already in use". So pick ports
     * below the ephemeral range first, and fall back to the ephemeral range only if none is free there.
     */
    public static int findValidPort() {
        synchronized (PORT_LOCK) {
            return findValidPortLocked();
        }
    }

    private static int findValidPortLocked() {
        File portDir = getUtPortDir();
        if (!portDir.exists() && !portDir.mkdirs()) {
            throw new IllegalStateException("Failed to create ut port dir: " + portDir.getAbsolutePath());
        }
        for (int i = 0; i < 200 && MIN_UT_PORT < EPHEMERAL_PORT_LOW; i++) {
            int port = ThreadLocalRandom.current().nextInt(MIN_UT_PORT, EPHEMERAL_PORT_LOW);
            // reserve first so that another JVM checking the same port at the same time skips it
            if (reservePort(port, portDir)) {
                if (isPortFree(port)) {
                    return logFoundPort(port, portDir);
                }
                releasePort(port);
            }
        }
        System.out.println("no free port in [" + MIN_UT_PORT + ", " + EPHEMERAL_PORT_LOW + "), fall back to an ephemeral port");
        for (int i = 0; i < 50; i++) {
            int port;
            try (ServerSocket socket = new ServerSocket(0)) {
                port = socket.getLocalPort();
            } catch (IOException e) {
                e.printStackTrace();
                throw new IllegalStateException("Could not find a free TCP/IP port " + e.getMessage());
            }
            if (reservePort(port, portDir)) {
                return logFoundPort(port, portDir);
            }
        }

        throw new RuntimeException("can not find valid port");
    }

    private static int logFoundPort(int port, File portDir) {
        System.out.println("find valid port " + port + " at " + new Date()
                + ", lock dir: " + portDir.getAbsolutePath());
        return port;
    }

    // Reserves the port across the JVMs that share portDir. Returns false if it is already reserved.
    private static boolean reservePort(int port, File portDir) {
        if (RESERVED_PORTS.containsKey(port)) {
            return false;
        }
        try {
            RandomAccessFile accessFile = new RandomAccessFile(new File(portDir, String.valueOf(port)), "rw");
            FileLock lock;
            try {
                lock = accessFile.getChannel().tryLock();
            } catch (Exception e) {
                accessFile.close();
                throw e;
            }
            if (lock == null) {
                accessFile.close();
                return false;
            }

            PortReservation reservation = new PortReservation(accessFile, lock);
            if (RESERVED_PORTS.putIfAbsent(port, reservation) != null) {
                reservation.close();
                return false;
            }
            return true;
        } catch (Exception e) {
            e.printStackTrace();
            throw new IllegalStateException("Could not reserve TCP/IP port " + port + ": " + e.getMessage());
        }
    }

    private static void releasePort(int port) {
        PortReservation reservation = RESERVED_PORTS.remove(port);
        if (reservation != null) {
            reservation.close();
        }
    }

    private static boolean isPortFree(int port) {
        try (ServerSocket socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress(port));
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    static int getEphemeralPortLow() {
        return EPHEMERAL_PORT_LOW;
    }

    private static int readEphemeralPortLow() {
        Path path = Paths.get(EPHEMERAL_PORT_RANGE_FILE);
        if (!Files.exists(path)) {
            // not Linux
            return DEFAULT_EPHEMERAL_PORT_LOW;
        }
        String range;
        try {
            range = readEphemeralPortRange(path);
        } catch (IOException e) {
            range = e.toString();
        }
        int low = parseEphemeralPortLow(range);
        if (low < 0) {
            System.out.println("unexpected ephemeral port range [" + range + "] in " + EPHEMERAL_PORT_RANGE_FILE
                    + ", assume it starts at " + DEFAULT_EPHEMERAL_PORT_LOW);
            return DEFAULT_EPHEMERAL_PORT_LOW;
        }
        return low;
    }

    // Returns the first line of the file, e.g. "32768\t60999". Files.readAllBytes() does not work here: procfs
    // reports a size of 0, so it reads a single byte and then sees EOF, which returned "3" and made every
    // findValidPort() fall back to the ephemeral range.
    static String readEphemeralPortRange(Path path) throws IOException {
        try (BufferedReader reader = Files.newBufferedReader(path)) {
            return reader.readLine();
        }
    }

    // Parses "<low> <high>" and returns low, or -1 if the range is malformed.
    static int parseEphemeralPortLow(String range) {
        if (range == null) {
            return -1;
        }
        String[] parts = range.trim().split("\\s+");
        if (parts.length != 2) {
            return -1;
        }
        try {
            int low = Integer.parseInt(parts[0]);
            int high = Integer.parseInt(parts[1]);
            return low > 0 && low <= high && high <= 65535 ? low : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static File getUtPortDir() {
        String customDir = System.getenv("STARROCKS_UT_PORT_DIR");
        if (!Strings.isNullOrEmpty(customDir)) {
            return new File(customDir);
        }
        String starRocksHome = System.getenv("STARROCKS_HOME");
        if (!Strings.isNullOrEmpty(starRocksHome)) {
            return new File(starRocksHome + "/fe/ut_ports");
        }
        File tmpDir = new File(System.getProperty("java.io.tmpdir"), "starrocks_ut_ports");
        if (tmpDir.exists() || tmpDir.mkdirs()) {
            return tmpDir;
        }
        return tmpDir;
    }

    /**
     * Validate whether all the fragments belong to the fragment tree.
     *
     * @param plan The plan need to validate.
     */
    public static void validatePlanConnectedness(ExecPlan plan) {
        PlanFragment root = plan.getTopFragment();

        Queue<PlanFragment> queue = Lists.newLinkedList();
        Set<PlanFragment> visitedFragments = Sets.newHashSet();
        visitedFragments.add(root);
        queue.add(root);
        while (!queue.isEmpty()) {
            PlanFragment fragment = queue.poll();
            for (PlanFragment child : fragment.getChildren()) {
                if (!visitedFragments.contains(child)) {
                    visitedFragments.add(child);
                    queue.add(child);
                }
            }
        }

        Assertions.assertEquals(plan.getFragments().size(), visitedFragments.size(),
                "Some fragments do not belong to the fragment tree");
    }

    private interface GetPlanHook<R> {
        R apply(ConnectContext context, StatementBase statementBase, ExecPlan execPlan) throws Exception;
    }

    private static <R> R buildPlan(ConnectContext connectContext, String originStmt,
                                   GetPlanHook<R> returnedSupplier) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        // connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        connectContext.setThreadLocalInfo();
        if (connectContext.getSessionVariable().getEnableQueryDump()) {
            connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
            connectContext.getDumpInfo().setOriginStmt(originStmt);
        }
        originStmt = LogUtil.removeLineSeparator(originStmt);

        List<StatementBase> statements;
        try (Timer ignored = Tracers.watchScope("Parser")) {
            statements = SqlParser.parse(originStmt, connectContext.getSessionVariable());
        }
        if (connectContext.getDumpInfo() != null) {
            connectContext.getDumpInfo().setOriginStmt(originStmt);
        }
        SessionVariable oldSessionVariable = connectContext.getSessionVariable();
        StatementBase statementBase = statements.get(0);

        try {
            if (statementBase.isExistQueryScopeHint()) {
                processQueryScopeHint(statementBase, connectContext);
            }

            ExecPlan execPlan;
            try (Timer ignored = Tracers.watchScope("Planner")) {
                execPlan = StatementPlanner.plan(statementBase, connectContext);
            }

            testView(connectContext, originStmt, statementBase);

            validatePlanConnectedness(execPlan);
            return returnedSupplier.apply(connectContext, statementBase, execPlan);
        } finally {
            clearQueryScopeHintContext(connectContext, oldSessionVariable);
        }
    }

    public static String getFragmentPlan(ConnectContext connectContext, String sql, String traceModule) {
        try {
            Pair<String, Pair<ExecPlan, String>> result =
                    UtFrameUtils.getFragmentPlanWithTrace(connectContext, sql, traceModule);
            Pair<ExecPlan, String> execPlanWithQuery = result.second;
            String traceLog = execPlanWithQuery.second;
            if (isOutputTraceLog && !Strings.isNullOrEmpty(traceLog)) {
                System.out.println(traceLog);
            }
            return execPlanWithQuery.first.getExplainString(TExplainLevel.NORMAL);
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
            return null;
        }
    }

    public static Pair<String, Pair<ExecPlan, String>> getFragmentPlanWithTrace(
            ConnectContext connectContext, String sql, String module) throws Exception {
        if (Strings.isNullOrEmpty(module)) {
            Pair<String, ExecPlan> planPair = UtFrameUtils.getPlanAndFragment(connectContext, sql);
            Pair<ExecPlan, String> planAndTrace = Pair.create(planPair.second, "");
            return Pair.create(planPair.first, planAndTrace);
        } else {
            Tracers.register(connectContext);
            Tracers.init(connectContext, "LOGS", module);
            try {
                Pair<String, ExecPlan> planPair = UtFrameUtils.getPlanAndFragment(connectContext, sql);
                String pr = Tracers.printLogs();
                Pair<ExecPlan, String> planAndTrace = Pair.create(planPair.second, pr);
                return Pair.create(planPair.first, planAndTrace);
            } catch (Exception e) {
                throw e;
            } finally {
                // only output trace log in specific case
                if (StarRocksTestBase.isOutputTraceLog) {
                    String pr = Tracers.printLogs();
                    if (!Strings.isNullOrEmpty(pr)) {
                        StarRocksTestBase.logSysInfo(pr);
                    }
                }
            }
        }
    }

    public static Pair<String, ExecPlan> getPlanAndFragment(ConnectContext connectContext, String originStmt)
            throws Exception {
        return buildPlan(connectContext, originStmt,
                (context, statementBase, execPlan) -> new Pair<>(printPhysicalPlan(execPlan.getPhysicalPlan()),
                        execPlan));
    }

    public static DefaultCoordinator startScheduling(ConnectContext connectContext, String originStmt) throws Exception {
        return buildPlan(connectContext, originStmt,
                (context, statementBase, execPlan) -> {
                    DefaultCoordinator scheduler = createScheduler(context, statementBase, execPlan);

                    scheduler.exec();

                    return scheduler;
                });
    }

    public static Pair<String, DefaultCoordinator> getPlanAndStartScheduling(ConnectContext connectContext, String originStmt)
            throws Exception {
        return buildPlan(connectContext, originStmt,
                (context, statementBase, execPlan) -> {
                    DefaultCoordinator scheduler = createScheduler(context, statementBase, execPlan);

                    scheduler.execWithoutDeploy();
                    String plan = scheduler.getSchedulerExplain();

                    return Pair.create(plan, scheduler);
                });
    }

    public static DefaultCoordinator getScheduler(ConnectContext connectContext, String originStmt) throws Exception {
        return buildPlan(connectContext, originStmt, UtFrameUtils::createScheduler);
    }

    private static DefaultCoordinator createScheduler(ConnectContext context, StatementBase statementBase, ExecPlan execPlan) {
        context.setExecutionId(new TUniqueId(1, 2));
        DefaultCoordinator scheduler;
        if (statementBase instanceof DmlStmt) {
            if (statementBase instanceof InsertStmt) {
                scheduler = new DefaultCoordinator.Factory().createInsertScheduler(context,
                        execPlan.getFragments(), execPlan.getScanNodes(),
                        execPlan.getDescTbl().toThrift(), execPlan);
            } else {
                throw new RuntimeException("can only handle insert DML");
            }
        } else {
            scheduler = new DefaultCoordinator.Factory().createQueryScheduler(context,
                    execPlan.getFragments(), execPlan.getScanNodes(), execPlan.getDescTbl().toThrift(), execPlan);
        }

        return scheduler;
    }

    public static String printPhysicalPlan(OptExpression execPlan) {
        return LogicalPlanPrinter.print(execPlan, isPrintPlanTableNames());
    }

    public static boolean isPrintPlanTableNames() {
        return false;
    }

    private static void testView(ConnectContext connectContext, String originStmt, StatementBase statementBase)
            throws Exception {
        if (!FeConstants.unitTestView) {
            return;
        }
        if (statementBase instanceof QueryStatement && !connectContext.getDatabase().isEmpty() &&
                !statementBase.isExplain()) {
            String viewName = "view" + INDEX.getAndIncrement();
            String createView = "create view " + viewName + " as " + originStmt;
            CreateViewStmt createTableStmt;
            try (Timer ignored = Tracers.watchScope("Test View")) {
                createTableStmt = (CreateViewStmt) UtFrameUtils.parseStmtWithNewParser(createView, connectContext);
                try {
                    StatementBase viewStatement =
                            SqlParser.parse(createTableStmt.getInlineViewDef(),
                                    connectContext.getSessionVariable().getSqlMode()).get(0);
                    com.starrocks.sql.analyzer.Analyzer.analyze(viewStatement, connectContext);
                } catch (Exception e) {
                    System.out.println("invalid view def: " + createTableStmt.getInlineViewDef()
                            + "\nError msg:" + e.getMessage());
                    throw e;
                }
            } catch (SemanticException | AnalysisException e) {
                if (!e.getMessage().contains("Duplicate column name")) {
                    throw e;
                }
            }
        }
    }

    public static String printPlan(ExecPlan plan) {
        return Explain.toString(plan.getPhysicalPlan(), plan.getOutputColumns());
    }

    public static String explainLogicalPlan(ConnectContext ctx, String sql) throws Exception {
        Pair<String, ExecPlan> planAndExplain = getPlanAndFragment(ctx, sql);
        return printPlan(planAndExplain.second);
    }

    public static String getStmtDigest(ConnectContext connectContext, String originStmt) throws Exception {
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(originStmt, connectContext.getSessionVariable())
                        .get(0);
        Preconditions.checkState(statementBase instanceof QueryStatement);
        return ConnectProcessor.computeStatementDigest(statementBase);
    }

    private static Map<String, ReplayDeltaLakeMetadata> registerReplayExternalCatalogTables(
            ConnectContext connectContext, QueryDumpInfo replayDumpInfo, Map<String, String> createTableStmtMap)
            throws Exception {
        if (createTableStmtMap.isEmpty()) {
            return Map.of();
        }
        // The dump stores external tables as bare db.table in table_meta but references them as
        // catalog.db.table in the query/view/MV bodies. That combined SQL text is the only record of
        // which external catalog each dumped db belongs to -- in particular a materialized view's
        // definition (carried in table_meta) references its base external tables by their real
        // catalog.db.table name even when the query itself reaches the MV through the internal catalog.
        // Strip identifier backticks so a quoted `catalog`.`db`.`table` reference is recovered the same
        // as an unquoted one.
        StringBuilder sqlText = new StringBuilder(
                replayDumpInfo.getOriginStmt() == null ? "" : replayDumpInfo.getOriginStmt());
        for (String view : replayDumpInfo.getCreateViewStmtMap().values()) {
            sqlText.append('\n').append(view);
        }
        for (String createStmt : createTableStmtMap.values()) {
            sqlText.append('\n').append(createStmt);
        }
        String allSql = sqlText.toString().replace("`", "");

        Map<String, ReplayDeltaLakeMetadata> deltaByCatalog = new LinkedHashMap<>();
        Map<String, ReplayIcebergCatalogMetadata> icebergByCatalog = new LinkedHashMap<>();
        Map<String, ReplayHiveCatalogMetadata> hiveByCatalog = new LinkedHashMap<>();
        // Preserve which connector type each recovered catalog is, so the right external catalog is created.
        Map<String, String> catalogType = new LinkedHashMap<>();
        List<String> consumed = new ArrayList<>();
        for (Map.Entry<String, String> entry : createTableStmtMap.entrySet()) {
            String key = entry.getKey();
            String db = key.contains(".") ? key.substring(0, key.indexOf('.')) : key;
            String table = key.contains(".") ? key.substring(key.indexOf('.') + 1) : key;
            com.starrocks.sql.ast.CreateTableStmt stmt;
            try {
                com.starrocks.sql.ast.StatementBase parsed =
                        UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(entry.getValue(), connectContext);
                if (!(parsed instanceof CreateTableStmt)) {
                    continue;
                }
                stmt = (CreateTableStmt) parsed;
            } catch (Exception e) {
                continue;
            }
            String engine = stmt.getEngineName();
            // Delta Lake's captured DDL can be CREATE TABLE without EXTERNAL or PROPERTIES.
            boolean delta = "deltalake".equalsIgnoreCase(engine);
            if (!delta && (!stmt.isExternal() || engine == null || stmt.getProperties() == null)) {
                continue;
            }
            // Recover the external catalog this table belongs to. Prefer the explicit external_table_catalog
            // section that newer dumps record (catalog captured directly, no inference). Fall back to a
            // catalog.db.table reference in the combined SQL (query, views, and CREATE statements -- notably a
            // materialized view's definition names its base external tables by their real catalog.db.table)
            // for older dumps that lack the section. Legacy resource-mapping dumps reference their tables
            // unqualified, so both lookups yield null and we skip them here, leaving them to the legacy path.
            String catalog = replayDumpInfo.getExternalTableCatalogMap().get(key);
            if (catalog == null) {
                catalog = recoverExternalCatalog(allSql, db, table);
            }
            if (catalog == null && delta && CatalogMgr.isExternalCatalog(replayDumpInfo.getSessionVariable().getCatalog())) {
                catalog = replayDumpInfo.getSessionVariable().getCatalog();
            }
            if (catalog == null) {
                continue;
            }
            List<Column> columns = new ArrayList<>();
            for (ColumnDef cd : stmt.getColumnDefs()) {
                columns.add(new Column(cd.getName(), cd.getType(), cd.isAllowNull(), cd.getComment()));
            }
            Map<String, ColumnStatistic> columnStats =
                    replayDumpInfo.getTableStatisticsMap().getOrDefault(key, Collections.emptyMap());

            if (engine.equalsIgnoreCase("iceberg")) {
                // Prefer the captured total row count (external_table_row_count); iceberg has no hms
                // scanRowCount, and a tiny fallback would clamp every column NDV/cardinality on replay.
                long rowCount = replayDumpInfo.getExternalTableRowCountMap().containsKey(key)
                        ? replayDumpInfo.getExternalTableRowCountMap().get(key)
                        : sumReplayPartitionRowCount(replayDumpInfo, key, 100L);
                ReplayIcebergCatalogMetadata meta = icebergByCatalog.computeIfAbsent(catalog, ReplayIcebergCatalogMetadata::new);
                List<String> partTransforms = replayDumpInfo.getExternalTablePartitionSpecMap().get(key);
                List<String> partNames = replayDumpInfo.getExternalTablePartitionNameMap().get(key);
                // Real per-partition record counts (from the table_row_count section) so each reconstructed
                // partition DataFile carries its true row count instead of an even split of the total.
                Map<String, Long> partRowCounts =
                        replayDumpInfo.getPartitionRowCountMap().getOrDefault(key, Collections.emptyMap());
                meta.registerTable(db, table, columns, rowCount, columnStats, partTransforms, partNames, partRowCounts,
                        replayDumpInfo.getExternalTableFormatVersionMap().getOrDefault(key, 1));
                meta.setAnalyzedColumnRowCounts(db, table, replayDumpInfo.getExternalColumnRowCountMap().get(key));
                catalogType.put(catalog, "iceberg");
                consumed.add(key);
            } else if (engine.equalsIgnoreCase("hive")) {
                HiveMetaStoreTableDumpInfo hms = findReplayHmsInfo(replayDumpInfo, catalog, db, table);
                // Prefer the captured total row count, then the hms scan row count, then the numRows table
                // property, then a nonzero default.
                long rowCount = 1L;
                if (replayDumpInfo.getExternalTableRowCountMap().containsKey(key)) {
                    rowCount = replayDumpInfo.getExternalTableRowCountMap().get(key);
                } else if (hms != null && hms.getScanRowCount() > 0) {
                    rowCount = (long) hms.getScanRowCount();
                } else {
                    Long numRows = parseLongOrNull(stmt.getProperties().get("numRows"));
                    if (numRows != null && numRows > 0) {
                        rowCount = numRows;
                    }
                }
                List<String> dataCols = (hms != null && !hms.getDataColumnNames().isEmpty())
                        ? hms.getDataColumnNames()
                        : columns.stream().map(com.starrocks.catalog.Column::getName)
                                .collect(java.util.stream.Collectors.toList());
                List<String> partCols = hms != null ? hms.getPartColumnNames() : com.google.common.collect.Lists
                        .newArrayList();
                // Partition names, when the dump captured them, drive partition pruning on replay (empty for
                // dumps that did not capture them -> unpartitioned, same as before).
                List<String> partNames = hms != null ? hms.getPartitionNames() : com.google.common.collect.Lists
                        .newArrayList();
                ReplayHiveCatalogMetadata meta = hiveByCatalog.computeIfAbsent(catalog, ReplayHiveCatalogMetadata::new);
                meta.registerTable(db, table, columns, dataCols, partCols, rowCount, columnStats, partNames);
                meta.setAnalyzedColumnRowCounts(db, table, replayDumpInfo.getExternalColumnRowCountMap().get(key));
                catalogType.put(catalog, "hive");
                consumed.add(key);
                // Drop the matching hms entry so the legacy resource-mapping hive replay path below does not
                // also try to serve this table (and NPE on missing per-column statistics).
                removeReplayHmsEntry(replayDumpInfo, catalog, db, table);
            } else if (delta) {
                Long rowCount = replayDumpInfo.getExternalTableRowCountMap().get(key);
                if (rowCount == null) {
                    rowCount = replayDumpInfo.getPartitionRowCountMap().getOrDefault(key, Map.of()).get(table);
                }
                ReplayDeltaLakeMetadata meta = deltaByCatalog.computeIfAbsent(catalog, ReplayDeltaLakeMetadata::new);
                meta.registerTable(db, table, columns, rowCount, columnStats);
                catalogType.put(catalog, "deltalake");
                consumed.add(key);
            }
        }
        // External catalog mocks serve these tables, so do not recreate them in the internal catalog.
        for (String key : consumed) {
            createTableStmtMap.remove(key);
        }
        if (catalogType.isEmpty()) {
            return Map.of();
        }

        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        MockedMetadataMgr mockedMetadataMgr;
        if (gsm.getMetadataMgr() instanceof MockedMetadataMgr existing) {
            mockedMetadataMgr = existing;
        } else {
            mockedMetadataMgr = new MockedMetadataMgr(gsm.getLocalMetastore(), gsm.getConnectorMgr());
            gsm.setMetadataMgr(mockedMetadataMgr);
        }
        for (Map.Entry<String, String> e : catalogType.entrySet()) {
            String catalog = e.getKey();
            String type = e.getValue();
            if (type.equals("deltalake")) {
                ReplayDeltaLakeMetadata metadata = deltaByCatalog.get(catalog);
                CatalogConnector connector = mock(CatalogConnector.class);
                when(connector.getMetadata()).thenReturn(metadata);
                gsm.getConnectorMgr().addConnector(catalog, connector);
                gsm.getCatalogMgr().getCatalogs().put(catalog,
                        new ExternalCatalog(gsm.getNextId(), catalog, "", Map.of("type", type)));
                REPLAY_DELTA_CATALOGS.put(catalog, mockedMetadataMgr);
                mockedMetadataMgr.registerMockedMetadata(catalog, metadata);
                continue;
            }
            if (!gsm.getCatalogMgr().catalogExists(catalog)) {
                Map<String, String> props = new java.util.HashMap<>();
                props.put("type", type);
                if (type.equals("iceberg")) {
                    props.put("iceberg.catalog.type", "hive");
                }
                props.put("hive.metastore.uris", "thrift://127.0.0.1:9083");
                gsm.getCatalogMgr().createCatalog(type, catalog, "", props);
            }
            if (type.equals("iceberg")) {
                mockedMetadataMgr.registerMockedMetadata(catalog, icebergByCatalog.get(catalog));
            } else {
                mockedMetadataMgr.registerMockedMetadata(catalog, hiveByCatalog.get(catalog));
            }
        }
        return deltaByCatalog;
    }

    private static void clearReplayDeltaCatalogs() {
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        REPLAY_DELTA_CATALOGS.forEach((catalog, metadataMgr) -> {
            metadataMgr.unregisterMockedMetadata(catalog);
            state.getConnectorMgr().removeConnector(catalog);
            state.getCatalogMgr().getCatalogs().remove(catalog);
        });
        REPLAY_DELTA_CATALOGS.clear();
    }

    // Recover the external catalog that a dumped db.table belongs to, from a catalog.db.table reference in the
    // dump SQL (backticks already stripped). Prefer a full catalog.db.table match, which disambiguates two
    // catalogs that happen to expose a same-named db; fall back to catalog.db. when no full-table reference is
    // present (e.g. a desensitized dump whose query body was rewritten with different table identifiers).
    private static String recoverExternalCatalog(String allSql, String db, String table) {
        java.util.regex.Matcher full = java.util.regex.Pattern
                .compile("(\\w+)\\." + java.util.regex.Pattern.quote(db) + "\\."
                        + java.util.regex.Pattern.quote(table) + "(?![\\w])")
                .matcher(allSql);
        if (full.find()) {
            return full.group(1);
        }
        java.util.regex.Matcher byDb = java.util.regex.Pattern
                .compile("(\\w+)\\." + java.util.regex.Pattern.quote(db) + "\\.")
                .matcher(allSql);
        if (byDb.find()) {
            return byDb.group(1);
        }
        return null;
    }

    // Sum the captured per-partition row counts of a dumped table (keyed db.table), or return the fallback
    // when the dump recorded none (iceberg dumps commonly carry no table_row_count section).
    private static long sumReplayPartitionRowCount(QueryDumpInfo replayDumpInfo, String dbAndTable, long fallback) {
        Map<String, Long> partitionRowCount = replayDumpInfo.getPartitionRowCountMap().get(dbAndTable);
        if (partitionRowCount == null || partitionRowCount.isEmpty()) {
            return fallback;
        }
        long total = 0L;
        for (long c : partitionRowCount.values()) {
            total += c;
        }
        return total > 0 ? total : fallback;
    }

    private static HiveMetaStoreTableDumpInfo findReplayHmsInfo(
            QueryDumpInfo replayDumpInfo, String catalog, String db, String table) {
        Map<String, Map<String, HiveMetaStoreTableDumpInfo>> dbMap = replayDumpInfo.getHmsTableMap().get(catalog);
        if (dbMap == null || dbMap.get(db) == null) {
            return null;
        }
        return dbMap.get(db).get(table);
    }

    private static void removeReplayHmsEntry(QueryDumpInfo replayDumpInfo, String catalog, String db, String table) {
        Map<String, Map<String, HiveMetaStoreTableDumpInfo>> dbMap = replayDumpInfo.getHmsTableMap().get(catalog);
        if (dbMap == null || dbMap.get(db) == null) {
            return;
        }
        dbMap.get(db).remove(table);
        if (dbMap.get(db).isEmpty()) {
            dbMap.remove(db);
        }
        if (dbMap.isEmpty()) {
            replayDumpInfo.getHmsTableMap().remove(catalog);
        }
    }

    private static Long parseLongOrNull(String s) {
        if (s == null) {
            return null;
        }
        try {
            return Long.parseLong(s.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    // Remove shared-data / enterprise-only properties from a dumped CREATE MATERIALIZED VIEW statement so it
    // can be created in the open-source (shared-nothing) replay environment. analyzeMVProperties rejects the
    // ENTIRE property map on the first unknown key, so an un-stripped enterprise MV would fail to create.
    private static String stripReplayUnsupportedMvProperties(String mvDdl) {
        String result = mvDdl;
        for (String key : new String[] {"warehouse", "storage_volume",
                "datacache.enable", "datacache.partition_duration", "enable_async_write_back"}) {
            // drop the "key" = "value" entry plus any trailing comma/whitespace
            result = result.replaceAll("\"" + java.util.regex.Pattern.quote(key) + "\"\\s*=\\s*\"[^\"]*\"\\s*,?\\s*", "");
        }
        // tidy up a comma left dangling before the closing paren of PROPERTIES(...)
        result = result.replaceAll(",\\s*\\)", "\n)");
        return result;
    }

    private static String initMockEnv(ConnectContext connectContext, QueryDumpInfo replayDumpInfo) throws Exception {
        clearReplayDeltaCatalogs();
        String currentDb = connectContext.getDatabase();
        SessionVariable replaySession = replayDumpInfo.getSessionVariable().clone();
        replaySession.setCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        connectContext.setSessionVariable(replaySession);
        // mock statistics table
        StarRocksAssert starRocksAssert = new StarRocksAssert(connectContext);
        if (!starRocksAssert.databaseExist("_statistics_")) {
            starRocksAssert.withDatabaseWithoutAnalyze(StatsConstants.STATISTICS_DB_NAME)
                    .useDatabase(StatsConstants.STATISTICS_DB_NAME);
            starRocksAssert.withTable(CREATE_STATISTICS_TABLE_STMT);
        }
        // prepare dump mock environment
        // statement
        String replaySql = replayDumpInfo.getOriginStmt();
        // create resource
        for (String createResourceStmt : replayDumpInfo.getCreateResourceStmtList()) {
            starRocksAssert.withResource(createResourceStmt);
        }

        Map<String, String> localTableStmts = new LinkedHashMap<>(replayDumpInfo.getCreateTableStmtMap());
        Map<String, ReplayDeltaLakeMetadata> deltaCatalogs =
                registerReplayExternalCatalogTables(connectContext, replayDumpInfo, localTableStmts);

        // mock replay external table info (legacy resource-mapping hive dumps not consumed above).
        // Delegate to whatever manager the modern path installed (a MockedMetadataMgr holding the modern
        // external catalogs, if any), so a dump mixing legacy and modern external tables resolves both.
        if (!replayDumpInfo.getHmsTableMap().isEmpty()) {
            ReplayMetadataMgr replayMetadataMgr = new ReplayMetadataMgr(
                    GlobalStateMgr.getCurrentState().getLocalMetastore(),
                    GlobalStateMgr.getCurrentState().getConnectorMgr(),
                    GlobalStateMgr.getCurrentState().getResourceMgr(),
                    replayDumpInfo.getHmsTableMap(),
                    replayDumpInfo.getTableStatisticsMap(),
                    GlobalStateMgr.getCurrentState().getMetadataMgr());
            GlobalStateMgr.getCurrentState().setMetadataMgr(replayMetadataMgr);
        }

        // create table
        int backendId = 10002;
        int backendIdSize = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getAliveBackendNumber();
        for (int i = 1; i < backendIdSize; ++i) {
            UtFrameUtils.dropMockBackend(backendId++);
        }

        // mock be num. A shared-data dump taken with enable_cbo_warehouse_exec_nodes on records the alive execution
        // nodes of the query's warehouse, which the cluster costed broadcasts and hash joins with, and usually no
        // backends. Replay runs in shared-nothing mode, where the cost model counts backends, so mock that many nodes
        // (up to replayMaxBackendNum) and pass the recorded number on through cbo_debug_alive_backend_number, which
        // the backend counts of the cost model return. With the variable turned off in the replay, the recorded
        // backends are used instead, as the cluster would have with it off.
        backendId = 10002;
        boolean useExecNodeNumber = replayDumpInfo.getExecNodeNumber() > 0
                && connectContext.getSessionVariable().isEnableCboWarehouseExecNodes();
        if (useExecNodeNumber && connectContext.getSessionVariable().getCboDebugAliveBackendNumber() <= 0) {
            connectContext.getSessionVariable().setCboDebugAliveBackendNumber(replayDumpInfo.getExecNodeNumber());
        }
        int replayNodeNum = useExecNodeNumber ? replayDumpInfo.getExecNodeNumber() : replayDumpInfo.getBeNum();
        int beNumToAdd = Math.min(replayMaxBackendNum, replayNodeNum);
        for (int i = 1; i < beNumToAdd; ++i) {
            //UtFrameUtils.addMockBackend(backendId++);
            String host = String.format("127.0.0.%s", i + 1);
            UtFrameUtils.addMockBackend(backendId++, host, 9060);
        }

        Set<String> dbSet = localTableStmts.keySet().stream().map(key -> key.split("\\.")[0])
                .collect(Collectors.toSet());
        dbSet.forEach(db -> {
            if (starRocksAssert.databaseExist(db)) {
                try {
                    starRocksAssert.dropDatabase(db);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
        });
        for (Map.Entry<String, String> entry : localTableStmts.entrySet()) {
            if (entry.getValue().contains("CREATE MATERIALIZED VIEW")) {
                continue;
            }
            String[] nameParts = entry.getKey().split("\\.");
            String dbName = nameParts.length == 2 ? nameParts[0] : connectContext.getDatabase();
            if (!starRocksAssert.databaseExist(dbName)) {
                starRocksAssert.withDatabase(dbName);
            }
            String tableName = nameParts.length == 2 ? nameParts[1] : nameParts[0];
            String dropTable = String.format("drop table if exists `%s`.`%s`;", dbName, tableName);
            connectContext.executeSql(dropTable);
            starRocksAssert.useDatabase(dbName);
            starRocksAssert.withTable(entry.getValue());
        }
        // create view
        for (Map.Entry<String, String> entry : replayDumpInfo.getCreateViewStmtMap().entrySet()) {
            String normalizedViewName = entry.getKey();
            String[] nameParts = normalizedViewName.split("\\.");
            String dbName = nameParts.length == 2 ? nameParts[0] : connectContext.getDatabase();
            if (!starRocksAssert.databaseExist(dbName)) {
                starRocksAssert.withDatabase(dbName);
            }
            String viewName = nameParts.length == 2 ? nameParts[1] : nameParts[0];
            starRocksAssert.useDatabase(dbName);
            String dropView = String.format("drop view if exists `%s`.`%s`;", dbName, viewName);
            connectContext.executeSql(dropView);
            String createView = String.format("create view `%s`.`%s` as %s",
                        dbName, viewName, replayDumpInfo.getCreateViewStmtMap().get(normalizedViewName));
            starRocksAssert.withView(createView);
        }
        // create materialized views
        for (Map.Entry<String, String> entry : localTableStmts.entrySet()) {
            if (!entry.getValue().contains("CREATE MATERIALIZED VIEW")) {
                continue;
            }
            String[] nameParts = entry.getKey().split("\\.");
            String dbName = nameParts.length == 2 ? nameParts[0] : connectContext.getDatabase();
            if (!starRocksAssert.databaseExist(dbName)) {
                starRocksAssert.withDatabase(dbName);
            }
            String mvName = nameParts.length == 2 ? nameParts[1] : nameParts[0];
            String dropMv = String.format("drop materialized view if exists `%s`.`%s`;", dbName, mvName);
            connectContext.executeSql(dropMv);
            starRocksAssert.useDatabase(dbName);
            // no need to refresh. Strip shared-data / enterprise-only MV properties the open-source
            // (shared-nothing) replay env cannot analyze (warehouse / storage_volume / datacache.*), so a
            // dump captured from a shared-data cluster still creates its MVs -- otherwise
            // PropertyAnalyzer.analyzeMVProperties rejects the whole property set.
            starRocksAssert.withMaterializedView(stripReplayUnsupportedMvProperties(entry.getValue()));
        }

        // mock be core stat
        BackendResourceStat backendResourceStat = BackendResourceStat.getInstance();
        if (!replayDumpInfo.getNumCoresPerWarehouse().isEmpty()) {
            WarehouseManager warehouseManager = connectContext.getGlobalStateMgr().getWarehouseMgr();
            long warehouseId = replayDumpInfo.getCurrentWarehouseId();
            if (warehouseId != DEFAULT_WAREHOUSE_ID) {
                warehouseManager.addWarehouse(
                        new DefaultWarehouse(warehouseId, connectContext.getSessionVariable().getWarehouseName()));
            }

            replayDumpInfo.getNumCoresPerWarehouse().forEach((whId, numCoresPerBe)
                    -> numCoresPerBe.forEach((beId, numCores) -> backendResourceStat.setNumCoresOfBe(whId, beId, numCores)));
            replayDumpInfo.getCachedAvgNumCoresPerWarehouse().forEach(backendResourceStat::setCachedAvgNumCores);

            backendResourceStat.setCachedAvgNumCores(replayDumpInfo.getCachedAvgNumCores());
        } else {
            replayDumpInfo.getNumCoresPerBe().forEach((beId, numCores) ->
                    backendResourceStat.setNumCoresOfBe(DEFAULT_WAREHOUSE_ID, beId, numCores));
            backendResourceStat.setCachedAvgNumCores(replayDumpInfo.getCachedAvgNumCores());
            backendResourceStat.setCachedAvgNumCores(DEFAULT_WAREHOUSE_ID, replayDumpInfo.getCachedAvgNumCores());
        }

        // recreate partitions for automatically/expression-partitioned tables. Their CREATE TABLE omits
        // partition definitions, so the table above was created empty; rebuild the concrete partitions from
        // the captured representative values (via the same path load uses to auto-create partitions), so the
        // per-partition row counts below can be matched by partition name.
        for (Map.Entry<String, List<List<String>>> entry :
                replayDumpInfo.getAutomaticPartitionValuesMap().entrySet()) {
            String[] nameParts = entry.getKey().split("\\.");
            if (nameParts.length != 2 || entry.getValue().isEmpty()) {
                continue;
            }
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(nameParts[0]);
            if (db == null) {
                continue;
            }
            Table table = db.getTable(nameParts[1]);
            if (!(table instanceof OlapTable)) {
                continue;
            }
            try {
                AddPartitionClause addPartitionClause = AnalyzerUtils.getAddPartitionClauseFromPartitionValues(
                        (OlapTable) table, entry.getValue(), false, null);
                // resolve the clause (populates resolvedPartitionDescList) before adding, mirroring the load path.
                new AlterTableClauseAnalyzer(table).analyze(connectContext, addPartitionClause);
                GlobalStateMgr.getCurrentState().getLocalMetastore()
                        .addPartitions(connectContext, db, nameParts[1], addPartitionClause);
            } catch (Exception e) {
                System.out.println("failed to replay automatic partitions for " + entry.getKey() + ": "
                        + e.getMessage());
            }
        }
        // mock table row count
        for (Map.Entry<String, Map<String, Long>> entry : replayDumpInfo.getPartitionRowCountMap().entrySet()) {
            String dbName = entry.getKey().split("\\.")[0];
            Database replayDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("" + dbName);
            Table candidate = replayDb == null ? null : replayDb.getTable(entry.getKey().split("\\.")[1]);
            if (!(candidate instanceof OlapTable)) {
                // Not an internal table: an external-catalog table whose per-partition row counts are served by
                // its mock ConnectorMetadata (fed from the same partitionRowCountMap). setPartitionStatistics
                // targets OlapTable partitions, so skip it here to avoid an NPE/ClassCastException.
                continue;
            }
            OlapTable replayTable = (OlapTable) candidate;
            for (Map.Entry<String, Long> partitionEntry : entry.getValue().entrySet()) {
                setPartitionStatistics(replayTable, partitionEntry.getKey(), partitionEntry.getValue());
            }
        }
        // mock table column statistics
        for (Map.Entry<String, Map<String, ColumnStatistic>> entry : replayDumpInfo.getTableStatisticsMap()
                .entrySet()) {
            String dbName = entry.getKey().split("\\.")[0];
            Database replayDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("" + dbName);
            Table replayTable = replayDb == null ? null : replayDb.getTable(entry.getKey().split("\\.")[1]);
            if (replayTable == null) {
                // Not an internal table: an external-catalog table whose column statistics are served by its
                // mock ConnectorMetadata (fed from the same tableStatisticsMap), not the internal storage.
                // Skip it here to avoid dereferencing a db that does not exist in the local metastore.
                continue;
            }
            for (Map.Entry<String, ColumnStatistic> columnStatisticEntry : entry.getValue().entrySet()) {
                GlobalStateMgr.getCurrentState().getStatisticStorage()
                        .addColumnStatistic(replayTable, columnStatisticEntry.getKey(),
                                columnStatisticEntry.getValue());
                Histogram histogram = columnStatisticEntry.getValue().getHistogram();
                if (histogram != null) {
                    String columnName = columnStatisticEntry.getKey();
                    GlobalStateMgr.getCurrentState().getStatisticStorage()
                            .addHistogramStatistics(replayTable, columnName, histogram);
                    // register meta too, else CachedStatisticStorage.getHistogramStatistics gates the column out
                    GlobalStateMgr.getCurrentState().getAnalyzeMgr().addHistogramStatsMeta(new HistogramStatsMeta(
                            0, replayTable.getId(), columnName, StatsConstants.AnalyzeType.HISTOGRAM,
                            LocalDateTime.MIN, Maps.newHashMap()));
                }
            }
        }
        // mock low-cardinality global dicts: relocate each captured dict (keyed db.table + column name) onto
        // the REPLAYED table's freshly-assigned id, and seed CacheDictManager so hasGlobalDict returns true
        // offline. This reproduces the dict-encoding (Decode-node) optimization that would otherwise be lost
        // because the replay env has no BE to load a dict from. Kept on the real CacheDictManager path (not
        // USE_MOCK_DICT_MANAGER) so only genuinely dict-optimized columns light up.
        for (Map.Entry<String, Map<String, ColumnDict>> entry : replayDumpInfo.getTableGlobalDictMap().entrySet()) {
            String dbName = entry.getKey().split("\\.")[0];
            Table replayTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("" + dbName)
                    .getTable(entry.getKey().split("\\.")[1]);
            if (replayTable == null) {
                continue;
            }
            for (Map.Entry<String, ColumnDict> columnEntry : entry.getValue().entrySet()) {
                CacheDictManager.replayPut(replayTable.getId(),
                        ColumnId.create(columnEntry.getKey()), columnEntry.getValue());
            }
        }
        // mock column min/max: same relocation as the global dict above, seeding ColumnMinMaxMgr so the
        // meta-scan / group-by-compressed-key / monotonic-function rewrites reproduce offline (the replay env
        // has no BE to compute min/max).
        for (Map.Entry<String, Map<String, IMinMaxStatsMgr.ColumnMinMax>> entry :
                replayDumpInfo.getTableColumnMinMaxMap().entrySet()) {
            String dbName = entry.getKey().split("\\.")[0];
            Table replayTable = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("" + dbName)
                    .getTable(entry.getKey().split("\\.")[1]);
            // Only OLAP min/max is replayable (seeded into ColumnMinMaxMgr); skip any other table type.
            if (!(replayTable instanceof OlapTable)) {
                continue;
            }
            for (Map.Entry<String, IMinMaxStatsMgr.ColumnMinMax> columnEntry : entry.getValue().entrySet()) {
                ColumnMinMaxMgr.replayPut(replayTable.getId(),
                        ColumnId.create(columnEntry.getKey()), columnEntry.getValue());
            }
        }
        String catalog = replayDumpInfo.getSessionVariable().getCatalog();
        if (!deltaCatalogs.containsKey(catalog) && localTableStmts.isEmpty()
                && replayDumpInfo.getCreateViewStmtMap().isEmpty() && deltaCatalogs.size() == 1) {
            catalog = deltaCatalogs.keySet().iterator().next();
        }
        if (deltaCatalogs.containsKey(catalog)) {
            List<String> databases = deltaCatalogs.get(catalog).listDbNames(connectContext);
            replaySession.setCatalog(catalog);
            if (databases.size() == 1) {
                connectContext.setDatabase(databases.get(0));
            } else if (databases.contains(currentDb)) {
                connectContext.setDatabase(currentDb);
            }
        }
        return replaySql;
    }

    private static void tearMockEnv() {
        clearReplayDeltaCatalogs();
        // Drop dump-seeded global dicts and column min/max so they never leak into a later test.
        CacheDictManager.clearReplayDicts();
        ColumnMinMaxMgr.clearReplayMinMax();
        int backendId = 10002;
        int backendIdSize = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getAliveBackendNumber();
        for (int i = 1; i < backendIdSize; ++i) {
            try {
                UtFrameUtils.dropMockBackend(backendId++);
            } catch (DdlException e) {
                e.printStackTrace();
            }
        }
    }

    public static LogicalPlan getQueryLogicalPlan(ConnectContext connectContext,
                                                  ColumnRefFactory columnRefFactory,
                                                  QueryStatement statement) {
        LogicalPlan logicalPlan;
        try (Timer t = Tracers.watchScope("Transformer")) {
            logicalPlan = new RelationTransformer(columnRefFactory, connectContext)
                    .transform((statement).getQueryRelation());

        }
        return logicalPlan;
    }

    public static OptExpression getQueryOptExpression(ConnectContext connectContext,
                                                      ColumnRefFactory columnRefFactory,
                                                      LogicalPlan logicalPlan,
                                                      OptimizerOptions optimizerOptions) {
        OptExpression optimizedPlan;
        try (Timer t = Tracers.watchScope("Optimizer")) {
            Optimizer optimizer = null;
            OptimizerContext context = OptimizerFactory.mockContext(connectContext, columnRefFactory);
            if (optimizerOptions != null) {
                context.setOptimizerOptions(optimizerOptions);
            }
            optimizer = OptimizerFactory.create(context);
            optimizedPlan = optimizer.optimize(
                    logicalPlan.getRoot(),
                    new PhysicalPropertySet(),
                    new ColumnRefSet(logicalPlan.getOutputColumn()));
        }
        return optimizedPlan;
    }

    public static OptExpression getQueryOptExpression(ConnectContext connectContext,
                                                      ColumnRefFactory columnRefFactory,
                                                      LogicalPlan logicalPlan) {
        return getQueryOptExpression(connectContext, columnRefFactory, logicalPlan, null);
    }

    private static Pair<String, ExecPlan> getQueryExecPlan(QueryStatement statement, ConnectContext connectContext)
            throws Exception {
        SessionVariable oldSessionVariable = connectContext.getSessionVariable();
        try {
            if (statement.isExistQueryScopeHint()) {
                processQueryScopeHint(statement, connectContext);
            }

            ColumnRefFactory columnRefFactory = new ColumnRefFactory();
            LogicalPlan logicalPlan = getQueryLogicalPlan(connectContext, columnRefFactory, statement);
            OptExpression optimizedPlan = getQueryOptExpression(connectContext, columnRefFactory, logicalPlan);

            ExecPlan execPlan;
            try (Timer t = Tracers.watchScope("Builder")) {
                execPlan = PlanFragmentBuilder
                        .createPhysicalPlan(optimizedPlan, connectContext,
                                logicalPlan.getOutputColumn(), columnRefFactory, new ArrayList<>(),
                                TResultSinkType.MYSQL_PROTOCAL, true);
            }
            return new Pair<>(LogicalPlanPrinter.print(optimizedPlan), execPlan);
        } finally {
            clearQueryScopeHintContext(connectContext, oldSessionVariable);
        }
    }

    private static Pair<String, ExecPlan> getInsertExecPlan(InsertStmt statement, ConnectContext connectContext) {
        Timer t = Tracers.watchScope("Planner");
        ExecPlan execPlan = new InsertPlanner().plan(statement, connectContext);
        t.close();
        return new Pair<>(LogicalPlanPrinter.print(execPlan.getPhysicalPlan()), execPlan);
    }

    public static String setUpTestDump(ConnectContext connectContext, QueryDumpInfo replayDumpInfo) throws Exception {
        String replaySql = initMockEnv(connectContext, replayDumpInfo);
        replaySql = LogUtil.removeLineSeparator(replaySql);
        return replaySql;
    }

    public static Pair<String, ExecPlan> replaySql(ConnectContext connectContext, String sql) throws Exception {
        StatementBase statementBase;
        try (Timer st = Tracers.watchScope("Parse")) {
            statementBase = com.starrocks.sql.parser.SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
            if (statementBase instanceof QueryStatement) {
                replaceTableCatalogName(statementBase);
            }
        }

        com.starrocks.sql.analyzer.Analyzer.analyze(statementBase, connectContext);
        rejectUncapturedAIProviders(statementBase);

        if (statementBase instanceof QueryStatement) {
            return getQueryExecPlan((QueryStatement) statementBase, connectContext);
        } else if (statementBase instanceof InsertStmt) {
            return getInsertExecPlan((InsertStmt) statementBase, connectContext);
        } else {
            Preconditions.checkState(false, "Do not support the statement");
            return null;
        }
    }

    public static void tearDownTestDump() {
        tearMockEnv();
    }

    private static void rejectUncapturedAIProviders(StatementBase statement) {
        if (!ResolvedAIFunctionDetector.findAll(statement).isEmpty()) {
            throw new SemanticException("Query dump replay does not support AI providers");
        }
    }

    public static ExecPlan getPlanFragmentFromQueryDump(ConnectContext connectContext, QueryDumpInfo dumpInfo)
            throws Exception {
        String q = initMockEnv(connectContext, dumpInfo);
        try {
            // Dumps do not capture AI model metadata. Never resolve an uncaptured dependency from live state.
            StatementBase statement = parseStmtWithNewParser(q, connectContext);
            rejectUncapturedAIProviders(statement);
            return UtFrameUtils.getPlanAndFragment(connectContext, q).second;
        } finally {
            tearMockEnv();
        }
    }

    public static Pair<String, ExecPlan> getNewPlanAndFragmentFromDump(ConnectContext connectContext,
                                                                       QueryDumpInfo replayDumpInfo) throws Exception {
        Map<String, Database> dbs = null;
        String prevCatalog = connectContext.getCurrentCatalog();
        String prevDb = connectContext.getDatabase();

        try {
            String replaySql = LogUtil.removeLineSeparator(initMockEnv(connectContext, replayDumpInfo));
            if (REPLAY_DELTA_CATALOGS.isEmpty()) {
                useDumpedExternalDatabase(connectContext, replayDumpInfo);
            }
            StatementBase statementBase;
            try (Timer st = Tracers.watchScope("Parse")) {
                statementBase = com.starrocks.sql.parser.SqlParser.parse(replaySql,
                        connectContext.getSessionVariable()).get(0);
                if (statementBase instanceof QueryStatement) {
                    replaceTableCatalogName(statementBase);
                }
            }

            try (Timer st1 = Tracers.watchScope("Analyze")) {
                com.starrocks.sql.analyzer.Analyzer.analyze(statementBase, connectContext);
            }

            rejectUncapturedAIProviders(statementBase);
            dbs = AnalyzerUtils.collectAllDatabase(connectContext, statementBase);
            lock(dbs);

            if (statementBase instanceof QueryStatement) {
                return getQueryExecPlan((QueryStatement) statementBase, connectContext);
            } else if (statementBase instanceof InsertStmt) {
                return getInsertExecPlan((InsertStmt) statementBase, connectContext);
            } else {
                Preconditions.checkState(false, "Do not support the statement:" + statementBase);
                return null;
            }
        } finally {
            unLock(dbs);
            connectContext.setCurrentCatalog(prevCatalog);
            connectContext.setDatabase(prevDb);
            tearMockEnv();
            StarRocksTestBase.unRegisterTrace(connectContext);
        }
    }

    private static void replaceTableCatalogName(StatementBase statementBase) {
        List<TableRelation> tableRelations = AnalyzerUtils.collectTableRelations(statementBase);
        for (TableRelation tableRelation : tableRelations) {
            if (tableRelation.getName().getCatalog() != null) {
                String catalogName = tableRelation.getName().getCatalog();
                // A modern external-catalog dump references tables by their real catalog name, which
                // registerReplayExternalCatalogTables has already created as a real catalog. Leave those
                // alone; only bare resource names (legacy resource-mapping dumps, catalog not registered)
                // are rewritten to their resource-mapping catalog.
                if (GlobalStateMgr.getCurrentState().getCatalogMgr().catalogExists(catalogName)) {
                    continue;
                }
                tableRelation.getName().setCatalog(
                        CatalogMgr.ResourceMappingCatalog.getResourceMappingCatalogName(catalogName, "hive"));
            }
        }
    }

    // A dump captured with /api/query_dump?db=<catalog>.<db> keeps the query text as written, so its external tables
    // may be referenced unqualified, but the dump does not record that current catalog/db and replay would resolve
    // them in whatever database initMockEnv used last. When every dumped external table lives in one catalog.db
    // (external_table_catalog), replay in that catalog.db, as QueryDumper did when it captured the dump.
    private static void useDumpedExternalDatabase(ConnectContext connectContext, QueryDumpInfo replayDumpInfo) {
        Set<String> catalogDbs = new HashSet<>();
        for (Map.Entry<String, String> entry : replayDumpInfo.getExternalTableCatalogMap().entrySet()) {
            int dot = entry.getKey().indexOf('.');
            if (dot > 0) {
                catalogDbs.add(entry.getValue() + "." + entry.getKey().substring(0, dot));
            }
        }
        if (catalogDbs.size() != 1) {
            return;
        }
        String catalogDb = catalogDbs.iterator().next();
        int dot = catalogDb.indexOf('.');
        connectContext.setCurrentCatalog(catalogDb.substring(0, dot));
        connectContext.setDatabase(catalogDb.substring(dot + 1));
    }

    private static String getThriftString(List<PlanFragment> fragments) {
        StringBuilder str = new StringBuilder();
        for (int i = 0; i < fragments.size(); ++i) {
            if (i > 0) {
                // a blank line between plan fragments
                str.append("\n");
            }
            str.append(fragments.get(i).toThrift());
        }
        return str.toString();
    }

    public static String getFragmentPlan(ConnectContext connectContext, String sql) throws Exception {
        return getPlanAndFragment(connectContext, sql).second.getExplainString(TExplainLevel.NORMAL);
    }

    public static String getVerboseFragmentPlan(ConnectContext connectContext, String sql) throws Exception {
        return getPlanAndFragment(connectContext, sql).second.getExplainString(TExplainLevel.VERBOSE);
    }

    public static String getPlanThriftString(ConnectContext ctx, String queryStr) throws Exception {
        return UtFrameUtils.getThriftString(UtFrameUtils.getPlanAndFragment(ctx, queryStr).second.getFragments());
    }

    public static String getThriftDescTbl(ConnectContext ctx, String queryStr) throws Exception {
        Pair<String, ExecPlan> pair = UtFrameUtils.getPlanAndFragment(ctx, queryStr);
        return pair.second.getDescTbl().toThrift().toString();
    }

    // Lock all database before analyze
    private static void lock(Map<String, Database> dbs) {
        if (dbs == null) {
            return;
        }
        for (Database db : dbs.values()) {
            Locker locker = new Locker();
            locker.lockDatabase(db.getId(), LockType.READ);
        }
    }

    // unLock all database after analyze
    private static void unLock(Map<String, Database> dbs) {
        if (dbs == null) {
            return;
        }
        for (Database db : dbs.values()) {
            Locker locker = new Locker();
            locker.unLockDatabase(db.getId(), LockType.READ);
        }
    }

    public static void setUpForPersistTest() {
        PseudoJournalReplayer.setUp();
    }

    public static void tearDownForPersisTest() {
        PseudoJournalReplayer.tearDown();
    }

    /**
     * pseudo image is used to test if image is wrote correctly.
     */
    public static class PseudoImage {
        private DataOutputBuffer buffer;
        private ImageWriter imageWriter;
        private static final int OUTPUT_BUFFER_INIT_SIZE = 128;

        public PseudoImage() throws IOException {
            buffer = new DataOutputBuffer(OUTPUT_BUFFER_INIT_SIZE);
            imageWriter = new ImageWriter("", 0);
            imageWriter.setOutputStream(buffer);
        }

        public DataOutputStream getDataOutputStream() {
            return buffer;
        }

        public ImageWriter getImageWriter() {
            return imageWriter;
        }

        /**
         * this can be called multiple times to restore from a snapshot
         */
        public DataInputStream getDataInputStream() throws IOException {
            return new DataInputStream(new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength()));
        }

        public SRMetaBlockReader getMetaBlockReader() throws IOException {
            JsonReader jsonReader = new JsonReader(new InputStreamReader(new ByteArrayInputStream(buffer.getData(),
                    0, buffer.getLength())));
            return new SRMetaBlockReaderV2(jsonReader);
        }

        public JsonReader getJsonReader() throws IOException {
            return new JsonReader(new InputStreamReader(new ByteArrayInputStream(buffer.getData(),
                    0, buffer.getLength())));
        }
    }

    /**
     * pseudo journal replayer is used to test if replayed correctly
     */
    public static class PseudoJournalReplayer {
        // master journal queue
        private static BlockingQueue<JournalTask> masterJournalQueue =
                new ArrayBlockingQueue<>(Config.metadata_journal_queue_size);
        // follower journal queue
        private static BlockingQueue<JournalTask> followerJournalQueue =
                new ArrayBlockingQueue<>(Config.metadata_journal_queue_size);
        // constantly move master journal to follower and mark succeed
        private static Thread fakeJournalWriter = null;

        protected static synchronized void setUp() {
            assert (fakeJournalWriter == null);
            GlobalStateMgr.getCurrentState().setEditLog(new EditLog(masterJournalQueue));
            GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.LEADER);
            // A really-activated leader has leader-work admission open (publishLeaderLease does it);
            // tests on this harness enqueue BE agent tasks and rely on that.
            GlobalStateMgr.getCurrentState().openLeaderWorkAdmissionForTest();

            // simulate the process of master journal synchronizing to the follower
            fakeJournalWriter = new Thread(new Runnable() {
                @Override
                public void run() {
                    while (true) {
                        try {
                            JournalTask journalTask = masterJournalQueue.take();
                            followerJournalQueue.put(journalTask);
                            journalTask.markSucceed();
                        } catch (InterruptedException e) {
                            System.err.println("fakeJournalWriter got an InterruptedException and exit!");
                            break;
                        }
                    }
                }
            });
            fakeJournalWriter.start();
        }

        /**
         * if you want to replay just a few log, please call this before master operate
         */
        public static synchronized void resetFollowerJournalQueue() throws InterruptedException {
            assert (followerJournalQueue != null);
            followerJournalQueue.clear();
        }

        public static synchronized Writable replayNextJournal(short expectCode) throws Exception {
            assert (followerJournalQueue != null);
            while (true) {
                if (followerJournalQueue.isEmpty()) {
                    throw new Exception("cannot replay next journal because queue is empty!");
                }
                DataOutputBuffer buffer = followerJournalQueue.take().getBuffer();
                DataInputStream dis =
                        new DataInputStream(new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength()));
                try {
                    short opCode = dis.readShort();
                    JournalEntity je = new JournalEntity(opCode, EditLogDeserializer.deserialize(opCode, dis));
                    if (je.opCode() == expectCode) {
                        return je.data();
                    } else {
                        System.err.println("ignore irrelevant journal id " + je.opCode());
                    }
                } finally {
                    dis.close();
                }
            }
        }

        /**
         * Removes every record queued for the follower and returns them deserialized, in journal order.
         */
        public static synchronized List<JournalEntity> drainFollowerJournal() throws InterruptedException, IOException {
            assert (followerJournalQueue != null);
            List<JournalEntity> entities = new ArrayList<>();
            while (!followerJournalQueue.isEmpty()) {
                DataOutputBuffer buffer = followerJournalQueue.take().getBuffer();
                try (DataInputStream dis = new DataInputStream(
                        new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength()))) {
                    short opCode = dis.readShort();
                    entities.add(new JournalEntity(opCode, EditLogDeserializer.deserialize(opCode, dis)));
                }
            }
            return entities;
        }

        public static synchronized void replayJournalToEnd() throws InterruptedException, IOException {
            int count = followerJournalQueue.size();
            while (!followerJournalQueue.isEmpty()) {
                DataOutputBuffer buffer = followerJournalQueue.take().getBuffer();
                JournalEntity je = new JournalEntity(OperationType.OP_INVALID, null);
                try (DataInputStream dis = new DataInputStream(
                        new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength()))) {

                    short opCode = dis.readShort();
                    je = new JournalEntity(opCode, EditLogDeserializer.deserialize(opCode, dis));
                    GlobalStateMgr.getCurrentState().getEditLog().loadJournal(GlobalStateMgr.getCurrentState(), je);
                    // System.out.println("replayed journal type: " + je.getOpCode());
                } catch (JournalInconsistentException e) {
                    System.err.println("load journal failed, type: " + je.opCode() + " , error: " + e.getMessage());
                    e.printStackTrace();
                    Assertions.fail();
                }
            }
            System.out.println("replayed " + count + " journal(s) from begin to end");
        }

        protected static synchronized void tearDown() {
            if (fakeJournalWriter != null) {
                try {
                    fakeJournalWriter.interrupt();
                    fakeJournalWriter.join();
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
                fakeJournalWriter = null;
            }
            masterJournalQueue.clear();
            followerJournalQueue.clear();
        }
    }

    public static ConnectContext initCtxForNewPrivilege(UserIdentity userIdentity) throws Exception {
        ConnectContext ctx = new ConnectContext(null);
        ctx.setCurrentUserIdentity(userIdentity);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(userIdentity.getUser());
        ctx.setQueryId(UUIDUtil.genUUID());
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        ctx.setGlobalStateMgr(globalStateMgr);
        ctx.setThreadLocalInfo();
        ctx.setDumpInfo(new MockDumpInfo());
        return ctx;
    }

    public static boolean matchPlanWithoutId(String expect, String actual) {
        String trimedExpect = expect.replaceAll("\\d+:\\s*", "")
                .replaceAll("\\[\\d+,", "[")
                .replaceAll("<slot \\d+>", "<slot>");
        String trimedActual = actual.replaceAll("\\d+:\\s*", "")
                .replaceAll("\\[\\d+,", "[")
                .replaceAll("<slot \\d+>", "<slot>");
        boolean ret = trimedActual.contains(trimedExpect);
        if (!ret) {
            System.out.println("trimedExpect:");
            System.out.println(trimedExpect);
            System.out.println("trimedActual:");
            System.out.println(trimedActual);
        }
        return ret;
    }

    public static void setPartitionVersion(Partition partition, long version) {
        partition.getDefaultPhysicalPartition().setVisibleVersion(version, System.currentTimeMillis());
        partition.getDefaultPhysicalPartition().setDataVersion(version);
        MaterializedIndex baseIndex = partition.getDefaultPhysicalPartition().getLatestBaseIndex();
        List<Tablet> tablets = baseIndex.getTablets();
        for (Tablet tablet : tablets) {
            List<Replica> replicas = ((LocalTablet) tablet).getImmutableReplicas();
            for (Replica replica : replicas) {
                replica.updateVersionInfo(version, -1, version);
            }
        }
    }

    public static void mockLogicalScanIsEmptyOutputRows(boolean expect) {
        new MockUp<LogicalOlapScanOperator>() {
            /**
             * {@link LogicalOlapScanOperator#isEmptyOutputRows()}
             */
            @Mock
            public boolean isEmptyOutputRows() {
                return expect;
            }
        };
    }

    public static void mockTimelinessForAsyncMVTest(ConnectContext connectContext) {
        new MockUp<MvRefreshArbiter>() {
            /**
             * {@link MvRefreshArbiter#getMVTimelinessUpdateInfo(MaterializedView,
             * com.starrocks.catalog.mv.MVTimelinessArbiter.QueryRewriteParams)}
             */
            @Mock
            public MvUpdateInfo getMVTimelinessUpdateInfo(MaterializedView mv,
                                                          MVTimelinessArbiter.QueryRewriteParams queryRewriteParams) {
                return MvUpdateInfo.noRefresh(mv);
            }
        };

        new MockUp<UtFrameUtils>() {
            /**
             * {@link UtFrameUtils#isPrintPlanTableNames()}
             */
            @Mock
            boolean isPrintPlanTableNames() {
                return true;
            }
        };
    }

    public static void setDefaultConfigForAsyncMVTest(ConnectContext connectContext) {
        Config.dynamic_partition_check_interval_seconds = 10;
        Config.bdbje_heartbeat_timeout_second = 60;
        Config.bdbje_replica_ack_timeout_second = 60;
        Config.bdbje_lock_timeout_second = 60;

        // set some parameters to speedup test
        Config.tablet_sched_checker_interval_seconds = 1;
        Config.tablet_sched_repair_delay_factor_second = 1;
        Config.enable_new_publish_mechanism = true;
        Config.alter_scheduler_interval_millisecond = 100;

        // Use sync analyze
        Config.mv_auto_analyze_async = false;

        // Default REFRESH DEFERRED
        Config.default_mv_refresh_immediate = false;
        // default replication num: 1
        Config.default_replication_num = 1;

        // build a small cache for test
        Config.mv_plan_cache_max_size = 10;

        // Since Config.default_mv_refresh_partition_num is set to 1 by default, if not set to -1 in FE UTs,
        // task run will only refresh 1 partition and will produce wrong result.
        Config.default_mv_partition_refresh_number = -1;

        // Enable mv refresh fail on filter data in test
        Config.mv_refresh_fail_on_filter_data = true;

        // Enable mv rewrite in mv refresh by default
        Config.enable_mv_refresh_query_rewrite = true;

        Config.enable_materialized_view_external_table_precise_refresh = false;

        FeConstants.enablePruneEmptyOutputScan = false;
        FeConstants.runningUnitTest = true;
        Config.mv_refresh_default_planner_optimize_timeout = 300 * 1000; // 5min

        if (connectContext != null) {
            connectContext.getSessionVariable().setOptimizerExecuteTimeout(120 * 1000);
            connectContext.getSessionVariable().setOptimizerMaterializedViewTimeLimitMillis(120 * 1000);

            connectContext.getSessionVariable().setEnableShortCircuit(false);
            connectContext.getSessionVariable().setEnableQueryCache(false);
            connectContext.getSessionVariable().setEnableLocalShuffleAgg(true);
            connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
            connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(false);

            // Disable text based rewrite by default.
            connectContext.getSessionVariable().setEnableMaterializedViewTextMatchRewrite(false);
            connectContext.getSessionVariable().setTraceLogLevel(10);
            connectContext.getSessionVariable().setEnableSingleNodeSchedule(false);
            // Also disable SingleNodeSchedule in the global default session variable
            // This ensures that any new ConnectContext created (e.g., by TaskRun) will inherit this setting
            GlobalStateMgr.getCurrentState().getVariableMgr().getDefaultSessionVariable()
                    .setEnableSingleNodeSchedule(false);
        }

        new MockUp<PlanTestBase>() {
            /**
             * {@link com.starrocks.sql.plan.PlanTestNoneDBBase#isIgnoreExplicitColRefIds()}
             */
            @Mock
            boolean isIgnoreExplicitColRefIds() {
                return true;
            }
        };

        mockDML();
    }

    public static void mockQueryExecute(Runnable runnable) {
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() throws Exception {
                runnable.run();
            }
        };
    }

    public static void mockEnableQueryContextCache() {
        new MockUp<QueryMaterializationContext>() {
            @Mock
            public boolean isEnableQueryContextCache() {
                return true;
            }
        };
    }

    public static void mockDML() {
        new MockUp<StmtExecutor>() {
            /**
             * {@link StmtExecutor#handleDMLStmt(ExecPlan, DmlStmt)}
             */
            @Mock
            public void handleDMLStmt(ExecPlan execPlan, DmlStmt stmt) throws Exception {
                if (stmt instanceof InsertStmt) {
                    InsertStmt insertStmt = (InsertStmt) stmt;
                    TableName tableName = com.starrocks.catalog.TableName.fromTableRef(insertStmt.getTableRef());
                    Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(tableName.getDb(), tableName.getTbl());
                    if (table instanceof OlapTable) {
                        OlapTable tbl = (OlapTable) table;
                        for (Long partitionId : insertStmt.getTargetPartitionIds()) {
                            Partition partition = tbl.getPartition(partitionId);
                            setPartitionVersion(partition, partition.getDefaultPhysicalPartition().getVisibleVersion() + 1);
                        }
                    }
                } else if (stmt instanceof DeleteStmt) {
                    DeleteStmt delete = (DeleteStmt) stmt;
                    TableName tableName = com.starrocks.catalog.TableName.fromTableRef(delete.getTableRef());
                    Table table = GlobalStateMgr.getCurrentState().getLocalMetastore()
                            .getTable(tableName.getDb(), tableName.getTbl());
                    if (table instanceof OlapTable) {
                        ((OlapTable) table).setHasDelete();
                    }
                }
            }
        };
    }

    private static void processQueryScopeHint(StatementBase parsedStmt, ConnectContext context) throws DdlException {
        SessionVariable clonedSessionVariable = null;
        Map<String, UserVariable> userVariablesFromHint = Maps.newHashMap();
        for (HintNode hint : parsedStmt.getAllQueryScopeHints()) {
            if (hint instanceof SetVarHint) {
                if (clonedSessionVariable == null) {
                    clonedSessionVariable = (SessionVariable) context.getSessionVariable().clone();
                }
                for (Map.Entry<String, String> entry : hint.getValue().entrySet()) {
                    GlobalStateMgr.getCurrentState().getVariableMgr().setSystemVariable(clonedSessionVariable,
                            new SystemVariable(entry.getKey(), new StringLiteral(entry.getValue())), true);
                }
            } else if (hint instanceof UserVariableHint) {
                UserVariableHint userVariableHint = (UserVariableHint) hint;
                for (Map.Entry<String, UserVariable> entry : userVariableHint.getUserVariables().entrySet()) {
                    SetStmtAnalyzer.analyzeUserVariable(entry.getValue());
                    if (entry.getValue().getEvaluatedExpression() == null) {
                        entry.getValue().setEvaluatedExpression(new StringLiteral("MOCK_HINT_VALUE"));
                    }
                    userVariablesFromHint.put(entry.getKey(), entry.getValue());
                }

            }
        }

        if (clonedSessionVariable != null) {
            context.setSessionVariable(clonedSessionVariable);
        }
        context.getUserVariables().putAll(userVariablesFromHint);
    }

    private static void clearQueryScopeHintContext(ConnectContext context, SessionVariable sessionVariableBackup) {
        context.setSessionVariable(sessionVariableBackup);
        Iterator<Map.Entry<String, UserVariable>> iterator = context.getUserVariables().entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, UserVariable> entry = iterator.next();
            if (entry.getValue().isFromHint()) {
                iterator.remove();
            }
        }
        // Reset compute resource to avoid leaking a stale warehouse binding from query-scope hints.
        context.resetComputeResource();
    }

    /***
     * Get the OptExpression of the query which is only optimized by rbo only.
     */
    public static OptExpression getQueryOptExpression(ConnectContext connectContext,
                                                      String query) {
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        QueryStatement statement = null;
        try {
            statement = (QueryStatement) UtFrameUtils.parseStmtWithNewParser(query, connectContext);
        } catch (Exception e) {
            Assertions.fail("Parse query failed:" + DebugUtil.getStackTrace(e));
        }
        LogicalPlan logicalPlan = UtFrameUtils.getQueryLogicalPlan(connectContext, columnRefFactory, statement);
        OptimizerOptions optimizerOptions = new OptimizerOptions(OptimizerOptions.OptimizerStrategy.RULE_BASED);
        OptExpression optExpression = UtFrameUtils.getQueryOptExpression(connectContext, columnRefFactory,
                logicalPlan, optimizerOptions);
        return optExpression;
    }

    /**
     * Get the scan operators of the query which is only optimized by rbo only.
     */
    public static List<LogicalScanOperator> getQueryScanOperators(ConnectContext connectContext,
                                                                  String query) {
        OptExpression optExpression = getQueryOptExpression(connectContext, query);
        Assertions.assertNotNull(optExpression);
        List<LogicalScanOperator> scanOperators = MvUtils.getScanOperator(optExpression);
        return scanOperators;
    }

    public static void stopBackgroundSchemaChangeHandler(long timeoutMs) throws Exception {
        SchemaChangeHandler schemaChangeHandler = GlobalStateMgr.getCurrentState().getAlterJobMgr().getSchemaChangeHandler();
        // This UT helper only stops the background schema-change loop so tests can drive
        // schema-change jobs manually via setStop(), then waits for the worker to exit.
        schemaChangeHandler.setStop();
        long endTime = System.currentTimeMillis() + timeoutMs;
        while (schemaChangeHandler.isRunning()) {
            if (System.currentTimeMillis() > endTime) {
                throw new TimeoutException(String.format("failed to stop SchemaChangeHandler after %s ms", timeoutMs));
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                throw new Exception("stopping SchemaChangeHandler is interrupted");
            }
        }
        // setStop() drives the LeaderDaemon worker through onStopped(), which shuts the executor down as
        // part of the demotion cleanup. Rebuild it so tests can keep submitting AlterReplicaTasks while
        // driving jobs manually (the pre-LeaderDaemon setStop() left the executor alive).
        schemaChangeHandler.rebuildExecutorForTest();
    }
}
