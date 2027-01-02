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

package com.starrocks.service;

import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.starrocks.authentication.AuthCredentialKind;
import com.starrocks.authentication.AuthCredentials;
import com.starrocks.authentication.AuthenticationException;
import com.starrocks.authentication.AuthenticationHandler;
import com.starrocks.authentication.JWTAuthenticationProvider;
import com.starrocks.authentication.LDAPAuthProvider;
import com.starrocks.authentication.MockTokenUtils;
import com.starrocks.authentication.SecurityIntegration;
import com.starrocks.authentication.SimpleLDAPSecurityIntegration;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.ConfigBase;
import com.starrocks.common.DdlException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.PatternMatcher;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.http.rest.MetricsAction;
import com.starrocks.load.batchwrite.BatchWriteMgr;
import com.starrocks.load.batchwrite.RequestLoadResult;
import com.starrocks.load.batchwrite.TableId;
import com.starrocks.load.streamload.StreamLoadKvParams;
import com.starrocks.load.streamload.StreamLoadTask;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.MetricVisitor;
import com.starrocks.mysql.privilege.AuthPlugin;
import com.starrocks.planner.StreamLoadPlanner;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.QueryQueueManager;
import com.starrocks.qe.SessionVariable;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.sql.analyzer.AlterTableClauseAnalyzer;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.DropTableStmt;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.MVTaskType;
import com.starrocks.thrift.TAuthInfo;
import com.starrocks.thrift.TAuthenticateParams;
import com.starrocks.thrift.TBatchGetTableSchemaRequest;
import com.starrocks.thrift.TBatchGetTableSchemaResponse;
import com.starrocks.thrift.TBeginRemoteTxnRequest;
import com.starrocks.thrift.TBeginRemoteTxnResponse;
import com.starrocks.thrift.TColumnDef;
import com.starrocks.thrift.TCreatePartitionRequest;
import com.starrocks.thrift.TCreatePartitionResult;
import com.starrocks.thrift.TDescribeTableParams;
import com.starrocks.thrift.TDescribeTableResult;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TFeMetricsResult;
import com.starrocks.thrift.TFeResult;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.TGetDictQueryParamRequest;
import com.starrocks.thrift.TGetDictQueryParamResponse;
import com.starrocks.thrift.TGetLoadTxnStatusRequest;
import com.starrocks.thrift.TGetLoadTxnStatusResult;
import com.starrocks.thrift.TGetPartitionAccessTimesRequest;
import com.starrocks.thrift.TGetPartitionAccessTimesResponse;
import com.starrocks.thrift.TGetProfileRequest;
import com.starrocks.thrift.TGetProfileResponse;
import com.starrocks.thrift.TGetTableSchemaRequest;
import com.starrocks.thrift.TGetTableSchemaResponse;
import com.starrocks.thrift.TGetTablesInfoRequest;
import com.starrocks.thrift.TGetTablesInfoResponse;
import com.starrocks.thrift.TGetTablesParams;
import com.starrocks.thrift.TGetTablesResult;
import com.starrocks.thrift.TImmutablePartitionRequest;
import com.starrocks.thrift.TImmutablePartitionResult;
import com.starrocks.thrift.TListMaterializedViewStatusResult;
import com.starrocks.thrift.TListRecycleBinCatalogsInfo;
import com.starrocks.thrift.TListRecycleBinCatalogsParams;
import com.starrocks.thrift.TListRecycleBinCatalogsResult;
import com.starrocks.thrift.TListTableStatusResult;
import com.starrocks.thrift.TLoadInfo;
import com.starrocks.thrift.TLoadTxnBeginRequest;
import com.starrocks.thrift.TLoadTxnBeginResult;
import com.starrocks.thrift.TLoadTxnCommitRequest;
import com.starrocks.thrift.TLoadTxnCommitResult;
import com.starrocks.thrift.TLoadTxnRollbackRequest;
import com.starrocks.thrift.TLoadTxnRollbackResult;
import com.starrocks.thrift.TLoadType;
import com.starrocks.thrift.TMVMaintenanceTasks;
import com.starrocks.thrift.TMVReportEpochResponse;
import com.starrocks.thrift.TManualLoadTxnCommitAttachment;
import com.starrocks.thrift.TMergeCommitRequest;
import com.starrocks.thrift.TMergeCommitResult;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TPartitionAccessTimeTableRef;
import com.starrocks.thrift.TPartitionMeta;
import com.starrocks.thrift.TPartitionMetaRequest;
import com.starrocks.thrift.TPartitionMetaResponse;
import com.starrocks.thrift.TPlanFragmentExecParams;
import com.starrocks.thrift.TPrivilegeRequirement;
import com.starrocks.thrift.TRefreshConnectionsRequest;
import com.starrocks.thrift.TRefreshConnectionsResponse;
import com.starrocks.thrift.TRefreshTableRequest;
import com.starrocks.thrift.TRefreshTableResponse;
import com.starrocks.thrift.TResourceUsage;
import com.starrocks.thrift.TSetConfigRequest;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStreamLoadPutRequest;
import com.starrocks.thrift.TStreamLoadPutResult;
import com.starrocks.thrift.TTableInfo;
import com.starrocks.thrift.TTableStatus;
import com.starrocks.thrift.TTableType;
import com.starrocks.thrift.TTabletCommitInfo;
import com.starrocks.thrift.TTransactionStatus;
import com.starrocks.thrift.TTxnCommitAttachment;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TUpdateResourceUsageRequest;
import com.starrocks.thrift.TUserIdentity;
import com.starrocks.transaction.CommitRateExceededException;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionState.TxnCoordinator;
import com.starrocks.transaction.TransactionState.TxnSourceType;
import com.starrocks.transaction.TxnCommitAttachment;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.starrocks.load.streamload.StreamLoadHttpHeader.HTTP_BATCH_WRITE_ASYNC;
import static com.starrocks.load.streamload.StreamLoadHttpHeader.HTTP_BATCH_WRITE_INTERVAL_MS;
import static com.starrocks.load.streamload.StreamLoadHttpHeader.HTTP_BATCH_WRITE_PARALLEL;
import static com.starrocks.load.streamload.StreamLoadHttpHeader.HTTP_ENABLE_BATCH_WRITE;
import static com.starrocks.thrift.TFileType.FILE_STREAM;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;

public class FrontendServiceImplTest {
    @Mocked
    ExecuteEnv exeEnv;

    private TUpdateResourceUsageRequest genUpdateResourceUsageRequest(
                long backendId, int numRunningQueries, long memLimitBytes, long memUsedBytes, int cpuUsedPermille) {
        TResourceUsage usage = new TResourceUsage();
        usage.setNum_running_queries(numRunningQueries);
        usage.setMem_limit_bytes(memLimitBytes);
        usage.setMem_used_bytes(memUsedBytes);
        usage.setCpu_used_permille(cpuUsedPermille);

        TUpdateResourceUsageRequest request = new TUpdateResourceUsageRequest();
        request.setResource_usage(usage);
        request.setBackend_id(backendId);

        return request;
    }

    @Test
    public void testUpdateImmutablePartitionException() throws TException {
        new MockUp<FrontendServiceImpl>() {
            @Mock
            public synchronized TImmutablePartitionResult updateImmutablePartitionInternal(
                        TImmutablePartitionRequest request) {
                throw new RuntimeException("test");
            }
        };

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TImmutablePartitionRequest request = new TImmutablePartitionRequest();
        TImmutablePartitionResult partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.RUNTIME_ERROR);
    }

    @Test
    public void testRefreshTableInvalidateOnlyLoadsNothing() throws TException {
        List<String> invalidated = new ArrayList<>();
        new MockUp<MetadataMgr>() {
            @Mock
            public void invalidateCachedTable(String catalogName, String dbName, String tableName) {
                invalidated.add(catalogName + "." + dbName + "." + tableName);
            }
        };
        new MockUp<GlobalStateMgr>() {
            @Mock
            public void refreshExternalTable(ConnectContext context, TableName tableName, List<String> partitions) {
                Assertions.fail("an invalidate-only request must not refresh the table");
            }
        };

        TRefreshTableRequest request = new TRefreshTableRequest();
        request.setCatalog_name("c");
        request.setDb_name("d");
        request.setTable_name("t");
        request.setInvalidate_only(true);
        TRefreshTableResponse response = new FrontendServiceImpl(exeEnv).refreshTable(request);

        Assertions.assertEquals(TStatusCode.OK, response.getStatus().getStatus_code());
        Assertions.assertEquals(List.of("c.d.t"), invalidated);
    }

    @Test
    public void testMvReportIsCompatibilityNoOp() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TMVMaintenanceTasks request = new TMVMaintenanceTasks();
        request.setTask_type(MVTaskType.START_MAINTENANCE);

        TMVReportEpochResponse response = impl.mvReport(request);
        Assertions.assertNotNull(response);
    }

    @Test
    public void testGetFeMetrics() throws TException {
        // information_schema.fe_metrics is served over this RPC instead of scraping HTTP /metrics.
        // It returns the same JSON payload as /metrics?type=json with an OK status.
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TFeMetricsResult result = impl.getFeMetrics();
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
        Assertions.assertNotNull(result.getJson_metrics());
    }

    @Test
    public void testGetFeMetricsReturnsErrorStatusOnException() throws TException {
        // When metric collection throws, getFeMetrics must return an INTERNAL_ERROR status
        // (with an error message) instead of propagating the exception.
        new MockUp<MetricRepo>() {
            @Mock
            public String getMetric(MetricVisitor visitor, MetricsAction.RequestParams requestParams) {
                throw new RuntimeException("boom");
            }
        };

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TFeMetricsResult result = impl.getFeMetrics();
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatus_code());
        Assertions.assertFalse(result.getStatus().getError_msgs().isEmpty());
    }

    @Test
    public void testCheckAuthRejectsMissingCredentials() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        TFeResult nullRequestResult = impl.checkAuth(null);
        Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, nullRequestResult.getStatus().getStatus_code());

        TFeResult emptyRequestResult = impl.checkAuth(new TAuthenticateParams());
        Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, emptyRequestResult.getStatus().getStatus_code());

        TAuthenticateParams missingPasswordRequest = new TAuthenticateParams();
        missingPasswordRequest.setUser("root");
        TFeResult missingPasswordResult = impl.checkAuth(missingPasswordRequest);
        Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, missingPasswordResult.getStatus().getStatus_code());
    }

    private static TAuthenticateParams buildAuthParams(TPrivilegeRequirement priv) {
        TAuthenticateParams params = new TAuthenticateParams();
        params.setUser("ut_user");
        params.setPasswd("ut_pwd");
        if (priv != null) {
            params.setRequired_privilege(priv);
        }
        return params;
    }

    @Test
    public void testCheckAuth_None_validCredentials_succeeds() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        try (MockedStatic<AuthenticationHandler> mocked = mockStatic(AuthenticationHandler.class)) {
            mocked.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenReturn(UserIdentity.ROOT);

            TFeResult result = impl.checkAuth(buildAuthParams(null));
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
        }
    }

    @Test
    public void testCheckAuth_Operate_authorized_succeeds() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        try (MockedStatic<AuthenticationHandler> mockedAuth = mockStatic(AuthenticationHandler.class);
                MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            mockedAuth.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenReturn(UserIdentity.ROOT);
            // checkSystemAction is void; default mock = no-op (i.e. authorized)

            TFeResult result = impl.checkAuth(buildAuthParams(TPrivilegeRequirement.OPERATE));
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
            mockedAuthz.verify(
                    () -> Authorizer.checkSystemAction(any(ConnectContext.class), eq(PrivilegeType.OPERATE)));
        }
    }

    @Test
    public void testCheckAuth_Operate_denied_returnsNotAuthorized() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        try (MockedStatic<AuthenticationHandler> mockedAuth = mockStatic(AuthenticationHandler.class);
                MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            mockedAuth.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenReturn(UserIdentity.ROOT);
            mockedAuthz.when(() -> Authorizer.checkSystemAction(any(ConnectContext.class), eq(PrivilegeType.OPERATE)))
                    .thenThrow(new AccessDeniedException("internal denial reason — operator only"));

            TFeResult result = impl.checkAuth(buildAuthParams(TPrivilegeRequirement.OPERATE));
            Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, result.getStatus().getStatus_code());
            // The internal denial reason MUST NOT leak to the HTTP client; only a
            // generic "Access denied for user@host" is exposed.
            String errMsg = String.join(";", result.getStatus().getError_msgs());
            Assertions.assertFalse(errMsg.contains("internal denial reason"));
            Assertions.assertTrue(errMsg.startsWith("Access denied for"));
        }
    }

    @Test
    public void testCheckAuth_Node_authorized_succeeds() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        try (MockedStatic<AuthenticationHandler> mockedAuth = mockStatic(AuthenticationHandler.class);
                MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            mockedAuth.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenReturn(UserIdentity.ROOT);

            TFeResult result = impl.checkAuth(buildAuthParams(TPrivilegeRequirement.NODE));
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
            mockedAuthz.verify(
                    () -> Authorizer.checkSystemAction(any(ConnectContext.class), eq(PrivilegeType.NODE)));
        }
    }

    @Test
    public void testCheckAuth_Node_denied_returnsNotAuthorized() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        try (MockedStatic<AuthenticationHandler> mockedAuth = mockStatic(AuthenticationHandler.class);
                MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            mockedAuth.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenReturn(UserIdentity.ROOT);
            mockedAuthz.when(() -> Authorizer.checkSystemAction(any(ConnectContext.class), eq(PrivilegeType.NODE)))
                    .thenThrow(new AccessDeniedException("denied"));

            TFeResult result = impl.checkAuth(buildAuthParams(TPrivilegeRequirement.NODE));
            Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, result.getStatus().getStatus_code());
        }
    }

    @Test
    public void testCheckAuth_AuthenticationException_returnsNotAuthorized() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        try (MockedStatic<AuthenticationHandler> mocked = mockStatic(AuthenticationHandler.class)) {
            mocked.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenThrow(new AuthenticationException("wrong password"));

            TFeResult result = impl.checkAuth(buildAuthParams(TPrivilegeRequirement.OPERATE));
            Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, result.getStatus().getStatus_code());
        }
    }

    @Test
    public void testCheckAuth_nullRequiredPrivilege_returnsInternalError() throws TException {
        // A newer BE may send a thrift enum value this FE does not know.
        // TPrivilegeRequirement.findByValue would return null in the generated thrift
        // accessor, but isSetRequired_privilege() would still report true. Spy on a
        // real request to reproduce that combination and verify the pre-switch
        // null-guard rejects cleanly instead of throwing NPE on switch(null).
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TAuthenticateParams real = buildAuthParams(TPrivilegeRequirement.OPERATE);
        TAuthenticateParams spy = Mockito.spy(real);
        Mockito.doReturn(true).when(spy).isSetRequired_privilege();
        Mockito.doReturn(null).when(spy).getRequired_privilege();

        try (MockedStatic<AuthenticationHandler> mocked = mockStatic(AuthenticationHandler.class)) {
            mocked.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenReturn(UserIdentity.ROOT);

            TFeResult result = impl.checkAuth(spy);
            Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatus_code());
        }
    }

    @Test
    public void testCheckAuth_debugLogEnabled_doesNotCrash() throws TException {
        // Flip the FrontendServiceImpl logger to DEBUG so the isDebugEnabled() guard
        // fires and the LOG.debug(...) format call executes. Asserts the call doesn't
        // NPE when host / required_privilege are unset.
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        org.apache.logging.log4j.core.config.Configurator.setLevel(
                FrontendServiceImpl.class.getName(), org.apache.logging.log4j.Level.DEBUG);
        try (MockedStatic<AuthenticationHandler> mocked = mockStatic(AuthenticationHandler.class)) {
            mocked.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenReturn(UserIdentity.ROOT);
            TAuthenticateParams params = new TAuthenticateParams();
            params.setUser("ut_user");
            params.setPasswd("ut_pwd");
            // intentionally leave host + required_privilege unset to exercise the
            // ternaries in the debug log.
            TFeResult result = impl.checkAuth(params);
            Assertions.assertNotNull(result.getStatus());
        } finally {
            org.apache.logging.log4j.core.config.Configurator.setLevel(
                    FrontendServiceImpl.class.getName(), org.apache.logging.log4j.Level.INFO);
        }
    }

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.alter_scheduler_interval_millisecond = 100;
        Config.dynamic_partition_enable = true;
        Config.dynamic_partition_check_interval_seconds = 1;
        Config.enable_strict_storage_medium_check = false;
        Config.stream_load_max_txn_num_per_be = 5;
        UtFrameUtils.createMinStarRocksCluster();
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);

        starRocksAssert.withDatabase("test").useDatabase("test")
                    .withTable("CREATE TABLE site_access_auto (\n" +
                                "    event_day DATETIME NOT NULL,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "DISTRIBUTED BY RANDOM\n" +
                                "PROPERTIES(\n" +
                                "    \"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_exception (\n" +
                                "    event_day DATETIME NOT NULL,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "DISTRIBUTED BY RANDOM\n" +
                                "PROPERTIES(\n" +
                                "    \"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_empty (\n" +
                                "    event_day DATETIME NOT NULL,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY date_trunc('day', event_day)\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id)\n" +
                                "PROPERTIES(\n" +
                                "    \"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_border (\n" +
                                "    event_day DATETIME NOT NULL,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY date_trunc('day', event_day)\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id)\n" +
                                "PROPERTIES(\n" +
                                "    \"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_hour (\n" +
                                "    event_day DATETIME,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY date_trunc('hour', event_day)\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_multi_expr (\n" +
                                "    event_day DATETIME,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code)\n" +
                                "PARTITION BY site_id, date_trunc('day', event_day)\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id)\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_day (\n" +
                                "    event_day DATE,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY date_trunc('day', event_day) (\n" +
                                "START (\"2020-06-01\") END (\"2022-06-05\") EVERY (INTERVAL 1 day)\n" +
                                ")\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_month (\n" +
                                "    event_day DATE,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY date_trunc('month', event_day) (\n" +
                                ")\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE site_access_slice (\n" +
                                "    event_day datetime,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY time_slice(event_day, interval 5 day)\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                                "PROPERTIES(\"replication_num\" = \"1\");")
                    .withTable("CREATE TABLE site_access_list (\n" +
                                "    event_day DATE not null,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY (event_day) (\n" +
                                ")\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\"\n" +
                                ");")
                    .withTable("CREATE TABLE test_load (\n" +
                                "    id INT\n" +
                                ")\n" +
                                "DUPLICATE KEY(id)\n" +
                                "DISTRIBUTED BY HASH(id) BUCKETS 1\n" +
                                "PROPERTIES(\"replication_num\" = \"1\");")
                    .withView("create view v as select * from site_access_empty")
                    .withView("create view v1 as select current_role()")
                    .withView("create view v2 as select current_user()")
                    .withView("create view v3 as select database()")
                    .withView("create view v4 as select user()")
                    .withView("create view v5 as select CONNECTION_ID()")
                    .withView("create view v6 as select CATALOG()")

                    .withMaterializedView("create materialized view mv refresh async as select * from site_access_empty");
    }

    @AfterAll
    public static void tearDown() throws Exception {
        ConnectContext ctx = starRocksAssert.getCtx();
        String dropSQL = "drop table if exists site_access";
        String dropSQL2 = "drop table if exists site_access_2";
        try {
            DropTableStmt dropTableStmt = (DropTableStmt) UtFrameUtils.parseStmtWithNewParser(dropSQL, ctx);
            GlobalStateMgr.getCurrentState().getLocalMetastore().dropTable(dropTableStmt);
            DropTableStmt dropTableStmt2 = (DropTableStmt) UtFrameUtils.parseStmtWithNewParser(dropSQL2, ctx);
            GlobalStateMgr.getCurrentState().getLocalMetastore().dropTable(dropTableStmt2);
        } catch (Exception ex) {

        }
    }

    @Test
    public void testImmutablePartitionException() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "site_access_exception");
        List<Long> partitionIds = Lists.newArrayList();
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TImmutablePartitionRequest request = new TImmutablePartitionRequest();
        TImmutablePartitionResult partition = impl.updateImmutablePartition(request);
        Table t = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "v");

        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, partition.getStatus().getStatus_code());

        request.setDb_id(db.getId());
        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, partition.getStatus().getStatus_code());

        request.setTable_id(t.getId());
        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, partition.getStatus().getStatus_code());

        request.setTable_id(table.getId());
        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, partition.getStatus().getStatus_code());

        request.setPartition_ids(partitionIds);
        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());

        partitionIds.add(1L);
        request.setPartition_ids(partitionIds);
        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());

        partitionIds = table.getPhysicalPartitions().stream()
                    .map(PhysicalPartition::getId).collect(Collectors.toList());
        request.setPartition_ids(partitionIds);
        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
    }

    @Test
    public void testImmutablePartitionTransactionNotExist() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return null;
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "site_access_exception");

        TImmutablePartitionRequest request = new TImmutablePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_ids(Lists.newArrayList());

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TImmutablePartitionResult partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, partition.getStatus().getStatus_code());
        String errorMsg = partition.getStatus().getError_msgs().get(0);
        Assertions.assertTrue(errorMsg.contains("error: txn") && errorMsg.contains("does not exist"));
    }

    @Test
    public void testImmutablePartitionApi() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "site_access_auto");
        List<Long> partitionIds = table.getPhysicalPartitions().stream()
                    .map(PhysicalPartition::getId).collect(Collectors.toList());
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TImmutablePartitionRequest request = new TImmutablePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_ids(partitionIds);
        TImmutablePartitionResult partition = impl.updateImmutablePartition(request);

        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
        Assertions.assertEquals(2, table.getPhysicalPartitions().size());

        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
        Assertions.assertEquals(2, table.getPhysicalPartitions().size());

        partitionIds = table.getPhysicalPartitions().stream()
                    .map(PhysicalPartition::getId).collect(Collectors.toList());
        request.setPartition_ids(partitionIds);
        partition = impl.updateImmutablePartition(request);
        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
        Assertions.assertEquals(3, table.getPhysicalPartitions().size());
    }

    @Test
    public void testCreatePartitionApi() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_day");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.OK);
        Partition p19900424 = table.getPartition("p19900424");
        Assertions.assertNotNull(p19900424);

        partition = impl.createPartition(request);
        Assertions.assertEquals(1, partition.partitions.size());
    }

    @Test
    public void testCreatePartitionWithSchemaChange() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_day");
        ((OlapTable) table).setState(OlapTable.OlapTableState.SCHEMA_CHANGE);

        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
        ((OlapTable) table).setState(OlapTable.OlapTableState.NORMAL);
    }

    @Test
    public void testCreatePartitionWithRollup() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_day");
        ((OlapTable) table).setState(OlapTable.OlapTableState.ROLLUP);

        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, partition.getStatus().getStatus_code());
        ((OlapTable) table).setState(OlapTable.OlapTableState.NORMAL);
    }

    @Test
    public void testCreatePartitionExceedLimit() throws TException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_day");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);

        Config.thrift_server_max_worker_threads = 4;
        TCreatePartitionResult partition = impl.createPartition(request);
        Config.thrift_server_max_worker_threads = 4096;

        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.SERVICE_UNAVAILABLE);
    }

    @Test
    public void testCreatePartitionAlreadyFailed() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                TransactionState transactionState = new TransactionState();
                transactionState.setIsCreatePartitionFailed(true);
                return transactionState;
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_day");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);

        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.RUNTIME_ERROR);
        Assertions.assertTrue(partition.getStatus().getError_msgs().get(0).contains("already"));
    }

    @Test
    public void testConcurrentDynamicOverwritesGetTheirOwnTempPartitions() throws Exception {
        // An INSERT OVERWRITE with dynamic_overwrite loads into temporary partitions named txn<id>_<name> and swaps them
        // in by name when it commits. Concurrent overwrites of one partition must each get a temporary partition of
        // their own, the last commit winning. Handing the second one the first one's temporary partition would let its
        // commit swap that partition in while the first overwrite still loads into it.
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        String dbName = "test_temp_partition_txn";
        OlapTable table = createDayPartitionedTable(dbName);
        try {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

            TCreatePartitionResult first = impl.createPartition(createTempPartitionRequest(db, table, 1001L, "2026-01-10"));
            Assertions.assertEquals(TStatusCode.OK, first.getStatus().getStatus_code(), first.getStatus().toString());
            Partition firstTempPartition = table.getPartition("txn1001_p20260110", true);
            Assertions.assertNotNull(firstTempPartition);
            long firstTempPartitionId = firstTempPartition.getDefaultPhysicalPartition().getId();
            Assertions.assertEquals(List.of(firstTempPartitionId), returnedPartitionIds(first));

            // The same transaction asking again gets its own temporary partition back.
            TCreatePartitionResult again = impl.createPartition(createTempPartitionRequest(db, table, 1001L, "2026-01-10"));
            Assertions.assertEquals(TStatusCode.OK, again.getStatus().getStatus_code(), again.getStatus().toString());
            Assertions.assertEquals(List.of(firstTempPartitionId), returnedPartitionIds(again));

            // Another transaction overwriting the same day gets a temporary partition of its own, with the same range.
            TCreatePartitionResult second = impl.createPartition(createTempPartitionRequest(db, table, 1002L, "2026-01-10"));
            Assertions.assertFalse(returnedPartitionIds(second).contains(firstTempPartitionId),
                    "txn 1002 was handed the temporary partition of txn 1001: " + second);
            Assertions.assertEquals(TStatusCode.OK, second.getStatus().getStatus_code(), second.getStatus().toString());
            Partition secondTempPartition = table.getPartition("txn1002_p20260110", true);
            Assertions.assertNotNull(secondTempPartition);
            Assertions.assertEquals(List.of(secondTempPartition.getDefaultPhysicalPartition().getId()),
                    returnedPartitionIds(second));
            Assertions.assertSame(firstTempPartition, table.getPartition("txn1001_p20260110", true));
            RangePartitionInfo partitionInfo = (RangePartitionInfo) table.getPartitionInfo();
            Range<PartitionKey> dayRange = partitionInfo.getIdToRange(true).get(firstTempPartition.getId());
            Assertions.assertEquals(dayRange, partitionInfo.getIdToRange(true).get(secondTempPartition.getId()));
            Assertions.assertEquals(List.of(firstTempPartition.getId(), secondTempPartition.getId()),
                    partitionInfo.getSortedRangeMap(true).stream().map(Map.Entry::getKey).collect(Collectors.toList()));

            // A transaction overwriting another day is no conflict.
            TCreatePartitionResult otherDay =
                    impl.createPartition(createTempPartitionRequest(db, table, 1003L, "2026-01-11"));
            Assertions.assertEquals(TStatusCode.OK, otherDay.getStatus().getStatus_code(), otherDay.getStatus().toString());
            Partition otherDayTempPartition = table.getPartition("txn1003_p20260111", true);
            Assertions.assertNotNull(otherDayTempPartition);
            Assertions.assertEquals(List.of(otherDayTempPartition.getDefaultPhysicalPartition().getId()),
                    returnedPartitionIds(otherDay));

            // Commit 1002 first and 1001 last, swapping them in as InsertOverwriteJobRunner does: the last commit wins,
            // and the day is left with one formal partition while the other day's temporary partition stays indexed.
            for (String tempPartitionName : List.of("txn1002_p20260110", "txn1001_p20260110")) {
                try (AutoCloseableLock ignore = new AutoCloseableLock(new Locker(), db.getId(),
                        Lists.newArrayList(table.getId()), LockType.WRITE)) {
                    table.replaceMatchPartitions(db.getId(), List.of(tempPartitionName));
                }
            }
            Partition day = table.getPartition("p20260110");
            Assertions.assertNotNull(day);
            Assertions.assertEquals(firstTempPartition.getId(), day.getId());
            Assertions.assertNull(table.getPartition("txn1001_p20260110", true));
            Assertions.assertNull(table.getPartition("txn1002_p20260110", true));
            Assertions.assertEquals(List.of(firstTempPartition.getId()), partitionInfo.getIdToRange(false).entrySet().stream()
                    .filter(entry -> entry.getValue().equals(dayRange)).map(Map.Entry::getKey).collect(Collectors.toList()));
            Assertions.assertEquals(List.of(firstTempPartition.getId()), partitionInfo.getSortedRangeMap(false).stream()
                    .filter(entry -> entry.getValue().equals(dayRange)).map(Map.Entry::getKey).collect(Collectors.toList()));
            Assertions.assertEquals(List.of(otherDayTempPartition.getId()),
                    partitionInfo.getSortedRangeMap(true).stream().map(Map.Entry::getKey).collect(Collectors.toList()));
        } finally {
            starRocksAssert.dropDatabase(dbName);
        }
    }

    @Test
    public void testDynamicOverwriteKeepsItsTempPartitionWhenThePartitionIsRenamed() throws Exception {
        // A dynamic overwrite's temporary partition takes the name of the formal partition that holds its range. A strict
        // REPLACE PARTITION with use_temp_partition_name between two requests of one overwrite renames that partition,
        // so the second request comes with another name for the same range. It gets the overwrite's temporary
        // partition back: a second one would be swapped in next to the first at commit.
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        String dbName = "test_temp_partition_rename";
        OlapTable table = createDayPartitionedTable(dbName);
        try {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TCreatePartitionRequest formalRequest = createTempPartitionRequest(db, table, 3000L, "2026-01-20");
            formalRequest.setIs_temp(false);
            assertSucceeded(impl.createPartition(formalRequest));
            TCreatePartitionResult first =
                    assertSucceeded(impl.createPartition(createTempPartitionRequest(db, table, 3001L, "2026-01-20")));
            Partition tempPartition = table.getPartition("txn3001_p20260120", true);
            Assertions.assertNotNull(tempPartition);
            long tempPartitionId = tempPartition.getDefaultPhysicalPartition().getId();
            Assertions.assertEquals(List.of(tempPartitionId), returnedPartitionIds(first));

            // another overwrite's temporary partition of the day takes the day's place under its own name
            assertSucceeded(impl.createPartition(createTempPartitionRequest(db, table, 3002L, "2026-01-20")));
            replaceKeepingTempPartitionName(dbName, "p20260120", "txn3002_p20260120");
            Assertions.assertNull(table.getPartition("p20260120"));
            Assertions.assertNotNull(table.getPartition("txn3002_p20260120"));

            TCreatePartitionResult again =
                    assertSucceeded(impl.createPartition(createTempPartitionRequest(db, table, 3001L, "2026-01-20")));
            Assertions.assertEquals(List.of(tempPartitionId), returnedPartitionIds(again));
            Assertions.assertEquals(List.of("txn3001_p20260120"),
                    table.getTempPartitions().stream().map(Partition::getName).collect(Collectors.toList()));

            // That temporary partition still names the partition it was to replace, while another one holds the day
            // now, so the commit refuses to swap it in.
            DdlException e = Assertions.assertThrows(DdlException.class,
                    () -> table.checkReplaceMatchPartitions(List.of("txn3001_p20260120")));
            Assertions.assertTrue(e.getMessage().contains("overlaps partition txn3002_p20260120 "), e.getMessage());
        } finally {
            starRocksAssert.dropDatabase(dbName);
        }
    }

    @Test
    public void testDynamicOverwriteCommitRefusesTwoTempPartitionsOverOneRange() throws Exception {
        // Two requests of one overwrite that run at the same time as a rename of the formal partition holding their
        // range: the one parsed before the rename brings the old name, the other one the new name, and neither sees
        // the other's temporary partition when it is analyzed. Both are created over the day. The commit must not swap
        // both in, which would leave two formal partitions over the day.
        String dbName = "test_temp_partition_rename_race";
        OlapTable table = createDayPartitionedTable(dbName);
        try {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
            List<List<String>> day = List.of(List.of("2026-01-20"));
            addPartitions(db, table, AnalyzerUtils.getAddPartitionClauseFromPartitionValues(table, day, false, null));
            addPartitions(db, table, AnalyzerUtils.getAddPartitionClauseFromPartitionValues(table, day, true, "txn3002"));
            AddPartitionClause beforeRename =
                    AnalyzerUtils.getAddPartitionClauseFromPartitionValues(table, day, true, "txn3001");
            replaceKeepingTempPartitionName(dbName, "p20260120", "txn3002_p20260120");
            AddPartitionClause afterRename =
                    AnalyzerUtils.getAddPartitionClauseFromPartitionValues(table, day, true, "txn3001");
            new AlterTableClauseAnalyzer(table).analyze(connectContext, beforeRename);
            new AlterTableClauseAnalyzer(table).analyze(connectContext, afterRename);
            GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .addPartitions(connectContext, db, table.getName(), beforeRename);
            GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .addPartitions(connectContext, db, table.getName(), afterRename);
            List<String> tempPartitionNames = List.of("txn3001_p20260120", "txn3001_txn3002_p20260120");
            for (String tempPartitionName : tempPartitionNames) {
                Assertions.assertNotNull(table.getPartition(tempPartitionName, true), tempPartitionName);
            }

            DdlException e = Assertions.assertThrows(DdlException.class,
                    () -> table.checkReplaceMatchPartitions(tempPartitionNames));
            Assertions.assertTrue(e.getMessage().contains("temporary partition txn3001_txn3002_p20260120 "),
                    e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("overlaps temporary partition txn3001_p20260120 "),
                    e.getMessage());
        } finally {
            starRocksAssert.dropDatabase(dbName);
        }
    }

    // A table partitioned by day, in a database of its own.
    private static OlapTable createDayPartitionedTable(String dbName) throws Exception {
        starRocksAssert.withDatabase(dbName)
                .withTable("CREATE TABLE " + dbName + ".t (\n" +
                        "    event_day DATE,\n" +
                        "    site_id INT DEFAULT '10',\n" +
                        "    pv BIGINT DEFAULT '0'\n" +
                        ")\n" +
                        "DUPLICATE KEY(event_day, site_id)\n" +
                        "PARTITION BY date_trunc('day', event_day)\n" +
                        "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 1\n" +
                        "PROPERTIES (\"replication_num\" = \"1\");");
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbName, "t");
    }

    // A strict REPLACE PARTITION that keeps the temporary partition's name, which renames the partition it replaces.
    // The statement is analyzed once: analysis takes the properties out of it, so analyzing it again, as
    // StarRocksAssert.alterTable does, falls back to use_temp_partition_name = false.
    private static void replaceKeepingTempPartitionName(String dbName, String partitionName, String tempPartitionName)
            throws Exception {
        String sql = "ALTER TABLE " + dbName + ".t REPLACE PARTITION (" + partitionName + ") " +
                "WITH TEMPORARY PARTITION (" + tempPartitionName + ") " +
                "PROPERTIES (\"strict_range\" = \"true\", \"use_temp_partition_name\" = \"true\")";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(sql, connectContext), connectContext);
    }

    private static void addPartitions(Database db, OlapTable table, AddPartitionClause clause) throws Exception {
        new AlterTableClauseAnalyzer(table).analyze(connectContext, clause);
        GlobalStateMgr.getCurrentState().getLocalMetastore().addPartitions(connectContext, db, table.getName(), clause);
    }

    private static TCreatePartitionResult assertSucceeded(TCreatePartitionResult result) {
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code(), result.getStatus().toString());
        return result;
    }

    private static TCreatePartitionRequest createTempPartitionRequest(Database db, Table table, long txnId,
                                                                      String partitionValue) {
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setTxn_id(txnId);
        request.setIs_temp(true);
        List<List<String>> partitionValues = Lists.newArrayList();
        partitionValues.add(Lists.newArrayList(partitionValue));
        request.setPartition_values(partitionValues);
        return request;
    }

    private static List<Long> returnedPartitionIds(TCreatePartitionResult result) {
        if (!result.isSetPartitions()) {
            return List.of();
        }
        return result.getPartitions().stream().map(TOlapTablePartition::getId).collect(Collectors.toList());
    }

    @Test
    public void testLoadTxnBegin() throws Exception {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
        request.setLabel("test_label");
        request.setDb("test");
        request.setTbl("site_access_auto");
        request.setUser("root");
        request.setPasswd("");

        new MockUp<SessionVariable>() {
            @Mock
            public boolean isEnableLoadProfile() {
                return true;
            }
        };

        TLoadTxnBeginResult result = impl.loadTxnBegin(request);
        Assertions.assertEquals(result.getStatus().getStatus_code(), TStatusCode.OK);
    }

    // The transaction records the process of the backend that began it, so that FE can abort it when that process
    // has gone.
    @Test
    public void testLoadTxnBeginRecordsCoordinatorProcess() throws Exception {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
        request.setLabel("test_label_coordinator_process");
        request.setDb("test");
        request.setTbl("site_access_auto");
        request.setUser("root");
        request.setPasswd("");
        request.setBackend_id(10001L);
        request.setProcess_uid(new TUniqueId(7L, 8L));

        TLoadTxnBeginResult result = impl.loadTxnBegin(request);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
        long dbId = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId();
        GlobalTransactionMgr txnMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        try {
            TransactionState.TxnCoordinator coordinator =
                    txnMgr.getTransactionState(dbId, result.getTxnId()).getCoordinator();
            Assertions.assertEquals(TransactionState.TxnSourceType.BE, coordinator.sourceType);
            Assertions.assertEquals(10001L, coordinator.getBackendId());
            Assertions.assertEquals(new TUniqueId(7L, 8L), coordinator.getProcessUid());
        } finally {
            // The class caps the running stream load transactions of a backend.
            txnMgr.abortTransaction(dbId, result.getTxnId(), "test done");
        }
    }

    @Test
    public void testLoadTxnRequestsRejectLeaderDemoting() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader() {
                return true;
            }

            @Mock
            public boolean isLeaderWorkAdmissionOpen() {
                return false;
            }

            @Mock
            public boolean isLeaderDemoting() {
                return true;
            }
        };

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TLoadTxnBeginRequest beginRequest = new TLoadTxnBeginRequest();
        beginRequest.setLabel(UUID.randomUUID().toString());
        beginRequest.setDb("test");
        beginRequest.setTbl("site_access_auto");
        beginRequest.setUser("root");
        beginRequest.setPasswd("");
        assertLeaderDemotionRejected(impl.loadTxnBegin(beginRequest).getStatus());

        TLoadTxnCommitRequest commitRequest = new TLoadTxnCommitRequest();
        commitRequest.setDb("test");
        commitRequest.setTbl("site_access_auto");
        commitRequest.setTxnId(1001L);
        assertLeaderDemotionRejected(impl.loadTxnCommit(commitRequest).getStatus());
        assertLeaderDemotionRejected(impl.loadTxnPrepare(commitRequest).getStatus());

        TLoadTxnRollbackRequest rollbackRequest = new TLoadTxnRollbackRequest();
        rollbackRequest.setDb("test");
        rollbackRequest.setTbl("site_access_auto");
        rollbackRequest.setTxnId(1001L);
        assertLeaderDemotionRejected(impl.loadTxnRollback(rollbackRequest).getStatus());
    }

    private static void assertLeaderDemotionRejected(TStatus status) {
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, status.getStatus_code());
        Assertions.assertTrue(status.getError_msgs().get(0).contains("leader is demoting"));
    }

    @Test
    public void testCreatePartitionApiSlice() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_slice");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.OK);
        Partition p19900424 = table.getPartition("p19900424");
        Assertions.assertNotNull(p19900424);

        partition = impl.createPartition(request);
        Assertions.assertEquals(1, partition.partitions.size());
    }

    @Test
    public void testCreatePartitionApiMultiValues() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_day");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);
        List<String> values1 = Lists.newArrayList();
        partitionValues.add(values1);
        values1.add("1990-04-24");
        List<String> values2 = Lists.newArrayList();
        values2.add("1989-11-02");
        partitionValues.add(values2);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.OK);
        Partition p19891102 = table.getPartition("p19891102");
        Assertions.assertNotNull(p19891102);

        partition = impl.createPartition(request);
        Assertions.assertEquals(2, partition.partitions.size());
    }

    @Test
    public void testCreatePartitionApiMonth() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_month");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24");
        partitionValues.add(values);
        List<String> values1 = Lists.newArrayList();
        values1.add("1990-04-30");
        partitionValues.add(values1);
        List<String> values2 = Lists.newArrayList();
        values2.add("1990-04-01");
        partitionValues.add(values2);
        List<String> values3 = Lists.newArrayList();
        values3.add("1990-04-25");
        partitionValues.add(values3);
        List<String> values4 = Lists.newArrayList();
        values4.add("1989-11-02");
        partitionValues.add(values4);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
        Partition p199004 = table.getPartition("p199004");
        Assertions.assertNotNull(p199004);

        partition = impl.createPartition(request);
        Assertions.assertEquals(2, partition.partitions.size());
    }

    @Test
    public void testCreatePartitionApiBorder() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_border");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("NULL");
        partitionValues.add(values);
        List<String> values1 = Lists.newArrayList();
        values1.add("0000-01-01");
        partitionValues.add(values1);
        List<String> values2 = Lists.newArrayList();
        values2.add("9999-12-31");
        partitionValues.add(values2);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
        Partition p00000101 = table.getPartition("p00000101");
        Assertions.assertNotNull(p00000101);
        Partition p99991231 = table.getPartition("p99991231");
        Assertions.assertNotNull(p99991231);
        partition = impl.createPartition(request);
        Assertions.assertEquals(2, partition.partitions.size());
    }

    @Test
    public void testAutomaticPartitionLimitExceed() throws TException {
        Config.max_partition_number_per_table = 1;
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_slice");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1991-04-24");
        partitionValues.add(values);
        List<String> values2 = Lists.newArrayList();
        values2.add("1991-04-25");
        partitionValues.add(values2);
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.RUNTIME_ERROR);
        Assertions.assertTrue(partition.getStatus().getError_msgs().get(0).contains("max_partition_number_per_table"));
        Config.max_partition_number_per_table = 100000;
    }

    @Test
    public void testAutomaticPartitionPerLoadLimitExceed() throws TException {
        TransactionState state = new TransactionState();
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return state;
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_month");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1999-04-29");
        partitionValues.add(values);
        List<String> values2 = Lists.newArrayList();
        values2.add("1999-03-28");
        partitionValues.add(values2);
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);
        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());

        Config.max_partitions_in_one_batch = 1;

        partition = impl.createPartition(request);
        Assertions.assertEquals(partition.getStatus().getStatus_code(), TStatusCode.RUNTIME_ERROR);
        Assertions.assertTrue(partition.getStatus().getError_msgs().get(0).contains("max_partitions_in_one_batch"));

        Config.max_partitions_in_one_batch = 4096;
    }

    @Test
    public void testAutomaticPartitionFirstBatchOverLimitIsRejected() throws TException {
        // A brand-new transaction has not cached any partition yet, so the per-batch limit must be
        // evaluated against the partitions this request wants to create, not against the empty cache.
        TransactionState state = new TransactionState();
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return state;
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_month");
        List<List<String>> partitionValues = Lists.newArrayList();
        partitionValues.add(Lists.newArrayList("2035-07-01"));
        partitionValues.add(Lists.newArrayList("2035-08-01"));

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);

        int partitionNumBefore = ((OlapTable) table).getNumberOfPartitions();
        long originalLimit = Config.max_partitions_in_one_batch;
        try {
            Config.max_partitions_in_one_batch = 1;
            TCreatePartitionResult result = impl.createPartition(request);
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatus_code());
            Assertions.assertTrue(result.getStatus().getError_msgs().get(0).contains("max_partitions_in_one_batch"));
        } finally {
            Config.max_partitions_in_one_batch = originalLimit;
        }
        // nothing must have been created before the limit kicked in
        Assertions.assertEquals(partitionNumBefore, ((OlapTable) table).getNumberOfPartitions());
    }

    @Test
    public void testAutomaticPartitionReRequestOfCachedPartitionsIsNotDoubleCounted() throws TException {
        // Re-asking for partitions the same transaction already created must not be counted twice,
        // otherwise a retrying sink would be rejected once the cache alone reaches the limit.
        TransactionState state = new TransactionState();
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return state;
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_month");
        List<List<String>> partitionValues = Lists.newArrayList();
        partitionValues.add(Lists.newArrayList("2036-07-01"));
        partitionValues.add(Lists.newArrayList("2036-08-01"));

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);

        long originalLimit = Config.max_partitions_in_one_batch;
        try {
            Config.max_partitions_in_one_batch = 2;
            Assertions.assertEquals(TStatusCode.OK, impl.createPartition(request).getStatus().getStatus_code());
            // second call asks for exactly the two partitions already cached by this transaction
            Assertions.assertEquals(TStatusCode.OK, impl.createPartition(request).getStatus().getStatus_code());
        } finally {
            Config.max_partitions_in_one_batch = originalLimit;
        }
    }

    private TGetTablesParams buildListTableStatusParam() {
        TGetTablesParams request = new TGetTablesParams();
        request.setDb("test");
        TUserIdentity tUserIdentity = new TUserIdentity();
        tUserIdentity.setUsername("root");
        tUserIdentity.setHost("%");
        tUserIdentity.setIs_domain(false);
        request.setCurrent_user_ident(tUserIdentity);
        request.setType(TTableType.VIEW);

        return request;
    }

    @Test
    public void testGetTableNames() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TGetTablesParams params = new TGetTablesParams();
        params.setCatalog_name("default_catalog");
        params.setDb("test");
        TUserIdentity tUserIdentity = new TUserIdentity();
        tUserIdentity.setUsername("root");
        tUserIdentity.setHost("%");
        tUserIdentity.setIs_domain(false);
        params.setCurrent_user_ident(tUserIdentity);

        TGetTablesResult result = impl.getTableNames(params);
        Assertions.assertEquals(19, result.tables.size());
    }

    @Test
    public void testListTableStatus() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TListTableStatusResult result = impl.listTableStatus(buildListTableStatusParam());
        Assertions.assertEquals(7, result.tables.size());
    }

    @Test
    public void testListViewStatusWithBaseTableDropped() throws Exception {
        starRocksAssert.useDatabase("test")
                    .withTable("CREATE TABLE site_access_empty_for_view (\n" +
                                "    event_day DATETIME NOT NULL,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "PARTITION BY date_trunc('day', event_day)\n" +
                                "DISTRIBUTED BY HASH(event_day, site_id)\n" +
                                "PROPERTIES(\n" +
                                "    \"replication_num\" = \"1\"\n" +
                                ");");
        starRocksAssert.withView("create view test.view11 as select * from test.site_access_empty_for_view");
        // drop the base table referenced by test.view11
        starRocksAssert.dropTable("test.site_access_empty_for_view");
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TListTableStatusResult result = impl.listTableStatus(buildListTableStatusParam());
        System.out.println(result.tables.stream().map(TTableStatus::getName).collect(Collectors.toList()));
        Assertions.assertEquals(8, result.tables.size());
        starRocksAssert.dropView("test.view11");
    }

    @Test
    public void testCreatePartitionApiHour() throws TException {
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_hour");
        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-24 12:34:56");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);
        TCreatePartitionResult partition = impl.createPartition(request);

        Assertions.assertEquals(TStatusCode.OK, partition.getStatus().getStatus_code());
        Partition p1990042412 = table.getPartition("p1990042412");
        Assertions.assertNotNull(p1990042412);

        partition = impl.createPartition(request);
        Assertions.assertEquals(1, partition.partitions.size());
    }

    @Test
    public void testCreateEmptyPartition() {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_empty");
        Collection<Partition> partitions = table.getPartitions();
        Assertions.assertEquals(1, partitions.size());
        String name = partitions.iterator().next().getName();
        Assertions.assertEquals(ExpressionRangePartitionInfo.AUTOMATIC_SHADOW_PARTITION_NAME, name);
        Assertions.assertTrue(name.startsWith(ExpressionRangePartitionInfo.SHADOW_PARTITION_PREFIX));
    }

    @Test
    public void testCreateDateTruncForbidAutomaticTable() {
        assertThrows(AnalysisException.class, () -> {
            starRocksAssert.withDatabase("test2").useDatabase("test2")
                    .withTable("CREATE TABLE site_access_date_trunc_hour_date (\n" +
                            "    event_day DATE,\n" +
                            "    site_id INT DEFAULT '10',\n" +
                            "    city_code VARCHAR(100),\n" +
                            "    user_name VARCHAR(32) DEFAULT '',\n" +
                            "    pv BIGINT DEFAULT '0'\n" +
                            ")\n" +
                            "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                            "PARTITION BY date_trunc('hour', event_day)\n" +
                            "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                            "PROPERTIES(\"replication_num\" = \"1\");");
        });
    }

    @Test
    public void testUnsupportedAutomaticTableGranularityDoesNotMatch() {
        assertThrows(AnalysisException.class, () -> {
            starRocksAssert.withDatabase("test2").useDatabase("test2")
                    .withTable("CREATE TABLE site_access_granularity_does_not_match(\n" +
                            "    event_day DATE NOT NULL,\n" +
                            "    site_id INT DEFAULT '10',\n" +
                            "    city_code VARCHAR(100),\n" +
                            "    user_name VARCHAR(32) DEFAULT '',\n" +
                            "    pv BIGINT DEFAULT '0'\n" +
                            ") \n" +
                            "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                            "PARTITION BY date_trunc('month', event_day)(\n" +
                            "    START (\"2023-05-01\") END (\"2023-05-03\") EVERY (INTERVAL 1 day)\n" +
                            ")\n" +
                            "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                            "PROPERTIES(\n" +
                            "    \"partition_live_number\" = \"3\",\n" +
                            "    \"replication_num\" = \"1\"\n" +
                            ");");
        });
    }

    @Test
    public void testUnsupportedAutomaticTableGranularityDoesNotMatch2() {
        assertThrows(AnalysisException.class, () -> {
            starRocksAssert.withDatabase("test2").useDatabase("test2")
                    .withTable("CREATE TABLE site_access_granularity_does_not_match2(\n" +
                            "    event_day DATE NOT NULL,\n" +
                            "    site_id INT DEFAULT '10',\n" +
                            "    city_code VARCHAR(100),\n" +
                            "    user_name VARCHAR(32) DEFAULT '',\n" +
                            "    pv BIGINT DEFAULT '0'\n" +
                            ") \n" +
                            "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                            "PARTITION BY date_trunc('month', event_day)(\n" +
                            "   START (\"2022-05-01\") END (\"2022-05-03\") EVERY (INTERVAL 1 day),\n" +
                            "    START (\"2023-05-01\") END (\"2023-05-03\") EVERY (INTERVAL 1 day)\n" +
                            ")\n" +
                            "DISTRIBUTED BY HASH(event_day, site_id) BUCKETS 32\n" +
                            "PROPERTIES(\n" +
                            "    \"partition_live_number\" = \"3\",\n" +
                            "    \"replication_num\" = \"1\"\n" +
                            ");");
        });
    }

    @Test
    public void testGetTablesInfo() throws Exception {
        starRocksAssert.withDatabase("test_table").useDatabase("test_table")
                    .withTable("CREATE TABLE `t1` (\n" +
                                "  `k1` date NULL COMMENT \"\",\n" +
                                "  `v1` int(11) NULL COMMENT \"\",\n" +
                                "  `v2` int(11) NULL COMMENT \"\"\n" +
                                ") ENGINE=OLAP \n" +
                                "DUPLICATE KEY(`k1`)\n" +
                                "COMMENT \"OLAP\"\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"in_memory\" = \"false\",\n" +
                                "\"enable_persistent_index\" = \"true\",\n" +
                                "\"replicated_storage\" = \"true\",\n" +
                                "\"compression\" = \"LZ4\"\n" +
                                ")")
                    .withTable("CREATE TABLE `t2` (\n" +
                                "  `k1` date NULL COMMENT \"\",\n" +
                                "  `v1` int(11) NULL COMMENT \"\",\n" +
                                "  `v2` int(11) NULL COMMENT \"\"\n" +
                                ") ENGINE=OLAP \n" +
                                "DUPLICATE KEY(`k1`)\n" +
                                "COMMENT \"OLAP\"\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"in_memory\" = \"false\",\n" +
                                "\"enable_persistent_index\" = \"true\",\n" +
                                "\"replicated_storage\" = \"true\",\n" +
                                "\"compression\" = \"LZ4\"\n" +
                                ")");

        ConnectContext ctx = starRocksAssert.getCtx();
        String createUserSql = "create user test1";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(createUserSql, ctx), ctx);
        String grantSql = "GRANT SELECT ON TABLE test_table.t1 TO USER `test1`@`%`;";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(grantSql, ctx), ctx);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TGetTablesInfoRequest request = new TGetTablesInfoRequest();
        TAuthInfo authInfo = new TAuthInfo();
        TUserIdentity userIdentity = new TUserIdentity();
        userIdentity.setUsername("test1");
        userIdentity.setHost("%");
        userIdentity.setIs_domain(false);
        authInfo.setCurrent_user_ident(userIdentity);
        authInfo.setPattern("test_table");
        request.setAuth_info(authInfo);
        TGetTablesInfoResponse response = impl.getTablesInfo(request);
        List<TTableInfo> tablesInfos = response.getTables_infos();
        Assertions.assertEquals(1, tablesInfos.size());
        Assertions.assertEquals("t1", tablesInfos.get(0).getTable_name());
    }

    @Test
    public void testDefaultValueMeta() throws Exception {
        starRocksAssert.withDatabase("test_table").useDatabase("test_table")
                    .withTable("CREATE TABLE `test_default_value` (\n" +
                                "  `id` datetime NULL DEFAULT CURRENT_TIMESTAMP COMMENT \"\",\n" +
                                "  `value` int(11) NULL DEFAULT \"2\" COMMENT \"\"\n" +
                                ") ENGINE=OLAP \n" +
                                "DUPLICATE KEY(`id`, `value`)\n" +
                                "DISTRIBUTED BY RANDOM\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"in_memory\" = \"false\",\n" +
                                "\"enable_persistent_index\" = \"true\",\n" +
                                "\"replicated_storage\" = \"true\",\n" +
                                "\"compression\" = \"LZ4\"\n" +
                                ");");

        ConnectContext ctx = starRocksAssert.getCtx();
        String createUserSql = "create user test2";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(createUserSql, ctx), ctx);
        String grantSql = "GRANT SELECT ON TABLE test_table.test_default_value TO USER `test2`@`%`;";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(grantSql, ctx), ctx);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TDescribeTableParams request = new TDescribeTableParams();
        TUserIdentity userIdentity = new TUserIdentity();
        userIdentity.setUsername("test2");
        userIdentity.setHost("%");
        userIdentity.setIs_domain(false);
        request.setCurrent_user_ident(userIdentity);
        TDescribeTableResult response = impl.describeTable(request);
        List<TColumnDef> columnDefList = response.getColumns();
        List<TColumnDef> testDefaultValue = columnDefList.stream()
                    .filter(u -> u.getColumnDesc().getTableName().equalsIgnoreCase("test_default_value"))
                    .collect(Collectors.toList());
        Assertions.assertEquals(2, testDefaultValue.size());
        Assertions.assertEquals("CURRENT_TIMESTAMP", testDefaultValue.get(0).getColumnDesc().getColumnDefault());
        Assertions.assertEquals("2", testDefaultValue.get(1).getColumnDesc().getColumnDefault());
    }

    @Test
    public void testDescribeTableAndShowCreateTableExpressionPartition() throws Exception {
        // site_access_hour: PARTITION BY date_trunc - ExpressionRangePartitionInfo, no generated column in schema.
        // Verify DESC never shows __generated_partition_column_, SHOW CREATE TABLE shows partition expr.
        starRocksAssert.useDatabase("test");
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TDescribeTableParams request = new TDescribeTableParams();
        request.setDb("test");
        request.setTable_name("site_access_hour");
        TUserIdentity userIdentity = new TUserIdentity();
        userIdentity.setUsername("root");
        userIdentity.setHost("%");
        userIdentity.setIs_domain(false);
        request.setCurrent_user_ident(userIdentity);

        TDescribeTableResult response = impl.describeTable(request);
        List<String> columnNames = response.getColumns().stream()
                .map(c -> c.getColumnDesc().getColumnName())
                .collect(Collectors.toList());
        Assertions.assertFalse(columnNames.stream().anyMatch(
                        name -> name.startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)),
                "DESC should not contain expression partition generated columns: " + columnNames);
        Assertions.assertTrue(columnNames.contains("event_day"));

        // SHOW CREATE TABLE: show user-created form with partition expression, not generated column
        com.starrocks.sql.ast.ShowCreateTableStmt stmt =
                (com.starrocks.sql.ast.ShowCreateTableStmt) UtFrameUtils.parseStmtWithNewParser(
                        "show create table site_access_hour", connectContext);
        String createTableSql = GlobalStateMgr.getCurrentState().getShowExecutor().execute(stmt, connectContext)
                .getResultRows().get(0).get(1);
        Assertions.assertFalse(createTableSql.contains(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX),
                "SHOW CREATE TABLE should not contain internal generated partition columns: " + createTableSql);
        Assertions.assertTrue(createTableSql.contains("date_trunc"),
                "SHOW CREATE TABLE should show partition expression: " + createTableSql);
        Assertions.assertTrue(
                java.util.regex.Pattern.compile("PARTITION BY\\s+date_trunc\\s*\\([^)]*event_day[^)]*\\)")
                        .matcher(createTableSql).find(),
                "SHOW CREATE TABLE partition clause should explicitly use expression form: " + createTableSql);
    }

    @Test
    public void testDescribeTableHidesGeneratedPartitionColumnsMultiExpr() throws Exception {
        starRocksAssert.useDatabase("test");
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TDescribeTableParams request = new TDescribeTableParams();
        request.setDb("test");
        request.setTable_name("site_access_multi_expr");
        TUserIdentity userIdentity = new TUserIdentity();
        userIdentity.setUsername("root");
        userIdentity.setHost("%");
        userIdentity.setIs_domain(false);
        request.setCurrent_user_ident(userIdentity);

        TDescribeTableResult response = impl.describeTable(request);
        List<String> columnNames = response.getColumns().stream()
                .map(c -> c.getColumnDesc().getColumnName())
                .collect(Collectors.toList());
        Assertions.assertFalse(columnNames.stream().anyMatch(
                        name -> name.startsWith(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX)),
                "DESC should not show generated partition columns: " + columnNames);
        Assertions.assertTrue(columnNames.contains("event_day"));
        Assertions.assertTrue(columnNames.contains("site_id"));

        com.starrocks.sql.ast.ShowCreateTableStmt showStmt =
                (com.starrocks.sql.ast.ShowCreateTableStmt) UtFrameUtils.parseStmtWithNewParser(
                        "show create table site_access_multi_expr", connectContext);
        String ddl = GlobalStateMgr.getCurrentState().getShowExecutor().execute(showStmt, connectContext)
                .getResultRows().get(0).get(1);
        Assertions.assertFalse(ddl.contains(FeConstants.GENERATED_PARTITION_COLUMN_PREFIX),
                "SHOW CREATE TABLE should not contain generated partition columns: " + ddl);
        Assertions.assertTrue(ddl.contains("date_trunc"),
                "SHOW CREATE TABLE should show partition expression: " + ddl);
        Assertions.assertFalse(ddl.contains("__generated_partition_column"),
                "Column definitions should not include generated partition columns: " + ddl);
    }

    @Test
    public void testGetSpecialColumn() throws Exception {
        starRocksAssert.withDatabase("test_table").useDatabase("test_table")
                    .withTable("CREATE TABLE `ye$test` (\n" +
                                "event_day DATE,\n" +
                                "department_id int(11) NOT NULL COMMENT \"\"\n" +
                                ") ENGINE=OLAP\n" +
                                "PRIMARY KEY(event_day, department_id)\n" +
                                "DISTRIBUTED BY HASH(department_id) BUCKETS 1\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"in_memory\" = \"false\",\n" +
                                "\"storage_format\" = \"DEFAULT\",\n" +
                                "\"enable_persistent_index\" = \"true\"\n" +
                                ");");

        ConnectContext ctx = starRocksAssert.getCtx();
        String createUserSql = "create user test3";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(createUserSql, ctx), ctx);
        String grantSql = "GRANT SELECT ON TABLE test_table.ye$test TO USER `test3`@`%`;";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(grantSql, ctx), ctx);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TGetTablesParams request = new TGetTablesParams();
        TUserIdentity userIdentity = new TUserIdentity();
        userIdentity.setUsername("test3");
        userIdentity.setHost("%");
        userIdentity.setIs_domain(false);
        request.setCurrent_user_ident(userIdentity);
        request.setPattern("ye$test");
        request.setDb("test_table");
        TGetTablesResult response = impl.getTableNames(request);
        Assertions.assertEquals(1, response.tables.size());
    }

    @Test
    public void testGetSpecialColumnForSyncMv() throws Exception {
        starRocksAssert.withDatabase("test_table").useDatabase("test_table")
                    .withTable("CREATE TABLE `base1` (\n" +
                                "event_day DATE,\n" +
                                "department_id int(11) NOT NULL COMMENT \"\"\n" +
                                ") ENGINE=OLAP\n" +
                                "DUPLICATE KEY(event_day, department_id)\n" +
                                "DISTRIBUTED BY HASH(department_id) BUCKETS 1\n" +
                                "PROPERTIES (\n" +
                                "\"replication_num\" = \"1\",\n" +
                                "\"in_memory\" = \"false\",\n" +
                                "\"storage_format\" = \"DEFAULT\",\n" +
                                "\"enable_persistent_index\" = \"true\"\n" +
                                ");")
                    .withMaterializedView("create materialized view test_table.mv$test as select event_day from base1");

        ConnectContext ctx = starRocksAssert.getCtx();
        String createUserSql = "create user test4";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(createUserSql, ctx), ctx);
        String grantSql = "GRANT SELECT ON TABLE test_table.base1 TO USER `test4`@`%`;";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(grantSql, ctx), ctx);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TGetTablesParams request = new TGetTablesParams();
        TUserIdentity userIdentity = new TUserIdentity();
        userIdentity.setUsername("test4");
        userIdentity.setHost("%");
        userIdentity.setIs_domain(false);
        request.setCurrent_user_ident(userIdentity);
        request.setPattern("mv$test");
        request.setDb("test_table");
        request.setType(TTableType.MATERIALIZED_VIEW);
        TListMaterializedViewStatusResult response = impl.listMaterializedViewStatus(request);
        Assertions.assertEquals(1, response.materialized_views.size());
    }

    @Test
    public void testGetLoadTxnStatus() throws Exception {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), "site_access_day");
        TUniqueId requestId = UUIDUtil.genTUniqueId();
        long transactionId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(db.getId(),
                    Lists.newArrayList(table.getId()), "1jdc689-xd232", requestId,
                    new TxnCoordinator(TxnSourceType.BE, "1.1.1.1"),
                    TransactionState.LoadJobSourceType.BACKEND_STREAMING, -1, 600);
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TGetLoadTxnStatusRequest request = new TGetLoadTxnStatusRequest();
        request.setDb("non-exist-db");
        request.setTbl("non-site_access_day-tbl");
        request.setTxnId(100);
        TGetLoadTxnStatusResult result1 = impl.getLoadTxnStatus(request);
        Assertions.assertEquals(TTransactionStatus.UNKNOWN, result1.getStatus());
        Assertions.assertNull(result1.getReason());
        request.setDb("test");
        TGetLoadTxnStatusResult result2 = impl.getLoadTxnStatus(request);
        Assertions.assertEquals(TTransactionStatus.UNKNOWN, result2.getStatus());
        Assertions.assertNull(result2.getReason());
        request.setTxnId(transactionId);
        // Mock isLeader() instead of flipping feType: leader daemons check feType directly and stop
        // themselves for good once it is not LEADER, which leaves later alter jobs in this class PENDING.
        AtomicBoolean actAsFollower = new AtomicBoolean(true);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isLeader(mockit.Invocation invocation) {
                return !actAsFollower.get() && invocation.<Boolean>proceed();
            }
        };
        TGetLoadTxnStatusResult result3 = impl.getLoadTxnStatus(request);
        Assertions.assertEquals(TTransactionStatus.UNKNOWN, result3.getStatus());
        Assertions.assertNull(result3.getReason());
        actAsFollower.set(false);
        TGetLoadTxnStatusResult result4 = impl.getLoadTxnStatus(request);
        Assertions.assertEquals(TTransactionStatus.PREPARE, result4.getStatus());
        Assertions.assertEquals("", result4.getReason());
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                db.getId(), transactionId, "artificial failure");
        TGetLoadTxnStatusResult result5 = impl.getLoadTxnStatus(request);
        Assertions.assertEquals(TTransactionStatus.ABORTED, result5.getStatus());
        Assertions.assertEquals("artificial failure", result5.getReason());
    }

    @Test
    public void testStreamLoadPutColumnMapException() {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setDb("test");
        request.setTbl("site_access_hour");
        request.setUser("root");
        request.setTxnId(1024);
        request.setColumnSeparator(",");
        request.setSkipHeader(1);
        request.setFileType(TFileType.FILE_STREAM);

        // wrong format of str_to_date()
        request.setColumns("col1,event_day=str_to_date(col1)");

        TStreamLoadPutResult result = impl.streamLoadPut(request);
        TStatus status = result.getStatus();
        request.setFileType(TFileType.FILE_STREAM);
        Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, status.getStatus_code());
        List<String> errMsg = status.getError_msgs();
        Assertions.assertEquals(1, errMsg.size());
        Assertions.assertEquals(
                    "Expr 'str_to_date(`col1`)' analyze error: No matching function with signature: str_to_date(varchar), " +
                                "derived column is 'event_day'",
                    errMsg.get(0));
    }

    @Test
    public void testSetFrontendConfig() throws Exception {
        // Skip test if persistence is not available (container environments)
        Assumptions.assumeTrue(ConfigBase.isIsPersisted(),
                "Skipping persistence test - not available in container environment");

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TSetConfigRequest request = new TSetConfigRequest();
        request.keys = Lists.newArrayList("mysql_server_version");
        request.values = Lists.newArrayList("5.1.1");

        impl.setConfig(request);
        Assertions.assertEquals("5.1.1", GlobalVariable.version);

        request.keys = Lists.newArrayList("adaptive_choose_instances_threshold");
        request.values = Lists.newArrayList("98");
        request.setUser_identity("root");
        request.setIs_persistent(true);
        impl.setConfig(request);

        PatternMatcher matcher = PatternMatcher.createMysqlPattern("adaptive_choose_instances_threshold", false);
        List<List<String>> configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals("98", configs.get(0).get(2));
        Assertions.assertEquals(98, Config.adaptive_choose_instances_threshold);
    }

    @Test
    public void testLoadTxnPrepare() throws TException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TNetworkAddress address = new TNetworkAddress();
        address.setHostname("127.0.0.1");
        address.setPort(9030);
        doReturn(address).when(impl).getClientAddr();

        String db = "test";
        String table = "test_load";
        long txnId = testBeginAndPutTxn(impl, db, table);
        TLoadTxnCommitRequest request = buildCommitRequest(txnId, db, table);
        TLoadTxnCommitResult result = impl.loadTxnPrepare(request);
        assertEquals(TStatusCode.OK, result.getStatus().status_code);

        StreamLoadTask streamLoadTask =
                GlobalStateMgr.getCurrentState().getStreamLoadMgr().getSyncSteamLoadTaskByTxnId(txnId);
        Assertions.assertNotNull(streamLoadTask);
        List<TLoadInfo> loadInfos = streamLoadTask.toThrift();
        Assertions.assertNotNull(loadInfos);
        Assertions.assertEquals(1, loadInfos.size());
        TLoadInfo loadInfo = loadInfos.get(0);
        Assertions.assertEquals("", loadInfo.getError_msg());
        Assertions.assertEquals(2, loadInfo.getNum_sink_rows());
        Assertions.assertEquals(1, loadInfo.getNum_filtered_rows());
    }

    @Test
    public void testLoadTxnCommit() throws TException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TNetworkAddress address = new TNetworkAddress();
        address.setHostname("127.0.0.1");
        address.setPort(9030);
        doReturn(address).when(impl).getClientAddr();

        String db = "test";
        String table = "test_load";
        long txnId = testBeginAndPutTxn(impl, db, table);
        TLoadTxnCommitRequest request = buildCommitRequest(txnId, db, table);
        TLoadTxnCommitResult result = impl.loadTxnCommit(request);
        if (result.getStatus().status_code == TStatusCode.OK) {
            StreamLoadTask streamLoadTask =
                    GlobalStateMgr.getCurrentState().getStreamLoadMgr().getSyncSteamLoadTaskByTxnId(txnId);
            Assertions.assertNotNull(streamLoadTask);
            List<TLoadInfo> loadInfos = streamLoadTask.toThrift();
            Assertions.assertNotNull(loadInfos);
            Assertions.assertEquals(1, loadInfos.size());
            TLoadInfo loadInfo = loadInfos.get(0);
            Assertions.assertEquals("", loadInfo.getError_msg());
            Assertions.assertEquals(2, loadInfo.getNum_sink_rows());
            Assertions.assertEquals(1, loadInfo.getNum_filtered_rows());
        }
    }

    @Test
    public void testLoadTxnCommitPublishTimeoutRecordsCounters() throws TException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TNetworkAddress address = new TNetworkAddress();
        address.setHostname("127.0.0.1");
        address.setPort(9030);
        doReturn(address).when(impl).getClientAddr();

        String db = "test";
        String table = "test_load";
        long txnId = testBeginAndPutTxn(impl, db, table);
        TLoadTxnCommitRequest request = buildCommitRequest(txnId, db, table);
        request.getTxnCommitAttachment().getManualLoadTxnCommitAttachment().setReceivedBytes(4096L);

        // The transaction commits but does not become visible within the RPC timeout.
        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public boolean commitAndPublishTransaction(Database database, long transactionId,
                                                       List<TabletCommitInfo> tabletCommitInfos,
                                                       List<TabletFailInfo> tabletFailInfos, long timeoutMillis,
                                                       TxnCommitAttachment txnCommitAttachment) {
                return false;
            }
        };
        TLoadTxnCommitResult result = impl.loadTxnCommit(request);
        assertEquals(TStatusCode.PUBLISH_TIMEOUT, result.getStatus().status_code);

        // The load still reports the counters the backend sent with the commit.
        StreamLoadTask streamLoadTask =
                GlobalStateMgr.getCurrentState().getStreamLoadMgr().getSyncSteamLoadTaskByTxnId(txnId);
        Assertions.assertNotNull(streamLoadTask);
        TLoadInfo loadInfo = streamLoadTask.toThrift().get(0);
        Assertions.assertEquals(2, loadInfo.getNum_sink_rows());
        Assertions.assertEquals(1, loadInfo.getNum_filtered_rows());
        Assertions.assertEquals(3, loadInfo.getNum_scan_rows());
        Assertions.assertEquals(4096L, loadInfo.getNum_scan_bytes());
    }

    @Test
    public void testStreamLoadPutMarksLoadStart() throws TException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TNetworkAddress address = new TNetworkAddress();
        address.setHostname("127.0.0.1");
        address.setPort(9030);
        doReturn(address).when(impl).getClientAddr();

        long txnId = testBeginAndPutTxn(impl, "test", "test_load");
        StreamLoadTask streamLoadTask =
                GlobalStateMgr.getCurrentState().getStreamLoadMgr().getSyncSteamLoadTaskByTxnId(txnId);
        Assertions.assertNotNull(streamLoadTask);
        Assertions.assertTrue(streamLoadTask.toThrift().get(0).isSetLoad_start_time_ms());
    }

    @Test
    public void testLoadTxnRollback() throws TException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TNetworkAddress address = new TNetworkAddress();
        address.setHostname("127.0.0.1");
        address.setPort(9030);
        doReturn(address).when(impl).getClientAddr();

        String db = "test";
        String table = "test_load";
        long txnId = testBeginAndPutTxn(impl, db, table);
        TLoadTxnRollbackRequest request = new TLoadTxnRollbackRequest();
        request.setDb("test");
        request.setTbl("test_load");
        request.setTxnId(txnId);
        request.setReason("artificial failure");
        TManualLoadTxnCommitAttachment loadAttachment = new TManualLoadTxnCommitAttachment();
        loadAttachment.setLoadedRows(2);
        loadAttachment.setFilteredRows(1);
        TTxnCommitAttachment txnAttachment = new TTxnCommitAttachment();
        txnAttachment.setLoadType(TLoadType.MANUAL_LOAD);
        txnAttachment.setManualLoadTxnCommitAttachment(loadAttachment);
        request.setTxnCommitAttachment(txnAttachment);
        request.setAuth_code(100);
        TLoadTxnRollbackResult result = impl.loadTxnRollback(request);
        assertEquals(TStatusCode.OK, result.getStatus().status_code);

        StreamLoadTask streamLoadTask =
                GlobalStateMgr.getCurrentState().getStreamLoadMgr().getSyncSteamLoadTaskByTxnId(txnId);
        Assertions.assertNotNull(streamLoadTask);
        List<TLoadInfo> loadInfos = streamLoadTask.toThrift();
        Assertions.assertNotNull(loadInfos);
        Assertions.assertEquals(1, loadInfos.size());
        TLoadInfo loadInfo = loadInfos.get(0);
        Assertions.assertEquals("artificial failure", loadInfo.getError_msg());
        Assertions.assertEquals(2, loadInfo.getNum_sink_rows());
        Assertions.assertEquals(1, loadInfo.getNum_filtered_rows());
    }

    private long testBeginAndPutTxn(FrontendServiceImpl impl, String db, String table) throws TException {
        TLoadTxnBeginRequest beginRequest = new TLoadTxnBeginRequest();
        beginRequest.setLabel(UUID.randomUUID().toString());
        beginRequest.setDb(db);
        beginRequest.setTbl(table);
        beginRequest.setUser("root");
        beginRequest.setPasswd("");
        TLoadTxnBeginResult beginResult = impl.loadTxnBegin(beginRequest);
        assertEquals(TStatusCode.OK, beginResult.getStatus().getStatus_code());

        TUniqueId loadId = UUIDUtil.genTUniqueId();
        TStreamLoadPutRequest putRequest = new TStreamLoadPutRequest();
        putRequest.setDb(db);
        putRequest.setTbl(table);
        putRequest.setTxnId(beginResult.getTxnId());
        putRequest.setLoadId(loadId);
        putRequest.setFileType(FILE_STREAM);
        putRequest.setAuth_code(100);
        putRequest.setUser("user1");
        putRequest.setUser_ip("127.0.0.1");
        TStreamLoadPutResult putResult = impl.streamLoadPut(putRequest);
        assertEquals(TStatusCode.OK, putResult.getStatus().status_code);
        return beginResult.getTxnId();
    }

    private TLoadTxnCommitRequest buildCommitRequest(long txnId, String db, String table) {
        TLoadTxnCommitRequest request = new TLoadTxnCommitRequest();
        request.setDb("test");
        request.setTbl("test_load");
        request.setTxnId(txnId);
        List<TTabletCommitInfo> commitInfos = new ArrayList<>();
        OlapTable tbl = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db, table);
        tbl.getAllPhysicalPartitions().stream().map(PhysicalPartition::getLatestBaseIndex)
                .map(MaterializedIndex::getTablets).flatMap(List::stream).forEach(tablet -> {
                    TTabletCommitInfo commitInfo = new TTabletCommitInfo();
                    commitInfo.setTabletId(tablet.getId());
                    commitInfo.setBackendId(tablet.getBackendIds().iterator().next());
                    commitInfos.add(commitInfo);
                });
        request.setCommitInfos(commitInfos);
        TManualLoadTxnCommitAttachment loadAttachment = new TManualLoadTxnCommitAttachment();
        loadAttachment.setLoadedRows(2);
        loadAttachment.setFilteredRows(1);
        TTxnCommitAttachment txnAttachment = new TTxnCommitAttachment();
        txnAttachment.setLoadType(TLoadType.MANUAL_LOAD);
        txnAttachment.setManualLoadTxnCommitAttachment(loadAttachment);
        request.setTxnCommitAttachment(txnAttachment);
        request.setAuth_code(100);
        request.setThrift_rpc_timeout_ms(500);
        return request;
    }

    @Test
    public void testLoadTxnCommitRateLimitExceeded() throws StarRocksException, TException, LockTimeoutException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TLoadTxnCommitRequest request = new TLoadTxnCommitRequest();
        request.db = "test";
        request.tbl = "tbl_test";
        request.txnId = 1001L;
        request.setAuth_code(100);
        request.commitInfos = new ArrayList<>();
        long now = System.currentTimeMillis();
        doThrow(new CommitRateExceededException(1001, now + 100)).when(impl).loadTxnCommitImpl(any(), any());
        TLoadTxnCommitResult result = impl.loadTxnCommit(request);
        Assertions.assertEquals(TStatusCode.SR_EAGAIN, result.status.status_code);
        Assertions.assertTrue(result.retry_interval_ms >= (now + 100 - System.currentTimeMillis()));
    }

    @Test
    public void testLoadTxnCommitTimeout() throws StarRocksException, TException, LockTimeoutException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TLoadTxnCommitRequest request = new TLoadTxnCommitRequest();
        request.db = "test";
        request.tbl = "tbl_test";
        request.txnId = 1001L;
        request.setAuth_code(100);
        request.commitInfos = new ArrayList<>();
        doThrow(new LockTimeoutException("get database write lock timeout")).when(impl).loadTxnCommitImpl(any(), any());
        TLoadTxnCommitResult result = impl.loadTxnCommit(request);
        Assertions.assertEquals(TStatusCode.TIMEOUT, result.status.status_code);
    }

    @Test
    public void testLoadTxnCommitFailed() throws StarRocksException, TException, LockTimeoutException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TLoadTxnCommitRequest request = new TLoadTxnCommitRequest();
        request.db = "test";
        request.tbl = "tbl_test";
        request.txnId = 1001L;
        request.setAuth_code(100);
        request.commitInfos = new ArrayList<>();
        doThrow(new StarRocksException("injected error")).when(impl).loadTxnCommitImpl(any(), any());
        TLoadTxnCommitResult result = impl.loadTxnCommit(request);
        Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, result.status.status_code);
    }

    @Test
    public void testStreamLoadPutDuplicateRequest() throws Exception {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
        request.setLabel("test_label1");
        request.setDb("test");
        request.setTbl("site_access_auto");
        request.setUser("root");
        request.setPasswd("");

        new MockUp<SessionVariable>() {
            @Mock
            public boolean isEnableLoadProfile() {
                return true;
            }
        };

        TLoadTxnBeginResult result = impl.loadTxnBegin(request);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());

        TUniqueId queryId = new TUniqueId(2, 3);
        new MockUp<StreamLoadPlanner>() {
            @Mock
            public TExecPlanFragmentParams plan(TUniqueId loadId) {
                return new TExecPlanFragmentParams().setParams(
                        new TPlanFragmentExecParams().setFragment_instance_id(queryId));
            }

            @Mock
            public TExecPlanFragmentParams getExecPlanFragmentParams() {
                return new TExecPlanFragmentParams().setParams(
                        new TPlanFragmentExecParams().setFragment_instance_id(queryId));
            }
        };

        new MockUp<FrontendServiceImpl>() {
            @Mock
            public TNetworkAddress getClientAddr() {
                return new TNetworkAddress("localhost", 8000);
            }
        };

        TStreamLoadPutRequest loadRequest = new TStreamLoadPutRequest();
        loadRequest.db = "test";
        loadRequest.tbl = "site_access_auto";
        loadRequest.txnId = result.getTxnId();
        loadRequest.loadId = queryId;
        loadRequest.setAuth_code(100);
        loadRequest.setUser("user1");
        loadRequest.setUser_ip("127.0.0.1");
        impl.streamLoadPut(loadRequest);
        impl.streamLoadPut(loadRequest);
    }

    @Test
    public void testStreamLoadPutPipeline() throws Exception {
        // Cover the pipeline stream load path (Config.enable_pipeline_stream_load + backend_id):
        // FrontendServiceImpl pipeline branch -> LoadPlanner (syncStreamLoad) -> StreamLoadScanNode
        // pinned-BE branch -> DefaultCoordinator.buildLocalStreamLoadParams. The mock cluster has
        // backend 10001, so the scan is pinned to it and a BE-local params blob is materialized.
        boolean savedFlag = Config.enable_pipeline_stream_load;
        Config.enable_pipeline_stream_load = true;
        try {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TLoadTxnBeginRequest beginRequest = new TLoadTxnBeginRequest();
            beginRequest.setLabel("test_pipeline_label");
            beginRequest.setDb("test");
            beginRequest.setTbl("site_access_empty");
            beginRequest.setUser("root");
            beginRequest.setPasswd("");
            TLoadTxnBeginResult beginResult = impl.loadTxnBegin(beginRequest);
            Assertions.assertEquals(TStatusCode.OK, beginResult.getStatus().getStatus_code());

            TStreamLoadPutRequest loadRequest = new TStreamLoadPutRequest();
            loadRequest.setDb("test");
            loadRequest.setTbl("site_access_empty");
            loadRequest.setTxnId(beginResult.getTxnId());
            loadRequest.setLoadId(new TUniqueId(4, 5));
            loadRequest.setFileType(TFileType.FILE_STREAM);
            loadRequest.setUser("root");
            loadRequest.setColumnSeparator(",");
            // Pin the scan to the mock backend that "owns the pipe".
            loadRequest.setBackend_id(10001);

            TStreamLoadPutResult result = impl.streamLoadPut(loadRequest);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
            Assertions.assertNotNull(result.getParams());
            Assertions.assertTrue(result.getParams().is_pipeline);
        } finally {
            Config.enable_pipeline_stream_load = savedFlag;
        }
    }

    @Test
    public void testStreamLoadPutTimeout() throws StarRocksException, TException, LockTimeoutException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.db = "test";
        request.tbl = "tbl_test";
        request.txnId = 1001L;
        request.setAuth_code(100);
        request.setUser("user1");
        request.setUser_ip("127.0.0.1");
        doThrow(new LockTimeoutException("get database read lock timeout")).when(impl).streamLoadPutImpl(any(), any());
        TStreamLoadPutResult result = impl.streamLoadPut(request);
        Assertions.assertEquals(TStatusCode.TIMEOUT, result.status.status_code);
    }

    @Test
    public void testIsAuthorizedByInternalToken() {
        // Direct unit test for the bypass helper -- standalone so each
        // fall-through branch is pinned without spinning up the full
        // requestMergeCommit RPC flow.
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        // null / empty token -> always reject, regardless of table.
        Assertions.assertFalse(impl.isAuthorizedByInternalToken(null, "_statistics_", "rejected_records"));
        Assertions.assertFalse(impl.isAuthorizedByInternalToken("", "_statistics_", "rejected_records"));

        // Non-empty token + wrong database -> reject (line 1158: a leaked
        // token cannot be reused on a non-system table).
        Assertions.assertFalse(impl.isAuthorizedByInternalToken("some-token", "user_db", "rejected_records"));

        // Non-empty token + wrong table in the system database -> reject.
        Assertions.assertFalse(impl.isAuthorizedByInternalToken("some-token", "_statistics_", "query_history"));

        // Token mismatch on the right table -> reject. NodeMgr.getToken()
        // in the test fixture returns a real cluster token; we ensure ours
        // does not equal it.
        String realToken = GlobalStateMgr.getCurrentState().getNodeMgr().getToken();
        Assertions.assertNotEquals("attacker-supplied-token", realToken);
        Assertions.assertFalse(
                impl.isAuthorizedByInternalToken("attacker-supplied-token", "_statistics_", "rejected_records"));

        // Matching token + matching db/tbl -> accept. This is the only
        // input combination that should ever return true.
        if (realToken != null && !realToken.isEmpty()) {
            Assertions.assertTrue(
                    impl.isAuthorizedByInternalToken(realToken, "_statistics_", "rejected_records"));
        }
    }

    @Test
    public void testRequestMergeCommit() throws Exception {
        // test success request
        testRequestMergeCommitBase(request -> {}, result -> {
            assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
            assertEquals("test_label", result.getLabel());
        });

        // test authentication failure
        testRequestMergeCommitBase(request -> request.setUser("fake_user"),
                result -> assertEquals(TStatusCode.NOT_AUTHORIZED, result.getStatus().getStatus_code()));

        // test database not exist
        testRequestMergeCommitBase(request -> request.setDb("mc_db_not_exist"),
                result -> {
                    assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatus_code());
                    assertEquals(1, result.getStatus().getError_msgs().size());
                    assertEquals("unknown database [mc_db_not_exist]", result.getStatus().getError_msgs().get(0));
                });

        // test table not exist
        testRequestMergeCommitBase(request -> request.setTbl("mc_tbl_not_exist"),
                result -> {
                    assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatus_code());
                    assertEquals(1, result.getStatus().getError_msgs().size());
                    assertEquals("unknown table [test.mc_tbl_not_exist]", result.getStatus().getError_msgs().get(0));
                });
    }

    private void testRequestMergeCommitBase(
            Consumer<TMergeCommitRequest> setupRequest, Consumer<TMergeCommitResult> verifyResult) throws Exception {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TMergeCommitRequest request = new TMergeCommitRequest();
        request.setDb("test");
        request.setTbl("site_access_hour");
        request.setUser("root");
        request.setPasswd("");
        request.setBackend_id(10001);
        request.setBackend_host("127.0.0.1");
        request.putToParams(HTTP_ENABLE_BATCH_WRITE, "true");
        request.putToParams(HTTP_BATCH_WRITE_ASYNC, "true");
        request.putToParams(HTTP_BATCH_WRITE_INTERVAL_MS, "1000");
        request.putToParams(HTTP_BATCH_WRITE_PARALLEL, "4");

        new MockUp<BatchWriteMgr>() {

            @Mock
            public RequestLoadResult requestLoad(
                    TableId tableId, StreamLoadKvParams params, UserIdentity userIdentity, long backendId, String backendHost) {
                return new RequestLoadResult(new TStatus(TStatusCode.OK), "test_label");
            }
        };
        setupRequest.accept(request);
        TMergeCommitResult result = impl.requestMergeCommit(request);
        verifyResult.accept(result);
    }

    @Test
    public void testMetaNotFound() throws StarRocksException {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        final ConnectContext context = new ConnectContext();
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.db = "test";
        request.tbl = "foo";
        request.txnId = 1001L;
        request.setFileType(TFileType.FILE_STREAM);
        request.setLoadId(new TUniqueId(1, 2));

        Exception e = Assertions.assertThrows(StarRocksException.class, () -> impl.streamLoadPutImpl(context, request));
        Assertions.assertTrue(e.getMessage().contains("unknown table"));

        request.tbl = "v";
        e = Assertions.assertThrows(StarRocksException.class, () -> impl.streamLoadPutImpl(context, request));
        Assertions.assertTrue(e.getMessage().contains("load table type is not OlapTable"));

        request.tbl = "mv";
        e = Assertions.assertThrows(StarRocksException.class, () -> impl.streamLoadPutImpl(context, request));
        Assertions.assertTrue(e.getMessage().contains("is a materialized view"));
    }

    @Test
    public void testgetDictQueryParam() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TGetDictQueryParamRequest request = new TGetDictQueryParamRequest();
        request.setDb_name("test");
        request.setTable_name("site_access_auto");

        TGetDictQueryParamResponse result = impl.getDictQueryParam(request);

        System.out.println(result);

        Assertions.assertNotEquals(0, result.getLocation().getTabletsSize());
    }

    @Test
    public void testlistRecycleBinCatalogs() throws Exception {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        starRocksAssert.withDatabase("test_rbc").useDatabase("test_rbc")
                    .withTable("CREATE TABLE tblRecycleBinCatalogs (\n" +
                                "    event_day DATETIME NOT NULL,\n" +
                                "    site_id INT DEFAULT '10',\n" +
                                "    city_code VARCHAR(100),\n" +
                                "    user_name VARCHAR(32) DEFAULT '',\n" +
                                "    pv BIGINT DEFAULT '0'\n" +
                                ")\n" +
                                "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                                "DISTRIBUTED BY RANDOM\n" +
                                "PROPERTIES(\n" +
                                "    \"replication_num\" = \"1\"\n" +
                                ");");

        ConnectContext ctx = starRocksAssert.getCtx();
        String dropSQL = "drop table if exists tblRecycleBinCatalogs";
        try {
            DropTableStmt dropTableStmt = (DropTableStmt) UtFrameUtils.parseStmtWithNewParser(dropSQL, ctx);
            GlobalStateMgr.getCurrentState().getLocalMetastore().dropTable(dropTableStmt);
        } catch (Exception ex) {

        }

        TListRecycleBinCatalogsParams request = new TListRecycleBinCatalogsParams();
        TUserIdentity userIdentity = new TUserIdentity();
        userIdentity.setUsername("root");
        userIdentity.setHost("%");
        userIdentity.setIs_domain(false);
        request.setUser_ident(userIdentity);

        TListRecycleBinCatalogsResult result = impl.listRecycleBinCatalogs(request);
        List<TListRecycleBinCatalogsInfo> tCatalogInfo = result.recyclebin_catalogs;
        boolean matched = false;
        for (int i = 0; i < tCatalogInfo.size(); ++i) {
            TListRecycleBinCatalogsInfo item = tCatalogInfo.get(i);
            if (item.getName().equals("tblRecycleBinCatalogs")) {
                matched = true;
            }
        }
        Assertions.assertEquals(true, matched);
    }

    public void testGetPartitionMeta() throws Exception {
        starRocksAssert.useDatabase("test")
                .withTable("CREATE TABLE site_access_fix_buckets (\n" +
                        "    event_day DATETIME NOT NULL,\n" +
                        "    site_id INT DEFAULT '10',\n" +
                        "    city_code VARCHAR(100),\n" +
                        "    user_name VARCHAR(32) DEFAULT '',\n" +
                        "    pv BIGINT DEFAULT '0'\n" +
                        ")\n" +
                        "DUPLICATE KEY(event_day, site_id, city_code, user_name)\n" +
                        "DISTRIBUTED BY HASH(event_day, site_id, city_code, user_name) BUCKETS 32\n" +
                        "PROPERTIES(\n" +
                        "    \"replication_num\" = \"1\"\n" +
                        ");");

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        { // nothing set to the request
            TPartitionMetaRequest request = new TPartitionMetaRequest();
            TPartitionMetaResponse response = impl.getPartitionMeta(request);
            TStatus status = response.getStatus();
            Assertions.assertEquals(TStatusCode.INVALID_ARGUMENT, status.getStatus_code());
            Assertions.assertEquals(1L, status.getError_msgs().size());
            Assertions.assertEquals("Invalid parameter from getPartitionMeta request, tablet_ids is required",
                    status.getError_msgs().get(0));
        }
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        Table table = db.getTable("site_access_fix_buckets");
        Assertions.assertTrue(table instanceof OlapTable);
        OlapTable olapTable = (OlapTable) table;
        long bucketNum = 32;
        Assertions.assertEquals(bucketNum, olapTable.getDefaultDistributionInfo().getBucketNum());

        List<Long> partitionIds = olapTable.getPhysicalPartitions().stream()
                .map(PhysicalPartition::getId).toList();
        long partitionId = partitionIds.get(0);
        List<Tablet> tablets = olapTable.getPhysicalPartition(partitionId).getLatestBaseIndex().getTablets();
        Assertions.assertEquals(bucketNum, tablets.size());

        long tabletId = tablets.get(0).getId();
        long tabletId2 = tablets.get(1).getId();

        { // has a single correct tablet_id
            TPartitionMetaRequest request = new TPartitionMetaRequest();
            request.setTablet_ids(List.of(tabletId));
            TPartitionMetaResponse response = impl.getPartitionMeta(request);
            TStatus status = response.getStatus();
            Assertions.assertEquals(TStatusCode.OK, status.getStatus_code());
            List<TPartitionMeta> metaList = response.getPartition_metas();
            Map<Long, Integer> tabletIdMetaIndex = response.getTablet_id_partition_meta_index();
            Assertions.assertEquals(1L, metaList.size());
            Assertions.assertEquals(1L, tabletIdMetaIndex.size());
            Assertions.assertTrue(tabletIdMetaIndex.containsKey(tabletId));
            TPartitionMeta meta = metaList.get(tabletIdMetaIndex.get(tabletId));
            PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(partitionId);
            Partition partition = olapTable.getPartition(physicalPartition.getParentId());
            Assertions.assertEquals(partition.getName(), meta.getPartition_name());
            Assertions.assertEquals(partitionId, meta.getPartition_id());
            Assertions.assertEquals(partition.getState().name(), meta.getState());
            Assertions.assertEquals(physicalPartition.getVisibleVersion(), meta.getVisible_version());
            Assertions.assertEquals(physicalPartition.getNextVersion(), meta.getNext_version());
            Assertions.assertEquals(olapTable.isTempPartition(partitionId), meta.isIs_temp());
        }
        { // has 2 correct tablet_ids points to the same partition, one non-exist tablet id
            TPartitionMetaRequest request = new TPartitionMetaRequest();
            long nonExistTabletId = 1356798018;
            request.setTablet_ids(List.of(tabletId, tabletId2, nonExistTabletId));
            TPartitionMetaResponse response = impl.getPartitionMeta(request);
            TStatus status = response.getStatus();
            Assertions.assertEquals(TStatusCode.OK, status.getStatus_code());
            List<TPartitionMeta> metaList = response.getPartition_metas();
            Map<Long, Integer> tabletIdMetaIndex = response.getTablet_id_partition_meta_index();
            Assertions.assertEquals(1L, metaList.size());
            Assertions.assertEquals(2L, tabletIdMetaIndex.size());
            Assertions.assertTrue(tabletIdMetaIndex.containsKey(tabletId));
            Assertions.assertTrue(tabletIdMetaIndex.containsKey(tabletId2));
            Assertions.assertFalse(tabletIdMetaIndex.containsKey(nonExistTabletId));

            // both pointed to the same partition meta
            Assertions.assertEquals(0L, (long) tabletIdMetaIndex.get(tabletId));
            Assertions.assertEquals(0L, (long) tabletIdMetaIndex.get(tabletId2));

            // verify the partitionMeta
            TPartitionMeta meta = metaList.get(0);
            PhysicalPartition physicalPartition = olapTable.getPhysicalPartition(partitionId);
            Partition partition = olapTable.getPartition(physicalPartition.getParentId());
            Assertions.assertEquals(partition.getName(), meta.getPartition_name());
            Assertions.assertEquals(partitionId, meta.getPartition_id());
            Assertions.assertEquals(partition.getState().name(), meta.getState());
            Assertions.assertEquals(physicalPartition.getVisibleVersion(), meta.getVisible_version());
            Assertions.assertEquals(physicalPartition.getNextVersion(), meta.getNext_version());
            Assertions.assertEquals(olapTable.isTempPartition(partitionId), meta.isIs_temp());
        }
    }

    @Test
    public void testRefreshConnectionsSuccess() throws TException {
        ExecuteEnv.setup();
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TRefreshConnectionsRequest request = new TRefreshConnectionsRequest();
        request.setForce(false);
        TRefreshConnectionsResponse response = impl.refreshConnections(request);
        Assertions.assertEquals(TStatusCode.OK, response.getStatus().getStatus_code());
    }

    @Test
    public void testRefreshConnectionsSuccessWithForce() throws TException {
        ExecuteEnv.setup();
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TRefreshConnectionsRequest request = new TRefreshConnectionsRequest();
        request.setForce(true);
        TRefreshConnectionsResponse response = impl.refreshConnections(request);
        Assertions.assertEquals(TStatusCode.OK, response.getStatus().getStatus_code());
    }

    @Test
    public void testRefreshConnectionsWithException() throws TException {
        new MockUp<com.starrocks.qe.VariableMgr>() {
            @Mock
            public void refreshConnectionsInternal(boolean force) {
                throw new RuntimeException("Test exception");
            }
        };
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TRefreshConnectionsRequest request = new TRefreshConnectionsRequest();
        request.setForce(false);
        TRefreshConnectionsResponse response = impl.refreshConnections(request);
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, response.getStatus().getStatus_code());
        Assertions.assertNotNull(response.getStatus().getError_msgs());
        Assertions.assertFalse(response.getStatus().getError_msgs().isEmpty());
    }

    @Test
    public void testGetTableSchema() {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        // Test with empty request list
        TBatchGetTableSchemaRequest emptyRequest = new TBatchGetTableSchemaRequest();
        TBatchGetTableSchemaResponse emptyResponse = impl.getTableSchema(emptyRequest);
        Assertions.assertNotNull(emptyResponse);
        Assertions.assertFalse(emptyResponse.isSetResponses());
        Assertions.assertEquals(0, emptyResponse.getResponsesSize());

        // Test with single request
        try (org.mockito.MockedStatic<TableSchemaService> schemaService = mockStatic(TableSchemaService.class)) {
            TGetTableSchemaRequest request1 = new TGetTableSchemaRequest();
            TGetTableSchemaResponse response1 = new TGetTableSchemaResponse();
            TStatus status1 = new TStatus(TStatusCode.OK);
            response1.setStatus(status1);

            schemaService.when(() -> TableSchemaService.getTableSchema(any(TGetTableSchemaRequest.class)))
                    .thenReturn(response1);

            TBatchGetTableSchemaRequest batchRequest = new TBatchGetTableSchemaRequest();
            batchRequest.addToRequests(request1);
            TBatchGetTableSchemaResponse batchResponse = impl.getTableSchema(batchRequest);

            Assertions.assertNotNull(batchResponse);
            Assertions.assertTrue(batchResponse.isSetStatus());
            Assertions.assertEquals(TStatusCode.OK, batchResponse.getStatus().getStatus_code());
            Assertions.assertNotNull(batchResponse.getResponses());
            Assertions.assertEquals(1, batchResponse.getResponsesSize());
            Assertions.assertEquals(TStatusCode.OK, batchResponse.getResponses().get(0).getStatus().getStatus_code());

            schemaService.verify(() -> TableSchemaService.getTableSchema(any(TGetTableSchemaRequest.class)));
        }

        // Test with multiple requests
        try (org.mockito.MockedStatic<TableSchemaService> schemaService = mockStatic(TableSchemaService.class)) {
            TGetTableSchemaRequest request1 = new TGetTableSchemaRequest();
            TGetTableSchemaRequest request2 = new TGetTableSchemaRequest();
            TGetTableSchemaResponse response1 = new TGetTableSchemaResponse();
            TGetTableSchemaResponse response2 = new TGetTableSchemaResponse();
            TStatus status1 = new TStatus(TStatusCode.OK);
            TStatus status2 = new TStatus(TStatusCode.TABLE_NOT_EXIST);
            response1.setStatus(status1);
            response2.setStatus(status2);

            schemaService.when(() -> TableSchemaService.getTableSchema(same(request1)))
                    .thenReturn(response1);
            schemaService.when(() -> TableSchemaService.getTableSchema(same(request2)))
                    .thenReturn(response2);

            TBatchGetTableSchemaRequest batchRequest = new TBatchGetTableSchemaRequest();
            batchRequest.addToRequests(request1);
            batchRequest.addToRequests(request2);
            TBatchGetTableSchemaResponse batchResponse = impl.getTableSchema(batchRequest);

            Assertions.assertNotNull(batchResponse);
            Assertions.assertTrue(batchResponse.isSetStatus());
            Assertions.assertEquals(TStatusCode.OK, batchResponse.getStatus().getStatus_code());
            Assertions.assertNotNull(batchResponse.getResponses());
            Assertions.assertEquals(2, batchResponse.getResponsesSize());
            Assertions.assertEquals(TStatusCode.OK, batchResponse.getResponses().get(0).getStatus().getStatus_code());
            Assertions.assertEquals(TStatusCode.TABLE_NOT_EXIST,
                    batchResponse.getResponses().get(1).getStatus().getStatus_code());

            schemaService.verify(() -> TableSchemaService.getTableSchema(same(request1)));
            schemaService.verify(() -> TableSchemaService.getTableSchema(same(request2)));
        }
    }

    @Test
    public void testGetQueryProfileWithoutRequestAllFrontend() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TGetProfileRequest request = new TGetProfileRequest();
        request.setQuery_id(Lists.newArrayList("3f7a9c2e-6b1d-4f8a-9e73-2c5d8a1b4f90"));
        request.setIs_request_all_frontend(false);

        try (MockedStatic<ProfileManager> profileManagerMock = mockStatic(ProfileManager.class)) {
            ProfileManager profileManager = Mockito.mock(ProfileManager.class);
            profileManagerMock.when(ProfileManager::getInstance).thenReturn(profileManager);
            Mockito.when(profileManager.getProfile("3f7a9c2e-6b1d-4f8a-9e73-2c5d8a1b4f90")).thenReturn(null);
            TGetProfileResponse response = impl.getQueryProfile(request);

            Assertions.assertEquals(Lists.newArrayList(""), response.getQuery_result());
        }
    }

    @Test
    public void testGetQueryProfileRequestAllFrontend() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        String queryId = "3f7a9c2e-6b1d-4f8a-9e73-2c5d8a1b4f90";

        TGetProfileRequest request = new TGetProfileRequest();
        request.setQuery_id(Lists.newArrayList(queryId));
        request.setIs_request_all_frontend(true);

        Frontend self = new Frontend(FrontendNodeType.FOLLOWER, "self", "127.0.0.1", 9010);
        self.setRpcPort(9020);
        Frontend remote = new Frontend(FrontendNodeType.FOLLOWER, "remote", "127.0.0.2", 9010);
        remote.setRpcPort(9021);
        remote.setAlive(true);

        RuntimeProfile summaryProfile = new RuntimeProfile("Summary");
        summaryProfile.addInfoString(ProfileManager.QUERY_ID, queryId);
        summaryProfile.addInfoString(ProfileManager.START_TIME, "2025-04-01 11:00:00");
        summaryProfile.addInfoString(ProfileManager.TOTAL_TIME, "50ms");
        summaryProfile.addInfoString(ProfileManager.QUERY_STATE, "Finished");
        summaryProfile.addInfoString(ProfileManager.SQL_STATEMENT, "SELECT 1");
        summaryProfile.addInfoString(ProfileManager.QUERY_TYPE, "Query");

        TGetProfileResponse remoteResponse = new TGetProfileResponse();
        remoteResponse.setQuery_result(Lists.newArrayList(summaryProfile.toString()));

        try (MockedStatic<ProfileManager> profileManagerMock = mockStatic(ProfileManager.class);
                MockedStatic<GlobalStateMgr> globalStateMgrMock = mockStatic(GlobalStateMgr.class);
                MockedStatic<ThriftRPCRequestExecutor> thriftMock = mockStatic(ThriftRPCRequestExecutor.class)) {

            ProfileManager profileManager = Mockito.mock(ProfileManager.class);
            profileManagerMock.when(ProfileManager::getInstance).thenReturn(profileManager);
            Mockito.when(profileManager.getProfile(queryId)).thenReturn(null);

            GlobalStateMgr globalStateMgr = Mockito.mock(GlobalStateMgr.class);
            NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
            globalStateMgrMock.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
            Mockito.when(globalStateMgr.getNodeMgr()).thenReturn(nodeMgr);
            Mockito.when(nodeMgr.getOtherFrontends()).thenReturn(Lists.newArrayList(remote));

            thriftMock.when(() -> ThriftRPCRequestExecutor.call(Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenReturn(remoteResponse);

            TGetProfileResponse response = impl.getQueryProfile(request);

            Assertions.assertEquals(Lists.newArrayList(summaryProfile.toString()), response.getQuery_result());
        }
    }

    @Test
    public void testGetQueryProfileRequestAllFrontendWithRpcFailure() throws TException {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        String queryId = "3f7a9c2e-6b1d-4f8a-9e73-2c5d8a1b4f90";

        TGetProfileRequest request = new TGetProfileRequest();
        request.setQuery_id(Lists.newArrayList(queryId));
        request.setIs_request_all_frontend(true);

        Frontend failedFrontend = new Frontend(FrontendNodeType.FOLLOWER, "node01", "127.0.0.2", 9010);
        failedFrontend.setRpcPort(9021);
        failedFrontend.setAlive(true);

        Frontend frontend = new Frontend(FrontendNodeType.FOLLOWER, "node02", "127.0.0.3", 9010);
        frontend.setRpcPort(9022);
        frontend.setAlive(true);

        try (MockedStatic<ProfileManager> profileManagerMock = mockStatic(ProfileManager.class);
                MockedStatic<GlobalStateMgr> globalStateMgrMock = mockStatic(GlobalStateMgr.class);
                MockedStatic<ThriftRPCRequestExecutor> thriftMock = mockStatic(ThriftRPCRequestExecutor.class)) {

            ProfileManager profileManager = Mockito.mock(ProfileManager.class);
            profileManagerMock.when(ProfileManager::getInstance).thenReturn(profileManager);
            Mockito.when(profileManager.getProfile(queryId)).thenReturn(null);

            GlobalStateMgr globalStateMgr = Mockito.mock(GlobalStateMgr.class);
            NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
            globalStateMgrMock.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);
            Mockito.when(globalStateMgr.getNodeMgr()).thenReturn(nodeMgr);
            Mockito.when(nodeMgr.getOtherFrontends()).thenReturn(Lists.newArrayList(failedFrontend, frontend));

            thriftMock.when(() -> ThriftRPCRequestExecutor.call(Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenAnswer(invocation -> {
                        TNetworkAddress address = invocation.getArgument(1);
                        ThriftRPCRequestExecutor.MethodCallable callable = invocation.getArgument(2);
                        FrontendService.Client client = Mockito.mock(FrontendService.Client.class);
                        Mockito.when(client.getQueryProfile(any())).thenAnswer(clientInvocation -> {
                            TGetProfileRequest forwardedRequest = clientInvocation.getArgument(0);
                            Assertions.assertEquals(Lists.newArrayList(queryId), forwardedRequest.getQuery_id());
                            Assertions.assertFalse(forwardedRequest.isIs_request_all_frontend());
                            if (failedFrontend.getHost().equals(address.getHostname())) {
                                throw new TException("rpc failure");
                            }
                            return new TGetProfileResponse();
                        });
                        return callable.apply(client);
                    });

            TGetProfileResponse response = impl.getQueryProfile(request);

            Assertions.assertEquals(Lists.newArrayList(""), response.getQuery_result());
        }
    }

    @Test
    public void testCreatePartitionSkipDroppedPartition() throws TException {
        // Test that when a partition is dropped between create and get (e.g. by TTL cleaner),
        // the partition should be skipped instead of causing NPE
        final String droppedPartitionName = "p19900426";

        new MockUp<GlobalTransactionMgr>() {
            @Mock
            public TransactionState getTransactionState(long dbId, long transactionId) {
                return new TransactionState();
            }
        };

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                .getTable(db.getFullName(), "site_access_day");

        // Mock getPartition to return null for a specific partition name, simulating TTL drop
        // This simulates the race condition where partition is created but then dropped by TTL cleaner
        // before buildCreatePartitionResponse can retrieve it
        new MockUp<OlapTable>() {
            @Mock
            public Partition getPartition(mockit.Invocation invocation, String partitionName, boolean isTemp) {
                // Return null for the specific partition we're testing, simulating it was dropped by TTL
                if (droppedPartitionName.equals(partitionName)) {
                    return null;
                }
                // Call the real method for other partitions
                return invocation.proceed(partitionName, isTemp);
            }
        };

        List<List<String>> partitionValues = Lists.newArrayList();
        List<String> values = Lists.newArrayList();
        values.add("1990-04-26");
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDb_id(db.getId());
        request.setTable_id(table.getId());
        request.setPartition_values(partitionValues);

        // Should not throw NPE, should return OK
        TCreatePartitionResult result = impl.createPartition(request);

        // The request should succeed
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
        // partitions should be empty since the created partition was "dropped" by TTL
        Assertions.assertTrue(result.getPartitions() == null || result.getPartitions().isEmpty());
    }

    @Test
    public void testGetPartitionAccessTimes() throws Exception {
        boolean saved = Config.enable_collect_partition_access_time;
        Config.enable_collect_partition_access_time = true;
        try {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), "site_access_auto");

            // Record a query access on every (logical) partition of the table on this (local) FE.
            List<Long> partitionIds = table.getPartitions().stream()
                    .map(Partition::getId).collect(Collectors.toList());
            GlobalStateMgr.getCurrentState().getPartitionAccessTimeMgr()
                    .recordAccess(db.getId(), table.getId(), partitionIds);

            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

            // Batch request carrying this table; the handler is lock-free and returns logicalPartitionId -> ms.
            TGetPartitionAccessTimesRequest request = new TGetPartitionAccessTimesRequest();
            TPartitionAccessTimeTableRef ref = new TPartitionAccessTimeTableRef();
            ref.setDb_id(db.getId());
            ref.setTable_id(table.getId());
            request.setTables(Lists.newArrayList(ref));

            TGetPartitionAccessTimesResponse response = impl.getPartitionAccessTimes(request);
            Assertions.assertEquals(TStatusCode.OK, response.getStatus().getStatus_code());
            Map<Long, Long> accessTimes = response.getPartition_id_to_access_time_ms();
            Assertions.assertNotNull(accessTimes);
            Assertions.assertEquals(partitionIds.size(), accessTimes.size());
            for (Long pid : partitionIds) {
                Assertions.assertTrue(accessTimes.getOrDefault(pid, 0L) > 0);
            }

            // A table absent on this FE (bogus id) must not fail: the lock-free snapshot returns empty.
            TGetPartitionAccessTimesRequest missingReq = new TGetPartitionAccessTimesRequest();
            TPartitionAccessTimeTableRef missingRef = new TPartitionAccessTimeTableRef();
            missingRef.setDb_id(db.getId());
            missingRef.setTable_id(-1L);
            missingReq.setTables(Lists.newArrayList(missingRef));
            TGetPartitionAccessTimesResponse missingResp = impl.getPartitionAccessTimes(missingReq);
            Assertions.assertEquals(TStatusCode.OK, missingResp.getStatus().getStatus_code());
            Assertions.assertTrue(missingResp.getPartition_id_to_access_time_ms().isEmpty());
        } finally {
            Config.enable_collect_partition_access_time = saved;
        }
    }

    /**
     * Register an LDAP security integration and put it on the authentication chain, then stub the LDAP bind
     * so no directory server is needed. Returns a counter of bind attempts: asserting it is non-zero proves
     * the chain actually reached the integration instead of skipping it.
     */
    private AtomicInteger withLdapSecurityIntegration(String name, String validPassword) {
        Map<String, String> properties = new HashMap<>();
        properties.put(SecurityIntegration.SECURITY_INTEGRATION_PROPERTY_TYPE_KEY,
                AuthPlugin.Server.AUTHENTICATION_LDAP_SIMPLE.name());
        properties.put(SimpleLDAPSecurityIntegration.AUTHENTICATION_LDAP_SIMPLE_SERVER_HOST, "localhost");
        properties.put(SimpleLDAPSecurityIntegration.AUTHENTICATION_LDAP_SIMPLE_SERVER_PORT, "389");
        properties.put(SimpleLDAPSecurityIntegration.AUTHENTICATION_LDAP_SIMPLE_BIND_DN_PATTERN,
                "uid=${USER},ou=People,dc=example,dc=com");
        GlobalStateMgr.getCurrentState().getAuthenticationMgr().replayCreateSecurityIntegration(name, properties);
        Config.authentication_chain = new String[] {"native", name};

        AtomicInteger bindCount = new AtomicInteger();
        new MockUp<LDAPAuthProvider>() {
            @Mock
            public void checkPassword(String dn, String password) throws Exception {
                bindCount.incrementAndGet();
                if (!validPassword.equals(password)) {
                    throw new AuthenticationException("invalid credentials");
                }
            }
        };
        return bindCount;
    }

    private void dropLdapSecurityIntegration(String name, String[] savedAuthChain) throws Exception {
        Config.authentication_chain = savedAuthChain;
        GlobalStateMgr.getCurrentState().getAuthenticationMgr().replayDropSecurityIntegration(name);
    }

    @Test
    public void testLoadTxnBeginAuthenticatesSecurityIntegrationLdapUser() throws Exception {
        // The load RPCs build their own ConnectContext, so before the fix the chain compared the integration
        // against an unset authPlugin and skipped it: an LDAP user defined by a security integration could
        // never authenticate here. This runs the real chain (only the LDAP bind is stubbed) and isolates the
        // authentication step; the privilege step has its own cases below.
        String siName = "ldap_corp_txn_auth";
        String[] savedAuthChain = Config.authentication_chain;
        AtomicInteger bindCount = withLdapSecurityIntegration(siName, "ldap_password");

        try (MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
            request.setLabel(UUID.randomUUID().toString());
            request.setDb("test");
            request.setTbl("site_access_auto");
            request.setUser("ldap_user");
            request.setPasswd("ldap_password");
            // the BE always fills user_ip in; the ephemeral identity is keyed on it
            request.setUser_ip("10.1.2.3");

            TLoadTxnBeginResult result = impl.loadTxnBegin(request);

            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
            Assertions.assertEquals(1, bindCount.get(), "the chain must reach the LDAP integration");
        } finally {
            dropLdapSecurityIntegration(siName, savedAuthChain);
        }
    }

    @Test
    public void testLoadTxnBeginRejectsSecurityIntegrationUserWithoutPrivilege() throws Exception {
        // Pairs with the case above: letting the chain match more integrations must not loosen authorization.
        // The LDAP user authenticates but its groups map to no role holding INSERT, so the load is refused.
        String siName = "ldap_corp_txn_priv";
        String[] savedAuthChain = Config.authentication_chain;
        AtomicInteger bindCount = withLdapSecurityIntegration(siName, "ldap_password");

        try {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
            request.setLabel(UUID.randomUUID().toString());
            request.setDb("test");
            request.setTbl("site_access_auto");
            request.setUser("ldap_user");
            request.setPasswd("ldap_password");
            // the BE always fills user_ip in; the ephemeral identity is keyed on it
            request.setUser_ip("10.1.2.3");

            TLoadTxnBeginResult result = impl.loadTxnBegin(request);

            Assertions.assertNotEquals(TStatusCode.OK, result.getStatus().getStatus_code());
            Assertions.assertTrue(String.join(";", result.getStatus().getError_msgs()).contains("INSERT"),
                    "the refusal must name the missing privilege: " + result.getStatus().getError_msgs());
            Assertions.assertEquals(1, bindCount.get(), "authentication itself must have succeeded");
        } finally {
            dropLdapSecurityIntegration(siName, savedAuthChain);
        }
    }

    @Test
    public void testLoadTxnBeginRejectsSecurityIntegrationUserWithWrongPassword() throws Exception {
        String siName = "ldap_corp_txn_pwd";
        String[] savedAuthChain = Config.authentication_chain;
        AtomicInteger bindCount = withLdapSecurityIntegration(siName, "ldap_password");

        try (MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
            request.setLabel(UUID.randomUUID().toString());
            request.setDb("test");
            request.setTbl("site_access_auto");
            request.setUser("ldap_user");
            request.setPasswd("wrong_password");
            request.setUser_ip("10.1.2.3");

            TLoadTxnBeginResult result = impl.loadTxnBegin(request);

            Assertions.assertNotEquals(TStatusCode.OK, result.getStatus().getStatus_code());
            Assertions.assertEquals(1, bindCount.get(), "the LDAP bind must have been attempted and failed");
        } finally {
            dropLdapSecurityIntegration(siName, savedAuthChain);
        }
    }

    @Test
    public void testLoadTxnBeginAuthorizesOnTheAuthenticatedContext() throws Exception {
        // A user coming from a security integration is ephemeral and owns no roles of its own: every
        // privilege it has comes from the roles its groups map to, and authentication puts those on the
        // context it authenticated. Authorizing on a fresh context instead would come back with no roles
        // and reject an LDAP user that does have INSERT through a group.
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
        request.setLabel("test_label_group_derived_roles");
        request.setDb("test");
        request.setTbl("site_access_auto");
        request.setUser("ldap_user");
        request.setPasswd("ldap_password");
        // the BE always fills user_ip in; without it the ephemeral identity would carry a null host
        request.setUser_ip("10.1.2.3");

        UserIdentity ephemeralUser = UserIdentity.createEphemeralUserIdent("ldap_user", "10.1.2.3");
        Set<Long> groupDerivedRoles = Set.of(1234L);
        AtomicReference<ConnectContext> authenticatedContext = new AtomicReference<>();
        AtomicReference<ConnectContext> authorizedContext = new AtomicReference<>();

        try (MockedStatic<AuthenticationHandler> mockedAuth = mockStatic(AuthenticationHandler.class);
                MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            mockedAuth.when(() -> AuthenticationHandler.authenticate(
                            any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenAnswer(invocation -> {
                        ConnectContext authContext = invocation.getArgument(0);
                        // Stand in for the real handler, which resolves groups and the roles they map to.
                        authContext.setCurrentUserIdentity(ephemeralUser);
                        authContext.setCurrentRoleIds(groupDerivedRoles);
                        authenticatedContext.set(authContext);
                        return ephemeralUser;
                    });
            mockedAuthz.when(() -> Authorizer.checkTableAction(any(ConnectContext.class), any(String.class),
                            any(String.class), eq(PrivilegeType.INSERT)))
                    .thenAnswer(invocation -> {
                        authorizedContext.set(invocation.getArgument(0));
                        return null;
                    });

            TLoadTxnBeginResult result = impl.loadTxnBegin(request);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatus_code());
        }

        Assertions.assertNotNull(authorizedContext.get(), "the INSERT check must run");
        Assertions.assertSame(authenticatedContext.get(), authorizedContext.get());
        Assertions.assertEquals(groupDerivedRoles, authorizedContext.get().getCurrentRoleIds());
    }

    private void withJwtSecurityIntegration(String name) {
        GlobalStateMgr.getCurrentState().setJwkMgr(new MockTokenUtils.MockJwkMgr());
        Map<String, String> properties = new HashMap<>();
        properties.put(SecurityIntegration.SECURITY_INTEGRATION_PROPERTY_TYPE_KEY, AuthPlugin.Server.AUTHENTICATION_JWT.name());
        properties.put(JWTAuthenticationProvider.JWT_JWKS_URL, "jwks.json");
        properties.put(JWTAuthenticationProvider.JWT_PRINCIPAL_FIELD, "preferred_username");
        properties.put(JWTAuthenticationProvider.JWT_REQUIRED_ISSUER, "http://localhost:38080/realms/master");
        GlobalStateMgr.getCurrentState().getAuthenticationMgr().replayCreateSecurityIntegration(name, properties);
        Config.authentication_chain = new String[] {"native", name};
    }

    @Test
    public void testLoadTxnBeginRoutesABearerTokenByAuthType() throws Exception {
        // TC-L3-48-01: auth_type="bearer" means "passwd carries a token": the FE routes it through
        // the issuer-based chain instead of treating it as a password for `user`.
        String siName = "jwt_corp_txn_bearer";
        String[] savedAuthChain = Config.authentication_chain;
        withJwtSecurityIntegration(siName);
        try (MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
            request.setLabel(UUID.randomUUID().toString());
            request.setDb("test");
            request.setTbl("site_access_auto");
            request.setUser("harbor");
            request.setPasswd(new MockTokenUtils().generateTestOIDCToken(3600 * 1000));
            request.setAuth_type("bearer");
            request.setUser_ip("10.1.2.3");
            TLoadTxnBeginResult begun = impl.loadTxnBegin(request);
            Assertions.assertEquals(TStatusCode.OK, begun.getStatus().getStatus_code(), String.valueOf(begun.getStatus()));
            // Release the transaction: the per-BE stream load limit counts every open one, and other
            // tests in this class begin theirs against the same limit.
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                    GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId(), begun.getTxnId(),
                    "test cleanup");

            // The same bytes without the auth_type are a password login for `harbor`, which fails: the
            // field is what selects the path, not the shape of the secret.
            request.unsetAuth_type();
            request.setLabel(UUID.randomUUID().toString());
            Assertions.assertNotEquals(TStatusCode.OK, impl.loadTxnBegin(request).getStatus().getStatus_code());
        } finally {
            Config.authentication_chain = savedAuthChain;
            GlobalStateMgr.getCurrentState().getAuthenticationMgr().replayDropSecurityIntegration(siName);
        }
    }

    @Test
    public void testBearerStreamLoadIsRecordedUnderTheTokenUser() throws Exception {
        // A BE forwarding a Bearer stream load sends an empty `user`: the principal is in the
        // token. Both the load task and the pipeline put stage must carry the user the token
        // authenticated as, or SHOW STREAM LOAD shows no user and user-scoped resource groups
        // never match.
        String siName = "jwt_corp_load_user";
        String[] savedAuthChain = Config.authentication_chain;
        boolean savedPipelineStreamLoad = Config.enable_pipeline_stream_load;
        withJwtSecurityIntegration(siName);
        long txnId = -1;
        try (MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            String token = new MockTokenUtils().generateTestOIDCToken(3600 * 1000);
            TLoadTxnBeginRequest begin = new TLoadTxnBeginRequest();
            begin.setLabel(UUID.randomUUID().toString());
            begin.setDb("test");
            begin.setTbl("site_access_auto");
            begin.setUser("");
            begin.setPasswd(token);
            begin.setAuth_type("bearer");
            begin.setUser_ip("10.1.2.3");
            TLoadTxnBeginResult begun = impl.loadTxnBegin(begin);
            Assertions.assertEquals(TStatusCode.OK, begun.getStatus().getStatus_code(),
                    String.valueOf(begun.getStatus()));
            txnId = begun.getTxnId();
            Assertions.assertEquals("harbor", GlobalStateMgr.getCurrentState().getStreamLoadMgr()
                    .getTaskByLabel(begin.getLabel()).getUser());

            // The put stage: authenticating the token set the context's user; the pipeline branch
            // must not overwrite it with the empty declared one. Planning itself may fail here.
            Config.enable_pipeline_stream_load = true;
            TStreamLoadPutRequest put = new TStreamLoadPutRequest();
            put.setDb("test");
            put.setTbl("site_access_auto");
            put.setUser("");
            put.setPasswd(token);
            put.setAuth_type("bearer");
            put.setUser_ip("10.1.2.3");
            put.setTxnId(txnId);
            put.setBackend_id(10001);
            put.setFileType(TFileType.FILE_STREAM);
            ConnectContext context = new ConnectContext();
            context.setQualifiedUser("harbor");
            try {
                impl.streamLoadPutImpl(context, put);
            } catch (Exception e) {
                // Only the user set before planning matters.
            }
            Assertions.assertEquals("harbor", context.getQualifiedUser());
        } finally {
            Config.enable_pipeline_stream_load = savedPipelineStreamLoad;
            if (txnId != -1) {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                        GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId(),
                        txnId, "test cleanup");
            }
            Config.authentication_chain = savedAuthChain;
            GlobalStateMgr.getCurrentState().getAuthenticationMgr()
                    .replayDropSecurityIntegration(siName);
        }
    }

    @Test
    public void testStreamLoadPutRecoversASecurityIntegrationUser() throws Exception {
        // TC-L3-48-04: a security-integration user is not in the native table, so the put stage cannot
        // look the identity up; it has to authenticate the credential again. The request then fails on
        // its column mapping exactly like root's does - which is the proof it got past authentication.
        String siName = "ldap_corp_put";
        String[] savedAuthChain = Config.authentication_chain;
        AtomicInteger bindCount = withLdapSecurityIntegration(siName, "ldap_password");
        try (MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TStreamLoadPutRequest request = new TStreamLoadPutRequest();
            request.setDb("test");
            request.setTbl("site_access_hour");
            request.setUser("ldap_user");
            request.setPasswd("ldap_password");
            request.setUser_ip("10.1.2.3");
            request.setTxnId(1024);
            request.setColumnSeparator(",");
            request.setFileType(TFileType.FILE_STREAM);
            request.setColumns("col1,event_day=str_to_date(col1)");

            TStatus status = impl.streamLoadPut(request).getStatus();
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, status.getStatus_code(), String.valueOf(status));
            Assertions.assertTrue(status.getError_msgs().get(0).contains("str_to_date"), String.valueOf(status));
            Assertions.assertEquals(1, bindCount.get(), "the identity was recovered by authenticating the credential");
        } finally {
            dropLdapSecurityIntegration(siName, savedAuthChain);
        }
    }

    /**
     * TC-L3-48-08 / AC-16: every load RPC that carries a credential routes it by `auth_type` the same
     * way - unset and "basic" read `passwd` as a password for `user`, "bearer" reads it as a token.
     * Seven entry points, one table, so an eighth added without the switch goes red.
     */
    @Test
    public void testEveryLoadEntryPointRoutesTheCredentialByAuthType() throws Exception {
        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        java.util.concurrent.atomic.AtomicReference<AuthCredentials> seen = new java.util.concurrent.atomic.AtomicReference<>();
        try (MockedStatic<AuthenticationHandler> mocked = mockStatic(AuthenticationHandler.class);
                MockedStatic<Authorizer> ignoredAuthz = mockStatic(Authorizer.class)) {
            mocked.when(() -> AuthenticationHandler.authenticate(any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenAnswer(invocation -> {
                        seen.set(invocation.getArgument(1));
                        ConnectContext ctx = invocation.getArgument(0);
                        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
                        ctx.setQualifiedUser("root");
                        return UserIdentity.ROOT;
                    });

            java.util.Map<String, java.util.function.Consumer<String>> entryPoints = new java.util.LinkedHashMap<>();
            entryPoints.put("checkAuth", authType -> {
                TAuthenticateParams p = new TAuthenticateParams();
                p.setUser("u");
                p.setPasswd("secret");
                p.setHost("10.1.2.3");
                if (authType != null) {
                    p.setAuth_type(authType);
                }
                try {
                    impl.checkAuth(p);
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
            });
            entryPoints.put("loadTxnBegin", authType -> {
                TLoadTxnBeginRequest r = new TLoadTxnBeginRequest();
                r.setLabel(UUID.randomUUID().toString());
                r.setDb("test");
                r.setTbl("site_access_auto");
                r.setUser("u");
                r.setPasswd("secret");
                r.setUser_ip("10.1.2.3");
                if (authType != null) {
                    r.setAuth_type(authType);
                }
                try {
                    TLoadTxnBeginResult begun = impl.loadTxnBegin(r);
                    if (begun.getStatus().getStatus_code() == TStatusCode.OK) {
                        // release it: the per-BE stream load limit counts open transactions
                        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                                GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test").getId(),
                                begun.getTxnId(), "test cleanup");
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            entryPoints.put("streamLoadPut", authType -> {
                TStreamLoadPutRequest r = new TStreamLoadPutRequest();
                r.setDb("test");
                r.setTbl("site_access_hour");
                r.setUser("u");
                r.setPasswd("secret");
                r.setUser_ip("10.1.2.3");
                r.setTxnId(-1);
                r.setFileType(TFileType.FILE_STREAM);
                if (authType != null) {
                    r.setAuth_type(authType);
                }
                impl.streamLoadPut(r);
            });
            entryPoints.put("loadTxnCommit", authType -> {
                TLoadTxnCommitRequest r = new TLoadTxnCommitRequest();
                r.setDb("test");
                r.setTbl("site_access_hour");
                r.setUser("u");
                r.setPasswd("secret");
                r.setUser_ip("10.1.2.3");
                r.setTxnId(-1);
                if (authType != null) {
                    r.setAuth_type(authType);
                }
                try {
                    impl.loadTxnCommit(r);
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
            });
            entryPoints.put("loadTxnPrepare", authType -> {
                TLoadTxnCommitRequest r = new TLoadTxnCommitRequest();
                r.setDb("test");
                r.setTbl("site_access_hour");
                r.setUser("u");
                r.setPasswd("secret");
                r.setUser_ip("10.1.2.3");
                r.setTxnId(-1);
                if (authType != null) {
                    r.setAuth_type(authType);
                }
                try {
                    impl.loadTxnPrepare(r);
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
            });
            entryPoints.put("loadTxnRollback", authType -> {
                TLoadTxnRollbackRequest r = new TLoadTxnRollbackRequest();
                r.setDb("test");
                r.setTbl("site_access_hour");
                r.setUser("u");
                r.setPasswd("secret");
                r.setUser_ip("10.1.2.3");
                r.setTxnId(-1);
                if (authType != null) {
                    r.setAuth_type(authType);
                }
                try {
                    impl.loadTxnRollback(r);
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
            });
            entryPoints.put("requestMergeCommit", authType -> {
                TMergeCommitRequest r = new TMergeCommitRequest();
                r.setDb("test");
                r.setTbl("site_access_hour");
                r.setUser("u");
                r.setPasswd("secret");
                r.setUser_ip("10.1.2.3");
                r.setBackend_id(10001);
                r.setBackend_host("127.0.0.1");
                r.setParams(new java.util.HashMap<>());
                if (authType != null) {
                    r.setAuth_type(authType);
                }
                try {
                    impl.requestMergeCommit(r);
                } catch (TException e) {
                    throw new RuntimeException(e);
                }
            });

            for (java.util.Map.Entry<String, java.util.function.Consumer<String>> ep : entryPoints.entrySet()) {
                for (String authType : new String[] {null, "basic", "bearer"}) {
                    seen.set(null);
                    ep.getValue().accept(authType);
                    AuthCredentials cred = seen.get();
                    Assertions.assertNotNull(cred, ep.getKey() + " with auth_type=" + authType + " never authenticated");
                    boolean bearer = "bearer".equals(authType);
                    Assertions.assertEquals(bearer ? AuthCredentialKind.BEARER_TOKEN : AuthCredentialKind.PLAIN_PASSWORD,
                            cred.kind(), ep.getKey() + " with auth_type=" + authType);
                    Assertions.assertEquals(bearer ? null : "u", cred.userDeclared(), ep.getKey() + ": declared user");
                    Assertions.assertEquals("secret", new String(cred.rawSecret(), java.nio.charset.StandardCharsets.UTF_8),
                            ep.getKey() + ": the secret bytes are passed through untouched");
                }
            }
        }
    }

    @Test
    public void testATokenSentWithoutAuthTypeIsJustAWrongPassword() throws Exception {
        // TC-L3-410-03: what an old FE, or a BE that predates the field, makes of a Bearer token: it
        // arrives as `passwd` with no auth_type, so it is checked as the password of `user` and fails.
        // Documented upgrade behaviour - a 401, never an accidental login.
        String siName = "jwt_corp_compat";
        String[] savedAuthChain = Config.authentication_chain;
        withJwtSecurityIntegration(siName);
        try {
            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TLoadTxnBeginRequest request = new TLoadTxnBeginRequest();
            request.setLabel(UUID.randomUUID().toString());
            request.setDb("test");
            request.setTbl("site_access_auto");
            request.setUser("harbor");
            request.setPasswd(new MockTokenUtils().generateTestOIDCToken(3600 * 1000));
            request.setUser_ip("10.1.2.3");
            TLoadTxnBeginResult result = impl.loadTxnBegin(request);
            Assertions.assertNotEquals(TStatusCode.OK, result.getStatus().getStatus_code(), String.valueOf(result.getStatus()));
            Assertions.assertTrue(String.valueOf(result.getStatus().getError_msgs()).contains("Access denied"),
                    String.valueOf(result.getStatus()));
        } finally {
            Config.authentication_chain = savedAuthChain;
            GlobalStateMgr.getCurrentState().getAuthenticationMgr().replayDropSecurityIntegration(siName);
        }
    }

    @Test
    public void testStreamLoadPutFallsBackToTheDeclaredNameWhenTheCredentialFails() throws Exception {
        // The put stage re-authenticates a user the native table does not know. When that fails it must not
        // fail the request on its own - loadTxnBegin is the gate - but the identity it falls back to is only
        // the declared name: an unauthenticated user gets no roles, in particular no group-derived ones.
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        AtomicReference<ConnectContext> planned = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            planned.set(invocation.getArgument(0));
            return null;
        }).when(impl).streamLoadPutImpl(any(ConnectContext.class), any(TStreamLoadPutRequest.class));
        AtomicInteger attempts = new AtomicInteger();
        try (MockedStatic<AuthenticationHandler> mockedAuth = mockStatic(AuthenticationHandler.class)) {
            mockedAuth.when(() -> AuthenticationHandler.authenticate(any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenAnswer(invocation -> {
                        attempts.incrementAndGet();
                        throw new AuthenticationException("Access denied");
                    });
            TStreamLoadPutRequest request = new TStreamLoadPutRequest();
            request.setDb("test");
            request.setTbl("site_access_hour");
            request.setUser("ghost_user");
            request.setPasswd("wrong_password");
            request.setUser_ip("10.1.2.3");
            request.setTxnId(1024);
            request.setFileType(TFileType.FILE_STREAM);
            impl.streamLoadPut(request);
        }

        Assertions.assertEquals(1, attempts.get(), "the put stage must try the credential before falling back");
        ConnectContext context = planned.get();
        Assertions.assertNotNull(context, "the request goes on to planning");
        Assertions.assertEquals(UserIdentity.createAnalyzedUserIdentWithIp("ghost_user", "10.1.2.3"),
                context.getCurrentUserIdentity());
        Assertions.assertTrue(context.getCurrentRoleIds().isEmpty(), String.valueOf(context.getCurrentRoleIds()));
    }

    @Test
    public void testExternalTableCheckAuthorizesOnTheAuthenticatedContext() throws Exception {
        // beginRemoteTxn of a StarRocks external table: the source cluster sends "user@host". The host part is
        // stripped before authenticating, and INSERT is checked on the very context authentication filled in,
        // so a security-integration user whose INSERT comes from a group mapping is accepted.
        boolean savedCheck = Config.enable_starrocks_external_table_auth_check;
        Config.enable_starrocks_external_table_auth_check = true;
        UserIdentity ephemeralUser = UserIdentity.createEphemeralUserIdent("ldap_user", "10.1.2.3");
        Set<Long> groupDerivedRoles = Set.of(1234L);
        AtomicReference<AuthCredentials> seen = new AtomicReference<>();
        AtomicReference<ConnectContext> authenticatedContext = new AtomicReference<>();
        List<ConnectContext> authorizedContexts = new ArrayList<>();
        try (MockedStatic<AuthenticationHandler> mockedAuth = mockStatic(AuthenticationHandler.class);
                MockedStatic<Authorizer> mockedAuthz = mockStatic(Authorizer.class)) {
            mockedAuth.when(() -> AuthenticationHandler.authenticate(any(ConnectContext.class), any(AuthCredentials.class)))
                    .thenAnswer(invocation -> {
                        ConnectContext authContext = invocation.getArgument(0);
                        authContext.setCurrentUserIdentity(ephemeralUser);
                        authContext.setCurrentRoleIds(groupDerivedRoles);
                        seen.set(invocation.getArgument(1));
                        authenticatedContext.set(authContext);
                        return ephemeralUser;
                    });
            mockedAuthz.when(() -> Authorizer.checkTableAction(any(ConnectContext.class), any(String.class),
                            any(String.class), eq(PrivilegeType.INSERT)))
                    .thenAnswer(invocation -> {
                        authorizedContexts.add(invocation.getArgument(0));
                        return null;
                    });

            TAuthenticateParams params = new TAuthenticateParams();
            params.setUser("ldap_user@10.1.2.3");
            params.setPasswd("ldap_password");
            params.setHost("10.1.2.3");
            params.setDb_name("test");
            params.setTable_names(List.of("site_access_hour", "site_access_auto"));
            TStatus status = FrontendServiceImpl.checkAuthAndExternalTablePriv(params);
            Assertions.assertEquals(TStatusCode.OK, status.getStatus_code(), String.valueOf(status));
        } finally {
            Config.enable_starrocks_external_table_auth_check = savedCheck;
        }

        AuthCredentials cred = seen.get();
        Assertions.assertEquals("ldap_user", cred.userDeclared(), "the @host suffix is not part of the user name");
        Assertions.assertEquals(AuthCredentialKind.PLAIN_PASSWORD, cred.kind());
        Assertions.assertEquals("ldap_password", new String(cred.rawSecret(), java.nio.charset.StandardCharsets.UTF_8));
        Assertions.assertEquals(2, authorizedContexts.size(), "INSERT is checked on every table");
        for (ConnectContext authorized : authorizedContexts) {
            Assertions.assertSame(authenticatedContext.get(), authorized);
            Assertions.assertEquals(groupDerivedRoles, authorized.getCurrentRoleIds());
        }
    }

    @Test
    public void testExternalTableCheckRefusesAWrongPassword() throws Exception {
        // The real chain this time: root with its real (empty) password is let through, the same user with a
        // wrong password is refused, and beginRemoteTxn stops there instead of opening a transaction.
        boolean savedCheck = Config.enable_starrocks_external_table_auth_check;
        Config.enable_starrocks_external_table_auth_check = true;
        try {
            TAuthenticateParams params = new TAuthenticateParams();
            params.setUser("root@127.0.0.1");
            params.setPasswd("");
            params.setHost("127.0.0.1");
            params.setDb_name("test");
            params.setTable_names(List.of("site_access_hour"));
            TStatus accepted = FrontendServiceImpl.checkAuthAndExternalTablePriv(params);
            Assertions.assertEquals(TStatusCode.OK, accepted.getStatus_code(), String.valueOf(accepted));

            params.setPasswd("wrong_password");
            TStatus refused = FrontendServiceImpl.checkAuthAndExternalTablePriv(params);
            Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, refused.getStatus_code(), String.valueOf(refused));
            Assertions.assertTrue(refused.getError_msgs().contains("Please check that your user or password is correct"),
                    String.valueOf(refused));

            TBeginRemoteTxnRequest request = new TBeginRemoteTxnRequest();
            request.setAuth_info(params);
            TBeginRemoteTxnResponse response = new FrontendServiceImpl(exeEnv).beginRemoteTxn(request);
            Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED, response.getStatus().getStatus_code(),
                    String.valueOf(response.getStatus()));
        } finally {
            Config.enable_starrocks_external_table_auth_check = savedCheck;
        }
    }

    private FrontendServiceImpl newPipelineStreamLoadFrontendService() {
        FrontendServiceImpl impl = spy(new FrontendServiceImpl(exeEnv));
        doReturn(new TNetworkAddress("127.0.0.99", 8060)).when(impl).getClientAddr();
        return impl;
    }

    private long beginSyncStreamLoadTxn(FrontendServiceImpl impl, String label) throws Exception {
        TLoadTxnBeginRequest beginRequest = new TLoadTxnBeginRequest();
        beginRequest.setLabel(label);
        beginRequest.setDb("test");
        beginRequest.setTbl("site_access_empty");
        beginRequest.setUser("root");
        beginRequest.setPasswd("");
        beginRequest.setBackend_id(10001);
        TLoadTxnBeginResult beginResult = impl.loadTxnBegin(beginRequest);
        Assertions.assertEquals(TStatusCode.OK, beginResult.getStatus().getStatus_code(),
                String.valueOf(beginResult.getStatus()));
        return beginResult.getTxnId();
    }

    private TStreamLoadPutRequest buildPipelineStreamLoadPutRequest(long txnId, TUniqueId loadId) {
        TStreamLoadPutRequest loadRequest = new TStreamLoadPutRequest();
        loadRequest.setDb("test");
        loadRequest.setTbl("site_access_empty");
        loadRequest.setTxnId(txnId);
        loadRequest.setLoadId(loadId);
        loadRequest.setFileType(TFileType.FILE_STREAM);
        loadRequest.setUser("root");
        loadRequest.setColumnSeparator(",");
        loadRequest.setBackend_id(10001);
        return loadRequest;
    }

    private class PipelinePutFixture implements AutoCloseable {
        final boolean savedFlag = Config.enable_pipeline_stream_load;
        final FrontendServiceImpl impl = newPipelineStreamLoadFrontendService();
        final Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("test");
        final long txnId;
        final TUniqueId loadId = UUIDUtil.genTUniqueId();
        final StreamLoadTask task;
        boolean abortOnClose = true;

        PipelinePutFixture(String labelPrefix, boolean enablePipeline) throws Exception {
            Config.enable_pipeline_stream_load = enablePipeline;
            this.txnId = beginSyncStreamLoadTxn(impl, labelPrefix + "_" + UUID.randomUUID());
            this.task = GlobalStateMgr.getCurrentState().getStreamLoadMgr().getSyncSteamLoadTaskByTxnId(txnId);
        }

        TStreamLoadPutRequest request() {
            return buildPipelineStreamLoadPutRequest(txnId, loadId);
        }

        @Override
        public void close() throws Exception {
            QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
            if (abortOnClose) {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                        .abortTransaction(db.getId(), txnId, "test cleanup");
            }
            Config.enable_pipeline_stream_load = savedFlag;
        }
    }

    @Test
    public void testStreamLoadPutPipelineCallsMaybeWaitOutsideTableLock() throws Exception {
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "site_access_empty");
        AtomicInteger maybeWaitCalls = new AtomicInteger();
        AtomicBoolean writeLockAcquiredInsideMaybeWait = new AtomicBoolean(false);
        AtomicInteger observedTimeoutS = new AtomicInteger(-1);
        AtomicReference<Long> observedMaxPendingTimeoutMs = new AtomicReference<>(-1L);
        AtomicBoolean loadingStartedBeforeMaybeWait = new AtomicBoolean(true);

        try (PipelinePutFixture f = new PipelinePutFixture("test_pipeline_queue", true)) {
            new MockUp<QueryQueueManager>() {
                @Mock
                public void maybeWait(ConnectContext ctx, DefaultCoordinator coord, long maxPendingTimeoutMs) {
                    maybeWaitCalls.incrementAndGet();
                    observedTimeoutS.set(ctx.getSessionVariable().getQueryTimeoutS());
                    observedMaxPendingTimeoutMs.set(maxPendingTimeoutMs);
                    loadingStartedBeforeMaybeWait.set(f.task.getLoadStartTimeMs() > 0);
                    // If table READ lock were still held across maybeWait(), acquiring WRITE lock here would fail.
                    Locker writeLocker = new Locker();
                    boolean locked = writeLocker.tryLockTablesWithIntensiveDbLock(
                            f.db.getId(), Lists.newArrayList(table.getId()), LockType.WRITE, 100, TimeUnit.MILLISECONDS);
                    writeLockAcquiredInsideMaybeWait.set(locked);
                    if (locked) {
                        writeLocker.unLockTablesWithIntensiveDbLock(
                                f.db.getId(), Lists.newArrayList(table.getId()), LockType.WRITE);
                    }
                }
            };
            TStreamLoadPutRequest req = f.request();
            req.setTimeout(123);
            req.setThrift_rpc_timeout_ms(8000);
            TExecPlanFragmentParams plan = f.impl.streamLoadPutImpl(new ConnectContext(), req);
            Assertions.assertNotNull(plan);
            Assertions.assertTrue(plan.is_pipeline);
            Assertions.assertEquals(1, maybeWaitCalls.get());
            Assertions.assertTrue(writeLockAcquiredInsideMaybeWait.get(),
                    "Table READ lock must be released before calling QueryQueueManager.maybeWait()");
            Assertions.assertEquals(123, observedTimeoutS.get());
            Assertions.assertTrue(observedMaxPendingTimeoutMs.get() > 0 && observedMaxPendingTimeoutMs.get() <= 6000L,
                    "maybeWait() must be bounded by remaining 3/4 thrift_rpc_timeout_ms budget");
            Assertions.assertFalse(loadingStartedBeforeMaybeWait.get(),
                    "markLoadingStarted() must be called after maybeWait() succeeds");
            Assertions.assertTrue(f.task.getLoadStartTimeMs() > 0);
            Assertions.assertNotNull(QeProcessorImpl.INSTANCE.getCoordinator(f.loadId));
        }
    }

    @Test
    public void testStreamLoadPutPipelineUnmockedWithQueryQueueLoadDisabled() throws Exception {
        boolean savedQueueLoad = GlobalVariable.isEnableQueryQueueLoad();
        GlobalVariable.setEnableQueryQueueLoad(false);
        try (PipelinePutFixture f = new PipelinePutFixture("test_pipeline_unmocked", true)) {
            TExecPlanFragmentParams plan = f.impl.streamLoadPutImpl(new ConnectContext(), f.request());
            Assertions.assertNotNull(plan);
            Assertions.assertTrue(plan.is_pipeline);
            Assertions.assertTrue(f.task.getLoadStartTimeMs() > 0);
            Assertions.assertInstanceOf(DefaultCoordinator.class, QeProcessorImpl.INSTANCE.getCoordinator(f.loadId));
            DefaultCoordinator coord = (DefaultCoordinator) QeProcessorImpl.INSTANCE.getCoordinator(f.loadId);
            Assertions.assertNotNull(coord.getSlot(),
                    "Real QueryQueueManager.maybeWait() should attach a slot via LocalSlotProvider");
        } finally {
            GlobalVariable.setEnableQueryQueueLoad(savedQueueLoad);
        }
    }

    @Test
    public void testStreamLoadPutPipelineMaybeWaitFailureUnregistersQuery() throws Exception {
        // Pending timeout failure unregisters query and leaves loading unstarted.
        try (PipelinePutFixture f = new PipelinePutFixture("test_pipeline_timeout", true)) {
            new MockUp<QueryQueueManager>() {
                @Mock
                public void maybeWait(ConnectContext ctx, DefaultCoordinator coord, long maxPendingTimeoutMs)
                        throws StarRocksException {
                    throw new StarRocksException("pending timeout");
                }
            };
            StarRocksException ex = assertThrows(StarRocksException.class,
                    () -> f.impl.streamLoadPutImpl(new ConnectContext(), f.request()));
            Assertions.assertTrue(ex.getMessage().contains("pending timeout"));
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(f.loadId));
            Assertions.assertTrue(f.task.getLoadStartTimeMs() <= 0);
        }

        // Interrupt failure restores thread interrupt flag and unregisters query.
        try (PipelinePutFixture f = new PipelinePutFixture("test_pipeline_interrupt", true)) {
            new MockUp<QueryQueueManager>() {
                @Mock
                public void maybeWait(ConnectContext ctx, DefaultCoordinator coord, long maxPendingTimeoutMs)
                        throws InterruptedException {
                    throw new InterruptedException("interrupted while waiting");
                }
            };
            assertThrows(StarRocksException.class, () -> f.impl.streamLoadPutImpl(new ConnectContext(), f.request()));
            Assertions.assertTrue(Thread.interrupted(), "Interrupt flag must be restored on InterruptedException");
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(f.loadId));
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testStreamLoadPutPipelineAbortedTaskRejectsAndUnregisters() throws Exception {
        // Aborted before maybeWait(): skips maybeWait() and unregisters query.
        try (PipelinePutFixture f = new PipelinePutFixture("test_pipeline_aborted_before", true)) {
            f.abortOnClose = false;
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .abortTransaction(f.db.getId(), f.txnId, "aborted before maybeWait");
            AtomicInteger beforeCalls = new AtomicInteger();
            new MockUp<QueryQueueManager>() {
                @Mock
                public void maybeWait(ConnectContext ctx, DefaultCoordinator coord, long maxPendingTimeoutMs) {
                    beforeCalls.incrementAndGet();
                }
            };
            assertThrows(StarRocksException.class, () -> f.impl.streamLoadPutImpl(new ConnectContext(), f.request()));
            Assertions.assertEquals(0, beforeCalls.get());
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(f.loadId));
        }

        // Aborted during maybeWait(): rejects plan, unregisters query, and does not mark loading started.
        try (PipelinePutFixture f = new PipelinePutFixture("test_pipeline_aborted_during", true)) {
            f.abortOnClose = false;
            new MockUp<QueryQueueManager>() {
                @Mock
                public void maybeWait(ConnectContext ctx, DefaultCoordinator coord, long maxPendingTimeoutMs)
                        throws StarRocksException {
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                            .abortTransaction(f.db.getId(), f.txnId, "aborted during maybeWait");
                }
            };
            assertThrows(StarRocksException.class, () -> f.impl.streamLoadPutImpl(new ConnectContext(), f.request()));
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(f.loadId));
            Assertions.assertTrue(f.task.getLoadStartTimeMs() <= 0);
        }
    }

    @Test
    public void testStreamLoadPutPipelineDuplicateFailsFastAndLegacySkipsMaybeWait() throws Exception {
        AtomicInteger maybeWaitCalls = new AtomicInteger();
        new MockUp<QueryQueueManager>() {
            @Mock
            public void maybeWait(ConnectContext ctx, DefaultCoordinator coord, long maxPendingTimeoutMs) {
                maybeWaitCalls.incrementAndGet();
            }
        };

        // Duplicate pipeline streamLoadPut with same loadId must fail fast without overwriting streamLoadTask.coord.
        try (PipelinePutFixture f = new PipelinePutFixture("test_pipeline_dup", true)) {
            TStreamLoadPutRequest req = f.request();
            f.impl.streamLoadPutImpl(new ConnectContext(), req);
            Assertions.assertEquals(1, maybeWaitCalls.get());

            java.lang.reflect.Field coordField = StreamLoadTask.class.getDeclaredField("coord");
            coordField.setAccessible(true);
            Object originalCoord = coordField.get(f.task);
            Assertions.assertSame(QeProcessorImpl.INSTANCE.getCoordinator(f.loadId), originalCoord);

            StarRocksException dupEx = assertThrows(StarRocksException.class,
                    () -> f.impl.streamLoadPutImpl(new ConnectContext(), req));
            Assertions.assertTrue(dupEx.getMessage().contains("duplicate stream load put request"));
            Assertions.assertEquals(1, maybeWaitCalls.get());
            Assertions.assertSame(originalCoord, coordField.get(f.task),
                    "Duplicate pipeline streamLoadPut must not overwrite streamLoadTask.coord");
        }

        // Legacy path (Config.enable_pipeline_stream_load = false) must NOT call maybeWait.
        try (PipelinePutFixture f = new PipelinePutFixture("test_legacy_no_queue", false)) {
            TExecPlanFragmentParams legacyPlan = f.impl.streamLoadPutImpl(new ConnectContext(), f.request());
            Assertions.assertNotNull(legacyPlan);
            Assertions.assertEquals(1, maybeWaitCalls.get());
        }
    }
}
