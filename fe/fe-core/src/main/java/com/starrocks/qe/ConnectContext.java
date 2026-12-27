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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/qe/ConnectContext.java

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

package com.starrocks.qe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.authentication.AccessControlContext;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authentication.AuthenticationProvider;
import com.starrocks.authentication.OAuth2AuthenticationProvider;
import com.starrocks.authentication.UserProperty;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.ObjectType;
import com.starrocks.authorization.PrivilegeException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.util.SqlUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.iceberg.IcebergRewriteDataJob.FinishSinkHandler;
import com.starrocks.http.HttpConnectContext;
import com.starrocks.mysql.MysqlCapability;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.mysql.MysqlSerializer;
import com.starrocks.mysql.ssl.SSLChannel;
import com.starrocks.mysql.ssl.SSLChannelImp;
import com.starrocks.mysql.ssl.SSLContextLoader;
import com.starrocks.plugin.AuditEvent.AuditEventBuilder;
import com.starrocks.proto.PPlanFragmentCancelReason;
import com.starrocks.qe.QueryDetail.QuerySource;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlConnectContext;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.PreResolvedState;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.CleanTemporaryTableStmt;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SetListItem;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.SetType;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.UserVariable;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.QueryMaterializationContext;
import com.starrocks.sql.optimizer.dump.DumpInfo;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.sql.optimizer.statistics.StatisticsLoadBudget;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.spm.SQLPlanStorage;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TPipelineProfileLevel;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TWorkGroup;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.xnio.StreamConnection;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static com.starrocks.common.util.Util.normalizeName;

// When one client connect in, we create a connection context for it.
// We store session information here. Meanwhile, ConnectScheduler all
// connect with its connection id.
public class ConnectContext {
    private static final Logger LOG = LogManager.getLogger(ConnectContext.class);
    protected static ThreadLocal<ConnectContext> threadLocalInfo = new ThreadLocal<>();

    // set this id before analyze
    protected long stmtId;
    protected long forwardedStmtId;
    private int forwardTimes = 0;

    // The queryId of the last query processed by this session.
    // In some scenarios, the user can get the output of a request by queryId,
    // such as Insert, export requests
    protected UUID lastQueryId;

    // The queryId is used to track a user's request. A user request will only have one queryId
    // in the entire StarRocks system. in some scenarios, a user request may be forwarded to multiple
    // nodes for processing or be processed repeatedly, but each execution instance will have
    // the same queryId
    protected volatile UUID queryId;
    private volatile StatementCancellation activeStatement;
    private volatile boolean statementManaged;
    private final Object statementStateLock = new Object();

    // A request will be executed multiple times because of retry or redirect.
    // This id is used to distinguish between different execution instances
    protected TUniqueId executionId;

    // id for this connection
    protected int connectionId;
    // Time when the connection is make
    protected long connectionStartTime;

    // mysql net
    protected MysqlChannel mysqlChannel;

    // state
    protected QueryState state;
    protected long returnRows;

    // error code
    protected String errorCode = "";

    // the protocol capability which server say it can support
    protected MysqlCapability serverCapability;
    // the protocol capability after server and client negotiate
    protected MysqlCapability capability;
    // Indicate if this client is killed.
    protected volatile boolean isKilled;
    // Db
    protected String currentDb = "";

    // Unified access control context holding authentication and authorization information
    // volatile: the HTTP SQL API replaces it per request (setAccessControlContext) from whichever
    // executor thread handles that request, and later requests on the same channel read it.
    protected volatile AccessControlContext accessControlContext = new AccessControlContext();

    // Serializer used to pack MySQL packet.
    protected MysqlSerializer serializer;
    // Variables belong to this session.
    protected SessionVariable sessionVariable;
    // all the modified session variables, will forward to leader
    protected Map<String, SystemVariable> modifiedSessionVariables = Maps.newConcurrentMap();
    // user define variable in this session
    protected Map<String, UserVariable> userVariables;
    protected Map<String, UserVariable> userVariablesCopyInWrite;
    // Executor
    protected volatile StmtExecutor executor;
    // Command this connection is processing.
    protected MysqlCommand command;
    // last command start time
    protected volatile Instant startTime = Instant.now();
    // last command end time
    protected volatile Instant endTime = Instant.ofEpochMilli(0);
    // last command pending time(s), query's timeout should not contain pending time.
    protected volatile int pendingTimeSecond = 0;
    // Cache thread info for this connection.
    protected ThreadInfo threadInfo;

    protected GlobalStateMgr globalStateMgr;
    protected boolean isSend;

    protected AuditEventBuilder auditEventBuilder = new AuditEventBuilder();

    protected String remoteIP;

    protected volatile boolean closed;

    protected QueryDetail queryDetail;

    // isLastStmt is true when original stmt is single stmt
    //    or current processing stmt is the last stmt for multi stmts
    // used to set mysql result package
    protected boolean isLastStmt = true;
    protected boolean isMultiStmt = false;
    // set true when user dump query through HTTP
    protected boolean isHTTPQueryDump = false;

    protected boolean isStatisticsConnection = false;
    protected boolean isStatisticsJob = false;
    protected boolean isStatisticsContext = false;

    protected boolean isMetadataContext = false;
    private MetadataRequestBinding metadataRequest;
    protected boolean needQueued = true;

    protected DumpInfo dumpInfo;

    // The related db ids for current sql
    protected Set<Long> currentSqlDbIds = Sets.newHashSet();

    protected StatementBase.ExplainLevel explainLevel;

    // Set while the finished query's plan is rendered into its profile; scan nodes skip explain lines that read
    // remote metadata, since nothing bounds that read after the query has ended.
    protected boolean explainForProfile = false;

    protected TWorkGroup resourceGroup;

    protected volatile boolean isPending = false;
    protected volatile boolean isPlanning = false;
    protected volatile boolean isForward = false;

    private ConnectContext parent;

    private boolean relationAliasCaseInsensitive = false;
    // Alias mode of the query outside the outermost connector view being expanded; null when no connector
    // view is being expanded. A native view nested in a connector view switches back to it.
    private Boolean relationAliasCaseInsensitiveOutsideConnectorView = null;

    // Keys of the views currently being expanded on the analysis path, used to detect cyclic view
    // definitions. It lives on the session (not on a single QueryAnalyzer.Visitor) so the path is
    // shared across the fresh QueryAnalyzer instances spawned for scalar/IN/EXISTS subqueries; a
    // cycle routed through a subquery would otherwise reset the per-Visitor set on every hop.
    private final Set<String> viewExpansionPath = Sets.newHashSet();

    // The recursive CTE definitions whose recursive member is currently being analyzed, matched by identity
    // so a same-named CTE that shadows one is not taken for it. Like
    // viewExpansionPath it lives on the session (not on a single QueryAnalyzer.Visitor) so it is
    // shared across the fresh QueryAnalyzer instances spawned for scalar/IN/EXISTS subqueries; a
    // recursive reference routed through such a subquery would otherwise not see the enclosing
    // recursive CTE, fall through to the optimizer and expand without end (StackOverflowError).
    private final Set<CTERelation> recursiveCteAnalysisPath = Sets.newIdentityHashSet();

    private final Map<String, PrepareStmtContext> preparedStmtCtxs = Maps.newHashMap();

    // Correctness state for Lance snapshots, independent of MetadataMgr's evictable cache.
    private final Map<String, ConnectorMetadata> lanceQueryMetadata = Maps.newHashMap();

    public synchronized ConnectorMetadata getOrCreateLanceMetadata(String catalog, Supplier<ConnectorMetadata> factory) {
        return queryId == null ? factory.get() : lanceQueryMetadata.computeIfAbsent(catalog, ignored -> factory.get());
    }

    public synchronized void clearLanceQueryMetadata() {
        lanceQueryMetadata.clear();
    }

    // Control whether to read Iceberg caches without populating/updating them for the current execution.
    private boolean onlyReadIcebergCache = false;

    private UUID sessionId;

    private String proxyHostName;
    private AtomicInteger pendingForwardRequests = new AtomicInteger(0);

    // QueryMaterializationContext is different from MaterializationContext that it keeps the context during the query
    // lifecycle instead of per materialized view.
    private QueryMaterializationContext queryMVContext;
    private StatisticsLoadBudget statisticsLoadBudget;

    // What the unlocked pre-pass resolved for the statement being planned, handed to the locked analyzer.
    // Scoped to one statement: StatementPlanner clears it.
    private final PreResolvedState preResolvedState = new PreResolvedState();

    // FE-side Sample-Based Tablet Pre-Split runs before the load coordinator exists. INSERT keeps
    // its per-statement timings here so the eventual profile can attach them. Broker Load instead
    // uses a job-owned collector because its asynchronous work must not depend on this context's
    // statement-level reset or on a reused client context.
    private volatile PreSplitProfile preSplitProfile;

    // Query source to distinguish different types of queries
    private QuerySource querySource = QuerySource.EXTERNAL;

    // In order to ensure the correctness of imported data, in some cases, we don't use connector metadata cache for
    // `insert into table select external table`. Currently, this feature only supports hive table.
    private Optional<Boolean> useConnectorMetadataCache = Optional.empty();

    // running explicit transaction in a session.
    // The temporary state generated by multiple statements in a transaction is recorded in
    // GlobalTransactionMgr#ExplicitTxnState, and the transaction state is recorded in TransactionState.
    private long txnId;

    // session level SPM storage
    private SQLPlanStorage sqlPlanStorage = SQLPlanStorage.create(false);

    private AtomicLong currentThreadAllocatedMemory = new AtomicLong(0);

    // thread id is the thread who created this ConnectContext's id
    private AtomicLong currentThreadId = null;

    // The cnResource of the current session.
    private ComputeResource computeResource = null;

    // listeners for this connection
    private List<Listener> listeners = Lists.newArrayList();

    // Upper bound on the entries the diagnostics area below keeps, so that it stays bounded for
    // the lifetime of the connection whatever a statement records into it. The value is the
    // MySQL default for max_error_count, and the entries kept are the first ones, as MySQL does
    // once the limit is reached.
    private static final int MAX_WARNING_COUNT = 64;

    // Session-level SQL warning buffer (MySQL diagnostics area). Holds the diagnostics produced
    // by the most recent statement that generated any, so they can be read back via
    // SHOW WARNINGS / SHOW ERRORS. Cleared at the start of the next statement, except for SET,
    // transaction control and SHOW statements, which leave it unchanged while they succeed and
    // replace it with their own error when they fail (see StmtExecutor.execute).
    private final List<QueryWarning> warnings = Lists.newArrayList();

    private boolean skipFinishSink = false;
    private FinishSinkHandler handler = null;

    // Track if current write is CTAS (Create Table As Select)
    private boolean isCTAS = false;

    // An optimize rewrite copies logical rows into a temporary partition and must not
    // include unrelated schema-change shadow columns in its sink tuple.
    private boolean optimizeRewrite = false;

    // Per-physical-partition read-version override: if set, OlapScanNode uses the mapped version
    // instead of physicalPartition.getVisibleVersion() for each entry in this map.
    // Null means no override (normal visible-version path).
    private Map<Long, Long> scanVersionOverride = null;

    public void setScanVersionOverride(Map<Long, Long> scanVersionOverride) {
        this.scanVersionOverride = scanVersionOverride;
    }

    public Map<Long, Long> getScanVersionOverride() {
        return scanVersionOverride;
    }

    // Start task run id of the incremental MV refresh whose staged TVR window this connection's insert commits;
    // see IVMInsertLoadTxnCallback.
    private String tvrStagingOwner = null;

    public void setTvrStagingOwner(String tvrStagingOwner) {
        this.tvrStagingOwner = tvrStagingOwner;
    }

    public String getTvrStagingOwner() {
        return tvrStagingOwner;
    }

    public void setOptimizeRewrite(boolean optimizeRewrite) {
        this.optimizeRewrite = optimizeRewrite;
    }

    public boolean isOptimizeRewrite() {
        return optimizeRewrite;
    }

    // Set on the context that analyzes synchronous materialized view definitions. FE metadata functions and
    // presigned functions fail to resolve in it, so an analyzer that folds constant arguments never runs them.
    private boolean syncMvDefinitionContext = false;

    public void setSyncMvDefinitionContext(boolean syncMvDefinitionContext) {
        this.syncMvDefinitionContext = syncMvDefinitionContext;
    }

    public boolean isSyncMvDefinitionContext() {
        return syncMvDefinitionContext;
    }

    // Set while the definition of an existing synchronous materialized view is derived again: its dictionaries may
    // not be refreshed yet, for example when the image loads, so dictionary_get does not check their state, also in
    // the body of a SQL function.
    private boolean skipDictionaryStateCheck = false;

    public void setSkipDictionaryStateCheck(boolean skipDictionaryStateCheck) {
        this.skipDictionaryStateCheck = skipDictionaryStateCheck;
    }

    public boolean isSkipDictionaryStateCheck() {
        return skipDictionaryStateCheck;
    }

    public void setTxnId(long txnId) {
        this.txnId = txnId;
    }

    public long getTxnId() {
        return txnId;
    }

    public StmtExecutor getExecutor() {
        return executor;
    }

    public static ConnectContext get() {
        return threadLocalInfo.get();
    }

    public static void set(ConnectContext ctx) {
        threadLocalInfo.set(ctx);
    }

    public static SessionVariable getSessionVariableOrDefault() {
        ConnectContext ctx = get();
        return (ctx != null) ? ctx.sessionVariable : SessionVariable.DEFAULT_SESSION_VARIABLE;
    }

    public static void remove() {
        threadLocalInfo.remove();
    }

    public boolean isQueryStmt(StatementBase statement) {
        if (statement instanceof QueryStatement) {
            return true;
        }

        if (statement instanceof ExecuteStmt) {
            ExecuteStmt executeStmt = (ExecuteStmt) statement;
            PrepareStmtContext prepareStmtContext = getPreparedStmt(executeStmt.getStmtName());
            if (prepareStmtContext != null) {
                return prepareStmtContext.getStmt().getInnerStmt() instanceof QueryStatement;
            }
        }
        return false;
    }

    public boolean isSend() {
        return this.isSend;
    }

    public ConnectContext() {
        this(null);
    }

    public ConnectContext(StreamConnection connection) {
        // `globalStateMgr` is used in many cases, so we should explicitly make sure it is not null
        globalStateMgr = GlobalStateMgr.getCurrentState();
        closed = false;
        state = new QueryState();
        returnRows = 0;
        serverCapability = MysqlCapability.DEFAULT_CAPABILITY;
        isKilled = false;
        serializer = MysqlSerializer.newInstance();
        sessionVariable = globalStateMgr.getVariableMgr().newSessionVariable();
        userVariables = new ConcurrentHashMap<>();
        command = MysqlCommand.COM_SLEEP;
        queryDetail = null;

        if (shouldDumpQuery()) {
            this.dumpInfo = new QueryDumpInfo(this);
        }
        this.sessionId = UUIDUtil.genUUID();

        mysqlChannel = new MysqlChannel(connection);
        if (connection != null) {
            remoteIP = mysqlChannel.getRemoteIp();
        }
    }

    /**
     * Build a ConnectContext for normal query.
     */
    public static ConnectContext build() {
        return new ConnectContext();
    }

    /**
     * Build a ConnectContext for inner query which is used for StarRocks internal query.
     * <p>
     * Note: callers that subsequently invoke {@link #setCurrentWarehouse(String)} or
     * {@link #setCurrentWarehouseId(long)} must re-apply
     * {@code setEnableMaterializedViewRewrite(false)} (and any other per-context
     * session-variable override) AFTER the warehouse switch, because setCurrentWarehouse
     * replaces the sessionVariable with a fresh clone of the global default and silently
     * discards earlier overrides.
     */
    public static ConnectContext buildInner() {
        ConnectContext connectContext = new ConnectContext();
        // disable materialized view rewrite for inner query
        connectContext.getSessionVariable().setEnableMaterializedViewRewrite(false);
        return connectContext;
    }

    public SQLPlanStorage getSqlPlanStorage() {
        return sqlPlanStorage;
    }

    public void putPreparedStmt(String stmtName, PrepareStmtContext ctx) {
        this.preparedStmtCtxs.put(stmtName, ctx);
    }

    public PrepareStmtContext getPreparedStmt(String stmtName) {
        return this.preparedStmtCtxs.get(stmtName);
    }

    public void removePreparedStmt(String stmtName) {
        this.preparedStmtCtxs.remove(stmtName);
    }

    public long getStmtId() {
        return stmtId;
    }

    public void setStmtId(long stmtId) {
        this.stmtId = stmtId;
    }

    public long getForwardedStmtId() {
        return forwardedStmtId;
    }

    public void setForwardedStmtId(long forwardedStmtId) {
        this.forwardedStmtId = forwardedStmtId;
    }

    public String getRemoteIP() {
        return remoteIP;
    }

    public void setRemoteIP(String remoteIP) {
        this.remoteIP = remoteIP;
    }

    public void setQueryDetail(QueryDetail queryDetail) {
        this.queryDetail = queryDetail;
    }

    public QueryDetail getQueryDetail() {
        return queryDetail;
    }

    public void setAuditEventBuilder(AuditEventBuilder auditEventBuilder) {
        this.auditEventBuilder = auditEventBuilder;
    }

    public AuditEventBuilder getAuditEventBuilder() {
        return auditEventBuilder;
    }

    public void setThreadLocalInfo() {
        threadLocalInfo.set(this);
    }

    public Optional<Boolean> getUseConnectorMetadataCache() {
        return useConnectorMetadataCache;
    }

    public void setUseConnectorMetadataCache(Optional<Boolean> useConnectorMetadataCache) {
        this.useConnectorMetadataCache = useConnectorMetadataCache;
    }

    public static ConnectContext exchangeThreadLocalInfo(ConnectContext ctx) {
        ConnectContext prev = threadLocalInfo.get();
        threadLocalInfo.set(ctx);
        return prev;
    }

    public void setGlobalStateMgr(GlobalStateMgr globalStateMgr) {
        Preconditions.checkState(globalStateMgr != null);
        this.globalStateMgr = globalStateMgr;
    }

    public GlobalStateMgr getGlobalStateMgr() {
        return globalStateMgr;
    }

    public String getQualifiedUser() {
        return accessControlContext.getQualifiedUser();
    }

    public void setQualifiedUser(String qualifiedUser) {
        accessControlContext.setQualifiedUser(qualifiedUser);
    }

    public UserIdentity getCurrentUserIdentity() {
        return accessControlContext.getCurrentUserIdentity();
    }

    public void setCurrentUserIdentity(UserIdentity currentUserIdentity) {
        accessControlContext.setCurrentUserIdentity(currentUserIdentity);
    }

    public void setDistinguishedName(String distinguishedName) {
        accessControlContext.setDistinguishedName(distinguishedName);
    }

    public String getDistinguishedName() {
        return accessControlContext.getDistinguishedName();
    }

    public Set<Long> getCurrentRoleIds() {
        return accessControlContext.getCurrentRoleIds();
    }

    public void setCurrentRoleIds(Set<Long> roleIds) {
        accessControlContext.setCurrentRoleIds(roleIds);
    }

    public void setCurrentRoleIds(UserIdentity user) {
        Set<Long> roleIds = getRoleIdsByUser(user);
        accessControlContext.setCurrentRoleIds(roleIds);
    }

    public void setCurrentRoleIds(UserIdentity userIdentity, Set<String> groups) {
        Set<Long> roleIds = getRoleIdsByUser(userIdentity);
        for (String group : groups) {
            roleIds.addAll(globalStateMgr.getAuthorizationMgr().getRoleIdListByGroup(group));
        }
        setCurrentRoleIds(roleIds);
    }

    private Set<Long> getRoleIdsByUser(UserIdentity user) {
        if (user.isEphemeral()) {
            return new HashSet<>();
        } else {
            try {
                Set<Long> defaultRoleIds;
                if (GlobalVariable.isActivateAllRolesOnLogin()) {
                    defaultRoleIds = globalStateMgr.getAuthorizationMgr().getRoleIdsByUser(user);
                } else {
                    defaultRoleIds = globalStateMgr.getAuthorizationMgr().getDefaultRoleIdsByUser(user);
                }
                return defaultRoleIds;
            } catch (PrivilegeException e) {
                LOG.warn("Set current role fail : {}", e.getMessage());
                return new HashSet<>();
            }
        }
    }

    public Set<String> getGroups() {
        return accessControlContext.getGroups();
    }

    public void setGroups(Set<String> groups) {
        accessControlContext.setGroups(groups);
    }

    public String getAuthToken() {
        return accessControlContext.getAuthToken();
    }

    public void setAuthToken(String authToken) {
        accessControlContext.setAuthToken(authToken);
    }

    public AuthenticationProvider getAuthenticationProvider() {
        return accessControlContext.getAuthenticationProvider();
    }

    public void setAuthPlugin(String authPlugin) {
        accessControlContext.setAuthPlugin(authPlugin);
    }

    public String getAuthPlugin() {
        return accessControlContext.getAuthPlugin();
    }

    public void setAuthDataSalt(byte[] authDataSalt) {
        accessControlContext.setAuthDataSalt(authDataSalt);
    }

    public String getSecurityIntegration() {
        return accessControlContext.getSecurityIntegration();
    }

    public void setSecurityIntegration(String securityIntegration) {
        accessControlContext.setSecurityIntegration(securityIntegration);
    }

    /**
     * Replace the access-control context wholesale. The HTTP SQL API authenticates each request
     * onto a fresh one and installs it here only once the attempt has succeeded, so a refused
     * attempt leaves nothing of itself on a context that outlives the request.
     */
    public void setAccessControlContext(AccessControlContext accessControlContext) {
        this.accessControlContext = accessControlContext;
    }

    /**
     * Get the authentication context for this connection
     */
    public AccessControlContext getAccessControlContext() {
        return accessControlContext;
    }

    public boolean modifySystemVariable(SystemVariable setVar, boolean onlySetSessionVar) throws DdlException {
        if (!globalStateMgr.getVariableMgr().containsVariable(setVar.getVariable())) {
            return false;
        }
        globalStateMgr.getVariableMgr().setSystemVariable(sessionVariable, setVar, onlySetSessionVar);
        if (!SetType.GLOBAL.equals(setVar.getType())
                && globalStateMgr.getVariableMgr().shouldForwardToLeader(setVar.getVariable())) {
            modifiedSessionVariables.put(setVar.getVariable(), setVar);
        }
        return true;
    }

    /**
     * Whether {@link SessionVariable#QUERY_TIMEOUT} is explicitly overridden in the current session.
     * <p>
     * This is used to decide whether table-level timeout should take effect when the user didn't set
     * the session query_timeout
     */
    public boolean isSessionQueryTimeoutOverridden() {
        if (modifiedSessionVariables.containsKey(SessionVariable.QUERY_TIMEOUT)) {
            return true;
        }

        try {
            int defaultTimeout = globalStateMgr.getVariableMgr().getDefaultSessionVariable().getQueryTimeoutS();
            return sessionVariable.getQueryTimeoutS() != defaultTimeout;
        } catch (Exception e) {
            LOG.warn("Failed to judge session query timeout override.", e);
            return false;
        }
    }

    public void modifyUserVariable(UserVariable userVariable) {
        if (userVariables.size() > 1024 && !userVariables.containsKey(userVariable.getVariable())) {
            throw new SemanticException("User variable exceeds the maximum limit of 1024");
        }
        userVariables.put(userVariable.getVariable(), userVariable);
    }

    /**
     * 1. The {@link ConnectContext#userVariables} in the current session should not be modified
     * until you are sure that the set sql was executed successfully.
     * 2. Changes to user variables during set sql execution should
     * be effected in the {@link ConnectContext#userVariablesCopyInWrite}.
     */
    public void modifyUserVariableCopyInWrite(UserVariable userVariable) {
        if (userVariablesCopyInWrite != null) {
            if (userVariablesCopyInWrite.size() > 1024) {
                throw new SemanticException("User variable exceeds the maximum limit of 1024");
            }
            userVariablesCopyInWrite.put(userVariable.getVariable(), userVariable);
        }
    }

    /**
     * The SQL execution that sets the variable must reset userVariablesCopyInWrite when it finishes,
     * either normally or abnormally.
     * <p>
     * This method needs to be called at the time of setting the user variable.
     * call by {@link SetExecutor#execute()}, {@link StmtExecutor#processQueryScopeHint()}
     */
    public void resetUserVariableCopyInWrite() {
        userVariablesCopyInWrite = null;
    }

    /**
     * After the successful execution of the SQL that set the variable,
     * the result of the change to the copy of userVariables is set back to the current session.
     * <p>
     * call by {@link SetExecutor#execute()}, {@link StmtExecutor#processQueryScopeHint()}
     */
    public void modifyUserVariables(Map<String, UserVariable> userVarCopyInWrite) {
        if (userVarCopyInWrite.size() > 1024) {
            throw new SemanticException("User variable exceeds the maximum limit of 1024");
        }
        this.userVariables = userVarCopyInWrite;
    }

    /**
     * Instead of using {@link ConnectContext#userVariables} when set userVariables,
     * use a copy of it, the purpose of which is to ensure atomicity/isolation of modifications to userVariables
     * <p>
     * This method needs to be called at the time of setting the user variable.
     * call by {@link SetExecutor#execute()}, {@link StmtExecutor#processQueryScopeHint()}
     */
    public void modifyUserVariablesCopyInWrite(Map<String, UserVariable> userVariables) {
        this.userVariablesCopyInWrite = userVariables;
    }

    public SetStmt getModifiedSessionVariables() {
        List<SetListItem> sessionVariables = new ArrayList<>();
        if (MapUtils.isNotEmpty(modifiedSessionVariables)) {
            sessionVariables.addAll(modifiedSessionVariables.values());
        }
        if (MapUtils.isNotEmpty(userVariables)) {
            for (UserVariable userVariable : userVariables.values()) {
                if (!userVariable.isFromHint()) {
                    sessionVariables.add(userVariable);
                }
            }
        }

        if (sessionVariables.isEmpty()) {
            return null;
        } else {
            return new SetStmt(sessionVariables);
        }
    }

    public Map<String, SystemVariable> getModifiedSessionVariablesMap() {
        return modifiedSessionVariables;
    }

    public SessionVariable getSessionVariable() {
        return sessionVariable;
    }

    public Map<String, UserVariable> getUserVariables() {
        return userVariables;
    }

    public UserVariable getUserVariable(String variable) {
        return userVariables.get(variable);
    }

    public void resetSessionVariable() {
        this.sessionVariable = globalStateMgr.getVariableMgr().newSessionVariable();
        modifiedSessionVariables.clear();
    }

    public UserVariable getUserVariableCopyInWrite(String variable) {
        if (userVariablesCopyInWrite == null) {
            return null;
        }

        return userVariablesCopyInWrite.get(variable);
    }

    public Map<String, UserVariable> getUserVariablesCopyInWrite() {
        if (userVariablesCopyInWrite == null) {
            return null;
        }

        return userVariablesCopyInWrite;
    }

    public void setSessionVariable(SessionVariable sessionVariable) {
        this.sessionVariable = sessionVariable;
    }

    public MysqlCommand getCommand() {
        return command;
    }

    public String getCommandStr() {
        if (command == null) {
            return "MySQL.UNKNOWN";
        } else {
            return "MySQL." + command;
        }
    }

    public void setCommand(MysqlCommand command) {
        this.command = command;
    }

    public long getStartTime() {
        return startTime.toEpochMilli();
    }

    public Instant getStartTimeInstant() {
        return startTime;
    }

    public void setStartTime() {
        startTime = Instant.now();
        returnRows = 0;
        pendingTimeSecond = 0;
        preSplitProfile = null;
    }

    @VisibleForTesting
    public void setStartTime(Instant start) {
        startTime = start;
        returnRows = 0;
        pendingTimeSecond = 0;
        preSplitProfile = null;
    }

    public PreSplitProfile getPreSplitProfile() {
        return preSplitProfile;
    }

    public PreSplitProfile getOrCreatePreSplitProfile() {
        PreSplitProfile current = preSplitProfile;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (preSplitProfile == null) {
                preSplitProfile = new PreSplitProfile();
            }
            return preSplitProfile;
        }
    }

    public void setEndTime() {
        endTime = Instant.now();
    }

    public Instant getEndTime() {
        return endTime;
    }

    public void updateReturnRows(long returnRows) {
        this.returnRows += returnRows;
    }

    public long getReturnRows() {
        return returnRows;
    }

    public void resetReturnRows() {
        returnRows = 0;
    }

    public MysqlSerializer getSerializer() {
        return serializer;
    }

    public int getConnectionId() {
        return connectionId;
    }

    public void setConnectionId(int connectionId) {
        this.connectionId = connectionId;
    }

    public String getProxyHostName() {
        return proxyHostName;
    }

    public void setProxyHostName(String address) {
        this.proxyHostName = address;
    }

    public boolean hasPendingForwardRequest() {
        return pendingForwardRequests.intValue() > 0;
    }

    public void incPendingForwardRequest() {
        pendingForwardRequests.incrementAndGet();
    }

    public void decPendingForwardRequest() {
        pendingForwardRequests.decrementAndGet();
    }

    public void resetConnectionStartTime() {
        this.connectionStartTime = System.currentTimeMillis();
    }

    public long getConnectionStartTime() {
        return connectionStartTime;
    }

    public MysqlChannel getMysqlChannel() {
        return mysqlChannel;
    }

    public QueryState getState() {
        return state;
    }

    public void setState(QueryState state) {
        this.state = state;
    }

    public boolean isArrowFlightSql() {
        return this instanceof ArrowFlightSqlConnectContext;
    }

    public String getNormalizedErrorCode() {
        // TODO: how to unify TStatusCode, ErrorCode, ErrType, ConnectContext.errorCode
        if (StringUtils.isNotEmpty(errorCode)) {
            // error happens in BE execution.
            return errorCode;
        }

        if (state.getErrType() != QueryState.ErrType.UNKNOWN) {
            // error happens in FE execution.
            return state.getErrType().name();
        }

        return "";
    }

    public void resetErrorCode() {
        this.errorCode = "";
    }

    public void setErrorCodeOnce(String errorCode) {
        if (Strings.isNullOrEmpty(this.errorCode)) {
            this.errorCode = errorCode;
        }
    }

    public MysqlCapability getCapability() {
        return capability;
    }

    public void setCapability(MysqlCapability capability) {
        this.capability = capability;
    }

    public MysqlCapability getServerCapability() {
        return serverCapability;
    }

    public String getDatabase() {
        if (GlobalVariable.enableTableNameCaseInsensitive && currentDb != null) {
            return currentDb.toLowerCase();
        } else {
            return currentDb;
        }
    }

    public void setDatabase(String db) {
        currentDb = db;
    }

    public void setExecutor(StmtExecutor executor) {
        this.executor = executor;
    }

    public StatementCancellation beginStatement(UUID id) {
        String customId = getCustomQueryId();
        StatementCancellation next = new StatementCancellation(id, customId);
        StatementCancellation previous;
        synchronized (statementStateLock) {
            statementManaged = true;
            previous = activeStatement;
            activeStatement = next;
            queryId = id;
            executor = null;
        }
        if (previous != null) {
            previous.detach();
        }
        return next;
    }

    public void installExecutor(StmtExecutor target) {
        StatementCancellation current = activeStatement;
        this.executor = target;
        if (current != null && target != null) {
            current.attach(target::cancel);
        }
    }

    void bindActiveStatementCustomQueryId(String customQueryId) {
        StatementCancellation current = activeStatement;
        if (current != null) {
            current.setCustomQueryId(customQueryId);
        }
    }

    void beginSubQuery(UUID subQueryId) {
        StatementCancellation current = activeStatement;
        if (current != null) {
            current.setSubQueryId(subQueryId);
        }
        this.queryId = subQueryId;
    }

    void endSubQuery(UUID originalQueryId) {
        StatementCancellation current = activeStatement;
        if (current != null) {
            current.clearSubQueryId();
        }
        this.queryId = originalQueryId;
    }

    public void detachActiveStatement() {
        StatementCancellation current;
        synchronized (statementStateLock) {
            current = activeStatement;
            activeStatement = null;
        }
        if (current != null) {
            current.detach();
        }
    }

    public void finishStatement() {
        StatementCancellation current;
        synchronized (statementStateLock) {
            current = activeStatement;
            activeStatement = null;
            queryId = null;
        }
        if (current != null) {
            current.detach();
        }
    }

    public StatementCancellation getActiveStatement() {
        return activeStatement;
    }

    boolean isStatementManaged() {
        return statementManaged;
    }

    public boolean matchesQueryId(String id) {
        if (id == null) {
            return false;
        }
        StatementCancellation current = activeStatement;
        if (current != null) {
            return current.matchesQueryId(id);
        }
        if (statementManaged) {
            return false;
        }
        UUID currentQueryId = queryId;
        return currentQueryId != null && id.equals(currentQueryId.toString());
    }

    public boolean matchesCustomQueryId(String customId) {
        if (customId == null || customId.isEmpty()) {
            return false;
        }
        StatementCancellation current = activeStatement;
        if (current != null) {
            return current.matchesCustomQueryId(customId);
        }
        if (statementManaged) {
            return false;
        }
        return customId.equals(getCustomQueryId());
    }

    void setErrorCodeIfActive(StatementCancellation target, ErrorCode errorCode) {
        synchronized (statementStateLock) {
            if (activeStatement == target) {
                state.setErrorCode(errorCode);
            }
        }
    }

    public void checkQueryCancelled() {
        StatementCancellation statement = activeStatement;
        if (statement != null) {
            StmtExecutor current = executor;
            if (current != null) {
                current.checkQueryCancelled();
            } else {
                statement.check();
            }
            return;
        }
        if (statementManaged) {
            return;
        }
        StmtExecutor current = executor;
        if (current != null) {
            current.checkQueryCancelled();
        }
    }

    public synchronized void cleanup() {
        if (closed) {
            return;
        }
        closed = true;
        // Clean up explicit transaction state to prevent memory leak in explicitTxnStateMap
        if (txnId != 0) {
            try {
                globalStateMgr.getGlobalTransactionMgr()
                        .clearExplicitTxnState(txnId);
            } catch (Exception e) {
                // Ignore exceptions during cleanup to avoid masking the original close reason
            }
            txnId = 0;
        }
        mysqlChannel.close();
        threadLocalInfo.remove();
        returnRows = 0;
        computeResource = null;
    }

    public boolean isKilled() {
        return (parent != null && parent.isKilled()) || isKilled;
    }

    /**
     * Whether this statement has been cancelled by any route, as opposed to {@link #isKilled()}, which
     * only covers connection-scoped kills. {@code KILL QUERY}, a cancelled TaskRun and a closed client
     * all call {@code kill(false, ...)}, which reaches only {@link StmtExecutor#cancel(String)} and
     * leaves {@code isKilled} false. Use this wherever work outside query execution needs to notice
     * cancellation -- by then the coordinator {@code cancel()} targets has usually already finished.
     */
    public boolean isStatementCancelled() {
        if (isKilled()) {
            return true;
        }
        StatementCancellation statement = activeStatement;
        if (statement != null) {
            return statement.isCancelled() || (parent != null && parent.isStatementCancelled());
        }
        if (statementManaged) {
            return parent != null && parent.isStatementCancelled();
        }
        StmtExecutor executorRef = executor;
        if (executorRef != null && executorRef.isCancelled()) {
            return true;
        }
        return parent != null && parent.isStatementCancelled();
    }

    // Set kill flag to true;
    public void setKilled() {
        isKilled = true;
    }

    public TUniqueId getExecutionId() {
        return executionId;
    }

    public void setExecutionId(TUniqueId executionId) {
        this.executionId = executionId;
    }

    public UUID getQueryId() {
        return queryId;
    }

    public synchronized void setQueryId(UUID queryId) {
        if (!Objects.equals(this.queryId, queryId)) {
            clearLanceQueryMetadata();
        }
        this.queryId = queryId;
    }

    public UUID getLastQueryId() {
        return lastQueryId;
    }

    public void setLastQueryId(UUID queryId) {
        this.lastQueryId = queryId;
    }

    public String getCustomQueryId() {
        return sessionVariable != null ? sessionVariable.getCustomQueryId() : "";
    }

    public String getCustomSessionName() {
        return sessionVariable != null ? sessionVariable.getCustomSessionName() : "";
    }

    public boolean isProfileEnabled() {
        if (sessionVariable == null) {
            return false;
        }
        if (sessionVariable.isEnableProfile()) {
            return true;
        }
        if (!sessionVariable.isEnableBigQueryProfile()) {
            return false;
        }
        return System.currentTimeMillis() - getStartTime() > sessionVariable.getBigQueryProfileMilliSecondThreshold();
    }

    public boolean needMergeProfile() {
        return sessionVariable.getPipelineProfileLevel() < TPipelineProfileLevel.DETAIL.getValue();
    }

    public boolean getIsLastStmt() {
        return this.isLastStmt;
    }

    public void setIsLastStmt(boolean isLastStmt) {
        this.isLastStmt = isLastStmt;
    }

    public void setIsHTTPQueryDump(boolean isHTTPQueryDump) {
        this.isHTTPQueryDump = isHTTPQueryDump;
    }

    public boolean isHTTPQueryDump() {
        return isHTTPQueryDump;
    }

    public boolean shouldDumpQuery() {
        return this.isHTTPQueryDump || sessionVariable.getEnableQueryDump();
    }

    public DumpInfo getDumpInfo() {
        return this.dumpInfo;
    }

    public void setDumpInfo(DumpInfo dumpInfo) {
        this.dumpInfo = dumpInfo;
    }

    public Set<Long> getCurrentSqlDbIds() {
        return currentSqlDbIds;
    }

    public void setCurrentSqlDbIds(Set<Long> currentSqlDbIds) {
        this.currentSqlDbIds = currentSqlDbIds;
    }

    public StatementBase.ExplainLevel getExplainLevel() {
        return explainLevel;
    }

    public void setExplainLevel(StatementBase.ExplainLevel explainLevel) {
        this.explainLevel = explainLevel;
    }

    public boolean isExplainForProfile() {
        return explainForProfile;
    }

    public void setExplainForProfile(boolean explainForProfile) {
        this.explainForProfile = explainForProfile;
    }

    public TWorkGroup getResourceGroup() {
        return resourceGroup;
    }

    public void setResourceGroup(TWorkGroup resourceGroup) {
        this.resourceGroup = resourceGroup;
    }

    public String getCurrentCatalog() {
        return this.sessionVariable.getCatalog();
    }

    public void setCurrentCatalog(String currentCatalog) {
        SystemVariable variable = new SystemVariable(SessionVariable.CATALOG, new StringLiteral(currentCatalog));
        try {
            globalStateMgr.getVariableMgr().setSystemVariable(sessionVariable, variable, true);
            modifiedSessionVariables.put(variable.getVariable(), variable);
        } catch (DdlException e) {
            LOG.warn("failed to set catalog {}", currentCatalog, e);
        }
    }

    public Long getCurrentWarehouseIdAllowNull() {
        String warehouseName = this.sessionVariable.getWarehouseName();
        if (warehouseName.equalsIgnoreCase(WarehouseManager.DEFAULT_WAREHOUSE_NAME)) {
            return WarehouseManager.DEFAULT_WAREHOUSE_ID;
        }

        Warehouse warehouse = globalStateMgr.getWarehouseMgr().getWarehouseAllowNull(warehouseName);
        if (warehouse == null) {
            return null;
        }
        return warehouse.getId();
    }

    public long getCurrentWarehouseId() {
        Long warehouseId = getCurrentWarehouseIdAllowNull();
        if (warehouseId == null) {
            throw new SemanticException("Warehouse " + this.sessionVariable.getWarehouseName() + " not exist");
        }
        return warehouseId;
    }

    public String getCurrentWarehouseName() {
        return this.sessionVariable.getWarehouseName();
    }

    public void setCurrentWarehouse(String currentWarehouse) {
        final SessionVariable old = this.sessionVariable;
        try {
            final VariableMgr variableMgr = GlobalStateMgr.getCurrentState().getVariableMgr();
            this.sessionVariable = variableMgr.newSessionVariable();
            applyWarehouseSessionVariable(currentWarehouse, this.sessionVariable);
        } catch (Exception e) {
            this.sessionVariable = old;
            throw e;
        }
    }

    public void applyWarehouseSessionVariable(String warehouse, SessionVariable sv) {
        final VariableMgr variableMgr = GlobalStateMgr.getCurrentState().getVariableMgr();
        sv.setWarehouseName(warehouse);
        variableMgr.applyWarehouseVariable(sv);
        // apply user property variable
        try {
            String user = getQualifiedUser();
            final AuthenticationMgr authMgr = GlobalStateMgr.getCurrentState().getAuthenticationMgr();
            if (user != null) {
                final UserProperty userProperty = authMgr.getUserProperty(getQualifiedUser());
                if (!userProperty.getSessionVariables().isEmpty()) {
                    variableMgr.applySessionVariable(userProperty.getSessionVariables(), sv);
                }
            }
        } catch (Exception e) {
            LOG.warn("failed to apply user property session variable", e);
        }

        // apply modified session variable
        try {
            variableMgr.applyModifiedVariable(modifiedSessionVariables, sv);
        } catch (Exception e) {
            LOG.warn("failed to apply user session variable", e);
        }
        this.resetComputeResource();
    }

    public void setCurrentWarehouseId(long warehouseId) {
        Warehouse warehouse = globalStateMgr.getWarehouseMgr().getWarehouse(warehouseId);
        this.setCurrentWarehouse(warehouse.getName());
    }

    public void setCurrentComputeResource(ComputeResource computeResource) {
        this.computeResource = computeResource;
    }

    /**
     * Reset the current compute resource, so that we can acquire a new one next time.
     */
    public void resetComputeResource() {
        this.computeResource = null;
    }

    /**
     * Acquire a compute resource from warehouse manager.
     */
    private synchronized void acquireComputeResource() {
        // once warehouse is set, needs to choose the available cngroup
        // try to acquire cn group id once the warehouse is set
        final long warehouseId = this.getCurrentWarehouseId();
        final WarehouseManager warehouseManager = globalStateMgr.getWarehouseMgr();
        this.computeResource = LazyComputeResource.of(warehouseId, () ->
                warehouseManager.acquireComputeResource(warehouseId, this.computeResource));
    }

    /**
     * Get the current compute resource, acquire it if not set.
     * NOTE: This method will acquire compute resource if it is not set.
     *
     * @return: the current compute resource, or the default resource if not in shared data mode.
     */
    public ComputeResource getCurrentComputeResource() {
        if (!RunMode.isSharedDataMode()) {
            return WarehouseManager.DEFAULT_RESOURCE;
        }
        if (this.computeResource == null) {
            acquireComputeResource();
        } else {
            final WarehouseManager warehouseManager = globalStateMgr.getWarehouseMgr();
            // throw exception if the current warehouse is not exist.
            if (!warehouseManager.warehouseExists(this.getCurrentWarehouseName())) {
                String errMsg = String.format("Current connection's warehouse(%s) does not exist, please " +
                        "set to another warehouse.", this.getCurrentWarehouseName());
                this.resetComputeResource();
                throw new RuntimeException(errMsg);
            }
            // Re-acquire if the cached compute resource belongs to a different warehouse than the
            // current session warehouse. This can happen when a query-scope warehouse hint modifies
            // the session variable but the compute resource is not properly restored afterwards.
            if (computeResource.getWarehouseId() != this.getCurrentWarehouseId()) {
                this.resetComputeResource();
                acquireComputeResource();
            } else if (!warehouseManager.isResourceAvailable(computeResource)) {
                if (state != null && !state.isRunning()) {
                    // if the query is not running, we can acquire a new compute resource.
                    acquireComputeResource();
                } else {
                    // throw exception if the current compute resource is not available.
                    // and reset compute resource, so that we can acquire a new one next time.
                    String errMsg =
                            String.format("Current connection's compute resource(%s) is not available:%s, please " +
                                    "try again.", this.getCurrentWarehouseName(), computeResource);
                    this.resetComputeResource();
                    throw new RuntimeException(errMsg);
                }
            }
        }
        return this.computeResource;
    }

    /**
     * Get the name of the current compute resource.
     * During the execution of a statement, the compute resource should be fixed.
     * NOTE: this method will not acquire compute resource if it is not set.
     *
     * @return: the name of the current compute resource, or empty string if not set.
     */
    public String getCurrentComputeResourceName() {
        if (!RunMode.isSharedDataMode() || this.computeResource == null) {
            return "";
        }
        try {
            final WarehouseManager warehouseManager = globalStateMgr.getWarehouseMgr();
            return warehouseManager.getComputeResourceName(this.computeResource);
        } catch (Exception e) {
            LOG.warn("get compute resource name failed, resource: {}", this.computeResource, e);
            return "";
        }
    }

    /**
     * Get the current compute resource without acquiring it.
     *
     * @return: the current compute resource(null if not set), or the default resource if not in shared data mode.
     */
    public ComputeResource getCurrentComputeResourceNoAcquire() {
        if (!RunMode.isSharedDataMode()) {
            return WarehouseManager.DEFAULT_RESOURCE;
        }
        return this.computeResource;
    }

    /**
     * This method will acquire a new compute resource if the current one is not available.
     * To ensure the compute resource is unique during the execution of a statement, check this method
     * before executing a statement.
     */
    public void ensureCurrentComputeResourceAvailable() {
        if (!RunMode.isSharedDataMode() || this.computeResource == null) {
            return;
        }
        // acquire compute resource again for better schedule balance
        acquireComputeResource();
    }

    public void setParentConnectContext(ConnectContext parent) {
        this.parent = parent;
    }

    public boolean isStatisticsConnection() {
        return isStatisticsConnection;
    }

    public void setStatisticsConnection(boolean statisticsConnection) {
        isStatisticsConnection = statisticsConnection;
    }

    public boolean isStatisticsJob() {
        return isStatisticsJob || isStatisticsContext;
    }

    public void setStatisticsJob(boolean statisticsJob) {
        isStatisticsJob = statisticsJob;
    }

    // Unlike isStatisticsJob(), never true for a user query, not even one that reads the statistics tables.
    public boolean isStatisticsContext() {
        return isStatisticsContext;
    }

    public void setStatisticsContext(boolean isStatisticsContext) {
        this.isStatisticsContext = isStatisticsContext;
    }

    public boolean isMetadataContext() {
        return isMetadataContext;
    }

    public void setMetadataContext(boolean metadataContext) {
        isMetadataContext = metadataContext;
    }

    private record MetadataRequestBinding(String token, Object request) {
    }

    // The internal SQL carries only the token. A request belongs to this child, never its parent.
    public AutoCloseable bindMetadataRequest(String token, Object request) {
        Preconditions.checkState(isMetadataContext() && metadataRequest == null,
                "Metadata request requires an unbound metadata context");
        Preconditions.checkArgument(!Strings.isNullOrEmpty(token) && request != null);
        var binding = new MetadataRequestBinding(token, request);
        metadataRequest = binding;
        return () -> {
            if (metadataRequest == binding) {
                metadataRequest = null;
            }
        };
    }

    public <T> T requireMetadataRequest(String token, Class<T> type) {
        var binding = metadataRequest;
        if (!isMetadataContext() || binding == null || !binding.token().equals(token)
                || !type.isInstance(binding.request())) {
            throw new IllegalArgumentException("Missing or mismatched internal metadata request");
        }
        return type.cast(binding.request());
    }

    public boolean isNeedQueued() {
        return needQueued;
    }

    public void setNeedQueued(boolean needQueued) {
        this.needQueued = needQueued;
    }

    public boolean isBypassAuthorizerCheck() {
        return accessControlContext.isBypassAuthorizerCheck();
    }

    public void setBypassAuthorizerCheck(boolean value) {
        accessControlContext.setBypassAuthorizerCheck(value);
    }

    public ConnectContext getParent() {
        return parent;
    }

    public void setRelationAliasCaseInSensitive(boolean relationAliasCaseInsensitive) {
        this.relationAliasCaseInsensitive = relationAliasCaseInsensitive;
    }

    public boolean isRelationAliasCaseInsensitive() {
        return relationAliasCaseInsensitive;
    }

    public Boolean getRelationAliasCaseInsensitiveOutsideConnectorView() {
        return relationAliasCaseInsensitiveOutsideConnectorView;
    }

    public void setRelationAliasCaseInsensitiveOutsideConnectorView(Boolean value) {
        this.relationAliasCaseInsensitiveOutsideConnectorView = value;
    }

    public Set<String> getViewExpansionPath() {
        return viewExpansionPath;
    }

    public Set<CTERelation> getRecursiveCteAnalysisPath() {
        return recursiveCteAnalysisPath;
    }

    public void setForwardTimes(int forwardTimes) {
        this.forwardTimes = forwardTimes;
    }

    public int getForwardTimes() {
        return this.forwardTimes;
    }

    public void setSessionId(UUID sessionId) {
        this.sessionId = sessionId;
    }

    public UUID getSessionId() {
        return this.sessionId;
    }

    public QueryMaterializationContext getQueryMVContext() {
        return queryMVContext;
    }

    public void setQueryMVContext(QueryMaterializationContext queryMVContext) {
        this.queryMVContext = queryMVContext;
    }

    public PreResolvedState getPreResolvedState() {
        return preResolvedState;
    }

    public StatisticsLoadBudget getStatisticsLoadBudget() {
        return statisticsLoadBudget;
    }

    public void setStatisticsLoadBudget(StatisticsLoadBudget statisticsLoadBudget) {
        this.statisticsLoadBudget = statisticsLoadBudget;
    }

    public QuerySource getQuerySource() {
        return querySource;
    }

    public void setQuerySource(QuerySource querySource) {
        this.querySource = querySource;
    }

    public boolean isOnlyReadIcebergCache() {
        return onlyReadIcebergCache;
    }

    public void setOnlyReadIcebergCache(boolean onlyReadIcebergCache) {
        this.onlyReadIcebergCache = onlyReadIcebergCache;
    }

    /**
     * Scope helper to enable only-read-iceberg-cache semantics with automatic restore.
     * Use in try-with-resources to mimic defer behavior.
     */
    public static ContextScope enterOnlyReadIcebergCacheScope(ConnectContext ctx) {
        ConnectContext target = ctx != null ? ctx : new ConnectContext();
        boolean originOnlyRead = target.isOnlyReadIcebergCache();
        QuerySource originSource = target.getQuerySource();
        target.setOnlyReadIcebergCache(true);
        return new ContextScope(target, originOnlyRead, originSource);
    }

    public static class ContextScope implements AutoCloseable {
        private final ConnectContext ctx;
        private final boolean originOnlyRead;
        private final QuerySource originSource;

        ContextScope(ConnectContext ctx, boolean originOnlyRead, QuerySource originSource) {
            this.ctx = ctx;
            this.originOnlyRead = originOnlyRead;
            this.originSource = originSource;
        }

        public ConnectContext getContext() {
            return ctx;
        }

        @Override
        public void close() {
            ctx.setOnlyReadIcebergCache(originOnlyRead);
        }
    }

    public void startAcceptQuery(ConnectProcessor connectProcessor) {
        mysqlChannel.startAcceptQuery(this, connectProcessor);
    }

    public void suspendAcceptQuery() {
        mysqlChannel.suspendAcceptQuery();
    }

    public void resumeAcceptQuery() {
        mysqlChannel.resumeAcceptQuery();
    }

    public void stopAcceptQuery() throws IOException {
        mysqlChannel.stopAcceptQuery();
    }

    protected boolean cancelActiveStatement(PPlanFragmentCancelReason cancelReason, String cancelledMessage) {
        StatementCancellation statement = activeStatement;
        if (statement != null) {
            statement.cancel(cancelReason, cancelledMessage);
            return true;
        }
        return false;
    }

    // kill operation with no protect.
    public void kill(boolean killConnection, String cancelledMessage) {
        kill(killConnection, PPlanFragmentCancelReason.USER_CANCEL, cancelledMessage);
    }

    public void kill(boolean killConnection, PPlanFragmentCancelReason cancelReason, String cancelledMessage) {
        LOG.warn("kill query, {}, kill connection: {}",
                getMysqlChannel().getRemoteHostPortString(), killConnection);
        // Now, cancel running process.
        StmtExecutor executorRef = executor;
        if (killConnection) {
            isKilled = true;
        }
        if (!cancelActiveStatement(cancelReason, cancelledMessage) && !statementManaged && executorRef != null) {
            executorRef.cancel(cancelReason, cancelledMessage);
        }
        if (killConnection) {
            int times = 0;
            while (!closed) {
                try {
                    Thread.sleep(10);
                    times++;
                    if (times > 100) {
                        LOG.warn("kill queryId={} connectId={} wait for close fail, break.", queryId, connectionId);
                        break;
                    }
                } catch (InterruptedException e) {
                    LOG.warn("sleep exception, ignore.", e);
                    break;
                }
            }
            // Close channel to break connection with client
            getMysqlChannel().close();
        }
    }

    /**
     * NOTE: The ExecTimeout should not contain the pending time which may be caused by QueryQueue's scheduler.
     * </p>
     *
     * @return Get the timeout for this session, unit: second
     */
    public int getExecTimeout() {
        return pendingTimeSecond + getExecTimeoutWithoutPendingTime();
    }

    public int getExecTimeoutWithoutPendingTime() {
        return executor != null ? executor.getExecTimeout() : sessionVariable.getQueryTimeoutS();
    }

    /**
     * update the pending time for this session, unit: second
     *
     * @param pendingTimeSecond: the pending time for this session
     */
    public void setPendingTimeSecond(int pendingTimeSecond) {
        this.pendingTimeSecond = pendingTimeSecond;
    }

    public long getPendingTimeSecond() {
        return this.pendingTimeSecond;
    }

    private String getExecType() {
        return executor != null ? executor.getExecType() : "Query";
    }

    private boolean isExecLoadType() {
        return executor != null && executor.isExecLoadType();
    }

    /**
     * Returns the session variable name that governs the timeout for the current execution context,
     * used when building timeout-hint messages.
     */
    public String getTimeoutHintVariable() {
        if (isExecLoadType()) {
            return SessionVariable.INSERT_TIMEOUT;
        } else if (isMetadataContext()) {
            return SessionVariable.METADATA_COLLECT_QUERY_TIMEOUT;
        }
        return SessionVariable.QUERY_TIMEOUT;
    }

    /**
     * A connection whose handshake was answered before the user finished the IdP login - an
     * OAuth2 user on a client that cannot speak the OAuth2 plugin - is not logged in until the
     * browser callback deposits the token, and until then {@code ConnectProcessor} refuses every
     * command. Bound how long it may stay that way by the integration's {@code
     * connect_wait_timeout}, the same bound the plugin-aware client's handshake waits for;
     * otherwise any name could hold a connection open for the whole {@code wait_timeout} without
     * ever logging in.
     */
    private boolean isLoginPendingPastTimeout(long now) {
        AuthenticationProvider provider = accessControlContext.getAuthenticationProvider();
        if (!(provider instanceof OAuth2AuthenticationProvider oauth2) || accessControlContext.getAuthToken() != null) {
            return false;
        }
        return now - connectionStartTime > oauth2.getoAuth2Context().connectWaitTimeout() * 1000L;
    }

    /**
     * Check the connect context is timeout or not. If true, kill the connection, otherwise, return false.
     *
     * @param now : current time in milliseconds
     * @return true if timeout, false otherwise
     */
    public boolean checkTimeout(long now) {
        if (isLoginPendingPastTimeout(now)) {
            LOG.warn("kill connection whose OAuth2 login never completed, remote: {}, user: {}",
                    getRemoteIP(), getQualifiedUser());
            kill(true, "Connection closed: the OAuth2 login was not completed within connect_wait_timeout");
            return true;
        }

        long startTimeMillis = getStartTime();
        if (startTimeMillis <= 0) {
            return false;
        }

        long delta = now - startTimeMillis;
        boolean killFlag = false;
        boolean killConnection = false;
        String sql = "";
        if (executor != null) {
            sql = executor.getOriginStmtInString();
        }
        String errMsg = "";
        if (command == MysqlCommand.COM_SLEEP) {
            int waitTimeout = sessionVariable.getWaitTimeoutS();
            if (delta > waitTimeout * 1000L) {
                // Need kill this connection.
                LOG.warn("kill wait timeout connection, remote: {}, wait timeout: {}, query id: {}, sql: {}",
                        getMysqlChannel().getRemoteHostPortString(), waitTimeout, queryId, SqlUtils.sqlPrefix(sql));

                killFlag = true;
                killConnection = true;

                errMsg = String.format("Connection reached its wait timeout of %d seconds", waitTimeout);
            }
        } else {
            long timeoutSecond = getExecTimeout();
            if (delta > timeoutSecond * 1000L) {
                final long pendingTime = getPendingTimeSecond();
                final long execTimeout = getExecTimeoutWithoutPendingTime();
                LOG.warn("kill timeout {}, remote: {}, execute timeout: {}, exec timeout: {}, pending time:{}, " +
                                "query id: {}, sql: {}",
                        getExecType().toLowerCase(), getMysqlChannel().getRemoteHostPortString(), timeoutSecond,
                        execTimeout, pendingTime, queryId, SqlUtils.sqlPrefix(sql));

                // Only kill
                killFlag = true;

                String msg;

                if (!isSessionQueryTimeoutOverridden() && executor != null && executor.getTableQueryTimeoutInfo() != null) {
                    Pair<String, Integer> tableTimeoutInfo = executor.getTableQueryTimeoutInfo();
                    String tableName = tableTimeoutInfo.first;
                    int tableTimeout = tableTimeoutInfo.second;
                    msg = String.format("the table %s table_query_timeout is %ds, pending time:%s",
                            tableName, tableTimeout, pendingTime);
                } else {
                    msg = String.format("please increase the '%s' session variable, pending time:%s",
                            getTimeoutHintVariable(), pendingTime);
                }
                errMsg = ErrorCode.ERR_TIMEOUT.formatErrorMsg(getExecType(), execTimeout, msg);
            }
        }
        if (killFlag) {
            kill(killConnection, PPlanFragmentCancelReason.TIMEOUT, errMsg);
        }
        return killFlag;
    }

    // Helper to dump connection information.
    public ThreadInfo toThreadInfo() {
        if (threadInfo == null) {
            threadInfo = new ThreadInfo();
        }
        return threadInfo;
    }

    public int getAliveBackendNumber() {
        int v = sessionVariable.getCboDebugAliveBackendNumber();
        if (v > 0) {
            return v;
        }
        return globalStateMgr.getNodeMgr().getClusterInfo().getAliveBackendNumber();
    }

    public int getTotalBackendNumber() {
        return globalStateMgr.getNodeMgr().getClusterInfo().getTotalBackendNumber();
    }

    public int getAliveComputeNumber() {
        return globalStateMgr.getNodeMgr().getClusterInfo().getAliveComputeNodeNumber();
    }

    /**
     * Whether the planner counts the alive execution nodes of the query's warehouse
     * ({@link #getQueryExecNodeNumber()}) instead of the alive backends. It only applies in shared-data mode, where a
     * cluster usually has no backends at all, and session variable enable_cbo_warehouse_exec_nodes can turn it off.
     */
    public boolean isUseWarehouseExecNodes() {
        return RunMode.isSharedDataMode() && sessionVariable.isEnableCboWarehouseExecNodes();
    }

    /**
     * The number of alive execution nodes that can run the current query. In shared-data mode these are the alive
     * backends and compute nodes of the session's warehouse, whatever compute node groups it has. In shared-nothing mode
     * these are the alive backends. A positive cbo_debug_alive_backend_number replaces the result.
     *
     * <p>It only reads node states kept in FE memory and never calls StarMgr, because the optimizer asks for it while
     * it costs every join.
     */
    public int getQueryExecNodeNumber() {
        int debugNodeNumber = sessionVariable.getCboDebugAliveBackendNumber();
        if (debugNodeNumber > 0) {
            return debugNodeNumber;
        }
        SystemInfoService clusterInfo = globalStateMgr.getNodeMgr().getClusterInfo();
        if (!RunMode.isSharedDataMode()) {
            return Math.max(1, clusterInfo.getAliveBackendNumber());
        }

        long nodeNumber = 0;
        Long warehouseId = getCurrentWarehouseIdAllowNull();
        if (warehouseId != null) {
            long warehouse = warehouseId;
            nodeNumber = clusterInfo.backendAndComputeNodeStream()
                    .filter(node -> node.isAlive() && node.getWarehouseId() == warehouse)
                    .count();
        }
        if (nodeNumber == 0) {
            // The warehouse has no alive node this FE knows of; fall back to every alive compute node.
            nodeNumber = clusterInfo.getAliveComputeNodeNumber() + clusterInfo.getAliveBackendNumber();
        }
        return (int) Math.max(1, nodeNumber);
    }

    /**
     * BackendNode + ComputeNode
     */
    public int getAliveExecutionNodesNumber() {
        return getAliveBackendNumber() +
                (RunMode.isSharedDataMode() ?
                        getGlobalStateMgr().getNodeMgr().getClusterInfo().getAliveComputeNodeNumber() : 0);
    }

    public void setPending(boolean pending) {
        isPending = pending;
    }

    public boolean isPending() {
        return isPending;
    }

    public void setPlanning(boolean planning) {
        isPlanning = planning;
    }

    public boolean isPlanning() {
        return isPlanning;
    }

    public void setIsForward(boolean forward) {
        isForward = forward;
    }

    public boolean isForward() {
        return isForward;
    }

    public boolean enableSSL() throws IOException {
        SSLChannel sslChannel = new SSLChannelImp(SSLContextLoader.newServerEngine(), mysqlChannel);
        if (!sslChannel.init()) {
            return false;
        } else {
            mysqlChannel.setSSLChannel(sslChannel);
            return true;
        }
    }

    public StmtExecutor executeSql(String sql) throws Exception {
        StatementBase sqlStmt = SqlParser.parse(sql, getSessionVariable()).get(0);
        sqlStmt.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = StmtExecutor.newInternalExecutor(this, sqlStmt);
        setExecutor(executor);
        setThreadLocalInfo();
        executor.execute();
        return executor;
    }

    /**
     * Bind the context to current scope, exchange the context if it's already existed
     * Sample usage:
     * try (var guard = context.bindScope()) {
     * ......
     * }
     */
    public ScopeGuard bindScope() {
        return ScopeGuard.bind(this);
    }

    // Change current catalog of this session, and reset current database.
    // We can support "use 'catalog <catalog_name>'" from mysql client or "use catalog <catalog_name>" from jdbc.
    public void changeCatalog(String newCatalogName) throws DdlException {
        CatalogMgr catalogMgr = globalStateMgr.getCatalogMgr();
        newCatalogName = normalizeName(newCatalogName);
        if (!catalogMgr.catalogExists(newCatalogName)) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_CATALOG_ERROR, newCatalogName);
        }
        if (!CatalogMgr.isInternalCatalog(newCatalogName)) {
            try {
                Authorizer.checkAnyActionOnCatalog(this, newCatalogName);
            } catch (AccessDeniedException e) {
                AccessDeniedException.reportAccessDenied(newCatalogName, this.getCurrentUserIdentity(),
                        this.getCurrentRoleIds(),
                        PrivilegeType.ANY.name(), ObjectType.CATALOG.name(), newCatalogName);
            }
        }
        this.setCurrentCatalog(newCatalogName);
        this.setDatabase("");
    }

    // Change current catalog and database of this session.
    // identifier could be "CATALOG.DB" or "DB".
    // For "CATALOG.DB", we change the current catalog database.
    // For "DB", we keep the current catalog and change the current database.
    public void changeCatalogDb(String identifier) throws DdlException {
        CatalogMgr catalogMgr = globalStateMgr.getCatalogMgr();
        MetadataMgr metadataMgr = globalStateMgr.getMetadataMgr();

        String dbName;

        String[] parts = identifier.split("\\.", 2); // at most 2 parts
        if (parts.length != 1 && parts.length != 2) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_CATALOG_AND_DB_ERROR, identifier);
        }

        if (parts.length == 1) { // use database
            dbName = identifier;
        } else { // use catalog.database
            String newCatalogName = normalizeName(parts[0]);
            if (!catalogMgr.catalogExists(newCatalogName)) {
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_CATALOG_ERROR, newCatalogName);
            }
            if (!CatalogMgr.isInternalCatalog(newCatalogName)) {
                try {
                    Authorizer.checkAnyActionOnCatalog(this, newCatalogName);
                } catch (AccessDeniedException e) {
                    AccessDeniedException.reportAccessDenied(newCatalogName,
                            this.getCurrentUserIdentity(), this.getCurrentRoleIds(),
                            PrivilegeType.ANY.name(), ObjectType.CATALOG.name(), newCatalogName);
                }
            }
            this.setCurrentCatalog(newCatalogName);
            dbName = parts[1];
        }

        dbName = normalizeName(dbName);

        if (!Strings.isNullOrEmpty(dbName) && metadataMgr.getDb(this, this.getCurrentCatalog(), dbName) == null) {
            // On a follower FE, the database may have been created on the leader but the
            // corresponding journal entry has not been replayed locally yet. Wait for the
            // local replayer to catch up to the latest committed journal before giving up.
            // This avoids spurious "Unknown database" errors when DDL statements are issued
            // immediately after CREATE DATABASE hits a different FE pod.
            if (!globalStateMgr.isLeader()) {
                try {
                    // Fetch the leader's current max journal ID via a lightweight forward RPC.
                    // Using the local journal.getMaxJournalId() is insufficient because BDBJE
                    // replication itself may not have delivered the latest entries to the local
                    // BDB database yet. The leader's value is authoritative and guaranteed to be
                    // >= any journal ID written before this USE/COM_INIT_DB arrived.
                    long leaderMaxJournalId = LeaderOpExecutor.fetchLeaderMaxJournalId(this);
                    if (leaderMaxJournalId > 0) {
                        int timeoutMs = (int) (getSessionVariable().getQueryTimeoutS() * 1000L);
                        globalStateMgr.getJournalObservable().waitOn(leaderMaxJournalId, timeoutMs);
                    }
                } catch (Exception e) {
                    LOG.warn("Failed to wait for journal replay in changeCatalogDb, db={}: {}",
                            dbName, e.getMessage());
                }
            }
            if (metadataMgr.getDb(this, this.getCurrentCatalog(), dbName) == null) {
                LOG.debug("Unknown catalog {} and db {}", this.getCurrentCatalog(), dbName);
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
            }
        }

        // Here we check the request permission that sent by the mysql client or jdbc.
        // So we didn't check UseDbStmt permission in PrivilegeCheckerV2.
        try {
            Authorizer.checkAnyActionOnOrInDb(this, this.getCurrentCatalog(), dbName);
        } catch (AccessDeniedException e) {
            AccessDeniedException.reportAccessDenied(this.getCurrentCatalog(),
                    this.getCurrentUserIdentity(), this.getCurrentRoleIds(),
                    PrivilegeType.ANY.name(), ObjectType.DATABASE.name(), dbName);
        }

        this.setDatabase(dbName);
    }

    public void cleanTemporaryTable() {
        if (sessionId == null) {
            return;
        }
        if (!globalStateMgr.getTemporaryTableMgr().sessionExists(sessionId)) {
            return;
        }
        LOG.debug("clean temporary table on session {}", sessionId);
        try {
            setQueryId(UUIDUtil.genUUID());
            CleanTemporaryTableStmt cleanTemporaryTableStmt = new CleanTemporaryTableStmt(sessionId);
            cleanTemporaryTableStmt.setOrigStmt(
                    new OriginStatement("clean temporary table on session '" + sessionId.toString() + "'"));
            executor = StmtExecutor.newInternalExecutor(this, cleanTemporaryTableStmt);
            executor.execute();
        } catch (Throwable e) {
            LOG.warn("Failed to clean temporary table on session {}, {}", sessionId, e);
        }
    }

    // We can not make sure the set variables are all valid. Even if some variables are invalid, we should let user continue
    // to execute SQL.
    public void updateByUserProperty(UserProperty userProperty) {
        try {
            final VariableMgr variableMgr = globalStateMgr.getVariableMgr();
            final Map<String, String> userPropertySvs = userProperty.getSessionVariables();
            if (userPropertySvs.containsKey(SessionVariable.WAREHOUSE_NAME)) {
                setCurrentWarehouse(userPropertySvs.get(SessionVariable.WAREHOUSE_NAME));
            } else {
                variableMgr.applySessionVariable(userPropertySvs, sessionVariable);
            }
            // set catalog and database
            String catalog = userProperty.getCatalog();
            String database = userProperty.getDatabase();
            if (catalog.equals(UserProperty.CATALOG_DEFAULT_VALUE)) {
                if (!database.equals(UserProperty.DATABASE_DEFAULT_VALUE)) {
                    changeCatalogDb(userProperty.getCatalogDbName());
                }
            } else {
                if (database.equals(UserProperty.DATABASE_DEFAULT_VALUE)) {
                    changeCatalog(catalog);
                } else {
                    changeCatalogDb(userProperty.getCatalogDbName());
                }
                SystemVariable variable = new SystemVariable(SessionVariable.CATALOG, new StringLiteral(catalog));
                globalStateMgr.getVariableMgr().setSystemVariable(sessionVariable, variable, true);
            }
        } catch (Exception e) {
            LOG.warn("set session env failed: ", e);
            // In handshake, we will send error message to client. But it seems that client will ignore it.
            getState().setOk(0L, 0,
                    String.format("set session variables from user property failed: %s", e.getMessage()));
        }
    }

    /**
     * Set thread-local context for the scope, and remove it after leaving the scope
     */
    public static class ScopeGuard implements AutoCloseable {

        private boolean set = false;
        private ConnectContext prev;

        private ScopeGuard() {
        }

        private static ScopeGuard bind(ConnectContext session) {
            ScopeGuard res = new ScopeGuard();
            res.prev = exchangeThreadLocalInfo(session);
            res.set = true;
            return res;
        }

        public ConnectContext prev() {
            return prev;
        }

        @Override
        public void close() {
            if (set) {
                ConnectContext.remove();
            }
            if (prev != null) {
                prev.setThreadLocalInfo();
            }
        }
    }

    public class ThreadInfo {
        public boolean isRunning() {
            return state.isRunning();
        }

        public List<String> toRow(long nowMs, boolean full) {
            List<String> row = Lists.newArrayList();
            row.add("" + connectionId);
            row.add(getQualifiedUser());
            // Ip + port
            if (ConnectContext.this instanceof HttpConnectContext) {
                String remoteAddress = ((HttpConnectContext) (ConnectContext.this)).getRemoteAddress();
                row.add(remoteAddress);
            } else {
                row.add(getMysqlChannel().getRemoteHostPortString());
            }
            row.add(currentDb);
            // Command
            row.add(command.toString());
            // connection start Time
            row.add(TimeUtils.longToTimeString(connectionStartTime));
            // Time
            row.add("" + (nowMs - getStartTime()) / 1000);
            // State
            row.add(state.toString());
            // Info
            String stmt = "";
            if (executor != null) {
                stmt = executor.getOriginStmtInString();
                // refers to https://mariadb.com/kb/en/show-processlist/
                // `show full processlist` will output full SQL
                // and `show processlist` will output at most 100 chars.
                if (!full && stmt.length() > 100) {
                    stmt = stmt.substring(0, 100);
                }
            }
            row.add(stmt);
            if (isForward) {
                // if query is forward to leader, we can't know its accurate status in query queue,
                // so isPending should not be displayed
                row.add("");
            } else {
                row.add(Boolean.toString(isPending));
            }
            // warehouse
            row.add(sessionVariable.getWarehouseName());
            // cngroup
            row.add(getCurrentComputeResourceName());
            // catalog
            row.add(sessionVariable.getCatalog());
            // query id
            row.add(queryId == null ? null : queryId.toString());
            return row;
        }
    }

    public boolean isIdleLastFor(long milliSeconds) {
        if (command != MysqlCommand.COM_SLEEP) {
            return false;
        }

        return endTime.isAfter(startTime)
                && endTime.plusMillis(milliSeconds).isBefore(Instant.now());
    }

    public long getCurrentThreadAllocatedMemory() {
        return currentThreadAllocatedMemory.get();
    }

    public void setCurrentThreadAllocatedMemory(long currentThreadAllocatedMemory) {
        this.currentThreadAllocatedMemory.set(currentThreadAllocatedMemory);
    }

    public long getCurrentThreadId() {
        if (currentThreadId == null) {
            return 0;
        }
        return currentThreadId.get();
    }

    public void setCurrentThreadId(long currentThreadId) {
        this.currentThreadId = new AtomicLong(currentThreadId);
    }

    public void setFinishSinkHandler(FinishSinkHandler handler) {
        this.skipFinishSink = true;
        this.handler = handler;
    }

    public boolean getSkipFinishSink() {
        return skipFinishSink;
    }

    public FinishSinkHandler getFinishSinkHandler() {
        return handler;
    }

    public void setCTAS(boolean isCTAS) {
        this.isCTAS = isCTAS;
    }

    public boolean isCTAS() {
        return isCTAS;
    }

    public interface Listener {
        /**
         * Trigger when query is finished
         */
        void onQueryFinished(ConnectContext state);
    }

    public void registerListener(Listener listener) {
        this.listeners.add(listener);
    }

    public List<Listener> getListeners() {
        return listeners;
    }

    // Every failure path replaces the buffer before recording its error (StmtExecutor.execute and
    // ConnectProcessor.recordPreExecutionFailureDiagnostics), so the error a client just received
    // in the ERR packet is never the entry dropped once the limit is reached.
    public void addWarning(QueryWarning warning) {
        if (warnings.size() >= MAX_WARNING_COUNT) {
            return;
        }
        this.warnings.add(warning);
    }

    public List<QueryWarning> getWarnings() {
        return ImmutableList.copyOf(warnings);
    }

    public void clearWarnings() {
        this.warnings.clear();
    }

    public void onQueryFinished() {
        for (Listener listener : listeners) {
            try {
                listener.onQueryFinished(this);
            } catch (Exception e) {
                // ignore
                LOG.warn("onQueryFinished error", e);
            }
        }

        try {
            auditEventBuilder.setCNGroup(getCurrentComputeResourceName());
        } catch (Exception e) {
            LOG.warn("set cn group name failed", e);
        }

        // after current query finished, remove all current listeners
        listeners.clear();
    }

    public boolean isMultiStmt() {
        return isMultiStmt;
    }

    public void setMultiStmt(boolean multiStmt) {
        isMultiStmt = multiStmt;
    }
}
