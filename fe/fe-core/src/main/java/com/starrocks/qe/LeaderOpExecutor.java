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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/qe/MasterOpExecutor.java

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

import com.google.common.base.Preconditions;
import com.starrocks.authentication.UserIdentityUtils;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.Pair;
import com.starrocks.common.util.AuditStatisticsUtil;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.ha.LeaderInfo;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.qe.QueryState.MysqlStateType;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.GracefulExitFlag;
import com.starrocks.server.RunMode;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlProxyQueryManager;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlResultDescriptor;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.SetListItem;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.ast.txn.CommitStmt;
import com.starrocks.sql.ast.txn.RollbackStmt;
import com.starrocks.staros.StarMgrServer;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TAuditStatistics;
import com.starrocks.thrift.TMasterOpRequest;
import com.starrocks.thrift.TMasterOpResult;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.thrift.TUserRoles;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

public class LeaderOpExecutor {
    private static final Logger LOG = LogManager.getLogger(LeaderOpExecutor.class);
    public static final int MAX_FORWARD_TIMES = 30;
    // Forwards waiting for the leader's reply, by connection; see onLeaderChange().
    private static final Map<TTransport, InFlightForward> IN_FLIGHT_FORWARDS = new ConcurrentHashMap<>();

    private final OriginStatement originStmt;
    private StatementBase parsedStmt;
    private final ConnectContext ctx;
    private final boolean isInternalStmt;
    private TMasterOpResult result;

    private int waitTimeoutMs;
    // the total time of thrift connectTime add readTime and writeTime
    private int thriftTimeoutMs;
    private final Pair<String, Integer> ipAndPort;
    // Whether ipAndPort is the leader this FE knew when the statement started, rather than an FE chosen by
    // the caller (the KILL fan-out). Only such forwards are failed when the leader changes.
    private boolean toLeader;

    private final CompletableFuture<ArrowFlightSqlResultDescriptor> deploymentFinished;

    public LeaderOpExecutor(OriginStatement originStmt, ConnectContext ctx, RedirectStatus status) {
        this(null, originStmt, ctx, status, false, null);
    }

    public LeaderOpExecutor(StatementBase parsedStmt, OriginStatement originStmt,
                            ConnectContext ctx, RedirectStatus status, boolean isInternalStmt,
                            CompletableFuture<ArrowFlightSqlResultDescriptor> deploymentFinished) {
        this(GlobalStateMgr.getCurrentState().getNodeMgr().getLeaderIpAndRpcPort(), parsedStmt, originStmt, ctx, status,
                isInternalStmt, deploymentFinished);
        this.toLeader = true;
    }

    public LeaderOpExecutor(Pair<String, Integer> ipAndPort, StatementBase parsedStmt, OriginStatement originStmt,
                            ConnectContext ctx, RedirectStatus status, boolean isInternalStmt) {
        this(ipAndPort, parsedStmt, originStmt, ctx, status, isInternalStmt, null);
    }

    public LeaderOpExecutor(Pair<String, Integer> ipAndPort, StatementBase parsedStmt, OriginStatement originStmt,
                            ConnectContext ctx, RedirectStatus status, boolean isInternalStmt,
                            CompletableFuture<ArrowFlightSqlResultDescriptor> deploymentFinished) {
        this.ipAndPort = ipAndPort;
        this.originStmt = originStmt;
        this.ctx = ctx;
        if (status.isNeedToWaitJournalSync()) {
            this.waitTimeoutMs = ctx.getExecTimeout() * 1000;
        } else {
            this.waitTimeoutMs = 0;
        }
        // set thriftTimeoutMs to exec timeout + thrift_rpc_timeout_ms
        // so that we can return an execution timeout instead of a network timeout
        this.thriftTimeoutMs = ctx.getExecTimeout() * 1000 + Config.thrift_rpc_timeout_ms;
        if (this.thriftTimeoutMs < 0) {
            this.thriftTimeoutMs = ctx.getExecTimeout() * 1000;
        }
        this.parsedStmt = parsedStmt;
        this.isInternalStmt = isInternalStmt;
        this.deploymentFinished = deploymentFinished;
    }

    public void execute() throws Exception {
        if (ctx.isArrowFlightSql() && deploymentFinished != null) {
            ArrowFlightSqlProxyQueryManager.getInstance().register(UUIDUtil.toTUniqueId(ctx.getQueryId()), deploymentFinished);
        }
        try {
            forward();
            if (!GracefulExitFlag.isGracefulExit() && !GlobalStateMgr.getCurrentState().isLeader()) {
                long deadline = System.currentTimeMillis() + waitTimeoutMs;
                LOG.info("forwarding to leader get result max journal id: {}", result.maxJournalId);
                ctx.getGlobalStateMgr().getJournalObservable().waitOn(result.maxJournalId, waitTimeoutMs);
                if (RunMode.isSharedDataMode() && result.isSetMaxStarMgrJournalId()) {
                    // NOTE: It is a known pitfall that when FE journal catch-up consumes the whole waitTimeoutMs,
                    // remaining becomes 0, and the subsequent StarMgr wait returns immediately because
                    // JournalObserver.waitForReplay() treats timeoutMs <= 0 as success even if replay is still behind.
                    int remaining = (int) Math.max(0, deadline - System.currentTimeMillis());
                    LOG.info("waiting for star mgr journal replay to {}", result.maxStarMgrJournalId);
                    StarMgrServer.getCurrentState().getStarMgrJournalObservable().waitOn(
                            result.maxStarMgrJournalId, remaining,
                            () -> StarMgrServer.getCurrentState().getReplayId());
                }
            }

            if (result.state != null) {
                MysqlStateType state = MysqlStateType.fromString(result.state);
                if (state != null) {
                    ctx.getState().setStateType(state);
                    if (result.isSetErrorMsg()) {
                        ctx.getState().setMsg(result.getErrorMsg());
                    }
                    if (state == MysqlStateType.EOF || state == MysqlStateType.OK) {
                        afterForward();
                    }
                }
            }

            if (result.isSetResource_group_name()) {
                ctx.getAuditEventBuilder().setResourceGroup(result.getResource_group_name());
            }
            if (result.isSetAudit_statistics()) {
                TAuditStatistics tAuditStatistics = result.getAudit_statistics();
                if (ctx.getExecutor() != null) {
                    ctx.getExecutor().setQueryStatistics(AuditStatisticsUtil.toProtobuf(tAuditStatistics));
                }
            }

            // Put the result of leader execution into the connectContext of the current follower
            // to mark the transaction being executed in the current connection
            if (parsedStmt instanceof BeginStmt) {
                // With enable_sql_transaction off, BEGIN starts no transaction in this session. A session that never
                // set the variable is not sending it, and the leader may have another global default.
                if (ctx.getSessionVariable().isEnableSqlTransaction() && result.isSetTxn_id()) {
                    ctx.setTxnId(result.getTxn_id());
                }
            } else if (parsedStmt instanceof CommitStmt || parsedStmt instanceof RollbackStmt) {
                // Whatever enable_sql_transaction is now: the leader still ends a transaction that the session opened
                // before it turned the variable off, and clears the id. Keeping the old id would leave the session in
                // a transaction that has already ended, rejecting every statement an explicit transaction does not allow.
                if (result.isSetTxn_id()) {
                    ctx.setTxnId(result.getTxn_id());
                }
            }
        } finally {
            if (ctx.isArrowFlightSql() && deploymentFinished != null) {
                ArrowFlightSqlProxyQueryManager.getInstance().deregister(UUIDUtil.toTUniqueId(ctx.getQueryId()));
            }
        }
    }

    private void afterForward() throws DdlException {
        if (parsedStmt != null && parsedStmt instanceof SetStmt) {
            try {
                /*
                 * This method is only called after a set statement is forward to the leader.
                 * In this case, the follower should change this session variable as well.
                 */
                SetStmt stmt = (SetStmt) parsedStmt;
                for (SetListItem var : stmt.getSetListItems()) {
                    if (var instanceof SystemVariable) {
                        GlobalStateMgr.getCurrentState().getVariableMgr().setSystemVariable(
                                ctx.getSessionVariable(), (SystemVariable) var, true);
                    }
                }
            } catch (DdlException e) {
                LOG.warn("set session variables after forward failed", e);
                // set remote result to null, so that mysql protocol will show the error message
                result = null;
                throw new DdlException("Global level variables are set successfully, " +
                        "but session level variables are set failed with error: " + e.getMessage() + ". " +
                        "Please check if the version of fe currently connected is the same as the version of master, " +
                        "or re-establish the connection and you will see the new variables");
            }
        }
    }

    // Send request to Leader
    private void forward() throws Exception {
        int forwardTimes = ctx.getForwardTimes() + 1;
        if (forwardTimes > 1) {
            LOG.info("forward multi times: {}", forwardTimes);
        }
        if (forwardTimes > MAX_FORWARD_TIMES) {
            LOG.warn("too many forward times, max allowed forward time is {}", MAX_FORWARD_TIMES);
            throw ErrorReportException.report(ErrorCode.ERR_FORWARD_TOO_MANY_TIMES, forwardTimes);
        }

        TNetworkAddress thriftAddress = new TNetworkAddress(ipAndPort.first, ipAndPort.second);
        TMasterOpRequest params = createTMasterOpRequest(ctx, forwardTimes);
        LOG.info("Forward statement {} to Leader {}", ctx.getStmtId(), thriftAddress);

        // Send once. After a broken connection the leader may already be running the statement, and
        // sending it again runs it a second time. Idle pooled connections the leader has closed are
        // replaced on borrow (ThriftConnectionPool.frontendPool), so a retry is not needed for those.
        result = ThriftRPCRequestExecutor.call(
                ThriftConnectionPool.frontendPool,
                thriftAddress,
                thriftTimeoutMs,
                1,
                client -> {
                    TTransport transport = client.getInputProtocol() != null
                            ? client.getInputProtocol().getTransport() : null;
                    if (!toLeader || transport == null) {
                        return client.forward(params);
                    }
                    InFlightForward inFlight = new InFlightForward(thriftAddress, transport);
                    IN_FLIGHT_FORWARDS.put(transport, inFlight);
                    try {
                        // A leader change replayed since this executor was created would not reach this forward.
                        Pair<String, Integer> leader = GlobalStateMgr.getCurrentState().getNodeMgr().getLeaderIpAndRpcPort();
                        if (leader != null && !inFlight.isTo(leader.first, leader.second)) {
                            throw new TException("the leader changed to " + leader.first + ":" + leader.second +
                                    " before the statement was sent to " + thriftAddress);
                        }
                        return client.forward(params);
                    } catch (TTransportException e) {
                        if (inFlight.newLeader != null) {
                            // Not a TTransportException: the RPC helper would reopen the connection to the old
                            // leader first, which waits out a connect timeout when that FE is unreachable.
                            throw new ForwardAbortedException("the leader changed to " + inFlight.newLeader +
                                    " while waiting for the reply from " + thriftAddress, e);
                        }
                        throw e;
                    } finally {
                        IN_FLIGHT_FORWARDS.remove(transport, inFlight);
                        inFlight.finish();
                    }
                });
    }

    /**
     * Fails the forwards still waiting for a reply from an FE that is no longer the leader, by closing their
     * connections. Without this a forward waits until its read timeout (the statement's execution timeout,
     * hours for an INSERT) or until TCP notices the connection is dead, which it does not if the old leader
     * went away without a reset (host or container gone, network partition) and this FE sends nothing.
     * The old leader may have applied the statement, so the forward ends as an unknown outcome.
     */
    public static void onLeaderChange(LeaderInfo leader) {
        for (InFlightForward inFlight : IN_FLIGHT_FORWARDS.values()) {
            if (!inFlight.isTo(leader.getIp(), leader.getRpcPort())) {
                try {
                    inFlight.abort(leader.getIp() + ":" + leader.getRpcPort());
                } catch (Exception e) {
                    LOG.warn("failed to fail a forward to {} after the leader changed", inFlight.leader, e);
                }
            }
        }
    }

    private static final class InFlightForward {
        private final TNetworkAddress leader;
        private final TTransport transport;
        private volatile String newLeader;
        private boolean finished;

        private InFlightForward(TNetworkAddress leader, TTransport transport) {
            this.leader = leader;
            this.transport = transport;
        }

        private boolean isTo(String host, int port) {
            return leader.getHostname().equals(host) && leader.getPort() == port;
        }

        // Closes the connection only while the forward still holds it: once finish() ran, the connection may be
        // back in the pool and in use by another forward.
        private synchronized void abort(String newLeader) {
            if (finished) {
                return;
            }
            this.newLeader = newLeader;
            LOG.warn("leader changed to {}, failing a forward still waiting for {}", newLeader, leader);
            transport.close();
        }

        private synchronized void finish() {
            finished = true;
        }
    }

    /**
     * A forward failed because the FE it was sent to stopped being the leader before it replied.
     */
    public static class ForwardAbortedException extends TException {
        public ForwardAbortedException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public TMasterOpResult getResult() {
        return result;
    }

    public ByteBuffer getOutputPacket() {
        if (result == null) {
            return null;
        }
        return result.packet;
    }

    public ShowResultSet getProxyResultSet() {
        if (result == null) {
            return null;
        }
        if (result.isSetResultSet()) {
            return new ShowResultSet(result.resultSet);
        } else {
            return null;
        }
    }

    /**
     * if a query statement is forwarded to the leader, or if a show statement is automatically rewrote,
     * the result of the query will be returned in thrift body and should write into mysql channel.
     **/
    public boolean sendResultToChannel(MysqlChannel channel) throws IOException {
        if (!result.isSetChannelBufferList() || result.channelBufferList.isEmpty()) {
            return false;
        }
        for (ByteBuffer byteBuffer : result.channelBufferList) {
            channel.sendOnePacket(byteBuffer);
        }
        return true;
    }

    public void setResult(TMasterOpResult result) {
        this.result = result;
    }

    /**
     * Makes a lightweight Thrift call to the leader FE to retrieve its current maximum
     * journal ID. This is used by followers to determine what journal position they need
     * to wait for before validating metadata that was recently written by the leader.
     * <p>
     * A minimal {@code SELECT 1} statement is forwarded; the leader always sets
     * {@code maxJournalId} in the response regardless of whether the query succeeds.
     *
     * @return the leader's current max journal ID, or -1 if the value is unavailable
     */
    public static long fetchLeaderMaxJournalId(ConnectContext ctx) {
        try {
            Pair<String, Integer> leaderAddr =
                    GlobalStateMgr.getCurrentState().getNodeMgr().getLeaderIpAndRpcPort();
            if (leaderAddr == null) {
                return -1;
            }
            TNetworkAddress thriftAddr = new TNetworkAddress(leaderAddr.first, leaderAddr.second);

            TMasterOpRequest params = new TMasterOpRequest();
            params.setCluster(SystemInfoService.DEFAULT_CLUSTER);
            params.setSql("SELECT 1");
            params.setStmtIdx(0);
            params.setUser(ctx.getQualifiedUser() != null ? ctx.getQualifiedUser() : "");
            params.setCatalog(ctx.getCurrentCatalog());
            params.setDb(ctx.getDatabase() != null ? ctx.getDatabase() : "");
            params.setStmt_id(ctx.getStmtId());
            params.setForward_times(1);
            params.setConnectionId(ctx.getConnectionId());

            int timeoutMs = ctx.getExecTimeout() * 1000 + Config.thrift_rpc_timeout_ms;
            TMasterOpResult leaderResult = ThriftRPCRequestExecutor.call(
                    ThriftConnectionPool.frontendPool,
                    thriftAddr,
                    timeoutMs,
                    client -> client.forward(params));
            return leaderResult != null && leaderResult.isSetMaxJournalId() ? leaderResult.maxJournalId : -1;
        } catch (Exception e) {
            LOG.warn("Failed to fetch leader max journal id: {}", e.getMessage());
            return -1;
        }
    }

    public TMasterOpRequest createTMasterOpRequest(ConnectContext ctx, int forwardTimes) {
        TMasterOpRequest params = new TMasterOpRequest();
        params.setCluster(SystemInfoService.DEFAULT_CLUSTER);
        params.setSql(originStmt.originStmt);
        params.setStmtIdx(originStmt.idx);
        params.setUser(ctx.getQualifiedUser());
        params.setCatalog(ctx.getCurrentCatalog());
        params.setDb(ctx.getDatabase());
        params.setSqlMode(ctx.getSessionVariable().getSqlMode());
        params.setUser_ip(ctx.getRemoteIP());
        params.setTime_zone(ctx.getSessionVariable().getTimeZone());
        params.setStmt_id(ctx.getStmtId());
        params.setEnableStrictMode(ctx.getSessionVariable().getEnableInsertStrict());
        params.setCurrent_user_ident(UserIdentityUtils.toThrift(ctx.getCurrentUserIdentity()));
        params.setForward_times(forwardTimes);
        params.setSession_id(ctx.getSessionId().toString());
        params.setConnectionId(ctx.getConnectionId());

        params.setUser_groups(new ArrayList<>(ctx.getGroups()));

        TUserRoles currentRoles = new TUserRoles();
        Preconditions.checkState(ctx.getCurrentRoleIds() != null);
        currentRoles.setRole_id_list(new ArrayList<>(ctx.getCurrentRoleIds()));
        params.setUser_roles(currentRoles);

        params.setIsLastStmt(ctx.getIsLastStmt());

        TQueryOptions queryOptions = new TQueryOptions();
        queryOptions.setMem_limit(ctx.getSessionVariable().getMaxExecMemByte());
        queryOptions.setQuery_timeout(ctx.getSessionVariable().getQueryTimeoutS());
        queryOptions.setLoad_mem_limit(ctx.getSessionVariable().getLoadMemLimit());
        params.setQuery_options(queryOptions);

        params.setQueryId(UUIDUtil.toTUniqueId(ctx.getQueryId()));
        // forward all session variables
        SetStmt setStmt = ctx.getModifiedSessionVariables();
        if (setStmt != null) {
            params.setModified_variables_sql(AstToSQLBuilder.toSQL(setStmt));
        }

        params.setTxn_id(ctx.getTxnId());

        params.setWarehouse_id(ctx.getCurrentWarehouseId());

        params.setIsInternalStmt(isInternalStmt);

        params.setIs_arrow_flight_sql(ctx.isArrowFlightSql());

        return params;
    }
}

