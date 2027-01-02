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

package com.starrocks.load.streamload;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.DuplicatedRequestException;
import com.starrocks.common.LabelAlreadyUsedException;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.Version;
import com.starrocks.common.util.CompressionUtils;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.LoadPriority;
import com.starrocks.common.util.LogBuilder;
import com.starrocks.common.util.LogKey;
import com.starrocks.common.util.ProfileKeyDictionary;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.common.util.concurrent.lock.LockTimeoutException;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.http.rest.ActionStatus;
import com.starrocks.http.rest.TransactionResult;
import com.starrocks.load.LoadConstants;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.loadv2.ManualLoadTxnCommitAttachment;
import com.starrocks.load.routineload.RLTaskTxnCommitAttachment;
import com.starrocks.memory.estimate.IgnoreMemoryTrack;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.proto.StreamLoadTaskPB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.FrontendOptions;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.StreamLoadStmt;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.TLoadInfo;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TStreamLoadChannel;
import com.starrocks.thrift.TStreamLoadInfo;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.ExplicitTxnState;
import com.starrocks.transaction.TabletCommitInfo;
import com.starrocks.transaction.TabletFailInfo;
import com.starrocks.transaction.TransactionException;
import com.starrocks.transaction.TransactionState;
import com.starrocks.transaction.TransactionState.TxnCoordinator;
import com.starrocks.transaction.TxnCommitAttachment;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.WarehouseIdleChecker;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import io.netty.handler.codec.http.HttpHeaders;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static com.starrocks.common.ErrorCode.ERR_NO_ROWS_IMPORTED;

public class StreamLoadTask extends AbstractStreamLoadTask {
    private static final Logger LOG = LogManager.getLogger(StreamLoadTask.class);

    public enum State {
        BEGIN,
        BEFORE_LOAD,
        LOADING,
        PREPARING,
        PREPARED,
        COMMITED,
        CANCELLED,
        FINISHED
    }

    public enum Type {
        STREAM_LOAD,
        ROUTINE_LOAD,
        PARALLEL_STREAM_LOAD,
        MULTI_STATEMENT_STREAM_LOAD
    }

    private static final double DEFAULT_MAX_FILTER_RATIO = 0.0;

    @SerializedName(value = "id")
    private long id;
    private TUniqueId loadId;
    @SerializedName("loadIdHi")
    private long loadIdHi;
    @SerializedName("loadIdLo")
    private long loadIdLo;
    @SerializedName(value = "label")
    private String label;
    @SerializedName(value = "dbId")
    private long dbId;
    @SerializedName(value = "dbName")
    private String dbName;
    @SerializedName(value = "tableId")
    private long tableId;
    @SerializedName(value = "tableName")
    private String tableName;
    @SerializedName(value = "user")
    private String user = "";
    @SerializedName(value = "clientIp")
    private String clientIp = "";
    @SerializedName(value = "errorMsg")
    private String errorMsg;
    @SerializedName(value = "trackingUrl")
    private String trackingUrl;
    @SerializedName(value = "timeoutMs")
    private long timeoutMs;
    @SerializedName(value = "createTimeMs")
    private long createTimeMs;
    @SerializedName(value = "state")
    private State state;
    @SerializedName(value = "beforeLoadTimeMs")
    private long beforeLoadTimeMs;
    @SerializedName(value = "startLoadingTimeMs")
    private long startLoadingTimeMs;
    @SerializedName(value = "startPreparingTimeMs")
    private long startPreparingTimeMs;
    @SerializedName(value = "finishPreparingTimeMs")
    private long finishPreparingTimeMs;
    @SerializedName(value = "commitTimeMs")
    private long commitTimeMs;
    @SerializedName(value = "endTimeMs")
    private long endTimeMs;
    @SerializedName(value = "txnId")
    private long txnId;
    @SerializedName(value = "channelNum")
    private int channelNum;
    @SerializedName(value = "preparedChannelNum")
    private int preparedChannelNum;
    @SerializedName(value = "numRowsNormal")
    private long numRowsNormal;
    @SerializedName(value = "numRowsAbnormal")
    private long numRowsAbnormal;
    @SerializedName(value = "numRowsUnselected")
    private long numRowsUnselected;
    @SerializedName(value = "numLoadBytesTotal")
    private long numLoadBytesTotal;
    @SerializedName(value = "warehouseId")
    private long warehouseId;
    @SerializedName(value = "computeResource")
    private ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;

    @SerializedName(value = "beginTxnTimeMs")
    private long beginTxnTimeMs;
    @SerializedName(value = "planTimeMs")
    private long planTimeMs;
    @SerializedName(value = "receiveDataTimeMs")
    private long receiveDataTimeMs;
    // Bytes the backends received from the client (the request body of a stream load, the bytes consumed from the
    // source of a routine load task), shown as SCAN_BYTES. A backend-driven load reports it with its commit, an
    // FE-coordinated one in the load counters of its fragments; -1 when unknown.
    @SerializedName(value = "receivedBytes")
    private long receivedBytes = -1;

    // used for sync stream load and routine load
    private boolean isSyncStreamLoad = false;

    private Type type = Type.PARALLEL_STREAM_LOAD;

    private List<State> channels;
    private StreamLoadKvParams streamLoadParams;
    private StreamLoadInfo streamLoadInfo;
    private Coordinator coord;
    private Map<Integer, TNetworkAddress> channelIdToBEHTTPAddress;
    private Map<Integer, TNetworkAddress> channelIdToBEHTTPPort;
    @IgnoreMemoryTrack
    private OlapTable table;
    private long taskDeadlineMs;
    private boolean isCommitting;
    private ConnectContext context;
    private ExplicitTxnState.ExplicitTxnStateItem txnStateItem = new ExplicitTxnState.ExplicitTxnStateItem();

    private ReentrantReadWriteLock lock;

    private void writeLock() {
        lock.writeLock().lock();
    }

    private void writeUnlock() {
        lock.writeLock().unlock();
    }

    private void readLock() {
        lock.readLock().lock();
    }

    private void readUnlock() {
        lock.readLock().unlock();
    }

    public StreamLoadTask() {
        computeResource = WarehouseManager.DEFAULT_RESOURCE;
    }

    public StreamLoadTask(long id, Database db, OlapTable table, String label, String user, String clientIp,
                          long timeoutMs, long createTimeMs, boolean isRoutineLoad, ComputeResource computeResource) {
        this(id, db, table, label, user, clientIp, timeoutMs, 1, 0, createTimeMs, computeResource);
        isSyncStreamLoad = true;
        if (isRoutineLoad) {
            type = Type.ROUTINE_LOAD;
        } else {
            type = Type.STREAM_LOAD;
        }
    }

    public StreamLoadTask(long id, Database db, OlapTable table, String label, String user, String clientIp,
                          long timeoutMs, int channelNum, int channelId, long createTimeMs, ComputeResource computeResource) {
        this.id = id;
        this.loadId = UUIDUtil.genTUniqueId();
        this.dbId = db.getId();
        this.dbName = db.getFullName();
        this.tableId = table.getId();
        this.tableName = table.getName();
        this.table = table;
        this.label = label;
        this.user = user;
        this.clientIp = clientIp;
        this.timeoutMs = timeoutMs;
        this.channelNum = channelNum;
        this.createTimeMs = createTimeMs;
        this.state = State.BEGIN;
        this.preparedChannelNum = 0;
        this.numRowsNormal = -1;
        this.numRowsAbnormal = -1;
        this.numRowsUnselected = -1;
        this.numLoadBytesTotal = -1;
        this.trackingUrl = "";
        this.endTimeMs = -1;
        this.txnId = -1;
        this.errorMsg = null;
        this.warehouseId = computeResource.getWarehouseId();
        this.computeResource = computeResource;
        init();
    }

    public void init() {
        this.lock = new ReentrantReadWriteLock(true);
        this.taskDeadlineMs = this.createTimeMs + this.timeoutMs;
        this.channels = Lists.newArrayListWithCapacity(this.channelNum);
        for (int i = 0; i < this.channelNum; i++) {
            this.channels.add(this.state);
        }
        this.channelIdToBEHTTPAddress = null;
        this.channelIdToBEHTTPPort = null;
        this.coord = null;
        this.streamLoadParams = null;
        this.streamLoadInfo = null;
        this.isCommitting = false;
        this.context = new ConnectContext();
        this.context.setQualifiedUser(user);
    }

    @Override
    public long getCurrentWarehouseId() {
        return warehouseId;
    }

    @Override
    public boolean isFinal() {
        return isFinalState();
    }

    @Override
    public long getFinishTimestampMs() {
        return endTimeMs();
    }

    public void beginTxnFromBackend(TUniqueId requestId, String clientIp, long backendId, TUniqueId processUid,
                                    TransactionResult resp) {
        beginTxn(0, 1, requestId, TxnCoordinator.fromBackend(clientIp, backendId, processUid), resp);
    }

    @Override
    public void beginTxnFromFrontend(TransactionResult resp) {
        beginTxnFromFrontend(0, 1, resp);
    }

    public void beginTxnFromFrontend(int channelId, int channelNum, TransactionResult resp) {
        beginTxn(channelId, channelNum, null,
                new TxnCoordinator(TransactionState.TxnSourceType.FE, FrontendOptions.getLocalHostAddress()), resp);
    }

    public void beginTxn(int channelId, int channelNum, TUniqueId requestId, TxnCoordinator txnCoordinator,
                         TransactionResult resp) {
        long startTimeMs = System.currentTimeMillis();
        Exception exception = null;
        writeLock();
        try {
            if (channelNum != this.channelNum) {
                throw new Exception("channel num " + channelNum + " does not equal to original channel num " + this.channelNum);
            }
            if (channelId >= this.channelNum || channelId < 0) {
                throw new Exception("channel id should be between [0, " + String.valueOf(this.channelNum - 1) + "].");
            }

            switch (this.state) {
                case BEGIN: {
                    unprotectedBeginTxn(requestId, txnCoordinator);
                    this.state = State.BEFORE_LOAD;
                    this.channels.set(channelId, State.BEFORE_LOAD);
                    this.beforeLoadTimeMs = System.currentTimeMillis();
                    resp.addResultEntry("Label", this.label);
                    resp.addResultEntry("TxnId", this.txnId);
                    resp.addResultEntry("BeginChannel", channelNum);
                    resp.addResultEntry("BeginTxnTimeMs", this.beforeLoadTimeMs - this.createTimeMs);
                    LOG.info("stream load {} channel_id {} begin. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);
                    break;
                }
                case BEFORE_LOAD:
                case LOADING:
                case PREPARING: {
                    if (this.channels.get(channelId) != State.BEGIN) {
                        resp.setOKMsg("stream load " + label + " channel " + String.valueOf(channelId)
                                + " has already begun");
                        break;
                    }
                    this.channels.set(channelId, State.BEFORE_LOAD);
                    resp.addResultEntry("BeginChannel", channelNum);
                    LOG.info("stream load {} channel_id {} begin. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);
                    break;
                }
                case PREPARED: {
                    resp.setOKMsg("stream load task " + label + " has already been prepared");
                    break;
                }
                case COMMITED: {
                    resp.setOKMsg("stream load task " + label + " has already been committed");
                    break;
                }
                case CANCELLED: {
                    resp.setErrorMsg("stream load task " + label + " has already been cancelled: "
                            + this.errorMsg);
                    break;
                }
                case FINISHED: {
                    resp.setOKMsg("stream load task " + label + " has already been finished");
                    break;
                }
                default: {
                    resp.setOKMsg("stream load task is in unexpected state " + this.state);
                    break;
                }
            }
        } catch (DuplicatedRequestException e) {
            // this is a duplicate request, considered a normal request,
            LOG.info("duplicate request for stream load. request id: {}, txn_id: {}", e.getDuplicatedRequestId(),
                    e.getTxnId());
            // only begin state will throw duplciate request exception
            resp.addResultEntry("Label", this.label);
            resp.addResultEntry("TxnId", this.txnId);
            resp.addResultEntry("BeginChannel", channelNum);
            resp.addResultEntry("BeginTxnTimeMs", this.beforeLoadTimeMs - this.createTimeMs);
        } catch (Exception e) {
            exception = e;
        } finally {
            writeUnlock();
        }

        if (exception != null) {
            updateTransactionResultWithException(exception, resp);
            cancelTask();
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
        }
    }

    public void tryBegin(int channelId, int channelNum, long txnId) throws StarRocksException {
        writeLock();
        try {
            if (channelNum != this.channelNum) {
                throw new StarRocksException("channel num " + channelNum
                        + " does not equal to original channel num " + this.channelNum);
            }
            if (channelId >= this.channelNum || channelId < 0) {
                throw new StarRocksException("channel id should be between [0, " + String.valueOf(this.channelNum - 1) + "].");
            }

            switch (this.state) {
                case BEGIN: {
                    this.txnId = txnId;
                    this.state = State.BEFORE_LOAD;
                    this.channels.set(channelId, State.BEFORE_LOAD);
                    this.beforeLoadTimeMs = System.currentTimeMillis();
                    LOG.info("stream load {} channel_id {} begin. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);
                    break;
                }
                default: {
                    break;
                }
            }
        } finally {
            writeUnlock();
        }
    }

    private void updateTransactionResultWithException(Exception e, TransactionResult resp) {
        ActionStatus status = ActionStatus.FAILED;
        if (e instanceof LabelAlreadyUsedException) {
            status = ActionStatus.LABEL_ALREADY_EXISTS;
        }

        this.errorMsg = new LogBuilder(LogKey.STREAM_LOAD_TASK, id, ':').add("label", label)
                .add("error_msg", "cancel stream task for exception: " + e.getMessage()).build_http_log();
        LOG.warn(this.errorMsg);

        resp.setError(status, this.errorMsg, e);
    }

    public TNetworkAddress tryLoad(int channelId, String tableName, TransactionResult resp) throws StarRocksException {
        // Validate table name first
        try {
            if (!this.tableName.equals(tableName)) {
                throw new StarRocksException(
                        String.format("Request table %s not equal transaction table %s", tableName, this.tableName));
            }
        } catch (StarRocksException e) {
            resp.setErrorMsg(e.getMessage());
            return null;
        }

        long startTimeMs = System.currentTimeMillis();
        boolean needUnLock = true;
        boolean exception = false;
        readLock();
        try {
            if (channelId >= this.channelNum || channelId < 0) {
                throw new Exception("channel id should be between [0, " + String.valueOf(this.channelNum - 1) + "].");
            }
            switch (this.state) {
                case BEFORE_LOAD: {
                    // do nothing, we will change state to loading in executeTask
                    break;
                }
                case LOADING:
                case PREPARING: {
                    if (this.channels.get(channelId) != State.BEGIN
                            && this.channels.get(channelId) != State.BEFORE_LOAD
                            && this.channels.get(channelId) != State.LOADING) {
                        readUnlock();
                        needUnLock = false;
                        throw new Exception(
                                "channel state should be BEGIN | BEFORE_LOAD | LOADING when channel is loading");
                    }
                    this.channels.set(channelId, State.LOADING);
                    TNetworkAddress redirectAddr = channelIdToBEHTTPAddress.get(channelId);
                    if (redirectAddr == null) {
                        throw new Exception(
                                "can not find redirect address for stream load label " + label + ", channel id " + channelId);
                    }
                    return redirectAddr;
                }
                case PREPARED: {
                    resp.setOKMsg("stream load task " + label + " has already been prepared");
                    break;
                }
                case COMMITED: {
                    resp.setOKMsg("stream load task " + label + " has already been committed");
                    break;
                }
                case CANCELLED: {
                    resp.setErrorMsg("stream load task " + label + " has already been cancelled: "
                            + this.errorMsg);
                    break;
                }
                case FINISHED: {
                    resp.setOKMsg("stream load task " + label + " has already been finished");
                    break;
                }
                default: {
                    resp.setOKMsg("stream load task is in unexpected state " + this.state);
                    break;
                }
            }
        } catch (Exception e) {
            this.errorMsg = new LogBuilder(LogKey.STREAM_LOAD_TASK, id, ':').add("label", label)
                    .add("error_msg", "cancel stream task for exception: " + e.getMessage()).build_http_log();
            exception = true;
        } finally {
            if (needUnLock) {
                readUnlock();
            }
        }
        if (exception && this.errorMsg != null) {
            LOG.warn(errorMsg);
            cancelTask();
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
            resp.setErrorMsg(this.errorMsg);
        }
        return null;
    }

    public TNetworkAddress executeTask(int channelId, String tableName, HttpHeaders headers, TransactionResult resp) {
        // Validate table name first
        try {
            if (!this.tableName.equals(tableName)) {
                throw new StarRocksException(
                        String.format("Request table %s not equal transaction table %s", tableName, this.tableName));
            }
        } catch (StarRocksException e) {
            resp.setErrorMsg(e.getMessage());
            return null;
        }

        long startTimeMs = System.currentTimeMillis();
        boolean exception = false;
        writeLock();
        try {
            if (channelId >= this.channelNum || channelId < 0) {
                throw new Exception("channel id should be between [0, " + String.valueOf(this.channelNum - 1) + "].");
            }
            switch (this.state) {
                case BEFORE_LOAD: {
                    if (this.channels.get(channelId) != State.BEGIN
                            && this.channels.get(channelId) != State.BEFORE_LOAD) {
                        throw new Exception(
                                "channel state should be BEGIN | BEFORE_LOAD when task is going to execute");
                    }
                    unprotectedExecute(headers);
                    this.state = State.LOADING;
                    this.startLoadingTimeMs = System.currentTimeMillis();
                    this.channels.set(channelId, State.LOADING);
                    LOG.info("stream load {} channel_id {} start loading. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);
                    return channelIdToBEHTTPAddress.get(channelId);
                }
                case LOADING:
                case PREPARING: {
                    if (this.channels.get(channelId) != State.BEGIN
                            && this.channels.get(channelId) != State.BEFORE_LOAD
                            && this.channels.get(channelId) != State.LOADING) {
                        throw new Exception(
                                "channel state should be BEGIN | BEFORE_LOAD | LOADING when channel is loading");
                    }
                    LOG.info("stream load {} channel_id {} start loading. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);
                    this.channels.set(channelId, State.LOADING);
                    TNetworkAddress redirectAddr = channelIdToBEHTTPAddress.get(channelId);
                    if (redirectAddr == null) {
                        throw new Exception(
                                "can not find redirect address for stream load label " + label + ", channel id " + channelId);
                    }
                    return redirectAddr;
                }
                case PREPARED: {
                    resp.setOKMsg("stream load task " + label + " has already been prepared");
                    break;
                }
                case COMMITED: {
                    resp.setOKMsg("stream load task " + label + " has already been committed");
                    break;
                }
                case CANCELLED: {
                    resp.setErrorMsg("stream load task " + label + " has already been cancelled: "
                            + this.errorMsg);
                    break;
                }
                case FINISHED: {
                    resp.setOKMsg("stream load task " + label + " has already been finished");
                    break;
                }
                default: {
                    resp.setOKMsg("stream load task is in unexpected state " + this.state);
                    break;
                }
            }
        } catch (Exception e) {
            LOG.warn("execute task " + label + " exception ", e);
            this.errorMsg = new LogBuilder(LogKey.STREAM_LOAD_TASK, id, ':').add("label", label)
                    .add("error_msg", "cancel stream task for exception: " + e.getMessage()).build_http_log();
            exception = true;
        } finally {
            writeUnlock();
        }

        if (exception && this.errorMsg != null) {
            LOG.warn(errorMsg);
            cancelTask();
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
            resp.setErrorMsg(this.errorMsg);
        }
        return null;
    }

    public void prepareChannel(int channelId, String tableName, HttpHeaders headers, TransactionResult resp) {
        // Validate table name first
        try {
            if (!this.tableName.equals(tableName)) {
                throw new StarRocksException(
                        String.format("Request table %s not equal transaction table %s", tableName, this.tableName));
            }
        } catch (StarRocksException e) {
            resp.setErrorMsg(e.getMessage());
            return;
        }

        long startTimeMs = System.currentTimeMillis();
        boolean needUnLock = true;
        boolean exception = false;
        writeLock();
        try {
            if (channelId >= this.channelNum || channelId < 0) {
                throw new Exception("channel id should be between [0, " + String.valueOf(this.channelNum - 1) + "].");
            }
            switch (this.state) {
                case BEFORE_LOAD: {
                    if (this.channels.get(channelId) != State.BEGIN
                            && this.channels.get(channelId) != State.BEFORE_LOAD) {
                        throw new Exception(
                                "channel state should be BEGIN | BEFORE_LOAD when task is going to execute");
                    }
                    unprotectedExecute(headers);
                    this.state = State.PREPARING;
                    this.channels.set(channelId, State.PREPARING);
                    this.startPreparingTimeMs = System.currentTimeMillis();
                    this.preparedChannelNum += 1;
                    LOG.info("stream load {} channel_id {} start preparing. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);

                    resp.addResultEntry("Label", this.label);
                    resp.addResultEntry("TxnId", this.txnId);
                    resp.addResultEntry("ChannelId", channelId);
                    resp.addResultEntry("Prepared Channel Num", this.preparedChannelNum);
                    writeUnlock();
                    needUnLock = false;
                    unprotectedFinishStreamLoadChannel(channelId);
                    return;
                }
                case LOADING: {
                    if (this.channels.get(channelId) != State.BEGIN
                            && this.channels.get(channelId) != State.BEFORE_LOAD
                            && this.channels.get(channelId) != State.LOADING) {
                        throw new Exception(
                                "channel state should be BEGIN | BEFORE_LOAD | LOADING when task is going to prepare, " +
                                        " cur state is " + this.state);
                    }
                    this.channels.set(channelId, State.PREPARING);
                    this.state = State.PREPARING;
                    this.startPreparingTimeMs = System.currentTimeMillis();
                    this.preparedChannelNum += 1;

                    LOG.info("stream load {} channel_id {} start preparing. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);
                    resp.addResultEntry("Label", this.label);
                    resp.addResultEntry("TxnId", this.txnId);
                    resp.addResultEntry("ChannelId", channelId);
                    resp.addResultEntry("Prepared Channel Num", this.preparedChannelNum);
                    writeUnlock();
                    needUnLock = false;
                    unprotectedFinishStreamLoadChannel(channelId);
                    return;
                }
                case PREPARING: {
                    if (this.channels.get(channelId) != State.BEGIN
                            && this.channels.get(channelId) != State.BEFORE_LOAD
                            && this.channels.get(channelId) != State.LOADING) {
                        throw new Exception(
                                "channel state should be BEGIN | BEFORE_LOAD | LOADING when channel is ready for prepare, " +
                                        "cur state is " + this.state);
                    }
                    this.channels.set(channelId, State.PREPARING);
                    this.state = State.PREPARING;
                    this.preparedChannelNum += 1;
                    LOG.info("stream load {} channel_id {} start preparing. db: {}, tbl: {}, txn_id: {}",
                            label, channelId, dbName, tableName, txnId);
                    resp.addResultEntry("Label", this.label);
                    resp.addResultEntry("TxnId", this.txnId);
                    resp.addResultEntry("ChannelId", channelId);
                    resp.addResultEntry("Prepared Channel Num", this.preparedChannelNum);
                    writeUnlock();
                    needUnLock = false;
                    unprotectedFinishStreamLoadChannel(channelId);
                    return;
                }
                case PREPARED: {
                    resp.setOKMsg("stream load task " + label + " has already been prepared");
                    break;
                }
                case COMMITED: {
                    resp.setOKMsg("stream load task " + label + " has already been committed");
                    break;
                }
                case CANCELLED: {
                    resp.setErrorMsg("stream load task " + label + " has already been cancelled: "
                            + this.errorMsg);
                    break;
                }
                case FINISHED: {
                    resp.setOKMsg("stream load task " + label + " has already been finished");
                    break;
                }
                default: {
                    resp.setOKMsg("stream load task is in unexpected state " + this.state);
                    break;
                }
            }
        } catch (Exception e) {
            this.errorMsg = new LogBuilder(LogKey.STREAM_LOAD_TASK, id, ':').add("label", label)
                    .add("error_msg", "cancel stream task for exception: " + e.getMessage()).build_http_log();
            exception = true;
        } finally {
            if (needUnLock) {
                writeUnlock();
            }
        }

        if (exception && this.errorMsg != null) {
            LOG.warn(errorMsg);
            cancelTask();
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
            resp.setErrorMsg(this.errorMsg);
        }
        return;
    }

    public void waitCoordFinish(TransactionResult resp) {
        long startTimeMs = System.currentTimeMillis();
        boolean exception = false;
        writeLock();
        try {
            if (isUnreversibleState()) {
                if (state == State.CANCELLED) {
                    resp.setErrorMsg("txn could not be prepared because task state is: " + state
                            + ", error_msg: " + errorMsg);

                } else {
                    resp.setOKMsg("txn could not be prepared because task state is: " + state);
                }
                return;
            }
            if (this.state == State.PREPARED) {
                resp.setOKMsg("stream load task " + this.label + " has already been prepared");
                return;
            }
            if (this.state != State.PREPARING) {
                throw new StarRocksException("stream load task " + this.label
                        + " s state (" + this.state + ") is not preparing, can not prepare txn");
            }
            unprotectedWaitCoordFinish();
            if (!checkDataQuality()) {
                throw new StarRocksException("abnormal data more than max filter rate, tracking_url: " +
                        this.trackingUrl);
            }
        } catch (Exception e) {
            LOG.info("waitCoordFinish", e);
            this.errorMsg = new LogBuilder(LogKey.STREAM_LOAD_TASK, id, ':').add("label", label)
                    .add("error_msg", "cancel stream task for exception: " + e.getMessage()).build_http_log();
            exception = true;
        } finally {
            writeUnlock();
        }

        if (exception && this.errorMsg != null) {
            LOG.warn(errorMsg);
            cancelTask();
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
            resp.setErrorMsg(this.errorMsg);
            return;
        }
    }

    public void waitCoordFinishAndPrepareTxn(long preparedTimeoutMs, TransactionResult resp) {
        long startTimeMs = System.currentTimeMillis();
        boolean exception = false;

        waitCoordFinish(resp);
        if (!resp.stateOK()) {
            return;
        }

        try {
            unprotectedPrepareTxn(preparedTimeoutMs);
        } catch (Exception e) {
            LOG.info("unprotectedPrepareTxn", e);
            this.errorMsg = new LogBuilder(LogKey.STREAM_LOAD_TASK, id, ':').add("label", label)
                    .add("error_msg", "cancel stream task for exception: " + e.getMessage()).build_http_log();
            exception = true;
        }

        if (exception && this.errorMsg != null) {
            LOG.warn(errorMsg);
            cancelTask();
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
            resp.setErrorMsg(this.errorMsg);
            return;
        }

        resp.addResultEntry("NumberTotalRows", numRowsNormal + numRowsAbnormal + numRowsUnselected);
        resp.addResultEntry("NumberLoadedRows", numRowsNormal);
        resp.addResultEntry("NumberFilteredRows", numRowsAbnormal);
        resp.addResultEntry("NumberUnselectedRows", numRowsUnselected);
        resp.addResultEntry("LoadBytes", numLoadBytesTotal);
        resp.addResultEntry("TrackingURL", trackingUrl);
        resp.addResultEntry("Prepared Time", finishPreparingTimeMs - this.startPreparingTimeMs);
        resp.setOKMsg("stream load " + label + " finish preparing");
        LOG.info("stream load {} finish preparing. db: {}, tbl: {}, txn_id: {}",
                label, dbName, tableName, txnId);
    }

    public void commitTxn(HttpHeaders headers, TransactionResult resp) throws StarRocksException {
        long startTimeMs = System.currentTimeMillis();
        boolean exception = false;
        readLock();
        try {
            if (isUnreversibleState()) {
                if (state == State.CANCELLED) {
                    resp.setErrorMsg("txn could not be committed because task state is: " + state
                            + ", error_msg: " + errorMsg);

                } else {
                    resp.setOKMsg("txn could not be committed because task state is: " + state);
                }
                return;
            }
            if (this.state != State.PREPARED) {
                resp.setOKMsg("stream load task " + this.label + " state ("
                        + this.state + ") is not prepared, can not commit");
                return;
            }
        } finally {
            readUnlock();
        }

        try {
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().commitPreparedTransaction(dbId, txnId, timeoutMs);
        } catch (Exception e) {
            this.errorMsg = new LogBuilder(LogKey.STREAM_LOAD_TASK, id, ':').add("label", label)
                    .add("error_msg", "cancel stream task for exception: " + e.getMessage()).build_http_log();
            exception = true;
        }

        if (exception && this.errorMsg != null) {
            LOG.warn(errorMsg);
            cancelTask();
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
            resp.setErrorMsg(this.errorMsg);
            return;
        }

        LOG.info("stream load {} finish commiting. db: {}, tbl: {}, txn_id: {}",
                label, dbName, tableName, txnId);
        resp.addResultEntry("NumberTotalRows", numRowsNormal + numRowsAbnormal + numRowsUnselected);
        resp.addResultEntry("NumberLoadedRows", numRowsNormal);
        resp.addResultEntry("NumberFilteredRows", numRowsAbnormal);
        resp.addResultEntry("NumberUnselectedRows", numRowsUnselected);
        resp.addResultEntry("LoadBytes", numLoadBytesTotal);
        resp.addResultEntry("TrackingURL", trackingUrl);
        resp.addResultEntry("Committed time", System.currentTimeMillis() - startTimeMs);
        resp.setOKMsg("stream load " + label + " commit");
    }

    public void manualCancelTask(TransactionResult resp) throws StarRocksException {
        long startTimeMs = System.currentTimeMillis();
        readLock();
        try {
            if (isCommitting) {
                resp.setErrorMsg("txn can not be cancelled because task state is committing");
                return;
            }
        } finally {
            readUnlock();
        }

        String errorMsg = cancelTask("manual abort");
        if (errorMsg != null) {
            // Set error status when abort fails, not OK status
            resp.setErrorMsg("stream load " + label + " abort fail: " + errorMsg);
        } else {
            resp.setOKMsg("stream load " + label + " abort");
            resp.addResultEntry("Cancelled time", endTimeMs - startTimeMs);
        }
    }

    private Coordinator.Factory getCoordinatorFactory() {
        return new DefaultCoordinator.Factory();
    }

    public void unprotectedExecute(HttpHeaders headers) throws StarRocksException {
        try (var scope = context.bindScope()) {
            doUnprotectedExecute(headers);
        }
    }

    private void doUnprotectedExecute(HttpHeaders headers) throws StarRocksException {
        streamLoadParams = StreamLoadKvParams.fromHttpHeaders(headers);
        CRAcquireContext acquireContext = CRAcquireContext.of(warehouseId);
        streamLoadInfo = StreamLoadInfo.fromHttpStreamLoadRequest(
                loadId, txnId, Optional.of((int) timeoutMs / 1000), streamLoadParams, acquireContext);
        if (table == null) {
            getTable();
        }
        // The compute nodes record rejected rows only when the plan's query options carry log_rejected_record_num,
        // and the coordinator builds those options from this task's session (SessionVariable#toThrift). A request
        // that sets it, 0 included, wins; one that does not keeps the session's value, which a new session takes from
        // the global one.
        if (streamLoadInfo.isLogRejectedRecordNumSet()) {
            context.getSessionVariable().setLogRejectedRecordNum(streamLoadInfo.getLogRejectedRecordNum());
        }
        // The request's timezone is the session time zone of the load: the coordinator takes the query globals' time
        // zone, which the compute nodes evaluate from_unixtime() and now() in, from this task's session (JobSpec), and
        // the planner computes DEFAULT CURRENT_TIMESTAMP in it. A request that does not set timezone keeps the
        // session's, which a new session takes from the global time_zone. JobSpec cannot parse the CST alias that the
        // request may use, so pass the zone it stands for.
        if (streamLoadParams.getTimezone().isPresent()) {
            String timezone = streamLoadInfo.getTimezone();
            context.getSessionVariable().setTimeZone(TimeUtils.TIME_ZONE_ALIAS_MAP.getOrDefault(timezone, timezone));
        }
        LoadPlanner loadPlanner = new LoadPlanner(id, loadId, txnId, dbId, dbName, table,
                streamLoadInfo.isStrictMode(), streamLoadInfo.getTimezone(), streamLoadInfo.isPartialUpdate(),
                context, null, streamLoadInfo.getLoadMemLimit(), streamLoadInfo.getExecMemLimit(),
                streamLoadInfo.getNegative(), channelNum, streamLoadInfo.getColumnExprDescs(), streamLoadInfo, label,
                streamLoadInfo.getTimeout());
        // The coordinator takes the transmission compression of the plan from this task's session
        // (SessionVariable#toThrift), not from the request. A request that does not set it, or names a compression the
        // load cannot send its data with, keeps the session's value, which a new session takes from the global one.
        streamLoadParams.getTransmissionCompressionType()
                .filter(CompressionUtils::isSupportedLoadTransmissionCompression)
                .ifPresent(compressionType ->
                        context.getSessionVariable().setLoadTransmissionCompressionType(compressionType));

        // Unlike the other load paths, a transaction stream load reaches the planner holding no table lock, so let the
        // planner take it: a schema change committing mid-plan would split the load's slots from its sink schema.
        loadPlanner.planUnderTableLock();

        coord = getCoordinatorFactory().createStreamLoadScheduler(loadPlanner);

        try {
            QeProcessorImpl.INSTANCE.registerQuery(loadId, coord);

            int waitSecond = (int) (getLeftTimeMs() / 1000);
            if (waitSecond <= 0) {
                throw new LoadException("Load timeout. Increase the timeout and retry");
            }

            coord.exec();
            this.channelIdToBEHTTPAddress = coord.getChannelIdToBEHTTPMap();
            this.channelIdToBEHTTPPort = coord.getChannelIdToBEPortMap();
        } catch (Exception e) {
            throw new StarRocksException(e.getMessage());
        }
    }

    private void unprotectedFinishStreamLoadChannel(int channelId) throws StarRocksException {
        TNetworkAddress address = channelIdToBEHTTPPort.get(channelId);
        try {
            TStreamLoadChannel streamLoadChannel = new TStreamLoadChannel();
            streamLoadChannel.setLabel(label);
            streamLoadChannel.setChannel_id(channelId);
            streamLoadChannel.setTable_name(tableName);

            TStatus tStatus = ThriftRPCRequestExecutor.callNoRetry(
                    ThriftConnectionPool.backendPool,
                    address,
                    client -> client.finish_stream_load_channel(streamLoadChannel));

            if (tStatus.getStatus_code() != TStatusCode.OK) {
                // ignore fail status
            }
            LOG.info("finish stream load channel label: {} channel id {}", label, channelId);
        } catch (Exception e) {
            throw new StarRocksException("failed to send finish stream load channel: " + e.getMessage(), e);
        }
    }

    private void unprotectedWaitCoordFinish() throws StarRocksException {
        try {
            int waitSecond = (int) (getLeftTimeMs() / 1000);
            if (waitSecond <= 0) {
                throw new LoadException("Load timeout. Increase the timeout and retry");
            }
            if (coord.join(waitSecond)) {
                Status status = coord.getExecStatus();
                // Record where the rejected rows are logged before any check below fails the load, also when
                // every row was rejected: information_schema.load_tracking_logs reads them through this URL.
                this.trackingUrl = coord.getTrackingUrl();
                Map<String, String> loadCounters = coord.getLoadCounters();
                if (loadCounters == null || loadCounters.get(LoadEtlTask.DPP_NORMAL_ALL) == null) {
                    // A load that was cancelled never reports its counters, so reaching this without an
                    // OK status means the load stopped for a reason the user needs to see. Reporting
                    // "no rows imported" here would hide it behind what looks like a data problem.
                    throw new LoadException(status.ok() ? ERR_NO_ROWS_IMPORTED.formatErrorMsg() : status.getErrorMsg());
                }
                this.numRowsNormal = Long.parseLong(loadCounters.get(LoadEtlTask.DPP_NORMAL_ALL));
                this.numRowsAbnormal = Long.parseLong(loadCounters.get(LoadEtlTask.DPP_ABNORMAL_ALL));
                this.numRowsUnselected = Long.parseLong(loadCounters.get(LoadJob.UNSELECTED_ROWS));
                this.numLoadBytesTotal = Long.parseLong(loadCounters.get(LoadJob.LOADED_BYTES));
                String receivedBytesCounter = loadCounters.get(LoadJob.RECEIVED_BYTES);
                if (receivedBytesCounter != null) {
                    this.receivedBytes = Long.parseLong(receivedBytesCounter);
                }

                if (numRowsNormal == 0) {
                    String msg = status.ok() ? ERR_NO_ROWS_IMPORTED.formatErrorMsg() : status.getErrorMsg();
                    // Point to the rejected rows, as the error of a load over the max filter ratio does.
                    if (!Strings.isNullOrEmpty(trackingUrl)) {
                        msg += ", tracking_url: " + trackingUrl;
                    }
                    throw new LoadException(msg);
                }

                if (coord.isEnableLoadProfile()) {
                    collectProfile(false);
                }

                if (!status.ok()) {
                    throw new LoadException(status.getErrorMsg());
                }
                TableRef tableRef = new TableRef(QualifiedName.of(Lists.newArrayList(dbName, tableName)),
                        null, NodePosition.ZERO);
                txnStateItem.setDmlStmt(new StreamLoadStmt(tableRef, NodePosition.ZERO));
                txnStateItem.setTabletCommitInfos(TabletCommitInfo.fromThrift(coord.getCommitInfos()));
                txnStateItem.setTabletFailInfos(TabletFailInfo.fromThrift(coord.getFailInfos()));
                txnStateItem.addLoadedRows(numRowsNormal);
                txnStateItem.addFilteredRows(numRowsUnselected);
                txnStateItem.addLoadedBytes(numLoadBytesTotal);
            } else {
                throw new LoadException("coordinator could not finished before job timeout");
            }
        } catch (Exception e) {
            throw new StarRocksException(e.getMessage());
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
        }
    }

    public void cancelTask() {
        cancelTask(null);
    }

    public String cancelTask(String msg) {
        String reason;
        if (msg != null && errorMsg == null) {
            reason = msg;
        } else {
            reason = errorMsg;
        }
        readLock();
        try {
            if (isUnreversibleState()) {
                if (state == State.CANCELLED) {
                    return "cur task state is: " + state
                            + ", error_msg: " + errorMsg;
                } else {
                    return "cur task state is: " + state;
                }
            }
        } finally {
            readUnlock();
        }
        try {
            if (txnId != -1L) {
                GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().abortTransaction(
                        dbId, txnId, reason, Coordinator.getCommitInfos(coord), Coordinator.getFailInfos(coord), null);
            } else {
                writeLock();
                for (int i = 0; i < channelNum; i++) {
                    this.channels.set(i, State.CANCELLED);
                }
                this.state = State.CANCELLED;
                writeUnlock();
            }
        } catch (Exception e) {
            LOG.warn("stream load " + label + " abort txn fail, errmsg: " + e.getMessage());
            return e.getMessage();
        }
        LOG.info("stream load {} cancel. db: {}, tbl: {}, txn_id: {}",
                label, dbName, tableName, txnId);
        return null;
    }

    public void unprotectedBeginTxn(TUniqueId requestId, TxnCoordinator txnCoordinator) throws StarRocksException {
        TransactionState.LoadJobSourceType sourceType;
        switch (txnCoordinator.sourceType) {
            case FE:
                sourceType = TransactionState.LoadJobSourceType.FRONTEND_STREAMING;
                break;
            case BE:
                sourceType = TransactionState.LoadJobSourceType.BACKEND_STREAMING;
                break;
            default:
                throw new StarRocksException("Unknown source type: " + txnCoordinator.sourceType);
        }
        this.txnId = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().beginTransaction(
                dbId, Lists.newArrayList(tableId), label, requestId, txnCoordinator,
                sourceType, id, timeoutMs / 1000, computeResource);
    }

    public void unprotectedPrepareTxn(long preparedTimeoutMs) throws StarRocksException, LockTimeoutException {
        List<TabletCommitInfo> commitInfos = TabletCommitInfo.fromThrift(coord.getCommitInfos());
        List<TabletFailInfo> failInfos = TabletFailInfo.fromThrift(coord.getFailInfos());
        finishPreparingTimeMs = System.currentTimeMillis();
        StreamLoadTxnCommitAttachment txnCommitAttachment = new StreamLoadTxnCommitAttachment(
                beforeLoadTimeMs, startLoadingTimeMs, startPreparingTimeMs, finishPreparingTimeMs,
                endTimeMs, numRowsNormal, numRowsAbnormal, numRowsUnselected, numLoadBytesTotal,
                trackingUrl);
        txnCommitAttachment.setReceivedBytes(receivedBytes);
        GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().prepareTransaction(
                dbId, txnId, preparedTimeoutMs, commitInfos, failInfos, txnCommitAttachment, timeoutMs);
    }

    public boolean checkNeedRemove(long currentMs, boolean isForce) {
        readLock();
        try {
            if (!isFinalState()) {
                return false;
            }
        } finally {
            readUnlock();
        }
        if (endTimeMs == -1) {
            return false;
        }
        if (isForce || ((currentMs - endTimeMs) > Config.stream_load_task_keep_max_second * 1000L)) {
            return true;
        }
        return false;
    }

    protected boolean checkDataQuality() {
        if (numRowsNormal == -1 || numRowsAbnormal == -1) {
            return true;
        }

        return !(numRowsAbnormal > (numRowsAbnormal + numRowsNormal) *
                streamLoadParams.getMaxFilterRatio().orElse(DEFAULT_MAX_FILTER_RATIO));
    }

    public boolean checkNeedPrepareTxn() {
        return this.preparedChannelNum == this.channelNum;
    }

    @Override
    public void beforePrepared(TransactionState txnState) throws TransactionException {
        writeLock();
        try {
            if (isUnreversibleState()) {
                throw new TransactionException("txn could not be prepared because task state is: " + state);
            }
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void afterPrepared(TransactionState txnState) throws StarRocksException {
        writeLock();
        try {
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.PREPARED);
            }
            this.state = State.PREPARED;
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void replayOnPrepared(TransactionState txnState) {
        writeLock();
        try {
            replayTxnAttachment(txnState);
            txnId = txnState.getTransactionId();
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.PREPARED);
            }
            state = State.PREPARED;
            this.preparedChannelNum = this.channelNum;
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void beforeCommitted(TransactionState txnState) throws TransactionException {
        writeLock();
        try {
            if (isUnreversibleState()) {
                throw new TransactionException("txn could not be commited because task state is: " + state);
            }
            isCommitting = true;
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void afterCommitted(TransactionState txnState) throws StarRocksException {
        // sync stream load collect profile, here we collect profile only when be has reported
        if (isSyncStreamLoad() && coord != null && coord.isProfileAlreadyReported()) {
            collectProfile(false);
        } else {
            LOG.debug("stream load does not collect profile, txn_id: {}, label: {}, load id: {}",
                    txnId, label, DebugUtil.printId(loadId));
        }

        writeLock();
        try {
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.COMMITED);
            }
            this.state = State.COMMITED;
            commitTimeMs = System.currentTimeMillis();
            isCommitting = false;
        } finally {
            writeUnlock();
            // sync stream load related query info should unregister here
            QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
        }
    }

    public RuntimeProfile buildTopLevelProfile(boolean isAborted) {
        RuntimeProfile profile = new RuntimeProfile("Load");
        RuntimeProfile summaryProfile = new RuntimeProfile("Summary");
        java.time.ZoneId profileZone = TimeUtils.getTimeZone().toZoneId();
        summaryProfile.addInfoString(ProfileManager.QUERY_ID, DebugUtil.printId(loadId));
        summaryProfile.addInfoString(ProfileManager.START_TIME,
                TimeUtils.longToTimeStringWithTimeZone(createTimeMs, profileZone));

        long currentTimestamp = System.currentTimeMillis();
        long totalTimeMs = currentTimestamp - createTimeMs;
        summaryProfile.addInfoString(ProfileManager.END_TIME,
                TimeUtils.longToTimeStringWithTimeZone(currentTimestamp, profileZone));
        summaryProfile.addInfoString(ProfileManager.TOTAL_TIME, DebugUtil.getPrettyStringMs(totalTimeMs));

        summaryProfile.addInfoString(ProfileManager.QUERY_TYPE, "Load");
        summaryProfile.addInfoString(ProfileManager.LOAD_TYPE, getStringByType());
        summaryProfile.addInfoString(ProfileManager.QUERY_STATE, isAborted ? "Aborted" : "Finished");
        summaryProfile.addInfoString(ProfileKeyDictionary.STARROCKS_VERSION,
                String.format("%s-%s", Version.STARROCKS_VERSION, Version.STARROCKS_COMMIT_HASH));
        summaryProfile.addInfoString(ProfileManager.SQL_STATEMENT, getStmt());
        summaryProfile.addInfoString(ProfileManager.DEFAULT_DB, dbName);
        summaryProfile.addInfoString(ProfileManager.WAREHOUSE_CNGROUP,
                GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouseComputeResourceName(computeResource));

        Map<String, String> loadCounters = coord.getLoadCounters();
        if (loadCounters != null && loadCounters.size() != 0) {
            summaryProfile.addInfoString("NumRowsNormal", loadCounters.get(LoadEtlTask.DPP_NORMAL_ALL));
            summaryProfile.addInfoString("NumLoadBytesTotal", loadCounters.get(LoadJob.LOADED_BYTES));
            summaryProfile.addInfoString("NumRowsAbnormal", loadCounters.get(LoadEtlTask.DPP_ABNORMAL_ALL));
            summaryProfile.addInfoString("numRowsUnselected", loadCounters.get(LoadJob.UNSELECTED_ROWS));
        }

        profile.addChild(summaryProfile);

        return profile;
    }

    public void collectProfile(boolean isAborted) {
        RuntimeProfile profile = buildTopLevelProfile(isAborted);

        if (coord.getQueryProfile() != null) {
            if (!isSyncStreamLoad()) {
                coord.collectProfileSync();
            }
            profile.addChild(coord.buildQueryProfile(true));
        }

        ProfileManager.getInstance().pushProfile(null, profile);
    }

    public void setLoadState(TxnCommitAttachment attachment, String errorMsg) {
        this.errorMsg = errorMsg;
        if (attachment != null) {
            if (attachment instanceof ManualLoadTxnCommitAttachment) {
                ManualLoadTxnCommitAttachment manualLoadTxnCommitAttachment = (ManualLoadTxnCommitAttachment) attachment;
                this.numRowsNormal = manualLoadTxnCommitAttachment.getLoadedRows();
                this.numRowsAbnormal = manualLoadTxnCommitAttachment.getFilteredRows();
                this.numRowsUnselected = manualLoadTxnCommitAttachment.getUnselectedRows();
                this.numLoadBytesTotal = manualLoadTxnCommitAttachment.getLoadedBytes();
                this.receivedBytes = manualLoadTxnCommitAttachment.getReceivedBytes();
                this.trackingUrl = manualLoadTxnCommitAttachment.getErrorLogUrl();
                this.beginTxnTimeMs = manualLoadTxnCommitAttachment.getBeginTxnTime();
                this.receiveDataTimeMs = manualLoadTxnCommitAttachment.getReceiveDataTime();
                this.planTimeMs = manualLoadTxnCommitAttachment.getPlanTime();
            } else if (attachment instanceof RLTaskTxnCommitAttachment) {
                RLTaskTxnCommitAttachment rlTaskTxnCommitAttachment = (RLTaskTxnCommitAttachment) attachment;
                this.numRowsNormal = rlTaskTxnCommitAttachment.getLoadedRows();
                this.numRowsAbnormal = rlTaskTxnCommitAttachment.getFilteredRows();
                this.numRowsUnselected = rlTaskTxnCommitAttachment.getUnselectedRows();
                this.numLoadBytesTotal = rlTaskTxnCommitAttachment.getLoadedBytes();
                this.receivedBytes = rlTaskTxnCommitAttachment.getReceivedBytes();
                this.trackingUrl = rlTaskTxnCommitAttachment.getErrorLogUrl();
            }
        }
    }

    @Override
    public void replayOnCommitted(TransactionState txnState) {
        writeLock();
        try {
            replayTxnAttachment(txnState);
            txnId = txnState.getTransactionId();
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.COMMITED);
            }
            this.state = State.COMMITED;
            commitTimeMs = txnState.getCommitTime();
            this.preparedChannelNum = this.channelNum;
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void afterAborted(TransactionState txnState, String txnStatusChangeReason)
            throws StarRocksException {
        if (isSyncStreamLoad() && coord != null && coord.isProfileAlreadyReported()) {
            collectProfile(true);
        }

        writeLock();
        try {
            if (isUnreversibleState()) {
                return;
            }
            if (coord != null && !isSyncStreamLoad) {
                coord.cancel(txnStatusChangeReason);
                QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
            }
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.CANCELLED);
            }
            endTimeMs = System.currentTimeMillis();
            state = State.CANCELLED;
            errorMsg = txnState.getReason();
            gcObject();
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(id);
        } finally {
            writeUnlock();
            // sync stream load related query info should unregister here
            QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
        }
        WarehouseIdleChecker.updateJobLastFinishTime(warehouseId, "StreamLoad: label[" + label + "]");
    }

    @Override
    public void replayOnAborted(TransactionState txnState) {
        writeLock();
        try {
            replayTxnAttachment(txnState);
            txnId = txnState.getTransactionId();
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.CANCELLED);
            }
            errorMsg = txnState.getReason();
            state = State.CANCELLED;
            endTimeMs = txnState.getFinishTime();
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(id);
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void afterVisible(TransactionState txnState) {
        writeLock();
        try {
            for (int i = 0; i < channelNum; i++) {
                channels.set(i, State.FINISHED);
            }
            state = State.FINISHED;
            endTimeMs = System.currentTimeMillis();
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(id);
            gcObject();
        } finally {
            writeUnlock();
        }
        WarehouseIdleChecker.updateJobLastFinishTime(warehouseId, "StreamLoad: label[" + label + "]");
    }

    @Override
    public void replayOnVisible(TransactionState txnState) {
        writeLock();
        try {
            replayTxnAttachment(txnState);
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.FINISHED);
            }
            this.preparedChannelNum = this.channelNum;
            state = State.FINISHED;
            endTimeMs = txnState.getFinishTime();
            GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().removeCallback(id);
        } finally {
            writeUnlock();
        }
    }

    public void gcObject() {
        coord = null;
        channelIdToBEHTTPAddress = null;
        channelIdToBEHTTPPort = null;
        table = null;
        streamLoadParams = null;
        streamLoadInfo = null;
    }

    public void cancelAfterRestart() {
        errorMsg = "task not in durable state (PREPARED|CANCELLED|COMMITTED|FINISHED) will be cancelled after fe restart";
        for (int i = 0; i < channelNum; i++) {
            this.channels.set(i, State.CANCELLED);
        }
        endTimeMs = System.currentTimeMillis();
        state = State.CANCELLED;
    }

    /**
     * Mark this sub-task COMMITED (or FINISHED when the transaction is already visible)
     * after the parent multi-statement transaction committed successfully.
     * Sub-tasks of a multi-statement transaction are not registered as transaction state
     * callbacks (the explicit transaction carries no callback id), so
     * afterCommitted/afterVisible are never invoked on them; the parent task drives their
     * terminal state instead. Without this, display outlets that delegate to sub-tasks
     * (information_schema.loads, SHOW STREAM LOAD) would show PREPARING forever.
     * A COMMITED sub-task may be upgraded to FINISHED by a later call with visible=true
     * (the transaction became visible after the commit returned).
     */
    public void markCommittedByParent(boolean visible, long finishTimeMs) {
        boolean becameVisible = false;
        writeLock();
        try {
            if (state == State.CANCELLED || state == State.FINISHED) {
                return;
            }
            State finalState = visible ? State.FINISHED : State.COMMITED;
            if (state == finalState) {
                return;
            }
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, finalState);
            }
            this.state = finalState;
            if (this.commitTimeMs <= 0) {
                this.commitTimeMs = finishTimeMs;
            }
            this.isCommitting = false;
            if (visible) {
                this.endTimeMs = finishTimeMs;
                gcObject();
                becameVisible = true;
            }
        } finally {
            writeUnlock();
            QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
        }
        if (becameVisible) {
            WarehouseIdleChecker.updateJobLastFinishTime(warehouseId, "StreamLoad: label[" + label + "]");
        }
    }

    /**
     * Cancel the coordinator and set task state to CANCELLED without aborting the transaction.
     * This is used for sub-tasks in multi-statement transactions where the parent task
     * manages the transaction lifecycle.
     */
    public void cancelCoordinatorOnly(String reason) {
        writeLock();
        try {
            if (isUnreversibleState()) {
                return;
            }
            if (coord != null && !isSyncStreamLoad) {
                coord.cancel(reason);
                QeProcessorImpl.INSTANCE.unregisterQuery(loadId);
            }
            for (int i = 0; i < channelNum; i++) {
                this.channels.set(i, State.CANCELLED);
            }
            endTimeMs = System.currentTimeMillis();
            state = State.CANCELLED;
            errorMsg = reason;
            gcObject();
        } finally {
            writeUnlock();
        }
    }

    private void replayTxnAttachment(TransactionState txnState) {
        TxnCommitAttachment txnCommitAttachment = txnState.getTxnCommitAttachment();
        if (txnCommitAttachment == null) {
            return;
        }
        if (txnCommitAttachment instanceof StreamLoadTxnCommitAttachment) {
            StreamLoadTxnCommitAttachment attachment = (StreamLoadTxnCommitAttachment) txnCommitAttachment;
            this.trackingUrl = attachment.getTrackingURL();
            this.beforeLoadTimeMs = attachment.getBeforeLoadTimeMs();
            this.startLoadingTimeMs = attachment.getStartLoadingTimeMs();
            this.startPreparingTimeMs = attachment.getStartPreparingTimeMs();
            this.finishPreparingTimeMs = attachment.getFinishPreparingTimeMs();
            this.endTimeMs = attachment.getEndTimeMs();
            this.numRowsNormal = attachment.getNumRowsNormal();
            this.numRowsAbnormal = attachment.getNumRowsAbnormal();
            this.numRowsUnselected = attachment.getNumRowsUnselected();
            this.numLoadBytesTotal = attachment.getNumLoadBytesTotal();
            this.receivedBytes = attachment.getReceivedBytes();
            return;
        }
        if (txnCommitAttachment instanceof ManualLoadTxnCommitAttachment
                || txnCommitAttachment instanceof RLTaskTxnCommitAttachment) {
            setLoadState(txnCommitAttachment, txnState.getReason());
            return;
        }
        LOG.warn("ignore unsupported txn commit attachment {} while replaying stream load task {}",
                txnCommitAttachment.getClass().getName(), label);
    }

    public OlapTable getTable() throws MetaNotFoundException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new MetaNotFoundException("Database " + dbId + "has been deleted");
        }
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.READ);
        try {
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
            if (table == null) {
                throw new MetaNotFoundException("Failed to find table " + tableId + " in db " + dbId);
            }
            return table;
        } finally {
            locker.unLockDatabase(db.getId(), LockType.READ);
        }
    }

    private long getLeftTimeMs() {
        return taskDeadlineMs - System.currentTimeMillis();
    }

    private long getLeftTimeMsWithCurMs(long currentMs) {
        return taskDeadlineMs - currentMs;
    }

    public long createTimeMs() {
        return createTimeMs;
    }

    public long commitTimeMs() {
        return commitTimeMs;
    }

    public long endTimeMs() {
        return endTimeMs;
    }

    public boolean isFinalState() {
        return state == State.CANCELLED || state == State.FINISHED;
    }

    public boolean isFinalStateLocked() {
        readLock();
        try {
            return isFinalState();
        } finally {
            readUnlock();
        }
    }

    public boolean isUnreversibleState() {
        return state == State.CANCELLED || state == State.COMMITED || state == State.FINISHED;
    }

    public boolean isDurableLoadState() {
        return state == State.PREPARED || state == State.CANCELLED || state == State.COMMITED || state == State.FINISHED;
    }

    public String getDBName() {
        return dbName;
    }

    public long getDBId() {
        return dbId;
    }

    public long getTableId() {
        return tableId;
    }

    @Override
    public Long getLoadStartTimeMs() {
        return startLoadingTimeMs;
    }

    @Override
    public String getUser() {
        return user;
    }

    public String getTableName() {
        return tableName;
    }

    public String getLabel() {
        return label;
    }

    public void setLabel(String label) {
        this.label = label;
    }

    public long getId() {
        return id;
    }

    public String getStateName() {
        return state.name();
    }

    public TUniqueId getTUniqueId() {
        return this.loadId;
    }

    public void setTUniqueId(TUniqueId loadId) {
        this.loadId = loadId;
    }

    public long getTxnId() {
        return txnId;
    }

    public void setTxnId(long txnId) {
        this.txnId = txnId;
    }

    public void setType(Type type) {
        this.type = type;
    }

    public boolean isSyncStreamLoad() {
        return isSyncStreamLoad;
    }

    public boolean setIsSyncStreamLoad(boolean isSyncStreamLoad) {
        return this.isSyncStreamLoad = isSyncStreamLoad;
    }

    public boolean isRoutineLoadTask() {
        return type == Type.ROUTINE_LOAD;
    }

    public String getStmt() {
        return "";
    }

    // for sync stream load
    public void setCoordinator(Coordinator coord) {
        this.coord = coord;
    }

    // A backend-driven load starts loading once it has its plan. A transaction stream load may ask for the plan
    // more than once, so keep the first time.
    public void markLoadingStarted() {
        if (startLoadingTimeMs <= 0) {
            startLoadingTimeMs = System.currentTimeMillis();
        }
    }

    public String getStringByType() {
        switch (this.type) {
            case ROUTINE_LOAD:
                return ProfileManager.LOAD_TYPE_ROUTINE_LOAD;
            case STREAM_LOAD:
                return ProfileManager.LOAD_TYPE_STREAM_LOAD;
            case PARALLEL_STREAM_LOAD:
                return "PARALLEL_STREAM_LOAD";
            default:
                return "UNKNOWN";
        }
    }

    @Override
    public List<List<String>> getShowInfo() {
        readLock();
        try {
            List<String> row = Lists.newArrayList();
            row.add(label);
            row.add(String.valueOf(id));
            row.add(DebugUtil.printId(loadId));
            row.add(String.valueOf(txnId));
            row.add(dbName);
            row.add(tableName);
            row.add(state.name());
            row.add(errorMsg);
            row.add(trackingUrl);
            row.add(String.valueOf(channelNum));
            row.add(String.valueOf(preparedChannelNum));

            row.add(String.valueOf(numRowsNormal));
            row.add(String.valueOf(numRowsAbnormal));
            row.add(String.valueOf(numRowsUnselected));
            row.add(String.valueOf(numLoadBytesTotal));

            row.add(String.valueOf(timeoutMs / 1000));
            row.add(TimeUtils.longToTimeString(createTimeMs));
            row.add(TimeUtils.longToTimeString(beforeLoadTimeMs));
            row.add(TimeUtils.longToTimeString(startLoadingTimeMs));
            row.add(TimeUtils.longToTimeString(startPreparingTimeMs));
            row.add(TimeUtils.longToTimeString(finishPreparingTimeMs));
            row.add(TimeUtils.longToTimeString(endTimeMs));

            StringBuilder channelStateBuilder = new StringBuilder();
            for (int i = 0; i < channels.size(); i++) {
                if (i > 0) {
                    channelStateBuilder.append(" | ");
                }
                channelStateBuilder.append(channels.get(i).name());
            }
            row.add(channelStateBuilder.toString());
            row.add(getStringByType());
            // tracking url
            if (trackingUrl != null) {
                row.add("select tracking_log from information_schema.load_tracking_logs where job_id=" + id);
            } else {
                row.add("");
            }
            return List.of(row);
        } finally {
            readUnlock();
        }
    }

    public List<List<String>> getShowBriefInfo() {
        readLock();
        try {
            List<String> row = Lists.newArrayList();
            row.add(label);
            row.add(String.valueOf(id));
            row.add(dbName);
            row.add(tableName);
            row.add(state.name());
            return List.of(row);
        } finally {
            readUnlock();
        }
    }




    @Override
    public void gsonPostProcess() throws IOException {
        loadId = new TUniqueId(loadIdHi, loadIdLo);
        init();
    }

    @Override
    public void gsonPreProcess() throws IOException {
        loadIdHi = loadId.getHi();
        loadIdLo = loadId.getLo();
    }

    public String toRuntimeDetails() {
        TreeMap<String, Object> runtimeDetails = Maps.newTreeMap();
        if (!clientIp.equals("")) {
            runtimeDetails.put(LoadConstants.RUNTIME_DETAILS_CLIENT_IP, clientIp);
        }
        runtimeDetails.put(LoadConstants.RUNTIME_DETAILS_LOAD_ID, DebugUtil.printId(loadId));
        runtimeDetails.put(LoadConstants.RUNTIME_DETAILS_TXN_ID, txnId);
        runtimeDetails.put(LoadConstants.RUNTIME_DETAILS_BEGIN_TXN_TIME_MS, beginTxnTimeMs);
        runtimeDetails.put(LoadConstants.RUNTIME_DETAILS_RECEIVE_DATA_TIME_MS, receiveDataTimeMs);
        runtimeDetails.put(LoadConstants.RUNTIME_DETAILS_PLAN_TIME_MS, planTimeMs);
        TransactionState txnState = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getTransactionState(dbId, txnId);
        if (txnState != null) {
            // Avoid acquiring txnState write lock here to prevent deadlocks with callbacks holding txn lock
            // and attempting to take StreamLoadTask/LoadJob locks. A slightly stale errMsg is acceptable.
            runtimeDetails.put(LoadConstants.RUNTIME_DETAILS_TXN_ERROR_MSG, txnState.getErrMsg());
        }
        Gson gson = new Gson();
        return gson.toJson(runtimeDetails);
    }

    public String toProperties() {
        TreeMap<String, Object> properties = Maps.newTreeMap();
        properties.put(LoadConstants.PROPERTIES_TIMEOUT, timeoutMs / 1000);
        Gson gson = new Gson();
        return gson.toJson(properties);
    }

    public List<TLoadInfo> toThrift() {
        readLock();
        try {
            TLoadInfo info = new TLoadInfo();
            info.setJob_id(id);
            info.setLabel(label);
            info.setLoad_id(DebugUtil.printId(loadId));
            info.setTxn_id(txnId);
            info.setDb(dbName);
            info.setTable(tableName);
            info.setUser(user);
            info.setState(state.name());
            info.setError_msg(errorMsg);
            info.setRuntime_details(toRuntimeDetails());
            info.setProperties(toProperties());
            if (state == State.FINISHED) {
                info.setProgress("100%");
            } else {
                info.setProgress("0%");
            }
            if (ProfileManager.getInstance().hasProfile(DebugUtil.printId(loadId))) {
                info.setProfile_id(DebugUtil.printId(loadId));
            }
            // tracking url
            if (trackingUrl != null) {
                info.setUrl(trackingUrl);
                info.setTracking_sql("select tracking_log from information_schema.load_tracking_logs where job_id=" + id);
            }
            info.setPriority(LoadPriority.NORMAL);

            // Each row read from the source is loaded, filtered or unselected, so the three add up to the rows
            // scanned (NumberTotalRows in the stream load response). They stay -1 until the load reports them.
            if (numRowsNormal >= 0 && numRowsAbnormal >= 0 && numRowsUnselected >= 0) {
                info.setNum_scan_rows(numRowsNormal + numRowsAbnormal + numRowsUnselected);
            }
            info.setNum_sink_rows(numRowsNormal);
            info.setNum_filtered_rows(numRowsAbnormal);
            info.setNum_unselected_rows(numRowsUnselected);
            // The bytes the backends received, like the bytes a broker load reads from its files. A load whose
            // backends do not report them (an older version) keeps the bytes its sink wrote.
            info.setNum_scan_bytes(receivedBytes >= 0 ? receivedBytes : numLoadBytesTotal);

            info.setCreate_time(TimeUtils.longToTimeString(createTimeMs));
            info.setLoad_start_time(TimeUtils.longToTimeString(startLoadingTimeMs));
            info.setLoad_commit_time(TimeUtils.longToTimeString(commitTimeMs));
            info.setLoad_finish_time(TimeUtils.longToTimeString(endTimeMs));
            // New BE prefers these UTC epoch-ms fields and converts to the session
            // zone on materialization, so the rendered column value matches whatever
            // zone the querying session is in.
            if (createTimeMs > 0) {
                info.setCreate_time_ms(createTimeMs);
            }
            if (startLoadingTimeMs > 0) {
                info.setLoad_start_time_ms(startLoadingTimeMs);
            }
            if (commitTimeMs > 0) {
                info.setLoad_commit_time_ms(commitTimeMs);
            }
            if (endTimeMs > 0) {
                info.setLoad_finish_time_ms(endTimeMs);
            }

            info.setType(getStringByType());

            // warehouse
            if (RunMode.getCurrentRunMode() == RunMode.SHARED_DATA) {
                try {
                    Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(warehouseId);
                    info.setWarehouse(warehouse.getName());
                } catch (Exception e) {
                    LOG.warn("Failed to get warehouse for stream load task {}, error: {}", id, e.getMessage());
                    info.setWarehouse("");
                }
            } else {
                info.setWarehouse("");
            }

            return Lists.newArrayList(info);
        } finally {
            readUnlock();
        }

    }

    @Override
    public List<TStreamLoadInfo> toStreamLoadThrift() {
        readLock();
        try {
            TStreamLoadInfo info = new TStreamLoadInfo();
            info.setLabel(label);
            info.setId(id);
            info.setLoad_id(DebugUtil.printId(loadId));
            info.setTxn_id(txnId);
            info.setDb_name(dbName);
            info.setTable_name(tableName);
            info.setState(state.name());
            info.setError_msg(errorMsg);

            // tracking url
            if (trackingUrl != null) {
                info.setTracking_url(trackingUrl);
                info.setTracking_sql("select tracking_log from information_schema.load_tracking_logs where job_id=" + id);
            }

            info.setChannel_num(channelNum);
            info.setPrepared_channel_num(preparedChannelNum);

            info.setNum_rows_normal(numRowsNormal);
            info.setNum_rows_ab_normal(numRowsAbnormal);
            info.setNum_load_bytes(numLoadBytesTotal);
            info.setNum_rows_unselected(numRowsUnselected);

            info.setTimeout_second(timeoutMs / 1000);
            info.setCreate_time_ms(TimeUtils.longToTimeString(createTimeMs));
            info.setBefore_load_time_ms(TimeUtils.longToTimeString(beforeLoadTimeMs));
            info.setStart_loading_time_ms(TimeUtils.longToTimeString(startLoadingTimeMs));
            info.setStart_preparing_time_ms(TimeUtils.longToTimeString(startPreparingTimeMs));
            info.setFinish_preparing_time_ms(TimeUtils.longToTimeString(finishPreparingTimeMs));
            info.setEnd_time_ms(TimeUtils.longToTimeString(endTimeMs));

            StringBuilder channelStateBuilder = new StringBuilder();
            for (int i = 0; i < channels.size(); i++) {
                if (i > 0) {
                    channelStateBuilder.append(" | ");
                }
                channelStateBuilder.append(channels.get(i).name());
            }
            info.setChannel_state(channelStateBuilder.toString());
            info.setType(getStringByType());
            return Lists.newArrayList(info);
        } finally {
            readUnlock();
        }
    }

    protected void setState(State state) {
        this.state = state;
    }

    public ExplicitTxnState.ExplicitTxnStateItem getTxnStateItem() {
        return txnStateItem;
    }

    public StreamLoadTaskPB toProto() {
        StreamLoadTaskPB.Builder builder = StreamLoadTaskPB.newBuilder();
        builder.setId(id);
        if (loadId != null) {
            builder.setLoadIdHi(loadId.getHi());
            builder.setLoadIdLo(loadId.getLo());
        } else {
            builder.setLoadIdHi(loadIdHi);
            builder.setLoadIdLo(loadIdLo);
        }
        if (label != null) {
            builder.setLabel(label);
        }
        builder.setDbId(dbId);
        if (dbName != null) {
            builder.setDbName(dbName);
        }
        builder.setTableId(tableId);
        if (tableName != null) {
            builder.setTableName(tableName);
        }
        if (user != null) {
            builder.setUser(user);
        }
        if (clientIp != null) {
            builder.setClientIp(clientIp);
        }
        if (errorMsg != null) {
            builder.setErrorMsg(errorMsg);
        }
        if (trackingUrl != null) {
            builder.setTrackingUrl(trackingUrl);
        }
        builder.setTimeoutMs(timeoutMs);
        builder.setCreateTimeMs(createTimeMs);
        if (state != null) {
            builder.setState(ProtoEnums.toProto(state, StreamLoadTaskPB.State.class));
        }
        builder.setBeforeLoadTimeMs(beforeLoadTimeMs);
        builder.setStartLoadingTimeMs(startLoadingTimeMs);
        builder.setStartPreparingTimeMs(startPreparingTimeMs);
        builder.setFinishPreparingTimeMs(finishPreparingTimeMs);
        builder.setCommitTimeMs(commitTimeMs);
        builder.setEndTimeMs(endTimeMs);
        builder.setTxnId(txnId);
        builder.setChannelNum(channelNum);
        builder.setPreparedChannelNum(preparedChannelNum);
        builder.setNumRowsNormal(numRowsNormal);
        builder.setNumRowsAbnormal(numRowsAbnormal);
        builder.setNumRowsUnselected(numRowsUnselected);
        builder.setNumLoadBytesTotal(numLoadBytesTotal);
        builder.setReceivedBytes(receivedBytes);
        builder.setWarehouseId(warehouseId);
        if (computeResource != null) {
            builder.setComputeResource(computeResource.toProto());
        }
        builder.setBeginTxnTimeMs(beginTxnTimeMs);
        builder.setPlanTimeMs(planTimeMs);
        builder.setReceiveDataTimeMs(receiveDataTimeMs);
        return builder.build();
    }

    public static StreamLoadTask fromProto(StreamLoadTaskPB pb) {
        Preconditions.checkArgument(!pb.getLabel().isEmpty() && pb.hasState() && pb.getChannelNum() >= 0,
                "Missing label, state or invalid channel count for stream load task %s", pb.getId());
        StreamLoadTask result = new StreamLoadTask();
        result.id = pb.getId();
        result.loadIdHi = pb.getLoadIdHi();
        result.loadIdLo = pb.getLoadIdLo();
        if (pb.hasLabel()) {
            result.label = pb.getLabel();
        }
        result.dbId = pb.getDbId();
        if (pb.hasDbName()) {
            result.dbName = pb.getDbName();
        }
        result.tableId = pb.getTableId();
        if (pb.hasTableName()) {
            result.tableName = pb.getTableName();
        }
        if (pb.hasUser()) {
            result.user = pb.getUser();
        }
        if (pb.hasClientIp()) {
            result.clientIp = pb.getClientIp();
        }
        if (pb.hasErrorMsg()) {
            result.errorMsg = pb.getErrorMsg();
        }
        if (pb.hasTrackingUrl()) {
            result.trackingUrl = pb.getTrackingUrl();
        }
        if (pb.hasTimeoutMs()) {
            result.timeoutMs = pb.getTimeoutMs();
        }
        if (pb.hasCreateTimeMs()) {
            result.createTimeMs = pb.getCreateTimeMs();
        }
        if (pb.hasState()) {
            result.state = ProtoEnums.fromProto(pb.getState(), pb.getStateValue(), State.class, State.CANCELLED);
        }
        if (pb.hasBeforeLoadTimeMs()) {
            result.beforeLoadTimeMs = pb.getBeforeLoadTimeMs();
        }
        if (pb.hasStartLoadingTimeMs()) {
            result.startLoadingTimeMs = pb.getStartLoadingTimeMs();
        }
        if (pb.hasStartPreparingTimeMs()) {
            result.startPreparingTimeMs = pb.getStartPreparingTimeMs();
        }
        if (pb.hasFinishPreparingTimeMs()) {
            result.finishPreparingTimeMs = pb.getFinishPreparingTimeMs();
        }
        if (pb.hasCommitTimeMs()) {
            result.commitTimeMs = pb.getCommitTimeMs();
        }
        if (pb.hasEndTimeMs()) {
            result.endTimeMs = pb.getEndTimeMs();
        }
        if (pb.hasTxnId()) {
            result.txnId = pb.getTxnId();
        }
        if (pb.hasChannelNum()) {
            result.channelNum = pb.getChannelNum();
        }
        if (pb.hasPreparedChannelNum()) {
            result.preparedChannelNum = pb.getPreparedChannelNum();
        }
        if (pb.hasNumRowsNormal()) {
            result.numRowsNormal = pb.getNumRowsNormal();
        }
        if (pb.hasNumRowsAbnormal()) {
            result.numRowsAbnormal = pb.getNumRowsAbnormal();
        }
        if (pb.hasNumRowsUnselected()) {
            result.numRowsUnselected = pb.getNumRowsUnselected();
        }
        if (pb.hasNumLoadBytesTotal()) {
            result.numLoadBytesTotal = pb.getNumLoadBytesTotal();
        }
        if (pb.hasReceivedBytes()) {
            result.receivedBytes = pb.getReceivedBytes();
        }
        if (pb.hasWarehouseId()) {
            result.warehouseId = pb.getWarehouseId();
        }
        if (pb.hasComputeResource()) {
            result.computeResource = ComputeResource.fromProto(pb.getComputeResource());
        }
        if (pb.hasBeginTxnTimeMs()) {
            result.beginTxnTimeMs = pb.getBeginTxnTimeMs();
        }
        if (pb.hasPlanTimeMs()) {
            result.planTimeMs = pb.getPlanTimeMs();
        }
        if (pb.hasReceiveDataTimeMs()) {
            result.receiveDataTimeMs = pb.getReceiveDataTimeMs();
        }
        result.loadId = new TUniqueId(result.loadIdHi, result.loadIdLo);
        result.init();
        return result;
    }
}
