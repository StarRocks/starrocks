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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/transaction/TransactionState.java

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

package com.starrocks.transaction;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Replica.ReplicaState;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.TraceManager;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonPreProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.LoadJobSourceTypePB;
import com.starrocks.persist.proto.LoadedTableIndexesPB;
import com.starrocks.persist.proto.TransactionLoadIdPB;
import com.starrocks.persist.proto.TransactionLoadIdsPB;
import com.starrocks.persist.proto.TransactionStatePB;
import com.starrocks.persist.proto.TxnCoordinatorPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.FrontendOptions;
import com.starrocks.system.Backend;
import com.starrocks.task.PublishVersionTask;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TPartitionVersionInfo;
import com.starrocks.thrift.TTabletLocation;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.cngroup.ComputeResource;
import io.opentelemetry.api.trace.Span;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.validation.constraints.NotNull;

public class TransactionState implements Writable, GsonPreProcessable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(TransactionState.class);

    // compare the TransactionState by txn id, desc
    public static class TxnStateComparator implements Comparator<TransactionState> {
        @Override
        public int compare(TransactionState t1, TransactionState t2) {
            return Long.compare(t2.getTransactionId(), t1.getTransactionId());
        }
    }

    public static final TxnStateComparator TXN_ID_COMPARATOR = new TxnStateComparator();

    public enum LoadJobSourceType {
        // The second argument marks whether the source type is a loading transaction, which is used to decide
        // combined txn log support. When adding a new type, set it explicitly so the classification is not missed.
        // NOTE: if a new type is a *system/internal* txn (not a user data write), also add it to
        // TransactionState.NON_USER_WRITE_SOURCE_TYPES (see isUserWriteSource()) so it does not advance
        // a partition's lastUpdateTime.
        FRONTEND(1, false),                    // old dpp load, mini load, insert stmt(not streaming type) use this type
        BACKEND_STREAMING(2, true),            // streaming load use this type
        INSERT_STREAMING(3, true),             // insert stmt (streaming type) use this type
        ROUTINE_LOAD_TASK(4, true),            // routine load task use this type
        BATCH_LOAD_JOB(5, true),               // load job v2 for broker load
        DELETE(6, false),                      // synchronization delete job use this type
        LAKE_COMPACTION(7, false),             // compaction of LakeTable
        FRONTEND_STREAMING(8, true),           // FE streaming load use this type
        MV_REFRESH(9, false),                  // Refresh MV
        REPLICATION(10, false),                // Replication
        BYPASS_WRITE(11, false),               // Bypass BE, and write data file directly
        MULTI_STATEMENT_STREAMING(12, false),  // multi statement streaming load
        SHADOW_REWRITE(13, false);             // shadow-index rewrite phase of a range-dist key schema change

        private final int flag;
        private final boolean loadingTransaction;

        LoadJobSourceType(int flag, boolean loadingTransaction) {
            this.flag = flag;
            this.loadingTransaction = loadingTransaction;
        }

        public int value() {
            return flag;
        }

        public static LoadJobSourceType valueOf(int flag) {
            return Arrays.stream(values())
                    .filter(sourceType -> sourceType.flag == flag)
                    .findFirst()
                    .orElse(null);
        }

        public int getFlag() {
            return flag;
        }

        public boolean isLoadingTransaction() {
            return loadingTransaction;
        }
    }

    public enum TxnPrepareMode {
        // PREPARED is only an in-memory transition inside a one-phase commit.
        INTERNAL_ONE_PHASE,
        // PREPARED is an explicit, persisted transaction state controlled by the client.
        EXPLICIT_TWO_PHASE
    }

    public enum TxnSourceType {
        FE(1),
        BE(2);

        public int value() {
            return flag;
        }

        private final int flag;

        TxnSourceType(int flag) {
            this.flag = flag;
        }

        public static TxnSourceType valueOf(int flag) {
            switch (flag) {
                case 1:
                    return FE;
                case 2:
                    return BE;
                default:
                    return null;
            }
        }
    }

    public static class TxnCoordinator {
        @SerializedName("st")
        public TxnSourceType sourceType;
        @SerializedName("ip")
        public String ip;
        // The id of the coordinator backend. Only valid if sourceType is BE.
        // Currently, it's only used to record which backend to redirect for
        // transaction stream load when the transaction is still in PREPARE.
        // Do not persist it as the PREPARE transaction also does not persist,
        // and it will not be used after the transaction is prepared, committed
        // or aborted. We can not do redirection based on 'ip' because there may
        // be multiple backends on the same physical node, so the ip is not unique
        // among backends, but backend id is unique.
        private long backendId = -1;
        // The process of the coordinator backend, a random id that the backend draws at startup. Only set if
        // sourceType is BE and the backend sends it. It tells the transactions that a process left behind when it
        // restarted. Not persisted, like backendId.
        private TUniqueId processUid;

        public TxnCoordinator() {
        }

        public TxnCoordinator(TxnSourceType sourceType, String ip) {
            this.sourceType = sourceType;
            this.ip = ip;
        }

        public static TxnCoordinator fromThisFE() {
            return new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE,
                    FrontendOptions.getLocalHostAddress());
        }

        public static TxnCoordinator fromBackend(String ip, long backendId) {
            return fromBackend(ip, backendId, null);
        }

        public static TxnCoordinator fromBackend(String ip, long backendId, TUniqueId processUid) {
            TxnCoordinator coordinator = new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.BE, ip);
            coordinator.backendId = backendId;
            coordinator.processUid = processUid;
            return coordinator;
        }

        public long getBackendId() {
            return backendId;
        }

        public TUniqueId getProcessUid() {
            return processUid;
        }

        @Override
        public String toString() {
            return sourceType.toString() + ": " + ip;
        }

        public TxnCoordinatorPB toProto() {
            TxnCoordinatorPB.Builder builder = TxnCoordinatorPB.newBuilder();
            if (sourceType != null) {
                builder.setSourceType(ProtoEnums.toProto(sourceType, TxnCoordinatorPB.TxnSourceType.class));
            }
            if (ip != null) {
                builder.setIp(ip);
            }
            return builder.build();
        }

        public static TxnCoordinator fromProto(TxnCoordinatorPB pb) {
            TxnCoordinator value = new TxnCoordinator();
            if (pb.hasSourceType()) {
                value.sourceType = ProtoEnums.fromProto(pb.getSourceType(), pb.getSourceTypeValue(),
                        TxnSourceType.class, value.sourceType);
            }
            if (pb.hasIp()) {
                value.ip = pb.getIp();
            }
            return value;
        }
    }

    // The persisted form of a load id. A TUniqueId cannot be persisted as is: it is a Thrift struct whose fields
    // carry no @SerializedName, so GSON writes it as {} and reads it back as 0-0.
    private static class LoadId {
        @SerializedName("hi")
        private long hi;
        @SerializedName("lo")
        private long lo;

        LoadId(long hi, long lo) {
            this.hi = hi;
            this.lo = lo;
        }

        TUniqueId toThrift() {
            return new TUniqueId(hi, lo);
        }

        // A load id read from the {} that FEs persisted before LoadId existed. No load generates 0-0.
        boolean isLost() {
            return hi == 0 && lo == 0;
        }
    }

    // Transaction source types that are NOT a user data write (compaction / replication / shadow-rewrite):
    // they bump the visible version but must NOT advance a partition's lastUpdateTime. See isUserWriteSource().
    private static final EnumSet<LoadJobSourceType> NON_USER_WRITE_SOURCE_TYPES =
            EnumSet.of(LoadJobSourceType.LAKE_COMPACTION, LoadJobSourceType.REPLICATION, LoadJobSourceType.SHADOW_REWRITE);

    @SerializedName("dd")
    private long dbId;
    @SerializedName("tl")
    private List<Long> tableIdList;
    @SerializedName("tx")
    private long transactionId;
    @SerializedName("lb")
    private String label;
    // requestId is used to judge whether a begin request is an internal retry request.
    // no need to persist it.
    private TUniqueId requestId;
    @SerializedName("ci")
    private final Map<Long, TableCommitInfo> idToTableCommitInfos;
    // coordinator is show who begin this txn (FE, or one of BE, etc...)
    @SerializedName("tc")
    private TxnCoordinator txnCoordinator;
    @SerializedName("ts")
    private TransactionStatus transactionStatus;
    @SerializedName("st")
    private LoadJobSourceType sourceType;
    @SerializedName("pt")
    private long prepareTime;
    @SerializedName("pet")
    private long preparedTime;
    @SerializedName("ct")
    private long commitTime;
    @SerializedName("ft")
    private long finishTime;
    @SerializedName("rs")
    private String reason = "";

    // Temporary diagnostics shown while a transaction is still running. This field is deliberately
    // neither persisted nor copied by the COW constructor, so a successful state transition cannot
    // retain a stale retry message.
    private String temporaryReason = "";
    @SerializedName("gtid")
    private long globalTransactionId;

    // whether this txn is finished using new mechanism
    // this field needs to be persisted, so we shared the serialization field with `reason`.
    // `reason` is only used when txn is aborted, so it's ok to reuse the space for visible txns.
    @SerializedName("nf")
    private boolean newFinish = false;
    @SerializedName("fs")
    private TxnFinishState finishState;

    // error replica ids
    @SerializedName("er")
    private Set<Long> errorReplicas;

    private Set<TabletCommitInfo> tabletCommitInfos = null;

    // tabletCommitInfos is not persistent because it is very large, and it is null in follower FE.
    // 'OlapTableTxnLogApplier.applyVisibleLog' uses tabletCommitInfos to check whether replica need update version.
    // null tabletCommitInfos will cause follower wrong version update, and query failed from follower
    // with version not found error.
    // so add persistent unknownReplicas to fix this issue, unknownReplicas is much less than tabletCommitInfos.
    // unknownReplicas = total replicas - tabletCommitInfos - errorReplicas
    @SerializedName("ur")
    private Set<Long> unknownReplicas;

    @SerializedName("ctl")
    private boolean useCombinedTxnLog;

    // Admin-issued "no-op publish" flag. Set by ADMIN SKIP COMMITTED TRANSACTION
    // when a COMMITTED txn is stuck in publish. When true, PublishVersionDaemon
    // propagates this flag into the publish RPC's TxnInfoPB.no_op_publish so BE
    // bypasses txn-log loading and apply for this txn; the publish still writes a
    // new tablet metadata file (so partition visible version advances) but it
    // carries no data contribution from this txn.
    @SerializedName("nop")
    private boolean isNoOpPublish = false;

    @SerializedName("npr")
    private String noOpPublishReason = "";

    // The load id of every statement of an explicit transaction (BEGIN ... COMMIT). On a shared-data table each
    // statement writes its own txn logs, named after its load id, so the FE that publishes the transaction after
    // a restart or a leader change needs them from the journal. FEs before LoadId wrote them under "loadIds" as
    // {}; those read back as lost load ids, and the BE fails the publish instead of applying no statement.
    @SerializedName(value = "lids", alternate = {"loadIds"})
    private List<LoadId> loadIds;

    private final CountDownLatch latch;

    // these states need not be serialized
    private final Map<Long, PublishVersionTask> publishVersionTasks; // Only for OlapTable
    private boolean hasSendTask;
    // Start of the latest publish attempt, see updateSendTaskTime().
    private long publishVersionTime = -1;
    // When the first publish request carrying this txn went out, see recordPublishRequestSentTime().
    private long publishRequestSentTime = -1;
    private long publishVersionFinishTime = -1;
    // The time when canTxnFinish() first returns true. -1 means unset.
    private volatile long readyToFinishTime = -1;

    // The time of first commit attempt, i.e, the end time when ingestion write is completed.
    // Measured in milliseconds since epoch.
    // -1 means this field is unset.
    //
    // Protected by database lock.
    //
    // NOTE: This field is only used in shared data mode.
    private long writeEndTimeMs = -1;

    // The duration of the ingestion data write operation in milliseconds.
    // This field is normally set automatically during commit based on
    // writeEndTime and prepareTime. However, for cases like broker load
    // with scheduling delays and concurrent ingestion, the auto calculated
    // value may have large error compared to actual data write duration.
    // In these cases, the upper ingestion job should set this field manually
    // before commit.
    //
    // Protected by database lock.
    //
    // NOTE: This field is only used in shared data mode.
    private long writeDurationMs = -1;

    // The minimum time allowed to commit the transaction.
    // Measured in milliseconds since epoch.
    //
    // Protected by database lock.
    //
    // NOTE: This field is only used in shared data mode.
    private long allowCommitTimeMs = -1;

    //This is for compatibility and is not deleted. callbackIdList will be used later. can be deleted at 3.6
    @Deprecated
    @SerializedName("cb")
    private long callbackId = -1;

    @SerializedName("cbl")
    private List<Long> callbackIdList;

    @SerializedName("to")
    private long timeoutMs = Config.stream_load_default_timeout_second * 1000L;

    // The default timeout value (in milliseconds) for a transaction in the PREPARED state.
    // A value of -1 indicates that the actual timeout will be determined dynamically at
    // runtime by Config.prepared_transaction_default_timeout_second.
    public static final long DEFAULT_PREPARED_TIMEOUT_MS = -1;

    // The timeout (in milliseconds) that a transaction can remain in the PREPARED state
    // before it must be either COMMITTED or ABORTED. This value is lazily set when the
    // transaction transitions to the PREPARED state.
    @SerializedName("pto")
    private long preparedTimeoutMs = DEFAULT_PREPARED_TIMEOUT_MS;

    // This mode is not persisted because INTERNAL_ONE_PHASE PREPARED state is not written to the edit log,
    // while a recovered PREPARED state is always an explicit two-phase transaction.
    private TxnPrepareMode txnPrepareMode = TxnPrepareMode.EXPLICIT_TWO_PHASE;

    // optional
    @SerializedName("ta")
    private TxnCommitAttachment txnCommitAttachment;

    @SerializedName("wid")
    private long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;

    // persistent
    @SerializedName("wcr")
    private ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;

    // this map should be set when load execution begin, so that when the txn commit, it will know
    // which tables, physical partitions and materialized indexes it loaded.
    // tbl id -> (physical partition id -> (index ids))
    @SerializedName("ltpi")
    private final Map<Long, Map<Long, List<Long>>> loadedTblPartitionIndexes;

    // record some error msgs during the transaction operation.
    // this msg will be shown in show proc "/transactions/dbId/";
    // no need to persist.
    private String errMsg = "";

    // Tablets that the commit skipped because their physical partition no longer existed, reported under the
    // TXN_ROWS_DROPPED marker only once the transaction is committed, see TxnStateLogUtils.
    // table id -> (physical partition id -> tablet ids). Not persisted, the report is best effort.
    // Tablets the FE could not resolve at all are kept under table id -1 and physical partition id -1.
    private Map<Long, Map<Long, List<Long>>> ignoredTablets = Maps.newHashMap();

    private long lastErrTimeMs = 0;

    // used for PublishDaemon to check whether this txn can be published
    // not persisted, so need to rebuilt if FE restarts
    private volatile TransactionChecker finishChecker = null;

    private Span txnSpan = null;
    private String traceParent = null;

    // For a transaction, we need to ensure that different clients obtain consistent partition information,
    // to avoid inconsistencies caused by replica migration and other operations during the transaction process.
    // Therefore, a snapshot of this information is maintained here.
    private Map<Long, ConcurrentMap<String, TOlapTablePartition>> tableToPartitionNameToTPartition = Maps.newConcurrentMap();
    private ConcurrentMap<Long, TTabletLocation> tabletIdToTTabletLocation = Maps.newConcurrentMap();
    // Multi-node write (TOlapTableSink.enable_multi_node_write): per TABLE, how many compute nodes
    // the planner resolved for one of its tablets. Absent -- or 1, OlapTableSink.NO_MULTI_NODE_WRITE
    // -- means one node per tablet, the behaviour that existed before that feature.
    //
    // A partition that automatic partitioning creates DURING the load is not in the plan, so its
    // tablets get their node lists from FrontendServiceImpl.buildCreatePartitionResponse instead of
    // from OlapTableSink.createLocation. This is how the plan's decision reaches that path, so a
    // runtime-created partition spreads the same way the planned ones did. A sub-partition that
    // automatic bucketing adds during the load (FrontendServiceImpl.updateImmutablePartitionInternal)
    // reads it the same way.
    //
    // Keyed by table id, like tableToPartitionNameToTPartition above, because the decision is
    // per table and one transaction can carry several: a multi-table Broker Load builds one
    // LoadLoadingTask per table, all on this txn id, and plans every one of them before any runs.
    // Every input is per table -- isFileBundling(), canUseColocateMVIndex(), and the estimated size
    // the width is derived from (LoadPlanner.setEstimatedWriteBytes, that table's own file bytes).
    // A single scalar here would let an eligible table's width decide an ineligible table's sink,
    // whichever order they happened to be planned in.
    //
    // Written only when that table's sink also set enable_multi_node_write, and that ordering is the
    // point: without the flag BE reads a tablet's node list as a REPLICA set and writes every row to
    // every node in it. A width > 1 for a table therefore always means the flag went out with it.
    //
    // Not persisted, like tabletIdToTTabletLocation: it describes the statement in flight.
    private final ConcurrentMap<Long, Integer> tableToMultiNodeWriteWidth = Maps.newConcurrentMap();

    private Map<Long, List<String>> tableToCreatedPartitionNames = Maps.newHashMap();
    private AtomicBoolean isCreatePartitionFailed = new AtomicBoolean(false);

    private final ReentrantReadWriteLock txnLock;

    public void writeLock() {
        txnLock.writeLock().lock();
    }

    public void writeUnlock() {
        txnLock.writeLock().unlock();
    }

    public void readLock() {
        txnLock.readLock().lock();
    }

    public void readUnlock() {
        txnLock.readLock().unlock();
    }

    public TransactionState() {
        this.dbId = -1;
        this.tableIdList = Lists.newArrayList();
        this.transactionId = -1;
        this.label = "";
        this.idToTableCommitInfos = Maps.newHashMap();
        this.txnCoordinator = new TxnCoordinator(TxnSourceType.FE, "127.0.0.1"); // mocked, to avoid NPE
        this.transactionStatus = TransactionStatus.PREPARE;
        this.sourceType = LoadJobSourceType.FRONTEND;
        this.prepareTime = -1;
        this.commitTime = -1;
        this.finishTime = -1;
        this.reason = "";
        this.errorReplicas = Sets.newHashSet();
        this.unknownReplicas = Sets.newHashSet();
        this.publishVersionTasks = Maps.newHashMap();
        this.hasSendTask = false;
        this.latch = new CountDownLatch(1);
        this.loadedTblPartitionIndexes = Maps.newHashMap();
        this.txnSpan = TraceManager.startNoopSpan();
        this.traceParent = TraceManager.toTraceParent(txnSpan.getSpanContext());

        this.callbackIdList = Lists.newArrayList();
        this.txnLock = new ReentrantReadWriteLock(true);
    }

    public TransactionState(long dbId, List<Long> tableIdList, long transactionId, String label, TUniqueId requestId,
                            LoadJobSourceType sourceType, TxnCoordinator txnCoordinator, long callbackId,
                            long timeoutMs) {
        this.dbId = dbId;
        this.tableIdList = (tableIdList == null ? Lists.newArrayList() : tableIdList);
        this.transactionId = transactionId;
        this.label = label;
        this.requestId = requestId;
        this.idToTableCommitInfos = Maps.newHashMap();
        this.txnCoordinator = txnCoordinator;
        this.transactionStatus = TransactionStatus.PREPARE;
        this.sourceType = sourceType;
        this.prepareTime = -1;
        this.commitTime = -1;
        this.finishTime = -1;
        this.reason = "";
        this.errorReplicas = Sets.newHashSet();
        this.unknownReplicas = Sets.newHashSet();
        this.publishVersionTasks = Maps.newHashMap();
        this.hasSendTask = false;
        this.latch = new CountDownLatch(1);
        this.loadedTblPartitionIndexes = Maps.newHashMap();
        this.callbackIdList = Lists.newArrayList(callbackId);

        this.timeoutMs = timeoutMs;
        this.txnSpan = TraceManager.startSpan("txn");
        txnSpan.setAttribute("txn_id", transactionId);
        txnSpan.setAttribute("label", label);
        this.traceParent = TraceManager.toTraceParent(txnSpan.getSpanContext());
        this.txnLock = new ReentrantReadWriteLock(true);
    }

    public TransactionState(long transactionId,
                            String label,
                            TUniqueId requestId,
                            LoadJobSourceType sourceType,
                            TxnCoordinator txnCoordinator,
                            long timeoutMs) {
        this.tableIdList = Lists.newArrayList();
        this.transactionId = transactionId;
        this.label = label;
        this.requestId = requestId;
        this.idToTableCommitInfos = Maps.newHashMap();
        this.txnCoordinator = txnCoordinator;
        this.transactionStatus = TransactionStatus.PREPARE;
        this.sourceType = sourceType;
        this.prepareTime = -1;
        this.commitTime = -1;
        this.finishTime = -1;
        this.reason = "";
        this.errorReplicas = Sets.newHashSet();
        this.unknownReplicas = Sets.newHashSet();
        this.publishVersionTasks = Maps.newHashMap();
        this.hasSendTask = false;
        this.latch = new CountDownLatch(1);
        this.loadedTblPartitionIndexes = Maps.newHashMap();
        this.callbackIdList = Lists.newArrayList();

        this.timeoutMs = timeoutMs;
        this.txnSpan = TraceManager.startSpan("txn");
        txnSpan.setAttribute("txn_id", transactionId);
        txnSpan.setAttribute("label", label);
        this.traceParent = TraceManager.toTraceParent(txnSpan.getSpanContext());
        this.txnLock = new ReentrantReadWriteLock(true);
    }

    public TransactionState(TransactionState txnState) {
        this.dbId = txnState.dbId;
        this.tableIdList = txnState.tableIdList;
        this.transactionId = txnState.transactionId;
        this.label = txnState.label;
        this.requestId = txnState.requestId;
        this.idToTableCommitInfos = deepCopyIdToTableCommitInfos(txnState.idToTableCommitInfos);
        this.txnCoordinator = txnState.txnCoordinator;
        this.transactionStatus = txnState.transactionStatus;
        this.sourceType = txnState.sourceType;
        this.prepareTime = txnState.prepareTime;
        this.preparedTime = txnState.preparedTime;
        this.commitTime = txnState.commitTime;
        this.finishTime = txnState.finishTime;
        this.reason = txnState.reason;
        this.globalTransactionId = txnState.globalTransactionId;
        this.newFinish = txnState.newFinish;
        this.finishState = txnState.finishState;
        this.errorReplicas = txnState.errorReplicas;
        this.tabletCommitInfos = txnState.tabletCommitInfos;
        this.unknownReplicas = txnState.unknownReplicas;
        this.useCombinedTxnLog = txnState.useCombinedTxnLog;
        this.isNoOpPublish = txnState.isNoOpPublish;
        this.noOpPublishReason = txnState.noOpPublishReason;
        this.loadIds = txnState.loadIds;
        this.latch = txnState.latch;
        this.publishVersionTasks = txnState.publishVersionTasks;
        this.hasSendTask = txnState.hasSendTask;
        this.publishVersionTime = txnState.publishVersionTime;
        this.publishRequestSentTime = txnState.publishRequestSentTime;
        this.publishVersionFinishTime = txnState.publishVersionFinishTime;
        this.writeEndTimeMs = txnState.writeEndTimeMs;
        this.writeDurationMs = txnState.writeDurationMs;
        this.allowCommitTimeMs = txnState.allowCommitTimeMs;
        this.callbackId = txnState.callbackId;
        this.callbackIdList = txnState.callbackIdList;
        this.timeoutMs = txnState.timeoutMs;
        this.preparedTimeoutMs = txnState.preparedTimeoutMs;
        this.txnPrepareMode = txnState.txnPrepareMode;
        this.txnCommitAttachment = txnState.txnCommitAttachment;
        this.warehouseId = txnState.warehouseId;
        this.computeResource = txnState.computeResource;
        this.loadedTblPartitionIndexes = txnState.loadedTblPartitionIndexes;
        this.errMsg = txnState.errMsg;
        this.ignoredTablets = Maps.newHashMap(txnState.getIgnoredTablets());
        this.lastErrTimeMs = txnState.lastErrTimeMs;
        this.finishChecker = txnState.finishChecker;
        this.txnSpan = txnState.txnSpan;
        this.traceParent = txnState.traceParent;
        this.tableToPartitionNameToTPartition = txnState.tableToPartitionNameToTPartition;
        this.tabletIdToTTabletLocation = txnState.tabletIdToTTabletLocation;
        this.tableToMultiNodeWriteWidth.putAll(txnState.tableToMultiNodeWriteWidth);
        this.tableToCreatedPartitionNames = txnState.tableToCreatedPartitionNames;
        this.isCreatePartitionFailed = txnState.isCreatePartitionFailed;
        this.txnLock = txnState.txnLock;
    }

    private Map<Long, TableCommitInfo> deepCopyIdToTableCommitInfos(Map<Long, TableCommitInfo> tableCommitInfos) {
        Map<Long, TableCommitInfo> copiedTableCommitInfos = Maps.newHashMap();
        if (tableCommitInfos == null) {
            return copiedTableCommitInfos;
        }

        for (Map.Entry<Long, TableCommitInfo> tableCommitInfoEntry : tableCommitInfos.entrySet()) {
            copiedTableCommitInfos.put(tableCommitInfoEntry.getKey(),
                    tableCommitInfoEntry.getValue() == null ? null : new TableCommitInfo(tableCommitInfoEntry.getValue()));
        }
        return copiedTableCommitInfos;
    }

    public void addCallbackId(long callbackId) {
        this.callbackIdList.add(callbackId);
    }

    public void setErrorReplicas(Set<Long> newErrorReplicas) {
        this.errorReplicas = newErrorReplicas;
    }

    public void addUnknownReplica(long replicaId) {
        unknownReplicas.add(replicaId);
    }

    public boolean isRunning() {
        return transactionStatus == TransactionStatus.PREPARE || transactionStatus == TransactionStatus.PREPARED ||
                transactionStatus == TransactionStatus.COMMITTED;
    }

    public Set<TabletCommitInfo> getTabletCommitInfos() {
        return tabletCommitInfos;
    }

    public void setTabletCommitInfos(List<TabletCommitInfo> infos) {
        if (this.tabletCommitInfos == null) {
            this.tabletCommitInfos = Sets.newHashSet();
        }

        this.tabletCommitInfos.addAll(infos);
    }

    // Not skip check replica version
    // 1. replica state is not normal and clone
    // 2. replica is in tabletCommitInfos in leader (or not in errorReplicas and unknownReplicas in follower)
    // 3. replica current version >= commit version
    public boolean checkReplicaNeedSkip(Tablet tablet, Replica replica, PartitionCommitInfo partitionCommitInfo) {
        ReplicaState state = replica.getState();
        if (state != ReplicaState.NORMAL && state != ReplicaState.CLONE) {
            // Not skip check when replica is ALTER or SCHEMA CHANGE.
            // Should not return false if the state is CLONE, because lastSuccessVersion will be updated incorrectly
            // in 'OlapTableTxnLogApplier.applyVisibleLog'.
            if (LOG.isDebugEnabled()) {
                Backend backend =
                        GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(replica.getBackendId());
                LOG.debug("skip replica version check because tablet {} backend {} is in state {}",
                        tablet.getId(), backend != null ? backend.toString() : "", state);
            }
            return false;
        }

        boolean isContain = tabletCommitInfosContainsReplica(tablet.getId(), replica.getBackendId(), replica.getId());
        if (isContain) {
            return false;
        }

        // In order for the transaction to complete in time for this scenario: the server machine is not recovered.
        // 1. Transaction TA writes to a two-replicas tablet and enters the committed state.
        //    The tablet's replicas are replicaA, replicaB.
        // 2. replicaA, replicaB generate tasks: PublishVersionTaskA, PublishVersionTaskB.
        //    PublishVersionTaskA/PublishVersionTaskB successfully submitted to the beA/beB via RPC.
        // 3. The machine where beB is located hangs and is not recoverable.
        //   Therefore PublishVersionTaskA is finished,PublishVersionTaskB is unfinished.
        // 4. FE clone replicaC from replicaA, BE report replicaC info.
        //    So transactions must rely on replicaA and replicaC to accomplish visible state.
        if (replica.getVersion() >= partitionCommitInfo.getVersion()) {
            return false;
        }

        return true;
    }

    public void resetTabletCommitInfos() {
        // With a high streamload frequency and too many tablets involved,
        // TabletCommitInfos will take up too much memory.
        tabletCommitInfos = null;
    }

    public boolean tabletCommitInfosContainsReplica(long tabletId, long backendId, long replicaId) {
        if (tabletCommitInfos != null) {
            return tabletCommitInfos.contains(new TabletCommitInfo(tabletId, backendId));
        } else {
            // tabletCommitInfos is not persistent and is null in follower fe
            return !errorReplicas.contains(replicaId) && !unknownReplicas.contains(replicaId);
        }
    }

    // Only for OlapTable
    public void addPublishVersionTask(Long backendId, PublishVersionTask task) {
        this.publishVersionTasks.put(backendId, task);
    }

    // A lake publish sets it right before a request goes out, once per partition, so it leaves publishVersionTime,
    // the start of the attempt stamped by updateSendTaskTime(), alone.
    public void setHasSendTask(boolean hasSendTask) {
        this.hasSendTask = hasSendTask;
    }

    // Called when a publish request carrying this txn goes out; only the first call records the time.
    public void recordPublishRequestSentTime() {
        if (publishRequestSentTime == -1) {
            publishRequestSentTime = System.currentTimeMillis();
        }
    }

    public void updateSendTaskTime() {
        this.publishVersionTime = System.currentTimeMillis();
    }

    public void updatePublishTaskFinishTime() {
        this.publishVersionFinishTime = System.currentTimeMillis();
    }

    public long getPublishRequestSentTime() {
        return publishRequestSentTime;
    }

    public long getPublishVersionTime() {
        return this.publishVersionTime;
    }

    public long getPublishVersionFinishTime() {
        return this.publishVersionFinishTime;
    }

    public long getReadyToFinishTime() {
        return this.readyToFinishTime;
    }

    public void setReadyToFinishTimeIfUnset() {
        setReadyToFinishTimeIfUnset(System.currentTimeMillis());
    }

    /**
     * Sets readyToFinishTime to the given {@code timestamp} if it has not been set yet.
     * Use this overload when the logical "ready" moment already has a known timestamp
     * (e.g. {@code publishVersionFinishTime}) to avoid capturing the current daemon-loop
     * iteration time, which would inflate publishCanFinishLatencyMs.
     */
    public void setReadyToFinishTimeIfUnset(long timestamp) {
        if (this.readyToFinishTime == -1) {
            this.readyToFinishTime = timestamp;
        }
    }

    public boolean hasSendTask() {
        return this.hasSendTask;
    }

    public TUniqueId getRequestId() {
        return requestId;
    }

    public long getTransactionId() {
        return transactionId;
    }

    public long getGlobalTransactionId() {
        return globalTransactionId;
    }

    public String getLabel() {
        return this.label;
    }

    public TxnCoordinator getCoordinator() {
        return txnCoordinator;
    }

    public TransactionStatus getTransactionStatus() {
        return transactionStatus;
    }

    public long getPrepareTime() {
        return prepareTime;
    }

    public long getCommitTime() {
        return commitTime;
    }

    public long getFinishTime() {
        return finishTime;
    }

    public String getReason() {
        return Strings.isNullOrEmpty(temporaryReason) ? reason : temporaryReason;
    }

    public TxnCommitAttachment getTxnCommitAttachment() {
        return txnCommitAttachment;
    }

    public List<Long> getCallbackId() {
        if (this.callbackIdList == null || this.callbackIdList.isEmpty()) {
            return Lists.newArrayList(callbackId);
        } else {
            return Lists.newArrayList(this.callbackIdList);
        }
    }

    public long getTimeoutMs() {
        return timeoutMs;
    }

    public long getTimeoutDeadlineMs() {
        if (transactionStatus == TransactionStatus.PREPARE) {
            return prepareTime + timeoutMs;
        }
        if (transactionStatus == TransactionStatus.PREPARED) {
            if (txnPrepareMode == TxnPrepareMode.INTERNAL_ONE_PHASE) {
                return prepareTime + timeoutMs;
            }
            return preparedTime + getPreparedTimeoutMs();
        }
        return Long.MAX_VALUE;
    }

    public long getWarehouseId() {
        return warehouseId;
    }

    public void setComputeResource(ComputeResource computeResource) {
        this.warehouseId = computeResource.getWarehouseId();
        this.computeResource = computeResource;
    }

    public ComputeResource getComputeResource() {
        return computeResource;
    }

    public void setTransactionStatus(TransactionStatus transactionStatus) {
        // status changed
        this.transactionStatus = transactionStatus;

        // after status changed
        if (transactionStatus == TransactionStatus.VISIBLE) {
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_TXN_SUCCESS.increase(1L);
            }
            txnSpan.addEvent("set_visible");
            txnSpan.end();
        } else if (transactionStatus == TransactionStatus.ABORTED) {
            if (MetricRepo.hasInit) {
                MetricRepo.COUNTER_TXN_FAILED.increase(1L);
            }
            txnSpan.setAttribute("state", "aborted");
            txnSpan.end();
        } else if (transactionStatus == TransactionStatus.COMMITTED) {
            txnSpan.addEvent("set_committed");
        }
    }

    public void notifyVisible() {
        // To avoid the method not having to be called repeatedly or in advance,
        // the following trigger conditions have been added
        // 1. the transactionStatus status must be VISIBLE
        // 2. this.latch.countDown(); has not been called before
        // 3. this.latch can not be null
        if (transactionStatus == TransactionStatus.VISIBLE && this.latch != null && this.latch.getCount() != 0) {
            this.latch.countDown();
        }
    }

    /**
     * Calls the before method of each callback of this transaction for the status it is changing to, and returns the
     * callbacks whose before method returned. A change to COMMITTED or ABORTED ends on these objects, through
     * {@link #afterStateTransform(List, TransactionStatus, String)} or {@link #abandonStateTransform}, rather than on
     * what the registry holds by then: a callback can leave the registry while the status changes, as a routine load
     * job stopped by another thread does. When a before method of such a change throws, the callbacks prepared before
     * it are told that the change is abandoned.
     */
    public List<TxnStateChangeCallback> beforeStateTransform(TransactionStatus transactionStatus)
            throws TransactionException {
        List<TxnStateChangeCallback> preparedCallbacks = new ArrayList<>();
        boolean allPrepared = false;
        try {
            for (Long callbackId : getCallbackId()) {
                TxnStateChangeCallback callback = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                        .getCallbackFactory().getCallback(callbackId);
                // before status changed
                if (callback != null) {
                    switch (transactionStatus) {
                        case ABORTED:
                            callback.beforeAborted(this);
                            break;
                        case COMMITTED:
                            callback.beforeCommitted(this);
                            break;
                        case PREPARED:
                            callback.beforePrepared(this);
                            break;
                        default:
                            break;
                    }
                    preparedCallbacks.add(callback);
                } else if (callbackId > 0) {
                    if (Objects.requireNonNull(transactionStatus) == TransactionStatus.COMMITTED
                            && this.sourceType != LoadJobSourceType.BACKEND_STREAMING) {
                        // BACKEND_STREAMING allows callback to be null
                        // Maybe listener has been deleted. The txn need to be aborted later.
                        throw new TransactionException(
                                "Failed to commit txn when callback " + callbackId + "could not be found");
                    }
                }
            }
            allPrepared = true;
        } finally {
            if (!allPrepared && !preparedCallbacks.isEmpty()
                    && (transactionStatus == TransactionStatus.COMMITTED
                    || transactionStatus == TransactionStatus.ABORTED)) {
                abandonStateTransform(preparedCallbacks, transactionStatus);
            }
        }
        return preparedCallbacks;
    }

    /**
     * Ends a change to COMMITTED or ABORTED on the callbacks that {@link #beforeStateTransform} returned for it. A
     * callback still registered gets its after method. One that left the registry or was replaced in it meanwhile gets
     * onStateTransformAbandoned instead: its after method would act on an object no longer in use, while what its
     * before method kept must still be released. A callback that was registered only after beforeStateTransform looked
     * for it, as a stream load task can be while its transaction is rolled back, gets its after method, as it did
     * when the callbacks were looked up by id. A failing callback does not keep the later ones from being called; the
     * first failure is thrown once all of them ran.
     */
    public void afterStateTransform(List<TxnStateChangeCallback> callbacks, TransactionStatus transactionStatus,
                                    String txnStatusChangeReason) throws StarRocksException {
        TxnStateCallbackFactory registry = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                .getCallbackFactory();
        List<TxnStateChangeCallback> notifiedCallbacks = new ArrayList<>();
        Set<Long> preparedCallbackIds = Sets.newHashSet();
        for (TxnStateChangeCallback callback : callbacks) {
            preparedCallbackIds.add(callback.getId());
            if (registry.getCallback(callback.getId()) == callback) {
                notifiedCallbacks.add(callback);
            } else {
                LOG.info("callback {} left the registry while transaction {} changed to {}",
                        callback.getId(), transactionId, transactionStatus);
                notifyAbandoned(callback, transactionStatus);
            }
        }
        for (Long callbackId : getCallbackId()) {
            if (!preparedCallbackIds.contains(callbackId)) {
                TxnStateChangeCallback lateCallback = registry.getCallback(callbackId);
                if (lateCallback != null) {
                    notifiedCallbacks.add(lateCallback);
                }
            }
        }
        Throwable firstFailure = null;
        for (TxnStateChangeCallback callback : notifiedCallbacks) {
            try {
                if (transactionStatus == TransactionStatus.COMMITTED) {
                    callback.afterCommitted(this);
                } else if (transactionStatus == TransactionStatus.ABORTED) {
                    callback.afterAborted(this, txnStatusChangeReason);
                }
            } catch (Throwable t) {
                if (firstFailure == null) {
                    firstFailure = t;
                } else if (t != firstFailure) {
                    firstFailure.addSuppressed(t);
                }
            }
        }
        if (firstFailure != null) {
            Throwables.throwIfInstanceOf(firstFailure, StarRocksException.class);
            Throwables.throwIfUnchecked(firstFailure);
            throw new IllegalStateException(firstFailure);
        }
    }

    // Calls the after method of each callback registered now: for PREPARED, where no callback keeps anything from its
    // before method, and for VISIBLE, which has no before step.
    public void afterStateTransform(TransactionStatus transactionStatus, boolean txnOperated,
                                    String txnStatusChangeReason)
            throws StarRocksException {
        for (Long callbackId : getCallbackId()) {

            TxnStateChangeCallback callback = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                    .getCallbackFactory().getCallback(callbackId);

            // after status changed
            if (callback != null) {
                switch (transactionStatus) {
                    case ABORTED:
                        callback.afterAborted(this, txnStatusChangeReason);
                        break;
                    case COMMITTED:
                        callback.afterCommitted(this);
                        break;
                    case PREPARED:
                        callback.afterPrepared(this);
                        break;
                    case VISIBLE:
                        callback.afterVisible(this);
                        break;
                    default:
                        break;
                }
            }
        }
    }

    /**
     * Ends a change to COMMITTED or ABORTED that {@link #beforeStateTransform} started and that will not reach
     * {@link #afterStateTransform(List, TransactionStatus, String)}, so the callbacks it returned can release what they
     * kept for their after methods. Callers run this in a finally block, so it does not throw: a failing callback must
     * not hide the error that stopped the change.
     */
    public void abandonStateTransform(List<TxnStateChangeCallback> callbacks, TransactionStatus transactionStatus) {
        LOG.warn("transaction {} did not reach {} after its callbacks were prepared for it",
                transactionId, transactionStatus);
        for (TxnStateChangeCallback callback : callbacks) {
            notifyAbandoned(callback, transactionStatus);
        }
    }

    private void notifyAbandoned(TxnStateChangeCallback callback, TransactionStatus transactionStatus) {
        try {
            callback.onStateTransformAbandoned(this, transactionStatus);
        } catch (Throwable t) {
            LOG.warn("callback {} failed to abandon the change of transaction {} to {}",
                    callback.getId(), transactionId, transactionStatus, t);
        }
    }

    public void replaySetTransactionStatus() {
        for (Long callbackId : getCallbackId()) {
            TxnStateChangeCallback callback =
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().getCallbackFactory().getCallback(callbackId);
            if (callback != null) {
                if (transactionStatus == TransactionStatus.ABORTED) {
                    callback.replayOnAborted(this);
                } else if (transactionStatus == TransactionStatus.COMMITTED) {
                    callback.replayOnCommitted(this);
                } else if (transactionStatus == TransactionStatus.VISIBLE) {
                    callback.replayOnVisible(this);
                } else if (transactionStatus == TransactionStatus.PREPARED) {
                    callback.replayOnPrepared(this);
                }
            }
        }
    }

    public void waitTransactionVisible() throws InterruptedException {
        this.latch.await();
    }

    public boolean waitTransactionVisible(long timeout, @NotNull TimeUnit unit) throws InterruptedException {
        return this.latch.await(timeout, unit);
    }

    public void setGlobalTransactionId(long globalTransactionId) {
        this.globalTransactionId = globalTransactionId;
    }

    public void setPrepareTime(long prepareTime) {
        this.prepareTime = prepareTime;
    }

    public void setPreparedTimeAndTimeout(long preparedTime, long preparedTimeoutMs) {
        setPreparedTimeAndTimeout(preparedTime, preparedTimeoutMs, TxnPrepareMode.EXPLICIT_TWO_PHASE);
    }

    public void setPreparedTimeAndTimeout(
            long preparedTime, long preparedTimeoutMs, TxnPrepareMode txnPrepareMode) {
        this.preparedTime = preparedTime;
        this.preparedTimeoutMs = preparedTimeoutMs;
        this.txnPrepareMode = Objects.requireNonNull(txnPrepareMode, "txnPrepareMode is null");
    }

    public long getPreparedTime() {
        return preparedTime;
    }

    public long getPreparedTimeoutMs() {
        return preparedTimeoutMs > 0 ?
                preparedTimeoutMs : Config.prepared_transaction_default_timeout_second * 1000L;
    }

    public void setCommitTime(long commitTime) {
        this.commitTime = commitTime;
    }

    public void setFinishTime(long finishTime) {
        this.finishTime = finishTime;
    }

    public void setReason(String reason) {
        this.reason = Strings.nullToEmpty(reason);
        this.temporaryReason = "";
    }

    public void setTemporaryReason(String reason) {
        this.temporaryReason = Strings.nullToEmpty(reason);
    }

    public void clearTemporaryReason() {
        this.temporaryReason = "";
    }

    public Set<Long> getErrorReplicas() {
        return this.errorReplicas;
    }

    public long getDbId() {
        return dbId;
    }

    public void setDbId(long dbId) {
        this.dbId = dbId;
    }

    public List<Long> getTableIdList() {
        return tableIdList;
    }

    public void addTableIdList(Long tableId) {
        this.tableIdList.add(tableId);
    }

    public Map<Long, TableCommitInfo> getIdToTableCommitInfos() {
        return idToTableCommitInfos;
    }

    public void putIdToTableCommitInfo(long tableId, TableCommitInfo tableCommitInfo) {
        idToTableCommitInfos.put(tableId, tableCommitInfo);
    }

    @Nullable
    public TableCommitInfo getTableCommitInfo(long tableId) {
        return this.idToTableCommitInfos.get(tableId);
    }

    public void removeTable(long tableId) {
        this.idToTableCommitInfos.remove(tableId);
    }

    public void setTxnCommitAttachment(TxnCommitAttachment txnCommitAttachment) {
        this.txnCommitAttachment = txnCommitAttachment;
    }

    public boolean isVersionOverwrite() {
        return txnCommitAttachment instanceof InsertTxnCommitAttachment
                && ((InsertTxnCommitAttachment) txnCommitAttachment).getIsVersionOverwrite();
    }

    // Whether this INSERT was planned as a plain insert on the assumption that no transaction had
    // ever committed to its target partitions; the commit must verify that assumption still holds.
    public boolean requiresEmptyPartitions() {
        return txnCommitAttachment instanceof InsertTxnCommitAttachment
                && ((InsertTxnCommitAttachment) txnCommitAttachment).getRequireEmptyPartitions();
    }

    public boolean isShadowRewrite() {
        return sourceType == LoadJobSourceType.SHADOW_REWRITE;
    }

    // The watershed txn id that a shadow-rewrite txn's converted op_schema_change log is keyed by.
    public long getShadowRewriteWatershedTxnId() {
        return txnCommitAttachment instanceof InsertTxnCommitAttachment
                ? ((InsertTxnCommitAttachment) txnCommitAttachment).getShadowRewriteWatershedTxnId() : 0;
    }

    // The alter version a shadow-rewrite txn's rewritten data is anchored at.
    public long getShadowRewriteAlterVersion() {
        return txnCommitAttachment instanceof InsertTxnCommitAttachment
                ? ((InsertTxnCommitAttachment) txnCommitAttachment).getShadowRewriteAlterVersion() : 0;
    }

    // return true if txn is in final status and label is expired
    public boolean isExpired(long currentMillis) {
        return transactionStatus.isFinalStatus() && (currentMillis - finishTime) / 1000 > Config.label_keep_max_second;
    }

    // return true if txn is running but timeout
    public boolean isTimeout(long currentMillis) {
        long timeoutDeadlineMs = getTimeoutDeadlineMs();
        return timeoutDeadlineMs != Long.MAX_VALUE && currentMillis > timeoutDeadlineMs;
    }

    /**
     * Add materialized index ids related to the loaded table and physical partition in the transaction.
     */
    public void addPartitionLoadedIndexesWithoutLock(long tableId, long physicalPartitionId, List<Long> indexIds) {
        Preconditions.checkState(!indexIds.isEmpty());
        Map<Long, List<Long>> loadedPartitionIndexes = loadedTblPartitionIndexes.computeIfAbsent(
                tableId, k -> Maps.newHashMap());
        loadedPartitionIndexes.putIfAbsent(physicalPartitionId, indexIds);
    }

    /**
     * Remember the tablets of the given table that the commit skipped because their physical partition no longer
     * exists, so that they can be reported once the transaction is committed. Table id -1 holds the tablets
     * the FE could not resolve to any table, under physical partition id -1.
     *
     * @param ignoredTabletsByPartition physical partition id -> tablet ids, empty when nothing was skipped
     */
    public void setIgnoredTablets(long tableId, Map<Long, ? extends Collection<Long>> ignoredTabletsByPartition) {
        if (ignoredTabletsByPartition.isEmpty()) {
            getIgnoredTablets().remove(tableId);
            return;
        }
        Map<Long, List<Long>> tabletIdsByPartition = Maps.newHashMap();
        ignoredTabletsByPartition.forEach((physicalPartitionId, tabletIds) ->
                tabletIdsByPartition.put(physicalPartitionId, Lists.newArrayList(tabletIds)));
        getIgnoredTablets().put(tableId, tabletIdsByPartition);
    }

    /**
     * @return table id -> (physical partition id -> tablet ids) skipped by the commit
     */
    public Map<Long, Map<Long, List<Long>>> getIgnoredTablets() {
        if (ignoredTablets == null) {
            // not persisted, so absent from a state read back from the image or the journal
            ignoredTablets = Maps.newHashMap();
        }
        return ignoredTablets;
    }

    public void addPartitionLoadedIndexes(long tableId, long physicalPartitionId, List<Long> indexIds) {
        writeLock();
        try {
            addPartitionLoadedIndexesWithoutLock(tableId, physicalPartitionId, indexIds);
        } finally {
            writeUnlock();
        }
    }

    /**
     * Get materialized indexes by table and physical partition from the transaction.
     */
    public List<MaterializedIndex> getPartitionLoadedIndexesWithoutLock(long tableId, PhysicalPartition physicalPartition) {
        Map<Long, List<Long>> loadedPartitionIndexes = loadedTblPartitionIndexes.get(tableId);
        if (loadedPartitionIndexes != null) {
            List<Long> loadedIndexIds = loadedPartitionIndexes.get(physicalPartition.getId());
            if (loadedIndexIds != null) {
                List<MaterializedIndex> loadedIndexes = Lists.newArrayList();
                List<Long> missingIndexIds = new ArrayList<>();

                for (Long indexId : loadedIndexIds) {
                    MaterializedIndex index = physicalPartition.getIndex(indexId);
                    if (index != null) {
                        loadedIndexes.add(index);
                    } else {
                        missingIndexIds.add(indexId);
                    }
                }

                if (!missingIndexIds.isEmpty()) {
                    LOG.warn("transaction {} has loaded materialized indexes {} which do not exist" +
                                    " in table {} physical partition {}",
                            getTransactionId(), missingIndexIds, tableId, physicalPartition.getId());
                }

                return loadedIndexes;
            }
        }

        return physicalPartition.getLatestMaterializedIndices(IndexExtState.ALL);
    }

    public List<MaterializedIndex> getPartitionLoadedIndexes(long tableId, PhysicalPartition physicalPartition) {
        readLock();
        try {
            return getPartitionLoadedIndexesWithoutLock(tableId, physicalPartition);
        } finally {
            readUnlock();
        }
    }

    // Raw materialized-index id snapshot recorded at OlapTableSink planning time
    // for (tableId, physicalPartitionId); null if not recorded.
    public List<Long> getPartitionLoadedIndexIdsWithoutLock(long tableId, long physicalPartitionId) {
        Map<Long, List<Long>> loadedPartitionIndexes = loadedTblPartitionIndexes.get(tableId);
        if (loadedPartitionIndexes == null) {
            return null;
        }
        return loadedPartitionIndexes.get(physicalPartitionId);
    }

    /**
     * Get the physical partitions of the given table that this transaction may write to.
     * <p>
     * The returned set is filled in before any data is written to those partitions: the tablet sink
     * registers its target partitions when the sink is built ({@link com.starrocks.planner.OlapTableSink}),
     * and partitions opened later at runtime are registered by the FE before their location is handed
     * back to the BE. A BE can only write to a partition present in the sink parameter, so this set is a
     * superset of the partitions this transaction can touch. Callers rely on that contract to detect
     * ingestion that is concurrent with a partition replacement.
     *
     * @return physical partition ids, empty if this transaction has not registered any partition yet
     */
    public Set<Long> getLoadedPhysicalPartitionIds(long tableId) {
        readLock();
        try {
            Map<Long, List<Long>> loadedPartitionIndexes = loadedTblPartitionIndexes.get(tableId);
            return loadedPartitionIndexes == null ? Collections.emptySet()
                    : ImmutableSet.copyOf(loadedPartitionIndexes.keySet());
        } finally {
            readUnlock();
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("TransactionState. ");
        sb.append("txn_id: ").append(transactionId);
        sb.append(", label: ").append(label);
        sb.append(", db id: ").append(dbId);
        sb.append(", table id list: ").append(StringUtils.join(tableIdList, ","));
        sb.append(", load id list: ").append(loadIds != null ?
                getLoadIds().stream().map(DebugUtil::printId).collect(java.util.stream.Collectors.joining(",")) : "null");
        sb.append(", callback id: ").append(getCallbackId());
        sb.append(", coordinator: ").append(txnCoordinator.toString());
        sb.append(", transaction status: ").append(transactionStatus);
        sb.append(", error replicas num: ").append(errorReplicas.size());
        if (!errorReplicas.isEmpty()) {
            sb.append(", error replica ids: ").append(Joiner.on(",").join(errorReplicas.stream().limit(5).toArray()));
        }
        sb.append(", unknown replicas num: ").append(unknownReplicas.size());
        if (!unknownReplicas.isEmpty()) {
            sb.append(", unknown replica ids: ").append(Joiner.on(",").join(unknownReplicas.stream().limit(5).toArray()));
        }
        sb.append(", prepare time: ").append(prepareTime);
        sb.append(", write end time: ").append(writeEndTimeMs);
        sb.append(", allow commit time: ").append(allowCommitTimeMs);
        sb.append(", commit time: ").append(commitTime);
        sb.append(", finish time: ").append(finishTime);
        if (commitTime > prepareTime) {
            sb.append(", write cost: ").append(commitTime - prepareTime).append("ms");
        }
        if (publishVersionTime != -1 && publishVersionFinishTime != -1) {
            if (publishVersionTime > commitTime) {
                sb.append(", wait for publish cost: ").append(publishVersionTime - commitTime).append("ms");
            }
            if (publishRequestSentTime > commitTime) {
                sb.append(", first publish request after: ").append(publishRequestSentTime - commitTime).append("ms");
            }
            if (publishVersionFinishTime > publishVersionTime) {
                sb.append(", publish rpc cost: ").append(publishVersionFinishTime - publishVersionTime).append("ms");
            }
            if (readyToFinishTime != -1 && readyToFinishTime > publishVersionFinishTime) {
                sb.append(", publish can finish cost: ").append(readyToFinishTime - publishVersionFinishTime).append("ms");
            }
            if (readyToFinishTime != -1 && finishTime > readyToFinishTime) {
                sb.append(", publish ack cost: ").append(finishTime - readyToFinishTime).append("ms");
            } else if (finishTime > publishVersionFinishTime) {
                sb.append(", finish txn cost: ").append(finishTime - publishVersionFinishTime).append("ms");
            }
        }
        if (finishTime > commitTime && commitTime > 0) {
            sb.append(", publish total cost: ").append(finishTime - commitTime).append("ms");
        }
        if (finishTime > prepareTime) {
            sb.append(", total cost: ").append(finishTime - prepareTime).append("ms");
        }
        sb.append(", reason: ").append(reason);
        if (newFinish) {
            sb.append(", newFinish");
        }
        if (txnCommitAttachment != null) {
            sb.append(", attachment: ").append(txnCommitAttachment);
        }
        if (tabletCommitInfos != null) {
            sb.append(", tabletCommitInfos size: ").append(tabletCommitInfos.size());
        }
        if (Config.transaction_state_print_partition_info && idToTableCommitInfos != null) {
            sb.append(", partition commit info:[");
            for (TableCommitInfo tinfo : idToTableCommitInfos.values()) {
                if (tinfo.getIdToPartitionCommitInfo() != null) {
                    for (PartitionCommitInfo pinfo : tinfo.getIdToPartitionCommitInfo().values()) {
                        sb.append(pinfo.toString()).append(",");
                    }
                }
            }
            sb.append("]");
        }
        sb.append(", warehouse: ").append(computeResource.getWarehouseId());
        return sb.toString();
    }

    public String getBrief() {
        StringBuilder sb = new StringBuilder("TransactionState. ");
        sb.append("txn_id: ").append(transactionId);
        sb.append(", db id: ").append(dbId);
        sb.append(", table id list: ").append(StringUtils.join(tableIdList, ","));
        sb.append(", error replicas num: ").append(errorReplicas.size());
        if (!errorReplicas.isEmpty()) {
            sb.append(", error replica ids: ").append(Joiner.on(",").join(errorReplicas.stream().limit(5).toArray()));
        }
        sb.append(", unknown replicas num: ").append(unknownReplicas.size());
        if (!unknownReplicas.isEmpty()) {
            sb.append(", unknown replica ids: ").append(Joiner.on(",").join(unknownReplicas.stream().limit(5).toArray()));
        }
        if (commitTime > prepareTime) {
            sb.append(", write cost: ").append(commitTime - prepareTime).append("ms");
        }
        if (finishTime > commitTime && commitTime > 0) {
            sb.append(", publish total cost: ").append(finishTime - commitTime).append("ms");
        }
        if (finishTime > prepareTime) {
            sb.append(", total cost: ").append(finishTime - prepareTime).append("ms");
        }
        return sb.toString();
    }

    public LoadJobSourceType getSourceType() {
        return sourceType;
    }

    public boolean isUserWriteSource() {
        return !NON_USER_WRITE_SOURCE_TYPES.contains(sourceType);
    }

    public boolean isFromLakeCompaction() {
        return sourceType == LoadJobSourceType.LAKE_COMPACTION;
    }

    public TransactionType getTransactionType() {
        return sourceType == LoadJobSourceType.REPLICATION ? TransactionType.TXN_REPLICATION
                : TransactionType.TXN_NORMAL;
    }

    public Map<Long, PublishVersionTask> getPublishVersionTasks() {
        return publishVersionTasks;
    }

    /**
     * Merge the first-load per-tablet stats each BE reported through its publish task into the
     * partition commit infos.
     * <p>
     * Must be called while holding this transaction's write lock, immediately before the state is
     * snapshotted. That makes the finishing thread the only writer of
     * {@link PartitionCommitInfo#getTabletStats()}: the thrift finishTask handlers only ever write to
     * their own {@link PublishVersionTask}, so nothing mutates the commit infos while they are being
     * copied. Doing it the other way round - handler threads writing the commit infos directly - is
     * what threw ConcurrentModificationException out of PublishVersionDaemon in issue #77595.
     * <p>
     * Idempotent, so a transaction whose finish is retried simply re-applies the same stats.
     */
    public void applyPublishTaskTabletStats() {
        // TODO(stephen): support insert into multiple tables in a transaction
        if (sourceType != LoadJobSourceType.INSERT_STREAMING || idToTableCommitInfos.size() != 1 ||
                publishVersionTasks.isEmpty()) {
            return;
        }
        TableCommitInfo tableCommitInfo = idToTableCommitInfos.values().iterator().next();
        if (tableCommitInfo == null) {
            return;
        }
        for (PublishVersionTask task : publishVersionTasks.values()) {
            // An unfinished task has not published its stats yet; reading them would be a torn read
            // of a report still in flight. Its stats land on the next finish attempt, if any.
            if (!task.isFinished()) {
                continue;
            }
            task.getFirstLoadTabletStats().forEach((partitionId, tabletStats) -> {
                PartitionCommitInfo commitInfo = tableCommitInfo.getPartitionCommitInfo(partitionId);
                if (commitInfo != null) {
                    commitInfo.putAllTabletStats(tabletStats);
                }
            });
        }
    }

    public void clearAfterPublished() {
        publishVersionTasks.clear();
        finishChecker = null;
    }

    public void setErrorMsg(String errMsg) {
        this.errMsg = errMsg;
        lastErrTimeMs = System.nanoTime() / 1000000;
    }

    public void clearErrorMsg() {
        this.errMsg = "";
    }

    public String getErrMsg() {
        return this.errMsg;
    }

    public long getLastErrTimeMs() {
        return lastErrTimeMs;
    }

    // create publish version task for OlapTable transaction
    public List<PublishVersionTask> createPublishVersionTask() {
        List<PublishVersionTask> tasks = new ArrayList<>();
        if (this.hasSendTask()) {
            return tasks;
        }

        Set<Long> publishBackends = this.getPublishVersionTasks().keySet();
        // public version tasks are not persisted in globalStateMgr, so publishBackends may be empty.
        // We have to send publish version task to all backends
        if (publishBackends.isEmpty()) {
            // note: tasks are sent to all backends including dead ones, or else
            // transaction manager will treat it as success
            List<Long> allBackends =
                    GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendIds(false);
            if (!allBackends.isEmpty()) {
                publishBackends = Sets.newHashSet();
                publishBackends.addAll(allBackends);
            } else {
                // all backends may be dropped, no need to create task
                LOG.warn("transaction {} want to publish, but no backend exists", this.getTransactionId());
                return tasks;
            }
        }

        List<PartitionCommitInfo> partitionCommitInfos = new ArrayList<>();
        for (TableCommitInfo tableCommitInfo : this.getIdToTableCommitInfos().values()) {
            partitionCommitInfos.addAll(tableCommitInfo.getIdToPartitionCommitInfo().values());
        }

        List<TPartitionVersionInfo> partitionVersions = new ArrayList<>(partitionCommitInfos.size());
        for (PartitionCommitInfo commitInfo : partitionCommitInfos) {
            TPartitionVersionInfo version = new TPartitionVersionInfo(commitInfo.getPhysicalPartitionId(),
                    commitInfo.getVersion(), 0);
            if (commitInfo.isDoubleWrite()) {
                version.setIs_double_write(true);
            }
            partitionVersions.add(version);
        }

        long createTime = System.currentTimeMillis();
        for (long backendId : publishBackends) {
            PublishVersionTask task = new PublishVersionTask(backendId,
                    this.getTransactionId(),
                    this.getGlobalTransactionId(),
                    this.getDbId(),
                    commitTime,
                    partitionVersions,
                    traceParent,
                    txnSpan,
                    createTime,
                    this,
                    Config.enable_sync_publish,
                    this.getTransactionType(),
                    isVersionOverwrite());
            this.addPublishVersionTask(backendId, task);
            tasks.add(task);
        }
        return tasks;
    }

    public boolean allPublishTasksFinishedOrQuorumWaitTimeout(Set<Long> publishErrorReplicas) {
        boolean timeout = System.currentTimeMillis() - getCommitTime() > Config.quorum_publish_wait_time_ms;
        for (PublishVersionTask publishVersionTask : getPublishVersionTasks().values()) {
            if (publishVersionTask.isFinished()) {
                publishErrorReplicas.addAll(publishVersionTask.getErrorReplicas());
            } else if (!timeout) {
                return false;
            }
        }
        return true;
    }

    public boolean checkCanFinish() {
        // finishChecker may require refresh if table/partition is dropped, or index is changed caused by Alter job
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            // consider txn finished if db is dropped
            return true;
        }

        if (finishChecker == null) {
            finishChecker = TransactionChecker.create(this, db);
        }

        if (finishState == null) {
            finishState = new TxnFinishState();
        }
        boolean ret = finishChecker.finished(finishState);
        if (ret) {
            txnSpan.addEvent("check_ok");
            setReadyToFinishTimeIfUnset();
        }
        return ret;
    }

    public String getPublishTimeoutDebugInfo() {
        if (!hasSendTask()) {
            return "txn has not sent publish tasks yet, maybe waiting previous txns on the same table(s) to finish, tableIds: " +
                    Joiner.on(",").join(getTableIdList());
        } else if (finishChecker != null) {
            return finishChecker.debugInfo();
        } else {
            return getErrMsg();
        }
    }

    public void setFinishState(TxnFinishState finishState) {
        this.finishState = finishState;
    }

    public TxnFinishState getFinishState() {
        return finishState;
    }

    public void setNewFinish() {
        newFinish = true;
    }

    public boolean isNewFinish() {
        return newFinish;
    }

    public Span getTxnSpan() {
        return txnSpan;
    }

    public String getTraceParent() {
        return traceParent;
    }

    // A value of -1 indicates this field is not set.
    public long getWriteEndTimeMs() {
        return writeEndTimeMs;
    }

    public void setWriteEndTimeMs(long writeEndTimeMs) {
        this.writeEndTimeMs = writeEndTimeMs;
    }

    // A value of -1 indicates this field is not set.
    public long getAllowCommitTimeMs() {
        return allowCommitTimeMs;
    }

    public void setAllowCommitTimeMs(long allowCommitTimeMs) {
        this.allowCommitTimeMs = allowCommitTimeMs;
    }

    // A value of -1 indicates this field is not set.
    public long getWriteDurationMs() {
        return writeDurationMs;
    }

    public void setWriteDurationMs(long writeDurationMs) {
        this.writeDurationMs = writeDurationMs;
    }

    public void setUseCombinedTxnLog(boolean useCombinedTxnLog) {
        this.useCombinedTxnLog = useCombinedTxnLog;
    }

    public boolean isUseCombinedTxnLog() {
        return useCombinedTxnLog;
    }

    public boolean isNoOpPublish() {
        return isNoOpPublish;
    }

    public String getNoOpPublishReason() {
        return noOpPublishReason;
    }

    public void markAsNoOpPublish(String reason) {
        this.isNoOpPublish = true;
        this.noOpPublishReason = reason == null ? "" : reason;
    }

    public ConcurrentMap<String, TOlapTablePartition> getPartitionNameToTPartition(long tableId) {
        writeLock();
        try {
            return tableToPartitionNameToTPartition.computeIfAbsent(tableId, k -> Maps.newConcurrentMap());
        } finally {
            writeUnlock();
        }
    }

    public ConcurrentMap<Long, TTabletLocation> getTabletIdToTTabletLocation() {
        return tabletIdToTTabletLocation;
    }

    public int getMultiNodeWriteWidth(long tableId) {
        return tableToMultiNodeWriteWidth.getOrDefault(tableId, 1);
    }

    public void setMultiNodeWriteWidth(long tableId, int multiNodeWriteWidth) {
        tableToMultiNodeWriteWidth.put(tableId, multiNodeWriteWidth);
    }

    public List<String> getCreatedPartitionNames(long tableId) {
        writeLock();
        try {
            return tableToCreatedPartitionNames.computeIfAbsent(tableId, k -> new ArrayList<>());
        } finally {
            writeUnlock();
        }
    }

    public void clearAutomaticPartitionSnapshot() {
        writeLock();
        try {
            tableToPartitionNameToTPartition.forEach((tableId, partitionNameToTPartition) -> {
                List<String> createdPartitionNames = tableToCreatedPartitionNames.computeIfAbsent(
                        tableId, k -> new ArrayList<>());
                createdPartitionNames.addAll(partitionNameToTPartition.keySet());
            });
            tabletIdToTTabletLocation.clear();
            tableToPartitionNameToTPartition.clear();
        } finally {
            writeUnlock();
        }
    }

    public void setIsCreatePartitionFailed(boolean v) {
        this.isCreatePartitionFailed.set(v);
    }

    public boolean getIsCreatePartitionFailed() {
        return this.isCreatePartitionFailed.get();
    }

    public void addLoadId(TUniqueId loadId) {
        // The loads of a multi-statement stream load carry no load id: they write the txn logs of single-statement
        // loads.
        if (loadId == null) {
            return;
        }
        if (this.loadIds == null) {
            this.loadIds = new ArrayList<>();
        }
        this.loadIds.add(new LoadId(loadId.getHi(), loadId.getLo()));
    }

    public List<TUniqueId> getLoadIds() {
        if (loadIds == null) {
            return null;
        }
        return loadIds.stream().map(LoadId::toThrift).collect(java.util.stream.Collectors.toList());
    }

    public boolean hasLostLoadIds() {
        return loadIds != null && loadIds.stream().anyMatch(LoadId::isLost);
    }

    @Override
    public void gsonPreProcess() throws IOException {
        //For compatibility, if the implicit transaction can be rolled back, duplicates will be removed in getCallbackId.
        if (callbackId == -1 && !callbackIdList.isEmpty()) {
            callbackId = callbackIdList.get(0);
        }
    }

    @Override
    public void gsonPostProcess() throws IOException {
        if (loadIds != null) {
            // FEs before LoadId also persisted the null load ids of a multi-statement stream load.
            loadIds.removeIf(Objects::isNull);
            if (loadIds.isEmpty()) {
                loadIds = null;
            }
        }
        if (transactionStatus == TransactionStatus.COMMITTED && hasLostLoadIds()
                && !GlobalStateMgr.isCheckpointThread()) {
            LOG.warn("Transaction {} was committed by an FE that persisted the load ids of its statements as 0, so"
                    + " its txn logs cannot be found and its publish fails. ADMIN SKIP COMMITTED TRANSACTION {}"
                    + " unblocks the partitions it writes, without its data.", transactionId, transactionId);
        }
    }

    public TransactionStatePB toProto() {
        TransactionStatePB.Builder builder = TransactionStatePB.newBuilder();
        builder.setDbId(dbId);
        if (tableIdList != null) {
            builder.setTableIdList(ProtoLists.int64List(tableIdList));
        }
        builder.setTransactionId(transactionId);
        if (label != null) {
            builder.setLabel(label);
        }
        ProtoMaps.forEachNonNull(idToTableCommitInfos, (tableId, info) -> builder.addTableCommitInfos(info.toProto()));
        if (txnCoordinator != null) {
            builder.setTxnCoordinator(txnCoordinator.toProto());
        }
        if (transactionStatus != null) {
            builder.setTransactionStatus(ProtoEnums.toProto(transactionStatus, TransactionStatePB.TransactionStatus.class));
        }
        if (sourceType != null) {
            builder.setSourceType(ProtoEnums.toProto(sourceType, LoadJobSourceTypePB.class, "LOAD_JOB_SOURCE_TYPE_"));
        }
        builder.setPrepareTime(prepareTime);
        builder.setPreparedTime(preparedTime);
        builder.setCommitTime(commitTime);
        builder.setFinishTime(finishTime);
        if (reason != null) {
            builder.setReason(reason);
        }
        builder.setGlobalTransactionId(globalTransactionId);
        builder.setNewFinish(newFinish);
        if (finishState != null) {
            builder.setFinishState(finishState.toProto());
        }
        if (errorReplicas != null) {
            builder.setErrorReplicas(ProtoLists.int64List(errorReplicas));
        }
        if (unknownReplicas != null) {
            builder.setUnknownReplicas(ProtoLists.int64List(unknownReplicas));
        }
        builder.setUseCombinedTxnLog(useCombinedTxnLog);
        builder.setIsNoOpPublish(isNoOpPublish);
        if (noOpPublishReason != null) {
            builder.setNoOpPublishReason(noOpPublishReason);
        }
        if (loadIds != null) {
            builder.setLoadIds(TransactionLoadIdsPB.newBuilder().addAllValues(loadIds.stream().filter(Objects::nonNull)
                    .map(TransactionState::loadIdToProto).collect(Collectors.toList())).build());
        }
        long legacyCallbackId = callbackId;
        if (legacyCallbackId == -1 && callbackIdList != null) {
            legacyCallbackId = callbackIdList.stream().filter(Objects::nonNull).findFirst().orElse(legacyCallbackId);
        }
        builder.setCallbackId(legacyCallbackId);
        if (callbackIdList != null) {
            builder.setCallbackIdList(ProtoLists.int64List(callbackIdList));
        }
        builder.setTimeoutMs(timeoutMs);
        builder.setPreparedTimeoutMs(preparedTimeoutMs);
        if (txnCommitAttachment != null) {
            builder.setTxnCommitAttachment(txnCommitAttachment.toProto());
        }
        builder.setWarehouseId(warehouseId);
        if (computeResource != null) {
            builder.setComputeResource(computeResource.toProto());
        }
        ProtoMaps.forEachNonNull(loadedTblPartitionIndexes, (tableId, partitions) -> {
            LoadedTableIndexesPB.Builder indexes = LoadedTableIndexesPB.newBuilder().setTableId(tableId);
            ProtoMaps.forEachNonNull(partitions, (partitionId, ids) -> indexes.putPartitionIndexes(partitionId,
                    ProtoLists.int64List(ids)));
            builder.addLoadedTableIndexes(indexes);
        });
        return builder.build();
    }

    public static TransactionState fromProto(TransactionStatePB pb) {
        Preconditions.checkArgument(pb.hasTransactionStatus(), "missing status for transaction %s", pb.getTransactionId());
        TransactionState value = new TransactionState();
        if (pb.hasDbId()) {
            value.dbId = pb.getDbId();
        }
        if (pb.hasTableIdList()) {
            value.tableIdList = new ArrayList<>(pb.getTableIdList().getValuesList());
        }
        if (pb.hasTransactionId()) {
            value.transactionId = pb.getTransactionId();
        }
        if (pb.hasLabel()) {
            value.label = pb.getLabel();
        }
        pb.getTableCommitInfosList().forEach(info -> value.idToTableCommitInfos.put(
                info.getTableId(), TableCommitInfo.fromProto(info)));
        if (pb.hasTxnCoordinator()) {
            TxnCoordinator coordinator = TxnCoordinator.fromProto(pb.getTxnCoordinator());
            if (coordinator.sourceType != null) {
                value.txnCoordinator = coordinator;
            } else {
                LOG.warn("Keeping the default coordinator for transaction {} with an unknown coordinator type in image",
                        value.transactionId);
            }
        }
        value.transactionStatus = ProtoEnums.fromProto(pb.getTransactionStatus(), pb.getTransactionStatusValue(),
                TransactionStatus.class, TransactionStatus.UNKNOWN);
        if (pb.hasSourceType()) {
            LoadJobSourceType type = ProtoEnums.fromProto(pb.getSourceType(), pb.getSourceTypeValue(),
                    LoadJobSourceType.class, "LOAD_JOB_SOURCE_TYPE_", null);
            if (type != null) {
                value.sourceType = type;
            } else if (!value.transactionStatus.isFinalStatus()) {
                // A future source can require a different publish protocol.
                value.transactionStatus = TransactionStatus.UNKNOWN;
            }
        }
        if (pb.hasPrepareTime()) {
            value.prepareTime = pb.getPrepareTime();
        }
        if (pb.hasPreparedTime()) {
            value.preparedTime = pb.getPreparedTime();
        }
        if (pb.hasCommitTime()) {
            value.commitTime = pb.getCommitTime();
        }
        if (pb.hasFinishTime()) {
            value.finishTime = pb.getFinishTime();
        }
        if (pb.hasReason()) {
            value.reason = pb.getReason();
        }
        if (pb.hasGlobalTransactionId()) {
            value.globalTransactionId = pb.getGlobalTransactionId();
        }
        if (pb.hasNewFinish()) {
            value.newFinish = pb.getNewFinish();
        }
        if (pb.hasFinishState()) {
            value.finishState = TxnFinishState.fromProto(pb.getFinishState());
        }
        if (pb.hasErrorReplicas()) {
            value.errorReplicas = new HashSet<>(pb.getErrorReplicas().getValuesList());
        }
        if (pb.hasUnknownReplicas()) {
            value.unknownReplicas = new HashSet<>(pb.getUnknownReplicas().getValuesList());
        }
        if (pb.hasUseCombinedTxnLog()) {
            value.useCombinedTxnLog = pb.getUseCombinedTxnLog();
        }
        if (pb.hasIsNoOpPublish()) {
            value.isNoOpPublish = pb.getIsNoOpPublish();
        }
        if (pb.hasNoOpPublishReason()) {
            value.noOpPublishReason = pb.getNoOpPublishReason();
        }
        if (pb.hasLoadIds()) {
            value.loadIds = pb.getLoadIds().getValuesList().stream()
                    .map(TransactionState::loadIdFromProto).collect(Collectors.toList());
        }
        if (pb.hasCallbackId()) {
            value.callbackId = pb.getCallbackId();
        }
        if (pb.hasCallbackIdList()) {
            value.callbackIdList = new ArrayList<>(pb.getCallbackIdList().getValuesList());
        }
        if (pb.hasTimeoutMs()) {
            value.timeoutMs = pb.getTimeoutMs();
        }
        if (pb.hasPreparedTimeoutMs()) {
            value.preparedTimeoutMs = pb.getPreparedTimeoutMs();
        }
        if (pb.hasTxnCommitAttachment()) {
            value.txnCommitAttachment = TxnCommitAttachment.fromProto(pb.getTxnCommitAttachment());
        }
        if (pb.hasWarehouseId()) {
            value.warehouseId = pb.getWarehouseId();
        }
        if (pb.hasComputeResource()) {
            value.computeResource = ComputeResource.fromProto(pb.getComputeResource());
        }
        pb.getLoadedTableIndexesList().forEach(indexes -> {
            Map<Long, List<Long>> partitions = new HashMap<>();
            indexes.getPartitionIndexesMap().forEach((id, ids) -> partitions.put(id, new ArrayList<>(ids.getValuesList())));
            value.loadedTblPartitionIndexes.put(indexes.getTableId(), partitions);
        });
        if (value.transactionStatus == TransactionStatus.COMMITTED && value.hasLostLoadIds()
                && !GlobalStateMgr.isCheckpointThread()) {
            LOG.warn("Transaction {} was committed by an FE that persisted the load ids of its statements as 0, so"
                    + " its txn logs cannot be found and its publish fails. ADMIN SKIP COMMITTED TRANSACTION {}"
                    + " unblocks the partitions it writes, without its data.", value.transactionId, value.transactionId);
        }
        return value;
    }

    private static TransactionLoadIdPB loadIdToProto(LoadId id) {
        return TransactionLoadIdPB.newBuilder().setHi(id.hi).setLo(id.lo).build();
    }

    private static LoadId loadIdFromProto(TransactionLoadIdPB pb) {
        return new LoadId(pb.getHi(), pb.getLo());
    }
}
