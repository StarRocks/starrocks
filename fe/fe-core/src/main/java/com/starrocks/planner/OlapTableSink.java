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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/OlapTableSink.java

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

package com.starrocks.planner;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.ExpressionRangePartitionInfoV2;
import com.starrocks.catalog.ExternalOlapTable;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexExtState;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.RangePartitionInfo;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableProperty;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.qe.scheduler.DefaultSharedDataWorkerProvider;
import com.starrocks.lake.qe.scheduler.SkipBlacklistSharedDataWorkerProvider;
import com.starrocks.load.Load;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SessionVariableConstants;
import com.starrocks.qe.scheduler.WorkerProvider;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.CreateSyncMVStmtAnalyzer;
import com.starrocks.sql.analyzer.Field;
import com.starrocks.sql.analyzer.RelationFields;
import com.starrocks.sql.analyzer.RelationId;
import com.starrocks.sql.analyzer.Scope;
import com.starrocks.sql.analyzer.SelectAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.IndexDef.IndexType;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.ExprSubstitutionMap;
import com.starrocks.sql.ast.expression.ExprSubstitutionVisitor;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TAdaptiveLoadSpillMerge;
import com.starrocks.thrift.TColumn;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.TExprNode;
import com.starrocks.thrift.TOlapTableColumnParam;
import com.starrocks.thrift.TOlapTableDistributionType;
import com.starrocks.thrift.TOlapTableIndexSchema;
import com.starrocks.thrift.TOlapTableIndexTablets;
import com.starrocks.thrift.TOlapTableLocationParam;
import com.starrocks.thrift.TOlapTablePartition;
import com.starrocks.thrift.TOlapTablePartitionParam;
import com.starrocks.thrift.TOlapTableSchemaParam;
import com.starrocks.thrift.TOlapTableSink;
import com.starrocks.thrift.TOlapTableTablet;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TTabletLocation;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TWriteQuorumType;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import com.starrocks.type.Type;
import com.starrocks.warehouse.cngroup.ComputeResource;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

public class OlapTableSink extends DataSink {
    private static final Logger LOG = LogManager.getLogger(OlapTableSink.class);

    // input variables
    private OlapTable dstTable;
    // Set by complete() under the table lock, see doubleWriteRoutes.
    private Map<Long, Long> doubleWritePartitions;
    private final TupleDescriptor tupleDescriptor;
    // specified partition ids. this list should not be empty and should contains all related partition ids
    private List<Long> partitionIds;

    // set after init called
    private TDataSink tDataSink;


    private final TWriteQuorumType writeQuorum;
    private final boolean enableReplicatedStorage;

    private boolean nullExprInAutoIncrement;
    private boolean missAutoIncrementColumn;
    private int autoIncrementSlotId;
    private boolean enableAutomaticPartition;
    private TPartialUpdateMode partialUpdateMode;
    // Flexible partial update: set by the planner that put the hidden per-row column-set slot
    // (Load.LOAD_CSET_COLUMN) right before "__op" in the tuple. The flag, not the slot names, tells BE.
    private boolean flexiblePartialUpdate = false;
    private ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;
    private long automaticBucketSize = 0;
    private boolean enableDynamicOverwrite = false;
    private boolean isFromOverwrite = false;
    private boolean isMultiStatementTxn = false;
    private boolean isStreamingLoad = false;
    private TAdaptiveLoadSpillMerge adaptiveLoadSpillMerge = null;
    // When set, only the index with this id is written (schema + partitions + loaded-index state).
    // null (default) means write all indexes, i.e. today's behavior.
    private Long targetWriteIndexId = null;

    // Estimated bytes this statement writes, set by the planner that has the estimate (the exec plan
    // for INSERT, the file list for a broker load). Negative means "no usable estimate", which must
    // leave the node count alone rather than shrink it -- an unknown size is not a small size.
    private long estimatedWriteBytes = -1;

    // The multi-node write knobs as the session that SUBMITTED the load had them, or null to read
    // them from the session planning right now.
    //
    // A Broker Load is planned on a scheduler thread long after its statement returned, under the
    // job's ConnectContext -- which, until an FE failover replaces it, is the client's own live
    // session. Reading the knobs from there would let a SET issued while the job sat pending
    // re-decide a load that was already accepted, and after a failover the rebuilt context would
    // decide it from the defaults instead, turning a submit-time `off` into `auto`. BulkLoadJob
    // persists the submit-time values and LoadPlanner hands them here, so both paths plan the
    // session that was actually asked.
    //
    // Null for an INSERT, which is planned inside its own statement: there the live session IS the
    // submitting one.
    private MultiNodeWriteSettings multiNodeWriteSettings;

    // Conservative default for RANGE-partitioned tables under stream / routine load.
    // Both planner paths flag streaming ingest via setIsStreamingLoad(true): StreamLoadPlanner
    // (legacy stream load and routine load) and LoadPlanner (transaction stream load and batch
    // write), the latter gated on EtlJobType.STREAM_LOAD / ROUTINE_LOAD.
    private static final int STREAM_LOAD_DEFAULT_OPEN_PARTITION_NUMBER = 32;

    public OlapTableSink(OlapTable dstTable, TupleDescriptor tupleDescriptor, List<Long> partitionIds,
                         TWriteQuorumType writeQuorum, boolean enableReplicatedStorage,
                         boolean nullExprInAutoIncrement, boolean enableAutomaticPartition) {
        this.dstTable = dstTable;
        this.tupleDescriptor = tupleDescriptor;
        this.partitionIds = partitionIds;
        this.writeQuorum = writeQuorum;
        this.enableReplicatedStorage = enableReplicatedStorage;
        this.nullExprInAutoIncrement = nullExprInAutoIncrement;
        this.missAutoIncrementColumn = false;
        this.enableAutomaticPartition = enableAutomaticPartition;
        this.autoIncrementSlotId = -1;
        if (tupleDescriptor != null) {
            for (int i = 0; i < this.tupleDescriptor.getSlots().size(); ++i) {
                SlotDescriptor slot = this.tupleDescriptor.getSlots().get(i);
                if (slot.getColumn().isAutoIncrement()) {
                    this.autoIncrementSlotId = slot.getId().asInt();
                    break;
                }
            }
        }
        this.partialUpdateMode = TPartialUpdateMode.UNKNOWN_MODE;
    }

    public OlapTableSink(OlapTable dstTable, TupleDescriptor tupleDescriptor, List<Long> partitionIds,
                         TWriteQuorumType writeQuorum, boolean enableReplicatedStorage,
                         boolean nullExprInAutoIncrement, boolean enableAutomaticPartition, ComputeResource computeResource) {
        this(dstTable, tupleDescriptor, partitionIds, writeQuorum, enableReplicatedStorage,
                nullExprInAutoIncrement, enableAutomaticPartition);
        this.computeResource = computeResource;
    }

    public void init(TUniqueId loadId, long txnId, long dbId, long loadChannelTimeoutS)
            throws AnalysisException {
        TOlapTableSink tSink = new TOlapTableSink();
        tSink.setLoad_id(loadId);
        tSink.setTxn_id(txnId);
        tSink.setNull_expr_in_auto_increment(nullExprInAutoIncrement);
        tSink.setMiss_auto_increment_column(missAutoIncrementColumn);
        tSink.setAuto_increment_slot_id(autoIncrementSlotIdForWrite());
        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        TransactionState explicitTxnState = globalTransactionMgr.reserveExplicitTransactionLayout(
                txnId, dbId, dstTable.getId());
        TransactionState txnState = globalTransactionMgr.getTransactionState(dbId, txnId);
        if (txnState == null && explicitTxnState != null
                && explicitTxnState.getSourceType() == TransactionState.LoadJobSourceType.MULTI_STATEMENT_STREAMING) {
            txnState = explicitTxnState;
        }
        if (txnState != null) {
            tSink.setTxn_trace_parent(txnState.getTraceParent());
            tSink.setLabel(txnState.getLabel());
            if (explicitTxnState == null
                    || explicitTxnState.getSourceType() != TransactionState.LoadJobSourceType.INSERT_STREAMING) {
                tSink.setWrite_txn_log(txnState.isUseCombinedTxnLog());
            }
        }
        tSink.setDb_id(dbId);
        tSink.setLoad_channel_timeout_s(loadChannelTimeoutS);
        tSink.setIs_lake_table(writesToCloudNativeTable());
        tSink.setKeys_type(ExprToThrift.keysTypeToThrift(dstTable.getKeysType()));
        tSink.setWrite_quorum_type(writeQuorum);
        // If table has Gin index, do not allow replicated storage
        boolean hasGin = dstTable.getIndexes().stream()
                .anyMatch(index -> index.getIndexType() == IndexType.GIN);
        tSink.setEnable_replicated_storage(enableReplicatedStorage && !hasGin);
        tSink.setAutomatic_bucket_size(automaticBucketSize);
        tSink.setEncryption_meta(GlobalStateMgr.getCurrentState().getKeyMgr().getCurrentKEKAsEncryptionMeta());
        tSink.setEnable_data_file_bundling(dstTable.isFileBundling());
        // Shared-data writers decide the physical shape of JSON columns from the table's flat_json.*
        // properties. Carry them on the sink: the CN otherwise reads them from its tablet metadata cache
        // and falls back to be.conf on a miss, and under light_weight_tablet_creation nothing is cached
        // before a tablet's first publish, so every first write would ignore the table's settings.
        if (writesToCloudNativeTable() && dstTable.getFlatJsonConfig() != null) {
            tSink.setFlat_json_config(dstTable.getFlatJsonConfig().toTFlatJsonConfig());
        }
        if (writesToCloudNativeTable() && dstTable.enableTabletWriteLog()) {
            tSink.setEnable_tablet_write_log(true);
        }
        if (writesToCloudNativeTable() && adaptiveLoadSpillMerge != null) {
            tSink.setAdaptive_load_spill_merge(adaptiveLoadSpillMerge);
        }
        if (writesToCloudNativeTable() && dstTable.getKeysType() == KeysType.PRIMARY_KEYS) {
            // Stays unset for an external table: the nodes of its cluster do not report their versions to this FE.
            tSink.setCommon_node_version(getSystemInfoService(dstTable).getCommonVersionOfAliveNodes());
        }
        tSink.setEnable_lake_per_partition_coordinator_txn_log(
                Config.lake_enable_per_partition_coordinator_txn_log);
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db != null) {
            tSink.setDb_name(db.getFullName());
        }
        tDataSink = new TDataSink(TDataSinkType.DATA_SPLIT_SINK);
        tDataSink.setType(TDataSinkType.OLAP_TABLE_SINK);
        tDataSink.setOlap_table_sink(tSink);

        for (Long partitionId : partitionIds) {
            Partition part = dstTable.getPartition(partitionId);
            if (part == null) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_UNKNOWN_PARTITION, partitionId, dstTable.getName());
            }
        }
    }

    // `writerNodeCount` value that keeps the historical behaviour: one node per tablet.
    public static final int NO_MULTI_NODE_WRITE = 1;

    // Resolve the effective single-tablet write parallelism for this sink. Returns NO_MULTI_NODE_WRITE
    // whenever any precondition of the feature is not met.
    private int writerNodeCount(TOlapTableSink tSink, TransactionState txnState) {
        if (!dstTable.isCloudNativeTableOrMaterializedView()) {
            return NO_MULTI_NODE_WRITE;
        }
        // A flexible partial update is a stream load, which never spreads (see isStreamingLoad below). Stated
        // on its own because its per-row column-set dictionary is delivered on the assumption that one node
        // writes each tablet.
        if (flexiblePartialUpdate) {
            return NO_MULTI_NODE_WRITE;
        }
        // Rows sharing a key are not spread: an aggregate, unique or primary key table routes by a
        // crc32 hash of the key columns, so all of a key's rows reach one node and meet in one writer
        // in arrival order. A REPLACE, or an upsert-then-delete of the same key inside one
        // transaction, therefore resolves exactly as it does on the single-node path, and no key type
        // has to be gated on here. DUPLICATE KEY has no such semantics at all: its rowset is the union
        // of the segments, so the fold is exact regardless of where a row was written.
        // Bundled data files are what make the fold safe to widen across nodes: each node opens its
        // OWN bundle file (uuid-named, so no collision) and every SegmentMetadataPB carries its own
        // filename plus bundle_file_offset, so concatenating segments from several bundles resolves
        // correctly. Bundling alone does not make every writer bundle, though: a node whose share of the
        // tablet fills a memtable writes standalone segments, so BE's fold gives those offset 0 to keep
        // the check "all segments have offsets or none do" satisfied.
        if (!dstTable.isFileBundling()) {
            return NO_MULTI_NODE_WRITE;
        }
        // Every writing node produces a PARTIAL txn log for the tablet, and only the combined-txn-log
        // path funnels them back to one sender that can aggregate them. Without it each node would write
        // its own {txn_id}.log to the SAME object-storage path and silently clobber the others.
        if (txnState == null || !txnState.isUseCombinedTxnLog()) {
            return NO_MULTI_NODE_WRITE;
        }
        // An explicit transaction (BEGIN ... COMMIT) collects one load id per statement and commits them
        // as TxnInfoPB.load_ids, and BE's load_txn_log takes that branch BEFORE the combined-log one,
        // resolving `{tablet}_{txn}_{load_id}.log`. A load id is per statement, not per node, so several
        // writing nodes would target that same path. A plain INSERT is INSERT_STREAMING too but never
        // populates load_ids, so the source type alone is the wrong signal -- ask whether this txn id is
        // registered as an explicit transaction. (Such a transaction also misses the DatabaseTransactionMgr
        // lookup above until it commits, so the check above already covers today's behaviour; this states
        // the actual reason instead of relying on that.)
        if (txnState.getSourceType() == TransactionState.LoadJobSourceType.INSERT_STREAMING
                && GlobalStateMgr.getCurrentState().getGlobalTransactionMgr()
                        .getExplicitTxnState(tSink.getTxn_id()) != null) {
            return NO_MULTI_NODE_WRITE;
        }
        // A partial update, a condition update and a load missing its auto-increment column all make BE
        // attach RowsetTxnMetaPB to the op_write, and all three used to be refused here. They are not
        // any more: RowsetTxnMetaPB describes the LOAD, not one node's view of it, so every writer
        // builds the same one and the fold keeps a single copy (merge_multi_node_write_txn_log checks
        // they agree). rewrite_segments_meta is per segment and rides along with the segment list.
        // Publish is untouched either way -- it reads the one folded log and cannot tell how many nodes
        // produced it.
        //
        // A schema change in flight is likewise no longer excluded: the load writes a shadow index too,
        // but each index's log is folded on its own, so a differing column count changes nothing about
        // whether the fold is valid.
        // TabletSinkColocateSender overrides the row dispatch and reads a tablet's node list as a
        // REPLICA set, so a spread location would make it send every row to all of them -- silent
        // duplication rather than a spread. BE refuses the combination as well; keep FE from ever
        // producing it.
        if (canUseColocateMVIndex(dstTable)) {
            return NO_MULTI_NODE_WRITE;
        }
        // Streaming ingest never spreads, and the reason is that it cannot be SIZED. Neither planner
        // path sets an estimate -- StreamLoadPlanner never calls setEstimatedWriteBytes, and
        // LoadPlanner's totalSourceFileBytes() has no file list to sum -- so nodesForEstimatedSize
        // returns Integer.MAX_VALUE and the width collapses to lake_multi_node_write_max_nodes.
        //
        // "An unknown size is not a small size" is the right reading for a broker load or an INSERT,
        // where it means the optimizer could not estimate. Here it means the opposite: a stream load
        // is a micro-batch by construction, and TStreamLoadPutRequest carries no byte count for us to
        // read instead. Deferring to the bound would give the smallest and most frequent writes the
        // WIDEST spread -- every micro-batch cut into lake_multi_node_write_max_nodes segments, each
        // with its own partial txn log -- which is the exact cost lake_multi_node_write_bytes_per_node
        // exists to avoid. There is no lever to undo it either: stream load builds a fresh
        // ConnectContext per request (FrontendServiceImpl), so it always reads the defaults and no
        // SET can reach it. And the combined-log precondition screens nothing here, because
        // DatabaseTransactionMgr derives useCombinedTxnLog as `combinedTxnLog || fileBundling`.
        //
        // The same reasoning already drives STREAM_LOAD_DEFAULT_OPEN_PARTITION_NUMBER above: this
        // path gets the conservative default because it cannot be measured.
        if (isStreamingLoad) {
            return NO_MULTI_NODE_WRITE;
        }
        MultiNodeWriteSettings settings = multiNodeWriteSettings;
        if (settings == null) {
            ConnectContext context = ConnectContext.get();
            if (context == null) {
                return NO_MULTI_NODE_WRITE;
            }
            settings = MultiNodeWriteSettings.from(context.getSessionVariable());
        }
        if (settings.mode() == SessionVariable.MultiNodeTabletWriteMode.OFF) {
            return NO_MULTI_NODE_WRITE;
        }
        if (settings.mode() == SessionVariable.MultiNodeTabletWriteMode.AUTO && !autoModeCovers()) {
            return NO_MULTI_NODE_WRITE;
        }
        // Every alive compute node, bounded by lake_multi_node_write_max_nodes. A sink instance can only
        // keep its rows on its own machine if that machine is in the tablet's node list, so each node left
        // out silently pushes its share back over the network -- which is exactly the behaviour before this
        // feature, so the bound costs locality but never correctness. The bound exists because every node in
        // the list writes its own segments: on a very wide warehouse an otherwise ordinary load would be cut
        // into that many small segments. createLocation clamps the result to the number of alive nodes.
        //
        // Three limits meet here and the smallest wins: what the load's own size is worth spreading
        // over, this bound, and (in createLocation) the alive node count.
        int bound = settings.maxNodes();
        int maxNodes = bound > 0 ? bound : Integer.MAX_VALUE;
        return Math.min(maxNodes, nodesForEstimatedSize(estimatedWriteBytes, settings.bytesPerNode()));
    }

    /**
     * The three {@code lake_multi_node_*} knobs, read together so a load cannot end up deciding with
     * a mode from one moment and a bound from another.
     */
    public record MultiNodeWriteSettings(SessionVariable.MultiNodeTabletWriteMode mode, int maxNodes,
                                         long bytesPerNode) {
        public static MultiNodeWriteSettings from(SessionVariable sessionVariable) {
            return new MultiNodeWriteSettings(sessionVariable.getMultiNodeTabletWriteMode(),
                    sessionVariable.getLakeMultiNodeWriteMaxNodes(),
                    sessionVariable.getLakeMultiNodeWriteBytesPerNode());
        }

        /**
         * The knobs as a load job persisted them when its statement was accepted.
         *
         * <p>A Broker Load is planned on a scheduler thread long after that, binding a
         * ConnectContext that is the client's own session until an FE failover replaces it. Reading
         * the knobs from that session at plan time would let a SET issued while the job sat pending
         * re-decide a load already accepted, and after a failover would decide it from the defaults
         * -- turning a submit-time {@code off} into {@code auto}. BulkLoadJob snapshots them into
         * the same map that already carries sql_mode and the pre-split opt-out through both cases.
         *
         * <p>Returns null when the map has no entry for them, which leaves the sink reading the
         * session planning it -- today's behaviour, and the right one for a stream or routine load
         * (whose map is built for a different purpose) and for a job persisted before these knobs
         * existed.
         */
        public static MultiNodeWriteSettings fromPersisted(Map<String, String> persisted) {
            if (persisted == null) {
                return null;
            }
            String mode = persisted.get(SessionVariable.LAKE_MULTI_NODE_TABLET_WRITE_MODE);
            String maxNodes = persisted.get(SessionVariable.LAKE_MULTI_NODE_WRITE_MAX_NODES);
            String bytesPerNode = persisted.get(SessionVariable.LAKE_MULTI_NODE_WRITE_BYTES_PER_NODE);
            if (mode == null || maxNodes == null || bytesPerNode == null) {
                return null;
            }
            return new MultiNodeWriteSettings(SessionVariable.parseMultiNodeTabletWriteMode(mode),
                    Integer.parseInt(maxNodes), Long.parseLong(bytesPerNode));
        }
    }

    // Null leaves the decision to whatever session plans this sink, which is what an INSERT wants.
    public void setMultiNodeWriteSettings(MultiNodeWriteSettings multiNodeWriteSettings) {
        this.multiNodeWriteSettings = multiNodeWriteSettings;
    }

    // Multi-node write only helps while bucket-level parallelism cannot reach the width this load is
    // worth. Compared against that width, NOT against the warehouse size: a load whose size warrants
    // three writers, landing on a partition that already holds five tablets, is already spread wider
    // than it asked for. Spreading each of those five across three nodes would put fifteen delta
    // writers on it and cut it into that many segments -- the exact fragmentation
    // lake_multi_node_write_max_nodes exists to prevent.
    //
    // A width of 0 or 1 means there is nothing to spread over, so it reads as "do not spread" without
    // a separate check for an empty candidate list.
    @VisibleForTesting
    static boolean spreadsIndex(int tabletCount, int writerWidth) {
        return tabletCount < writerWidth;
    }

    // Whether AUTO turns the feature on for this table without asking the user anything.
    //
    // One condition here. The other -- that the partition is still short on tablets -- is left to
    // createLocation, which requires it of every mode before it spreads an index.
    //
    // That check is not a proxy for "pre-split failed", it is pre-split's RESULT. Both load paths
    // submit the split and then block on it (PreSplitFlow: submitAsynchronously then
    // awaitFinishedAllowingFallback, up to tablet_pre_split_post_submit_wait_seconds) before the
    // statement is planned, so the tablet count read here is the post-split one. Split succeeded ->
    // enough tablets -> declines. Skipped, or the wait timed out and the load fell back to the
    // layout it can see -> still short -> engages. Asking pre-split why it declined would re-derive
    // from a weaker signal what the tablet count already states.
    //
    // Range-bucket only, because a hash-bucket table can be given more buckets to fill the cluster,
    // while a range-bucket table's tablet count is decided by data boundaries pre-split may never
    // have found -- which is the situation this exists for.
    //
    // Key type is deliberately NOT part of this. It used to be: a primary-key or aggregate table had
    // to be left out because rows sharing a key landed on different nodes with no order between
    // them, and only the caller could say whether their data repeated keys and whether the order
    // mattered. Key-hash routing sends all of a key's rows to one node, so that question no longer
    // exists and there is nothing left for the user to answer.
    private boolean autoModeCovers() {
        return dstTable.isRangeDistribution();
    }

    // How many nodes this load's estimated size is worth spreading over, at
    // lake_multi_node_write_bytes_per_node each.
    //
    // Integer division on purpose: a node is added only once there is a full share of bytes to give
    // it, because spreading is not free. Every node in a tablet's node list writes its own segments
    // and emits its own partial txn log, and open/close reach every node in that list whether or not
    // it ends up holding any rows, so a node that receives a sliver still costs a segment and a log.
    // The measured speedup bears this out: ~1.35x at 5 GB against ~3x at 20-50 GB.
    //
    // Returns Integer.MAX_VALUE -- i.e. defers entirely to the node bound -- whenever there is no
    // usable estimate or the share is non-positive. A load whose size the optimizer cannot estimate
    // (no statistics, an external source, a planner that never set a cardinality) must keep behaving
    // as it did before this knob existed; only a size we actually know may narrow the spread.
    @VisibleForTesting
    static int nodesForEstimatedSize(long estimatedWriteBytes, long bytesPerNode) {
        if (estimatedWriteBytes <= 0 || bytesPerNode <= 0) {
            return Integer.MAX_VALUE;
        }
        long nodes = estimatedWriteBytes / bytesPerNode;
        return (int) Math.max(1L, Math.min(Integer.MAX_VALUE, nodes));
    }

    // The estimate is advisory: it only ever narrows the spread, so a wrong one costs locality and
    // never correctness.
    public void setEstimatedWriteBytes(long estimatedWriteBytes) {
        this.estimatedWriteBytes = estimatedWriteBytes;
    }

    @VisibleForTesting
    static boolean hasMultiNodeTablet(TOlapTableLocationParam location) {
        if (location.getTablets() == null) {
            return false;
        }
        return location.getTablets().stream().anyMatch(t -> t.getNode_ids() != null && t.getNode_ids().size() > 1);
    }

    public void setMissAutoIncrementColumn() {
        this.missAutoIncrementColumn = true;
    }

    public TPartialUpdateMode getPartialUpdateMode() {
        return partialUpdateMode;
    }

    public void updateLoadId(TUniqueId newLoadId) {
        tDataSink.getOlap_table_sink().setLoad_id(newLoadId);
    }

    public void setPartialUpdateMode(TPartialUpdateMode mode) {
        this.partialUpdateMode = mode;
    }

    // Must be called before complete(), which writes it to the thrift sink.
    public void setFlexiblePartialUpdate(boolean flexiblePartialUpdate) {
        this.flexiblePartialUpdate = flexiblePartialUpdate;
    }

    public boolean isFlexiblePartialUpdate() {
        return flexiblePartialUpdate;
    }

    public void setDynamicOverwrite(boolean enableDynamicOverwrite) {
        this.enableDynamicOverwrite = enableDynamicOverwrite;
    }

    public void setIsFromOverwrite(boolean isFromOverwrite) {
        this.isFromOverwrite = isFromOverwrite;
    }

    public void setIsMultiStatementsTxn(boolean isMultiStatementTxn) {
        this.isMultiStatementTxn = isMultiStatementTxn;
    }

    public void setIsStreamingLoad(boolean isStreamingLoad) {
        this.isStreamingLoad = isStreamingLoad;
    }

    public void setAdaptiveLoadSpillMerge(long minBytes, int tasks) {
        adaptiveLoadSpillMerge = new TAdaptiveLoadSpillMerge().setMin_bytes(minBytes).setTasks(tasks);
    }

    public void setTargetWriteIndexId(Long targetWriteIndexId) {
        this.targetWriteIndexId = targetWriteIndexId;
    }

    // A write that persists only a target index which does not store the AUTO_INCREMENT column must not fill it:
    // filling would allocate ids from the table's counter and discard them.
    private int autoIncrementSlotIdForWrite() {
        if (autoIncrementSlotId == -1 || targetWriteIndexId == null) {
            return autoIncrementSlotId;
        }
        String columnName = tupleDescriptor.getSlot(autoIncrementSlotId).getColumn().getName();
        MaterializedIndexMeta indexMeta = dstTable.getIndexMetaByMetaId(targetWriteIndexId);
        if (indexMeta != null && indexMeta.getSchema().stream().noneMatch(c -> c.getName().equalsIgnoreCase(columnName))) {
            return -1;
        }
        return autoIncrementSlotId;
    }

    public void complete(String mergeCondition) throws StarRocksException {
        TOlapTableSink tSink = tDataSink.getOlap_table_sink();
        if (mergeCondition != null && !mergeCondition.isEmpty()) {
            tSink.setMerge_condition(mergeCondition);
        }
        complete();
    }

    /**
     * The online-optimize double-write routes this load must follow, read under the table lock complete() holds.
     *
     * <p>A DML planned off a copy ({@code OlapTable#copyOnlyForQuery}) builds this sink from the copy, but the
     * routes have to come from the published table, as they did before planning moved off the lock: the
     * {@code OnlineOptimizeJobV2} watershed protocol relies on this read conflicting with the job's database
     * WRITE lock, and a job cancelled after the copy was taken has dropped its temp partition by now. A route
     * counts only if the copy has its temp partition: one created after the copy belongs to a job enabled after
     * this load's txn id was allocated, i.e. below the job's watershed, which the job waits for instead.
     */
    @VisibleForTesting
    static Map<Long, Long> doubleWriteRoutes(long dbId, OlapTable dstTable) {
        if (dstTable.isOlapExternalTable()) {
            // Its ids are the remote cluster's, which name nothing in this one.
            return dstTable.getDoubleWritePartitions();
        }
        Table published = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbId, dstTable.getId());
        if (!(published instanceof OlapTable publishedOlap) || published == dstTable) {
            return dstTable.getDoubleWritePartitions();
        }
        Map<Long, Long> publishedRoutes = publishedOlap.getDoubleWritePartitions();
        if (publishedRoutes == null || publishedRoutes.isEmpty()) {
            return Map.of();
        }
        Map<Long, Long> routes = new HashMap<>();
        publishedRoutes.forEach((source, temp) -> {
            if (dstTable.getPartition(source) != null && dstTable.getPartition(temp) != null) {
                routes.put(source, temp);
            }
        });
        return routes;
    }

    public List<Long> getOpenPartitions() {
        // if load start after shema change, we should open all of the partitions to avoid different schema during schema change
        // if load start before schema change, it will be finished in waiting_txn state
        if (dstTable.getState() != OlapTable.OlapTableState.NORMAL
                && dstTable.getState() != OlapTable.OlapTableState.TABLET_RESHARD) {
            return partitionIds;
        }
        if (enableAutomaticPartition && enableDynamicOverwrite) {
            return new ArrayList<>(Collections.singletonList(
                    dstTable.getPartition(ExpressionRangePartitionInfo.AUTOMATIC_SHADOW_PARTITION_NAME).getId()));
        }
        if (isFromOverwrite || !enableAutomaticPartition) {
            return partitionIds;
        }

        // Resolve the initial-open limit. Priority:
        //   1. Table property `load_initial_open_partition_number` — highest; bypasses the
        //      global Config.max_load_initial_open_partition_number ceiling.
        //   2. LIST partition: open all, capped by max_load_initial_open_partition_number.
        //   3. RANGE partition:
        //        - Stream / routine load: keep the conservative 32 (id ordering correlates
        //          well with write recency for time-based ranges, and large fan-out hurts
        //          continuous-ingest paths).
        //        - Other load types: open all, capped by max_load_initial_open_partition_number.
        int tableLimit = dstTable.getLoadInitialOpenPartitionNumber();
        // Keep the limit a long: Config.max_load_initial_open_partition_number is a long, so a
        // narrowing (int) cast would wrap values above Integer.MAX_VALUE (e.g. 4294967297 -> 1).
        long limit;
        boolean capByGlobalMax;
        if (tableLimit != TableProperty.INVALID) {
            limit = tableLimit;
            capByGlobalMax = false;
        } else if (dstTable.getPartitionInfo().isListPartition()) {
            limit = 0;
            capByGlobalMax = true;
        } else if (isStreamingLoad) {
            limit = STREAM_LOAD_DEFAULT_OPEN_PARTITION_NUMBER;
            capByGlobalMax = false;
        } else {
            limit = 0;
            capByGlobalMax = true;
        }

        if (capByGlobalMax) {
            long globalMax = Config.max_load_initial_open_partition_number;
            if (globalMax > 0 && (limit <= 0 || limit > globalMax)) {
                limit = globalMax;
            }
        }

        if (limit <= 0 || partitionIds.size() < limit) {
            return partitionIds;
        }

        // bigger partition id means newer partition; open the newest `limit` partitions
        Set<Long> openPartitionIds = partitionIds.stream().collect(
                Collectors.toCollection(() -> new TreeSet<>(Collections.reverseOrder())))
                .stream().limit(limit).collect(Collectors.toSet());
        Map<Long, Long> doubleWrites = doubleWritePartitions != null
                ? doubleWritePartitions : dstTable.getDoubleWritePartitions();
        if (!doubleWrites.isEmpty()) {
            openPartitionIds.addAll(doubleWrites.keySet());
        }

        return openPartitionIds.stream().collect(Collectors.toList());
    }

    @Nullable
    private static TransactionState getTransactionState(TOlapTableSink tSink, boolean isOlapExternalTable)
            throws StarRocksException {
        long txnId = tSink.getTxn_id();
        if (txnId <= 0 || isOlapExternalTable) {
            return null;
        }

        GlobalTransactionMgr globalTransactionMgr = GlobalStateMgr.getCurrentState().getGlobalTransactionMgr();
        TransactionState txnState = globalTransactionMgr.reserveExplicitTransactionLayout(
                txnId, tSink.getDb_id(), tSink.getTable_id());
        if (txnState == null) {
            txnState = globalTransactionMgr.getTransactionState(tSink.getDb_id(), txnId);
        }
        if (txnState == null) {
            throw new StarRocksException(ErrorCode.ERR_TXN_NOT_EXIST, txnId);
        }

        return txnState;
    }

    // True when the load lands in object storage -- either the destination is itself a
    // cloud-native table, or it is an ExternalOlapTable whose source table is one. This is the
    // condition `is_lake_table` is derived from; anything that depends on "the BE will treat this
    // as a lake write" must use the same predicate, or the two views drift apart.
    private boolean writesToCloudNativeTable() {
        return dstTable.isCloudNativeTableOrMaterializedView() ||
                (dstTable.isOlapExternalTable() &&
                        ((ExternalOlapTable) dstTable).isSourceTableCloudNativeTableOrMaterializedView());
    }

    // must called after tupleDescriptor is computed
    public void complete() throws StarRocksException {
        TOlapTableSink tSink = tDataSink.getOlap_table_sink();

        tSink.setTable_id(dstTable.getId());
        tSink.setTable_name(dstTable.getName());
        tSink.setTuple_id(tupleDescriptor.getId().asInt());
        tSink.setIs_multi_statements_txn(isMultiStatementTxn);

        // Acquire read lock to protect partition data access.
        // During planning, the PlannerMetaLocker may release locks for performance,
        // so we need to acquire lock here to ensure consistent reads of partition info.
        // Only lock when accessing partition-related data structures (HashMap not thread-safe).
        long dbId = tSink.getDb_id();
        long tableId = dstTable.getId();
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(dbId, tableId, LockType.READ);
        try {
            // In shared-data mode a tablet has exactly one writer and exactly one copy in object
            // storage, so `replication_num` carries no write redundancy there -- RunMode.SharedData
            // already defaults it to 1. A cloud-native table created with an explicit
            // replication_num > 1 (typically carried over from a shared-nothing DDL) would
            // otherwise raise the sink's write-quorum threshold, letting a failed node channel be
            // tolerated even though the tablets it owned have no data anywhere. Report a single
            // replica for cloud-native tables so any node channel failure aborts the load.
            int numReplicas = 1;
            if (!writesToCloudNativeTable()) {
                Optional<Partition> optionalPartition = dstTable.getPartitions().stream().findFirst();
                if (optionalPartition.isPresent()) {
                    long partitionId = optionalPartition.get().getId();
                    numReplicas = dstTable.getPartitionInfo().getReplicationNum(partitionId);
                }
            }
            if (enableAutomaticPartition && enableDynamicOverwrite) {
                tSink.setDynamic_overwrite(true);
            }
            tSink.setNum_replicas(numReplicas);
            tSink.setNeed_gen_rollup(dstTable.shouldLoadToNewRollup());
            dstTable.checkSyncMvsWritable();
            tSink.setSchema(createSchema(tSink.getDb_id(), dstTable, tupleDescriptor, targetWriteIndexId, true,
                    flexiblePartialUpdate));
            if (flexiblePartialUpdate) {
                tSink.setFlexible_partial_update(true);
            }

            TransactionState txnState = getTransactionState(tSink, dstTable.isOlapExternalTable());
            doubleWritePartitions = doubleWriteRoutes(dbId, dstTable);

            TOlapTablePartitionParam partitionParam = createPartition(tSink.getDb_id(), dstTable, tupleDescriptor,
                    enableAutomaticPartition, automaticBucketSize, getOpenPartitions(), txnState, targetWriteIndexId);
            tSink.setPartition(partitionParam);
            TOlapTableLocationParam location = createLocation(dstTable, partitionParam, enableReplicatedStorage,
                    computeResource, txnState, writerNodeCount(tSink, txnState));
            tSink.setLocation(location);
            // Tells BE that a tablet's node list is a SHARD set -- one node per row -- rather than a
            // replica set. It has to be true of every location this load will ever receive, and the
            // location just built is not all of them: a partition that automatic partitioning creates
            // DURING the load gets its tablets from FrontendServiceImpl.buildCreatePartitionResponse,
            // and a sub-partition that automatic bucketing adds gets them from
            // updateImmutablePartitionInternal, both long after this flag is serialised.
            //
            // So the flag is the OR of what the plan produced and what that later path may produce.
            // createLocation recorded the width on the transaction exactly when this load can reach
            // that path, and buildRuntimePartitionNodeIds spreads only on that recorded width -- which
            // makes the flag true whenever a spread list can appear, and keeps it false for a load
            // that will only ever see one node per tablet. The order matters in one direction only:
            // a multi-node list reaching BE without this flag would be read as a replica set and every
            // row written to every node in it.
            int runtimeWriterWidth = txnState == null
                    ? NO_MULTI_NODE_WRITE : txnState.getMultiNodeWriteWidth(dstTable.getId());
            if (dstTable.isCloudNativeTableOrMaterializedView()
                    && (hasMultiNodeTablet(location) || runtimeWriterWidth > 1)) {
                tSink.setEnable_multi_node_write(true);
            }
            tSink.setNodes_info(GlobalStateMgr.getCurrentState().createNodesInfo(computeResource, getSystemInfoService(dstTable)));
            // A column-mode partial update writes the new values into a DCG beside the segment it
            // patches. A split's UNSHARE compaction rewrites every segment wholesale and does not carry
            // those across, so the update would be silently lost the first time such a table is split.
            // Row mode rewrites whole rows and is unaffected. hasSeparateSortKey carries the range and
            // primary-key tests itself, so a HASH-distributed primary-key table with a separate ORDER BY
            // -- long supported -- stays out of this.
            if ((this.partialUpdateMode == TPartialUpdateMode.COLUMN_UPDATE_MODE
                    || this.partialUpdateMode == TPartialUpdateMode.COLUMN_UPSERT_MODE)
                    && MetaUtils.hasSeparateSortKey(dstTable, dstTable.getBaseIndexMetaId())) {
                throw new StarRocksException("Column-mode partial update is not supported on a range-distributed "
                        + "primary key table whose ORDER BY key differs from the primary key");
            }
            tSink.setPartial_update_mode(this.partialUpdateMode);
            tSink.setAutomatic_bucket_size(automaticBucketSize);
            if (canUseColocateMVIndex(dstTable)) {
                tSink.setEnable_colocate_mv_index(true);
            }

            if (!doubleWritePartitions.isEmpty()) {
                List<Long> doubleWritePartitionIds = new ArrayList<>();
                for (Long partitionId : partitionIds) {
                    if (doubleWritePartitions.containsKey(partitionId)) {
                        doubleWritePartitionIds.add(doubleWritePartitions.get(partitionId));
                    }
                }

                if (!doubleWritePartitionIds.isEmpty()) {
                    TOlapTableSink tSink2 = new TOlapTableSink(tSink);
                    tSink2.unsetPartition();
                    tSink2.unsetLocation();
                    TOlapTablePartitionParam partitionParam2 = createPartition(tSink2.getDb_id(), dstTable, tupleDescriptor,
                            false, automaticBucketSize, doubleWritePartitionIds, txnState, targetWriteIndexId);
                    tSink2.setPartition(partitionParam2);
                    tSink2.setLocation(createLocation(dstTable, partitionParam2, enableReplicatedStorage, computeResource, txnState));
                    tSink2.setIgnore_out_of_partition(true);

                    TDataSink tDataSink2 = new TDataSink();
                    tDataSink2.setType(TDataSinkType.OLAP_TABLE_SINK);
                    tDataSink2.setOlap_table_sink(tSink2);

                    TDataSink newDataSink = new TDataSink(TDataSinkType.MULTI_OLAP_TABLE_SINK);
                    tDataSink.setSink_id(0);
                    newDataSink.addToMulti_olap_table_sinks(tDataSink);
                    tDataSink2.setSink_id(1);
                    newDataSink.addToMulti_olap_table_sinks(tDataSink2);
                    tDataSink = newDataSink;
                }
            }
        } finally {
            locker.unLockTableWithIntensiveDbLock(dbId, tableId, LockType.READ);
        }

        LOG.debug("tDataSink: {}", tDataSink);
    }

    @Override
    public String getExplainString(String prefix, TExplainLevel explainLevel) {
        StringBuilder strBuilder = new StringBuilder();
        strBuilder.append(prefix + "OLAP TABLE SINK\n");
        strBuilder.append(prefix + "  TABLE: " + dstTable.getName() + "\n");
        strBuilder.append(prefix + "  TUPLE ID: " + tupleDescriptor.getId() + "\n");
        strBuilder.append(prefix + "  " + DataPartition.RANDOM.getExplainString(explainLevel));
        return strBuilder.toString();
    }

    @Override
    public PlanNodeId getExchNodeId() {
        return null;
    }

    @Override
    public DataPartition getOutputPartition() {
        return DataPartition.RANDOM;
    }


    // Aggregate functions supported for a logical-sink MV value column: each maps to the target column's
    // storage aggregation, which converges the per-INSERT partial aggregates the Fake-Root branch computes
    // (the same convergent-aggregate family a StarRocks sync MV / rollup supports). count is additive, so it
    // targets a SUM column. Non-convergent aggregates (e.g. avg) would need an agg_state target column
    // (AGG_STATE_UNION) -- a later step.
    private static final ImmutableMap<String, AggregateType> LOGICAL_SINK_AGG_FN =
            ImmutableMap.<String, AggregateType>builder()
                    .put("sum", AggregateType.SUM)
                    .put("count", AggregateType.SUM)
                    .put("min", AggregateType.MIN)
                    .put("max", AggregateType.MAX)
                    .put("bitmap_union", AggregateType.BITMAP_UNION)
                    .put("bitmap_agg", AggregateType.BITMAP_UNION)
                    .put("hll_union", AggregateType.HLL_UNION)
                    .put("percentile_union", AggregateType.PERCENTILE_UNION)
                    .build();

    // Shared per-column resolution for a logical-sink MV: the base-relative expr to write into target column
    // `targetColumn` for SELECT item `item` (1-based `oneBasedIdx` for messages). For an AGG value column the
    // item must be a supported aggregate whose PARSED name matches the column's storage aggregation; we return
    // its single argument (the storage engine does the aggregation). Uses only parse-time state (the define SQL
    // is not analyzed here) -- never isAggregateFunction()/getChild()/getType().
    static Expr resolveLogicalSinkColumnExpr(SelectListItem item, Column targetColumn, int oneBasedIdx) {
        if (item.isStar()) {
            throw new SemanticException("logical-sink MV: SELECT * is not supported; list columns explicitly");
        }
        AggregateType aggType = targetColumn.getAggregationType();
        if (!AggregateType.isNullOrNone(aggType)) {
            if (aggType.isReplaceFamily()) {
                // REPLACE / REPLACE_IF_NOT_NULL (ReplacingMergeTree-style): the storage engine keeps the latest
                // value per key, so write the plain scalar value; the SELECT item is not an aggregate function.
                return item.getExpr();
            }
            if (aggType == AggregateType.AGG_STATE_UNION) {
                // agg_state target column (declared as an aggregate signature, e.g. `av avg(int)`): the SELECT
                // item is the matching _state combinator (e.g. avg_state(v)). The Fake-Root branch computes the
                // per-INSERT intermediate state and the AGG_STATE_UNION column merges states across inserts
                // (read back with the _merge combinator). This lets ANY aggregate -- incl. avg/array_agg that
                // have no plain-column storage aggregation -- be maintained incrementally. The BE validates the
                // state/type against the column's agg-state descriptor on write.
                return item.getExpr();
            }
            if (!LOGICAL_SINK_AGG_FN.containsValue(aggType)) {
                throw new SemanticException("logical-sink MV: aggregate column type " + aggType
                        + " (column '" + targetColumn.getName() + "') is not yet supported; supported: "
                        + "SUM/MIN/MAX/COUNT/BITMAP_UNION/HLL_UNION/PERCENTILE_UNION/REPLACE");
            }
            if (!(item.getExpr() instanceof FunctionCallExpr)) {
                throw new SemanticException("logical-sink MV: target column '" + targetColumn.getName()
                        + "' is an aggregate column (" + aggType + ") but SELECT item " + oneBasedIdx
                        + " is not an aggregate function call");
            }
            FunctionCallExpr fn = (FunctionCallExpr) item.getExpr();
            String fnName = fn.getFunctionName().toLowerCase();
            AggregateType fnAgg = LOGICAL_SINK_AGG_FN.get(fnName);
            if (fnAgg == null || fnAgg != aggType) {
                throw new SemanticException("logical-sink MV: SELECT item " + oneBasedIdx + " '" + fnName
                        + "' does not match target column '" + targetColumn.getName() + "' aggregation " + aggType);
            }
            FunctionParams params = fn.getParams();
            if (params == null || params.isDistinct() || params.exprs() == null || params.exprs().size() != 1) {
                throw new SemanticException("logical-sink MV: only single-argument non-distinct "
                        + fnName + "() is supported (column '" + targetColumn.getName() + "')");
            }
            return params.exprs().get(0);
        }
        return item.getExpr();
    }

    // Create-time (fail-fast) validation of a logical-sink MV against its target schema. A mismatch left for
    // insert time would otherwise fail EVERY insert into the base table. Re-parses the define SQL and checks
    // item count + per-column agg rules; builds no thrift.
    public static void validateLogicalSinkTarget(String defineSql, OlapTable mvTarget, SessionVariable sessionVariable) {
        List<StatementBase> stmts = SqlParser.parse(defineSql, sessionVariable);
        if (stmts.isEmpty() || !(stmts.get(0) instanceof QueryStatement)
                || !(((QueryStatement) stmts.get(0)).getQueryRelation() instanceof SelectRelation)) {
            throw new SemanticException("logical-sink MV: cannot parse define SQL as a simple SELECT: " + defineSql);
        }
        SelectRelation select = (SelectRelation) ((QueryStatement) stmts.get(0)).getQueryRelation();
        List<SelectListItem> items = select.getSelectList().getItems();
        List<Column> targetColumns = mvTarget.getFullSchema();
        if (items.size() != targetColumns.size()) {
            throw new SemanticException("logical-sink MV: SELECT item count " + items.size()
                    + " != target column count " + targetColumns.size() + " (target " + mvTarget.getName() + ")");
        }
        // #1/#5: for an aggregate MV (has GROUP BY), each SELECT item must match its target column's role:
        // a GROUP BY key must map to a key column (no storage aggregation), and an aggregate result must
        // map to a column WITH a storage aggregation. Otherwise per-INSERT partial aggregates accumulate as
        // separate un-merged rows (or the wrong grouping converges) -- a silent wrong result. Classify by
        // GROUP BY membership so it is robust across all aggregate/combinator forms.
        com.starrocks.sql.ast.GroupByClause gb = select.getGroupByClause();
        java.util.Set<String> groupKeys = null;
        if (gb != null && gb.getGroupingExprs() != null) {
            groupKeys = new java.util.HashSet<>();
            for (Expr g : gb.getGroupingExprs()) {
                groupKeys.add(normalizeSqlKey(g.toString()));
            }
        }
        for (int i = 0; i < items.size(); i++) {
            Column col = targetColumns.get(i);
            SelectListItem item = items.get(i);
            if (groupKeys != null && !item.isStar()) {
                boolean itemIsKey = groupKeys.contains(normalizeSqlKey(item.getExpr().toString()));
                boolean colIsAgg = !AggregateType.isNullOrNone(col.getAggregationType());
                if (!itemIsKey && !colIsAgg) {
                    throw new SemanticException("logical-sink MV: SELECT item " + (i + 1)
                            + " is an aggregate but target column '" + col.getName() + "' has no storage "
                            + "aggregation; per-INSERT partial aggregates would accumulate as separate rows. "
                            + "Write it to an AGGREGATE table whose value column has a matching aggregation "
                            + "(SUM/MIN/MAX/BITMAP_UNION/HLL_UNION/PERCENTILE_UNION) or an agg_state column.");
                }
                if (itemIsKey && colIsAgg) {
                    throw new SemanticException("logical-sink MV: SELECT item " + (i + 1)
                            + " is a GROUP BY key but target column '" + col.getName() + "' is an aggregation "
                            + "column (" + col.getAggregationType() + "); GROUP BY keys must map to the "
                            + "target's key columns.");
                }
            }
            resolveLogicalSinkColumnExpr(item, col, i + 1);
        }
    }

    private static String normalizeSqlKey(String s) {
        return s == null ? "" : s.replace("`", "").replaceAll("\\s+", "").toLowerCase();
    }


    @Override
    public TDataSink toThrift() {
        // double-write (online OPTIMIZE) bakes its MULTI_OLAP_TABLE_SINK into tDataSink in complete().
        return tDataSink;
    }

    public static TOlapTableSchemaParam createSchema(long dbId, OlapTable table, TupleDescriptor tupleDescriptor,
                                                     @Nullable Long targetWriteIndexId) {
        return createSchema(dbId, table, tupleDescriptor, targetWriteIndexId, false);
    }

    // emitDistributedExprs gates the per-index range routing exprs to the OLAP write-sink path only.
    // Non-write callers (e.g. dictionary cache schema building) pass false: their BE consumers init
    // OlapTableSchemaParam without a RuntimeState, and distributed_exprs requires one to build the
    // expr contexts (see be/src/exec/tablet_info.cpp). Only the write sink (OlapTableSink.complete())
    // passes true.
    public static TOlapTableSchemaParam createSchema(long dbId, OlapTable table, TupleDescriptor tupleDescriptor,
                                                     @Nullable Long targetWriteIndexId, boolean emitDistributedExprs) {
        return createSchema(dbId, table, tupleDescriptor, targetWriteIndexId, emitDistributedExprs, false);
    }

    // flexiblePartialUpdate: the tuple carries the hidden per-row column-set slot right before "__op" (see
    // setFlexiblePartialUpdate), and the index column lists name it at the same place.
    public static TOlapTableSchemaParam createSchema(long dbId, OlapTable table, TupleDescriptor tupleDescriptor,
                                                     @Nullable Long targetWriteIndexId, boolean emitDistributedExprs,
                                                     boolean flexiblePartialUpdate) {
        TOlapTableSchemaParam schemaParam = new TOlapTableSchemaParam();
        schemaParam.setDb_id(dbId);
        schemaParam.setTable_id(table.getId());
        schemaParam.setVersion(table.getIndexMetaByMetaId(table.getBaseIndexMetaId()).getSchemaVersion());

        schemaParam.tuple_desc = tupleDescriptor.toThrift();
        for (SlotDescriptor slotDesc : tupleDescriptor.getSlots()) {
            schemaParam.addToSlot_descs(slotDesc.toThrift());
        }

        for (Map.Entry<Long, MaterializedIndexMeta> pair : table.getIndexMetaIdToMeta().entrySet()) {
            // Keep the schema index list 1:1 with the partition index list: when a target index is
            // specified, only emit that index here (createPartition applies the same filter).
            if (targetWriteIndexId != null && pair.getKey() != targetWriteIndexId.longValue()) {
                continue;
            }
            MaterializedIndexMeta indexMeta = pair.getValue();
            List<String> columns = Lists.newArrayList();
            List<TColumn> columnsDesc = Lists.newArrayList();
            List<Integer> columnSortKeyUids = Lists.newArrayList();
            Map<String, String> columnToExprValue = new HashMap<>();
            columns.addAll(indexMeta
                    .getSchema()
                    .stream()
                    .map(column -> column.isShadowColumn() ? column.getName() : column.getColumnId().getId())
                    .collect(Collectors.toList()));
            boolean isShadow = indexMeta.getSchema().stream().anyMatch(column -> column.isShadowColumn());
            for (Column column : indexMeta.getSchema()) {
                TColumn tColumn = column.toThrift();
                tColumn.setColumn_name(column.getColumnId().getId());
                column.setIndexFlag(tColumn, table.getIndexes(), table.getBfColumnIds(),
                        table.getZstdCompressionColumnIds(), table.getZstdCompressionPageSizes());
                columnsDesc.add(tColumn);
                if (column.getDefaultExpr() != null && column.calculatedDefaultValue() != null) {
                    columnToExprValue.put(column.getColumnId().getId(), column.calculatedDefaultValue());
                }
            }
            if (indexMeta.getSortKeyUniqueIds() != null) {
                columnSortKeyUids.addAll(indexMeta.getSortKeyUniqueIds());
            }

            if (table.getKeysType() == KeysType.PRIMARY_KEYS) {
                if (flexiblePartialUpdate) {
                    columns.add(Load.LOAD_CSET_COLUMN);
                }
                columns.add(Load.LOAD_OP_COLUMN);
            }

            TOlapTableColumnParam columnParam = new TOlapTableColumnParam(columnsDesc, columnSortKeyUids,
                    indexMeta.getShortKeyColumnCount());
            TOlapTableIndexSchema indexSchema = new TOlapTableIndexSchema(pair.getKey(), columns,
                    indexMeta.getSchemaHash());
            indexSchema.setColumn_param(columnParam);
            indexSchema.setSchema_id(indexMeta.getSchemaId());
            indexSchema.setColumn_to_expr_value(columnToExprValue);
            indexSchema.setIs_shadow(isShadow);
            if (emitDistributedExprs && table.isRangeDistribution()) {
                indexSchema.setDistributed_exprs(ExprToThrift.treesToThrift(
                        buildRangeIndexDistributionExprs(table, pair.getKey(), tupleDescriptor)));
            }
            schemaParam.addToIndexes(indexSchema);
            if (indexMeta.getWhereClause() != null) {
                Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
                if (db == null) {
                    throw new SemanticException("Database %s is not found", dbId);
                }
                String dbName = db.getFullName();

                Map<String, SlotDescriptor> descMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
                for (SlotDescriptor slot : tupleDescriptor.getSlots()) {
                    descMap.put(slot.getColumn().getName(), slot);
                }

                Expr whereClause = ExprUtils.rewriteStructFieldSlotRefs(indexMeta.getWhereClause().clone());
                List<SlotRef> slots = Lists.newArrayList();
                whereClause.collect(SlotRef.class, slots);

                ExprSubstitutionMap smap = new ExprSubstitutionMap();
                for (SlotRef slot : slots) {
                    SlotDescriptor slotDesc = descMap.get(slot.getColumnName());
                    Preconditions.checkNotNull(slotDesc);
                    SlotRef slotRef = new SlotRef(slotDesc);
                    slotRef.setColumnName(slot.getColumnName());
                    smap.put(slot, slotRef);
                }
                whereClause = ExprSubstitutionVisitor.rewrite(whereClause, smap);

                // sourceScope must be set null tableName for its Field in RelationFields
                // because we hope slotRef can not be resolved in sourceScope but can be
                // resolved in outputScope to force to replace the node using outputExprs.
                List<Expr> outputExprs = Lists.newArrayList();
                for (Column col : table.getBaseSchema()) {
                    SlotDescriptor slotDesc = descMap.get(col.getName());
                    Preconditions.checkState(slotDesc != null);
                    SlotRef slotRef = new SlotRef(slotDesc);
                    slotRef.setColumnName(col.getName());
                    outputExprs.add(slotRef);
                }
                // Analyzed and folded in the fixed context of the view, as the writing user.
                ConnectContext connectContext = CreateSyncMVStmtAnalyzer.buildDefinitionContext(indexMeta, ConnectContext.get());
                Scope sourceScope = new Scope(RelationId.anonymous(),
                        new RelationFields(table.getBaseSchema().stream().map(col ->
                                        new Field(col.getName(), col.getType(), null, null))
                                .collect(Collectors.toList())));
                Scope outputScope = new Scope(RelationId.anonymous(),
                        new RelationFields(table.getBaseSchema().stream().map(col ->
                                        new Field(col.getName(), col.getType(), new TableName(dbName, table.getName()), null))
                                .collect(Collectors.toList())));
                SelectAnalyzer.RewriteAliasVisitor visitor =
                        new SelectAnalyzer.RewriteAliasVisitor(sourceScope, outputScope,
                                outputExprs, connectContext);

                try (var guard = connectContext.bindScope()) {
                    whereClause = whereClause.accept(visitor, null);
                    whereClause = ExprUtils.analyzeAndCastFold(whereClause);
                }

                indexSchema.setWhere_clause(ExprToThrift.treeToThrift(whereClause));
                if (LOG.isDebugEnabled()) {
                    LOG.debug("OlapTableSink Where clause: {}", ExprToSql.explain(whereClause));
                }
            }
        }
        return schemaParam;
    }

    /**
     * Builds per-index routing exprs for a range-distribution index: one slot-ref over each of the
     * index's range distribution (sort-key) columns, resolved against the sink's output tuple.
     *
     * <p>P1a only handles routing keys that are direct columns in the output tuple (base index).
     * Added-key literals and retyped casts are deferred.
     */
    private static List<Expr> buildRangeIndexDistributionExprs(
            OlapTable table, long indexMetaId, TupleDescriptor tupleDesc) {
        // Key the output-tuple slots by the same column->slot name convention this file uses for
        // the column list (:512) and SlotDescriptor.toThrift (:267): isShadowColumn ? name : columnId.
        Map<String, SlotDescriptor> slotByColName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (SlotDescriptor slot : tupleDesc.getSlots()) {
            Column col = slot.getColumn();
            if (col == null) {
                continue;
            }
            slotByColName.put(col.isShadowColumn() ? col.getName() : col.getColumnId().getId(), slot);
        }

        List<Column> routingColumns = MetaUtils.getRangeDistributionColumns(table, indexMetaId);
        List<Expr> exprs = Lists.newArrayListWithCapacity(routingColumns.size());
        for (Column col : routingColumns) {
            String colName = col.isShadowColumn() ? col.getName() : col.getColumnId().getId();
            SlotDescriptor slot = slotByColName.get(colName);
            Preconditions.checkNotNull(slot,
                    "no output-tuple slot for range distribution column %s", colName);
            exprs.add(new SlotRef(slot));
        }
        return exprs;
    }

    private static List<String> getDistColumns(DistributionInfo distInfo, OlapTable table) throws StarRocksException {
        List<String> distColumns = Lists.newArrayList();
        switch (distInfo.getType()) {
            case HASH: {
                HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) distInfo;
                for (ColumnId columnId : hashDistributionInfo.getDistributionColumns()) {
                    distColumns.add(columnId.getId());
                }
                break;
            }
            case RANDOM:
                break;
            case RANGE: {
                distColumns.addAll(MetaUtils.getRangeDistributionColumnIds(table));
                break;
            }
            default:
                throw new StarRocksException("unsupported distributed type, type=" + distInfo.getType());
        }
        return distColumns;
    }

    public static boolean skipImmutablePartition(PhysicalPartition physicalPartition, long automaticBucketSize) {
        if (physicalPartition.isImmutable()) {
            return true;
        }
        if (automaticBucketSize > 0 && physicalPartition.getTabletMaxDataSize() > automaticBucketSize) {
            physicalPartition.setImmutable(true);
            return true;
        }
        return false;
    }

    // Restricts the partition's materialized index list to a single target index when requested.
    // Returns the full list unchanged when targetWriteIndexId is null (write-all, today's behavior).
    // Throws when the target index is not present in this partition, so the schema and partition
    // index lists stay consistent with the BE 1:1 invariant.
    private static List<MaterializedIndex> filterTargetWriteIndexes(List<MaterializedIndex> indexes,
                                                                    PhysicalPartition physicalPartition,
                                                                    @Nullable Long targetWriteIndexId)
            throws StarRocksException {
        if (targetWriteIndexId == null) {
            return indexes;
        }
        // Key on the index META id: createSchema filters on the meta id, the thrift outputs
        // (TOlapTableIndexSchema / TOlapTableIndexTablets) carry the meta id, and the BE 1:1 check
        // compares meta ids. getId() != getMetaId() for split/merge-rewritten indexes.
        List<MaterializedIndex> filtered = indexes.stream()
                .filter(idx -> idx.getMetaId() == targetWriteIndexId)
                .collect(Collectors.toList());
        if (filtered.isEmpty()) {
            throw new StarRocksException("target write index " + targetWriteIndexId
                    + " not found in partition " + physicalPartition.getId());
        }
        return filtered;
    }

    private static List<MaterializedIndex> selectWriteIndexes(
            OlapTable table, PhysicalPartition physicalPartition,
            @Nullable TransactionState txnState, @Nullable Long targetWriteIndexId)
            throws StarRocksException {
        List<MaterializedIndex> candidates = txnState == null
                ? physicalPartition.getLatestMaterializedIndices(IndexExtState.ALL)
                : txnState.getPartitionLoadedIndexes(table.getId(), physicalPartition);
        return filterTargetWriteIndexes(candidates, physicalPartition, targetWriteIndexId);
    }

    // Returns a copy of the table's partition expr with its slot ref bound to the partition column's slot in
    // tupleDescriptor. The partition expr is table metadata, shared with the table copies that planners use, and
    // plans of the same table can be built at the same time (a stream load and an INSERT, for example). Binding
    // the shared expr in place can put another plan's slot id into this plan, and the BE then fails with
    // "slot_id N not found" when it evaluates the partition expr.
    private static Expr bindPartitionExprToTuple(Expr partitionExpr, TupleDescriptor tupleDescriptor) {
        Expr expr = partitionExpr.clone();
        List<SlotRef> slotRefs = Lists.newArrayList();
        expr.collect(SlotRef.class, slotRefs);
        Preconditions.checkState(slotRefs.size() == 1);
        // default slot is table column slot, when there are some expr on column
        // the slot desc will change, so we need to reset the slot desc
        for (SlotDescriptor slotDesc : tupleDescriptor.getSlots()) {
            Column column = slotDesc.getColumn();
            if (column.getName().equalsIgnoreCase(slotRefs.get(0).getColumnName())) {
                slotRefs.get(0).setDesc(slotDesc);
                break;
            }
        }
        return expr;
    }

    public static TOlapTablePartitionParam createPartition(long dbId, OlapTable table,
                                                           TupleDescriptor tupleDescriptor,
                                                           boolean enableAutomaticPartition,
                                                           long automaticBucketSize,
                                                           List<Long> partitionIds,
                                                           TransactionState txnState,
                                                           @Nullable Long targetWriteIndexId)
            throws StarRocksException {
        TOlapTablePartitionParam partitionParam = new TOlapTablePartitionParam();
        partitionParam.setDb_id(dbId);
        partitionParam.setTable_id(table.getId());
        partitionParam.setVersion(0);
        partitionParam.setEnable_automatic_partition(enableAutomaticPartition);
        DistributionInfo.DistributionInfoType distType = table.getDefaultDistributionInfo().getType();
        partitionParam.setDistribution_type(TOlapTableDistributionType.valueOf(distType.name()));

        PartitionType partType = table.getPartitionInfo().getType();
        List<Column> partitionColumns = table.getPartitionInfo().getPartitionColumns(table.getIdToColumn());
        switch (partType) {
            case RANGE:
            case EXPR_RANGE:
            case EXPR_RANGE_V2: {
                RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) table.getPartitionInfo();
                for (Column partCol : partitionColumns) {
                    partitionParam.addToPartition_columns(partCol.getColumnId().getId());
                }
                DistributionInfo selectedDistInfo = null;
                for (Long partitionId : partitionIds) {
                    Partition partition = table.getPartition(partitionId);
                    Collection<PhysicalPartition> subPartitions = partition.getSubPartitions();
                    long index = subPartitions.size();
                    long selectNum = 0;
                    for (PhysicalPartition physicalPartition : subPartitions) {
                        --index;
                        if (index != 0 || selectNum != 0) {
                            if (skipImmutablePartition(physicalPartition, automaticBucketSize)) {
                                continue;
                            }
                        }
                        if (selectNum >= 8) {
                            continue;
                        }
                        ++selectNum;
                        TOlapTablePartition tPartition = new TOlapTablePartition();
                        tPartition.setId(physicalPartition.getId());
                        setRangeKeys(rangePartitionInfo, partition, tPartition);
                        List<MaterializedIndex> indexes = selectWriteIndexes(
                                table, physicalPartition, txnState, targetWriteIndexId);
                        setMaterializedIndexes(tPartition, indexes, table.isRangeDistribution());
                        partitionParam.addToPartitions(tPartition);
                        if (txnState != null) {
                            txnState.addPartitionLoadedIndexes(table.getId(), physicalPartition.getId(),
                                    indexes.stream().map(MaterializedIndex::getId).collect(Collectors.toList()));
                        }
                        LOG.debug("add partition: {} physicalPartition: {}", tPartition, physicalPartition);
                    }
                    selectedDistInfo = setDistributedColumns(partitionParam, selectedDistInfo, partition, table);
                }
                if (rangePartitionInfo instanceof ExpressionRangePartitionInfo) {
                    ExpressionRangePartitionInfo exprPartitionInfo = (ExpressionRangePartitionInfo) rangePartitionInfo;
                    List<Expr> partitionExprs = exprPartitionInfo.getPartitionExprs(table.getIdToColumn());
                    Preconditions.checkArgument(partitionExprs.size() == 1,
                            "Number of partition expr is not 1 for automatic partition table, expr num="
                                    + partitionExprs.size());
                    Expr expr = bindPartitionExprToTuple(partitionExprs.get(0), tupleDescriptor);
                    partitionParam.setPartition_exprs(ExprToThrift.treesToThrift(Lists.newArrayList(expr)));
                } else if (rangePartitionInfo instanceof ExpressionRangePartitionInfoV2) {
                    ExpressionRangePartitionInfoV2 expressionRangePartitionInfoV2 = (ExpressionRangePartitionInfoV2) rangePartitionInfo;
                    List<Expr> partitionExprs = expressionRangePartitionInfoV2.getPartitionExprs(table.getIdToColumn());
                    Preconditions.checkArgument(partitionExprs.size() == 1,
                            "Number of partition expr is not 1 for expression partition table, expr num="
                                    + partitionExprs.size());
                    Expr expr = bindPartitionExprToTuple(partitionExprs.get(0), tupleDescriptor);
                    partitionParam.setPartition_exprs(ExprToThrift.treesToThrift(Lists.newArrayList(expr)));
                }
                break;
            }
            case LIST:
                ListPartitionInfo listPartitionInfo = (ListPartitionInfo) table.getPartitionInfo();
                for (Column partCol : partitionColumns) {
                    partitionParam.addToPartition_columns(partCol.getColumnId().getId());
                }
                DistributionInfo selectedDistInfo = null;
                for (Long partitionId : partitionIds) {
                    Partition partition = table.getPartition(partitionId);
                    Collection<PhysicalPartition> subPartitions = partition.getSubPartitions();
                    long index = subPartitions.size();
                    long selectNum = 0;
                    for (PhysicalPartition physicalPartition : subPartitions) {
                        --index;
                        if (index != 0 || selectNum != 0) {
                            if (skipImmutablePartition(physicalPartition, automaticBucketSize)) {
                                continue;
                            }
                        }
                        if (selectNum >= 8) {
                            continue;
                        }
                        ++selectNum;
                        TOlapTablePartition tPartition = new TOlapTablePartition();
                        tPartition.setId(physicalPartition.getId());
                        setListPartitionValues(listPartitionInfo, partition, tPartition);
                        List<MaterializedIndex> indexes = selectWriteIndexes(
                                table, physicalPartition, txnState, targetWriteIndexId);
                        setMaterializedIndexes(tPartition, indexes, table.isRangeDistribution());
                        partitionParam.addToPartitions(tPartition);
                        if (txnState != null) {
                            txnState.addPartitionLoadedIndexes(table.getId(), physicalPartition.getId(),
                                    indexes.stream().map(MaterializedIndex::getId).collect(Collectors.toList()));
                        }
                        LOG.debug("add partition: {} physicalPartition: {}", tPartition, physicalPartition);
                    }
                    selectedDistInfo = setDistributedColumns(partitionParam, selectedDistInfo, partition, table);
                }
                break;
            case UNPARTITIONED: {
                // there is no partition columns for single partition
                Preconditions.checkArgument(table.getPartitions().size() == 1,
                        "Number of table partitions is not 1 for unpartitioned table, partitionNum="
                                + table.getPartitions().size());
                Partition partition = null;
                if (partitionIds != null) {
                    Preconditions.checkState(partitionIds.size() == 1,
                            "invalid partitionIds size:{}", partitionIds.size());
                    partition = table.getPartition(partitionIds.get(0));
                } else {
                    partition = table.getPartitions().iterator().next();
                }

                Collection<PhysicalPartition> subPartitions = partition.getSubPartitions();
                long index = subPartitions.size();
                long selectNum = 0;
                for (PhysicalPartition physicalPartition : subPartitions) {
                    --index;
                    if (index != 0 || selectNum != 0) {
                        if (skipImmutablePartition(physicalPartition, automaticBucketSize)) {
                            continue;
                        }
                    }
                    if (selectNum >= 8) {
                        continue;
                    }
                    ++selectNum;
                    TOlapTablePartition tPartition = new TOlapTablePartition();
                    tPartition.setId(physicalPartition.getId());
                    // No lowerBound and upperBound for this range
                    List<MaterializedIndex> indexes = selectWriteIndexes(
                            table, physicalPartition, txnState, targetWriteIndexId);
                    setMaterializedIndexes(tPartition, indexes, table.isRangeDistribution());
                    partitionParam.addToPartitions(tPartition);
                    if (txnState != null) {
                        txnState.addPartitionLoadedIndexes(table.getId(), physicalPartition.getId(),
                                indexes.stream().map(MaterializedIndex::getId).collect(Collectors.toList()));
                    }
                    LOG.debug("add partition: {} physicalPartition: {}", tPartition, physicalPartition);
                }
                partitionParam.setDistributed_columns(
                        getDistColumns(partition.getDistributionInfo(), table));
                break;
            }
            default: {
                throw new StarRocksException("unsupported partition for OlapTable, partition=" + partType);
            }
        }
        LOG.debug("partitionParam: {}", partitionParam);
        return partitionParam;
    }

    private static List<TExprNode> literalExprsToTExprNodes(List<LiteralExpr> values) {
        return values.stream()
                .map(value -> ExprToThrift.treeToThrift(value).getNodes().get(0))
                .collect(Collectors.toList());
    }

    private static void setListPartitionValues(ListPartitionInfo listPartitionInfo, Partition partition,
                                               TOlapTablePartition tPartition) {
        List<List<TExprNode>> inKeysExprNodes = new ArrayList<>();

        List<List<LiteralExpr>> multiValues = listPartitionInfo.getMultiLiteralExprValues().get(partition.getId());
        if (multiValues != null && !multiValues.isEmpty()) {
            inKeysExprNodes = multiValues.stream()
                    .map(OlapTableSink::literalExprsToTExprNodes)
                    .collect(Collectors.toList());
            tPartition.setIn_keys(inKeysExprNodes);
        }

        List<LiteralExpr> values = listPartitionInfo.getLiteralExprValues().get(partition.getId());
        if (values != null && !values.isEmpty()) {
            inKeysExprNodes = values.stream()
                    .map(value -> OlapTableSink.literalExprsToTExprNodes(Lists.newArrayList(value)))
                    .collect(Collectors.toList());
        }

        if (!inKeysExprNodes.isEmpty()) {
            tPartition.setIn_keys(inKeysExprNodes);
        }

        if (partition.getName().startsWith(ExpressionRangePartitionInfo.SHADOW_PARTITION_PREFIX)) {
            tPartition.setIs_shadow_partition(true);
            tPartition.setIn_keys(Collections.emptyList());
        }
    }

    private static void setRangeKeys(RangePartitionInfo rangePartitionInfo, Partition partition,
                                     TOlapTablePartition tPartition) {
        int partColNum = rangePartitionInfo.getPartitionColumnsSize();
        Range<PartitionKey> range = rangePartitionInfo.getRange(partition.getId());
        // set start keys
        if (range.hasLowerBound() && !range.lowerEndpoint().isMinValue()) {
            for (int i = 0; i < partColNum; i++) {
                tPartition.addToStart_keys(
                        ExprToThrift.treeToThrift(range.lowerEndpoint().getKeys().get(i)).getNodes().get(0));
            }
        }
        // set end keys
        if (range.hasUpperBound() && !range.upperEndpoint().isMaxValue()) {
            for (int i = 0; i < partColNum; i++) {
                tPartition.addToEnd_keys(
                        ExprToThrift.treeToThrift(range.upperEndpoint().getKeys().get(i)).getNodes().get(0));
            }
        }

        if (partition.getName().startsWith(ExpressionRangePartitionInfo.SHADOW_PARTITION_PREFIX)) {
            tPartition.setIs_shadow_partition(true);
        }
    }

    private static void setMaterializedIndexes(TOlapTablePartition tPartition, List<MaterializedIndex> indexes,
                                               boolean rangeDistribution) {
        for (MaterializedIndex index : indexes) {
            tPartition.addToIndexes(createIndexTablets(index, rangeDistribution));
        }
    }

    public static TOlapTableIndexTablets createIndexTablets(MaterializedIndex index, boolean rangeDistribution) {
        // The sink schema uses the index meta id because a load writes only one version of each index.
        TOlapTableIndexTablets tIndex = new TOlapTableIndexTablets(index.getMetaId(), index.getTabletIdsInOrder());
        // Only RangeTabletSinkSender needs per-tablet bounds. Hash and random routing use the ordered ids.
        if (rangeDistribution) {
            tIndex.setTablets(index.getTablets().stream().map(tablet -> {
                TOlapTableTablet tTablet = new TOlapTableTablet();
                tTablet.setId(tablet.getId());
                if (tablet.getRange() != null) {
                    tTablet.setRange(tablet.getRange().toThrift());
                }
                return tTablet;
            }).collect(Collectors.toList()));
        }
        return tIndex;
    }

    private static DistributionInfo setDistributedColumns(TOlapTablePartitionParam partitionParam,
                                                          DistributionInfo selectedDistInfo,
                                                          Partition partition, OlapTable table) throws
            StarRocksException {
        DistributionInfo distInfo = partition.getDistributionInfo();
        if (selectedDistInfo == null) {
            partitionParam.setDistributed_columns(getDistColumns(distInfo, table));
            return distInfo;
        } else {
            if (selectedDistInfo.getType() != distInfo.getType()) {
                throw new StarRocksException("different distribute types in two different partitions, type1="
                        + selectedDistInfo.getType() + ", type2=" + distInfo.getType());
            }
            List<String> selectedDistColumns = getDistColumns(selectedDistInfo, table);
            List<String> currentDistColumns = getDistColumns(distInfo, table);
            if (!selectedDistColumns.equals(currentDistColumns)) {
                throw new StarRocksException("different distribute columns in two different partitions, columns1="
                        + selectedDistColumns + ", columns2=" + currentDistColumns);
            }
        }
        return selectedDistInfo;
    }

    public static SystemInfoService getSystemInfoService(OlapTable table) {
        if (table instanceof ExternalOlapTable) {
            return ((ExternalOlapTable) table).getExternalSystemInfoService();
        } else {
            return GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        }
    }

    // Build the multi-node write node list of one tablet: its owner node first, then other alive compute
    // nodes until |parallelism| entries are collected. The owner comes first so that the node which
    // will later publish this tablet also holds part of its data (and thus its caches). The extra
    // nodes are picked starting at an offset derived from the tablet id so that different tablets of
    // the same partition do not all pile onto the same followers.
    @VisibleForTesting
    static List<Long> buildWriterNodeIds(long ownerNodeId, List<Long> aliveNodeIds, int parallelism,
                                             long tabletId) {
        int target = Math.min(parallelism, aliveNodeIds.size());
        List<Long> nodeIds = Lists.newArrayList(ownerNodeId);
        if (target <= 1) {
            return nodeIds;
        }
        int size = aliveNodeIds.size();
        int start = (int) Math.floorMod(tabletId, size);
        for (int i = 0; i < size && nodeIds.size() < target; i++) {
            long nodeId = aliveNodeIds.get((start + i) % size);
            if (nodeId != ownerNodeId) {
                nodeIds.add(nodeId);
            }
        }
        return nodeIds;
    }

    // The compute nodes a tablet's rows may be spread over, in a stable order. Empty when the warehouse
    // cannot supply two, which reads as "do not spread" everywhere it is used.
    //
    // Resolved once per statement by createLocation and again, against the nodes alive at that moment, by
    // the create-partition path -- a load long enough to create a partition can outlive the node list it
    // was planned against.
    public static List<Long> resolveWriterCandidates(WarehouseManager warehouseManager, ComputeResource computeResource) {
        List<Long> candidates = warehouseManager.getAliveComputeNodes(computeResource).stream()
                .map(ComputeNode::getId).sorted().collect(Collectors.toList());
        return candidates.size() < 2 ? Collections.emptyList() : candidates;
    }

    /**
     * The node list one tablet of a partition created DURING the load gets.
     *
     * <p>createLocation makes this decision for the partitions the plan could see; automatic
     * partitioning creates others afterwards, and FrontendServiceImpl.buildCreatePartitionResponse
     * hands those back over the create-partition RPC. Same rule, same two helpers, so a runtime-created
     * partition spreads exactly when a planned one of the same shape would.
     *
     * <p>|writerWidth| must be the width the plan recorded on the transaction, not one re-derived here.
     * TOlapTableSink.enable_multi_node_write was serialised from that number, and without the flag BE
     * reads a tablet's node list as a REPLICA set: a spread list handed to a load whose flag is off
     * would write every row to every node in the list.
     */
    public static List<Long> buildRuntimePartitionNodeIds(long ownerNodeId, List<Long> writerCandidates,
                                                          int writerWidth, int tabletCount, long tabletId) {
        if (!spreadsIndex(tabletCount, Math.min(writerWidth, writerCandidates.size()))) {
            return Collections.singletonList(ownerNodeId);
        }
        return buildWriterNodeIds(ownerNodeId, writerCandidates, writerWidth, tabletId);
    }

    // Pick the first alive node id from a pre-fetched candidate list.
    // Returns -1 when the list is null/empty or no candidate is alive; callers fall back to a per-tablet lookup.
    private static long pickAliveComputeNodeId(List<Long> candidates, SystemInfoService infoService) {
        if (candidates == null || candidates.isEmpty()) {
            return -1L;
        }
        for (Long id : candidates) {
            if (id != null && (infoService.checkBackendAlive(id) || infoService.checkComputeNodeAlive(id))) {
                return id;
            }
        }
        return -1L;
    }

    // Batch across index and partition boundaries, as StarOS does. Consume each batch before fetching
    // the next so the sink retains only its final locations, not a second map covering every tablet.
    private static final class LakeTabletLocations {
        // Provides candidate writers and resolves tablet owners in batches or individually.
        private final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
        // Scopes writer selection and tablet lookups to the compute resource chosen for this load.
        private final ComputeResource computeResource;
        // Checks whether a prefetched owner is alive before we use it.
        private final SystemInfoService infoService;
        // Sorted node IDs for choosing additional writers. Empty when multi-node writes are disabled or unavailable.
        private final List<Long> writerCandidates;
        // Maximum writers per eligible tablet, including the owner. Zero disables multi-node writes.
        private final int writerWidth;
        // Buffer at most one StarOS shard lookup batch before flushing pending locations.
        private final int batchSize = Math.max(1, Config.star_client_get_shard_info_batch_size);
        // All batches append to this result. Only build() exposes it after flushing the last batch.
        private final TOlapTableLocationParam locationParam = new TOlapTableLocationParam();
        // Pending tablet IDs in sink order, possibly spanning multiple indexes and partitions.
        private final List<Long> tabletIds = new ArrayList<>();
        // Bit i marks tabletIds.get(i) for multi-node writes. Both buffers reset after each flush.
        private final BitSet multiNodeWrites = new BitSet();
        // One immutable singleton list per writer node, shared across batches and backup replacements in this sink.
        private final Long2ObjectOpenHashMap<List<Long>> singleWriterLists = new Long2ObjectOpenHashMap<>();

        private LakeTabletLocations(ComputeResource computeResource, SystemInfoService infoService,
                                    int writerNodeCount) {
            this.computeResource = computeResource;
            this.infoService = infoService;
            writerCandidates = writerNodeCount > 1
                    ? resolveWriterCandidates(warehouseManager, computeResource) : Collections.emptyList();
            writerWidth = Math.min(writerNodeCount, writerCandidates.size());
        }

        private List<Long> singleWriter(long nodeId) {
            return singleWriterLists.computeIfAbsent(nodeId, Collections::singletonList);
        }

        private void add(long tabletId, boolean multiNodeWrite) throws StarRocksException {
            if (multiNodeWrite) {
                multiNodeWrites.set(tabletIds.size());
            }
            tabletIds.add(tabletId);
            if (tabletIds.size() == batchSize) {
                flush();
            }
        }

        private TOlapTableLocationParam build() throws StarRocksException {
            flush();
            return locationParam;
        }

        private void flush() throws StarRocksException {
            if (tabletIds.isEmpty()) {
                return;
            }
            Map<Long, List<Long>> locations =
                    warehouseManager.getAllComputeNodeIdsAssignToTablets(computeResource, tabletIds);
            if (locations == null) {
                // Fall back only for this batch so a transient failure does not force single lookups for later batches.
                locations = Collections.emptyMap();
            }
            for (int i = 0; i < tabletIds.size(); ++i) {
                Long tabletId = tabletIds.get(i);
                long computeNodeId = pickAliveComputeNodeId(locations.get(tabletId), infoService);
                if (computeNodeId == -1L) {
                    // The per-tablet lookup preserves ERR_NO_NODES_IN_WAREHOUSE on failure.
                    computeNodeId = warehouseManager.getComputeNodeAssignedToTablet(computeResource, tabletId).getId();
                }
                List<Long> nodeIds = multiNodeWrites.get(i)
                        ? buildWriterNodeIds(computeNodeId, writerCandidates, writerWidth, tabletId)
                        : singleWriter(computeNodeId);
                locationParam.addToTablets(new TTabletLocation(tabletId, nodeIds));
            }
            tabletIds.clear();
            multiNodeWrites.clear();
        }
    }

    public static TOlapTableLocationParam createLocation(OlapTable table, TOlapTablePartitionParam partitionParam,
                                                         boolean enableReplicatedStorage,
                                                         TransactionState txnState) throws StarRocksException {
        return createLocation(table, partitionParam, enableReplicatedStorage, WarehouseManager.DEFAULT_RESOURCE, txnState);
    }

    public static TOlapTableLocationParam createLocation(OlapTable table, TOlapTablePartitionParam partitionParam,
                                                         boolean enableReplicatedStorage,
                                                         ComputeResource computeResource,
                                                         TransactionState txnState) throws StarRocksException {
        return createLocation(table, partitionParam, enableReplicatedStorage, computeResource, txnState,
                NO_MULTI_NODE_WRITE);
    }

    // |writerNodeCount| > 1 asks for multi-node write (shared-data only): each eligible tablet's
    // location carries several compute nodes so the sink can spread one tablet's rows over them.
    // See TOlapTableSink.enable_multi_node_write. NO_MULTI_NODE_WRITE keeps the historical one-node behaviour.
    public static TOlapTableLocationParam createLocation(OlapTable table, TOlapTablePartitionParam partitionParam,
                                                         boolean enableReplicatedStorage,
                                                         ComputeResource computeResource,
                                                         TransactionState txnState,
                                                         int writerNodeCount) throws StarRocksException {
        TOlapTableLocationParam localLocations = new TOlapTableLocationParam();
        // replica -> path hash
        Multimap<Long, Long> allBePathsMap = HashMultimap.create();
        Map<Long, Long> bePrimaryMap = new HashMap<>();
        SystemInfoService infoService = getSystemInfoService(table);
        if (partitionParam.getPartitions() == null) {
            return localLocations;
        }
        Optional<LakeTabletLocations> lakeLocations = table.isCloudNativeTableOrMaterializedView()
                ? Optional.of(new LakeTabletLocations(computeResource, infoService, writerNodeCount))
                : Optional.empty();
        int writerWidth = lakeLocations.map(locations -> locations.writerWidth).orElse(0);
        // Hand the resolved width to the create-partition path, which has to make this same decision for
        // a partition that does not exist yet, and to the immutable-partition path, which makes it for a
        // sub-partition that automatic bucketing adds during the load. Only for a load that can reach one
        // of them -- recording it for one that cannot would turn on enable_multi_node_write (complete()
        // reads this back) for a load that never spreads anything. getAutomaticBucketSize() > 0 is the
        // same test the planners use to set this sink's automatic_bucket_size, which is what makes BE
        // mark a sub-partition immutable and ask for a new one.
        //
        // Recorded against THIS table. One transaction can carry several: a multi-table Broker Load
        // plans a sink per table on one txn id before any of them runs, and every input to the width
        // -- file bundling, colocate MV, and the estimated size -- belongs to one table. A shared
        // value would let this table's width answer another table's create-partition RPC, and set
        // that table's flag, with nothing having established its eligibility.
        if (writerWidth > 1 && txnState != null
                && (partitionParam.isEnable_automatic_partition() || table.getAutomaticBucketSize() > 0)) {
            txnState.setMultiNodeWriteWidth(table.getId(), writerWidth);
        }
        for (TOlapTablePartition tPhysicalPartition : partitionParam.getPartitions()) {
            PhysicalPartition physicalPartition = table.getPhysicalPartition(tPhysicalPartition.getId());
            int quorum = table.getPartitionInfo().getQuorumNum(physicalPartition.getParentId(), table.writeQuorum());
            // `selectedBackedIds` keeps the selected backendIds for 1st index which will be used to choose the later index's
            // tablets' replica in colocate mv index optimization.
            List<Long> selectedBackedIds = Lists.newArrayList();
            LOG.debug("partition: {}, physical partition: {}", tPhysicalPartition, physicalPartition);
            List<MaterializedIndex> indexes = selectWriteIndexes(
                    table, physicalPartition, txnState, null);
            for (MaterializedIndex index : indexes) {
                boolean multiNodeWriteIndex = spreadsIndex(index.getTablets().size(), writerWidth);
                for (int idx = 0; idx < index.getTablets().size(); ++idx) {
                    Tablet tablet = index.getTablets().get(idx);
                    if (lakeLocations.isPresent()) {
                        lakeLocations.get().add(tablet.getId(), multiNodeWriteIndex);
                    } else {
                        // we should ensure the replica backend is alive
                        // otherwise, there will be a 'unknown node id, id=xxx' error for stream load
                        LocalTablet localTablet = (LocalTablet) tablet;
                        // Load task shounld allow decommission replica, otherwise publish version will fail
                        Multimap<Replica, Long> bePathsMap =
                                localTablet.getNormalReplicaBackendPathMap(infoService, true);
                        if (bePathsMap.keySet().size() < quorum) {
                            throw new StarRocksException(InternalErrorCode.REPLICA_FEW_ERR,
                                    String.format("Tablet lost replicas. Check if any backend is down or not. " +
                                                    "tablet_id: %s, replicas: %s. Check quorum number failed" +
                                                    "(OlapTableSink): BeReplicaSize:%s, quorum:%s",
                                            tablet.getId(), localTablet.getReplicaInfos(), bePathsMap.size(), quorum));
                        }

                        List<Replica> replicas = Lists.newArrayList(bePathsMap.keySet());
                        if (enableReplicatedStorage) {
                            int lowUsageIndex = findPrimaryReplica(table, bePrimaryMap, infoService, index,
                                    selectedBackedIds, idx, replicas);
                            if (lowUsageIndex != -1) {
                                bePrimaryMap.put(replicas.get(lowUsageIndex).getBackendId(),
                                        bePrimaryMap.getOrDefault(replicas.get(lowUsageIndex).getBackendId(), (long) 0)
                                                + 1);
                                // replicas[0] will be the primary replica
                                Collections.swap(replicas, 0, lowUsageIndex);
                                selectedBackedIds.add(replicas.get(0).getBackendId());
                            } else {
                                LOG.warn("Tablet {} replicas {} all has write fail flag", tablet.getId(), replicas);
                            }
                        }
                        localLocations
                                .addToTablets(new TTabletLocation(tablet.getId(), replicas.stream().map(Replica::getBackendId)
                                        .collect(Collectors.toList())));
                        for (Map.Entry<Replica, Long> entry : bePathsMap.entries()) {
                            allBePathsMap.put(entry.getKey().getBackendId(), entry.getValue());
                        }
                    }
                }
            }
        }

        TOlapTableLocationParam locationParam = lakeLocations.isPresent() ? lakeLocations.get().build() : localLocations;

        // Double-check the tablet location backend alive info
        if (RunMode.isSharedDataMode()) {
            // NOTE: shared-nothing workerProvider.allowUsingBackupNode() == false, so don't bother to create it
            // Pick the provider as the scan does (CoordinatorPreprocessor): the session's routing policy, and with
            // skip_black_list a blocklisted but alive node stays usable. A load without a session uses the defaults.
            ConnectContext context = ConnectContext.get();
            SessionVariable sessionVariable = context != null ? context.getSessionVariable() : null;
            SessionVariableConstants.BlacklistBackupRoutingPolicy backupRoutingPolicy = sessionVariable != null
                    ? sessionVariable.getBlacklistBackupRoutingPolicy()
                    : SessionVariableConstants.BlacklistBackupRoutingPolicy.getDefault();
            WorkerProvider.Factory workerProviderFactory = sessionVariable != null && sessionVariable.isSkipBlackList()
                    ? new SkipBlacklistSharedDataWorkerProvider.Factory(backupRoutingPolicy)
                    : new DefaultSharedDataWorkerProvider.Factory(backupRoutingPolicy);
            WorkerProvider workerProvider = workerProviderFactory.captureAvailableWorkers(
                    GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo(), false, 0,
                    SessionVariableConstants.ComputationFragmentSchedulingPolicy.ALL_NODES, computeResource);
            if (workerProvider.allowUsingBackupNode()) {
                for (TTabletLocation location : locationParam.getTablets()) {
                    Map<Long, Long> replacePair = Collections.emptyMap();
                    List<Long> nodeIds = location.getNode_ids();
                    for (long id : nodeIds) {
                        if (!workerProvider.isDataNodeAvailable(id)) {
                            // The tablet is the affinity key, the same key the scan uses, so both agree on the backup.
                            long backupId = workerProvider.selectBackupWorker(id, location.getTablet_id());
                            if (backupId == -1) {
                                // error out
                                workerProvider.reportWorkerNotFoundException();
                            }
                            if (nodeIds.size() == 1 && lakeLocations.isPresent()) {
                                // Backups depend on the tablet. Never mutate another tablet's shared list.
                                location.setNode_ids(lakeLocations.get().singleWriter(backupId));
                                break;
                            }
                            if (replacePair.isEmpty()) {
                                replacePair = new HashMap<>();
                            }
                            replacePair.put(id, backupId);
                        }
                    }
                    for (Map.Entry<Long, Long> entry : replacePair.entrySet()) {
                        nodeIds.remove(entry.getKey());
                        nodeIds.add(entry.getValue());
                    }
                }
            }
        }

        // check if disk capacity reach limit
        // this is for load process, so use high water mark to check
        Status st = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                .checkExceedDiskCapacityLimit(allBePathsMap, true);
        if (!st.ok()) {
            throw new DdlException(st.getErrorMsg());
        }
        LOG.debug("location param: {}", locationParam);
        return locationParam;
    }

    @VisibleForTesting
    public static int findPrimaryReplica(OlapTable table,
                                         Map<Long, Long> bePrimaryMap,
                                         SystemInfoService infoService,
                                         MaterializedIndex index,
                                         List<Long> selectedBackedIds,
                                         List<Replica> replicas) {
        return findPrimaryReplica(table, bePrimaryMap, infoService,
                index, selectedBackedIds, 0, replicas);
    }

    private static int findPrimaryReplica(OlapTable table,
                                          Map<Long, Long> bePrimaryMap,
                                          SystemInfoService infoService,
                                          MaterializedIndex index,
                                          List<Long> selectedBackedIds,
                                          int idx,
                                          List<Replica> replicas) {
        // TODO: Check different index's tablet with the same `idx` must be colocate?
        if (canUseColocateMVIndex(table) && selectedBackedIds.size() == index.getTablets().size()) {
            for (int i = 0; i < replicas.size(); i++) {
                if (replicas.get(i).getBackendId() == selectedBackedIds.get(idx)) {
                    return i;
                }
            }
            return -1;
        }

        int lowUsageIndex = -1;
        // Only used when every healthy candidate is in DECOMMISSION state.
        int decommissionIndex = -1;
        for (int i = 0; i < replicas.size(); i++) {
            Replica replica = replicas.get(i);
            boolean isHealthy = !replica.getLastWriteFail()
                    && !infoService.getBackend(replica.getBackendId()).getLastWriteFail();

            // The isAlive() flag indicates node availability during shutdown sequences.
            // For single-replica configurations, we bypass node status checks to maintain
            // loading operation continuity despite shutdown transitions.
            if (replicas.size() > 1) {
                isHealthy = isHealthy && infoService.getBackend(replica.getBackendId()).isAlive();
            }

            // A replica in DECOMMISSION state is scheduled for deletion, so it is the one most
            // likely to disappear while the load is still running. It has to stay a write target
            // to make up the write quorum, but it should not become the primary: when its tablet
            // is dropped mid-load, LocalTabletsChannel tolerates the resulting "Fail to get
            // tablet" error only for a Secondary replica, while for a Primary one it aborts the
            // whole tablet_writer_open and fails the entire load. Keeping it as the last resort
            // degrades a mid-load deletion to a per-replica failure that the write quorum absorbs.
            if (replica.getState() == Replica.ReplicaState.DECOMMISSION) {
                if (decommissionIndex == -1 && isHealthy) {
                    decommissionIndex = i;
                }
                continue;
            }

            if (lowUsageIndex == -1 && isHealthy) {
                lowUsageIndex = i;
            }
            if (lowUsageIndex != -1
                    && bePrimaryMap.getOrDefault(replica.getBackendId(), (long) 0) < bePrimaryMap
                    .getOrDefault(replicas.get(lowUsageIndex).getBackendId(), (long) 0)
                    && isHealthy) {
                lowUsageIndex = i;
            }
        }
        return lowUsageIndex != -1 ? lowUsageIndex : decommissionIndex;
    }

    private static boolean canUseColocateMVIndex(OlapTable table) {
        // disable colocate mv index for range distribution for now
        return Config.enable_colocate_mv_index && table.isEnableColocateMVIndex() &&
                !table.isRangeDistribution();
    }

    public boolean canUsePipeLine() {
        return true;
    }

    public OlapTable getDstTable() {
        return dstTable;
    }

    public void setDstTable(OlapTable table) {
        this.dstTable = table;
    }

    public void setPartitionIds(List<Long> partitionIds) {
        this.partitionIds = partitionIds;
    }

    public TupleDescriptor getTupleDescriptor() {
        return tupleDescriptor;
    }

    public List<Long> getPartitionIds() {
        return partitionIds;
    }

    public TWriteQuorumType getWriteQuorum() {
        return writeQuorum;
    }

    public boolean isEnableReplicatedStorage() {
        return enableReplicatedStorage;
    }

    public boolean missAutoIncrementColumn() {
        return this.missAutoIncrementColumn;
    }

    public long getAutomaticBucketSize() {
        return automaticBucketSize;
    }

    public void setAutomaticBucketSize(long automaticBucketSize) {
        this.automaticBucketSize = automaticBucketSize;
    }
}
