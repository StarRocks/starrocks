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

package com.starrocks.sql;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionNames;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.IdGenerator;
import com.starrocks.common.LoadException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.EtlJobType;
import com.starrocks.load.Load;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.planner.DataPartition;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.ExchangeNode;
import com.starrocks.planner.FileScanNode;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanFragmentId;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.ScanNode;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.StreamLoadScanNode;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.thrift.TKafkaScanRange;
import com.starrocks.thrift.TPartialUpdateMode;
import com.starrocks.thrift.TPartitionType;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TRoutineLoadTask;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.type.IntegerType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class LoadPlanner {
    private static Logger LOG = LogManager.getLogger(LoadPlanner.class);
    // Only for unit test
    public static boolean enableSingleReplicationShuffle = false;

    private long loadJobId;
    private TUniqueId loadId;
    private long txnId;
    private ConnectContext context;
    private EtlJobType etlJobType;
    private String timezone;
    private boolean partialUpdate;
    boolean isPrimaryKey;
    boolean enableDictOptimize;
    private long execMemLimit;
    private long loadMemLimit;
    private boolean strictMode;
    private long timeoutS;
    private int parallelInstanceNum;
    private long startTime;
    private long sqlMode;
    private String loadTransmissionCompressionType;
    private boolean enableReplicatedSorage;
    private Map<String, String> sessionVariables;

    private long dbId;
    private String dbName;
    private Table destTable;
    private DescriptorTable descTable;
    private TupleDescriptor tupleDesc;
    private List<Pair<Integer, ColumnDict>> globalDicts = Lists.newArrayList();

    private List<PlanFragment> fragments = Lists.newArrayList();
    private List<ScanNode> scanNodes = Lists.newArrayList();

    // Broker Load related structs
    private BrokerDesc brokerDesc;
    private List<BrokerFileGroup> fileGroups;
    private List<List<TBrokerFileStatus>> fileStatusesList;
    private int filesAdded;

    IdGenerator<PlanNodeId> planNodeGenerator = PlanNodeId.createGenerator();

    // Routine/Stream load related structs
    List<ImportColumnDesc> columnDescs;
    private StreamLoadInfo streamLoadInfo;
    private boolean routimeStreamLoadNegative;

    // Stream load related structs
    private String label;
    // Routine load related structs
    TRoutineLoadTask routineLoadTask;
    private TPartialUpdateMode partialUpdateMode = TPartialUpdateMode.ROW_MODE;
    // Flexible partial update: each row updates only the columns present in it. Only a stream load planned on
    // the pipeline engine (Config.enable_pipeline_stream_load) reaches this planner with it.
    private boolean flexiblePartialUpdate = false;

    private final ComputeResource computeResource;

    private LoadJob.JSONOptions jsonOptions = new LoadJob.JSONOptions();

    private Boolean missAutoIncrementColumn = Boolean.FALSE;

    private String mergeConditionStr;

    // Only valid for stream load
    private boolean enableBatchWrite = false;
    private boolean syncStreamLoad = false;
    private long syncStreamLoadBackendId = -1;
    private int batchWriteIntervalMs;
    private ImmutableMap<String, String> batchWriteParameters;
    private Set<Long> batchWriteBackendIds;
    // Only valid for routine load in the coordinated execution mode: <node id, the Kafka partitions it consumes>
    private List<Pair<Long, TKafkaScanRange>> kafkaScanRanges;

    @VisibleForTesting
    public LoadPlanner(long loadJobId, TUniqueId loadId, long txnId, long dbId, OlapTable destTable,
                       boolean strictMode, String timezone, long timeoutS,
                       long startTime, boolean partialUpdate, ConnectContext context,
                       Map<String, String> sessionVariables, long loadMemLimit, long execMemLimit,
                       BrokerDesc brokerDesc, List<BrokerFileGroup> brokerFileGroups,
                       List<List<TBrokerFileStatus>> fileStatusesList, int filesAdded) {
        this(loadJobId, loadId, txnId, dbId, destTable, strictMode, timezone, timeoutS,
                startTime, partialUpdate, context, sessionVariables, loadMemLimit, execMemLimit,
                brokerDesc, brokerFileGroups, fileStatusesList, filesAdded, WarehouseManager.DEFAULT_RESOURCE);
    }

    public LoadPlanner(long loadJobId, TUniqueId loadId, long txnId, long dbId, OlapTable destTable,
                       boolean strictMode, String timezone, long timeoutS,
                       long startTime, boolean partialUpdate, ConnectContext context,
                       Map<String, String> sessionVariables, long loadMemLimit, long execMemLimit,
                       BrokerDesc brokerDesc, List<BrokerFileGroup> brokerFileGroups,
                       List<List<TBrokerFileStatus>> fileStatusesList, int filesAdded, ComputeResource computeResource) {
        this.loadJobId = loadJobId;
        this.loadId = loadId;
        this.txnId = txnId;
        this.dbId = dbId;
        this.destTable = destTable;
        this.strictMode = strictMode;
        this.timeoutS = timeoutS;
        this.partialUpdate = partialUpdate;
        this.startTime = startTime;
        if (context != null) {
            this.context = context;
        } else {
            this.context = new ConnectContext();
        }
        this.computeResource = computeResource;
        SessionVariable sv = this.context.getSessionVariable();
        if (sv.getEnableAdaptiveSinkDop()) {
            this.parallelInstanceNum = sv.getSinkDegreeOfParallelism(this.computeResource.getWarehouseId());
        } else {
            this.parallelInstanceNum = Config.load_parallel_instance_num;
        }
        this.timezone = timezone;
        this.descTable = new DescriptorTable();
        this.loadMemLimit = loadMemLimit;
        this.execMemLimit = execMemLimit;
        this.sessionVariables = sessionVariables;
        this.brokerDesc = brokerDesc;
        this.fileGroups = brokerFileGroups;
        this.fileStatusesList = fileStatusesList;
        this.filesAdded = filesAdded;
        this.isPrimaryKey = ((OlapTable) destTable).getKeysType() == KeysType.PRIMARY_KEYS;
        this.enableDictOptimize = true;
        this.routimeStreamLoadNegative = false;
        this.etlJobType = EtlJobType.BROKER;
    }

    public LoadPlanner(long loadJobId, TUniqueId loadId, long txnId, long dbId, String dbName, OlapTable destTable,
                       boolean strictMode, String timezone, boolean partialUpdate, ConnectContext context,
                       Map<String, String> sessionVariables, long loadMemLimit, long execMemLimit,
                       boolean routimeStreamLoadNegative, int parallelInstanceNum,
                       List<ImportColumnDesc> columnDescs, StreamLoadInfo streamLoadInfo) {
        this.loadJobId = loadJobId;
        this.loadId = loadId;
        this.txnId = txnId;
        this.dbId = dbId;
        this.dbName = dbName;
        this.destTable = destTable;
        this.strictMode = strictMode;
        this.timezone = timezone;
        this.partialUpdate = partialUpdate;
        if (context != null) {
            this.context = context;
        } else {
            this.context = new ConnectContext();
        }
        this.loadMemLimit = loadMemLimit;
        this.execMemLimit = execMemLimit;
        this.isPrimaryKey = ((OlapTable) destTable).getKeysType() == KeysType.PRIMARY_KEYS;
        this.routimeStreamLoadNegative = routimeStreamLoadNegative;
        this.parallelInstanceNum = parallelInstanceNum;
        this.columnDescs = columnDescs;
        this.streamLoadInfo = streamLoadInfo;
        this.descTable = new DescriptorTable();
        this.enableDictOptimize = Config.enable_dict_optimize_stream_load;
        this.startTime = System.currentTimeMillis();
        this.sessionVariables = sessionVariables;
        this.computeResource = streamLoadInfo.getComputeResource();
        this.mergeConditionStr = streamLoadInfo.getMergeConditionStr();
        this.flexiblePartialUpdate = streamLoadInfo.isFlexiblePartialUpdate();
    }

    public LoadPlanner(long loadJobId, TUniqueId loadId, long txnId, long dbId, String dbName, OlapTable destTable,
                       boolean strictMode, String timezone, boolean partialUpdate, ConnectContext context,
                       Map<String, String> sessionVariables, long loadMemLimit, long execMemLimit,
                       boolean routimeStreamLoadNegative, int parallelInstanceNum, List<ImportColumnDesc> columnDescs,
                       StreamLoadInfo streamLoadInfo, String label, long timeoutS) {
        this(loadJobId, loadId, txnId, dbId, dbName, destTable, strictMode, timezone, partialUpdate, context,
                sessionVariables, loadMemLimit, execMemLimit, routimeStreamLoadNegative, parallelInstanceNum,
                columnDescs, streamLoadInfo);
        this.label = label;
        this.timeoutS = timeoutS;
        this.etlJobType = EtlJobType.STREAM_LOAD;
        this.context.getSessionVariable().setEnablePipelineEngine(true);
    }

    public long getWarehouseId() {
        return computeResource.getWarehouseId();
    }

    public ComputeResource getComputeResource() {
        return computeResource;
    }

    public void setBatchWrite(
            int batchWriteIntervalMs, ImmutableMap<String, String> loadParameters, Set<Long> batchWriteBackendIds) {
        this.enableBatchWrite = true;
        this.batchWriteIntervalMs = batchWriteIntervalMs;
        this.batchWriteParameters = loadParameters;
        this.batchWriteBackendIds = new HashSet<>(batchWriteBackendIds);
    }

    // Mark this plan as the classic BE-local synchronous stream load (see
    // FrontendServiceImpl.streamLoadPutImpl): keep the real load id and skip channel_id so the
    // receiving BE reads the HTTP action's LoadStreamMgr pipe.
    public void setSyncStreamLoad(boolean syncStreamLoad) {
        this.syncStreamLoad = syncStreamLoad;
    }

    public void setSyncStreamLoadBackendId(long syncStreamLoadBackendId) {
        this.syncStreamLoadBackendId = syncStreamLoadBackendId;
    }

    // Plans a routine load round in the coordinated execution mode: one scan range per instance, each on its node
    // and consuming its Kafka partitions into its own pipe. The planner must be built with one instance per range.
    public void setKafkaScanRanges(List<Pair<Long, TKafkaScanRange>> kafkaScanRanges) {
        this.kafkaScanRanges = kafkaScanRanges;
    }

    public void setPartialUpdateMode(TPartialUpdateMode mode) {
        this.partialUpdateMode = mode;
    }

    public void setMergeConditionStr(String mergeConditionStr) {
        this.mergeConditionStr = mergeConditionStr;
    }

    public void setJsonOptions(LoadJob.JSONOptions options) {
        this.jsonOptions = options;
    }

    /**
     * {@link #plan()} under the READ locks of the destination table and the dictionary tables planning reads, for a
     * caller that holds no table or database lock of its own: the transaction stream load (StreamLoadTask).
     *
     * <p>The load's slots (the tuple descriptor) and the sink's schema param -- the index columns and the schema id the
     * BE writes with, see OlapTableSink#complete -- must come from one version of the table schema. A fast schema
     * change edits the catalog in place under the table WRITE lock; one that commits between the two reads gives the
     * BE a write schema with a column no slot fills, which the memtable of a table that is not a primary key table
     * keeps empty and then reads at flush. The other callers already plan under this lock or the database's; plan()
     * does not take it itself because a file load's scan node set-up may reach remote storage.
     */
    public void planUnderTableLock() throws StarRocksException {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            throw new MetaNotFoundException("db " + dbId + " does not exist");
        }
        PlannerMetaLocker locker = Load.lockTablesToPlan(db, (OlapTable) destTable, columnDescs,
                streamLoadInfo == null ? null : streamLoadInfo.getWhereExpr(), -1);
        try {
            plan();
        } finally {
            locker.unlock();
        }
    }

    public void plan() throws StarRocksException {
        // 1. Generate tuple descriptor
        OlapTable olapDestTable = (OlapTable) destTable;
        olapDestTable.checkSyncMvsWritable();
        List<Column> destColumns = Lists.newArrayList();
        if (isPrimaryKey && partialUpdate) {
            if (((OlapTable) destTable).hasRowStorageType() && partialUpdate &&
                    partialUpdateMode != TPartialUpdateMode.ROW_MODE) {
                throw new DdlException("column with row table only support row mode partial update");
            }
            if (this.etlJobType == EtlJobType.BROKER) {
                if (fileGroups.size() != 1) {
                    throw new DdlException("partial update only support single filegroup.");
                } else {
                    if (fileGroups.get(0).isNegative()) {
                        throw new DdlException("Primary key table does not support negative load");
                    }
                }
            } else {
                if (routimeStreamLoadNegative) {
                    throw new DdlException("Primary key table does not support negative load");
                }
            }
        } else if (!isPrimaryKey && partialUpdate) {
            throw new DdlException("Only primary key table support partial update");
        }
        // Flexible partial update: planned as asked or the load fails, never silently planned as a plain partial
        // update. StreamLoadScanNode reads the same StreamLoadInfo flag.
        flexiblePartialUpdate = Load.resolveFlexiblePartialUpdate(destTable, flexiblePartialUpdate, mergeConditionStr,
                columnDescs, streamLoadInfo == null ? null : streamLoadInfo.getWhereExpr());
        List<Boolean> isMissAutoIncrementColumn = Lists.newArrayList();
        if (partialUpdate) {
            if (this.etlJobType == EtlJobType.BROKER) {
                destColumns = Load.getPartialUpateColumns(destTable, fileGroups.get(0).getColumnExprList(),
                        isMissAutoIncrementColumn);
            } else if (flexiblePartialUpdate) {
                destColumns = Load.getFlexiblePartialUpdateColumns(destTable, columnDescs);
            } else {
                destColumns = Load.getPartialUpateColumns(destTable, columnDescs, isMissAutoIncrementColumn);
            }
        } else {
            destColumns = destTable.getFullSchema();
        }

        if (isMissAutoIncrementColumn.size() != 0) {
            this.missAutoIncrementColumn = isMissAutoIncrementColumn.get(0);
        }
        // A routine load round in the coordinated execution mode checks its merge condition against the columns it
        // loads now, as StreamLoadPlanner does for every task of the classic mode: the condition column may have been
        // dropped since the job was created, or left out of the columns of a partial update.
        if (kafkaScanRanges != null) {
            Load.checkMergeCondition(mergeConditionStr, olapDestTable, destColumns, missAutoIncrementColumn);
        }

        generateTupleDescriptor(destColumns, isPrimaryKey);

        // 2. Prepare scan nodes
        ScanNode scanNode = prepareScanNodes();

        // 3. Exchange node for primary table
        PlanFragment sinkFragment = null;
        boolean needShufflePlan = false;
        boolean forceReplicatedStorage = false;
        if (Config.enable_shuffle_load && needShufflePlan()) {
            if (!Config.eliminate_shuffle_load_by_replicated_storage && !syncStreamLoad) {
                // scan fragment
                PlanFragment scanFragment = new PlanFragment(new PlanFragmentId(0), scanNode, DataPartition.RANDOM);
                scanFragment.setParallelExecNum(parallelInstanceNum);

                fragments.add(scanFragment);

                // Exchange node
                List<Column> keyColumns = olapDestTable.getKeyColumnsByIndexMetaId(olapDestTable.getBaseIndexMetaId());
                List<Expr> partitionExprs = Lists.newArrayList();
                keyColumns.forEach(column -> {
                    partitionExprs.add(new SlotRef(tupleDesc.getColumnSlot(column.getName())));
                });

                DataPartition dataPartition = new DataPartition(TPartitionType.HASH_PARTITIONED, partitionExprs);
                ExchangeNode exchangeNode = new ExchangeNode(new PlanNodeId(planNodeGenerator.getNextId().asInt()),
                        scanFragment.getPlanRoot(), dataPartition);

                // add exchange node to scan fragment and sink fragment
                sinkFragment = new PlanFragment(new PlanFragmentId(1), exchangeNode, dataPartition);
                exchangeNode.setFragment(sinkFragment);
                scanFragment.setDestination(exchangeNode);
                scanFragment.setOutputPartition(dataPartition);

                needShufflePlan = true;
            } else {
                forceReplicatedStorage = true;
            }
        }

        // 4. Prepare sink fragment
        List<Long> partitionIds = getAllPartitionIds();
        if (!needShufflePlan) {
            sinkFragment = new PlanFragment(new PlanFragmentId(0), scanNode, DataPartition.RANDOM);
        }
        prepareSinkFragment(sinkFragment, partitionIds, true, forceReplicatedStorage);
        if (this.context != null) {
            if (needShufflePlan) {
                sinkFragment.setPipelineDop(1);
                sinkFragment.setParallelExecNum(parallelInstanceNum);
                sinkFragment.setForceSetTableSinkDop();
            } else {
                sinkFragment.setPipelineDop(parallelInstanceNum);
                sinkFragment.setParallelExecNum(1);
            }
            sinkFragment.setHasOlapTableSink();
            sinkFragment.setForceAssignScanRangesPerDriverSeq();
        } else {
            sinkFragment.setPipelineDop(1);
            sinkFragment.setParallelExecNum(parallelInstanceNum);
        }
        // load from local file does not require too much concurrency to maximize disk performance.
        // Too much concurrency can easily lead to performance degradation and long tail.
        if (fileGroups != null && !fileGroups.isEmpty()
                && fileGroups.get(0).getFilePaths() != null
                && fileGroups.get(0).getFilePaths().get(0).toLowerCase().startsWith("file:")) {
            sinkFragment.setPipelineDop(1);
            sinkFragment.setParallelExecNum(1);
        }
        fragments.add(sinkFragment);

        // 5. finalize
        for (PlanFragment fragment : fragments) {
            fragment.createDataSink(TResultSinkType.MYSQL_PROTOCAL);
        }
        Collections.reverse(fragments);
    }

    private void generateTupleDescriptor(List<Column> destColumns, boolean isPrimaryKey) throws StarRocksException {
        this.tupleDesc = descTable.createTupleDescriptor("DestTableTupleDescriptor");
        boolean isAggregateKey = ((OlapTable) destTable).getKeysType() == KeysType.AGG_KEYS;
        // Add column slotDesc for dest table
        for (Column col : destColumns) {
            SlotDescriptor slotDesc = descTable.addSlotDescriptor(tupleDesc);
            slotDesc.setIsMaterialized(true);
            slotDesc.setType(col.getType());
            slotDesc.setColumn(col);
            slotDesc.setIsNullable(col.isAllowNull());
            if (routimeStreamLoadNegative && !col.isKey() && col.getAggregationType() != AggregateType.SUM
                    && !(isAggregateKey && col.isInternalGeneratedPartitionColumn())) {
                throw new DdlException("Column is not SUM AggreateType. column:" + col.getName());
            }

            if (col.getType().isVarchar() && enableDictOptimize
                    && IDictManager.getInstance().hasGlobalDict(destTable.getId(),
                    col.getColumnId())) {
                Optional<ColumnDict> dict = IDictManager.getInstance().getGlobalDict(destTable.getId(), col.getColumnId());
                dict.ifPresent(columnDict -> globalDicts.add(new Pair<>(slotDesc.getId().asInt(), columnDict)));
            }
        }
        // Add op type slotdesc for primary tabale
        if (isPrimaryKey) {
            if (flexiblePartialUpdate) {
                // The per-row column-set id, immediately before "__op" so that "__op" stays the last column.
                SlotDescriptor csetSlot = descTable.addSlotDescriptor(tupleDesc);
                csetSlot.setIsMaterialized(true);
                csetSlot.setColumn(new Column(Load.LOAD_CSET_COLUMN, IntegerType.SMALLINT));
                csetSlot.setIsNullable(false);
            }
            SlotDescriptor slotDesc = descTable.addSlotDescriptor(tupleDesc);
            slotDesc.setIsMaterialized(true);
            slotDesc.setColumn(new Column(Load.LOAD_OP_COLUMN, IntegerType.TINYINT));
            slotDesc.setIsNullable(false);
        }
        descTable.computeMemLayout();
    }

    private ScanNode prepareScanNodes() throws StarRocksException {
        ScanNode scanNode = null;
        if (this.etlJobType == EtlJobType.BROKER) {
            FileScanNode fileScanNode = new FileScanNode(new PlanNodeId(planNodeGenerator.getNextId().asInt()),
                    tupleDesc,
                    "FileScanNode", fileStatusesList, filesAdded, computeResource);
            fileScanNode.setLoadInfo(loadJobId, txnId, destTable, brokerDesc, fileGroups, strictMode,
                    parallelInstanceNum);
            fileScanNode.setUseVectorizedLoad(true);
            fileScanNode.setJSONOptions(jsonOptions);
            fileScanNode.init(descTable);
            fileScanNode.finalizeStats();
            fileScanNode.setComputeResource(computeResource);
            scanNode = fileScanNode;
        } else if (this.etlJobType == EtlJobType.STREAM_LOAD || this.etlJobType == EtlJobType.ROUTINE_LOAD) {
            StreamLoadScanNode streamScanNode = new StreamLoadScanNode(loadId, new PlanNodeId(0), tupleDesc,
                    destTable, streamLoadInfo, dbName, label, parallelInstanceNum, txnId, computeResource);
            streamScanNode.setNeedAssignBE(true);
            streamScanNode.setSyncStreamLoad(syncStreamLoad);
            streamScanNode.setSyncStreamLoadBackendId(syncStreamLoadBackendId);
            if (enableBatchWrite) {
                streamScanNode.setBatchWrite(batchWriteIntervalMs, batchWriteParameters, batchWriteBackendIds);
            }
            if (kafkaScanRanges != null) {
                streamScanNode.setKafkaScanRanges(kafkaScanRanges);
            }
            streamScanNode.setUseVectorizedLoad(true);
            streamScanNode.init(descTable);
            streamScanNode.finalizeStats();
            streamScanNode.setComputeResource(computeResource);
            scanNode = streamScanNode;
        }
        scanNodes.add(scanNode);
        return scanNode;
    }

    private boolean checkNullExprInAutoIncrement() {
        boolean nullExprInAutoIncrement = false;
        for (ScanNode node : scanNodes) {
            if (this.etlJobType == EtlJobType.BROKER) {
                if (((FileScanNode) node).nullExprInAutoIncrement()) {
                    nullExprInAutoIncrement = true;
                }
            } else if (this.etlJobType == EtlJobType.STREAM_LOAD || this.etlJobType == EtlJobType.ROUTINE_LOAD) {
                if (((StreamLoadScanNode) node).nullExprInAutoIncrement()) {
                    nullExprInAutoIncrement = true;
                }
            }

            if (nullExprInAutoIncrement) {
                break;
            }
        }

        return nullExprInAutoIncrement;
    }

    private void prepareSinkFragment(PlanFragment sinkFragment, List<Long> partitionIds,
                                     boolean completeTabletSink, boolean forceReplicatedStorage) throws
            StarRocksException {
        DataSink dataSink = null;
        if (destTable instanceof OlapTable) {
            // 4. Olap table sink
            OlapTable olapTable = (OlapTable) destTable;
            boolean enableAutomaticPartition;
            if (fileGroups != null && fileGroups.stream().anyMatch(BrokerFileGroup::isSpecifyPartition)) {
                enableAutomaticPartition = false;
            } else if (streamLoadInfo != null && streamLoadInfo.isSpecifiedPartitions()
                    && !streamLoadInfo.getPartitions().getPartitionNames().isEmpty()) {
                // A stream or routine load that names its partitions writes only to them, as StreamLoadPlanner plans
                // it: the BE filters a row outside them. With automatic partitioning on, the BE asks the FE for that
                // row's partition instead, which creates one or hands back an existing one the load did not name.
                // A header of only commas names none, and getAllPartitionIds() returns all of the table's partitions.
                enableAutomaticPartition = false;
            } else {
                enableAutomaticPartition = olapTable.supportedAutomaticPartition();
            }
            Preconditions.checkState(!CollectionUtils.isEmpty(partitionIds));
            dataSink = new OlapTableSink(olapTable, tupleDesc, partitionIds,
                    olapTable.writeQuorum(), forceReplicatedStorage ? true : ((OlapTable) destTable).enableReplicatedStorage(),
                    checkNullExprInAutoIncrement(), enableAutomaticPartition, computeResource);
            // Stream/routine loads planned through LoadPlanner (transaction stream load via
            // StreamLoadTask, batch write via MergeCommitTask) must be flagged as streaming so
            // OlapTableSink applies the conservative initial-open-partition default, matching the
            // StreamLoadPlanner path. Broker load (EtlJobType.BROKER) is intentionally excluded.
            ((OlapTableSink) dataSink).setIsStreamingLoad(
                    this.etlJobType == EtlJobType.STREAM_LOAD || this.etlJobType == EtlJobType.ROUTINE_LOAD);
            if (this.missAutoIncrementColumn == Boolean.TRUE) {
                ((OlapTableSink) dataSink).setMissAutoIncrementColumn();
            }
            if (olapTable.getAutomaticBucketSize() > 0) {
                ((OlapTableSink) dataSink).setAutomaticBucketSize(olapTable.getAutomaticBucketSize());
            }
            ((OlapTableSink) dataSink).setFlexiblePartialUpdate(flexiblePartialUpdate);
            if (completeTabletSink) {
                ((OlapTableSink) dataSink).init(loadId, txnId, dbId, timeoutS);
                ((OlapTableSink) dataSink).setPartialUpdateMode(partialUpdateMode);
                ((OlapTableSink) dataSink).setEstimatedWriteBytes(totalSourceFileBytes());
                // The knobs as the session that SUBMITTED this load had them, not as whatever session
                // plans it now -- see MultiNodeWriteSettings.fromPersisted.
                ((OlapTableSink) dataSink).setMultiNodeWriteSettings(
                        OlapTableSink.MultiNodeWriteSettings.fromPersisted(sessionVariables));
                ((OlapTableSink) dataSink).complete(mergeConditionStr);
            }
            // if sink is OlapTableSink Assigned to Be execute this sql [cn execute OlapTableSink will crash]
            context.getSessionVariable().setPreferComputeNode(false);
            context.getSessionVariable().setUseComputeNodes(0);
        } else {
            throw new SemanticException("Unknown table type " + destTable.getType());
        }
        sinkFragment.setSink(dataSink);
        // After data loading, we need to check the global dict for low cardinality
        // string column
        // whether update.
        sinkFragment.setLoadGlobalDicts(globalDicts);
    }

    public void completeTableSink(long txnId) throws AnalysisException, StarRocksException {
        if (destTable instanceof OlapTable) {
            OlapTableSink dataSink = (OlapTableSink) fragments.get(0).getSink();
            dataSink.init(loadId, txnId, dbId, timeoutS);
            dataSink.setPartialUpdateMode(partialUpdateMode);
            dataSink.complete(mergeConditionStr);
        }
        this.txnId = txnId;
    }

    private List<Long> getAllPartitionIds() throws LoadException {
        Set<Long> partitionIds = Sets.newHashSet();
        OlapTable olapDestTable = (OlapTable) destTable;
        if (this.etlJobType == EtlJobType.BROKER) {
            if (CollectionUtils.isNotEmpty(fileGroups)) {
                BrokerFileGroup brokerFileGroup = fileGroups.get(0);
                // all file group in fileGroups should have same partitions, so only need to get
                // partition ids
                // from one of these file groups
                if (brokerFileGroup.getPartitionIds() != null) {
                    partitionIds.addAll(brokerFileGroup.getPartitionIds());
                }
            }
        } else if (this.etlJobType == EtlJobType.STREAM_LOAD || this.etlJobType == etlJobType.ROUTINE_LOAD) {
            PartitionNames partitionNames = streamLoadInfo.getPartitions();
            if (partitionNames != null) {
                for (String partName : partitionNames.getPartitionNames()) {
                    Partition part = olapDestTable.getPartition(partName, partitionNames.isTemp());
                    if (part == null) {
                        throw new LoadException("unknown partition " + partName + " in table " + destTable.getName());
                    }
                    partitionIds.add(part.getId());
                }
            }
        }

        if (partitionIds.isEmpty()) {
            for (Partition partition : destTable.getPartitions()) {
                partitionIds.add(partition.getId());
            }
        }

        // If this is a dynamic partitioned table, it will take some time to create the
        // partition after the
        // table is created, a exception needs to be thrown here
        if (partitionIds.isEmpty()) {
            throw new LoadException("data cannot be inserted into table with empty partition. " +
                    "Use `SHOW PARTITIONS FROM " + destTable.getName() +
                    "` to see the currently partitions of this table. ");
        }

        return Lists.newArrayList(partitionIds);
    }

    public void updateLoadInfo(TUniqueId loadId) {
        for (PlanFragment planFragment : fragments) {
            if (!(planFragment.getSink() instanceof OlapTableSink
                    && planFragment.getPlanRoot() instanceof FileScanNode)) {
                continue;
            }

            // when retry load by reusing this plan in load process, the load_id should be
            // changed
            OlapTableSink olapTableSink = (OlapTableSink) planFragment.getSink();
            olapTableSink.updateLoadId(loadId);
            LOG.info("update olap table sink's load id to {}, job: {}", DebugUtil.printId(loadId), loadJobId);

            // update backend and broker
            FileScanNode fileScanNode = (FileScanNode) planFragment.getPlanRoot();
            fileScanNode.updateScanRangeLocations();
        }
    }

    public Boolean needShufflePlan() {
        OlapTable olapDestTable = (OlapTable) destTable;
        if (KeysType.DUP_KEYS.equals(olapDestTable.getKeysType())) {
            return false;
        }

        if (olapDestTable.getDefaultReplicationNum() <= 1) {
            return false;
        }

        if (olapDestTable.enableReplicatedStorage()) {
            return false;
        }

        if (KeysType.AGG_KEYS.equals(olapDestTable.getKeysType())) {
            for (Map.Entry<Long, List<Column>> entry : olapDestTable.getIndexMetaIdToSchema().entrySet()) {
                List<Column> schema = entry.getValue();
                for (Column column : schema) {
                    // The generated partition column is REPLACE on aggregate tables but is functionally
                    // determined by the key columns, so replicas cannot diverge on it and it does not
                    // require a shuffle.
                    if (column.isInternalGeneratedPartitionColumn()) {
                        continue;
                    }
                    if (column.getAggregationType() == AggregateType.REPLACE
                            || column.getAggregationType() == AggregateType.REPLACE_IF_NOT_NULL) {
                        return true;
                    }
                }
            }
            return false;
        }

        return true;
    }

    public ConnectContext getContext() {
        return context;
    }

    public DescriptorTable getDescTable() {
        return descTable;
    }

    public long getLoadJobId() {
        return loadJobId;
    }

    public void setLoadJobId(long loadJobId) {
        this.loadJobId = loadJobId;
    }

    public TUniqueId getLoadId() {
        return loadId;
    }

    public List<PlanFragment> getFragments() {
        return fragments;
    }

    public ExecPlan getExecPlan() {
        return new ExecPlan(context, fragments);
    }

    public List<ScanNode> getScanNodes() {
        return scanNodes;
    }

    public long getStartTime() {
        return startTime;
    }

    public void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    public String getTimeZone() {
        return timezone;
    }

    public long getTimeout() {
        return timeoutS;
    }

    public void setExecMemLimit(long execMemLimit) {
        this.execMemLimit = execMemLimit;
    }

    public long getExecMemLimit() {
        return execMemLimit;
    }

    public void setLoadMemLimit(long loadMemLimit) {
        this.loadMemLimit = loadMemLimit;
    }

    public long getLoadMemLimit() {
        return loadMemLimit;
    }

    public EtlJobType getEtlJobType() {
        return etlJobType;
    }

    public Map<String, String> getSessionVariables() {
        return sessionVariables;
    }

    // Bytes of source this load will read, summed from the file list the job already resolved.
    //
    // Unlike the INSERT path this is measured, not estimated -- but it is measured on the SOURCE, so a
    // compressed or columnar input understates what actually gets written. That direction is the safe
    // one here: it can only narrow the write set, never widen it past the node bound.
    //
    // Returns -1 when there is no file list (a streaming ingest reaches this planner too), which the
    // sink reads as "no estimate" and leaves the node count to the bound alone.
    private long totalSourceFileBytes() {
        if (fileStatusesList == null) {
            return -1;
        }
        long total = 0;
        for (List<TBrokerFileStatus> group : fileStatusesList) {
            if (group == null) {
                continue;
            }
            for (TBrokerFileStatus file : group) {
                if (file != null && file.size > 0) {
                    total += file.size;
                }
            }
        }
        return total > 0 ? total : -1;
    }

}
