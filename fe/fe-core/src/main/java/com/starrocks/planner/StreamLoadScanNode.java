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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/StreamLoadScanNode.java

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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.CsvFormat;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.load.Load;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TBrokerRangeDesc;
import com.starrocks.thrift.TBrokerScanRange;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.thrift.TEnvelopeType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.thrift.TFileScanNode;
import com.starrocks.thrift.TKafkaScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.type.HLLType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static com.starrocks.catalog.DefaultExpr.isValidDefaultFunction;



/**
 * used to scan from stream
 */
public class StreamLoadScanNode extends LoadScanNode {
    private static final Logger LOG = LogManager.getLogger(StreamLoadScanNode.class);

    private TUniqueId loadId;
    // TODO(zc): now we use scanRange
    // input parameter
    private Table dstTable;
    private StreamLoadInfo streamLoadInfo;
    private int numInstances;

    private List<TScanRangeLocations> locationsList = Lists.newArrayList();

    // columns in column list is case insensitive
    private Map<String, SlotDescriptor> slotDescByName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
    private Map<String, Expr> exprsByName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);

    // Use vectorized load for improving load performance
    // 1. now for orcfile only
    // 2. remove cast string, and transform data from orig datatype directly
    // 3. use vectorized engine
    private boolean useVectorizedLoad;

    private boolean needAssignBE;

    private boolean enableBatchWrite = false;
    // Classic synchronous stream load on the pipeline engine: assign a BE (needAssignBE) so
    // the scan is morsel-based, but keep the REAL load id and DO NOT set channel_id, so BE reads
    // the LoadStreamMgr pipe already registered by the HTTP stream-load action instead of creating
    // a channel pipe that would clobber it. See FrontendServiceImpl.streamLoadPutImpl.
    private boolean syncStreamLoad = false;
    // For classic synchronous stream load, the BE that received the HTTP request and owns the
    // StreamLoadPipe (its LoadStreamMgr holds the load_id pipe). The scan MUST run there, so we
    // pin the scan-range location to this BE instead of picking one at random. -1 = not pinned.
    private long syncStreamLoadBackendId = -1;
    private int batchWriteIntervalMs;
    private ImmutableMap<String, String> batchWriteParameters;
    private Set<Long> batchWriteBackendIds;
    // Routine load in the coordinated execution mode: one scan range per <node id, Kafka partitions>. Each range
    // reads its own pipe, which the node fills from Kafka, so it gets a fresh load id and no channel id.
    private List<Pair<Long, TKafkaScanRange>> kafkaScanRanges;

    private List<ComputeNode> computeNodes;
    private int nextBe = 0;
    private final Random random = new Random(System.currentTimeMillis());
    private String dbName;
    private String label;
    private long txnId;
    private int curChannelId;

    private static class ParamCreateContext {
        public TBrokerScanRangeParams params;
        public TupleDescriptor tupleDescriptor;
    }

    private ParamCreateContext paramCreateContext;
    private boolean nullExprInAutoIncrement;
    private DescriptorTable descriptorTable;

    // used to construct for streaming loading
    public StreamLoadScanNode(TUniqueId loadId, PlanNodeId id, TupleDescriptor tupleDesc, Table dstTable, StreamLoadInfo streamLoadInfo) {
        super(id, tupleDesc, "StreamLoadScanNode");
        this.loadId = loadId;
        this.dstTable = dstTable;
        this.streamLoadInfo = streamLoadInfo;
        this.useVectorizedLoad = false;
        this.numInstances = 1;
        this.nextBe = 0;
        this.needAssignBE = false;
        this.nullExprInAutoIncrement = true;
    }

    public StreamLoadScanNode(
            TUniqueId loadId, PlanNodeId id, TupleDescriptor tupleDesc, Table dstTable,
            StreamLoadInfo streamLoadInfo, String dbName, String label,
            int numInstances, long txnId, ComputeResource computeResource) {
        super(id, tupleDesc, "StreamLoadScanNode");
        this.loadId = loadId;
        this.dstTable = dstTable;
        this.streamLoadInfo = streamLoadInfo;
        this.useVectorizedLoad = false;
        this.dbName = dbName;
        this.label = label;
        this.numInstances = numInstances;
        this.nextBe = 0;
        this.needAssignBE = false;
        this.txnId = txnId;
        this.curChannelId = 0;
        this.nullExprInAutoIncrement = true;
        this.computeResource = computeResource;
    }

    public void setUseVectorizedLoad(boolean useVectorizedLoad) {
        this.useVectorizedLoad = useVectorizedLoad;
    }

    public void setNeedAssignBE(boolean needAssignBE) {
        this.needAssignBE = needAssignBE;
    }

    public void setSyncStreamLoad(boolean syncStreamLoad) {
        this.syncStreamLoad = syncStreamLoad;
    }

    public void setSyncStreamLoadBackendId(long syncStreamLoadBackendId) {
        this.syncStreamLoadBackendId = syncStreamLoadBackendId;
    }

    public void setBatchWrite(int batchWriteIntervalMs, ImmutableMap<String, String> loadParameters, Set<Long> batchWriteBackendIds) {
        setNeedAssignBE(true);
        this.enableBatchWrite = true;
        this.batchWriteIntervalMs = batchWriteIntervalMs;
        this.batchWriteParameters = loadParameters;
        this.batchWriteBackendIds = new HashSet<>(batchWriteBackendIds);
    }

    public void setKafkaScanRanges(List<Pair<Long, TKafkaScanRange>> kafkaScanRanges) {
        setNeedAssignBE(true);
        this.kafkaScanRanges = kafkaScanRanges;
    }

    public boolean nullExprInAutoIncrement() {
        return nullExprInAutoIncrement;
    }

    public void init(DescriptorTable descriptorTable) throws StarRocksException {
        // can't call super.init(), because after super.init, conjuncts would be null
        if (needAssignBE) {
            assignBackends();
        }

        this.descriptorTable = descriptorTable;
        paramCreateContext = new ParamCreateContext();
        initParams();
    }

    // Called from init, construct source tuple information
    private void initParams() throws StarRocksException {
        if (streamLoadInfo.getEnvelope() == TEnvelopeType.DEBEZIUM
                && dstTable instanceof OlapTable
                && ((OlapTable) dstTable).getKeysType() != KeysType.PRIMARY_KEYS) {
            throw new StarRocksException(
                    "envelope=debezium is only supported on PRIMARY KEY tables");
        }

        TBrokerScanRangeParams params = new TBrokerScanRangeParams();
        paramCreateContext.params = params;

        if (streamLoadInfo.getColumnSeparator() != null) {
            String sep = streamLoadInfo.getColumnSeparator().getColumnSeparator();
            byte[] setBytes = sep.getBytes(StandardCharsets.UTF_8);
            params.setColumn_separator(setBytes[0]);
            if (setBytes.length > CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH) {
                ErrorReport.reportUserException(ErrorCode.ERR_ILLEGAL_BYTES_LENGTH, "column separator", 1,
                        CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH);
            }
            if (setBytes.length > 1) {
                params.setMulti_column_separator(sep);
            }
        } else {
            params.setColumn_separator((byte) '\t');
        }
        if (streamLoadInfo.getRowDelimiter() != null) {
            String sep = streamLoadInfo.getRowDelimiter().getRowDelimiter();
            byte[] sepBytes = sep.getBytes(StandardCharsets.UTF_8);
            params.setRow_delimiter(sepBytes[0]);
            if (sepBytes.length > CsvFormat.MAX_ROW_DELIMITER_LENGTH) {
                ErrorReport.reportUserException(ErrorCode.ERR_ILLEGAL_BYTES_LENGTH, "row delimiter",
                        1, CsvFormat.MAX_ROW_DELIMITER_LENGTH);
            }
            if (sepBytes.length > 1) {
                params.setMulti_row_delimiter(sep);
            }
        } else {
            params.setRow_delimiter((byte) '\n');
        }
        params.setTrim_space(streamLoadInfo.getTrimSpace());
        params.setSkip_header(streamLoadInfo.getSkipHeader());
        params.setEnclose(streamLoadInfo.getEnclose());
        params.setEscape(streamLoadInfo.getEscape());
        params.setStrict_mode(streamLoadInfo.isStrictMode());
        params.setJson_file_size_limit(Config.json_file_size_limit);
        if (streamLoadInfo.getConfluentSchemaRegistryUrl() != null) {
            params.setConfluent_schema_registry_url(streamLoadInfo.getConfluentSchemaRegistryUrl());
        }
        initColumns();
        initWhereExpr(streamLoadInfo.getWhereExpr());
    }

    private void initColumns() throws StarRocksException {
        paramCreateContext.tupleDescriptor = descriptorTable.createTupleDescriptor("StreamLoadScanNode");
        Load.initColumns(dstTable, streamLoadInfo.getColumnExprDescs(), null /* no hadoop function */,
                exprsByName, descriptorTable, paramCreateContext.tupleDescriptor, slotDescByName,
                paramCreateContext.params, true, useVectorizedLoad, Lists.newArrayList(),
                streamLoadInfo.getFormatType() == TFileFormatType.FORMAT_JSON, streamLoadInfo.isPartialUpdate(),
                streamLoadInfo.isFlexiblePartialUpdate(), streamLoadInfo.getRoutineLoadSourceType(),
                streamLoadInfo.getMetadata());
    }

    @Override
    public void finalizeStats() throws StarRocksException, StarRocksException {
        finalizeParams();
    }

    private void assignBackends() throws StarRocksException {
        if (syncStreamLoad && syncStreamLoadBackendId > 0) {
            // Classic synchronous stream load: pin the scan to the BE that received the HTTP
            // request and owns the StreamLoadPipe, so the connector scan reads that BE's pipe.
            ComputeNode computeNode = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                    .getBackendOrComputeNode(syncStreamLoadBackendId);
            if (computeNode == null) {
                throw new StarRocksException(
                        String.format("Can't find stream load backend [%s]", syncStreamLoadBackendId));
            }
            // Do NOT fail on FE-side heartbeat liveness here: the pinned BE is the one that just
            // received the load body and owns the StreamLoadPipe, so it is executing regardless of a
            // transient heartbeat lag. Legacy stream load never consults FE liveness either.
            if (!computeNode.isAvailable()) {
                LOG.warn("Pinned stream load backend [{}] is marked not-available by FE heartbeat; " +
                        "proceeding anyway since it owns the load pipe", syncStreamLoadBackendId);
            }
            computeNodes = Lists.newArrayList(computeNode);
        } else if (enableBatchWrite) {
            computeNodes = Lists.newArrayList();
            for (long backendId : batchWriteBackendIds) {
                // backendId is assigned by CoordinatorBackendAssignerImpl which have considered to use
                // backend or cn for different deployment mode. Here just try to get the node from both
                ComputeNode computeNode = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(backendId);
                if (computeNode == null) {
                    throw new StarRocksException(String.format("Can't find batch write backend [%s]", backendId));
                }
                if (!computeNode.isAvailable()) {
                    throw new StarRocksException(String.format("Batch write backend [%s] is not available", backendId));
                }
                computeNodes.add(computeNode);
            }
        } else if (kafkaScanRanges != null) {
            computeNodes = Lists.newArrayList();
            for (Pair<Long, TKafkaScanRange> range : kafkaScanRanges) {
                ComputeNode computeNode = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                        .getBackendOrComputeNode(range.first);
                if (computeNode == null || !computeNode.isAvailable()) {
                    throw new StarRocksException(String.format("Routine load node [%s] is not available", range.first));
                }
                computeNodes.add(computeNode);
            }
        } else {
            computeNodes = getAvailableComputeNodes(computeResource);
            Collections.shuffle(computeNodes, random);
        }
        if (computeNodes.isEmpty()) {
            throw new StarRocksException("No available backends: " + computeResource);
        }
    }

<<<<<<< HEAD
=======
    /**
     * The expression to fill a column with when a row's JSON object has no key for it. This is the
     * same expression the plan would use had the column been left off the columns list, so a filled
     * value means exactly what a DEFAULT already means for a load.
     *
     * <p>Returns null when the column must not be filled. A column rows merge on is refused: a
     * primary, unique or aggregate key identifies a row, so filling it from a default would give
     * every row missing that key the same key, and they would replace or aggregate into one another.
     * A duplicate key table's key is only a sort key, so it is filled like any other column. A
     * REPLACE_IF_NOT_NULL column is refused for the same reason partial_update is: absence is how
     * that column keeps its stored value, so filling it would overwrite the value the user meant to
     * keep. A column with no usable default is also refused, which leaves today's NULL behavior in
     * place. So is a JSON or complex typed column that this load reads as text, for the reason
     * given on {@link #isReadAsTextButNotDeclaredText}.
     *
     * <p>A BITMAP or HLL column is refused too. Its DEFAULT is the empty string the table gives
     * every such column, not something the user declared, so there is nothing to honor. It also
     * cannot be carried: the scanner reads a BITMAP source slot as text and has no conversion from
     * a BITMAP value to text, so the default would fail the scan before any row is read.
     */
    private Expr buildDefaultExprForAbsentKey(SlotDescriptor dstSlotDesc, SlotDescriptor srcSlotDesc)
            throws StarRocksException {
        Column column = dstSlotDesc.getColumn();
        if (column.isKey() && !isDuplicateKeyTable()) {
            return null;
        }
        if (column.isAutoIncrement()) {
            return null;
        }
        if (column.getAggregationType() == AggregateType.REPLACE_IF_NOT_NULL) {
            return null;
        }
        if (isReadAsTextButNotDeclaredText(dstSlotDesc, srcSlotDesc)) {
            return null;
        }
        if (column.getType().isBitmapType() || column.getType().isHllType()) {
            return null;
        }
        Expr expr = buildDefaultExpr(column);
        if (expr == null) {
            return null;
        }
        // Cast the way the plan casts a default for a column that was left off the columns list, so
        // the two paths agree on the value and not just on which expression produced it.
        return castToSlot(dstSlotDesc, expr);
    }

    /**
     * Whether this load reads the column as text even though the column is not declared as text,
     * and the declared type is one that cannot survive the trip.
     *
     * <p>{@link Load#initColumns} gives a table column's source slot either the column's own type
     * or plain VARCHAR. It picks VARCHAR whenever the column appears in the arguments of any entry
     * in the column expression list, because the schema type and the type that expression implies
     * can disagree. Three things put a column in that list: a mapping expression the caller wrote
     * in the columns header, a generated column whose expression reads it, which is added for
     * every generated column whether or not a columns header was sent, and a column with a shadow
     * twin while a schema change on it is in progress.
     *
     * <p>Comparing the two types spots all three, because it looks at the effect rather than the
     * cause. The comparison accounts for length, so a VARCHAR column referenced by a mapping is
     * correctly seen as retyped, which is why the declared type is checked as well. On the non
     * vectorized path every source slot is text, so every JSON and complex column reads as retyped
     * here. That is the right answer rather than an accident, because on that path they really are
     * all read as text. Stream load always takes the vectorized path regardless.
     *
     * <p>Only JSON and the complex types are refused. Every other defaultable type reaches its
     * destination through text unharmed, either because the scanner already reads it as text or
     * because its text form converts back exactly. JSON does not, because converting it to text
     * unwraps a string and the destination then parses the contents as JSON again, so a string
     * default can come back as an array. The complex types have no conversion to text at all, and
     * the default is built when the scan opens, so attempting one fails the whole load before a
     * row is read, including rows that did supply the column.
     */
    private boolean isReadAsTextButNotDeclaredText(SlotDescriptor dstSlotDesc, SlotDescriptor srcSlotDesc) {
        if (srcSlotDesc == null) {
            return false;
        }
        Type dstType = dstSlotDesc.getColumn().getType();
        if (!dstType.isJsonType() && !dstType.isComplexType()) {
            return false;
        }
        return !dstType.equals(srcSlotDesc.getType());
    }

    /**
     * The column's DEFAULT as an expression, or null when it has none this load can use.
     *
     * <p>A constant DEFAULT is usually a rendered string, but a complex one such as
     * {@code ARRAY<INT> DEFAULT [1, 2]} is stored as an expression object instead, and for those
     * {@code calculatedDefaultValue()} returns null. Reading the expression object is what keeps
     * those columns from silently falling back to NULL.
     *
     * <p>Anything that cannot be turned into a usable expression returns null rather than throwing.
     * The column is supplied by this load, so refusing to fill it leaves the existing NULL behavior
     * in place; failing the load instead would break loads that work today.
     */
    private Expr buildDefaultExpr(Column column) {
        Column.DefaultValueType defaultValueType = column.getDefaultValueType();
        if (defaultValueType == Column.DefaultValueType.CONST) {
            if (column.getDefaultExpr() != null && column.getDefaultExpr().hasExprObject()) {
                return column.getDefaultExpr().obtainExpr();
            }
            String defaultValue = column.calculatedDefaultValue();
            return defaultValue == null ? null : new StringLiteral(defaultValue);
        }
        if (defaultValueType == Column.DefaultValueType.VARY
                && isValidDefaultFunction(column.getDefaultExpr().getExpr())) {
            return column.getDefaultExpr().obtainExpr();
        }
        return null;
    }

    /** Only a duplicate key table's key is a pure sort key, with no row merging behind it. */
    private boolean isDuplicateKeyTable() {
        return dstTable instanceof OlapTable
                && ((OlapTable) dstTable).getKeysType() == KeysType.DUP_KEYS;
    }

    // The source slots of the scan (srcSlotIds) that an expression of this load reads, in id order. A lambda argument is
    // a slot of the expression itself: it has no descriptor, or one that is not a source slot of the scan. An argument
    // named like a source field would be given that field's slot, so a flexible partial update refuses such a mapping
    // (Load.checkFlexiblePartialUpdate).
    @VisibleForTesting
    static List<Integer> sourceSlotIdsOf(Expr expr, Set<Integer> srcSlotIds) {
        List<SlotRef> slotRefs = Lists.newArrayList();
        expr.collect(SlotRef.class, slotRefs);
        Set<Integer> slotIds = new TreeSet<>();
        for (SlotRef slotRef : slotRefs) {
            if (slotRef.isFromLambda() || slotRef.getDesc() == null) {
                continue;
            }
            int slotId = slotRef.getSlotId().asInt();
            if (srcSlotIds.contains(slotId)) {
                slotIds.add(slotId);
            }
        }
        return Lists.newArrayList(slotIds);
    }

>>>>>>> 574503c51d2... [Enhancement][RB-101] Take flexible partial update columns from the JSON keys, keep columns for mappings and refuse where (#70978)
    private void finalizeParams() throws StarRocksException {
        boolean negative = streamLoadInfo.getNegative();
        Map<Integer, Integer> destSidToSrcSidWithoutTrans = Maps.newHashMap();
        Map<Integer, List<Integer>> flexibleDestSidToSrcSids = Maps.newHashMap();
        // Only the mappings of a flexible partial update look up the source slots they read.
        Set<Integer> srcSlotIds = streamLoadInfo.isFlexiblePartialUpdate() && paramCreateContext.params.isSetSrc_slot_ids()
                ? new HashSet<>(paramCreateContext.params.getSrc_slot_ids()) : Collections.emptySet();
        for (SlotDescriptor dstSlotDesc : desc.getSlots()) {
            if (!dstSlotDesc.isMaterialized()) {
                continue;
            }
            Expr expr = null;
            if (exprsByName != null) {
                expr = exprsByName.get(dstSlotDesc.getColumn().getName());
            }
            // A column of a flexible partial update that a columns mapping computes: a row updates it only when it
            // carries every source field the expression reads. "__op" is listed too, so that the json scanner knows
            // its source fields are read, but it is never a column of a row's set.
            if (expr != null && streamLoadInfo.isFlexiblePartialUpdate()) {
                flexibleDestSidToSrcSids.put(dstSlotDesc.getId().asInt(), sourceSlotIdsOf(expr, srcSlotIds));
            }
            if (expr == null) {
                SlotDescriptor srcSlotDesc = slotDescByName.get(dstSlotDesc.getColumn().getName());
                if (srcSlotDesc != null) {
                    destSidToSrcSidWithoutTrans.put(dstSlotDesc.getId().asInt(), srcSlotDesc.getId().asInt());
                    // If dest is allowed null, we set source to nullable
                    if (dstSlotDesc.getColumn().isAllowNull()) {
                        srcSlotDesc.setIsNullable(true);
                    }
                    SlotRef slotRef = new SlotRef(srcSlotDesc);
                    slotRef.setColumnName(dstSlotDesc.getColumn().getName());
                    expr = slotRef;
                } else {
                    Column column = dstSlotDesc.getColumn();
                    Column.DefaultValueType defaultValueType = column.getDefaultValueType();
                    if (defaultValueType == Column.DefaultValueType.CONST) {
                        expr = new StringLiteral(column.calculatedDefaultValue());
                    } else if (defaultValueType == Column.DefaultValueType.VARY) {
                        if (isValidDefaultFunction(column.getDefaultExpr().getExpr())) {
                            expr = column.getDefaultExpr().obtainExpr();
                        } else {
                            throw new StarRocksException("Column(" + column + ") has unsupported default value:"
                                    + column.getDefaultExpr().getExpr());
                        }
                    } else if (defaultValueType == Column.DefaultValueType.NULL) {
                        if (column.isAllowNull() || column.isAutoIncrement()) {
                            expr = NullLiteral.create(column.getType());
                            if (column.isAutoIncrement()) {
                                nullExprInAutoIncrement = false;
                            }
                        } else {
                            throw new AnalysisException("column has no source field, column=" + column.getName());
                        }
                    }
                }
            }

            // check hll_hash
            if (dstSlotDesc.getType().getPrimitiveType() == PrimitiveType.HLL) {
                if (!(expr instanceof FunctionCallExpr)) {
                    throw new AnalysisException("HLL column must use " + FunctionSet.HLL_HASH + " function, like "
                            + dstSlotDesc.getColumn().getName() + "=" + FunctionSet.HLL_HASH + "(xxx)");
                }
                FunctionCallExpr fn = (FunctionCallExpr) expr;
                if (!fn.getFunctionName().equalsIgnoreCase(FunctionSet.HLL_HASH)
                        && !fn.getFunctionName().equalsIgnoreCase("hll_empty")) {
                    throw new AnalysisException("HLL column must use " + FunctionSet.HLL_HASH + " function, like "
                            + dstSlotDesc.getColumn().getName() + "=" + FunctionSet.HLL_HASH
                            + "(xxx) or " + dstSlotDesc.getColumn().getName() + "=hll_empty()");
                }
                expr.setType(HLLType.HLL);
            }

            checkBitmapCompatibility(dstSlotDesc, expr);

            if (negative && dstSlotDesc.getColumn().getAggregationType() == AggregateType.SUM) {
                expr = new ArithmeticExpr(ArithmeticExpr.Operator.MULTIPLY, expr, new IntLiteral(-1));
                expr = ExprUtils.analyzeAndCastFold(expr);
            }
            expr = castToSlot(dstSlotDesc, expr);

            paramCreateContext.params.putToExpr_of_dest_slot(dstSlotDesc.getId().asInt(), ExprToThrift.treeToThrift(expr));
        }
        paramCreateContext.params.setDest_sid_to_src_sid_without_trans(destSidToSrcSidWithoutTrans);
        paramCreateContext.params.setSrc_tuple_id(paramCreateContext.tupleDescriptor.getId().asInt());
        paramCreateContext.params.setDest_tuple_id(desc.getId().asInt());
        if (streamLoadInfo.isFlexiblePartialUpdate()) {
            // Tells the BE json scanner that the plan carries the hidden per-row column-set slot and that it
            // must fill it; the scanner never infers it from the slot names.
            paramCreateContext.params.setFlexible_partial_update(true);
            if (!flexibleDestSidToSrcSids.isEmpty()) {
                paramCreateContext.params.setFlexible_dest_sid_to_src_sids(flexibleDestSidToSrcSids);
            }
        }
        if (needAssignBE) {
            paramCreateContext.params.setTxn_id(txnId);
            paramCreateContext.params.setDb_name(dbName);
            paramCreateContext.params.setTable_name(dstTable.getName());
            paramCreateContext.params.setLabel(label);
        } else if (streamLoadInfo.isFlexiblePartialUpdate()) {
            // The json scanner interns the per-row column sets in a dictionary keyed by the scan range's
            // txn_id, and the tablet writers look it up by the load's txn_id, so the two must be the same.
            // This node's own txnId is not set on this path; streamLoadInfo carries the load's.
            paramCreateContext.params.setTxn_id(streamLoadInfo.getTxnId());
        }

        paramCreateContext.tupleDescriptor.computeMemLayout();

        createScanRange();
    }

    private void createScanRange() throws StarRocksException {
        int rangeNum = kafkaScanRanges != null ? kafkaScanRanges.size() : this.numInstances;
        for (int i = 0; i < rangeNum; i++) {
            TBrokerScanRange brokerScanRange = new TBrokerScanRange();
            brokerScanRange.setParams(paramCreateContext.params);

            TBrokerRangeDesc rangeDesc = new TBrokerRangeDesc();
            rangeDesc.setFile_type(streamLoadInfo.getFileType());
            rangeDesc.setFormat_type(streamLoadInfo.getFormatType());
            if (rangeDesc.format_type == TFileFormatType.FORMAT_JSON) {
                if (!streamLoadInfo.getJsonPaths().isEmpty()) {
                    rangeDesc.setJsonpaths(streamLoadInfo.getJsonPaths());
                }
                if (!streamLoadInfo.getJsonRoot().isEmpty()) {
                    rangeDesc.setJson_root(streamLoadInfo.getJsonRoot());
                }
                rangeDesc.setStrip_outer_array(streamLoadInfo.isStripOuterArray());
            }
            if (streamLoadInfo.getEnvelope() != TEnvelopeType.NONE) {
                rangeDesc.setEnvelope(streamLoadInfo.getEnvelope());
            }
            if (rangeDesc.format_type == TFileFormatType.FORMAT_AVRO) {
                if (!streamLoadInfo.getJsonPaths().isEmpty()) {
                    rangeDesc.setJsonpaths(streamLoadInfo.getJsonPaths());
                }
            }
            rangeDesc.setSplittable(false);
            switch (streamLoadInfo.getFileType()) {
                case FILE_LOCAL:
                    rangeDesc.setPath(streamLoadInfo.getPath());
                    break;
                case FILE_STREAM:
                    rangeDesc.setPath("Invalid Path");
                    if (needAssignBE && !syncStreamLoad) {
                        rangeDesc.setLoad_id(UUIDUtil.genTUniqueId());
                    } else {
                        rangeDesc.setLoad_id(loadId);
                    }
                    break;
                default:
                    throw new StarRocksException("unsupported file type, type=" + streamLoadInfo.getFileType());
            }
            rangeDesc.setStart_offset(0);
            rangeDesc.setSize(-1);
            rangeDesc.setNum_of_columns_from_file(paramCreateContext.params.getSrc_slot_idsSize());
            rangeDesc.setCompression_type(streamLoadInfo.getPayloadCompressionType());
            brokerScanRange.addToRanges(rangeDesc);
            brokerScanRange.setBroker_addresses(Lists.newArrayList());
            if (kafkaScanRanges != null) {
                brokerScanRange.setKafka_scan_range(kafkaScanRanges.get(i).second);
            } else if (needAssignBE && !syncStreamLoad) {
                brokerScanRange.setChannel_id(curChannelId++);
                brokerScanRange.setEnable_batch_write(enableBatchWrite);
                brokerScanRange.setBatch_write_interval_ms(batchWriteIntervalMs);
                brokerScanRange.setBatch_write_parameters(batchWriteParameters);
            }
            TScanRangeLocations locations = new TScanRangeLocations();
            TScanRange scanRange = new TScanRange();
            scanRange.setBroker_scan_range(brokerScanRange);
            locations.setScan_range(scanRange);

            if (needAssignBE) {
                // a Kafka scan range runs on the node chosen for its instance, in the order of the ranges
                ComputeNode selectedBackend = computeNodes.get(nextBe++);
                nextBe = nextBe % computeNodes.size();
                TScanRangeLocation location = new TScanRangeLocation();
                location.setBackend_id(selectedBackend.getId());
                location.setServer(new TNetworkAddress(selectedBackend.getHost(), selectedBackend.getBePort()));
                locations.addToLocations(location);
            } else {
                locations.setLocations(Lists.newArrayList());
            }
            locationsList.add(locations);
        }
    }

    @Override
    protected void toThrift(TPlanNode planNode) {
        planNode.setNode_type(TPlanNodeType.FILE_SCAN_NODE);
        TFileScanNode fileScanNode = new TFileScanNode(desc.getId().asInt());
        fileScanNode.setEnable_pipeline_load(true);
        planNode.setFile_scan_node(fileScanNode);
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        return locationsList;
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        return "StreamLoadScanNode";
    }

    @Override
    public boolean canUsePipeLine() {
        return true;
    }
}
