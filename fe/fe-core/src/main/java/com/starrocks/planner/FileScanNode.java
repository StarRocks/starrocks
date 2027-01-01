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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/FileScanNode.java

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

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.BrokerTable;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FsBroker;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.CsvFormat;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.BrokerUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.fs.FileSystem;
import com.starrocks.fs.HdfsUtil;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.CsvSplitFinder;
import com.starrocks.load.Load;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.proto.PGetCsvSplitsResult;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.thrift.TBrokerRangeDesc;
import com.starrocks.thrift.TBrokerScanRange;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TEnvelopeType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TFileFormatType;
import com.starrocks.thrift.TFileScanNode;
import com.starrocks.thrift.TFileScanType;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.THdfsProperties;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.type.HLLType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.parquet.Strings;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import static com.starrocks.catalog.DefaultExpr.isValidDefaultFunction;

// Broker scan node
public class FileScanNode extends LoadScanNode {
    private static final Logger LOG = LogManager.getLogger(FileScanNode.class);
    private static final TBrokerFileStatusComparator T_BROKER_FILE_STATUS_COMPARATOR
            = new TBrokerFileStatusComparator();
    /**
     * Record boundaries are asked for at this fraction of an instance's share. A cut aimed at the end
     * of a share moves forward to the next boundary, so it then lands at most an eighth of a share
     * and one record past where it was aimed, instead of up to a whole share.
     */
    private static final long BOUNDARIES_PER_INSTANCE_SHARE = 8;
    /**
     * Requests for record boundaries a node is sent at once by one plan. Each holds a thread of the
     * node's load RPC pool, which also serves routine load, for as long as reading its files takes.
     * Up to this many files per node are each asked about alone; beyond it they share requests.
     */
    private static final int MAX_BOUNDARY_REQUESTS_PER_NODE = 4;

    public static class TBrokerFileStatusComparator implements Comparator<TBrokerFileStatus> {
        @Override
        public int compare(TBrokerFileStatus o1, TBrokerFileStatus o2) {
            if (o1.size < o2.size) {
                return -1;
            } else if (o1.size > o2.size) {
                return 1;
            }
            return 0;
        }
    }

    private static final Comparator SCAN_RANGE_LOCATIONS_COMPARATOR =
            Comparator.comparingLong(
                    (Pair<TScanRangeLocations, Long> o) -> o.second);

    private final Random random = new Random(System.currentTimeMillis());

    // File groups need to
    private List<TScanRangeLocations> locationsList;
    private PriorityQueue<Pair<TScanRangeLocations, Long>> locationsHeap;

    // used both for load statement and select statement
    private int parallelInstanceNum;
    private long bytesPerInstance;

    // Parameters need to process
    private long loadJobId = -1; // -1 means this scan node is not for a load job
    private long txnId = -1;
    private Table targetTable;
    private BrokerDesc brokerDesc;
    private List<BrokerFileGroup> fileGroups;
    private boolean strictMode = true;

    private List<List<TBrokerFileStatus>> fileStatusesList;
    // file num
    private int filesAdded;
    private long totalBytes = 0;

    private List<ComputeNode> nodes;
    private int nextBe = 0;

    // Use vectorized load for improving load performance
    // 1. now for orcfile only
    // 2. remove cast string, and transform data from orig datatype directly
    // 3. use vectorized engine
    private boolean useVectorizedLoad;

    private LoadJob.JSONOptions jsonOptions = new LoadJob.JSONOptions();
    
    private boolean flexibleColumnMapping = false;
    // When column mismatch, files query/load and other type load have different behaviors.
    // Query returns error, while load counts the filtered rows, and return error or not is based on max filter ratio,
    // files load will not filter rows if file column count is larger that the schema,
    // so need to check files query/load or other type load in scanner.
    // Currently only used in csv scanner.
    private TFileScanType fileScanType = TFileScanType.LOAD;

    private boolean nullExprInAutoIncrement;

    private DescriptorTable descriptorTable;

    private static class ParamCreateContext {
        public BrokerFileGroup fileGroup;
        public TBrokerScanRangeParams params;
        public TupleDescriptor tupleDescriptor;
        public Map<String, Expr> exprMap;
        public Map<String, SlotDescriptor> slotDescByName;
        public String timezone;
    }

    /**
     * A request for the record boundaries of some files, sent and not yet answered. {@code reply} is
     * null when the request could not be sent.
     */
    private static final class BoundaryRequest {
        private final List<TBrokerFileStatus> files;
        private final TNetworkAddress address;
        private final TBrokerScanRange scanRange;
        private final Future<PGetCsvSplitsResult> reply;

        private BoundaryRequest(List<TBrokerFileStatus> files, TNetworkAddress address, TBrokerScanRange scanRange,
                                Future<PGetCsvSplitsResult> reply) {
            this.files = files;
            this.address = address;
            this.scanRange = scanRange;
            this.reply = reply;
        }
    }

    private List<ParamCreateContext> paramCreateContexts;

    public FileScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName,
                        List<List<TBrokerFileStatus>> fileStatusesList, int filesAdded, ComputeResource computeResource) {
        super(id, desc, planNodeName);
        this.fileStatusesList = fileStatusesList;
        this.filesAdded = filesAdded;
        this.parallelInstanceNum = 1;
        this.useVectorizedLoad = false;
        this.nullExprInAutoIncrement = true;
        this.computeResource = computeResource;
    }

    public void init(DescriptorTable descriptorTable) throws StarRocksException {
        this.descriptorTable = descriptorTable;

        if (desc.getTable() != null) {
            Table tbl = desc.getTable();
            if (tbl instanceof BrokerTable) {
                BrokerTable brokerTable = (BrokerTable) tbl;
                try {
                    fileGroups = Lists.newArrayList(new BrokerFileGroup(brokerTable));
                } catch (AnalysisException e) {
                    throw new StarRocksException(e.getMessage());
                }
                brokerDesc = new BrokerDesc(brokerTable.getBrokerName(), brokerTable.getBrokerProperties());
            }
            targetTable = tbl;
        }

        // Get all broker file status
        assignBackends();
        getFileStatusAndCalcInstance();

        paramCreateContexts = Lists.newArrayList();
        for (BrokerFileGroup fileGroup : fileGroups) {
            ParamCreateContext context = new ParamCreateContext();
            context.fileGroup = fileGroup;
            context.timezone = TimeUtils.DEFAULT_TIME_ZONE;
            // csv/json/parquet load is controlled by Config::enable_vectorized_file_load
            // if Config::enable_vectorized_file_load is set true,
            // vectorized load will been enabled
            TFileFormatType format = Load.getFormatType(context.fileGroup.getFileFormat(), "");
            initParams(context);
            paramCreateContexts.add(context);
        }
    }

    // broker table is deprecated
    // TODO: remove
    private boolean isBrokerTable() {
        return desc.getTable() != null;
    }

    @Deprecated
    public void setLoadInfo(Table targetTable,
                            BrokerDesc brokerDesc,
                            List<BrokerFileGroup> fileGroups) {
        this.targetTable = targetTable;
        this.brokerDesc = brokerDesc;
        this.fileGroups = fileGroups;
    }

    public void setLoadInfo(long loadJobId,
                            long txnId,
                            Table targetTable,
                            BrokerDesc brokerDesc,
                            List<BrokerFileGroup> fileGroups,
                            boolean strictMode,
                            int parallelInstanceNum) {
        this.loadJobId = loadJobId;
        this.txnId = txnId;
        this.targetTable = targetTable;
        this.brokerDesc = brokerDesc;
        this.fileGroups = fileGroups;
        this.strictMode = strictMode;
        this.parallelInstanceNum = parallelInstanceNum;
    }

    public void setFlexibleColumnMapping(boolean enable) {
        this.flexibleColumnMapping = enable;
    }

    public void setFileScanType(TFileScanType fileScanType) {
        this.fileScanType = fileScanType;
    }

    public void setUseVectorizedLoad(boolean useVectorizedLoad) {
        this.useVectorizedLoad = useVectorizedLoad;
    }

    public void setJSONOptions(LoadJob.JSONOptions options) {
        this.jsonOptions = options;
    }

    public boolean nullExprInAutoIncrement() {
        return nullExprInAutoIncrement;
    }

    // Called from init, construct source tuple information
    private void initParams(ParamCreateContext context)
            throws StarRocksException {
        TBrokerScanRangeParams params = new TBrokerScanRangeParams();
        params.setHdfs_read_buffer_size_kb(Config.hdfs_read_buffer_size_kb);
        context.params = params;

        BrokerFileGroup fileGroup = context.fileGroup;
        List<String> filePaths = fileGroup.getFilePaths();
        if (!brokerDesc.hasBroker()) {
            if (filePaths.size() == 0) {
                throw new DdlException("filegroup number=" + fileGroups.size() + " is illegal");
            }

            String path = filePaths.get(0);
            if (fileScanType == TFileScanType.LOAD) {
                THdfsProperties hdfsProperties = new THdfsProperties();
                HdfsUtil.getTProperties(path, brokerDesc.getProperties(), hdfsProperties);
                params.setHdfs_properties(hdfsProperties);
            } else {
                // FILES_INSERT, FILES_QUERY
                FileSystem fs = FileSystem.getFileSystem(path, brokerDesc.getProperties());
                THdfsProperties hdfsProperties = fs.getHdfsProperties(path);
                params.setHdfs_properties(hdfsProperties);
            }
        }
        byte[] column_separator = fileGroup.getColumnSeparator().getBytes(StandardCharsets.UTF_8);
        byte[] row_delimiter = fileGroup.getRowDelimiter().getBytes(StandardCharsets.UTF_8);
        if (column_separator.length != 1) {
            if (column_separator.length > CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH) {
                ErrorReport.reportUserException(ErrorCode.ERR_ILLEGAL_BYTES_LENGTH, "column separator",
                        1, CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH);
            }
            params.setMulti_column_separator(fileGroup.getColumnSeparator());
        }
        if (row_delimiter.length != 1) {
            if (row_delimiter.length > CsvFormat.MAX_ROW_DELIMITER_LENGTH){
                ErrorReport.reportUserException(ErrorCode.ERR_ILLEGAL_BYTES_LENGTH, "row delimiter",
                        1, CsvFormat.MAX_ROW_DELIMITER_LENGTH);
            }
            params.setMulti_row_delimiter(fileGroup.getRowDelimiter());
        }

        params.setColumn_separator(column_separator[0]);
        params.setRow_delimiter(row_delimiter[0]);
        params.setStrict_mode(strictMode);
        params.setProperties(brokerDesc.getProperties());
        params.setUse_broker(brokerDesc.hasBroker());
        params.setSkip_header(fileGroup.getSkipHeader());
        params.setTrim_space(fileGroup.isTrimspace());
        params.setEnclose(fileGroup.getEnclose());
        params.setEscape(fileGroup.getEscape());
        params.setJson_file_size_limit(Config.json_file_size_limit);
        params.setFlexible_column_mapping(flexibleColumnMapping);
        params.setFile_scan_type(fileScanType);
        initColumns(context);
        initWhereExpr(fileGroup.getWhereExpr());
    }

    /**
     * This method is used to calculate the slotDescByName and exprMap.
     * The expr in exprMap is analyzed in this function.
     * The smap of slot which belongs to expr will be analyzed by src desc.
     * slotDescByName: the single slot from columns in load stmt
     * exprMap: the expr from column mapping in load stmt.
     *
     * @param context
     * @throws StarRocksException
     */
    private void initColumns(ParamCreateContext context) throws StarRocksException {
        context.tupleDescriptor = descriptorTable.createTupleDescriptor();
        // columns in column list is case insensitive
        context.slotDescByName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        context.exprMap = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);

        // for load job, column exprs is got from file group
        // for query, there is no column exprs, they will be got from table's schema in "Load.initColumns"
        List<ImportColumnDesc> columnExprs = Lists.newArrayList();
        List<String> columnsFromPath = Lists.newArrayList();
        if (!isBrokerTable()) {
            columnExprs = context.fileGroup.getColumnExprList();
            columnsFromPath = context.fileGroup.getColumnsFromPath();
        }

        // Json format type check does not need file path
        boolean isLoadJson = Load.getFormatType(context.fileGroup.getFileFormat(), "") == TFileFormatType.FORMAT_JSON;
        Load.initColumns(targetTable, columnExprs,
                context.fileGroup.getColumnToHadoopFunction(), context.exprMap, descriptorTable,
                context.tupleDescriptor, context.slotDescByName, context.params, true,
                useVectorizedLoad, columnsFromPath, isLoadJson);
    }

    private void finalizeParams(ParamCreateContext context) throws StarRocksException, AnalysisException {
        Map<String, SlotDescriptor> slotDescByName = context.slotDescByName;
        Map<String, Expr> exprMap = context.exprMap;
        Map<Integer, Integer> destSidToSrcSidWithoutTrans = Maps.newHashMap();

        boolean isNegative = context.fileGroup.isNegative();
        for (SlotDescriptor destSlotDesc : desc.getSlots()) {
            if (!destSlotDesc.isMaterialized()) {
                continue;
            }
            Expr expr = null;
            if (exprMap != null) {
                expr = exprMap.get(destSlotDesc.getColumn().getName());
            }
            if (expr == null) {
                SlotDescriptor srcSlotDesc = slotDescByName.get(destSlotDesc.getColumn().getName());
                if (srcSlotDesc != null) {
                    destSidToSrcSidWithoutTrans.put(destSlotDesc.getId().asInt(), srcSlotDesc.getId().asInt());
                    SlotRef slotRef = new SlotRef(srcSlotDesc);
                    slotRef.setColumnName(destSlotDesc.getColumn().getName());
                    expr = slotRef;
                } else {
                    Column column = destSlotDesc.getColumn();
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
                            throw new StarRocksException("Unknown slot ref("
                                    + destSlotDesc.getColumn().getName() + ") in source file");
                        }
                    }
                }
            }

            // check hll_hash
            if (destSlotDesc.getType().getPrimitiveType() == PrimitiveType.HLL) {
                if (!(expr instanceof FunctionCallExpr)) {
                    throw new AnalysisException("HLL column must use " + FunctionSet.HLL_HASH + ", "
                            + FunctionSet.HLL_EMPTY + ", or " + FunctionSet.HLL_DESERIALIZE + " function, like "
                            + destSlotDesc.getColumn().getName() + "=" + FunctionSet.HLL_HASH + "(xxx)");
                }
                FunctionCallExpr fn = (FunctionCallExpr) expr;
                if (!fn.getFunctionName().equalsIgnoreCase(FunctionSet.HLL_HASH) &&
                        !fn.getFunctionName().equalsIgnoreCase(FunctionSet.HLL_EMPTY) &&
                        !fn.getFunctionName().equalsIgnoreCase(FunctionSet.HLL_DESERIALIZE)) {
                    throw new AnalysisException("HLL column must use " + FunctionSet.HLL_HASH + ", "
                            + FunctionSet.HLL_EMPTY + ", or " + FunctionSet.HLL_DESERIALIZE + " function, like "
                            + destSlotDesc.getColumn().getName() + "=" + FunctionSet.HLL_HASH + "(xxx) or "
                            + destSlotDesc.getColumn().getName() + "=" + FunctionSet.HLL_EMPTY + "() or "
                            + destSlotDesc.getColumn().getName() + "=" + FunctionSet.HLL_DESERIALIZE + "(xxx)");
                }
                expr.setType(HLLType.HLL);
            }

            checkBitmapCompatibility(destSlotDesc, expr);

            // analyze negative
            if (isNegative && destSlotDesc.getColumn().getAggregationType() == AggregateType.SUM) {
                expr = new ArithmeticExpr(ArithmeticExpr.Operator.MULTIPLY, expr, new IntLiteral(-1));
                expr = ExprUtils.analyzeAndCastFold(expr);
            }
            expr = castToSlot(destSlotDesc, expr);
            context.params.putToExpr_of_dest_slot(destSlotDesc.getId().asInt(), ExprToThrift.treeToThrift(expr));
        }
        context.params.setDest_sid_to_src_sid_without_trans(destSidToSrcSidWithoutTrans);
        context.params.setSrc_tuple_id(context.tupleDescriptor.getId().asInt());
        context.params.setDest_tuple_id(desc.getId().asInt());
        context.params.setStrict_mode(strictMode);
        context.params.setJson_file_size_limit(Config.json_file_size_limit);
        // Need re compute memory layout after set some slot descriptor to nullable
        context.tupleDescriptor.computeMemLayout();
    }

    private TScanRangeLocations newLocations(TBrokerScanRangeParams params, String brokerName, boolean hasBroker)
            throws StarRocksException {
        ComputeNode selectedBackend = nodes.get(nextBe++);
        nextBe = nextBe % nodes.size();

        // Generate on broker scan range
        TBrokerScanRange brokerScanRange = new TBrokerScanRange();
        brokerScanRange.setParams(params);

        if (hasBroker) {
            FsBroker broker = null;
            broker = GlobalStateMgr.getCurrentState().getBrokerMgr().getBroker(brokerName, selectedBackend.getHost());
            brokerScanRange.addToBroker_addresses(new TNetworkAddress(broker.ip, broker.port));
        } else {
            brokerScanRange.addToBroker_addresses(new TNetworkAddress("", 0));
        }

        // Scan range
        TScanRange scanRange = new TScanRange();
        scanRange.setBroker_scan_range(brokerScanRange);

        // Locations
        TScanRangeLocations locations = new TScanRangeLocations();
        locations.setScan_range(scanRange);

        TScanRangeLocation location = new TScanRangeLocation();
        location.setBackend_id(selectedBackend.getId());
        location.setServer(new TNetworkAddress(selectedBackend.getHost(), selectedBackend.getBePort()));
        locations.addToLocations(location);

        return locations;
    }

    private TBrokerScanRange brokerScanRange(TScanRangeLocations locations) {
        return locations.scan_range.broker_scan_range;
    }

    private void getFileStatusAndCalcInstance() throws StarRocksException {
        if (fileStatusesList == null || filesAdded == -1) {
            // FIXME(cmy): fileStatusesList and filesAdded can be set out of db lock when doing pull load,
            // but for now it is very difficult to set them out of db lock when doing broker query.
            // So we leave this code block here.
            // This will be fixed later.
            fileStatusesList = Lists.newArrayList();
            filesAdded = 0;
            for (BrokerFileGroup fileGroup : fileGroups) {
                List<TBrokerFileStatus> fileStatuses = Lists.newArrayList();
                for (String path : fileGroup.getFilePaths()) {
                    if (brokerDesc.hasBroker()) {
                        BrokerUtil.parseFile(path, brokerDesc, fileStatuses);
                    } else {
                        HdfsUtil.parseFile(path, brokerDesc.getProperties(), fileStatuses);
                    }
                }
                fileStatusesList.add(fileStatuses);
                filesAdded += fileStatuses.size();
                for (TBrokerFileStatus fstatus : fileStatuses) {
                    LOG.info("Add file status is {}", fstatus);
                }
            }
        }
        Preconditions.checkState(fileStatusesList.size() == fileGroups.size());

        if (!isBrokerTable() && filesAdded == 0) {
            // return at most 3 paths to users
            int limit = 3;
            List<String> allFilePaths =
                    fileGroups.stream().map(BrokerFileGroup::getFilePaths).flatMap(List::stream).collect(Collectors.toList());
            List<String> filePaths = Lists.newArrayList();
            if (allFilePaths.size() > limit) {
                filePaths.addAll(allFilePaths.subList(0, limit));
                filePaths.add("...");
            } else {
                filePaths.addAll(allFilePaths);
            }
            ErrorReport.reportAnalysisException(ErrorCode.ERR_NO_FILES_FOUND, String.join(", ", filePaths));
        }

        for (List<TBrokerFileStatus> fileStatuses : fileStatusesList) {
            Collections.sort(fileStatuses, T_BROKER_FILE_STATUS_COMPARATOR);
            for (TBrokerFileStatus fileStatus : fileStatuses) {
                totalBytes += fileStatus.size;
            }
        }

        // numInstances:
        // min(totalBytes / min_bytes_per_broker_scanner,
        //     backends_size * parallelInstanceNum)
        int numInstances = (int) (totalBytes / Config.min_bytes_per_broker_scanner);
        numInstances = Math.min(nodes.size() * parallelInstanceNum, numInstances);
        numInstances = Math.max(1, numInstances);

        bytesPerInstance = (totalBytes + numInstances - 1) / (numInstances != 0 ? numInstances : 1);
    }

    private void assignBackends() throws StarRocksException {
        nodes = getAvailableComputeNodes(computeResource);
        if (nodes.isEmpty()) {
            throw new StarRocksException("No available backends: " + computeResource);
        }
        Collections.shuffle(nodes, random);
    }

    // If fileFormat is not null, we use fileFormat instead of check file's suffix
    private void processFileGroup(
            ParamCreateContext context,
            List<TBrokerFileStatus> fileStatuses)
            throws StarRocksException {
        if (fileStatuses == null || fileStatuses.isEmpty()) {
            return;
        }

        // Create locations for file group
        createScanRangeLocations(context, fileStatuses);

        // Where records actually begin, for files whose fields may contain the row delimiter.
        Map<String, List<Long>> recordBoundaries = findRecordBoundaries(context, fileStatuses);

        // Add files to locations with less allocated data
        Pair<TScanRangeLocations, Long> smallestLocations = null;
        long curFileOffset = 0;
        for (int i = 0; i < fileStatuses.size(); ) {
            TBrokerFileStatus fileStatus = fileStatuses.get(i);
            TFileFormatType formatType = Load.getFormatType(context.fileGroup.getFileFormat(), fileStatus.path);
            List<String> columnsFromPath = HdfsUtil.parseColumnsFromPath(fileStatus.path,
                    context.fileGroup.getColumnsFromPath());
            int numberOfColumnsFromFile = context.slotDescByName.size() - columnsFromPath.size();

            // Null unless this file's records may straddle an arbitrary offset and we know where
            // they begin. When alignment is needed but unknown, the file is not split at all -
            // slower than splitting, but never wrong.
            List<Long> boundaries = recordBoundaries.get(fileStatus.path);
            boolean maySplit = fileStatus.isSplitable
                    && (isFileFormatSupportSplit(formatType, context.fileGroup)
                            || (boundaries != null
                                    && requiresRecordAlignedSplits(context.fileGroup, formatType)));

            smallestLocations = locationsHeap.poll();
            long leftBytes = fileStatus.size - curFileOffset;
            long rangeBytes = 0;
            // The rest of the file belongs to one range
            boolean isEndOfFile = false;
            if (smallestLocations.second + leftBytes > bytesPerInstance && maySplit) {
                rangeBytes = bytesPerInstance - smallestLocations.second;
                if (boundaries != null) {
                    // Move the cut forward onto the next record start. curFileOffset is already one,
                    // by induction from 0, so the range covers whole records at both ends.
                    long alignedEnd = nextBoundaryAtOrAfter(boundaries, curFileOffset + rangeBytes);
                    if (alignedEnd <= curFileOffset || alignedEnd >= fileStatus.size) {
                        rangeBytes = leftBytes;
                        isEndOfFile = true;
                        i++;
                    } else {
                        rangeBytes = alignedEnd - curFileOffset;
                    }
                }
            } else {
                rangeBytes = leftBytes;
                isEndOfFile = true;
                i++;
            }

            TBrokerRangeDesc rangeDesc =
                    createBrokerRangeDesc(curFileOffset, fileStatus, formatType, rangeBytes, columnsFromPath,
                            numberOfColumnsFromFile);
            if (boundaries != null) {
                rangeDesc.setRecord_aligned(true);
            }

            rangeDesc.setStrip_outer_array(jsonOptions.stripOuterArray);
            rangeDesc.setJsonpaths(jsonOptions.jsonPaths);
            rangeDesc.setJson_root(jsonOptions.jsonRoot);
            if (!Strings.isNullOrEmpty(jsonOptions.envelope)) {
                if (formatType != TFileFormatType.FORMAT_JSON) {
                    throw new StarRocksException(LoadStmt.ENVELOPE + " can only be specified when format is json");
                }
                if (jsonOptions.envelope.equalsIgnoreCase(LoadStmt.ENVELOPE_DEBEZIUM)) {
                    rangeDesc.setEnvelope(TEnvelopeType.DEBEZIUM);
                }
            }

            brokerScanRange(smallestLocations.first).addToRanges(rangeDesc);
            smallestLocations.second += rangeBytes;
            locationsHeap.add(smallestLocations);

            curFileOffset = isEndOfFile ? 0 : curFileOffset + rangeBytes;
        }

        // Put locations with valid scan ranges to locationsList
        while (!locationsHeap.isEmpty()) {
            TScanRangeLocations locations = locationsHeap.poll().first;
            if (brokerScanRange(locations).isSetRanges()) {
                locationsList.add(locations);
            }
        }
    }
    
    /**
     * Whether a range over this file group may only begin where a record begins.
     *
     * <p>With an enclose or an escape character configured, a row delimiter can appear inside a
     * field, so it no longer marks a record boundary. A range cut at an arbitrary offset then has no
     * way to find its first record - seeking to the next row delimiter lands inside the field - and
     * the file is mis-split (issue #65245). Without either character every row delimiter ends a
     * record and any offset can be recovered locally, which is what the scanner has always assumed.
     *
     * <p>This is the exact complement of {@link #isFileFormatSupportSplit} for plain CSV, and names
     * the condition under which that method refuses to split: these are the files whose boundaries
     * have to be asked for rather than guessed at. Given them, such a file becomes splittable again
     * rather than being read as one range.
     */
    private boolean requiresRecordAlignedSplits(BrokerFileGroup fileGroup, TFileFormatType format) {
        if (format != TFileFormatType.FORMAT_CSV_PLAIN) {
            return false;
        }
        return fileGroup.getEnclose() != 0 || fileGroup.getEscape() != 0;
    }

    /**
     * Asks backends where records begin in the files of this group that might be split, keyed by
     * path. Empty when the group needs no alignment, when no file is big enough to be split, or when
     * the plan will not read its files in full; a file is missing when no backend could tell us,
     * and is then left whole rather than guessed at.
     *
     * <p>Only files larger than one instance's share are asked about. A smaller file is split only
     * when it happens to land on an already-part-full instance, and reading every small file end to
     * end to keep that one packing opportunity would cost far more than it saves.
     *
     * <p>The requests are spread over the nodes and all sent before any reply is awaited, so the wait
     * is that of the slowest request rather than of every file in turn. Each file is asked about in a
     * request of its own unless there are more than {@link #MAX_BOUNDARY_REQUESTS_PER_NODE} per node,
     * and a request that fails or times out leaves only its own files to be loaded whole.
     */
    private Map<String, List<Long>> findRecordBoundaries(ParamCreateContext context,
                                                         List<TBrokerFileStatus> fileStatuses)
            throws StarRocksException {
        Map<String, List<Long>> boundaries = Maps.newHashMap();
        if (!readsFilesInFull()) {
            return boundaries;
        }

        List<TBrokerFileStatus> candidates = Lists.newArrayList();
        for (TBrokerFileStatus fileStatus : fileStatuses) {
            TFileFormatType formatType = Load.getFormatType(context.fileGroup.getFileFormat(), fileStatus.path);
            if (requiresRecordAlignedSplits(context.fileGroup, formatType) && fileStatus.isSplitable
                    && fileStatus.size > bytesPerInstance) {
                candidates.add(fileStatus);
            }
        }
        if (candidates.isEmpty()) {
            return boundaries;
        }

        // A range is aligned for whoever reads it, and the ranges of one file are spread over every
        // node. A node too old to know the flag would apply the old rules to an aligned range, so
        // aligning is only safe once all of them are known to understand it.
        if (!allNodesReadAlignedRanges()) {
            LOG.info("not every backend can read record aligned ranges, loading {} files whole instead",
                    candidates.size());
            return boundaries;
        }

        long spacing = Math.max(1, bytesPerInstance / BOUNDARIES_PER_INSTANCE_SHARE);
        int requestCount = Math.min(candidates.size(), nodes.size() * MAX_BOUNDARY_REQUESTS_PER_NODE);
        List<List<TBrokerFileStatus>> filesPerRequest = Lists.newArrayListWithCapacity(requestCount);
        for (int i = 0; i < requestCount; i++) {
            filesPerRequest.add(Lists.newArrayList());
        }
        for (int i = 0; i < candidates.size(); i++) {
            filesPerRequest.get(i % requestCount).add(candidates.get(i));
        }
        List<BoundaryRequest> requests = Lists.newArrayListWithCapacity(requestCount);
        for (int i = 0; i < requestCount; i++) {
            requests.add(requestBoundaries(context, nodes.get((nextBe + i) % nodes.size()), filesPerRequest.get(i),
                    spacing));
        }
        for (BoundaryRequest request : requests) {
            List<List<Long>> offsets = awaitBoundaries(request, spacing);
            if (offsets != null) {
                for (int i = 0; i < request.files.size(); i++) {
                    boundaries.put(request.files.get(i).path, offsets.get(i));
                }
            }
        }
        if (boundaries.size() < candidates.size()) {
            LOG.warn("found csv record boundaries for {} of {} files, loading the rest without splitting them",
                    boundaries.size(), candidates.size());
        }
        return boundaries;
    }

    /**
     * Whether the plan being made will read its files in full, which is what repays reading each
     * large one first to find its record boundaries. An EXPLAIN reads nothing, and a query on FILES()
     * is a look at the data, often under a LIMIT, that would otherwise wait for whole files to be read
     * before returning a row. Those plans keep one range per file, as when no boundaries can be found.
     * EXPLAIN ANALYZE runs the statement, so it is planned as the statement would be.
     *
     * <p>Only an INSERT from FILES() can be explained. A broker load cannot, and it is planned later,
     * on the submitter's session, whose explain level is then that of whatever statement it ran last.
     */
    private boolean readsFilesInFull() {
        if (fileScanType == TFileScanType.LOAD) {
            return true;
        }
        if (fileScanType == TFileScanType.FILES_QUERY) {
            return false;
        }
        ConnectContext connectContext = ConnectContext.get();
        StatementBase.ExplainLevel explainLevel = connectContext == null ? null : connectContext.getExplainLevel();
        return explainLevel == null || explainLevel == StatementBase.ExplainLevel.ANALYZE;
    }

    private BoundaryRequest requestBoundaries(ParamCreateContext context, ComputeNode node,
                                              List<TBrokerFileStatus> files, long spacing) {
        TNetworkAddress address = new TNetworkAddress(node.getHost(), node.getBrpcPort());
        TBrokerScanRange scanRange = new TBrokerScanRange();
        Future<PGetCsvSplitsResult> reply = null;
        try {
            scanRange.setParams(context.params);
            if (brokerDesc.hasBroker()) {
                FsBroker broker = GlobalStateMgr.getCurrentState().getBrokerMgr()
                        .getBroker(brokerDesc.getName(), node.getHost());
                scanRange.addToBroker_addresses(new TNetworkAddress(broker.ip, broker.port));
            } else {
                scanRange.addToBroker_addresses(new TNetworkAddress("", 0));
            }
            for (TBrokerFileStatus fileStatus : files) {
                scanRange.addToRanges(wholeFileRange(fileStatus));
            }
            reply = CsvSplitFinder.requestSplits(address, scanRange, spacing);
        } catch (Exception e) {
            LOG.warn("failed to ask {} for the csv record boundaries of {} files", address.getHostname(),
                    files.size(), e);
        }
        return new BoundaryRequest(files, address, scanRange, reply);
    }

    /**
     * The boundaries {@code request} was answered with, one list per file in the same order, or null
     * when there are none to use and its files are to be loaded whole. Losing them costs parallelism
     * on those files, not correctness, so a failure does not fail the load; if a file really is
     * unreadable the scan itself will say so. Being interrupted is different: falling back then would
     * schedule the whole of large files for a statement nobody is waiting for any more.
     */
    private List<List<Long>> awaitBoundaries(BoundaryRequest request, long spacing) throws StarRocksException {
        if (request.reply == null) {
            if (Thread.currentThread().isInterrupted()) {
                throw new StarRocksException("interrupted while finding csv record boundaries");
            }
            return null;
        }
        try {
            return CsvSplitFinder.awaitSplits(request.reply, request.address, request.scanRange, spacing);
        } catch (Exception e) {
            if (Thread.currentThread().isInterrupted()) {
                throw new StarRocksException("interrupted while finding csv record boundaries", e);
            }
            LOG.warn("failed to find the csv record boundaries of {} files on {}", request.files.size(),
                    request.address.getHostname(), e);
            return null;
        }
    }

    private static TBrokerRangeDesc wholeFileRange(TBrokerFileStatus fileStatus) {
        TBrokerRangeDesc rangeDesc = new TBrokerRangeDesc();
        rangeDesc.setFile_type(TFileType.FILE_BROKER);
        rangeDesc.setFormat_type(TFileFormatType.FORMAT_CSV_PLAIN);
        rangeDesc.setPath(fileStatus.path);
        rangeDesc.setSplittable(true);
        rangeDesc.setStart_offset(0);
        rangeDesc.setSize(fileStatus.size);
        rangeDesc.setFile_size(fileStatus.size);
        rangeDesc.setNum_of_columns_from_file(0);
        rangeDesc.setColumns_from_path(Lists.newArrayList());
        return rangeDesc;
    }

    /**
     * The smallest boundary at or after {@code offset}, or -1 when the offset is past the last one.
     */
    private static long nextBoundaryAtOrAfter(List<Long> boundaries, long offset) {
        int index = Collections.binarySearch(boundaries, offset);
        if (index < 0) {
            index = -index - 1;
        }
        return index < boundaries.size() ? boundaries.get(index) : -1;
    }

    private boolean isFileFormatSupportSplit(TFileFormatType format, BrokerFileGroup fileGroup) {
        switch (format) {
            case FORMAT_CSV_PLAIN:
                // A plain CSV file can only be split at arbitrary byte offsets when every row delimiter
                // ends a row. Once enclose or escape is set, a row delimiter may be part of a field
                // (enclosed, or preceded by the escape character), and a scanner that starts in the
                // middle of the file cannot tell whether the first row delimiter it sees is a real row
                // end. Reading such a file as a single range is the only way to keep its rows intact;
                // different files are still assigned to different instances.
                return fileGroup.getEnclose() == 0 && fileGroup.getEscape() == 0;
            case FORMAT_PARQUET:
            case FORMAT_ORC:
                return true;
            default:
                return false;
        }
    }

    private TBrokerRangeDesc createBrokerRangeDesc(long curFileOffset, TBrokerFileStatus fileStatus,
                                                   TFileFormatType formatType, long rangeBytes,
                                                   List<String> columnsFromPath, int numberOfColumnsFromFile) {
        TBrokerRangeDesc rangeDesc = new TBrokerRangeDesc();
        rangeDesc.setFile_type(TFileType.FILE_BROKER);
        rangeDesc.setFormat_type(formatType);
        rangeDesc.setPath(fileStatus.path);
        rangeDesc.setSplittable(fileStatus.isSplitable);
        rangeDesc.setStart_offset(curFileOffset);
        rangeDesc.setSize(rangeBytes);
        rangeDesc.setFile_size(fileStatus.size);
        rangeDesc.setNum_of_columns_from_file(numberOfColumnsFromFile);
        rangeDesc.setColumns_from_path(columnsFromPath);
        // Infer compression for JSON by suffix so BE can decompress
        if (formatType == TFileFormatType.FORMAT_JSON) {
            rangeDesc.setCompression_type(inferCompressionByName(fileStatus.getPath()));
        }
        return rangeDesc;
    }

    public static TCompressionType inferCompressionByName(String fileName) {
        if (StringUtils.isEmpty(fileName)) {
            return null;
        }
        String lower = fileName.toLowerCase();
        if (lower.endsWith(".gz") || lower.endsWith(".gzip")) {
            return TCompressionType.GZIP;
        } else if (lower.endsWith(".bz2")) {
            return TCompressionType.BZIP2;
        } else if (lower.endsWith(".zst") || lower.endsWith(".zstd")) {
            return TCompressionType.ZSTD;
        } else if (lower.endsWith(".lz4")) {
            return TCompressionType.LZ4_FRAME;
        } else if (lower.endsWith(".deflate")) {
            return TCompressionType.DEFLATE;
        } else if (lower.endsWith(".snappy")) {
            return TCompressionType.SNAPPY;
        }
        return null;
    }

    private void createScanRangeLocations(ParamCreateContext context, List<TBrokerFileStatus> fileStatuses)
            throws StarRocksException {
        Preconditions.checkState(locationsHeap.isEmpty(), "Locations heap is not empty");

        long totalBytes = 0;
        for (TBrokerFileStatus fileStatus : fileStatuses) {
            totalBytes += fileStatus.size;
        }
        long numInstances = bytesPerInstance == 0 ? 1 : (totalBytes + bytesPerInstance - 1) / bytesPerInstance;
        // totalBytes may be 0, so numInstances may be 0
        numInstances = Math.max(numInstances, (long) 1);

        for (int i = 0; i < numInstances; ++i) {
            locationsHeap.add(Pair.create(newLocations(context.params, brokerDesc.getName(), brokerDesc.hasBroker()), 0L));
        }
    }

    @Override
    public void finalizeStats() throws StarRocksException {
        if (!Strings.isNullOrEmpty(jsonOptions.envelope)
                && jsonOptions.envelope.equalsIgnoreCase(LoadStmt.ENVELOPE_DEBEZIUM)
                && targetTable instanceof OlapTable
                && ((OlapTable) targetTable).getKeysType() != KeysType.PRIMARY_KEYS) {
            throw new StarRocksException("envelope=debezium is only supported on PRIMARY KEY tables");
        }

        locationsList = Lists.newArrayList();
        locationsHeap = new PriorityQueue<>(SCAN_RANGE_LOCATIONS_COMPARATOR);

        for (int i = 0; i < fileGroups.size(); ++i) {
            List<TBrokerFileStatus> fileStatuses = fileStatusesList.get(i);
            if (fileStatuses.isEmpty()) {
                continue;
            }
            ParamCreateContext context = paramCreateContexts.get(i);
            try {
                finalizeParams(context);
            } catch (AnalysisException e) {
                throw new StarRocksException(e.getMessage());
            }
            processFileGroup(context, fileStatuses);
        }

        if (LOG.isDebugEnabled()) {
            for (TScanRangeLocations locations : locationsList) {
                LOG.debug("Scan range is {}", locations);
            }
        }
        if (loadJobId != -1) {
            LOG.info("broker load job {} with txn {} has {} scan range: {}",
                    loadJobId, txnId, locationsList.size(),
                    locationsList.stream().map(loc -> loc.locations.get(0).backend_id).toArray());
        }
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.FILE_SCAN_NODE;
        TFileScanNode fileScanNode = new TFileScanNode(desc.getId().asInt());
        fileScanNode.setEnable_pipeline_load(true);
        msg.setFile_scan_node(fileScanNode);
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        return locationsList;
    }

    /**
     * check be/broker and replace with new alive be/broker if original be/broker in locations is dead
     */
    public void updateScanRangeLocations() {
        try {
            assignBackends();
        } catch (StarRocksException e) {
            LOG.warn("assign backends failed.", e);
            // Just return, retry by LoadTask
            return;
        }

        // Reassignment below can hand a range to a node that was never checked when the ranges were
        // cut. A record aligned range cannot simply be un-aligned to make it safe: its start offset
        // and end are already record boundaries, so a backend applying the old rules would discard
        // the record it starts on and read past its end. So the ranges either move to a node that
        // understands the flag or they do not move at all, and the load task retries.
        try {
            if (hasRecordAlignedRanges() && !allNodesReadAlignedRanges()) {
                LOG.warn("broker load job {} with txn {} cannot move record aligned ranges: not every backend "
                        + "understands them. Leaving locations alone for the load task to retry", loadJobId, txnId);
                return;
            }
        } catch (StarRocksException e) {
            LOG.warn("checking backends for record aligned ranges failed.", e);
            // Just return, retry by LoadTask
            return;
        }

        Set<Long> aliveBes = nodes.stream().map(ComputeNode::getId).collect(Collectors.toSet());
        nextBe = 0;
        for (TScanRangeLocations locations : locationsList) {
            TScanRangeLocation scanRangeLocation = locations.getLocations().get(0);
            TBrokerScanRange brokerScanRange = locations.getScan_range().getBroker_scan_range();
            TNetworkAddress address = brokerScanRange.getBroker_addresses().get(0);
            FsBroker fsBroker = GlobalStateMgr.getCurrentState().getBrokerMgr().getBroker(brokerDesc.getName(),
                    address.hostname, address.port);
            if (aliveBes.contains(scanRangeLocation.getBackend_id()) && (fsBroker != null && fsBroker.isAlive)) {
                continue;
            }

            TScanRangeLocations newLocations = null;
            try {
                // Get new alive be and broker here, and params is not used, so set null
                newLocations = newLocations(null, brokerDesc.getName(), brokerDesc.hasBroker());
            } catch (StarRocksException e) {
                LOG.warn("new locations failed.", e);
                // Just return, retry by LoadTask
                return;
            }
            // update backend
            locations.unsetLocations();
            locations.addToLocations(newLocations.getLocations().get(0));
            // update broker
            brokerScanRange.unsetBroker_addresses();
            TBrokerScanRange newBrokerScanRange = newLocations.getScan_range().getBroker_scan_range();
            brokerScanRange.addToBroker_addresses(newBrokerScanRange.getBroker_addresses().get(0));
            LOG.info("broker load job {} with txn {} updates locations. backend from {} to {}, broker from {} to {}",
                    loadJobId, txnId, scanRangeLocation, locations.getLocations().get(0),
                    address, brokerScanRange.getBroker_addresses().get(0));
        }
    }

    private boolean hasRecordAlignedRanges() {
        for (TScanRangeLocations locations : locationsList) {
            for (TBrokerRangeDesc range : locations.getScan_range().getBroker_scan_range().getRanges()) {
                if (range.isSetRecord_aligned() && range.record_aligned) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether every node a range could be handed to understands the record aligned flag.
     *
     * <p>Throws rather than answering false when the check is interrupted, so that a cancelled load
     * is not mistaken for a cluster that cannot align.
     */
    private boolean allNodesReadAlignedRanges() throws StarRocksException {
        List<TNetworkAddress> brpcAddresses = Lists.newArrayListWithCapacity(nodes.size());
        for (ComputeNode node : nodes) {
            brpcAddresses.add(new TNetworkAddress(node.getHost(), node.getBrpcPort()));
        }
        return CsvSplitFinder.allSupport(brpcAddresses);
    }


    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();
        if (isBrokerTable()) {
            BrokerTable brokerTable = (BrokerTable) targetTable;
            output.append(prefix).append("TABLE: ").append(brokerTable.getName()).append("\n");
            output.append(prefix).append("PATH: ")
                    .append(Joiner.on(",").join(brokerTable.getPaths())).append("\",\n");
        }
        if (brokerDesc != null) {
            output.append(prefix).append("BROKER: ").append(brokerDesc.getName()).append("\n");
        }
        return output.toString();
    }

    @Override
    public boolean canUsePipeLine() {
        return true;
    }

    public long getFileTotalSize() {
        return totalBytes;
    }

    public int getFileNum() {
        return filesAdded;
    }

}
