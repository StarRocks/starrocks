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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/ScanNode.java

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
import com.google.common.base.MoreObjects;
import com.google.common.collect.Maps;
import com.starrocks.catalog.ColumnAccessPath;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.BucketProperty;
import com.starrocks.connector.ConnectorScanRangeSource;
import com.starrocks.connector.RemoteFilesSampleStrategy;
import com.starrocks.datacache.DataCacheOptions;
import com.starrocks.proto.PScanRuntimeFilterSummary;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprCastFunction;
import com.starrocks.sql.optimizer.ScanOptimizeOption;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TColumnAccessPath;
import com.starrocks.thrift.TConnectorScanNode;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.commons.collections4.CollectionUtils;
import org.jetbrains.annotations.TestOnly;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Representation of the common elements of all scan nodes.
 */
public abstract class ScanNode extends PlanNode {
    private static final SecureRandom TOKEN_RANDOM = new SecureRandom();
    private final AtomicReference<String> credentialRefreshToken = new AtomicReference<>();
    protected TupleDescriptor desc;
    protected Map<String, PartitionColumnFilter> columnFilters;
    protected String sortColumn = null;
    protected List<ColumnAccessPath> columnAccessPaths;
    protected DataCacheOptions dataCacheOptions = null;
    protected long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;
    protected ScanOptimizeOption scanOptimizeOption;

    // Set to true when the pushed-down limit has been reached. Subclasses that support limit
    // pushdown (HDFS, Iceberg, DeltaLake) inherit this field and should check it in
    // getScanRangeLocations() to stop returning scan ranges once the limit is hit.
    protected volatile boolean reachLimit = false;
    // The column names applied dict optimization
    // used for explain
    protected final List<String> appliedDictStringColumns = new ArrayList<>();
    // NOTE: To avoid trigger a new compute resource creation, set the value when the scan node needs to use it.
    // The compute resource used by this scan node.
    protected ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;
    // the scan node's version range to scan
    protected TvrVersionRange tvrVersionRange;

    private Map<SlotId, Expr> heavyExprs = Maps.newHashMap();

    public ScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName) {
        super(id, desc.getId().asList(), planNodeName);
        this.desc = desc;
    }

    public void setColumnFilters(Map<String, PartitionColumnFilter> columnFilters) {
        this.columnFilters = columnFilters;
    }

    public void setColumnAccessPaths(List<ColumnAccessPath> columnAccessPaths) {
        this.columnAccessPaths = columnAccessPaths;
    }

    @TestOnly
    public List<ColumnAccessPath> getColumnAccessPaths() {
        return this.columnAccessPaths;
    }

    public void setDataCacheOptions(DataCacheOptions dataCacheOptions) {
        this.dataCacheOptions = dataCacheOptions;
    }

    public void setComputeResource(ComputeResource computeResource) {
        this.computeResource = computeResource;
    }

    public void setScanOptimizeOption(ScanOptimizeOption opt) {
        this.scanOptimizeOption = opt.copy();
    }

    public ScanOptimizeOption getScanOptimizeOption() {
        return scanOptimizeOption;
    }

    public void updateAppliedDictStringColumns(Set<Integer> appliedColumnIds) {
        for (SlotDescriptor slot : desc.getSlots()) {
            if (appliedColumnIds.contains(slot.getId().asInt())) {
                appliedDictStringColumns.add(slot.getColumn().getName());
            }
        }
    }

    public TupleDescriptor getDesc() {
        return desc;
    }

    public String getTableName() {
        return desc.getTable().getName();
    }

    public int getBucketNums() throws StarRocksException {
        throw new StarRocksException("Error when using bucket-aware execution");
    }

    public Optional<List<BucketProperty>> getBucketProperties() throws StarRocksException {
        throw new StarRocksException("Error when using bucket-aware execution");
    }

    public boolean isLocalNativeTable() {
        return false;
    }

    public boolean hasMoreScanRanges() {
        return false;
    }

    public void setReachLimit() {
        reachLimit = true;
    }

    public boolean reachLimit() {
        return reachLimit;
    }

    protected List<TScanRangeLocations> getConnectorScanRangeLocations(ConnectorScanRangeSource scanRangeSource,
                                                                      long maxScanRangeLength) {
        if (reachLimit) {
            return List.of();
        }
        if (maxScanRangeLength == 0) {
            return scanRangeSource.getAllOutputs();
        }
        return scanRangeSource.getOutputs((int) maxScanRangeLength);
    }

    // A complete runtime filter that a BE reports to have arrived at this scan.
    public void addRuntimeFilterSummary(PScanRuntimeFilterSummary summary) {
    }

    /**
     * Hook for subclasses that hold external resources (scan range sources, iterators, etc.)
     * to release them when query finishes/cancels. Default no-op.
     */
    public void clear() {
    }

    /**
     * cast expr to SlotDescriptor type
     */
    protected Expr castToSlot(SlotDescriptor slotDesc, Expr expr) throws StarRocksException {
        if (!slotDesc.getType().matchesType(expr.getType())) {
            return ExprCastFunction.castTo(expr, slotDesc.getType());
        } else {
            return expr;
        }
    }

    public void setTvrVersionRange(TvrVersionRange tvrVersionRange) {
        this.tvrVersionRange = tvrVersionRange;
    }

    /**
     * Returns all scan ranges plus their locations. Needs to be preceded by a call to
     * finalize().
     *
     * @param maxScanRangeLength The maximum number of bytes each scan range should scan;
     *                           only applicable to HDFS; less than or equal to zero means no
     *                           maximum.
     */
    public abstract List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength);

    @Override
    public String toString() {
        return MoreObjects.toStringHelper(this).add("tid", desc.getId().asInt()).add("tblName",
                desc.getTable().getName()).add("keyRanges", "").addValue(
                super.debugString()).toString();
    }

    protected String explainColumnAccessPath(String prefix) {
        String result = "";
        if (CollectionUtils.isEmpty(columnAccessPaths)) {
            return result;
        }
        if (columnAccessPaths.stream().anyMatch(c -> !c.isFromPredicate() && !c.isExtended())) {
            result += prefix + "ColumnAccessPath: [" + columnAccessPaths.stream()
                    .filter(c -> !c.isFromPredicate() && !c.isExtended())
                    .map(ColumnAccessPath::explain)
                    .sorted()
                    .collect(Collectors.joining(", ")) + "]\n";
        }
        if (columnAccessPaths.stream().anyMatch(ColumnAccessPath::isFromPredicate)) {
            result += prefix + "PredicateAccessPath: [" + columnAccessPaths.stream()
                    .filter(ColumnAccessPath::isFromPredicate)
                    .map(ColumnAccessPath::explain)
                    .sorted()
                    .collect(Collectors.joining(", ")) + "]\n";
        }
        // explain the extended column access path if ColumnAccessPath::isExtended
        if (columnAccessPaths.stream().anyMatch(ColumnAccessPath::isExtended)) {
            result += prefix + "ExtendedColumnAccessPath: [" + columnAccessPaths.stream()
                    .filter(ColumnAccessPath::isExtended)
                    .map(ColumnAccessPath::explain)
                    .sorted()
                    .collect(Collectors.joining(", ")) + "]\n";
        }
        return result;
    }

    protected List<TColumnAccessPath> columnAccessPathToThrift() {
        if (columnAccessPaths == null) {
            return Collections.emptyList();
        }

        return columnAccessPaths.stream().map(ColumnAccessPath::toThrift).collect(Collectors.toList());
    }

    protected boolean supportTopNRuntimeFilter() {
        return false;
    }

    @Override
    public boolean needCollectExecStats() {
        return true;
    }

    // We use this flag to know how many connector scan nodes at BE side, and connector framework
    // will use this number to fair share memory usage between those scan nodes.
    public boolean isRunningAsConnectorOperator() {
        return true;
    }

    public void setScanSampleStrategy(RemoteFilesSampleStrategy strategy) {
    }

    public boolean isConnectorScanNode() {
        return this instanceof HdfsScanNode || this instanceof IcebergScanNode ||
                this instanceof HudiScanNode || this instanceof DeltaLakeScanNode ||
                this instanceof FileTableScanNode || this instanceof PaimonScanNode ||
                this instanceof OdpsScanNode || this instanceof MetadataScanNode ||
                this instanceof FlussScanNode || this instanceof LanceScanNode;
    }

    protected String explainColumnDict(String prefix) {
        StringBuilder output = new StringBuilder();
        if (!appliedDictStringColumns.isEmpty()) {
            int limit = Math.max(0, Config.explain_dict_column_size);
            int maxSize = Math.min(appliedDictStringColumns.size(), limit);
            List<String> printList = appliedDictStringColumns.subList(0, maxSize);
            String format_template = "dict_col=%s";
            if (appliedDictStringColumns.size() > limit) {
                format_template = format_template + "...";
            }
            output.append(prefix).append(String.format(format_template, Joiner.on(",").join(printList)));
            output.append("\n");
        }
        return output.toString();
    }

    public void setHeavyExprs(Map<SlotId, Expr> heavyExprs) {
        this.heavyExprs = heavyExprs;
    }

    public Map<SlotId, Expr> getHeavyExprs() {
        return heavyExprs;
    }

    public void prepareRetry() {
        // default no-op: subclasses that maintain streaming scan state should override
    }

    /**
     * Answers a backend whose credentials for this scan are due for refresh (their
     * {@code refresh_after_ms} has passed) while the query is still running.
     *
     * @return the configuration the backend should switch to, renewed first if it is due, or null when this
     *         scan has nothing refreshable; the backend then keeps what it has
     */
    public TCloudConfiguration refreshScanCredentials(ConnectContext context) {
        return null;
    }

    /**
     * Random, made the first time refreshable credentials of this scan are serialized and sent with them: a
     * refresh request must return it, so only a holder of the credentials can ask for their renewal. Query and
     * fragment instance ids cannot serve, they are derivable and printed in logs and profiles.
     */
    protected final String credentialRefreshToken() {
        if (credentialRefreshToken.get() == null) {
            byte[] bytes = new byte[16];
            TOKEN_RANDOM.nextBytes(bytes);
            credentialRefreshToken.compareAndSet(null, HexFormat.of().formatHex(bytes));
        }
        return credentialRefreshToken.get();
    }

    /** Constant-time; false until this scan has sent refreshable credentials. */
    public final boolean acceptsCredentialRefreshToken(String token) {
        String own = credentialRefreshToken.get();
        return own != null && token != null
                && MessageDigest.isEqual(own.getBytes(StandardCharsets.UTF_8), token.getBytes(StandardCharsets.UTF_8));
    }

    protected void setConnectorCatalogType(TPlanNode msg) {
        Table table = desc.getTable();
        if (table != null) {
            TConnectorScanNode connectorScanNode = msg.isSetConnector_scan_node()
                    ? msg.getConnector_scan_node() : new TConnectorScanNode();
            connectorScanNode.setCatalog_type(StmtExecutor.toCatalogType(table.getType()));
            msg.setConnector_scan_node(connectorScanNode);
        }
    }
}
