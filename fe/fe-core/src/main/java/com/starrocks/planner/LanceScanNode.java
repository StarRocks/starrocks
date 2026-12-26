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

package com.starrocks.planner;

import com.google.common.base.MoreObjects;
import com.starrocks.catalog.LanceTable;
import com.starrocks.connector.lance.LanceScalarIndexSelector;
import com.starrocks.connector.lance.ScalarOperatorToLanceSql;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.plan.HDFSScanNodePredicates;
import com.starrocks.thrift.TConnectorScanNode;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.THdfsFileFormat;
import com.starrocks.thrift.THdfsScanNode;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class LanceScanNode extends ScanNode {
    private static final Logger LOG = LogManager.getLogger(LanceScanNode.class);
    private final LanceTable lanceTable;
    private final HDFSScanNodePredicates scanNodePredicates = new HDFSScanNodePredicates();
    private final List<TScanRangeLocations> scanRangeLocationsList = new ArrayList<>();
    private String lanceFilter;
    private String groupingIndex;
    private int uncoveredFragments;
    private boolean incrementalRangeConsumed;

    public LanceScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName) {
        super(id, desc, planNodeName);
        this.lanceTable = (LanceTable) desc.getTable();
    }

    public LanceTable getLanceTable() {
        return lanceTable;
    }

    public void setLanceFilter(String lanceFilter) {
        this.lanceFilter = lanceFilter;
    }

    public HDFSScanNodePredicates getScanNodePredicates() {
        return scanNodePredicates;
    }

    @Override
    protected String debugString() {
        MoreObjects.ToStringHelper helper = MoreObjects.toStringHelper(this);
        helper.addValue(super.debugString());
        helper.addValue("lanceTable=" + lanceTable.getName());
        return helper.toString();
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        // Zero requests the complete range list for plan inspection or non-incremental scheduling.
        if (maxScanRangeLength > 0) {
            if (incrementalRangeConsumed) {
                return List.of();
            }
            incrementalRangeConsumed = true;
        }
        return scanRangeLocationsList;
    }

    @Override
    public void prepareRetry() {
        incrementalRangeConsumed = false;
    }

    public void setupScanRangeLocations() {
        setupScanRangeLocations(1);
    }

    public void setupScanRangeLocations(int maxFragments) {
        setupScanRangeLocations(maxFragments, Optional.empty());
    }

    public void setupScanRangeLocations(SessionVariable session,
                                        Optional<ScalarOperatorToLanceSql.Translation> translation) {
        setLanceFilter(translation.map(ScalarOperatorToLanceSql.Translation::filter).orElse(null));
        int maxFragments = session.getLanceScanRangeMaxFragments();
        Optional<LanceScalarIndexSelector.Grouping> grouping = Optional.empty();
        if (maxFragments > 1 && session.preferLanceScalarIndexSegments()) {
            grouping = LanceScalarIndexSelector.select(lanceTable,
                    translation.map(ScalarOperatorToLanceSql.Translation::indexCandidates).orElse(Map.of()),
                    session.getLanceScalarScanRangeIndexColumn());
        }
        setupScanRangeLocations(maxFragments, grouping);
    }

    private void setupScanRangeLocations(int maxFragments, Optional<LanceScalarIndexSelector.Grouping> grouping) {
        if (maxFragments < 1) {
            throw new IllegalArgumentException("Lance scan range must allow at least one fragment");
        }
        incrementalRangeConsumed = false;
        scanRangeLocationsList.clear();
        groupingIndex = null;
        uncoveredFragments = 0;
        // Only a legacy metadata extension can omit the fragment list. A known empty snapshot
        // has no ranges. All ranges share the version and URI in the table descriptor.
        if (!lanceTable.hasFragmentMetadata()) {
            addScanRange(List.of());
            return;
        }
        if (grouping.isPresent()) {
            var layout = grouping.get();
            groupingIndex = layout.index();
            uncoveredFragments = layout.uncovered().size();
            for (List<Long> segment : layout.segments()) {
                addFragmentRanges(segment, maxFragments);
            }
            addFragmentRanges(layout.uncovered(), maxFragments);
        } else {
            addFragmentRanges(lanceTable.getFragmentIds(), maxFragments);
        }
    }

    private void addFragmentRanges(List<Long> ids, int maxFragments) {
        for (int start = 0; start < ids.size();) {
            int end = start + Math.min(maxFragments, ids.size() - start);
            addScanRange(ids.subList(start, end));
            start = end;
        }
    }

    private void addScanRange(List<Long> fragmentIds) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();
        THdfsScanRange hdfsScanRange = new THdfsScanRange();
        hdfsScanRange.setFull_path(lanceTable.getUri());
        if (!fragmentIds.isEmpty()) {
            // Retain the single-fragment wire format. Older readers reject longer splits.
            ByteBuffer split = ByteBuffer.allocate(Math.multiplyExact(fragmentIds.size(), Long.BYTES));
            fragmentIds.forEach(split::putLong);
            hdfsScanRange.setLance_split_info(split.array());
        }
        // A nonzero sentinel makes pre-Lance BEs reach Hive's table-type validation
        // and fail explicitly instead of treating this dataset as an empty file.
        // The Lance reader does not use these byte lengths.
        hdfsScanRange.setFile_length(1);
        hdfsScanRange.setLength(1);
        hdfsScanRange.setFile_format(THdfsFileFormat.LANCE);

        TScanRange scanRange = new TScanRange();
        scanRange.setHdfs_scan_range(hdfsScanRange);
        scanRangeLocations.setScan_range(scanRange);

        // Remote datasets have no local replica. The connector scheduler chooses an available worker.
        TScanRangeLocation scanRangeLocation = new TScanRangeLocation(new TNetworkAddress("-1", -1));
        scanRangeLocations.addToLocations(scanRangeLocation);
        scanRangeLocationsList.add(scanRangeLocations);
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();

        output.append(prefix).append("TABLE: ").append(lanceTable.getName()).append("\n");
        if (lanceTable.hasFragmentMetadata()) {
            output.append(prefix).append("Lance fragments: ").append(lanceTable.getFragmentIds().size()).append("\n");
            output.append(prefix).append("Lance scan ranges: ").append(scanRangeLocationsList.size()).append("\n");
            if (groupingIndex != null) {
                output.append(prefix).append("Lance grouping index: ").append(groupingIndex).append("\n");
                output.append(prefix).append("Lance uncovered fragments: ").append(uncoveredFragments).append("\n");
            }
        }

        if (null != sortColumn) {
            output.append(prefix).append("SORT COLUMN: ").append(sortColumn).append("\n");
        }
        appendExplainPredicates(output, prefix);
        appendExplainStatistics(output, prefix, detailLevel);
        if (detailLevel == TExplainLevel.VERBOSE) {
            if (lanceFilter != null) {
                output.append(prefix).append("LANCE FILTER: requested\n");
            }
            appendExplainPrunedTypes(output, prefix);
        }

        return output.toString();
    }

    private void appendExplainPredicates(StringBuilder output, String prefix) {
        appendExplainPredicate(output, prefix, "PREDICATES", conjuncts);
        appendExplainPredicate(output, prefix, "PARTITION PREDICATES", scanNodePredicates.getPartitionConjuncts());
        appendExplainPredicate(output, prefix, "NON-PARTITION PREDICATES", scanNodePredicates.getNonPartitionConjuncts());
        appendExplainPredicate(output, prefix, "NO EVAL-PARTITION PREDICATES", scanNodePredicates.getNoEvalPartitionConjuncts());
        appendExplainPredicate(output, prefix, "MIN/MAX PREDICATES", scanNodePredicates.getMinMaxConjuncts());
    }

    private void appendExplainPredicate(StringBuilder output, String prefix, String label, List<Expr> predicates) {
        if (!predicates.isEmpty()) {
            // Preserve session-controlled EXPLAIN desensitization.
            output.append(prefix).append(label).append(": ").append(explainExpr(predicates)).append("\n");
        }
    }

    private void appendExplainStatistics(StringBuilder output, String prefix, TExplainLevel detailLevel) {
        if (detailLevel != TExplainLevel.VERBOSE) {
            output.append(prefix).append(String.format("cardinality=%s\n", cardinality));
        }
        output.append("\n");
        output.append(prefix).append(String.format("avgRowSize=%s\n", avgRowSize));
    }

    private void appendExplainPrunedTypes(StringBuilder output, String prefix) {
        for (SlotDescriptor slot : desc.getSlots()) {
            Type type = slot.getOriginType();
            if (type.isComplexType()) {
                output.append(prefix).append(String.format("Pruned type: %d <-> [%s]\n", slot.getId().asInt(), type));
            }
        }
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.HDFS_SCAN_NODE;
        THdfsScanNode tHdfsScanNode = new THdfsScanNode();
        tHdfsScanNode.setTuple_id(desc.getId().asInt());
        msg.hdfs_scan_node = tHdfsScanNode;

        TConnectorScanNode connectorScanNode = new TConnectorScanNode();
        connectorScanNode.setConnector_name("lance");
        msg.connector_scan_node = connectorScanNode;

        String sqlPredicates = getExplainString(conjuncts);
        msg.hdfs_scan_node.setSql_predicates(sqlPredicates);
        if (lanceFilter != null) {
            tHdfsScanNode.setLance_filter(lanceFilter);
        }

        if (lanceTable != null) {
            msg.hdfs_scan_node.setTable_name(lanceTable.getName());
        }

        HdfsScanNode.setScanOptimizeOptionToThrift(tHdfsScanNode, this);
        tHdfsScanNode.setCloud_configuration(lanceTable.getCloudConfiguration());
        // PlanNode.treeToThrift still sends every conjunct for evaluation on decoded chunks.

        setConnectorCatalogType(msg);
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }
}
