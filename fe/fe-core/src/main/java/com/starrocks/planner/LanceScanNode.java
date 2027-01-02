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
import com.google.common.primitives.Longs;
import com.starrocks.catalog.LanceTable;
import com.starrocks.connector.lance.LanceAnnQuery;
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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class LanceScanNode extends ScanNode {
    private static final Logger LOG = LogManager.getLogger(LanceScanNode.class);
    private final LanceTable lanceTable;
    private final HDFSScanNodePredicates scanNodePredicates = new HDFSScanNodePredicates();
    private final List<TScanRangeLocations> scanRangeLocationsList = new ArrayList<>();
    private boolean incrementalRangeConsumed;
    private LanceAnnQuery annQuery;

    public LanceScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName) {
        super(id, desc, planNodeName);
        this.lanceTable = (LanceTable) desc.getTable();
    }

    public LanceTable getLanceTable() {
        return lanceTable;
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
        setupScanRangeLocations(null);
    }

    public void setupScanRangeLocations(LanceAnnQuery query) {
        incrementalRangeConsumed = false;
        scanRangeLocationsList.clear();
        annQuery = query;
        if (annQuery != null) {
            // Keep the query vector on the scan node. Each range carries only its own segment UUID.
            for (String segment : annQuery.segments()) {
                addScanRange(segment.getBytes(StandardCharsets.US_ASCII));
            }
            return;
        }
        // Only a legacy metadata extension can omit the fragment list. A known empty snapshot
        // has no ranges. All ranges share the version and URI in the table descriptor.
        if (!lanceTable.hasFragmentMetadata()) {
            addScanRange(null);
            return;
        }
        for (long fragmentId : lanceTable.getFragmentIds()) {
            addScanRange(Longs.toByteArray(fragmentId));
        }
    }

    private void addScanRange(byte[] split) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();
        THdfsScanRange hdfsScanRange = new THdfsScanRange();
        hdfsScanRange.setFull_path(lanceTable.getUri());
        if (split != null) {
            // Older Lance readers reject nonempty split metadata instead of reading the whole table.
            hdfsScanRange.setLance_split_info(split);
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
        if (annQuery != null) {
            output.append(prefix).append("Lance ANN: ").append(annQuery.metric())
                    .append(", segments=").append(annQuery.segments().size())
                    .append(", candidates per segment=").append(annQuery.k()).append("\n");
        } else if (lanceTable.hasFragmentMetadata()) {
            output.append(prefix).append("Lance fragments: ").append(lanceTable.getFragmentIds().size()).append("\n");
        }

        if (null != sortColumn) {
            output.append(prefix).append("SORT COLUMN: ").append(sortColumn).append("\n");
        }
        appendExplainPredicates(output, prefix);
        appendExplainStatistics(output, prefix, detailLevel);
        if (detailLevel == TExplainLevel.VERBOSE) {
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
        if (annQuery != null) {
            tHdfsScanNode.setLance_ann_query(annQuery.toThrift());
        }
        tHdfsScanNode.setTuple_id(desc.getId().asInt());
        msg.hdfs_scan_node = tHdfsScanNode;

        TConnectorScanNode connectorScanNode = new TConnectorScanNode();
        connectorScanNode.setConnector_name("lance");
        msg.connector_scan_node = connectorScanNode;

        String sqlPredicates = getExplainString(conjuncts);
        msg.hdfs_scan_node.setSql_predicates(sqlPredicates);

        if (lanceTable != null) {
            msg.hdfs_scan_node.setTable_name(lanceTable.getName());
        }

        HdfsScanNode.setScanOptimizeOptionToThrift(tHdfsScanNode, this);
        tHdfsScanNode.setCloud_configuration(lanceTable.getCloudConfiguration());
        // PlanNode.treeToThrift is the single source of scan predicates. Lance evaluates them
        // on decoded chunks and does not use Hive partition or min/max predicate channels.

        setConnectorCatalogType(msg);
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }
}
