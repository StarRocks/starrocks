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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.LanceTable;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class LanceScanNodeTest {
    private LanceScanNode newScan() {
        return newScan(new LanceTable(1, "vectors", List.of(), "file:///tmp/vectors.lance"));
    }

    private LanceScanNode newScan(LanceTable table) {
        TupleDescriptor tuple = new DescriptorTable().createTupleDescriptor();
        tuple.setTable(table);
        return new LanceScanNode(new PlanNodeId(0), tuple, "LanceScanNode");
    }

    @Test
    public void testFragmentWireFormatAndRetry() {
        LanceTable table = new LanceTable(1, "catalog", "db", "vectors", List.of(),
                "s3://bucket/vectors.lance", 42, new CloudConfiguration(), List.of(0L, 0xfedcba98L));
        LanceScanNode scan = newScan(table);
        scan.setupScanRangeLocations();
        scan.setupScanRangeLocations();
        var ranges = scan.getScanRangeLocations(0);
        Assertions.assertEquals(2, ranges.size());
        Assertions.assertArrayEquals(new byte[8], ranges.get(0).scan_range.hdfs_scan_range.getLance_split_info());
        Assertions.assertArrayEquals(new byte[] {0, 0, 0, 0, (byte) 0xfe, (byte) 0xdc, (byte) 0xba, (byte) 0x98},
                ranges.get(1).scan_range.hdfs_scan_range.getLance_split_info());
        Assertions.assertEquals(42, table.toThrift(List.of()).getLanceTable().getLance_dataset_version());
        Assertions.assertTrue(scan.getNodeExplainString("", TExplainLevel.NORMAL).contains("Lance fragments: 2"));
        // All pinned fragments belong to one eager scheduling batch, even for incremental scheduling.
        Assertions.assertEquals(ranges, scan.getScanRangeLocations(1));
        Assertions.assertFalse(scan.hasMoreScanRanges());
        Assertions.assertTrue(scan.getScanRangeLocations(1).isEmpty());
        scan.prepareRetry();
        Assertions.assertEquals(ranges, scan.getScanRangeLocations(1));
    }

    @Test
    public void testLimitPrunesOnlyProvenRowsAndPreservesRetry() {
        LanceScanNode scan = newScan(new LanceTable(1, "catalog", "db", "vectors", List.of(),
                "s3://bucket/data.lance", 7, new CloudConfiguration(), List.of(0L, 3L, 6L), List.of(1L, 2L, 5L), true));
        scan.setupScanRangeLocations();
        scan.setLimit(3);
        Assertions.assertEquals(2, scan.getScanRangeLocations(0).size());
        Assertions.assertTrue(scan.getNodeExplainString("", TExplainLevel.NORMAL).contains("Lance fragments after limit: 2"));
        Assertions.assertEquals(2, scan.getScanRangeLocations(1).size());
        Assertions.assertTrue(scan.getScanRangeLocations(1).isEmpty());
        scan.prepareRetry();
        scan.setProbeRuntimeFilters(List.of(org.mockito.Mockito.mock(RuntimeFilterDescription.class)));
        Assertions.assertEquals(3, scan.getScanRangeLocations(1).size());
        scan.setProbeRuntimeFilters(List.of());
        scan.getConjuncts().add(new BoolLiteral(false));
        Assertions.assertEquals(3, scan.getScanRangeLocations(0).size());
        scan.getConjuncts().clear();
        scan.setLimit(1);
        Assertions.assertEquals(1, scan.getScanRangeLocations(0).size());
        scan.setScanOptimizeOption(new com.starrocks.sql.optimizer.ScanOptimizeOption());
        Assertions.assertEquals(1, scan.treeToThrift().getNodes().get(0).getLimit());
    }

    @Test
    public void testUnknownCountsAndOldExtensionsNeverPrune() {
        for (boolean checked : List.of(false, true)) {
            List<Long> rows = checked ? List.of(-1L, 2L, 8L) : List.of(10L, 2L, 8L);
            LanceScanNode scan = newScan(new LanceTable(1, "catalog", "db", "vectors", List.of(),
                    "s3://bucket/data.lance", 7, new CloudConfiguration(), List.of(0L, 3L, 6L), rows, checked));
            scan.setupScanRangeLocations();
            scan.setLimit(1);
            Assertions.assertEquals(3, scan.getScanRangeLocations(0).size());
        }
    }

    @Test
    public void testKnownEmptySnapshotHasNoWholeDatasetRange() {
        LanceScanNode scan = newScan(new LanceTable(1, "catalog", "db", "empty", List.of(),
                "s3://bucket/empty.lance", 1, new CloudConfiguration(), List.of()));
        scan.setupScanRangeLocations();
        Assertions.assertTrue(scan.getScanRangeLocations(0).isEmpty());
        Assertions.assertTrue(scan.getScanRangeLocations(1).isEmpty());
        Assertions.assertFalse(scan.hasMoreScanRanges());
        Assertions.assertTrue(scan.getNodeExplainString("", TExplainLevel.NORMAL).contains("Lance fragments: 0"));
    }

    @Test
    public void testWholeDatasetRangeIsIdempotent() {
        LanceScanNode scan = newScan();
        scan.setupScanRangeLocations();
        scan.setupScanRangeLocations();
        Assertions.assertEquals(1, scan.getScanRangeLocations(0).size());
        THdfsScanRange range = scan.getScanRangeLocations(0).get(0).scan_range.hdfs_scan_range;
        // Old Hive workers must reach table-type validation, not the empty-file shortcut.
        Assertions.assertEquals(1, range.getFile_length());
        Assertions.assertEquals(1, range.getLength());
        Assertions.assertFalse(range.isSetDeprecated_use_lance_jni_reader());
        Assertions.assertFalse(range.isSetLance_split_info());
        Assertions.assertEquals("file:///tmp/vectors.lance", range.getFull_path());
        Assertions.assertTrue(scan.isConnectorScanNode());
        Assertions.assertFalse(scan.getScanRangeLocations(0).get(0).getLocations().get(0).isSetBackend_id());
        Assertions.assertEquals("-1", scan.getScanRangeLocations(0).get(0).getLocations().get(0).getServer().getHostname());
    }

    @Test
    public void testIncrementalRangeConsumptionAndRetry() {
        LanceScanNode scan = newScan();
        scan.setupScanRangeLocations();
        // Plan inspection must not consume the first scheduling batch.
        Assertions.assertEquals(1, scan.getScanRangeLocations(0).size());
        Assertions.assertEquals(1, scan.getScanRangeLocations(1).size());
        Assertions.assertFalse(scan.hasMoreScanRanges());
        Assertions.assertTrue(scan.getScanRangeLocations(1).isEmpty());
        Assertions.assertEquals(1, scan.getScanRangeLocations(0).size());
        Assertions.assertTrue(scan.getScanRangeLocations(1).isEmpty());
        scan.prepareRetry();
        Assertions.assertEquals(1, scan.getScanRangeLocations(1).size());
        Assertions.assertTrue(scan.getScanRangeLocations(1).isEmpty());
        scan.setupScanRangeLocations();
        Assertions.assertEquals(1, scan.getScanRangeLocations(1).size());
    }

    @Test
    public void testSerializationPreservesScanPredicates() {
        LanceScanNode scan = newScan();
        BoolLiteral predicate = new BoolLiteral(false);
        scan.getConjuncts().add(predicate);
        scan.getScanNodePredicates().getNonPartitionConjuncts().add(predicate);
        scan.getScanNodePredicates().getNoEvalPartitionConjuncts().add(predicate);
        scan.getScanNodePredicates().getMinMaxConjuncts().add(predicate);
        scan.setScanOptimizeOption(new com.starrocks.sql.optimizer.ScanOptimizeOption());
        TPlanNode node = scan.treeToThrift().getNodes().get(0);
        Assertions.assertEquals(List.of(ExprToThrift.treeToThrift(predicate)), node.getConjuncts());
        Assertions.assertFalse(node.getHdfs_scan_node().isSetPartition_conjuncts());
        Assertions.assertFalse(node.getHdfs_scan_node().isSetMin_max_conjuncts());
    }
    @Test
    public void testExplainIncludesPredicatesAndPrunedComplexType() {
        LanceScanNode scan = newScan();
        SlotDescriptor slot = new SlotDescriptor(new SlotId(1), scan.getDesc());
        slot.setColumn(new Column("embedding", new ArrayType(IntegerType.INT)));
        slot.setType(new ArrayType(IntegerType.INT));
        scan.getDesc().addSlot(slot);
        scan.sortColumn = "embedding";
        scan.getConjuncts().add(new BoolLiteral(false));
        scan.getScanNodePredicates().getPartitionConjuncts().add(new BoolLiteral(true));
        scan.getScanNodePredicates().getNonPartitionConjuncts().add(new BoolLiteral(false));
        scan.getScanNodePredicates().getNoEvalPartitionConjuncts().add(new BoolLiteral(true));
        scan.getScanNodePredicates().getMinMaxConjuncts().add(new BoolLiteral(false));
        String normal = scan.getNodeExplainString("  ", TExplainLevel.NORMAL);
        Assertions.assertTrue(normal.contains("  TABLE: vectors"));
        Assertions.assertTrue(normal.contains("SORT COLUMN: embedding"));
        Assertions.assertTrue(normal.contains("PREDICATES: FALSE"));
        Assertions.assertTrue(normal.contains("PARTITION PREDICATES: TRUE"));
        Assertions.assertTrue(normal.contains("NON-PARTITION PREDICATES: FALSE"));
        Assertions.assertTrue(normal.contains("NO EVAL-PARTITION PREDICATES: TRUE"));
        Assertions.assertTrue(normal.contains("MIN/MAX PREDICATES: FALSE"));
        Assertions.assertTrue(normal.contains("cardinality="));
        Assertions.assertTrue(normal.contains("avgRowSize="));
        String verbose = scan.getNodeExplainString("", TExplainLevel.VERBOSE);
        Assertions.assertTrue(verbose.contains("Pruned type: 1 <-> [ARRAY<INT>]"));
        Assertions.assertFalse(verbose.contains("cardinality="));
        Assertions.assertTrue(scan.debugString().contains("lanceTable=vectors"));
        Assertions.assertTrue(scan.canUseRuntimeAdaptiveDop());
    }

    @Test
    public void testDatasetUriIsSerializedInTableDescriptor() {
        LanceTable table = new LanceTable(42, "lance_catalog", "vectors_db", "vectors",
                List.of(new Column("id", IntegerType.INT)), "s3://bucket/vectors.lance");
        TTableDescriptor thrift = table.toThrift(List.of());
        Assertions.assertEquals(42, thrift.getId());
        Assertions.assertEquals(TTableType.LANCE_TABLE, thrift.getTableType());
        Assertions.assertEquals(1, thrift.getNumCols());
        Assertions.assertEquals("vectors", thrift.getTableName());
        Assertions.assertEquals("vectors_db", thrift.getDbName());
        Assertions.assertEquals(table.getTableLocation(), thrift.getLanceTable().getLance_dataset_uri());
    }

    @Test
    public void testScanUsesSnapshotStorageConfigurationWithoutLiveCatalogLookup() {
        var cloud = com.starrocks.credential.CloudConfigurationFactory.buildCloudConfigurationForStorage(java.util.Map.of(
                "aws.s3.endpoint", "http://endpoint-a:9000", "aws.s3.access_key", "test-access",
                "aws.s3.secret_key", "test-secret"));
        LanceTable table = new LanceTable(42, "catalog-that-no-longer-exists", "datasets", "vectors",
                List.of(), "s3://bucket/vectors.lance", 7, cloud);
        var expected = table.getCloudConfiguration();
        // Neither mutation of a returned copy nor replacement/removal of the catalog changes the snapshot.
        table.getCloudConfiguration().getCloud_properties().put("aws.s3.endpoint", "http://endpoint-b:9000");
        TupleDescriptor tuple = new DescriptorTable().createTupleDescriptor();
        tuple.setTable(table);
        LanceScanNode scan = new LanceScanNode(new PlanNodeId(0), tuple, "LanceScanNode");
        scan.setScanOptimizeOption(new com.starrocks.sql.optimizer.ScanOptimizeOption());
        TPlanNode node = scan.treeToThrift().getNodes().get(0);
        Assertions.assertEquals(expected, node.getHdfs_scan_node().getCloud_configuration());
        Assertions.assertEquals("http://endpoint-a:9000", expected.getCloud_properties().get("aws.s3.endpoint"));
        Assertions.assertEquals(7, table.toThrift(List.of()).getLanceTable().getLance_dataset_version());
    }

}
