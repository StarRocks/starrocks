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
import com.starrocks.datacache.DataCacheOptions;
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
        TupleDescriptor tuple = new DescriptorTable().createTupleDescriptor();
        tuple.setTable(new LanceTable(1, "vectors", List.of(), "file:///tmp/vectors.lance"));
        return new LanceScanNode(new PlanNodeId(0), tuple, "LanceScanNode");
    }

    @Test
    public void testDataCachePopulationIsSerializedAndExplained() {
        LanceScanNode scan = newScan();
        scan.setScanOptimizeOption(new com.starrocks.sql.optimizer.ScanOptimizeOption());
        Assertions.assertFalse(scan.treeToThrift().getNodes().get(0).hdfs_scan_node.isSetDatacache_options());
        for (boolean populate : List.of(true, false)) {
            scan.setDataCacheOptions(DataCacheOptions.DataCacheOptionsBuilder.builder()
                    .setEnablePopulate(populate).build());
            var options = scan.treeToThrift().getNodes().get(0).hdfs_scan_node.getDatacache_options();
            Assertions.assertTrue(options.isSetEnable_populate_datacache());
            Assertions.assertEquals(populate, options.isEnable_populate_datacache());
            Assertions.assertTrue(scan.getNodeExplainString("", TExplainLevel.VERBOSE)
                    .contains("dataCacheOptions={populate: " + populate + "}"));
        }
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
