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

package com.starrocks.sql.plan;

import com.starrocks.common.Config;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.thrift.TExprNodeType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.TypeDeserializer;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.stream.Stream;

import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.PLANAR;
import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOGRAPHY;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOMETRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InsertSelectGeoNullPlanTest {
    private static ConnectContext context;

    @BeforeAll
    static void createTable() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        context = UtFrameUtils.createDefaultCtx();
        boolean previousGate = Config.enable_experimental_geo_table;
        Config.enable_experimental_geo_table = true;
        try {
            new StarRocksAssert(context).withDatabase("geo_insert_select_null").useDatabase("geo_insert_select_null")
                    .withTable("CREATE TABLE dst (id BIGINT NOT NULL, g GEOGRAPHY NULL, "
                            + "p GEOMETRY('EPSG:03857') NULL, l GEOMETRY('LOCAL:CITY') NULL) "
                            + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        } finally {
            Config.enable_experimental_geo_table = previousGate;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "(id,g) SELECT 1,NULL",
            "(id,p) SELECT 1,NULL",
            "SELECT 1,NULL,NULL,NULL",
            "(p,id,l,g) SELECT NULL,id+10,NULL,NULL FROM dst WHERE id IN (1,2)",
            "SELECT id,NULL,NULL,NULL FROM (SELECT 1 AS id UNION ALL SELECT 2) AS src",
            "(id,g,p) SELECT 1,CAST(NULL AS GEOGRAPHY),CAST(NULL AS GEOMETRY('epsg:03857'))",
            "(id) SELECT 1"
    })
    void plansNullWithTargetDescriptors(String query) throws Exception {
        PlanFragment fragment = UtFrameUtils.getPlanAndFragment(context, "INSERT INTO dst " + query)
                .second.getFragments().get(0);
        var schema = assertInstanceOf(OlapTableSink.class, fragment.getSink()).toThrift().getOlap_table_sink().getSchema();
        var nullTypes = fragment.getPlanRoot().treeToThrift().getNodes().stream()
                .flatMap(node -> Stream.concat(
                        node.isSetProject_node() ? node.getProject_node().getSlot_map().values().stream() : Stream.empty(),
                        node.isSetUnion_node() ? node.getUnion_node().getConst_expr_lists().stream()
                                .flatMap(List::stream) : Stream.empty()))
                .map(expr -> expr.getNodes().get(0)).filter(node -> node.getNode_type() == TExprNodeType.NULL_LITERAL)
                .filter(node -> node.isIs_nullable()).map(node -> TypeDeserializer.fromThrift(node.getType())).toList();
        var expected = List.of(new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326),
                new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857),
                new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null));
        for (int i = 0; i < expected.size(); i++) {
            var output = fragment.getOutputExprs().get(i + 1);
            var slot = schema.getSlot_descs().get(i + 1);
            var column = schema.getIndexes().get(0).getColumn_param().getColumns().get(i + 1);
            var type = assertInstanceOf(GeoType.class, output.getType());
            assertEquals(expected.get(i), type.getGeoDescriptor());
            assertTrue(output.isNullable());
            assertTrue(slot.isIsNullable());
            assertTrue(column.isIs_allow_null());
            assertEquals(type, TypeDeserializer.fromThrift(slot.getSlotType()));
            assertEquals(type, TypeDeserializer.fromThrift(column.getType_desc()));
            assertTrue(nullTypes.contains(type), "Missing nullable NULL_LITERAL of type " + type);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "(id,p) SELECT 1,CAST(NULL AS GEOGRAPHY)",
            "(id,g) SELECT 1,CAST(NULL AS GEOMETRY('EPSG:03857'))",
            "(id,p) SELECT 1,CAST(NULL AS GEOMETRY('EPSG:3857'))",
            "(id,l) SELECT 1,CAST(NULL AS GEOMETRY('LOCAL:OTHER'))",
            "(id,g) SELECT 1,CAST(NULL AS VARCHAR)",
            "(id,p) SELECT 1,CAST(NULL AS VARBINARY)",
            "(id,g) SELECT 1,CAST(NULL AS BIGINT)",
            "(id,g) SELECT id,IF(id=1,NULL,NULL) FROM dst",
            "(id,p) SELECT id,CASE WHEN id=1 THEN NULL ELSE NULL END FROM dst"
    })
    void rejectsTypedIncompatibleOutputs(String query) {
        SemanticException error = assertThrows(SemanticException.class,
                () -> UtFrameUtils.getPlanAndFragment(context, "INSERT INTO dst " + query));
        assertTrue(error.getDetailMsg().contains("native geo assignments require identical types"), error.getMessage());
    }
}
