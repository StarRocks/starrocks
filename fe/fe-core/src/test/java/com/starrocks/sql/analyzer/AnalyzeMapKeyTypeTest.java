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

package com.starrocks.sql.analyzer;

import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

// BITMAP, HLL and PERCENTILE have no comparison on the BE, so they must never reach a MAP key, including
// through MAP types that are deduced from function arguments or lambda results.
public class AnalyzeMapKeyTypeTest {
    private static final String ERROR = "Map key doesn't support type: ";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "to_bitmap(v1)       | BITMAP",
            "hll_hash(v1)        | HLL",
            "percentile_hash(v1) | PERCENTILE"})
    public void testMetricKeyRejected(String metric, String typeName) {
        String scalarError = ERROR + typeName;
        analyzeFail("select map{" + metric + ": v2} from t0", scalarError);
        analyzeFail("select map_from_arrays([" + metric + "], [v2]) from t0", scalarError);
        analyzeFail("select cardinality(map_from_arrays([" + metric + "], [v2])) from t0", scalarError);
        analyzeFail("select cardinality(map_from_entries([row(" + metric + ", v2)])) from t0", scalarError);
        analyzeFail("select map_from_arrays([" + metric + "], [v2])[" + metric + "] from t0", scalarError);
        analyzeFail("select cardinality(transform_keys((k, v) -> " + metric.replace("v1", "k")
                + ", map{v1: v2})) from t0", scalarError);
        analyzeFail("select cardinality(map_apply((k, v) -> (" + metric.replace("v1", "k")
                + ", v), map{v1: v2})) from t0", scalarError);

        // A metric type nested anywhere inside the key compares through the same BE path.
        List<String> nestedKeys = List.of("[" + metric + "]", "row(" + metric + ")",
                "named_struct('a', 1, 'b', [" + metric + "])");
        for (String key : nestedKeys) {
            analyzeFail("select cardinality(map_from_arrays([" + key + "], [v2])) from t0", ERROR);
        }
        // So does a MAP key buried in a value, an array element or a struct field.
        analyzeFail("select cardinality(map{1: map_from_arrays([" + metric + "], [v2])}) from t0", ERROR);
        analyzeFail("select cardinality([map_from_arrays([" + metric + "], [v2])]) from t0", ERROR);
        analyzeFail("select row(map_from_arrays([" + metric + "], [v2])) from t0", ERROR);
    }

    @Test
    public void testOtherKeysAndMetricValuesAccepted() {
        // Metric types are fine as MAP values.
        analyzeSuccess("select cardinality(map{v1: to_bitmap(v2)}) from t0");
        analyzeSuccess("select cardinality(map_from_arrays([v1], [hll_hash(v2)])) from t0");
        analyzeSuccess("select cardinality(map_from_arrays([v1], [percentile_hash(v2)])) from t0");
        analyzeSuccess("select bitmap_to_string(map_from_arrays([v1], [to_bitmap(v2)])[v1]) from t0");
        // Keys with a real comparison keep working, including the complex and JSON keys that map_from_arrays builds.
        analyzeSuccess("select map_from_arrays([v1], [v2])[v1] from t0");
        analyzeSuccess("select map_from_arrays(['a'], [to_bitmap(v2)]) is null from t0");
        analyzeSuccess("select map_from_arrays([[v1]], [v2])[[v1]] from t0");
        analyzeSuccess("select map_from_arrays([parse_json('1')], [v2])[parse_json('1')] from t0");
        analyzeSuccess("select cardinality(transform_keys((k, v) -> k + 1, map{v1: v2})) from t0");
    }
}
