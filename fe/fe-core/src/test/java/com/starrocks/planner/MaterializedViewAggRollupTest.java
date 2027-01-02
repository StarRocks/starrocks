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

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.starrocks.sql.optimizer.rule.transformation.materialization.common.AggregateFunctionRollupUtils.REWRITE_ROLLUP_FUNCTION_MAP;

public class MaterializedViewAggRollupTest extends MaterializedViewTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.USE_MOCK_DICT_MANAGER = true;
        MaterializedViewTestBase.beforeClass();
        starRocksAssert.useDatabase(MATERIALIZED_DB_NAME);
        createTables("sql/ssb/", Lists.newArrayList("customer", "dates", "supplier", "part", "lineorder"));
    }

    @Test
    public void testArrayAggDistinctRollupKeepsDecimalType() throws Exception {
        // array_agg_distinct rolls up to array_unique_agg, which is registered as ARRAY<DECIMAL128(-1, -1)>.
        // The rewritten function must keep the concrete decimal type of the MV column.
        starRocksAssert.withTable("CREATE TABLE t_rollup_decimal (\n" +
                "  k1 int NULL,\n" +
                "  k2 int NULL,\n" +
                "  d decimal(38, 10) NOT NULL\n" +
                ") DUPLICATE KEY(k1)\n" +
                "DISTRIBUTED BY HASH(k1) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        try {
            String mv = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select k1, k2, array_agg_distinct(d) as ad from t_rollup_decimal group by k1, k2";
            starRocksAssert.withMaterializedView(mv, () -> {
                List<String> queries = ImmutableList.of(
                        "select k1, count(distinct d) from t_rollup_decimal group by k1",
                        "select k1, sum(distinct d) from t_rollup_decimal group by k1",
                        "select k1, array_agg_distinct(d) from t_rollup_decimal group by k1");
                for (String query : queries) {
                    sql(query).contains("mv0");
                    String thrift = getThriftPlan(query);
                    // All of them roll up through array_unique_agg(ARRAY<DECIMAL128(-1, -1)>).
                    Assertions.assertTrue(thrift.contains("function_name:array_unique_agg"), thrift);
                    // BE builds aggregate results from each function's ret_type and intermediate_type.
                    List<String> aggFns = getAggregateFunctionSignatures(thrift);
                    Assertions.assertFalse(aggFns.isEmpty(), thrift);
                    for (String fn : aggFns) {
                        Assertions.assertFalse(fn.contains("precision:-1"), query + "\n" + fn);
                    }
                }
            });
        } finally {
            starRocksAssert.dropTable("t_rollup_decimal");
        }
    }

    @Test
    public void testArrayAggDistinctRollup() {
        String mvFormat = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as select LO_ORDERDATE, LO_CUSTKEY, %s as a " +
                "from lineorder group by LO_ORDERDATE, LO_CUSTKEY";
        String queryFormat = "select LO_ORDERDATE, %s from lineorder group by LO_ORDERDATE";

        starRocksAssert.withMaterializedView(String.format(mvFormat, "array_agg_distinct(LO_REVENUE)"), () -> {
            for (String agg : List.of("array_agg_distinct(LO_REVENUE)", "array_agg(distinct LO_REVENUE)",
                    "array_length(array_agg_distinct(LO_REVENUE))")) {
                // the MV column is an array: array_agg can't merge it
                sql(String.format(queryFormat, agg)).contains("mv0").contains("array_unique_agg")
                        .notContain("output: array_agg(");
            }
        });

        // array_unique_agg does not keep the order
        String orderedAgg = "array_agg(distinct LO_TAX order by LO_TAX desc)";
        starRocksAssert.withMaterializedView(String.format(mvFormat, orderedAgg), () -> {
            sql(String.format(queryFormat, orderedAgg)).nonMatch("mv0");
            sql("select LO_ORDERDATE, LO_CUSTKEY, " + orderedAgg + " from lineorder group by LO_ORDERDATE, LO_CUSTKEY")
                    .match("mv0");
        });
    }

    private static List<String> getAggregateFunctionSignatures(String thrift) {
        List<String> result = Lists.newArrayList();
        String aggMarker = "aggregate_fn:TAggregateFunction(";
        for (int pos = thrift.indexOf(aggMarker); pos >= 0; pos = thrift.indexOf(aggMarker, pos + 1)) {
            int start = thrift.lastIndexOf("fn:TFunction(", pos);
            int end = thrift.indexOf("is_distinct:", pos);
            result.add(thrift.substring(start, end));
        }
        return result;
    }

    @Test
    public void testAggPushDown_RollupFunctions_Simple() {
        String mvAggArg = "LO_REVENUE";
        String queryAggArg = "LO_REVENUE";
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {
            String funcName = e.getKey();
            String mvAggFunc = getAggFunction(funcName, mvAggArg);
            String queryAggFunc = getAggFunction(funcName, queryAggArg);
            String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select LO_ORDERDATE, LO_CUSTKEY, %s as revenue_sum\n" +
                    "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", mvAggFunc);
            starRocksAssert.withMaterializedView(mv, () -> {
                String query = String.format("select LO_ORDERDATE, %s as revenue_sum\n" +
                        "   from lineorder l \n" +
                        "   group by LO_ORDERDATE", queryAggFunc);
                sql(query).contains("mv0");
            });
        }
    }

    @Test
    public void testAggPushDown_RollupFunctions_MV_WithExpr1() {
        String mvAggArg = "(LO_REVENUE + 1) * 2";
        String queryAggArg = "(LO_REVENUE + 1) * 2";
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {
            String funcName = e.getKey();
            String mvAggFunc = getAggFunction(funcName, mvAggArg);
            String queryAggFunc = getAggFunction(funcName, queryAggArg);
            String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select LO_ORDERDATE, LO_CUSTKEY, %s as revenue_sum\n" +
                    "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", mvAggFunc);
            starRocksAssert.withMaterializedView(mv, () -> {
                String query = String.format("select LO_ORDERDATE, %s as revenue_sum\n" +
                        "   from lineorder l \n" +
                        "   group by LO_ORDERDATE", queryAggFunc);
                sql(query).contains("mv0");
            });
        }
    }

    @Test
    public void testAggPushDown_RollupFunctions_MV_WithExpr2() {
        String mvAggArg = "LO_REVENUE";
        String queryAggArg = "LO_REVENUE";
        Set<String> numberAggFunctions = ImmutableSet.of("sum", "avg", "count", "min", "max");
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {
            String funcName = e.getKey();
            if (!numberAggFunctions.contains(funcName)) {
                continue;
            }
            String mvAggFunc = getAggFunction(funcName, mvAggArg);
            String queryAggFunc = getAggFunction(funcName, queryAggArg);
            String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select LO_ORDERDATE, LO_CUSTKEY, %s as revenue_sum\n" +
                    "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", mvAggFunc);
            starRocksAssert.withMaterializedView(mv, () -> {
                String query = String.format("select LO_ORDERDATE, " +
                        "   %s + 1 as revenue_sum\n" +
                        "   from lineorder l \n" +
                        "   group by LO_ORDERDATE", queryAggFunc, queryAggFunc);
                sql(query).contains("mv0");
            });
        }
    }

    private String getAggFunction(String funcName, String aggArg) {
        if (funcName.equals(FunctionSet.ARRAY_AGG)) {
            funcName = String.format("array_agg(distinct %s)", aggArg);
        } else if (funcName.equals(FunctionSet.BITMAP_UNION)) {
            funcName = String.format("bitmap_union(to_bitmap(%s))", aggArg);
        } else if (funcName.equals(FunctionSet.PERCENTILE_UNION)) {
            funcName = String.format("percentile_union(percentile_hash(%s))", aggArg);
        } else if (funcName.equals(FunctionSet.HLL_UNION)) {
            funcName = String.format("hll_union(hll_hash(%s))", aggArg);
        } else {
            funcName = String.format("%s(%s)", funcName, aggArg);
        }
        return funcName;
    }

    @Test
    public void testAggPushDown_RollupFunctions_QueryMV_NoMatch() {
        // query and mv's agg function is not the same, cannot rewrite.
        String mvAggArg = "LO_REVENUE";
        String queryAggArg = "(LO_REVENUE + 1) * 2";
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {
            String funcName = e.getKey();
            String mvAggFunc = getAggFunction(funcName, mvAggArg);
            String queryAggFunc = getAggFunction(funcName, queryAggArg);
            String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select LO_ORDERDATE, LO_CUSTKEY, %s as revenue_sum\n" +
                    "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", mvAggFunc);
            starRocksAssert.withMaterializedView(mv, () -> {
                String query = String.format("select LO_ORDERDATE, %s as revenue_sum\n" +
                        "   from lineorder l join \n" +
                        "   group by LO_ORDERDATE", queryAggFunc);
                sql(query).nonMatch("mv0");
            });
        }
    }

    @Test
    public void testAggPushDown_RollupFunctions_Multi_Aggs1() {
        // one query contains multi agg functions, all can be rewritten.
        String aggArg = "LO_REVENUE";
        List<String> aggFuncs = Lists.newArrayList();
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {
            String funcName = e.getKey();
            String mvAggFunc = getAggFunction(funcName, aggArg);
            aggFuncs.add(mvAggFunc);
        }
        String agg = Joiner.on(", ").join(aggFuncs);
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, %s \n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", agg);
        starRocksAssert.withMaterializedView(mv, () -> {
            String query = String.format("select LO_ORDERDATE, %s \n" +
                    "   from lineorder l \n" +
                    "   group by LO_ORDERDATE", agg);
            sql(query).match("mv0");
        });
    }

    @Test
    public void testAggPushDown_RollupFunctions_Multi_Aggs2() {
        // one query contains multi agg functions, all can be rewritten.
        String aggArg = "LO_REVENUE";

        // add both rollup functions and equivalent agg functions
        Map<String, String> mvFunToQueryFuncMap = Maps.newHashMap();
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {
            String funcName = e.getKey();
            String mvAggFunc = getAggFunction(funcName, aggArg);
            mvFunToQueryFuncMap.put(mvAggFunc, mvAggFunc);
        }
        List<Pair<String, String>> equivalentFuncs = ImmutableList.of(
                Pair.create(String.format("bitmap_union(to_bitmap(%s))", aggArg), String.format("count(distinct(%s))", aggArg)),
                Pair.create(String.format("bitmap_union(to_bitmap(%s))", aggArg),
                        String.format("bitmap_union_count(to_bitmap(%s))", aggArg)),
                Pair.create(String.format("array_agg_distinct(%s)", aggArg), String.format("count(distinct(%s))", aggArg)),
                Pair.create(String.format("array_agg_distinct(%s)", aggArg), String.format("sum(distinct(%s))", aggArg))
        );
        for (Pair<String, String> pair : equivalentFuncs) {
            mvFunToQueryFuncMap.put(pair.first, pair.second);
        }

        String queryAgg = Joiner.on(", ").join(mvFunToQueryFuncMap.keySet());
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, %s \n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", queryAgg);

        String mvAgg = Joiner.on(", ").join(mvFunToQueryFuncMap.values());
        starRocksAssert.withMaterializedView(mv, () -> {
            String query = String.format("select LO_ORDERDATE, %s \n" +
                    "   from lineorder l\n" +
                    "   group by LO_ORDERDATE", mvAgg);
            sql(query).match("mv0");
        });
    }

    @Test
    public void testAggPushDown_RollupFunctions_MultiSameFunctions_BadCase() {
        int repeatTimes = 1;
        String aggArg = "LO_REVENUE";
        String aggFunc = String.format("bitmap_union(to_bitmap(%s))", aggArg);
        List<String> repeatAggs = Lists.newArrayList();
        for (int i = 0; i < repeatTimes; i++) {
            repeatAggs.add(String.format("%s as agg%s", aggFunc, i));
        }
        String agg = Joiner.on(", ").join(repeatAggs);
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, %s \n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", agg);
        starRocksAssert.withMaterializedView(mv, () -> {
            String query = String.format("select LO_ORDERDATE, %s \n" +
                    "   from lineorder l\n" +
                    "   group by LO_ORDERDATE", agg);
            sql(query);
        });
    }

    @Test
    public void testAggPushDown_RollupFunctions_MultiSameAggs1() {
        // one query contains multi same agg functions, all can be rewritten.
        String aggArg = "LO_REVENUE";
        List<String> aggFuncs = Lists.newArrayList();
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {
            String funcName = e.getKey();
            String mvAggFunc = getAggFunction(funcName, aggArg);
            aggFuncs.add(mvAggFunc);
        }

        int repeatTimes = 4;
        for (String aggFunc : aggFuncs) {
            if (aggFunc.contains("bitmap_union")) {
                continue;
            }
            List<String> repeatAggs = Lists.newArrayList();
            for (int i = 0; i < repeatTimes; i++) {
                repeatAggs.add(String.format("%s as agg%s", aggFunc, i));
            }
            String agg = Joiner.on(", ").join(repeatAggs);
            String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select LO_ORDERDATE, LO_CUSTKEY, %s \n" +
                    "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", agg);
            starRocksAssert.withMaterializedView(mv, () -> {
                String query = String.format("select LO_ORDERDATE, %s \n" +
                        "   from lineorder l \n" +
                        "   group by LO_ORDERDATE", agg);
                sql(query).match("mv0");
            });
        }
    }

    @Test
    public void testAggPushDown_RollupFunctions_MultiSameAggs2() {
        // one query contains multi same agg functions, all can be rewritten.
        String aggArg = "LO_REVENUE";
        List<Pair<String, String>> aggFuncs = ImmutableList.of(
                Pair.create(String.format("bitmap_union(to_bitmap(%s))", aggArg), String.format("count(distinct(%s))", aggArg)),
                Pair.create(String.format("bitmap_union(to_bitmap(%s))", aggArg),
                        String.format("bitmap_union_count(to_bitmap(%s))", aggArg)),
                Pair.create(String.format("array_agg_distinct(%s)", aggArg), String.format("count(distinct(%s))", aggArg)),
                Pair.create(String.format("array_agg_distinct(%s)", aggArg), String.format("sum(distinct(%s))", aggArg))
        );


        int repeatTimes = 4;
        for (Pair<String, String> pair : aggFuncs) {
            List<String> repeatAggs = Lists.newArrayList();
            for (int i = 0; i < repeatTimes; i++) {
                repeatAggs.add(String.format("%s as agg%s", pair.second, i));
            }
            String agg = Joiner.on(", ").join(repeatAggs);
            String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select LO_ORDERDATE, LO_CUSTKEY, %s \n" +
                    "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", pair.first);
            starRocksAssert.withMaterializedView(mv, () -> {
                String query = String.format("select LO_ORDERDATE, %s \n" +
                        "   from lineorder l\n" +
                        "   group by LO_ORDERDATE", agg);
                sql(query).match("mv0");
            });
        }
    }

    private static final Set<String> IGNORE_AGG_FUNCTIONS = Sets.newHashSet("bitmap", "array", "hll", "percentile");
    private boolean isAggFunctionSupportHaving(String funcName) {
        for (String ignore : IGNORE_AGG_FUNCTIONS) {
            if (StringUtils.containsIgnoreCase(funcName, ignore)) {
                return false;
            }
        }
        return true;
    }

    @Test
    public void testAggPushDown_RollupFunctions_With_Having() {
        String mvAggArg = "(LO_REVENUE + 1) * 2";
        String queryAggArg = "(LO_REVENUE + 1) * 2";
        for (Map.Entry<String, String> e : REWRITE_ROLLUP_FUNCTION_MAP.entrySet()) {

            String funcName = e.getKey();
            String mvAggFunc = getAggFunction(funcName, mvAggArg);
            if (!isAggFunctionSupportHaving(mvAggFunc)) {
                continue;
            }

            // HLL, BITMAP, PERCENTILE and ARRAY, MAP, STRUCT type couldn't as Predicate
            String queryAggFunc = getAggFunction(funcName, queryAggArg);
            String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                    "select LO_ORDERDATE, LO_CUSTKEY, %s as revenue_sum\n" +
                    "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", mvAggFunc);
            starRocksAssert.withMaterializedView(mv, () -> {
                String query = String.format("select LO_ORDERDATE, %s as revenue_sum\n" +
                        "   from lineorder l\n" +
                        "   group by LO_ORDERDATE having revenue_sum is not null", queryAggFunc);
                sql(query).contains("mv0");
            });
        }
    }

    @Test
    public void testJoinWithAggPushDown_BitmapUnion1() {
        String aggArg = "LO_REVENUE";
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, bitmap_union(to_bitmap(%s)) as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", aggArg);
        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = new String[]{
                    // count distinct
                    String.format("select LO_ORDERDATE, count(distinct %s) as revenue_sum\n" +
                            "   from lineorder l group by LO_ORDERDATE", aggArg),
                    // mutli_distinct_count
                    String.format("select LO_ORDERDATE, multi_distinct_count(%s) as revenue_sum\n" +
                            "   from lineorder \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // bitmap_union_count
                    String.format("select LO_ORDERDATE, bitmap_union_count(to_bitmap(%s)) as revenue_sum\n" +
                            "   from lineorder l\n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // bitmap_union
                    String.format("select LO_ORDERDATE, bitmap_union(to_bitmap(%s)) as revenue_sum\n" +
                            "   from lineorder l\n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // bitmap_agg
                    String.format("select LO_ORDERDATE, bitmap_agg(%s) as revenue_sum\n" +
                            "   from lineorder l\n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // no need to push down
                    String.format("select LO_ORDERDATE, bitmap_union_count(revenue_sum) from (" +
                            "   select LO_ORDERDATE, bitmap_union(to_bitmap(%s)) as revenue_sum\n" +
                            "   from lineorder l\n" +
                            "   group by LO_ORDERDATE) a group by LO_ORDERDATE", aggArg),
            };

            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).contains("mv0");
            }
        });
    }

    @Test
    public void testJoinWithAggPushDown_BitmapUnion2() {
        String aggArg = "(LO_REVENUE + 10) * 10";
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, bitmap_union(to_bitmap(%s)) as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", aggArg);
        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = new String[]{
                    // count distinct
                    String.format("select LO_ORDERDATE, count(distinct %s) as revenue_sum\n" +
                            "   from lineorder l group by LO_ORDERDATE", aggArg),
                    // mutli_distinct_count
                    String.format("select LO_ORDERDATE, multi_distinct_count(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // bitmap_union_count
                    String.format("select LO_ORDERDATE, bitmap_union_count(to_bitmap(%s)) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // bitmap_union
                    String.format("select LO_ORDERDATE, bitmap_union(to_bitmap(%s)) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // bitmap_agg
                    String.format("select LO_ORDERDATE, bitmap_agg(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    // no need to push down
                    String.format("select LO_ORDERDATE, bitmap_union_count(revenue_sum) from (" +
                            "   select LO_ORDERDATE, bitmap_union(to_bitmap(%s)) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE) a group by LO_ORDERDATE", aggArg),
            };

            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).contains("mv0");
            }
        });
    }

    @Test
    public void testAggPushDown_HLLUnion1() {
        String aggArg = "LO_REVENUE";
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, hll_union(hll_hash(%s)) as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", aggArg);

        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = {
                    String.format("select LO_ORDERDATE, hll_union(hll_hash(%s)) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, approx_count_distinct(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, ndv(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, hll_union_agg(hll_hash(%s)) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
            };
            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).contains("mv0");
            }
        });
    }

    @Test
    public void testAggPushDown_HLLUnionOfCharCast() {
        // cast(x as char(N)) keeps only N characters: its HLL does not answer a count over x, nor the reverse
        String mv = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, hll_union(hll_hash(cast(LO_SHIPMODE as char(2)))) as h\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY";
        starRocksAssert.withMaterializedView(mv, () -> {
            sql("select LO_ORDERDATE, approx_count_distinct(LO_SHIPMODE) from lineorder l group by LO_ORDERDATE")
                    .nonMatch("mv0");
            sql("select LO_ORDERDATE, hll_union_agg(hll_hash(LO_SHIPMODE)) from lineorder l group by LO_ORDERDATE")
                    .nonMatch("mv0");
            sql("select LO_ORDERDATE, approx_count_distinct(cast(LO_SHIPMODE as char(2))) " +
                    "from lineorder l group by LO_ORDERDATE").contains("mv0");
            sql("select LO_ORDERDATE, hll_union_agg(hll_hash(cast(LO_SHIPMODE as char(2)))) " +
                    "from lineorder l group by LO_ORDERDATE").contains("mv0");
        });

        mv = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, hll_union(hll_hash(LO_SHIPMODE)) as h\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY";
        starRocksAssert.withMaterializedView(mv, () -> {
            sql("select LO_ORDERDATE, hll_union_agg(hll_hash(cast(LO_SHIPMODE as char(2)))) " +
                    "from lineorder l group by LO_ORDERDATE").nonMatch("mv0");
            sql("select LO_ORDERDATE, approx_count_distinct(cast(LO_SHIPMODE as char(2))) " +
                    "from lineorder l group by LO_ORDERDATE").nonMatch("mv0");
            sql("select LO_ORDERDATE, hll_union_agg(hll_hash(cast(LO_SHIPMODE as varchar))) " +
                    "from lineorder l group by LO_ORDERDATE").contains("mv0");
        });
    }

    @Test
    public void testAggPushDown_HLLUnion2() {
        String aggArg = "case when (LO_REVENUE > 10) then 0 else LO_REVENUE end";
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, hll_union(hll_hash(%s)) as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", aggArg);

        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = {
                    String.format("select LO_ORDERDATE, hll_union(hll_hash(%s)) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, approx_count_distinct(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, ndv(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, hll_union_agg(hll_hash(%s)) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
            };
            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).contains("mv0");
            }
        });
    }

    @Test
    public void testAggPushDown_ArrayAggDistinct1() {
        String aggArg = "LO_REVENUE";
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, array_agg_distinct(%s) as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", aggArg);

        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = {
                    String.format("select LO_ORDERDATE, array_agg_distinct(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, count(distinct %s) " +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, sum(distinct %s) " +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, multi_distinct_count(%s) " +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
            };
            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).contains("mv0");
            }
        });
    }

    @Test
    public void testAggPushDown_ArrayAggDistinct2() {
        String aggArg = "(LO_REVENUE * 2) + 1";
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, array_agg_distinct(%s) as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", aggArg);

        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = {
                    String.format("select LO_ORDERDATE, array_agg_distinct(%s) as revenue_sum\n" +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, count(distinct %s) " +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, sum(distinct %s) " +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
                    String.format("select LO_ORDERDATE, multi_distinct_count(%s) " +
                            "   from lineorder l \n" +
                            "   group by LO_ORDERDATE", aggArg),
            };
            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).contains("mv0");
            }
        });
    }

    @Test
    public void testAggPushDown_ArrayAgg() {
        // array_agg has no rollup function but array_agg(distinct) has.
        String funcName = "array_agg(LO_REVENUE)";
        String mv = String.format("CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, %s as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY", funcName);
        String aggFuncName = funcName;
        starRocksAssert.withMaterializedView(mv, () -> {
            String query = String.format("select LO_ORDERDATE, %s as revenue_sum\n" +
                    "   from lineorder l \n" +
                    "   group by LO_ORDERDATE", aggFuncName);
            sql(query).nonMatch("mv0");
        });
    }

    @Test
    public void testJoinWithAggPushDown_PercentileUnion() {
        String mv = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, LO_CUSTKEY, percentile_union(percentile_hash(LO_REVENUE)) as revenue_sum\n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY";
        starRocksAssert.withMaterializedView(mv, () -> {
            {
                String[] queries = {
                        "select LO_ORDERDATE, percentile_union(percentile_hash(LO_REVENUE)) as revenue_sum\n" +
                                "   from lineorder l \n" +
                                "   group by LO_ORDERDATE",
                        "select LO_ORDERDATE, PERCENTILE_APPROX(LO_REVENUE, 0.11) as revenue_sum\n" +
                                "   from lineorder l \n" +
                                "   group by LO_ORDERDATE",
                };
                for (int i = 0; i < queries.length; i++) {
                    String query = queries[i];
                    sql(query).contains("mv0");
                }
            }
        });
    }

    @Test
    public void testAggPushDown_ComplexCase1() {
        String mv = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL AS\n" +
                "select LO_ORDERDATE, LO_CUSTKEY, sum(LO_REVENUE), max(LO_REVENUE), " +
                "   min(LO_REVENUE), bitmap_union(to_bitmap(LO_REVENUE))," +
                "   hll_union(hll_hash(LO_REVENUE)), percentile_union(percentile_hash(LO_REVENUE)), any_value(LO_REVENUE), " +
                "   bitmap_agg(LO_REVENUE), array_agg_distinct(LO_REVENUE) \n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY;";
        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = {"select LO_ORDERDATE, \n" +
                    "    sum(LO_REVENUE), max(LO_REVENUE), min(LO_REVENUE), \n" +
                    "    bitmap_union_count(to_bitmap(LO_REVENUE)), \n" +
                    "    approx_count_distinct(LO_REVENUE), \n" +
                    "    PERCENTILE_APPROX(LO_REVENUE, 0.5), \n" +
                    "    PERCENTILE_APPROX(LO_REVENUE, 0.7), \n" +
                    "    sum(distinct LO_REVENUE) ,\n" +
                    "    count(distinct LO_REVENUE) \n" +
                    "from lineorder l \n" +
                    "group by LO_ORDERDATE",
            };
            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).contains("mv0");
            }
        });
    }

    @Test
    public void testAggPushDown_ComplexCase2() {
        String mv = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL AS\n" +
                "select LO_ORDERDATE, LO_CUSTKEY, array_agg_distinct(LO_REVENUE) \n" +
                "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY;";
        starRocksAssert.withMaterializedView(mv, () -> {
            String[] queries = {"select LO_ORDERDATE, \n" +
                    "    sum(LO_REVENUE), max(LO_REVENUE), min(LO_REVENUE), \n" +
                    "    bitmap_union_count(to_bitmap(LO_REVENUE)), \n" +
                    "    approx_count_distinct(LO_REVENUE), \n" +
                    "    PERCENTILE_APPROX(LO_REVENUE, 0.5), \n" +
                    "    PERCENTILE_APPROX(LO_REVENUE, 0.7), \n" +
                    "    sum(distinct LO_REVENUE) ,\n" +
                    "    count(distinct LO_REVENUE) \n" +
                    "from lineorder l\n" +
                    "group by LO_ORDERDATE",
            };
            for (int i = 0; i < queries.length; i++) {
                String query = queries[i];
                sql(query).nonMatch("mv0");
            }
        });
    }

    @Test
    public void testAggPushDown_ComplexCase3() {
        List<String> mvs = ImmutableList.of(
                "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL AS\n" +
                        "select LO_ORDERDATE, LO_CUSTKEY, array_agg_distinct(LO_REVENUE) \n" +
                        "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY;",
                "CREATE MATERIALIZED VIEW mv1 REFRESH MANUAL AS\n" +
                        "select LO_ORDERDATE, LO_CUSTKEY, sum(LO_REVENUE), max(LO_REVENUE), min(LO_REVENUE), " +
                        "   bitmap_union(to_bitmap(LO_REVENUE)), " +
                        "   hll_union(hll_hash(LO_REVENUE)), percentile_union(percentile_hash(LO_REVENUE)), any_value(LO_REVENUE), " +
                        "   bitmap_agg(LO_REVENUE), array_agg_distinct(LO_REVENUE) \n" +
                        "from lineorder l group by LO_ORDERDATE, LO_CUSTKEY;"
        );
        starRocksAssert.withMaterializedViews(mvs, (obj) -> {
            try {
                String[] queries = {"select LO_ORDERDATE, \n" +
                        "    sum(LO_REVENUE), max(LO_REVENUE), min(LO_REVENUE), \n" +
                        "    bitmap_union_count(to_bitmap(LO_REVENUE)), \n" +
                        "    approx_count_distinct(LO_REVENUE), \n" +
                        "    PERCENTILE_APPROX(LO_REVENUE, 0.5), \n" +
                        "    PERCENTILE_APPROX(LO_REVENUE, 0.7), \n" +
                        "    sum(distinct LO_REVENUE) ,\n" +
                        "    count(distinct LO_REVENUE) \n" +
                        "from lineorder l \n" +
                        "group by LO_ORDERDATE",
                };
                for (int i = 0; i < queries.length; i++) {
                    String query = queries[i];
                    sql(query).contains("mv1");
                }
            } catch (Exception e) {
                Assertions.fail();
            }
        });
    }

    @Test
    public void testMultiDistinctCountIsZeroOverNoRows() {
        String mv = "CREATE MATERIALIZED VIEW mv0 REFRESH MANUAL as " +
                "select LO_ORDERDATE, array_agg_distinct(LO_REVENUE) as a, bitmap_union(to_bitmap(LO_CUSTKEY)) as b " +
                "from lineorder group by LO_ORDERDATE";
        starRocksAssert.withMaterializedView(mv, () -> {
            for (String count : List.of("multi_distinct_count(LO_REVENUE)", "count(distinct LO_REVENUE)")) {
                // without group by there is one row even if no row matches: the count must be 0 and not NULL
                sql("select " + count + " from lineorder where LO_ORDERDATE > 100").contains("mv0", "coalesce(");
                sql("select LO_ORDERDATE, " + count + " from lineorder group by LO_ORDERDATE")
                        .contains("mv0").notContain("coalesce(");
            }
        });
    }
}
