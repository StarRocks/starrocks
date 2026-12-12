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

import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.optimizer.statistics.MockDictManager;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A MATCH reads its column as a string in the storage layer, so the low-cardinality rewrite must never hand it dict
 * codes. That only rules out the rewrite when the MATCH reads a column defined on a dict column elsewhere (a view's
 * projection or aggregate); a MATCH on a column without a dict must leave the other string columns encoded.
 */
public class LowCardinalityMatchTest extends PlanTestBase {

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        starRocksAssert.withTable("CREATE TABLE match_log (\n" +
                "  ts datetime NOT NULL,\n" +
                "  severity varchar(20) NULL,\n" +
                "  service varchar(50) NULL,\n" +
                "  body varchar(2000) NULL,\n" +
                "  INDEX gin_body (body) USING GIN (\"parser\" = \"english\")\n" +
                ") DUPLICATE KEY(ts) DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")");
        starRocksAssert.withView("CREATE VIEW match_log_view (c_ts, c_body) AS SELECT ts, body FROM match_log");
        starRocksAssert.withView("CREATE VIEW match_log_agg_view (c_ts, c_body) AS " +
                "SELECT ts, max(body) FROM match_log GROUP BY ts");
        FeConstants.USE_MOCK_DICT_MANAGER = true;
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(true);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeV2(true);
    }

    @AfterAll
    public static void afterClass() {
        FeConstants.USE_MOCK_DICT_MANAGER = false;
        connectContext.getSessionVariable().setEnableLowCardinalityOptimize(false);
    }

    // The usual log table: body is high cardinality, so it has no global dict. A mock-up set up inside a test method
    // is reverted when the test ends.
    private void mockNoDictOnBody() {
        new MockUp<MockDictManager>() {
            @Mock
            public boolean hasGlobalDict(OlapTable table, ColumnId columnName, long versionTime) {
                return !columnName.getId().equalsIgnoreCase("body");
            }
        };
    }

    @Test
    public void testMatchOnColumnWithoutDictKeepsRewrite() throws Exception {
        mockNoDictOnBody();
        String sql = "SELECT severity, count(*) FROM match_log WHERE body MATCH 'error' GROUP BY severity";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "Decode");
        assertContains(plan, "body MATCH 'error'");

        sql = "SELECT severity, service, count(*) FROM match_log " +
                "WHERE body MATCH 'error' AND severity = 'WARN' GROUP BY severity, service";
        plan = getFragmentPlan(sql);
        assertContains(plan, "Decode");
        assertContains(plan, "body MATCH 'error'");
    }

    @Test
    public void testMatchOnDictScanColumnKeepsRewrite() throws Exception {
        // body has a dict, but the MATCH keeps it a string; severity is still encoded
        String sql = "SELECT severity, count(*) FROM match_log WHERE body MATCH 'error' GROUP BY severity";
        String plan = getFragmentPlan(sql);
        assertContains(plan, "Decode");
        assertContains(plan, "body MATCH 'error'");
    }

    @Test
    public void testMatchOnPassThroughViewColumn() throws Exception {
        // the view's column is the scan's own column, so the MATCH keeps reading it as a string
        String sql = "SELECT * FROM match_log_view WHERE c_body MATCH 'abd' AND c_body MATCH 'bcd'";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "Decode");
        assertContains(plan, "MATCH 'abd'");
    }

    @Test
    public void testMatchOnAggregatedViewColumnSkipsRewrite() throws Exception {
        // c_body is max(body), defined on a dict column: it cannot be kept a string, so the rewrite is skipped
        String sql = "SELECT * FROM match_log_agg_view WHERE c_body MATCH 'abd'";
        String plan = getFragmentPlan(sql);
        assertNotContains(plan, "Decode");
        assertContains(plan, "MATCH 'abd'");
    }

    @Test
    public void testMatchOnUnionConstantReadsString() throws Exception {
        // c is all constants across the UNION ALL, so the union may generate a dict for it. The MATCH is pushed into
        // each branch and must still read the string constant there; only the union output is encoded.
        String sql = "SELECT c, s, count(*) FROM (" +
                "(SELECT 'a' AS c, severity AS s FROM match_log LIMIT 10) UNION ALL " +
                "(SELECT 'b' AS c, severity AS s FROM match_log LIMIT 10)) u WHERE c MATCH 'a' GROUP BY c, s";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "Decode");
        assertContains(plan, "5 <-> 'a'");
        assertContains(plan, "predicates: 5: expr MATCH 'a'");
        assertContains(plan, "10 <-> 'b'");
        assertContains(plan, "predicates: 10: expr MATCH 'a'");
    }
}
