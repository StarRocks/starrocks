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

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;

public class IntervalAsValueTest {
    private static final String MSG = "can only be used to add to or subtract from a DATE or DATETIME value";

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
    }

    @Test
    public void testBareIntervalIsRejected() {
        analyzeFail("select interval 1 day", "interval 1 DAY " + MSG);
        analyzeFail("select interval 1 day from tall", MSG);
        analyzeFail("select interval 2 day * 3 from tall", MSG);
        analyzeFail("select th from tall where interval 1 day is null", MSG);
        analyzeFail("select interval 1 day = interval 1 day", MSG);
    }

    @Test
    public void testIntervalCastOrSubscriptIsRejected() {
        analyzeFail("select (interval 1 day)::array<varchar(10)> from tall", MSG);
        analyzeFail("select cast(interval 1 day as bigint) from tall", MSG);
        analyzeFail("select (interval 1 day)[1] from tall", MSG);
        analyzeFail("select ti + interval 1 day::array<varchar(10)> from tall", MSG);
    }

    @Test
    public void testIntervalInWindowFunctionIsRejected() {
        analyzeFail("select sum(interval 1 day) over () from tall", MSG);
        analyzeFail("select count(interval 1 day) over (order by th range between interval 1 day preceding "
                + "and current row) from tall", MSG);
        analyzeFail("select sum(tc) over (partition by interval 1 day) from tall", MSG);
        analyzeFail("select sum(tc) over (order by interval 1 day) from tall", MSG);
    }

    @Test
    public void testDateArithmeticStillWorks() {
        analyzeSuccess("select th + interval 1 day from tall");
        analyzeSuccess("select th - interval 2 day * 3 from tall");
        analyzeSuccess("select interval 1 day + th from tall");
        analyzeSuccess("select date_add(th, interval 1 day) from tall");
        analyzeSuccess("select time_slice(th, interval 5 minute) from tall");
        analyzeSuccess("select sum(tc) over (order by th range between interval 1 day preceding and current row) "
                + "from tall");
        analyzeSuccess("select sum(tc) over (order by th range between interval 1 day preceding "
                + "and interval 2 hour following) from tall");
        analyzeSuccess("select sum(tc) over (partition by th + interval 1 day order by th "
                + "range between interval 1 day preceding and current row) from tall");
    }
}
