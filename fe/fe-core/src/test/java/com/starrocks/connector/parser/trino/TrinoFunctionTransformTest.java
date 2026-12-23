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

package com.starrocks.connector.parser.trino;

import com.starrocks.sql.analyzer.SemanticException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class TrinoFunctionTransformTest extends TrinoTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        TrinoTestBase.beforeClass();
    }

    @Test
    public void testFromUtf8Replacement() throws Exception {
        assertPlanContains("select from_utf8(to_utf8(cast(v1 as varchar)), 0x3F) from t0",
                "from_utf8", "to_binary");
        assertPlanContains("select from_utf8(to_utf8(cast(v1 as varchar)), '?') from t0", "from_utf8");
        assertPlanContains("select from_utf8(to_utf8(cast(v1 as varchar)), v2) from t0", "from_utf8");
        assertPlanContains("select from_utf8(to_utf8(cast(v1 as varchar))) from t0", "from_binary");
        assertPlanContains("select from_utf8(to_utf8(replace(cast(max_by(v1, v2) as varchar), 'x', 'y')), 0x3F) from t0",
                "from_utf8", "max_by");
    }

    @Test
    public void testFromUtf8CustomerFullExpression() throws Exception {
        String sql = "select group_id, from_utf8(to_utf8(replace(replace(replace(max_by(user_agent, log_timestamp), "
                + "chr(10), ' '), chr(13), ' '), '\"', '')), 0x3F) AS user_agent "
                + "from (values "
                + "    (1, 'old', timestamp '2026-11-13 01:00:00'), "
                + "    (1, concat('a', chr(10), 'b', chr(13), '\"c\"'), timestamp '2026-11-13 02:00:00'), "
                + "    (2, 'stale', timestamp '2026-11-13 01:00:00'), "
                + "    (2, concat('\"x\"', chr(13), chr(10), 'y'), timestamp '2026-11-13 03:00:00'), "
                + "    (3, cast(null as varchar), timestamp '2026-11-13 01:00:00'), "
                + "    (3, cast(null as varchar), timestamp '2026-11-13 02:00:00'), "
                + "    (4, 'ignored', cast(null as timestamp)), "
                + "    (4, '\"valid\"', timestamp '2026-11-13 01:00:00')) t(group_id, user_agent, log_timestamp) "
                + "group by group_id "
                + "order by group_id ";
        assertPlanContains(sql, "from_utf8", "max_by", "replace", "to_binary");
    }

    @Test
    public void testFromUtf8SignatureAndNulls() throws Exception {
        String stringPlan = getFragmentPlan("select from_utf8(to_utf8(cast(v1 as varchar)), '63') from t0");
        Assertions.assertTrue(stringPlan.contains("'63'"));
        assertPlanContains("select from_utf8(to_utf8(cast(v1 as varchar)), cast(null as varchar)) from t0", "NULL");
        assertPlanContains("select from_utf8(to_utf8(cast(v1 as varchar)), null) from t0", "NULL");
        assertPlanContains("select from_utf8(null, null)", "NULL");
        assertPlanContains("select from_utf8(to_utf8(cast(v1 as varchar)), cast('?' as char(2))) from t0", "from_utf8");
        for (String sql : new String[] {
                "select from_utf8(to_utf8('a'), X'3F')",
                "select from_utf8('a', '?')",
                "select from_utf8(to_utf8('a'), 1.5)",
                "select from_utf8(to_utf8('a'), true)"}) {
            Assertions.assertThrows(SemanticException.class, () -> getFragmentPlan(sql), sql);
        }
    }

    @Test
    public void testFromUtf8SqlRegressionPlans() {
        for (String sql : new String[] {
                "select 0x3F, 0X3f, 0x_3_F, -0x8000000000000000",
                "select to_hex(to_utf8(from_utf8(X'61C0AFE28241EDA080F49080808081', 0x3F)))",
                "select from_utf8(X'61FF62', ''), from_utf8(X'61FF62', '?')",
                "select to_hex(to_utf8(from_utf8(X'FF', 128512))), to_hex(to_utf8(from_utf8(X'FF', 0)))",
                "select from_utf8(cast(null as varbinary), 1114112), from_utf8(X'FF', cast(null as varchar))",
                "select id, concat('[', from_utf8(bytes, replacement), ']') from "
                        + "(values (1, X'61FF', '?'), (2, X'E282', ''), "
                        + "(3, X'FF', cast(null as varchar))) t(id, bytes, replacement) order by id",
                "select from_utf8(to_utf8(replace(max_by(v, k), 'x', 'y')), 0x3F) "
                        + "from (values ('ax', 1), ('bx', 2)) t(v, k)"}) {
            Assertions.assertDoesNotThrow(() -> getFragmentPlan(sql), sql);
        }
    }

    @Test
    public void testAggFnTransform() throws Exception {
        String sql = "select approx_distinct(v1) from t0; ";
        assertPlanContains(sql, "output: approx_count_distinct(1: v1)");

        sql = "select arbitrary(v1) from t0; ";
        assertPlanContains(sql, "output: any_value(1: v1)");

        sql = "select approx_percentile(v1, 0.99) from t0;";
        assertPlanContains(sql, "output: percentile_approx(CAST(1: v1 AS DOUBLE), 0.99)");

        sql = "select stddev(v1) from t0;";
        assertPlanContains(sql, "output: stddev_samp(1: v1)");

        sql = "select stddev_pop(v1) from t0;";
        assertPlanContains(sql, "output: stddev(1: v1)");

        sql = "select variance(v1) from t0;";
        assertPlanContains(sql, "output: var_samp(1: v1)");

        sql = "select var_pop(v1) from t0;";
        assertPlanContains(sql, "output: variance(1: v1)");

        sql = "select count_if(v1) from t0;";
        assertPlanContains(sql, "  2:AGGREGATE (update finalize)\n" +
                "  |  output: count(if(CAST(1: v1 AS BOOLEAN), 1, NULL))");
    }

    @Test
    public void testArrayFnTransform() throws Exception {
        String sql = "select array_union(c1, c2) from test_array";
        assertPlanContains(sql, "array_distinct(array_concat(2: c1, CAST(3: c2 AS ARRAY<VARCHAR");

        sql = "select concat(array[1,2,3], array[4,5,6]) from test_array";
        assertPlanContains(sql, "array_concat([1,2,3], [4,5,6])");

        sql = "select concat(c1, c2) from test_array";
        assertPlanContains(sql, "array_concat(2: c1, CAST(3: c2 AS ARRAY<VARCHAR>))");

        sql = "select concat(c1, c2, array[1,2], array[3,4]) from test_array";
        assertPlanContains(sql, "array_concat(2: c1, CAST(3: c2 AS ARRAY<VARCHAR>), " +
                "['1','2'], " +
                "['3','4']");

        sql = "select concat(c2, 2) from test_array";
        assertPlanContains(sql, "array_concat(3: c2, [2])");

        sql = "select contains(array[1,2,3], 1)";
        assertPlanContains(sql, " <slot 2> : TRUE");

        sql = "select slice(array[1,2,3,4], 2, 2)";
        assertPlanContains(sql, "array_slice([1,2,3,4], 2, 2)");

        sql = "select contains_sequence(array[1,2,3], array[1,2])";
        assertPlanContains(sql, "array_contains_seq([1,2,3], [1,2])");

        sql = "select concat_ws('_', array['1','2','3'])";
        assertPlanContains(sql, "concat_ws('_', ['1','2','3'])");

        sql = "select concat_ws('|', array_agg(event_type)) from "
            + "(select 1 as event_type union all select 1 as event_type union all select 2 as event_type)";
        assertPlanContains(sql, "concat_ws('|', CAST(8: array_agg AS ARRAY<VARCHAR>))");

        sql = "select concat_ws('.', 5,6,'s',8,9,10)";
        assertPlanContains(sql, "'5.6.s.8.9.10'");

        sql = "select array_agg(v1) from t0";
        assertPlanContains(sql, "array_agg(1: v1)");

        sql = "select array_agg(distinct v1) from t0";
        assertPlanContains(sql, "array_agg_distinct(1: v1)");

        sql = "select array_agg(distinct v1 order by v2) from t0";
        assertPlanContains(sql, "array_agg(DISTINCT 1: v1, 2: v2)");
    }

    @Test
    public void testArrayFnWithLambdaExpr() throws Exception {
        String sql = "select filter(array[], x -> true);";
        assertPlanContains(sql, "array_filter(CAST([] AS ARRAY<BOOLEAN>), array_map(<slot 2> -> TRUE, []))");

        sql = "select filter(array[5, -6, NULL, 7], x -> x > 0);";
        assertPlanContains(sql, " array_filter([5,-6,NULL,7], array_map(<slot 2> -> <slot 2> > 0, [5,-6,NULL,7]))");

        sql = "select filter(array[5, NULL, 7, NULL], x -> x IS NOT NULL);";
        assertPlanContains(sql, "array_filter([5,NULL,7,NULL], array_map(<slot 2> -> <slot 2> IS NOT NULL, [5,NULL,7,NULL]))");

        sql = "select array_sort(array[1, 2, 3])";
        assertPlanContains(sql, "array_sort([1,2,3])");
    }

    @Test
    public void testDateFnTransform() throws Exception {
        String sql = "select to_unixtime(TIMESTAMP '2023-04-22 00:00:00');";
        assertPlanContains(sql, "1682092800");

        sql = "select from_unixtime(1724049401);";
        assertPlanContains(sql, "2024-08-19 14:36:41");

        sql = "select from_unixtime(1724049401, 'America/Bogota');";
        assertPlanContains(sql, "2024-08-19 01:36:41");

        sql = "select from_unixtime(1724049401, 1, 1);";
        assertPlanContains(sql, "2024-08-19 15:37:41");

        sql = "select at_timezone(TIMESTAMP '2024-08-19 14:36:41', 'America/Bogota');";
        assertPlanContains(sql, "2024-08-19 01:36:41");

        sql = "select date_parse('2022/10/20/05', '%Y/%m/%d/%H');";
        assertPlanContains(sql, "2022-10-20 05:00:00");

        sql = "SELECT date_parse('20141221','%Y%m%d');";
        assertPlanContains(sql, "'2014-12-21'");

        sql = "select date_parse('2014-12-21 12:34:56', '%Y-%m-%d %H:%i:%s');";
        assertPlanContains(sql, "2014-12-21 12:34:56");

        sql = "select day_of_week(timestamp '2022-03-06 01:02:03');";
        assertPlanContains(sql, "dayofweek_iso('2022-03-06 01:02:03')");

        sql = "select dow(timestamp '2022-03-06 01:02:03');";
        assertPlanContains(sql, "dayofweek_iso('2022-03-06 01:02:03')");

        sql = "select dow(date '2022-03-06');";
        assertPlanContains(sql, "dayofweek_iso('2022-03-06 00:00:00')");

        sql = "select day_of_month(timestamp '2022-03-06 01:02:03');";
        assertPlanContains(sql, "dayofmonth('2022-03-06 01:02:03')");

        sql = "select day_of_month(date '2022-03-06');";
        assertPlanContains(sql, "dayofmonth('2022-03-06 00:00:00')");

        sql = "select day_of_year(timestamp '2022-03-06 01:02:03');";
        assertPlanContains(sql, "dayofyear('2022-03-06 01:02:03')");

        sql = "select day_of_year(date '2022-03-06');";
        assertPlanContains(sql, "dayofyear('2022-03-06 00:00:00')");

        sql = "select doy(timestamp '2022-03-06 01:02:03');";
        assertPlanContains(sql, "dayofyear('2022-03-06 01:02:03')");

        sql = "select doy(date '2022-03-06');";
        assertPlanContains(sql, "dayofyear('2022-03-06 00:00:00')");

        sql = "select week_of_year(timestamp '2023-01-01 00:00:00');";
        assertPlanContains(sql, "week_iso('2023-01-01 00:00:00')");

        sql = "select week(timestamp '2023-01-01');";
        assertPlanContains(sql, "week_iso('2023-01-01 00:00:00')");

        sql = "select week_of_year(date '2023-01-01');";
        assertPlanContains(sql, "week_iso('2023-01-01 00:00:00')");

        sql = "select week(date '2023-01-01');";
        assertPlanContains(sql, "week_iso('2023-01-01 00:00:00')");

        sql = "select format_datetime(TIMESTAMP '2023-06-25 11:10:20', 'yyyyMMdd HH:mm:ss')";
        assertPlanContains(sql, "20230625 11:10:20");

        sql = "select format_datetime(date '2023-06-25', 'yyyyMMdd HH:mm:ss');";
        assertPlanContains(sql, "20230625 00:00:00");

        sql = "select to_char(TIMESTAMP '2023-06-25 11:10:20', 'yyyyMMdd HH:mm:ss');";
        assertPlanContains(sql, "20230625 11:10:20");

        sql = "select parse_datetime('2023-08-02 14:37:02', 'yyyy-MM-dd HH:mm:ss')";
        assertPlanContains(sql, "str_to_jodatime('2023-08-02 14:37:02', 'yyyy-MM-dd HH:mm:ss')");

        sql = "select parse_datetime('2023-05','yyyy-MM')";
        assertPlanContains(sql, "str_to_jodatime('2023-05', 'yyyy-MM')");

        sql = "select parse_datetime('2023-08-02T14:37:02', 'yyyy-MM-dd''T''HH:mm:ss''Z''')";
        assertPlanContains(sql, "str_to_jodatime('2023-08-02T14:37:02', 'yyyy-MM-ddTHH:mm:ss')");

        connectContext.getSessionVariable().setDisableFunctionFoldConstants(true);
        sql = "select last_day_of_month(timestamp '2023-07-01 00:00:00');";
        assertPlanContains(sql, "last_day('2023-07-01 00:00:00', 'month')");

        sql = "select last_day_of_month(date '2023-07-01');";
        assertPlanContains(sql, "last_day('2023-07-01', 'month')");
        connectContext.getSessionVariable().setDisableFunctionFoldConstants(false);

        sql = "select date_diff('month', timestamp '2023-07-31', timestamp '2023-08-01');";
        assertPlanContains(sql, "date_diff('month', '2023-08-01 00:00:00', '2023-07-31 00:00:00')");

        sql = "select date_diff('month', timestamp '2023-07-31')";
        analyzeFail(sql, "date_diff function must have 3 arguments");

        sql = "select date('2026-02-20')";
        assertPlanContains(sql, "cast");

        sql = "select date('2026-02-20', 1)";
        analyzeFail(sql, "date function must have 1 argument");

        sql = "select to_date('2022-02-02', 'yyyy-mm-dd')";
        assertPlanContains(sql, "to_tera_date('2022-02-02', 'yyyy-mm-dd')");

        sql = "select to_timestamp('2022-02-02', 'yyyy-mm-dd')";
        assertPlanContains(sql, " to_tera_timestamp('2022-02-02', 'yyyy-mm-dd')");

        sql = "select year_of_week('2022-02-02')";
        assertPlanContains(sql, "<slot 2> : 2022");

        sql = "select yow('2022-02-02')";
        assertPlanContains(sql, "<slot 2> : 2022");

        sql = "select from_iso8601_timestamp('2025-02-02 14:37:02')";
        assertPlanContains(sql, "'2025-02-02 14:37:02'");

        sql = "select from_iso8601_timestamp('2025-02-02')";
        assertPlanContains(sql, "'2025-02-02 00:00:00'");
    }

    @Test
    public void testFromIso8601FnTransform() throws Exception {
        String sql = "select from_iso8601_date('2020-05-11')";
        assertPlanContains(sql, "<slot 2> : '2020-05-11'");

        sql = "select from_iso8601_date(cast(v1 as varchar)) from t0";
        assertPlanContains(sql, "to_date(CAST(CAST(1: v1 AS VARCHAR) AS DATETIME))");

        sql = "select v1 from t0 where cast(v1 as date) >= from_iso8601_date('2026-09-01')";
        assertPlanContains(sql, "CAST(1: v1 AS DATE) >= '2026-09-01'");

        sql = "select cast(date_add('day', 1, from_iso8601_date('2026-11-30')) as timestamp)";
        assertPlanContains(sql, "'2026-12-01 00:00:00'");

        sql = "select from_iso8601_timestamp('2020-05-11T11:15:05')";
        assertPlanContains(sql, "'2020-05-11 11:15:05'");

        sql = "select from_iso8601_timestamp('2020-05-11T11:15:05.055')";
        assertPlanContains(sql, "'2020-05-11 11:15:05.055000'");
    }

    @Test
    public void testDateAddFnTransform() throws Exception {
        String sql = "select date_add('day', 1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-03-09 09:00:00");

        sql = "select date_add('second', 1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-03-08 09:00:01");

        sql = "select date_add('minute', 1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-03-08 09:01:00");

        sql = "select date_add('hour', 1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-03-08 10:00:00");

        sql = "select date_add('week', 1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-03-15 09:00:00");

        sql = "select date_add('month', 1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "'2014-04-08 09:00:00'");

        sql = "select date_add('year', 1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "'2015-03-08 09:00:00'");

        sql = "select date_add('second', 2, th) from tall;";
        assertPlanContains(sql, "seconds_add(8: th, 2)");

        sql = "select date_add('minute', 2, th) from tall;";
        assertPlanContains(sql, "minutes_add(8: th, 2)");

        sql = "select date_add('hour', 2, th) from tall;";
        assertPlanContains(sql, "hours_add(8: th, 2)");

        sql = "select date_add('day', 2, th) from tall;";
        assertPlanContains(sql, "days_add(8: th, 2)");

        sql = "select date_add('week', 2, th) from tall;";
        assertPlanContains(sql, "weeks_add(8: th, 2)");

        sql = "select date_add('month', 2, th) from tall;";
        assertPlanContains(sql, "months_add(8: th, 2)");

        sql = "select date_add('year', 2, th) from tall;";
        assertPlanContains(sql, "years_add(8: th, 2)");

        sql = "select date_add('quarter', 2, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-09-08 09:00:00");

        sql = "select date_add('quarter', -1, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2013-12-08 09:00:00");

        sql = "select date_add('millisecond', 20, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-03-08 09:00:00.020000");

        sql = "select date_add('millisecond', -100, TIMESTAMP '2014-03-08 09:00:00');";
        assertPlanContains(sql, "2014-03-08 08:59:59.900000");
    }

    @Test
    public void testStringFnTransform() throws Exception {
        String sql = "select chr(56)";
        assertPlanContains(sql, "char(56)");

        sql = "select codepoint('a')";
        assertPlanContains(sql, "ascii('a')");

        sql = "select position('aa' in 'bccaab');";
        assertPlanContains(sql, "locate('aa', 'bccaab')");

        sql = "select strpos('bccaab', 'aa');";
        assertPlanContains(sql, "locate('aa', 'bccaab')");

        sql = "select length('aaa');";
        assertPlanContains(sql, "char_length('aaa')");

        sql = "SELECT str_to_map('a:1|b:2|c:3', '|', ':');";
        assertPlanContains(sql, "str_to_map(split('a:1|b:2|c:3', '|'), ':')");

        sql = "SELECT str_to_map('a');";
        assertPlanContains(sql, "str_to_map(split('a', ','), ':')");

        sql = "SELECT str_to_map('a:1|b:2|c:3', '|');";
        assertPlanContains(sql, "str_to_map(split('a:1|b:2|c:3', '|'), ':')");

        sql = "SELECT str_to_map('a:1,b:2,c:null');";
        assertPlanContains(sql, "str_to_map(split('a:1,b:2,c:null', ','), ':')");

        sql = "SELECT replace('hello-world', '-');";
        assertPlanContains(sql, "'helloworld'");

        sql = "SELECT replace('hello-world', '-', '$');";
        assertPlanContains(sql, "'hello$world'");

        sql = "select index('hello', 'l')";
        assertPlanContains(sql, "instr('hello', 'l')");
    }

    @Test
    public void testURLFnTransform() throws Exception {
        String sql = "select url_extract_path('https://www.starrocks.io/showcase?query=1')";
        assertPlanContains(sql, "parse_url('https://www.starrocks.io/showcase?query=1', 'PATH')");
    }

    @Test
    public void testJsonFnTransform() throws Exception {
        String sql = "select json_array_length('[1, 2, 3]')";
        assertPlanContains(sql, "json_length(CAST('[1, 2, 3]' AS JSON))");

        sql = "select json_parse('{\"a\": {\"b\": 1}}');";
        assertPlanContains(sql, "parse_json('{\"a\": {\"b\": 1}}')");

        sql = "select json_extract(json_parse('{\"a\": {\"b\": 1}}'), '$.a.b')";
        assertPlanContains(sql, "json_query(parse_json('{\"a\": {\"b\": 1}}'), '$.a.b')");

        sql = "select json_extract(JSON '{\"a\": {\"b\": 1}}', '$.a.b');";
        assertPlanContains(sql, "json_query(CAST('{\"a\": {\"b\": 1}}' AS JSON), '$.a.b')");

        sql = "select json_format(JSON '[1, 2, 3]')";
        assertPlanContains(sql, "'[1, 2, 3]'");

        sql = "select json_format(json_parse('{\"a\": {\"b\": 1}}'))";
        assertPlanContains(sql, "CAST(parse_json('{\"a\": {\"b\": 1}}') AS VARCHAR)");

        sql = "select json_size('{\"x\": {\"a\": 1, \"b\": 2}}', '$.x');";
        assertPlanContains(sql, "json_length(CAST('{\"x\": {\"a\": 1, \"b\": 2}}' AS JSON), '$.x')");

        sql = "select json_extract_scalar('[1, 2, 3]', '$[2]');";
        assertPlanContains(sql, "CAST(json_query(CAST('[1, 2, 3]' AS JSON), '$[2]') AS VARCHAR)");

        sql = "select json_extract_scalar(JSON '{\"a\": {\"b\": 1}}', '$.a.b');";
        assertPlanContains(sql, "CAST(json_query(CAST('{\"a\": {\"b\": 1}}' AS JSON), '$.a.b') AS VARCHAR)");

        sql = "select json_extract_scalar(json_parse('{\"a\": {\"b\": 1}}'), '$.a.b');";
        assertPlanContains(sql, "CAST(json_query(parse_json('{\"a\": {\"b\": 1}}'), '$.a.b') AS VARCHAR)");
    }

    // refer to https://trino.io/docs/current/functions/conversion.html#format
    @Test
    public void testFormat() throws Exception {
        // The expected strings are Java's String.format output for the same values.
        assertPlanContains("select format('%.2f|%.1f|%f|%.0f|%.3f', 2.675, -0.05, 1.5, 2.5, 1.5)",
                "'2.68|-0.1|1.500000|3|1.500'");
        assertPlanContains("select format('%.0f|%.2f', -0.005, -0.001)", "'-0|-0.00'");
        assertPlanContains("select format('%s|%s|%s|%s|%2$s', 'a', 5, true, DATE '2026-01-02')",
                "'a|5|true|2026-01-02|5'");
        assertPlanContains("select format('%s %d %.2f %.0f|%5d|%-5d|', NULL, NULL, NULL, NULL, NULL, NULL)",
                "'null null nu | null|null |'");
        assertPlanContains("select format('100%% done%n%s', 'x')", "'100% done\nx'");
        assertPlanContains("select format('%s|%s', CAST(NULL AS BOOLEAN), false)", "'null|false'");
        // A NULL-typed expression is kept, with its aggregate.
        assertPlanContains("select format('%s', ARRAY[NULL][1 + 0 * count(*)]) from tall", "AGGREGATE (merge finalize)",
                "<slot 13> : 'null'");

        // %d pads to the width without truncating, with zeros after the sign for the '0' flag.
        assertPlanContains("select format('%03d|%-5d|%2d', tc, tc, tc) from tall",
                "if(14: char_length >= 3, 13: cast, if(3: tc < 0, concat('-', lpad(substr(13: cast, 2), 2, '0')), " +
                        "lpad(13: cast, 3, '0')))",
                "if(14: char_length >= 5, 13: cast, rpad(13: cast, 5, ' '))",
                "if(14: char_length >= 2, 13: cast, lpad(13: cast, 2, ' '))", "'null '", "CAST(3: tc AS VARCHAR)");
        // %f rounds the magnitude of a DECIMAL and keeps the sign of the unrounded value.
        assertPlanContains("select format('%.2f', tj) from tall",
                "concat(if(13: expr, '-', ''), CAST(CAST(if(13: expr, 0 - CAST(10: tj AS DECIMAL64(13,3)), 10: tj) " +
                        "AS DECIMAL128(13,2)) AS VARCHAR))", "<slot 13> : 10: tj < 0");
        // money_format gets a DECIMAL that is already rounded half up, with a scale of 2.
        assertPlanContains("select format('%,.2f', tj) from tall",
                "concat(if(13: expr, '-', ''), money_format(CAST(if(13: expr, 0 - CAST(10: tj AS DECIMAL64(13,3)), " +
                        "10: tj) AS DECIMAL128(13,2))))");
        // %,d and %,.0f use money_format without its ".00".
        assertPlanContains("select format('%,d|%,.0f', td, tj) from tall",
                "substr(13: money_format, 1, CAST(CAST(char_length(13: money_format) AS BIGINT) - 3 AS INT))",
                "<slot 13> : money_format(4: td)", "<slot 20> : money_format(19: cast)", "AS DECIMAL128(11,0)",
                "AS DECIMAL128(13,2)");
        assertPlanContains("select format('%s %s %s', ta, td, ti) from tall",
                "ifnull(1: ta, 'null')", "CAST(4: td AS VARCHAR)", "CAST(9: ti AS VARCHAR)");

        // Arguments whose Java formatting StarRocks does not reproduce are rejected.
        analyzeFail("select format('%.2f', tf) from tall", "format() does not support %.2f for double values");
        analyzeFail("select format('%s', tf) from tall", "format() does not support %s for double values");
        analyzeFail("select format('%s', te) from tall", "format() does not support %s for float values");
        analyzeFail("select format('%s', th) from tall", "format() does not support %s for datetime values");
        analyzeFail("select format('%s', tj) from tall", "format() does not support %s for decimal(9, 3) values");
        analyzeFail("select format('%d', tj) from tall", "format() does not support %d for decimal(9, 3) values");
        analyzeFail("select format('%.2f', tc) from tall", "format() does not support %.2f for int(11) values");
        // Unsupported format strings are rejected by the Trino parser, and StarRocks has no format().
        analyzeFail("select format('%x', 1)", "No matching function with signature: format");
        analyzeFail("select format('%1$tm', th) from tall", "No matching function with signature: format");
        analyzeFail("select format('%,.3f|%5s|%+d', 1.5, 'a', 1)", "No matching function with signature: format");
        analyzeFail("select format(ta, 1) from tall", "No matching function with signature: format");
        analyzeFail("select format('%s %s', 'a')", "No matching function with signature: format");
        analyzeFail("select format('%1001d', 1)", "No matching function with signature: format");
        analyzeFail("select format('%.39f|%.2147483647f', 1.5, 1.5)", "No matching function with signature: format");
        analyzeFail("select format('%1$d|%1$d', CAST(random() * 100 AS BIGINT))",
                "format() does not support nondeterministic arguments or subqueries [%1$d]");
        analyzeFail("select format('%1$s|%1$s', (select max(ta) from tall))",
                "format() does not support nondeterministic arguments or subqueries [%1$s]");
        analyzeFail("select format('done', count(*)) from tall",
                "format() does not support an argument that the format does not use (argument 1)");
    }

    @Test
    public void testExtractFnTransform() throws Exception {
        String sql = "SELECT extract(dow FROM TIMESTAMP '2022-10-20 05:10:00')";
        assertPlanContains(sql, "dayofweek_iso('2022-10-20 05:10:00')");
        sql = "SELECT extract(week FROM TIMESTAMP '2022-10-20 05:10:00')";
        assertPlanContains(sql, "week_iso('2022-10-20 05:10:00')");
    }


    @Test
    public void testBitFnTransform() throws Exception {
        String sql = "select bitwise_and(19,25)";
        assertPlanContains(sql, "17");

        sql = "select bitwise_not(19)";
        assertPlanContains(sql, "~ 19");

        sql = "select bitwise_or(19,25)";
        assertPlanContains(sql, "27");

        sql = "select bitwise_xor(19,25)";
        assertPlanContains(sql, "10");

        sql = "select bitwise_left_shift(1, 2)";
        assertPlanContains(sql, "1 BITSHIFTLEFT 2");

        sql = "select bitwise_right_shift(8, 3)";
        assertPlanContains(sql, "8 BITSHIFTRIGHT 3");
    }

    @Test
    public void testMathFnTransform() throws Exception {
        String sql = "select truncate(19.25)";
        assertPlanContains(sql, "truncate(19.25, 0)");
    }

    @Test
    public void testUnicodeFnTransform() throws Exception {
        String sql = "select to_utf8('123')";
        assertPlanContains(sql, "to_binary('123', 'utf8')");

        sql = "select from_utf8(to_utf8('123'))";
        assertPlanContains(sql, "from_binary(to_binary('123', 'utf8'), 'utf8')");
    }

    @Test
    public void testBinaryFunction() throws Exception {
        String sql = "select x'0012'";
        assertPlanContains(sql, "'0012'");

        sql = "select md5(x'0012');";
        assertPlanContains(sql, "md5(from_binary('0012', 'utf8'))");

        sql = "select md5(tk) from tall";
        assertPlanContains(sql, "md5(from_binary(11: tk, 'utf8'))");

        sql = "select to_hex(tk) from tall";
        assertPlanContains(sql, "hex(11: tk)");

        sql = "select sha256(x'aaaa');";
        assertPlanContains(sql, "sha2(from_binary('AAAA', 'utf8'), 256)");

        sql = "select sha256(tk) from tall";
        assertPlanContains(sql, "sha2(from_binary(11: tk, 'utf8'), 256)");
        System.out.println(getFragmentPlan(sql));

        sql = "select from_hex(hex('starrocks'))";
        assertPlanContains(sql, "hex_decode_binary(hex('starrocks'))");
    }

    @Test
    public void testInformationFunction() throws Exception {
        String sql = "select connection_id() from tall";
        assertPlanContains(sql, "<slot 12> : 0");

        sql = "select catalog() from tall";
        assertPlanContains(sql, "<slot 12> : 'default_catalog'");

        sql = "select database() from tall";
        assertPlanContains(sql, "<slot 12> : 'test'");

        sql = "select schema() from tall";
        assertPlanContains(sql, "<slot 12> : 'test'");

        sql = "select user() from tall";
        assertPlanContains(sql, "<slot 12> : '\\'root\\'@%'");

        sql = "select CURRENT_USER from tall";
        assertPlanContains(sql, "<slot 12> : '\\'root\\'@\\'%\\''");

        sql = "select CURRENT_ROLE from tall";
        assertPlanContains(sql, "<slot 12> : 'root'");
    }

    @Test
    public void testIsNullFunction() throws Exception {
        String sql = "select isnull(1)";
        assertPlanContains(sql, "<slot 2> : FALSE");

        sql = "select isnull('aaa')";
        assertPlanContains(sql, "<slot 2> : FALSE");

        sql = "select isnull(null)";
        assertPlanContains(sql, "<slot 2> : TRUE");

        sql = "select isnull(1, 2)";
        analyzeFail(sql, "isnull function must have 1 argument");

        sql = "select isnotnull(1)";
        assertPlanContains(sql, "<slot 2> : TRUE");

        sql = "select isnotnull('aaa')";
        assertPlanContains(sql, "<slot 2> : TRUE");

        sql = "select isnotnull(null)";
        assertPlanContains(sql, "<slot 2> : FALSE");

        sql = "select isnotnull(1, 2)";
        analyzeFail(sql, "isnotnull function must have 1 argument");
    }

    @Test
    public void testUtilityFunction() throws Exception {
        String sql = "select current_catalog";
        assertPlanContains(sql, "<slot 2> : 'default_catalog'");

        sql = "select current_schema";
        assertPlanContains(sql, "<slot 2> : 'test'");
    }


    @Test
    public void testHllFunction() throws Exception {
        String sql = "select empty_approx_set()";
        assertPlanContains(sql, "<slot 2> : HLL_EMPTY()");

        sql = "select approx_set(\"tc\") from tall";
        assertPlanContains(sql, "<slot 12> : hll_hash(CAST(3: tc AS VARCHAR))");

        sql = "select merge(approx_set(\"tc\")) from tall";
        assertPlanContains(sql, "hll_raw_agg(hll_hash(CAST(3: tc AS VARCHAR)))");
    }

    @Test
    public void testMapFunction() throws Exception {
        String sql = "select map_agg('key', 'value')";
        assertPlanContains(sql, "array_agg('key'), array_agg('value')", "map_from_arrays(2: array_agg, 3: array_agg)");
    }
}
