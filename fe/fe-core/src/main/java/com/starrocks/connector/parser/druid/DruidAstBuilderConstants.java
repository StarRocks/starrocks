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

package com.starrocks.connector.parser.druid;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.catalog.FunctionSet;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class DruidAstBuilderConstants {
    public static final String ALIAS_PREFIX = "EXPR$";
    public static final String DEFAULT_SQL_TIME_ZONE = "+08:00";

    public static final BigInteger LONG_MAX = new BigInteger("9223372036854775807"); // 2^63 - 1
    public static final BigInteger LARGEINT_MAX_ABS = new BigInteger("170141183460469231731687303715884105728");
    // 2^127
    public static final Set<String> RESERVED_WORDS = Sets.newHashSet("host", "key", "index");

    public static final Map<String, String> TIME_EXTRACT_UNIT_MAP = ImmutableMap.<String, String>builder()
            .put("SECOND", "%s")
            .put("MINUTE", "%i")
            .put("HOUR", "%k")
            .put("DAY", "%e")
            .put("DOW", "%w")
            .put("DOY", "%j")
            .put("WEEK", "%u")
            .put("MONTH", "%c")
            .put("YEAR", "%Y")
            .build();
    public static final List<String> DATE_FUNCTIONS =
            Lists.newArrayList(FunctionSet.DATE_ADD,
                    FunctionSet.ADDDATE, FunctionSet.DATE_ADD, FunctionSet.DATE_SUB,
                    FunctionSet.SUBDATE, FunctionSet.DAYS_SUB, FunctionSet.TIME_SLICE);

}
