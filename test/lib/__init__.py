#!/usr/bin/env python
# -- coding: utf-8 --
###########################################################################
# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
###########################################################################
import json
from enum import Enum

from cup import log
from timeout_decorator import timeout, TimeoutError

RESULT_FLAG = "-- result:"
RESULT_END_FLAT = "-- !result"
SHELL_FLAG = "shell: "
TRINO_FLAG = "trino: "
SPARK_FLAG = "spark: "
HIVE_FLAG = "hive: "
ARROW_FLAG = "arrow: "
# Run the statement on another FE of the cluster, see README "RUN A STATEMENT ON ANOTHER FE".
OTHER_FE_FLAG = "other_fe: "
FUNCTION_FLAG = "function: "
NAME_FLAG = "-- name: "
UNCHECK_FLAG = "[UC]"
ORDER_FLAG = "[ORDER]"
UNORDERED_FLAG = "[UNORDERED]"
REGEX_FLAG = "[REGEX]"

# loop -- end loop
LOOP_FLAG = "LOOP"
END_LOOP_FLAG = "END LOOP"
CHECK_FLAG = "CHECK: "
PROPERTY_FLAG = "PROPERTY: "

# concurrency -- end concurrency
CONCURRENCY_FLAG = "CONCURRENCY"
END_CONCURRENCY_FLAG = "END CONCURRENCY"

# cleanup -- end cleanup
CLEANUP_FLAG = "CLEANUP"
END_CLEANUP_FLAG = "END CLEANUP"

# set_var -- end set_var
SET_VAR_FLAG = "SET_VAR"
END_SET_VAR_FLAG = "END SET_VAR"

# Session variables every case connection starts with: not ready for production, useful for testing.
DEFAULT_SESSION_VARIABLES = [
    "new_planner_optimize_timeout = 10000",
]
# The tag of a case that runs other_fe: statements; only such a case carries it.
MULTI_FE_TAG = "multi_fe"


def statements_use_other_fe(statements) -> bool:
    """Whether any statement of a case, including LOOP/CONCURRENCY/CLEANUP/SET_VAR blocks, is other_fe:."""
    flat = []
    for each in statements or []:
        if isinstance(each, str):
            flat.append(each)
        elif isinstance(each, dict):
            flat.extend(each.get("stat", []))
            flat.extend(each.get("cmd", []))
            for thread in each.get("thread", []):
                flat.extend(thread.get("cmd", []))
    for stmt in flat:
        if not isinstance(stmt, str):
            continue
        stmt = stmt.lstrip()
        if stmt.startswith(UNCHECK_FLAG):
            stmt = stmt[len(UNCHECK_FLAG) :]
        if stmt.startswith(OTHER_FE_FLAG):
            return True
    return False


def check_multi_fe_tag(file, name, tags, statements):
    """Fail a case that runs other_fe: statements without the @multi_fe tag, or carries the tag without them.

    Untagged, the case is not picked by `-a multi_fe` and ends up in a file of one-FE cases; tagged with
    no other_fe: statement, a one-FE case passes for a cross-FE check.
    """
    uses = statements_use_other_fe(statements)
    tagged = MULTI_FE_TAG in (tags or [])
    if uses and not tagged:
        raise AssertionError("case %s in %s runs other_fe: statements but is not tagged @%s"
                             % (name, file, MULTI_FE_TAG))
    if tagged and not uses:
        raise AssertionError("case %s in %s is tagged @%s but runs no other_fe: statement"
                             % (name, file, MULTI_FE_TAG))


def close_conn(conn, conn_type):
    log.info(f"Try to close {conn_type} connection...")

    try:
        __close_conn(conn)
    except TimeoutError as e:
        log.warning("[WARN] Close %s connection timeout!" % conn_type)

    log.info(f"Close {conn_type} connection success!")


@timeout(10)
def __close_conn(conn):
    conn.close()


class ColorEnum(Enum):
    """ text color """

    RED = 31
    GREEN = 32
    YELLOW = 33
    BLUE = 34
    MAGENTA = 35
    CYAN = 36


def to_array(ori_str, line_separator="\n", separator="\t"):
    """ to array """
    res_list = []
    if ori_str:
        line_list = ori_str.split(line_separator)
        for each_line in line_list:
            res_list.append(each_line.split(separator))

    return res_list


def to_json(ori_str):
    """ to json """
    json_res = {}
    if ori_str:
        json_res = json.loads(ori_str)

    return json_res
