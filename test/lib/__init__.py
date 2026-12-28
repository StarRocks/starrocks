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
import re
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
# Run the statement on an observer FE, see README "RUN A STATEMENT ON AN OBSERVER FE".
OBSERVER_FLAG = "observer: "
# What OBSERVER_FLAG was called before. It runs nothing: a case that still has it fails, see check_renamed_flag.
RENAMED_OBSERVER_FLAG = "other_fe: "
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
# The tag of a case that runs observer: statements; only such a case carries it.
MULTI_FE_TAG = "multi_fe"
# Whether a non-leader FE runs a query itself or forwards it to the leader. The other FE's connection
# sets it to 'follower', so an observer: statement may not set it.
FOLLOWER_QUERY_FORWARD_MODE = "follower_query_forward_mode"
# An assignment to it: in a SET statement (`SET [GLOBAL] [@@session.]x = ...`, possibly after other
# assignments) or in a SET_VAR hint. A statement that only reads or names it does not match.
_SETS_FORWARD_MODE = (
    re.compile(r"^\s*set\s.*?(?<![\w.'\"])(?:@@(?:global\.|session\.)?)?%s\s*:?=" % FOLLOWER_QUERY_FORWARD_MODE,
               re.IGNORECASE | re.DOTALL),
    re.compile(r"\bset_var\s*\([^)]*?(?<![\w.'\"])%s\s*=" % FOLLOWER_QUERY_FORWARD_MODE, re.IGNORECASE),
)


def _statements_with_flag(statements, flag):
    """The statements of a case that have flag, flag removed, including LOOP/CONCURRENCY/CLEANUP/SET_VAR blocks."""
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
        if stmt.startswith(flag):
            yield stmt[len(flag) :]


def observer_statements(statements):
    """The observer: statements of a case, prefix removed."""
    return _statements_with_flag(statements, OBSERVER_FLAG)


def statements_use_observer(statements) -> bool:
    """Whether any statement of a case is observer:."""
    return any(True for _ in observer_statements(statements))


def check_renamed_flag(name, statements):
    """Fail a case that still has other_fe: statements, the name observer: had before."""
    if any(True for _ in _statements_with_flag(statements, RENAMED_OBSERVER_FLAG)):
        raise AssertionError("case %s: `other_fe:` was renamed to `observer:`, update the T and R files of the case"
                             % name)


def check_multi_fe_case(file, name, tags, statements, record_mode=False):
    """Fail a case that runs observer: statements without the @multi_fe tag, or carries the tag without
    them, or sets follower_query_forward_mode in one.

    Untagged, the case is not picked by `-a multi_fe`; tagged with no observer: statement, a one-FE case
    passes for a cross-FE check. The variable keeps the other FE's reads on it: set to anything else, the
    FE may forward them to the leader and the case passes without reading on the other FE.

    An error here stops the whole run. In validate mode a case with the old name of the prefix is therefore let
    through: it fails alone when it runs (check_renamed_flag). In record mode it stops the run: the case would
    fail in its set-up and an empty result would replace what its R file has.
    """
    if any(True for _ in _statements_with_flag(statements, RENAMED_OBSERVER_FLAG)):
        if record_mode:
            check_renamed_flag(name, statements)
        return
    on_observer = list(observer_statements(statements))
    tagged = MULTI_FE_TAG in (tags or [])
    if on_observer and not tagged:
        raise AssertionError("case %s in %s runs observer: statements but is not tagged @%s"
                             % (name, file, MULTI_FE_TAG))
    if tagged and not on_observer:
        raise AssertionError("case %s in %s is tagged @%s but runs no observer: statement"
                             % (name, file, MULTI_FE_TAG))
    for stmt in on_observer:
        if any(pattern.search(stmt) for pattern in _SETS_FORWARD_MODE):
            raise AssertionError("case %s in %s sets %s in an observer: statement; the other FE's connection keeps "
                                 "it 'follower' so that its reads are not forwarded to the leader: %s"
                                 % (name, file, FOLLOWER_QUERY_FORWARD_MODE, stmt.strip()))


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
