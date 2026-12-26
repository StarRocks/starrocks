# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import re

from alembic import util as alembic_util
from sqlalchemy import testing
from sqlalchemy.engine import Connection

from starrocks.common.utils import render_refresh_for_server


STRUCT_FIELDS_BACKTICKED = testing.fails_on(
    "starrocks>=4.1.1",
    "StarRocks 4.1.1 and later report STRUCT fields with backticked names, which the type parser rejects; reflecting the "
    "column warns, which the testing plugin raises as an error, and leaves it NullType with no result processor",
)
TOLERATE_UNPARSED_STRUCT_REFLECTION = testing.emits_warning(r"Did not recognize type 'struct<")
"""For tests whose checks on other columns hold while STRUCT_FIELDS_BACKTICKED leaves a STRUCT column NullType.

Their STRUCT columns pass without being compared; the tests marked STRUCT_FIELDS_BACKTICKED track that bug.
"""


def alembic_runs_dialect_comparators_first(config: object) -> bool:
    """Whether Alembic runs the comparators in its global registry ahead of its own.

    Alembic's PriorityDispatcher (1.18 and later) copies the global registry, which holds the dialect's
    comparators, before adding its own, so the dialect's ``schema`` and ``table`` comparators run first.
    """
    return hasattr(alembic_util, "PriorityDispatcher")


def normalize_sql(sql: str) -> str:
    """Normalizes a SQL string for comparison."""
    # Remove comments
    sql = re.sub(r'--.*\n', '', sql)
    # Replace newlines and tabs with spaces
    sql = sql.replace('\n', ' ').replace('\t', '')
    # Collapse multiple spaces into one
    sql = re.sub(r'\s+', ' ', sql)
    # Remove spaces around parentheses, commas, and equals for consistency
    sql = re.sub(r'\s*\(\s*', '(', sql)
    sql = re.sub(r'\s*\)\s*', ')', sql)
    sql = re.sub(r'\s*,\s*', ',', sql)
    sql = re.sub(r'\s*=\s*', '=', sql)
    # Remove all paired backticks around identifiers
    sql = re.sub(r'`([^`]+)`', r'\1', sql)
    sql = re.sub(r'\'', '"', sql)

    return sql.strip()


def normalize_py_call(s: str) -> str:
    """Collapse the whitespace in rendered Python calls, so line breaks and indentation are ignored."""
    s = re.sub(r"\s+", " ", s).strip()
    s = re.sub(r" , ", ", ", s)
    s = re.sub(r"\( ", "(", s)
    s = re.sub(r" \)", ")", s)
    s = re.sub(r"\[ ", "[", s)
    s = re.sub(r" \]", "]", s)
    return s


def _server_version(config: object) -> tuple:
    return tuple(config.db.dialect.server_version_info or ())


VIEW_SECURITY_NEEDS_3_4_1 = testing.skip_if("starrocks<3.4.1", "StarRocks has no view SECURITY before 3.4.1")
STATISTIC_COLLECT_PROPERTY_MISSING = testing.skip_if(
    lambda config: (version := _server_version(config)) < (3, 5, 10) or (4, 0, 0) <= version < (4, 0, 2),
    "enable_statistic_collect_on_first_load is a table property from StarRocks 3.5.10 and 4.0.2",
)
STATISTIC_AUTO_COLLECT_PROPERTY_MISSING = testing.skip_if(
    lambda config: (version := _server_version(config)) < (4, 0, 17) or (4, 1, 0) <= version < (4, 1, 7),
    "enable_statistic_auto_collect is a table property from StarRocks 4.0.17 and 4.1.7",
)
FLAT_JSON_PROPERTIES_NEED_4_0 = testing.skip_if("starrocks<4.0", "flat_json.* are table properties from StarRocks 4.0")
DECIMAL256_NEEDS_4_0 = testing.skip_if("starrocks<4.0", "DECIMAL precision above 38 needs StarRocks 4.0")
STRUCT_FIELD_NAMES_UNQUOTED = testing.skip_if(
    "starrocks<4.1.1",
    "Before 4.1.1 StarRocks prints STRUCT field names unquoted, so a name with a space cannot be read back",
)
TIME_SLICE_CEIL_PARTITION_NEEDS_3_4_1 = testing.skip_if(
    "starrocks<3.4.1", "StarRocks before 3.4.1 refuses time_slice(..., ceil) in PARTITION BY"
)
VIEW_TEXT_REWRITTEN_BEFORE_4_0_7 = testing.skip_if(
    "starrocks<4.0.7",
    "Before 4.0.7 StarRocks stores a view's SQL rewritten, and the backslash of an escape such as \\t is lost",
)


_REFRESH_PREFIX = re.compile(r"^\s*REFRESH\s+", re.IGNORECASE)


def refresh_clause_for_server(connection: Connection, clause: str) -> str:
    """Spell a literal REFRESH clause the way the connected server accepts it.

    DDL written out in a test bypasses the dialect, so the untimed asynchronous mode has to be
    spelled per release here: ON_CHANGE from 26.2 on, which rejects bare ASYNC, ASYNC before it.
    """
    body = _REFRESH_PREFIX.sub("", clause)
    return "REFRESH " + render_refresh_for_server(body, connection.dialect.server_version_info or ())
