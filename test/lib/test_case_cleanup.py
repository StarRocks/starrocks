#!/usr/bin/env python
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
"""
Tests for a case's CLEANUP block: tearDown runs it with the uuids the case's other statements got.

Needs the packages run.py needs, but no cluster: test_sql_cases is given one case to pick when it is
imported, and the lib is built without its __init__. Run from test/: python3 -m unittest lib.test_case_cleanup
"""

import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lib import CLEANUP_FLAG  # noqa: E402
from lib import choose_cases  # noqa: E402

CLEANUP = ["drop role if exists r_${uuid1};", "drop database if exists db_${uuid0};"]
CASE = choose_cases.ChooseCase.CaseTR(
    None,
    "test_cleanup_with_uuid",
    "",
    ["create database db_${uuid0};", "create role r_${uuid1};", {"type": CLEANUP_FLAG, "cmd": list(CLEANUP)}],
    [None, None, None],
    "-- name: test_cleanup_with_uuid",
    cleanup=list(CLEANUP),
)

# test_sql_cases picks the cases to run when it is imported.
with mock.patch.object(choose_cases, "choose_cases", return_value=mock.Mock(case_list=[CASE])):
    import test_sql_cases  # noqa: E402


class FakeCase(test_sql_cases.TestSQLCases):
    """TestSQLCases without its __init__ (which reads conf/sr.conf); statements are recorded, not run."""

    def __init__(self):
        self.case_info = CASE
        self.case_cleanup = []
        self.db, self.resource = [], []
        self.other_fe_skipped = False
        self.keep_alive = False
        self.connection_pool = None
        self.execute_sql = mock.Mock(name="execute_sql")
        self.execute_single_statement = mock.Mock(name="execute_single_statement")
        for name in ("drop_database", "drop_resource", "close_starrocks", "close_trino", "close_spark",
                     "close_hive", "close_other_fe"):
            setattr(self, name, mock.Mock(name=name))

    def ran(self):
        return [c[0][0] for c in self.execute_single_statement.call_args_list]


def expected_cleanup(sql_list):
    """CLEANUP with the uuids the case's create statements got."""
    db = re.search(r"db_([0-9a-f]{32})", sql_list[0]).group(1)
    role = re.search(r"r_([0-9a-f]{32})", sql_list[1]).group(1)
    return ["drop role if exists r_%s;" % role, "drop database if exists db_%s;" % db]


class CaseCleanupUuidTest(unittest.TestCase):
    def test_cleanup_names_the_objects_the_case_created(self):
        case = FakeCase()
        sql_list = case._init_data(CASE.sql)

        case.tearDown()

        self.assertEqual(expected_cleanup(sql_list), case.ran())

    def test_a_rerun_cleans_up_its_own_objects(self):
        case = FakeCase()
        first = case._init_data(CASE.sql)
        second = case._init_data(CASE.sql)
        self.assertNotEqual(first, second)

        case.tearDown()

        self.assertEqual(expected_cleanup(second), case.ran())

    def test_case_that_never_got_its_uuids_runs_no_cleanup(self):
        # e.g. its set-up failed: nothing ran, and the statements as written name no object
        case = FakeCase()

        case.tearDown()

        case.execute_single_statement.assert_not_called()

    def test_parsed_case_keeps_its_statements_as_written(self):
        # a rerun of the case must get new uuids, so they go on the running case only
        FakeCase()._init_data(CASE.sql)

        self.assertEqual(CLEANUP, CASE.sql[2]["cmd"])
        self.assertEqual(CLEANUP, CASE.cleanup)


if __name__ == "__main__":
    unittest.main()
