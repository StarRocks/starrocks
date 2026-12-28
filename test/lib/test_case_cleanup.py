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
        self.default_warehouses = []
        self.storage_root, self.storage_cli, self.storage_props = "oss://b", "storage-cli", '"k" = "v"'
        self.object_store_type, self.component_status = "oss", {"oss": {"status": True}}
        self.keep_alive = False
        self.connection_pool = None
        self.execute_sql = mock.Mock(name="execute_sql", return_value={"status": True})
        self.execute_shell = mock.Mock(name="execute_shell", return_value=[0, ""])
        self.execute_single_statement = mock.Mock(name="execute_single_statement")
        for name in ("drop_database", "drop_resource", "close_starrocks", "close_trino", "close_spark",
                     "close_hive", "close_observer"):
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


class RenamedPrefixTest(unittest.TestCase):
    def set_up(self, sql, cleanup=()):
        case = FakeCase()
        case.case_info = mock.Mock(sql=sql, cleanup=list(cleanup), tags=["multi_fe"])
        case.case_info.name = "test_x"
        case.starrocks_sql_lib = case.arrow_sql_lib = mock.Mock(name="connection")
        for name in ("connect_starrocks", "create_starrocks_conn_pool", "check_cluster_status", "connect_observer"):
            setattr(case, name, mock.Mock(name=name))
        try:
            case._set_up()
        finally:
            self.case = case

    def test_a_case_with_the_old_name_fails_before_it_runs_anything(self):
        for sql, cleanup in ((["other_fe: select 1;"], []), (["select 1;"], ["other_fe: select 1;"])):
            with self.assertRaisesRegex(AssertionError, "test_x: `other_fe:` was renamed to `observer:`"):
                self.set_up(sql, cleanup)
            self.case.execute_sql.assert_not_called()
            self.case.connect_observer.assert_not_called()

    def test_a_case_with_the_new_name_connects_to_the_observer(self):
        self.set_up(["observer: select 1;"])
        self.case.connect_observer.assert_called_once_with()


class DefaultWarehouseCleanupTest(unittest.TestCase):
    HIVE = {"type": "iceberg", "iceberg.catalog.type": "hive"}

    def removed(self, case):
        return [c[0][0] for c in case.execute_shell.call_args_list]

    def test_teardown_removes_the_assigned_warehouse_after_cleanup(self):
        case = FakeCase()
        case._init_data(CASE.sql)
        case.create_catalog("cat_1", self.HIVE)
        case.execute_shell.side_effect = lambda _: self.assertEqual(2, len(case.ran())) or [0, ""]

        case.tearDown()

        self.assertEqual(["storage-cli rm -rf oss://b/sqltest_warehouse/cat_1/"], self.removed(case))

    def test_only_assigned_warehouses_are_removed(self):
        case = FakeCase()
        case.create_catalog("cat_1", dict(self.HIVE, warehouse="oss://b/shared"))
        case.create_catalog("cat_2", {"type": "hive"})
        case.execute_sql.return_value = {"status": False, "msg": "already exists"}
        with self.assertRaises(AssertionError):
            case.create_catalog("cat_3", self.HIVE)

        case.tearDown()

        self.assertEqual([], self.removed(case))

    def test_no_warehouse_without_a_configured_backend(self):
        case = FakeCase()
        case.component_status["oss"]["status"] = False
        case.storage_root = "oss:/"
        case.create_catalog("cat_1", self.HIVE)

        case.tearDown()

        self.assertNotIn("warehouse", case.execute_sql.call_args_list[0][0][0])
        self.assertEqual([], self.removed(case))

    def test_hive_database_is_on_the_backend_only_when_there_is_one(self):
        case = FakeCase()
        case.create_hive_database("hive_cat.db_1")
        case.component_status["oss"]["status"] = False
        case.create_hive_database("db_2")

        case.tearDown()

        self.assertEqual(
            ['create database hive_cat.db_1 properties ("location" = "oss://b/sqltest_warehouse/db_1")',
             "create database db_2"],
            [c[0][0] for c in case.execute_sql.call_args_list])
        self.assertEqual(["storage-cli rm -rf oss://b/sqltest_warehouse/db_1/"], self.removed(case))

    def test_failed_removal_does_not_fail_the_case(self):
        case = FakeCase()
        case.create_catalog("cat_1", self.HIVE)
        case.create_catalog("cat_2", self.HIVE)
        case.execute_shell.side_effect = [RuntimeError("timeout"), [1, "denied"]]

        case.tearDown()

        self.assertEqual(2, len(self.removed(case)))


if __name__ == "__main__":
    unittest.main()
