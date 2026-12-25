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
Tests for observer: (run a statement on an observer FE).

Needs the packages run.py needs, but no cluster: the lib is built without its __init__ and SHOW
FRONTENDS is faked. Run from test/: python3 -m unittest lib.test_observer
"""

import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lib import CLEANUP_FLAG, CONCURRENCY_FLAG, LOOP_FLAG, check_multi_fe_case, check_renamed_flag  # noqa: E402
from lib import sr_sql_lib  # noqa: E402
from lib.sr_sql_lib import StarrocksSQLApiLib, statements_use_observer  # noqa: E402

# SHOW FRONTENDS columns, deliberately not in the server's order: the lib must look them up by name.
DESC = [("Role",), ("Alive",), ("Name",), ("QueryPort",), ("IP",)]


PROCESSLIST_DESC = [("ServerName",), ("Id",), ("Command",), ("Info",)]


def fe(host, role, alive=True, port=9030, name=None):
    return (role, "true" if alive else "false", name or name_of(host, port), str(port), host)


def name_of(host, port=9030):
    return "%s_%s_1" % (host, port)


class FakeLib(StarrocksSQLApiLib):
    """The lib without its __init__ (which reads conf/sr.conf); SQL goes to `answer`.

    SHOW PROCESSLIST puts the case's connection (id 5) on the FE registered at [cluster], unless
    `case_on` names another, and the other FE's connection (id 7) on the FE it was opened to, unless
    `processlist` gives the rows.
    """

    def __init__(self, frontends, host="10.0.0.1", port="9030", answer=None, processlist=None, case_on=None):
        self.mysql_host, self.mysql_port = host, port
        self.starrocks_sql_lib = self.mysql_lib = mock.Mock(name="case_connection")
        self.case_on = case_on
        self.mysql_user, self.mysql_password = "root", ""
        self.observer_lib = None
        self.observer_endpoint = None
        self._observer_session = None
        self.frontends = frontends
        self.processlist = processlist
        self.answer = answer or (lambda sql, lib: {"status": True, "result": "", "msg": ""})
        self.calls = []

    def execute_sql(self, sql, ori=False, conn=None, lib=None):
        self.calls.append((sql, lib))
        if sql.startswith("show frontends"):
            return {"status": True, "result": self.frontends, "desc": DESC, "msg": ""}
        if sql == "select connection_id()":
            return {"status": True, "result": ((5 if lib is self.mysql_lib else 7,),), "msg": ""}
        if sql == "show processlist" and lib is self.mysql_lib:
            name = self.case_on or next(
                (row[2] for row in self.frontends if row[3] == str(self.mysql_port)
                 and self._resolve_host(row[4]) == self._resolve_host(self.mysql_host)), "unregistered")
            return {"status": True, "result": [(name, 5, "Query", "show processlist")],
                    "desc": PROCESSLIST_DESC, "msg": ""}
        if sql == "show processlist":
            rows = self.processlist
            if rows is None:
                opened = lib.connect.call_args[0][0]
                rows = [(name_of(opened["host"], opened["port"]), 7, "Query", "show processlist")]
            return {"status": True, "result": rows, "desc": PROCESSLIST_DESC, "msg": ""}
        return self.answer(sql, lib)


class PickObserverTest(unittest.TestCase):
    def connect(self, lib):
        with mock.patch.object(sr_sql_lib, "MysqlLib") as mysql_lib, mock.patch.object(sr_sql_lib, "self_print"):
            self.mysql_lib = mysql_lib
            try:
                lib.connect_observer()
            except unittest.SkipTest as e:
                # unittest would report the test itself as skipped, not failed
                self.fail("connect_observer skipped the case: %s" % e)
            self.printed = " ".join(str(c[0][0]) for c in sr_sql_lib.self_print.call_args_list)
        return mysql_lib.return_value.connect.call_args[0][0] if lib.observer_lib else None

    def test_columns_are_read_by_name(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER", alive=False)])
        self.assertEqual(
            [{"name": name_of("10.0.0.1"), "host": "10.0.0.1", "port": "9030", "role": "LEADER", "alive": True},
             {"name": name_of("10.0.0.2"), "host": "10.0.0.2", "port": "9030", "role": "OBSERVER", "alive": False}],
            lib.list_frontends())

    def test_case_on_leader_reads_on_observer(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")])
        self.assertEqual("10.0.0.2", self.connect(lib)["host"])
        self.assertEqual(name_of("10.0.0.2"), lib.observer_endpoint["name"])

    def test_case_on_the_only_observer_fails(self):
        # Reading where the case itself runs cannot show another FE's stale state: fail rather than pass on it.
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")], host="10.0.0.2")
        with self.assertRaisesRegex(AssertionError, "is the only observer.*point .cluster. at the leader"):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)
        self.mysql_lib.assert_not_called()

    def test_connection_landing_on_the_leader_fails(self):
        # e.g. the address the observer registered under reaches the leader
        frontends = [fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER"), fe("10.0.0.3", "FOLLOWER")]
        lib = FakeLib(frontends, host="10.0.0.3",
                      processlist=[(name_of("10.0.0.1"), 7, "Query", "show processlist")])
        with self.assertRaisesRegex(AssertionError, "landed on %s, a LEADER" % name_of("10.0.0.1")):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)
        self.mysql_lib.return_value.close.assert_called_once_with()

    def test_connection_landing_on_a_follower_fails(self):
        frontends = [fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER"), fe("10.0.0.3", "FOLLOWER")]
        lib = FakeLib(frontends, processlist=[(name_of("10.0.0.3"), 7, "Query", "show processlist")])
        with self.assertRaisesRegex(AssertionError, "landed on %s, a FOLLOWER" % name_of("10.0.0.3")):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)

    def test_connection_landing_on_the_case_fe_fails(self):
        frontends = [fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER"), fe("10.0.0.3", "OBSERVER")]
        lib = FakeLib(frontends, host="10.0.0.3",
                      processlist=[(name_of("10.0.0.3"), 7, "Query", "show processlist")])
        with self.assertRaisesRegex(AssertionError, "landed on the case's own FE"):
            self.connect(lib)
        self.mysql_lib.return_value.close.assert_called_once_with()

    def test_connection_landing_on_another_observer_is_used(self):
        frontends = [fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER"), fe("10.0.0.3", "OBSERVER")]
        lib = FakeLib(frontends, processlist=[(name_of("10.0.0.3"), 7, "Query", "show processlist")])
        self.connect(lib)
        self.assertEqual(name_of("10.0.0.3"), lib.observer_endpoint["name"])

    def test_connection_id_reused_on_another_fe_is_told_apart_by_the_statement(self):
        # Versions that do not put the FE id into the connection id reuse ids across FEs.
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")],
                      processlist=[(name_of("10.0.0.1"), 7, "Sleep", ""),
                                   (name_of("10.0.0.2"), 8, "Sleep", ""),
                                   (name_of("10.0.0.2"), 7, "Query", "show processlist")])
        self.connect(lib)
        self.assertEqual(name_of("10.0.0.2"), lib.observer_endpoint["name"])

    def test_connection_not_in_processlist_fails(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")],
                      processlist=[(name_of("10.0.0.2"), 8, "Query", "show processlist")])
        with self.assertRaisesRegex(AssertionError, "cannot tell which FE"):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)

    def test_a_follower_is_not_picked(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "FOLLOWER"), fe("10.0.0.5", "OBSERVER")])
        self.assertEqual("10.0.0.5", self.connect(lib)["host"])

    def test_leader_with_followers_only_runs_on_the_case_fe(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "FOLLOWER"), fe("10.0.0.3", "FOLLOWER")])
        self.assertEqual("10.0.0.1", self.connect(lib)["host"])
        self.assertIn("none: the cluster has no observer", self.printed)
        self.assertIn("check nothing across FEs", self.printed)

    def test_choice_is_stable(self):
        frontends = [fe("10.0.0.1", "LEADER"), fe("10.0.0.7", "OBSERVER"), fe("10.0.0.3", "OBSERVER")]
        self.assertEqual("10.0.0.3", self.connect(FakeLib(frontends))["host"])
        self.assertEqual("10.0.0.3", self.connect(FakeLib(list(reversed(frontends))))["host"])

    def test_same_host_other_port_is_another_fe(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.1", "OBSERVER", port=9031)])
        self.assertEqual("9031", self.connect(lib)["port"])

    def test_host_name_is_resolved(self):
        lib = FakeLib([fe("127.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")], host="localhost")
        self.assertEqual("10.0.0.2", self.connect(lib)["host"])

    def test_single_fe_runs_on_the_case_fe(self):
        # The case and its R file are still checked; the log says nothing was checked across FEs.
        lib = FakeLib([fe("10.0.0.1", "LEADER")])
        self.assertEqual({"host": "10.0.0.1", "port": "9030", "user": "root", "password": ""}, self.connect(lib))
        self.assertIsNot(lib.mysql_lib, lib.observer_lib)
        self.assertEqual(name_of("10.0.0.1"), lib.observer_endpoint["name"])
        self.assertIn("none: the cluster has one FE", self.printed)
        self.assertIn("check nothing across FEs", self.printed)

    def test_case_connection_on_another_fe_than_its_address_is_excluded(self):
        # [cluster] gives the leader's address but the case's connection reaches the observer: the
        # observer is the case's own FE, so the other one must be the other observer.
        frontends = [fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER"), fe("10.0.0.3", "OBSERVER")]
        lib = FakeLib(frontends, case_on=name_of("10.0.0.2"))
        self.assertEqual("10.0.0.3", self.connect(lib)["host"])

    def test_case_connection_on_the_only_observer_fails(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")], case_on=name_of("10.0.0.2"))
        with self.assertRaisesRegex(AssertionError, "is the only observer"):
            self.connect(lib)
        self.mysql_lib.assert_not_called()

    def test_single_fe_registered_under_another_address_runs_on_the_case_fe(self):
        # e.g. an all-in-one container: the FE registers as 127.0.0.1, the case connects to the container IP
        lib = FakeLib([fe("127.0.0.1", "LEADER")], host="10.0.0.31", case_on=name_of("127.0.0.1"),
                      processlist=[(name_of("127.0.0.1"), 7, "Query", "show processlist")])
        self.assertEqual("10.0.0.31", self.connect(lib)["host"])
        self.assertEqual(name_of("127.0.0.1"), lib.observer_endpoint["name"])

    def test_case_behind_an_unlisted_address_is_found_by_its_connection(self):
        # e.g. a VIP in front of the leader
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")], host="10.0.0.99",
                      case_on=name_of("10.0.0.1"))
        self.assertEqual("10.0.0.2", self.connect(lib)["host"])

    def test_case_connection_on_an_unlisted_fe_fails(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")], host="10.0.0.99")
        with self.assertRaisesRegex(AssertionError, "does not list unregistered"):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)

    def test_arrow_flight_case_is_located_over_mysql(self):
        # The case talks Arrow Flight; a MySQL connection to the same address says which FE it is on.
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")])
        arrow = lib.mysql_lib = mock.Mock(name="arrow_connection")
        probe, other = mock.Mock(name="probe"), mock.Mock(name="other")
        with mock.patch.object(sr_sql_lib, "MysqlLib", side_effect=[probe, other]), \
                mock.patch.object(sr_sql_lib, "self_print"):
            lib.connect_observer()
        self.assertEqual({"host": "10.0.0.1", "port": "9030", "user": "root", "password": ""},
                         probe.connect.call_args[0][0])
        probe.close.assert_called_once_with()
        self.assertIs(other, lib.observer_lib)
        self.assertEqual(name_of("10.0.0.2"), lib.observer_endpoint["name"])
        self.assertEqual([], [sql for sql, used in lib.calls if used is arrow])

    def test_fes_sharing_the_case_fe_address_run_on_the_case_fe(self):
        # SHOW FRONTENDS gives the FEs on the connected FE's host that FE's query port.
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.1", "OBSERVER", name="10.0.0.1_9010_2")],
                      case_on=name_of("10.0.0.1"))
        self.assertEqual("10.0.0.1", self.connect(lib)["host"])
        self.assertEqual(name_of("10.0.0.1"), lib.observer_endpoint["name"])
        self.assertIn("every observer SHOW FRONTENDS lists looks like 10.0.0.1:9030", self.printed)

    def test_connection_for_the_case_fe_landing_elsewhere_fails(self):
        # The address of FEs sharing an IP can reach either of them.
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.1", "OBSERVER", name="10.0.0.1_9010_2")],
                      case_on=name_of("10.0.0.1"), processlist=[("10.0.0.1_9010_2", 7, "Query", "show processlist")])
        with self.assertRaisesRegex(AssertionError, "the case's own FE .* landed on 10.0.0.1_9010_2"):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)
        self.mysql_lib.return_value.close.assert_called_once_with()

    def test_dead_observer_fails_even_with_a_follower_alive(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER", alive=False), fe("10.0.0.3", "FOLLOWER")])
        with self.assertRaisesRegex(AssertionError, "no observer other than"):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)

    def test_a_dead_observer_is_passed_over_for_an_alive_one(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER", alive=False), fe("10.0.0.3", "OBSERVER")])
        self.assertEqual("10.0.0.3", self.connect(lib)["host"])

    def test_case_on_a_follower_of_a_cluster_without_observers_runs_there(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "FOLLOWER")], host="10.0.0.2")
        self.assertEqual("10.0.0.2", self.connect(lib)["host"])
        self.assertIn("none: the cluster has no observer", self.printed)

    def test_session_variables_are_set_on_the_new_connection(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")])
        self.connect(lib)
        sets = [sql for sql, used in lib.calls if sql.startswith("SET ")]
        self.assertEqual(["SET %s" % v for v in sr_sql_lib.DEFAULT_SESSION_VARIABLES]
                         + ["SET follower_query_forward_mode = 'follower'"], sets)
        self.assertTrue(all(used is lib.observer_lib for sql, used in lib.calls if sql.startswith("SET ")))
        # the check of where the connection landed runs on the connection itself
        probes = [used for sql, used in lib.calls if sql in ("select connection_id()", "show processlist")]
        self.assertEqual([lib.mysql_lib] * 2 + [lib.observer_lib] * 2, probes)

    def test_reads_stay_on_the_case_fe_too(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER")])
        self.connect(lib)
        self.assertIn(("SET follower_query_forward_mode = 'follower'", lib.observer_lib), lib.calls)

    def test_connection_that_cannot_keep_reads_on_its_fe_fails(self):
        # Without the variable a non-leader may forward the read to the leader, and the case pass on it.
        def answer(sql, used):
            if "follower_query_forward_mode" in sql:
                return {"status": False, "result": "", "msg": (1064, "Unknown system variable")}
            return {"status": True, "result": "", "msg": ""}

        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")], answer=answer)
        with self.assertRaisesRegex(AssertionError, "cannot keep reads on %s" % name_of("10.0.0.2")):
            self.connect(lib)
        self.assertIsNone(lib.observer_lib)
        self.mysql_lib.return_value.close.assert_called_once_with()

    def test_connects_once_per_case(self):
        lib = FakeLib([fe("10.0.0.1", "LEADER"), fe("10.0.0.2", "OBSERVER")])
        self.connect(lib)
        first = lib.observer_lib
        lib.connect_observer()
        self.assertIs(first, lib.observer_lib)


class CaseCleanupTest(unittest.TestCase):
    def test_cleanup_runs_every_statement_despite_errors(self):
        lib = FakeLib([])
        lib.execute_single_statement = mock.Mock(side_effect=[None, RuntimeError("boom"), None])
        lib.run_case_cleanup(["a;", "b;", "c;"])
        self.assertEqual(["a;", "b;", "c;"], [c[0][0] for c in lib.execute_single_statement.call_args_list])


class ObserverExecuteTest(unittest.TestCase):
    def make(self, where):
        def answer(sql, used):
            if sql == "select catalog(), database()":
                return {"status": True, "result": [where[0]], "msg": ""}
            return {"status": True, "result": "1", "msg": ""}

        lib = FakeLib([], answer=answer)
        lib.observer_lib = mock.Mock(name="observer_lib")
        return lib

    def observer_calls(self, lib):
        return [sql for sql, used in lib.calls if used is lib.observer_lib]

    def main_calls(self, lib):
        return [sql for sql, used in lib.calls if used is None]

    def run_on_case_fe(self, lib, statement):
        lib.analyse_var = lambda stmt, thread_key=None: (None, stmt)
        with mock.patch.object(sr_sql_lib, "self_print"):
            lib.execute_single_statement(statement, 1, False, [])

    def test_follows_catalog_and_database_and_does_not_sync(self):
        where = [("hive_cat", "db1")]
        lib = self.make(where)
        lib.observer_execute_sql("select count(*) from t")
        lib.observer_execute_sql("select count(*) from t")
        where[0] = ("default_catalog", None)
        self.run_on_case_fe(lib, "set catalog default_catalog;")
        lib.observer_execute_sql("select 1")
        self.assertEqual(
            ["set catalog `hive_cat`", "use `db1`", "select count(*) from t", "select count(*) from t",
             "set catalog `default_catalog`", "select 1"],
            self.observer_calls(lib))
        self.assertNotIn("sync", self.observer_calls(lib))

    def test_reads_the_case_catalog_only_after_it_may_have_changed(self):
        # A read that checks a change must follow it at once: no catalog lookup in between.
        where = [("iceberg_cat", "db1")]
        lib = self.make(where)
        lib.observer_execute_sql("select 1")
        self.run_on_case_fe(lib, "insert into t values (1);")
        lib.observer_execute_sql("select count(*) from t")
        self.assertEqual(1, self.main_calls(lib).count("select catalog(), database()"))
        self.run_on_case_fe(lib, "USE db2;")
        where[0] = ("iceberg_cat", "db2")
        lib.observer_execute_sql("select count(*) from t")
        self.assertEqual(2, self.main_calls(lib).count("select catalog(), database()"))
        self.assertEqual(["set catalog `iceberg_cat`", "use `db2`", "select count(*) from t"],
                         self.observer_calls(lib)[-3:])

    def test_sync_does_not_follow_the_catalog(self):
        # Right after CREATE CATALOG the other FE may not know the catalog yet; SYNC is what fixes that.
        lib = self.make([("new_catalog", "db1")])
        lib.observer_execute_sql("sync;")
        self.assertEqual(["sync;"], self.observer_calls(lib))
        lib.observer_execute_sql("select 1")
        self.assertEqual(["sync;", "set catalog `new_catalog`", "use `db1`", "select 1"], self.observer_calls(lib))


class StatementsUseObserverTest(unittest.TestCase):
    def test_detects_observer_anywhere_in_a_case(self):
        self.assertFalse(statements_use_observer(["select 1;", "shell: echo observer: x"]))
        self.assertTrue(statements_use_observer(["select 1;", "observer: select 1;"]))
        self.assertTrue(statements_use_observer(["  [UC]observer: sync;"]))
        self.assertTrue(statements_use_observer([{"type": LOOP_FLAG, "stat": ["observer: select 1;"]}]))
        self.assertTrue(statements_use_observer([{"type": CLEANUP_FLAG, "cmd": ["observer: select 1;"]}]))
        self.assertTrue(statements_use_observer(
            [{"type": CONCURRENCY_FLAG, "thread": [{"cmd": ["select 1;"]}, {"cmd": ["observer: select 1;"]}]}]))
        self.assertFalse(statements_use_observer(None))


class CheckMultiFeCaseTest(unittest.TestCase):
    def test_observer_statement_may_not_set_the_forward_mode(self):
        for stmt in ["observer: set follower_query_forward_mode = 'leader';",
                     "[UC]observer: SET FOLLOWER_QUERY_FORWARD_MODE = 'default';",
                     "observer: set @@session.follower_query_forward_mode='leader';",
                     "observer: set global follower_query_forward_mode = 'leader';",
                     "observer: set enable_sql_transaction = true, follower_query_forward_mode = 'leader';",
                     "observer: select /*+ SET_VAR(follower_query_forward_mode='leader') */ 1;",
                     "observer: select /*+ SET_VAR(query_timeout=10, follower_query_forward_mode = 'leader') */ 1;"]:
            with self.assertRaisesRegex(AssertionError, "test_x in f sets follower_query_forward_mode"):
                check_multi_fe_case("f", "test_x", ["multi_fe"], ["observer: sync;", stmt])

    def test_observer_statement_may_read_the_forward_mode(self):
        # Only an assignment can send the reads to the leader.
        check_multi_fe_case("f", "test_x", ["multi_fe"], [
            "observer: select @@session.follower_query_forward_mode;",
            "observer: show variables like 'follower_query_forward_mode';",
            "observer: select 'follower_query_forward_mode = leader';",
            "observer: set new_planner_optimize_timeout = 'follower_query_forward_mode=1';",
            "observer: select /*+ SET_VAR(query_timeout = 10) */ 'follower_query_forward_mode';"])

    def test_the_case_fe_may_set_the_forward_mode(self):
        # Only the other FE's connection keeps it 'follower'; the case's own connection is not checked.
        check_multi_fe_case("f", "test_x", ["multi_fe"],
                            ["set follower_query_forward_mode = 'leader';", "observer: select 1;"])

    def test_transaction_and_write_statements_are_allowed(self):
        # A non-leader forwards them to the leader: checking that is what observer: is for.
        check_multi_fe_case("f", "test_x", ["multi_fe"],
                            ["observer: begin;", "observer: insert into t values (1);", "observer: commit;"])


class CheckRenamedFlagTest(unittest.TestCase):
    def test_a_case_with_the_old_name_fails_and_says_the_new_one(self):
        for statements in (["select 1;", "other_fe: select 1;"],
                           ["observer: sync;", "[UC]other_fe: select 1;"],
                           [{"type": LOOP_FLAG, "stat": ["other_fe: select 1;"]}],
                           [{"type": CLEANUP_FLAG, "cmd": ["other_fe: select 1;"]}]):
            with self.assertRaisesRegex(AssertionError, "test_x: `other_fe:` was renamed to `observer:`"):
                check_renamed_flag("test_x", statements)

    def test_other_cases_pass(self):
        check_renamed_flag("test_x", ["select 1;", "observer: select 1;", "shell: echo 'other_fe: x'"])


class DispatchTest(unittest.TestCase):
    def make(self):
        lib = FakeLib([])
        lib.analyse_var = lambda statement, thread_key=None: (None, statement)
        lib.observer_execute_sql = mock.Mock(return_value={"status": True, "result": "2\n1", "msg": ""})
        return lib

    def test_statement_runs_on_the_other_fe_and_is_recorded(self):
        lib = self.make()
        recorded = []
        with mock.patch.object(sr_sql_lib, "self_print"):
            actual, _, _, order = lib.execute_single_statement(
                "observer: [ORDER]select k from t order by k desc;", 1, True, recorded)
        lib.observer_execute_sql.assert_called_once_with("select k from t order by k desc;")
        self.assertTrue(order)
        self.assertEqual("2\n1", actual)
        self.assertEqual(["-- result:", "2\n1", "-- !result"], recorded)

    def test_unordered_recording_is_sorted(self):
        lib = self.make()
        recorded = []
        with mock.patch.object(sr_sql_lib, "self_print"):
            lib.execute_single_statement("observer: [UNORDERED]select k from t;", 1, True, recorded)
        self.assertEqual(["-- result:", "1\n2", "-- !result"], recorded)

    def test_error_is_reported_like_sql(self):
        lib = self.make()
        lib.observer_execute_sql.return_value = {"status": False, "msg": (1064, "Unknown table")}
        with mock.patch.object(sr_sql_lib, "self_print"):
            actual, _, _, _ = lib.execute_single_statement("observer: select 1;", 1, False, [])
        self.assertTrue(str(actual).startswith("E: "))

    def test_not_allowed_in_concurrency(self):
        lib = self.make()
        with self.assertRaisesRegex(AssertionError, "CONCURRENCY"):
            lib.execute_single_statement("observer: select 1;", 1, False, [], var_key="t-0-0", conn=object())


if __name__ == "__main__":
    unittest.main()
