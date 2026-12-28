#!/usr/bin/env python
# -*- coding: utf-8 -*-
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

"""
Tests for random_settings.

Imported by path rather than as lib.random_settings, because importing the package would pull in
lib/__init__.py and with it cup and timeout_decorator. Nothing here needs a driver or a cluster.
Run with: python3 test/lib/test_random_settings.py
"""

import copy
import json
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import random_settings as rs


def _choice(variable, default="false", values=("true",), **extra):
    return dict(variable=variable, default=default, values=list(values), **extra)


class SettingsFileTest(unittest.TestCase):
    def test_the_file_is_valid(self):
        rs.validate(rs.load())

    def test_every_variable_is_sometimes_changed_and_sometimes_left_at_its_default(self):
        picks = [rs.pick(seed, "test_a") for seed in range(1, 400)]
        for choice in rs.choices():
            name = choice["variable"]
            self.assertTrue(any(name not in settings for settings in picks), name)
            self.assertTrue(any(name in settings for settings in picks), name)

    def test_every_value_comes_from_the_file(self):
        allowed = {}
        for choice in rs.choices():
            allowed.setdefault(choice["variable"], set()).update(choice["values"])
            for name, value in choice.get("also_set", {}).items():
                allowed.setdefault(name, set()).add(value)
        for seed in range(1, 200):
            for name, value in rs.pick(seed, "test_a").items():
                self.assertIn(value, allowed[name], name)


class PickTest(unittest.TestCase):
    def test_same_seed_and_case_give_the_same_settings(self):
        self.assertEqual(rs.pick(42, "test_a"), rs.pick(42, "test_a"))

    def test_seed_and_case_name_both_change_the_settings(self):
        base = rs.pick(42, "test_a")
        self.assertTrue(any(rs.pick(42, "test_%d" % i) != base for i in range(20)))
        self.assertTrue(any(rs.pick(seed, "test_a") != base for seed in range(1, 21)))

    def test_spill_options_only_with_spill_on(self):
        options = {c["variable"] for c in rs.choices() if "enable_spill" in c.get("requires", {})}
        modes = set()
        for seed in range(1, 400):
            settings = rs.pick(seed, "test_a")
            if "enable_spill" not in settings:
                self.assertFalse((options | {"spill_rand_ratio"}) & set(settings))
            elif settings.get("spill_mode") != "'random'":
                self.assertNotIn("spill_rand_ratio", settings)
            modes.add(settings.get("spill_mode"))
        self.assertEqual({None, "'force'", "'random'"}, modes)

    def test_chunk_size_is_never_below_the_supported_minimum(self):
        for choice in rs.choices():
            values = [int(v) for v in choice["values"]] if choice["variable"] == "chunk_size" else []
            self.assertTrue(all(v >= 4096 for v in values), values)

    def test_adding_removing_or_changing_a_choice_does_not_move_the_others(self):
        base = rs.choices()
        changed = copy.deepcopy(base)
        del changed[0]
        changed.insert(3, _choice("enable_new_switch"))
        changed[6]["values"].append("'another'")
        moved = {base[0]["variable"], "enable_new_switch", changed[6]["variable"]}
        for case in ["test_%d" % i for i in range(300)]:
            before, after = rs.pick(7, case), rs.pick(7, case, choice_list=changed)
            for name in (set(before) | set(after)) - moved:
                self.assertEqual(before.get(name), after.get(name), (case, name))

    def test_requires(self):
        choice_list = [_choice("parent", default="true", values=["false"]),
                       _choice("child", default="1", values=["2"], requires={"parent": "true"})]
        picks = [rs.pick(seed, "test_a", choice_list=choice_list) for seed in range(1, 200)]
        self.assertTrue(all("child" not in p for p in picks if p.get("parent") == "false"))
        self.assertTrue(any("child" in p for p in picks if "parent" not in p))

    def test_dp_reorder_size_only_with_dp_reorder_on(self):
        for seed in range(1, 300):
            settings = rs.pick(seed, "test_a")
            if settings.get("cbo_enable_dp_join_reorder") == "false":
                self.assertNotIn("cbo_max_reorder_node_use_dp", settings)

    def test_cases_waiting_for_the_global_dict_keep_low_cardinality_on(self):
        kept = ("cbo_enable_low_cardinality_optimize", "low_cardinality_optimize_v2",
                "array_low_cardinality_optimize", "struct_low_cardinality_optimize")
        for check in ["wait_global_dict_ready('c1', 't1')", "assert_has_global_dict('c1', 't1')",
                      "try_collect_dict_N_times('c1', 't1', 3)"]:
            self.assertEqual(set(kept), rs.keep_default(["select 1;", "function: " + check]))
        sqls = ["select 1;", "function: wait_global_dict_ready('c1', 't1')"]
        picks = [rs.pick(seed, "test_a", sqls) for seed in range(1, 200)]
        self.assertTrue(all(name not in p for p in picks for name in kept))
        # The rest of the settings are the ones the case would get without the wait.
        for seed in range(1, 50):
            full = rs.pick(seed, "test_a")
            for name in kept:
                full.pop(name, None)
            self.assertEqual(full, rs.pick(seed, "test_a", sqls))


class ValidateTest(unittest.TestCase):
    def assertInvalid(self, choice_list, message):
        with self.assertRaises(ValueError) as ctx:
            rs.validate(choice_list)
        self.assertIn(message, str(ctx.exception))

    def test_bad_choices(self):
        self.assertInvalid([_choice("a", default="true", values=["true", "false"])], "must not repeat the default")
        self.assertInvalid([_choice("a", values=[])], "non-empty list")
        self.assertInvalid([_choice("a", values=["1", "1"])], "not unique")
        self.assertInvalid([_choice("a"), _choice("a")], "already set by")
        self.assertInvalid([_choice("a", also_set={"b": "1"}), _choice("b")], "already set by")
        self.assertInvalid([_choice("a", requires={"b": "true"}), _choice("b")], "not a variable of an earlier choice")
        self.assertInvalid([_choice("b"), _choice("a", requires={"b": "2"})], "never takes")
        self.assertInvalid([_choice("a", keep_default_if_calls=["not a name"])], "function names")
        self.assertInvalid([_choice("a", vaules=["1"])], "unknown keys")
        self.assertInvalid([_choice("a", default=1)], "SQL literal string")

    def test_good_choices(self):
        rs.validate([_choice("b", default="1", values=["2", "3"], also_set={"c": "'x'"}),
                     _choice("a", requires={"b": "2"}, keep_default_if_calls=["wait_global_dict_ready"])])


class LoadTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)

    def write(self, name, choice_list):
        with open(os.path.join(self.dir, name), "w") as f:
            json.dump({"choices": choice_list}, f)

    def test_other_editions_append_their_variables(self):
        self.write("random_settings.json", [_choice("a")])
        self.write("random_settings.ee.json", [_choice("b")])
        loaded = rs.load(os.path.join(self.dir, "random_settings.json"))
        self.assertEqual(["a", "b"], [c["variable"] for c in loaded])

    def test_a_variable_in_two_files_is_an_error(self):
        self.write("random_settings.json", [_choice("a")])
        self.write("random_settings.ee.json", [_choice("a")])
        with self.assertRaises(ValueError):
            rs.load(os.path.join(self.dir, "random_settings.json"))


class ExemptTest(unittest.TestCase):
    def test_plain_queries_take_random_settings(self):
        sqls = ["CREATE TABLE t (k INT) DUPLICATE KEY(k);", "[ORDER]select * from t order by k;",
                "select 'explain' as s, count(*) from t;", "result=select count(*) from t;"]
        self.assertIsNone(rs.exempt_reason(sqls, []))

    def test_opt_out_tag(self):
        self.assertEqual("@no_random_settings", rs.exempt_reason(["select 1;"], ["no_random_settings"]))

    def test_settings_dependent_statements(self):
        for stmt in ["explain select 1;", "[UC]EXPLAIN COSTS select 1;", "trace times select 1;",
                     "function: print_hit_materialized_view('select 1', 'mv')",
                     "function: assert_explain_costs_contains('select 1', 'x')",
                     "function: assert_query_contains('select 1', 'x')",
                     "function: assert_query_contains_times('trace times select 1', 'x', 1)",
                     "function: check_no_hit_materialized_view('select 1', 'mv')",
                     "function: wait_plan_contains('select 1', 'x')",
                     "result=explain costs select 1;", "[UC]res=function: assert_explain_contains('select 1', 'x')",
                     "select @@pipeline_dop;", "show variables like 'chunk_size';",
                     "select * from information_schema.session_variables;", "analyze profile from '1';"]:
            self.assertIsNotNone(rs.exempt_reason([stmt], []), stmt)

    def test_statements_inside_blocks(self):
        concurrency = {"type": "CONCURRENCY", "thread": [{"cmd": ["select 1;", "explain select 2;"]}]}
        loop = {"type": "LOOP", "stat": ["select @@chunk_size;"]}
        self.assertIsNotNone(rs.exempt_reason(["select 1;", concurrency], []))
        self.assertIsNotNone(rs.exempt_reason([loop], []))
        self.assertIsNone(rs.exempt_reason([{"type": "CLEANUP", "cmd": ["drop table t;"]}], []))


class FormatTest(unittest.TestCase):
    def test_set_statement_and_description(self):
        self.assertEqual("SET spill_mode = 'force';", rs.set_statement("spill_mode", "'force'"))
        settings = {"pipeline_dop": "2", "spill_mode": "'force'"}
        self.assertEqual("pipeline_dop=2, spill_mode='force'", rs.describe(settings))
        self.assertEqual("all defaults", rs.describe({}))

    def test_parse_seed(self):
        self.assertEqual(7, rs.parse_seed("7"))
        self.assertGreater(rs.parse_seed("auto"), 0)
        for bad in ["0", "-1", "x", "1.5", ""]:
            with self.assertRaises(ValueError):
                rs.parse_seed(bad)


if __name__ == "__main__":
    unittest.main()
