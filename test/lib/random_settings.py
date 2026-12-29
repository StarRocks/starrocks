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
Random, result-invariant session variables for `run.py --random-settings=SEED`.

Every variable in random_settings.json changes how a query runs -- parallelism, spilling, caching,
runtime filters, plan shape -- but must not change what it returns. A run picks the values for each
case from the seed and the case name, so a failing case replays with the same seed and
`--case_filter`, in any order and at any concurrency. A failure under random settings is either a
product bug or a case whose output depends on the settings; the latter gets the
`@no_random_settings` tag.

Each variable takes its value from the seed, the case name and its own name, so adding, removing or
changing one variable in the JSON leaves the values of all the others as they were: a seed keeps
meaning the same settings across commits, and runs with the same seed stay comparable.

Imported by path in its tests, so it must not import anything outside the standard library.
"""

import functools
import glob
import hashlib
import json
import os
import random
import re

OPT_OUT_TAG = "no_random_settings"

_DIR = os.path.dirname(os.path.abspath(__file__))
SETTINGS_FILE = os.path.join(_DIR, "random_settings.json")
_CHOICE_KEYS = {"group", "variable", "default", "values", "also_set", "requires", "keep_default_if_calls", "note"}


def validate(choice_list):
    """Raise ValueError when the choices are not usable; see the description in random_settings.json."""
    seen = {}
    for i, choice in enumerate(choice_list):
        where = "choice %d (%s)" % (i, choice.get("variable", "?"))
        unknown = set(choice) - _CHOICE_KEYS
        if unknown:
            raise ValueError("%s: unknown keys %s" % (where, sorted(unknown)))
        name, default, values = choice.get("variable"), choice.get("default"), choice.get("values")
        if not isinstance(name, str) or not name:
            raise ValueError("%s: variable must be a non-empty string" % where)
        if not isinstance(default, str):
            raise ValueError("%s: default must be a SQL literal string" % where)
        if not isinstance(values, list) or not values or not all(isinstance(v, str) for v in values):
            raise ValueError("%s: values must be a non-empty list of SQL literal strings" % where)
        if default in values:
            raise ValueError("%s: values must not repeat the default %s" % (where, default))
        if len(set(values)) != len(values):
            raise ValueError("%s: values are not unique" % where)
        also_set = choice.get("also_set", {})
        if not isinstance(also_set, dict) or not all(isinstance(v, str) for v in also_set.values()):
            raise ValueError("%s: also_set must map variables to SQL literal strings" % where)
        for variable in [name] + list(also_set):
            if variable in seen:
                raise ValueError("%s: %s is already set by %s" % (where, variable, seen[variable]))
            seen[variable] = where
        requires = choice.get("requires", {})
        if not isinstance(requires, dict):
            raise ValueError("%s: requires must map variables to values" % where)
        for variable, value in requires.items():
            earlier = next((c for c in choice_list[:i] if c.get("variable") == variable), None)
            if earlier is None:
                raise ValueError("%s: requires %s, which is not a variable of an earlier choice" % (where, variable))
            if value != earlier["default"] and value not in earlier["values"]:
                raise ValueError("%s: requires %s=%s, which %s never takes" % (where, variable, value, variable))
        calls = choice.get("keep_default_if_calls", [])
        if not isinstance(calls, list) or not all(isinstance(c, str) and re.match(r"^\w+$", c) for c in calls):
            raise ValueError("%s: keep_default_if_calls must be a list of function names" % where)


def load(path=SETTINGS_FILE):
    """The choices of random_settings.json, followed by those of any random_settings.*.json next to it."""
    choice_list = []
    for file in [path] + sorted(glob.glob(os.path.join(os.path.dirname(path), "random_settings.*.json"))):
        with open(file) as f:
            choice_list.extend(json.load(f)["choices"])
    validate(choice_list)
    return choice_list


@functools.lru_cache(maxsize=None)
def choices():
    """Loaded on first use, so a run without --random-settings never reads the JSON."""
    return load()


# A case stays at the default settings when its output shows them: plans, profiles, traces and the
# variables themselves. Matched against every statement of the case, after its leading [UC] /
# [ORDER] / [UNORDERED] / [REGEX] flags and its `name=` variable assignment.
_STATEMENT_PREFIX = re.compile(r"^\s*(\[[A-Z]+\]\s*)*([a-zA-Z0-9_-]+=)?\s*")
_SETTINGS_DEPENDENT = re.compile(
    r"^(explain|trace)\b"
    # The function: checks that read a plan or a profile.
    r"|^function:\s*(print_hit_materialized_views?|check_(no_)?hit_materialized_view|assert_explain\w*"
    r"|assert_query_(not_)?contains\w*|get_col_stats_from_explain\w*|assert_trace\w*"
    r"|assert_is_identical_explain_plan|assert_paimon\w*|wait_plan_contains|print_plan_partition_selected_num"
    r"|get_query_stats_source|wait_compaction_finish)\b"
    r"|\banalyze\s+profile\b|\bget_query_profile\s*\(|\bshow\s+(variables|profilelist)\b|@@"
    r"|\b(session|global)_variables\b",
    re.IGNORECASE,
)


def _statements(sql_list):
    """Every statement of a case, including the ones inside LOOP, CONCURRENCY, CLEANUP and SET_VAR blocks."""
    for sql in sql_list:
        if isinstance(sql, str):
            yield sql
        elif isinstance(sql, dict):
            yield from sql.get("stat", [])
            yield from sql.get("cmd", [])
            for thread in sql.get("thread", []):
                yield from thread.get("cmd", [])


def exempt_reason(sql_list, tags):
    """Why a case keeps the default settings, or None when it can take random ones."""
    if OPT_OUT_TAG in tags:
        return "@" + OPT_OUT_TAG
    for stmt in _statements(sql_list):
        match = _SETTINGS_DEPENDENT.search(_STATEMENT_PREFIX.sub("", stmt, count=1))
        if match:
            return "output depends on settings: " + match.group(0).strip()
    return None


def _keep_default_patterns(choice_list):
    patterns = []
    for choice in choice_list:
        calls = choice.get("keep_default_if_calls")
        if calls:
            names = {choice["variable"]} | set(choice.get("also_set", {}))
            patterns.append((re.compile(r"^function:\s*(%s)\b" % "|".join(calls), re.IGNORECASE), names))
    return patterns


def keep_default(sql_list, choice_list=None):
    """
    The variables this case must leave at the default, while the rest are still random: the case waits
    for something they turn off (keep_default_if_calls).
    """
    patterns = _keep_default_patterns(choices() if choice_list is None else choice_list)
    names = set()
    for stmt in _statements(sql_list):
        stmt = _STATEMENT_PREFIX.sub("", stmt, count=1)
        for pattern, variables in patterns:
            if pattern.search(stmt):
                names |= variables
    return names


def _rng(seed, case_name, variable):
    digest = hashlib.sha256(("%s:%s:%s" % (seed, case_name, variable)).encode("utf-8")).digest()
    return random.Random(int.from_bytes(digest[:8], "big"))


def pick(seed, case_name, sql_list=(), choice_list=None):
    """
    The settings of one case, as an ordered {variable: SQL literal}. Same seed, case name and choice, same
    value: each variable draws from its own hash, so the other choices do not move it. A variable stays at
    its default when the case keeps it there or its requires do not hold.
    """
    choice_list = choices() if choice_list is None else choice_list
    excluded = keep_default(sql_list, choice_list)
    settings, effective = {}, {}
    for choice in choice_list:
        name, values = choice["variable"], choice["values"]
        effective[name] = choice["default"]
        if name in excluded or any(effective.get(v) != want for v, want in choice.get("requires", {}).items()):
            continue
        index = _rng(seed, case_name, name).randrange(len(values) + 1)
        if index < len(values):
            effective[name] = settings[name] = values[index]
            settings.update(choice.get("also_set", {}))
    return settings


def set_statement(name, value):
    return "SET %s = %s;" % (name, value)


def describe(settings):
    return ", ".join("%s=%s" % (name, value) for name, value in settings.items()) or "all defaults"


def parse_seed(arg):
    """The seed of `--random-settings=ARG`: a positive integer, or a new one for `auto`."""
    if arg == "auto":
        return random.SystemRandom().randrange(1, 2**31)
    seed = int(arg) if arg.isdigit() else 0
    if seed <= 0:
        raise ValueError("seed must be a positive integer or auto: %s" % arg)
    return seed
