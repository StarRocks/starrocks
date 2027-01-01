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
"""
sr_sql_lib.py

sr api lib in this module
@Time : 2022/11/03 10:34
@Author : Brook.Ye
"""
import base64
import bz2
import contextlib
import copy
import datetime
import json
import logging
import socket
import sys
import threading
import traceback
import warnings

import adbc_driver_manager
import pymysql
import trino
import pyhive
import adbc_driver_flightsql.dbapi as flight_sql

import mysql.connector
import os
import re
import shlex
import subprocess

import ast
import time
import unittest
import uuid
from typing import List, Dict

from fuzzywuzzy import fuzz
import pymysql as _mysql
import requests
from cup import shell
from nose import tools
from nose.plugins.skip import SkipTest
from cup import log
from cup.util import conf as configparser
from requests.auth import HTTPBasicAuth
from timeout_decorator import timeout, TimeoutError
from dbutils.pooled_db import PooledDB

from lib import skip
from lib import storage_config
from lib.result_format import format_cell
from lib import data_delete_lib
from lib import data_insert_lib
from lib.connection_base_lib import BaseConnectionLib
from lib.github_issue import GitHubApi
from lib.mysql_lib import MysqlLib
from lib.mysql_prepared_stmt_lib import MysqlPreparedStmtLib
from lib.mysql_stmt_metadata_lib import MySQLStmtMetadataClient
from lib.trino_lib import TrinoLib
from lib.spark_lib import SparkLib
from lib.hive_lib import HiveLib
from lib.arrow_sql_lib import ArrowSqlLib
from lib import *

lib_path = os.path.dirname(os.path.abspath(__file__))
root_path = os.path.abspath(os.path.join(lib_path, "../"))
common_sql_path = os.path.join(root_path, "common/sql")
common_data_path = os.path.join(root_path, "common/data")
common_result_path = os.path.join(root_path, "common/result")

LOG_DIR = os.path.join(root_path, "log")
if not os.path.exists(LOG_DIR):
    os.mkdir(LOG_DIR)
CRASH_DIR = os.path.join(root_path, "crash_logs")
if not os.path.exists(CRASH_DIR):
    os.mkdir(CRASH_DIR)

LOG_LEVEL = logging.INFO
QUERY_TIMEOUT = int(os.environ.get("QUERY_TIMEOUT", 60))

# A shared-data alter job is cancelled with this message when any transaction id is allocated,
# anywhere in the cluster, between taking the watershed txn id and adding the shadow index
# (LakeTableSchemaChangeJob / LakeRollupJob, the latter also building synchronous MVs). The job is
# cleaned up and nothing is lost, so the statement can just be submitted again -- as often as it
# takes until the wait's deadline: on a busy cluster several attempts in a row can be cancelled.
ALTER_RERUN_MSG = "please re-run the alter table command"
# Columns of SHOW ALTER TABLE COLUMN (SchemaChangeProcDir) and of SHOW ALTER TABLE ROLLUP / SHOW
# ALTER MATERIALIZED VIEW (RollupProcDir).
SCHEMA_CHANGE_STATE_COL, SCHEMA_CHANGE_MSG_COL = 9, 10
ROLLUP_INDEX_NAME_COL, ROLLUP_STATE_COL, ROLLUP_MSG_COL = 5, 8, 9
# An unquoted identifier. Stops at the `;` SQL-tester keeps on the statement.
_ALTER_UNQUOTED = r"[^\s`.(;]+"
# A backquoted identifier, which may contain spaces and `` (StarRocksLex.g4 BACKQUOTED_IDENTIFIER).
_ALTER_QUOTED = r"`(?:[^`]|``)+`"
# An identifier, either of the two.
_ALTER_IDENT = r"(?:{q}|{u})".format(q=_ALTER_QUOTED, u=_ALTER_UNQUOTED)
# A possibly db-qualified name.
_ALTER_NAME = r"{i}(?:\.{i})*".format(i=_ALTER_IDENT)
ALTER_STMT_RE = re.compile(
    r"^\s*(?:ALTER\s+TABLE\s+(?P<alter>{n})|(?:CREATE|DROP)\s+INDEX\s+{i}\s+ON\s+(?P<index>{n})"
    r"|CREATE\s+MATERIALIZED\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?(?P<mv>{n}))".format(i=_ALTER_IDENT, n=_ALTER_NAME),
    re.IGNORECASE,
)


def alter_job_key(statement):
    """
    What identifies the alter job an ALTER TABLE / CREATE INDEX / DROP INDEX / CREATE MATERIALIZED
    VIEW statement creates, as (column, unqualified unquoted name), else None. SHOW ALTER lists a
    schema change or rollup under its table, and a synchronous MV under its base table with the MV
    as RollupIndexName, so an MV is matched by its own name. An asynchronous MV creates no alter
    job and so never matches anything.
    """
    m = ALTER_STMT_RE.match(statement)
    if not m:
        return None
    column = "RollupIndexName" if m.group("mv") else "TableName"
    names = re.findall(_ALTER_IDENT, m.group("alter") or m.group("index") or m.group("mv"))
    # The FE drops every backquote of a backquoted identifier, `` included
    # (AstBuilder#visitBackQuotedIdentifier), so that is the name SHOW ALTER reports.
    return column, names[-1].replace("`", "")


def is_watershed_cancel(state, msg):
    """True iff an alter job in `state` with `msg` was cancelled by the watershed check."""
    return state == "CANCELLED" and ALTER_RERUN_MSG in str(msg)


def should_resubmit_alter(last_alter, status, msg, table_name, rollup_index_name):
    """
    True iff a job listed by SHOW ALTER was cancelled by the watershed check and belongs to
    `last_alter`, the statement execute_single_statement remembered. SHOW ALTER is scoped to the
    current database, which is the case's own, but the newest job there may still come from
    another table the case altered. `rollup_index_name` is None for a schema change.
    """
    if not is_watershed_cancel(status, msg) or last_alter is None:
        return False
    column, name = last_alter[2]
    actual = table_name if column == "TableName" else rollup_index_name
    return actual is not None and str(actual) == name


# `install plugin from "http..."` downloads the plugin from an external URL. When that URL cannot be
# reached the failure says nothing about StarRocks, so the case is skipped instead of failed.
INSTALL_PLUGIN_URL_RE = re.compile(r'^\s*install\s+plugin\s+from\s+"(https?://([^/":]+)[^"]*)"', re.IGNORECASE)
NETWORK_ERROR_RE = re.compile(r"timed out|Connection refused|Connection reset|No route to host", re.IGNORECASE)


def skip_if_plugin_download_failed(sql, act):
    """Raise SkipTest if `sql` installs a plugin from a URL and `act` is a network error reaching it."""
    m = INSTALL_PLUGIN_URL_RE.match(sql)
    if not m or not str(act).startswith("E: "):
        return
    url, host = m.group(1), m.group(2)
    # UnknownHostException carries only the host name as its message. A 404 carries the full URL
    # instead; that is not matched, because a removed plugin file is not a transient network issue.
    if NETWORK_ERROR_RE.search(str(act)) or str(act).endswith("'%s')" % host):
        log.warning("[plugin download] cannot reach %s, skip case: %s" % (url, act))
        raise SkipTest("plugin download failed (network): %s" % act)


class Filter(logging.Filter):
    """
    Msg filters by log levels
    """

    # pylint: disable= super-init-not-called
    def __init__(self, msg_level=LOG_LEVEL):
        super().__init__()
        self.msg_level = msg_level

    def filter(self, record):
        # replace secret infos
        for secret_k, secret_v in SECRET_INFOS.items():
            try:
                record.msg = record.msg.replace(secret_v, "${%s}" % secret_k)
            except Exception:
                record.msg = str(record.msg).replace(secret_v, "${%s}" % secret_k)

        if record.levelno < self.msg_level:
            return False
        return True


def self_print(msg, color: ColorEnum = None, bold=False, logout=False, need_print=True):
    # replace secret infos
    for secret_k, secret_v in SECRET_INFOS.items():
        msg = msg.replace(secret_v, "${%s}" % secret_k)

    if need_print:
        if color:
            bold_str = "1;" if bold else ""
            print(f"\033[{bold_str}{color.value}m{msg} \033[0m")

            if logout:
                log.info(f"\033[{bold_str}{color.value}m{msg} \033[0m")
        else:
            print(msg)

            if logout:
                log.info(msg)

    return msg


__LOG_FILE = os.path.join(LOG_DIR, "sql_test.log")
log.init_comlog("sql", LOG_LEVEL, __LOG_FILE, log.ROTATION, 100 * 1024 * 1024, bprint_console=False, gen_wf=False)
logging.getLogger().addFilter(Filter())

T_R_DB = "t_r_db"
T_R_TABLE = "t_r_table"

SECRET_INFOS = {}
# Environment exported to every `shell:` command. Populated by
# StarrocksSQLApiLib._init_storage_config so the storage-cli shim can reach
# the same backend the tests template their paths against.
STORAGE_ENV = {}
TASK_RUN_SUCCESS_STATES = set(["SUCCESS", "MERGED", "SKIPPED"])
TASK_RUN_FINAL_STATES = set(["SUCCESS", "MERGED", "SKIPPED", "FAILED"])


class StarrocksSQLApiLib(object):
    """api lib"""

    version = os.environ.get("version", datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"))
    _instance = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.root_path = root_path
        self.data_path = common_data_path
        self.db = list()
        self.resource = list()
        # The warehouses create_catalog and create_hive_database assigned to this case, removed in tearDown.
        self.default_warehouses = list()
        # The case's CLEANUP statements with this run's uuids, set by _init_data; empty until then.
        self.case_cleanup = list()
        self.arrow_sql_lib = ArrowSqlLib()
        # The alter statement each thread last ran, see _remember_alter.
        self._last_alter_local = threading.local()
        self.starrocks_sql_lib = MysqlLib()
        self.mysql_lib = self.starrocks_sql_lib
        self.mysql_prepared_stmt_lib = MysqlPreparedStmtLib()
        self.mysql_stmt_metadata_client_class = MySQLStmtMetadataClient
        self.trino_lib = TrinoLib()
        self.spark_lib = SparkLib()
        self.hive_lib = HiveLib()
        # The connection observer: statements run on, opened by connect_observer.
        self.observer_lib = None
        self.observer_endpoint = None
        self._observer_session = None
        self.be_num = 0
        self.mysql_host = ""
        self.mysql_port = ""
        self.mysql_user = ""
        self.mysql_password = ""
        self.http_port = ""
        self.host_user = ""
        self.host_password = ""
        self.cluster_path = ""
        self.data_insert_lib = data_insert_lib.DataInsertLib()
        self.data_delete_lib = data_delete_lib.DataDeleteLib()
        self.arrow_port = ""

        self.check_status = os.environ.get("check_status", "False") == "True"

        # connection pool
        self.connection_pool = None
        # thread
        self.thread_res = {}
        self.thread_var = {}
        self.thread_res_log = {}

        self.component_status = {}
        self.data_status = {}

        # trino client config
        self.trino_host = ""
        self.trino_port = ""
        self.trino_user = ""

        # spark client config
        self.spark_host = ""
        self.spark_port = ""
        self.spark_user = ""

        # hive client config
        self.hive_host = ""
        self.hive_port = ""
        self.hive_user = ""

        # for t/r record
        self.case_info = None
        self.log = []
        self.res_log = []

        # check data dir
        self.check_data_dir()

        # read conf
        config_path = os.environ.get("config_path")
        if config_path is None or config_path == "":
            self.read_conf("conf/sr.conf")
        else:
            self.read_conf(config_path)

        if os.environ.get("keep_alive") == "True":
            self.keep_alive = True
        else:
            self.keep_alive = False
        self.run_info = os.environ.get("run_info", "")

    def __del__(self):
        pass

    def setUp(self):
        """set up:read cluster conf"""
        pass

    def tearDown(self):
        """tear down"""
        self.keep_cluster_alive()

    def keep_cluster_alive(self):
        """
        check crash msg in case logs, and recover alive
        """
        if not self.keep_alive:
            return

        # check if case result contains crash msg: "StarRocks process failed"
        crash_msg_list = ["StarRocks process failed"]
        contains_crash_msg = self.check_case_result_contains_crash(crash_msg_list, self.res_log)
        # wait util be exit
        if contains_crash_msg:
            self.wait_until_be_exit()

        # if cluster status is abnormal, get crash log
        cluster_status_dict = self.get_cluster_status()

        if isinstance(cluster_status_dict, str):
            if cluster_status_dict == "abnormal":
                log.error("FE status is abnormal!")

            return

        if cluster_status_dict["status"] != "abnormal":
            log.info("Cluster status OK!")
            return

        # TODO: 判断是不是巡检，不然不需要创建issue

        # analyse be crash info
        log.warning("Cluster status is abnormal, begin to get crash log...")
        be_crash_log = self.get_crash_log(cluster_status_dict["ip"][0])

        if be_crash_log != "":
            crash_similarity = self.get_crash_log_similarity(be_crash_log)

            if crash_similarity >= 90:
                log.info("Crash log is similarity, skip create issue")
            else:
                log.info("Max similarity is %f, create new issue" % crash_similarity)
                cur_time = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
                with open(f"{CRASH_DIR}/crash_{cur_time}.log", "w") as f:
                    f.writelines(be_crash_log)

                be_crash_case = self.case_info.name

                title = f"[{self.run_info}] SQL-Tester crash"
                run_link = os.environ.get("WORKFLOW_URL", "")
                body = (
                    """```\nTest Case:\n    %s\n```\n\n ```\nCrash Log: \n%s\n```\n\n```\nSR Version: %s\nBE: %s\nURL: %s\n\n```"""
                    % (
                        be_crash_case,
                        be_crash_log,
                        cluster_status_dict["version"],
                        cluster_status_dict["ip"][0],
                        run_link,
                    )
                )
                assignee = os.environ.get("ISSUE_AUTHOR")
                repo = os.environ.get("GITHUB_REPOSITORY")
                label = os.environ.get("ISSUE_LABEL")
                create_issue_res = GitHubApi.create_issue(title, body, label, assignee)
                log.info(create_issue_res)
        else:
            log.warning("Crash log is empty, please check. cluster status is %s" % cluster_status_dict)

        # after create issue, restart crash be
        start_be_status = "success"
        for crash_be_ip in cluster_status_dict["ip"]:
            res = self.start_be(crash_be_ip)
            if res != 0:
                start_be_status = "fail"
                print("BE start failed, please check, ip: %s" % crash_be_ip)
                break
        time.sleep(20)
        cluster_dict = self.get_cluster_status()
        if len(cluster_dict["ip"]) != 0:
            log.error("BE start failed, please check, ip: %s" % cluster_dict["ip"])

    def start_be(self, ip):
        # backup be.out
        cur_time = datetime.datetime.now().strftime("%H_%M")
        cmd = "cd %s/be/log/; mv be.out be.out.%s" % (self.cluster_path, cur_time)
        backup_res = shell.expect.go_ex(ip, self.host_user, self.host_password, cmd, timeout=20, b_print_stdout=True)
        if backup_res["exitstatus"] != 0 or backup_res["remote_exitstatus"] != 0:
            log.error("Backup be.out error in host: %s, msg: %s" % (ip, backup_res))

        # be status is not alive and the process exit failed
        timeout = 300
        while timeout >= 0:
            cmd = "ps -ef | grep starrocks_be | grep -v grep"
            stop_res = shell.expect.go_ex(ip, self.host_user, self.host_password, cmd, timeout=20, b_print_stdout=True)
            if stop_res["remote_exitstatus"] == 1:
                break

            time.sleep(5)
            timeout -= 5

        if timeout < 0:
            print("BE exit timeout for 300s after crash, ip: %s" % ip)
            return -1

        time.sleep(10)
        cmd = f". ~/.bash_profile; cd {self.cluster_path}/be; ulimit -c unlimited; export ASAN_OPTIONS=abort_on_error=1:disable_coredump=0:unmap_shadow_on_exit=1;sh bin/start_be.sh --daemon"
        start_res = shell.expect.go_ex(ip, self.host_user, self.host_password, cmd, timeout=20, b_print_stdout=True)
        if start_res["exitstatus"] != 0 or start_res["remote_exitstatus"] != 0:
            log.error("Start be error, msg: %s" % start_res)
            return -1

        return 0

    @staticmethod
    def get_crash_log_similarity(target_crash_log):
        files_list = os.listdir(CRASH_DIR)
        crash_log_list = []
        similarity = 0
        for crash_file in files_list:
            with open("%s/%s" % (CRASH_DIR, crash_file), "r") as f:
                crash_log = "\n".join(f.readlines())
                crash_log_list.append(crash_log)

        for crash_log in crash_log_list:
            cur_similarity = fuzz.ratio(crash_log, target_crash_log)
            similarity = cur_similarity if cur_similarity > similarity else similarity

        return similarity

    def get_crash_log(self, ip):
        log.warning("Get crash log from %s" % ip)
        cmd = f'cd {self.cluster_path}/be/log/; grep -A10000 "*** Check failure stack trace: ***\|ERROR: AddressSanitizer:" be.out'
        crash_log = shell.expect.go_ex(ip, self.host_user, self.host_password, cmd, timeout=20, b_print_stdout=False)
        return crash_log["result"]

    def wait_until_be_exit(self):
        """
        wait until be was exited
        """
        log.warning("Wait be exit...")
        _timeout = 60
        while _timeout > 0:
            status_dict = self.get_cluster_status()

            if status_dict == "abnormal":
                # fe abnormal
                return

            elif status_dict["status"] == "abnormal":
                return

            else:
                time.sleep(5)
                _timeout -= 1

        return

    def get_cluster_status(self):
        cmd = f"curl http://root:@{self.mysql_host}:{self.http_port}/api/show_proc?path=/backends"
        res = subprocess.run(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8", timeout=30, shell=True
        )
        if res.returncode != 0:
            log.warning("Show backends cmd execute failed, cmd: %s, err_msg: %s" % (cmd, res.stderr))
            return "abnormal"

        status_dict = {"ip": [], "status": "normal"}
        for be_info_dict in json.loads(res.stdout):
            status_dict["version"] = be_info_dict["Version"]
            if be_info_dict["Alive"] == "false":
                status_dict["ip"].append(be_info_dict["IP"])
                status_dict["status"] = "abnormal"

        return status_dict

    @staticmethod
    def check_case_result_contains_crash(crash_msg_list, case_result_logs):
        """
        scan case result logs, return whether contain crash msg
        """
        case_result_logs_str = "\n".join(case_result_logs)

        for crash_msg in crash_msg_list:
            if crash_msg in case_result_logs_str:
                return True

        return False

    @classmethod
    def setUpClass(cls) -> None:
        pass

    def check_data_dir(self):

        def _sort_by_len_and_alph(n):
            return

        for _data_path in os.listdir(self.data_path):
            # check data files exist
            _this_data_path = os.path.join(self.data_path, _data_path)

            # check dirs not empty
            _files = os.listdir(_this_data_path)
            if all(_file.startswith(".") for _file in _files):
                self.data_status[_data_path] = False
                continue
            else:
                self.data_status[_data_path] = True

        if not StarrocksSQLApiLib._instance:
            self_print(f"\n{'-' * 30}\n[Data check]\n{'-' * 30}", color=ColorEnum.BLUE, logout=True, bold=True)
            _data_names = sorted(list(self.data_status.keys()))

            for _data_name in _data_names:
                if self.data_status[_data_name]:
                    self_print("▶ %-20s ... YES" % str(_data_name).upper(), color=ColorEnum.CYAN, bold=True)
                else:
                    self_print("▶ %-20s ... NO" % str(_data_name).upper(), color=ColorEnum.YELLOW, bold=True)
            self_print(f"{'-' * 30}", color=ColorEnum.BLUE, logout=True, bold=True)

    def read_conf(self, path):
        """read conf"""

        def _get_value(_conf_dict, *args):
            _tmp_conf = _conf_dict
            _index = 0
            _now_conf_key = ""

            for arg in args:
                _now_conf_key = ".".join(args[: _index + 1])
                if arg not in _tmp_conf:
                    if not StarrocksSQLApiLib._instance:
                        self_print(f"[Miss config] {_now_conf_key}", color=ColorEnum.YELLOW)

                    return ""

                _tmp_conf = _tmp_conf.get(arg)
                _index += 1

            if isinstance(_tmp_conf, str):
                if _tmp_conf == "":
                    if not StarrocksSQLApiLib._instance:
                        log.warning(f"[Null config] {_now_conf_key}")

                return _tmp_conf
            else:
                return _tmp_conf

        # read conf file to dict
        config_parser = configparser.Configure2Dict(path, separator="=").get_dict()
        config_parser_str = json.dumps(config_parser)

        # replace ${} in conf
        var_strs = set(re.findall(r"\${([a-zA-Z._-]+)}", config_parser_str))
        for var_str in var_strs:
            var_str_path = "['" + var_str.replace(".", "']['") + "']"
            try:
                var_value = eval(f"config_parser{var_str_path}")
            except Exception as e:
                self_print(f"[ERROR] config: {var_str} is incorrect!", color=ColorEnum.RED, bold=True)
                sys.exit(1)
            config_parser_str = config_parser_str.replace(f"${{{var_str}}}", var_value)

        config_parser = json.loads(config_parser_str)

        # update dependency component status dict
        component_list = list(_get_value(config_parser, "env").keys())
        component_list.extend(list(_get_value(config_parser, "client").keys()))

        if not StarrocksSQLApiLib._instance:
            self_print(f"\n{'-' * 30}\n[Component check]\n{'-' * 30}", color=ColorEnum.BLUE, logout=True, bold=True)

        for each_comp in component_list:
            if each_comp == "others":
                continue

            if each_comp in _get_value(config_parser, "env"):
                comp_conf_dict = _get_value(config_parser, "env", each_comp)
            else:
                comp_conf_dict = _get_value(config_parser, "client", each_comp)

            self.component_status[each_comp] = {"status": None, "keys": list(comp_conf_dict.keys())}

            for com_k, com_v in comp_conf_dict.items():
                if str(com_v).strip() == "" and "passwd" not in com_k.lower() and "passwd" not in com_k.lower():
                    self.component_status[each_comp]["status"] = False
                    if not StarrocksSQLApiLib._instance:
                        self_print("▶ %-20s ... NO" % str(each_comp).upper(), color=ColorEnum.YELLOW, bold=True)
                    break

            if self.component_status[each_comp]["status"] is None:
                self.component_status[each_comp]["status"] = True
                if not StarrocksSQLApiLib._instance:
                    self_print("▶ %-20s ... YES" % str(each_comp).upper(), color=ColorEnum.BLUE, bold=True)

        if not StarrocksSQLApiLib._instance:
            self_print(f"{'-' * 30}", color=ColorEnum.BLUE, logout=True, bold=True)

        cluster_conf = _get_value(config_parser, "cluster")
        self.mysql_host = _get_value(cluster_conf, "host")
        self.mysql_port = _get_value(cluster_conf, "port")
        self.mysql_user = _get_value(cluster_conf, "user")
        self.mysql_password = _get_value(cluster_conf, "password")
        self.http_port = _get_value(cluster_conf, "http_port")
        self.host_user = _get_value(cluster_conf, "host_user")
        self.host_password = _get_value(cluster_conf, "host_password")
        self.cluster_path = _get_value(cluster_conf, "cluster_path")
        self.arrow_port = _get_value(cluster_conf, "arrow_port")
        self.arrow_port = self.arrow_port if self.arrow_port else 9408

        # client
        client_conf = _get_value(config_parser, "client")
        # parse trino config
        self.trino_host = _get_value(client_conf, "trino-client", "host")
        self.trino_port = _get_value(client_conf, "trino-client", "port")
        self.trino_user = _get_value(client_conf, "trino-client", "user")
        # parse spark config
        self.spark_host = _get_value(client_conf, "spark-client", "host")
        self.spark_port = _get_value(client_conf, "spark-client", "port")
        self.spark_user = _get_value(client_conf, "spark-client", "user")
        # parse hive config
        self.hive_host = _get_value(client_conf, "hive-client", "host")
        self.hive_port = _get_value(client_conf, "hive-client", "port")
        self.hive_user = _get_value(client_conf, "hive-client", "user")

        # read replace info
        for rep_key, rep_value in _get_value(config_parser, "replace").items():
            self.__setattr__(rep_key, rep_value)

        # read env info
        for env_key, env_value in _get_value(config_parser, "env").items():
            for each_env_key, each_env_value in env_value.items():
                if not each_env_value:
                    each_env_value = os.environ.get(each_env_key, "")
                else:
                    # save secrets info
                    if "aws" in each_env_key or "oss_" in each_env_key:
                        SECRET_INFOS[each_env_key] = each_env_value

                self.__setattr__(each_env_key, each_env_value)

        # Derive ${storage_root} / ${storage_cli} and the catalog property dict
        # from the configured backend, instead of hard-coding oss:// in cases.
        self._init_storage_config()

        StarrocksSQLApiLib._instance = True

    def _init_storage_config(self):
        """Resolve ${storage_root}, ${storage_cli} and the catalog properties.

        CI keeps the historical OSS layout (object_store_type=oss), so the
        derived values match what the tests used to hard-code. Local runs set
        object_store_type to s3/minio/local and reuse the same test files; the
        credential fields are read from [env.oss], the S3-compatible block.
        create_catalog consumes the property string; cases never see it.
        """
        secret_key = getattr(self, "oss_sk", "")
        config = storage_config.resolve(
            backend=getattr(self, "object_store_type", ""),
            bucket=getattr(self, "oss_bucket", ""),
            access_key=getattr(self, "oss_ak", ""),
            secret_key=secret_key,
            endpoint=getattr(self, "oss_endpoint", ""),
            region=getattr(self, "oss_region", ""),
            path_style=getattr(self, "object_store_path_style", ""),
            root_override=getattr(self, "object_store_root", ""),
        )
        self.object_store_type = config.backend
        self.storage_root = config.root
        self.storage_cli = config.cli
        self.storage_props = config.sql_props
        STORAGE_ENV.update(config.env)
        if secret_key:
            SECRET_INFOS["storage_secret_key"] = secret_key
        # The templates no longer mention oss_bucket, so tie the derived names to
        # the OSS component. Without this, a checkout with an unconfigured OSS
        # selects the case and fails instead of skipping it. Other backends do
        # not depend on [env.oss], so they are left alone.
        if config.backend == "oss":
            oss = self.component_status.setdefault(
                "oss", {"status": bool(getattr(self, "oss_bucket", "")), "keys": []}
            )
            for key in ("storage_root", "storage_cli", "storage_props"):
                if key not in oss["keys"]:
                    oss["keys"].append(key)

    def connect_starrocks(self):
        mysql_dict = {
            "host": self.mysql_host,
            "port": self.mysql_port,
            "arrow_port": self.arrow_port,
            "user": self.mysql_user,
            "password": self.mysql_password,
        }
        self.mysql_lib.connect(mysql_dict)
        self.mysql_prepared_stmt_lib.connect(mysql_dict)

    def create_starrocks_conn_pool(self):
        self.connection_pool = self.mysql_lib.create_pool(
            host=self.mysql_host,
            mysql_port=int(self.mysql_port),
            arrow_port=int(self.arrow_port),
            user=self.mysql_user,
            password=self.mysql_password,
        )

    def connect_trino(self):
        trino_dict = {
            "host": self.trino_host,
            "port": self.trino_port,
            "user": self.trino_user,
        }
        self.trino_lib.connect(trino_dict)

    def connect_spark(self):
        spark_dict = {"host": self.spark_host, "port": self.spark_port, "user": self.spark_user}
        self.spark_lib.connect(spark_dict)

    def connect_hive(self):
        hive_dict = {"host": self.hive_host, "port": self.hive_port, "user": self.hive_user}
        self.hive_lib.connect(hive_dict)

    def close_starrocks(self):
        self.mysql_lib.close()
        self.mysql_prepared_stmt_lib.close()

    def close_trino(self):
        self.trino_lib.close()

    def close_spark(self):
        self.spark_lib.close()

    def close_hive(self):
        self.hive_lib.close()

    # ------------------------------------------------------------------
    # observer: run a statement on an observer FE
    # ------------------------------------------------------------------
    def list_frontends(self) -> List[Dict]:
        """Every FE SHOW FRONTENDS lists, alive or not: name, host, query port, role, alive."""
        res = self.execute_sql("show frontends;", ori=True)
        tools.assert_true(res["status"], "SHOW FRONTENDS failed: %s" % str(res["msg"]))
        idx = {col[0]: i for i, col in enumerate(res["desc"])}
        for col in ("Name", "IP", "QueryPort", "Role", "Alive"):
            tools.assert_in(col, idx, "SHOW FRONTENDS has no %s column" % col)
        return [
            {
                "name": str(row[idx["Name"]]),
                "host": str(row[idx["IP"]]),
                "port": str(row[idx["QueryPort"]]),
                "role": str(row[idx["Role"]]),
                "alive": str(row[idx["Alive"]]).lower() == "true",
            }
            for row in res["result"]
        ]

    @staticmethod
    def _resolve_host(host):
        try:
            return socket.gethostbyname(host)
        except OSError:
            return host

    def _same_address(self, fe, other) -> bool:
        """Whether two SHOW FRONTENDS rows give the same query address."""
        return str(fe["port"]) == str(other["port"]) and \
            self._resolve_host(fe["host"]) == self._resolve_host(other["host"])

    def _frontend_of_case(self, frontends) -> Dict:
        """The SHOW FRONTENDS row of the FE the case's own connection is on.

        Asked on the connection itself, not matched by the [cluster] address: an address can reach
        another FE than the one registered under it (a VIP, a proxy, a stale DNS name). An Arrow Flight
        case asks over a MySQL connection to the same address.
        """
        if self.mysql_lib is self.starrocks_sql_lib:
            return self._frontend_of_connection(self.mysql_lib, frontends)
        probe = MysqlLib()
        probe.connect({"host": self.mysql_host, "port": self.mysql_port, "user": self.mysql_user,
                       "password": self.mysql_password})
        try:
            return self._frontend_of_connection(probe, frontends)
        finally:
            probe.close()

    def connect_observer(self):
        """Open the connection observer: statements run on; one per case, closed in tearDown.

        The FE is an alive observer other than the one the case's connection is on. A cluster whose other
        observers are all down fails the case, and so does one whose only observer is the case's own FE.
        Once connected, the FE the connection actually landed on is checked the same way, so a wrong pick
        fails the case instead of passing on a read that never left the leader or the case's own FE.

        With no observer to reach (one FE, a leader with followers only, or observers that SHOW FRONTENDS
        gives the case FE's address), the statements run on the case's own FE: the case and its R file are
        still checked, nothing across FEs is, and the log says so.
        """
        if self.observer_lib is not None:
            return

        frontends = self.list_frontends()
        mine = self._frontend_of_case(frontends)
        others = [fe for fe in frontends if fe["name"] != mine["name"]]
        observers = [fe for fe in others if fe["role"] == "OBSERVER"]
        tools.assert_true(len(observers) > 0 or mine["role"] != "OBSERVER", "observer: the case's own FE %s is the "
                          "only observer, a read there checks nothing across FEs; point [cluster] at the leader: %s"
                          % (mine["name"], frontends))
        # SHOW FRONTENDS gives every FE on the leader's host the leader's query port: such an FE
        # cannot be reached at the address its row gives.
        reachable = [fe for fe in observers if not self._same_address(fe, mine)]
        if not reachable:
            landed = self._open_observer(self.mysql_host, self.mysql_port, frontends, mine, own=True)
            why = "the cluster has one FE" if not others else "the cluster has no observer" if not observers else \
                "every observer SHOW FRONTENDS lists looks like %s:%s" % (mine["host"], mine["port"])
            self_print("[OBSERVER] none: %s; observer: statements run on the case's own FE %s (%s) and check "
                       "nothing across FEs" % (why, landed["name"], landed["role"]),
                       color=ColorEnum.YELLOW, logout=True)
            return

        alive = [fe for fe in reachable if fe["alive"]]
        tools.assert_true(len(alive) > 0, "observer: no observer other than %s (the case's FE) is alive: %s"
                          % (mine["name"], observers))
        target = min(alive, key=lambda fe: (fe["host"], int(fe["port"])))
        landed = self._open_observer(target["host"], target["port"], frontends, mine, own=False)
        self_print("[OBSERVER] %s:%s (%s, %s); the case is on %s (%s)"
                   % (landed["host"], landed["port"], landed["role"], landed["name"], mine["name"], mine["role"]),
                   color=ColorEnum.CYAN, logout=True)

    def _open_observer(self, host, port, frontends, mine, own) -> Dict:
        """Connect observer: to host:port and return the SHOW FRONTENDS row of the FE it landed on.

        The FE must be the case's own if `own`, else an observer that is not the case's own. The
        connection then keeps its reads there: a non-leader forwards a query to the leader when
        follower_query_forward_mode is 'leader' (it can be set globally) or when its replay lags behind
        (GlobalStateMgr.canRead), and the read would pass without running on the FE it is meant for.
        """
        lib = MysqlLib()
        lib.connect({"host": host, "port": port, "user": self.mysql_user, "password": self.mysql_password})
        try:
            landed = self._frontend_of_connection(lib, frontends)
            if own:
                tools.assert_true(landed["name"] == mine["name"], "observer: the connection to %s:%s, the "
                                  "case's own FE %s, landed on %s" % (host, port, mine["name"], landed["name"]))
            else:
                tools.assert_true(landed["role"] == "OBSERVER", "observer: the connection to %s:%s landed on "
                                  "%s, a %s" % (host, port, landed["name"], landed["role"]))
                tools.assert_true(landed["name"] != mine["name"], "observer: the connection to %s:%s landed "
                                  "on the case's own FE %s" % (host, port, landed["name"]))
            for variable in DEFAULT_SESSION_VARIABLES:
                self.execute_sql("SET %s" % variable, lib=lib)
            res = self.execute_sql("SET %s = 'follower'" % FOLLOWER_QUERY_FORWARD_MODE, lib=lib)
            tools.assert_true(res["status"], "observer: cannot keep reads on %s: %s"
                              % (landed["name"], str(res["msg"])))
        except Exception:
            lib.close()
            raise
        self.observer_lib, self.observer_endpoint, self._observer_session = lib, landed, None
        return landed

    def run_case_cleanup(self, statements):
        """Run a case's CLEANUP statements, each on its own; an error is logged, not raised."""
        for stmt in statements or []:
            try:
                self.execute_single_statement(stmt, -1, False)
            except Exception as e:
                log.warning(f"cleanup stmt error: {e}")

    def _frontend_of_connection(self, lib, frontends) -> Dict:
        """The SHOW FRONTENDS row of the FE a connection is on, found by its id in SHOW PROCESSLIST.

        SHOW PROCESSLIST runs on the connection's own FE, lists every FE's connections and names the FE
        of each; SHOW FRONTENDS itself is forwarded to the leader, so it cannot tell.
        """
        res = self.execute_sql("select connection_id()", ori=True, lib=lib)
        tools.assert_true(res["status"], "observer: select connection_id() failed: %s" % str(res["msg"]))
        conn_id = str(res["result"][0][0])
        res = self.execute_sql("show processlist", ori=True, lib=lib)
        tools.assert_true(res["status"], "observer: SHOW PROCESSLIST failed: %s" % str(res["msg"]))
        idx = {col[0]: i for i, col in enumerate(res["desc"])}
        for col in ("ServerName", "Id", "Info"):
            tools.assert_in(col, idx, "SHOW PROCESSLIST has no %s column" % col)
        rows = [row for row in res["result"] if str(row[idx["Id"]]) == conn_id]
        if len({str(row[idx["ServerName"]]) for row in rows}) > 1:
            # Versions that do not put the FE id into the connection id reuse ids across FEs.
            rows = [row for row in rows if str(row[idx["Info"]]).strip().lower().startswith("show processlist")]
        names = {str(row[idx["ServerName"]]) for row in rows}
        tools.assert_equal(len(names), 1, "observer: cannot tell which FE connection %s is on, SHOW PROCESSLIST "
                           "rows with its id: %s" % (conn_id, rows))
        name = names.pop()
        landed = [fe for fe in frontends if fe["name"] == name]
        tools.assert_true(len(landed) == 1, "observer: SHOW FRONTENDS does not list %s, the FE connection %s is "
                          "on: %s" % (name, conn_id, frontends))
        return landed[0]

    def close_observer(self):
        if self.observer_lib is not None:
            self.observer_lib.close()
        self.observer_lib, self.observer_endpoint, self._observer_session = None, None, None

    def observer_execute_sql(self, sql):
        """Run sql on the other FE, in the catalog and database the case's connection is in.

        No SYNC: a change the statement returned for must be visible on every FE. A case that needs
        the other FE to replay metadata first (CREATE CATALOG, internal tables) writes `observer: sync;`.

        The case's catalog and database are read again only after a statement that may have switched
        them (see observer_session_changed), not before every statement: a read meant to catch a stale
        cache has to follow the change at once, without a round trip in between.
        """
        self.connect_observer()
        if sql.strip().rstrip(";").strip().lower() == "sync":
            # Needs no catalog, and must not wait for one: it is what lets the other FE see a new catalog.
            return self.execute_sql(sql, lib=self.observer_lib)
        if self._observer_session is None:
            current = self.execute_sql("select catalog(), database()", ori=True)
            tools.assert_true(current["status"], "observer: cannot read the current catalog: %s"
                              % str(current["msg"]))
            catalog, db = current["result"][0]
            for stmt in ["set catalog `%s`" % catalog] + (["use `%s`" % db] if db else []):
                res = self.execute_sql(stmt, lib=self.observer_lib)
                tools.assert_true(res["status"], "observer: %s failed: %s" % (stmt, str(res["msg"])))
            self._observer_session = (catalog, db)
        return self.execute_sql(sql, lib=self.observer_lib)

    def kill_statement_on_observer(self, statement, kill):
        """Run `statement` on a connection of its own to the observer, kill it from there, and tell what is left.

        `kill` is KILL CONNECTION or KILL QUERY. The KILL is sent once the leader runs the statement; the leader
        lists it under the id of the connection it was forwarded from. The case must be on the leader.
        """
        self.connect_observer()
        endpoint = self.observer_lib.connector
        victim = _mysql.connect(host=endpoint.host, port=endpoint.port, user=self.mysql_user,
                                passwd=self.mysql_password, connect_timeout=10, read_timeout=120)
        try:
            victim_id = str(victim.thread_id())
            outcome = []

            def run():
                try:
                    with victim.cursor() as cursor:
                        cursor.execute(statement)
                    outcome.append("finished")
                except Exception as e:
                    log.info("killed statement: %s" % e)
                    outcome.append("failed")

            def on_leader(running=False):
                # An INSERT leaves current_queries for a moment between its planning entry and the entry of its
                # coordinator; RUNNING is the state of the latter.
                res = self.execute_sql("show proc '/current_queries'", ori=True)
                tools.assert_true(res["status"], "cannot list the queries of the leader: %s" % str(res["msg"]))
                names = [col[0] for col in res["desc"]]
                conn_idx, state_idx = names.index("ConnectionId"), names.index("ExecState")
                return any(str(row[conn_idx]) == victim_id and (not running or row[state_idx] == "RUNNING")
                           for row in res["result"])

            def on_observer():
                res = self.execute_sql("show processlist", ori=True, lib=self.observer_lib)
                tools.assert_true(res["status"], "cannot list the connections: %s" % str(res["msg"]))
                idx = [col[0] for col in res["desc"]].index("Id")
                return any(str(row[idx]) == victim_id for row in res["result"])

            def wait_until(condition, seconds):
                # Return what was seen last: asking again may land in that moment and contradict it.
                deadline = time.time() + seconds
                while True:
                    if condition():
                        return True
                    if time.time() >= deadline:
                        return False
                    time.sleep(0.2)

            thread = threading.Thread(target=run, daemon=True)
            thread.start()
            tools.assert_true(wait_until(lambda: on_leader(running=True), 60),
                              "the leader does not run the statement: %s" % outcome)

            res = self.observer_execute_sql("%s %s" % (kill, victim_id))
            tools.assert_true(res["status"], "%s failed: %s" % (kill, str(res["msg"])))
            cancelled = wait_until(lambda: not on_leader(), 30)
            thread.join(30)
            tools.assert_false(thread.is_alive(), "the client still waits for the killed statement")
            if kill.upper() == "KILL CONNECTION":
                wait_until(lambda: not on_observer(), 10)
            listed = on_observer()
            try:
                with victim.cursor() as cursor:
                    cursor.execute("select 1")
                usable = True
            except _mysql.err.Error:
                usable = False
            return "statement: %s, on the leader: %s, connection: %s, %s" % (
                outcome[0], "cancelled" if cancelled else "running", "listed" if listed else "gone",
                "usable" if usable else "closed")
        finally:
            if victim.open:
                victim.close()

    def observer_session_changed(self, statement):
        """Note that a statement run on the case's connection may have switched its catalog or database."""
        if re.match(r"\s*(use\s|set\s+catalog\b)", statement, re.IGNORECASE):
            self._observer_session = None

    def create_database(self, database_name, tolerate_exist=False):
        """
        create starrocks database if tolerate exist
        """
        if tolerate_exist:
            sql = "create database if not exists %s" % database_name
        else:
            sql = "create database %s" % database_name
        return self.execute_sql(sql)

    def use_database(self, db_name):
        return self.execute_sql("use %s" % db_name)

    def create_catalog(self, catalog_name, properties):
        """Create an external catalog from a properties dict.

        The dict mirrors the SQL ``PROPERTIES (...)`` block and is the only way
        a case creates a catalog. ``${storage_props}`` is appended unless the
        case passes its own credentials (any ``aws.*`` or ``fs.oss.*`` key), so
        a catalog that does not want the test backend's credentials must pass
        the properties it needs itself.

        An Iceberg catalog on a Hive metastore also gets a ``warehouse`` under
        ``${storage_root}``, so a database created without a ``location`` lands
        on the test backend instead of the metastore's own default warehouse.
        tearDown removes that warehouse. Without a configured backend, as in the PR
        pipeline, the metastore's default is kept: the case does not name
        ``${storage_root}``, so it is still selected.
        """
        merged = dict(properties)
        if self._storage_configured():
            merged = storage_config.with_default_warehouse(catalog_name, properties, self.storage_root)
        body = ",\n  ".join('"%s" = "%s"' % (key, value) for key, value in merged.items())
        has_credentials = any(key.lower().startswith(("aws.", "fs.oss.")) for key in merged)
        if not has_credentials:
            body += ",\n  " + self.storage_props
        sql = "create external catalog %s properties (\n  %s\n)" % (catalog_name, body)
        res = self.execute_sql(sql)
        tools.assert_true(res["status"], "create catalog failed: %s" % res.get("msg"))
        # Only once the catalog exists: a failed create may have hit another case's catalog of the same name.
        if "warehouse" in merged and "warehouse" not in properties:
            self.default_warehouses.append(merged["warehouse"])

    def _storage_configured(self):
        """Whether ``${storage_root}`` names a real place: the PR pipeline leaves [env.oss] empty."""
        return self.object_store_type != "oss" or bool(self.component_status.get("oss", {}).get("status"))

    def create_hive_database(self, database_name):
        """Create a database in a Hive catalog, on the test backend when there is one.

        A Hive catalog has no ``warehouse`` property, so the database gets a
        ``location`` under ``${storage_root}``, which tearDown removes. Without a
        configured backend it lands in the metastore's default warehouse; a case that
        wrote the location itself would be skipped there. The name must contain a
        uuid, because it names the location.
        """
        sql = "create database %s" % database_name
        location = None
        if self._storage_configured():
            location = "%s/sqltest_warehouse/%s" % (self.storage_root, database_name.replace("`", "").split(".")[-1])
            sql += ' properties ("location" = "%s")' % location
        res = self.execute_sql(sql)
        tools.assert_true(res["status"], "create database failed: %s" % res.get("msg"))
        if location:
            self.default_warehouses.append(location)

    def remove_default_warehouses(self):
        """Remove what the case left in the warehouses assigned to it; a failure is only logged."""
        while self.default_warehouses:
            # The trailing slash keeps a catalog whose name merely starts with this one out of the prefix.
            target = shlex.quote(self.default_warehouses.pop() + "/")
            try:
                code, output = self.execute_shell("%s rm -rf %s" % (self.storage_cli, target))
                if code != 0:
                    log.warning("remove warehouse %s error: %s" % (target, output))
            except Exception as e:
                log.warning("remove warehouse %s error: %s" % (target, e))

    def require_object_storage_fixture(self, *locations):
        """Skip a case whose preloaded fixture lives on an unconfigured store.

        Component filtering only sees the ``${...}`` variables a case spells
        out, so a case that passes an OSS fixture through a helper would run
        with empty OSS settings and fail in the metastore instead of skipping.
        """
        oss_ready = all(getattr(self, key, "") for key in ("oss_bucket", "oss_ak", "oss_sk", "oss_endpoint"))
        for location in locations:
            location = str(location)
            if location.startswith("oss://") and not (oss_ready and self.object_store_type == "oss"):
                raise SkipTest("fixture %s requires the CI object store" % location)
            if location.startswith("s3://") and not oss_ready:
                raise SkipTest("fixture %s requires object storage settings" % location)

    def assert_files_view_masks_credentials(self, view_name):
        """Assert SHOW CREATE VIEW masks the backend credentials.

        An object-store view carries ``aws.s3.access_key``/``secret_key``; FE
        prints both masked (``***``). A local view stores neither key, so the
        local branch asserts the keys are absent instead.
        """
        res = self.execute_sql("show create view %s" % view_name)
        tools.assert_true(res["status"], "show create view failed: %s" % res.get("msg"))
        # execute_sql() already joins the rows into one newline-separated text.
        text = str(res["result"])
        for key, value in (("aws.s3.access_key", getattr(self, "oss_ak", "")),
                           ("aws.s3.secret_key", getattr(self, "oss_sk", ""))):
            if self.object_store_type == "local":
                tools.assert_false(key in text, "local view definition contains %s" % key)
                continue
            masked = r'"%s"\s*=\s*\*\*\*' % re.escape(key)
            tools.assert_true(re.search(masked, text) is not None,
                              "view definition does not mask %s" % key)
            if value and not value.startswith("${"):
                tools.assert_false(value in text, "view definition exposes %s" % key)

    def create_paimon_ddl_catalog(self, catalog_name, warehouse_id, catalog_type="filesystem"):
        """Create an isolated Paimon catalog; catalogs in one case share the warehouse."""
        # For CLEANUP blocks that name the warehouse as ${paimon_ddl_warehouse_id}.
        self.paimon_ddl_warehouse_id = warehouse_id
        properties = {"type": "paimon", "paimon.catalog.type": catalog_type}
        if catalog_type == "hive":
            metastore_uris = getattr(self, "hive_metastore_uris", "")
            if not metastore_uris:
                raise SkipTest("Paimon HMS tests require hive_metastore_uris")
            properties["hive.metastore.uris"] = metastore_uris
            properties["paimon.option.lock.enabled"] = "true"
        local_root = getattr(self, "paimon_ddl_local_warehouse_root", "")
        if local_root:
            warehouse = os.path.join(local_root, warehouse_id)
            os.makedirs(warehouse, exist_ok=True)
            properties["paimon.catalog.warehouse"] = "file://" + warehouse
        else:
            warehouse_root = getattr(self, "paimon_ddl_warehouse_root", "") or (
                "%s/ci_catalog_test_data/paimon/tmp" % self.storage_root.rstrip("/"))
            properties["paimon.catalog.warehouse"] = "%s/%s" % (warehouse_root.rstrip("/"), warehouse_id)
        self.create_catalog(catalog_name, properties)

    def skip_on_centos_be(self):
        """Skip cases whose native dependency is omitted on CentOS 7 BE/CN builds (e.g. Paimon Lumina)."""
        endpoints = []
        for sql in ("show backends;", "show compute nodes;"):
            res = self.execute_sql(sql, ori=True)
            tools.assert_true(res["status"], res["msg"])
            cols = {col[0]: idx for idx, col in enumerate(res["desc"])}
            ip_idx = cols.get("IP", cols.get("Host", 1))
            port_idx = cols.get("HttpPort", 4)
            alive_idx = cols.get("Alive")
            for row in res["result"]:
                if alive_idx is not None and str(row[alive_idx]).lower() != "true":
                    continue
                endpoints.append((row[ip_idx], row[port_idx]))
        tools.assert_true(len(endpoints) > 0, "no alive backends or compute nodes found")
        for host, port in dict.fromkeys(endpoints):
            page = self.get_http_request(f"http://{host}:{port}/", params={"raw": "1"})
            if re.search(r"Build distributor id:\s*centos\b", page, re.IGNORECASE):
                raise SkipTest("Skipped on CentOS BE/CN build")

    def assert_paimon_global_index_trace(self, query, required, forbidden):
        """Check positive and negative Global Index evidence from one planning run."""
        if isinstance(required, str) or isinstance(forbidden, str) or not required:
            raise ValueError("required must be a nonempty list; forbidden must be a list")
        result = self.execute_sql("TRACE VALUES EXTERNAL " + query, True)
        if not result["status"]:
            raise AssertionError("Paimon Global Index trace failed: %s" % result.get("msg"))
        trace = "\n".join(str(value) for row in result["result"] for value in row)
        if "PLAN NOT AVAILABLE" in trace:
            raise AssertionError("Paimon Global Index planning failed:\n" + trace)
        normalized = re.sub(r"\s*:\s*", ":", trace)
        for expected in required:
            if re.sub(r"\s*:\s*", ":", expected) not in normalized:
                raise AssertionError("missing Global Index evidence %s:\n%s" % (expected, trace))
        for unexpected in forbidden:
            if re.sub(r"\s*:\s*", ":", unexpected) in normalized:
                raise AssertionError("unexpected Global Index evidence %s:\n%s" % (unexpected, trace))

    def assert_paimon_reader(self, query, table, expected):
        """Assert one reader and reject empty scans or mixed routes."""
        self.assert_paimon_readers(query, table, expected)

    def assert_paimon_readers(self, query, table, expected, reasons=""):
        """Assert the complete reader set and optional positive selection-reason counters."""
        counters = {"native": "paimonNativeReaderReadNum", "jni": "jniReaderReadNum",
                    "starrocks": "starRocksNativeReaderReadNum"}
        readers = {reader.strip() for reader in expected.split(",")}
        if not readers or not readers <= counters.keys():
            raise ValueError("expected readers must be native, jni, or starrocks")
        result = self.execute_sql("TRACE VALUES EXTERNAL " + query, True)
        if not result["status"]:
            raise AssertionError("Paimon reader trace failed: %s" % result.get("msg"))
        trace = "\n".join(str(value) for row in result["result"] for value in row)
        prefix = "Paimon.metadata.reader.%s." % table
        for reader, counter in counters.items():
            values = re.findall(re.escape(prefix + counter) + r"\s*:\s*(\d+)", trace)
            if not values or any((int(value) > 0) != (reader in readers) for value in values):
                raise AssertionError("expected %s readers for %s; trace:\n%s" % (expected, table, trace))
        for reason in filter(None, (item.strip() for item in reasons.split(","))):
            values = re.findall(re.escape(prefix + "selectionReason." + reason) + r"\s*:\s*(\d+)", trace)
            if not values or any(int(value) <= 0 for value in values):
                raise AssertionError("expected %s reason for %s; trace:\n%s" % (reason, table, trace))

    def assert_paimon_native_profile(self, query):
        """Verify an executed paimon-cpp scan, using the existing BE profile section."""
        settings = self.execute_sql("SELECT @@enable_profile, @@enable_async_profile", True)
        if not settings["status"]:
            raise AssertionError("cannot read profile settings")
        enabled, asynchronous = settings["result"][0]
        try:
            for sql in ("SET enable_profile = true", "SET enable_async_profile = false", query):
                result = self.execute_sql(sql, True)
                if not result["status"]:
                    raise AssertionError("Paimon profile query failed: %s" % result.get("msg"))
            query_id = self.execute_sql("SELECT last_query_id()", True)["result"][0][0]
            result = self.execute_sql("SELECT get_query_profile('%s')" % query_id, True)
            if not result["status"]:
                raise AssertionError("cannot read Paimon query profile")
            profile = "\n".join(str(value) for row in result["result"] for value in row)
            if not re.search(r"^\s*-\s*PaimonNativeReader:", profile, re.MULTILINE):
                raise AssertionError("executed query %s has no PaimonNativeReader profile section; profile:\n%s"
                                     % (query_id, profile))
        finally:
            self.execute_sql("SET enable_profile = %s" % str(enabled).lower(), True)
            self.execute_sql("SET enable_async_profile = %s" % str(asynchronous).lower(), True)

    def create_database_and_table(self, catalog_name, database_name, table_name, table_sql_path=None,
                                  tolerate_exist=False):
        """
        create database, use database and create table
        Args:
            catalog_name:     catalog
            database_name:    db
            table_name:       table
            table_sql_path:   sql dir
            tolerate_exist:   tolerate if not exists
        """
        if catalog_name is not None:
            set_catalog_res = self.execute_sql("set catalog %s" % catalog_name)
            tools.assert_true(set_catalog_res["status"], "set catalog failed")

        # create database
        create_db_res = self.create_database(database_name, tolerate_exist=tolerate_exist)
        tools.assert_true(create_db_res["status"], "create database failed")

        # use database
        use_res = self.use_database(database_name)
        tools.assert_true(use_res["status"], "use database failed")

        # get sql content
        if table_sql_path:
            sql = self.get_sql_from_file("%s.sql" % table_name, common_sql_path + "/" + table_sql_path)
        else:
            sql = self.get_sql_from_file("%s.sql" % table_name)
        # replace tolerate exists
        check_if_exists = "IF NOT EXISTS"
        if tolerate_exist and check_if_exists not in sql and check_if_exists.lower() not in sql:
            sql.replace("CREATE TABLE", "CREATE TABLE %s " % check_if_exists)

        create_db_res = self.execute_sql(sql)
        tools.assert_true(create_db_res["status"], "create table failed")

    def drop_database(self, database):
        """
        清空集群环境，删除测试库
        """
        sql = "drop database %s" % database
        result = self.execute_sql(sql)
        return result

    def drop_resource(self, resource):
        """
        drop resource
        """
        sql = "drop resource %s" % resource
        result = self.execute_sql(sql, True)
        return result

    def insert_into(self, args_dict):
        """
        insert into table
        """
        self.data_insert_lib.set_table_schema(args_dict)
        sql = self.data_insert_lib.get_insert_schema()
        result = self.execute_sql(sql)
        return result

    @staticmethod
    def get_sql_from_file(file_name, dir_path=common_sql_path):
        """
        get sql from file
        """
        file_path = "%s/%s" % (dir_path, file_name)
        with open(file_path, "r") as f:
            sql = ""
            for line in f.readlines():
                if not line.startswith("--") and not line.startswith("#"):
                    sql = sql + " " + line.strip()
        return sql

    @staticmethod
    def get_common_data_files(path_name, dir_path=common_data_path):
        """
        get files path
        """
        data_path = os.path.join(dir_path, path_name)
        file_list = os.listdir(data_path)
        file_path_list = []
        for file_name in file_list:
            file_path_list.append(os.path.join(data_path, file_name))
        return file_path_list

    def execute_sql(self, sql, ori=False, conn=None, lib: BaseConnectionLib = None):
        """execute query

        `conn` is a raw connection wrapped in the case's protocol; `lib` is a connection lib used as is
        (observer: always talks MySQL, even in an Arrow Flight case).
        """
        try:
            if lib is not None:
                conn: BaseConnectionLib = lib
            elif conn is None:
                conn: BaseConnectionLib = self.mysql_lib
            else:
                conn: BaseConnectionLib = self.mysql_lib.wrapper(conn)

            res = conn.execute(sql)
            if not res.status:
                return {"status": False, "msg": res.msg}
            if ori:
                return {"status": True, "result": res.result, "msg": res.msg, "desc": res.desc}

            result = res.result
            res_log = []
            if isinstance(result, tuple) or isinstance(result, list):
                if len(result) > 0:
                    if isinstance(result[0], tuple):
                        res_log.extend(["\t".join([format_cell(y) for y in x]) for x in result])
                    else:
                        res_log.extend(["\t".join(str(x)) for x in result])
            elif isinstance(result, bytes):
                if res_log != b"":
                    res_log.append(str(result).strip())
            elif result is not None and str(result).strip() != "":
                log.info("execute sql not bytes or tuple")
                res_log.append(str(result).strip())
            else:
                log.info("execute sql empty result")
                raise Exception("execute sql result type unknown")

            return {"status": True, "result": "\n".join(res_log), "msg": res.msg}

        except _mysql.Error as e:
            return {"status": False, "msg": e.args}
        except Exception as e:
            print("unknown error", e)
            raise

    def get_now_db(self, conn=None):
        """execute query"""
        db = None
        try:
            if conn is None:
                conn = self.mysql_lib.connector

            with conn.cursor() as cursor:
                cursor.execute("SELECT DATABASE()")
                result = cursor.fetchall()
                db = result[0][0]

        except _mysql.Error as e:
            print("Get now db with _mysql.Error!", e.args)
        except Exception as e:
            print("Get now db with unknown error!", e)

        return db

    @timeout(
        QUERY_TIMEOUT,
        timeout_exception=AssertionError,
        exception_message=f"Query TimeoutException(TRINO/SPARK/HIVE): {QUERY_TIMEOUT}s!",
    )
    def conn_execute_sql(self, conn, sql):
        try:
            # trino's dbapi cursor is not a context manager
            with contextlib.closing(conn.cursor()) as cursor:
                if sql.endswith(";"):
                    sql = sql[:-1]
                cursor.execute(sql)
                try:
                    result = cursor.fetchall()
                except pyhive.exc.ProgrammingError as e:
                    # Hive DDL succeeds without a result set; preserve other driver errors.
                    if str(e) != "No result set" or cursor.description is not None:
                        raise
                    result = []

                for i in range(len(result)):
                    row = [str(item) for item in result[i]]
                    result[i] = "\t".join(row)

                return {"status": True, "result": "\n".join(result), "msg": "OK"}

        except trino.exceptions.TrinoQueryError as e:
            return {"status": False, "msg": e.message}
        except pyhive.exc.OperationalError as e:
            return {"status": False, "msg": e.args}
        except Exception as e:
            print("unknown error", e)
            raise

    def trino_execute_sql(self, sql):
        """trino execute query"""
        self.connect_trino()
        return self.conn_execute_sql(self.trino_lib.connector, sql)

    def spark_execute_sql(self, sql):
        """spark execute query"""
        self.connect_spark()
        return self.conn_execute_sql(self.spark_lib.connector, sql)

    def hive_execute_sql(self, sql):
        """hive execute query"""
        self.connect_hive()
        return self.conn_execute_sql(self.hive_lib.connector, sql)

    def delete_from(self, args_dict):
        """
        delete from table
        {
            "database_name" : "test_db_name",
            "table_name" : "test_table",
            "partition_desc" : ["p1",  "p2"]
            "table_name" : "test_table",
            "query" : "query sql",
        }
        """
        self.data_delete_lib.set_table_schema(args_dict)
        sql = self.data_delete_lib.get_delete_schema()
        result = self.execute_sql(sql, True)
        return result

    def delete_with_query(self, query, table_name, database_name):
        """
        delete from db with condition
        :param query: query conditionL
        :param table_name: table
        :param database_name: db
        :return: delete result
        """
        args = {"table_name": table_name, "database_name": database_name, "query": query}
        return self.delete_from(args)

    def treatment_record_res(self, sql, sql_res, res_container: list = None, sort_rows: bool = False):
        """
        Record one statement's result into the R file under construction.

        `sort_rows` is set for a statement that carried [UNORDERED]. Recording writes the rows in
        the order the server returned them, so re-recording a statement whose row order is not
        fixed produces a diff that says nothing -- and says it in the middle of the diff that
        does. Sorting the lines makes the recording reproducible for exactly the statements that
        have declared their row order is not part of what they assert.

        The sort is applied to the assembled lines rather than inside one of the branches below,
        because an ordinary query does not arrive here as rows at all: execute_sql is called
        without `ori`, so it has already joined the rows into a single newline-delimited string
        and the tuple branch is not the one that runs. Only the callers that ask for the original
        result -- and the non-SQL recorders -- see a tuple.

        Nothing else is sorted. An untagged statement is only unordered by default, not by
        anyone's decision, so canonicalising it would rewrite row orders no one has looked at. A
        failed statement is not sorted either; there is one line and it is not a row.
        """

        res_container = res_container if res_container is not None else self.res_log

        if any(re.match(condition, sql) is not None for condition in skip.skip_res_cmd):
            return

        res_container.append(RESULT_FLAG)
        if not sql_res["status"]:
            res_container.append("E: %s" % str(sql_res["msg"]))
        else:
            # msg info no need to be checked
            sql_res = sql_res["result"] if "result" in sql_res else ""
            recorded = []
            if isinstance(sql_res, tuple):
                if len(sql_res) > 0:
                    if isinstance(sql_res[0], tuple):
                        recorded = ["\t".join([format_cell(y) for y in x]) for x in sql_res]
                    else:
                        recorded = ["\t".join(str(x)) for x in sql_res]
            elif isinstance(sql_res, bytes):
                if sql_res != b"":
                    recorded = [str(sql_res).strip()]
            elif sql_res is not None and str(sql_res).strip() != "":
                recorded = [str(sql_res)]
            else:
                log.info("SQL result: %s" % sql_res)

            if sort_rows and recorded:
                # One entry may hold every row, newline joined, so split before sorting and put it
                # back the way it came -- the R file is written from these entries verbatim.
                lines = sorted(line for entry in recorded for line in entry.split("\n"))
                recorded = ["\n".join(lines)] if len(recorded) == 1 else lines
            res_container.extend(recorded)

        res_container.append(RESULT_END_FLAT)

    def record_shell_res(self, shell_cmd, shell_res, record_container: list = None):
        """
        record shell res
        :param shell_cmd: command
        :param shell_res: shell result
        :param record_container: record container
        """

        record_container = record_container if record_container is not None else self.res_log

        if any(re.match(condition, shell_cmd) is not None for condition in skip.skip_res_cmd):
            return

        record_container.append(RESULT_FLAG)
        # return code
        record_container.append(str(shell_res[0]))

        if shell_cmd.endswith("_stream_load"):
            self_print(shell_res[1])
            record_container.append(
                json.dumps(
                    {"Status": json.loads(shell_res[1])["Status"], "Message": json.loads(shell_res[1])["Message"]},
                    indent="    ",
                )
            )
        else:
            record_container.append("%s" % shell_res[1])

        record_container.append(RESULT_END_FLAT)

    def record_function_res(self, function, func_res, result_container: list = None):
        """
        record function res
        :param function: function and args
        :param func_res: function result
        :param result_container: result container
        """

        result_container = result_container if result_container is not None else self.res_log

        if any(re.match(condition, function) is not None for condition in skip.skip_res_cmd):
            return

        result_container.append(RESULT_FLAG)
        result_container.append(str(func_res))
        result_container.append(RESULT_END_FLAT)

    @staticmethod
    def execute_shell(shell_cmd: str):
        """execute shell"""
        shell_cmd = shell_cmd.replace("curl", "curl -sS")
        log.info("shell cmd: %s" % shell_cmd)

        cmd_res = subprocess.run(
            shell_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            encoding="utf-8",
            timeout=120,
            shell=True,
            env=dict(os.environ, **STORAGE_ENV),
        )

        log.info("shell result: code: %s, stdout: %s" % (cmd_res.returncode, cmd_res.stdout))
        return [
            cmd_res.returncode,
            cmd_res.stdout.rstrip("\n") if cmd_res.returncode == 0 else cmd_res.stderr.rstrip("\n"),
        ]

    def meta_sync(self):
        return self.execute_sql("sync", True)

    def replace(self, cmd):
        """replace ${**} with self attrs"""
        match_words = re.compile("\\${([a-zA-Z0-9._-]+)}").findall(cmd)
        for match_word in match_words:
            cmd = cmd.replace("${%s}" % match_word, self.__getattribute__(match_word))

        return cmd

    def analyse_var(self, cmd, unfold=True, thread_key: str = None):
        """
        analyse sql/function/shell, return variable name if marked to set
        """
        var = None

        regex = re.compile("[a-zA-Z0-9_-]+=")
        if regex.match(cmd):
            # set variable
            var = regex.match(cmd).group()
            cmd = cmd[len(var) :]
            var = var[:-1]

        match_words: list = re.compile("\\${([^}]*)}").findall(cmd)

        # replace thread variable dynamically
        if thread_key:
            tools.assert_in(thread_key, self.thread_var, f"Thread{thread_key} var dict is not found!")

            for each_word in copy.copy(match_words):
                # each_word type: xyz | xyz[*]...
                # each_word: db[0]  match_keywords: [ db ] each_keyword: db
                match_keywords: list = re.compile(r"^([a-zA-Z][a-zA-Z0-9_\-]*)").findall(cmd)
                tools.eq_(1, len(match_keywords), f"Var num in {match_keywords} != 1")
                each_keyword = match_keywords[0]

                # only replace the first keywords
                if each_keyword in self.thread_var[thread_key]:
                    each_keyword_value = each_word.replace(
                        each_keyword, f"self.thread_var[{thread_key}][{each_keyword}]"
                    )

                    if unfold:
                        each_keyword_value = str(eval(each_keyword_value))
                    else:
                        pass

                    cmd = cmd.replace(f"${{{each_word}}}", each_keyword_value)
                    log.info(f"Replace {each_keyword} → {each_keyword_value}, {cmd}")

                    match_words.remove(each_word)

        # replace variable dynamically, only replace right of '='
        for each_word in copy.copy(match_words):

            # each_word type: xyz | xyz[*]...
            # each_word: db[0]  match_keywords: [ db ] each_keyword: db
            match_keywords: list = re.compile(r"^([a-zA-Z][a-zA-Z0-9_\-]*)").findall(each_word)
            tools.eq_(1, len(match_keywords), f"Var num in {match_keywords} != 1")
            each_keyword = match_keywords[0]

            if each_keyword in self.__dict__:
                each_keyword_value = each_word.replace(each_keyword, f"self.{each_keyword}")

                if unfold:
                    each_keyword_value = str(eval(each_keyword_value))
                else:
                    pass

                cmd = cmd.replace("${%s}" % each_word, each_keyword_value)
                log.info(f"Replace {each_keyword} → {each_keyword_value}, {cmd}")

                match_words.remove(each_word)

        if len(match_words) > 0:
            error_msg = f"[{self.case_info.name}] Some vars not been resolved yet: %s" % ",".join(match_words)
            self_print(error_msg, color=ColorEnum.YELLOW, bold=True, logout=True)

        return var, cmd

    @staticmethod
    def pretreatment_res(res):
        """
        pretreatment result, more than 1 lines/contains null...
        Args:
            res: execute SQL/SHELL result

        Returns:
            res, result_for_log
        """

        res_for_log = res if len(res) < 1000 else res[:1000] + "..."
        # array pretreatment
        if res.startswith("["):
            # list result
            if "\n" in res:
                # many lines, replace null to None for Python
                res = res.replace("null", "None").replace("NULL", "None").split("\n")
            else:
                # only one line
                log.info("before: %s" % res)
                try:
                    res = ast.literal_eval(res.replace("null", "None"))
                except Exception as e:
                    log.warning("converse array error: %s, %s" % (res, e))

        return res, res_for_log

    def custom_except_hook(self, args: threading.ExceptHookArgs):

        # console exception
        trace_stack = f'{"*" * 50} {args.thread.name} {"*" * 50}\n'
        for ex in traceback.TracebackException(type(args.exc_type), args.exc_value, args.exc_traceback).format():
            trace_stack += str(ex)

        # print(trace_stack, file=sys.stderr, end="")
        self.thread_res[args.thread.name] = trace_stack
        # tools.ok_(False, "Thread exit with exception!")

    def execute_thread(self, exec_id, cmd_list, res_list, ori_cmd_list, record_mode, init_db, conn):

        this_res = []
        self.thread_var[exec_id] = {}
        _t_info = exec_id[: str(exec_id).rindex("-")]
        _t_exec_id = exec_id.split("-")[-1]

        if init_db:
            self_print(f"Init conn's db: {init_db}", color=ColorEnum.CYAN, logout=True)
            self.execute_sql("use %s" % init_db, conn=conn)

        for _cmd_id, _each_cmd in enumerate(cmd_list):
            uncheck = False
            _cmd_id_str = f"Thread-{exec_id}.{_cmd_id}"
            this_res.append(ori_cmd_list[_cmd_id])
            prefix_s_count = len(ori_cmd_list[_cmd_id]) - len(ori_cmd_list[_cmd_id].lstrip())

            # uncheck flag, owns the highest priority
            if _each_cmd.startswith(UNCHECK_FLAG):
                uncheck = True
                _each_cmd = _each_cmd[len(UNCHECK_FLAG) :]

            old_this_res_len = len(this_res)
            actual_res, actual_res_log, var, order = self.execute_single_statement(
                _each_cmd, _cmd_id_str, record_mode and not uncheck, this_res, var_key=exec_id, conn=conn
            )

            if record_mode:
                for new_res_lino in range(old_this_res_len, len(this_res)):
                    # add prefix ' '
                    _old_res = this_res[new_res_lino]
                    if "\n" in _old_res and _old_res.startswith("{") and _old_res.endswith("}"):
                        try:
                            json.loads(_old_res)
                            _tmp_old_json = _old_res.split("\n")
                            for json_line_id in range(len(_tmp_old_json)):
                                _tmp_old_json[json_line_id] = " " * prefix_s_count + _tmp_old_json[json_line_id]
                            this_res[new_res_lino] = "\n".join(_tmp_old_json)
                            continue
                        except Exception:
                            pass
                    this_res[new_res_lino] = " " * prefix_s_count + _old_res

            if not record_mode and not uncheck:
                # check mode only work in validating mode
                # pretreatment expect res
                expect_res = res_list[_cmd_id]
                expect_res_for_log = expect_res if len(expect_res) < 1000 else expect_res[:1000] + "..."

                log.info(f"""[{_cmd_id_str}.result]: \n\t- [exp]: {expect_res_for_log}\n\t- [act]: {actual_res}""")

                # -------------------------------------------
                #               [CHECKER]
                # -------------------------------------------
                self.check(_cmd_id_str, _each_cmd, expect_res, actual_res, order, ori_sql=cmd_list[_cmd_id].lstrip())

        if record_mode and len(this_res) > 0:
            self.thread_res_log.setdefault(_t_info, [])
            self.thread_res_log[_t_info].append(this_res)

    def execute_single_statement(
        self, statement, sql_id, record_mode, res_container: list = None, var_key: str = None, conn: any = None
    ):
        """
        execute single statement and return result
        """
        order = False
        # Distinct from `order`: False covers both "[UNORDERED] was written" and "nothing was
        # written", and only the first one may have its recording sorted.
        unordered = False
        res_container = res_container if res_container is not None else self.res_log

        if statement.startswith(TRINO_FLAG):
            statement = statement[len(TRINO_FLAG) :]
            # analyse var set
            var, statement = self.analyse_var(statement, thread_key=var_key)

            self_print("[TRINO]: %s" % statement)
            log.info("[%s] TRINO: %s" % (sql_id, statement))
            actual_res = self.trino_execute_sql(statement)

            if record_mode:
                self.treatment_record_res(statement, actual_res, res_container)

            actual_res = actual_res["result"] if actual_res["status"] else "E: %s" % str(actual_res["msg"])

            # pretreatment actual res
            actual_res, actual_res_log = self.pretreatment_res(actual_res)

        elif statement.startswith(SPARK_FLAG):
            statement = statement[len(SPARK_FLAG) :]
            # analyse var set
            var, statement = self.analyse_var(statement, thread_key=var_key)

            self_print("[SPARK]: %s" % statement)
            log.info("[%s] SPARK: %s" % (sql_id, statement))
            actual_res = self.spark_execute_sql(statement)

            if record_mode:
                self.treatment_record_res(statement, actual_res, res_container)

            actual_res = actual_res["result"] if actual_res["status"] else "E: %s" % str(actual_res["msg"])

            # pretreatment actual res
            actual_res, actual_res_log = self.pretreatment_res(actual_res)

        elif statement.startswith(HIVE_FLAG):
            statement = statement[len(HIVE_FLAG) :]
            # analyse var set
            var, statement = self.analyse_var(statement, thread_key=var_key)

            self_print("[HIVE]: %s" % statement)
            log.info("[%s] HIVE: %s" % (sql_id, statement))
            actual_res = self.hive_execute_sql(statement)

            if record_mode:
                self.treatment_record_res(statement, actual_res, res_container)

            actual_res = actual_res["result"] if actual_res["status"] else "E: %s" % str(actual_res["msg"])

            # pretreatment actual res
            actual_res, actual_res_log = self.pretreatment_res(actual_res)

        elif statement.startswith(OBSERVER_FLAG):
            # The other FE's connection is per case, threads cannot share it.
            tools.assert_is_none(conn, "observer: is not supported inside CONCURRENCY")
            statement = statement[len(OBSERVER_FLAG) :]
            if statement.startswith(ORDER_FLAG):
                order = True
                statement = statement[len(ORDER_FLAG) :]
            elif statement.startswith(UNORDERED_FLAG):
                unordered = True
                statement = statement[len(UNORDERED_FLAG) :]

            # analyse var set
            var, statement = self.analyse_var(statement, thread_key=var_key)
            self_print("[OBSERVER]: %s" % statement)
            log.info("[%s] OBSERVER: %s" % (sql_id, statement))
            actual_res = self.observer_execute_sql(statement)

            if record_mode:
                self.treatment_record_res(statement, actual_res, res_container, sort_rows=unordered)

            actual_res = actual_res["result"] if actual_res["status"] else "E: %s" % str(actual_res["msg"])

            # pretreatment actual res
            actual_res, actual_res_log = self.pretreatment_res(actual_res)

        # execute command in files
        elif statement.startswith(SHELL_FLAG):
            statement = statement[len(SHELL_FLAG) :]

            # analyse var set
            var, statement = self.analyse_var(statement, thread_key=var_key)
            self_print("[SHELL]: %s" % statement)
            log.info("[%s] SHELL: %s" % (sql_id, statement))
            actual_res = self.execute_shell(statement)

            if record_mode:
                self.record_shell_res(statement, actual_res, res_container)

            actual_res_log = ""

        elif statement.startswith(FUNCTION_FLAG):
            # function invoke
            sql = statement[len(FUNCTION_FLAG) :]

            # analyse var set
            var, sql = self.analyse_var(sql, thread_key=var_key)
            self_print("[FUNCTION]: %s" % sql)
            log.info("[%s] FUNCTION: %s" % (sql_id, sql))
            actual_res = eval("self.%s" % sql)

            if record_mode:
                self.record_function_res(sql, actual_res, res_container)

            actual_res_log = ""
        else:
            # sql
            log.info("[%s] SQL: %s" % (sql_id, statement))

            # order flags. Both are written out, rather than only the one that differs from the
            # default, so that a case says which it meant and the default can be changed without
            # reading every case to find out. [UNORDERED] is the current default, so it does
            # nothing today beyond recording the intent.
            if statement.startswith(ORDER_FLAG):
                order = True
                statement = statement[len(ORDER_FLAG) :]
            elif statement.startswith(UNORDERED_FLAG):
                unordered = True
                statement = statement[len(UNORDERED_FLAG) :]

            # analyse var set
            var, statement = self.analyse_var(statement, thread_key=var_key)

            alter_key = alter_job_key(statement)
            if alter_key is not None:
                self._remember_alter((statement, conn, alter_key))

            actual_res = self.execute_sql(statement, conn=conn)
            if conn is None:
                self.observer_session_changed(statement)
            self_print(statement)

            if record_mode:
                self.treatment_record_res(statement, actual_res, res_container, sort_rows=unordered)

            actual_res = actual_res["result"] if actual_res["status"] else "E: %s" % str(actual_res["msg"])

            # pretreatment actual res
            actual_res, actual_res_log = self.pretreatment_res(actual_res)

        # set variable dynamically
        if var:
            if var_key is None:
                _tmp_log = f"case attr: {var} → {actual_res}"
                log.info(f"Update {_tmp_log}" if var in self.__dict__ else f"New {_tmp_log}")
                self.__setattr__(var, actual_res)
            else:
                # thread variable
                _tmp_log = f"thread({var_key}) attr: {var} → {actual_res}"
                log.info(f"Update {_tmp_log}" if var in self.thread_var[var_key] else f"New {_tmp_log}")

                self.thread_var[var_key][var] = actual_res

        return actual_res, actual_res_log, var, order

    def execute_loop_statement(self, _loop_stat_list, _loop_id, _timeout, _interval):
        """
        execute loop statement
        """
        loop_begin_time = int(time.time())
        retry_count = 0
        loop_check_res = False
        while (time.time() - loop_begin_time) < _timeout:

            self_print(f"→ ROUND: {retry_count}...", color=ColorEnum.MAGENTA, logout=True)
            retry_count += 1

            for each_stat_id, each_statement in enumerate(_loop_stat_list):

                sql_id_str = f"{_loop_id}-{each_stat_id}"

                # uncheck flag, owns the highest priority
                if each_statement.startswith(UNCHECK_FLAG):
                    tools.ok_(False, f"Loop statement does not support UNCHECK flag!")

                # check statement
                if each_statement.startswith(CHECK_FLAG):
                    each_statement = each_statement[len(CHECK_FLAG) :].strip()

                    # analyse var set
                    var, each_statement_new = self.analyse_var(each_statement, unfold=False)

                    try:
                        check_result = eval(each_statement_new)
                    except Exception as e:
                        self_print(f"[LOOP] Exception: {each_statement}, {e}!", ColorEnum.YELLOW, logout=True)
                        for self_k in re.findall(r"self.([0-9a-zA-Z_-]+)", each_statement_new):
                            self_print(
                                f"    ▶ {self_k}: %s" % eval(f"self.{self_k}") if self_k in self.__dict__ else ""
                            )
                        loop_check_res = False
                        break

                    if check_result is True:
                        self_print(f"[LOOP CHECK] SUCCESS: {each_statement}!", color=ColorEnum.GREEN, logout=True)
                        loop_check_res = True
                    else:
                        self_print(
                            f"[LOOP CHECK] FAILURE: {each_statement}, result: {check_result}!",
                            color=ColorEnum.YELLOW,
                            logout=True,
                        )
                        # print variables in each_statement_new
                        for self_k in re.findall(r"self.([0-9a-zA-Z_-]+)", each_statement_new):
                            self_print(
                                f"    ▶ {self_k}: %s" % eval(f"self.{self_k}") if self_k in self.__dict__ else ""
                            )
                        loop_check_res = False
                        break

                else:
                    # normal statement, loop statement no need to record the result
                    actual_res, actual_res_log, var, _ = self.execute_single_statement(
                        each_statement, each_stat_id, False
                    )
                    log.info("[%s.result]: %s" % (sql_id_str, actual_res))

            if loop_check_res:
                break

            time.sleep(_interval)

        return loop_check_res

    @staticmethod
    def check(sql_id, sql, exp, act, order=False, ori_sql=None):
        """check sql result"""
        skip_if_plugin_download_failed(sql, act)
        # judge if it needs to check
        if exp == "":
            if sql.startswith(SHELL_FLAG):
                # SHELL check
                log.info("[%s.check] only check with no Error" % sql_id)
                tools.assert_equal(0, act[0], "shell %s error: %s" % (sql, act))
            elif not sql.startswith(FUNCTION_FLAG):
                # Explicit empty result block: verify no error and result is empty
                log.info("[%s.check] check no Error and empty result" % sql_id)
                tools.assert_false(str(act).startswith("E: "), "sql result not match: actual with E(%s)" % str(act))
                if not any(re.search(c, sql) for c in skip.skip_res_cmd):
                    tools.assert_equal("", act, "sql result not match: expected empty but got (%s)" % str(act))
            else:
                # function call with empty result
                exp = []
            return

        if any(re.search(condition, sql) for condition in skip.skip_res_cmd):
            log.info("[%s.check] skip check" % sql_id)
            return

        tmp_ori_sql = ori_sql[len(UNCHECK_FLAG) :] if ori_sql.startswith(UNCHECK_FLAG) else ori_sql
        if tmp_ori_sql.startswith(SHELL_FLAG):
            tools.assert_equal(
                int(exp.split("\n")[0]),
                act[0],
                f"[SHELL ERROR]\n\t- cmd : {sql}\n\t- code: {act[0]}\n\t- msg : {act[1]}",
            )

            exp_code = exp.split("\n")[0]
            exp_std = "\n".join(exp.split("\n")[1:])
            exp_std_is_json = exp_std.startswith("{")

            act_code = act[0]
            act_std = act[1]
            act_std_is_json = act_std.startswith("{")
            # check json/str match
            tools.assert_equal(exp_std_is_json, act_std_is_json)

            if exp_std_is_json:
                try:
                    exp_std = json.loads(exp_std)
                    act_std = json.loads(act_std)
                    # check all key,values in exp_std
                    tools.assert_true(
                        all(k in act_std and exp_std[k] == act_std[k] for k in exp_std),
                        "shell result json not match, \n[exp]: %s,\n[act]: %s" % (exp_std, act_std),
                    )
                    return

                except Exception as e:
                    log.debug("Try to treat res as json failed!\n:%s" % e)

                # If result can't be treated as json, cmp as str
                if exp_std == act_std:
                    return

                try:
                    tools.assert_true(
                        re.match(exp_std, act_std, flags=re.S),
                        "shell result str|re not match,\n[exp]: %s,\n [act]: %s" % (exp_std, act_std),
                    )
                except Exception as e:
                    log.warning("Try to treat res as regex, failed!\n:%s" % e)

                tools.assert_true(False, "shell result str|re not match,\n[exp]: %s,\n[act]: %s" % (exp_std, act_std))

            else:
                # str
                if exp_std != act_std and not re.match(exp_std, act_std, flags=re.S):
                    tools.assert_true(False, "shell result str not match,\n[exp]: %s\n[act]: %s" % (exp_std, act_std))

        elif tmp_ori_sql.startswith(FUNCTION_FLAG):
            # only support str result
            tools.assert_equal(str(exp), str(act))
        else:
            if exp.startswith(REGEX_FLAG):
                log.info("[check regex]: %s" % exp[len(REGEX_FLAG) :])
                tools.assert_regex(
                    r"%s" % str(act),
                    exp[len(REGEX_FLAG) :],
                    "sql result not match regex:\n- [SQL]: %s\n- [exp]: %s\n- [act]: %s\n---"
                    % (self_print(sql, need_print=False), exp[len(REGEX_FLAG) :], act),
                )
                return

            try:
                if exp.startswith("["):
                    log.info("[check type]: List")
                    # list result
                    if "\n" in exp:
                        # many lines
                        expect_res = exp.replace("null", "None").split("\n")
                    else:
                        # only one line
                        try:
                            expect_res = ast.literal_eval(exp.replace("null", "None"))
                        except Exception as e:
                            log.warning("converse array error: %s, %s" % (exp, e))
                            expect_res = str(exp)

                    tools.assert_equal(type(expect_res), type(act), "exp and act results' type not match")

                    if order:
                        tools.assert_list_equal(
                            expect_res,
                            act,
                            "sql result not match:\n- [SQL]: %s\n- [exp]: %s\n- [act]: %s\n---"
                            % (self_print(sql, need_print=False), expect_res, act),
                        )
                    else:
                        tools.assert_count_equal(
                            expect_res,
                            act,
                            "sql result not match:\n- [SQL]: %s\n- [exp]: %s\n- [act]: %s\n---"
                            % (self_print(sql, need_print=False), expect_res, act),
                        )
                    return
                elif exp.startswith("{") and exp.endswith("}"):
                    log.info("[check type]: DICT")
                    tools.assert_equal(type(exp), type(act), "exp and act results' type not match")
                    # list result
                    tools.assert_dict_equal(
                        json.loads(exp),
                        json.loads(act),
                        "sql result not match:\n- [SQL]: %s\n- [exp]: %s\n- [act]: %s\n---"
                        % (self_print(sql, need_print=False), exp, act),
                    )
                    return
            except Exception as e:
                log.warning("analyse result before check error, %s" % e)

            # check str
            log.info("[check type]: Str")
            tools.assert_equal(type(exp), type(act), "exp and act results' type not match for %s" % sql)

            if exp.startswith("E:") and act.startswith("E:"):
                if "url:" in exp and "url:" in act:
                    # TODO. support url msg check in the future
                    log.info("Both Error msg with url, skip detail check")
                    return
                else:
                    re_match = re.match(r"E: \(\d+, ['\"](.*)['\"]\)", exp)
                    if re_match:
                        exp_part = re_match.group(1)
                        tools.assert_in(exp_part, act)
                        return
                    else:
                        # ERROR msg, regex check
                        tools.assert_equal(act, exp)

            exp = exp.split("\n") if isinstance(exp, str) else exp
            act = act.split("\n") if isinstance(act, str) else act

            if order:
                tools.assert_list_equal(
                    exp,
                    act,
                    "sql result not match:\n- [SQL]: %s\n- [exp]: %s\n- [act]: %s\n---"
                    % (self_print(sql, need_print=False), exp, act),
                )
            else:
                tools.assert_count_equal(
                    exp,
                    act,
                    "sql result not match:\n- [SQL]: %s\n- [exp]: %s\n- [act]: %s\n---"
                    % (self_print(sql, need_print=False), exp, act),
                )

    @staticmethod
    def compress(ori_str, c_round=10):
        """compress str"""
        new_b = ori_str.encode(encoding="utf-8")

        while c_round > 0:
            new_b = bz2.compress(new_b)
            c_round -= 1

        return base64.b64encode(new_b).decode()

    @staticmethod
    def decompress(target_str, c_round=10):
        """decompress str"""
        res_b = base64.b64decode(target_str.encode())

        while c_round > 0:
            res_b = bz2.decompress(res_b)
            c_round -= 1

        return res_b.decode()

    def save_r_into_db(self, test_filepath, case_name, case_log, version):
        """
        save r log into database
        Args:
            test_filepath: t/r path
            case_name:    case name
            case_log:     case log list
            version:      runtime record
        """
        # R file
        test_filepath = test_filepath.replace("/T/", "/R/")
        test_filepath = os.path.abspath(test_filepath).split(self.root_path)[1].lstrip("/")

        # create record table
        try:
            self.create_database_and_table("default_catalog", T_R_DB, T_R_TABLE, "sql_framework", True)
        except AssertionError:
            self_print(f"Failed to create DB/Table to save the results, please check the env!", ColorEnum.RED)
            sys.exit(1)

        # write record into db
        log.info("start insert...")
        # delete old info
        condition = "file='%s' AND log_type='R' AND name='%s' AND version='%s'" % (test_filepath, case_name, version)
        delete_res = self.delete_with_query(condition, T_R_TABLE, T_R_DB)
        tools.assert_true(delete_res["status"], delete_res["msg"])

        new_log = self.compress("\n".join(case_log))

        insert_round = 1
        while len(new_log) > 0:
            current_log = new_log[: min(len(new_log), 65533)]
            new_log = new_log[len(current_log) :]

            arg_dict = {
                "database_name": T_R_DB,
                "table_name": T_R_TABLE,
                "columns": ["file", "log_type", "name", "version", "log", "sequence"],
                "values": [[test_filepath, "R", case_name, version, current_log, insert_round]],
            }

            # write record into db
            insert_res = self.insert_into(arg_dict)
            log.info("insert case sql, round: %s, result: %s" % (insert_round, insert_res))

            if not insert_res["status"]:
                return False

            insert_round += 1

        log.info("end insert...")

        return True

    def save_r_into_file(self, part=False):
        """save r into file from db"""
        self.connect_starrocks()
        exists = self.execute_sql("show databases like '%s'" % T_R_DB, True)
        if exists["status"] and not exists["result"]:
            # The first saved case creates the db: none was saved when every case was skipped.
            # Leave the R files as they are.
            self_print("No case result was recorded, R files are left unchanged", ColorEnum.YELLOW)
            self.close_starrocks()
            return
        use_res = self.use_database(T_R_DB)
        tools.assert_true(use_res["status"], "use db: [%s] error" % T_R_DB)

        self.execute_sql("set group_concat_max_len = 1024000;", True)

        # get records
        query_sql = """
        select file, log_type, name, group_concat(log, ""), group_concat(hex(sequence), ",")
        from (
            select * from %s.%s where version=\"%s\" and log_type="R" order by sequence
        ) a
        group by file, log_type, name;
        """ % (
            T_R_DB,
            T_R_TABLE,
            self.version,
        )
        log.debug(query_sql)

        results = self.execute_sql(query_sql, True)
        tools.assert_true(results["status"], "select from table: [%s] error: %s" % (T_R_TABLE, results))
        results = results["result"]

        self.close_starrocks()

        # key: file_path, values: log[]
        file_dict = {}

        for each_record in results:
            file, log_type, name, case_log, sequence = each_record
            case_log = self.decompress(case_log)
            file_dict.setdefault(file, {})[name] = case_log

        # if part mode, merge the result w
        for file in file_dict.keys():
            logs = file_dict[file]
            file_dict[file] = self.merge_case_info(part, file, logs)

        for file, logs in file_dict.items():
            t_file = file.replace("/R/", "/T/")
            case_names = self._get_case_names(t_file)
            # write into file
            file_path = os.path.join(self.root_path, file)

            if not os.path.exists(os.path.dirname(file_path)):
                os.makedirs(os.path.dirname(file_path))

            lines = list()
            for case_name in case_names:
                lines.append(logs.get(case_name, ""))
                if case_name in logs.keys():
                    logs.pop(case_name)

            if len(logs) > 0:
                log.info("% has case logs not write to R files: %s" % (file, logs))

            with open(file_path, "w") as f:
                f.write("\n".join(lines))

        # drop db
        self.connect_starrocks()
        self.drop_database(T_R_DB)
        self.close_starrocks()

    def merge_case_info(self, part, file, new_log_info: dict):
        """merge case info with ori content"""
        if not part:
            return new_log_info

        ori_log_info: dict = self.get_case_info_from_file(file)

        for k, v in new_log_info.items():
            ori_log_info[k] = v
            # new_log_info.update(ori_log_info)
        return ori_log_info

    def get_case_info_from_file(self, file):
        """case result files"""
        file_path = os.path.join(self.root_path, file)
        info_dict = {}

        if not os.path.exists(file_path):
            # new file, skip
            return info_dict

        with open(file_path, "r") as f:
            content = f.readlines()

        case_name = ""
        case_log = []
        line_id = 0
        while line_id < len(content):
            line = content[line_id]

            if line.startswith(NAME_FLAG):
                # skip first line, else save into dict
                if case_name != "":
                    info_dict[case_name] = "".join(case_log)

                # case first line
                case_name = re.compile("name: ([a-zA-Z0-9_-]+)").findall(line)[0]
                case_log = [line]

            else:
                case_log.append(line)

            line_id += 1

        if case_name != "":
            info_dict[case_name] = "".join(case_log)

        return info_dict

    def _get_case_names(self, t_file):
        file_path = os.path.join(self.root_path, t_file)

        case_names = list()
        if not os.path.exists(file_path):
            return case_names

        with open(file_path, "r") as f:
            contents = f.readlines()

        for line in contents:
            if not line.startswith(NAME_FLAG):
                continue
            case_names.append(re.compile("name: ([a-zA-Z0-9_-]+)").findall(line)[0])
        return case_names

    def show_schema_change_task(self):
        show_sql = "show alter table column"
        return self.execute_sql(show_sql, True)

    @staticmethod
    def TO_JSON(string):
        return json.loads(string)

    def wait_load_finish(self, label, time_out=300):
        times = 0
        load_state = ""
        while times < time_out:
            result = self.execute_sql('show load where label = "' + label + '"', True)
            log.info('show load where label = "' + label + '"')
            log.info(result)
            if len(result["result"]) > 0:
                load_state = result["result"][0][2]
                log.info(load_state)
                if load_state == "CANCELLED":
                    log.info(result)
                    break
                elif load_state == "FINISHED":
                    log.info(result)
                    break
            time.sleep(1)
            times += 1
        tools.assert_true(load_state in ("FINISHED", "CANCELLED"), "wait load finish error, timeout 300s")

    def wait_db_transaction_finish(self, db_name, timeout_sec=30):
        """
        Wait until all transactions in the specified database are finished.
        :param db_name: database name
        :param timeout_sec: timeout in seconds
        """
        times = 0
        interval = 1  # seconds
        max_times = max(1, timeout_sec)
        row_count = -1
        while times < max_times:
            sql = f"show proc '/transactions/{db_name}/running'"
            result = self.execute_sql(sql, True)
            log.info(sql)
            log.info(result)
            # count the number of rows
            if result["status"] and "result" in result:
                row_count = len(result["result"])
            else:
                row_count = -1
            if row_count == 0:
                break
            time.sleep(interval)
            times += 1
        tools.assert_true(
            row_count == 0, f"wait db transaction finish error, timeout {timeout_sec}s, row_count={row_count}"
        )

    def get_running_transaction_count(self, db_name):
        """
        Get the number of running transactions in the specified database.
        :param db_name: database name
        :return: row count as string (for safe variable substitution in sql test framework)
        """
        sql = f"show proc '/transactions/{db_name}/running'"
        result = self.execute_sql(sql, True)
        tools.assert_true(result["status"], f"Failed to execute SQL: {result}")
        row_count = len(result["result"]) if "result" in result and result["result"] is not None else 0
        return str(row_count)

    def get_single_running_transaction_label(self, db_name):
        """
        Get the label of the single running transaction in the specified database.
        Assert there is exactly one running transaction.
        :param db_name: database name
        :return: label string
        """
        sql = f"show proc '/transactions/{db_name}/running'"
        result = self.execute_sql(sql, True)
        tools.assert_true(result["status"], f"Failed to execute SQL: {result}")
        tools.assert_true("result" in result, f"Unexpected SQL result: {result}")
        tools.assert_equal(1, len(result["result"]), f"Expected exactly 1 running transaction, got {len(result['result'])}")
        row = result["result"][0]
        tools.assert_true(len(row) > 1, f"Unexpected show proc row format: {row}")
        return str(row[1])

    def get_table_state(self, db_name, table_name):
        """
        Get table state by executing show proc '/dbs/{db_name}' and finding the row by table_name
        Returns the state of the specified table, or None if table not found
        """
        sql = f"show proc '/dbs/{db_name}'"
        res = self.execute_sql(sql, True)
        tools.assert_true(res["status"], f"Failed to execute show proc '/dbs/{db_name}'")
        
        # Find the row with matching table_name
        # Column order: TableId, TableName, IndexNum, PartitionColumnName, PartitionNum, State, ...
        # TableName is at index 1, State is at index 5
        for row in res["result"]:
            if len(row) > 1 and row[1] == table_name:
                if len(row) > 5:
                    return row[5]  # Return State
                else:
                    log.warning(f"Row for table {table_name} has insufficient columns")
                    return None
        
        log.warning(f"Table {table_name} not found in database {db_name}")
        return None

    def wait_table_state_normal(self, db_name, table_name, timeout_sec=30, deadline=None):
        """
        Block until `table_name` is back in the NORMAL state.

        A table is held for the duration of an alter, and every ALTER TABLE checks that hold
        before anything else (AlterJobExecutor.java:176), so this is what stands between one
        alter finishing and the next being allowed to start.

        Whether the job reaching a terminal state already implies the hold is released depends on
        the alter. SchemaChangeJobV2#onFinished releases the table itself (.java:1065), inside the
        callback that persists JobState.FINISHED, so for a schema change the two are one event.
        RollupJobV2#onFinished does not (.java:813-828): the table is released later, by
        MaterializedViewHandler#onJobDone, and only once this is its last unfinished job. Both
        happen in one pass of runAlterJobV2, so the gap is short, but it is real and documented
        where it opens (MaterializedViewHandler.java:1200):

            ATTN(cmy): there is still a short gap between "job finish" and "table become
            normal", so if user send next alter job right after the "job finish", it may
            encounter "table's state not NORMAL" error.

        `deadline` lets a caller that is already on a clock -- wait_alter_table_finish, which
        spends part of its budget waiting for the job itself -- spend the rest here rather than
        start a second one. Callers that pass nothing keep their own `timeout_sec`.
        """
        if deadline is None:
            deadline = time.monotonic() + timeout_sec
        while True:
            state = self.get_table_state(db_name, table_name)
            if state == "NORMAL":
                return
            tools.assert_true(
                time.monotonic() < deadline,
                "wait table state normal error, %s.%s is %s" % (db_name, table_name, state),
            )
            time.sleep(0.1)

    def show_routine_load(self, routine_load_task_name):
        show_sql = "show routine load for %s" % routine_load_task_name
        return self.execute_sql(show_sql, True)

    def running_load_count(self, db_name, table_name, load_type):
        load_sql = (
            "select count(*) from information_schema.loads where db_name='%s' and table_name='%s' and type='%s' and state not in ('FINISHED','CANCELLED')"
            % (db_name, table_name, load_type)
        )
        res = self.execute_sql(load_sql, True)
        tools.assert_true(res["status"])
        return int(res["result"][0][0])

    def check_routine_load_progress(self, sum_data_count, task_name, db_name, table_name):
        load_finished = False
        count = 0
        while count < 60:
            res = self.show_routine_load(task_name)
            log.info("show routine load, %s" % res)
            tools.assert_true(res["status"])
            progress_dict = eval(res["result"][0][14])
            if "OFFSET_BEGINNING" in list(progress_dict.values()):
                time.sleep(5)
                count += 1
                continue
            for partition in list(progress_dict.keys()):
                if "OFFSET_ZERO" == progress_dict[partition]:
                    del progress_dict[partition]
            # The progress is counted from offset 0. So the actual number of message should +1.
            current_data_count = sum(int(progress_dict[key]) for key in progress_dict) + len(progress_dict.items())
            log.info(current_data_count)
            if current_data_count != sum_data_count:
                time.sleep(5)
            else:
                running_load_count = self.running_load_count(db_name, table_name, "ROUTINE_LOAD")
                if running_load_count == 0:
                    load_finished = True
                    break
                log.info(
                    "routine load running loads %d, db: %s, table: %s, job: %s"
                    % (running_load_count, db_name, table_name, task_name)
                )
                time.sleep(3)
            count += 1
        tools.assert_true(load_finished)

    def check_routine_load_state(self, job_name, expect_state, expect_msg_key_words, timeout_sec):
        times = 0
        state = ""
        msg = ""
        while times < timeout_sec:
            res = self.show_routine_load(job_name)
            log.info("show routine load for %s" % job_name)
            log.info(res)
            tools.assert_true(res["status"])
            state = res["result"][0][7]
            msg = res["result"][0][19]
            if (expect_state == state) and (expect_msg_key_words in msg):
                break
            time.sleep(2)
            times += 2
        tools.assert_equal(expect_state, state, "check routine load state error, timeout %s" % timeout_sec)
        tools.assert_true(expect_msg_key_words in msg, "check routine load msg error, timeout %s" % timeout_sec)

    def check_index_progress(self):
        load_finished = False
        count = 0
        while count < 30:
            res = self.show_schema_change_task()
            tools.assert_true(res["status"], "show schema change task error")
            log.info("show schema result: %s" % res)
            number = 0
            for result in res["result"]:
                if result[9] == "FINISHED":
                    number += 1
                else:
                    continue
            if number == len(res["result"]):
                load_finished = True
                break
            else:
                time.sleep(10)
            count += 1
        tools.assert_true(load_finished, "show bitmap_index timeout")

    def wait_table_rollup_finish(self, check_count=60):
        """
        Block until the rollup submitted just before this call has landed.

        This is wait_alter_table_finish("ROLLUP", 8) written a second time, from before that one
        learned to tell whose job it is looking at, to poll at 100ms, to time out, and to wait for
        the table to be released rather than sleep a flat second and hope. Defer to it instead of
        carrying the old shape alongside the new one.

        `check_count` was a count of one-second polls, so it maps onto the timeout in seconds. All
        12 call sites leave it at the default.

        The delegate returns "" for a SHOW that failed and for one that came back empty alike,
        and None otherwise. Neither reading is survivable for a caller that has just submitted a
        rollup, and the code this replaces did not survive them either -- it indexed the result
        straight away, so a failed query raised KeyError (execute_sql leaves out "result"
        entirely) and an empty one IndexError. Assert rather than let either become a quiet
        success. All 6 recorded results are None and stay None; no green case is on that path,
        since it used to raise there.
        """
        tools.assert_true(
            self.wait_alter_table_finish("ROLLUP", 8, timeout=check_count) is None,
            "no rollup job to wait for: SHOW ALTER TABLE ROLLUP failed or came back empty",
        )

    def wait_materialized_view_finish(self, timeout=60):
        """
        Block until the synchronous materialized view created just before this call is usable.
        See _wait_alter_mv_job, which this and wait_materialized_view_cancel share.
        """
        self._wait_alter_mv_job("FINISHED", timeout)

    def wait_materialized_view_cancel(self, check_count=60):
        """
        Block until the synchronous materialized view created just before this call has been
        rejected, and the table it was on is free again.

        A cancel is a terminal state like any other (AlterJobV2.JobState#isFinalState), so the
        same MaterializedViewHandler#onJobDone runs and the table is released a moment after the
        job reports CANCELLED -- which is what a case doing this twice on one table needs:
        test_inverted_index creates two MVs on t_create_mv_with_match, each expected to be
        refused, and the second CREATE cannot start while the first is still holding the table.

        `check_count` was a count of one-second polls, so it maps onto the timeout in seconds.
        All 4 call sites -- on branch-4.1, branch-4.0 and branch-3.5; main has none -- leave it
        at the default.
        """
        self._wait_alter_mv_job("CANCELLED", check_count)

    def _remember_alter(self, last_alter):
        """
        Keep `last_alter`, (statement, conn, alter_job_key), so the alter wait helpers can submit
        it again, see ALTER_RERUN_MSG. Per thread: the threads of a concurrency block run their
        statements and waits on this same object, each on its own connection.
        """
        self._last_alter_local.value = last_alter

    def _take_last_alter(self):
        """
        Return the alter this thread last remembered, or None, and forget it, so no return path of
        a wait helper leaves it for a later wait to resubmit.
        """
        last_alter = getattr(self._last_alter_local, "value", None)
        self._last_alter_local.value = None
        return last_alter

    def _resubmit_alter(self, stmt, conn, job_id, msg, rerun, table_name, deadline):
        """
        Submit `stmt` again on `conn` after its job `job_id` on `table_name` was cancelled by the
        watershed check, see ALTER_RERUN_MSG.

        The table has to be NORMAL first. A cancelled schema change releases it before reporting
        CANCELLED (LakeTableSchemaChangeJob#removeShadowIndex), but a cancelled rollup or sync MV
        does not: LakeRollupJob#cancelImpl only removes the rollup index and the table is released
        later by MaterializedViewHandler#onJobDone, the same gap wait_table_state_normal explains
        for a finished one.
        """
        res = self.execute_sql("SELECT DATABASE()", True)
        tools.assert_true(res["status"], "select database() failed: %s" % res["msg"])
        self.wait_table_state_normal(res["result"][0][0], table_name, deadline=deadline)
        # wait_table_state_normal returns on NORMAL without looking at the clock, so the deadline
        # may have passed by now; a job submitted after it would outlive the failed case.
        tools.assert_true(
            time.monotonic() < deadline,
            "timed out before resubmitting alter after job %s was cancelled: %s" % (job_id, msg),
        )
        log.info("alter job %s cancelled (%s), resubmit #%d: %s" % (job_id, msg, rerun, stmt))
        res = self.execute_sql(stmt, conn=conn)
        tools.assert_true(res["status"], "resubmit alter failed: %s" % res.get("msg"))

    def _wait_alter_mv_job(self, expect_status, timeout):
        """
        Block until the alter listed by SHOW ALTER MATERIALIZED VIEW reaches `expect_status` and
        the table it was on is free again.

        Two things stand between "the statement returned" and "the next statement may run", and
        the old code covered both by sleeping a second whenever it saw a terminal state -- on top
        of polling once a second, which rounds a sub-second rollup up to two.

        First, the row cannot be attributed. SHOW ALTER MATERIALIZED VIEW resolves to the rollup
        proc dir, so a terminal row is either the job this call should wait for or a leftover from
        an earlier one. JobId separates them: MaterializedViewHandler registers the job inside the
        DDL's own execution path, atomically with its edit log (.java:238-240), so by the time
        this runs the job is listed, and an id no higher than the last one waited on means no job
        was created. One watermark serves both callers: the ids come from GlobalStateMgr#getNextId
        and only increase, and what it records is the newest job already accounted for, whatever
        state that job ended in.

        Second, the terminal state is not the end: the table is released a moment after the job
        reports it. wait_table_state_normal is where that is explained and waited on; a sync MV is
        a rollup, so it reaches it by the same route an ADD ROLLUP does.

        Every path returns None -- a `function:` line's value is recorded into the R file, and all
        42 recorded results across the two callers are None.
        """
        seen = getattr(self, "_last_alter_mv_job_id", None)
        last_alter = self._take_last_alter()
        deadline = time.monotonic() + timeout
        status = ""
        job_id = None
        table_name = None
        rerun = 0
        while True:
            res = self.execute_sql(
                "SHOW ALTER MATERIALIZED VIEW ORDER BY JobId DESC LIMIT 1", True
            )
            # A failed query and a successful empty one both arrive with no rows, and only one of
            # them means "no job to wait for".
            tools.assert_true(res["status"], "show alter materialized view failed: %s" % res["msg"])
            if not res["result"]:
                return None

            row = res["result"][0]
            job_id, table_name, status = int(row[0]), row[1], row[8]
            if seen is not None and job_id <= seen:
                # No job of our own, so there is nothing to wait for and nothing holding the
                # table. Whether that should have happened is the statement's business, not this
                # helper's -- a CREATE that never made a job recorded its own failure already.
                return None

            # A case waiting for a cancel expects its own reason; only a wait for FINISHED retries.
            if (
                expect_status == "FINISHED"
                and time.monotonic() < deadline
                and should_resubmit_alter(
                    last_alter, status, row[ROLLUP_MSG_COL], table_name, row[ROLLUP_INDEX_NAME_COL]
                )
            ):
                rerun += 1
                seen = job_id
                stmt, conn, _ = last_alter
                self._resubmit_alter(stmt, conn, job_id, row[ROLLUP_MSG_COL], rerun, table_name, deadline)
                continue

            if status == "FINISHED" or status == "CANCELLED" or status == "":
                break

            tools.assert_true(
                time.monotonic() < deadline,
                "wait materialized view job %s to reach %s timed out after %ss, it is %s"
                % (job_id, expect_status, timeout, status),
            )
            time.sleep(0.1)

        self._last_alter_mv_job_id = job_id
        tools.assert_equal(expect_status, status, "wait materialized view job %s, msg: %s" % (job_id, row[ROLLUP_MSG_COL]))

        # The database has to be asked for: this helper has no other way to know which one the
        # case is in.
        res = self.execute_sql("SELECT DATABASE()", True)
        tools.assert_true(res["status"], "select database() failed: %s" % res["msg"])
        self.wait_table_state_normal(res["result"][0][0], table_name, deadline=deadline)

    """
        Return True or error message if refresh mv failed
        The difference between this function with regular REFRESH command is, the result of regular REFRESH
        would be ignored, but this result of this function can be asserted
    """
    def refresh_mv_manual(self, db_name, mv_name):
        """
        Refresh a materialized view manually.
        Returns True if refresh is successful, otherwise returns the error message.
        """
        sql = f"REFRESH MATERIALIZED VIEW {db_name}.{mv_name} WITH SYNC MODE"
        try:
            res = self.execute_sql(sql, True)
            if res["status"]:
                return "True"
            else:
                # Try to extract error message from result or use a default message
                error_msg = res.get("msg") or res.get("error") or str(res)
                return error_msg
        except Exception as e:
            # Catch any exception raised by execute_sql and return its string representation
            return str(e)
            
    def retry_execute_sql(self, sql: str, ori: bool, max_retry_times: int = 3, pending_time_ms: int = 100):
        """
        execute sql with retry
        :param sql: sql to execute
        :param max_retry_times: max retry times
        :param pending_time_ms: pending time in ms before retry
        :return: result of the sql execution
        """
        retry_times = 0
        while retry_times < max_retry_times:
            res = self.execute_sql(sql, ori)
            if res["status"]:
                return res
            else:
                log.warning(f"SQL execution failed, retrying {retry_times + 1}/{max_retry_times}...")
                time.sleep(pending_time_ms / 1000)
                retry_times += 1
        return res
    
    def wait_show_materialized_view_finish(self, mv_name, check_count=60):
        """
        wait show materialized view job finish and return status
        """
        last_refresh_state = ""
        show_sql = f"SHOW MATERIALIZED VIEWS WHERE NAME='{mv_name}'"
        count = 0
        time.sleep(1)
        while count < check_count:
            res = self.execute_sql(show_sql, True)
            last_refresh_state = res["result"][-1][12]
            if last_refresh_state in TASK_RUN_FINAL_STATES:
                break
            time.sleep(1)
            count += 1
        tools.assert_true(last_refresh_state in TASK_RUN_FINAL_STATES, "wait show materialized view finish error: %s" % last_refresh_state)

    def wait_async_materialized_view_finish(self, current_db, mv_name, check_count=None):
        """
        wait async materialized view job finish and return status
        """

        # show materialized veiws result
        def is_all_finished1():
            sql = "SHOW MATERIALIZED VIEWS WHERE database_name='{}' AND NAME='{}'".format(current_db, mv_name)
            print(sql)
            result = self.retry_execute_sql(sql, True)
            if not result["status"]:
                tools.assert_true(False, "show mv state error")
            results = result["result"]
            if len(results) == 0:
                return False
            for _res in results:
                last_refresh_state = _res[12]
                if last_refresh_state not in TASK_RUN_SUCCESS_STATES:
                    print(
                        "mv %s last refresh state is %s, not in %s"
                        % (mv_name, last_refresh_state, TASK_RUN_SUCCESS_STATES)
                    )
                    return False
            return True

        def is_all_finished2():
            sql = f"""select STATE from information_schema.task_runs a
                join information_schema.materialized_views b 
                on a.task_name=b.task_name 
                where b.table_name='{mv_name}' 
                    and a.`database`='{current_db}'
            """
            self_print(sql)
            result = self.retry_execute_sql(sql, True)
            if not result["status"]:
                tools.assert_true(False, "show mv state error")
            results = result["result"]
            if len(results) == 0:
                return False
            for _res in results:
                if _res[0] not in TASK_RUN_SUCCESS_STATES:
                    return False
            return True

        def is_all_finished3():
            show_sql = f"""select STATE from information_schema.task_runs a 
                join information_schema.materialized_views b 
                on a.task_name=b.task_name 
                where b.table_name='{mv_name}' 
                    and a.`database`='{current_db}'"""
            print(show_sql)
            res = self.retry_execute_sql(show_sql, True)
            if not res["status"]:
                tools.assert_true(False, "show mv state error")
            success_cnt = self.get_task_run_success_count(res["result"])
            if success_cnt >= check_count:
                return True
            return False

        max_loop_count = 180
        is_all_ok = False
        count = 0
        if check_count is None:
            while count < max_loop_count:
                is_all_ok = is_all_finished1() and is_all_finished2()
                if is_all_ok:
                    time.sleep(1)
                    break
                time.sleep(1)
                count += 1
        else:
            while count < max_loop_count:
                is_all_ok = is_all_finished1() and is_all_finished3()
                if is_all_ok:
                    time.sleep(1)
                    break
                time.sleep(1)
                count += 1
        tools.assert_equal(True, is_all_ok, "wait async materialized view finish error")

    # information_schema.task_runs result
    def get_task_run_success_count(self, results):
        cnt = 0
        for _res in results:
            if _res[0] in TASK_RUN_SUCCESS_STATES:
                cnt += 1
        return cnt

    def wait_mv_refresh_count(self, db_name, mv_name, expect_count):
        show_sql = """select state from information_schema.materialized_views 
            join information_schema.task_runs using(task_name)
            where table_schema='{}' and table_name='{}';
        """.format(
            db_name, mv_name
        )
        print(show_sql)

        cnt = 1
        refresh_count = 0
        while cnt < 60:
            res = self.retry_execute_sql(show_sql, True)
            refresh_count = self.get_task_run_success_count(res["result"])
            if refresh_count >= expect_count:
                time.sleep(1)
                return
            else:
                print("current refresh count is {}, expect is {}".format(refresh_count, expect_count))
                time.sleep(1)
            cnt += 1

        tools.assert_equal(expect_count, refresh_count, "wait too long for the refresh count")

    def wait_for_pipe_finish(self, db_name, pipe_name, check_count=60):
        """
        wait pipe load finish
        """
        state = ""
        show_sql = """select state, load_status, last_error 
            from information_schema.pipes 
            where database_name='{}' and pipe_name='{}'
        """.format(
            db_name, pipe_name
        )
        count = 0
        print("waiting for pipe {}.{} finish".format(db_name, pipe_name))
        while count < check_count:
            res = self.execute_sql(show_sql, True)
            print(res)
            state = res["result"][0][0]
            if state == "RUNNING":
                print("pipe state is " + state)
                time.sleep(1)
            else:
                break
            count += 1
        tools.assert_equal("FINISHED", state, "didn't wait for the pipe to finish")

    @staticmethod
    def check_hit_materialized_view_plan(res, mv_name):
        """
        assert mv_name is hit in query
        """
        plan = str(res)
        tools.assert_true(plan.find(mv_name) > 0, "assert mv %s is not found in plan: %s" % (mv_name, plan))

    def check_mv_to_refresh_contains(self, mv_name, *expects) -> bool:
        """
        assert mv_name to refresh contains expects
        """
        return self._check_mv_to_refresh_partition_membership(mv_name, expects, should_contain=True)

    def check_mv_to_refresh_not_contains(self, mv_name, *expects) -> bool:
        """
        assert mv_name to refresh does not contain expects
        """
        return self._check_mv_to_refresh_partition_membership(mv_name, expects, should_contain=False)

    def _check_mv_to_refresh_partition_membership(self, mv_name, expects, should_contain) -> bool:
        sql = f"select inspect_mv_refresh_info('{mv_name}')"
        res = self.retry_execute_sql(sql, True)
        if not res["status"]:
            print(res)
            return False
        tools.assert_true(res["status"])
        json_payload = res["result"]
        if isinstance(json_payload, (tuple, list)):
            # inspect_mv_refresh_info typically returns one row and one column.
            if len(json_payload) == 0:
                return False
            first_row = json_payload[0]
            if isinstance(first_row, (tuple, list)):
                if len(first_row) == 0:
                    return False
                json_payload = first_row[0]
            else:
                json_payload = first_row
        tools.assert_true(isinstance(json_payload, (str, bytes, bytearray)),
                          "assert mv %s inspect result should be json string, but got: %s" % (mv_name, type(json_payload)))
        json_result = json.loads(json_payload)
        mv_to_refresh_partitions = json_result.get("mvToRefreshPartitions")
        expect_no_refresh = should_contain and (len(expects) == 0 or (len(expects) == 1 and expects[0] == ""))
        if expect_no_refresh:
            tools.assert_true(mv_to_refresh_partitions is None or len(mv_to_refresh_partitions) == 0, "assert mv %s mvToRefreshPartitions is not empty, but expect to no refresh: %s" % (mv_name, json_result))
            return True
        if should_contain:
            tools.assert_true(all(partition in mv_to_refresh_partitions for partition in expects),
                              "assert mv %s expected partitions not all found in mvToRefreshPartitions: %s" % (mv_name, json_result))
        else:
            tools.assert_true(all(partition not in expects for partition in mv_to_refresh_partitions),
                              "assert mv %s mvToRefreshPartitions should not be in plan: %s" % (mv_name, json_result))
        return True

    def check_hit_materialized_view(self, query, *expects, wait_for_refresh=True):
        """
        Assert every expected marker is present in the query plan.

        Skip the wait only after waiting for and verifying the same synchronous MV
        in the same session and data state, with no intervening writes.
        """
        if wait_for_refresh:
            time.sleep(1)
        sql = "explain %s" % (query)
        res = self.retry_execute_sql(sql, True)
        if not res["status"]:
            print(res)
        tools.assert_true(res["status"])
        plan = str(res["result"])
        for expect in expects:
            tools.assert_true(plan.find(expect) > 0, "assert expect %s is not found in plan: %s" % (expect, plan))

    def _with_materialized_view_rewrite(self, func, *args, **kwargs):
        """
        Helper to temporarily set enable_materialized_view_rewrite to true,
        call func(*args, **kwargs), and restore the original value.
        """
        get_var_sql = "show variables like 'enable_materialized_view_rewrite';"
        orig_res = self.execute_sql(get_var_sql, True)
        orig_value = None
        if orig_res and orig_res.get("result") and len(orig_res["result"]) > 0:
            orig_value = orig_res["result"][0][1]
        try:
            self.execute_sql("set enable_materialized_view_rewrite = true;", True)
            return func(*args, **kwargs)
        finally:
            if orig_value is not None:
                self.execute_sql(f"set enable_materialized_view_rewrite = {orig_value};", True)

    def print_hit_materialized_view(self, query, *expects, timeout=10, interval=0.2, expect_hit=True) -> str:
        """
        assert every name in ``expects`` appears in the plan for query

        Callers pass more than one marker to assert a shape, not a choice: ("mv1", "UNION") means
        the MV was used *and* the rewrite was a union. Returning on the first marker to appear left
        the rest of them unchecked.

        With ``expects`` there is a condition to poll on, so the explain runs immediately and
        repeats until every marker appears. Without it the return value is free-form output that
        lands in an R file, and there is nothing to wait for except stability, so the original
        one-second settle wait is kept.

        Pass expect_hit=False when the R file expects absence. Polling for presence
        would otherwise return on the first transient hit after an external write.
        """
        tools.assert_true(timeout > 0, "print_hit_materialized_view: timeout must be positive, got %s" % timeout)
        tools.assert_true(interval > 0, "print_hit_materialized_view: interval must be positive, got %s" % interval)
        tools.assert_true(isinstance(expect_hit, bool), "expect_hit must be a boolean")
        tools.assert_true(expects or expect_hit, "expect_hit=False requires plan markers")

        def check_mv():
            sql = "explain %s" % (query)
            res = self.retry_execute_sql(sql, True)
            if not res["status"]:
                # A failed EXPLAIN does not prove that an MV is absent.
                if not expect_hit:
                    tools.assert_true(False, "EXPLAIN failed while checking MV absence: %s" % res)
                print(res)
                return False
            plan = str(res["result"])
            if expects:
                for expect in expects:
                    if plan.find(expect) <= 0:
                        return False
                return True
            mvs = []
            for line in plan.split('\n'):
                if 'MaterializedView: true' in line:
                    mv_name = line.split('TABLE:')[1].strip() if 'TABLE:' in line else None
                    if mv_name:
                        mvs.append(mv_name)
            mvs.sort()
            print("Hit materialized views:", ", ".join(mvs))
            return mvs

        if not expects:
            time.sleep(1)
            return self._with_materialized_view_rewrite(check_mv)

        deadline = time.monotonic() + timeout
        while True:
            hit = self._with_materialized_view_rewrite(check_mv)
            if not expect_hit:
                log.info("MV absence check: hit=%s" % hit)
            if hit == expect_hit:
                return hit
            if time.monotonic() >= deadline:
                return hit
            time.sleep(interval)

    def print_hit_materialized_views(self, query, *expects, timeout=10, interval=0.2) -> str:
        """
        print all mv_names hit in query.

        If ``expects`` is provided, poll the explain until every expected mv name appears in the
        rewrite. MV partition-version state propagates asynchronously after a refresh/insert, so
        the optimizer may skip an eligible MV on the very first explain call. Without ``expects``
        the return value is free-form output that lands in an R file, and there is nothing to wait
        for except stability, so the original one-second settle wait is kept.
        """
        tools.assert_true(timeout > 0, "print_hit_materialized_views: timeout must be positive, got %s" % timeout)
        tools.assert_true(interval > 0, "print_hit_materialized_views: interval must be positive, got %s" % interval)

        def extract_mvs():
            sql = "explain %s" % (query)
            res = self.retry_execute_sql(sql, True)
            if not res["status"]:
                print(res)
                return ""
            plan = res["result"]
            if not plan:
                return ""
            mv_name = None
            ans = []
            for line in plan:
                if len(line) != 1:
                    continue
                content = line[0]
                if content.find("MaterializedView: true") > 0:
                    if mv_name:
                        ans.append(mv_name)
                    mv_name = None
                if content.find("TABLE:") > 0:
                    mv_name = content.split("TABLE:")[1].strip()
            # sort the mv_names to make the result deterministic
            ans.sort()
            return ",".join(ans)

        if not expects:
            time.sleep(1)
            return self._with_materialized_view_rewrite(extract_mvs)

        deadline = time.monotonic() + timeout
        while True:
            last_result = self._with_materialized_view_rewrite(extract_mvs)
            hit_set = set(last_result.split(",")) if last_result else set()
            if all(e in hit_set for e in expects):
                return last_result
            if time.monotonic() >= deadline:
                return last_result
            time.sleep(interval)

    def assert_equal_result(self, *sqls):
        if len(sqls) < 2:
            return

        res_list = []
        # could be faster if making this loop parallel
        for sql in sqls:
            if sql.startswith(TRINO_FLAG):
                sql = sql[len(TRINO_FLAG) :]
                res = self.trino_execute_sql(sql)
            elif sql.startswith(SPARK_FLAG):
                sql = sql[len(SPARK_FLAG) :]
                res = self.spark_execute_sql(sql)
            elif sql.startswith(HIVE_FLAG):
                sql = sql[len(HIVE_FLAG) :]
                res = self.hive_execute_sql(sql)
            else:
                res = self.execute_sql(sql)

            tools.assert_true(res["status"])
            res_list.append(res["result"])

        # assert equal result
        for i in range(1, len(res_list)):
            tools.assert_equal(res_list[0], res_list[i])

    def check_no_hit_materialized_view(self, query, *expects):
        """
        assert mv_name is hit in query
        """
        time.sleep(1)
        sql = "explain %s" % (query)
        res = self.retry_execute_sql(sql, True)
        if not res["status"]:
            print(res)
        tools.assert_true(res["status"])
        plan = str(res["result"])
        for expect in expects:
            tools.assert_false(
                plan.find(expect) > 0, "assert expect %s should not be found in plan: %s" % (expect, plan)
            )

    def alter_and_wait(self, sql, alter_type="COLUMN", timeout=600):
        """
        Submit `sql`, an alter that may create a job listed by SHOW ALTER TABLE `alter_type`
        (COLUMN for a schema change, ROLLUP for ADD ROLLUP or a synchronous MV), and block until
        that job has landed. The explicit form of the statement followed by wait_alter_table_finish:
        being handed the statement, it needs no statement matching to retry a watershed cancel
        (ALTER_RERUN_MSG), which it does like wait_alter_table_finish, through _resubmit_alter.
        Any other outcome than FINISHED fails.

        `timeout` bounds waiting for the job and for the table, retries included, and no statement
        is submitted once it has passed. The statements themselves (the SHOWs and each submission
        of `sql`) are not interrupted: they run under the connection's own timeouts, so a slow one
        can take the call past `timeout`.

        The job is told apart by JobId: the newest id is read before `sql` is submitted, and since
        a job is registered within the DDL's own execution (see wait_alter_table_finish), a newer
        id afterwards is this statement's and no newer id means the alter was applied inline. That
        holds as long as nothing else alters a table in the database meanwhile, which a case
        running statements one at a time guarantees; it is not meant for alters issued from
        several threads of a case at once.

        Returns None, which is what the R file records.
        """
        # State and Msg of each layout. OPTIMIZE is a valid SHOW ALTER type too, with its own
        # layout, but its jobs never hit the watershed cancel; refuse it rather than misread it.
        layouts = {
            "COLUMN": (SCHEMA_CHANGE_STATE_COL, SCHEMA_CHANGE_MSG_COL),
            "ROLLUP": (ROLLUP_STATE_COL, ROLLUP_MSG_COL),
        }
        tools.assert_true(
            alter_type.upper() in layouts,
            "alter_and_wait supports alter_type COLUMN or ROLLUP, got %s" % alter_type,
        )
        state_col, msg_col = layouts[alter_type.upper()]
        rollup = alter_type.upper() == "ROLLUP"
        show_sql = "SHOW ALTER TABLE %s ORDER BY JobId DESC LIMIT 1" % alter_type
        deadline = time.monotonic() + timeout

        res = self.execute_sql(show_sql, True)
        tools.assert_true(res["status"], "show alter table %s failed: %s" % (alter_type, res["msg"]))
        watermark = int(res["result"][0][0]) if res["result"] else None

        res = self.execute_sql(sql, True)
        tools.assert_true(res["status"], "alter failed: %s" % res["msg"])

        rerun = 0
        while True:
            res = self.execute_sql(show_sql, True)
            tools.assert_true(res["status"], "show alter table %s failed: %s" % (alter_type, res["msg"]))
            if not res["result"] or (watermark is not None and int(res["result"][0][0]) <= watermark):
                # No job of its own: the alter was applied inline.
                return None
            row = res["result"][0]
            job_id, table_name, state, msg = int(row[0]), row[1], row[state_col], row[msg_col]

            if state not in ("FINISHED", "CANCELLED"):
                tools.assert_true(
                    time.monotonic() < deadline,
                    "alter_and_wait timed out after %ss, job %s is %s" % (timeout, job_id, state),
                )
                time.sleep(0.1)
                continue

            # Keep the watermarks of the legacy wait helpers past this job, so one used later in
            # the case does not take it for its own.
            self._last_alter_job_id = max(job_id, getattr(self, "_last_alter_job_id", None) or 0)
            if rollup:
                self._last_alter_mv_job_id = max(job_id, getattr(self, "_last_alter_mv_job_id", None) or 0)

            if state == "FINISHED":
                if rollup:
                    res = self.execute_sql("SELECT DATABASE()", True)
                    tools.assert_true(res["status"], "select database() failed: %s" % res["msg"])
                    # See wait_table_state_normal: a finished rollup releases the table later.
                    self.wait_table_state_normal(res["result"][0][0], table_name, deadline=deadline)
                return None

            tools.assert_true(
                is_watershed_cancel(state, msg),
                "alter job %s is CANCELLED, msg: %s" % (job_id, msg),
            )
            rerun += 1
            watermark = job_id
            self._resubmit_alter(sql, None, job_id, msg, rerun, table_name, deadline)

    def wait_alter_table_finish(self, alter_type="COLUMN", off=9, timeout=600):
        """
        Block until the alter submitted just before this call has landed.

        `SHOW ALTER TABLE` lists jobs newest first and this helper cannot name the one it is
        waiting for, so a row in a terminal state is ambiguous. It is either the job this call
        should wait for, finished quickly, or the *previous* job -- because the alter took the
        fast-schema-evolution path and created no job at all (SchemaChangeHandler#process returns
        early when analyzeAndCreateJob gives null). Both cases look identical, and the old code
        paid a flat second to cover the difference.

        JobId separates them. A job is registered inside the DDL's own execution path, atomically
        with its edit log (SchemaChangeHandler.java:3004-3012), so by the time this runs a heavy
        alter is already listed: an id above the last one waited on means the job is ours, and no
        new id means the change was applied inline and there is nothing left to wait for. Ids only
        increase, so the watermark stays valid across databases and alter types.

        What it waits for is then a real signal rather than a guess -- FINISHED is set after the
        index swap, under the table's write lock (SchemaChangeJobV2.java:1215-1227), so it means
        the new schema is in effect.

        The first call has no watermark, but it does not need one: registration being
        synchronous rules out the only reading that would have to keep waiting -- our job
        submitted but not yet listed -- so both remaining readings return straight away. The flat
        second is gone from every path; the loop now only sleeps while a job is genuinely running,
        and polls at 100ms so a fast job is not rounded up.

        FINISHED is the whole signal for a schema change but not for a rollup, which is released
        from the table a moment later; `alter_type` is what tells the two apart, so an ADD ROLLUP
        waited on with the default COLUMN is not covered. See wait_table_state_normal.
        """
        seen = getattr(self, "_last_alter_job_id", None)
        last_alter = self._take_last_alter()
        deadline = time.monotonic() + timeout
        status = ""
        msg = ""
        job_id = None
        table_name = None
        rerun = 0
        while True:
            res = self.execute_sql(
                "SHOW ALTER TABLE %s ORDER BY JobId DESC LIMIT 1" % alter_type,
                True,
            )
            if (not res["status"]) or len(res["result"]) <= 0:
                return ""

            job_id, table_name, status = res["result"][0][0], res["result"][0][1], res["result"][0][off]
            # Msg is the column right after State for both COLUMN and ROLLUP.
            msg = res["result"][0][off + 1] if len(res["result"][0]) > off + 1 else ""
            if seen is not None and int(job_id) <= int(seen):
                # No job of our own: either the alter was applied inline, or it created a job of
                # a different type than the one being listed (a caller that leaves alter_type at
                # COLUMN after an ADD ROLLUP, say). Nothing to wait for either way.
                #
                # Return None, not "": the value a `function:` line produces is recorded into the
                # R file, and the path this replaces fell through to the end of the method. ""
                # is reserved for the pre-existing "no rows at all" return above, whose recorded
                # value callers already depend on.
                return None

            rollup_index_name = res["result"][0][ROLLUP_INDEX_NAME_COL] if alter_type.upper() == "ROLLUP" else None
            if (
                time.monotonic() < deadline
                and should_resubmit_alter(last_alter, status, msg, table_name, rollup_index_name)
            ):
                # Wait for the resubmitted job instead.
                rerun += 1
                seen = int(job_id)
                stmt, conn, _ = last_alter
                self._resubmit_alter(stmt, conn, job_id, msg, rerun, table_name, deadline)
                continue

            if status == "FINISHED" or status == "CANCELLED" or status == "":
                break

            tools.assert_true(
                time.monotonic() < deadline,
                "wait alter table %s finish timeout after %ss, job %s is %s"
                % (alter_type, timeout, job_id, status),
            )
            time.sleep(0.1)

        self._last_alter_job_id = int(job_id)
        tools.assert_equal("FINISHED", status, "wait alter table finish error, msg: %s" % msg)

        if alter_type.upper() == "ROLLUP":
            # The rollup is finished but the table may not be released yet -- see
            # wait_table_state_normal, which is where the two alter families differ. The database
            # has to be asked for: this helper has no other way to know which one the case is in.
            res = self.execute_sql("SELECT DATABASE()", True)
            tools.assert_true(res["status"], "select database() failed: %s" % res["msg"])
            self.wait_table_state_normal(res["result"][0][0], table_name, deadline=deadline)

    @staticmethod
    def _canonical_json(value):
        return json.dumps(value, separators=(",", ":"), sort_keys=True)

    def _show_proc_rows(self, path):
        res = self.execute_sql("SHOW PROC '%s'" % path, True)
        tools.assert_true(res["status"], "show proc failed for %s: %s" % (path, res.get("msg")))
        return res["result"]

    def _show_schema_change_rows(self, db_name, table_name):
        sql = (
            "SHOW ALTER TABLE COLUMN FROM %s WHERE TableName = '%s' ORDER BY JobId DESC"
            % (db_name, table_name.replace("'", "\\'"))
        )
        res = self.retry_execute_sql(sql, True)
        tools.assert_true(res["status"], "show alter table column failed: %s" % res.get("msg"))
        return res["result"]

    def wait_table_schema_change_finish(self, db_name, table_name, expect_state="FINISHED", timeout_sec=300):
        """
        wait schema change job for the specified table finish and return status
        """
        elapsed = 0
        status = ""
        while elapsed < timeout_sec:
            rows = self._show_schema_change_rows(db_name, table_name)
            if rows:
                status = rows[0][9]
                if status in ("FINISHED", "CANCELLED", ""):
                    break
            time.sleep(1)
            elapsed += 1
        tools.assert_equal(expect_state, status, "wait table schema change finish error for %s.%s" % (db_name, table_name))
        return status

    def get_schema_change_job_count(self, db_name, table_name):
        rows = self._show_schema_change_rows(db_name, table_name)
        return len({str(row[0]) for row in rows})

    def assert_schema_change_job_count(self, db_name, table_name, expected_count):
        actual_count = self.get_schema_change_job_count(db_name, table_name)
        tools.assert_equal(int(expected_count), actual_count, "unexpected schema change job count for %s.%s" % (db_name, table_name))

    def get_latest_schema_change_job_info(self, db_name, table_name):
        rows = self._show_schema_change_rows(db_name, table_name)
        if not rows:
            return self._canonical_json({})
        row = rows[0]
        info = {
            "job_id": str(row[0]),
            "table_name": str(row[1]),
            "index_name": str(row[4]),
            "index_id": str(row[5]),
            "origin_index_id": str(row[6]),
            "schema_version": str(row[7]),
            "transaction_id": str(row[8]),
            "state": str(row[9]),
            "msg": str(row[10]),
            "progress": str(row[11]),
            "timeout": str(row[12]),
        }
        if len(row) > 13:
            info["warehouse"] = str(row[13])
        return self._canonical_json(info)

    def assert_latest_schema_change_job_path(self, db_name, table_name, expected_path):
        info = json.loads(self.get_latest_schema_change_job_info(db_name, table_name))
        tools.assert_true(info, "no schema change job found for %s.%s" % (db_name, table_name))
        tools.assert_equal("FINISHED", info["state"], "latest schema change job is not finished for %s.%s" % (db_name, table_name))
        same_index = info["index_id"] == info["origin_index_id"]
        if expected_path == "slow":
            tools.assert_false(same_index, "expected slow path for %s.%s, but latest job kept same index id" % (db_name, table_name))
        elif expected_path in ("fast", "fast_v1"):
            tools.assert_true(same_index, "expected fast path for %s.%s, but latest job used shadow index" % (db_name, table_name))
        else:
            tools.assert_true(False, "unknown schema change path expectation: %s" % expected_path)

    def get_index_identity_snapshot(self, db_name, table_name):
        rows = self._show_proc_rows("/dbs/%s/%s/index_schema" % (db_name, table_name))
        identities = [{"index_id": str(row[0]), "index_name": str(row[1])} for row in rows]
        identities.sort(key=lambda item: (item["index_name"], item["index_id"]))
        return self._canonical_json(identities)

    def get_index_schema_snapshot(self, db_name, table_name):
        index_rows = self._show_proc_rows("/dbs/%s/%s/index_schema" % (db_name, table_name))
        snapshot = []
        for index_row in index_rows:
            index_id = str(index_row[0])
            index_name = str(index_row[1])
            schema_rows = self._show_proc_rows("/dbs/%s/%s/index_schema/%s" % (db_name, table_name, index_id))
            columns = []
            for row in schema_rows:
                columns.append({
                    "field": str(row[0]),
                    "type": str(row[1]),
                    "null": str(row[2]),
                    "key": str(row[3]),
                })
            snapshot.append({
                "index_id": index_id,
                "index_name": index_name,
                "columns": columns,
            })
        snapshot.sort(key=lambda item: (item["index_name"], item["index_id"]))
        return self._canonical_json(snapshot)

    def assert_sync_fast_path(self, db_name, table_name, expected_previous_job_count, expected_index_snapshot):
        self.assert_schema_change_job_count(db_name, table_name, int(expected_previous_job_count) + 1)
        self.assert_latest_schema_change_job_path(db_name, table_name, "fast")
        actual_index_snapshot = self.get_index_identity_snapshot(db_name, table_name)
        tools.assert_equal(
            expected_index_snapshot,
            actual_index_snapshot,
            "unexpected index identity snapshot for sync fast path on %s.%s" % (db_name, table_name),
        )

    def assert_index_identity_snapshot(self, db_name, table_name, expected_index_snapshot):
        actual_index_snapshot = self.get_index_identity_snapshot(db_name, table_name)
        tools.assert_equal(
            expected_index_snapshot,
            actual_index_snapshot,
            "unexpected index identity snapshot for %s.%s" % (db_name, table_name),
        )

    def assert_index_schema_columns(self, db_name, table_name, index_name, *expected_columns):
        snapshot = json.loads(self.get_index_schema_snapshot(db_name, table_name))
        for index in snapshot:
            if index["index_name"] == index_name:
                actual_columns = [
                    "%s|%s|%s|%s" % (column["field"], column["type"], column["null"], column["key"])
                    for column in index["columns"]
                ]
                tools.assert_equal(
                    list(expected_columns),
                    actual_columns,
                    "unexpected schema for index %s on %s.%s" % (index_name, db_name, table_name),
                )
                return
        tools.assert_true(False, "index %s not found on %s.%s" % (index_name, db_name, table_name))

    def wait_alter_table_not_pending(self, alter_type="COLUMN"):
        """
        wait until the status of the latest alter table job becomes from PNEDING to others
        """
        status = ""
        while True:
            res = self.execute_sql(
                "SHOW ALTER TABLE %s ORDER BY CreateTime DESC LIMIT 1" % alter_type,
                True,
            )
            if (not res["status"]) or len(res["result"]) <= 0:
                return None

            status = res["result"][0][9]
            if status != "PENDING":
                break
            time.sleep(0.5)

    def wait_alter_table_waiting_txn(self, alter_type="COLUMN", timeout=120):
        """
        wait until the status of the latest alter table job becomes WAITING_TXN
        """
        status = ""
        elapsed_time = 0
        while elapsed_time < timeout:
            res = self.execute_sql(
                "SHOW ALTER TABLE %s ORDER BY CreateTime DESC LIMIT 1" % alter_type,
                True,
            )
            if (not res["status"]) or len(res["result"]) <= 0:
                time.sleep(0.5)
                elapsed_time += 0.5
                continue

            status = res["result"][0][9]
            if status == "WAITING_TXN":
                return status
            time.sleep(0.5)
            elapsed_time += 0.5
        tools.assert_true(False, "wait alter table WAITING_TXN timeout after %d seconds, current status: %s" % (timeout, status))

    def wait_optimize_table_finish(self, alter_type="OPTIMIZE", expect_status="FINISHED"):
        """
        wait alter table job finish and return status
        """
        status = ""
        while True:
            res = self.execute_sql(
                "SHOW ALTER TABLE %s ORDER BY CreateTime DESC LIMIT 1" % alter_type,
                True,
            )
            if (not res["status"]) or len(res["result"]) <= 0:
                return ""

            status = res["result"][0][6]
            if status == "FINISHED" or status == "CANCELLED" or status == "":
                break
            time.sleep(0.5)
        tools.assert_equal(expect_status, status, "wait alter table finish error")
        time.sleep(0.5)

    def wait_global_dict_ready(self, column_name, table_name, timeout=60, interval=0.1):
        """
        wait until the global dict for table_name:column_name is collected

        The first EXPLAIN only asks the FE for a dictionary it does not have yet; CacheDictManager
        loads it asynchronously from the BE, so the plan gains its Decode node a poll later rather
        than on the first call. Poll rather than sleep between checks: the load finishes long
        before a whole second has passed.
        """
        tools.assert_true(timeout > 0, "wait_global_dict_ready: timeout must be positive, got %s" % timeout)
        tools.assert_true(interval > 0, "wait_global_dict_ready: interval must be positive, got %s" % interval)

        sql = "explain costs select distinct %s from %s" % (column_name, table_name)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            res = self.execute_sql(sql, True)
            if not res["status"]:
                tools.assert_true(False, "acquire dictionary error")
            if str(res["result"]).find("Decode") > 0:
                return ""
            time.sleep(interval)
        tools.assert_true(False, "acquire dictionary timeout for %ss" % timeout)
    
    def wait_plan_contains(self, query, *expects):
        """
        wait plan contains 
        """
        timeout = 60
        interval = 1
        for _ in range(timeout):
            res = self.execute_sql("explain " + query, True)
            print (res)
            plan_string = "\n".join(" ".join(map(str, item)) for item in res["result"])
            if all(expect in plan_string for expect in expects):
                return
            time.sleep(interval)
        
        tools.assert_true(False, "acquire dictionary timeout for 60s")
        
    def try_collect_dict_N_times(self, column_name, table_name, N):
        """
        try to collect dictionary for N times
        """
        for i in range(N):
            sql = "explain costs select distinct %s from %s" % (column_name, table_name)
            res = self.execute_sql(sql, True)
            time.sleep(1)

    def assert_has_global_dict(self, column_name, table_name):
        """
        assert table_name:column_name has global dict
        """
        time.sleep(1)
        sql = "explain costs select distinct %s from %s" % (column_name, table_name)
        res = self.execute_sql(sql, True)
        tools.assert_true(str(res["result"]).find("Decode") > 0, "assert dictionary error")

    def assert_no_global_dict(self, column_name, table_name):
        """
        assert table_name:column_name has global dict
        """
        time.sleep(1)
        sql = "explain costs select distinct %s from %s" % (column_name, table_name)
        res = self.execute_sql(sql, True)
        tools.assert_true(str(res["result"]).find("Decode") <= 0, "assert dictionary error")

    def assert_never_collect_dicts(self, column_name, table_name, db_name):
        """
        assert table_name:column_name has global dict
        """
        sql = """
admin execute on frontend '
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.statistics.CacheDictManager;
import com.starrocks.sql.optimizer.statistics.IDictManager;
import com.starrocks.sql.optimizer.base.ColumnIdentifier;
import com.starrocks.catalog.ColumnId;

var tid = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(\"{db}\").getTable(\"{tb}\").getId();
var dictMgr = CacheDictManager.getInstance();
var columnId = new ColumnId("{col}");
var cid = new ColumnIdentifier(tid, columnId)

out.append("${{dictMgr.NO_DICT_STRING_COLUMNS.contains(cid)}}")
';      """.format(
            db=db_name, tb=table_name, col=column_name
        )
        res = self.execute_sql(sql, True)
        print("scirpt output:" + str(res))
        tools.assert_true(str(res["result"][0][0]).strip() == "true", "column still could collect dictionary")

    def wait_min_max_stat_ready(self, column_name, table_name):
        """
        wait min max stats ready
        """
        status = ""
        count = 0
        while True:
            if count > 60:
                tools.assert_true(False, "acquire min-max timeout for 60s")
            sql = "explain verbose select distinct %s from %s" % (column_name, table_name)
            res = self.execute_sql(sql, True)
            if not res["status"]:
                tools.assert_true(False, "acquire min-max error")
            if str(res["result"]).find("min-max stats") > 0:
                return ""
            time.sleep(1)

    def wait_submit_task_ready(self, task_name, timeout=300):
        """
        wait until the run of a submitted task reaches a finish state

        information_schema.task_runs can briefly return no row for a run that exists: the FE collects
        pending, running and history runs one after another without a lock, and the scheduler moves a
        run from pending to running (and the executor from running to history) as two separate steps.
        A query that lands between them sees none of the three, so an empty result means "look again",
        not "finished".
        """
        sql = "select STATE from information_schema.task_runs where TASK_NAME = '%s'" % task_name
        deadline = time.monotonic() + timeout
        state = None
        while time.monotonic() < deadline:
            res = self.execute_sql(sql, True)
            if not res["status"]:
                tools.assert_true(False, "acquire task state error: %s" % res["msg"])
            if len(res["result"]) > 0:
                state = res["result"][0][0]
                if state not in ("RUNNING", "PENDING", "SUBMITTED"):
                    return ""
            time.sleep(1)
        tools.assert_true(False, "task %s not finished in %ss, last state: %s" % (task_name, timeout, state))

    def wait_until_has_queries(self, timeout_sec=60):
        """
        wait until a query shows up in current_queries. A query is listed there only after its
        coordinator exists, so a KILL / DROP TASK issued afterwards reaches it instead of being lost.
        """
        for _ in range(timeout_sec):
            sql = "show proc '/current_queries'"
            res = self.execute_sql(sql, True)
            if not res["status"]:
                tools.assert_true(False, "run current_queries error")
            if len(res["result"]) > 0:
                return ""
            time.sleep(1)
        tools.assert_true(False, "no query showed up in current_queries within %ss" % timeout_sec)

    def wait_util_no_queries(self):
        while True:
            sql = "show proc '/current_queries'"
            res = self.execute_sql(sql, True)
            if not res["status"]:
                tools.assert_true(False, "run current_queries error")
            if len(res["result"]) == 0:
                return ""
            time.sleep(1)

    def check_es_table_metadata_ready(self, table_name):
        check_sql = "SELECT * FROM %s limit 1" % table_name
        count = 0
        log.info("==========begin check if es table metadata is ready==========")
        while count < 60:
            res = self.execute_sql(check_sql, True)
            if res["status"]:
                log.info("==========check success: es table metadata is ready==========")
                return
            else:
                if (
                    res["msg"][1].find("EsTable metadata has not been synced, Try it later") == -1
                    and res["msg"][1].find("metadata failure: null") == -1
                ):
                    log.info("==========check success: es table metadata is ready==========")
                    return
                else:
                    time.sleep(10)
            count += 1
        tools.assert_true(False, "check es table metadata 600s timeout")

    def _stream_load(self, label, database_name, table_name, filepath, headers=None, meta_sync=True):
        """ """
        url = (
            "http://"
            + self.mysql_host
            + ":"
            + self.http_port
            + "/api/"
            + database_name
            + "/"
            + table_name
            + "/_stream_load"
        )
        params = [
            "curl",
            "--location-trusted",
            "-u",
            "%s:%s" % (self.mysql_user, self.mysql_password),
            "-T",
            filepath,
            "-XPUT",
            "-H",
            "label:%s" % label,
        ]

        if headers:
            for k, v in headers.items():
                params.append("-H")
                params.append("%s:%s" % (k, v))

        params.append(url)
        stream_load_sql = " ".join(param for param in params)
        log.info(stream_load_sql)

        cmd_res = subprocess.run(
            params,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            encoding="utf-8",
            timeout=120,
        )

        log.info(cmd_res)
        if cmd_res.returncode != 0:
            return {"Status": "CommandFail", "Message": cmd_res.stderr}

        res = json.loads(cmd_res.stdout)

        if meta_sync:
            self.meta_sync()

        if res["Status"] == "Publish Timeout":
            cmd = "curl -s --location-trusted -u %s:%s http://%s:%s/api/%s/get_load_state?label=%s" % (
                self.mysql_user,
                self.mysql_password,
                self.mysql_host,
                self.http_port,
                database_name,
                label,
            )
            print(cmd)
            cmd = cmd.split(" ")
            for i in range(60):
                time.sleep(3)
                res = subprocess.run(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    encoding="utf-8",
                    timeout=60,
                )

                if res.returncode != 0:
                    return {"Status": "CommandFail", "Message": res.stderr}

                res = json.loads(res.stdout)
                if res["state"] == "VISIBLE":
                    break
                else:
                    log.error(res)
                    res["Status"] = "Failed"
        return res

    def prepare_data(self, data_name, db):
        """load data"""
        tools.assert_in(data_name, ["ssb", "tpch", "tpcds"], "Unsupported data!")

        # create tables
        create_table_sqls = self.get_sql_from_file("create.sql", dir_path=os.path.join(common_sql_path, data_name))
        res = self.execute_sql(create_table_sqls, True)
        tools.assert_true(res["status"], "create %s table error, %s" % (data_name, res["msg"]))
        # load data
        data_files = self.get_common_data_files(data_name)
        for data in data_files:
            if ".gitkeep" in data:
                continue
            label = "%s_load_label_%s" % (data_name, uuid.uuid1().hex)
            file_name = data.split("/")[-1]
            table_name = file_name.split(".")[0]
            log.info("Load %s..." % table_name)
            headers = {"column_separator": "|"}

            # tpcds prepare
            if data_name == "tpcds":
                switch = {
                    "web_returns": "wr_returned_date_sk,wr_returned_time_sk,wr_item_sk,\
                                               wr_refunded_customer_sk,wr_refunded_cdemo_sk,wr_refunded_hdemo_sk,\
                                               wr_refunded_addr_sk,wr_returning_customer_sk,wr_returning_cdemo_sk,\
                                               wr_returning_hdemo_sk,wr_returning_addr_sk,wr_web_page_sk,wr_reason_sk,\
                                               wr_order_number,wr_return_quantity,wr_return_amt,wr_return_tax,\
                                               wr_return_amt_inc_tax,wr_fee,wr_return_ship_cost,wr_refunded_cash,\
                                               wr_reversed_charge,wr_account_credit,wr_net_loss",
                    "web_sales": "ws_sold_date_sk,ws_sold_time_sk,ws_ship_date_sk,ws_item_sk,\
                                             ws_bill_customer_sk,ws_bill_cdemo_sk,ws_bill_hdemo_sk,ws_bill_addr_sk,\
                                             ws_ship_customer_sk,ws_ship_cdemo_sk,ws_ship_hdemo_sk,ws_ship_addr_sk,\
                                             ws_web_page_sk,ws_web_site_sk,ws_ship_mode_sk,ws_warehouse_sk,ws_promo_sk,\
                                             ws_order_number,ws_quantity,ws_wholesale_cost,ws_list_price,ws_sales_price,\
                                             ws_ext_discount_amt,ws_ext_sales_price,ws_ext_wholesale_cost,ws_ext_list_price,\
                                             ws_ext_tax,ws_coupon_amt,ws_ext_ship_cost,ws_net_paid,ws_net_paid_inc_tax,\
                                             ws_net_paid_inc_ship,ws_net_paid_inc_ship_tax,ws_net_profit",
                    "catalog_returns": "cr_returned_date_sk,cr_returned_time_sk,cr_item_sk,cr_refunded_customer_sk,\
                                                   cr_refunded_cdemo_sk,cr_refunded_hdemo_sk,cr_refunded_addr_sk,\
                                                   cr_returning_customer_sk,cr_returning_cdemo_sk,cr_returning_hdemo_sk,\
                                                   cr_returning_addr_sk,cr_call_center_sk,cr_catalog_page_sk,cr_ship_mode_sk,\
                                                   cr_warehouse_sk,cr_reason_sk,cr_order_number,cr_return_quantity,cr_return_amount,\
                                                   cr_return_tax,cr_return_amt_inc_tax,cr_fee,cr_return_ship_cost,cr_refunded_cash,\
                                                   cr_reversed_charge,cr_store_credit,cr_net_loss",
                    "catalog_sales": "cs_sold_date_sk,cs_sold_time_sk,cs_ship_date_sk,cs_bill_customer_sk,cs_bill_cdemo_sk,\
                                                 cs_bill_hdemo_sk,cs_bill_addr_sk,cs_ship_customer_sk,cs_ship_cdemo_sk,cs_ship_hdemo_sk,\
                                                 cs_ship_addr_sk,cs_call_center_sk,cs_catalog_page_sk,cs_ship_mode_sk,cs_warehouse_sk,\
                                                 cs_item_sk,cs_promo_sk,cs_order_number,cs_quantity,cs_wholesale_cost,cs_list_price,\
                                                 cs_sales_price,cs_ext_discount_amt,cs_ext_sales_price,cs_ext_wholesale_cost,\
                                                 cs_ext_list_price,cs_ext_tax,cs_coupon_amt,cs_ext_ship_cost,cs_net_paid,\
                                                 cs_net_paid_inc_tax,cs_net_paid_inc_ship,cs_net_paid_inc_ship_tax,cs_net_profit",
                    "store_returns": "sr_returned_date_sk,sr_return_time_sk,sr_item_sk,sr_customer_sk,sr_cdemo_sk,\
                                                 sr_hdemo_sk,sr_addr_sk,sr_store_sk,sr_reason_sk,sr_ticket_number,sr_return_quantity,\
                                                 sr_return_amt,sr_return_tax,sr_return_amt_inc_tax,sr_fee,sr_return_ship_cost,\
                                                 sr_refunded_cash,sr_reversed_charge,sr_store_credit,sr_net_loss",
                    "store_sales": "ss_sold_date_sk,ss_sold_time_sk,ss_item_sk,ss_customer_sk,ss_cdemo_sk,ss_hdemo_sk,\
                                               ss_addr_sk,ss_store_sk,ss_promo_sk,ss_ticket_number,ss_quantity,ss_wholesale_cost,\
                                               ss_list_price,ss_sales_price,ss_ext_discount_amt,ss_ext_sales_price,ss_ext_wholesale_cost,\
                                               ss_ext_list_price,ss_ext_tax,ss_coupon_amt,ss_net_paid,ss_net_paid_inc_tax,ss_net_profit",
                }
                if table_name in switch.keys():
                    headers["columns"] = switch[table_name]

            res = self._stream_load(label, db, table_name, data, headers)
            tools.assert_equal(res["Status"], "Success", "Prepare %s data error: %s" % (data_name, res["Message"]))

    def execute_cmd(self, exec_url):
        cmd_template = "curl -XPOST -u {user}:{passwd} '" + exec_url + "'"
        cmd = cmd_template.format(user=self.mysql_user, passwd=self.mysql_password)
        res = subprocess.run(
            cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8", timeout=1800
        )
        return str(res)

    def post_http_request(self, exec_url) -> str:
        """Sends a POST request.

        Returns:
            the response content.
        """
        res = requests.post(exec_url, auth=HTTPBasicAuth(self.mysql_user, self.mysql_password))
        tools.assert_equal(200, res.status_code, f"failed to post http request [res={res}] [url={exec_url}]")
        return res.content.decode("utf-8")

    def get_http_request(self, exec_url, params=None) -> str:
        """Sends a GET request with optional query params and returns response text.

        Args:
            exec_url: Base URL such as http://fe_host:fe_port/log
            params: Optional dict of query parameters
        Returns:
            Response body as string.
        """
        res = requests.get(exec_url, params=params, auth=HTTPBasicAuth(self.mysql_user, self.mysql_password))
        tools.assert_equal(200, res.status_code, f"failed to get http request [res={res}] [url={exec_url}] [params={params}]")
        return res.content.decode("utf-8")

    def enable_fe_verbose_log(self, logger_names: List[str]):
        """Enable FE DEBUG loggers across all alive FEs via /log?add_verbose=...

        Args:
            logger_names: List of fully-qualified Java logger names (package + class),
                e.g. [
                    "com.starrocks.qe.QeProcessorImpl",
                    "com.starrocks.qe.scheduler.QueryRuntimeProfile",
                ]
                The value is passed directly to the FE /log endpoint as
                add_verbose=<logger_name>.
        """
        if not logger_names:
            return
        endpoints = self._get_fe_http_endpoints()
        for ep in endpoints:
            base = f"http://{ep['host']}:{ep['port']}/log"
            for logger_name in logger_names:
                log.info(f"Enable FE DEBUG logger on {ep['host']}:{ep['port']}: {logger_name}")
                self.get_http_request(base, params={"add_verbose": logger_name})

    def disable_fe_verbose_log(self, logger_names: List[str]):
        """Disable FE DEBUG loggers across all alive FEs via /log?del_verbose=...

        Args:
            logger_names: List of fully-qualified Java logger names (package + class),
                e.g. [
                    "com.starrocks.qe.QeProcessorImpl",
                    "com.starrocks.qe.scheduler.QueryRuntimeProfile",
                ]
                The value is passed directly to the FE /log endpoint as
                del_verbose=<logger_name>.
        """
        if not logger_names:
            return
        endpoints = self._get_fe_http_endpoints()
        for ep in endpoints:
            base = f"http://{ep['host']}:{ep['port']}/log"
            for logger_name in logger_names:
                log.info(f"Disable FE DEBUG logger on {ep['host']}:{ep['port']}: {logger_name}")
                self.get_http_request(base, params={"del_verbose": logger_name})

    def _get_fe_http_endpoints(self) -> List[Dict]:
        """Get http host and port of all FEs (alive preferred).

        Returns:
            List of dicts with keys: host, port
        """
        res = self.execute_sql("show frontends;", ori=True)
        tools.assert_true(res["status"], res["msg"])

        host_idx = None
        http_port_idx = None
        alive_idx = None
        for i, col_info in enumerate(res["desc"]):
            if col_info[0] == "IP":
                host_idx = i
            if col_info[0] == "HttpPort":
                http_port_idx = i
            if col_info[0] == "Alive":
                alive_idx = i

        # Strictly require expected columns
        tools.assert_true(host_idx is not None, "SHOW FRONTENDS missing IP column")
        tools.assert_true(http_port_idx is not None, "SHOW FRONTENDS missing HttpPort column")
        tools.assert_true(alive_idx is not None, "SHOW FRONTENDS missing Alive column")

        endpoints: List[Dict] = []
        for row in res["result"]:
            try:
                if alive_idx is not None and str(row[alive_idx]).lower() != "true":
                    continue
            except Exception:
                pass

            host = row[host_idx]
            port = row[http_port_idx]
            endpoints.append({"host": str(host), "port": str(port)})

        tools.assert_true(len(endpoints) > 0, "No alive FE endpoints found from SHOW FRONTENDS")

        return endpoints

    def manual_compact(self, database_name, table_name):
        sql = "show tablet from " + database_name + "." + table_name
        res = self.execute_sql(sql, True)
        tools.assert_true(res["status"], res["msg"])
        url = res["result"][0][20]

        pos = url.find("api")
        exec_url = url[0:pos] + "api/update_config?min_cumulative_compaction_num_singleton_deltas=0"
        res = self.execute_cmd(exec_url)
        print(res)

        exec_url = url[0:pos] + "api/update_config?base_compaction_interval_seconds_since_last_operation=0"
        res = self.execute_cmd(exec_url)
        print(res)

        exec_url = url[0:pos] + "api/update_config?cumulative_compaction_skip_window_seconds=1"
        res = self.execute_cmd(exec_url)
        print(res)

        exec_url = url.replace("compaction/show", "compact") + "&compaction_type=cumulative"
        res = self.execute_cmd(exec_url)
        print(res)

        exec_url = url.replace("compaction/show", "compact") + "&compaction_type=base"
        res = self.execute_cmd(exec_url)
        print(res)

    def wait_analyze_finish(self, database_name, table_name, sql):
        timeout = 300
        analyze_sql = "show analyze status where `Database` = 'default_catalog.%s'" % database_name
        res = self.execute_sql(analyze_sql, True)
        while timeout > 0:
            res = self.execute_sql(analyze_sql, True)
            if len(res["result"]) > 0:
                for table in res["result"]:
                    if table[2] == table_name and table[4] == "FULL" and table[6] == "SUCCESS":
                        break
                break
            else:
                time.sleep(1)
                timeout -= 1
        else:
            tools.assert_true(False, "analyze timeout")

        finished = False
        counter = 0
        while True:
            res = self.execute_sql(sql, True)
            tools.assert_true(res["status"], res["msg"])
            if str(res["result"]).find("Decode") > 0:
                finished = True
                break
            time.sleep(5)
            if counter > 10:
                break
            counter = counter + 1

        tools.assert_true(finished, "analyze timeout")

    def wait_compaction_finish(self, table_name: str, expected_num_segments: int):
        timeout = 300
        scan_table_sql = (
            f"SELECT /*+SET_VAR(enable_profile=true,enable_async_profile=false,enable_rewrite_simple_agg_to_meta_scan=false)*/ COUNT(1) FROM {table_name}"
        )
        # PhySegmentsCount counts each segment once; SegmentsReadCount counts it once per split that reads
        # it, and is the only one a shared-nothing or older build reports.
        fetch_segments_sql = r"""
            with profile as (
                select unnest as line from (values(1))t(v) join unnest(split(get_query_profile(last_query_id()), "\n"))
            )
            select coalesce(
                max(if(line like "%- PhySegmentsCount%",
                       regexp_extract(line, ".*- PhySegmentsCount: (?:.*\\()?(\\d+)\\)?", 1), null)),
                max(if(line like "%- SegmentsReadCount%",
                       regexp_extract(line, ".*- SegmentsReadCount: (?:.*\\()?(\\d+)\\)?", 1), null))) as value
            from profile
            where line like "%- PhySegmentsCount%" or line like "%- SegmentsReadCount%"
        """

        while timeout > 0:
            res = self.execute_sql(scan_table_sql)
            tools.assert_true(res["status"], f'Fail to execute scan_table_sql, error=[{res["msg"]}]')

            res = self.execute_sql(fetch_segments_sql)
            tools.assert_true(res["status"], f'Fail to execute fetch_segments_sql, error=[{res["msg"]}]')

            if res["result"] == str(expected_num_segments):
                break

            time.sleep(1)
            timeout -= 1
        else:
            tools.assert_true(False, "wait compaction timeout")

    def wait_no_running_compaction(self, table_name: str, timeout: int = 60):
        """Wait until the FE no longer tracks a compaction job of table_name as running.

        A compaction becomes visible before CompactionScheduler drops its job on the next 1s loop, and
        until then every loop resets the partition's priority. An ALTER TABLE ... COMPACT sent in that
        window is wiped and never runs, so call this before compacting a table again. A running job has
        no FinishTime in SHOW PROC '/compactions'.
        """
        res = self.execute_sql("SELECT DATABASE()", True)
        tools.assert_true(res["status"], f'Fail to read current database, error=[{res["msg"]}]')
        tools.assert_true(res["result"] and res["result"][0][0], "No current database selected")
        partition_prefix = f"{res['result'][0][0]}.{table_name}."
        empty_values = (None, "", "NULL", "None")
        deadline = time.monotonic() + timeout
        while True:
            res = self.execute_sql("SHOW PROC '/compactions'", True)
            tools.assert_true(res["status"], f'Fail to read compactions, error=[{res["msg"]}]')
            columns = [col[0] for col in res["desc"]]
            rows = [dict(zip(columns, values)) for values in res["result"]]
            running = [
                row for row in rows if row["Partition"].startswith(partition_prefix) and row["FinishTime"] in empty_values
            ]
            if not running:
                return
            tools.assert_true(
                time.monotonic() < deadline, f"Compaction of {table_name} still running after {timeout}s: {running}"
            )
            time.sleep(0.5)

    def wait_compaction_committed(self, table_name: str, version_before, timeout: int = 60):
        """Block until a compaction of `table_name` commits, i.e. until the tablet's visible
        version moves past `version_before`.

        `ALTER TABLE ... COMPACT` is fire-and-forget on shared-data tables: CompactionHandler only
        raises the partition's priority to MANUAL_COMPACT and returns, CompactionScheduler
        dispatches it on a 1s loop, and the CN runs it asynchronously. SQL exposes no synchronous
        completion signal, which is why these cases used to sleep a fixed 30s -- pure wall clock
        when compaction is quick, and still not enough when it is not.
        """
        sql = (
            "SELECT MAX(t.MAX_VERSION) FROM information_schema.be_tablets t, "
            "information_schema.tables_config c "
            "WHERE t.TABLE_ID = c.TABLE_ID AND c.TABLE_NAME = '%s' "
            "AND c.TABLE_SCHEMA = DATABASE()" % table_name
        )
        deadline = time.time() + timeout
        while time.time() < deadline:
            res = self.execute_sql(sql, True)
            tools.assert_true(res["status"], f'Fail to read MAX_VERSION, error=[{res["msg"]}]')
            rows = list(res["result"])
            if rows and rows[0][0] is not None and int(rows[0][0]) > int(version_before):
                return
            time.sleep(0.5)
        tools.assert_true(False, "compaction of %s did not commit within %ss" % (table_name, timeout))

    def wait_parallel_compaction_finished(self, table_name: str, timeout: int = 60):
        """Wait for a completed parallel compaction of a fresh, single-tablet test table.

        Callers must use a unique database/table so its compaction history cannot contain an
        earlier run, and one tablet because the profile sums subtask counts across tablets.
        Output rowsets can be merged across subtasks, so use the profile to prove parallelism.
        """
        res = self.execute_sql("SELECT DATABASE()", True)
        tools.assert_true(res["status"], f'Fail to read current database, error=[{res["msg"]}]')
        tools.assert_true(res["result"] and res["result"][0][0], "No current database selected")
        partition_prefix = f"{res['result'][0][0]}.{table_name}."
        empty_values = (None, "", "NULL", "None")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            res = self.execute_sql("SHOW PROC '/compactions'", True)
            tools.assert_true(res["status"], f'Fail to read compactions, error=[{res["msg"]}]')
            # Read columns by name because newer servers also include a Warehouse column.
            columns = [col[0] for col in res["desc"]]
            for values in res["result"]:
                row = dict(zip(columns, values))
                if not row["Partition"].startswith(partition_prefix) or row["FinishTime"] in empty_values:
                    continue
                tools.assert_true(
                    row["Error"] in empty_values, f"Compaction of {table_name} failed: {row['Error']}"
                )
                tools.assert_true(
                    row["Profile"] not in empty_values, f"Completed compaction of {table_name} has no profile"
                )
                profile = json.loads(row["Profile"])
                tools.assert_true(
                    profile.get("sub_task_count", 0) > 1,
                    f"Compaction of {table_name} was not parallel: {row['Profile']}",
                )
                return
            time.sleep(0.5)
        tools.assert_true(False, f"Parallel compaction of {table_name} did not finish within {timeout}s")

    def _get_backend_http_endpoints(self) -> List[Dict]:
        """Get the http host and port of all the backends.

        Returns:
            a dict list, each of which contains the key "host" and "host" of a backend.
        """
        res = self.execute_sql("show backends;", ori=True)
        tools.assert_true(res["status"], res["msg"])
        rows = list(res["result"])

        # Shared-data clusters run compute nodes (possibly alongside backends);
        # a config update must reach every worker, so take the union of both
        # lists. On shared-nothing clusters the compute-node list is empty and
        # behavior is unchanged.
        res = self.execute_sql("show compute nodes;", ori=True)
        tools.assert_true(res["status"], res["msg"])
        rows.extend(res["result"])

        tools.assert_true(len(rows) > 0, "no backends or compute nodes found")

        backends = []
        for row in rows:
            backends.append(
                {
                    "host": row[1],
                    "port": row[4],
                }
            )

        return backends

    def check_cluster_status(self):
        """Check the cluster status."""

        if not self.check_status:
            return

        err_msg = ""
        res = self.execute_sql("show backends;", ori=True)
        tools.assert_true(res["status"], res["msg"])

        for row in res["result"]:
            be_alive_str = str(row[8])
            if be_alive_str != "true":
                err_msg += f"BE({row[1]}:{row[4]}) is not alive.\n"

        if err_msg != "":
            raise SkipTest(f"cluster status check failed, {err_msg}")

    def update_be_config(self, key, value):
        """Update the config to all the backends."""
        backends = self._get_backend_http_endpoints()
        for backend in backends:
            exec_url = f"http://{backend['host']}:{backend['port']}/api/update_config?{key}={value}"
            print(f"post {exec_url}")
            res = self.post_http_request(exec_url)

            res_json = json.loads(res)
            tools.assert_dict_contains_subset(
                {"status": "OK"}, res_json, f"failed to update be config [response={res}] [url={exec_url}]"
            )

    def get_resource_group_id(self, name):
        res = self.execute_sql(f"show resource group {name};", ori=True)
        tools.assert_true(res["status"], res["msg"])
        return res["result"][0][1]

    def get_backend_cpu_cores(self):
        res = self.execute_sql("show backends;", ori=True)
        tools.assert_true(res["status"], res["msg"])
        for i, col_info in enumerate(res["desc"]):
            if col_info[0] == "CpuCores":
                return res["result"][0][i]

        tools.assert_true(False, f"failed to get backend cpu cores [res={res}]")

    def get_any_worker_node_id(self) -> str:
        """Return the id of one node that can run ADMIN EXECUTE.

        Takes the union of backends and compute nodes, the way _get_backend_http_endpoints()
        does: a shared-data cluster may run only compute nodes, and ADMIN EXECUTE resolves a
        numeric id through getBackendOrComputeNode(), so either kind serves. Which node is
        picked does not matter for anything per-process and identical everywhere.
        """
        node_ids = self.get_all_backend_ids() or self.get_all_compute_node_ids()

        tools.assert_true(len(node_ids) > 0, "no backend or compute node to run ADMIN EXECUTE on")
        return node_ids[0]

    def assert_node_script_prints(self, node_id, script, pattern):
        """Run a Wren script on `node_id` and match what it printed against a regex.

        The regex lives here because a `function:` result is compared for equality, and the
        printed text carries per-cluster numbers.
        """
        sql = "admin execute on %s '%s'" % (node_id, script)
        res = self.execute_sql(sql, ori=True)
        tools.assert_true(res["status"], "%s failed: %s" % (sql, res.get("msg", "")))

        printed = "\n".join("\t".join(str(cell) for cell in row) for row in res["result"])
        tools.assert_regex(
            printed,
            pattern,
            "ADMIN EXECUTE result does not match\n- [script]: %s\n- [exp]: %s\n- [act]: %s"
            % (script, pattern, printed),
        )
        return "OK"

    def _alive_node_ids(self, sql, id_column_names) -> List[str]:
        """Ids of the alive rows of a `show backends`/`show compute nodes` style result.

        Both listings include dead nodes, so the Alive column decides. It is only ignored when
        the column is absent, in which case every row is returned rather than none.
        """
        res = self.execute_sql(sql, ori=True)
        tools.assert_true(res["status"], res["msg"])

        alive_idx = None
        id_idx = None
        for i, col_info in enumerate(res["desc"]):
            if col_info[0] == "Alive":
                alive_idx = i
            if col_info[0] in id_column_names:
                id_idx = i
        if id_idx is None:
            id_idx = 0

        node_ids: List[str] = []
        if alive_idx is not None:
            for row in res["result"]:
                try:
                    if str(row[alive_idx]).lower() == "true":
                        node_ids.append(str(row[id_idx]))
                except Exception:
                    continue
        else:
            for row in res["result"]:
                node_ids.append(str(row[id_idx]))

        return node_ids

    def get_all_backend_ids(self) -> List[str]:
        """Return ids of all alive backends (fallback to all rows if Alive not found)."""
        return self._alive_node_ids("show backends;", ("BackendId", "BackendID", "BackendId "))

    def get_all_compute_node_ids(self) -> List[str]:
        """Return ids of all alive compute nodes (empty on a shared-nothing cluster)."""
        return self._alive_node_ids("show compute nodes;", ("ComputeNodeId", "ComputeNodeID"))

    def set_vlog_level_for_all_be(self, prefixes, level: int):
        """Set VLOG level for one or more file-prefix patterns on all alive backends.

        Args:
            prefixes: str or List[str]. File base-name prefix with optional '*' wildcard,
                e.g. "fragment_mgr*" or ["fragment_mgr*", "plan_fragment_executor*"]
            level: int VLOG level to set (e.g. 0..10)
        """
        if isinstance(prefixes, str):
            prefix_list = [prefixes]
        else:
            prefix_list = list(prefixes)
        be_ids = self.get_all_backend_ids()
        for be_id in be_ids:
            for prefix in prefix_list:
                sql = (
                    f"admin execute on {be_id} 'VLogCntl.getInstance().setLogLevel(\"{prefix}\", {level}) ';"
                )
                res = self.execute_sql(sql, True)
                tools.assert_true(res["status"], f"fail to set VLOG on BE {be_id}, res={res}")

    def assert_table_cardinality(self, sql, rows):
        """
        assert table with an expected row counts
        """
        res = self.execute_sql(sql, True)
        expect = r"cardinality=" + rows
        match = re.search(expect, str(res["result"]))
        print(expect)
        tools.assert_true(match, "expected cardinality: " + rows + ". but found: " + str(res["result"]))

    def wait_refresh_dictionary_finish(self, name, check_status):
        """
        wait dictionary refresh job finish and return status
        """
        status = ""
        while True:
            res = self.execute_sql(
                "SHOW DICTIONARY %s" % name,
                True,
            )

            status = res["result"][0][7]
            if status != "REFRESHING" and status != "COMMITTING":
                break
            time.sleep(0.5)
        tools.assert_equal(check_status, status, "wait refresh dictionary finish error")

    def set_first_tablet_bad_and_recover(self, table_name):
        """
        set table first tablet as bad replica and recover until success
        """
        res = self.execute_sql(
            "SHOW TABLET FROM %s" % table_name,
            True,
        )

        tablet_id = res["result"][0][0]
        backend_id = res["result"][0][2]

        res = self.execute_sql(
            "ADMIN SET REPLICA STATUS PROPERTIES('tablet_id' = '%s', 'backend_id' = '%s', 'status' = 'bad')"
            % (tablet_id, backend_id),
            True,
        )

        time.sleep(20)

        while True:
            res = self.execute_sql(
                "SHOW TABLET FROM %s" % table_name,
                True,
            )

            if len(res["result"]) != 2:
                time.sleep(0.5)
            else:
                break

    def assert_is_identical_explain_plan(self, query1, query2):
        """
        assert whether two plans from query1 and query2 are identical
        """
        sql1 = "explain %s" % query1
        sql2 = "explain %s" % query2
        res1 = self.execute_sql(sql1, True)
        res2 = self.execute_sql(sql2, True)
        tools.assert_true(
            res1 == res2, "assert two plans are different, plan1: {}, plan2: {}".format(res1["result"], res2["result"])
        )

    @staticmethod
    def _query_result_text(result):
        """
        Text of a query result to search expectations in: the cells as they are, joined by tab within a row and by
        newline between rows, i.e. what a MySQL client shows. str() of the result tuple is not used, because it
        escapes quotes (a cell holding both ' and " is printed as '...\\'...'), so an expectation with a single
        quote would never match it.
        """
        if not isinstance(result, (list, tuple)):
            return str(result)
        rows = [row if isinstance(row, (list, tuple)) else (row,) for row in result]
        return "\n".join("\t".join(str(cell) for cell in row) for row in rows)

    def assert_query_contains(self, query, *expects):
        """
        assert explain result contains expect string
        """
        res = self.execute_sql(query, True)
        haystack = self._query_result_text(res["result"])
        for expect in expects:
            tools.assert_true(
                expect in haystack,
                "assert expect {} is not found in result:\n{}".format(expect, haystack),
            )

    def assert_query_not_contains(self, query, *expects):
        """
        assert query result does not contain expect string
        """
        res = self.execute_sql(query, True)
        haystack = self._query_result_text(res["result"])
        for expect in expects:
            tools.assert_true(
                expect not in haystack,
                "assert expect {} is unexpectedly found in result:\n{}".format(expect, haystack),
            )

    def print_query_columns(self, query, *columns):
        """
        Run `query` and print only the named columns, one row per line, tab separated.

        SHOW statements answer with job ids, timestamps and progress counters that differ on every
        run, so their output cannot go into an R file as it stands. Projecting to the columns that
        are stable makes the rest recordable -- which is worth more than asserting a substring is
        or is not present, because the recorded rows say what actually came back.

        Column names are matched against the result's own description, case-insensitively, and an
        unknown name fails rather than silently projecting nothing.
        """
        res = self.execute_sql(query, True)
        tools.assert_true(res["status"], "execute failed: %s, sql: %s" % (res["msg"], query))

        names = [col[0] for col in res["desc"]]
        indexes = []
        for column in columns:
            matched = [i for i, name in enumerate(names) if name.lower() == str(column).lower()]
            tools.assert_true(
                len(matched) == 1,
                "column %s is not one of %s, sql: %s" % (column, names, query),
            )
            indexes.append(matched[0])

        return "\n".join("\t".join(str(row[i]) for i in indexes) for row in res["result"])

    def assert_query_contains_times(self, query, expect, expected_times: int):
        """
        Assert query result contains `expect` exactly `expected_times` times.

        This is useful for validating trace outputs, e.g. making sure a specific optimizer phase
        runs only once.
        """
        res = self.execute_sql(query, True)
        haystack = self._query_result_text(res["result"])
        actual_times = haystack.count(str(expect))
        tools.assert_true(
            actual_times == int(expected_times),
            "assert expect {} appears {} times (expected {}), result: {}".format(
                expect, actual_times, expected_times, res["result"]
            ),
        )

    def assert_table_distribution(self, table_name, distribute_type, distribute_key=None, bucket_num=None):
        """
        Assert how a table is distributed.

        Reads information_schema.tables_config rather than matching text out of SHOW
        CREATE TABLE. The DDL text is not portable: shared-data emits storage_volume,
        datacache.enable and file_bundling where shared-nothing emits replicated_storage
        and fast_schema_evolution, and replication_num follows the BE count. A case that
        asserts the whole DDL therefore has to be tagged @native and stops running in
        half of CI, even when the thing it cares about -- the distribution -- is
        identical in both. tables_config exposes the distribution as its own columns, so
        the assertion says what it means and survives both modes.

        :param table_name:      table to check, in the session's current database
        :param distribute_type: "HASH" or "RANDOM", case-insensitive
        :param distribute_key:  distribution columns, e.g. "k" or "k, k1". Backticks,
                                spacing and case are normalised, so "k,k1", "`k`, `k1`"
                                and "K, K1" are all equal -- column identifiers are
                                case-insensitive, and the catalog stores them folded,
                                so comparing them literally would fail on DDL that
                                spelled the column differently. Omit for RANDOM.
        :param bucket_num:      expected bucket count. Omit when the table was created
                                with `distributed by hash(k)` and no bucket count: the
                                number is assigned dynamically, tables_config reports 0,
                                and asserting it would pin an implementation detail.
        """

        def _normalise_key(key):
            if key is None:
                return None
            return ", ".join(part.strip().strip("`").lower() for part in str(key).split(",") if part.strip())

        sql = (
            "select DISTRIBUTE_TYPE, DISTRIBUTE_KEY, DISTRIBUTE_BUCKET "
            "from information_schema.tables_config "
            "where TABLE_SCHEMA = database() and TABLE_NAME = '%s'" % table_name
        )
        res = self.execute_sql(sql, True)
        tools.assert_true(res["status"], "query tables_config failed: %s" % res.get("msg"))
        tools.assert_equal(
            1,
            len(res["result"]),
            "expect exactly one row in tables_config for table '%s' in the current "
            "database, got %s -- is the table missing, or is no database selected?"
            % (table_name, len(res["result"])),
        )

        actual_type, actual_key, actual_bucket = res["result"][0]

        tools.assert_equal(
            str(distribute_type).upper(),
            str(actual_type).upper(),
            "table '%s' distribute type mismatch" % table_name,
        )

        if distribute_key is not None:
            tools.assert_equal(
                _normalise_key(distribute_key),
                _normalise_key(actual_key),
                "table '%s' distribute key mismatch" % table_name,
            )

        if bucket_num is not None:
            tools.assert_equal(
                int(bucket_num),
                int(actual_bucket),
                "table '%s' bucket num mismatch" % table_name,
            )

    def assert_query_error_contains(self, query, *expects):
        """
        assert error message contains expect string
        """
        res = self.execute_sql(query, True)
        for expect in expects:
            haystack = str(res["msg"])
            tools.assert_true(
                haystack.find(expect) > 0,
                "assert expect {} is not found in plan {}".format(expect, haystack),
            )

    def assert_explain_contains(self, query, *expects):
        """
        assert explain result contains expect string
        """
        sql = "explain %s" % query
        res = self.execute_sql(sql, True)
        for expect in expects:
            tools.assert_true(
                str(res["result"]).find(expect) > 0,
                "assert expect {} is not found in plan {}".format(expect, res["result"]),
            )

    def assert_explain_matches(self, query, *expects):
        """
        assert explain result matches every expect pattern

        The contains form covers almost every case. This one is for an expectation that is
        only meaningful with a wildcard in the middle of it -- a residual predicate on some
        column of a table, say, where the plan's slot numbering is not what is being
        asserted and pinning it would make the case brittle.
        """
        sql = "explain %s" % query
        res = self.execute_sql(sql, True)
        for expect in expects:
            tools.assert_regex(
                str(res["result"]),
                expect,
                "assert expect {} does not match plan {}".format(expect, res["result"]),
            )

    def assert_explain_not_contains(self, query, *expects):
        """
        assert explain result contains expect string
        """
        sql = "explain %s" % query
        res = self.execute_sql(sql, True)
        for expect in expects:
            tools.assert_true(str(res["result"]).find(expect) == -1, "assert expect %s is found in plan" % (expect))

    def assert_explain_verbose_contains(self, query, *expects):
        """
        assert explain verbose result contains expect string
        """
        sql = "explain verbose %s" % (query)
        res = self.execute_sql(sql, True)
        tools.assert_true(res["status"], res["msg"])
        for expect in expects:
            plan_string = "\n".join(item[0] for item in res["result"])
            tools.assert_true(
                plan_string.find(expect) > 0,
                "verbose plan of sql (%s) assert expect %s is not found in plan: %s" % (query, expect, plan_string),
            )

    def assert_explain_verbose_not_contains(self, query, *expects):
        """
        assert explain verbose result does NOT contain expect string
        """
        sql = "explain verbose %s" % (query)
        res = self.execute_sql(sql, True)
        tools.assert_true(res["status"], res["msg"])
        plan_string = "\n".join(item[0] for item in res["result"])
        for expect in expects:
            tools.assert_true(
                plan_string.find(expect) == -1,
                "verbose plan of sql (%s) assert expect %s is found in plan: %s" % (query, expect, plan_string),
            )

    def assert_explain_costs_contains(self, query, *expects):
        """
        assert explain costs result contains expect string
        """
        sql = "explain costs %s" % query
        res = self.execute_sql(sql, True)
        for expect in expects:
            plan_string = "\n".join(item[0] for item in res["result"])
            tools.assert_true(
                str(res["result"]).find(expect) > 0,
                "assert expect %s is not found in plan:\n %s" % (expect, plan_string),
            )

    def assert_explain_costs_cardinality_between(self, query, low, high):
        """
        assert every scan node's estimated cardinality in explain costs (`cardinality=N`, or `cardinality: N` as an
        HDFS scan prints it) lies in [low, high]; the cardinalities of the other nodes are not checked.
        For an estimate that may legitimately move within bounds (e.g. a predicate left to a default selectivity),
        where pinning the exact number makes the case brittle.
        """
        sql = "explain costs %s" % query
        res = self.execute_sql(sql, True)
        plan_string = "\n".join(item[0] for item in res["result"])
        # split the plan into node blocks at the node headers (`  0:HdfsScanNode`, `  |----3:EXCHANGE`) and read the
        # first cardinality of each scan node's block
        cardinalities = []
        in_scan = False
        for line in plan_string.split("\n"):
            header = re.match(r"^[\s|-]*\d+:(\S+)", line)
            if header:
                in_scan = header.group(1).endswith("ScanNode")
                continue
            if in_scan:
                found = re.search(r"cardinality(?:=|: )(\d+)", line)
                if found:
                    cardinalities.append(int(found.group(1)))
                    in_scan = False
        tools.assert_true(len(cardinalities) > 0, "no scan cardinality found in plan:\n %s" % plan_string)
        for cardinality in cardinalities:
            tools.assert_true(
                low <= cardinality <= high,
                "cardinality %d is not in [%d, %d] in plan:\n %s" % (cardinality, low, high, plan_string),
            )

    def get_col_stats_from_explain_costs(self, query, col_name):
        """
        Run EXPLAIN COSTS and return the column statistics line for the given column.
        The returned string (e.g. 'col_name-->[min, max, nullFrac, size, ndv] TYPE') is
        captured by --record so it can be validated on future runs without hardcoding values.
        """
        sql = "explain costs %s" % query
        res = self.execute_sql(sql, True)
        plan_string = "\n".join(item[0] for item in res["result"])
        for line in plan_string.split("\n"):
            stripped = line.strip()
            if stripped.startswith("* %s-->" % col_name):
                return stripped.lstrip("* ")
        return None

    def get_query_stats_source(self, query, table):
        """
        Execute `query` with profiling enabled and return the StatsSource recorded in the query
        profile for the scan whose table label ends with `table` (the label is the qualified table
        name, e.g. 'catalog.db.tbl', so passing just 'tbl' is enough). Returns the name of the source
        (NONE / TABLE_METADATA / TABLE_METADATA_WITH_ANALYZE / ANALYZE / ANALYZE_PARTITIONS), or None if no
        matching StatsSource entry is found.
        """
        # Enable synchronous profile so it is available immediately after the query returns.
        self.execute_sql("set enable_profile = true", True)
        self.execute_sql("set enable_async_profile = false", True)
        res = self.execute_sql(query, True)
        tools.assert_true(res["status"], "run query failed: %s" % res["msg"])

        query_id = self.get_last_query_id()
        tools.assert_true(query_id is not None, "failed to get last query id for: %s" % query)

        profile_res = self.execute_sql("select get_query_profile('%s')" % query_id, True)
        tools.assert_true(profile_res["status"], "get query profile failed: %s" % profile_res["msg"])
        profile_text = "\n".join(str(item[0]) for item in profile_res["result"])

        # StatsSource entries render as "- <qualified_table_name>: <SOURCE>" under the
        # "StatsSource:" section of the profile.
        for line in profile_text.split("\n"):
            m = re.match(r"-\s+(\S+):\s+([A-Z_]+)\s*$", line.strip())
            if m and (m.group(1) == table or m.group(1).endswith("." + table)):
                return m.group(2)
        return None

    def assert_stats_source(self, query, table, expect_source):
        """
        Assert the StatsSource of the scan on `table` in the query profile of `query`
        equals `expect_source` (a StatsSource name, e.g. TABLE_METADATA_WITH_ANALYZE).
        """
        actual = self.get_query_stats_source(query, table)
        tools.assert_equal(
            expect_source, actual,
            "stats source of table [%s] expect [%s] but got [%s]" % (table, expect_source, actual),
        )

    def assert_show_stats_meta_contains(self, predicate, *expects):
        """
        assert show stats meta with predicate contains expect string
        """
        sql = "show stats meta %s" % predicate
        res = self.execute_sql(sql, True)
        for expect in expects:
            # Concatenate all tuples in res['result'] into a single string
            meta_string = "\n".join("\t".join(item) for item in res["result"])
            tools.assert_true(
                str(res["result"]).find(expect) > 0,
                "assert expect %s is not found in show stats meta:\n %s" % (expect, meta_string),
            )

    def assert_trace_values_contains(self, query, *expects):
        """
        assert trace values result contains expect string
        """
        sql = "trace values %s" % query
        res = self.execute_sql(sql, True)
        for expect in expects:
            tools.assert_true(
                str(res["result"]).find(expect) > 0,
                "assert expect %s is not found in plan, error msg is %s" % (expect, str(res["result"])),
            )

    def assert_prepare_execute(self, db, query, params=()):
        conn = mysql.connector.connect(
            host=self.mysql_host, user=self.mysql_user, password="", port=self.mysql_port, database=db
        )
        cursor = conn.cursor(prepared=True)

        try:
            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            cursor.fetchall()
        except mysql.connector.Error as e:
            tools.assert_true(1 == 0, e)

        finally:
            cursor.close()
            conn.close()

    def assert_prepare_execute_varchar_metadata(self, db, query, expected_prepare_len, expected_execute_len=None,
                                                session_vars=None):
        client = self.mysql_stmt_metadata_client_class(
            host=self.mysql_host,
            port=int(self.mysql_port),
            user=self.mysql_user,
            password=self.mysql_password,
            database=db,
        )
        client.connect()
        try:
            for assignment in session_vars or []:
                client.query(f"SET {assignment}")
            statement_id, num_params, prepare_columns = client.prepare(query)
            execute_columns = client.execute_and_fetch_metadata(statement_id, num_params)
            client.close_statement(statement_id)
        finally:
            client.close()
        tools.assert_true(prepare_columns, "prepared statement returns no prepare metadata columns")
        tools.assert_true(execute_columns, "prepared statement returns no execute metadata columns")

        prepare_column = prepare_columns[0]
        execute_column = execute_columns[0]
        if expected_execute_len is None:
            expected_execute_len = expected_prepare_len

        summary = (
            "prepare[%s raw=%s normalized=%s charset=%s; expected_prepare=%s] "
            "execute[%s raw=%s normalized=%s charset=%s; expected_execute=%s]"
            % (
                prepare_column.type_name,
                prepare_column.column_length,
                prepare_column.normalized_length,
                prepare_column.charset,
                int(expected_prepare_len),
                execute_column.type_name,
                execute_column.column_length,
                execute_column.normalized_length,
                execute_column.charset,
                int(expected_execute_len),
            )
        )
        self_print("[PREPARE_EXECUTE_VARCHAR_METADATA] %s" % summary)
        log.info("[PREPARE_EXECUTE_VARCHAR_METADATA] sql=%s %s" % (query, summary))

        tools.assert_equal(
            int(expected_prepare_len),
            prepare_column.normalized_length,
            "prepare metadata length mismatch, sql=%s, expected_prepare_len=%s, expected_execute_len=%s, "
            "prepare_type=%s, prepare_len=%s(raw=%s), execute_type=%s, execute_len=%s(raw=%s)"
            % (query, int(expected_prepare_len), int(expected_execute_len),
               prepare_column.type_name, prepare_column.normalized_length, prepare_column.column_length,
               execute_column.type_name, execute_column.normalized_length, execute_column.column_length),
        )
        tools.assert_equal(
            int(expected_execute_len),
            execute_column.normalized_length,
            "execute metadata length mismatch, sql=%s, expected_prepare_len=%s, expected_execute_len=%s, "
            "prepare_type=%s, prepare_len=%s(raw=%s), execute_type=%s, execute_len=%s(raw=%s)"
            % (query, int(expected_prepare_len), int(expected_execute_len),
               prepare_column.type_name, prepare_column.normalized_length, prepare_column.column_length,
               execute_column.type_name, execute_column.normalized_length, execute_column.column_length),
        )

    def execute_prepared_sql(self, sql, params):
        return self.mysql_prepared_stmt_lib.execute_prepared(sql, params)

    def execute_prepared_sql_again(self, params):
        """
        run the statement of the last execute_prepared_sql() again without preparing it again
        """
        return self.mysql_prepared_stmt_lib.execute_prepared_again(params)

    def execute_with_prepared_connection(self, sql):
        return self.mysql_prepared_stmt_lib.execute(sql)

    def assert_execute_prepared_sql_again_fails(self, params, expect):
        """
        run the statement of the last execute_prepared_sql() again and assert that it fails with that message
        """
        try:
            res = self.mysql_prepared_stmt_lib.execute_prepared_again(params)
        except mysql.connector.Error as e:
            tools.assert_in(expect, str(e))
        else:
            tools.assert_true(False, "expected the error '%s', but the query returned %s" % (expect, res))

    def assert_trace_times_contains(self, query, *expects):
        """
        assert trace times result contains expect string
        """
        sql = "trace times %s" % query
        res = self.execute_sql(sql, True)
        for expect in expects:
            tools.assert_true(
                str(res["result"]).find(expect) > 0,
                "assert expect %s is not found in plan, error msg is %s" % (expect, str(res["result"])),
            )

    def assert_clear_stale_stats(self, query, expect_num):
        timeout = 300
        num = 0
        while timeout > 0:
            res = self.execute_sql(query)
            num = res["result"]
            if int(num) < expect_num:
                break
            time.sleep(10)
            timeout -= 10
        else:
            tools.assert_true(False, "clear stale column stats timeout. The number of stale column stats is %s" % num)

    def print_table_partitions_num(self, table_name) -> str:
        res = self.execute_sql("SHOW PARTITIONS FROM %s" % table_name, True)
        tools.assert_true(res["status"], "show table partitions error")
        ans = res["result"]
        return str(len(ans))

    def print_plan_partition_selected_num(self, sql, table_name) -> str:
        res = self.execute_sql("EXPLAIN %s" % sql, True)
        tools.assert_true(res["status"], "explain sql error")
        plan = res["result"]
        tools.assert_true(len(plan) > 0, "explain sql result is empty")

        lines = str(plan).split("\n")
        # Search for the table scan node for the specified table
        for line in lines:
            if f"TABLE: {table_name}".lower() in line.lower():
                # Now look forward in the following lines for the partitions information
                idx = lines.index(line)
                for i in range(idx, min(idx + 10, len(lines))):  # Check next 10 lines max
                    if "partitions=" in lines[i]:
                        parts = lines[i].split("partitions=")
                        if len(parts) > 1:
                            partition_info = parts[1].split(",")[0].replace("'", "").strip()
                            return partition_info

    def assert_table_partitions_num(self, table_name, expect_num):
        res = self.execute_sql("SHOW PARTITIONS FROM %s" % table_name, True)
        tools.assert_true(res["status"], "show schema change task error")
        ans = res["result"]
        tools.assert_true(len(ans) == expect_num, "The number of partitions is %s" % len(ans))

    def wait_table_rowcount_not_empty(self, table, max_times=300):
        times = 0
        rc = 0
        sql = "show partitions from " + table
        while times < max_times:
            result = self.execute_sql(sql, True)
            if len(result["result"]) > 0:
                rc = int(result["result"][0][-4])
                log.info(rc)
                if rc > 0:
                    break
            time.sleep(1)
            times += 1
        tools.assert_true(True, "wait row count > 0 error, max_times:" + str(max_times))

    def assert_cache_select_is_success(self, query):
        """
        Check cache select is success, make sure that read_cache_size + write_cache_size > 0
        """
        res = self.execute_sql(
            query,
            True,
        )
        result = res["result"][0]
        # remove unit
        read_cache_size = int(result[0].replace("B", "").replace("KB", ""))
        write_cache_size = int(result[1].replace("B", "").replace("KB", ""))
        tools.assert_true(
            read_cache_size + write_cache_size > 0,
            "cache select is failed, read_cache_size + write_cache_size must larger than 0 bytes",
        )

    def assert_show_stats_meta(self, sql=None, exp=None):
        if sql is None:
            sql = "show stats meta"

        res = self.execute_sql(sql, ori=True)
        if not res["status"]:
            return {"status": False, "msg": res["msg"]}

        column_names = [desc[0] for desc in res["desc"]]

        skip_columns = ["UpdateTime", "TabletStatsReportTime", "TableUpdateTime"]
        time_related_columns = []
        for i, col_name in enumerate(column_names):
            if col_name in skip_columns:
                time_related_columns.append(i)

        act = []
        for row in res["result"]:
            processed_row = []
            for i, value in enumerate(row):
                if i not in time_related_columns:
                    processed_row.append(value)
            act.append(processed_row)

        log.info("[check regex]: %s" % exp[len(REGEX_FLAG) :])
        tools.assert_regex(
            r"%s" % str(act),
            exp[len(REGEX_FLAG) :],
            "sql result not match regex:\n- [SQL]: %s\n- [exp]: %s\n- [act]: %s\n---"
            % (self_print(sql, need_print=True), exp[len(REGEX_FLAG) :], act),
        )

    @staticmethod
    def regex_match(check_str: str, pattern: str):
        if re.fullmatch(pattern, check_str):
            return True

        return False

    def get_transaction_meta(self, db_name, label, column_separator, *column_names):
        """
        Get transaction metadata by label and column names.
        :param db_name: database name
        :param label: transaction label
        :param column_separator: separator for concatenating column values
        :param column_names: column names to retrieve
        :return: concatenated column values or error message if not found
        """
        # Column name to index mapping based on show proc output
        column_mapping = {
            'TransactionId': 0,
            'Label': 1,
            'Coordinator': 2,
            'TransactionStatus': 3,
            'LoadJobSourceType': 4,
            'PrepareTime': 5,
            'PreparedTime': 6,
            'CommitTime': 7,
            'PublishTime': 8,
            'FinishTime': 9,
            'Reason': 10,
            'ErrorReplicasCount': 11,
            'ListenerId': 12,
            'TimeoutMs': 13,
            'PreparedTimeoutMs': 14,
            'ErrMsg': 15
        }
        
        sql = f"show proc '/transactions/{db_name}/finished'"
        log.info(f"Executing SQL: {sql}")
        result = self.execute_sql(sql, True)
        
        if not result["status"]:
            error_msg = f"Failed to execute SQL: {result}"
            log.error(error_msg)
            return error_msg
            
        if "result" not in result or len(result["result"]) == 0:
            error_msg = f"No transactions found in database {db_name}"
            log.info(error_msg)
            return error_msg
            
        log.info(f"Found {len(result['result'])} transactions in database {db_name}")
        
        # Find the row matching the label
        target_row = None
        for row in result["result"]:
            if len(row) > 1 and row[1] == label:  # Label is at index 1
                target_row = row
                log.info(f"Found transaction with label '{label}'")
                break
                
        if target_row is None:
            error_msg = f"No transaction found with label '{label}' in database {db_name}"
            log.info(error_msg)
            return error_msg
            
        # Extract column values
        column_values = []
        for column_name in column_names:
            if column_name not in column_mapping:
                error_msg = f"Unknown column name: {column_name}"
                log.error(error_msg)
                return error_msg
                
            column_index = column_mapping[column_name]
            if column_index >= len(target_row):
                error_msg = f"Column index {column_index} out of range for column {column_name}"
                log.error(error_msg)
                return error_msg
                
            column_values.append(str(target_row[column_index]))
            log.info(f"Column {column_name} = {target_row[column_index]}")
            
        result_str = column_separator.join(column_values)
        log.info(f"Final result: {result_str}")
        return result_str

    def get_timestamp_ms(self):
        """
        Get current timestamp in milliseconds
        """
        import time
        timestamp_ms = int(time.time() * 1000)
        # print(f"Generated timestamp: {timestamp_ms}")
        return timestamp_ms

    def get_last_query_id(self):
        """
        Get the query_id of the last query
        """
        sql = "select last_query_id()"
        result = self.execute_sql(sql, True)

        if not result["status"]:
            # print(f"Failed to get last query id: {result}")
            return None

        if "result" not in result or len(result["result"]) == 0:
            # print("No query id found")
            return None

        query_id = result["result"][0][0]
        # print(f"Last query id: {query_id}")
        return query_id

    def assert_pipelined_request_waits_for_stream(self, query):
        """
        Sends `query` to the HTTP SQL API and, while its response is still being streamed, pipelines GET /api/health
        on the same connection: the SQL response has to end with its last chunk before the health response starts.
        """
        auth = base64.b64encode(f"{self.mysql_user}:{self.mysql_password}".encode()).decode()
        body = json.dumps({"query": query}).encode()
        sql = (f"POST /api/v1/catalogs/default_catalog/sql HTTP/1.1\r\nHost: {self.mysql_host}\r\n"
               f"Authorization: Basic {auth}\r\nContent-Type: application/json\r\n"
               f"Content-Length: {len(body)}\r\n\r\n").encode() + body
        health = f"GET /api/health HTTP/1.1\r\nHost: {self.mysql_host}\r\n\r\n".encode()
        last_chunk = b"\r\n0\r\n\r\n"

        def health_after(data, start):
            # The start of a whole response with a Content-Length at or after `start`, or -1.
            at = data.find(b"HTTP/1.1", start)
            head_end = data.find(b"\r\n\r\n", at) if at >= 0 else -1
            if head_end < 0:
                return -1
            length = re.search(rb"(?i)content-length:\s*(\d+)", data[at:head_end])
            return at if length and len(data) >= head_end + 4 + int(length.group(1)) else -1

        received = bytearray()
        with socket.create_connection((self.mysql_host, int(self.http_port)), timeout=60) as conn:
            conn.sendall(sql)
            # Well into the stream before the next request goes out.
            while len(received) < 1024 * 1024:
                data = conn.recv(65536)
                tools.assert_true(data, f"the SQL response ended early: {bytes(received[:300])!r}")
                received += data
            conn.sendall(health)
            while True:
                end = received.find(last_chunk)
                if end >= 0 and health_after(received, end + len(last_chunk)) >= 0:
                    break
                data = conn.recv(1 << 20)
                tools.assert_true(data, "the connection closed before both responses were whole")
                received += data
        tools.assert_true(received.startswith(b"HTTP/1.1 200"), bytes(received[:300]))
        tools.assert_equal(-1, received.find(b"HTTP/1.1", 1, end), "a response started inside the SQL response")
        health_at = health_after(received, end + len(last_chunk))
        tools.assert_true(received.startswith(b"HTTP/1.1 200", health_at), bytes(received[health_at:health_at + 300]))

    def get_query_details(self):
        url = f"http://{self.mysql_host}:{self.http_port}/api/query_detail?event_time=0"
        result = self.get_http_request(url)
        query_details = json.loads(result)
        return query_details

    def _find_query_detail(self, filter_func):
        query_details = self.get_query_details()

        # Find matching query_id, prioritize records with FINISHED state
        finished_detail = None
        unfinished_detail = None

        for detail in query_details:
            if filter_func(detail):
                state = detail.get("state", "")
                if state == "FINISHED":
                    finished_detail = detail
                else:
                    unfinished_detail = detail

        # Prioritize records with FINISHED state.
        if finished_detail:
            return finished_detail
        elif unfinished_detail:
            return unfinished_detail
        else:
            return None

    def _wait_for_query_detail(self, filter_func, raw_result=False):
        timeout_sec = 5
        for retry_count in range(timeout_sec):
            query_detail = self._find_query_detail(filter_func)
            if query_detail is None:
                if retry_count + 1 < timeout_sec:  # Not the last retry
                    time.sleep(1)
                continue

            if raw_result:
                return query_detail

            # To ensure that the output string is in a JSON-compatible format that can be processed by the
            # function `parse_json()` in StarRocks, escaping is required.
            def escaped_str(s):
                return s.replace('\n', r'\n').replace('"', r'\"')

            escaped_detail = {}
            for key, value in query_detail.items():
                key = escaped_str(key)
                if type(value) is str:
                    value = escaped_str(value)
                escaped_detail[key] = value
            escaped_detail_str = json.dumps(escaped_detail)
            return escaped_detail_str

        tools.assert_true(False, "Failed to get query detail after 3 retries")

    def wait_for_query_detail(self, query_id, raw_result=False):
        return self._wait_for_query_detail(lambda detail: detail.get("queryId") == query_id, raw_result)

    def wait_for_prepared_stmt_detail(self, prepared_stmt_id):
        def is_prepared_stmt_detail(detail):
            return 'preparedStmtId' in detail and detail['preparedStmtId'] == prepared_stmt_id \
                and 'command' in detail and detail['command'] == 'MySQL.COM_STMT_PREPARE'

        return self._wait_for_query_detail(is_prepared_stmt_detail)

    def assert_prepared_stmt_details(self):
        query_details = self.get_query_details()
        for detail in query_details:
            if 'command' not in detail or detail['command'] != 'MySQL.COM_STMT_PREPARE':
                continue
            query_id = detail['queryId']

            if 'profile' not in detail:
                continue
            profile_query_id_res = re.match(r'[\w\W]*Query ID: (.*)[\w\W]*', detail['profile'])
            if not profile_query_id_res:
                continue
            profile_query_id = profile_query_id_res.group(1)

            tools.assert_equals(query_id, profile_query_id)

    def assert_query_detail_field(self, query_detail, field_name, expected_value=None):
        """
        Validate field values in query detail
        """
        if query_detail is None:
            # print("Query detail is None")
            return False

        if field_name not in query_detail:
            # print(f"Field {field_name} not found in query detail")
            return False

        actual_value = query_detail[field_name]
        # print(f"Field {field_name}: {actual_value}")

        if expected_value is not None:
            if actual_value != expected_value:
                # print(
                #     f"Field {field_name} mismatch: expected {expected_value}, got {actual_value}")
                return False

        return True

    def query_detail_check(self, sql=None, expected_scan_rows=None, expected_return_rows=None):
        """
        Comprehensive function to test query detail API using assertions to validate results
        
        Args:
            sql: SQL statement to execute
            expected_scan_rows: Expected scanRows value
            expected_return_rows: Expected returnRows value  
            
        Returns:
            dict: Dictionary containing test results
        """
        import time

        # 1. Get timestamp

        # 2. Execute SQL statement
        # print(f"Executing SQL: {sql}")
        result = self.execute_sql(sql, True)

        if not result["status"]:
            # print(f"Failed to execute SQL: {result}")
            tools.assert_true(False, f"SQL execution failed: {result}")

        # 3. Get query_id
        query_id = self.get_last_query_id()
        if query_id is None:
            # print("Failed to get query_id")
            tools.assert_true(False, "Failed to get query_id")

        # 4. Wait a bit to ensure query detail is collected
        time.sleep(1)

        # 5. Get query detail, retry up to 3 times
        query_detail = self.wait_for_query_detail(query_id, raw_result=True)

        # 6. Validate each field and assert
        # print("=== Query Detail API Test Results ===")
        # print(f"Timestamp: {timestamp_ms}")
        # print(f"Query ID: {query_id}")
        # print(f"Query Detail: {query_detail}")

        # Validate scanRows
        if expected_scan_rows is not None:
            actual_scan_rows = query_detail.get("scanRows")
            tools.assert_equal(
                expected_scan_rows, actual_scan_rows,
                f"scanRows mismatch: expected {expected_scan_rows}, got {actual_scan_rows}"
            )
            # print(f"✓ scanRows validation passed: {actual_scan_rows}")
        else:
            # print(f"scanRows: {query_detail.get('scanRows')}")
            pass

        # Validate returnRows
        if expected_return_rows is not None:
            actual_return_rows = query_detail.get("returnRows")
            tools.assert_equal(
                expected_return_rows, actual_return_rows,
                f"returnRows mismatch: expected {expected_return_rows}, got {actual_return_rows}"
            )
            # print(f"✓ returnRows validation passed: {actual_return_rows}")
        else:
            # print(f"returnRows: {query_detail.get('returnRows')}")
            pass

        # Validate cpuCostNs
        actual_cpu_cost_ns = query_detail.get("cpuCostNs")
        tools.assert_true(
            actual_cpu_cost_ns > 0,
            f"cpuCostNs is negative: {actual_cpu_cost_ns}"
        )
        # print(f"✓ cpuCostNs validation passed: {actual_cpu_cost_ns}")

        # Validate scanBytes
        actual_scan_bytes = query_detail.get("scanBytes")
        tools.assert_true(
            actual_scan_bytes >= 0,
            f"scanBytes is negative: {actual_scan_bytes}"
        )
        # print(f"✓ scanBytes validation passed: {actual_scan_bytes}")

        # Validate memCostBytes
        actual_mem_cost_bytes = query_detail.get("memCostBytes")
        tools.assert_true(
            actual_mem_cost_bytes > 0,
            f"memCostBytes is negative: {actual_mem_cost_bytes}"
        )
        # print(f"✓ memCostBytes validation passed: {actual_mem_cost_bytes}")

        return {
            "success": True
        }

    def set_first_tablet_id(self, table_name, partition_name=None):
        """
        Get the first tablet ID for a table (optionally from a specific partition)
        and store it as self.tablet_id for use in subsequent SQL with ${tablet_id}
        """
        if partition_name:
            sql = f"SHOW TABLETS FROM {table_name} PARTITION ({partition_name}) LIMIT 1"
        else:
            sql = f"SHOW TABLETS FROM {table_name} LIMIT 1"
        result = self.execute_sql(sql, True)
        if result and result.get("result") and len(result["result"]) > 0:
            self.tablet_id = str(result["result"][0][0])  # First column is TabletId
            log.info(f"Set tablet_id = {self.tablet_id}")
        else:
            raise Exception(f"Failed to get tablet ID for table {table_name}")

    def set_max_tablet_id(self, table_name, partition_name=None):
        """Bind ${tablet_id} to the newest installed generation, using numeric tablet IDs."""
        if partition_name:
            sql = f"SHOW TABLETS FROM {table_name} PARTITION ({partition_name})"
        else:
            sql = f"SHOW TABLETS FROM {table_name}"
        result = self.execute_sql(sql, True)
        if not (result and result.get("result")):
            raise Exception(f"Failed to get tablet IDs for table {table_name}")
        self.tablet_id = str(max(int(row[0]) for row in result["result"]))
        log.info(f"Set tablet_id = {self.tablet_id}")

    def wait_reshard_job_finish(self, table_name, job_type, expect_count, timeout_sec=60):
        """
        Wait until at least expect_count reshard jobs of job_type have FINISHED for the table.
        The scan is scoped to the current database because tablet_reshard_jobs is cluster-wide.
        """
        sql = (
            "SELECT count(*) FROM INFORMATION_SCHEMA.tablet_reshard_jobs WHERE DB_NAME = database()"
            f" AND TABLE_NAME = '{table_name}' AND JOB_TYPE = '{job_type}' AND JOB_STATE = 'FINISHED'"
        )
        begin_time = time.time()
        while time.time() - begin_time < timeout_sec:
            result = self.execute_sql(sql, True)
            if result["status"] and len(result["result"]) > 0 and int(result["result"][0][0]) >= expect_count:
                return
            time.sleep(1)
        tools.assert_true(
            False,
            f"wait {job_type} job of {table_name} error, expect {expect_count} finished job(s) in {timeout_sec}s",
        )
