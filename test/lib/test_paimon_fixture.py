# Copyright 2021-present StarRocks, Inc. All rights reserved.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
# http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Run from test/: python -m unittest lib.test_paimon_fixture -v."""

import unittest
from unittest.mock import Mock

from lib.sr_sql_lib import StarrocksSQLApiLib


class PaimonProfileTest(unittest.TestCase):
    def setUp(self):
        self.client = object.__new__(StarrocksSQLApiLib)
        self.client.execute_sql = Mock()

    def test_native_profile_restores_settings_on_failure(self):
        client = self.client
        client.execute_sql.side_effect = [
            {"status": True, "result": [(False, True)]},
            {"status": True}, {"status": True}, {"status": False, "msg": "query failed"},
            {"status": True}, {"status": True},
        ]
        with self.assertRaises(AssertionError):
            client.assert_paimon_native_profile("select * from t")
        self.assertEqual([call.args[0] for call in client.execute_sql.call_args_list[-2:]],
                         ["SET enable_profile = false", "SET enable_async_profile = true"])

    def test_native_profile_failure_shows_the_profile(self):
        client = self.client

        def results(profile):
            return [{"status": True, "result": [(False, True)]},
                    {"status": True}, {"status": True}, {"status": True},
                    {"status": True, "result": [("query-1",)]}, {"status": True, "result": [(profile,)]},
                    {"status": True}, {"status": True}]
        client.execute_sql.side_effect = results("  - PaimonNativeReader: 1ms")
        client.assert_paimon_native_profile("select * from t")
        client.execute_sql.side_effect = results("  - MissingInstanceIds: instance-1")
        with self.assertRaisesRegex(AssertionError, "query-1(.|\\n)*MissingInstanceIds: instance-1"):
            client.assert_paimon_native_profile("select * from t")


if __name__ == "__main__":
    unittest.main()
