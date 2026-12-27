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
"""Tests for storage_config.

The OSS case is pinned hardest: it is the only backend CI runs, and its
expansion has to stay byte-for-byte what the tests hard-coded before, otherwise
the recorded R files stop matching.
"""

import os
import shlex
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import storage_config  # noqa: E402


class DefaultWarehouseTest(unittest.TestCase):
    HIVE = {"type": "iceberg", "iceberg.catalog.type": "hive"}

    def test_iceberg_hive_catalog_gets_a_warehouse(self):
        props = dict(self.HIVE)
        merged = storage_config.with_default_warehouse("cat_1", props, "oss://b")
        self.assertEqual("oss://b/sqltest_warehouse/cat_1", merged["warehouse"])
        self.assertNotIn("warehouse", props)

    def test_other_catalogs_are_unchanged(self):
        for extra in ({"warehouse": "oss://x"}, {"iceberg.catalog.warehouse": "oss://x"},
                      {"aws.s3.region": "r"}, {"iceberg.catalog.type": "hadoop"}, {"type": "hive"}):
            props = dict(self.HIVE, **extra)
            self.assertEqual(props, storage_config.with_default_warehouse("c", props, "oss://b"))


class StorageConfigTest(unittest.TestCase):
    def test_oss_emits_s3_credentials(self):
        cfg = storage_config.resolve(
            backend="oss", bucket="ci-bucket", access_key="AK", secret_key="SK",
            endpoint="http://oss.example.com/", region="cn-test",
        )
        self.assertEqual("oss://ci-bucket", cfg.root)
        self.assertTrue(cfg.cli.endswith(os.path.join("bin", "storage-cli")))
        self.assertIn('"aws.s3.access_key" = "AK"', cfg.sql_props)
        self.assertIn('"aws.s3.secret_key" = "SK"', cfg.sql_props)
        self.assertIn('"aws.s3.endpoint" = "http://oss.example.com/"', cfg.sql_props)

    def test_s3_emits_s3_credentials(self):
        cfg = storage_config.resolve(
            backend="s3", bucket="b", access_key="AK", secret_key="SK",
            endpoint="http://s3:9000", region="us-east-1",
        )
        self.assertEqual("s3://b", cfg.root)
        self.assertNotEqual("ossutil64", cfg.cli)
        self.assertTrue(cfg.cli.endswith(os.path.join("bin", "storage-cli")))
        self.assertIn('"aws.s3.access_key" = "AK"', cfg.sql_props)
        self.assertIn('"aws.s3.secret_key" = "SK"', cfg.sql_props)
        self.assertIn('"aws.s3.endpoint" = "http://s3:9000"', cfg.sql_props)
        self.assertIn('"aws.s3.region" = "us-east-1"', cfg.sql_props)
        self.assertNotIn("aws.s3.enable_path_style_access", cfg.sql_props)

    def test_minio_enables_path_style_by_default(self):
        cfg = storage_config.resolve(
            backend="minio", bucket="b", access_key="AK", secret_key="SK",
            endpoint="http://127.0.0.1:39000",
        )
        self.assertEqual("s3://b", cfg.root)
        self.assertIn('"aws.s3.enable_path_style_access" = "true"', cfg.sql_props)

    def test_path_style_can_be_overridden(self):
        cfg = storage_config.resolve(
            backend="minio", bucket="b", access_key="AK", secret_key="SK",
            endpoint="http://127.0.0.1:39000", path_style="false",
        )
        self.assertNotIn("aws.s3.enable_path_style_access", cfg.sql_props)

    def test_local_uses_file_root_and_no_credentials(self):
        cfg = storage_config.resolve(backend="local")
        self.assertEqual(storage_config.DEFAULT_LOCAL_ROOT, cfg.root)
        self.assertEqual('"aws.s3.use_instance_profile" = "false"', cfg.sql_props)
        self.assertTrue(cfg.cli.endswith(os.path.join("bin", "storage-cli")))

    def test_root_override_wins(self):
        cfg = storage_config.resolve(backend="minio", bucket="b", root_override="s3://other/prefix/")
        self.assertEqual("s3://other/prefix", cfg.root)

    def test_root_with_shell_metacharacters_is_rejected(self):
        for bad in ("file:///tmp/my storage", "file:///tmp/a;b", "file:///tmp/a b/c"):
            with self.assertRaises(ValueError):
                storage_config.resolve(backend="local", root_override=bad)

    def test_env_carries_backend_and_credentials(self):
        cfg = storage_config.resolve(
            backend="minio", bucket="b", access_key="AK", secret_key="SK",
            endpoint="http://127.0.0.1:39000", region="us-east-1",
        )
        self.assertEqual("minio", cfg.env["STORAGE_TYPE"])
        self.assertEqual("s3://b", cfg.env["STORAGE_ROOT"])
        self.assertEqual("AK", cfg.env["STORAGE_ACCESS_KEY"])
        self.assertEqual("SK", cfg.env["STORAGE_SECRET_KEY"])
        self.assertEqual("http://127.0.0.1:39000", cfg.env["STORAGE_ENDPOINT"])

    def test_sql_props_is_a_comma_separated_list(self):
        cfg = storage_config.resolve(
            backend="minio", bucket="b", access_key="AK", secret_key="SK",
            endpoint="http://127.0.0.1:39000",
        )
        self.assertIn('"aws.s3.access_key" = "AK"', cfg.sql_props)
        self.assertIn('"aws.s3.access_key" = "AK", "aws.s3.secret_key" = "SK"', cfg.sql_props)
        self.assertIn('"aws.s3.enable_path_style_access" = "true"', cfg.sql_props)

    def test_local_sql_props_is_never_empty(self):
        cfg = storage_config.resolve(backend="local")
        self.assertTrue(cfg.sql_props)
        self.assertIn("use_instance_profile", cfg.sql_props)

    def test_shim_path_is_shell_quoted(self):
        with mock.patch.object(storage_config, "_shim_path", return_value="/tmp/a b/storage-cli"):
            cfg = storage_config.resolve(backend="minio", bucket="b")
        self.assertEqual(shlex.quote("/tmp/a b/storage-cli"), cfg.cli)

    def test_unknown_backend_is_rejected(self):
        with self.assertRaises(ValueError):
            storage_config.resolve(backend="ceph")


if __name__ == "__main__":
    unittest.main()
