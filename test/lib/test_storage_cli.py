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
"""Tests for the local backend of bin/storage-cli.

The object-store backends create the destination prefix implicitly, so a case
that only mkdir's the warehouse still copies into a sibling data/ directory.
A real filesystem does not, and that is the case pinned here.
"""

import importlib.machinery
import importlib.util
import os
import shutil
import tempfile
import unittest

SHIM = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bin", "storage-cli"))


def _load_shim():
    loader = importlib.machinery.SourceFileLoader("storage_cli", SHIM)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


class LocalStorageCliTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="sr-storage-cli-")
        self.cli = _load_shim()

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_cp_creates_the_destination_parent(self):
        src = os.path.join(self.root, "src.txt")
        with open(src, "w") as f:
            f.write("hello")
        # Mirror the Iceberg case: mkdir the warehouse, then copy into a
        # sibling data/ directory that does not exist yet.
        self.assertEqual(0, self.cli._main_local("mkdir", ["file://" + os.path.join(self.root, "warehouse", "zya")]))
        dst = os.path.join(self.root, "data", "shredding.parquet")
        self.assertEqual(0, self.cli._main_local("cp", [src, "file://" + dst]))
        self.assertTrue(os.path.exists(dst))
        with open(dst) as f:
            self.assertEqual("hello", f.read())

    def test_cp_to_existing_directory(self):
        src = os.path.join(self.root, "src.txt")
        with open(src, "w") as f:
            f.write("hello")
        dst_dir = os.path.join(self.root, "data")
        os.makedirs(dst_dir)
        self.assertEqual(0, self.cli._main_local("cp", [src, "file://" + dst_dir]))
        self.assertTrue(os.path.exists(os.path.join(dst_dir, "src.txt")))

    def test_mkdir_creates_parents_and_is_idempotent(self):
        path = "file://" + os.path.join(self.root, "a", "b", "c")
        self.assertEqual(0, self.cli._main_local("mkdir", ["-p", path]))
        self.assertTrue(os.path.isdir(os.path.join(self.root, "a", "b", "c")))
        self.assertEqual(0, self.cli._main_local("mkdir", ["-p", path]))

    def test_rm_stays_inside_storage_root(self):
        storage_root = os.path.join(self.root, "root")
        outside = os.path.join(self.root, "outside")
        inside = os.path.join(storage_root, "dir")
        os.makedirs(outside)
        os.makedirs(inside)
        old = os.environ.get("STORAGE_ROOT")
        os.environ["STORAGE_ROOT"] = "file://" + storage_root
        try:
            self.assertEqual(2, self.cli._main_local("rm", ["-rf", "file://" + outside]))
            self.assertTrue(os.path.isdir(outside))
            self.assertEqual(0, self.cli._main_local("rm", ["-rf", "file://" + inside]))
            self.assertFalse(os.path.exists(inside))
            os.environ.pop("STORAGE_ROOT", None)
            self.assertEqual(2, self.cli._main_local("rm", ["-rf", "file://" + outside]))
            self.assertTrue(os.path.isdir(outside))
        finally:
            if old is None:
                os.environ.pop("STORAGE_ROOT", None)
            else:
                os.environ["STORAGE_ROOT"] = old

    def test_cp_include_copies_only_matching_files(self):
        src = os.path.join(self.root, "src")
        nested = os.path.join(src, "nested")
        os.makedirs(nested)
        for path in (os.path.join(src, "a.parquet"), os.path.join(src, "b.txt"),
                     os.path.join(nested, "c.parquet")):
            with open(path, "w") as f:
                f.write("x")
        dst = os.path.join(self.root, "dst")
        rc = self.cli._main_local("cp", ["-r", src, "file://" + dst, "--include", "*.parquet"])
        self.assertEqual(0, rc)
        self.assertTrue(os.path.exists(os.path.join(dst, "a.parquet")))
        self.assertTrue(os.path.exists(os.path.join(dst, "nested", "c.parquet")))
        self.assertFalse(os.path.exists(os.path.join(dst, "b.txt")))


if __name__ == "__main__":
    unittest.main()
