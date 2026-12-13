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

import contextlib
import importlib.machinery
import io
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


    def test_ls_lists_files_recursively(self):
        data = os.path.join(self.root, "t", "data")
        os.makedirs(os.path.join(data, "p=0"))
        for name in ("a.parquet", "b.puffin", os.path.join("p=0", "c.puffin")):
            with open(os.path.join(data, name), "w") as f:
                f.write("x")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(0, self.cli._main_local("ls", ["file://" + data + "/"]))
        lines = out.getvalue().splitlines()
        self.assertEqual(3, len(lines))
        self.assertEqual(2, sum(1 for line in lines if line.endswith("puffin")))
        self.assertTrue(all(line.startswith("file://") for line in lines))

    def test_ls_missing_prefix_lists_nothing(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(0, self.cli._main_local("ls", ["file://" + os.path.join(self.root, "missing")]))
        self.assertEqual("", out.getvalue())



class AwsLsTest(unittest.TestCase):
    def setUp(self):
        self.cli = _load_shim()

    def _ls(self, rc, stdout):
        self.cli._capture = lambda argv, env=None: (rc, stdout)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = self.cli._main_aws("ls", ["s3://bkt/t/data/"])
        return code, out.getvalue().splitlines()

    def test_ls_prints_full_uris_and_skips_markers(self):
        listing = ("2026-12-12 10:00:00          0 t/data/\n"
                   "2026-12-12 10:00:01        123 t/data/a b.puffin\n"
                   "2026-12-12 10:00:02        456 t/data/p=0/c.parquet\n")
        code, lines = self._ls(0, listing)
        self.assertEqual(0, code)
        self.assertEqual(["s3://bkt/t/data/a b.puffin", "s3://bkt/t/data/p=0/c.parquet"], lines)

    def test_ls_empty_prefix_is_not_an_error(self):
        self.assertEqual((0, []), self._ls(1, ""))
        self.assertEqual(255, self._ls(255, "")[0])


class OssLsTest(unittest.TestCase):
    def test_ls_keeps_only_object_uris(self):
        cli = _load_shim()
        listing = ("LastModifiedTime                   Size(B)  StorageClass   ETAG                  ObjectName\n"
                   "2026-12-12 10:00:00 +0800 CST            0      Standard   D41D8CD9   oss://bkt/t/data/\n"
                   "2026-12-12 10:00:01 +0800 CST          123      Standard   0123ABCD   oss://bkt/t/data/a b.puffin\n"
                   "2026-12-12 10:00:02 +0800 CST          456      Standard   4567EF01   oss://bkt/t/data/c.parquet\n"
                   "Object Number is: 3\n"
                   "\n"
                   "0.123456(s) elapsed\n")
        cli._capture = lambda argv, env=None: (0, listing)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(0, cli._oss_ls(["oss://bkt/t/data/"]))
        self.assertEqual(["oss://bkt/t/data/a b.puffin", "oss://bkt/t/data/c.parquet"], out.getvalue().splitlines())


if __name__ == "__main__":
    unittest.main()
