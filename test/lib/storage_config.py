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

"""Resolve the object-storage backend used by the SQL test templates.

The tests write ``${storage_root}`` and ``${storage_cli}`` instead of
hard-coding OSS. Catalog creation goes through ``create_iceberg_catalog``,
which takes the location as an argument and appends ``catalog_props`` in
Python. It deliberately has no imports from the test framework so it can be
unit-tested without cup, a driver or a cluster.

CI keeps ``object_store_type=oss``:
  ${storage_root} -> oss://<bucket>
  ${storage_cli}  -> ossutil64
  catalog_props   -> aws.s3.* credentials

Local runs flip it to s3/minio/local and reuse the same test files.
"""

import os
import shlex
from collections import namedtuple

BACKENDS = ("oss", "s3", "minio", "local")
DEFAULT_LOCAL_ROOT = "file:///tmp/starrocks-sql-test/storage"

StorageConfig = namedtuple(
    "StorageConfig", ["backend", "root", "cli", "catalog_props", "sql_props", "sql_props_sq", "env"]
)


def _shim_path():
    return os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bin", "storage-cli"))


def resolve(backend="oss", bucket="", access_key="", secret_key="", endpoint="", region="",
            path_style="", root_override=""):
    """Return the StorageConfig for one backend.

    ``catalog_props`` is a dict of catalog properties (IAM credentials, endpoint
    and path style) for an object store; it is empty for local disk.
    ``sql_props`` is the same list as a comma-separated SQL fragment and is
    always non-empty, so it can be spliced into a ``files(...)`` property list.
    ``sql_props_sq`` is the single-quoted form, for a property list embedded in
    a double-quoted SQL string (``function:`` arguments).
    ``env`` is exported to every ``shell:`` command.
    """
    backend = (backend or "oss").strip().lower()
    if backend not in BACKENDS:
        raise ValueError("unknown object_store_type: %s (expect %s)" % (backend, "|".join(BACKENDS)))

    if backend == "local":
        root = (root_override or DEFAULT_LOCAL_ROOT).rstrip("/")
        catalog_props = {}
        # `${storage_props}` is spliced into a property list, so it can never
        # be empty; a filesystem has no credentials, so use an inert property.
        sql_props = '"aws.s3.use_instance_profile" = "false"'
        sql_props_sq = "'aws.s3.use_instance_profile' = 'false'"
    else:
        scheme = "oss" if backend == "oss" else "s3"
        root = (root_override or ("%s://%s" % (scheme, bucket))).rstrip("/")
        path_style = path_style or ("true" if backend == "minio" else "false")
        props = {
            "aws.s3.access_key": access_key,
            "aws.s3.secret_key": secret_key,
            "aws.s3.endpoint": endpoint,
        }
        if region:
            props["aws.s3.region"] = region
        if str(path_style).lower() == "true":
            props["aws.s3.enable_path_style_access"] = "true"
        catalog_props = props
        sql_props = ", ".join('"%s" = "%s"' % (key, value) for key, value in props.items())
        # Same list with single quotes, for a property list embedded in a
        # double-quoted SQL string (function: arguments).
        sql_props_sq = ", ".join("'%s' = '%s'" % (key, value) for key, value in props.items())

    # `${storage_cli}` is interpolated into a `shell:` command, so a checkout
    # path containing spaces has to stay a single shell word.
    cli = "ossutil64" if backend == "oss" else shlex.quote(_shim_path())
    env = {
        "STORAGE_TYPE": backend,
        "STORAGE_ROOT": root,
        "STORAGE_BUCKET": bucket,
        "STORAGE_ACCESS_KEY": access_key,
        "STORAGE_SECRET_KEY": secret_key,
        "STORAGE_ENDPOINT": endpoint,
        "STORAGE_REGION": region,
    }
    return StorageConfig(backend, root, cli, catalog_props, sql_props, sql_props_sq, env)
