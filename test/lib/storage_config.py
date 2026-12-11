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

The tests write ``${storage_root}``, ``${storage_cli}`` and
``${storage_catalog_props}`` instead of hard-coding OSS. This module turns the
configured backend into those values. It deliberately has no imports from the
test framework so it can be unit-tested without cup, a driver or a cluster.

CI keeps ``object_store_type=oss``:
  ${storage_root}          -> oss://<bucket>
  ${storage_cli}           -> ossutil64
  ${storage_catalog_props} -> "" (the statement stays byte-for-byte as before)

Local runs flip it to s3/minio/local and reuse the same test files.
"""

import os
from collections import namedtuple

BACKENDS = ("oss", "s3", "minio", "local")
DEFAULT_LOCAL_ROOT = "file:///tmp/starrocks-sql-test/storage"

StorageConfig = namedtuple("StorageConfig", ["backend", "root", "cli", "catalog_props", "env"])


def _shim_path():
    return os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bin", "storage-cli"))


def resolve(backend="oss", bucket="", access_key="", secret_key="", endpoint="", region="",
            path_style="", root_override=""):
    """Return the StorageConfig for one backend.

    ``catalog_props`` is a comma-prefixed SQL suffix (empty for OSS so an OSS
    statement is unchanged). ``env`` is exported to every ``shell:`` command.
    """
    backend = (backend or "oss").strip().lower()
    if backend not in BACKENDS:
        raise ValueError("unknown object_store_type: %s (expect %s)" % (backend, "|".join(BACKENDS)))

    if backend == "local":
        root = (root_override or DEFAULT_LOCAL_ROOT).rstrip("/")
        catalog_props = ""
    else:
        scheme = "oss" if backend == "oss" else "s3"
        root = (root_override or ("%s://%s" % (scheme, bucket))).rstrip("/")
        path_style = path_style or ("true" if backend == "minio" else "false")
        props = [
            ("aws.s3.access_key", access_key),
            ("aws.s3.secret_key", secret_key),
            ("aws.s3.endpoint", endpoint),
        ]
        if region:
            props.append(("aws.s3.region", region))
        if str(path_style).lower() == "true":
            props.append(("aws.s3.enable_path_style_access", "true"))
        # OSS already worked without catalog-level credentials; emitting them
        # would change what the statement sends to the server.
        catalog_props = "" if backend == "oss" else ", " + ", ".join('"%s" = "%s"' % kv for kv in props)

    cli = "ossutil64" if backend == "oss" else _shim_path()
    env = {
        "STORAGE_TYPE": backend,
        "STORAGE_ROOT": root,
        "STORAGE_BUCKET": bucket,
        "STORAGE_ACCESS_KEY": access_key,
        "STORAGE_SECRET_KEY": secret_key,
        "STORAGE_ENDPOINT": endpoint,
        "STORAGE_REGION": region,
    }
    return StorageConfig(backend, root, cli, catalog_props, env)
