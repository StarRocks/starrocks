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
``${storage_props}`` instead of hard-coding OSS. Catalog creation goes through
``create_catalog``, which appends the same ``sql_props`` fragment in Python.
It deliberately has no imports from the test framework so it can be
unit-tested without cup, a driver or a cluster.

CI keeps ``object_store_type=oss``:
  ${storage_root}  -> oss://<bucket>
  ${storage_cli}   -> bin/storage-cli (delegates to ossutil64)
  ${storage_props} -> aws.s3.* credentials

Local runs flip it to s3/minio/local and reuse the same test files.
"""

import os
import shlex
from collections import namedtuple

BACKENDS = ("oss", "s3", "minio", "local")
DEFAULT_LOCAL_ROOT = "file:///tmp/starrocks-sql-test/storage"

StorageConfig = namedtuple("StorageConfig", ["backend", "root", "cli", "sql_props", "env"])


def _shim_path():
    return os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bin", "storage-cli"))


# `${storage_root}` is spliced into shell commands without quoting, so a root
# that a shell would split or expand could change the command's meaning (a
# space alone turns one `rm -rf` target into several).
_UNSAFE_ROOT_CHARS = set(" \t\r\n\"'`$;&|<>(){}[]*?!\\~#")


def _check_root(root):
    bad = sorted(set(root) & _UNSAFE_ROOT_CHARS)
    if bad:
        raise ValueError(
            "object_store_root must not contain whitespace or shell "
            "metacharacters (%r): %r" % ("".join(bad), root))


def with_default_warehouse(catalog_name, properties, root):
    """Return a copy of ``properties`` with the test warehouse filled in.

    Only an Iceberg catalog of type ``hive`` that uses the test backend's
    credentials gets one. The key is the bare ``warehouse``: FE passes catalog
    properties to Iceberg's HiveCatalog as they are and does not strip the
    ``iceberg.catalog.`` prefix for this catalog type.
    """
    merged = dict(properties)
    keys = {key.lower() for key in merged}
    if str(merged.get("type", "")).lower() != "iceberg" \
            or str(merged.get("iceberg.catalog.type", "")).lower() != "hive" \
            or keys & {"warehouse", "iceberg.catalog.warehouse"} \
            or any(key.startswith(("aws.", "fs.oss.")) for key in keys):
        return merged
    merged["warehouse"] = "%s/sqltest_warehouse/%s" % (root, catalog_name.strip("`"))
    return merged


def resolve(backend="oss", bucket="", access_key="", secret_key="", endpoint="", region="",
            path_style="", root_override=""):
    """Return the StorageConfig for one backend.

    ``sql_props`` is a comma-separated SQL property fragment (IAM credentials,
    endpoint and path style) for an object store. It is always non-empty (local
    uses an inert property) and is used both by ``files(...)`` and by
    ``create_catalog``. It uses double quotes; a ``function:`` argument that
    embeds it should be a single-quoted Python string.
    ``env`` is exported to every ``shell:`` command.
    """
    backend = (backend or "oss").strip().lower()
    if backend not in BACKENDS:
        raise ValueError("unknown object_store_type: %s (expect %s)" % (backend, "|".join(BACKENDS)))

    if backend == "local":
        root = (root_override or DEFAULT_LOCAL_ROOT).rstrip("/")
        # `${storage_props}` is spliced into a property list, so it can never
        # be empty; a filesystem has no credentials, so use an inert property.
        sql_props = '"aws.s3.use_instance_profile" = "false"'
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
        sql_props = ", ".join('"%s" = "%s"' % (key, value) for key, value in props.items())

    _check_root(root)

    # `${storage_cli}` is interpolated into a `shell:` command, so a checkout
    # path containing spaces has to stay a single shell word. Every backend
    # goes through the shim; for oss it delegates to ossutil64 and makes
    # mkdir best-effort, so a case never has to check mkdir's exit code.
    cli = shlex.quote(_shim_path())
    env = {
        "STORAGE_TYPE": backend,
        "STORAGE_ROOT": root,
        "STORAGE_BUCKET": bucket,
        "STORAGE_ACCESS_KEY": access_key,
        "STORAGE_SECRET_KEY": secret_key,
        "STORAGE_ENDPOINT": endpoint,
        "STORAGE_REGION": region,
    }
    return StorageConfig(backend, root, cli, sql_props, env)
