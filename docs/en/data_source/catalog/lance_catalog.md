---
sidebar_position: 160
displayed_sidebar: docs
description: Query Lance datasets using a read-only external catalog and catalog-scoped object storage credentials.
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# Lance catalog

<Experimental />

A Lance catalog lets you query existing Lance datasets with SQL. It is read-only and supports Linux on x86_64 and ARM64; macOS/Darwin is not supported. The FE metadata SDK requires glibc 2.28 or later. The BE/CN native reader requires glibc 2.17 or later when using the CentOS 7 prebuilt package.

## Create a catalog

Configure a directory catalog with the warehouse containing your existing Lance datasets. The connector discovers datasets at the warehouse root and in subdirectories. It reads each schema from Lance, including column nullability. In this example, `vectors.lance` at the warehouse root maps to the table `datasets.vectors`.

```sql
CREATE EXTERNAL CATALOG lance_data
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "directory",
    "lance.catalog.warehouse" = "s3://example-bucket/datasets/",
    "lance.namespace.root_database" = "datasets",
    "aws.s3.access_key" = "<access-key>",
    "aws.s3.secret_key" = "<secret-key>",
    "aws.s3.region" = "us-east-1"
);

SHOW TABLES FROM lance_data.datasets;
SELECT id FROM lance_data.datasets.vectors WHERE id > 10 LIMIT 20;
```

| Property | Description |
| --- | --- |
| `lance.catalog.type` | Catalog implementation. Defaults to `directory`. Set `rest` to use a Lance Namespace REST service. |
| `lance.catalog.warehouse` | Required absolute local path or object storage URI containing the Lance datasets. |
| `lance.namespace.root_database` | SQL database alias for datasets at the warehouse root. Defaults to `default`. |
| `lance.namespace.max_depth` | Maximum namespace depth relative to the warehouse root. Defaults to `32` and accepts integers from `1` to `128`. |
| `lance.namespace.max_count` | Maximum number of namespaces to discover, excluding the warehouse root. Defaults to `10000` and accepts integers from `1` to `100000`. |

`table.<name>.uri`, `table.<name>.schema`, and the old `database` property are not supported. The connector lists existing datasets without creating or updating a namespace manifest.

For temporary S3 credentials, also set `aws.s3.session_token`. S3-compatible endpoints use `aws.s3.endpoint`, `aws.s3.enable_path_style_access`, and `aws.s3.enable_ssl`.

For the native credential chain on both FE and BE, use `aws.s3.use_aws_sdk_default_behavior = true`. Explicit catalog STS role assumptions, `aws.s3.use_instance_profile`, and `aws.s3.use_web_identity_token_file` are not supported and fail explicitly.

## Query nested namespaces

StarRocks maps each namespace to a SQL database by joining the directory names below the warehouse root with `$`. For example, `team/project/events.lance` maps to the table `events` in the database `team$project`. Enclose the database name in backticks.

```sql
SHOW DATABASES FROM lance_data;
SHOW TABLES FROM lance_data.`team$project`;
SELECT * FROM lance_data.`team$project`.events LIMIT 10;
```

StarRocks percent-encodes each directory name in UTF-8, leaving ASCII letters, digits, and `-._~` unchanged. A single directory named `team$project` therefore maps to `team%24project`. Use the name returned by `SHOW DATABASES`.

Namespace discovery skips symbolic links and stops at `.lance` datasets. Encoded database names can contain up to 256 characters. Discovery fails if a limit is exceeded, if two namespace names differ only in case, or if a name conflicts with the root database alias.

## Use a Lance Namespace REST catalog

Set `lance.rest.uri` to the HTTP or HTTPS base URI of a trusted Lance Namespace service. The optional `lance.rest.token` is a bearer token without the `Bearer ` prefix and requires HTTPS. The FE uses it only for namespace requests. Configure storage access separately on the FE and workers.

```sql
CREATE EXTERNAL CATALOG lance_rest
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "rest",
    "lance.rest.uri" = "https://namespace.example.org",
    "lance.rest.token" = "<bearer-token>",
    "lance.namespace.root" = "tenant",
    "lance.catalog.warehouse" = "s3://example-bucket/datasets/",
    "aws.s3.use_aws_sdk_default_behavior" = "true"
);

SHOW DATABASES FROM lance_rest;
SHOW TABLES FROM lance_rest.`team$project`;
SELECT * FROM lance_rest.`team$project`.events LIMIT 10;
```

Use `lance.namespace.root` to select a subtree. Separate the components with `$`, or omit the property to use the service root. In this example, the namespace `tenant/team/project` maps to the SQL database `team$project`. The root database alias and discovery limits apply relative to the selected subtree. Names containing the REST delimiter `$` are unsupported.

The service must support listing namespaces and tables and describing tables. Each dataset must reside under `lance.catalog.warehouse`. StarRocks rejects declared-only tables, service-managed versions and responses containing storage options. The reader uses the version returned by the service, or pins the dataset version when it reads the schema if the service omits the version. `FOR VERSION AS OF` and `lance.fe.snapshot_cache.enabled` are supported only for directory catalogs.

## Azure Data Lake Storage Gen2

Use an account-qualified dataset URI and a SAS token with permission to read and list the dataset files:

```sql
CREATE EXTERNAL CATALOG lance_azure
PROPERTIES (
    "type" = "lance",
    "lance.catalog.type" = "directory",
    "lance.catalog.warehouse" = "abfss://data@exampleaccount.dfs.core.windows.net/datasets/",
    "lance.namespace.root_database" = "datasets",
    "azure.adls2.storage_account" = "exampleaccount",
    "azure.adls2.sas_token" = "<sas-token>"
);

SELECT id, count(*)
FROM lance_azure.datasets.events
GROUP BY id;
```

Azure shared keys, standard ADLS2 managed identity, and ADLS2 service-principal credentials are also supported. The FE and BE hosts must both have access to storage; managed identity must be available on both hosts. Service-principal authentication currently requires the public Azure login authority. Workload-identity token files, custom Azure storage endpoints, and account-less `az://` URIs with catalog credentials are not supported. Unsupported or mismatched configurations fail rather than silently discarding the catalog credentials.

SAS tokens and temporary S3 credentials are static catalog configuration; the connector does not obtain or refresh them from a remote credential service. Replace expiring credentials before starting new queries. Never place credentials in SQL predicates or dataset URI query strings.

## Query behavior and limits

- Place multiple Lance datasets in the warehouse to query them with joins, aggregations, filters, and projections. Schemas are read when resolving tables, rather than maintained in catalog properties.
- Each table scan uses one range covering every dataset fragment. Fragment-level parallel scans and predicate pushdown into Lance are not implemented. StarRocks evaluates SQL predicates on the decoded rows.
- Column pruning reads the projected columns and columns required by predicates.
- With `enable_count_star_optimization` enabled, unfiltered, ungrouped `COUNT(*)` and `COUNT(1)` scans that need no column values use an empty Lance projection. Row counts come from the scanner and respect deleted rows; they are not replaced with manifest totals. `COUNT(nullable_column)` and scans requiring values for predicates, runtime filters, or other expressions retain normal column reads. Empty projection does not guarantee zero storage I/O.
- Arrow large strings and large binary values are supported. Their types are inferred from the dataset schema. Unsigned integers widen without overflow: `uint8` → `SMALLINT`, `uint16` → `INT`, `uint32` → `BIGINT`, and `uint64` → `DECIMAL(20,0)`.
- With `enable_decimal_v3=false`, decimal schemas must fit DecimalV2: at most 18 integer digits and 9 fractional digits. Larger schemas, including `uint64`, are rejected before scanning; use DecimalV3 to preserve their full range.
- Scalar values, dates, timestamps, lists, and structs are supported by the reader. Dates and timestamps retain UTC semantics, including fractional values before the Unix epoch. Unsupported schema conversions fail the query instead of dropping rows.
- The catalog is read-only. Local file URIs must be accessible at the same path on the FE and the BE selected for the scan.

A query uses a consistent dataset version across all references to the same table, including self-joins. If that version is no longer available, the query fails. By default, later queries discover fresh versions.

### Reuse directory snapshots on the FE

Set the catalog property `lance.fe.snapshot_cache.enabled` to `true` to reuse a dataset's schema, location and version across queries. This is disabled by default. Table listings are still resolved per query. Each FE keeps its own cache for each catalog.

After `lance.fe.snapshot_cache.refresh_interval_sec` (default 60), a read can return the cached version while triggering an asynchronous refresh. After `lance.fe.snapshot_cache.ttl_sec` (default 600), a read must load a new snapshot. Set the TTL above the refresh interval and below the version retention period. The estimated cache size is bounded by `lance.fe.snapshot_cache.max_bytes` (default 268435456).

Use `REFRESH EXTERNAL TABLE lance_data.datasets.vectors` to refresh a whole table for subsequent queries. An existing query keeps its original version. Avoid replacing a dataset in place while an older version is cached.

## Inspect indexes

Use `SHOW INDEX` to list the logical indexes in the selected Lance dataset.

```sql
SHOW INDEX FROM lance_data.datasets.vectors;
```

Each row shows the index name, columns, type, and the number of physical segments in `Comment`. Multiple segments of one index share a row. An empty result means that there are no user indexes. Use the query plan to check whether a scan uses an index.

## Read a version or tag

Use `FOR VERSION AS OF` with a positive integer version or a case-sensitive tag. StarRocks reads both the schema and the data from the selected snapshot. For example, the following queries read version 3 and the version named by the tag `stable`.

```sql
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 3;
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'stable';
```

Each query pins the latest version once per table and resolves each requested tag once. You can join different versions of the same table in one query. A missing tag or version fails the query. Timestamp and version range queries are unsupported.

### Read a named branch

Use `FOR VERSION AS OF 'branch:dev'` to read the latest snapshot on the `dev` branch. Append `@3` to select version 3 on that branch. The table name and its access controls stay the same.

```sql
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'branch:dev';
SELECT * FROM lance_data.datasets.vectors FOR VERSION AS OF 'branch:dev@3';
```

Branch names are case-sensitive. Lance tag names cannot contain `:`, and branch names cannot contain `@`. A missing branch or version fails the query. Each branch has its own version history, so the same version number can refer to different data on two branches.

## Project fields from a STRUCT

If `profile` is a non-nullable `STRUCT`, this scan requests only `profile.city` and `profile.age` from Lance when complex type pruning is enabled. The filter still runs in StarRocks.

```sql
EXPLAIN VERBOSE
SELECT p.profile.city
FROM lance_data.datasets.profiles AS p
WHERE p.profile.age >= 18;
```

Check `Pruned type` in the scan plan for fields retained by the optimizer. The reader requests direct children of a non-nullable struct. It reads nullable structs, arrays, and each selected complex child in full to preserve nulls and array boundaries.

## Deployment

Lance is **disabled by default**. Build and deploy Lance-enabled FE and BE/CN packages on supported Linux hosts:

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

For a custom Linux dependency installation, set `StarRocksLance_ROOT`. Set `--without-connector-lance` to disable Lance. Installation details are in `thirdparty/README.md` in the source tree.
