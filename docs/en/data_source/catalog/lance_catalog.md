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

Configure a directory catalog with the warehouse containing your existing Lance datasets. The connector discovers datasets directly under the warehouse and reads each schema from the Lance format, including column nullability. For example, `vectors.lance` under the following warehouse becomes the table `vectors`:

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
| `lance.catalog.type` | Catalog implementation. Defaults to `directory`. `rest` is reserved for future support and is currently rejected. |
| `lance.catalog.warehouse` | Required absolute local path or object storage URI containing the Lance datasets. |
| `lance.namespace.root_database` | SQL database name for the warehouse root. Defaults to `default`. This is an alias, not a subdirectory. |

`table.<name>.uri`, `table.<name>.schema`, and the old `database` property are not supported. Nested namespaces are not exposed in this directory implementation. The connector lists existing datasets without creating or updating a namespace manifest.

For temporary S3 credentials, also set `aws.s3.session_token`. S3-compatible endpoints use `aws.s3.endpoint`, `aws.s3.enable_path_style_access`, and `aws.s3.enable_ssl`.

For the native credential chain on both FE and BE, use `aws.s3.use_aws_sdk_default_behavior = true`. Explicit catalog STS role assumptions, `aws.s3.use_instance_profile`, and `aws.s3.use_web_identity_token_file` are not supported and fail explicitly.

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
- By default, the FE creates one scan range per fragment in the selected dataset version. StarRocks distributes the ranges across eligible BEs or CNs. An empty dataset produces no ranges.
- To reduce reader startup costs for many small fragments, set the positive integer session variable `lance_scan_range_max_fragments`. The default is `1`. For example, `SET lance_scan_range_max_fragments = 4;` groups ten fragments into three ranges of four, four, and two. Use a value greater than `1` only after all eligible BEs and CNs support grouped ranges. Older readers reject multi-fragment ranges.
- Compare `Lance fragments` and `Lance scan ranges` in `EXPLAIN` with the workers that read rows in the query profile. Each range runs on one worker, so larger groups can reduce parallelism.
- Column pruning reads the projected columns and columns required by predicates. `COUNT(*)` retains a scalar column when available.
- Arrow large strings and large binary values are supported. Their types are inferred from the dataset schema. Unsigned integers widen without overflow: `uint8` → `SMALLINT`, `uint16` → `INT`, `uint32` → `BIGINT`, and `uint64` → `DECIMAL(20,0)`.
- With `enable_decimal_v3=false`, decimal schemas must fit DecimalV2: at most 18 integer digits and 9 fractional digits. Larger schemas, including `uint64`, are rejected before scanning; use DecimalV3 to preserve their full range.
- Scalar values, dates, timestamps, and lists are supported by the reader. Dates and timestamps retain UTC semantics, including fractional values before the Unix epoch. Unsupported schema conversions fail the query instead of dropping rows.
- The catalog is read-only. For local file URIs, the FE and every eligible BE or CN must be able to access the same files at the same path.

A query uses a consistent dataset version across all references to the same table, including self-joins. If that version is no longer available, the query fails. Later queries discover fresh versions.

### Predicate pushdown

For a pinned dataset version, StarRocks can ask Lance to filter rows before decoding them. For example, in `WHERE id > 10 AND label LIKE 'a%'`, Lance can apply `id > 10` when `id` is an `INT`. StarRocks checks both conditions on the returned rows before applying `LIMIT`.

Eligible predicates include `IS NULL` and `IS NOT NULL` on top-level scalar columns, comparisons with Boolean or integer constants of the same type, and `IN` or `NOT IN` lists of up to 256 such constants. To accommodate widened unsigned fields, literals for `SMALLINT`, `INT`, and `BIGINT` must fall within 0–255, 0–65535, and 0–4294967295, respectively. Other expressions, including string comparisons, stay in StarRocks.

`EXPLAIN VERBOSE` shows `LANCE FILTER: requested` when the FE sends a filter. Native filtering requires StarRocksLance 0.1.4. With 0.1.3, the BE evaluates the full predicate after decoding.

### Group scan ranges by scalar index segment

With `lance_scalar_scan_range_mode = 'index_segment'` (the default), the FE can group fragments covered by the same scalar index segment. Set `lance_scan_range_max_fragments` above `1` to enable grouping. The default limit of `1` skips index discovery. Each segment respects this limit. Fragments outside the index use ordinary ranges.

```sql
SET lance_scan_range_max_fragments = 4;
SELECT id FROM events WHERE id > 10;
```

The FE considers scalar indexes compatible with pushed equality, range, or `IN` predicates. It prefers the index covering the most estimated rows, breaking ties by name. Set `lance_scalar_scan_range_index_column` to a column name to select its index even without a pushed predicate. The default is an empty string. To skip index discovery, set `lance_scalar_scan_range_mode = 'fragment'`.

`EXPLAIN` shows the grouping index and uncovered fragment count. This describes scheduling. The Lance SDK independently chooses how to execute the filter. If no index has usable coverage, StarRocks uses ordinary fragment grouping.

## Deployment

When upgrading, update the native reader on all BEs and CNs before upgrading the FE. Older readers reject fragment ranges. An older FE can still send a whole-dataset scan to a newer reader.

Lance is **disabled by default**. Build and deploy Lance-enabled FE and BE/CN packages on supported Linux hosts:

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

For a custom Linux dependency installation, set `StarRocksLance_ROOT`. Set `--without-connector-lance` to disable Lance. Installation details are in `thirdparty/README.md` in the source tree.
