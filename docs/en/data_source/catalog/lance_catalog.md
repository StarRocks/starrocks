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
- The FE creates one scan range per fragment in the selected dataset version. StarRocks distributes these ranges across eligible BEs or CNs. A single fragment runs on one worker. An empty dataset produces no ranges.
- To check parallelism, compare the `Lance fragments` count in `EXPLAIN` with the workers that read rows in the query profile. The fragment count is an upper bound on the number of workers for that scan.
- StarRocks evaluates SQL predicates on decoded rows. Predicate pushdown into Lance is not supported.
- Column pruning reads the projected columns and columns required by predicates. `COUNT(*)` retains a scalar column when available.
- Arrow large strings and large binary values are supported. Their types are inferred from the dataset schema. Unsigned integers widen without overflow: `uint8` → `SMALLINT`, `uint16` → `INT`, `uint32` → `BIGINT`, and `uint64` → `DECIMAL(20,0)`.
- With `enable_decimal_v3=false`, decimal schemas must fit DecimalV2: at most 18 integer digits and 9 fractional digits. Larger schemas, including `uint64`, are rejected before scanning; use DecimalV3 to preserve their full range.
- Scalar values, dates, timestamps, and lists are supported by the reader. Dates and timestamps retain UTC semantics, including fractional values before the Unix epoch. Unsupported schema conversions fail the query instead of dropping rows.
- The catalog is read-only. For local file URIs, the FE and every eligible BE or CN must be able to access the same files at the same path.

A query uses a consistent dataset version across all references to the same table, including self-joins. If that version is no longer available, the query fails. Later queries discover fresh versions.

### Collect table statistics

StarRocks treats a Lance table as one unpartitioned table for statistics collection. To collect statistics for a join column, run the following statement.

```sql
ANALYZE TABLE lance_data.datasets.vectors(id);
```

The optimizer can use collected column statistics when estimating joins. When it needs a row count from metadata, it sums the live rows in the pinned dataset's fragments, excluding deleted rows. If the counts are unavailable, it uses a default estimate. Run `ANALYZE TABLE` again after large changes because column statistics are shared across versions of the same table.

### Reduce scans with LIMIT

```sql
EXPLAIN SELECT id FROM lance_data.datasets.vectors LIMIT 10;
```

For an unfiltered scan, StarRocks can skip trailing fragments when the pinned manifest provides enough live rows to satisfy the scan limit. `EXPLAIN` shows `Lance fragments after limit` when it skips fragments. Unknown deletion counts, predicates, or runtime filters prevent this pruning.

With StarRocksLance 0.1.5, a worker can also stop an unfiltered reader at the scan limit. The `LanceReaderLimitsApplied` profile counter counts readers using this optimization. StarRocks still applies the final SQL limit across workers.

## Deployment

When upgrading, update the native reader on all BEs and CNs before upgrading the FE. Older readers reject fragment ranges. An older FE can still send a whole-dataset scan to a newer reader.

Lance is **disabled by default**. Build and deploy Lance-enabled FE and BE/CN packages on supported Linux hosts:

```bash
./thirdparty/build-thirdparty.sh -j2 lance
./build.sh --fe --be --with-connector-lance
```

For a custom Linux dependency installation, set `StarRocksLance_ROOT`. Set `--without-connector-lance` to disable Lance. Installation details are in `thirdparty/README.md` in the source tree.
