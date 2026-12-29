# Iceberg TPC-DS 10T query dumps

One query dump per TPC-DS query (103 files, `qNN.json.gz`), captured on a 10T iceberg cluster with real, fully analyzed
statistics. Same format, queries and capture steps as `../iceberg_tpcds1t/README.md`; only the differences are listed
here.

## Source

- Cluster: 1 FE + 32 BE (32 cores each), shared-nothing, captured 2026-12-26 on main `434f4bd`.
- Database: `iceberg.zz_iceberg_tpcds_sf10000_iceberg_parquet_zstd`, parquet + zstd, HMS catalog.
- Statistics: `ANALYZE FULL TABLE` on all 24 tables (941 s in total), not the samples query-trigger analyze collects.
- Checked: no column statistic of type UNKNOWN and an empty `exception` in every dump.

## Replay

`IcebergTPCDS1TReplayTest` replays the 1T dumps by default and uses two of these (`q76`, `q98`) for its 10T cases. To
replay all of them, and to write the plans out for diffing:

```bash
TPCDS_REPLAY_DIR=iceberg_tpcds10t TPCDS1T_REPLAY_OUT=<dir> mvn test -pl fe-core -Dtest=IcebergTPCDS1TReplayTest
```

At capture time, all 103 replayed plans matched the cluster's node for node, including every cardinality. The
`explain_info` in a dump is the plan of `434f4bd`, so it differs from a replay once the optimizer changes.
