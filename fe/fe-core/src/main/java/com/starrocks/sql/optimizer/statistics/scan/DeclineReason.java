// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.sql.optimizer.statistics.scan;

/**
 * Why a statistics source did not answer for a scan. Every source declines with one of these, so a policy (and the
 * trace) can tell a source that cannot answer this scan from one that ran out of time, and act on it.
 */
public enum DeclineReason {
    /** A switch turned the source off. */
    OFF,
    /** The source does not apply to this scan: another table format, version range or predicate shape. */
    NOT_APPLICABLE,
    /** The scan reads only the rows added between two snapshots. */
    INCREMENTAL_READ,
    /** The table metadata the source needs (the snapshot) is missing. */
    NO_METADATA,
    /** The metadata does not hold the row counts the source needs. */
    NO_ROW_COUNTS,
    /** The source would have to read manifests not kept in memory. */
    MANIFEST_NOT_IN_MEMORY,
    /** The predicted work exceeds the planning budget. */
    OVER_BUDGET,
    /** The collection did not finish within the planning budget, now or earlier in the query. */
    DEADLINE,
    /** The source would count rows that do not apply the predicate the policy needs applied. */
    PREDICATE_NOT_ABSORBED,
    /** A partition predicate the source cannot map onto the partitions of the table version. */
    PARTITION_PREDICATE_NOT_CONVERTIBLE,
    /** A partition predicate keeps part of a partition, and no estimate of that part can (or may) be used. */
    PARTIAL_PARTITION_NOT_INTERPOLABLE,
    /** A partition predicate on a schema the table has since changed. */
    HISTORICAL_SCHEMA,
    /** No column the predicate falls on has per-partition ANALYZE statistics that can be used. */
    NO_PARTITION_SUMMARY,
    /** The table has no partition column the predicate can be counted on. */
    NO_PARTITION_COLUMNS,
    /** What was written since ANALYZE cannot be told. */
    STALE_UNKNOWN,
    /** Partitions written since ANALYZE may hold rows the analyzed partitions cannot account for. */
    STALE_PARTITIONS,
    /** The table changed since ANALYZE and no analyzed partition matches the predicate. */
    NO_MATCH,
    /** Reading the source failed. */
    ERROR
}
