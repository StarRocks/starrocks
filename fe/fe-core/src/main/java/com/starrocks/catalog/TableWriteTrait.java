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

package com.starrocks.catalog;

/**
 * How INSERT planning and execution treat a table. Each table class declares its traits by overriding
 * {@link Table#getWriteTraits()}; the planner and executor check a trait instead of listing table types, so a
 * new table format opts in by declaring traits in its own class.
 */
public enum TableWriteTrait {
    /**
     * The BE writes the rows as data files (Parquet, ORC, ...) through a connector chunk sink, as for Hive, Iceberg
     * and FILES(): connector sink spill applies and native geo types are refused.
     */
    DATA_FILE_SINK,
    /** The sink can run on the pipeline engine. */
    PIPELINE_SINK,
    /** The sink fragment gets an explicit sink DOP and counts as having a table sink. */
    TABLE_SINK_FRAGMENT,
    /** Static partition INSERT where the partition columns are identity columns skipped from the select list. */
    HIVE_STYLE_STATIC_PARTITION,
    /** An external lake table written by a connector sink, validated by the external write checks. */
    EXTERNAL_WRITE_TARGET,
    /** INSERT OVERWRITE is handled by the connector sink and not by an overwrite job. */
    CONNECTOR_SINK_OVERWRITE,
    /** The table cannot be written when it is resolved in the internal catalog. */
    INTERNAL_CATALOG_UNSUPPORTED,
    /** INSERT does not open a StarRocks load transaction. */
    NO_LOAD_TRANSACTION,
    /**
     * The sink reports a value that overflows its column, so the cast to the column keeps the overflow instead of giving
     * NULL. {@link com.starrocks.sql.common.WriteAssignment} decides for which types.
     */
    CHECKED_ASSIGNMENT
}
