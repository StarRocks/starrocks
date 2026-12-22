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

import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.optimizer.OptimizerContext;

/**
 * Every switch that decides which statistics sources a scan may use, read once per scan. The policies and the
 * collection runner test these values instead of reading the session, the configuration or the blacklist themselves.
 *
 * @param incrementalRead    the scan reads the rows added between two snapshots: whole-table statistics do not
 *                           describe it
 * @param metadataBlocked    the table is on the statistics blacklist: its statistics come from ANALYZE only
 * @param singleTableDefault {@code disable_table_stats_from_metadata_for_single_table} is set and the query reads a
 *                           single table: without ANALYZE statistics the scan keeps the default statistics
 * @param limited            the scan has a limit: reading file-level metadata is not worth it
 * <p>
 * The planning budget of the file-level source is not a switch here: it is read when the collection starts
 * ({@link #configuredFileSourceBudgetMs()}), after the policy has looked up the ANALYZE statistics.
 */
public record ScanStatsSwitches(boolean incrementalRead,
                                boolean metadataBlocked,
                                boolean singleTableDefault,
                                boolean limited) {

    static ScanStatsSwitches read(ScanStatsRequest request, boolean metadataBlocked) {
        // read for every scan, also where a policy did not look at it before: a context without a session (or
        // without its variables) has none of its switches set
        return new ScanStatsSwitches(request.isIncrementalRead(),
                metadataBlocked,
                singleTableDefault(request),
                request.limit() >= 0);
    }

    /**
     * {@code disable_table_stats_from_metadata_for_single_table} is set and the query reads a single table: without
     * ANALYZE statistics the scan keeps the default statistics.
     */
    public static boolean singleTableDefault(ScanStatsRequest request) {
        OptimizerContext session = request.session();
        SessionVariable variables = session == null ? null : session.getSessionVariable();
        return variables != null && variables.disableTableStatsFromMetadataForSingleTable()
                && session.getSourceTablesCount() == 1;
    }

<<<<<<< HEAD
    /**
     * {@code external_scan_stats_planning_budget_ms}, the planning budget of a file-level metadata source in
     * milliseconds: 0 turns the source off, a negative value sets no limit.
     */
    public static long configuredFileSourceBudgetMs() {
        return Config.external_scan_stats_planning_budget_ms;
    }

    /**
     * {@code iceberg_scan_stats_planning_budget_ms}, the planning budget of the Iceberg metadata count.
     * The legacy {@code external_scan_stats_planning_budget_ms} still applies while the Iceberg one is at its default,
     * so a configuration that sets only the old name keeps its meaning.
     */
    public static long configuredIcebergPlanningBudgetMs() {
        long iceberg = Config.iceberg_scan_stats_planning_budget_ms;
        return iceberg != Config.DEFAULT_ICEBERG_SCAN_STATS_BUDGET_MS ? iceberg
                : Config.external_scan_stats_planning_budget_ms;
    }

    /** {@code enable_iceberg_metadata_count}: an Iceberg scan counts its rows from table-level metadata only. */
    static boolean metadataCountEnabled(ScanStatsRequest request) {
        OptimizerContext session = request.session();
        SessionVariable variables = session == null ? null : session.getSessionVariable();
        return variables != null && variables.enableIcebergMetadataCount();
    }

=======
>>>>>>> 998e2c919ec... [Enhancement][RB-1306] Count Paimon and Delta Lake scan rows over an identity partition summary (#74811)
    /** Whether the file-level metadata source must not run for this scan, whatever its budget. */
    boolean fileSourceOff() {
        return limited || incrementalRead;
    }
}
