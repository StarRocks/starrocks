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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.tvr.TvrTableDelta;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.List;
import java.util.Map;

/**
 * What the statistics of one external table scan are asked for: the table version read, the columns, and the scan
 * predicate and limit. Built once per scan and handed to the policy and the sources unchanged.
 *
 * @param estimateId            the number of this estimate in its statement (0 when it is not traced): the decisions
 *                              and the file-source status of one estimate share it, so a profile can pair them
 */
public record ScanStatsRequest(OptimizerContext session,
                               String catalogName,
                               Table table,
                               Map<ColumnRefOperator, Column> columns,
                               List<PartitionKey> partitionKeys,
                               ScalarOperator predicate,
                               long limit,
                               TvrVersionRange versionRange,
                               long estimateId) {

    public ScanStatsRequest(OptimizerContext session, String catalogName, Table table,
                            Map<ColumnRefOperator, Column> columns, List<PartitionKey> partitionKeys,
                            ScalarOperator predicate, long limit, TvrVersionRange versionRange) {
        this(session, catalogName, table, columns, partitionKeys, predicate, limit, versionRange, 0);
    }

    /** This request, numbered as one estimate of its statement. */
    public ScanStatsRequest withEstimateId(long estimateId) {
        return new ScanStatsRequest(session, catalogName, table, columns, partitionKeys, predicate, limit,
                versionRange, estimateId);
    }

    /**
     * An incremental read of the rows added between two snapshots: whole-table statistics do not describe it.
     */
    public boolean isIncrementalRead() {
        return versionRange instanceof TvrTableDelta && versionRange.start() != null
                && versionRange.start().isPresent();
    }

    public boolean isQueryTriggerAnalyzeEnabled() {
        return session.getOptimizerOptions().isQueryTriggerAnalyzeEnabled();
    }
}
