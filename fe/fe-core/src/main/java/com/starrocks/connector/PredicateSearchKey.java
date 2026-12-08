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

package com.starrocks.connector;

import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.Objects;
import java.util.Set;

public class PredicateSearchKey {
    private final String databaseName;
    private final String tableName;
    private final GetRemoteFilesParams params;

    public static PredicateSearchKey of(String databaseName, String tableName, GetRemoteFilesParams params) {
        return new PredicateSearchKey(databaseName, tableName, params);
    }

    public PredicateSearchKey(String databaseName, String tableName, GetRemoteFilesParams params) {
        this.databaseName = databaseName;
        this.tableName = tableName;
        this.params = params;
    }

    public String getDatabaseName() {
        return databaseName;
    }

    public String getTableName() {
        return tableName;
    }

    public TvrVersionRange getVersion() {
        return params.getTableVersionRange();
    }

    public ScalarOperator getPredicate() {
        return params.getPredicate();
    }

    public GetRemoteFilesParams getParams() {
        return params;
    }

    // The columns whose statistics the planned files carry (null: all, or none without column statistics). Scans
    // with different stats columns must not share planned files.
    private Set<String> statsColumns() {
        return params.isEnableColumnStats() ? params.getStatsColumnNames() : null;
    }

    // Optional statistics may be missing from the planned files, so they must not serve a scan that needs them.
    private boolean optionalColumnStats() {
        return params.isEnableColumnStats() && params.isOptionalColumnStats();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PredicateSearchKey that = (PredicateSearchKey) o;

        ScalarOperator thisPredicate = getPredicate();
        ScalarOperator thatPredicate = that.getPredicate();
        if (thisPredicate == null) {
            if (thatPredicate != null) {
                return false;
            }
        } else {
            if (thatPredicate == null || !thisPredicate.equivalent(thatPredicate)) {
                return false;
            }
        }
        if (params.isEnableColumnStats() != that.params.isEnableColumnStats() ||
                !Objects.equals(statsColumns(), that.statsColumns()) ||
                optionalColumnStats() != that.optionalColumnStats()) {
            return false;
        }

        return Objects.equals(getVersion(), that.getVersion()) &&
                Objects.equals(databaseName, that.databaseName) &&
                Objects.equals(tableName, that.tableName);
    }

    @Override
    public int hashCode() {
        // getPredicate()'s hashCode is id-sensitive (e.g. ColumnRefOperator hashes on id) while equals()
        // above compares predicates via equivalent() (which ignores id). Hashing on the predicate would
        // violate the hashCode/equals contract: keys that are equals() could land in different buckets.
        // Hash only the fields compared with plain equals() here; predicate equality is still enforced by
        // equals(), so lookups stay correct, just with coarser (but safe) bucketing.
        return Objects.hash(databaseName, tableName, getVersion(), params.isEnableColumnStats(),
                statsColumns(), optionalColumnStats());
    }

    @Override
    public String toString() {
        return "Filter{" + "databaseName='" + databaseName + '\'' +
                ", tableName='" + tableName + '\'' +
                ", version=" + getVersion() +
                ", predicate=" + getPredicate() +
                ", enableColumnStats=" + params.isEnableColumnStats() +
                ", statsColumns=" + statsColumns() +
                '}';
    }
}
