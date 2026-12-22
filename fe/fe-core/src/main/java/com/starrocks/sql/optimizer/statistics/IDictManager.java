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


package com.starrocks.sql.optimizer.statistics;

import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.FeConstants;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface IDictManager {
    // Takes the scanned table rather than its id so the table's database can be resolved from the table
    // itself: a view's base tables may live in a database the statement never names.
    boolean hasGlobalDict(OlapTable table, ColumnId columnName, long versionTime);

    void updateGlobalDict(OlapTable table, ColumnId columnName, long collectedVersion,
                          long versionTime, Long contentIdentity);

    boolean hasGlobalDict(long tableId, ColumnId columnName);

    void removeGlobalDict(OlapTable table, ColumnId columnName);

    void disableGlobalDict(long tableId);

    void enableGlobalDict(long tableId);

    // Clear the in-memory forbid state for specific columns (used by ALTER TABLE ... ENABLE DICTIONARY
    // and its edit-log replay, so an explicit ENABLE takes effect immediately on every FE).
    default void clearForbiddenColumns(long tableId, java.util.Set<String> columnNames) {
    }

    // True if the column currently has an in-memory low-cardinality dict forbid (thrash guard or
    // cardinality blacklist). Used to coordinate a pending async guard write with a concurrent ENABLE.
    default boolean isColumnForbidden(long tableId, String columnName) {
        return false;
    }

    // You should call `hasGlobalDict` firstly to ensure the global dict exist
    Optional<ColumnDict> getGlobalDict(long tableId, ColumnId columnName);

    /**
     * For JSON type column, we use a different dict manager
     * For example, '{"f1": "a", "f2": "b"}' will be stored as multiple entries in the cache.
     * Cache Invalidation: All fields in the JSON will be invalidated when the JSON is updated
     * Cache Population: the cache is populated when the JSON field is first accessed
     * TODO(murphy) invalidate individual json field when the JSON is updated
     */
    default boolean hasGlobalDictForJson(long tableId, ColumnId columnName) {
        return false;
    }

    default List<ColumnDict> getGlobalDictForJson(long tableId, ColumnId columnName) {
        return List.of();
    }

    default void removeGlobalDictForJson(long tableId, ColumnId columnName) {
    }

    // Drops the table's dicts that a load which just became visible was not checked against (validColumns are
    // the ones it reported valid), and discards the result of the table's collections still running.
    default void removeGlobalDictsNotValidatedBy(OlapTable table, Collection<ColumnId> validColumns) {
    }

    static IDictManager getInstance() {
        if (FeConstants.USE_MOCK_DICT_MANAGER) {
            return MockDictManager.getInstance();
        } else {
            return CacheDictManager.getInstance();
        }
    }
}
