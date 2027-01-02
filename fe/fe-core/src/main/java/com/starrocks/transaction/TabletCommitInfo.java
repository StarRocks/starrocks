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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/transaction/TabletCommitInfo.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.transaction;

import com.google.common.collect.Lists;
import com.google.gson.Gson;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.io.Writable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TTabletCommitInfo;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.validation.constraints.NotNull;

public class TabletCommitInfo implements Writable {

    private long tabletId;
    private long backendId;

    // For low cardinality string column with global dict
    private List<ColumnId> invalidDictCacheColumns = Lists.newArrayList();
    private List<ColumnId> validDictCacheColumns = Lists.newArrayList();
    private List<Long> validDictCollectedVersions = Lists.newArrayList();
    private List<Long> dictContentIdentities = Collections.emptyList();

    public TabletCommitInfo() {
    }

    public TabletCommitInfo(long tabletId, long backendId) {
        super();
        this.tabletId = tabletId;
        this.backendId = backendId;
    }

    public TabletCommitInfo(long tabletId, long backendId, List<ColumnId> invalidDictCacheColumns,
                            List<ColumnId> validDictCacheColumns, List<Long> validDictCollectedVersions) {
        this.tabletId = tabletId;
        this.backendId = backendId;
        this.invalidDictCacheColumns = invalidDictCacheColumns;
        this.validDictCacheColumns = validDictCacheColumns;
        this.validDictCollectedVersions = validDictCollectedVersions;
    }

    public long getTabletId() {
        return tabletId;
    }

    public long getBackendId() {
        return backendId;
    }

    public List<ColumnId> getInvalidDictCacheColumns() {
        return invalidDictCacheColumns;
    }

    public List<ColumnId> getValidDictCacheColumns() {
        return validDictCacheColumns;
    }

    public List<Long> getValidDictCollectedVersions() {
        return validDictCollectedVersions;
    }

    // Withdraws the report that the load was checked against these columns' dicts. Invalid reports are kept.
    public void clearValidDictCacheColumns() {
        validDictCacheColumns = Lists.newArrayList();
        validDictCollectedVersions = Lists.newArrayList();
        dictContentIdentities = Collections.emptyList();
    }

    // A column counts as checked against a dict only if every plan that wrote to the table reported it valid. Some
    // commits merge the tablet reports of several plans: the statements of an explicit transaction (shared-data
    // tables allow several on one table) and the loading tasks of a broker load. The txn state listener takes the
    // valid columns from the first tablet that reports any, so one plan checked against the dict would vouch for
    // another that reported nothing for the column, such as a primary key partial update that leaves it out and
    // gives its new rows the column's default. So a table written by more than one plan reports no valid columns,
    // and its dicts are collected again after the commit. Its invalid reports are kept. A column left unreported
    // does not count toward the dict thrash guard.
    public static void ignoreValidDictReportsOfTablesWrittenMoreThanOnce(
            Collection<? extends Collection<TabletCommitInfo>> reportsPerPlan) {
        if (reportsPerPlan.size() < 2) {
            return;
        }
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        Map<Long, Long> tableIdOfTablet = new HashMap<>();
        Map<Long, Integer> plansPerTable = new HashMap<>();
        for (Collection<TabletCommitInfo> reports : reportsPerPlan) {
            Set<Long> tableIds = new HashSet<>();
            for (TabletCommitInfo info : reports) {
                TabletMeta tabletMeta = invertedIndex.getTabletMeta(info.getTabletId());
                if (tabletMeta != null) {
                    tableIdOfTablet.put(info.getTabletId(), tabletMeta.getTableId());
                    tableIds.add(tabletMeta.getTableId());
                }
            }
            tableIds.forEach(tableId -> plansPerTable.merge(tableId, 1, Integer::sum));
        }
        for (Collection<TabletCommitInfo> reports : reportsPerPlan) {
            for (TabletCommitInfo info : reports) {
                Long tableId = tableIdOfTablet.get(info.getTabletId());
                if (tableId != null && plansPerTable.get(tableId) > 1) {
                    info.clearValidDictCacheColumns();
                }
            }
        }
    }

    public void mergeDictContentIdentities(Map<ColumnId, Long> identities, Set<ColumnId> invalidColumns) {
        if (dictContentIdentities.size() != validDictCacheColumns.size()) {
            return;
        }
        for (int i = 0; i < validDictCacheColumns.size(); i++) {
            ColumnId column = validDictCacheColumns.get(i);
            Long identity = dictContentIdentities.get(i);
            Long previous = identities.putIfAbsent(column, identity);
            if (previous != null && !previous.equals(identity)) {
                invalidColumns.add(column);
            }
        }
    }

    public void setTabletId(long tabletId) {
        this.tabletId = tabletId;
    }

    public void setBackendId(long backendId) {
        this.backendId = backendId;
    }

    @NotNull
    public static List<TabletCommitInfo> fromThrift(List<TTabletCommitInfo> tTabletCommitInfos) {
        List<TabletCommitInfo> commitInfos = Lists.newArrayList();
        if (tTabletCommitInfos == null) {
            return commitInfos;
        }
        for (TTabletCommitInfo tTabletCommitInfo : tTabletCommitInfos) {
            if (tTabletCommitInfo.isSetInvalid_dict_cache_columns()) {
                TabletCommitInfo info = new TabletCommitInfo(tTabletCommitInfo.getTabletId(),
                        tTabletCommitInfo.getBackendId(),
                        tTabletCommitInfo.getInvalid_dict_cache_columns()
                                .stream()
                                .map(ColumnId::create)
                                .collect(Collectors.toList()),
                        tTabletCommitInfo.getValid_dict_cache_columns()
                                .stream()
                                .map(ColumnId::create)
                                .collect(Collectors.toList()),
                        tTabletCommitInfo.getValid_dict_collected_versions());
                if (tTabletCommitInfo.isSetValid_dict_content_identities()) {
                    info.dictContentIdentities = tTabletCommitInfo.getValid_dict_content_identities();
                }
                commitInfos.add(info);
            } else {
                commitInfos.add(new TabletCommitInfo(tTabletCommitInfo.getTabletId(),
                        tTabletCommitInfo.getBackendId()));
            }

        }
        return commitInfos;
    }






    @Override
    public String toString() {
        Gson gson = new Gson();
        return gson.toJson(this);
    }

    @Override
    public int hashCode() {
        return Long.hashCode(tabletId);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof TabletCommitInfo)) {
            return false;
        }

        TabletCommitInfo info = (TabletCommitInfo) obj;
        return (tabletId == info.tabletId) && (backendId == info.backendId);
    }
}
