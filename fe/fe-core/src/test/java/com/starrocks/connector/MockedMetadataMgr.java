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

import com.google.common.base.Strings;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.TemporaryTableMgr;
import com.starrocks.sql.optimizer.dump.ExternalScanStatsRecord;
import com.starrocks.sql.optimizer.dump.ReplayScanStatsSources;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsSources;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class MockedMetadataMgr extends MetadataMgr {
    private final Map<String, ConnectorMetadata> metadatas = new HashMap<>();
    private final LocalMetastore localMetastore;
    // what the statistics sources answered per external scan in the query dump being replayed; empty otherwise
    private Map<String, List<ExternalScanStatsRecord>> replayScanStatistics = Map.of();

    public MockedMetadataMgr(LocalMetastore localMetastore, ConnectorMgr connectorMgr) {
        super(localMetastore, new TemporaryTableMgr(), connectorMgr, new ConnectorTblMetaInfoMgr());
        this.localMetastore = localMetastore;
    }

    public void registerMockedMetadata(String catalogName, ConnectorMetadata metadata) {
        metadatas.put(catalogName, metadata);
    }

    public void unregisterMockedMetadata(String catalogName) {
        metadatas.remove(catalogName);
    }

    public void setReplayScanStatistics(Map<String, List<ExternalScanStatsRecord>> records) {
        this.replayScanStatistics = records == null ? Map.of() : records;
    }

    @Override
    protected ScanStatsSources scanStatsSources() {
        ScanStatsSources sources = super.scanStatsSources();
        return replayScanStatistics.isEmpty() ? sources : new ReplayScanStatsSources(sources, replayScanStatistics);
    }

    @Override
    public Optional<ConnectorMetadata> getOptionalMetadata(String catalogName) {
        if (Strings.isNullOrEmpty(catalogName) || CatalogMgr.isInternalCatalog(catalogName)) {
            return Optional.of(localMetastore);
        } else {
            return Optional.ofNullable(metadatas.get(catalogName));
        }
    }
}
