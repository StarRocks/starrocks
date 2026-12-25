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

package com.starrocks.connector.lance;

import com.starrocks.connector.Connector;
import com.starrocks.connector.ConnectorContext;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.qe.ConnectContext;

import java.util.Map;

public class LanceConnector implements Connector {
    private final String catalogName;
    private final Map<String, String> properties;
    private final LanceCatalog catalog;
    private final LanceSnapshotCache snapshots;

    public LanceConnector(ConnectorContext context) {
        this.catalogName = context.getCatalogName();
        this.properties = Map.copyOf(context.getProperties());
        this.catalog = LanceMetadata.createCatalog(this.properties);
        // Validate configuration before publishing the connector.
        // The loader belongs to this catalog generation, independent of the first query to use it.
        LanceMetadata loader = new LanceMetadata(catalogName, this.properties, catalog);
        snapshots = LanceSnapshotCache.create(this.properties, loader::loadSnapshot);
    }

    @Override
    public ConnectorMetadata getMetadata() {
        ConnectContext context = ConnectContext.get();
        if (context == null) {
            return new LanceMetadata(catalogName, properties, catalog, snapshots);
        }
        // Cache eviction or ALTER CATALOG must not replace a statement's pinned snapshots.
        return context.getOrCreateLanceMetadata(catalogName,
                () -> new LanceMetadata(catalogName, properties, catalog, snapshots));
    }

    @Override
    public void shutdown() {
        if (snapshots != null) {
            snapshots.clear();
        }
    }
}
