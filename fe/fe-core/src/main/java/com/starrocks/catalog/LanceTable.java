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

import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.planner.DescriptorTable.ReferencedPartitionInfo;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TLanceTable;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

public class LanceTable extends Table {

    private final String uri;

    private final long datasetVersion;

    // A missing list denotes a legacy metadata reader. An empty list denotes a known empty manifest.
    private final List<Long> fragmentIds;
    // Aligned with fragmentIds from the same manifest. Missing counts never imply zero rows.
    private final List<Long> fragmentRowCounts;
    private final OptionalLong liveRows;
    private final boolean checkedDeletions;

    private final String catalogName;

    private final String dbName;

    private final TCloudConfiguration cloudConfiguration;

    public LanceTable(long id, String name, List<Column> schema, String uri) {
        this(id, null, name, schema, uri);
    }

    public LanceTable(long id, String catalogName, String name, List<Column> schema, String uri) {
        this(id, catalogName, "", name, schema, uri);
    }

    public LanceTable(long id, String catalogName, String dbName, String name, List<Column> schema, String uri) {
        this(id, catalogName, dbName, name, schema, uri, 0);
    }

    public LanceTable(long id, String catalogName, String dbName, String name, List<Column> schema, String uri,
                      long datasetVersion) {
        this(id, catalogName, dbName, name, schema, uri, datasetVersion, new CloudConfiguration());
    }

    public LanceTable(long id, String catalogName, String dbName, String name, List<Column> schema, String uri,
                      long datasetVersion, CloudConfiguration cloudConfiguration) {
        this(id, catalogName, dbName, name, schema, uri, datasetVersion, cloudConfiguration, null);
    }

    public LanceTable(long id, String catalogName, String dbName, String name, List<Column> schema, String uri,
                      long datasetVersion, CloudConfiguration cloudConfiguration, List<Long> fragmentIds) {
        this(id, catalogName, dbName, name, schema, uri, datasetVersion, cloudConfiguration, fragmentIds, null);
    }

    public LanceTable(long id, String catalogName, String dbName, String name, List<Column> schema, String uri,
                      long datasetVersion, CloudConfiguration cloudConfiguration, List<Long> fragmentIds,
                      List<Long> fragmentRowCounts) {
        this(id, catalogName, dbName, name, schema, uri, datasetVersion, cloudConfiguration, fragmentIds,
                fragmentRowCounts, false);
    }

    public LanceTable(long id, String catalogName, String dbName, String name, List<Column> schema, String uri,
                      long datasetVersion, CloudConfiguration cloudConfiguration, List<Long> fragmentIds,
                      List<Long> fragmentRowCounts, boolean checkedDeletions) {
        super(id, name, TableType.LANCE, schema);
        if (fragmentIds != null) {
            if (datasetVersion <= 0) {
                throw new StarRocksConnectorException("Lance fragments require a pinned dataset version");
            }
            Set<Long> seen = new HashSet<>();
            for (Long fragmentId : fragmentIds) {
                if (fragmentId == null || fragmentId < 0 || !seen.add(fragmentId)) {
                    throw new StarRocksConnectorException("Invalid or duplicate Lance fragment ID");
                }
            }
        }
        this.fragmentIds = fragmentIds == null ? null : List.copyOf(fragmentIds);
        if (fragmentRowCounts != null && (fragmentIds == null || fragmentRowCounts.size() != fragmentIds.size())) {
            throw new StarRocksConnectorException("Mismatched Lance fragment row counts");
        }
        this.fragmentRowCounts = fragmentRowCounts == null ? List.of() : List.copyOf(fragmentRowCounts);
        this.liveRows = countRows();
        this.checkedDeletions = checkedDeletions;
        this.cloudConfiguration = new TCloudConfiguration();
        cloudConfiguration.toThrift(this.cloudConfiguration);
        this.datasetVersion = datasetVersion;
        this.uri = uri;
        this.catalogName = catalogName;
        this.dbName = dbName;
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public String getCatalogDBName() {
        return dbName == null ? "" : dbName;
    }

    @Override
    public String getCatalogTableName() {
        return getName();
    }

    public String getUri() {
        return uri;
    }

    public TCloudConfiguration getCloudConfiguration() {
        return cloudConfiguration.deepCopy();
    }

    public long getDatasetVersion() {
        return datasetVersion;
    }

    public boolean hasFragmentMetadata() {
        return fragmentIds != null;
    }

    public List<Long> getFragmentIds() {
        return fragmentIds == null ? List.of() : fragmentIds;
    }

    private OptionalLong countRows() {
        if (fragmentIds == null || fragmentRowCounts.size() != fragmentIds.size()) {
            return OptionalLong.empty();
        }
        long total = 0;
        for (long rows : fragmentRowCounts) {
            if (rows < 0 || rows > Long.MAX_VALUE - total) {
                return OptionalLong.empty();
            }
            total += rows;
        }
        return OptionalLong.of(total);
    }

    public OptionalLong getLiveRows() {
        return liveRows;
    }

    public boolean canPruneFragmentsForLimit() {
        return checkedDeletions && liveRows.isPresent();
    }

    public List<Long> getFragmentRowCounts() {
        return fragmentRowCounts;
    }

    @Override
    public String getUUID() {
        if (catalogName == null || getCatalogDBName().isEmpty() || uri == null) {
            return super.getUUID();
        }
        // Connector IDs change on every query. Key ANALYZE by the logical table and its location,
        // so a new version can reuse column statistics without putting the URI into statistics SQL.
        String locationId = UUID.nameUUIDFromBytes(uri.getBytes(StandardCharsets.UTF_8)).toString();
        return StatisticsUtils.buildEncodedTableUUID(catalogName, dbName, getName(), locationId);
    }

    @Override
    public String getTableLocation() {
        return getUri();
    }

    @Override
    public boolean isSupported() {
        return true;
    }

    @Override
    public boolean isAnalyzableExternalTable() {
        return true;
    }

    @Override
    public List<Column> getPartitionColumns() {
        return List.of();
    }

    @Override
    public List<String> getPartitionColumnNames() {
        return List.of();
    }

    @Override
    public TTableDescriptor toThrift(List<ReferencedPartitionInfo> partitions) {
        TLanceTable tLanceTable = new TLanceTable();
        tLanceTable.setLance_dataset_uri(getUri());
        if (datasetVersion > 0) {
            tLanceTable.setLance_dataset_version(datasetVersion);
        }

        TTableDescriptor tTableDescriptor =
                new TTableDescriptor(id, TTableType.LANCE_TABLE, fullSchema.size(), 0, getCatalogTableName(), getCatalogDBName());
        tTableDescriptor.setLanceTable(tLanceTable);
        return tTableDescriptor;
    }
}
