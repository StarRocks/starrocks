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

import com.google.common.base.Suppliers;
import com.starrocks.connector.lance.LanceIndex;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.planner.DescriptorTable.ReferencedPartitionInfo;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TLanceTable;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;

import java.util.List;
import java.util.function.Supplier;

public class LanceTable extends Table {

    private final String uri;

    private final long datasetVersion;

    private final String catalogName;

    private final String dbName;

    private final TCloudConfiguration cloudConfiguration;
    private final transient Supplier<List<LanceIndex>> indexes;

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
        this(id, catalogName, dbName, name, schema, uri, datasetVersion, cloudConfiguration, List::of);
    }

    public LanceTable(long id, String catalogName, String dbName, String name, List<Column> schema, String uri,
                      long datasetVersion, CloudConfiguration cloudConfiguration, Supplier<List<LanceIndex>> indexLoader) {
        super(id, name, TableType.LANCE, schema);
        this.indexes = Suppliers.memoize(() -> List.copyOf(indexLoader.get()));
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

    @Override
    public boolean isTemporal() {
        return true;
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

    public List<LanceIndex> getLanceIndexes() {
        return indexes.get();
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
