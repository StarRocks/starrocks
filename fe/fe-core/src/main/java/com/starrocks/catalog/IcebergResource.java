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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.DdlException;
import com.starrocks.common.proc.BaseProcResult;
import com.starrocks.connector.iceberg.IcebergCatalogType;
import com.starrocks.persist.AlterResourceInfo;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.IcebergResourcePB;
import com.starrocks.persist.proto.ResourcePB;
import org.apache.commons.lang.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;

import static com.starrocks.common.util.Util.validateMetastoreUris;

/**
 * Iceberg resource for external Iceberg table
 * <p>
 * Iceberg resource example:
 * CREATE EXTERNAL RESOURCE "iceberg0"
 * PROPERTIES
 * (
 * "type" = "iceberg",
 * "iceberg.catalog.type"="hive"
 * );
 * <p>
 * DROP RESOURCE "iceberg0";
 */
public class IcebergResource extends Resource {
    private static final Logger LOG = LogManager.getLogger(IcebergResource.class);

    private static final String ICEBERG_CATALOG = "iceberg.catalog.type";
    @Deprecated
    private static final String ICEBERG_CATALOG_LEGACY = "starrocks.catalog-type";
    @Deprecated
    private static final String ICEBERG_METASTORE_URIS = "iceberg.catalog.hive.metastore.uris";
    private static final String HIVE_METASTORE_URIS = "hive.metastore.uris";
    private static final String ICEBERG_IMPL = "iceberg.catalog-impl";

    @SerializedName(value = "catalogType")
    private String catalogType;

    @SerializedName(value = "metastoreURIs")
    private String metastoreURIs;

    @SerializedName(value = "catalogImpl")
    private String catalogImpl;

    @SerializedName(value = "properties")
    private Map<String, String> properties;

    public IcebergResource(String name) {
        super(name, ResourceType.ICEBERG);
        properties = Maps.newHashMap();
    }

    @Override
    protected void setProperties(Map<String, String> properties) throws DdlException {
        Preconditions.checkNotNull(properties, "Properties of iceberg resource is null!");
        this.properties = Maps.newHashMap(properties);
        catalogType = properties.get(ICEBERG_CATALOG);
        if (StringUtils.isBlank(catalogType)) {
            catalogType = properties.get(ICEBERG_CATALOG_LEGACY);
            if (StringUtils.isBlank(catalogType)) {
                throw new DdlException(ICEBERG_CATALOG + " must be set in properties");
            }
        }

        switch (IcebergCatalogType.fromString(catalogType)) {
            case HIVE_CATALOG:
                metastoreURIs = properties.get(HIVE_METASTORE_URIS);
                if (metastoreURIs == null) {
                    metastoreURIs = properties.get(ICEBERG_METASTORE_URIS);
                }
                if (StringUtils.isBlank(metastoreURIs)) {
                    throw new DdlException(HIVE_METASTORE_URIS + " must be set in properties");
                }
                break;
            case CUSTOM_CATALOG:
                catalogImpl = properties.get(ICEBERG_IMPL);
                if (StringUtils.isBlank(catalogImpl)) {
                    throw new DdlException(ICEBERG_IMPL + " must be set in properties");
                }
                try {
                    Thread.currentThread().getContextClassLoader().loadClass(catalogImpl);
                } catch (ClassNotFoundException e) {
                    throw new DdlException("Unknown class: " + catalogImpl);
                }
                break;
            default:
                throw new DdlException("Unexpected globalStateMgr type: " + catalogType);
        }
    }

    @Override
    protected void getProcNodeData(BaseProcResult result) {
        String lowerCaseType = type.name().toLowerCase();
        switch (IcebergCatalogType.fromString(catalogType)) {
            case HIVE_CATALOG:
                result.addRow(Lists.newArrayList(name, lowerCaseType, HIVE_METASTORE_URIS, metastoreURIs));
                break;
            case CUSTOM_CATALOG:
                result.addRow(Lists.newArrayList(name, lowerCaseType, ICEBERG_IMPL, catalogImpl));
                break;
            default:
                LOG.warn("Unexpected globalStateMgr type: " + catalogType);
                break;
        }
    }

    public String getHiveMetastoreURIs() {
        return metastoreURIs;
    }

    public Map<String, String> getProperties() {
        return properties == null ? Maps.newHashMap() : properties;
    }

    public String getIcebergImpl() {
        return catalogImpl;
    }

    public IcebergCatalogType getCatalogType() {
        return IcebergCatalogType.fromString(catalogType);
    }

    /**
     * <p>alter the resource properties.</p>
     * <p>the user can not alter the property that the system does not support.
     *
     * @param properties the properties that user uses to alter
     * @throws DdlException
     */
    @Override
    public AlterResourceInfo checkAlterProperties(Map<String, String> properties) throws DdlException {
        Preconditions.checkState(properties != null, "properties can not be null");

        String changedMetastoreURIs = null;
        String changedCatalogImpl = null;
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (ICEBERG_METASTORE_URIS.equals(key) || HIVE_METASTORE_URIS.equals(key)) {
                if (StringUtils.isBlank(value)) {
                    throw new DdlException(HIVE_METASTORE_URIS + " can not be null");
                }
                validateMetastoreUris(value);
                changedMetastoreURIs = value;
            } else if (ICEBERG_IMPL.equals(key)) {
                if (StringUtils.isBlank(value)) {
                    throw new DdlException(ICEBERG_IMPL + " can not be null");
                }
                changedCatalogImpl = value;
            } else {
                throw new DdlException(String.format("property %s has not support yet", key));
            }
        }
        if (changedMetastoreURIs == null && changedCatalogImpl == null) {
            return null;
        } else {
            return new AlterResourceInfo(name, changedMetastoreURIs, changedCatalogImpl);
        }
    }

    @Override
    public void alterProperties(AlterResourceInfo info) {
        if (info.getMetastoreURIs() != null) {
            this.metastoreURIs = info.getMetastoreURIs();
        }
        if (info.getCatalogImpl() != null) {
            this.catalogImpl = info.getCatalogImpl();
        }
    }

    @Override
    protected void fillProtoVariant(ResourcePB.Builder builder) {
        IcebergResourcePB.Builder variant = IcebergResourcePB.newBuilder();
        if (catalogType != null) {
            variant.setCatalogType(catalogType);
        }
        if (metastoreURIs != null) {
            variant.setMetastoreUris(metastoreURIs);
        }
        if (catalogImpl != null) {
            variant.setCatalogImpl(catalogImpl);
        }
        if (properties != null) {
            variant.setProperties(ProtoMaps.toStringMapProto(properties));
        }
        builder.setKind(ResourcePB.Kind.ICEBERG_RESOURCE).setIcebergResource(variant);
    }

    @Override
    protected void fillFromVariantProto(ResourcePB pb) {
        IcebergResourcePB variant = pb.getIcebergResource();
        if (variant.hasCatalogType()) {
            catalogType = variant.getCatalogType();
        }
        if (variant.hasMetastoreUris()) {
            metastoreURIs = variant.getMetastoreUris();
        }
        if (variant.hasCatalogImpl()) {
            catalogImpl = variant.getCatalogImpl();
        }
        if (variant.hasProperties()) {
            properties = ProtoMaps.fromStringMapProto(variant.getProperties());
        }
    }
}
