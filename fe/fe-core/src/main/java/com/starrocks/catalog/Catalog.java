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

import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.common.io.Writable;
import com.starrocks.common.proc.BaseProcResult;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.CatalogPB;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

public class Catalog implements Writable {
    public static final String CATALOG_TYPE = "type";

    // old external table uuid format:
    //   external_catalog_name.db_name.table_name.creation_time (4 parts, e.g. Hive/Hudi/Iceberg)
    //   external_catalog_name.db_name.table_name (3 parts, e.g. JDBC/ES)
    // new external table uuid format: table_name
    // internal table uuid format: table_id
    public static String getCompatibleTableUUID(String uuid) {
        return getCompatibleTableUUID(uuid, null, null);
    }

    public static String getCompatibleTableUUID(String uuid, String catalogName, String dbName) {
        if (uuid == null || !uuid.contains(".")) {
            return uuid;
        }
        String[] parts = uuid.split("\\.", -1);
        if (parts.length != 3 && parts.length != 4) {
            return uuid;
        }
        if (parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) {
            return uuid;
        }
        if (PrivilegeBuiltinConstants.ALL_TABLES_UUID.equals(parts[2])) {
            return uuid;
        }
        if (catalogName != null && !catalogName.isEmpty() && !parts[0].equals(catalogName)) {
            return uuid;
        }
        if (dbName != null && !dbName.isEmpty() && !parts[1].equalsIgnoreCase(dbName)) {
            return uuid;
        }
        boolean hasContext = (catalogName != null && !catalogName.isEmpty())
                && (dbName != null && !dbName.isEmpty());
        // Legacy IcebergTable.getUUID() may emit a trailing empty 4th segment ("cat.db.tbl.")
        // when the native table UUID is absent; accept it when catalog+db context matches,
        // otherwise require a non-empty 4th segment.
        if (parts.length == 4 && parts[3].isEmpty() && !hasContext) {
            return uuid;
        }
        // Without catalog or database context, only treat 4-part catalog.db.table.suffix
        // as a legacy UUID so 3-part dotted external table names (e.g. "a.b.c") are not conflated.
        if ((catalogName == null || catalogName.isEmpty()) && (dbName == null || dbName.isEmpty())
                && parts.length == 3) {
            return uuid;
        }
        return parts[2];
    }

    // old database uuid format: external_catalog_name.db_name
    // new database uuid format: db_name
    // internal database uuid format: db_id
    public static String getCompatibleDbUUID(String uuid) {
        return getCompatibleDbUUID(uuid, null);
    }

    // Only a uuid that starts with "<catalogName>." is treated as the old format. Everything after the prefix is the
    // database name, which can contain dots itself, e.g. a nested Iceberg namespace.
    public static String getCompatibleDbUUID(String uuid, String catalogName) {
        if (uuid == null || catalogName == null || catalogName.isEmpty()) {
            return uuid;
        }
        String prefix = catalogName + ".";
        if (!uuid.startsWith(prefix)) {
            return uuid;
        }
        String dbName = uuid.substring(prefix.length());
        if (dbName.isEmpty() || PrivilegeBuiltinConstants.ALL_DATABASES_UUID.equals(dbName)) {
            return uuid;
        }
        return dbName;
    }

    // Reserved fields for later support operations such as rename
    @SerializedName("id")
    protected long id;
    @SerializedName(value = "name")
    protected String name;
    @SerializedName(value = "comment")
    protected String comment;
    @SerializedName(value = "config")
    protected Map<String, String> config;

    public Catalog(long id, String name, Map<String, String> config, String comment) {
        this.id = id;
        this.name = name;
        this.config = config;
        this.comment = comment;
    }

    public long getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getType() {
        return config.get(CATALOG_TYPE);
    }

    public Map<String, String> getConfig() {
        return config;
    }

    public String getComment() {
        return comment;
    }

    public String getDisplayComment() {
        return CatalogUtils.addEscapeCharacter(comment);
    }

    public void getProcNodeData(BaseProcResult result) {
        result.addRow(Lists.newArrayList(this.getName(), StringUtils.capitalize(config.get(CATALOG_TYPE)), this.getComment()));
    }

    public CatalogPB toProto() {
        CatalogPB.Builder builder = CatalogPB.newBuilder();
        builder.setId(id);
        if (name != null) {
            builder.setName(name);
        }
        if (comment != null) {
            builder.setComment(comment);
        }
        if (config != null) {
            builder.setConfig(ProtoMaps.toStringMapProto(config));
        }
        return builder.build();
    }

    public static Catalog fromProto(CatalogPB pb) {
        Catalog value = new Catalog(pb.getId(), pb.getName(), null, null);
        if (pb.hasComment()) {
            value.comment = pb.getComment();
        }
        if (pb.hasConfig()) {
            value.config = ProtoMaps.fromStringMapProto(pb.getConfig());
        }
        return value;
    }
}
