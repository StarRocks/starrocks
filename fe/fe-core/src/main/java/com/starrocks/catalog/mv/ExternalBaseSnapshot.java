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

package com.starrocks.catalog.mv;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;

import java.nio.charset.StandardCharsets;
import java.util.Optional;

/**
 * The column schema of an external base table of a materialized view, as of the table version it was taken at.
 * Only Delta Lake tables are supported.
 *
 * <p>The fingerprint hashes, per user-visible column, its name, type, physical name and field id, so a rename, a type
 * change, an added or dropped column and a column-mapping change all alter it. A table whose version still equals the
 * snapshot's matches without hashing its schema again.
 */
public class ExternalBaseSnapshot {

    private static final char FIELD_SEPARATOR = '\0';

    // Keyed by table identity and version: a version's schema never changes, so an entry never goes stale.
    private static final Cache<String, String> FINGERPRINT_CACHE = CacheBuilder.newBuilder()
            .maximumSize(Config.mv_external_base_table_fingerprint_cache_max_size)
            .build();

    @SerializedName(value = "metadataVersion")
    private final long metadataVersion;
    @SerializedName(value = "fingerprint")
    private final String fingerprint;

    ExternalBaseSnapshot(long metadataVersion, String fingerprint) {
        this.metadataVersion = metadataVersion;
        this.fingerprint = fingerprint;
    }

    public static boolean supports(Table table) {
        return table instanceof DeltaLakeTable deltaTable && deltaTable.getDeltaSnapshot() != null;
    }

    public static Optional<ExternalBaseSnapshot> of(Table table) {
        if (!supports(table)) {
            return Optional.empty();
        }
        DeltaLakeTable deltaTable = (DeltaLakeTable) table;
        return Optional.of(new ExternalBaseSnapshot(versionOf(deltaTable), fingerprintOf(deltaTable)));
    }

    public boolean matches(Table table) {
        if (!supports(table)) {
            return false;
        }
        DeltaLakeTable deltaTable = (DeltaLakeTable) table;
        return versionOf(deltaTable) == metadataVersion || fingerprintOf(deltaTable).equals(fingerprint);
    }

    public long getMetadataVersion() {
        return metadataVersion;
    }

    public String getFingerprint() {
        return fingerprint;
    }

    private static long versionOf(DeltaLakeTable table) {
        return table.getDeltaSnapshot().getVersion();
    }

    private static String fingerprintOf(DeltaLakeTable table) {
        String cacheKey = table.getCatalogName() + "." + table.getCatalogDBName() + "." + table.getTableIdentifier()
                + "@" + versionOf(table);
        return FINGERPRINT_CACHE.asMap().computeIfAbsent(cacheKey, key -> {
            Hasher hasher = Hashing.sha256().newHasher();
            // The visible schema only: the hidden meta columns (such as _file) are synthesized by StarRocks, not read
            // from the Delta log, so they say nothing about the upstream table.
            for (Column column : table.getBaseSchema()) {
                hasher.putString(column.getName(), StandardCharsets.UTF_8).putChar(FIELD_SEPARATOR)
                        .putString(column.getType().toSql(), StandardCharsets.UTF_8).putChar(FIELD_SEPARATOR)
                        .putString(physicalNameOf(column), StandardCharsets.UTF_8).putChar(FIELD_SEPARATOR)
                        .putInt(column.getUniqueId()).putChar(FIELD_SEPARATOR);
            }
            return hasher.hash().toString();
        });
    }

    private static String physicalNameOf(Column column) {
        String physicalName = column.getPhysicalName();
        return physicalName == null || physicalName.isEmpty() ? column.getName() : physicalName;
    }
}
