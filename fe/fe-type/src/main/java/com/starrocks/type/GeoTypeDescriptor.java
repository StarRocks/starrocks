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

package com.starrocks.type;

import com.google.common.base.Ascii;
import com.google.gson.annotations.SerializedName;

import java.util.Objects;

/**
 * Immutable semantic type metadata; column representation belongs to the column/transport layer.
 * <p>
 * A plain class rather than a record: FE's GSON version cannot read a record back from FE metadata.
 */
public final class GeoTypeDescriptor {
    @SerializedName(value = "logicalType")
    private final LogicalType logicalType;
    @SerializedName(value = "edgeAlgorithm")
    private final EdgeAlgorithm edgeAlgorithm;
    @SerializedName(value = "crs")
    private final String crs;
    @SerializedName(value = "srid")
    private final Integer srid;

    public enum LogicalType {
        UNKNOWN, GEOGRAPHY, GEOMETRY
    }

    public enum EdgeAlgorithm {
        UNKNOWN, SPHERICAL, VINCENTY, THOMAS, ANDOYER, KARNEY, PLANAR
    }

    /** Creates a descriptor by canonicalizing the CRS and preserving the supplied optional SRID. */
    public GeoTypeDescriptor(LogicalType logicalType, EdgeAlgorithm edgeAlgorithm, String crs, Integer srid) {
        this.logicalType = Objects.requireNonNull(logicalType);
        this.edgeAlgorithm = Objects.requireNonNull(edgeAlgorithm);
        this.crs = Ascii.toUpperCase(Objects.requireNonNull(crs));
        this.srid = srid;
    }

    public LogicalType logicalType() {
        return logicalType;
    }

    public EdgeAlgorithm edgeAlgorithm() {
        return edgeAlgorithm;
    }

    public String crs() {
        return crs;
    }

    public Integer srid() {
        return srid;
    }

    public static GeoTypeDescriptor geography(String crs) {
        return createWithDerivedSrid(LogicalType.GEOGRAPHY, EdgeAlgorithm.SPHERICAL, crs);
    }

    public static GeoTypeDescriptor geometry(String crs) {
        return createWithDerivedSrid(LogicalType.GEOMETRY, EdgeAlgorithm.PLANAR, crs);
    }

    private static GeoTypeDescriptor createWithDerivedSrid(
            LogicalType logicalType, EdgeAlgorithm edgeAlgorithm, String crs) {
        String canonicalCrs = Ascii.toUpperCase(crs);
        return new GeoTypeDescriptor(logicalType, edgeAlgorithm, canonicalCrs, deriveSrid(canonicalCrs));
    }

    public void validate(PrimitiveType primitive) {
        if (crs.isEmpty()) {
            throw new IllegalArgumentException("Native geo types require a non-empty CRS");
        }
        if (srid != null) {
            Integer derivedSrid = deriveSrid(Ascii.toUpperCase(crs));
            if (derivedSrid != null && !srid.equals(derivedSrid)) {
                throw new IllegalArgumentException("Native geo SRID conflicts with its CRS");
            }
        }
        boolean geography = primitive == PrimitiveType.GEOGRAPHY;
        boolean sphericalEdge = edgeAlgorithm != EdgeAlgorithm.UNKNOWN && edgeAlgorithm != EdgeAlgorithm.PLANAR;
        if ((primitive != PrimitiveType.GEOGRAPHY && primitive != PrimitiveType.GEOMETRY)
                || logicalType != (geography ? LogicalType.GEOGRAPHY : LogicalType.GEOMETRY)
                || (geography ? !sphericalEdge : edgeAlgorithm != EdgeAlgorithm.PLANAR)) {
            throw new IllegalArgumentException("Native geo primitive conflicts with its semantic descriptor");
        }
    }

    public boolean isSemanticallyCompatible(GeoTypeDescriptor other) {
        return other != null && !crs.isEmpty() && logicalType == other.logicalType
                && edgeAlgorithm == other.edgeAlgorithm && crs.equals(other.crs);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof GeoTypeDescriptor)) {
            return false;
        }
        GeoTypeDescriptor other = (GeoTypeDescriptor) o;
        return logicalType == other.logicalType && edgeAlgorithm == other.edgeAlgorithm
                && Objects.equals(crs, other.crs) && Objects.equals(srid, other.srid);
    }

    @Override
    public int hashCode() {
        return Objects.hash(logicalType, edgeAlgorithm, crs, srid);
    }

    @Override
    public String toString() {
        return "GeoTypeDescriptor[logicalType=" + logicalType + ", edgeAlgorithm=" + edgeAlgorithm + ", crs=" + crs
                + ", srid=" + srid + "]";
    }

    private static Integer deriveSrid(String crs) {
        if (crs.equals("OGC:CRS84")) {
            return 4326;
        }
        if (!crs.startsWith("EPSG:")) {
            return null;
        }
        // Match BE std::from_chars: an optional minus followed by ASCII digits.
        // Other non-empty CRS identifiers remain opaque, with no derived numeric SRID.
        String suffix = crs.substring("EPSG:".length());
        int start = suffix.startsWith("-") ? 1 : 0;
        if (start == suffix.length()) {
            return null;
        }
        for (int i = start; i < suffix.length(); ++i) {
            if (suffix.charAt(i) < '0' || suffix.charAt(i) > '9') {
                return null;
            }
        }
        try {
            return Integer.valueOf(suffix);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
