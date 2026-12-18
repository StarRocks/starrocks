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

#pragma once

#include "column/column.h"
#include "column/column_viewer.h"
#include "column/geo_column.h"
#include "common/logging.h"
#include "common/status.h"
#include "common/statusor.h"
#include "types/geo_srid.h"
#include "types/logical_type.h"

namespace starrocks {

// Shared by the native GEO and H3 function kernels: unwraps a GEOGRAPHY/GEOMETRY argument column
// and checks that its descriptor is one the kernels implement.

// Checks that a GEO column of logical type Type has a descriptor the kernels implement. The column's own
// logical type must match Type, so a GEOMETRY column never passes as GEOGRAPHY or the other way round.
//   GEOGRAPHY: spherical edges, CRS OGC:CRS84, SRID unset or 4326.
//   GEOMETRY:  planar edges, a non-empty CRS, SRID derived from that CRS.
// Row dimensions are not part of the descriptor: kernels decode each row's own WKB header and reject Z/M rows.
template <LogicalType Type>
Status check_geo_boundary(const GeoColumn& column) {
    static_assert(is_geo_type(Type));
    const auto& type = column.descriptor().type;
    if constexpr (Type == TYPE_GEOGRAPHY) {
        if (type.logical_type != GEO_LOGICAL_TYPE_GEOGRAPHY || type.edge_algorithm != GEO_EDGE_ALGORITHM_SPHERICAL ||
            type.crs != "OGC:CRS84" || (type.srid.has_value() && type.srid.value() != kCrs84Srid)) {
            return Status::NotSupported("Unsupported GEOGRAPHY SQL boundary descriptor");
        }
    } else {
        if (type.logical_type != GEO_LOGICAL_TYPE_GEOMETRY || type.edge_algorithm != GEO_EDGE_ALGORITHM_PLANAR ||
            type.crs.empty() || type.srid != derive_geo_srid(type.crs)) {
            return Status::NotSupported("Unsupported GEOMETRY SQL boundary descriptor");
        }
    }
    return Status::OK();
}

// Reads a GEO argument through ColumnViewer and checks its descriptor: value(row) is the row's WKB,
// column()->descriptor() is the descriptor, and is_constant() tells whether every row reads row 0.
// The caller must handle only_null() columns first: ColumnViewer replaces them with a GeoColumn that
// has no descriptor, which would fail the check.
template <LogicalType Type>
StatusOr<ColumnViewer<Type>> geo_viewer(const ColumnPtr& column) {
    DCHECK(!column->only_null());
    ColumnViewer<Type> viewer(column);
    RETURN_IF_ERROR(check_geo_boundary<Type>(*viewer.column()));
    return viewer;
}

} // namespace starrocks
