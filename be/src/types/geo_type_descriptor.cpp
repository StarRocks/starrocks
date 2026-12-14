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

#include "types/geo_type_descriptor.h"

#include <charconv>

#include "gutil/strings/ascii_ctype.h"
#include "types/geo_srid.h"

namespace starrocks {
namespace {

static_assert(static_cast<int>(TGeoLogicalType::UNKNOWN) == GEO_LOGICAL_TYPE_UNKNOWN);
static_assert(static_cast<int>(TGeoLogicalType::GEOGRAPHY) == GEO_LOGICAL_TYPE_GEOGRAPHY);
static_assert(static_cast<int>(TGeoLogicalType::GEOMETRY) == GEO_LOGICAL_TYPE_GEOMETRY);
static_assert(static_cast<int>(TGeoEdgeAlgorithm::UNKNOWN) == GEO_EDGE_ALGORITHM_UNKNOWN);
static_assert(static_cast<int>(TGeoEdgeAlgorithm::SPHERICAL) == GEO_EDGE_ALGORITHM_SPHERICAL);
static_assert(static_cast<int>(TGeoEdgeAlgorithm::VINCENTY) == GEO_EDGE_ALGORITHM_VINCENTY);
static_assert(static_cast<int>(TGeoEdgeAlgorithm::THOMAS) == GEO_EDGE_ALGORITHM_THOMAS);
static_assert(static_cast<int>(TGeoEdgeAlgorithm::ANDOYER) == GEO_EDGE_ALGORITHM_ANDOYER);
static_assert(static_cast<int>(TGeoEdgeAlgorithm::KARNEY) == GEO_EDGE_ALGORITHM_KARNEY);
static_assert(static_cast<int>(TGeoEdgeAlgorithm::PLANAR) == GEO_EDGE_ALGORITHM_PLANAR);

void restore_crs(GeoTypeDescriptor& descriptor, std::string_view crs, std::optional<int32_t> srid) {
    descriptor.crs = canonicalize_geo_crs(std::string(crs));
    // An older writer could leave SRID absent for a noncanonical spelling.
    descriptor.srid = !srid && descriptor.crs != crs ? derive_geo_srid(descriptor.crs) : srid;
}

} // namespace

std::string canonicalize_geo_crs(std::string crs) {
    for (char& c : crs) {
        c = ascii_toupper(static_cast<unsigned char>(c));
    }
    return crs;
}

std::optional<int32_t> derive_geo_srid(std::string_view crs) {
    if (crs == "OGC:CRS84") return kCrs84Srid;
    constexpr std::string_view prefix = "EPSG:";
    if (!crs.starts_with(prefix)) return std::nullopt;
    int32_t srid;
    const auto* begin = crs.data() + prefix.size();
    const auto* end = crs.data() + crs.size();
    auto [parsed_end, error] = std::from_chars(begin, end, srid);
    return error == std::errc() && parsed_end == end ? std::optional<int32_t>(srid) : std::nullopt;
}

// Normalize unknown Thrift enum numbers at the input boundary; support policy belongs to callers.
GeoTypeDescriptor GeoTypeDescriptor::from_thrift(const TGeoTypeDesc& thrift) {
    GeoTypeDescriptor result;
    result.logical_type = thrift.__isset.logical_type && GeoLogicalTypePB_IsValid(thrift.logical_type)
                                  ? static_cast<GeoLogicalTypePB>(thrift.logical_type)
                                  : GEO_LOGICAL_TYPE_UNKNOWN;
    result.edge_algorithm = thrift.__isset.edge_algorithm && GeoEdgeAlgorithmPB_IsValid(thrift.edge_algorithm)
                                    ? static_cast<GeoEdgeAlgorithmPB>(thrift.edge_algorithm)
                                    : GEO_EDGE_ALGORITHM_UNKNOWN;
    restore_crs(result, thrift.__isset.crs ? std::string_view(thrift.crs) : std::string_view(),
                thrift.__isset.srid ? std::optional(thrift.srid) : std::nullopt);
    return result;
}

GeoTypeDescriptor GeoTypeDescriptor::from_protobuf(const GeoTypeDescPB& protobuf) {
    GeoTypeDescriptor result;
    result.logical_type = protobuf.logical_type();
    result.edge_algorithm = protobuf.edge_algorithm();
    restore_crs(result, protobuf.crs(), protobuf.has_srid() ? std::optional(protobuf.srid()) : std::nullopt);
    return result;
}

TGeoTypeDesc GeoTypeDescriptor::to_thrift() const {
    TGeoTypeDesc result;
    result.__set_logical_type(static_cast<TGeoLogicalType::type>(logical_type));
    result.__set_edge_algorithm(static_cast<TGeoEdgeAlgorithm::type>(edge_algorithm));
    result.__set_crs(crs);
    if (srid) result.__set_srid(*srid);
    return result;
}

GeoTypeDescPB GeoTypeDescriptor::to_protobuf() const {
    GeoTypeDescPB result;
    result.set_logical_type(logical_type);
    result.set_edge_algorithm(edge_algorithm);
    result.set_crs(crs);
    if (srid) result.set_srid(*srid);
    return result;
}

GeoColumnDescriptor GeoColumnDescriptor::from_protobuf(const GeoColumnDescPB& protobuf) {
    return {GeoTypeDescriptor::from_protobuf(protobuf.type())};
}

GeoColumnDescPB GeoColumnDescriptor::to_protobuf() const {
    GeoColumnDescPB result;
    *result.mutable_type() = type.to_protobuf();
    return result;
}

bool is_geo_semantically_compatible(const GeoTypeDescriptor& lhs, const GeoTypeDescriptor& rhs) {
    return lhs.logical_type != GEO_LOGICAL_TYPE_UNKNOWN && lhs.edge_algorithm != GEO_EDGE_ALGORITHM_UNKNOWN &&
           !lhs.crs.empty() && lhs.logical_type == rhs.logical_type && lhs.edge_algorithm == rhs.edge_algorithm &&
           lhs.crs == rhs.crs;
}

bool is_geo_compute_compatible(const GeoColumnDescriptor& lhs, const GeoColumnDescriptor& rhs) {
    return is_geo_semantically_compatible(lhs.type, rhs.type);
}

} // namespace starrocks
