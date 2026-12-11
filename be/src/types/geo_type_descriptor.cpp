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

#include <algorithm>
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

bool ascii_equals_ignore_case(std::string_view lhs, std::string_view rhs) {
    return std::equal(lhs.begin(), lhs.end(), rhs.begin(), rhs.end(), [](unsigned char left, unsigned char right) {
        return ascii_tolower(left) == ascii_tolower(right);
    });
}

bool is_uri(std::string_view crs) {
    constexpr std::string_view urn_prefix = "urn:";
    if (ascii_equals_ignore_case(crs.substr(0, urn_prefix.size()), urn_prefix)) return true;
    const size_t separator = crs.find(':');
    if (separator == std::string_view::npos || separator == 0 || !crs.substr(separator).starts_with("://") ||
        !ascii_isalpha(crs.front())) {
        return false;
    }
    return std::all_of(crs.begin() + 1, crs.begin() + separator,
                       [](unsigned char c) { return ascii_isalnum(c) || c == '+' || c == '-' || c == '.'; });
}

} // namespace

bool geo_crs_equals(std::string_view lhs, std::string_view rhs) {
    return lhs == rhs || (ascii_equals_ignore_case(lhs, rhs) && !is_uri(lhs) && !is_uri(rhs));
}

std::optional<int32_t> derive_geo_srid(std::string_view crs) {
    if (ascii_equals_ignore_case(crs, "OGC:CRS84")) return kCrs84Srid;
    constexpr std::string_view prefix = "EPSG:";
    if (!ascii_equals_ignore_case(crs.substr(0, prefix.size()), prefix)) return std::nullopt;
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
    if (thrift.__isset.crs) result.crs = thrift.crs;
    if (thrift.__isset.srid) result.srid = thrift.srid;
    return result;
}

GeoTypeDescriptor GeoTypeDescriptor::from_protobuf(const GeoTypeDescPB& protobuf) {
    GeoTypeDescriptor result;
    result.logical_type = protobuf.logical_type();
    result.edge_algorithm = protobuf.edge_algorithm();
    result.crs = protobuf.crs();
    if (protobuf.has_srid()) result.srid = protobuf.srid();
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
           geo_crs_equals(lhs.crs, rhs.crs);
}

bool is_geo_compute_compatible(const GeoColumnDescriptor& lhs, const GeoColumnDescriptor& rhs) {
    return is_geo_semantically_compatible(lhs.type, rhs.type);
}

} // namespace starrocks
