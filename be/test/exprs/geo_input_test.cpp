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

#include "exprs/geo_input.h"

#include <gtest/gtest.h>

#include <string>

#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/const_column.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "exprs/geo_functions.h"

namespace starrocks {
namespace {

GeoColumnDescriptor geography_descriptor() {
    GeoColumnDescriptor desc;
    desc.type.logical_type = GEO_LOGICAL_TYPE_GEOGRAPHY;
    desc.type.edge_algorithm = GEO_EDGE_ALGORITHM_SPHERICAL;
    desc.type.crs = "OGC:CRS84";
    return desc;
}

GeoColumnDescriptor geometry_descriptor() {
    GeoColumnDescriptor desc;
    desc.type.logical_type = GEO_LOGICAL_TYPE_GEOMETRY;
    desc.type.edge_algorithm = GEO_EDGE_ALGORITHM_PLANAR;
    desc.type.crs = "EPSG:3857";
    desc.type.srid = 3857;
    return desc;
}

std::string point() {
    // Little-endian POINT (1 2).
    const unsigned char bytes[] = {1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0x40};
    return std::string(reinterpret_cast<const char*>(bytes), sizeof(bytes));
}

std::string empty_collection() {
    return std::string("\x01\x07\0\0\0\0\0\0\0", 9);
}

GeoColumn::MutablePtr two_rows(const GeoColumnDescriptor& desc) {
    auto column = GeoColumn::create(desc);
    column->append_wkb(Slice(point()));
    column->append_wkb(Slice(empty_collection()));
    return column;
}

template <LogicalType Type>
void check_unwrap(const GeoColumnDescriptor& desc) {
    {
        ColumnPtr plain = two_rows(desc);
        auto input = geo_viewer<Type>(plain);
        ASSERT_TRUE(input.ok()) << input.status();
        EXPECT_FALSE(input->is_constant());
        EXPECT_EQ(desc, input->column()->descriptor());
        EXPECT_FALSE(input->is_null(0));
        EXPECT_EQ(point(), input->value(0).to_string());
        EXPECT_EQ(empty_collection(), input->value(1).to_string());
    }
    {
        auto data = GeoColumn::create(desc);
        data->append_wkb(Slice(point()));
        ColumnPtr constant = ConstColumn::create(std::move(data), 3);
        auto input = geo_viewer<Type>(constant);
        ASSERT_TRUE(input.ok()) << input.status();
        EXPECT_TRUE(input->is_constant());
        EXPECT_FALSE(input->is_null(2));
        EXPECT_EQ(point(), input->value(2).to_string());
    }
    {
        auto nulls = NullColumn::create(2, 0);
        nulls->get_data()[1] = 1;
        ColumnPtr nullable = NullableColumn::create(two_rows(desc), std::move(nulls));
        auto input = geo_viewer<Type>(nullable);
        ASSERT_TRUE(input.ok()) << input.status();
        EXPECT_FALSE(input->is_null(0));
        EXPECT_TRUE(input->is_null(1));
        EXPECT_EQ(point(), input->value(0).to_string());
    }
}

TEST(GeoViewerTest, UnwrapsPlainConstAndNullableColumns) {
    check_unwrap<TYPE_GEOGRAPHY>(geography_descriptor());
    check_unwrap<TYPE_GEOMETRY>(geometry_descriptor());
}

TEST(GeoViewerTest, RejectsDescriptorsOutsideTheKernelBoundary) {
    auto planar_geography = geography_descriptor();
    planar_geography.type.edge_algorithm = GEO_EDGE_ALGORITHM_PLANAR;
    auto geography = geo_viewer<TYPE_GEOGRAPHY>(two_rows(planar_geography));
    ASSERT_FALSE(geography.ok());
    EXPECT_TRUE(geography.status().is_not_supported());

    auto mismatched_srid = geometry_descriptor();
    mismatched_srid.type.srid = 4326;
    auto geometry = geo_viewer<TYPE_GEOMETRY>(two_rows(mismatched_srid));
    ASSERT_FALSE(geometry.ok());
    EXPECT_TRUE(geometry.status().is_not_supported());

    // The column's own logical type must match the checked type.
    EXPECT_TRUE(check_geo_boundary<TYPE_GEOGRAPHY>(*two_rows(geography_descriptor())).ok());
    EXPECT_TRUE(check_geo_boundary<TYPE_GEOMETRY>(*two_rows(geometry_descriptor())).ok());
    EXPECT_TRUE(check_geo_boundary<TYPE_GEOGRAPHY>(*two_rows(geometry_descriptor())).is_not_supported());
    EXPECT_TRUE(check_geo_boundary<TYPE_GEOMETRY>(*two_rows(geography_descriptor())).is_not_supported());
}

// The kernels below used to unwrap their GEO argument by hand; they now go through geo_viewer.
TEST(GeoViewerTest, SridReadsDescriptorForEveryNonNullRow) {
    auto nulls = NullColumn::create(2, 0);
    nulls->get_data()[1] = 1;
    ColumnPtr nullable = NullableColumn::create(two_rows(geometry_descriptor()), std::move(nulls));
    auto result = GeoFunctions::st_geometry_srid(nullptr, {nullable});
    ASSERT_TRUE(result.ok()) << result.status();
    ColumnViewer<TYPE_INT> srid(result.value());
    EXPECT_FALSE(srid.is_null(0));
    EXPECT_EQ(3857, srid.value(0));
    EXPECT_TRUE(srid.is_null(1));

    auto data = GeoColumn::create(geometry_descriptor());
    data->append_wkb(Slice(point()));
    auto constant = GeoFunctions::st_geometry_srid(nullptr, {ConstColumn::create(std::move(data), 4)});
    ASSERT_TRUE(constant.ok()) << constant.status();
    EXPECT_TRUE(constant.value()->is_constant());
    EXPECT_EQ(4, constant.value()->size());
}

TEST(GeoViewerTest, AsTextKeepsNullsAndConstness) {
    auto nulls = NullColumn::create(2, 0);
    nulls->get_data()[1] = 1;
    ColumnPtr nullable = NullableColumn::create(two_rows(geography_descriptor()), std::move(nulls));
    auto result = GeoFunctions::st_geography_as_text(nullptr, {nullable});
    ASSERT_TRUE(result.ok()) << result.status();
    ColumnViewer<TYPE_VARCHAR> text(result.value());
    EXPECT_FALSE(text.is_null(0));
    EXPECT_EQ("POINT (1 2)", text.value(0).to_string());
    EXPECT_TRUE(text.is_null(1));

    auto planar_geography = geography_descriptor();
    planar_geography.type.edge_algorithm = GEO_EDGE_ALGORITHM_PLANAR;
    auto rejected = GeoFunctions::st_geography_as_text(nullptr, {two_rows(planar_geography)});
    ASSERT_FALSE(rejected.ok());
    EXPECT_TRUE(rejected.status().is_not_supported());
}

TEST(GeoViewerTest, H3KeepsItsOwnDescriptorError) {
    auto planar_geography = geography_descriptor();
    planar_geography.type.edge_algorithm = GEO_EDGE_ALGORITHM_PLANAR;
    ColumnPtr resolution = ColumnHelper::create_const_column<TYPE_INT>(5, 2);
    auto result = GeoFunctions::h3_from_geo(nullptr, {two_rows(planar_geography), resolution});
    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_not_supported());
    EXPECT_EQ("H3 requires CRS84 GEOGRAPHY with spherical edges", result.status().message());
}

} // namespace
} // namespace starrocks
