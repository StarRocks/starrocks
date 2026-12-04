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

#include "storage_primitive/tablet_column_util.h"

#include "gen_cpp/Descriptors_types.h"
#include "gen_cpp/Types_types.h"
#include "gen_cpp/tablet_schema.pb.h"
#include "gtest/gtest.h"
#include "types/geo_type_descriptor.h"

namespace starrocks {

namespace {

TTypeNode create_scalar_type_node(TPrimitiveType::type type, int32_t length = 0) {
    TScalarType scalar_type;
    scalar_type.__set_type(type);
    scalar_type.__set_len(length);

    TTypeNode type_node;
    type_node.__set_type(TTypeNodeType::SCALAR);
    type_node.__set_scalar_type(scalar_type);
    return type_node;
}

TTypeDesc create_scalar_type_desc(TPrimitiveType::type type, int32_t length = 0) {
    TTypeDesc type_desc;
    type_desc.types.push_back(create_scalar_type_node(type, length));
    return type_desc;
}

} // namespace

TEST(TabletColumnUtilTest, ConvertScalarTColumnToColumnPbPreservesMetadata) {
    TColumn column;
    column.__set_column_name("value_col");
    column.__set_is_key(false);
    column.__set_is_allow_null(false);
    column.__set_has_bitmap_index(true);
    column.__set_is_auto_increment(true);
    column.__set_aggregation_type(TAggregationType::REPLACE_IF_NOT_NULL);
    column.__set_index_len(7);
    column.__set_default_value("fallback");
    column.__set_type_desc(create_scalar_type_desc(TPrimitiveType::VARCHAR, 16));

    ColumnPB column_pb;
    ASSERT_TRUE(t_column_to_pb_column(42, column, &column_pb).ok());

    EXPECT_EQ(42, column_pb.unique_id());
    EXPECT_EQ("value_col", column_pb.name());
    EXPECT_EQ("VARCHAR", column_pb.type());
    EXPECT_EQ(20, column_pb.length());
    EXPECT_EQ(7, column_pb.index_length());
    EXPECT_FALSE(column_pb.is_key());
    EXPECT_FALSE(column_pb.is_nullable());
    EXPECT_TRUE(column_pb.has_bitmap_index());
    EXPECT_TRUE(column_pb.is_auto_increment());
    EXPECT_EQ("replace_if_not_null", column_pb.aggregation());
    EXPECT_EQ("fallback", column_pb.default_value());
}

TEST(TabletColumnUtilTest, ConvertArrayTColumnToColumnPbBuildsChildColumn) {
    TTypeDesc type_desc;
    TTypeNode array_type;
    array_type.__set_type(TTypeNodeType::ARRAY);
    type_desc.types.push_back(array_type);
    type_desc.types.push_back(create_scalar_type_node(TPrimitiveType::INT));

    TColumn column;
    column.__set_column_name("array_col");
    column.__set_is_key(false);
    column.__set_is_allow_null(true);
    column.__set_aggregation_type(TAggregationType::NONE);
    column.__set_type_desc(type_desc);

    ColumnPB column_pb;
    ASSERT_TRUE(t_column_to_pb_column(8, column, &column_pb).ok());

    EXPECT_EQ(8, column_pb.unique_id());
    EXPECT_EQ("array_col", column_pb.name());
    EXPECT_EQ("ARRAY", column_pb.type());
    ASSERT_EQ(1, column_pb.children_columns_size());
    EXPECT_EQ("element", column_pb.children_columns(0).name());
    EXPECT_EQ("INT", column_pb.children_columns(0).type());
    EXPECT_EQ(-1, column_pb.children_columns(0).unique_id());
    EXPECT_TRUE(column_pb.children_columns(0).is_nullable());
}

TEST(TabletColumnUtilTest, ConvertGeoColumnsPreservesExactDescriptor) {
    for (bool geography : {false, true}) {
        SCOPED_TRACE(geography);
        for (bool with_srid : {false, true}) {
            SCOPED_TRACE(with_srid);
            const auto primitive = geography ? TPrimitiveType::GEOGRAPHY : TPrimitiveType::GEOMETRY;
            GeoTypeDescriptor desc{geography ? GEO_LOGICAL_TYPE_GEOGRAPHY : GEO_LOGICAL_TYPE_GEOMETRY,
                                   geography ? GEO_EDGE_ALGORITHM_SPHERICAL : GEO_EDGE_ALGORITHM_PLANAR,
                                   geography ? "OGC:CRS84" : "EPSG:03857", std::nullopt};
            if (with_srid) {
                desc.srid = geography ? 4326 : 3857;
            }
            TColumn column;
            auto type = create_scalar_type_desc(primitive);
            type.types.front().scalar_type.__set_geo(desc.to_thrift());
            column.__set_type_desc(type);
            ColumnPB pb;
            const auto status = t_column_to_pb_column(1, column, &pb);
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(geography ? "GEOGRAPHY" : "GEOMETRY", pb.type());
            ASSERT_TRUE(pb.has_geo());
            EXPECT_EQ(desc.logical_type, pb.geo().logical_type());
            EXPECT_EQ(desc.crs, pb.geo().crs());
            EXPECT_EQ(desc.edge_algorithm, pb.geo().edge_algorithm());
            EXPECT_EQ(with_srid, pb.geo().has_srid());
            if (with_srid) {
                EXPECT_EQ(*desc.srid, pb.geo().srid());
            }
        }
    }
}

TEST(TabletColumnUtilTest, RejectGeoColumnsWithoutDescriptors) {
    for (auto primitive : {TPrimitiveType::GEOGRAPHY, TPrimitiveType::GEOMETRY}) {
        SCOPED_TRACE(primitive);
        TColumn column;
        column.__set_type_desc(create_scalar_type_desc(primitive));
        ColumnPB column_pb;
        auto status = t_column_to_pb_column(1, column, &column_pb);
        EXPECT_TRUE(status.is_invalid_argument()) << status;
        EXPECT_EQ("Missing GEO descriptor", status.message());
        EXPECT_FALSE(column_pb.has_type());
        EXPECT_FALSE(column_pb.has_geo());
    }
}

TEST(TabletColumnUtilTest, RejectInvalidThriftGeoDescriptors) {
    for (bool geography : {false, true}) {
        SCOPED_TRACE(geography);
        const auto primitive = geography ? TPrimitiveType::GEOGRAPHY : TPrimitiveType::GEOMETRY;
        const GeoTypeDescriptor baseline{geography ? GEO_LOGICAL_TYPE_GEOGRAPHY : GEO_LOGICAL_TYPE_GEOMETRY,
                                         geography ? GEO_EDGE_ALGORITHM_SPHERICAL : GEO_EDGE_ALGORITHM_PLANAR,
                                         geography ? "OGC:CRS84" : "EPSG:3857", geography ? 4326 : 3857};
        TColumn col;
        col.__set_type_desc(create_scalar_type_desc(primitive));
        auto& scalar = col.type_desc.types.front().scalar_type;
        auto wrong_kind = baseline;
        wrong_kind.logical_type = geography ? GEO_LOGICAL_TYPE_GEOMETRY : GEO_LOGICAL_TYPE_GEOGRAPHY;
        auto wrong_edge = baseline;
        wrong_edge.edge_algorithm = geography ? GEO_EDGE_ALGORITHM_PLANAR : GEO_EDGE_ALGORITHM_SPHERICAL;
        auto wrong_srid = baseline;
        wrong_srid.srid = geography ? 3857 : 4326;
        auto missing_crs = baseline;
        missing_crs.crs.clear();
        for (const auto& descriptor : {wrong_kind, wrong_edge, wrong_srid, missing_crs}) {
            scalar.__set_geo(descriptor.to_thrift());
            ColumnPB pb;
            const auto status = t_column_to_pb_column(1, col, &pb);
            EXPECT_TRUE(status.is_invalid_argument()) << status;
            EXPECT_FALSE(pb.has_geo());
        }

        scalar.__set_type(TPrimitiveType::INT);
        scalar.__set_geo(baseline.to_thrift());
        ColumnPB pb;
        EXPECT_TRUE(t_column_to_pb_column(1, col, &pb).is_invalid_argument());
    }
}

TEST(TabletColumnUtilTest, RejectNestedGeoColumnsWithoutChangingOrdinaryTypes) {
    TTypeNode array_type;
    array_type.__set_type(TTypeNodeType::ARRAY);
    TTypeNode map_type;
    map_type.__set_type(TTypeNodeType::MAP);
    TTypeNode struct_type;
    struct_type.__set_type(TTypeNodeType::STRUCT);
    TStructField first_field;
    first_field.__set_name("first");
    TStructField second_field;
    second_field.__set_name("second");
    struct_type.__set_struct_fields({first_field, second_field});
    const auto int_type = create_scalar_type_node(TPrimitiveType::INT);

    for (auto primitive : {TPrimitiveType::INT, TPrimitiveType::GEOGRAPHY, TPrimitiveType::GEOMETRY}) {
        SCOPED_TRACE(primitive);
        auto leaf = create_scalar_type_node(primitive);
        if (primitive != TPrimitiveType::INT) {
            const bool geography = primitive == TPrimitiveType::GEOGRAPHY;
            const GeoTypeDescriptor descriptor{geography ? GEO_LOGICAL_TYPE_GEOGRAPHY : GEO_LOGICAL_TYPE_GEOMETRY,
                                               geography ? GEO_EDGE_ALGORITHM_SPHERICAL : GEO_EDGE_ALGORITHM_PLANAR,
                                               geography ? "OGC:CRS84" : "EPSG:3857", geography ? 4326 : 3857};
            leaf.scalar_type.__set_geo(descriptor.to_thrift());
        }
        const std::vector<std::vector<TTypeNode>> cases = {
                {array_type, leaf},
                {map_type, leaf, int_type},
                {map_type, int_type, leaf},
                {struct_type, int_type, leaf},
                {struct_type, int_type, array_type, map_type, int_type, leaf},
        };
        for (size_t i = 0; i < cases.size(); ++i) {
            SCOPED_TRACE(i);
            TTypeDesc type_desc;
            type_desc.__set_types(cases[i]);
            TColumn column;
            column.__set_type_desc(type_desc);
            ColumnPB column_pb;
            auto status = t_column_to_pb_column(1, column, &column_pb);
            if (primitive == TPrimitiveType::INT) {
                EXPECT_TRUE(status.ok()) << status;
            } else {
                EXPECT_TRUE(status.is_not_supported()) << status;
            }
        }
    }
}

} // namespace starrocks
