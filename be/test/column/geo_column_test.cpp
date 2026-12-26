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

#include "column/geo_column.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "column/array_column.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/const_column.h"
#include "column/mysql_row_buffer.h"
#include "column/nullable_column.h"

namespace starrocks {
namespace {

GeoColumnDescriptor descriptor(GeoLogicalTypePB kind = GEO_LOGICAL_TYPE_GEOGRAPHY) {
    GeoColumnDescriptor desc;
    desc.type.logical_type = kind;
    desc.type.edge_algorithm =
            kind == GEO_LOGICAL_TYPE_GEOGRAPHY ? GEO_EDGE_ALGORITHM_SPHERICAL : GEO_EDGE_ALGORITHM_PLANAR;
    desc.type.crs = "OGC:CRS84";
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

TEST(GeoColumnTest, RawBytesAndDistinctSemantics) {
    const auto bytes = point();
    for (auto kind : {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_LOGICAL_TYPE_GEOMETRY}) {
        auto column = GeoColumn::create(descriptor(kind));
        column->append_wkb(Slice(bytes));
        EXPECT_EQ(bytes, column->get_wkb(0).to_string());
        EXPECT_EQ(kind, column->descriptor().type.logical_type);
        EXPECT_FALSE(column->is_binary());
        auto info = column->inspect_wkb(0);
        ASSERT_TRUE(info.ok());
        EXPECT_EQ(WkbGeometryType::POINT, info->geometry_type);
        EXPECT_FALSE(info->empty);
    }
}

TEST(GeoColumnTest, BatchIngestionAndCopyOnWrite) {
    auto column = GeoColumn::create(descriptor());
    const auto p = point();
    const auto e = empty_collection();
    const Slice values[] = {Slice(p), Slice(e), Slice(p)};
    column->append_wkb_batch(values, 3);
    ASSERT_TRUE(column->inspect_wkb(0).ok());
    ColumnPtr shared = column;
    auto changed = Column::mutate(shared);
    auto& changed_geo = static_cast<GeoColumn&>(*changed);
    changed_geo.append_wkb_batch(values, 3);
    EXPECT_EQ(3, column->size());
    EXPECT_EQ(6, changed_geo.size());
    EXPECT_EQ(e, changed_geo.get_wkb(4).to_string());
    column->reserve(100, 8192); // Inspection results own no pointers to the reallocated bytes.
    EXPECT_TRUE(column->inspect_wkb(0).ok());
    column->append_wkb_batch(values, 3);
}

TEST(GeoColumnTest, NullAndEmptyAreDifferent) {
    auto geo = GeoColumn::create(descriptor());
    geo->append_wkb(Slice(empty_collection()));
    geo->append_default();
    auto nulls = NullColumn::create();
    nulls->append(0);
    nulls->append(1);
    auto nullable = NullableColumn::create(std::move(geo), std::move(nulls));
    EXPECT_FALSE(nullable->is_null(0));
    EXPECT_TRUE(nullable->is_null(1));
    const auto& data = static_cast<const GeoColumn&>(*nullable->data_column());
    EXPECT_EQ(empty_collection(), data.get_wkb(0).to_string());
    EXPECT_EQ(0, data.get_wkb(1).size);
    auto copy = nullable->clone_empty();
    const uint32_t indexes[] = {1, 0};
    copy->append_selective(*nullable, indexes, 0, 2);
    EXPECT_TRUE(copy->is_null(0));
    EXPECT_FALSE(copy->is_null(1));
    EXPECT_EQ(empty_collection(), copy->get(1).get_slice().to_string());
    EXPECT_EQ(descriptor(),
              static_cast<const GeoColumn&>(*static_cast<const NullableColumn&>(*copy).data_column()).descriptor());
}

// ColumnBuilder takes the GEO descriptor explicitly, appends WKB slices and keeps the descriptor in what it builds.
TEST(GeoColumnTest, ColumnBuilderKeepsDescriptor) {
    const auto bytes = point();
    const auto empty = empty_collection();
    {
        ColumnBuilder<TYPE_GEOGRAPHY> builder(4, descriptor(GEO_LOGICAL_TYPE_GEOGRAPHY));
        builder.append(Slice(bytes));
        builder.append_null();
        builder.append(Slice(empty), false);
        auto column = builder.build(false);
        ASSERT_TRUE(column->is_nullable());
        ASSERT_EQ(3, column->size());
        EXPECT_FALSE(column->is_null(0));
        EXPECT_TRUE(column->is_null(1));
        EXPECT_FALSE(column->is_null(2));
        const auto& geo = static_cast<const GeoColumn&>(*static_cast<const NullableColumn&>(*column).data_column());
        EXPECT_EQ(descriptor(GEO_LOGICAL_TYPE_GEOGRAPHY), geo.descriptor());
        EXPECT_EQ(bytes, geo.get_wkb(0).to_string());
        EXPECT_EQ(empty, geo.get_wkb(2).to_string());
    }
    {
        // Without a NULL, build() returns the GeoColumn itself.
        ColumnBuilder<TYPE_GEOMETRY> builder(1, descriptor(GEO_LOGICAL_TYPE_GEOMETRY));
        builder.append(Slice(bytes));
        auto column = builder.build(false);
        ASSERT_TRUE(column->is_geo());
        const auto& geo = static_cast<const GeoColumn&>(*column);
        EXPECT_EQ(descriptor(GEO_LOGICAL_TYPE_GEOMETRY), geo.descriptor());
        EXPECT_EQ(bytes, geo.get_wkb(0).to_string());
    }
    {
        // build_nullable_column() always wraps, with or without NULLs.
        ColumnBuilder<TYPE_GEOMETRY> builder(1, descriptor(GEO_LOGICAL_TYPE_GEOMETRY));
        builder.append(Slice(bytes));
        auto column = builder.build_nullable_column();
        ASSERT_TRUE(column->is_nullable());
        EXPECT_FALSE(column->has_null());
        EXPECT_EQ(
                descriptor(GEO_LOGICAL_TYPE_GEOMETRY),
                static_cast<const GeoColumn&>(*static_cast<const NullableColumn&>(*column).data_column()).descriptor());
    }
    {
        // release_nullable_column() hands the GeoColumn over, WKB buffer included, instead of copying it.
        ColumnBuilder<TYPE_GEOGRAPHY> builder(2, descriptor(GEO_LOGICAL_TYPE_GEOGRAPHY));
        builder.append(Slice(bytes));
        builder.append_null();
        const auto* data = builder.data_column_raw_ptr();
        const char* wkb = data->get_wkb(0).data;
        auto column = std::move(builder).release_nullable_column();
        ASSERT_TRUE(column->is_nullable());
        ASSERT_EQ(2, column->size());
        EXPECT_TRUE(column->is_null(1));
        const auto& geo = static_cast<const GeoColumn&>(*static_cast<const NullableColumn&>(*column).data_column());
        EXPECT_EQ(data, &geo);
        EXPECT_EQ(wkb, geo.get_wkb(0).data);
        EXPECT_EQ(descriptor(GEO_LOGICAL_TYPE_GEOGRAPHY), geo.descriptor());
    }
}

TEST(GeoColumnTest, CopyFilterReplicateAndConst) {
    auto column = GeoColumn::create(descriptor());
    column->append_wkb(Slice(point()));
    column->append_wkb(Slice(empty_collection()));
    auto selected = column->clone_empty();
    const uint32_t indexes[] = {1, 0, 1};
    selected->append_selective(*column, indexes, 0, 3);
    EXPECT_EQ(empty_collection(), selected->get(0).get_slice().to_string());
    EXPECT_EQ(point(), selected->get(1).get_slice().to_string());
    Filter keep = {0, 1, 1};
    selected->filter(keep);
    EXPECT_EQ(2, selected->size());
    EXPECT_EQ(point(), selected->get(0).get_slice().to_string());
    Buffer<uint32_t> offsets = {0, 2, 3};
    auto replicated = selected->replicate(offsets);
    ASSERT_TRUE(replicated.ok());
    EXPECT_EQ(3, (*replicated)->size());
    EXPECT_EQ(point(), (*replicated)->get(1).get_slice().to_string());
    EXPECT_EQ(empty_collection(), (*replicated)->get(2).get_slice().to_string());
    EXPECT_EQ(descriptor(), static_cast<const GeoColumn&>(**replicated).descriptor());
    auto one = GeoColumn::create(descriptor());
    one->append_wkb(Slice(point()));
    auto constant = ConstColumn::create(std::move(one), 5);
    EXPECT_EQ(point(), constant->get(4).get_slice().to_string());
    EXPECT_EQ(5, constant->size());
}

TEST(GeoColumnTest, InspectionCloneAndBufferLifetime) {
    auto column = GeoColumn::create(descriptor());
    {
        auto bytes = point();
        column->append_wkb(Slice(bytes));
        bytes.assign(bytes.size(), 'x');
    }
    auto info = column->inspect_wkb(0);
    ASSERT_TRUE(info.ok());
    const auto usage = column->memory_usage();
    EXPECT_GT(usage, column->byte_size());
    EXPECT_TRUE(column->inspect_wkb(0).ok());
    EXPECT_EQ(usage, column->memory_usage()); // Inspection does not retain memory.
    auto copy = column->clone();
    column->reset_column();
    EXPECT_EQ(point(), copy->get(0).get_slice().to_string());
    copy.reset();
    EXPECT_EQ(WkbGeometryType::POINT, info->geometry_type); // no borrowed WKB pointers
}

TEST(GeoColumnTest, InspectionAndDescriptorAfterMutations) {
    auto column = GeoColumn::create(descriptor());
    auto source = GeoColumn::create(descriptor());
    source->append_wkb(Slice(empty_collection()));
    auto prepare = [&] {
        column->reset_column();
        column->append_wkb(Slice(point()));
        ASSERT_TRUE(column->inspect_wkb(0).ok());
    };
    prepare();
    column->append_wkb(Slice(point()));
    prepare();
    column->append(*source);
    const uint32_t index[] = {0};
    prepare();
    column->append_selective(*source, index, 0, 1);
    prepare();
    column->append_value_multiple_times(*source, 0, 2);
    prepare();
    column->append_default();
    prepare();
    column->resize(0);
    prepare();
    column->assign(2, 0);
    prepare();
    column->remove_first_n_values(1);
    prepare();
    column->fill_default(Filter{1});
    prepare();
    column->filter(Filter{0});
    prepare();
    column->update_rows(*source, index);
    EXPECT_TRUE(column->inspect_wkb(0)->empty);
    auto other = GeoColumn::create(descriptor(GEO_LOGICAL_TYPE_GEOMETRY));
    other->append_wkb(Slice(empty_collection()));
    ASSERT_TRUE(other->inspect_wkb(0).ok());
    column->swap_column(*other);
    EXPECT_EQ(GEO_LOGICAL_TYPE_GEOMETRY, column->descriptor().type.logical_type);
}

TEST(GeoColumnTest, AppendFromCloneAndIndependentClone) {
    auto column = GeoColumn::create(descriptor());
    column->append_wkb(Slice(point()));
    column->append_wkb(column->get_wkb(0));
    // Appending a column to itself is not supported; go through an independent clone.
    auto source = column->clone();
    column->append(*source);
    EXPECT_EQ(4, column->size());
    source = column->clone();
    const uint32_t indexes[] = {3, 0};
    column->append_selective(*source, indexes, 0, 2);
    EXPECT_EQ(6, column->size());
    column->append_value_multiple_times(*source, 0, 2);
    auto slice = column->get_wkb(0);
    column->append_value_multiple_times(&slice, 2);
    EXPECT_EQ(10, column->size());
    for (size_t i = 0; i < column->size(); ++i) EXPECT_EQ(point(), column->get_wkb(i).to_string());
    auto copy = column->clone();
    column->reset_column();
    EXPECT_EQ(10, copy->size());
}

#ifndef NDEBUG
TEST(GeoColumnDeathTest, CopyRejectsDescriptorChangesWithoutSqlCoercion) {
    testing::FLAGS_gtest_death_test_style = "threadsafe";
    auto column = GeoColumn::create(descriptor());
    auto other = GeoColumn::create(descriptor(GEO_LOGICAL_TYPE_GEOMETRY));
    other->append_wkb(Slice(point()));
    EXPECT_DEATH(column->append(*other), "descriptor mismatch");
    EXPECT_EQ(0, column->size());
}

TEST(GeoColumnDeathTest, RejectsSelfAppend) {
    testing::FLAGS_gtest_death_test_style = "threadsafe";
    auto column = GeoColumn::create(descriptor());
    column->append_wkb(Slice(point()));
    const uint32_t indexes[] = {0};
    EXPECT_DEATH(column->append(*column), "self append");
    EXPECT_DEATH(column->append_selective(*column, indexes, 0, 1), "self append");
    EXPECT_DEATH(column->append_value_multiple_times(*column, 0, 1), "self append");
    EXPECT_DEATH(column->update_rows(*column, indexes), "self append");
    EXPECT_EQ(1, column->size());
}
#endif

TEST(GeoColumnTest, CopiesCheckSemanticType) {
    auto desc = descriptor(GEO_LOGICAL_TYPE_GEOMETRY);
    const auto type = TypeDescriptor::create_geo_type(TYPE_GEOMETRY, desc.type);
    auto source = GeoColumn::create(desc);
    source->append_wkb(Slice(point()));
    const auto unbound = GeoColumn::create(type, 0)->descriptor();
    for (int operation = 0; operation < 4; ++operation) {
        SCOPED_TRACE(operation);
        auto destination = GeoColumn::create(type, 0);
        destination->append_default(); // A NULL placeholder has no WKB payload.
        uint32_t index = 0;
        switch (operation) {
        case 0:
            destination->append(*source, 0, 1);
            break;
        case 1:
            destination->append_selective(*source, &index, 0, 1);
            break;
        case 2:
            destination->append_value_multiple_times(*source, 0, 1);
            break;
        default:
            destination->update_rows(*source, &index);
        }
        // Copies move WKB bytes only; the destination keeps its own descriptor.
        EXPECT_EQ(unbound, destination->descriptor());
        EXPECT_EQ(point(), destination->get_wkb(destination->size() - 1).to_string());
    }

#ifndef NDEBUG
    // An untyped column must never acquire semantic identity from its input.
    testing::FLAGS_gtest_death_test_style = "threadsafe";
    auto untyped = GeoColumn::create();
    EXPECT_DEATH(untyped->append(*source), "descriptor mismatch");
    auto other_crs = type;
    other_crs.geo_type->crs = "custom:other";
    auto incompatible = GeoColumn::create(other_crs, 0);
    EXPECT_DEATH(incompatible->append(*source), "descriptor mismatch");
#endif

    // Populated destinations of the same type accept further copies.
    auto raw = GeoColumn::create(type, 0);
    raw->append_wkb(Slice(point()));
    raw->append(*source);
    EXPECT_EQ(unbound, raw->descriptor());
    EXPECT_EQ(2, raw->size());
}

TEST(GeoColumnTest, ZeroCountCopiesAreNoOps) {
    for (auto kind : {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_LOGICAL_TYPE_GEOMETRY}) {
        auto desc = descriptor(kind);
        const auto primitive = kind == GEO_LOGICAL_TYPE_GEOGRAPHY ? TYPE_GEOGRAPHY : TYPE_GEOMETRY;
        const auto type = TypeDescriptor::create_geo_type(primitive, desc.type);
        for (int operation = 0; operation < 3; ++operation) {
            SCOPED_TRACE(::testing::Message() << kind << ":" << operation);
            auto copy = [&](GeoColumn& destination, const Column& source) {
                if (operation == 0)
                    destination.append(source, 0, 0);
                else if (operation == 1)
                    destination.append_selective(source, nullptr, 0, 0);
                else
                    destination.append_value_multiple_times(source, 0, 0);
            };
            for (bool populated : {false, true}) {
                SCOPED_TRACE(populated);
                auto source = GeoColumn::create(desc);
                if (populated) source->append_wkb(Slice(point()));
                auto destination = GeoColumn::create(type, 0);
                const auto unbound = destination->descriptor();
                destination->append_default(2); // Materialized NULL placeholders own no WKB bytes.
                copy(*destination, *source);
                EXPECT_EQ(unbound, destination->descriptor());
                ASSERT_EQ(2, destination->size());
                EXPECT_TRUE(destination->get_wkb(0).empty());
                EXPECT_TRUE(destination->get_wkb(1).empty());
                EXPECT_EQ(desc, source->descriptor());
                EXPECT_EQ(populated ? 1 : 0, source->size());
                copy(*source, *source);
                EXPECT_EQ(desc, source->descriptor());
                EXPECT_EQ(populated ? 1 : 0, source->size());
                if (populated) {
                    EXPECT_EQ(point(), source->get_wkb(0).to_string());
                }

                auto placeholder = GeoColumn::create(type, 0);
                copy(*destination, *placeholder);
                EXPECT_EQ(unbound, destination->descriptor());
                for (int mismatch = 0; mismatch < 3; ++mismatch) {
                    auto incompatible = desc;
                    if (mismatch == 0)
                        incompatible = descriptor(kind == GEO_LOGICAL_TYPE_GEOGRAPHY ? GEO_LOGICAL_TYPE_GEOMETRY
                                                                                     : GEO_LOGICAL_TYPE_GEOGRAPHY);
                    else if (mismatch == 1)
                        incompatible.type.crs = "custom:other";
                    else
                        incompatible.type = {};
                    auto target = GeoColumn::create(incompatible);
                    // A zero-count copy returns before looking at the source at all.
                    copy(*target, *source);
                    EXPECT_EQ(incompatible, target->descriptor());
                    EXPECT_EQ(0, target->size());
                }
            }
        }
    }
}

TEST(GeoColumnTest, InspectionChecksRowBytes) {
    auto column = GeoColumn::create(descriptor());
    column->append_wkb(Slice("invalid"));
    EXPECT_FALSE(column->inspect_wkb(0).ok());
    EXPECT_FALSE(column->inspect_wkb(1).ok());
    EXPECT_EQ("invalid", column->get_wkb(0).to_string());
}

TEST(GeoColumnTest, ValidationMatchesInspection) {
    const auto bytes = [](std::initializer_list<unsigned char> values) {
        return std::string(values.begin(), values.end());
    };
    const std::string big_endian_point =
            bytes({0, 0, 0, 0, 1, 0x3f, 0xf0, 0, 0, 0, 0, 0, 0, 0x40, 0, 0, 0, 0, 0, 0, 0});
    std::string empty_point = point();
    std::fill(empty_point.begin() + 5, empty_point.end(), char(0xff)); // Quiet NaN in both coordinates.
    std::string point_z = point() + std::string(8, '\0');
    point_z[1] = char(0xe9); // 1001 = POINT Z.
    point_z[2] = char(0x03);
    std::string bad_order = point();
    bad_order[0] = 2;
    std::string linestring_header = point();
    linestring_header[1] = 2; // A POINT-sized LINESTRING EMPTY followed by trailing bytes.
    const std::vector<std::pair<std::string, bool>> cases = {
            {point(), true},
            {big_endian_point, true},
            {empty_point, true},
            {point_z, true},
            {empty_collection(), true},
            {point().substr(0, 20), false},
            {point() + std::string(1, '\0'), false},
            {bad_order, false},
            {linestring_header, false},
            {"", false},
    };
    auto column = GeoColumn::create(descriptor());
    for (const auto& [wkb, valid] : cases) {
        column->append_wkb(Slice(wkb));
    }
    for (size_t row = 0; row < cases.size(); ++row) {
        SCOPED_TRACE(row);
        const Status validated = column->validate_wkb(row);
        const auto inspected = column->inspect_wkb(row);
        EXPECT_EQ(cases[row].second, validated.ok());
        EXPECT_EQ(inspected.ok(), validated.ok());
        if (!validated.ok()) {
            EXPECT_EQ(inspected.status().message(), validated.message());
        }
    }
}

TEST(GeoColumnTest, UnsupportedPathsDoNotFallBackToBinary) {
    auto column = GeoColumn::create(descriptor());
    column->append_wkb(Slice(point()));
    ColumnVisitor visitor;
    ColumnVisitorMutable mutable_visitor;
    EXPECT_THROW(column->accept(&visitor), std::runtime_error);
    EXPECT_THROW(column->accept_mutable(&mutable_visitor), std::runtime_error);
    EXPECT_THROW(RunTimeTypeLimits<TYPE_GEOGRAPHY>::min_value(), std::runtime_error);
    EXPECT_THROW(RunTimeTypeLimits<TYPE_GEOGRAPHY>::max_value(), std::runtime_error);
    EXPECT_THROW(RunTimeTypeLimits<TYPE_GEOMETRY>::min_value(), std::runtime_error);
    EXPECT_THROW(RunTimeTypeLimits<TYPE_GEOMETRY>::max_value(), std::runtime_error);
    EXPECT_THROW(column->compare_at(0, 0, *column, 1), std::runtime_error);
    EXPECT_THROW(column->serialize_size(0), std::runtime_error);
    EXPECT_THROW(column->deserialize_and_append(nullptr), std::runtime_error);
    auto geometry = GeoColumn::create(descriptor(GEO_LOGICAL_TYPE_GEOMETRY));
    EXPECT_THROW(geometry->put_mysql_row_buffer(nullptr, 0), std::runtime_error);
    auto untyped = GeoColumn::create();
    EXPECT_THROW(untyped->put_mysql_row_buffer(nullptr, 0), std::runtime_error);
}

TEST(GeoColumnTest, DebugItemRendersWkbAsHex) {
    for (auto kind : {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_LOGICAL_TYPE_GEOMETRY}) {
        auto column = NullableColumn::create(GeoColumn::create(descriptor(kind)), NullColumn::create());
        auto* geo = down_cast<GeoColumn*>(column->data_column_raw_ptr());
        geo->append_wkb(Slice(point()));
        geo->append_wkb(Slice(empty_collection()));
        column->null_column_data().resize(2, 0);
        ASSERT_TRUE(column->append_nulls(1));
        EXPECT_EQ("0101000000000000000000f03f0000000000000040", column->debug_item(0));
        EXPECT_EQ("010700000000000000", column->debug_item(1));
        EXPECT_EQ("NULL", column->debug_item(2));
        // The placeholder under a NULL has no bytes.
        EXPECT_EQ("", geo->debug_item(2));
    }
}

TEST(GeoColumnTest, ImmutableDataViewsRowWkb) {
    auto column = GeoColumn::create(descriptor());
    EXPECT_EQ(0, column->immutable_data().size());
    column->append_wkb(Slice(point()));
    column->append_wkb(Slice(empty_collection()));
    const auto data = column->immutable_data();
    ASSERT_EQ(2, data.size());
    EXPECT_EQ(point(), data[0].to_string());
    EXPECT_EQ(empty_collection(), data[1].to_string());
    EXPECT_EQ(column->get_wkb(1).data, data[1].data);
}

TEST(GeoColumnTest, AppendStringsTakesRawWkb) {
    const auto p = point();
    const auto e = empty_collection();
    const std::vector<Slice> values = {Slice(p), Slice(e), Slice()};

    auto geo = GeoColumn::create(descriptor(GEO_LOGICAL_TYPE_GEOMETRY));
    ASSERT_TRUE(geo->append_strings(values.data(), values.size()));
    // Two adjacent slices over one buffer, as a plain page hands them over.
    const std::string both = p + e;
    const Slice continuous[] = {Slice(both.data(), p.size()), Slice(both.data() + p.size(), e.size())};
    ASSERT_TRUE(geo->append_continuous_strings(continuous, 2));
    ASSERT_EQ(5, geo->size());
    EXPECT_EQ(p, geo->get_wkb(0).to_string());
    EXPECT_EQ(e, geo->get_wkb(1).to_string());
    EXPECT_EQ(0, geo->get_wkb(2).size);
    EXPECT_EQ(p, geo->get_wkb(3).to_string());
    EXPECT_EQ(e, geo->get_wkb(4).to_string());
    EXPECT_EQ(descriptor(GEO_LOGICAL_TYPE_GEOMETRY), geo->descriptor());
    EXPECT_TRUE(geo->append_strings(nullptr, 0));
    EXPECT_TRUE(geo->append_continuous_strings(nullptr, 0));
    EXPECT_EQ(5, geo->size());

    // Through the generic Column interface, a NullableColumn over a GeoColumn appends non-NULL rows.
    auto nullable = NullableColumn::create(GeoColumn::create(descriptor()), NullColumn::create());
    Column& column = *nullable;
    ASSERT_TRUE(column.append_strings(values));
    ASSERT_EQ(3, column.size());
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_FALSE(column.is_null(i));
    }
    const auto& data = static_cast<const GeoColumn&>(*nullable->data_column());
    EXPECT_EQ(p, data.get_wkb(0).to_string());
    EXPECT_EQ(e, data.get_wkb(1).to_string());
    EXPECT_EQ(descriptor(), data.descriptor());
}

TEST(GeoColumnTest, IsGeoAndBuildSlices) {
    const auto p = point();
    const auto e = empty_collection();
    auto geo = GeoColumn::create(descriptor(GEO_LOGICAL_TYPE_GEOMETRY));
    EXPECT_TRUE(geo->is_geo());
    EXPECT_FALSE(geo->is_binary());
    EXPECT_FALSE(BinaryColumn::create()->is_geo());

    Buffer<Slice> slices;
    geo->build_slices(slices);
    EXPECT_TRUE(slices.empty());

    geo->append_wkb(Slice(p));
    geo->append_wkb(Slice(e));
    geo->append_default();
    geo->build_slices(slices);
    ASSERT_EQ(3, slices.size());
    EXPECT_EQ(p, slices[0].to_string());
    EXPECT_EQ(e, slices[1].to_string());
    EXPECT_EQ(0, slices[2].size);
    for (size_t i = 0; i < geo->size(); ++i) {
        EXPECT_EQ(geo->get_wkb(i).data, slices[i].data);
    }

    // The data column of a NullableColumn over a GeoColumn is the GeoColumn. A NULL row keeps its stored bytes.
    auto nullable = NullableColumn::create(GeoColumn::create(descriptor()), NullColumn::create());
    nullable->append_datum(Datum(Slice(p)));
    ASSERT_TRUE(nullable->set_null(0));
    EXPECT_FALSE(nullable->is_geo());
    const Column* data = ColumnHelper::get_data_column(nullable.get());
    ASSERT_TRUE(data->is_geo());
    down_cast<const GeoColumn*>(data)->build_slices(slices);
    ASSERT_EQ(1, slices.size());
    EXPECT_EQ(p, slices[0].to_string());
}

TEST(GeoColumnTest, MysqlWkbUsesExistingBinaryEncoding) {
    std::vector<std::string> values{point()};
    // Empty instances of the other six OGC families; output does not parse or normalize them.
    for (char family = 2; family <= 7; ++family) {
        std::string wkb("\x01\0\0\0\0\0\0\0\0", 9);
        wkb[1] = family;
        values.emplace_back(std::move(wkb));
    }
    // Exercise length-encoded output beyond the single-byte length prefix.
    std::string line("\x01\x02\0\0\0\x20\0\0\0", 9);
    line.append(32 * 16, '\0');
    values.emplace_back(std::move(line));
    auto column = GeoColumn::create(descriptor());
    for (const auto& value : values) column->append_wkb(Slice(value));
    for (bool binary : {false, true}) {
        for (auto format :
             {MysqlRowBufferOptions::BinaryEncodingFormat::RAW, MysqlRowBufferOptions::BinaryEncodingFormat::HEX,
              MysqlRowBufferOptions::BinaryEncodingFormat::BASE64}) {
            for (auto level : {MysqlRowBufferOptions::BinaryEncodingLevel::NESTED,
                               MysqlRowBufferOptions::BinaryEncodingLevel::ALL}) {
                MysqlRowBufferOptions options;
                options.binary_encoding_format = format;
                options.binary_encoding_level = level;
                for (size_t row = 0; row < values.size(); ++row) {
                    MysqlRowBuffer actual(binary, options);
                    MysqlRowBuffer expected(binary, options);
                    if (binary) {
                        actual.start_binary_row(1);
                        expected.start_binary_row(1);
                        actual.update_field_pos();
                        expected.update_field_pos();
                    }
                    column->put_mysql_row_buffer(&actual, row, binary);
                    expected.push_binary(values[row].data(), values[row].size());
                    EXPECT_EQ(expected.data(), actual.data());
                    EXPECT_EQ(values[row], column->get_wkb(row).to_string());
                }
            }
        }
    }
}

TEST(GeoColumnTest, GenericCreationPreservesTypedPayload) {
    for (const auto primitive : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        const auto desc =
                descriptor(primitive == TYPE_GEOGRAPHY ? GEO_LOGICAL_TYPE_GEOGRAPHY : GEO_LOGICAL_TYPE_GEOMETRY);
        auto source = GeoColumn::create(desc);
        source->append_wkb(Slice(point()));
        auto destination = ColumnHelper::create_column(TypeDescriptor::create_geo_type(primitive, desc.type), false);
        // The factory already fixes the semantic type.
        ASSERT_NO_THROW(destination->append(*source, 0, 1));
        ASSERT_EQ(1, destination->size());
        EXPECT_EQ(desc.type, down_cast<const GeoColumn*>(destination.get())->descriptor().type);
        EXPECT_EQ(point(), down_cast<const GeoColumn*>(destination.get())->get_wkb(0).to_string());
        EXPECT_EQ(desc, source->descriptor());
        auto copied = source->clone();
        EXPECT_EQ(desc, down_cast<const GeoColumn*>(copied.get())->descriptor());
        EXPECT_EQ(point(), down_cast<const GeoColumn*>(copied.get())->get_wkb(0).to_string());
    }
}

template <LogicalType Type>
void check_scalar_viewers(GeoLogicalTypePB kind) {
    auto two_rows = [kind] {
        auto column = GeoColumn::create(descriptor(kind));
        column->append_wkb(Slice(point()));
        column->append_wkb(Slice(empty_collection()));
        return column;
    };
    {
        ColumnPtr plain = two_rows();
        ColumnViewer<Type> viewer(plain);
        EXPECT_EQ(point(), viewer.value(0).to_string());
        EXPECT_EQ(empty_collection(), viewer.value(1).to_string());
        EXPECT_FALSE(viewer.is_null(0));
        EXPECT_FALSE(viewer.is_null(1));
    }
    {
        auto data = GeoColumn::create(descriptor(kind));
        data->append_wkb(Slice(point()));
        ColumnPtr constant = ConstColumn::create(std::move(data), 3);
        ColumnViewer<Type> viewer(constant);
        EXPECT_EQ(point(), viewer.value(2).to_string());
        EXPECT_FALSE(viewer.is_null(2));
    }
    {
        auto nulls = NullColumn::create(2, 0);
        nulls->get_data()[1] = 1;
        ColumnPtr nullable = NullableColumn::create(two_rows(), std::move(nulls));
        ColumnViewer<Type> viewer(nullable);
        EXPECT_EQ(point(), viewer.value(0).to_string());
        EXPECT_FALSE(viewer.is_null(0));
        EXPECT_TRUE(viewer.is_null(1));
    }
    {
        ColumnPtr nulls = ColumnHelper::create_const_null_column(3);
        ColumnViewer<Type> viewer(nulls);
        EXPECT_TRUE(viewer.is_null(2));
    }
}

TEST(GeoColumnTest, GenericScalarViewersReadRowWkb) {
    check_scalar_viewers<TYPE_GEOGRAPHY>(GEO_LOGICAL_TYPE_GEOGRAPHY);
    check_scalar_viewers<TYPE_GEOMETRY>(GEO_LOGICAL_TYPE_GEOMETRY);
}

TEST(GeoColumnTest, HashVisitorsCannotIgnoreUnsupportedGeo) {
    auto column = GeoColumn::create(descriptor());
    column->append_wkb(Slice(point()));
    uint32_t seed = 17;
    uint8_t selection = 1;
    uint16_t index = 0;
    EXPECT_THROW(column->fnv_hash(&seed, 0, 1), std::runtime_error);
    EXPECT_THROW(column->fnv_hash_with_selection(&seed, &selection, 0, 1), std::runtime_error);
    EXPECT_THROW(column->fnv_hash_selective(&seed, &index, 1), std::runtime_error);
    EXPECT_THROW(column->crc32_hash(&seed, 0, 1), std::runtime_error);
    EXPECT_THROW(column->crc32_hash_with_selection(&seed, &selection, 0, 1), std::runtime_error);
    EXPECT_THROW(column->crc32_hash_selective(&seed, &index, 1), std::runtime_error);
    EXPECT_THROW(column->murmur_hash3_x86_32(&seed, 0, 1), std::runtime_error);
    EXPECT_THROW(column->xxh3_hash(&seed, 0, 1), std::runtime_error);
    EXPECT_THROW(column->xxh3_hash_with_selection(&seed, &selection, 0, 1), std::runtime_error);
    EXPECT_THROW(column->xxh3_hash_selective(&seed, &index, 1), std::runtime_error);
    EXPECT_EQ(17, seed);
    auto elements = NullableColumn::create(std::move(column), NullColumn::create(1, 0));
    auto offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(1);
    auto array = ArrayColumn::create(std::move(elements), std::move(offsets));
    EXPECT_THROW(array->fnv_hash(&seed, 0, 1), std::runtime_error);
    EXPECT_THROW(array->crc32_hash(&seed, 0, 1), std::runtime_error);
}

} // namespace
} // namespace starrocks
