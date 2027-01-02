# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set(COLUMN_TEST_FILES
    ../base/cxa_throw_wrap.cpp
    array_column_test.cpp
    array_view_column_test.cpp
    binary_column_test.cpp
    column_base_test.cpp
    column_cow_test.cpp
    column_hash_test.cpp
    column_helper_test.cpp
    column_view_test.cpp
    const_column_test.cpp
    decimalv3_column_test.cpp
    file_column_test.cpp
    global_dict_core_test.cpp
    german_string_test.cpp
    json_column_test.cpp
    json_merger_test.cpp
    map_column_test.cpp
    mysql_row_buffer_test.cpp
    object_column_core_test.cpp
    serialize_size_compact_batch_test.cpp
    simd_mulselector_test.cpp
    simd_selector_test.cpp
    struct_column_test.cpp
    column_visitor_test.cpp
    raw_data_visitor_test.cpp
    row_selection_test.cpp
    column_viewer_core_test.cpp
    fixed_length_column_core_test.cpp
    column_hash_core_test.cpp
    array_column_core_test.cpp
    array_view_column_core_test.cpp
    arrow_to_starrocks_converter_test.cpp
    arrow_to_json_converter_test.cpp
    type_to_arrow_converter_test.cpp
    record_batch_converter_test.cpp
    map_column_core_test.cpp
    struct_column_core_test.cpp
    binary_column_core_test.cpp
    const_nullable_core_test.cpp
    nullable_column_core_test.cpp
    decimalv3_json_core_test.cpp
    append_with_mask_core_test.cpp
    datum_convert_core_test.cpp
    type_converter_core_test.cpp
    column_helper_time_core_test.cpp
    json_converter_core_test.cpp
    adaptive_offsets_test.cpp
    adaptive_nullable_column_core_test.cpp
    column_view_base_core_test.cpp
    type_traits_core_test.cpp
    variant_converter_test.cpp
    variant_path_parser_test.cpp
    variant_column_test.cpp
    variant_merger_test.cpp
    variant_builder_test.cpp
    variant_encoder_test.cpp
    variant_subvalue_test.cpp
    variant_strict_materialization_test.cpp
    buffer_test.cpp
    geo_column_test.cpp
)

if (USE_AVX2)
    list(APPEND COLUMN_TEST_FILES avx_numeric_column_test.cpp)
endif ()

set(COLUMN_TEST_LINK_LIBS
    ColumnCore
    Types
    Common
    Base
    Gutil
    StarRocksGen
    ${STARROCKS_DEPENDENCIES}
    ${STARROCKS_STATIC_LINK_LIBS}
    ${WL_LINK_DYNAMIC} ${STARROCKS_SYSTEM_LINK_LIBS} ${WRAP_LINKER_FLAGS}
    ${WL_START_GROUP}
    gmock
    gtest
    ${WL_END_GROUP}
)

add_library(starrocks_column_test_objs OBJECT ${COLUMN_TEST_FILES})
target_link_libraries(starrocks_column_test_objs PRIVATE StarRocksPCH)
set_target_properties(starrocks_column_test_objs PROPERTIES COMPILE_FLAGS "-fno-access-control")
add_executable(column_test column_test_main.cpp $<TARGET_OBJECTS:starrocks_column_test_objs>)
target_link_libraries(column_test ${COLUMN_TEST_LINK_LIBS})

set(CHUNK_TEST_FILES
    ../base/cxa_throw_wrap.cpp
    column_access_path_core_test.cpp
    column_to_arrow_converter_test.cpp
    chunk_factory_test.cpp
    chunk_schema_helper_test.cpp
    chunk_core_test.cpp
    chunk_test.cpp
    field_test.cpp
    schema_test.cpp
)

set(CHUNK_TEST_LINK_LIBS
    ChunkCore
    ColumnCore
    Types
    Common
    Base
    Gutil
    StarRocksGen
    ${STARROCKS_DEPENDENCIES}
    ${STARROCKS_STATIC_LINK_LIBS}
    ${WL_LINK_DYNAMIC} ${STARROCKS_SYSTEM_LINK_LIBS} ${WRAP_LINKER_FLAGS}
    ${WL_START_GROUP}
    gmock
    gtest
    ${WL_END_GROUP}
)

add_library(starrocks_chunk_test_objs OBJECT ${CHUNK_TEST_FILES})
target_link_libraries(starrocks_chunk_test_objs PRIVATE StarRocksPCH)
set_target_properties(starrocks_chunk_test_objs PROPERTIES COMPILE_FLAGS "-fno-access-control")
add_executable(chunk_test $<TARGET_OBJECTS:starrocks_chunk_test_objs>)
target_link_libraries(chunk_test ${CHUNK_TEST_LINK_LIBS} gtest_main)

set(COLUMN_SORT_CORE_TEST_FILES
    ../base/cxa_throw_wrap.cpp
    fixed_length_column_extended_test.cpp
    nullable_column_test.cpp
    sorting/sort_core_test.cpp
    sorting/radix_sort_test.cpp
)

set(COLUMN_SORT_CORE_TEST_LINK_LIBS
    ColumnSortCore
    ChunkCore
    ColumnCore
    Types
    Common
    Base
    Gutil
    StarRocksGen
    ${STARROCKS_DEPENDENCIES}
    ${STARROCKS_STATIC_LINK_LIBS}
    ${WL_LINK_DYNAMIC} ${STARROCKS_SYSTEM_LINK_LIBS} ${WRAP_LINKER_FLAGS}
    ${WL_START_GROUP}
    gmock
    gtest
    ${WL_END_GROUP}
)

add_executable(column_sort_core_test ${COLUMN_SORT_CORE_TEST_FILES})
target_link_libraries(column_sort_core_test ${COLUMN_SORT_CORE_TEST_LINK_LIBS} gtest_main)
