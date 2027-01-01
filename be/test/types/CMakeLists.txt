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

set(TYPES_TEST_FILES
    ../base/cxa_throw_wrap.cpp
    agg_state_desc_test.cpp
    bitmap_value_test.cpp
    copied_datum_test.cpp
    date_value_test.cpp
    decimalv2_value_test.cpp
    decimalv3_test.cpp
    datetime_value_test.cpp
    hll_test.cpp
    geo_type_descriptor_test.cpp
    int128_arithmetic_ops_test.cpp
    json_value_test.cpp
    logical_type_test.cpp
    simple_json_path_test.cpp
    type_descriptor_test.cpp
    tdigest_test.cpp
    timestamp_value_test.cpp
    timestamp_tz_value_test.cpp
    type_info_test.cpp
    variant_value_test.cpp
    geo_wkb_test.cpp
    native_geo_type_test.cpp
)

set(TYPES_TEST_LINK_LIBS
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

add_library(starrocks_types_test_objs OBJECT ${TYPES_TEST_FILES})
target_link_libraries(starrocks_types_test_objs PRIVATE StarRocksPCH)
set_target_properties(starrocks_types_test_objs PROPERTIES COMPILE_FLAGS "-fno-access-control")
add_executable(types_test $<TARGET_OBJECTS:starrocks_types_test_objs>)
target_link_libraries(types_test ${TYPES_TEST_LINK_LIBS} gtest_main)
