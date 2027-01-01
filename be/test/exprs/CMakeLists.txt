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

set(BE_TEST_MACOS_LINK_STUBS)
if (APPLE)
    list(APPEND BE_TEST_MACOS_LINK_STUBS ../base/macos_link_stubs.cpp)
endif()

set(EXPR_TEST_FILES
    ${BE_TEST_MACOS_LINK_STUBS}
    agg/agg_state_bounded_test.cpp
    agg/aggregate_factory_core_test.cpp
    agg/coverage_window_test.cpp
    agg/fused_multi_distinct_test.cpp
    ai/ai_function_call_expr_test.cpp
    ai/ai_function_result_test.cpp
    ai/ai_provider_options_builder_test.cpp
    arithmetic_expr_test.cpp
    arithmetic_operation_test.cpp
    int_div_by_const_test.cpp
    array_functions_test.cpp
    array_expr_test.cpp
    case_expr_test.cpp
    cast_expr_core_test.cpp
    cast_geo_null_test.cpp
    cast_expr_test.cpp
    function_context_core_test.cpp
    expr_test.cpp
    expr_factory_core_test.cpp
    column_access_path_resolver_test.cpp
    expr_context_core_test.cpp
    binary_function_test.cpp
    binary_functions_test.cpp
    binary_predicate_test.cpp
    bit_functions_test.cpp
    bitmap_functions_test.cpp
    geo_functions_test.cpp
    geo_input_test.cpp
    geo_overlay_test.cpp
    geo_buffer_function_test.cpp
    geo_topology_simplify_function_test.cpp
    hash_functions_test.cpp
    http_request_functions_test.cpp
    hyperloglog_functions_test.cpp
    agg/aggregate_factory_extension_test.cpp
    agg/aggregate_traits_test.cpp
    agg/maxmin_by_batch_update_test.cpp
    in_const_predicate_test.cpp
    in_predicate_test.cpp
    is_null_predicate_test.cpp
    array_sort_lambda_expr_test.cpp
    lambda_array_expr_test.cpp
    lambda_map_expr_test.cpp
    binary_predicate_core_test.cpp
    array_element_expr_test.cpp
    es_functions_test.cpp
    function_helper_test.cpp
    gin_functions_test.cpp
    json_functions_test.cpp
    map_expr_test.cpp
    map_element_expr_test.cpp
    map_functions_test.cpp
    ngram_search_test.cpp
    percentile_functions_test.cpp
    condition_expr_core_test.cpp
    condition_expr_test.cpp
    compound_predicate_core_test.cpp
    compound_predicate_test.cpp
    coalesce_expr_test.cpp
    decimal_binary_function_test.cpp
    decimal_cast_expr_decimal_test.cpp
    decimal_cast_expr_decimalv2_test.cpp
    decimal_cast_expr_integer_test.cpp
    decimal_cast_expr_time_test.cpp
    decimal_null_row_report_error_test.cpp
    encryption_functions_test.cpp
    function_call_expr_test.cpp
    generate_series_core_test.cpp
    if_expr_test.cpp
    json_each_core_test.cpp
    like_test.cpp
    math_functions_test.cpp
    min_max_predicate_test.cpp
    null_if_expr_test.cpp
    string_fn_blake3_test.cpp
    string_fn_concat_test.cpp
    string_fn_field.cpp
    string_fn_format_bytes_test.cpp
    string_fn_group_concat_truncate_test.cpp
    string_fn_locate_test.cpp
    string_fn_money_format_decimal_test.cpp
    string_fn_ngram_test.cpp
    string_fn_pad_test.cpp
    string_fn_regexp_replace_test.cpp
    string_fn_repeat_test.cpp
    string_fn_reverse_test.cpp
    string_fn_sm3_test.cpp
    string_fn_space_test.cpp
    string_fn_substr_test.cpp
    string_fn_test.cpp
    string_fn_trim_test.cpp
    string_fn_url_decode_test.cpp
    string_fn_url_extract_parameter_test.cpp
    file_functions_test.cpp
    struct_functions_test.cpp
    subfield_expr_test.cpp
    table_function/multi_unnest_core_test.cpp
    table_function/unnest_bitmap_core_test.cpp
    table_function/unnest_core_test.cpp
    table_function/unnest_geo_test.cpp
    table_function/subdivide_bitmap_core_test.cpp
    udf/python/env_test.cpp
    udf/udf_call_stub_test.cpp
    udf/udf_strict_test.cpp
    udf/wasm_runtime_test.cpp
    unary_function_test.cpp
    unnest_core_test.cpp
    unnest_variant_test.cpp
    variant_functions_test.cpp
    vectorized_literal_test.cpp
)
if (STARROCKS_JIT_ENABLE)
    list(APPEND EXPR_TEST_FILES jit_cache_test.cpp)
endif()

set(EXPR_JAVA_TEST_FILES
    ${BE_TEST_MACOS_LINK_STUBS}
    # These tests require java-extensions/udf-extensions artifacts on the runtime classpath.
    # Keep them out of expr_test so --without-java-ext remains a valid fast loop.
    udf/java/java_data_converter_test.cpp
    udf/java/java_udf_test.cpp
    udf/java/arrow_udf_jni_test.cpp
)

set(EXPR_TEST_LINK_LIBS
    Expr
    Platform
    Geo
    Runtime
    ColumnSortCore
    ChunkCore
    ColumnCore
    Types
    Common
    Base
    Gutil
    StarRocksGen
    hdfs
    jvm
    ${STARROCKS_DEPENDENCIES}
    ${STARROCKS_STATIC_LINK_LIBS}
    ${WL_LINK_DYNAMIC} ${STARROCKS_SYSTEM_LINK_LIBS} ${WRAP_LINKER_FLAGS} ${WRAP_FORCE_UNDEFINED_FLAGS}
    ${WL_START_GROUP}
    gmock
    gtest
    ${WL_END_GROUP}
)

add_library(starrocks_expr_test_objs OBJECT ${EXPR_TEST_FILES})
target_link_libraries(starrocks_expr_test_objs PRIVATE StarRocksPCH)
set_target_properties(starrocks_expr_test_objs PROPERTIES COMPILE_FLAGS "-fno-access-control")
if (WITH_WASM_UDF)
    # The WebAssembly tests build their test modules with wasmtime's WAT parser.
    target_link_libraries(starrocks_expr_test_objs PRIVATE wasmtime)
endif()

add_executable(expr_test expr_test_main.cpp $<TARGET_OBJECTS:starrocks_expr_test_objs>)
target_link_libraries(expr_test ${EXPR_TEST_LINK_LIBS})

add_library(starrocks_expr_java_test_objs OBJECT ${EXPR_JAVA_TEST_FILES})
target_link_libraries(starrocks_expr_java_test_objs PRIVATE StarRocksPCH)
set_target_properties(starrocks_expr_java_test_objs PROPERTIES COMPILE_FLAGS "-fno-access-control")

add_executable(expr_java_test expr_test_main.cpp $<TARGET_OBJECTS:starrocks_expr_java_test_objs>)
target_link_libraries(expr_java_test ${EXPR_TEST_LINK_LIBS})
