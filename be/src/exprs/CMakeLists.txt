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

set(LIBRARY_OUTPUT_PATH "${BUILD_DIR}/src/exprs")

# where to put generated binaries
set(EXECUTABLE_OUTPUT_PATH "${BUILD_DIR}/src/exprs")

set(CMAKE_POSITION_INDEPENDENT_CODE ON)

set(EXPR_FILES
  agg/coverage_window.cpp
  agg/data_sketch/ds_hll.cpp
  agg/data_sketch/ds_theta.cpp
  agg/combinator/agg_state_utils.cpp
  agg/factory/aggregate_factory.cpp
  agg/factory/aggregate_resolver_approx.cpp
  agg/factory/aggregate_resolver_avg.cpp
  agg/factory/aggregate_resolver_sum_map1.cpp
  agg/factory/aggregate_resolver_sum_map2.cpp
  agg/factory/aggregate_resolver_sum_map3.cpp
  agg/factory/aggregate_resolver_boolean.cpp
  agg/factory/aggregate_resolver_hypothesis_testing.cpp
  agg/factory/aggregate_resolver_regression.cpp
  agg/factory/aggregate_resolver_minmaxany.cpp
  agg/factory/aggregate_resolver_maxminby1.cpp
  agg/factory/aggregate_resolver_maxminby2.cpp
  agg/factory/aggregate_resolver_maxminby3.cpp
  agg/factory/aggregate_resolver_others.cpp
  agg/factory/aggregate_resolver_sumcount.cpp
  agg/factory/aggregate_resolver_distinct.cpp
  agg/factory/aggregate_resolver_stream.cpp
  agg/factory/aggregate_resolver_utility.cpp
  agg/factory/aggregate_resolver_variance.cpp
  agg/factory/aggregate_resolver_window.cpp
  arithmetic_expr.cpp
  int_div_by_const.cpp
  function_context.cpp
  expr_context.cpp
  expr.cpp
  sort_exec_exprs.cpp
  array_element_expr.cpp
  array_expr.cpp
  ai/ai_function_call_expr.cpp
  ai/ai_function_result.cpp
  ai/ai_provider_options_builder.cpp
  array_functions.cpp
  array_map_expr.cpp
  array_sort_lambda_expr.cpp
  paimon_functions.cpp
  binary_functions.cpp
  bit_functions.cpp
  binary_predicate.cpp
  bitmap_functions.cpp
  cast_nested.cpp
  cast_expr.cpp
  cast_expr_g1.cpp
  cast_expr_g2.cpp
  cast_expr_g3.cpp
  cast_expr_array.cpp
  cast_expr_struct.cpp
  case_expr.cpp
  case_expr_g1.cpp
  case_expr_g2.cpp
  case_expr_g3.cpp
  cast_expr_json.cpp
  cast_expr_map.cpp
  chunk_predicate_evaluator.cpp
  column_ref.cpp
  column_access_path_resolver.cpp
  compound_predicate.cpp
  condition_expr.cpp
  encryption_functions.cpp
  es_functions.cpp
  expr_factory.cpp
  expr_executor.cpp
  function_call_expr.cpp
  function_helper.cpp
  find_in_set.cpp
  geo_functions.cpp
  h3_functions.cpp
  gin_functions.cpp
  grouping_sets_functions.cpp
  hash_functions.cpp
  http_request_functions.cpp
  hyperloglog_functions.cpp
  info_func.cpp
  inet_aton.cpp
  in_const_predicate.cpp
  in_predicate.cpp
  is_null_predicate.cpp
  hyper_json_transformer.cpp
  json_functions.cpp
  jsonpath.cpp
  lambda_function.cpp
  like_predicate.cpp
  literal.cpp
  locate.cpp
  math_functions.cpp
  map_expr.cpp
  map_apply_expr.cpp
  map_element_expr.cpp
  map_functions.cpp
  match_expr.cpp
  ngram.cpp
  placeholder_ref.cpp
  percentile_functions.cpp
  regexp_split.cpp
  split.cpp
  split_part.cpp
  str_to_map.cpp
  string_functions.cpp
  file_functions.cpp
  struct_functions.cpp
  subfield_expr.cpp
  substring_index.cpp
  table_function/json_each.cpp
  table_function/table_function_factory.cpp
  time_functions.cpp
  udf/java/java_udf.cpp
  udf/java/java_udf_context.cpp
  udf/java/java_udf_reflection.cpp
  udf/java/java_data_converter.cpp
  udf/java/arrow_udf_jni.cpp
  udf/java/jni_arrow_func_call_stub.cpp
  udf/python/env.cpp
  udf/python/callstub.cpp
  udf/udf_call_stub.cpp
  udf/udf_strict.cpp
  variant_path_reader.cpp
  variant_functions.cpp
  arrow_function_call.cpp
  agg/java_udaf_function.cpp
  agg/java_window_function.cpp
  table_function/java_udtf_function.cpp
  java_function_call_expr.cpp
  ds_theta_functions.cpp
)

if(STARROCKS_JIT_ENABLE)
  set(EXPR_FILES ${EXPR_FILES}
      jit/ir_helper.cpp
      jit/expr_jit_codegen.cpp
      jit/expr_jit_rewriter.cpp
      jit/expr_jit_pass.cpp
      jit/jit_engine.cpp
      jit/jit_expr.cpp)
endif()

if (WITH_WASM_UDF)
  set(EXPR_FILES ${EXPR_FILES}
      udf/wasm/wasm_runtime.cpp
      udf/wasm/wasm_module_service.cpp
      udf/wasm/wasm_udf.cpp)
else()
  set(EXPR_FILES ${EXPR_FILES} udf/wasm/wasm_udf_disabled.cpp)
endif()

ADD_BE_LIB(Expr ${EXPR_FILES})
target_link_libraries(Expr PUBLIC Runtime ColumnSortCore Platform Geo)

if (WITH_WASM_UDF)
  # The official wasmtime C API static library, installed by thirdparty/build-thirdparty.sh wasmtime.
  set(WASMTIME_ROOT "${THIRDPARTY_DIR}/wasmtime")
  if (NOT EXISTS "${WASMTIME_ROOT}/lib/libwasmtime.a")
    message(FATAL_ERROR "WITH_WASM_UDF=ON needs ${WASMTIME_ROOT}/lib/libwasmtime.a: run thirdparty/build-thirdparty.sh wasmtime")
  endif()
  add_library(wasmtime STATIC IMPORTED GLOBAL)
  set_target_properties(wasmtime PROPERTIES
      IMPORTED_LOCATION "${WASMTIME_ROOT}/lib/libwasmtime.a"
      INTERFACE_INCLUDE_DIRECTORIES "${WASMTIME_ROOT}/include"
      INTERFACE_LINK_LIBRARIES "dl;pthread;m")
  target_link_libraries(Expr PUBLIC wasmtime)
endif()
