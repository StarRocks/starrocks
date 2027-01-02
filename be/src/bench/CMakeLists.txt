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

ADD_BE_BENCH(${SRC_DIR}/bench/analytor_lead_lag_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/analytor_first_last_value_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/chunks_sorter_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/agg_hash_map_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/runtime_filter_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/csv_scanner_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/shuffle_chunk_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/crc32c_bench)
#ADD_BE_BENCH(${SRC_DIR}/bench/block_cache_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/roaring_bitmap_mem_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/parquet_dict_decode_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/get_dict_codes_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/persistent_index_bench)
# ADD_BE_BENCH(${SRC_DIR}/bench/orc_column_reader_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/hash_functions_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/hash_util_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/join_key_hash_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/string_replace_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/cast_to_string_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/agg_prefetch_dist_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/binary_column_copy_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/selective_copy_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/hyperscan_vec_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/mem_equal_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/bit_unpack_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/filter_data_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/cow_bench)
# ADD_BE_BENCH(${SRC_DIR}/bench/object_cache_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/parquet_encoding_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/parquet_plain_nulls_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/parquet_def_level_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/filter_copy_column_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/parquet_timestamp_convert_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/delta_decode_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/table_metrics_mgr_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/json_path_deriver_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/flat_json_root_null_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/mem_tracker_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/allocator_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/jemalloc_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/buffer_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/lock_free_scan_task_queue_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/simd_common_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/simdutf_sql_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/parquet_simd_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/storage_simd_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/execution_simd_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/column_ops_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/arrow_scanner_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/cast_overflow_check_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/date_add_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/agg_simd_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/flat_json_vertical_compaction_mem_bench)
# Measure task memory with the same malloc hooks as starrocks_be.
target_sources(flat_json_vertical_compaction_mem_bench PRIVATE ${SRC_DIR}/service/mem_hook.cpp)
ADD_BE_BENCH(${SRC_DIR}/bench/tdigest_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/spinlock_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/hash_join_bench)
# Peak tracked bytes need the malloc hooks of starrocks_be.
target_sources(hash_join_bench PRIVATE ${SRC_DIR}/service/mem_hook.cpp)

ADD_BE_BENCH(${SRC_DIR}/bench/maxmin_by_bench)
ADD_BE_BENCH(${SRC_DIR}/bench/column_array_serde_bench)

# Auto-discover drop-in SIMD microbenchmarks under be/src/bench/simd/*_bench.cpp and link them
# into a single `simd_bench` executable so parallel SIMD PRs do not conflict on this file.
file(GLOB SIMD_BENCH_SRCS CONFIGURE_DEPENDS "${SRC_DIR}/bench/simd/*_bench.cpp")
list(SORT SIMD_BENCH_SRCS)
if (SIMD_BENCH_SRCS)
    message(STATUS "Add Be Bench: simd_bench")
    find_package(benchmark REQUIRED)
    add_executable(simd_bench ${SIMD_BENCH_SRCS})
    target_link_libraries(simd_bench benchmark_main benchmark ${BENCH_LINK_LIBS})
    STARROCKS_FORCE_LOAD_LIBS(simd_bench ${EXPR_FORCE_LOAD_LIBS})
    set_target_properties(simd_bench PROPERTIES
        COMPILE_FLAGS "-fno-access-control ${CXX_FLAGS_RELEASE}"
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/output"
    )
    add_test(NAME simd_bench COMMAND "${CMAKE_CURRENT_BINARY_DIR}/output/simd_bench")
endif()
