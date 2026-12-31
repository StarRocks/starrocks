add_subdirectory(testutil)

set(EXEC_FILES
        ./exec/aggregator_input_column_test.cpp
        ./exec/aggregator_limited_mem_state_test.cpp
        ./agent/agent_metrics_test.cpp
        ./agent/agent_task_test.cpp
        ./agent/heartbeat_server_test.cpp
        ./agent/resource_group_usage_recorder_test.cpp
        ./common/uri_test.cpp
        ./common/flexible_partial_update_test.cpp
        ./connector_sink/iceberg_table_sink_test.cpp
        ./platform/fs_broker_test.cpp
        ./exec/pipeline/schedule/observer_test.cpp
        ./compute_env/spill/spill_observable_test.cpp
        ./exec/pipeline/spill_process_channel_test.cpp
        ./exec/hash_join_components_test.cpp
        ./exec/pipeline/hash_join_build_chunk_slicer_test.cpp
        ./exec/pipeline/partial_runtime_filter_merger_test.cpp
        ./exec/pipeline/block_reason_test.cpp
        ./exec/pipeline/spillable_sort_source_lockstep_test.cpp
        ./exec/pipeline/spillable_sort_observer_wakeup_test.cpp
        ./exec/pipeline/schedule/pipeline_timer_test.cpp
        ./exec/pipeline/pipeline_control_flow_test.cpp
        ./exec/pipeline/pipeline_driver_queue_test.cpp
        ./exec/pipeline/pipeline_file_scan_node_test.cpp
        ./exec/pipeline/pipeline_test_base.cpp
        ./exec/pipeline/multi_cast_local_exchange_test.cpp
        ./exec/pipeline/fetch_task_test.cpp
        ./exec/pipeline/table_function_operator_test.cpp
        ./exec/data_sinks/pipeline_sink_builder_test.cpp
        ./exec/pipeline/exchange_sink_operator_test.cpp
        ./exec/pipeline/exchange_compression_strategy_test.cpp
        ./exec/pipeline/sink/export_sink_operator_test.cpp
        ./exec/pipeline/sink/memory_scratch_sink_operator_test.cpp
        ./exec/pipeline/sink/olap_table_sink_operator_test.cpp
        ./exec/pipeline/limit_operator_test.cpp
        ./exec/pipeline/aggregate_distinct_limit_test.cpp
        ./exec/pipeline/nljoin_probe_operator_test.cpp
        ./exec/pipeline/enforce_unique_row_locator_operator_test.cpp
        ./exec/pipeline/repeat_operator_test.cpp
        ./exec/pipeline/analytic_node_pipeline_test.cpp
        ./exec/pipeline/local_bucket_shuffle_test.cpp
        ./exec/pipeline/local_shuffle_alignment_test.cpp
        ./exec/pipeline/local_exchange_memory_test.cpp
        ./exec/pipeline/data_stream_recvr_accounting_test.cpp
        ./exec/pipeline/ordered_partition_exchanger_test.cpp
        ./exec/pipeline/row_delta_file_shuffle_exchanger_test.cpp
        ./exec/pipeline/mem_limited_chunk_queue_test.cpp
        ./exec/pipeline/exec_group_test.cpp
        ./exec/pipeline/glm_manager_tablet_adaptor_test.cpp
        ./exec/pipeline/lookup_operator_test.cpp
        ./exec/pipeline/scan/connector_scan_io_tasks_mem_limiter_test.cpp
        ./exec/pipeline/scan/logical_split_morsel_queue_test.cpp
        ./exec/pipeline/scan/morsel_queue_builder_test.cpp
        ./exec/pipeline/scan/morsel_queue_capability_test.cpp
        ./exec/pipeline/scan/physical_split_morsel_queue_test.cpp
        ./storage/tablet_schema_helper.cpp
        ./exec/pipeline/scan/split_morsel_ticket_checker_test.cpp
        ./exec/query_cache/query_cache_test.cpp
        ./exec/query_cache/transform_operator.cpp
        ./exec/sink/connector_sink_operator_test.cpp
        ./exec/sink/sink_io_buffer_test.cpp
        ./exec/agg_hash_map_test.cpp
        ./exec/agg_hash_set_new_keys_test.cpp
        ./exec/compress_serializer_test.cpp
        ./exec/aggregator_hash_variant_test.cpp
        ./exec/hash_variant_test.cpp
        ./exec/pipeline/olap_scan_operator_test.cpp
        ./exec/analytor_test.cpp
        ./exec/coverage_analytor_test.cpp
        ./exec/chunks_sorter_heap_sort_test.cpp
        ./exec/chunks_sorter_test.cpp
        ./exec/connector_scan_node_test.cpp
        ./exec/catalog_scan_metrics_test.cpp
        ./exec/exec_factory_test.cpp
        ./exec/short_circuit_test.cpp
        ./exec/file_scan_node_test.cpp
        ./exec/hdfs_scan_node_test.cpp
        ./exec/lake_meta_scanner_test.cpp
        ./exec/repeat_node_test.cpp
        ./exec/set_hash_set_test.cpp
        ./exec/sorting_test.cpp
        ./exec/topn_runtime_filter_test.cpp
        ./exec/table_function_node_test.cpp
        ./exec/olap_scan_prepare_test.cpp
        ./exec/olap_scan_keys_test.cpp
        ./exprs/agg/data_sketch/ds_theta_test.cpp
        ./exprs/agg/json_each_test.cpp
        ./exprs/agg/aggregate_test.cpp
        ./exprs/agg/covariance_test.cpp
        ./exprs/agg/window_test.cpp
        ./exprs/agg/agg_compressed_key_test.cpp
        ./exprs/agg/distinct_two_level_test.cpp
        ./exprs/agg/agg_state_functions_test.cpp
        ./exprs/agg/percentile_approx_test.cpp
        ./exprs/decimal_cast_expr_float_test.cpp
        ./exprs/flat_json_functions_test.cpp
        ./exprs/time_functions_test.cpp
        ./exprs/utility_functions_test.cpp
        ./exprs/runtime_filter_test.cpp
        ./exprs/table_function/test_list_rowsets.cpp
        ./exprs/table_function/java_udtf_factory_test.cpp
        ./exprs/dict_expr_test.cpp
        ./exprs/dict_functions_test.cpp
        ./formats/json/binary_column_test.cpp
        ./formats/json/numeric_column_test.cpp
        ./formats/json/nullable_column_test.cpp
        ./formats/json/struct_column_test.cpp
        ./formats/json/map_column_test.cpp
        ./formats/avro/binary_column_test.cpp
        ./formats/avro/numeric_column_test.cpp
        ./formats/avro/nullable_column_test.cpp
        ./formats/avro/cpp/avro_reader_test.cpp
        ./formats/avro/cpp/binary_column_reader_test.cpp
        ./formats/avro/cpp/complex_column_reader_test.cpp
        ./formats/avro/cpp/date_column_reader_test.cpp
        ./formats/avro/cpp/numeric_column_reader_test.cpp
        ./formats/avro/cpp/utils_test.cpp
        ./formats/orc/orc_compression_test.cpp
        ./formats/orc/orc_chunk_reader_test.cpp
        ./formats/orc/orc_file_writer_test.cpp
        ./formats/parquet/arrow_parquet_writer_test.cpp
        ./formats/parquet/parquet_schema_test.cpp
        ./formats/parquet/encoding_test.cpp
        ./formats/parquet/page_reader_test.cpp
        ./formats/parquet/metadata_test.cpp
        ./formats/parquet/meta_helper_test.cpp
        ./formats/parquet/group_reader_test.cpp
        ./formats/parquet/complex_column_reader_test.cpp
        ./formats/parquet/file_reader_test.cpp
        ./formats/parquet/file_writer_test.cpp
        ./formats/parquet/iceberg_schema_evolution_file_reader_test.cpp
        ./formats/parquet/column_converter_test.cpp
        ./formats/parquet/column_reader_factory_test.cpp
        ./formats/parquet/parquet_file_writer_test.cpp
        ./formats/parquet/parquet_footer_test.cpp
        ./formats/parquet/parquet_cli_reader.h
        ./formats/parquet/parquet_cli_reader_test.cpp
        ./formats/parquet/parquet_ut_base.cpp
        ./formats/parquet/parquet_variant_test.cpp
        ./formats/parquet/parquet_pos_reader_test.cpp
        ./formats/parquet/iceberg_row_id_reader_test.cpp
        ./formats/parquet/page_index_test.cpp
        ./formats/parquet/dict_encoding_test.cpp
        ./formats/parquet/statistics_helper_test.cpp
        ./http/default_path_handlers_test.cpp
        ./http/download_action_test.cpp
        ./http/dump_tablet_metadata_action_test.cpp
        ./http/greplog_action_test.cpp
        ./http/handler_required_privilege_test.cpp
        ./http/metrics_action_test.cpp
        ./http/stop_be_action_test.cpp
        ./http/stream_load_test.cpp
        ./http/transaction_stream_load_test.cpp
        ./http/update_config_action_redaction_test.cpp
        ./http/action/pprof_actions_test.cpp
        ./http/action/proc_profile_e2e_test.cpp
        ./io/s3_output_stream_test.cpp
        ./io/s3_input_stream_test.cpp
        ./runtime/pipeline_fragment_reporter_test.cpp
        ./compute_env/load/stream_load_metrics_test.cpp
        ./compute_env/load/stream_load_context_handle_test.cpp
        #./orchestration/routine_load_task_executor_test.cpp
        ./orchestration/routine_load_kafka_scan_range_test.cpp
        ./compute_env/load/time_bounded_stream_load_pipe_test.cpp
        ./runtime/merge_cascade_test.cpp
        ./runtime/exec_env_test.cpp
        ./storage/flat_json_metrics_test.cpp
        ./util/json_flattener_test.cpp
        ./base/raw_container_test.cpp
        ./util/thrift_customize_test.cpp
        ./base/types/int96_test.cpp
        ./util/starrocks_metrics_test.cpp
        ./gutil/cpu_test.cc
        service/backend_base_test.cpp
        ./service/core_dump_resource_releaser_test.cpp
        ./service/daemon_test.cpp
        ./service/mem_hook_test.cpp
        ./service/service_metrics_test.cpp
        ./service/service_be/arrow_flight_auth_server_middleware_test.cpp
        ./service/service_be/arrow_flight_call_header_utils_test.cpp
        ./service/service_be/backend_service_test.cpp
        ./base/auth/auth_info_test.cpp
        ./service/service_be/http_auth_response_test.cpp
        ./service/service_be/internal_service_test.cpp
        ./service/service_be/start_failure_test.cpp
        )

if (NOT APPLE)
    list(APPEND EXEC_FILES
        ./gutil/sysinfo-test.cc
        ./service/lake_service_parent_view_test.cpp
        ./service/lake_service_test.cpp
    )
endif ()

add_library(be_test_cxa_throw_wrap INTERFACE)
if (NOT APPLE)
    target_sources(be_test_cxa_throw_wrap INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/base/cxa_throw_wrap.cpp)
endif()

function(target_link_be_test_cxa_throw_wrap TEST_TARGET)
    target_link_libraries(${TEST_TARGET} be_test_cxa_throw_wrap)
endfunction()

# Weak getJNIEnv fallback shared by the focused test binaries that link Runtime
# but not libhdfs (which provides the real symbol). See base/jni_env_stub.cpp.
set(BE_TEST_JNI_ENV_STUB ${CMAKE_CURRENT_SOURCE_DIR}/base/jni_env_stub.cpp)

add_subdirectory(base)
add_subdirectory(common)
add_subdirectory(column)
add_subdirectory(types)
add_subdirectory(exec_primitive)
add_subdirectory(connector_primitive)
add_subdirectory(data_sink)
add_subdirectory(exec)
add_subdirectory(schema_scanner)
add_subdirectory(connector)
add_subdirectory(formats)
add_subdirectory(storage_primitive)
add_subdirectory(storage_base)
add_subdirectory(runtime)
add_subdirectory(compute_env)
add_subdirectory(orchestration)
add_subdirectory(data_workflows)
add_subdirectory(exprs)
add_subdirectory(io)
add_subdirectory(fs)
add_subdirectory(fs_ext)
add_subdirectory(module)
add_subdirectory(platform)
add_subdirectory(geo)
add_subdirectory(cache)
add_subdirectory(script)

if (APPLE)
    set(TEST_EXTRA_SOURCES ${CMAKE_SOURCE_DIR}/test/base/macos_link_stubs.cpp)
endif ()

# Tests that link against ServiceBE / Cache. Append before add_library so the
# object library actually picks them up (CMake evaluates EXEC_FILES by value
# at add_library call time).
list(APPEND EXEC_FILES ./service/ai_config_update_hooks_test.cpp)
if ("${WITH_STARCACHE}" STREQUAL "ON")
    list(APPEND EXEC_FILES ./http/datacache_action_test.cpp)
    list(APPEND EXEC_FILES ./http/action/update_config_action_test.cpp)
endif ()

# The compression regression uses internal ORC headers, including generated Adaptor.hh.
get_target_property(ORC_TEST_BINARY_DIR orc BINARY_DIR)
set_source_files_properties(./formats/orc/orc_compression_test.cpp PROPERTIES
        INCLUDE_DIRECTORIES "${SRC_DIR}/formats/orc/apache-orc/c++/src;${ORC_TEST_BINARY_DIR}")

add_library(starrocks_test_objs OBJECT ${EXEC_FILES})
target_link_libraries(starrocks_test_objs PRIVATE StarRocksPCH)
SET_TARGET_PROPERTIES(starrocks_test_objs PROPERTIES COMPILE_FLAGS "-fno-access-control")
add_executable(starrocks_test test_main.cpp $<TARGET_OBJECTS:starrocks_test_objs> ${TEST_EXTRA_SOURCES})

set(STARROCKS_TEST_LINK_LIBS ${TEST_LINK_LIBS})
list(REMOVE_ITEM STARROCKS_TEST_LINK_LIBS arrow_testing)
TARGET_LINK_LIBRARIES(starrocks_test ServiceBE Service SchemaScannerBuiltin ${STARROCKS_TEST_LINK_LIBS})
STARROCKS_FORCE_LOAD_LIBS(starrocks_test ${EXPR_FORCE_LOAD_LIBS})

# Keep the aggregate spill selector regression runnable without compiling every
# source in starrocks_test_objs, while retaining the standard BE test environment.
add_executable(aggregate_spill_selection_test
        test_main.cpp
        exec/aggregate_spill_selection_test.cpp
        ${TEST_EXTRA_SOURCES})
set_target_properties(aggregate_spill_selection_test PROPERTIES COMPILE_FLAGS "-fno-access-control")
target_link_libraries(aggregate_spill_selection_test
        StarRocksPCH ServiceBE Service SchemaScannerBuiltin ${STARROCKS_TEST_LINK_LIBS})
STARROCKS_FORCE_LOAD_LIBS(aggregate_spill_selection_test ${EXPR_FORCE_LOAD_LIBS})


SET(DW_TEST_FILES
    ./storage/base_compaction_test.cpp
    ./storage/binlog_builder_test.cpp
    ./storage/binlog_file_test.cpp
    ./storage/binlog_manager_test.cpp
    ./storage/binlog_reader_test.cpp
    ./storage/binlog_test_base.cpp
    ./storage/chunk_helper_test.cpp
    ./storage/column_predicate_inverted_index_fallback_test.cpp
    ./storage/compaction_manager_test.cpp
    ./storage/compaction_parallelization_test.cpp
    ./storage/compaction_utils_test.cpp
    ./storage/conjunctive_predicates_test.cpp
    ./storage/cumulative_compaction_test.cpp
    ./storage/data_dir_test.cpp
    ./storage/datum_variant_test.cpp
    ./base/types/decimal12_test.cpp
    ./storage/default_compaction_policy_test.cpp
    ./storage/delete_handler_test.cpp
    ./storage/delete_predicates_test.cpp
    ./storage/delta_column_group_test.cpp
    ./storage/delta_writer_test.cpp
    ./storage/del_vector_test.cpp
    ./storage/dictionary_cache_manager_test.cpp
    ./storage/fast_schema_evolution_test.cpp
    ./storage/flexible_row_merger_test.cpp
    ./storage/get_use_pk_index_test.cpp
    ./storage/index/vector_index_test.cpp
    ./storage/index/vector_search_test.cpp
    ./storage/index/vector/vector_index_cache_test.cpp
    ./storage/index/vector/vector_index_file_reader_test.cpp
    ./storage/index/vector/vector_index_cache_metrics_test.cpp
    ./storage/index/builtin_inverted_index_test.cpp
    ./storage/kv_store_test.cpp
    ./storage/lake/alter_tablet_meta_test.cpp
    ./storage/lake/async_delta_writer_test.cpp
    ./storage/lake/index_delta_group_loader_test.cpp
    ./storage/lake/index_file_writer_reader_test.cpp
    ./storage/lake/auto_increment_partial_update_test.cpp
    ./storage/lake/compaction_policy_test.cpp
    ./storage/lake/compaction_scheduler_test.cpp
    ./storage/lake/compaction_task_context_test.cpp
    ./storage/lake/condition_update_test.cpp
    ./storage/lake/segment_pk_iterator_test.cpp
    ./storage/lake/delta_writer_test.cpp
    ./storage/lake/filenames_test.cpp
    ./storage/lake/shared_data_vector_index_test.cpp
    ./storage/lake/vector_index_build_task_test.cpp
    ./storage/lake/lake_delvec_loader_test.cpp
    ./storage/lake/lake_grouped_range_reader_test.cpp
    ./storage/lake/lake_meta_reader_test.cpp
    ./storage/lake/lake_persistent_index_test.cpp
    ./storage/lake/lake_persistent_index_selection_test.cpp
    ./storage/lake/lake_primary_key_consistency_test.cpp
    ./storage/lake/lake_primary_key_recover_test.cpp
    ./exec/lake_connector_scan_node_test.cpp
    ./storage/lake/metacache_test.cpp
    ./storage/lake/metacache_adjuster_test.cpp
    ./storage/lake/meta_file_test.cpp
    ./storage/lake/lake_proto_normalizer_test.cpp
    ./storage/lake/flexible_partial_update_test.cpp
    ./storage/lake/partial_update_test.cpp
    ./storage/lake/partial_update_vector_index_test.cpp
    ./storage/lake/persistent_index_memtable_test.cpp
    ./storage/lake/persistent_index_sstable_test.cpp
    ./storage/lake/primary_key_compaction_task_test.cpp
    ./storage/lake/primary_key_publish_test.cpp
    ./storage/lake/lake_merged_del_op_offset_test.cpp
    ./storage/lake/lake_merged_bundled_segments_test.cpp
    ./storage/lake/lake_multi_statement_bundle_mix_test.cpp
    ./storage/lake/lake_multi_statement_publish_test.cpp
    ./storage/lake/tablet_merger_test.cpp
    ./storage/lake/tablet_reshard_helper_test.cpp
    ./storage/lake/tablet_reshard_test.cpp
    ./storage/lake/tablet_splitter_test.cpp
    ./storage/lake/replication_schema_utils_test.cpp
    ./storage/lake/replication_txn_manager_test.cpp
    ./storage/lake/rowset_test.cpp
    ./storage/lake/segment_metadata_filter_test.cpp
    ./storage/lake/parallel_task_runner_test.cpp
    ./storage/lake/segment_task_runner_test.cpp
    ./storage/lake/add_index_schema_change_test.cpp
    ./storage/lake/schema_change_test.cpp
    ./storage/lake/shadow_rewrite_publish_test.cpp
    ./storage/lake/lake_replication_txn_manager_test.cpp
    ./storage/lake/spill_mem_table_sink_test.cpp
    ./storage/lake/starlet_location_provider_test.cpp
    ./storage/lake/tablet_manager_test.cpp
    ./storage/lake/cross_publish_context_test.cpp
    ./storage/lake/tablet_range_helper_test.cpp
    ./storage/lake/sst_seek_range_test.cpp
    ./storage/lake/tablet_parallel_compaction_manager_test.cpp
    ./storage/lake/tablet_reader_test.cpp
    ./storage/lake/tablet_retain_info_test.cpp
    ./storage/lake/tablet_test.cpp
    ./storage/lake/tablet_writer_test.cpp
    ./storage/lake/delete_test.cpp
    ./storage/lake/multi_node_write_txn_log_test.cpp
    ./storage/lake/transactions_test.cpp
    ./storage/lake/pk_tablet_sst_writer_test.cpp
    ./storage/lake/txn_log_applier_lake_replication_test.cpp
    ./storage/lake/txn_log_applier_test.cpp
    ./storage/lake/txn_log_applier_idg_test.cpp
    ./storage/lake/vacuum_test.cpp
    ./storage/lake/combined_txn_log_writer_test.cpp
    ./storage/lake/lake_persistent_index_fileset_test.cpp
    ./storage/lake/lake_persistent_index_parallel_compact_mgr_test.cpp
    ./storage/lake/lake_persistent_index_size_tiered_compaction_strategy_test.cpp
    ./storage/lake/load_spill_pipeline_merge_context_test.cpp
    ./storage/lake/tablet_write_log_manager_test.cpp
    ./storage/memtable_flush_executor_test.cpp
    ./storage/memtable_test.cpp
    ./storage/metadata_util_test.cpp
    ./storage/meta_reader_test.cpp
    ./storage/non_retryable_load_errors_test.cpp
    ./storage/olap_meta_reader_test.cpp
    ./storage/persistent_index_consistency_test.cpp
    ./storage/persistent_index_load_executor_test.cpp
    ./storage/persistent_index_snapshot_load_test.cpp
    ./storage/persistent_index_test.cpp
    ./storage/primary_index_test.cpp
    ./storage/primary_key_encoder_test.cpp
    ./storage/protobuf_file_test.cpp
    ./agent/publish_version_manager_test.cpp
    ./storage/publish_version_task_test.cpp
    ./storage/replication_txn_manager_test.cpp
    ./storage/replication_utils_test.cpp
    ./storage/rowset/binary_dict_page_test.cpp
    ./storage/rowset/binary_plain_page_test.cpp
    ./storage/rowset/binary_prefix_page_test.cpp
    ./storage/rowset/bitmap_index_test.cpp
    ./storage/rowset/bitshuffle_block_decoder_test.cpp
    ./storage/rowset/bitshuffle_page_test.cpp
    ./storage/rowset/bloom_filter_index_reader_writer_test.cpp
    ./storage/rowset/cast_column_iterator_test.cpp
    ./storage/rowset/column_iterator_decorator_test.cpp
    ./storage/rowset_column_partial_update_test.cpp
    ./storage/rowset/column_reader_writer_test.cpp
    ./storage/rowset/object_column_writer_test.cpp
    ./storage/rowset_column_update_state_test.cpp
    ./storage/rowset/data_sample_test.cpp
    ./storage/rowset/default_value_column_iterator_test.cpp
    ./storage/rowset/dict_page_test.cpp
    ./storage/rowset/encoding_info_test.cpp
    ./storage/rowset/flat_json_column_compact_test.cpp
    ./storage/rowset/flat_json_column_rw_test.cpp
    ./storage/rowset/frame_of_reference_page_test.cpp
    ./storage/rowset/index_page_test.cpp
    ./storage/rowset/inverted_index_evaluator_test.cpp
    ./storage/rowset/map_column_rw_test.cpp
    ./storage/rowset_merger_test.cpp
    ./storage/rowset/metadata_cache_test.cpp
    ./storage/rowset/ordinal_page_index_test.cpp
    ./storage/rowset/page_io_test.cpp
    ./storage/rowset/plain_page_test.cpp
    ./storage/rowset/rle_page_test.cpp
    ./storage/rowset/rowset_meta_test.cpp
    ./storage/rowset/rowset_test.cpp
    ./storage/rowset/segment_iterator_test.cpp
    ./storage/rowset/segment_prefetch_window_test.cpp
    ./storage/rowset/segment_rewriter_test.cpp
    ./storage/rowset/segment_tail_index_region_test.cpp
    ./storage/rowset/segment_test.cpp
    ./storage/rowset/segment_writer_short_key_encode_test.cpp
    ./storage/rowset/series_column_iterator_test.cpp
    ./storage/rowset/struct_column_rw_test.cpp
    ./storage/rowset/unique_rowset_id_generator_test.cpp
    ./storage/rowset_update_state_test.cpp
    ./storage/rowset/zone_map_index_test.cpp
    ./storage/query/range_group_task_test.cpp
    ./storage/rows_mapper_test.cpp
    ./storage/row_store_encoder_test.cpp
    ./storage/schema_change_test.cpp
    ./storage/segment_flush_executor_test.cpp
    ./storage/segment_stream_converter_test.cpp
    ./storage/del_file_stream_converter_test.cpp
    ./storage/size_tiered_compaction_policy_test.cpp
    ./storage/snapshot_manager_test.cpp
    ./storage/snapshot_meta_test.cpp
    ./storage/seek_tuple_test.cpp
    ./storage/sort_key_bounds_test.cpp
    ./storage/sort_key_sampler_test.cpp
    ./storage/sstable/concatenating_iterator_test.cpp
    ./storage/storage_cleanup_executor_test.cpp
    ./storage/storage_env_test.cpp
    ./storage/storage_metrics_test.cpp
    ./storage/storage_engine_compaction_test.cpp
    ./storage/storage_engine_test.cpp
    ./storage/table_reader_remote_test.cpp
    ./storage/table_reader_test.cpp
    ./storage/tablet_binlog_test.cpp
    ./storage/tablet_index_test.cpp
    ./storage/tablet_meta_manager_test.cpp
    ./storage/tablet_meta_test.cpp
    ./storage/tablet_mgr_test.cpp
    ./storage/tablet_schema_helper.cpp
    ./storage/tablet_schema_map_test.cpp
    ./storage/tablet_schema_test.cpp
    ./storage/tablet_test.cpp
    ./storage/tablet_updates_schema_change_test.cpp
    ./storage/tablet_updates_test.cpp
    ./storage/unique_iterator_test.cpp
    ./storage/update_manager_test.cpp
    ./storage/utils_test.cpp
    ./storage/version_graph_test.cpp
    ./storage/lake/table_schema_service_test.cpp
    ./storage/lake/fast_schema_evolution_v2_test.cpp
)

if ("${USE_STAROS}" STREQUAL "ON")
    list(APPEND DW_TEST_FILES ./storage/lake/local_pk_index_manager_test.cpp)
endif ()

add_library(starrocks_dw_objs OBJECT ${DW_TEST_FILES})
SET_TARGET_PROPERTIES(starrocks_dw_objs PROPERTIES COMPILE_FLAGS "-fno-access-control")
target_link_libraries(starrocks_dw_objs PRIVATE StarRocksPCH)
add_executable(starrocks_dw_test test_main.cpp $<TARGET_OBJECTS:starrocks_dw_objs> ${TEST_EXTRA_SOURCES})
TARGET_LINK_LIBRARIES(starrocks_dw_test SchemaScannerBuiltin ${TEST_LINK_LIBS})
target_link_be_test_cxa_throw_wrap(starrocks_dw_test)
STARROCKS_FORCE_LOAD_LIBS(starrocks_dw_test ${EXPR_FORCE_LOAD_LIBS})


# =================================================
# test cases must be compiled as a standalone binary
ADD_BE_TEST(data_workflows/migration/engine_storage_migration_task_test)
if (APPLE)
    target_sources(engine_storage_migration_task_test PRIVATE ${CMAKE_SOURCE_DIR}/test/base/macos_link_stubs.cpp)
endif()
ADD_BE_TEST(storage/lake/compaction_task_test)
if (APPLE)
    target_sources(compaction_task_test PRIVATE ${CMAKE_SOURCE_DIR}/test/base/macos_link_stubs.cpp)
endif()

# paimon-cpp tests live in a standalone binary that is skipped with
# --without-paimon-cpp, so no other test binary depends on libpaimon.so.
# The paimon include path comes from the imported `paimon` target, so other
# test sources cannot include paimon headers.
# Production sources come from the UT-only object library under src/ so their
# coverage survives CI cleanup of the test build directory. Production builds
# ship them in the dlopen()ed libstarrocks_paimon.so shim instead.
if ("${WITH_PAIMON_CPP}" STREQUAL "ON")
    ADD_BE_TEST(connector/paimon/paimon_cpp_test)
    target_sources(paimon_cpp_test PRIVATE
        connector/paimon/paimon_test_main.cpp
        connector/paimon/paimon_global_index_evaluator_test.cpp
        connector/paimon/paimon_global_index_reader_test.cpp
        connector/paimon/paimon_global_index_scanner_test.cpp
        connector/paimon/paimon_scanner_mem_usage_test.cpp
        connector/paimon/paimon_scanner_projection_test.cpp
        connector/paimon/paimon_predicate_converter_test.cpp
        connector/paimon/paimon_file_system_test.cpp
        connector/paimon/paimon_blob_converter_test.cpp
        connector/paimon/paimon_bucket_function_test.cpp
        connector/paimon/paimon_chunk_sink_test.cpp
        connector/paimon/paimon_file_system_write_test.cpp
        connector/paimon/paimon_sdk_compat_test.cpp
        connector/paimon/paimon_write_column_converter_test.cpp
    )
    target_link_libraries(paimon_cpp_test paimon_cpp_test_support paimon)
endif ()

# you can simply add test case as single binary without adding `main`
# ADD_BE_TEST(exec/sorting_test)

# Standalone executable for builtin_functions_fuzzy_test
ADD_BE_TEST(fuzzy/builtin_functions_fuzzy_test)
if (APPLE)
    target_sources(builtin_functions_fuzzy_test PRIVATE ${CMAKE_SOURCE_DIR}/test/base/macos_link_stubs.cpp)
endif()

add_dependencies(starrocks_dw_test engine_storage_migration_task_test compaction_task_test builtin_functions_fuzzy_test)
add_dependencies(starrocks_dw_test engine_storage_migration_task_test compaction_task_test builtin_functions_fuzzy_test)
